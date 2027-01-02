/*
Copyright 2026 Patrick Ajah.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package alarms reconciles CloudWatch alarms for whatever SQS/SNS/DynamoDB
// resources a CR declares, gated by spec.alarms.enabled.
//
// Deliberately lighter-weight than every other resource package in this
// operator: no status.managedResources ledger entries, no adopt/force, no
// quiet window or PendingDeletion state machine. Two things make that safe
// here in a way it isn't for SQS/S3/DynamoDB/KMS:
//
//   - PutMetricAlarm is a genuine create-or-update by alarm name (confirmed
//     via AWS's own API docs) — there's no "already exists" race to protect
//     against the way CreateQueue/CreateTopic/CreateTable have.
//   - An alarm holds no data. Deleting one is trivially reversible (it's
//     recreated the next reconcile if still desired), unlike deleting a
//     populated queue or bucket.
//
// What's kept from the other packages: the same ownership-tag-before-mutate
// discipline, so this never silently overwrites or deletes an alarm a human
// (or another tool) created at the same deterministic name. There's no
// adopt escape hatch for that conflict, unlike every other resource type —
// given alarms are pure derived config with next to no blast radius, an
// unresolvable naming collision is expected to be vanishingly rare (same
// namespace+CR-name+resource-key argument the other packages already rely
// on) and not worth a whole adoption workflow.
package alarms

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/iam"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

const resourceType = "sns" // ConsumeRef resolution for snsTopicRef always targets an SNS topic.

// queueNameDimension is the CloudWatch dimension SQS metrics are keyed by.
const queueNameDimension = "QueueName"

// treatMissingDataNotBreaching is CloudWatch's TreatMissingData value this
// package always uses: a resource that's momentarily stopped reporting
// metrics (not necessarily broken) shouldn't flip an alarm to ALARM on
// absence alone.
const treatMissingDataNotBreaching = "notBreaching"

// Alarm name suffixes. Combined with cloudctlaws.ResourceName's own
// namespace-crName-resourceKey scheme to form the full deterministic
// AlarmName, e.g. "default-checkout-service-orders-age".
const (
	sqsAgeAlarmSuffix         = "age"
	sqsDLQBackLogAlarmSuffix  = "dlq-backlog"
	snsDeliveryFailedSuffix   = "delivery-failed"
	dynamoReadThrottleSuffix  = "read-throttle"
	dynamoWriteThrottleSuffix = "write-throttle"
	rdsFreeStorageSuffix      = "free-storage"
)

// rdsFreeStorageFraction is how much of an instance's declared storage may be
// left before its alarm fires. Writes stop when it is full. RDS autoscaling
// starts at the same point, so with autoscaling on, the alarm fires only if
// that did not help within the alarm's 15 minutes.
const rdsFreeStorageFraction = 0.1

// alarmDef is a fully-resolved, AWS-ready alarm definition — everything
// PutMetricAlarm needs except the actions, which are the same for every
// alarm in a given reconcile (one CR-wide snsTopicRef, not per-resource).
type alarmDef struct {
	name               string
	description        string
	namespace          string
	metricName         string
	dimensionName      string
	dimensionValue     string
	statistic          types.Statistic
	comparisonOperator types.ComparisonOperator
	threshold          float64
	evaluationPeriods  int32
	period             int32
	treatMissingData   string // "" leaves AWS's own default in place.
}

// ownership identifies whose alarms these are, for tagging and for the
// pre-mutate ownership check — the same namespace+name+UID triple every
// other resource type's ownership tag carries.
type ownership struct {
	namespace, crName, crUID string
	region, accountID        string
}

// OwnerChecks remembers when each alarm was last found tagged as its CR's, so
// an unchanged alarm's tags are read once per trust window instead of on
// every pass. It also remembers alarms found to be another CR's: the name
// prefix of CR "api" matches every alarm of CR "api-worker". It is kept in
// memory: after a restart every alarm is read once. The zero value is ready
// to use, and a nil one reads every time.
type OwnerChecks struct {
	checked sync.Map // ownerCheckKey -> time.Time
	foreign sync.Map // ownerCheckKey -> time.Time
	swept   atomic.Int64
}

// ownerCheckKey includes the UID, so a CR recreated under the same name
// checks its alarms again.
func ownerCheckKey(own ownership, alarmName string) string {
	return own.crUID + " " + alarmARN(own.region, own.accountID, alarmName)
}

func (c *OwnerChecks) recent(key string) bool {
	return c != nil && withinTrustWindow(&c.checked, key)
}

func (c *OwnerChecks) record(key string) {
	if c != nil {
		c.sweep()
		c.checked.Store(key, time.Now())
	}
}

func (c *OwnerChecks) forget(key string) {
	if c != nil {
		c.checked.Delete(key)
	}
}

func (c *OwnerChecks) recentlyForeign(key string) bool {
	return c != nil && withinTrustWindow(&c.foreign, key)
}

func (c *OwnerChecks) recordForeign(key string) {
	if c != nil {
		c.sweep()
		c.foreign.Store(key, time.Now())
	}
}

// sweep drops entries past the trust window, at most once a window: an alarm
// no pass looks at any more, such as a deleted CR's, is never read again to
// drop its own.
func (c *OwnerChecks) sweep() {
	now := time.Now()
	last := c.swept.Load()
	if now.Sub(time.Unix(0, last)) < status.TrustWindow || !c.swept.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	for _, m := range []*sync.Map{&c.checked, &c.foreign} {
		m.Range(func(key, at any) bool {
			if now.Sub(at.(time.Time)) > status.TrustWindow {
				m.CompareAndDelete(key, at)
			}
			return true
		})
	}
}

// withinTrustWindow reports a time stored under key no older than the trust
// window, and drops one that is.
func withinTrustWindow(m *sync.Map, key string) bool {
	at, ok := m.Load(key)
	if !ok {
		return false
	}
	if time.Since(at.(time.Time)) > status.TrustWindow {
		m.Delete(key)
		return false
	}
	return true
}

// Ensure reconciles this CR's alarms against AWS: computes the desired set
// from spec (empty if alarms are disabled), resolves the shared
// notification topic if one is declared, and diffs against what currently
// exists under this CR's deterministic name prefix — creating, updating,
// or deleting as needed. k8sClient is only ever touched when
// alarms.snsTopicRef is set.
//
// mayExist is the previous pass's result (nil if unknown): when false and no
// alarm is desired, nothing is listed. The result is for the next pass.
func Ensure(
	ctx context.Context,
	cwClient cloudctlaws.CloudWatchClient,
	k8sClient client.Client,
	namespace, crName, crUID, region, accountID string,
	spec *depsv1alpha1.AppDependenciesSpec,
	mayExist *bool,
	checks *OwnerChecks,
) (bool, error) {
	alarmsSpec := spec.Alarms
	own := ownership{
		namespace: namespace,
		crName:    crName,
		crUID:     crUID,
		region:    region,
		accountID: accountID,
	}

	var desired []alarmDef
	if alarmsSpec != nil && alarmsSpec.Enabled {
		desired = desiredAlarms(namespace, crName, spec)
	}

	var alarmActions []string
	var unresolved error
	if alarmsSpec != nil && alarmsSpec.SnsTopicRef != nil {
		ref := *alarmsSpec.SnsTopicRef
		consumer := &depsv1alpha1.AppDependencies{
			Namespace: namespace,
			Name:      crName}
		arn, ok, err := iam.ResolveConsumeARN(ctx, k8sClient, consumer, resourceType, ref)
		if err != nil {
			return mayExistAfterFailure(mayExist), err
		}
		if ok {
			alarmActions = []string{arn}
		} else {
			unresolved = &cloudctlaws.ReconcileError{
				Err: fmt.Errorf("alarms.snsTopicRef %s/%s/%s does not resolve: the producer doesn't list this CR in the topic's sharedWith, "+
					"or the topic doesn't exist (yet); the alarms notify nothing until it does", ref.Namespace, ref.Name, ref.ResourceName),
				Retryable:     true,
				WakesOnChange: true,
			}
		}
	}

	if len(desired) == 0 && mayExist != nil && !*mayExist {
		return false, unresolved
	}
	// A topic that no longer resolves may be gone, or another team's that
	// this CR may no longer use, so the alarms stop naming it. None is
	// created without the topic it was declared with.
	if err := reconcileAlarmsWith(ctx, cwClient, own, desired, alarmActions, unresolved == nil, checks); err != nil {
		// A failed pass may have created some alarms, or failed to delete
		// some: assume they exist.
		return true, errors.Join(err, unresolved)
	}
	if unresolved != nil {
		return mayExistAfterFailure(mayExist), unresolved
	}
	return len(desired) > 0, nil
}

// mayExistAfterFailure keeps a known false: nothing was listed or created.
func mayExistAfterFailure(mayExist *bool) bool {
	return mayExist == nil || *mayExist
}

// Cleanup removes every alarm this CR owns, unconditionally — called from
// finalize. Unlike every other resource type's Cleanup, there's no
// PendingDeletion wait: an alarm holds no data, so there's nothing gained
// by delaying its removal.
func Cleanup(ctx context.Context, cwClient cloudctlaws.CloudWatchClient, namespace, crName, crUID, region, accountID string, checks *OwnerChecks) error {
	own := ownership{namespace: namespace, crName: crName, crUID: crUID, region: region, accountID: accountID}
	return reconcileAlarms(ctx, cwClient, own, nil, nil, checks)
}

// AlarmARNs returns the ARNs of the alarms a CR's spec asks for, none when
// alarms are not enabled. It is computed from the spec alone, with the names
// Ensure creates the alarms under, so another CR can name them without
// reading this one's status: a key policy that lets CloudWatch publish to an
// encrypted topic lists exactly these.
func AlarmARNs(
	region, accountID, namespace, crName string,
	spec *depsv1alpha1.AppDependenciesSpec,
) []string {
	if spec.Alarms == nil || !spec.Alarms.Enabled {
		return nil
	}
	defs := desiredAlarms(namespace, crName, spec)
	arns := make([]string, 0, len(defs))
	for _, d := range defs {
		arns = append(arns, alarmARN(region, accountID, d.name))
	}
	return arns
}

// desiredAlarms computes every alarm this CR's current spec implies,
// purely from spec — no AWS calls, no ledger reads. Safe because every
// dimension value (queue/topic/table name) is itself fully deterministic
// from namespace+crName+resourceKey, the same scheme every other package
// uses to create the resource in the first place.
func desiredAlarms(namespace, crName string, spec *depsv1alpha1.AppDependenciesSpec) []alarmDef {
	var defs []alarmDef
	sqsSpec, snsSpec, dynamodbSpec := spec.SQS, spec.SNS, spec.DynamoDB

	if sqsSpec != nil {
		for _, q := range sqsSpec.Resources {
			queueName := cloudctlaws.QueueName(namespace, crName, q.FIFO, q.Name)
			defs = append(defs, alarmDef{
				name:               cloudctlaws.ResourceName(namespace, crName, "sqs", cloudctlaws.DerivedKey(q.Name, sqsAgeAlarmSuffix), alarmNameMaxLen),
				description:        fmt.Sprintf("Queue %q has a message older than 15 minutes - processing is falling behind.", q.Name),
				namespace:          "AWS/SQS",
				metricName:         "ApproximateAgeOfOldestMessage",
				dimensionName:      queueNameDimension,
				dimensionValue:     queueName,
				statistic:          types.StatisticMaximum,
				comparisonOperator: types.ComparisonOperatorGreaterThanThreshold,
				threshold:          900,
				evaluationPeriods:  3,
				period:             300,
				// SQS doesn't emit this metric at all for a queue with zero
				// active messages, which would otherwise leave the alarm
				// permanently INSUFFICIENT_DATA on an idle queue rather than
				// reporting the healthy state it actually is.
				treatMissingData: treatMissingDataNotBreaching,
			})

			if q.DLQ {
				dlqKey := cloudctlaws.DerivedKey(q.Name, "dlq")
				dlqName := cloudctlaws.QueueName(namespace, crName, q.FIFO, q.Name, "dlq")
				defs = append(defs, alarmDef{
					name:               cloudctlaws.ResourceName(namespace, crName, "sqs", cloudctlaws.DerivedKey(dlqKey, sqsDLQBackLogAlarmSuffix), alarmNameMaxLen),
					description:        fmt.Sprintf("Queue %q's dead-letter queue has at least one message - something is failing repeatedly.", q.Name),
					namespace:          "AWS/SQS",
					metricName:         "ApproximateNumberOfMessagesVisible",
					dimensionName:      queueNameDimension,
					dimensionValue:     dlqName,
					statistic:          types.StatisticMaximum,
					comparisonOperator: types.ComparisonOperatorGreaterThanThreshold,
					threshold:          0,
					evaluationPeriods:  1,
					period:             300,
					treatMissingData:   treatMissingDataNotBreaching,
				})
			}
		}
	}

	if snsSpec != nil {
		for _, t := range snsSpec.Resources {
			topicName := cloudctlaws.TopicName(namespace, crName, t.FIFO, t.Name)
			defs = append(defs, alarmDef{
				name:               cloudctlaws.ResourceName(namespace, crName, "sns", cloudctlaws.DerivedKey(t.Name, snsDeliveryFailedSuffix), alarmNameMaxLen),
				description:        fmt.Sprintf("Topic %q failed to deliver at least one notification.", t.Name),
				namespace:          "AWS/SNS",
				metricName:         "NumberOfNotificationsFailed",
				dimensionName:      "TopicName",
				dimensionValue:     topicName,
				statistic:          types.StatisticSum,
				comparisonOperator: types.ComparisonOperatorGreaterThanThreshold,
				threshold:          0,
				evaluationPeriods:  1,
				period:             300,
				treatMissingData:   treatMissingDataNotBreaching,
			})
		}
	}

	if dynamodbSpec != nil {
		for _, tbl := range dynamodbSpec.Resources {
			tableName := cloudctlaws.TableName(namespace, crName, tbl.Name)
			// TreatMissingData is left unset for both: AWS/DynamoDB metrics
			// always ignore missing data regardless of what's configured, so
			// setting it here would be a no-op AWS silently overrides anyway.
			defs = append(defs,
				alarmDef{
					name:               cloudctlaws.ResourceName(namespace, crName, "dynamodb", cloudctlaws.DerivedKey(tbl.Name, dynamoReadThrottleSuffix), alarmNameMaxLen),
					description:        fmt.Sprintf("Table %q is being read-throttled.", tbl.Name),
					namespace:          "AWS/DynamoDB",
					metricName:         "ReadThrottleEvents",
					dimensionName:      "TableName",
					dimensionValue:     tableName,
					statistic:          types.StatisticSum,
					comparisonOperator: types.ComparisonOperatorGreaterThanThreshold,
					threshold:          0,
					evaluationPeriods:  1,
					period:             300,
				},
				alarmDef{
					name:               cloudctlaws.ResourceName(namespace, crName, "dynamodb", cloudctlaws.DerivedKey(tbl.Name, dynamoWriteThrottleSuffix), alarmNameMaxLen),
					description:        fmt.Sprintf("Table %q is being write-throttled.", tbl.Name),
					namespace:          "AWS/DynamoDB",
					metricName:         "WriteThrottleEvents",
					dimensionName:      "TableName",
					dimensionValue:     tableName,
					statistic:          types.StatisticSum,
					comparisonOperator: types.ComparisonOperatorGreaterThanThreshold,
					threshold:          0,
					evaluationPeriods:  1,
					period:             300,
				},
			)
		}
	}

	return append(defs, rdsAlarms(namespace, crName, spec.RDS)...)
}

func rdsAlarms(namespace, crName string, rdsSpec *depsv1alpha1.RDSSpec) []alarmDef {
	if rdsSpec == nil {
		return nil
	}
	defs := make([]alarmDef, 0, len(rdsSpec.Resources))
	for _, db := range rdsSpec.Resources {
		defs = append(defs, alarmDef{
			name: cloudctlaws.ResourceName(namespace, crName, "rds", cloudctlaws.DerivedKey(db.Name, rdsFreeStorageSuffix), alarmNameMaxLen),
			description: fmt.Sprintf("Instance %q has less than %.0f%% of its %d GiB storage free - writes stop when it is full.",
				db.Name, rdsFreeStorageFraction*100, db.AllocatedStorage),
			namespace:          "AWS/RDS",
			metricName:         "FreeStorageSpace",
			dimensionName:      "DBInstanceIdentifier",
			dimensionValue:     cloudctlaws.DBInstanceIdentifier(namespace, crName, db.Name),
			statistic:          types.StatisticMinimum,
			comparisonOperator: types.ComparisonOperatorLessThanThreshold,
			threshold:          float64(db.AllocatedStorage) * rdsFreeStorageFraction * (1 << 30),
			evaluationPeriods:  3,
			period:             300,
		})
	}
	return defs
}

const (
	alarmNameMaxLen = 255
)

// alarmARN constructs an alarm's ARN deterministically — confirmed format
// from CloudWatch's own TagResource/ListTagsForResource docs. No
// "look it up first" call needed since, unlike an SQS queue URL or an SNS
// topic ARN, this is fully derivable from the account/region we already
// know plus the name we chose ourselves.
func alarmARN(region, accountID, alarmName string) string {
	return cloudctlaws.ARN("cloudwatch", region, accountID, "alarm:"+alarmName)
}

// reconcileAlarms is the single declarative diff both Ensure and Cleanup
// funnel through: list what currently exists under this CR's name prefix,
// create or update everything in desired, and delete whatever this CR owns
// that's no longer desired (all of it, for Cleanup's empty-desired case).
func reconcileAlarms(
	ctx context.Context,
	cwClient cloudctlaws.CloudWatchClient,
	own ownership,
	desired []alarmDef,
	alarmActions []string,
	checks *OwnerChecks,
) error {
	return reconcileAlarmsWith(ctx, cwClient, own, desired, alarmActions, true, checks)
}

// reconcileAlarmsWith is reconcileAlarms, creating a missing alarm only if
// createMissing is set.
func reconcileAlarmsWith(
	ctx context.Context,
	cwClient cloudctlaws.CloudWatchClient,
	own ownership,
	desired []alarmDef,
	alarmActions []string,
	createMissing bool,
	checks *OwnerChecks,
) error {
	// A plain literal, not run through ResourceName's hashing — this is
	// only a narrowing filter for DescribeAlarms; isAlarmOwnedByUs below is
	// what actually gates any create, update, or delete.
	prefix := own.namespace + "-" + own.crName + "-"
	existing, err := listAlarmsByPrefix(ctx, cwClient, prefix)
	if err != nil {
		return wrapAWSError(err, "listing alarms")
	}

	existingByName := make(map[string]types.MetricAlarm, len(existing))
	for _, a := range existing {
		existingByName[aws.ToString(a.AlarmName)] = a
	}

	var firstErr error
	desiredByName := make(map[string]struct{}, len(desired))
	for _, d := range desired {
		desiredByName[d.name] = struct{}{}

		current, exists := existingByName[d.name]
		if !exists && !createMissing {
			continue
		}
		if err := reconcileAlarm(ctx, cwClient, own, d, current, exists, alarmActions, checks); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	if err := deleteUndeclaredAlarms(ctx, cwClient, own, existingByName, desiredByName, checks); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// reconcileAlarm creates or updates one declared alarm, leaving it alone when
// it already matches. An alarm that exists but isn't ours is never touched.
func reconcileAlarm(
	ctx context.Context,
	cwClient cloudctlaws.CloudWatchClient,
	own ownership,
	d alarmDef,
	current types.MetricAlarm,
	exists bool,
	alarmActions []string,
	checks *OwnerChecks,
) error {
	matches := exists && alarmMatches(current, d, alarmActions)
	key := ownerCheckKey(own, d.name)
	// An unchanged alarm's tags are read once per trust window, as every
	// other type's are, and always while taking over.
	if matches && !cloudctlaws.TakingOver(ctx) && checks.recent(key) {
		return nil
	}
	if exists {
		owner, err := alarmOwnership(ctx, cwClient, own, d.name)
		if err != nil {
			return err
		}
		if !owner.ours && !owner.transferable {
			checks.forget(key)
			return alarmRefusal(d.name, owner)
		}
		// Taking an alarm over, or claiming it for this cluster, retags it
		// in place, so its state and history stay.
		if owner.transferable || owner.needsClaim {
			if err := tagAlarm(ctx, cwClient, own, d.name, owner.tags); err != nil {
				return err
			}
		}
		checks.record(key)
		if matches {
			return nil
		}
	}

	if err := putAlarm(ctx, cwClient, own, d, !exists, alarmActions); err != nil {
		return err
	}
	checks.record(key)
	return nil
}

// alarmRefusal says why an alarm that isn't this CR's is left alone. One with
// this CR's name and another owner gets the annotation that hands it over.
func alarmRefusal(name string, owner alarmOwner) error {
	if owner.previous != "" {
		return cloudctlaws.PreviousIncarnationError("alarm", name, owner.previous)
	}
	return &cloudctlaws.ReconcileError{
		Err:    fmt.Errorf("alarm %q already exists but isn't tagged as owned by this CR — refusing to overwrite it", name),
		Reason: reasons.NameTaken,
	}
}

// deleteUndeclaredAlarms removes the alarms this CR owns that are no longer
// declared.
func deleteUndeclaredAlarms(
	ctx context.Context,
	cwClient cloudctlaws.CloudWatchClient,
	own ownership,
	existingByName map[string]types.MetricAlarm,
	desiredByName map[string]struct{},
	checks *OwnerChecks,
) error {
	var firstErr error
	var toDelete []string
	for name := range existingByName {
		if _, stillDesired := desiredByName[name]; stillDesired {
			continue
		}
		key := ownerCheckKey(own, name)
		if checks.recentlyForeign(key) {
			continue
		}
		owned, err := isAlarmOwnedByUs(ctx, cwClient, own, name)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if !owned {
			checks.recordForeign(key)
			continue
		}
		toDelete = append(toDelete, name)
		checks.forget(key)
	}
	if len(toDelete) > 0 {
		if _, err := cwClient.DeleteAlarms(ctx, &cloudwatch.DeleteAlarmsInput{AlarmNames: toDelete}); err != nil && firstErr == nil {
			firstErr = wrapAWSError(err, "deleting alarms no longer declared")
		}
	}
	return firstErr
}

// alarmMatches reports whether current already equals what putAlarm would
// write, so an unchanged alarm costs no tag read and no write. Anything
// putAlarm never sets (metric math, extra actions, a disabled alarm)
// counts as a mismatch.
func alarmMatches(current types.MetricAlarm, d alarmDef, actions []string) bool {
	if hasSettingsWeDoNotSet(current) {
		return false
	}
	if d.treatMissingData != "" && aws.ToString(current.TreatMissingData) != d.treatMissingData {
		return false
	}
	return sameMetric(current, d) &&
		sameEvaluation(current, d) &&
		slices.Equal(current.AlarmActions, actions) &&
		slices.Equal(current.OKActions, actions)
}

// hasSettingsWeDoNotSet reports an alarm carrying anything this operator
// never configures, so it cannot match what would be written.
func hasSettingsWeDoNotSet(current types.MetricAlarm) bool {
	if len(current.Metrics) > 0 || len(current.InsufficientDataActions) > 0 || current.DatapointsToAlarm != nil ||
		current.ExtendedStatistic != nil || current.Unit != "" || current.EvaluateLowSampleCountPercentile != nil {
		return true
	}
	return current.ActionsEnabled != nil && !*current.ActionsEnabled
}

// sameMetric compares what the alarm watches.
func sameMetric(current types.MetricAlarm, d alarmDef) bool {
	if len(current.Dimensions) != 1 || aws.ToString(current.Dimensions[0].Name) != d.dimensionName || aws.ToString(current.Dimensions[0].Value) != d.dimensionValue {
		return false
	}
	return aws.ToString(current.AlarmDescription) == d.description &&
		aws.ToString(current.Namespace) == d.namespace &&
		aws.ToString(current.MetricName) == d.metricName &&
		current.Statistic == d.statistic
}

// sameEvaluation compares when the alarm fires.
func sameEvaluation(current types.MetricAlarm, d alarmDef) bool {
	return current.ComparisonOperator == d.comparisonOperator &&
		aws.ToFloat64(current.Threshold) == d.threshold &&
		aws.ToInt32(current.EvaluationPeriods) == d.evaluationPeriods &&
		aws.ToInt32(current.Period) == d.period
}

// listAlarmsByPrefix paginates through every alarm whose name starts with
// this CR's deterministic prefix ("<namespace>-<crName>-"), regardless of
// ownership — ownership is checked per-alarm afterward, since a
// name-prefix match alone is never sufficient proof (same rule every other
// resource type in this operator follows).
func listAlarmsByPrefix(ctx context.Context, cwClient cloudctlaws.CloudWatchClient, prefix string) ([]types.MetricAlarm, error) {
	var all []types.MetricAlarm
	var nextToken *string
	for {
		out, err := cwClient.DescribeAlarms(ctx, &cloudwatch.DescribeAlarmsInput{
			AlarmNamePrefix: &prefix,
			NextToken:       nextToken,
		})
		if err != nil {
			return nil, err
		}
		all = append(all, out.MetricAlarms...)
		if out.NextToken == nil {
			return all, nil
		}
		nextToken = out.NextToken
	}
}

// isAlarmOwnedByUs reads an existing alarm's tags and checks them against
// this CR's ownership triple — the same check every other resource type
// runs before ever mutating or deleting something it didn't just create.
type alarmOwner struct {
	// ours: tagged with this CR's name and UID.
	ours bool
	// needsClaim: ours, without this cluster's current name.
	needsClaim bool
	// tags: the alarm's tags as read.
	tags map[string]string
	// transferable: tagged with this CR's name and exactly the previous
	// owner the CR was told to take over from.
	transferable bool
	// previous: the earlier owner, as PreviousOwner gives it, when the alarm
	// carries this CR's name and another UID or cluster.
	previous string
}

func alarmOwnership(ctx context.Context, cwClient cloudctlaws.CloudWatchClient, own ownership, alarmName string) (alarmOwner, error) {
	arn := alarmARN(own.region, own.accountID, alarmName)
	out, err := cwClient.ListTagsForResource(ctx, &cloudwatch.ListTagsForResourceInput{ResourceARN: &arn})
	if err != nil {
		return alarmOwner{}, wrapAWSError(err, "reading alarm tags")
	}
	tags := make(map[string]string, len(out.Tags))
	for _, t := range out.Tags {
		if t.Key != nil && t.Value != nil {
			tags[*t.Key] = *t.Value
		}
	}
	if cloudctlaws.IsOwnedBy(tags, own.namespace, own.crName, own.crUID) {
		return alarmOwner{ours: true, needsClaim: cloudctlaws.NeedsClaim(tags), tags: tags}, nil
	}
	from, stale := cloudctlaws.PreviousOwner(tags, own.namespace, own.crName, own.crUID)
	if !stale {
		return alarmOwner{tags: tags}, nil
	}
	return alarmOwner{transferable: cloudctlaws.MayTransferFrom(ctx, from), previous: from, tags: tags}, nil
}

func isAlarmOwnedByUs(ctx context.Context, cwClient cloudctlaws.CloudWatchClient, own ownership, alarmName string) (bool, error) {
	owner, err := alarmOwnership(ctx, cwClient, own, alarmName)
	return owner.ours, err
}

// tagAlarm writes this CR's ownership tags onto an existing alarm.
func tagAlarm(ctx context.Context, cwClient cloudctlaws.CloudWatchClient, own ownership, alarmName string, current map[string]string) error {
	arn := alarmARN(own.region, own.accountID, alarmName)
	claimed := cloudctlaws.ClaimTags(current, own.namespace, own.crName, own.crUID)
	tags := make([]types.Tag, 0, len(claimed))
	for key, value := range claimed {
		tags = append(tags, types.Tag{Key: aws.String(key), Value: aws.String(value)})
	}
	_, err := cwClient.TagResource(ctx, &cloudwatch.TagResourceInput{ResourceARN: &arn, Tags: tags})
	return wrapAWSError(err, fmt.Sprintf("tagging alarm %q", alarmName))
}

// putAlarm creates or updates one alarm. Tags are sent on create only:
// PutMetricAlarm ignores them on an update, so tagAlarm retags an existing one.
func putAlarm(ctx context.Context, cwClient cloudctlaws.CloudWatchClient, own ownership, d alarmDef, isCreate bool, alarmActions []string) error {
	input := &cloudwatch.PutMetricAlarmInput{
		AlarmName:          aws.String(d.name),
		AlarmDescription:   aws.String(d.description),
		Namespace:          aws.String(d.namespace),
		MetricName:         aws.String(d.metricName),
		Dimensions:         []types.Dimension{{Name: aws.String(d.dimensionName), Value: aws.String(d.dimensionValue)}},
		Statistic:          d.statistic,
		ComparisonOperator: d.comparisonOperator,
		Threshold:          aws.Float64(d.threshold),
		EvaluationPeriods:  aws.Int32(d.evaluationPeriods),
		Period:             aws.Int32(d.period),
		// Notify on both the alarm firing and clearing — an alerting
		// channel that only ever hears about the start of an incident,
		// never its resolution, is a worse experience than not being
		// wired up cleanly for both directions.
		AlarmActions: alarmActions,
		OKActions:    alarmActions,
	}
	if d.treatMissingData != "" {
		input.TreatMissingData = aws.String(d.treatMissingData)
	}
	if isCreate {
		for key, value := range cloudctlaws.CreationTags(own.namespace, own.crName, own.crUID) {
			input.Tags = append(input.Tags, types.Tag{Key: aws.String(key), Value: aws.String(value)})
		}
	}

	_, err := cwClient.PutMetricAlarm(ctx, input)
	return wrapAWSError(err, fmt.Sprintf("creating/updating alarm %q", d.name))
}

func wrapAWSError(err error, errContext string) error {
	if err == nil {
		return nil
	}
	return &cloudctlaws.ReconcileError{
		Err:       fmt.Errorf("%s: %w", errContext, err),
		Retryable: cloudctlaws.IsRetryable(err),
	}
}
