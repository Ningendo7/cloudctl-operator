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

package rds

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// PendingDeletionGracePeriod is RDS's own constant, deliberately much
// shorter than dynamodb/sqs/s3's shared 7 days - those reuse "stuck" as a
// label on an ongoing, cheap, maybe-self-resolving check, which doesn't
// exist for RDS. There's no automatic recourse here regardless of how
// long we wait, so a short threshold matters: every extra hour is an
// idle, possibly expensive instance billing with nothing watching it.
const PendingDeletionGracePeriod = 1 * time.Hour

// deletionQuietWindow mirrors sqs/sns/dynamodb's anti-flapping buffer.
// Also gates the proactive final snapshot here, since taking one is
// cheap and non-destructive - no reason to wait any longer than this.
const deletionQuietWindow = 10 * time.Minute

// snapshotResourceType is the ledger key a stuck instance's proactive
// final snapshot is tracked under - a separate ledger entry rather than a
// new ManagedResource field, the same reuse-the-ledger approach
// podNetworkIdentityResourceType already takes for the pod security group.
const snapshotResourceType = cloudctlaws.ResourceTypeRDSSnapshot

// SnapshotResourceType is the ledger type of an instance's final snapshot.
const SnapshotResourceType = snapshotResourceType

type CleanupReason string

const (
	CleanupReasonRetained             CleanupReason = "Retained"
	CleanupReasonPendingDeletion      CleanupReason = "PendingDeletion"
	CleanupReasonStuckPendingDeletion CleanupReason = "StuckPendingDeletion"
)

type CleanupResult struct {
	Name   string
	Reason CleanupReason
	// SnapshotFailed is set while the latest final snapshot of the instance
	// has failed, retried or not.
	SnapshotFailed bool
}

// Cleanup finds ledger entries for rds instances no longer declared in spec
// (or every rds entry, if deleting is true) and either retains-and-
// relinquishes them, or marks them pending deletion - it never deletes an
// instance itself. A Delete-policy instance past the quiet window and then
// past PendingDeletionGracePeriod escalates permanently to
// CleanupReasonStuckPendingDeletion and gets a proactive, verified final
// snapshot, so whoever eventually deletes it manually (console/CLI,
// entirely outside this operator) has a confirmed restore point waiting.
// Either way, an undeclared instance's group loses its consumers' rules.
func Cleanup(
	ctx context.Context,
	awsClient rdsAPI,
	ec2Client cloudctlaws.EC2Client,
	namespace, crName, crUID string,
	spec *depsv1alpha1.RDSSpec,
	ledger []depsv1alpha1.ManagedResource,
	deleting bool,
	recordEvent status.EventRecorder,
) (updatedLedger []depsv1alpha1.ManagedResource, results []CleanupResult, err error) {
	declared := map[string]bool{}
	if spec != nil && !deleting {
		for _, r := range spec.Resources {
			declared[r.Name] = true
		}
	}

	c := &cleaner{awsClient: awsClient, ec2Client: ec2Client, namespace: namespace, crName: crName, crUID: crUID, deleting: deleting, recordEvent: recordEvent}
	updatedLedger = ledger
	var firstErr error
	for _, entry := range ledger {
		if entry.Type != resourceType {
			continue
		}

		var entryErr error
		switch {
		case declared[entry.Name]:
			updatedLedger, entryErr = c.restoreDeclared(ctx, entry, updatedLedger)
		case entry.DeletionPolicy != depsv1alpha1.DeletionPolicyDelete:
			updatedLedger, results, entryErr = c.retain(ctx, entry, updatedLedger, results)
		default:
			updatedLedger, results, entryErr = c.pendDeletion(ctx, entry, updatedLedger, results)
		}
		if entryErr != nil && firstErr == nil {
			firstErr = entryErr
		}
	}

	var snapshotErr error
	updatedLedger, snapshotErr = checkOrphanedSnapshots(ctx, awsClient, updatedLedger, recordEvent)
	if snapshotErr != nil && firstErr == nil {
		firstErr = snapshotErr
	}

	return updatedLedger, results, firstErr
}

// cleaner carries what every entry in one Cleanup pass shares.
type cleaner struct {
	awsClient                rdsAPI
	ec2Client                cloudctlaws.EC2Client
	namespace, crName, crUID string
	deleting                 bool
	recordEvent              status.EventRecorder
}

// restoreDeclared handles an entry that is declared: a pending deletion is
// canceled, and any tracked snapshot has outlived its purpose.
func (c *cleaner) restoreDeclared(ctx context.Context, entry depsv1alpha1.ManagedResource, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
	if entry.PendingDeletionSince != nil {
		cleared := entry
		cleared.PendingDeletionSince = nil
		status.UpsertManagedResource(&ledger, cleared)
		if c.recordEvent != nil {
			c.recordEvent("Normal", "InstanceDeletionCancelled", fmt.Sprintf("Canceled pending deletion of RDS instance %s (%s); resource reappeared in spec", entry.Name, entry.ARN))
		}
	}
	return retireFinalSnapshot(ctx, c.awsClient, c.namespace, c.crName, c.crUID, entry.Name, ledger, "the instance reappeared in spec", c.recordEvent)
}

// retain lets go of an undeclared entry whose policy is not Delete. Its
// consumers' rules go first, and again at each recheck, so a failed revoke is
// retried before the instance is let go.
func (c *cleaner) retain(ctx context.Context, entry depsv1alpha1.ManagedResource, ledger []depsv1alpha1.ManagedResource, results []CleanupResult) ([]depsv1alpha1.ManagedResource, []CleanupResult, error) {
	if c.deleting || entry.State != depsv1alpha1.ManagedResourceStateRelinquished || status.NeedsRelinquishedRecheck(entry) {
		if err := c.revokeConsumers(ctx, entry, ledger); err != nil {
			return ledger, results, err
		}
	}
	ledger, retained, err := retainEntry(ctx, c.awsClient, c.namespace, c.crName, c.crUID, entry, ledger, c.recordEvent)
	if retained {
		results = append(results, CleanupResult{Name: entry.Name, Reason: CleanupReasonRetained})
	}
	return ledger, results, err
}

// pendDeletion walks an undeclared Delete-policy entry through its quiet
// window to the proactive snapshot. The operator never deletes the instance.
func (c *cleaner) pendDeletion(ctx context.Context, entry depsv1alpha1.ManagedResource, ledger []depsv1alpha1.ManagedResource, results []CleanupResult) ([]depsv1alpha1.ManagedResource, []CleanupResult, error) {
	// Re-verified on every pass before anything acts on the ledger's
	// word: the ARN is a deterministic name, so a replaced or
	// re-tagged instance would otherwise get this CR's snapshot and
	// its "stuck" report.
	owned, gone, err := verifyInstanceOwned(ctx, c.awsClient, c.namespace, c.crName, c.crUID, entry, c.recordEvent)
	if err != nil {
		return ledger, results, err
	}
	if gone {
		status.RemoveManagedResource(&ledger, resourceType, entry.Name)
		return ledger, results, nil
	}
	if !owned {
		return ledger, results, cloudctlaws.OwnershipLostError("instance", entry.Name, "act on it")
	}
	if err := c.revokeConsumers(ctx, entry, ledger); err != nil {
		return ledger, results, err
	}

	if entry.PendingDeletionSince == nil {
		ledger, results = markPendingDeletion(ledger, results, entry)
		if c.recordEvent != nil {
			c.recordEvent("Warning", "InstanceDeletionRequiresManualAction", fmt.Sprintf(
				"RDS instance %s (%s) is no longer declared. A final snapshot will be taken proactively after %s, "+
					"and this will be flagged as needing manual deletion after %s - this operator never deletes a database automatically; turn off its deletion protection first.",
				entry.Name, entry.ARN, deletionQuietWindow, PendingDeletionGracePeriod))
		}
		return ledger, results, nil
	}

	results = append(results, CleanupResult{Name: entry.Name, Reason: pendingDeletionReason(entry.PendingDeletionSince.Time)})
	if time.Since(entry.PendingDeletionSince.Time) < deletionQuietWindow {
		return ledger, results, nil
	}
	ledger, err = ensureFinalSnapshot(ctx, c.awsClient, c.namespace, c.crName, c.crUID, entry, ledger, c.recordEvent)
	if snapshot, found := status.FindManagedResource(ledger, snapshotResourceType, entry.Name); found && snapshot.ObservedStatus == statusFailed {
		results[len(results)-1].SnapshotFailed = true
	}
	return ledger, results, err
}

// revokeConsumers removes every consumer's rule from the security group of an
// instance that is no longer declared, so nothing shares it any more. A rule
// left behind keeps the consumer's pods reaching the database and its pod
// group from being deleted.
func (c *cleaner) revokeConsumers(ctx context.Context, entry depsv1alpha1.ManagedResource, ledger []depsv1alpha1.ManagedResource) error {
	group, found := status.FindManagedResource(ledger, podNetworkIdentityResourceType, instanceSecurityGroupLedgerName(entry.Name))
	if !found {
		return nil
	}
	instanceID, err := instanceIDFromARN(entry.ARN)
	if err != nil {
		return err
	}
	_, found, err = lookupInstance(ctx, c.awsClient, instanceID)
	if err != nil || !found {
		return err
	}
	if err := revokeAllIngress(ctx, c.ec2Client, c.namespace, c.crName, c.crUID, group.ARN); err != nil {
		return fmt.Errorf("instance %q: revoking its consumers' network access: %w", entry.Name, err)
	}
	return nil
}

// retainEntry lets go of a retained instance, and rechecks a relinquished one
// about daily. retained is false when the check failed or the instance is gone,
// whose entry is dropped so declaring it again creates a fresh one.
func retainEntry(
	ctx context.Context,
	awsClient rdsAPI,
	namespace, crName, crUID string,
	entry depsv1alpha1.ManagedResource,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) (updated []depsv1alpha1.ManagedResource, retained bool, err error) {
	if entry.State == depsv1alpha1.ManagedResourceStateRelinquished && !status.NeedsRelinquishedRecheck(entry) {
		return ledger, true, nil
	}
	relinquished, gone, err := relinquishIfStillTagged(ctx, awsClient, namespace, crName, crUID, entry, recordEvent)
	if err != nil {
		return ledger, false, err
	}
	if gone {
		status.RemoveManagedResource(&ledger, resourceType, entry.Name)
		return ledger, false, nil
	}
	if relinquished && recordEvent != nil {
		recordEvent("Normal", "InstanceOwnershipRelinquished", fmt.Sprintf("Relinquished ownership of retained RDS instance %s (%s) - no longer declared in spec", entry.Name, entry.ARN))
	}
	status.UpsertManagedResource(&ledger, status.Relinquished(entry))
	return ledger, true, nil
}

// checkOrphanedSnapshots drops, about once a day, the entry of a final
// snapshot whose instance is gone and which has been deleted too, and at once
// that of one which failed, since nothing is left to snapshot. The entry
// keeps the snapshot's key alive.
func checkOrphanedSnapshots(ctx context.Context, awsClient rdsAPI, ledger []depsv1alpha1.ManagedResource, recordEvent status.EventRecorder) ([]depsv1alpha1.ManagedResource, error) {
	var firstErr error
	for _, entry := range ledger {
		if entry.Type != snapshotResourceType || status.HasManagedResource(ledger, resourceType, entry.Name) {
			continue
		}
		due := entry.State != depsv1alpha1.ManagedResourceStateVerified || entry.LastVerifiedAt == nil ||
			time.Since(entry.LastVerifiedAt.Time) > status.RelinquishedRecheckInterval
		if !due {
			continue
		}
		out, err := awsClient.DescribeDBSnapshots(ctx, &rds.DescribeDBSnapshotsInput{DBSnapshotIdentifier: &entry.ARN})
		var notFound *types.DBSnapshotNotFoundFault
		switch {
		case errors.As(err, &notFound), err == nil && len(out.DBSnapshots) == 0:
			status.RemoveManagedResource(&ledger, snapshotResourceType, entry.Name)
		case err != nil:
			if firstErr == nil {
				firstErr = wrapAWSError(err, fmt.Sprintf("checking final snapshot %q of a removed instance", entry.ARN))
			}
		case aws.ToString(out.DBSnapshots[0].Status) == statusFailed:
			status.RemoveManagedResource(&ledger, snapshotResourceType, entry.Name)
			if recordEvent != nil {
				recordEvent("Warning", "FinalSnapshotFailedInstanceGone", fmt.Sprintf(
					"Final snapshot %q failed and the RDS instance it was of no longer exists; no longer tracking it", entry.ARN))
			}
		case aws.ToString(out.DBSnapshots[0].Status) == statusAvailable:
			now := metav1.Now()
			entry.State = depsv1alpha1.ManagedResourceStateVerified
			entry.LastVerifiedAt = &now
			status.UpsertManagedResource(&ledger, entry)
		}
	}
	return ledger, firstErr
}

func pendingDeletionReason(since time.Time) CleanupReason {
	if time.Since(since) > PendingDeletionGracePeriod {
		return CleanupReasonStuckPendingDeletion
	}
	return CleanupReasonPendingDeletion
}

func markPendingDeletion(ledger []depsv1alpha1.ManagedResource, results []CleanupResult, entry depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, []CleanupResult) {
	since := entry.PendingDeletionSince
	if since == nil {
		now := metav1.Now()
		since = &now
	}
	updated := entry
	updated.PendingDeletionSince = since
	status.UpsertManagedResource(&ledger, updated)
	return ledger, append(results, CleanupResult{Name: entry.Name, Reason: pendingDeletionReason(since.Time)})
}

// finalSnapshotAttempts is how many final snapshots an episode takes before
// it stops and leaves the failure to a person. A failure that persists, such
// as a disabled key, fails every attempt alike.
const finalSnapshotAttempts = 3

// finalSnapshotRetryAfter is how long a failed final snapshot stands before
// the next attempt.
const finalSnapshotRetryAfter = time.Hour

// finalSnapshotID names attempt n, from 1, of an episode's final snapshot.
// The first keeps the name final snapshots have always had.
func finalSnapshotID(namespace, crName, resourceName, episodeID string, attempt int) string {
	parts := []string{resourceName, "final-snapshot", episodeID}
	if attempt > 1 {
		parts = append(parts, "attempt-"+strconv.Itoa(attempt))
	}
	return cloudctlaws.DerivedResourceNameFor(cloudctlaws.NameStyleRDS, namespace, crName, resourceType, 255, parts...)
}

// finalSnapshotAttempt is the attempt snapshotID is of this episode, or 0 for
// one of another episode.
func finalSnapshotAttempt(namespace, crName, resourceName, episodeID, snapshotID string) int {
	for attempt := 1; attempt <= finalSnapshotAttempts; attempt++ {
		if snapshotID == finalSnapshotID(namespace, crName, resourceName, episodeID, attempt) {
			return attempt
		}
	}
	return 0
}

// ensureFinalSnapshot creates and then polls a final snapshot for a removed
// instance, recording it under snapshotResourceType, and takes another, a few
// times at most, if it fails. If a tracked snapshot belongs to an older
// episode (entry.Name matches but the ID is none of this episode's - this
// instance was redeclared and removed again since), it's superseded: retire
// it first, or keep it under its own name if its instance is gone, and let
// the fresh one start on a later pass once that's done, rather than tracking
// two at once.
func ensureFinalSnapshot(
	ctx context.Context,
	awsClient rdsAPI,
	namespace, crName, crUID string,
	entry depsv1alpha1.ManagedResource,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	// entry.PendingDeletionSince is guaranteed non-nil here - reaching
	// this function at all requires it. Folded into the ID so a later,
	// separate episode never collides with an earlier one's snapshot.
	episodeID := strconv.FormatInt(entry.PendingDeletionSince.Unix(), 10)

	existing, existingFound := status.FindManagedResource(ledger, snapshotResourceType, entry.Name)
	attempt := 0
	if existingFound {
		if attempt = finalSnapshotAttempt(namespace, crName, entry.Name, episodeID, existing.ARN); attempt == 0 {
			return retireFinalSnapshot(ctx, awsClient, namespace, crName, crUID, entry.Name, ledger, "superseded by a newer episode", recordEvent)
		}
	}
	switch {
	case existingFound && existing.State == depsv1alpha1.ManagedResourceStateVerified:
		return ledger, nil
	case existingFound && existing.ObservedStatus != statusFailed:
		return pollFinalSnapshot(ctx, awsClient, entry.Name, existing, attempt, ledger, recordEvent)
	case existingFound && (attempt >= finalSnapshotAttempts ||
		existing.ObservedStatusSince != nil && time.Since(existing.ObservedStatusSince.Time) < finalSnapshotRetryAfter):
		return ledger, nil
	}

	instanceID, err := instanceIDFromARN(entry.ARN)
	if err != nil {
		return ledger, err
	}
	snapshotID := finalSnapshotID(namespace, crName, entry.Name, episodeID, attempt+1)
	_, createErr := awsClient.CreateDBSnapshot(ctx, &rds.CreateDBSnapshotInput{
		DBInstanceIdentifier: &instanceID,
		DBSnapshotIdentifier: &snapshotID,
		Tags:                 mapToTags(cloudctlaws.CreationTags(namespace, crName, crUID)),
	})
	var alreadyExists *types.DBSnapshotAlreadyExistsFault
	if createErr != nil && !errors.As(createErr, &alreadyExists) {
		return ledger, wrapAWSError(createErr, fmt.Sprintf("creating final snapshot for stuck instance %q", entry.Name))
	}
	status.UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{
		Type:           snapshotResourceType,
		Name:           entry.Name,
		ARN:            snapshotID,
		State:          depsv1alpha1.ManagedResourceStateCreating,
		DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
		CreatedAt:      metav1.Now(),
		// A snapshot of an encrypted instance is encrypted with the same
		// key, which has to outlive it.
		KMSKeyARN: entry.KMSKeyARN,
	})
	if recordEvent != nil {
		recordEvent("Normal", "FinalSnapshotCreating", fmt.Sprintf("Taking a final snapshot %q of stuck RDS instance %s before any manual deletion", snapshotID, entry.Name))
	}
	return ledger, nil
}

// pollFinalSnapshot records a final snapshot that has become available, or
// failed. A failure is reported once, when it is first seen.
func pollFinalSnapshot(
	ctx context.Context,
	awsClient rdsAPI,
	resourceName string,
	existing depsv1alpha1.ManagedResource,
	attempt int,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	describeOut, err := awsClient.DescribeDBSnapshots(ctx, &rds.DescribeDBSnapshotsInput{DBSnapshotIdentifier: &existing.ARN})
	if err != nil {
		return ledger, wrapAWSError(err, fmt.Sprintf("checking final snapshot %q", existing.ARN))
	}
	if len(describeOut.DBSnapshots) == 0 {
		return ledger, nil
	}

	updated := existing
	now := metav1.Now()
	switch aws.ToString(describeOut.DBSnapshots[0].Status) {
	case statusAvailable:
		updated.State = depsv1alpha1.ManagedResourceStateVerified
		updated.LastVerifiedAt = &now
		if recordEvent != nil {
			recordEvent("Normal", "FinalSnapshotReady", fmt.Sprintf("Final snapshot %q of stuck RDS instance %s is available", existing.ARN, resourceName))
		}
	case statusFailed:
		updated.ObservedStatus = statusFailed
		updated.ObservedStatusSince = &now
		next := fmt.Sprintf("another is taken in %s", finalSnapshotRetryAfter)
		if attempt >= finalSnapshotAttempts {
			next = "no more are taken; take one by hand before deleting the instance"
		}
		if recordEvent != nil {
			recordEvent("Warning", "FinalSnapshotFailed", fmt.Sprintf("Final snapshot %q of stuck RDS instance %s failed (attempt %d of %d): %s",
				existing.ARN, resourceName, attempt, finalSnapshotAttempts, next))
		}
	default:
		// still in progress - leave the ledger entry as Creating, checked
		// again next reconcile.
		return ledger, nil
	}
	status.UpsertManagedResource(&ledger, updated)
	return ledger, nil
}

// retireFinalSnapshot deletes a tracked final snapshot once it's no
// longer needed (superseded, or the instance is back in use) and drops
// its ledger entry. A no-op if nothing is tracked. One still mid-creation
// is left tracked and rechecked next pass rather than deleted early -
// DeleteDBSnapshot only works on an available snapshot, so a failed one is
// just forgotten. One taken of an instance that no longer exists is kept.
func retireFinalSnapshot(
	ctx context.Context,
	awsClient rdsAPI,
	namespace, crName, crUID string,
	resourceName string,
	ledger []depsv1alpha1.ManagedResource,
	why string,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	existing, existingFound := status.FindManagedResource(ledger, snapshotResourceType, resourceName)
	if !existingFound {
		return ledger, nil
	}

	describeOut, err := awsClient.DescribeDBSnapshots(ctx, &rds.DescribeDBSnapshotsInput{DBSnapshotIdentifier: &existing.ARN})
	if err != nil {
		return ledger, wrapAWSError(err, fmt.Sprintf("checking snapshot %q before retiring it", existing.ARN))
	}
	if len(describeOut.DBSnapshots) == 0 {
		status.RemoveManagedResource(&ledger, snapshotResourceType, resourceName)
		return ledger, nil
	}
	snapshot := describeOut.DBSnapshots[0]

	// The identifier is a deterministic name from the ledger, so it is
	// deleted only while it still carries this CR's ownership tags.
	if !cloudctlaws.IsOwnedBy(tagsToMap(snapshot.TagList), namespace, crName, crUID) {
		status.RemoveManagedResource(&ledger, snapshotResourceType, resourceName)
		if recordEvent != nil {
			recordEvent("Warning", "FinalSnapshotNotOwned", fmt.Sprintf("Snapshot %q is no longer tagged as owned by this CR - leaving it in place and no longer tracking it", existing.ARN))
		}
		return ledger, nil
	}

	if existing.State != depsv1alpha1.ManagedResourceStateVerified {
		switch aws.ToString(snapshot.Status) {
		case statusAvailable:
			// proceed to delete below
		case statusFailed:
			status.RemoveManagedResource(&ledger, snapshotResourceType, resourceName)
			return ledger, nil
		default:
			return ledger, nil // still creating - recheck next pass
		}
	}

	sameInstance, err := takenOfCurrentInstance(ctx, awsClient, namespace, crName, resourceName, snapshot)
	if err != nil {
		return ledger, err
	}
	if !sameInstance {
		return keepFinalSnapshot(ledger, existing, recordEvent), nil
	}

	if _, err := awsClient.DeleteDBSnapshot(ctx, &rds.DeleteDBSnapshotInput{DBSnapshotIdentifier: &existing.ARN}); err != nil {
		if _, ok := errors.AsType[*types.DBSnapshotNotFoundFault](err); !ok {
			return ledger, wrapAWSError(err, fmt.Sprintf("deleting retired snapshot %q", existing.ARN))
		}
	}
	status.RemoveManagedResource(&ledger, snapshotResourceType, resourceName)
	if recordEvent != nil {
		recordEvent("Normal", "FinalSnapshotRetired", fmt.Sprintf("Deleted final snapshot %q for %q - %s", existing.ARN, resourceName, why))
	}
	return ledger, nil
}

// takenOfCurrentInstance says whether the snapshot was taken of the instance
// that has the name now. The name outlives a database deleted by hand, and the
// snapshot of that one is its only copy.
func takenOfCurrentInstance(ctx context.Context, awsClient rdsAPI, namespace, crName, resourceName string, snapshot types.DBSnapshot) (bool, error) {
	instance, found, err := lookupInstance(ctx, awsClient, instanceIdentifier(namespace, crName, resourceName))
	if err != nil || !found {
		return false, err
	}
	source := aws.ToString(snapshot.DbiResourceId)
	return source != "" && source == aws.ToString(instance.DbiResourceId), nil
}

// keepFinalSnapshot moves the entry of a snapshot whose instance is gone to a
// name of its own. It keeps the snapshot's key, frees the name for the next
// episode, and checkOrphanedSnapshots drops it once the snapshot is deleted.
func keepFinalSnapshot(ledger []depsv1alpha1.ManagedResource, existing depsv1alpha1.ManagedResource, recordEvent status.EventRecorder) []depsv1alpha1.ManagedResource {
	status.RemoveManagedResource(&ledger, snapshotResourceType, existing.Name)
	kept := existing
	kept.Name = cloudctlaws.DerivedKey(existing.Name, existing.ARN)
	now := metav1.Now()
	kept.State = depsv1alpha1.ManagedResourceStateVerified
	kept.LastVerifiedAt = &now
	status.UpsertManagedResource(&ledger, kept)
	if recordEvent != nil {
		recordEvent("Warning", "FinalSnapshotKept", fmt.Sprintf(
			"Kept final snapshot %q: the RDS instance %s it was taken of no longer exists. Delete the snapshot by hand once it is not needed", existing.ARN, existing.Name))
	}
	return ledger
}

// verifyInstanceOwned reads the instance's ownership tags fresh. gone is
// true when the instance no longer exists, or another cluster took it over.
func verifyInstanceOwned(ctx context.Context, awsClient rdsAPI, namespace, crName, crUID string, entry depsv1alpha1.ManagedResource, recordEvent status.EventRecorder) (owned, gone bool, err error) {
	tagsOut, tErr := awsClient.ListTagsForResource(ctx, &rds.ListTagsForResourceInput{ResourceName: &entry.ARN})
	if tErr != nil {
		if _, ok := errors.AsType[*types.DBInstanceNotFoundFault](tErr); ok {
			return false, true, nil
		}
		return false, false, wrapAWSError(tErr, fmt.Sprintf("re-verifying ownership of instance %q", entry.Name))
	}
	tags := tagsToMap(tagsOut.TagList)
	if cloudctlaws.LeftToOtherCluster(recordEvent, tags, namespace, crName, "instance", entry.Name) {
		return false, true, nil
	}
	return cloudctlaws.IsOwnedBy(tags, namespace, crName, crUID), false, nil
}

// instanceIDFromARN extracts the instance identifier from a stored RDS
// instance ARN (arn:aws:rds:region:account:db:instance-id), so cleanup
// doesn't depend on spec context that may already be gone.
func instanceIDFromARN(arn string) (string, error) {
	idx := strings.LastIndex(arn, ":")
	if idx == -1 || idx == len(arn)-1 {
		return "", fmt.Errorf("unexpected instance ARN format: %s", arn)
	}
	return arn[idx+1:], nil
}

// relinquishIfStillTagged removes this operator's ownership tags from an
// instance whose deletionPolicy is Retain and is no longer declared.
// Idempotent - safe on every reconcile pass.
func relinquishIfStillTagged(ctx context.Context, awsClient rdsAPI, namespace, crName, crUID string, entry depsv1alpha1.ManagedResource, recordEvent status.EventRecorder) (relinquished, gone bool, err error) {
	tagsOut, tErr := awsClient.ListTagsForResource(ctx, &rds.ListTagsForResourceInput{ResourceName: &entry.ARN})
	if tErr != nil {
		if _, ok := errors.AsType[*types.DBInstanceNotFoundFault](tErr); ok {
			return false, true, nil // already gone, nothing to relinquish
		}
		return false, false, wrapAWSError(tErr, fmt.Sprintf("checking ownership tags on retained instance %q", entry.Name))
	}
	currentTags := tagsToMap(tagsOut.TagList)
	if !cloudctlaws.IsOwnedBy(currentTags, namespace, crName, crUID) {
		return false, false, nil // already relinquished, or never verified as ours
	}

	if released := cloudctlaws.ReleaseTags(ctx, namespace, crName, time.Now()); released != nil {
		if _, tagErr := awsClient.AddTagsToResource(ctx, &rds.AddTagsToResourceInput{ResourceName: &entry.ARN, Tags: mapToTags(released)}); tagErr != nil {
			cloudctlaws.ReleaseTagFailed(recordEvent, "instance", entry.Name, tagErr)
		}
	}
	if _, uErr := awsClient.RemoveTagsFromResource(ctx, &rds.RemoveTagsFromResourceInput{
		ResourceName: &entry.ARN,
		TagKeys:      cloudctlaws.OwnerTagKeys(),
	}); uErr != nil {
		return false, false, wrapAWSError(uErr, fmt.Sprintf("relinquishing ownership tag on retained instance %q", entry.Name))
	}
	return true, false, nil
}
