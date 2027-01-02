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
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"
	"github.com/aws/smithy-go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kms"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
)

// rdsAPI is the subset of the RDS client this package needs for the core
// instance lifecycle. Deliberately has no DeleteDBInstance - see
// cleanup.go for why Cleanup never calls it.
type rdsAPI interface {
	CreateDBInstance(ctx context.Context, in *rds.CreateDBInstanceInput, optFns ...func(*rds.Options)) (*rds.CreateDBInstanceOutput, error)
	ModifyDBInstance(ctx context.Context, in *rds.ModifyDBInstanceInput, optFns ...func(*rds.Options)) (*rds.ModifyDBInstanceOutput, error)
	DescribeDBInstances(ctx context.Context, in *rds.DescribeDBInstancesInput, optFns ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error)
	ListTagsForResource(ctx context.Context, in *rds.ListTagsForResourceInput, optFns ...func(*rds.Options)) (*rds.ListTagsForResourceOutput, error)
	AddTagsToResource(ctx context.Context, in *rds.AddTagsToResourceInput, optFns ...func(*rds.Options)) (*rds.AddTagsToResourceOutput, error)
	RemoveTagsFromResource(ctx context.Context, in *rds.RemoveTagsFromResourceInput, optFns ...func(*rds.Options)) (*rds.RemoveTagsFromResourceOutput, error)
	DescribeDBSubnetGroups(ctx context.Context, in *rds.DescribeDBSubnetGroupsInput, optFns ...func(*rds.Options)) (*rds.DescribeDBSubnetGroupsOutput, error)
	DescribeDBEngineVersions(ctx context.Context, in *rds.DescribeDBEngineVersionsInput, optFns ...func(*rds.Options)) (*rds.DescribeDBEngineVersionsOutput, error)
	CreateDBSnapshot(ctx context.Context, in *rds.CreateDBSnapshotInput, optFns ...func(*rds.Options)) (*rds.CreateDBSnapshotOutput, error)
	DescribeDBSnapshots(ctx context.Context, in *rds.DescribeDBSnapshotsInput, optFns ...func(*rds.Options)) (*rds.DescribeDBSnapshotsOutput, error)
	DeleteDBSnapshot(ctx context.Context, in *rds.DeleteDBSnapshotInput, optFns ...func(*rds.Options)) (*rds.DeleteDBSnapshotOutput, error)
}

const resourceType = "rds"

// masterUsername is fixed and project-chosen, not user-configurable - the
// app never needs to know or manage it, since it reads the full
// credential set (including this value) from the mirrored Secret rather
// than supplying its own.
const masterUsername = "cloudctl_admin"

// Values this package matches against AWS responses and inputs.
const (
	statusAvailable   = "available"
	statusCreating    = "creating"
	statusFailed      = "failed"
	statusStorageFull = "storage-full"
	enginePostgres    = "postgres"

	errCodeDependencyViolation        = "DependencyViolation"
	errCodeInvalidDBInstanceState     = "InvalidDBInstanceState"
	errCodeInvalidGroupDuplicate      = "InvalidGroup.Duplicate"
	errCodeInvalidGroupNotFound       = "InvalidGroup.NotFound"
	errCodeInvalidPermissionNotFound  = "InvalidPermission.NotFound"
	errCodeInvalidPermissionDuplicate = "InvalidPermission.Duplicate"
	errCodeDBSubnetGroupNotFound      = "DBSubnetGroupNotFoundFault"
)

// defaultBackupRetentionDays is AWS's own long-standing default retention
// window for automated backups, applied when backup.retentionDays is unset.
const defaultBackupRetentionDays = int32(7)

// ErrReplicationNotSupported is returned for any instance requesting
// replication. A cross-region read replica needs a client calling the RDS
// API in the destination region (CreateDBInstanceReadReplica has to run
// against that region's own endpoint, unlike S3's PutBucketReplication,
// which stays a same-region call referencing the destination bucket only
// by ARN) - this operator's Clients holds exactly one region for the
// whole controller process, the same single-region assumption that
// already blocks S3's own cross-region replication and DynamoDB Global
// Tables. Left unimplemented rather than half-built until there's a real
// design for multi-region client support, and surfaced as a hard,
// non-retryable error rather than silently ignored - retrying forever on
// a feature that can never succeed would look indistinguishable from a
// slow-but-working reconcile.
var ErrReplicationNotSupported = errors.New("replication is not implemented yet - it needs cross-region awsClient support this operator doesn't have")

type instanceOptions struct {
	deletionPolicy   depsv1alpha1.DeletionPolicy
	adopt            bool
	engine           string
	engineVersion    string
	instanceClass    string
	allocatedStorage int32
	// maxAllocatedStorage is the autoscaling ceiling, nil to leave
	// autoscaling alone.
	maxAllocatedStorage *int32
	applyImmediately    bool
	allowMajor          bool
	dbSubnetGroupName   string
	multiAZ             bool
	backupEnabled       bool
	backupRetentionDays int32
	kmsKeyARN           *string
	// encryptionOff is an explicit encryption: {enabled: false}; without
	// it, an instance with no key is encrypted with AWS's RDS key.
	encryptionOff      bool
	deletionProtection *bool
	securityGroupID    string
}

// Ensure reconciles every declared RDS instance against AWS, updating the
// ownership ledger as it goes. kmsClient is only ever touched when a
// resource actually declares encryption.enabled or encryption.kmsKeyRef -
// a CR that never uses either can pass nil. region/accountID are needed
// to construct this instance's dedicated security group's ARN ourselves,
// since EC2 never hands one back directly, unlike every other service
// this operator calls.
func Ensure(
	ctx context.Context,
	awsClient rdsAPI,
	kmsClient cloudctlaws.KMSClient,
	ec2Client cloudctlaws.EC2Client,
	k8sClient client.Client,
	namespace, crName, crUID, region, accountID string,
	spec *depsv1alpha1.RDSSpec,
	ledger []depsv1alpha1.ManagedResource,
	checkpoint status.Checkpoint,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	if spec == nil {
		return ledger, nil
	}

	e := &ensurer{
		awsClient: awsClient, kmsClient: kmsClient, ec2Client: ec2Client, k8sClient: k8sClient,
		namespace: namespace, crName: crName, crUID: crUID, region: region, accountID: accountID,
		checkpoint: checkpoint, recordEvent: recordEvent,
	}
	var firstErr error
	for _, r := range spec.Resources {
		var err error
		ledger, err = e.ensureResource(ctx, r, ledger)
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return ledger, firstErr
}

// ensurer carries what every instance in one Ensure pass shares.
type ensurer struct {
	awsClient   rdsAPI
	kmsClient   cloudctlaws.KMSClient
	ec2Client   cloudctlaws.EC2Client
	k8sClient   client.Client
	checkpoint  status.Checkpoint
	recordEvent status.EventRecorder

	namespace, crName, crUID, region, accountID string

	// The grants are listed once, on first use, and reused for every
	// instance in the pass.
	grants        []depsv1alpha1.RDSSubnetGroupGrant
	grantsErr     error
	grantsFetched bool
}

// ensureResource reconciles one declared instance. Its errors are final,
// already naming the instance, and the ledger returned is current even then.
func (e *ensurer) ensureResource(ctx context.Context, r depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
	if r.Replication != nil && r.Replication.Enabled {
		return ledger, &cloudctlaws.ReconcileError{Err: fmt.Errorf("instance %q: %w", r.Name, ErrReplicationNotSupported), Reason: reasons.NotSupported}
	}
	authorized, err := e.subnetGroupAuthorized(ctx, r)
	if err != nil {
		return ledger, err
	}
	if !authorized {
		return ledger, e.holdUnauthorized(ctx, r, ledger)
	}
	if err := checkAdoptable(ctx, e.awsClient, e.kmsClient, e.namespace, e.crName, r, ledger); err != nil {
		return ledger, fmt.Errorf("instance %q: %w", r.Name, err)
	}

	recordedSG, _ := status.FindManagedResource(ledger, podNetworkIdentityResourceType, instanceSecurityGroupLedgerName(r.Name))
	group, err := instanceSecurityGroup(ctx, e.awsClient, e.ec2Client, e.namespace, e.crName, e.crUID, r.Name, r.DBSubnetGroupName, e.region, e.accountID, r.Adopt, recordedSG.ARN)
	if err != nil {
		return ledger, fmt.Errorf("instance %q: security group: %w", r.Name, err)
	}
	ledger = recordInstanceSecurityGroup(ledger, r.Name, group.arn)

	// Consumers no longer shared with lose their rules whatever happens next.
	// New ones are let in only once the instance is known to be this CR's.
	port := portUnknown
	instance, found, lookupErr := lookupInstance(ctx, e.awsClient, instanceIdentifier(e.namespace, e.crName, r.Name))
	if lookupErr == nil {
		port = listenerPort(instance, found, r.Engine)
	}
	ingress, err := planIngress(ctx, e.k8sClient, group.id, group.ingress, port, e.namespace, e.crName, r.Name, r.SharedWith)
	if err == nil {
		err = ingress.revoke(ctx, e.ec2Client, e.recordEvent)
	}
	if err != nil {
		return ledger, fmt.Errorf("instance %q: security group: %w", r.Name, err)
	}
	if lookupErr != nil {
		return ledger, fmt.Errorf("instance %q: %w", r.Name, lookupErr)
	}

	opts := optionsFor(r, group.arn)
	ledger, err = e.resolveEncryptionKey(ctx, r, instance, found, &opts, ledger)
	if err != nil {
		return ledger, err
	}

	ledger, err = ensureInstance(ctx, e.awsClient, e.namespace, e.crName, e.crUID, r.Name, opts, ledger, e.recordEvent)
	if err != nil {
		err = fmt.Errorf("instance %q: %w", r.Name, err)
	}
	if _, held := trackedInstance(ledger, r.Name); held {
		if grantErr := ingress.grant(ctx, e.ec2Client); grantErr != nil {
			err = errors.Join(err, fmt.Errorf("instance %q: security group: %w", r.Name, grantErr))
		}
	}
	return ledger, err
}

// subnetGroupAuthorized reports whether an RDSSubnetGroupGrant hands the
// instance's subnet group to this namespace. A failed read of the grants is an
// error, never an answer.
func (e *ensurer) subnetGroupAuthorized(ctx context.Context, r depsv1alpha1.RDSInstanceSpec) (bool, error) {
	if !e.grantsFetched {
		e.grants, e.grantsErr = listSubnetGroupGrants(ctx, e.k8sClient)
		e.grantsFetched = true
	}
	if e.grantsErr != nil {
		return false, fmt.Errorf("instance %q: checking subnet group authorization: %w", r.Name, e.grantsErr)
	}
	return isAuthorizedByGrants(e.grants, e.namespace, r.DBSubnetGroupName), nil
}

// holdUnauthorized is what an instance gets when no grant covers its subnet
// group. Nothing is created or changed, so a new instance is never placed. One
// that already exists still has its network access narrowed: a consumer the
// owner has removed must not keep reaching the database because an admin
// withdrew the grant, and narrowing only ever removes access.
func (e *ensurer) holdUnauthorized(ctx context.Context, r depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource) error {
	notAuthorized := &cloudctlaws.ReconcileError{
		Err: fmt.Errorf("instance %q: namespace %q is not authorized to use DB subnet group %q - "+
			"a platform admin must create an RDSSubnetGroupGrant covering it", r.Name, e.namespace, r.DBSubnetGroupName),
		Retryable:     true,
		WakesOnChange: true,
	}
	if _, tracked := trackedInstance(ledger, r.Name); !tracked {
		return notAuthorized
	}
	recordedSG, _ := status.FindManagedResource(ledger, podNetworkIdentityResourceType, instanceSecurityGroupLedgerName(r.Name))
	if err := narrowInstanceIngress(ctx, e.ec2Client, e.k8sClient, e.namespace, e.crName, e.crUID, r.Name, r.SharedWith, recordedSG.ARN); err != nil {
		return errors.Join(notAuthorized, fmt.Errorf("instance %q: narrowing network access: %w", r.Name, err))
	}
	return notAuthorized
}

// optionsFor translates a declared instance into what the AWS calls need.
func optionsFor(r depsv1alpha1.RDSInstanceSpec, sgARN string) instanceOptions {
	opts := instanceOptions{
		deletionPolicy:      r.DeletionPolicy,
		adopt:               r.Adopt,
		engine:              r.Engine,
		engineVersion:       r.EngineVersion,
		instanceClass:       r.InstanceClass,
		allocatedStorage:    r.AllocatedStorage,
		maxAllocatedStorage: r.MaxAllocatedStorage,
		applyImmediately:    r.ApplyImmediately,
		allowMajor:          r.AllowMajorVersionUpgrade,
		dbSubnetGroupName:   r.DBSubnetGroupName,
		securityGroupID:     SecurityGroupIDFromARN(sgARN),
		encryptionOff:       r.Encryption != nil && !r.Encryption.Enabled && r.Encryption.KMSKeyRef == "",
		deletionProtection:  r.DeletionProtection,
	}
	if r.HighAvailability != nil {
		opts.multiAZ = r.HighAvailability.Enabled
	}
	opts.backupEnabled = r.Backup == nil || r.Backup.Enabled
	opts.backupRetentionDays = defaultBackupRetentionDays
	if r.Backup != nil && r.Backup.RetentionDays != nil {
		opts.backupRetentionDays = *r.Backup.RetentionDays
	}
	return opts
}

// resolveEncryptionKey sets the instance's key: a shared one from the
// ledger, or a dedicated one created for it. instance and found are what
// AWS has under the instance's name.
func (e *ensurer) resolveEncryptionKey(ctx context.Context, r depsv1alpha1.RDSInstanceSpec, instance types.DBInstance, found bool, opts *instanceOptions, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
	if r.Encryption == nil {
		return ledger, nil
	}
	if r.Encryption.KMSKeyRef != "" {
		arn, ok := kms.SharedKeyARN(ledger, r.Encryption.KMSKeyRef)
		if !ok {
			return ledger, &cloudctlaws.ReconcileError{
				Err: fmt.Errorf("instance %q: encryption.kmsKeyRef %q is not ready yet - declare it under kms.resources",
					r.Name, r.Encryption.KMSKeyRef),
				Retryable:     true,
				WakesOnChange: true,
			}
		}
		opts.kmsKeyARN = &arn
	}
	if r.Encryption.Enabled {
		if found && kms.DedicatedKeyWaitsForOwnership(ledger, resourceType, r.Name) {
			if err := checkInstanceOwnable(ctx, e.awsClient, e.namespace, e.crName, e.crUID, instance, r.Adopt); err != nil {
				return ledger, fmt.Errorf("instance %q: %w", r.Name, err)
			}
		}
		arn, updated, err := kms.EnsureDedicatedKey(ctx, e.kmsClient, e.namespace, e.crName, e.crUID, resourceType, r.Name, r.DeletionPolicy, ledger, e.checkpoint, e.recordEvent)
		if err != nil {
			return updated, fmt.Errorf("instance %q: encryption key: %w", r.Name, err)
		}
		ledger = updated
		opts.kmsKeyARN = &arn
	}
	return ledger, nil
}

// checkInstanceOwnable returns the refusal ensureInstanceOwnership would give
// an existing instance, or nil when it may be taken over.
func checkInstanceOwnable(ctx context.Context, awsClient rdsAPI, namespace, crName, crUID string, instance types.DBInstance, adopt bool) error {
	tagsOut, err := awsClient.ListTagsForResource(ctx, &rds.ListTagsForResourceInput{ResourceName: instance.DBInstanceArn})
	if err != nil {
		return wrapAWSError(err, "reading instance tags")
	}
	_, err = cloudctlaws.CheckExistingOwnership(ctx, "instance", aws.ToString(instance.DBInstanceIdentifier), tagsToMap(tagsOut.TagList), namespace, crName, crUID, adopt)
	return err
}

// listSubnetGroupGrants fetches every RDSSubnetGroupGrant (cluster-
// scoped) once - callers reuse the result across every resource in one
// Ensure pass rather than re-listing per resource, since the same grant
// set authorizes all of them.
func listSubnetGroupGrants(ctx context.Context, k8sClient client.Client) ([]depsv1alpha1.RDSSubnetGroupGrant, error) {
	var grants depsv1alpha1.RDSSubnetGroupGrantList
	if err := k8sClient.List(ctx, &grants); err != nil {
		return nil, err
	}
	return grants.Items, nil
}

// isAuthorizedByGrants checks grants for one covering dbSubnetGroupName
// that also lists namespace in allowedNamespaces. No grant covering this
// subnet group at all, or one that exists but doesn't list this
// namespace, both mean not authorized - there's no CR on the other end
// of this grant to default-trust the way sharedWith always has one.
func isAuthorizedByGrants(grants []depsv1alpha1.RDSSubnetGroupGrant, namespace, dbSubnetGroupName string) bool {
	for _, g := range grants {
		if g.Spec.DBSubnetGroupName != dbSubnetGroupName {
			continue
		}
		if slices.Contains(g.Spec.AllowedNamespaces, namespace) {
			return true
		}
	}
	return false
}

// ensureInstance records the AWS-reported status on the ledger entry on
// every path, including the retryable/failed ones that return early.
func ensureInstance(
	ctx context.Context,
	awsClient rdsAPI,
	namespace, crName, crUID, resourceName string,
	opts instanceOptions,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	var observed string
	ledger, err := ensureInstanceObserving(ctx, awsClient, namespace, crName, crUID, resourceName, opts, ledger, recordEvent, &observed)
	recordObservedStatus(&ledger, resourceName, observed)
	return ledger, err
}

func ensureInstanceObserving(
	ctx context.Context,
	awsClient rdsAPI,
	namespace, crName, crUID, resourceName string,
	opts instanceOptions,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
	observed *string,
) ([]depsv1alpha1.ManagedResource, error) {
	instanceID := instanceIdentifier(namespace, crName, resourceName)

	instance, found, err := lookupInstance(ctx, awsClient, instanceID)
	if err != nil {
		return ledger, err
	}
	if !found {
		return ensureMissingInstance(ctx, awsClient, namespace, crName, crUID, instanceID, resourceName, opts, ledger, recordEvent, observed)
	}

	instanceStatus := aws.ToString(instance.DBInstanceStatus)
	*observed = instanceStatus
	instanceARN := aws.ToString(instance.DBInstanceArn)
	existingBeforeCheck, existingBeforeCheckFound := status.FindManagedResource(ledger, resourceType, resourceName)

	// Ownership is verified (or re-verified past the trust window) before
	// the status check below, not after - tags are set atomically on
	// CreateDBInstance, so they're queryable the instant the instance
	// exists, regardless of its provisioning status. Checking this first
	// means a foreign instance, or one owned by a different CR, is
	// reported immediately instead of only after waiting out the entire
	// "still creating" or "still modifying" window to learn the real
	// problem was never going to resolve on its own.
	needsOwnershipCheck := !existingBeforeCheckFound || status.NeedsRevalidation(existingBeforeCheck)
	if needsOwnershipCheck {
		if err := ensureInstanceOwnership(ctx, awsClient, namespace, crName, crUID, instanceID, instanceARN, opts.adopt, recordEvent); err != nil {
			return letGoIfTakenOver(ledger, existingBeforeCheck, existingBeforeCheckFound, err), err
		}
	}

	if err := checkTrackedImmutables(instance, instanceID, opts, existingBeforeCheck, existingBeforeCheckFound); err != nil {
		return ledger, err
	}
	if instanceStatus == statusStorageFull {
		return ledger, growFullStorage(ctx, awsClient, instanceID, instanceARN, instance, opts, recordEvent)
	}

	servingOnly, err := checkInstanceStatus(instanceID, instanceStatus)
	if err != nil {
		return ledger, err
	}

	warnIfPublic(instance, instanceARN, recordEvent)

	// Re-asserted every pass, independent of the ownership trust window.
	if !servingOnly {
		if err := reconcileInstanceAttributes(ctx, awsClient, instanceID, instanceARN, instance, opts, recordEvent); err != nil {
			return ledger, err
		}
	}

	if !needsOwnershipCheck {
		updated := existingBeforeCheck
		updated.DeletionPolicy = opts.deletionPolicy
		status.UpsertManagedResource(&ledger, updated)
		return ledger, nil
	}

	if recordEvent != nil && existingBeforeCheckFound && existingBeforeCheck.State == depsv1alpha1.ManagedResourceStateCreating {
		recordEvent("Normal", "InstanceAvailable", fmt.Sprintf("RDS instance %s is now available", instanceARN))
	}

	return recordVerified(ledger, resourceName, instanceARN, opts.deletionPolicy), nil
}

// checkTrackedImmutables refuses an instance the ledger tracks whose engine,
// subnet group or encryption differ from the spec. The CRD forbids editing
// them, but removing a Delete-policy entry and adding it back passes that
// rule while the instance is still tracked, since it is never deleted.
func checkTrackedImmutables(instance types.DBInstance, instanceID string, opts instanceOptions, existing depsv1alpha1.ManagedResource, tracked bool) error {
	if !tracked || existing.State == depsv1alpha1.ManagedResourceStateRelinquished {
		return nil
	}
	return checkImmutableSettings(instance, instanceID, opts)
}

// lookupInstance describes the instance, reporting whether AWS has it.
func lookupInstance(ctx context.Context, awsClient rdsAPI, instanceID string) (instance types.DBInstance, found bool, err error) {
	out, err := describeDBInstanceCached(ctx, awsClient, instanceID)
	if _, ok := errors.AsType[*types.DBInstanceNotFoundFault](err); ok {
		return types.DBInstance{}, false, nil
	}
	if err != nil {
		return types.DBInstance{}, false, wrapAWSError(err, "looking up instance")
	}
	if len(out.DBInstances) == 0 {
		return types.DBInstance{}, false, nil
	}
	return out.DBInstances[0], true, nil
}

// ensureMissingInstance creates an instance AWS doesn't have. Creation only
// ever happens for an instance this CR has never had. One the ledger knows
// but AWS no longer has was deleted out-of-band, and a replacement would be
// an empty database reported Ready.
func ensureMissingInstance(
	ctx context.Context,
	awsClient rdsAPI,
	namespace, crName, crUID, instanceID, resourceName string,
	opts instanceOptions,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
	observed *string,
) ([]depsv1alpha1.ManagedResource, error) {
	if entry, found := trackedInstance(ledger, resourceName); found {
		return ledger, instanceMissingError(entry, instanceID, recordEvent)
	}
	created, err := createInstance(ctx, awsClient, namespace, crName, crUID, instanceID, resourceName, opts, ledger, recordEvent)
	if err == nil {
		*observed = statusCreating
	}
	return created, err
}

// checkInstanceStatus says whether an instance in this status can be worked
// on. Only a few statuses are known-terminal or known-serving; anything
// unrecognized is retried rather than assumed ready, since RDS's status set
// is large and open-ended (unlike DynamoDB's). servingOnly is an instance
// still serving connections while AWS limits modifications.
func checkInstanceStatus(instanceID, instanceStatus string) (servingOnly bool, err error) {
	switch instanceStatus {
	case statusFailed:
		return false, &cloudctlaws.ReconcileError{
			Err:    fmt.Errorf("instance %q entered status %q - this requires manual investigation, not an automatic retry", instanceID, instanceStatus),
			Reason: reasons.InstanceStatus(instanceStatus),
		}
	case statusAvailable:
		return false, nil
	case "backing-up", "storage-optimization":
		return true, nil
	default:
		return false, &cloudctlaws.ReconcileError{
			Err:       fmt.Errorf("instance %q is still %s", instanceID, instanceStatus),
			Retryable: true,
			Reason:    reasons.InstanceStatus(instanceStatus),
		}
	}
}

// listenerPort is the port the instance listens on, so the rules open the port
// consumers are told to connect to. An adopted instance may use any port.
func listenerPort(instance types.DBInstance, found bool, engine string) int32 {
	if found && instance.Endpoint != nil && aws.ToInt32(instance.Endpoint.Port) > 0 {
		return *instance.Endpoint.Port
	}
	return enginePort(engine)
}

// growFullStorage sends the one change that gets an instance out of
// storage-full, more storage, and sends it at once: in the maintenance window
// would leave the database refusing writes until then. Nothing else is
// changed while it is full. The instance stays not ready until AWS reports
// another status.
func growFullStorage(ctx context.Context, awsClient rdsAPI, instanceID, instanceARN string, instance types.DBInstance, opts instanceOptions, recordEvent status.EventRecorder) error {
	full := func(err error) error {
		return &cloudctlaws.ReconcileError{Err: err, Retryable: true, Reason: reasons.InstanceStatus(statusStorageFull)}
	}
	actual := aws.ToInt32(instance.AllocatedStorage)
	target := opts.allocatedStorage
	// A larger increase already waiting for the maintenance window is applied
	// as it is, never lowered.
	pending := instance.PendingModifiedValues
	if pending != nil && aws.ToInt32(pending.AllocatedStorage) > target {
		target = *pending.AllocatedStorage
	}
	if target <= actual {
		return full(fmt.Errorf("instance %q is storage-full: raise allocatedStorage above %d GiB to grow it", instanceID, actual))
	}
	modify := &rds.ModifyDBInstanceInput{
		DBInstanceIdentifier: &instanceID,
		AllocatedStorage:     &target,
		ApplyImmediately:     aws.Bool(true),
	}
	withProvisionedIops(modify, instance)
	if _, err := awsClient.ModifyDBInstance(ctx, modify); err != nil {
		return wrapAWSError(err, fmt.Sprintf("growing the storage of storage-full instance %q", instanceID))
	}
	if recordEvent != nil {
		msg := fmt.Sprintf("RDS instance %s is storage-full; growing its storage from %d to %d GiB now", instanceARN, actual, target)
		if pending != nil {
			msg += ", which also applies its other pending changes now"
		}
		recordEvent("Warning", "StorageFullGrowing", msg)
	}
	return full(fmt.Errorf("instance %q is storage-full; growing its storage to %d GiB", instanceID, target))
}

// warnIfPublic reports a publicly accessible instance. Reported, not
// reverted: a public flag may be someone's deliberate change, and this
// operator's security group is the only access it controls.
func warnIfPublic(instance types.DBInstance, instanceARN string, recordEvent status.EventRecorder) {
	if aws.ToBool(instance.PubliclyAccessible) && recordEvent != nil {
		recordEvent("Warning", "InstancePubliclyAccessible", fmt.Sprintf("RDS instance %s is publicly accessible; this operator creates instances as private and never changes the setting - turn it off in AWS if unintended", instanceARN))
	}
}

func createInstance(
	ctx context.Context,
	awsClient rdsAPI,
	namespace, crName, crUID, instanceID, resourceName string,
	opts instanceOptions,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	input := &rds.CreateDBInstanceInput{
		DBInstanceIdentifier:     &instanceID,
		Engine:                   &opts.engine,
		EngineVersion:            &opts.engineVersion,
		DBInstanceClass:          &opts.instanceClass,
		AllocatedStorage:         &opts.allocatedStorage,
		DBSubnetGroupName:        &opts.dbSubnetGroupName,
		VpcSecurityGroupIds:      []string{opts.securityGroupID},
		MasterUsername:           aws.String(masterUsername),
		ManageMasterUserPassword: aws.Bool(true),
		// Set explicitly: AWS defaults to public in a default VPC.
		PubliclyAccessible: aws.Bool(false),
		MultiAZ:            aws.Bool(opts.multiAZ),
		// Snapshots outlive the instance, and the owner tags are what say
		// whose they were.
		CopyTagsToSnapshot:  aws.Bool(true),
		MaxAllocatedStorage: opts.maxAllocatedStorage,
		// The API's own default is gp2, whose baseline on a small volume is
		// a fraction of gp3's at about the same price. Only a new instance
		// gets it; an existing or adopted one keeps the storage it has.
		StorageType: aws.String("gp3"),
		Tags:        mapToTags(cloudctlaws.CreationTags(namespace, crName, crUID)),
	}
	if opts.backupEnabled {
		input.BackupRetentionPeriod = aws.Int32(opts.backupRetentionDays)
	} else {
		input.BackupRetentionPeriod = aws.Int32(0)
	}
	switch {
	case opts.kmsKeyARN != nil:
		input.StorageEncrypted = aws.Bool(true)
		input.KmsKeyId = opts.kmsKeyARN
	case !opts.encryptionOff:
		// Encryption can't be added later, so it is on unless the spec
		// opts out; with no key named, RDS uses its own managed key.
		input.StorageEncrypted = aws.Bool(true)
	}
	input.DeletionProtection = aws.Bool(opts.deletionProtection == nil || *opts.deletionProtection)

	createOut, err := awsClient.CreateDBInstance(ctx, input)
	if err != nil {
		return ledger, wrapAWSError(err, "creating instance")
	}
	instanceARN := aws.ToString(createOut.DBInstance.DBInstanceArn)
	if recordEvent != nil {
		recordEvent("Normal", "InstanceCreating", fmt.Sprintf("Creating RDS instance %s (waiting for available)", instanceARN))
	}

	// A new instance, so nothing an old entry under this name recorded, its
	// key above all, applies to it.
	status.RemoveManagedResource(&ledger, resourceType, resourceName)
	now := metav1.Now()
	status.UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{
		Type:           resourceType,
		Name:           resourceName,
		ARN:            instanceARN,
		State:          depsv1alpha1.ManagedResourceStateCreating,
		DeletionPolicy: opts.deletionPolicy,
		CreatedAt:      now,
	})

	return ledger, nil
}

func reconcileInstanceAttributes(ctx context.Context, awsClient rdsAPI, instanceID, instanceARN string, instance types.DBInstance, opts instanceOptions, recordEvent status.EventRecorder) error {
	modify := &rds.ModifyDBInstanceInput{DBInstanceIdentifier: &instanceID}
	cur := effectiveAttributes(instance)

	otherChange := reconcileSizing(modify, cur, opts)
	otherChange = reconcileBackupRetention(modify, cur, opts, instanceARN, recordEvent) || otherChange
	storageGrowth := reconcileStorage(modify, instance, cur, opts, instanceARN, recordEvent)
	// A version that can't be sent holds back nothing else: storage growth
	// above all may be urgent. It is reported once the rest is sent.
	upgrade, versionErr := reconcileEngineVersion(ctx, awsClient, modify, cur, opts)
	otherChange = otherChange || upgrade

	groups, groupMissing := withSecurityGroup(instance, opts.securityGroupID)
	if groupMissing {
		modify.VpcSecurityGroupIds = groups
	}

	protectionChange := reconcileDeletionProtection(modify, instance, instanceARN, opts, recordEvent)
	settingChange := reconcileCopyTags(modify, instance, opts)
	settingChange = reconcileAutoscaling(modify, instance, opts) || settingChange

	if !storageGrowth && !otherChange && !groupMissing && !protectionChange && !settingChange {
		return versionErr
	}
	return errors.Join(sendModify(ctx, awsClient, modify, instance, instanceARN, opts, storageGrowth, otherChange, recordEvent), versionErr)
}

// reconcileSizing sets the instance class and Multi-AZ, and reports whether
// either differs.
func reconcileSizing(modify *rds.ModifyDBInstanceInput, cur instanceAttributes, opts instanceOptions) (changed bool) {
	if cur.instanceClass != opts.instanceClass {
		modify.DBInstanceClass = &opts.instanceClass
		changed = true
	}
	if cur.multiAZ != opts.multiAZ {
		modify.MultiAZ = aws.Bool(opts.multiAZ)
		changed = true
	}
	return changed
}

// reconcileBackupRetention only ever raises retention: setting it to 0
// deletes the instance's automated backups, and lowering it deletes the
// older ones.
func reconcileBackupRetention(modify *rds.ModifyDBInstanceInput, cur instanceAttributes, opts instanceOptions, instanceARN string, recordEvent status.EventRecorder) (changed bool) {
	desired := int32(0)
	if opts.backupEnabled {
		desired = opts.backupRetentionDays
	}
	switch {
	case cur.backupRetention < desired:
		modify.BackupRetentionPeriod = aws.Int32(desired)
		return true
	case cur.backupRetention > 0 && !opts.backupEnabled && recordEvent != nil:
		recordEvent("Warning", "BackupsLeftEnabled", fmt.Sprintf("RDS instance %s has automated backups but its spec disables them; not turning them off, since that deletes the existing backups - disable them in AWS if intended", instanceARN))
	}
	return false
}

// reconcileStorage sends storage growth only: AWS rejects a decrease
// outright. A smaller spec still gets here, when the instance has grown on
// its own or the entry was removed and added back, and is reported.
func reconcileStorage(modify *rds.ModifyDBInstanceInput, instance types.DBInstance, cur instanceAttributes, opts instanceOptions, instanceARN string, recordEvent status.EventRecorder) (growth bool) {
	if !autoscalingMayHaveGrown(instance, cur.allocatedStorage) {
		reportStorageLargerThanSpec(instanceARN, cur.allocatedStorage, opts.allocatedStorage, recordEvent)
	}
	if opts.allocatedStorage <= cur.allocatedStorage {
		return false
	}
	modify.AllocatedStorage = &opts.allocatedStorage
	withProvisionedIops(modify, instance)
	return true
}

// withProvisionedIops adds the instance's Iops, which a provisioned-IOPS
// volume requires alongside a storage change.
func withProvisionedIops(modify *rds.ModifyDBInstanceInput, instance types.DBInstance) {
	if st := aws.ToString(instance.StorageType); (st == "io1" || st == "io2") && instance.Iops != nil {
		modify.Iops = instance.Iops
	}
}

// reconcileEngineVersion asks for a newer engine version, refusing a major
// one the spec hasn't allowed.
func reconcileEngineVersion(ctx context.Context, awsClient rdsAPI, modify *rds.ModifyDBInstanceInput, cur instanceAttributes, opts instanceOptions) (changed bool, err error) {
	upgrade, major, err := engineVersionUpgrade(ctx, awsClient, opts.engine, cur.engineVersion, opts.engineVersion)
	if err != nil || !upgrade {
		return false, err
	}
	if major && !opts.allowMajor {
		return false, fmt.Errorf("engineVersion %q is a major upgrade from %s - set allowMajorVersionUpgrade: true to allow it", opts.engineVersion, cur.engineVersion)
	}
	modify.EngineVersion = &opts.engineVersion
	if major {
		modify.AllowMajorVersionUpgrade = aws.Bool(true)
	}
	return true, nil
}

// sendModify applies the changes. An immediate modify also applies every
// change already pending, so changes default to the weekly maintenance
// window. Storage growth alone causes no downtime and is often urgent, so it
// goes at once - but only when nothing else is pending for it to drag along.
func sendModify(ctx context.Context, awsClient rdsAPI, modify *rds.ModifyDBInstanceInput, instance types.DBInstance, instanceARN string, opts instanceOptions, storageGrowth, otherChange bool, recordEvent status.EventRecorder) error {
	growthOnly := storageGrowth && !otherChange && instance.PendingModifiedValues == nil
	immediate := opts.applyImmediately || growthOnly
	modify.ApplyImmediately = aws.Bool(immediate)
	if _, err := awsClient.ModifyDBInstance(ctx, modify); err != nil {
		return wrapAWSError(err, "updating instance attributes")
	}
	if (storageGrowth || otherChange) && !immediate && recordEvent != nil {
		recordEvent("Normal", "ChangeDeferred", fmt.Sprintf("Changes to RDS instance %s will apply in its next maintenance window (set applyImmediately to apply now)", instanceARN))
	}
	return nil
}

// reconcileDeletionProtection keeps deletion protection in line with the
// spec, on by default, for an instance this operator created. An adopted
// instance's own setting is only changed when the spec sets it, and only
// reported otherwise. The change applies at once, with no maintenance
// window or downtime.
func reconcileDeletionProtection(modify *rds.ModifyDBInstanceInput, instance types.DBInstance, instanceARN string, opts instanceOptions, recordEvent status.EventRecorder) bool {
	have := aws.ToBool(instance.DeletionProtection)
	if opts.adopt && opts.deletionProtection == nil {
		if !have && recordEvent != nil {
			recordEvent("Warning", "DeletionProtectionOff", fmt.Sprintf("Adopted RDS instance %s has deletion protection off; the operator leaves an adopted instance's setting alone unless deletionProtection is set in its spec", instanceARN))
		}
		return false
	}
	want := opts.deletionProtection == nil || *opts.deletionProtection
	if have == want {
		return false
	}
	modify.DeletionProtection = aws.Bool(want)
	if want && recordEvent != nil {
		recordEvent("Warning", "DeletionProtectionEnabled", fmt.Sprintf("Turned on deletion protection for RDS instance %s; set deletionProtection: false to allow deleting it", instanceARN))
	}
	return true
}

// reconcileCopyTags keeps tag copying to snapshots on for an instance this
// operator created. An adopted instance's own setting is left alone. The
// change applies at once, without downtime.
func reconcileCopyTags(modify *rds.ModifyDBInstanceInput, instance types.DBInstance, opts instanceOptions) bool {
	if opts.adopt || aws.ToBool(instance.CopyTagsToSnapshot) {
		return false
	}
	modify.CopyTagsToSnapshot = aws.Bool(true)
	return true
}

// reconcileAutoscaling sets the storage autoscaling ceiling when the spec
// names one. Without one the instance's own setting is not touched. The
// change applies at once, without downtime.
func reconcileAutoscaling(modify *rds.ModifyDBInstanceInput, instance types.DBInstance, opts instanceOptions) bool {
	if opts.maxAllocatedStorage == nil || aws.ToInt32(instance.MaxAllocatedStorage) == *opts.maxAllocatedStorage {
		return false
	}
	modify.MaxAllocatedStorage = opts.maxAllocatedStorage
	return true
}

// withSecurityGroup returns the instance's current security groups plus
// groupID, and whether groupID was missing. Existing groups are kept: an
// adopted instance's own connectivity must not be replaced.
func withSecurityGroup(instance types.DBInstance, groupID string) (groups []string, missing bool) {
	missing = true
	for _, m := range instance.VpcSecurityGroups {
		if aws.ToString(m.Status) == "removing" {
			continue
		}
		id := aws.ToString(m.VpcSecurityGroupId)
		groups = append(groups, id)
		if id == groupID {
			missing = false
		}
	}
	if missing {
		groups = append(groups, groupID)
	}
	return groups, missing
}

type instanceAttributes struct {
	instanceClass    string
	engineVersion    string
	multiAZ          bool
	backupRetention  int32
	allocatedStorage int32
}

// effectiveAttributes is the instance's attributes once every change AWS
// has already accepted lands, so a modify still in flight isn't re-sent.
func effectiveAttributes(instance types.DBInstance) instanceAttributes {
	attrs := instanceAttributes{
		instanceClass:    aws.ToString(instance.DBInstanceClass),
		engineVersion:    aws.ToString(instance.EngineVersion),
		multiAZ:          aws.ToBool(instance.MultiAZ),
		backupRetention:  aws.ToInt32(instance.BackupRetentionPeriod),
		allocatedStorage: aws.ToInt32(instance.AllocatedStorage),
	}
	pending := instance.PendingModifiedValues
	if pending == nil {
		return attrs
	}
	if pending.DBInstanceClass != nil {
		attrs.instanceClass = *pending.DBInstanceClass
	}
	if pending.EngineVersion != nil {
		attrs.engineVersion = *pending.EngineVersion
	}
	if pending.MultiAZ != nil {
		attrs.multiAZ = *pending.MultiAZ
	}
	if pending.BackupRetentionPeriod != nil {
		attrs.backupRetention = *pending.BackupRetentionPeriod
	}
	if pending.AllocatedStorage != nil {
		attrs.allocatedStorage = *pending.AllocatedStorage
	}
	return attrs
}

// creationVisibilityGrace is how long a just-created instance may be absent
// from DescribeDBInstances before that is treated as it having been deleted.
const creationVisibilityGrace = 5 * time.Minute

func instanceMissingError(entry depsv1alpha1.ManagedResource, instanceID string, recordEvent status.EventRecorder) error {
	if entry.State == depsv1alpha1.ManagedResourceStateCreating && time.Since(entry.CreatedAt.Time) < creationVisibilityGrace {
		return &cloudctlaws.ReconcileError{
			Err:       fmt.Errorf("instance %q was just created and is not visible yet", instanceID),
			Retryable: true,
		}
	}
	if recordEvent != nil {
		recordEvent("Warning", "InstanceMissing", fmt.Sprintf("RDS instance %s no longer exists in AWS and will not be recreated", entry.ARN))
	}
	return &cloudctlaws.ReconcileError{
		Err: fmt.Errorf("RDS instance %q (%s) no longer exists in AWS: it was deleted out-of-band, and this operator will not create an empty "+
			"replacement. Restore it under the same identifier from a snapshot or point-in-time backup and set adopt: true, "+
			"or remove it from spec and add it again to start fresh", instanceID, entry.ARN),
		Reason: reasons.InstanceMissing,
	}
}

// recordObservedStatus stamps the ledger entry with the AWS-reported
// status. The timestamp moves only when the value changes, so steady
// polling never rewrites status.
func recordObservedStatus(ledger *[]depsv1alpha1.ManagedResource, resourceName, observed string) {
	if observed == "" {
		return
	}
	entry, found := status.FindManagedResource(*ledger, resourceType, resourceName)
	if !found || entry.ObservedStatus == observed {
		return
	}
	now := metav1.Now()
	entry.ObservedStatus = observed
	entry.ObservedStatusSince = &now
	status.UpsertManagedResource(ledger, entry)
}

// recordVerified keeps what Cleanup recorded on the entry, so a pending
// deletion is still there for Cleanup to cancel.
func recordVerified(ledger []depsv1alpha1.ManagedResource, ledgerName, arn string, deletionPolicy depsv1alpha1.DeletionPolicy) []depsv1alpha1.ManagedResource {
	now := metav1.Now()
	entry := depsv1alpha1.ManagedResource{
		Type: resourceType, Name: ledgerName, ARN: arn,
		State: depsv1alpha1.ManagedResourceStateVerified, DeletionPolicy: deletionPolicy,
		CreatedAt: now, LastVerifiedAt: &now,
	}
	if existing, existingFound := status.FindManagedResource(ledger, resourceType, ledgerName); existingFound {
		entry.ObservedStatus = existing.ObservedStatus
		entry.ObservedStatusSince = existing.ObservedStatusSince
	}
	status.KeepRecorded(ledger, &entry)
	status.UpsertManagedResource(&ledger, entry)
	return ledger
}

func mapToTags(m map[string]string) []types.Tag {
	tags := make([]types.Tag, 0, len(m))
	for k, v := range m {
		tags = append(tags, types.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return tags
}

func tagsToMap(tags []types.Tag) map[string]string {
	m := make(map[string]string, len(tags))
	for _, t := range tags {
		if t.Key != nil && t.Value != nil {
			m[*t.Key] = *t.Value
		}
	}
	return m
}

func wrapAWSError(err error, errContext string) error {
	if err == nil {
		return nil
	}
	return &cloudctlaws.ReconcileError{
		Err:       fmt.Errorf("%s: %w", errContext, err),
		Retryable: cloudctlaws.IsRetryable(err) || isInTransitionError(err),
	}
}

// isInTransitionError reports AWS rejecting a call because the instance or
// snapshot is mid-operation. RDS can keep reporting "available" for a few
// seconds after accepting a change, so this clears on its own.
func isInTransitionError(err error) bool {
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.ErrorCode() {
	case errCodeInvalidDBInstanceState, "InvalidDBSnapshotState":
		return true
	}
	return false
}

// trackedInstance returns the ledger entry of an instance this operator is
// still responsible for. A relinquished one is not: it is no longer checked
// against AWS, so its absence says nothing about this CR's data.
func trackedInstance(ledger []depsv1alpha1.ManagedResource, resourceName string) (depsv1alpha1.ManagedResource, bool) {
	return status.FindHeldResource(ledger, resourceType, resourceName)
}

// takenOverError is a refusal because the instance's tags name another owner,
// not because they are missing.
type takenOverError struct{ error }

func (e *takenOverError) Unwrap() error { return e.error }

// letGoIfTakenOver marks a tracked instance whose tags now name another owner
// as relinquished, so its password stops being mirrored and no consumer is let
// in, until its tags are this CR's again. Missing tags are left as they are:
// tags removed by mistake shouldn't cut the app off.
func letGoIfTakenOver(ledger []depsv1alpha1.ManagedResource, entry depsv1alpha1.ManagedResource, found bool, err error) []depsv1alpha1.ManagedResource {
	if _, taken := errors.AsType[*takenOverError](err); !taken || !found || entry.State == depsv1alpha1.ManagedResourceStateRelinquished {
		return ledger
	}
	status.UpsertManagedResource(&ledger, status.Relinquished(entry))
	return ledger
}

// ensureInstanceOwnership refuses an instance tagged for another CR, or for
// an earlier owner this CR wasn't told to take over from, tags an untagged one
// when adopt is set, and claims its own for this cluster.
func ensureInstanceOwnership(ctx context.Context, awsClient rdsAPI, namespace, crName, crUID, instanceID, instanceARN string, adopt bool, recordEvent status.EventRecorder) error {
	tagsOut, tErr := awsClient.ListTagsForResource(ctx, &rds.ListTagsForResourceInput{ResourceName: &instanceARN})
	if tErr != nil {
		return wrapAWSError(tErr, "reading instance tags")
	}
	currentTags := tagsToMap(tagsOut.TagList)

	if !cloudctlaws.IsClaimedBy(currentTags, namespace, crName, crUID) {
		how, err := cloudctlaws.CheckExistingOwnership(ctx, "instance", instanceID, currentTags, namespace, crName, crUID, adopt)
		if _, hasOwner := currentTags[cloudctlaws.OwnerTagKey]; err != nil && hasOwner {
			return &takenOverError{err}
		}
		if err != nil {
			return err
		}

		merged := cloudctlaws.ClaimTags(currentTags, namespace, crName, crUID)
		if _, tagErr := awsClient.AddTagsToResource(ctx, &rds.AddTagsToResourceInput{
			ResourceName: &instanceARN,
			Tags:         mapToTags(merged),
		}); tagErr != nil {
			return wrapAWSError(tagErr, "adopting instance (tagging)")
		}
		if cloudctlaws.HasReleaseTags(currentTags) {
			if _, untagErr := awsClient.RemoveTagsFromResource(ctx, &rds.RemoveTagsFromResourceInput{ResourceName: &instanceARN, TagKeys: cloudctlaws.ReleasedTagKeys()}); untagErr != nil {
				cloudctlaws.ReleaseTagFailed(recordEvent, "instance", instanceID, untagErr)
			}
		}
		if recordEvent != nil {
			switch how {
			case cloudctlaws.Transferred:
				recordEvent("Normal", cloudctlaws.EventOwnershipTransferred, fmt.Sprintf("Took over RDS instance %s from a previous owner", instanceARN))
			case cloudctlaws.Adopted:
				recordEvent("Normal", "InstanceAdopted", fmt.Sprintf("Adopted existing RDS instance %s under management", instanceARN))
			case cloudctlaws.Claimed:
				// Only this cluster's tag was added.
			}
		}
	}
	return nil
}

// reasons.ImmutableSettingChanged marks a tracked instance whose spec asks for
// an engine, subnet group or storage encryption it can't have.

func checkImmutableSettings(instance types.DBInstance, instanceID string, opts instanceOptions) error {
	actualSubnetGroup := ""
	if instance.DBSubnetGroup != nil {
		actualSubnetGroup = aws.ToString(instance.DBSubnetGroup.DBSubnetGroupName)
	}
	var changed []string
	if actual := aws.ToString(instance.Engine); actual != opts.engine {
		changed = append(changed, fmt.Sprintf("engine is %s (spec: %s)", actual, opts.engine))
	}
	if actualSubnetGroup != opts.dbSubnetGroupName {
		changed = append(changed, fmt.Sprintf("dbSubnetGroupName is %s (spec: %s)", orNone(actualSubnetGroup), opts.dbSubnetGroupName))
	}
	if encrypted := aws.ToBool(instance.StorageEncrypted); encrypted == opts.encryptionOff {
		changed = append(changed, fmt.Sprintf("storage encryption is %v (spec: %v)", encrypted, !opts.encryptionOff))
	} else if actual := aws.ToString(instance.KmsKeyId); opts.kmsKeyARN != nil && encrypted && actual != *opts.kmsKeyARN {
		changed = append(changed, fmt.Sprintf("its storage is encrypted with KMS key %s (spec: %s)", actual, *opts.kmsKeyARN))
	}
	if len(changed) == 0 {
		return nil
	}
	return &cloudctlaws.ReconcileError{
		Err:    fmt.Errorf("instance %q can't change: %s; set them back, or move the data to a new entry", instanceID, strings.Join(changed, "; ")),
		Reason: reasons.ImmutableSettingChanged,
	}
}

// autoscalingMayHaveGrown is true for an instance with autoscaling on whose
// size is within its ceiling: RDS made it bigger than the spec, so the
// difference is expected.
func autoscalingMayHaveGrown(instance types.DBInstance, actual int32) bool {
	limit := aws.ToInt32(instance.MaxAllocatedStorage)
	return limit > 0 && actual <= limit
}

func reportStorageLargerThanSpec(instanceARN string, actual, want int32, recordEvent status.EventRecorder) {
	if want >= actual || recordEvent == nil {
		return
	}
	recordEvent("Warning", "StorageLargerThanSpec", fmt.Sprintf("RDS instance %s has %d GiB but its spec says %d; the operator never shrinks storage - raise the spec to match", instanceARN, actual, want))
}

// instanceIdentifier is the DB instance identifier for a key.
func instanceIdentifier(namespace, crName, key string) string {
	return cloudctlaws.DBInstanceIdentifier(namespace, crName, key)
}

// CheckLedgerEntry refuses an instance entry whose ARN is not the instance
// this CR would have.
func CheckLedgerEntry(id cloudctlaws.Identity, namespace, crName string, entry depsv1alpha1.ManagedResource) error {
	want := id.RegionalARN("rds", "db:"+instanceIdentifier(namespace, crName, entry.Name))
	return cloudctlaws.CheckLedgerARN(entry.Type, entry.Name, entry.ARN, want)
}

// CheckSecurityGroupEntry refuses a security group entry outside this account
// and region. Its ID is AWS's, so whose group it is is checked by its tags
// where it is used.
func CheckSecurityGroupEntry(id cloudctlaws.Identity, _, _ string, entry depsv1alpha1.ManagedResource) error {
	return cloudctlaws.CheckLedgerARNPrefix(entry.Type, entry.Name, entry.ARN, id.RegionalARN("ec2", "security-group/sg-"))
}

// CheckSnapshotEntry accepts any final-snapshot entry: its ID holds when the
// deletion started, which can't be read back, and the snapshot's tags are
// checked before it is retired.
func CheckSnapshotEntry(cloudctlaws.Identity, string, string, depsv1alpha1.ManagedResource) error {
	return nil
}

// SecurityGroupOwnedBy reads a security group's tags and reports whether it is
// this CR's. found is false when the group no longer exists.
func SecurityGroupOwnedBy(ctx context.Context, ec2Client cloudctlaws.EC2Client, groupARN, namespace, crName, crUID string) (owned, found bool, err error) {
	out, err := ec2Client.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{GroupIds: []string{SecurityGroupIDFromARN(groupARN)}})
	if isGroupNotFound(err) {
		return false, false, nil
	}
	if err != nil {
		return false, true, wrapAWSError(err, "reading a security group's tags to check whose it is")
	}
	if len(out.SecurityGroups) == 0 {
		return false, false, nil
	}
	return cloudctlaws.OwnedOrTransferable(ctx, ec2TagsToMap(out.SecurityGroups[0].Tags), namespace, crName, crUID), true, nil
}
