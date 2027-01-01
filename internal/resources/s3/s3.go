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

package s3

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kms"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// s3API is the subset of the S3 client this package needs. Stays private
// here until a second real consumer (controller-level envtest fakes)
// needs to substitute a fake here too.
type s3API interface {
	HeadBucket(ctx context.Context, in *s3sdk.HeadBucketInput, optFns ...func(*s3sdk.Options)) (*s3sdk.HeadBucketOutput, error)
	CreateBucket(ctx context.Context, in *s3sdk.CreateBucketInput, optFns ...func(*s3sdk.Options)) (*s3sdk.CreateBucketOutput, error)
	DeleteBucket(ctx context.Context, in *s3sdk.DeleteBucketInput, optFns ...func(*s3sdk.Options)) (*s3sdk.DeleteBucketOutput, error)
	GetBucketTagging(ctx context.Context, in *s3sdk.GetBucketTaggingInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketTaggingOutput, error)
	PutBucketTagging(ctx context.Context, in *s3sdk.PutBucketTaggingInput, optFns ...func(*s3sdk.Options)) (*s3sdk.PutBucketTaggingOutput, error)
	PutBucketVersioning(ctx context.Context, in *s3sdk.PutBucketVersioningInput, optFns ...func(*s3sdk.Options)) (*s3sdk.PutBucketVersioningOutput, error)
	GetBucketVersioning(ctx context.Context, in *s3sdk.GetBucketVersioningInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketVersioningOutput, error)
	GetBucketLifecycleConfiguration(ctx context.Context, in *s3sdk.GetBucketLifecycleConfigurationInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketLifecycleConfigurationOutput, error)
	PutBucketLifecycleConfiguration(ctx context.Context, in *s3sdk.PutBucketLifecycleConfigurationInput, optFns ...func(*s3sdk.Options)) (*s3sdk.PutBucketLifecycleConfigurationOutput, error)
	DeleteBucketLifecycle(ctx context.Context, in *s3sdk.DeleteBucketLifecycleInput, optFns ...func(*s3sdk.Options)) (*s3sdk.DeleteBucketLifecycleOutput, error)
	ListObjectVersions(ctx context.Context, in *s3sdk.ListObjectVersionsInput, optFns ...func(*s3sdk.Options)) (*s3sdk.ListObjectVersionsOutput, error)
	DeleteObjects(ctx context.Context, in *s3sdk.DeleteObjectsInput, optFns ...func(*s3sdk.Options)) (*s3sdk.DeleteObjectsOutput, error)
	ListMultipartUploads(ctx context.Context, in *s3sdk.ListMultipartUploadsInput, optFns ...func(*s3sdk.Options)) (*s3sdk.ListMultipartUploadsOutput, error)
	AbortMultipartUpload(ctx context.Context, in *s3sdk.AbortMultipartUploadInput, optFns ...func(*s3sdk.Options)) (*s3sdk.AbortMultipartUploadOutput, error)
	GetBucketEncryption(ctx context.Context, in *s3sdk.GetBucketEncryptionInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketEncryptionOutput, error)
	PutBucketEncryption(ctx context.Context, in *s3sdk.PutBucketEncryptionInput, optFns ...func(*s3sdk.Options)) (*s3sdk.PutBucketEncryptionOutput, error)
	GetBucketPolicy(ctx context.Context, in *s3sdk.GetBucketPolicyInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketPolicyOutput, error)
	PutBucketPolicy(ctx context.Context, in *s3sdk.PutBucketPolicyInput, optFns ...func(*s3sdk.Options)) (*s3sdk.PutBucketPolicyOutput, error)
	DeleteBucketPolicy(ctx context.Context, in *s3sdk.DeleteBucketPolicyInput, optFns ...func(*s3sdk.Options)) (*s3sdk.DeleteBucketPolicyOutput, error)
	GetBucketWebsite(ctx context.Context, in *s3sdk.GetBucketWebsiteInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketWebsiteOutput, error)
	GetBucketPolicyStatus(ctx context.Context, in *s3sdk.GetBucketPolicyStatusInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketPolicyStatusOutput, error)
	GetPublicAccessBlock(ctx context.Context, in *s3sdk.GetPublicAccessBlockInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetPublicAccessBlockOutput, error)
	GetBucketAcl(ctx context.Context, in *s3sdk.GetBucketAclInput, optFns ...func(*s3sdk.Options)) (*s3sdk.GetBucketAclOutput, error)
}

const resourceType = "s3"

type bucketOptions struct {
	deletionPolicy       depsv1alpha1.DeletionPolicy
	force, adopt         bool
	backupEnabled        bool
	replicationRequested bool
	versioningOverride   *bool
	lifecycleOverride    []depsv1alpha1.S3LifecycleRule
	lifecycleOverrideSet bool
	// appliedLifecycleRuleIDs are the rules the ledger says were applied
	// from lifecycleOverride.
	appliedLifecycleRuleIDs []string
	kmsKeyARN               *string
	// checkAdoptedKey vets the key an existing bucket is encrypted with
	// before it is adopted; nil skips the check.
	checkAdoptedKey func(ctx context.Context, currentKey string) error
}

// bucketName derives the actual AWS bucket name. Unlike SQS/SNS/DynamoDB,
// S3 bucket names are unique across every AWS account globally, not just
// this one, so the deterministic namespace-crName-key scheme alone has a
// real chance of colliding with an unrelated AWS customer's bucket. A short
// hash of this account's own ID (already globally unique to us) is always
// appended — not just on overflow — to stay effectively unique to this
// account while remaining fully deterministic (no persisted random state
// needed to recompute it, which the ownership/ledger model depends on).
const s3NameMaxLen = 63

// regionUSEast1 is the one region that rejects an explicit LocationConstraint.
const regionUSEast1 = "us-east-1"
const accountHashLen = 8

func bucketName(namespace, crName, resourceKey, accountID string) string {
	base := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleS3, namespace, crName, resourceType, resourceKey, s3NameMaxLen-accountHashLen-1)
	sum := sha256.Sum256([]byte(accountID))
	return fmt.Sprintf("%s-%s", base, hex.EncodeToString(sum[:])[:accountHashLen])
}

// Ensure reconciles every declared S3 bucket against AWS, updating the
// ownership ledger as it goes. kmsClient is only ever touched when a
// resource actually declares encryption.enabled — a CR that never uses it
// can pass nil.
func Ensure(
	ctx context.Context,
	awsClient s3API,
	kmsClient cloudctlaws.KMSClient,
	k8sClient client.Client,
	namespace, crName, crUID, region, accountID string,
	spec *depsv1alpha1.S3Spec,
	ledger []depsv1alpha1.ManagedResource,
	checkpoint status.Checkpoint,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	if spec == nil {
		return ledger, nil
	}

	var firstErr error
	for _, b := range spec.Resources {
		opts := bucketOptions{
			deletionPolicy: b.DeletionPolicy,
			force:          b.Force,
			adopt:          b.Adopt,
		}
		if b.Backup != nil {
			opts.backupEnabled = b.Backup.Enabled
		}
		if b.Replication != nil {
			opts.replicationRequested = b.Replication.Enabled
		}
		if b.Overrides != nil {
			opts.versioningOverride = b.Overrides.VersioningEnabled
			if b.Overrides.LifecycleRules != nil {
				opts.lifecycleOverride = b.Overrides.LifecycleRules
				opts.lifecycleOverrideSet = true
			}
		}
		var keyErr error
		opts.kmsKeyARN, ledger, keyErr = resolveBucketKey(ctx, awsClient, kmsClient, namespace, crName, crUID, accountID, b, ledger, checkpoint, recordEvent)
		if keyErr != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("bucket %q: %w", b.Name, keyErr)
			}
			continue
		}

		opts.checkAdoptedKey = kms.AdoptedKeyCheck(kmsClient, opts.kmsKeyARN)

		var err error
		ledger, err = ensureBucket(ctx, awsClient, namespace, crName, crUID, region, accountID, b.Name, opts, ledger, recordEvent)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("bucket %q: %w", b.Name, err)
		}
	}
	return ledger, firstErr
}

// resolveBucketKey returns the key the bucket is encrypted with: a shared one
// from the ledger, or a dedicated one created for it. The ledger returned is
// current even on error.
func resolveBucketKey(
	ctx context.Context,
	awsClient s3API,
	kmsClient cloudctlaws.KMSClient,
	namespace, crName, crUID, accountID string,
	b depsv1alpha1.S3BucketSpec,
	ledger []depsv1alpha1.ManagedResource,
	checkpoint status.Checkpoint,
	recordEvent status.EventRecorder,
) (*string, []depsv1alpha1.ManagedResource, error) {
	if b.Encryption == nil {
		return nil, ledger, nil
	}
	var kmsKeyARN *string
	if b.Encryption.KMSKeyRef != "" {
		arn, ok := kms.SharedKeyARN(ledger, b.Encryption.KMSKeyRef)
		if !ok {
			return nil, ledger, &cloudctlaws.ReconcileError{
				Err:           fmt.Errorf("encryption.kmsKeyRef %q is not ready yet - declare it under kms.resources", b.Encryption.KMSKeyRef),
				Retryable:     true,
				WakesOnChange: true,
			}
		}
		kmsKeyARN = &arn
	}
	if b.Encryption.Enabled {
		if kms.DedicatedKeyWaitsForOwnership(ledger, resourceType, b.Name) {
			if err := checkBucketOwnable(ctx, awsClient, namespace, crName, crUID, bucketName(namespace, crName, b.Name, accountID), b.Adopt); err != nil {
				return nil, ledger, err
			}
		}
		arn, updated, err := kms.EnsureDedicatedKey(ctx, kmsClient, namespace, crName, crUID, resourceType, b.Name, b.DeletionPolicy, ledger, checkpoint, recordEvent)
		if err != nil {
			return nil, updated, fmt.Errorf("encryption key: %w", err)
		}
		ledger = updated
		kmsKeyARN = &arn
	}
	return kmsKeyARN, ledger, nil
}

// checkBucketOwnable returns the refusal ensureBucket would give an existing
// bucket, or nil when the bucket is missing or may be taken over.
func checkBucketOwnable(ctx context.Context, awsClient s3API, namespace, crName, crUID, bucket string, adopt bool) error {
	tags, err := readBucketTags(ctx, awsClient, bucket)
	if isNotFoundError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = cloudctlaws.CheckExistingOwnership(ctx, "bucket", bucket, tags, namespace, crName, crUID, adopt)
	return err
}

// ErrReplicationNotSupported is returned for any bucket requesting
// replication. Cross-region replication needs a bucket and IAM role in a
// different region — this operator's Clients holds exactly one region for
// the whole controller process, the same single-region assumption that
// currently blocks DynamoDB Global Tables. Left unimplemented rather than
// half-built until there's a real design for multi-region client support.
var ErrReplicationNotSupported = errors.New("replication is not implemented yet - it needs cross-region awsClient support this operator doesn't have")

func ensureBucket(
	ctx context.Context,
	awsClient s3API,
	namespace, crName, crUID, region, accountID, resourceName string,
	opts bucketOptions,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	if opts.replicationRequested {
		return ledger, &cloudctlaws.ReconcileError{Err: ErrReplicationNotSupported, Reason: reasons.NotSupported}
	}

	bucket := bucketName(namespace, crName, resourceName, accountID)
	bucketArn := cloudctlaws.ARN("s3", "", "", bucket)

	existing, existingFound := status.FindManagedResource(ledger, resourceType, resourceName)
	// A bucket that was let go counts as any other existing bucket.
	if existingFound && existing.State != depsv1alpha1.ManagedResourceStateRelinquished {
		opts.appliedLifecycleRuleIDs = existing.LifecycleRuleIDs
	}
	if existingFound && !status.NeedsRevalidation(existing) {
		trustedLedger, present, trustErr := ensureWithinTrust(ctx, awsClient, bucket, existing, opts, ledger, recordEvent)
		if trustErr != nil || present {
			return trustedLedger, trustErr
		}
		// The bucket is gone; the full path below recreates it.
		ledger = trustedLedger
	}

	if err := createBucketIfMissing(ctx, awsClient, namespace, crName, crUID, region, bucket, recordEvent); err != nil {
		return ledger, err
	}

	// Whether just created above (already tagged as ours) or pre-existing,
	// both paths converge here: read current tags, and either confirm
	// ownership or decide whether adopting a foreign bucket is justified.
	currentTags, err := readBucketTags(ctx, awsClient, bucket)
	if err != nil {
		return ledger, err
	}

	if !cloudctlaws.IsClaimedBy(currentTags, namespace, crName, crUID) {
		if err := adoptBucket(ctx, awsClient, namespace, crName, crUID, bucket, currentTags, opts, recordEvent); err != nil {
			return ledger, err
		}
	}

	if err := reconcileBucketAttributes(ctx, awsClient, bucket, opts); err != nil {
		return ledger, wrapAWSError(err, "reconciling bucket attributes")
	}
	pending := existing.PendingDeletionSince != nil
	if err := reconcileTransportSecurity(ctx, awsClient, bucket, pending, recordEvent); err != nil {
		return ledger, err
	}
	warnIfPublic(ctx, awsClient, bucket, recordEvent)

	// Last, so that nothing can fail between applying rules and recording
	// their IDs: an unrecorded rule would outlive its spec entry.
	if err := reconcileLifecycle(ctx, awsClient, bucket, opts, recordEvent); err != nil {
		return ledger, wrapAWSError(err, "reconciling bucket attributes")
	}
	return recordVerified(ledger, resourceName, bucketArn, opts), nil
}

// ensureWithinTrust handles a bucket whose ownership was verified recently.
// Existence and ownership (HeadBucket + GetBucketTagging) are not re-checked,
// but attribute drift correction is a different concern and still runs every
// reconcile regardless of the trust window - versioning and lifecycle are
// always evaluated, so unlike SQS there's no legitimate case where this whole
// round trip could be skipped outright. Local-only fields (deletionPolicy/
// force) can still change from a spec edit with no AWS call needed, so those
// are refreshed against the cached entry; LastVerifiedAt stays as it was
// until the window actually expires and a real ownership check runs again.
// present is false when the bucket no longer exists, and the caller
// recreates it.
func ensureWithinTrust(
	ctx context.Context,
	awsClient s3API,
	bucket string,
	existing depsv1alpha1.ManagedResource,
	opts bucketOptions,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) (updatedLedger []depsv1alpha1.ManagedResource, present bool, err error) {
	updated := existing
	updated.DeletionPolicy = opts.deletionPolicy
	updated.Force = opts.force
	status.UpsertManagedResource(&ledger, updated)

	// A bucket deleted out-of-band must not stay reported Ready until
	// the window lapses: this already reads the bucket every pass, so a
	// missing one is recreated by the full path.
	attrErr := reconcileBucketAttributes(ctx, awsClient, bucket, opts)
	if attrErr == nil {
		attrErr = reconcileLifecycle(ctx, awsClient, bucket, opts, recordEvent)
	}
	switch {
	case attrErr != nil && isNotFoundError(attrErr):
		if recordEvent != nil {
			recordEvent("Warning", "BucketMissing", fmt.Sprintf("S3 bucket %s no longer exists in AWS; recreating it", bucket))
		}
		return ledger, false, nil
	case attrErr != nil:
		return ledger, false, wrapAWSError(attrErr, "reconciling bucket attributes")
	}
	updated.LifecycleRuleIDs = opts.lifecycleRuleIDs()
	status.UpsertManagedResource(&ledger, updated)
	return ledger, true, nil
}

// createBucketIfMissing creates the bucket, already tagged as this CR's,
// unless it exists.
func createBucketIfMissing(
	ctx context.Context,
	awsClient s3API,
	namespace, crName, crUID, region, bucket string,
	recordEvent status.EventRecorder,
) error {
	_, err := awsClient.HeadBucket(ctx, &s3sdk.HeadBucketInput{
		Bucket: &bucket,
	})
	if err == nil {
		return nil
	}
	if !isNotFoundError(err) {
		return wrapAWSError(err, "checking bucket existence")
	}

	input := &s3sdk.CreateBucketInput{
		Bucket: &bucket,
		CreateBucketConfiguration: &types.CreateBucketConfiguration{
			Tags: mapToTags(cloudctlaws.CreationTags(namespace, crName, crUID)),
		},
	}
	if region != regionUSEast1 {
		// us-east-1 is the one region where an explicit
		// LocationConstraint is rejected - Tags alone on
		// CreateBucketConfiguration is fine there.
		input.CreateBucketConfiguration.LocationConstraint = types.BucketLocationConstraint(region)
	}
	_, cErr := awsClient.CreateBucket(ctx, input)
	// S3 can report a bucket created moments ago as missing. It exists and
	// is in this account; the tag check that follows decides whose it is.
	if _, owned := errors.AsType[*types.BucketAlreadyOwnedByYou](cErr); owned {
		return nil
	}
	if cErr != nil {
		return wrapAWSError(cErr, "creating bucket")
	}
	if recordEvent != nil {
		recordEvent("Normal", "BucketCreated", fmt.Sprintf("Created S3 bucket %s", bucket))
	}
	return nil
}

// readBucketTags returns the bucket's tags. A bucket with none at all is not
// an error: there is nothing to preserve.
func readBucketTags(ctx context.Context, awsClient s3API, bucket string) (map[string]string, error) {
	tagsOut, err := awsClient.GetBucketTagging(ctx, &s3sdk.GetBucketTaggingInput{Bucket: &bucket})
	if err == nil {
		return tagsToMap(tagsOut.TagSet), nil
	}
	if isNoSuchTagSet(err) {
		return map[string]string{}, nil
	}
	return nil, wrapAWSError(err, "reading bucket tags")
}

// adoptBucket brings an existing bucket not tagged as this CR's under
// management, once the ownership rules allow it.
func adoptBucket(
	ctx context.Context,
	awsClient s3API,
	namespace, crName, crUID, bucket string,
	currentTags map[string]string,
	opts bucketOptions,
	recordEvent status.EventRecorder,
) error {
	how, ownErr := cloudctlaws.CheckExistingOwnership(ctx, "bucket", bucket, currentTags, namespace, crName, crUID, opts.adopt)
	if ownErr != nil {
		return ownErr
	}
	if opts.checkAdoptedKey != nil && how != cloudctlaws.Claimed {
		currentKey, keyErr := bucketKMSKey(ctx, awsClient, bucket)
		if keyErr != nil {
			return keyErr
		}
		if err := opts.checkAdoptedKey(ctx, currentKey); err != nil {
			return fmt.Errorf("bucket %q can't be adopted: %w", bucket, err)
		}
		if want := aws.ToString(opts.kmsKeyARN); want != "" && !sameKey(currentKey, want) && recordEvent != nil {
			recordEvent("Normal", "BucketExistingObjectsKeepTheirEncryption", fmt.Sprintf(
				"Adopted S3 bucket %s: new objects use KMS key %s; objects already in it keep their current encryption until they are rewritten", bucket, want))
		}
	}

	merged := cloudctlaws.WithoutReleaseTags(cloudctlaws.ClaimTags(currentTags, namespace, crName, crUID))
	if _, tagErr := awsClient.PutBucketTagging(ctx, &s3sdk.PutBucketTaggingInput{
		Bucket:  &bucket,
		Tagging: &types.Tagging{TagSet: mapToTags(merged)},
	}); tagErr != nil {
		return wrapAWSError(tagErr, "tagging bucket")
	}
	if recordEvent != nil {
		switch how {
		case cloudctlaws.Transferred:
			recordEvent("Normal", cloudctlaws.EventOwnershipTransferred, fmt.Sprintf("Took over S3 bucket %s from a previous owner", bucket))
		case cloudctlaws.Adopted:
			recordEvent("Normal", "BucketAdopted", fmt.Sprintf("Adopted existing S3 bucket %s under management", bucket))
		case cloudctlaws.Claimed:
			// Only this cluster's tag was added.
		}
	}
	return nil
}

// reconcileBucketAttributes corrects drift on versioning and encryption,
// writing only when AWS differs from the desired state.
func reconcileBucketAttributes(ctx context.Context, awsClient s3API, bucket string, opts bucketOptions) error {
	if err := reconcileVersioning(ctx, awsClient, bucket, opts); err != nil {
		return err
	}
	return reconcileEncryption(ctx, awsClient, bucket, opts)
}

// reconcileVersioning turns versioning on when the spec asks for it, and
// suspends it only when the spec says so explicitly. A spec that is merely
// silent leaves it alone: something else may have turned it on (AWS Backup for
// S3 requires it), and suspending it would leave that backup plan failing.
func reconcileVersioning(ctx context.Context, awsClient s3API, bucket string, opts bucketOptions) error {
	desiredVersioning := opts.backupEnabled
	explicit := opts.versioningOverride != nil
	if explicit {
		desiredVersioning = *opts.versioningOverride
	}

	current, err := awsClient.GetBucketVersioning(ctx, &s3sdk.GetBucketVersioningInput{
		Bucket: &bucket,
	})
	if err != nil {
		return fmt.Errorf("reading versioning status: %w", err)
	}
	enabled := current.Status == types.BucketVersioningStatusEnabled
	if enabled == desiredVersioning || (enabled && !explicit) {
		return nil
	}
	versioningStatus := types.BucketVersioningStatusSuspended
	if desiredVersioning {
		versioningStatus = types.BucketVersioningStatusEnabled
	}
	if _, err := awsClient.PutBucketVersioning(ctx, &s3sdk.PutBucketVersioningInput{
		Bucket:                  &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{Status: versioningStatus},
	}); err != nil {
		return fmt.Errorf("correcting versioning: %w", err)
	}
	return nil
}

// reconcileEncryption only ever corrects the "enable, or point at a
// different key" direction - same accepted gap as every other resource
// type's encryption drift correction: removing encryption from spec doesn't
// proactively revert an already-encrypted bucket back to the default SSE-S3
// key.
func reconcileEncryption(ctx context.Context, awsClient s3API, bucket string, opts bucketOptions) error {
	if opts.kmsKeyARN == nil {
		return nil
	}
	currentKeyARN, bucketKeyEnabled, err := currentBucketEncryption(ctx, awsClient, bucket)
	if err != nil {
		return err
	}
	// Without a Bucket Key, S3 calls KMS for every object read and write,
	// which is billed and counts against the account's KMS rate quota.
	if currentKeyARN == *opts.kmsKeyARN && bucketKeyEnabled {
		return nil
	}
	if _, err := awsClient.PutBucketEncryption(ctx, &s3sdk.PutBucketEncryptionInput{
		Bucket: &bucket,
		ServerSideEncryptionConfiguration: &types.ServerSideEncryptionConfiguration{
			Rules: []types.ServerSideEncryptionRule{
				{
					ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{
						SSEAlgorithm:   types.ServerSideEncryptionAwsKms,
						KMSMasterKeyID: opts.kmsKeyARN,
					},
					BucketKeyEnabled: aws.Bool(true),
				},
			},
		},
	}); err != nil {
		return fmt.Errorf("correcting server-side encryption key: %w", err)
	}
	return nil
}

// currentBucketEncryption returns the KMS key the bucket encrypts with by
// default, and whether it uses a Bucket Key. Both are zero for a bucket with
// no KMS default.
func currentBucketEncryption(ctx context.Context, awsClient s3API, bucket string) (keyARN string, bucketKeyEnabled bool, err error) {
	encOut, encErr := awsClient.GetBucketEncryption(ctx, &s3sdk.GetBucketEncryptionInput{Bucket: &bucket})
	if encErr != nil && !isServerSideEncryptionConfigurationNotFound(encErr) {
		return "", false, fmt.Errorf("reading encryption configuration: %w", encErr)
	}
	if encOut == nil || encOut.ServerSideEncryptionConfiguration == nil {
		return "", false, nil
	}
	for _, rule := range encOut.ServerSideEncryptionConfiguration.Rules {
		if rule.ApplyServerSideEncryptionByDefault != nil && rule.ApplyServerSideEncryptionByDefault.KMSMasterKeyID != nil {
			return *rule.ApplyServerSideEncryptionByDefault.KMSMasterKeyID, aws.ToBool(rule.BucketKeyEnabled), nil
		}
	}
	return "", false, nil
}

// reconcileLifecycle makes the spec's lifecycle rules the bucket's whole set.
// When the spec has none, only the operator's own rules change.
func reconcileLifecycle(ctx context.Context, awsClient s3API, bucket string, opts bucketOptions, recordEvent status.EventRecorder) error {
	currentOut, err := awsClient.GetBucketLifecycleConfiguration(ctx, &s3sdk.GetBucketLifecycleConfigurationInput{Bucket: &bucket})
	switch {
	case err == nil:
	case isNoSuchLifecycleConfiguration(err):
		currentOut = &s3sdk.GetBucketLifecycleConfigurationOutput{}
	default:
		return fmt.Errorf("reading lifecycle policy: %w", err)
	}

	kept, managed := splitLifecycleRules(currentOut.Rules, opts)
	desired := buildLifecycleRules(desiredLifecycleRules(opts, kept, managed))
	// kept is left out of the comparison: its rules can use settings that
	// never compare as equal.
	if lifecycleRulesMatch(managed, desired) {
		return nil
	}

	if rules := slices.Concat(kept, desired); len(rules) > 0 {
		_, err = awsClient.PutBucketLifecycleConfiguration(ctx, &s3sdk.PutBucketLifecycleConfigurationInput{
			Bucket:                 &bucket,
			LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: rules},
			// Leaving it out resets it, which changes what kept rules do.
			TransitionDefaultMinimumObjectSize: currentOut.TransitionDefaultMinimumObjectSize,
		})
		if err != nil {
			return fmt.Errorf("setting lifecycle policy: %w", err)
		}
	} else if _, err = awsClient.DeleteBucketLifecycle(ctx, &s3sdk.DeleteBucketLifecycleInput{Bucket: &bucket}); err != nil && !isNotFoundError(err) {
		return fmt.Errorf("removing lifecycle policy: %w", err)
	}

	if replaced := replacedLifecycleRules(managed, desired, opts); len(replaced) > 0 && recordEvent != nil {
		recordEvent("Warning", "BucketLifecycleRulesReplaced", fmt.Sprintf(
			"S3 bucket %s: overrides.lifecycleRules removed or replaced %d rule(s) the operator didn't add: %s", bucket, len(replaced), strings.Join(replaced, ", ")))
	}
	return nil
}

// splitLifecycleRules separates the rules to leave alone from the ones to
// bring in line with the spec, which is all of them when it lists any.
func splitLifecycleRules(current []types.LifecycleRule, opts bucketOptions) (kept, managed []types.LifecycleRule) {
	if opts.lifecycleOverrideSet {
		return nil, current
	}
	for _, r := range current {
		if opts.addedLifecycleRule(r) {
			managed = append(managed, r)
		} else {
			kept = append(kept, r)
		}
	}
	return kept, managed
}

// addedLifecycleRule reports whether the operator put this rule on the bucket.
func (o bucketOptions) addedLifecycleRule(r types.LifecycleRule) bool {
	id := aws.ToString(r.ID)
	return id == defaultLifecycleRuleID || slices.Contains(o.appliedLifecycleRuleIDs, id)
}

// lifecycleRuleIDs are the rule IDs to record once the spec is applied. The
// default rule's fixed ID needs no record.
func (o bucketOptions) lifecycleRuleIDs() []string {
	ids := make([]string, 0, len(o.lifecycleOverride))
	for _, r := range o.lifecycleOverride {
		ids = append(ids, r.ID)
	}
	return ids
}

// replacedLifecycleRules lists the rules the operator didn't add that aren't
// in desired as they were.
func replacedLifecycleRules(managed, desired []types.LifecycleRule, opts bucketOptions) []string {
	var ids []string
	for _, r := range managed {
		unchanged := slices.ContainsFunc(desired, func(d types.LifecycleRule) bool {
			return lifecycleRulesMatch([]types.LifecycleRule{r}, []types.LifecycleRule{d})
		})
		if !unchanged && !opts.addedLifecycleRule(r) {
			ids = append(ids, aws.ToString(r.ID))
		}
	}
	return ids
}

func isNoSuchLifecycleConfiguration(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchLifecycleConfiguration"
}

// lifecycleRulesMatch reports whether current already equals desired. A
// current rule using anything this operator never sets counts as a
// mismatch, so a false "equal" can't skip a needed write.
func lifecycleRulesMatch(current, desired []types.LifecycleRule) bool {
	if len(current) != len(desired) {
		return false
	}
	want := make(map[string]string, len(desired))
	for _, r := range desired {
		fp, ok := lifecycleRuleFingerprint(r)
		if !ok {
			return false
		}
		want[aws.ToString(r.ID)] = fp
	}
	for _, r := range current {
		fp, ok := lifecycleRuleFingerprint(r)
		if !ok || want[aws.ToString(r.ID)] != fp {
			return false
		}
	}
	return true
}

func lifecycleRuleFingerprint(r types.LifecycleRule) (string, bool) {
	if r.AbortIncompleteMultipartUpload != nil || len(r.NoncurrentVersionTransitions) > 0 || len(r.Transitions) > 1 || aws.ToString(r.Prefix) != "" { //nolint:staticcheck // a rule using the legacy prefix is never one we wrote
		return "", false
	}
	prefix := ""
	if f := r.Filter; f != nil {
		if f.And != nil || f.Tag != nil || f.ObjectSizeGreaterThan != nil || f.ObjectSizeLessThan != nil {
			return "", false
		}
		prefix = aws.ToString(f.Prefix)
	}
	var transition string
	if len(r.Transitions) == 1 {
		t := r.Transitions[0]
		if t.Date != nil {
			return "", false
		}
		transition = fmt.Sprintf("%d/%s", aws.ToInt32(t.Days), t.StorageClass)
	}
	var expiration int32
	if e := r.Expiration; e != nil {
		if e.Date != nil || e.ExpiredObjectDeleteMarker != nil {
			return "", false
		}
		expiration = aws.ToInt32(e.Days)
	}
	var noncurrent int32
	if n := r.NoncurrentVersionExpiration; n != nil {
		if n.NewerNoncurrentVersions != nil {
			return "", false
		}
		noncurrent = aws.ToInt32(n.NoncurrentDays)
	}
	return fmt.Sprintf("%s|%s|%s|%d|%d", r.Status, prefix, transition, expiration, noncurrent), true
}

// isServerSideEncryptionConfigurationNotFound reports whether err is S3's
// "no default encryption configuration has ever been explicitly set"
// response. Since AWS started applying default SSE-S3 encryption to every
// new bucket, GetBucketEncryption no longer errors for that case at all —
// it returns a default AES256 rule with no KMSMasterKeyID — so this branch
// mainly matters for a bucket predating that change, adopted rather than
// created by this operator. Not an error condition either way. No typed
// exception exists for this one in the SDK — same as isNoSuchTagSet's own
// string-code check below.
// sameKey reports whether a bucket's configured key, an ARN or a bare key
// ID, is the key ARN want.
func sameKey(current, want string) bool {
	return current != "" && (current == want || strings.HasSuffix(want, "/"+current))
}

// bucketKMSKey returns the KMS key a bucket encrypts new objects with by
// default, or "" for none, SSE-S3, or SSE-KMS with the AWS-managed aws/s3
// key, which needs no key ID.
func bucketKMSKey(ctx context.Context, awsClient s3API, bucket string) (string, error) {
	out, err := awsClient.GetBucketEncryption(ctx, &s3sdk.GetBucketEncryptionInput{Bucket: &bucket})
	if isServerSideEncryptionConfigurationNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", wrapAWSError(err, "reading the bucket's encryption before adopting it")
	}
	if out.ServerSideEncryptionConfiguration == nil {
		return "", nil
	}
	for _, rule := range out.ServerSideEncryptionConfiguration.Rules {
		if def := rule.ApplyServerSideEncryptionByDefault; def != nil && def.KMSMasterKeyID != nil {
			return *def.KMSMasterKeyID, nil
		}
	}
	return "", nil
}

func isServerSideEncryptionConfigurationNotFound(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "ServerSideEncryptionConfigurationNotFoundError"
}

// desiredLifecycleRules returns the spec's rules, or backup's default. The
// default isn't added next to a kept rule: where expirations overlap S3
// honours the shorter one, so it would cut a longer retention short.
func desiredLifecycleRules(opts bucketOptions, kept, managed []types.LifecycleRule) []depsv1alpha1.S3LifecycleRule {
	if opts.lifecycleOverrideSet {
		return opts.lifecycleOverride
	}
	hasDefault := slices.ContainsFunc(managed, func(r types.LifecycleRule) bool {
		return aws.ToString(r.ID) == defaultLifecycleRuleID
	})
	if opts.backupEnabled && (len(kept) == 0 || hasDefault) {
		return defaultLifecycleRules()
	}
	return nil
}

const defaultLifecycleRuleID = "cloudctl-backup-default"

// defaultLifecycleRules is deliberately minimal: it only cleans up
// superseded (noncurrent) object versions after 30 days, bounding the
// storage growth versioning otherwise causes unboundedly. It never expires
// or transitions the *current* object - backup is meant to protect live
// data, not put a deletion timer on it. Storage-class transitions and
// multipart-upload cleanup are left to spec.overrides.lifecycleRules for
// anyone who wants them; bundling them into the default would be an
// opinion about cost optimization, not the safety property backup exists
// for.
func defaultLifecycleRules() []depsv1alpha1.S3LifecycleRule {
	days := int32(30)
	return []depsv1alpha1.S3LifecycleRule{
		{ID: defaultLifecycleRuleID, NoncurrentVersionExpirationAfterDays: &days},
	}
}

func buildLifecycleRules(rules []depsv1alpha1.S3LifecycleRule) []types.LifecycleRule {
	out := make([]types.LifecycleRule, 0, len(rules))
	for _, r := range rules {
		id := r.ID
		sdkRule := types.LifecycleRule{
			ID:     &id,
			Status: types.ExpirationStatusEnabled,
			Filter: &types.LifecycleRuleFilter{Prefix: strPtr("")},
		}
		if r.TransitionAfterDays != nil {
			sdkRule.Transitions = []types.Transition{{
				Days:         r.TransitionAfterDays,
				StorageClass: types.TransitionStorageClass(r.TransitionStorageClass),
			}}
		}
		if r.ExpirationAfterDays != nil {
			sdkRule.Expiration = &types.LifecycleExpiration{Days: r.ExpirationAfterDays}
		}
		if r.NoncurrentVersionExpirationAfterDays != nil {
			sdkRule.NoncurrentVersionExpiration = &types.NoncurrentVersionExpiration{
				NoncurrentDays: r.NoncurrentVersionExpirationAfterDays,
			}
		}
		out = append(out, sdkRule)
	}
	return out
}

func recordVerified(ledger []depsv1alpha1.ManagedResource, ledgerName, arn string, opts bucketOptions) []depsv1alpha1.ManagedResource {
	now := metav1.Now()
	entry := depsv1alpha1.ManagedResource{
		Type:             resourceType,
		Name:             ledgerName,
		ARN:              arn,
		State:            depsv1alpha1.ManagedResourceStateVerified,
		DeletionPolicy:   opts.deletionPolicy,
		Force:            opts.force,
		CreatedAt:        now,
		LastVerifiedAt:   &now,
		LifecycleRuleIDs: opts.lifecycleRuleIDs(),
	}
	status.KeepRecorded(ledger, &entry)
	status.UpsertManagedResource(&ledger, entry)
	return ledger
}

// isNotFoundError checks for a missing-bucket error across its several AWS
// SDK forms. HeadBucket's own docs confirm it returns only generic HTTP
// status codes (400/403/404) with no message body distinguishing the
// cause, so a typed exception isn't always what comes back - both forms
// have to be handled.
func isNotFoundError(err error) bool {
	// An untagged bucket answers GetBucketTagging with NoSuchTagSet and a
	// 404, which the status check below would take for a missing bucket.
	if isNoSuchTagSet(err) {
		return false
	}
	// HeadBucket returns NotFound; GetBucketTagging, DeleteBucket,
	// ListObjectVersions, ListMultipartUploads, and DeleteBucketLifecycle
	// all return NoSuchBucket instead for the identical condition (a
	// missing bucket); AbortMultipartUpload returns NoSuchUpload when the
	// upload it's targeting is already gone (aborted or completed by a
	// concurrent retry). All three are genuinely distinct typed exceptions
	// with different ErrorCode() values, not different names for the same
	// thing, so all three have to be checked to correctly recognize
	// "already gone" across every call site that uses this.
	if _, ok := errors.AsType[*types.NotFound](err); ok {
		return true
	}
	if _, ok := errors.AsType[*types.NoSuchBucket](err); ok {
		return true
	}
	if _, ok := errors.AsType[*types.NoSuchUpload](err); ok {
		return true
	}
	var responseErr *awshttp.ResponseError
	if errors.As(err, &responseErr) && responseErr.HTTPStatusCode() == 404 {
		return true
	}
	return false
}

// isNoSuchTagSet reports whether err is GetBucketTagging's "bucket exists
// but has no tags at all" response - distinct from the bucket not existing
// at all, which is a different error code entirely.
func isNoSuchTagSet(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchTagSet"
}

func mapToTags(m map[string]string) []types.Tag {
	tags := make([]types.Tag, 0, len(m))
	for k, v := range m {
		tags = append(tags, types.Tag{Key: &k, Value: &v})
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

func strPtr(s string) *string { return &s }

func wrapAWSError(err error, errContext string) error {
	if err == nil {
		return nil
	}
	return &cloudctlaws.ReconcileError{
		Err:       fmt.Errorf("%s: %w", errContext, err),
		Retryable: cloudctlaws.IsRetryable(err),
	}
}

// CheckLedgerEntry refuses a bucket entry whose ARN is not the bucket this CR
// would have.
func CheckLedgerEntry(id cloudctlaws.Identity, namespace, crName string, entry depsv1alpha1.ManagedResource) error {
	want := id.S3BucketARN(bucketName(namespace, crName, entry.Name, id.AccountID))
	return cloudctlaws.CheckLedgerARN(entry.Type, entry.Name, entry.ARN, want)
}
