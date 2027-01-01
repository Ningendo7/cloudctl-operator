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
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kms"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kmstest"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func newSchemeForKMSKeyRefTest(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := depsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	return scheme
}

const (
	testRegion    = "us-east-1"
	testAccountID = "123456789012"
)

func TestEnsure_CreatesBucketWithAccountHashSuffix(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	expected := bucketName("default", "checkout-service", "receipts", testAccountID)
	if _, ok := client.buckets[expected]; !ok {
		t.Fatalf("expected bucket %q to be created", expected)
	}
	prefix := "default-checkout-service-receipts-"
	if !strings.HasPrefix(expected, prefix) {
		t.Errorf("expected the base name to be preserved before the hash suffixes, got %q", expected)
	}
	const wantIdentityHashLen = 12
	suffixes := strings.Split(strings.TrimPrefix(expected, prefix), "-")
	if len(suffixes) != 2 || len(suffixes[0]) != wantIdentityHashLen || len(suffixes[1]) != accountHashLen {
		t.Errorf("expected <identity-hash>-<account-hash> after the base name, got %q", expected)
	}

	entry, entryFound := status.FindManagedResource(ledger, "s3", "receipts")
	if !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected the bucket to reach Verified after a successful tag write, got %+v", entry)
	}
}

// Kubernetes accepts a namespace that starts with a prefix S3 reserves.
func TestEnsure_ABucketIsCreatedInANamespaceWithAReservedPrefix(t *testing.T) {
	for _, ns := range []string{"xn--team", "sthree-team", "amzn-s3-demo-team"} {
		t.Run(ns, func(t *testing.T) {
			client := newFakeS3()
			spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

			ledger, err := Ensure(context.Background(), client, nil, nil, ns, "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
			if err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if entry, found := status.FindManagedResource(ledger, "s3", "receipts"); !found || entry.State != depsv1alpha1.ManagedResourceStateVerified {
				t.Errorf("expected the bucket to reach Verified, got %+v", entry)
			}
			if len(client.buckets) != 1 {
				t.Errorf("buckets created = %d, want 1", len(client.buckets))
			}
		})
	}
}

func TestEnsure_ProvisionsDedicatedKeyWhenEncryptionEnabled(t *testing.T) {
	client := newFakeS3()
	kmsClient := kmstest.NewFakeKMSClient()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, keyEntryFound := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("s3", "receipts"))
	if !keyEntryFound {
		t.Fatal("expected a dedicated KMS key ledger entry named \"receipts-key\"")
	}

	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	b, ok := client.buckets[bucket]
	if !ok {
		t.Fatal("expected the bucket to have been created")
	}
	if b.kmsKeyARN != keyEntry.ARN {
		t.Errorf("bucket's KMS key ARN = %q, want %q", b.kmsKeyARN, keyEntry.ARN)
	}
}

func TestEnsure_ARefusedBucketGetsNoDedicatedKey(t *testing.T) {
	client := newFakeS3()
	kmsClient := kmstest.NewFakeKMSClient()
	client.buckets[bucketName("default", "checkout-service", "receipts", testAccountID)] = &fakeBucket{tags: map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "other-service")}}
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.OwnedByAnotherCR {
		t.Fatalf("expected reason %s, got %v", reasons.OwnedByAnotherCR, err)
	}
	if kmsClient.KeyCount() != 0 || len(ledger) != 0 {
		t.Errorf("a refused bucket must not get a key: %d keys, ledger %+v", kmsClient.KeyCount(), ledger)
	}
}

func TestEnsure_CorrectsKMSKeyDriftOnExistingBucket(t *testing.T) {
	client := newFakeS3()
	kmsClient := kmstest.NewFakeKMSClient()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{
		tags: map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
	}
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, _ := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("s3", "receipts"))
	if client.buckets[bucket].kmsKeyARN != keyEntry.ARN {
		t.Errorf("expected drift correction to set the bucket's KMS key to %q, got %q", keyEntry.ARN, client.buckets[bucket].kmsKeyARN)
	}
}

func TestEnsure_EnablesTheBucketKeyOnNewAndExistingEncryptedBuckets(t *testing.T) {
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	ensure := func(client *fakeS3, kmsClient cloudctlaws.KMSClient, ledger []depsv1alpha1.ManagedResource) []depsv1alpha1.ManagedResource {
		t.Helper()
		ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
		if err != nil {
			t.Fatalf("Ensure() error = %v", err)
		}
		return ledger
	}

	t.Run("a new bucket", func(t *testing.T) {
		client := newFakeS3()
		ensure(client, kmstest.NewFakeKMSClient(), nil)
		if !client.buckets[bucket].bucketKeyEnabled {
			t.Error("expected the new bucket to use a Bucket Key")
		}
	})

	t.Run("an existing bucket already on the right key", func(t *testing.T) {
		client := newFakeS3()
		kmsClient := kmstest.NewFakeKMSClient()
		ledger := ensure(client, kmsClient, nil)
		client.buckets[bucket].bucketKeyEnabled = false // as it was before this was managed

		puts := client.putBucketEncryptionCalls
		ensure(client, kmsClient, ledger)
		if !client.buckets[bucket].bucketKeyEnabled || client.putBucketEncryptionCalls != puts+1 {
			t.Errorf("bucketKeyEnabled = %v after %d more writes, want it enabled by exactly one",
				client.buckets[bucket].bucketKeyEnabled, client.putBucketEncryptionCalls-puts)
		}
	})

	t.Run("a bucket that is already correct is not rewritten", func(t *testing.T) {
		client := newFakeS3()
		kmsClient := kmstest.NewFakeKMSClient()
		ledger := ensure(client, kmsClient, nil)

		puts := client.putBucketEncryptionCalls
		ensure(client, kmsClient, ledger)
		if client.putBucketEncryptionCalls != puts {
			t.Errorf("PutBucketEncryption calls on an unchanged bucket = %d, want none", client.putBucketEncryptionCalls-puts)
		}
	})
}

func TestEnsure_KMSKeyRefRetriesWhenKeyNotYetCreated(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Encryption: &depsv1alpha1.EncryptionSpec{
			KMSKeyRef: "shared-key",
		}},
	}}
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).Build()

	_, err := Ensure(context.Background(), client, nil, k8sClient, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error - the producer CR doesn't exist yet")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError (self-resolving forward reference), got %v", err)
	}
}

func TestEnsure_KMSKeyRefResolvesAKeyInThisCRsLedger(t *testing.T) {
	client := newFakeS3()
	ledger := []depsv1alpha1.ManagedResource{{Type: "kms", Name: "shared-key", ARN: "arn:aws:kms:us-east-1:123456789012:key/shared-id"}}
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).Build()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Encryption: &depsv1alpha1.EncryptionSpec{
			KMSKeyRef: "shared-key",
		}},
	}}

	_, err := Ensure(context.Background(), client, nil, k8sClient, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	b, ok := client.buckets[bucket]
	if !ok {
		t.Fatal("expected the bucket to have been created")
	}
	if b.kmsKeyARN != "arn:aws:kms:us-east-1:123456789012:key/shared-id" {
		t.Errorf("bucket's KMS key ARN = %q, want the shared key's ARN", b.kmsKeyARN)
	}
}

func TestEnsure_CreatesBucketOnGenericHTTP404(t *testing.T) {
	// HeadBucket's own docs confirm it doesn't always return a typed
	// NotFound - a generic HTTP 404 with no message body is a documented,
	// real possibility, not a hypothetical edge case.
	client := newFakeS3()
	client.headBucketErr = fakeHTTPStatusError(404)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v — expected a generic HTTP 404 to be treated the same as a typed NotFound", err)
	}
}

func TestEnsure_ReturnsErrorOn403WithoutAttemptingCreate(t *testing.T) {
	// A 403 means the bucket exists but we can't see it (e.g. owned by a
	// different account) - must be a hard error, never misread as "doesn't
	// exist, let's create it here."
	client := newFakeS3()
	client.headBucketErr = fakeHTTPStatusError(403)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected 403 to be reported as an error")
	}
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	if _, exists := client.buckets[bucket]; exists {
		t.Error("expected no CreateBucket attempt on a 403")
	}
	// A bare HTTP 403 with no smithy error code (HeadBucket's actual shape)
	// must still be classified correctly - this is the one call site the
	// awshttp.ResponseError fallback in internal/aws/errors.go exists for.
	if !cloudctlaws.IsPermissionDenied(err) {
		t.Error("expected a bare HTTP 403 to be classified as permission-denied")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected a bare HTTP 403 to be classified as not retryable")
	}
}

func TestEnsure_ClassifiesPermissionErrorsAsNotRetryable(t *testing.T) {
	client := newFakeS3()
	client.createBucketErr = &fakeAWSError{code: "AccessDenied", fault: smithy.FaultClient}
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected a permission-denied error to be classified as not retryable")
	}
}

func TestEnsure_ClassifiesTransientErrorsAsRetryable(t *testing.T) {
	client := newFakeS3()
	client.createBucketErr = &fakeAWSError{code: "InternalError", fault: smithy.FaultServer}
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !cloudctlaws.IsRetryable(err) {
		t.Error("expected a server-fault error to be classified as retryable")
	}
}

func TestEnsure_ReturnsErrorOn301WithoutAttemptingCreate(t *testing.T) {
	// A 301 means the bucket exists in a different region - also a hard
	// error, not "doesn't exist."
	client := newFakeS3()
	client.headBucketErr = fakeHTTPStatusError(301)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected 301 to be reported as an error")
	}
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	if _, exists := client.buckets[bucket]; exists {
		t.Error("expected no CreateBucket attempt on a 301")
	}
}

// CreateBucket now tags atomically (AWS added CreateBucketConfiguration.Tags),
// so a freshly created bucket must never trigger the separate
// GetBucketTagging/PutBucketTagging round trip the adopt path still needs.
func TestEnsure_CreatesBucketTaggedAtomically(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	if !cloudctlaws.IsOwnedBy(client.buckets[bucket].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the bucket to be tagged as owned by this CR immediately after creation")
	}
	if client.putBucketTaggingCalls != 0 {
		t.Errorf("expected no PutBucketTagging call for a bucket tagged atomically at creation, got %d", client.putBucketTaggingCalls)
	}
	entry, entryFound := status.FindManagedResource(ledger, "s3", "receipts")
	if !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected Verified directly, with no TagPending intermediate state, got %+v", entry)
	}
}

// The whole reason S3 needed a checkpoint (fix #1) was the gap between a
// non-atomic CreateBucket and PutBucketTagging. With tagging atomic, that
// gap no longer exists for the create path, so no checkpoint call should
// ever fire for a plain creation.
func TestEnsure_CreatingBucket_NeverCallsCheckpoint(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	checkpointCalled := false
	checkpoint := func(context.Context, []depsv1alpha1.ManagedResource) error {
		checkpointCalled = true
		return nil
	}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, checkpoint, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if checkpointCalled {
		t.Error("expected no checkpoint call for a plain bucket creation - atomic tagging means there's no gap left to checkpoint")
	}
}

// A crash immediately after CreateBucket succeeds - before this process
// records anything at all - must still self-heal on the next reconcile
// without requiring adopt:true, since the bucket is already tagged as ours
// the instant it exists. Simulates the crash by discarding the ledger
// entirely between calls, the same way the KMS/S3 fix #1 tests did for the
// old two-step gap - the difference here is there's no checkpoint involved,
// because there's no longer a window that needs one.
func TestEnsure_RecoversAfterCrashRightAfterCreate_WithoutAdopt(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	// Simulate total ledger loss: the second call knows nothing about the
	// first, same as a crash right after CreateBucket returned.
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v (should not require adopt:true for our own atomically-tagged bucket)", err)
	}

	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	if len(client.buckets) != 1 {
		t.Errorf("expected exactly one bucket in AWS, not a duplicate, got %d", len(client.buckets))
	}
	entry, entryFound := status.FindManagedResource(ledger, resourceType, "receipts")
	if !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected the bucket to reach Verified without adopt:true, got %+v", entry)
	}
	if _, ok := client.buckets[bucket]; !ok {
		t.Fatal("expected the bucket to still exist under its deterministic name")
	}
}

func TestEnsure_RefusesUnownedBucketWithoutAdopt(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{tags: map[string]string{"team": "someone-else"}}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error for a pre-existing, differently-tagged bucket without adopt:true")
	}
}

func TestEnsure_ABucketReportedMissingThatIsAlreadyOursIsNotAnError(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{tags: cloudctlaws.OwnerTags("default", "checkout-service", "uid-1")}
	client.headBucketErr = &types.NotFound{}
	client.createBucketErr = &types.BucketAlreadyOwnedByYou{}
	recordEvent, events := newEventCollector()

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if countEvents(*events, "BucketCreated") != 0 {
		t.Errorf("reported a bucket that already existed as created: %+v", *events)
	}

	client.buckets[bucket].tags = map[string]string{"team": "someone-else"}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, recordEvent); err == nil {
		t.Error("expected an untagged bucket to still be refused without adopt")
	}
}

func TestEnsure_AdoptsUntaggedBucketWhenRequested(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{tags: map[string]string{"team": "someone-else"}}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts", Adopt: true}}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if !cloudctlaws.IsOwnedBy(client.buckets[bucket].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the bucket to be tagged as owned by this CR after adoption")
	}
	if client.buckets[bucket].tags["team"] != "someone-else" {
		t.Error("expected pre-existing tags to be preserved during adoption")
	}
}

func TestEnsure_RejectsBucketOwnedByDifferentCREvenWithAdopt(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{tags: map[string]string{
		cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "other-service"),
		cloudctlaws.OwnerUIDTagKey: "uid-2",
	}}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to still refuse a bucket owned by a different AppDependencies CR")
	}
}

// TestEnsure_RejectsBucketWithStaleUIDEvenWithAdopt guards against the
// deleted-and-recreated-CR case: a bucket tagged with this exact CR's own
// namespace/name, but a different UID, must never be silently re-adopted
// just because adopt:true is set - a name match alone is never ownership.
func TestEnsure_RejectsBucketWithStaleUIDEvenWithAdopt(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{tags: map[string]string{
		cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
		cloudctlaws.OwnerUIDTagKey: "old-uid",
	}}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "new-uid", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override a bucket tagged with this CR's name but a stale (different) UID")
	}
}

func TestEnsure_RejectsReplicationAsNotYetSupported(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Replication: &depsv1alpha1.S3ReplicationSpec{Enabled: true, Region: "us-west-2"}},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected replication to be explicitly rejected as unsupported")
	}
	if !errors.Is(err, ErrReplicationNotSupported) {
		t.Errorf("expected errors.Is(err, ErrReplicationNotSupported), got %v", err)
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Retryable || reconcileErr.Reason != reasons.NotSupported {
		t.Errorf("expected a non-retryable NotSupported error - retrying forever on a feature that can never succeed would look indistinguishable from a slow-but-working reconcile, got %v", err)
	}
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	if _, created := client.buckets[bucket]; created {
		t.Error("expected no CreateBucket call for a replication-enabled bucket - it should fail before touching AWS at all")
	}
}

func TestEnsure_ReplicationRequested_DoesNotBlockOtherBuckets(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Replication: &depsv1alpha1.S3ReplicationSpec{Enabled: true, Region: "us-west-2"}},
		{Name: "invoices"},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error from the replication-enabled bucket")
	}
	if !status.HasManagedResource(ledger, resourceType, "invoices") {
		t.Error("expected the unaffected bucket to still be created despite the other one's unsupported replication request")
	}
}

func TestEnsure_ReplicationDisabled_ProceedsNormally(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Replication: &depsv1alpha1.S3ReplicationSpec{Enabled: false}},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !status.HasManagedResource(ledger, resourceType, "receipts") {
		t.Error("expected the bucket to be created normally when replication is declared but disabled")
	}
}

func TestEnsure_EnablesVersioningWhenBackupEnabled(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Backup: &depsv1alpha1.S3BackupSpec{Enabled: true}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	if client.buckets[bucket].versioningStatus != types.BucketVersioningStatusEnabled {
		t.Errorf("expected versioning to be enabled, got %s", client.buckets[bucket].versioningStatus)
	}
}

func ownedBucketWithVersioning(client *fakeS3, versioning types.BucketVersioningStatus) string {
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{
		tags:             map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		versioningStatus: versioning,
	}
	return bucket
}

// AWS Backup for S3 requires versioning. A spec that says nothing about it
// must not suspend what something else turned on.
func TestEnsure_LeavesVersioningOnWhenTheSpecDoesNotAskForIt(t *testing.T) {
	client := newFakeS3()
	bucket := ownedBucketWithVersioning(client, types.BucketVersioningStatusEnabled)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if got := client.buckets[bucket].versioningStatus; got != types.BucketVersioningStatusEnabled {
		t.Errorf("versioning was changed to %q, want it left enabled", got)
	}
}

func TestEnsure_SuspendsVersioningWhenTheSpecSaysSoExplicitly(t *testing.T) {
	client := newFakeS3()
	bucket := ownedBucketWithVersioning(client, types.BucketVersioningStatusEnabled)
	off := false
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Overrides: &depsv1alpha1.S3Overrides{VersioningEnabled: &off}},
	}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if got := client.buckets[bucket].versioningStatus; got != types.BucketVersioningStatusSuspended {
		t.Errorf("versioning is %q, want suspended when the spec sets versioningEnabled: false", got)
	}
}

func TestEnsure_EnablesVersioningOnABucketThatHasItOff(t *testing.T) {
	client := newFakeS3()
	bucket := ownedBucketWithVersioning(client, types.BucketVersioningStatusSuspended)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Backup: &depsv1alpha1.S3BackupSpec{Enabled: true}},
	}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if got := client.buckets[bucket].versioningStatus; got != types.BucketVersioningStatusEnabled {
		t.Errorf("versioning is %q, want enabled", got)
	}
}

func TestEnsure_AppliesDefaultLifecycleWhenBackupEnabledWithNoOverride(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Backup: &depsv1alpha1.S3BackupSpec{Enabled: true}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	rules := client.buckets[bucket].lifecycleRules
	if len(rules) != 1 {
		t.Fatalf("expected exactly one default lifecycle rule, got %d", len(rules))
	}
	if rules[0].Expiration != nil {
		t.Error("expected the default backup lifecycle to never expire the current object - that would delete live data")
	}
	if rules[0].NoncurrentVersionExpiration == nil {
		t.Error("expected the default backup lifecycle to clean up noncurrent versions")
	}
}

func TestEnsure_UsesOverrideLifecycleRulesInsteadOfDefault(t *testing.T) {
	client := newFakeS3()
	customDays := int32(90)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{
			Name:   "receipts",
			Backup: &depsv1alpha1.S3BackupSpec{Enabled: true},
			Overrides: &depsv1alpha1.S3Overrides{
				LifecycleRules: []depsv1alpha1.S3LifecycleRule{
					{ID: "custom-rule", ExpirationAfterDays: &customDays},
				},
			},
		},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	rules := client.buckets[bucket].lifecycleRules
	if len(rules) != 1 || rules[0].ID == nil || *rules[0].ID != "custom-rule" {
		t.Errorf("expected the override rule to replace the default entirely, got %+v", rules)
	}
}

func TestEnsure_EmptyOverrideListDisablesLifecycleEvenWithBackupEnabled(t *testing.T) {
	// Regression test for the omitempty fix: an explicitly empty override
	// list must opt out of the default lifecycle policy entirely, not fall
	// back to it - this only works because S3Overrides.LifecycleRules has
	// no omitempty, letting an empty (non-nil) slice survive as distinct
	// from the field being absent.
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{
		tags:         map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		hasLifecycle: true,
		lifecycleRules: []types.LifecycleRule{
			{ID: strPtr(defaultLifecycleRuleID)},
		},
	}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{
			Name:      "receipts",
			Backup:    &depsv1alpha1.S3BackupSpec{Enabled: true},
			Overrides: &depsv1alpha1.S3Overrides{LifecycleRules: []depsv1alpha1.S3LifecycleRule{}},
		},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if client.buckets[bucket].hasLifecycle {
		t.Error("expected an explicitly empty override list to remove the lifecycle policy entirely, not apply the default")
	}
}

func TestEnsure_TruncatesBucketNameExceedingS3Limit(t *testing.T) {
	client := newFakeS3()
	longKey := strings.Repeat("a", 60)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: longKey}}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	bucket := bucketName("default", "checkout-service", longKey, testAccountID)
	if len(bucket) > 63 {
		t.Errorf("computed bucket name is %d characters, want <= 63", len(bucket))
	}
	if !status.HasManagedResource(ledger, resourceType, longKey) {
		t.Error("expected a ledger entry for the bucket despite the over-length name")
	}
}

func TestEnsure_ContinuesToOtherBucketsAfterOneFails(t *testing.T) {
	client := newFakeS3()
	badBucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[badBucket] = &fakeBucket{tags: map[string]string{"team": "someone-else"}}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts"}, // fails: untagged, no adopt
		{Name: "logs"},     // should still succeed
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error reported for the unowned receipts bucket")
	}
	if !status.HasManagedResource(ledger, "s3", "logs") {
		t.Error("expected logs to still be created despite receipts failing")
	}
}

func TestEnsure_SkipsRevalidationWithinTrustWindow(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	// The bucket must actually exist for reconcileBucketAttributes' own
	// calls (GetBucketVersioning etc.) to succeed - what's under test is
	// that HeadBucket/GetBucketTagging specifically are never called, not
	// that no AWS calls happen at all.
	client.buckets[bucket] = &fakeBucket{}
	client.headBucketErr = errors.New("should not be called: trust window should have skipped this")
	client.getBucketTaggingErr = errors.New("should not be called: trust window should have skipped this")

	bucketArn := "arn:aws:s3:::" + bucket
	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "receipts",
			ARN:            bucketArn,
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v — expected the trust window to skip the AWS calls entirely", err)
	}

	entry, entryFound := status.FindManagedResource(updatedLedger, "s3", "receipts")
	if !entryFound {
		t.Fatal("expected the ledger entry to survive the skip path")
	}
	if entry.ARN != bucketArn {
		t.Errorf("expected the cached ARN to be preserved, got %s", entry.ARN)
	}
	if entry.LastVerifiedAt == nil || !entry.LastVerifiedAt.Equal(&fresh) {
		t.Error("expected LastVerifiedAt to stay unchanged since no real verification occurred")
	}
}

func TestEnsure_UpdatesLocalFieldsEvenWhenSkippingRevalidation(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{}
	client.headBucketErr = errors.New("should not be called: trust window should have skipped this")
	client.getBucketTaggingErr = errors.New("should not be called: trust window should have skipped this")

	bucketArn := "arn:aws:s3:::" + bucket
	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "receipts",
			ARN:            bucketArn,
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			Force:          false,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete, Force: true},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, _ := status.FindManagedResource(updatedLedger, "s3", "receipts")
	if entry.DeletionPolicy != depsv1alpha1.DeletionPolicyDelete {
		t.Errorf("expected deletionPolicy to update to Delete even while skipping revalidation, got %s", entry.DeletionPolicy)
	}
	if !entry.Force {
		t.Error("expected force to update to true even while skipping revalidation")
	}
}

func TestEnsure_RevalidatesAfterTrustWindowExpires(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	entry, _ := status.FindManagedResource(ledger, "s3", "receipts")
	entry.LastVerifiedAt = &stale
	status.UpsertManagedResource(&ledger, entry)

	updatedLedger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	updatedEntry, _ := status.FindManagedResource(updatedLedger, "s3", "receipts")
	if updatedEntry.LastVerifiedAt.Equal(&stale) {
		t.Error("expected LastVerifiedAt to be refreshed once the trust window expired and revalidation ran")
	}
}

type recordedEvent struct {
	eventType, reason, message string
}

func newEventCollector() (status.EventRecorder, *[]recordedEvent) {
	events := []recordedEvent{}
	return func(eventType, reason, message string) {
		events = append(events, recordedEvent{eventType, reason, message})
	}, &events
}

func countEvents(events []recordedEvent, reason string) int {
	n := 0
	for _, e := range events {
		if e.reason == reason {
			n++
		}
	}
	return n
}

func TestEnsure_CreatingBucket_EmitsCreatedEvent(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got := countEvents(*events, "BucketCreated"); got != 1 {
		t.Errorf("expected exactly one BucketCreated event, got %+v", *events)
	}
}

func TestEnsure_AdoptingBucket_EmitsAdoptedEvent(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{tags: map[string]string{"team": "someone-else"}}
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts", Adopt: true}}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got := countEvents(*events, "BucketAdopted"); got != 1 {
		t.Errorf("expected exactly one BucketAdopted event, got %+v", *events)
	}
}

// teamLifecycleRule keeps old versions for a year. The multipart setting is
// one the operator never writes, so the rule can't compare as equal.
func teamLifecycleRule() types.LifecycleRule {
	return types.LifecycleRule{
		ID:                             strPtr("keep-old-versions-a-year"),
		Status:                         types.ExpirationStatusEnabled,
		Filter:                         &types.LifecycleRuleFilter{Prefix: strPtr("")},
		NoncurrentVersionExpiration:    &types.NoncurrentVersionExpiration{NoncurrentDays: aws.Int32(365)},
		AbortIncompleteMultipartUpload: &types.AbortIncompleteMultipartUpload{DaysAfterInitiation: aws.Int32(7)},
	}
}

func lifecycleIDs(b *fakeBucket) []string {
	ids := make([]string, 0, len(b.lifecycleRules))
	for _, r := range b.lifecycleRules {
		ids = append(ids, aws.ToString(r.ID))
	}
	return ids
}

// lifecycleFixture is a bucket that exists before the CR adopts it.
type lifecycleFixture struct {
	t      *testing.T
	client *fakeS3
	bucket *fakeBucket
	ledger []depsv1alpha1.ManagedResource
	events []recordedEvent
}

func newLifecycleFixture(t *testing.T, rules ...types.LifecycleRule) *lifecycleFixture {
	t.Helper()
	b := &fakeBucket{tags: map[string]string{"team": "payments"}, hasLifecycle: len(rules) > 0, lifecycleRules: rules}
	client := newFakeS3()
	client.buckets[bucketName("default", "checkout-service", "receipts", testAccountID)] = b
	return &lifecycleFixture{t: t, client: client, bucket: b}
}

// ensure runs one pass. A nil rules leaves overrides.lifecycleRules unset.
func (f *lifecycleFixture) ensure(backup bool, rules []depsv1alpha1.S3LifecycleRule) error {
	f.t.Helper()
	recordEvent, events := newEventCollector()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{
		Name: "receipts", Adopt: true,
		Backup:    &depsv1alpha1.S3BackupSpec{Enabled: backup},
		Overrides: &depsv1alpha1.S3Overrides{LifecycleRules: rules},
	}}}
	ledger, err := Ensure(context.Background(), f.client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, f.ledger, nil, recordEvent)
	f.ledger, f.events = ledger, *events
	return err
}

func (f *lifecycleFixture) mustEnsure(backup bool, rules []depsv1alpha1.S3LifecycleRule, want ...string) {
	f.t.Helper()
	if err := f.ensure(backup, rules); err != nil {
		f.t.Fatalf("Ensure() error = %v", err)
	}
	if got := lifecycleIDs(f.bucket); !slices.Equal(got, want) {
		f.t.Fatalf("bucket rules = %v, want %v", got, want)
	}
}

func (f *lifecycleFixture) expireTrust() {
	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	for i := range f.ledger {
		f.ledger[i].LastVerifiedAt = &stale
	}
}

var archiveRule = []depsv1alpha1.S3LifecycleRule{{ID: "expire-after-90", ExpirationAfterDays: aws.Int32(90)}}

func TestEnsure_WithoutLifecycleRulesInSpecABucketsOwnRulesAreKept(t *testing.T) {
	const own = "keep-old-versions-a-year"
	for _, backup := range []bool{false, true} {
		t.Run(fmt.Sprintf("backup=%t", backup), func(t *testing.T) {
			f := newLifecycleFixture(t, teamLifecycleRule())
			f.mustEnsure(backup, nil, own)
			f.mustEnsure(backup, nil, own)
			f.expireTrust()
			f.mustEnsure(backup, nil, own)
			if f.client.lifecycleWrites != 0 {
				t.Errorf("got %d lifecycle writes, want none", f.client.lifecycleWrites)
			}
		})
	}

	t.Run("backup adds its rule to an adopted bucket with no rules, and off removes it", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(true, nil, defaultLifecycleRuleID)
		f.mustEnsure(false, nil)
	})

	t.Run("the default rule stays, and is corrected, when another is added later", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(true, nil, defaultLifecycleRuleID)
		f.bucket.lifecycleRules[0].NoncurrentVersionExpiration.NoncurrentDays = aws.Int32(1)
		f.bucket.lifecycleRules = append(f.bucket.lifecycleRules, teamLifecycleRule())
		f.bucket.minTransition = types.TransitionDefaultMinimumObjectSizeVariesByStorageClass
		f.mustEnsure(true, nil, own, defaultLifecycleRuleID)
		if got := aws.ToInt32(f.bucket.lifecycleRules[1].NoncurrentVersionExpiration.NoncurrentDays); got != 30 {
			t.Errorf("default rule expires versions after %d days, want 30", got)
		}
		if f.bucket.lifecycleRules[0].AbortIncompleteMultipartUpload == nil {
			t.Error("the kept rule lost a setting")
		}
		if f.bucket.minTransition != types.TransitionDefaultMinimumObjectSizeVariesByStorageClass {
			t.Errorf("minimum transition size was reset to %s", f.bucket.minTransition)
		}
	})
}

func TestEnsure_LifecycleRulesInSpecAreTheWholeSet(t *testing.T) {
	for name, tc := range map[string]struct {
		rules []depsv1alpha1.S3LifecycleRule
		want  []string
	}{
		"a list":     {archiveRule, []string{"expire-after-90"}},
		"empty list": {[]depsv1alpha1.S3LifecycleRule{}, []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newLifecycleFixture(t, teamLifecycleRule())
			f.mustEnsure(true, tc.rules, tc.want...)
			if countEvents(f.events, "BucketLifecycleRulesReplaced") != 1 ||
				!slices.ContainsFunc(f.events, func(e recordedEvent) bool {
					return strings.Contains(e.message, "keep-old-versions-a-year")
				}) {
				t.Errorf("expected one event naming the removed rule, got %+v", f.events)
			}
			f.mustEnsure(true, tc.rules, tc.want...)
			if countEvents(f.events, "BucketLifecycleRulesReplaced") != 0 {
				t.Errorf("expected no event when nothing changes, got %+v", f.events)
			}
		})
	}

	t.Run("replacing the operator's own rule emits no event", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(true, nil, defaultLifecycleRuleID)
		f.mustEnsure(true, archiveRule, "expire-after-90")
		if countEvents(f.events, "BucketLifecycleRulesReplaced") != 0 {
			t.Errorf("unexpected event: %+v", f.events)
		}
	})
}

func TestEnsure_UnsettingLifecycleRulesRemovesOnlyTheOnesItApplied(t *testing.T) {
	const own = "keep-old-versions-a-year"
	addOwn := func(f *lifecycleFixture) {
		f.bucket.lifecycleRules = append(f.bucket.lifecycleRules, teamLifecycleRule())
	}

	t.Run("inside the trust window", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(false, archiveRule, "expire-after-90")
		addOwn(f)
		f.mustEnsure(false, nil, own)
		if ids := f.ledger[0].LifecycleRuleIDs; len(ids) != 0 {
			t.Errorf("recorded IDs = %v after the rules were removed, want none", ids)
		}
	})

	t.Run("after an ownership recheck rebuilt the entry", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(false, archiveRule, "expire-after-90")
		f.expireTrust()
		f.mustEnsure(false, archiveRule, "expire-after-90")
		addOwn(f)
		f.expireTrust()
		f.mustEnsure(false, nil, own)
	})

	t.Run("an entry from before IDs were recorded gets them on the next pass", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(false, archiveRule, "expire-after-90")
		f.ledger[0].LifecycleRuleIDs = nil
		f.mustEnsure(false, archiveRule, "expire-after-90")
		f.mustEnsure(false, nil)
	})

	t.Run("backup's default follows when no rule is left", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(true, archiveRule, "expire-after-90")
		f.mustEnsure(true, nil, defaultLifecycleRuleID)
	})

	t.Run("a bucket that was let go keeps them when adopted again", func(t *testing.T) {
		f := newLifecycleFixture(t)
		f.mustEnsure(false, archiveRule, "expire-after-90")
		f.ledger[0] = status.Relinquished(f.ledger[0])
		f.mustEnsure(false, nil, "expire-after-90")
	})
}

// Rules written before a step that fails would be on the bucket with no
// record, and stay there once unset.
func TestEnsure_LifecycleRulesAreNotAppliedWhenTheBucketCantBeRecorded(t *testing.T) {
	f := newLifecycleFixture(t)
	f.client.getBucketWebsiteErr = errors.New("AccessDenied")
	if err := f.ensure(false, archiveRule); err == nil {
		t.Fatal("expected Ensure() to fail")
	}
	if f.client.lifecycleWrites != 0 {
		t.Errorf("got %d lifecycle writes on a pass that recorded nothing", f.client.lifecycleWrites)
	}
}

func TestEnsure_LifecycleUnchanged_IsNotRewritten(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Backup: &depsv1alpha1.S3BackupSpec{Enabled: true}},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	if client.lifecycleWrites != 1 {
		t.Fatalf("expected one lifecycle write on create, got %d", client.lifecycleWrites)
	}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if client.lifecycleWrites != 1 {
		t.Errorf("expected no further lifecycle write when nothing changed, got %d total", client.lifecycleWrites)
	}
}

func TestEnsure_NoLifecycleDesiredOrPresent_MakesNoWrite(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if client.lifecycleWrites != 0 {
		t.Errorf("expected no lifecycle write or delete for a bucket with none desired, got %d", client.lifecycleWrites)
	}
}

func TestEnsure_LifecycleDrift_IsCorrected(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
		{Name: "receipts", Backup: &depsv1alpha1.S3BackupSpec{Enabled: true}},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	days := int32(1)
	client.buckets[bucket].lifecycleRules[0].NoncurrentVersionExpiration = &types.NoncurrentVersionExpiration{NoncurrentDays: &days}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if got := aws.ToInt32(client.buckets[bucket].lifecycleRules[0].NoncurrentVersionExpiration.NoncurrentDays); got == days {
		t.Errorf("expected the drifted noncurrent expiration to be reset, still %d", got)
	}
}

func TestLifecycleRulesMatch_RuleUsingUnmanagedFeaturesNeverMatches(t *testing.T) {
	desired := buildLifecycleRules(defaultLifecycleRules())
	current := buildLifecycleRules(defaultLifecycleRules())
	current[0].AbortIncompleteMultipartUpload = &types.AbortIncompleteMultipartUpload{DaysAfterInitiation: aws.Int32(7)}
	if lifecycleRulesMatch(current, desired) {
		t.Error("a rule carrying settings this operator never writes must be treated as drift")
	}
	if !lifecycleRulesMatch(desired, desired) {
		t.Error("identical rules must match")
	}
}

// A bucket deleted out-of-band while its ledger entry is still inside the
// trust window must be noticed and recreated on the next pass.
func TestEnsure_RecreatesBucketDeletedOutOfBandWithinTrustWindow(t *testing.T) {
	client := newFakeS3()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	delete(client.buckets, bucket)

	var events []string
	record := func(_, reason, _ string) { events = append(events, reason) }
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, record); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if _, ok := client.buckets[bucket]; !ok {
		t.Fatal("expected the bucket deleted out-of-band to be recreated while its entry was still inside the trust window")
	}
	if !slices.Contains(events, "BucketMissing") {
		t.Errorf("expected a BucketMissing event, got %v", events)
	}
}

func TestEnsure_RefusesToAdoptABucketEncryptedWithAKeyItDoesNotManage(t *testing.T) {
	for name, tc := range map[string]struct {
		awsManaged bool
		refused    bool
	}{"customer key": {false, true}, "AWS-managed key": {true, false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeS3()
			bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
			const key = "arn:aws:kms:us-east-1:123456789012:key/team-owned"
			client.buckets[bucket] = &fakeBucket{tags: map[string]string{}, kmsKeyARN: key}
			kmsClient := kmstest.NewFakeKMSClient()
			kmsClient.AddKey(key, tc.awsManaged)

			spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts", Adopt: true}}}
			_, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
			owned := cloudctlaws.IsOwnedBy(client.buckets[bucket].tags, "default", "checkout-service", "uid-1")
			if !tc.refused {
				if err != nil || !owned {
					t.Fatalf("expected the bucket adopted, got err=%v owned=%v", err, owned)
				}
				return
			}
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != "AdoptionConflict" {
				t.Fatalf("expected an AdoptionConflict for a resource encrypted with a key the spec doesn't name, got %v", err)
			}
			if owned {
				t.Error("a refused bucket must not be tagged as owned")
			}
		})
	}
}

// AWS already encrypts every bucket, so adopting one while the spec names a
// key is allowed: new objects get the key, but existing ones keep their old
// encryption until rewritten, which the operator says rather than implies.
func TestEnsure_AdoptingAnAWSEncryptedBucketSwitchesNewObjectsToTheSpecsKey(t *testing.T) {
	client := newFakeS3()
	bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
	client.buckets[bucket] = &fakeBucket{tags: map[string]string{}}
	kmsClient := kmstest.NewFakeKMSClient()
	var events []string
	record := func(_, reason, _ string) { events = append(events, reason) }

	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{
		Name: "receipts", Adopt: true, Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true},
	}}}
	ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, record)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	key, _ := kms.SharedKeyARN(ledger, cloudctlaws.DedicatedKeyLedgerName("s3", "receipts"))
	if key == "" || client.buckets[bucket].kmsKeyARN != key {
		t.Errorf("bucket key = %q, want new objects on the dedicated key %q", client.buckets[bucket].kmsKeyARN, key)
	}
	if !slices.Contains(events, "BucketExistingObjectsKeepTheirEncryption") {
		t.Errorf("expected a note that existing objects keep their encryption, got %v", events)
	}
}

func TestEnsure_TakesOverABucketFromTheUIDItWasTold(t *testing.T) {
	for name, tc := range map[string]struct {
		from        string
		transferred bool
	}{"the previous UID": {"old-uid", true}, "a different UID": {"another-uid", false}, "no UID": {"", false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeS3()
			bucket := bucketName("default", "checkout-service", "receipts", testAccountID)
			client.buckets[bucket] = &fakeBucket{tags: map[string]string{
				cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
				cloudctlaws.OwnerUIDTagKey: "old-uid",
				"team":                     "payments",
			}}
			var events []string
			record := func(_, reason, _ string) { events = append(events, reason) }

			spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
			ctx := cloudctlaws.WithAdoptFromUID(context.Background(), tc.from)
			_, err := Ensure(ctx, client, nil, nil, "default", "checkout-service", "new-uid", testRegion, testAccountID, spec, nil, nil, record)

			tags := client.buckets[bucket].tags
			if !tc.transferred {
				if err == nil || tags[cloudctlaws.OwnerUIDTagKey] != "old-uid" {
					t.Fatalf("expected a refusal that leaves the tags alone, got err=%v tags=%v", err, tags)
				}
				return
			}
			if err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if tags[cloudctlaws.OwnerUIDTagKey] != "new-uid" || tags["team"] != "payments" {
				t.Errorf("expected the new UID with other tags kept, got %v", tags)
			}
			if !slices.Contains(events, cloudctlaws.EventOwnershipTransferred) || slices.Contains(events, "BucketAdopted") {
				t.Errorf("expected OwnershipTransferred and no adoption event, got %v", events)
			}
		})
	}
}

func TestIsNotFoundError_AnUntaggedBucketsNoSuchTagSetIsNotAMissingBucket(t *testing.T) {
	if isNotFoundError(noSuchTagSetError()) {
		t.Error("a 404 NoSuchTagSet means the bucket exists without tags, not that it is gone")
	}
	bare404 := &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}},
		Err:      errors.New("not found"),
	}}
	if !isNotFoundError(bare404) {
		t.Error("a bare 404 is still a missing bucket")
	}
}

func TestRelinquishIfStillTagged_AnUntaggedBucketIsNotGone(t *testing.T) {
	client := newFakeS3()
	client.getBucketTaggingErr = noSuchTagSetError()
	entry := depsv1alpha1.ManagedResource{Type: resourceType, Name: "receipts", ARN: "arn:aws:s3:::some-bucket"}
	relinquished, gone, err := relinquishIfStillTagged(context.Background(), client, "default", "svc", "uid-1", entry, nil)
	if err != nil || gone || relinquished {
		t.Errorf("relinquishIfStillTagged() relinquished=%v gone=%v err=%v, want none of them", relinquished, gone, err)
	}
}

func TestRelinquishIfStillTagged_StillLetsGoWhenTheReleasedTagsDoNotFit(t *testing.T) {
	client := newFakeS3()
	tags := map[string]string{
		cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "svc"),
		cloudctlaws.OwnerUIDTagKey: "uid-1",
	}
	// 49 other tags: with the two released tags, one more than a bucket holds.
	for i := range 49 {
		tags[fmt.Sprintf("team-%d", i)] = "x"
	}
	client.buckets["some-bucket"] = &fakeBucket{tags: tags}
	entry := depsv1alpha1.ManagedResource{Type: resourceType, Name: "receipts", ARN: "arn:aws:s3:::some-bucket"}
	var events []string
	record := func(eventType, reason, _ string) { events = append(events, eventType+"/"+reason) }

	relinquished, gone, err := relinquishIfStillTagged(context.Background(), client, "default", "svc", "uid-1", entry, record)

	if err != nil || gone || !relinquished {
		t.Fatalf("relinquishIfStillTagged() relinquished=%v gone=%v err=%v, want it let go", relinquished, gone, err)
	}
	got := client.buckets["some-bucket"].tags
	if _, owned := got[cloudctlaws.OwnerTagKey]; owned || len(got) != 49 || cloudctlaws.HasReleaseTags(got) {
		t.Errorf("expected the 49 other tags only, got %v", got)
	}
	if !slices.Contains(events, "Warning/ReleaseTagFailed") {
		t.Errorf("expected a ReleaseTagFailed warning, got %v", events)
	}
}

func TestCheckLedgerEntry_PassesWhatEnsureRecordsAndRefusesAnotherBucket(t *testing.T) {
	id := cloudctlaws.NewIdentity(testRegion, testAccountID)
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	ledger, err := Ensure(context.Background(), newFakeS3(), nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if len(ledger) == 0 {
		t.Fatal("Ensure() recorded nothing")
	}
	for _, e := range ledger {
		if err := CheckLedgerEntry(id, "default", "checkout-service", e); err != nil {
			t.Errorf("the entry Ensure recorded fails the check: %v", err)
		}
		for _, forged := range []string{
			id.S3BucketARN(bucketName("payments", "billing", e.Name, testAccountID)),
			id.S3BucketARN(bucketName("default", "checkout-service", e.Name, "999999999999")),
		} {
			e.ARN = forged
			if CheckLedgerEntry(id, "default", "checkout-service", e) == nil {
				t.Errorf("bucket %s passed the check", forged)
			}
		}
	}
}

// A bucket recorded outside the aws partition must pass the operator's own
// check, or every CR there would stop with LedgerTampered.
func TestCheckLedgerEntry_PassesABucketRecordedInAnotherPartition(t *testing.T) {
	cloudctlaws.SetPartition("aws-cn")
	t.Cleanup(func() { cloudctlaws.SetPartition("") })
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts"}}}
	ledger, err := Ensure(context.Background(), newFakeS3(), nil, nil, "default", "checkout-service", "uid-1", "cn-north-1", testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	id := cloudctlaws.NewIdentity("cn-north-1", testAccountID)
	for _, e := range ledger {
		if !strings.HasPrefix(e.ARN, "arn:aws-cn:") {
			t.Errorf("recorded %s outside the aws-cn partition", e.ARN)
		}
		if err := CheckLedgerEntry(id, "default", "checkout-service", e); err != nil {
			t.Errorf("the entry Ensure recorded fails the check: %v", err)
		}
	}
}
