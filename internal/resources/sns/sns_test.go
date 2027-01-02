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

package sns

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/smithy-go"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kms"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kmstest"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

const (
	testRegion    = "us-east-1"
	testAccountID = "123456789012"
)

func TestEnsure_CreatesNewTopic(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{
		Resources: []depsv1alpha1.SNSTopicSpec{
			{Name: "events", DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
		},
	}

	ledger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, entryFound := status.FindManagedResource(ledger, "sns", "events")
	if !entryFound {
		t.Fatal("expected a ledger entry for events")
	}
	if entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected Verified state, got %s", entry.State)
	}

	wantName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	wantArn := cloudctlaws.TopicARN(testRegion, testAccountID, wantName)
	if _, ok := client.topics[wantArn]; !ok {
		t.Errorf("expected topic %q to have been created", wantArn)
	}
	if entry.ARN != wantArn {
		t.Errorf("expected ledger ARN %q, got %q", wantArn, entry.ARN)
	}
}

func TestEnsure_ProvisionsDedicatedKeyWhenEncryptionEnabled(t *testing.T) {
	client := newFakeSNS()
	kmsClient := kmstest.NewFakeKMSClient()
	spec := &depsv1alpha1.SNSSpec{
		Resources: []depsv1alpha1.SNSTopicSpec{
			{Name: "events", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
		},
	}

	ledger, err := Ensure(context.Background(), client, kmsClient, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, keyEntryFound := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("sns", "events"))
	if !keyEntryFound {
		t.Fatal("expected a dedicated KMS key ledger entry named \"events-key\"")
	}

	wantName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	wantArn := cloudctlaws.TopicARN(testRegion, testAccountID, wantName)
	topic, ok := client.topics[wantArn]
	if !ok {
		t.Fatal("expected the topic to have been created")
	}
	if topic.attributes["KmsMasterKeyId"] != keyEntry.ARN {
		t.Errorf("KmsMasterKeyId = %q, want %q", topic.attributes["KmsMasterKeyId"], keyEntry.ARN)
	}
}

func TestEnsure_ARefusedTopicGetsNoDedicatedKey(t *testing.T) {
	client := newFakeSNS()
	kmsClient := kmstest.NewFakeKMSClient()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "other-service")}, attributes: map[string]string{}}
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{
		{Name: "events", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, kmsClient, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.OwnedByAnotherCR {
		t.Fatalf("expected reason %s, got %v", reasons.OwnedByAnotherCR, err)
	}
	if kmsClient.KeyCount() != 0 || len(ledger) != 0 {
		t.Errorf("a refused topic must not get a key: %d keys, ledger %+v", kmsClient.KeyCount(), ledger)
	}
}

func TestEnsure_CorrectsKmsMasterKeyIdDriftOnExistingTopic(t *testing.T) {
	client := newFakeSNS()
	kmsClient := kmstest.NewFakeKMSClient()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	client.topics[topicArn] = &fakeTopic{
		arn:        topicArn,
		tags:       map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		attributes: map[string]string{},
	}
	spec := &depsv1alpha1.SNSSpec{
		Resources: []depsv1alpha1.SNSTopicSpec{
			{Name: "events", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
		},
	}

	ledger, err := Ensure(context.Background(), client, kmsClient, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, _ := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("sns", "events"))
	if client.topics[topicArn].attributes["KmsMasterKeyId"] != keyEntry.ARN {
		t.Errorf("expected drift correction to set KmsMasterKeyId to %q, got %q", keyEntry.ARN, client.topics[topicArn].attributes["KmsMasterKeyId"])
	}
}

func TestEnsure_KMSKeyRefRetriesWhenKeyNotYetCreated(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{
		Resources: []depsv1alpha1.SNSTopicSpec{
			{Name: "events", Encryption: &depsv1alpha1.EncryptionSpec{
				KMSKeyRef: "shared-key",
			}},
		},
	}

	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error - the producer CR doesn't exist yet")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError (self-resolving forward reference), got %v", err)
	}
}

func TestEnsure_KMSKeyRefResolvesAKeyInThisCRsLedger(t *testing.T) {
	client := newFakeSNS()
	ledger := []depsv1alpha1.ManagedResource{{Type: "kms", Name: "shared-key", ARN: "arn:aws:kms:us-east-1:123456789012:key/shared-id"}}
	spec := &depsv1alpha1.SNSSpec{
		Resources: []depsv1alpha1.SNSTopicSpec{
			{Name: "events", Encryption: &depsv1alpha1.EncryptionSpec{
				KMSKeyRef: "shared-key",
			}},
		},
	}

	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	wantName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	wantArn := cloudctlaws.TopicARN(testRegion, testAccountID, wantName)
	topic, ok := client.topics[wantArn]
	if !ok {
		t.Fatal("expected the topic to have been created")
	}
	if got := topic.attributes["KmsMasterKeyId"]; got != "arn:aws:kms:us-east-1:123456789012:key/shared-id" {
		t.Errorf("KmsMasterKeyId = %q, want the shared key's ARN", got)
	}
}

func TestEnsure_IsIdempotentAndPreservesCreatedAt(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}

	ledger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	firstEntry, _ := status.FindManagedResource(ledger, "sns", "events")
	firstCreatedAt := firstEntry.CreatedAt

	ledger, err = Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if len(client.topics) != 1 {
		t.Fatalf("expected exactly one topic after re-reconciling, got %d", len(client.topics))
	}
	gotEntry, _ := status.FindManagedResource(ledger, "sns", "events")
	got := gotEntry.CreatedAt
	if !got.Equal(&firstCreatedAt) {
		t.Errorf("expected CreatedAt to be preserved across reconciles, got %v want %v", got, firstCreatedAt)
	}
}

func TestEnsure_RefusesUnownedExistingTopic(t *testing.T) {
	client := newFakeSNS()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{"team": "someone-else"}}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when a same-named topic exists without our ownership tag")
	}
}

func TestEnsure_AdoptsUntaggedTopic(t *testing.T) {
	client := newFakeSNS()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{"cost-center": "1234"}}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("expected adoption to succeed, got error: %v", err)
	}

	tags := client.topics[topicArn].tags
	if tags["cost-center"] != "1234" {
		t.Errorf("expected pre-existing tags to be preserved through adoption, got %v", tags)
	}
	if !cloudctlaws.IsOwnedBy(tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the topic to be tagged as owned by this CR after adoption")
	}
}

func TestEnsure_RefusesAdoptingTopicOwnedByDifferentCR(t *testing.T) {
	client := newFakeSNS()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{
		cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "some-other-cr"),
		cloudctlaws.OwnerUIDTagKey: "different-uid",
	}}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override a topic already owned by a different AppDependencies CR")
	}
}

// TestEnsure_RefusesAdoptingTopicWithStaleUIDEvenWithAdoptTrue guards
// against the deleted-and-recreated-CR case: a topic tagged with this
// exact CR's own namespace/name, but a different UID, must never be
// silently re-adopted just because adopt:true is set - a name match alone
// is never ownership.
func TestEnsure_RefusesAdoptingTopicWithStaleUIDEvenWithAdoptTrue(t *testing.T) {
	client := newFakeSNS()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{
		cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
		cloudctlaws.OwnerUIDTagKey: "old-uid",
	}}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "new-uid", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override a topic tagged with this CR's name but a stale (different) UID")
	}
}

func TestEnsure_CreatesFIFOTopicWithSuffixAndAttribute(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", FIFO: true}}}

	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	fifoName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256) + ".fifo"
	fifoArn := cloudctlaws.TopicARN(testRegion, testAccountID, fifoName)
	topic, ok := client.topics[fifoArn]
	if !ok {
		t.Fatalf("expected FIFO topic %q to have been created", fifoArn)
	}
	if topic.attributes["FifoTopic"] != "true" {
		t.Errorf("expected FifoTopic attribute to be set, got attributes=%v", topic.attributes)
	}
}

func TestEnsure_ClassifiesTransientAWSErrorsAsRetryable(t *testing.T) {
	client := newFakeSNS()
	client.listTagsForResourceErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when the tag lookup fails")
	}

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) {
		t.Fatalf("expected a *cloudctlaws.ReconcileError in the chain, got %v", err)
	}
	if !reconcileErr.Retryable {
		t.Error("expected a throttling-style error to be classified as retryable")
	}
}

func TestEnsure_ClassifiesPermissionErrorsAsNotRetryable(t *testing.T) {
	client := newFakeSNS()
	client.listTagsForResourceErr = &fakeAWSError{code: "AccessDenied", fault: smithy.FaultClient}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when the tag lookup fails")
	}

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) {
		t.Fatalf("expected a *cloudctlaws.ReconcileError in the chain, got %v", err)
	}
	if reconcileErr.Retryable {
		t.Error("expected a permission-denied error to be classified as not retryable — retrying won't fix an IAM gap")
	}
}

func TestEnsure_PropagatesCreateTopicErrors(t *testing.T) {
	client := newFakeSNS()
	client.createTopicErr = &fakeAWSError{code: "InternalError", fault: smithy.FaultServer}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when topic creation fails")
	}

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) {
		t.Fatalf("expected a *cloudctlaws.ReconcileError in the chain, got %v", err)
	}
	if !reconcileErr.Retryable {
		t.Error("expected a server-fault error to be classified as retryable")
	}
}

func TestEnsure_CorrectsContentBasedDeduplicationDriftOnExistingFIFOTopic(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", FIFO: true}}}
	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	fifoArn := cloudctlaws.TopicARN(testRegion, testAccountID, cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)+".fifo")
	if got := client.topics[fifoArn].attributes["ContentBasedDeduplication"]; got != "false" {
		t.Fatalf("test setup broken: expected ContentBasedDeduplication=false initially, got %q", got)
	}

	dedup := true
	spec.Resources[0].Overrides = &depsv1alpha1.SNSOverrides{ContentBasedDeduplication: &dedup}
	_, err = Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got := client.topics[fifoArn].attributes["ContentBasedDeduplication"]; got != "true" {
		t.Errorf("expected ContentBasedDeduplication drift to be corrected to true, got %q", got)
	}
}

func TestEnsure_SkipsAttributeDriftForNonFIFOTopics(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}

	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256))
	if _, ok := client.topics[topicArn].attributes["ContentBasedDeduplication"]; ok {
		t.Error("expected no ContentBasedDeduplication attribute to be touched for a non-FIFO topic")
	}
}

func TestEnsure_ContinuesToOtherTopicsAfterOneFails(t *testing.T) {
	// Regression test: a failure on one declared topic must not prevent an
	// unrelated topic later in the same list from being attempted.
	client := newFakeSNS()
	badTopicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "orders-events", 256)
	badArn := cloudctlaws.TopicARN(testRegion, testAccountID, badTopicName)
	client.topics[badArn] = &fakeTopic{arn: badArn, tags: map[string]string{"team": "someone-else"}}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{
		{Name: "orders-events"}, // fails: owned by nobody we recognize, no adopt
		{Name: "user-events"},   // unrelated, should still succeed
	}}

	ledger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error from the failing topic")
	}

	goodArn := cloudctlaws.TopicARN(testRegion, testAccountID, cloudctlaws.ResourceName("default", "checkout-service", "sns", "user-events", 256))
	if _, ok := client.topics[goodArn]; !ok {
		t.Error("expected the second topic to still be created despite the first one failing")
	}
	if !status.HasManagedResource(ledger, "sns", "user-events") {
		t.Error("expected a ledger entry for the successfully-created second topic")
	}
}

func TestEnsure_TruncatesTopicNameExceedingSNSLimit(t *testing.T) {
	client := newFakeSNS()
	tooLongKey := strings.Repeat("a", 250)
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: tooLongKey}}}

	_, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if len(client.topics) != 1 {
		t.Error("expected the topic to have been created with a truncated name")
	}
}

func TestEnsure_SkipsRevalidationWithinTrustWindow(t *testing.T) {
	client := newFakeSNS()
	// Never register the topic in the fake, and force ListTagsForResource
	// to error - proving the skip happened by making the ownership-check
	// call unmistakably visible as a failure if it's ever made.
	client.listTagsForResourceErr = errors.New("should not be called: trust window should have skipped this")

	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256))
	// Existence is checked every pass, so the topic must exist; it is
	// untagged, so a successful Ensure also shows ownership wasn't re-read.
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{}}
	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "events",
			ARN:            topicArn,
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{
		{Name: "events", DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v — expected the trust window to skip the AWS call entirely", err)
	}

	entry, entryFound := status.FindManagedResource(updatedLedger, "sns", "events")
	if !entryFound {
		t.Fatal("expected the ledger entry to survive the skip path")
	}
	if entry.ARN != topicArn {
		t.Errorf("expected the cached ARN to be preserved, got %s", entry.ARN)
	}
	if entry.LastVerifiedAt == nil || !entry.LastVerifiedAt.Equal(&fresh) {
		t.Error("expected LastVerifiedAt to stay unchanged since no real verification occurred")
	}
}

func TestEnsure_UpdatesLocalFieldsEvenWhenSkippingRevalidation(t *testing.T) {
	client := newFakeSNS()
	client.listTagsForResourceErr = errors.New("should not be called: trust window should have skipped this")

	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256))
	// Existence is checked every pass, so the topic must exist; it is
	// untagged, so a successful Ensure also shows ownership wasn't re-read.
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{}}
	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "events",
			ARN:            topicArn,
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			Force:          false,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{
		{Name: "events", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete, Force: true},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, _ := status.FindManagedResource(updatedLedger, "sns", "events")
	if entry.DeletionPolicy != depsv1alpha1.DeletionPolicyDelete {
		t.Errorf("expected deletionPolicy to update to Delete even while skipping revalidation, got %s", entry.DeletionPolicy)
	}
	if !entry.Force {
		t.Error("expected force to update to true even while skipping revalidation")
	}
}

func TestEnsure_RevalidatesAfterTrustWindowExpires(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	ledger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	entry, _ := status.FindManagedResource(ledger, "sns", "events")
	entry.LastVerifiedAt = &stale
	status.UpsertManagedResource(&ledger, entry)

	updatedLedger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	updatedEntry, _ := status.FindManagedResource(updatedLedger, "sns", "events")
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

func TestEnsure_CreatingTopic_EmitsCreatedEvent(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if countEvents(*events, "TopicCreated") != 1 {
		t.Errorf("expected exactly one TopicCreated event, got %+v", *events)
	}
}

func TestEnsure_AdoptingTopic_EmitsAdoptedEvent(t *testing.T) {
	client := newFakeSNS()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{"cost-center": "1234"}}
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", Adopt: true}}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if countEvents(*events, "TopicAdopted") != 1 {
		t.Errorf("expected exactly one TopicAdopted event, got %+v", *events)
	}
}

// A topic deleted out-of-band while its ledger entry is still inside the
// trust window must be noticed and recreated on the next pass.
func TestEnsure_RecreatesTopicDeletedOutOfBandWithinTrustWindow(t *testing.T) {
	client := newFakeSNS()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	ledger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256))
	delete(client.topics, topicArn)

	var events []string
	record := func(_, reason, _ string) { events = append(events, reason) }
	if _, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, record); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if _, ok := client.topics[topicArn]; !ok {
		t.Fatal("expected the topic deleted out-of-band to be recreated while its entry was still inside the trust window")
	}
	if !slices.Contains(events, "TopicMissing") {
		t.Errorf("expected a TopicMissing event, got %v", events)
	}
}

func TestEnsure_RefusesToAdoptATopicEncryptedWithAKeyItDoesNotManage(t *testing.T) {
	client := newFakeSNS()
	topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
	topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
	const key = "arn:aws:kms:us-east-1:123456789012:key/team-owned"
	client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{}, attributes: map[string]string{"KmsMasterKeyId": key}}
	kmsClient := kmstest.NewFakeKMSClient()
	kmsClient.AddKey(key, false)

	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", Adopt: true}}}
	_, err := Ensure(context.Background(), client, kmsClient, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != "AdoptionConflict" {
		t.Fatalf("expected an AdoptionConflict for a resource encrypted with a key the spec doesn't name, got %v", err)
	}
	if cloudctlaws.IsOwnedBy(client.topics[topicArn].tags, "default", "checkout-service", "uid-1") {
		t.Error("a refused topic must not be tagged as owned")
	}
}

func TestEnsure_TakesOverATopicFromTheUIDItWasTold(t *testing.T) {
	for name, tc := range map[string]struct {
		from        string
		transferred bool
	}{"the previous UID": {"old-uid", true}, "a different UID": {"another-uid", false}, "no UID": {"", false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeSNS()
			topicName := cloudctlaws.ResourceName("default", "checkout-service", "sns", "events", 256)
			topicArn := cloudctlaws.TopicARN(testRegion, testAccountID, topicName)
			client.topics[topicArn] = &fakeTopic{arn: topicArn, tags: map[string]string{
				cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
				cloudctlaws.OwnerUIDTagKey: "old-uid",
				"team":                     "payments",
			}}
			var events []string
			record := func(_, reason, _ string) { events = append(events, reason) }

			spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
			ctx := cloudctlaws.WithAdoptFromUID(context.Background(), tc.from)
			_, err := Ensure(ctx, client, nil, "default", "checkout-service", "new-uid", testRegion, testAccountID, spec, nil, nil, record)

			tags := client.topics[topicArn].tags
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
			if !slices.Contains(events, cloudctlaws.EventOwnershipTransferred) || slices.Contains(events, "TopicAdopted") {
				t.Errorf("expected OwnershipTransferred and no adoption event, got %v", events)
			}
		})
	}
}

func TestEnsure_RefusesAFlippedFIFOWhileTheOldTopicIsStillTracked(t *testing.T) {
	client := newFakeSNS()
	standard := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	ledger, err := Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, standard, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	topics := len(client.topics)

	flipped := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", FIFO: true}}}
	_, err = Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, flipped, ledger, nil, nil)

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.FIFOChanged {
		t.Fatalf("expected a %s error, got %v", reasons.FIFOChanged, err)
	}
	if len(client.topics) != topics {
		t.Error("a refused flip must not create the other kind of topic")
	}
}
