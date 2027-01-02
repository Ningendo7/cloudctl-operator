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

package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/awspolicy"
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

// SQS can answer QueueDoesNotExist for about a second after CreateQueue. That
// is a pass to retry, not a failure to report, and the next pass records the
// queue it created instead of creating another.
func TestEnsure_AQueueNotYetReadableAfterCreationIsRetried(t *testing.T) {
	client := newFakeSQS()
	client.notReadableAfterCreate = true
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}

	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("first pass error = %v, want a retryable ReconcileError", err)
	}

	ledger, err = Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	entry, found := status.FindManagedResource(ledger, "sqs", "orders")
	if !found || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Fatalf("expected the queue recorded as Verified, got %+v", entry)
	}
	queue := client.queues[cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)]
	if queue == nil || entry.ARN != queue.arn {
		t.Errorf("recorded ARN = %q, want the created queue's", entry.ARN)
	}
	if client.createQueueCalls != 1 {
		t.Errorf("CreateQueue calls = %d, want 1", client.createQueueCalls)
	}
}

func TestEnsure_CreatesNewQueue(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{
		Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
		},
	}

	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, entryFound := status.FindManagedResource(ledger, "sqs", "orders")
	if !entryFound {
		t.Fatal("expected a ledger entry for orders")
	}
	if entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected Verified state, got %s", entry.State)
	}
	if entry.DeletionPolicy != depsv1alpha1.DeletionPolicyRetain {
		t.Errorf("expected captured deletion policy Retain, got %s", entry.DeletionPolicy)
	}

	wantName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if _, ok := client.queues[wantName]; !ok {
		t.Errorf("expected queue %q to have been created", wantName)
	}
}

func TestEnsure_ProvisionsDedicatedKeyWhenEncryptionEnabled(t *testing.T) {
	client := newFakeSQS()
	kmsClient := kmstest.NewFakeKMSClient()
	spec := &depsv1alpha1.SQSSpec{
		Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
		},
	}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, keyEntryFound := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("sqs", "orders"))
	if !keyEntryFound {
		t.Fatal("expected a dedicated KMS key ledger entry named \"orders-key\"")
	}

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	queue, ok := client.queues[queueName]
	if !ok {
		t.Fatal("expected the queue to have been created")
	}
	if queue.attributes["KmsMasterKeyId"] != keyEntry.ARN {
		t.Errorf("KmsMasterKeyId = %q, want %q", queue.attributes["KmsMasterKeyId"], keyEntry.ARN)
	}
}

func TestEnsure_ARefusedQueueGetsNoDedicatedKey(t *testing.T) {
	for _, tc := range []struct {
		name  string
		queue string
	}{
		{"main queue", cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)},
		{"dlq", cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newFakeSQS()
			kmsClient := kmstest.NewFakeKMSClient()
			client.queues[tc.queue] = &fakeQueue{
				url:        "https://sqs.us-east-1.amazonaws.com/123456789012/" + tc.queue,
				arn:        "arn:aws:sqs:us-east-1:123456789012:" + tc.queue,
				tags:       map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "other-service")},
				attributes: map[string]string{},
			}
			spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
				{Name: "orders", DLQ: true, Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
			}}

			ledger, err := Ensure(context.Background(), client, kmsClient, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.OwnedByAnotherCR {
				t.Fatalf("expected reason %s, got %v", reasons.OwnedByAnotherCR, err)
			}
			if kmsClient.KeyCount() != 0 || len(ledger) != 0 {
				t.Errorf("a refused queue must not get a key: %d keys, ledger %+v", kmsClient.KeyCount(), ledger)
			}
		})
	}
}

func TestEnsure_DLQSharesMainQueuesDedicatedKey(t *testing.T) {
	client := newFakeSQS()
	kmsClient := kmstest.NewFakeKMSClient()
	spec := &depsv1alpha1.SQSSpec{
		Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", DLQ: true, Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
		},
	}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if kmsClient.KeyCount() != 1 {
		t.Fatalf("expected exactly one dedicated key to be created for a queue+DLQ pair, got %d", kmsClient.KeyCount())
	}

	keyEntry, _ := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("sqs", "orders"))
	dlqName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")
	dlq, ok := client.queues[dlqName]
	if !ok {
		t.Fatal("expected the DLQ to have been created")
	}
	if dlq.attributes["KmsMasterKeyId"] != keyEntry.ARN {
		t.Errorf("DLQ KmsMasterKeyId = %q, want the same key as the main queue (%q)", dlq.attributes["KmsMasterKeyId"], keyEntry.ARN)
	}
}

func TestEnsure_CorrectsKmsMasterKeyIdDriftOnExistingQueue(t *testing.T) {
	client := newFakeSQS()
	kmsClient := kmstest.NewFakeKMSClient()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName] = &fakeQueue{
		url:        "https://sqs.us-east-1.amazonaws.com/123456789012/" + queueName,
		arn:        "arn:aws:sqs:us-east-1:123456789012:" + queueName,
		tags:       map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		attributes: map[string]string{},
	}
	spec := &depsv1alpha1.SQSSpec{
		Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
		},
	}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, _ := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("sqs", "orders"))
	if client.queues[queueName].attributes["KmsMasterKeyId"] != keyEntry.ARN {
		t.Errorf("expected drift correction to set KmsMasterKeyId to %q, got %q", keyEntry.ARN, client.queues[queueName].attributes["KmsMasterKeyId"])
	}
}

func TestEnsure_KMSKeyRefRetriesWhenKeyNotYetCreated(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{
		Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", Encryption: &depsv1alpha1.EncryptionSpec{
				KMSKeyRef: "shared-key",
			}},
		},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).Build()

	_, err := Ensure(context.Background(), client, nil, nil, k8sClient, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error - the producer CR doesn't exist yet")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError (self-resolving forward reference), got %v", err)
	}
}

func TestEnsure_KMSKeyRefResolvesAKeyInThisCRsLedger(t *testing.T) {
	client := newFakeSQS()
	ledger := []depsv1alpha1.ManagedResource{{Type: "kms", Name: "shared-key", ARN: "arn:aws:kms:us-east-1:123456789012:key/shared-id"}}
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).Build()
	spec := &depsv1alpha1.SQSSpec{
		Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", Encryption: &depsv1alpha1.EncryptionSpec{
				KMSKeyRef: "shared-key",
			}},
		},
	}

	_, err := Ensure(context.Background(), client, nil, nil, k8sClient, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	queue, ok := client.queues[queueName]
	if !ok {
		t.Fatal("expected the queue to have been created")
	}
	if got := queue.attributes["KmsMasterKeyId"]; got != "arn:aws:kms:us-east-1:123456789012:key/shared-id" {
		t.Errorf("KmsMasterKeyId = %q, want the shared key's ARN", got)
	}
}

func TestEnsure_IsIdempotentAndPreservesCreatedAt(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}

	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	firstEntry, _ := status.FindManagedResource(ledger, "sqs", "orders")
	firstCreatedAt := firstEntry.CreatedAt

	ledger, err = Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if len(client.queues) != 1 {
		t.Fatalf("expected exactly one queue after re-reconciling, got %d", len(client.queues))
	}
	gotEntry, _ := status.FindManagedResource(ledger, "sqs", "orders")
	got := gotEntry.CreatedAt
	if !got.Equal(&firstCreatedAt) {
		t.Errorf("expected CreatedAt to be preserved across reconciles, got %v want %v", got, firstCreatedAt)
	}
}

func TestEnsure_RefusesUnownedExistingQueue(t *testing.T) {
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	// Simulate a pre-existing queue this controller did not create - e.g.
	// hand-created, or owned by something else entirely.
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
		QueueName: &queueName,
		Tags:      map[string]string{"team": "someone-else"},
	})

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when a same-named queue exists without our ownership tag")
	}
}

func TestEnsure_AdoptsUntaggedEmptyQueue(t *testing.T) {
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	// A queue that exists, has no tags at all, and is empty - the only case
	// adopt:true is meant to cover.
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: &queueName})
	client.queues[queueName].tags = nil

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", Adopt: true}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if entry, entryFound := status.FindManagedResource(ledger, "sqs", "orders"); !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected a Verified ledger entry after adoption, got %+v", entry)
	}
	if !cloudctlaws.IsOwnedBy(client.queues[queueName].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the queue to be tagged as owned by this CR after adoption")
	}
}

func TestEnsure_AdoptsQueueWithUnrelatedExistingTags(t *testing.T) {
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	// A legacy queue with ordinary organizational tags (cost-center, team)
	// predating this operator - the primary case adopt:true exists for.
	// Not owned by us, but also nothing suggesting active conflicting
	// management - this should adopt cleanly, preserving the existing tags.
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
		QueueName: &queueName,
		Tags:      map[string]string{"cost-center": "1234", "team": "checkout"},
	})

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("expected adoption to succeed for a queue with only unrelated organizational tags, got error: %v", err)
	}
	tags := client.queues[queueName].tags
	if tags["cost-center"] != "1234" || tags["team"] != "checkout" {
		t.Errorf("expected pre-existing tags to be preserved through adoption, got %v", tags)
	}
	if !cloudctlaws.IsOwnedBy(tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the queue to be tagged as owned by this CR after adoption")
	}
}

func TestEnsure_AdoptsQueueEvenWithMessagesInFlight(t *testing.T) {
	// Deliberate: adoption only checks for a conflicting cloudctl-owner tag,
	// not resource activity. adopt:true is already an explicit, deliberate
	// human act naming a specific resource - the tool doesn't second-guess
	// that with an activity heuristic, which also wouldn't generalize
	// cleanly to other resource types (S3, KMS, ...) anyway.
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: &queueName})
	client.queues[queueName].tags = nil
	client.queues[queueName].approxMessages = "3"

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("expected adoption to succeed regardless of message activity, got error: %v", err)
	}
	if !cloudctlaws.IsOwnedBy(client.queues[queueName].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the queue to be tagged as owned by this CR after adoption")
	}
}

func TestEnsure_RefusesAdoptingQueueOwnedByDifferentCR(t *testing.T) {
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
		QueueName: &queueName,
		Tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "some-other-cr"),
			cloudctlaws.OwnerUIDTagKey: "different-uid",
		},
	})

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override a resource already owned by a different AppDependencies CR")
	}
}

// TestEnsure_RefusesAdoptingQueueWithStaleUIDEvenWithAdoptTrue guards
// against the deleted-and-recreated-CR case: a queue tagged with this
// exact CR's own namespace/name, but a different UID, must never be
// silently re-adopted just because adopt:true is set - a name match alone
// is never ownership.
func TestEnsure_RefusesAdoptingQueueWithStaleUIDEvenWithAdoptTrue(t *testing.T) {
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
		QueueName: &queueName,
		Tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "old-uid",
		},
	})

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", Adopt: true}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "new-uid", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override a queue tagged with this CR's name but a stale (different) UID")
	}
}

func TestEnsure_ClassifiesTransientAWSErrorsAsRetryable(t *testing.T) {
	client := newFakeSQS()
	client.getQueueUrlErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when the queue lookup fails")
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
	client := newFakeSQS()
	client.getQueueUrlErr = &fakeAWSError{code: "AccessDenied", fault: smithy.FaultClient}

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when the queue lookup fails")
	}

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) {
		t.Fatalf("expected a *cloudctlaws.ReconcileError in the chain, got %v", err)
	}
	if reconcileErr.Retryable {
		t.Error("expected a permission-denied error to be classified as not retryable — retrying won't fix an IAM gap")
	}
}

func TestEnsure_TreatsQueueDeletedRecentlyAsRetryable(t *testing.T) {
	client := newFakeSQS()
	client.createQueueErr = &types.QueueDeletedRecently{}

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when the queue was deleted too recently to recreate")
	}

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) {
		t.Fatalf("expected a *cloudctlaws.ReconcileError in the chain, got %v", err)
	}
	if !reconcileErr.Retryable {
		t.Error("expected QueueDeletedRecently to be classified as retryable, not a hard failure")
	}
}

func TestEnsure_CreatesDLQAndSetsRedrivePolicy(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DLQ: true},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	dlqEntry, dlqEntryFound := status.FindManagedResource(ledger, "sqs", cloudctlaws.DerivedKey("orders", "dlq"))
	if !dlqEntryFound {
		t.Fatal("expected a ledger entry for the DLQ")
	}
	dlqQueueName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")
	dlqQueue, ok := client.queues[dlqQueueName]
	if !ok {
		t.Fatalf("expected DLQ queue %q to have been created", dlqQueueName)
	}
	if dlqEntry.ARN != dlqQueue.arn {
		t.Errorf("expected ledger ARN to match the created DLQ's ARN, got %q want %q", dlqEntry.ARN, dlqQueue.arn)
	}

	mainQueueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	mainQueue, ok := client.queues[mainQueueName]
	if !ok {
		t.Fatalf("expected main queue %q to have been created", mainQueueName)
	}
	redrivePolicy := mainQueue.attributes["RedrivePolicy"]
	if redrivePolicy == "" {
		t.Fatal("expected the main queue to have a RedrivePolicy attribute set")
	}
	var policy struct {
		DeadLetterTargetArn string `json:"deadLetterTargetArn"`
		MaxReceiveCount     string `json:"maxReceiveCount"`
	}
	if err := json.Unmarshal([]byte(redrivePolicy), &policy); err != nil {
		t.Fatalf("failed to parse redrive policy: %v", err)
	}
	if policy.DeadLetterTargetArn != dlqQueue.arn {
		t.Errorf("expected redrive policy to target the DLQ's ARN, got %q want %q", policy.DeadLetterTargetArn, dlqQueue.arn)
	}
	if policy.MaxReceiveCount != "5" {
		t.Errorf("expected the default maxReceiveCount of 5, got %q", policy.MaxReceiveCount)
	}
}

// A user-declared queue must never resolve to the same AWS queue as
// another resource's derived dead-letter queue.
func TestEnsure_UserDeclaredQueueDoesNotAliasAnotherQueuesDLQ(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DLQ: true},
		{Name: "orders-dlq"},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if len(client.queues) != 3 {
		names := make([]string, 0, len(client.queues))
		for n := range client.queues {
			names = append(names, n)
		}
		t.Errorf("expected 3 distinct AWS queues (orders, orders's own dlq, and the user's separate orders-dlq queue), got %d: %v", len(client.queues), names)
	}
	if len(ledger) != 3 {
		t.Errorf("expected 3 ledger entries, got %d: %+v", len(ledger), ledger)
	}
}

func TestEnsure_DLQRespectsMaxReceiveCountOverride(t *testing.T) {
	client := newFakeSQS()
	override := int32(10)
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DLQ: true, Overrides: &depsv1alpha1.SQSOverrides{MaxReceiveCount: &override}},
	}}

	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	mainQueueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	var policy struct {
		MaxReceiveCount string `json:"maxReceiveCount"`
	}
	if err := json.Unmarshal([]byte(client.queues[mainQueueName].attributes["RedrivePolicy"]), &policy); err != nil {
		t.Fatalf("failed to parse redrive policy: %v", err)
	}
	if policy.MaxReceiveCount != "10" {
		t.Errorf("expected the overridden maxReceiveCount of 10, got %q", policy.MaxReceiveCount)
	}
}

func TestEnsure_NoDLQMeansNoRedrivePolicy(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}

	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	mainQueueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	dlqQueueName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")
	if _, exists := client.queues[dlqQueueName]; exists {
		t.Error("expected no DLQ to be created when dlq is false")
	}
	if _, ok := client.queues[mainQueueName].attributes["RedrivePolicy"]; ok {
		t.Error("expected no RedrivePolicy attribute when dlq is false")
	}
}

// registerUntaggedQueue puts the queue the trust-window tests' ledger entry
// points at into the fake, without ownership tags. Existence is checked on
// every pass, so it must exist; but were ownership re-verified, an untagged
// queue would be refused, so a successful Ensure shows that check was skipped.
func registerUntaggedQueue(client *fakeSQS) {
	const name = "default-checkout-service-orders"
	client.queues[name] = &fakeQueue{
		url:  "https://sqs.us-east-1.amazonaws.com/000000000000/" + name,
		arn:  "arn:aws:sqs:us-east-1:000000000000:" + name,
		tags: map[string]string{},
	}
}

func TestEnsure_SkipsRevalidationWithinTrustWindow(t *testing.T) {
	client := newFakeSQS()
	registerUntaggedQueue(client)

	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "orders",
			ARN:            "arn:aws:sqs:us-east-1:000000000000:default-checkout-service-orders",
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v — expected the trust window to skip the AWS call entirely", err)
	}

	entry, entryFound := status.FindManagedResource(updatedLedger, "sqs", "orders")
	if !entryFound {
		t.Fatal("expected the ledger entry to survive the skip path")
	}
	if entry.ARN != "arn:aws:sqs:us-east-1:000000000000:default-checkout-service-orders" {
		t.Errorf("expected the cached ARN to be preserved, got %s", entry.ARN)
	}
	if entry.LastVerifiedAt == nil || !entry.LastVerifiedAt.Equal(&fresh) {
		t.Error("expected LastVerifiedAt to stay unchanged since no real verification occurred")
	}
}

func TestEnsure_UpdatesLocalFieldsEvenWhenSkippingRevalidation(t *testing.T) {
	client := newFakeSQS()
	registerUntaggedQueue(client)

	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "orders",
			ARN:            "arn:aws:sqs:us-east-1:000000000000:default-checkout-service-orders",
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			Force:          false,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	// deletionPolicy changed in spec - a pure local edit that shouldn't
	// need an AWS call to take effect, even while skipping revalidation.
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete, Force: true},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, _ := status.FindManagedResource(updatedLedger, "sqs", "orders")
	if entry.DeletionPolicy != depsv1alpha1.DeletionPolicyDelete {
		t.Errorf("expected deletionPolicy to update to Delete even while skipping revalidation, got %s", entry.DeletionPolicy)
	}
	if !entry.Force {
		t.Error("expected force to update to true even while skipping revalidation")
	}
}

func TestEnsure_RevalidatesAfterTrustWindowExpires(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	entry, _ := status.FindManagedResource(ledger, "sqs", "orders")
	entry.LastVerifiedAt = &stale
	status.UpsertManagedResource(&ledger, entry)

	updatedLedger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	updatedEntry, _ := status.FindManagedResource(updatedLedger, "sqs", "orders")
	if updatedEntry.LastVerifiedAt.Equal(&stale) {
		t.Error("expected LastVerifiedAt to be refreshed once the trust window expired and revalidation ran")
	}
}

func TestEnsure_CreatesFIFOQueueWithSuffixAndAttribute(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", FIFO: true},
	}}

	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	fifoName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80) + ".fifo"
	q, ok := client.queues[fifoName]
	if !ok {
		t.Fatalf("expected queue %q to have been created with the .fifo suffix", fifoName)
	}
	if q.attributes["FifoQueue"] != "true" {
		t.Errorf("expected FifoQueue attribute to be set, got attributes=%v", q.attributes)
	}
}

func TestEnsure_FIFOQueueRespectsContentBasedDeduplicationOverride(t *testing.T) {
	client := newFakeSQS()
	dedup := true
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", FIFO: true, Overrides: &depsv1alpha1.SQSOverrides{ContentBasedDeduplication: &dedup}},
	}}

	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	fifoName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80) + ".fifo"
	if client.queues[fifoName].attributes["ContentBasedDeduplication"] != "true" {
		t.Errorf("expected ContentBasedDeduplication attribute to be set, got attributes=%v", client.queues[fifoName].attributes)
	}
}

func TestEnsure_DLQInheritsFIFOFromParent(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", FIFO: true, DLQ: true},
	}}

	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	dlqFifoName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq") + ".fifo"
	q, ok := client.queues[dlqFifoName]
	if !ok {
		t.Fatalf("expected DLQ %q to inherit fifo from its parent queue", dlqFifoName)
	}
	if q.attributes["FifoQueue"] != "true" {
		t.Errorf("expected DLQ to have FifoQueue attribute set, got attributes=%v", q.attributes)
	}
}

func TestEnsure_WiresUpVisibilityTimeoutAtCreation(t *testing.T) {
	client := newFakeSQS()
	timeout := int32(120)
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", Overrides: &depsv1alpha1.SQSOverrides{VisibilityTimeoutSeconds: &timeout}},
	}}

	_, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if got := client.queues[queueName].attributes["VisibilityTimeout"]; got != "120" {
		t.Errorf("expected VisibilityTimeout=120 to be set at creation, got %q", got)
	}
}

func TestEnsure_CorrectsVisibilityTimeoutDriftOnExistingQueue(t *testing.T) {
	client := newFakeSQS()
	initial := int32(30)
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", Overrides: &depsv1alpha1.SQSOverrides{VisibilityTimeoutSeconds: &initial}},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	// Force past the trust window so the "already exists" path (not the
	// skip path) runs, and change the desired value.
	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	entry, _ := status.FindManagedResource(ledger, "sqs", "orders")
	entry.LastVerifiedAt = &stale
	status.UpsertManagedResource(&ledger, entry)

	updated := int32(300)
	spec.Resources[0].Overrides.VisibilityTimeoutSeconds = &updated
	_, err = Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if got := client.queues[queueName].attributes["VisibilityTimeout"]; got != "300" {
		t.Errorf("expected VisibilityTimeout to be corrected to 300, got %q", got)
	}
}

func TestEnsure_CorrectsDriftEvenWithinTrustWindow(t *testing.T) {
	// Attribute drift correction is a different concern from ownership
	// re-verification and must not wait for the trust window to expire.
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}
	// LastVerifiedAt is fresh (just set by the setup call above) - still
	// within the trust window.

	updated := int32(90)
	spec.Resources[0].Overrides = &depsv1alpha1.SQSOverrides{VisibilityTimeoutSeconds: &updated}
	_, err = Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if got := client.queues[queueName].attributes["VisibilityTimeout"]; got != "90" {
		t.Errorf("expected VisibilityTimeout drift to be corrected even within the trust window, got %q", got)
	}
}

func TestEnsure_ContinuesToOtherQueuesAfterOneFails(t *testing.T) {
	// Regression test: a failure on one declared queue must not prevent an
	// unrelated queue later in the same list from being attempted.
	client := newFakeSQS()
	badQueueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
		QueueName: &badQueueName,
		Tags:      map[string]string{"team": "someone-else"},
	})

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders"},   // fails: owned by nobody we recognize, no adopt
		{Name: "receipts"}, // unrelated, should still succeed
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error from the failing queue")
	}

	receiptsName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "receipts", 80)
	if _, ok := client.queues[receiptsName]; !ok {
		t.Error("expected the second queue to still be created despite the first one failing")
	}
	if !status.HasManagedResource(ledger, "sqs", "receipts") {
		t.Error("expected a ledger entry for the successfully-created second queue")
	}
}

func TestEnsure_TruncatesQueueNameExceedingSQSLimit(t *testing.T) {
	// A realistic, non-adversarial combination that happens to exceed
	// SQS's 80-character limit: platform-engineering-production (31) +
	// customer-notification-service (29) + order-confirmation-queue (24),
	// joined by hyphens, is 86 characters.
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "order-confirmation-queue"},
	}}

	_, err := Ensure(context.Background(), client, nil, nil, nil, "platform-engineering-production", "customer-notification-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if len(client.queues) != 1 {
		t.Error("expected the queue to have been created with a truncated name")
	}
}

// An empty-string RedrivePolicy is a valid value that clears the attribute,
// so removing dlq:true from spec must correct the main queue's stale
// RedrivePolicy, not just leave it pointing at a DLQ that Cleanup already
// deleted out from under it.
func TestEnsure_ClearsRedrivePolicyWhenDLQRemoved_AfterTrustWindowExpires(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DLQ: true}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if client.queues[queueName].attributes["RedrivePolicy"] == "" {
		t.Fatal("test setup broken: expected RedrivePolicy to be set after creating with dlq:true")
	}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	entry, _ := status.FindManagedResource(ledger, "sqs", "orders")
	entry.LastVerifiedAt = &stale
	status.UpsertManagedResource(&ledger, entry)

	spec = &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got := client.queues[queueName].attributes["RedrivePolicy"]; got != "" {
		t.Errorf("expected RedrivePolicy to be cleared once dlq:true is removed, got %q", got)
	}
}

// The remaining, narrower gap: within the trust window, with no other
// attribute override present, ensureSingleQueue's own fast path skips the
// AWS round trip entirely on desiredAttributes(opts) being empty - RedrivePolicy
// isn't part of that map, by design, so this specific combination doesn't
// self-correct until the trust window expires (same cadence as ownership
// re-verification), not on the very next reconcile. Fixing that would mean
// dropping the fast-path optimization for every plain queue, not just this
// one, which isn't a trade worth making for a rare, self-healing case.
func TestEnsure_RedrivePolicyRemovalWaitsForTrustWindow_WhenNoOtherAttributeSet(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DLQ: true}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if client.queues[queueName].attributes["RedrivePolicy"] == "" {
		t.Fatal("test setup broken: expected RedrivePolicy to be set after creating with dlq:true")
	}

	spec = &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got := client.queues[queueName].attributes["RedrivePolicy"]; got == "" {
		t.Error("expected RedrivePolicy to still be set within the trust window - this documents the known, narrower residual gap, not a desired outcome")
	}
}

// TestEnsure_SetsRedrivePolicyWhenDLQAddedLater is day-2's DLQ-add
// direction, the counterpart to the DLQ-removed tests above - a plain
// queue created without one, then given dlq:true on a later reconcile,
// even while still within its own trust window (unlike removal, adding a
// DLQ changes desiredAttributes(opts) from empty to non-empty, so the
// fast path's round-trip skip doesn't apply here at all).
func TestEnsure_SetsRedrivePolicyWhenDLQAddedLater(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if client.queues[queueName].attributes["RedrivePolicy"] != "" {
		t.Fatal("test setup broken: expected no RedrivePolicy on a plain queue with no DLQ")
	}

	spec = &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DLQ: true}}}
	if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	dlqName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")
	if _, ok := client.queues[dlqName]; !ok {
		t.Fatal("expected the DLQ to be created once dlq:true is added")
	}
	if got := client.queues[queueName].attributes["RedrivePolicy"]; got == "" {
		t.Error("expected RedrivePolicy to be set on the main queue immediately once dlq:true is added, even within the trust window")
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

func TestEnsure_CreatingQueue_EmitsCreatedEvent(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if countEvents(*events, "QueueCreated") != 1 {
		t.Errorf("expected exactly one QueueCreated event, got %+v", *events)
	}
}

func TestEnsure_CreatingQueueWithDLQ_EmitsCreatedEventForBoth(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DLQ: true}}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	created := 0
	for _, e := range *events {
		if e.reason == "QueueCreated" {
			created++
		}
	}
	if created != 2 {
		t.Errorf("expected two QueueCreated events (main queue + DLQ), got %d in %+v", created, *events)
	}
}

func TestEnsure_AdoptingQueue_EmitsAdoptedEvent(t *testing.T) {
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: &queueName})
	client.queues[queueName].tags = nil
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", Adopt: true}}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if countEvents(*events, "QueueAdopted") != 1 {
		t.Errorf("expected exactly one QueueAdopted event, got %+v", *events)
	}
}

// A queue deleted out-of-band while its ledger entry is still inside the
// trust window must be noticed and recreated on the next pass, not reported
// healthy until the window lapses.
func TestEnsure_RecreatesQueueDeletedOutOfBandWithinTrustWindow(t *testing.T) {
	visibility := int32(60)
	for name, q := range map[string]depsv1alpha1.SQSQueueSpec{
		"plain queue":                  {Name: "orders"},
		"queue with managed attribute": {Name: "orders", Overrides: &depsv1alpha1.SQSOverrides{VisibilityTimeoutSeconds: &visibility}},
	} {
		t.Run(name, func(t *testing.T) {
			client := newFakeSQS()
			spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{q}}
			ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
			if err != nil {
				t.Fatalf("setup Ensure() error = %v", err)
			}
			queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
			delete(client.queues, queueName)

			var events []string
			record := func(_, reason, _ string) { events = append(events, reason) }
			if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, record); err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if _, ok := client.queues[queueName]; !ok {
				t.Fatal("expected the queue deleted out-of-band to be recreated while its entry was still inside the trust window")
			}
			if !slices.Contains(events, "QueueMissing") || !slices.Contains(events, "QueueCreated") {
				t.Errorf("expected QueueMissing and QueueCreated events, got %v", events)
			}
		})
	}
}

func TestEnsure_WithinTrustWindow_OtherLookupErrorsStillSurface(t *testing.T) {
	client := newFakeSQS()
	registerUntaggedQueue(client)
	client.getQueueUrlErr = errors.New("boom")
	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{{
		Type: resourceType, Name: "orders", ARN: "arn:aws:sqs:us-east-1:000000000000:default-checkout-service-orders",
		State: depsv1alpha1.ManagedResourceStateVerified, DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
		CreatedAt: fresh, LastVerifiedAt: &fresh,
	}}
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}

	if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err == nil {
		t.Fatal("expected a lookup failure that isn't 'queue missing' to be reported, not treated as a reason to recreate")
	}
}

// A queue encrypted with a customer key the spec doesn't name is refused:
// the operator would not grant, track or protect that key, and messages
// already in the queue stay encrypted with it.
func TestEnsure_RefusesToAdoptAQueueEncryptedWithAKeyItDoesNotManage(t *testing.T) {
	for name, tc := range map[string]struct {
		awsManaged bool
		refused    bool
	}{"customer key": {false, true}, "AWS-managed key": {true, false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeSQS()
			queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
			const key = "arn:aws:kms:us-east-1:123456789012:key/team-owned"
			_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
				QueueName: &queueName, Attributes: map[string]string{"KmsMasterKeyId": key},
			})
			client.queues[queueName].tags = nil
			kmsClient := kmstest.NewFakeKMSClient()
			kmsClient.AddKey(key, tc.awsManaged)

			spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", Adopt: true}}}
			_, err := Ensure(context.Background(), client, kmsClient, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
			owned := cloudctlaws.IsOwnedBy(client.queues[queueName].tags, "default", "checkout-service", "uid-1")
			if !tc.refused {
				if err != nil || !owned {
					t.Fatalf("expected the queue adopted, got err=%v owned=%v", err, owned)
				}
				return
			}
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != "AdoptionConflict" {
				t.Fatalf("expected an AdoptionConflict for a resource encrypted with a key the spec doesn't name, got %v", err)
			}
			if owned {
				t.Error("a refused queue must not be tagged as owned")
			}
		})
	}
}

// A recreated CR (a restore, a new cluster) has a new UID. Told which UID to
// take over from, it re-tags the queue; told a different one, it refuses.
func TestEnsure_TakesOverAQueueFromTheUIDItWasTold(t *testing.T) {
	for name, tc := range map[string]struct {
		from        string
		transferred bool
	}{"the previous UID": {"old-uid", true}, "a different UID": {"another-uid", false}, "no UID": {"", false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeSQS()
			queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
			_, _ = client.CreateQueue(context.Background(), &sqs.CreateQueueInput{QueueName: &queueName, Tags: map[string]string{
				cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
				cloudctlaws.OwnerUIDTagKey: "old-uid",
				"team":                     "payments",
			}})
			var events []string
			record := func(_, reason, _ string) { events = append(events, reason) }

			spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
			ctx := cloudctlaws.WithAdoptFromUID(context.Background(), tc.from)
			_, err := Ensure(ctx, client, nil, nil, nil, "default", "checkout-service", "new-uid", spec, nil, nil, record)

			tags := client.queues[queueName].tags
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
			if !slices.Contains(events, cloudctlaws.EventOwnershipTransferred) || slices.Contains(events, "QueueAdopted") {
				t.Errorf("expected OwnershipTransferred and no adoption event, got %v", events)
			}
		})
	}
}

// fifo can't be edited on an entry, but removing the entry and adding it back
// with fifo flipped passes that rule while the old queue is still in the
// ledger, and it would be reconciled as if it were the new one.
func TestEnsure_RefusesAFlippedFIFOWhileTheOldQueueIsStillTracked(t *testing.T) {
	client := newFakeSQS()
	standard := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", standard, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	queues := len(client.queues)

	flipped := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", FIFO: true}}}
	_, err = Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", flipped, ledger, nil, nil)

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.FIFOChanged {
		t.Fatalf("expected a %s error, got %v", reasons.FIFOChanged, err)
	}
	if len(client.queues) != queues {
		t.Error("a refused flip must not create the other kind of queue")
	}

	t.Run("a relinquished entry no longer stands for the old queue", func(t *testing.T) {
		released := slices.Clone(ledger)
		released[0] = status.Relinquished(released[0])
		if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", flipped, released, nil, nil); err != nil {
			t.Fatalf("Ensure() error = %v, want the FIFO queue created", err)
		}
	})
}

func TestEnsure_ANewDLQKeepsMessagesFor14DaysAndALaterChangeIsKept(t *testing.T) {
	const retention = "MessageRetentionPeriod"
	for _, fifo := range []bool{false, true} {
		t.Run(fmt.Sprintf("fifo=%t", fifo), func(t *testing.T) {
			client := newFakeSQS()
			spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DLQ: true, FIFO: fifo}}}
			ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
			if err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}

			var dlq *fakeQueue
			for name, q := range client.queues {
				if _, redrives := q.attributes["RedrivePolicy"]; !redrives {
					dlq = q
				} else if got, set := q.attributes[retention]; set {
					t.Errorf("source queue %s was created with retention %s, want SQS's default", name, got)
				}
			}
			if dlq == nil {
				t.Fatal("no dead-letter queue was created")
			}
			if got := dlq.attributes[retention]; got != "1209600" {
				t.Errorf("dead-letter queue retention = %q, want 1209600", got)
			}

			dlq.attributes[retention] = "86400"
			stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
			for i := range ledger {
				ledger[i].LastVerifiedAt = &stale
			}
			if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
				t.Fatalf("Ensure() on the recheck error = %v", err)
			}
			if got := dlq.attributes[retention]; got != "86400" {
				t.Errorf("a retention changed in AWS was rewritten to %q", got)
			}
		})
	}
}

// SQS returns a RedrivePolicy in its own form, with maxReceiveCount a number
// where the request quoted it. Compared as text, the two never match, and a
// queue with a dead-letter queue would be rewritten on every pass.
func TestEnsure_AnIdleQueueWithADLQIsNotRewritten(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DLQ: true}}}
	ensure := func(ledger []depsv1alpha1.ManagedResource) []depsv1alpha1.ManagedResource {
		t.Helper()
		updated, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
		if err != nil {
			t.Fatalf("Ensure() error = %v", err)
		}
		return updated
	}
	ledger := ensure(nil)
	writes := client.setQueueAttributesCalls

	ledger = ensure(ledger)
	if got := client.setQueueAttributesCalls - writes; got != 0 {
		t.Errorf("a pass inside the trust window wrote queue attributes %d times, want 0", got)
	}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	for i := range ledger {
		ledger[i].LastVerifiedAt = &stale
	}
	writes = client.setQueueAttributesCalls
	ensure(ledger)
	if got := client.setQueueAttributesCalls - writes; got != 0 {
		t.Errorf("the recheck wrote queue attributes %d times, want 0", got)
	}
}

// What the comparison must still see: a redrive policy that differs in what
// it says, not in how SQS writes it.
func TestEnsure_ARedrivePolicyThatSaysSomethingElseIsCorrected(t *testing.T) {
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	dlqName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")
	ten := int32(10)
	cases := []struct {
		name      string
		drift     func(client *fakeSQS)
		spec      depsv1alpha1.SQSQueueSpec
		wantCount string
	}{
		{
			name: "the count was changed in AWS",
			drift: func(client *fakeSQS) {
				client.queues[queueName].attributes["RedrivePolicy"] =
					`{"deadLetterTargetArn":"` + client.queues[dlqName].arn + `","maxReceiveCount":9}`
			},
			spec:      depsv1alpha1.SQSQueueSpec{Name: "orders", DLQ: true},
			wantCount: "5",
		},
		{
			name: "the target was changed in AWS",
			drift: func(client *fakeSQS) {
				client.queues[queueName].attributes["RedrivePolicy"] =
					`{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:000000000000:elsewhere","maxReceiveCount":5}`
			},
			spec:      depsv1alpha1.SQSQueueSpec{Name: "orders", DLQ: true},
			wantCount: "5",
		},
		{
			name:      "the spec's count changed",
			drift:     func(*fakeSQS) {},
			spec:      depsv1alpha1.SQSQueueSpec{Name: "orders", DLQ: true, Overrides: &depsv1alpha1.SQSOverrides{MaxReceiveCount: &ten}},
			wantCount: "10",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := newFakeSQS()
			created := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DLQ: true}}}
			ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", created, nil, nil, nil)
			if err != nil {
				t.Fatalf("setup Ensure() error = %v", err)
			}
			tc.drift(client)

			spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{tc.spec}}
			if _, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}

			var policy map[string]any
			if err := json.Unmarshal([]byte(client.queues[queueName].attributes["RedrivePolicy"]), &policy); err != nil {
				t.Fatalf("parsing the queue's RedrivePolicy: %v", err)
			}
			if policy["deadLetterTargetArn"] != client.queues[dlqName].arn || fmt.Sprint(policy["maxReceiveCount"]) != tc.wantCount {
				t.Errorf("RedrivePolicy = %v, want the DLQ %s and a count of %s", policy, client.queues[dlqName].arn, tc.wantCount)
			}
		})
	}
}

// A pass that re-verifies ownership reads each queue's attributes once, for
// the drift check, the ARN and the policy together, and still enforces TLS.
func TestEnsure_AVerificationPassReadsEachQueueOnce(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{
		Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", DLQ: true},
			{Name: "notifications"},
		},
	}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	for i := range ledger {
		ledger[i].LastVerifiedAt = &stale
	}
	for _, q := range client.queues {
		q.policy = ""
	}
	client.getQueueAttributesCalls, client.setQueueAttributesCalls = 0, 0

	ledger, err = Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if got, want := client.getQueueAttributesCalls, len(client.queues); got != want {
		t.Errorf("GetQueueAttributes calls = %d, want %d (one per queue)", got, want)
	}
	for name, q := range client.queues {
		if !strings.Contains(q.policy, awspolicy.InsecureTransportSid) {
			t.Errorf("queue %s policy = %q, want the TLS statement back", name, q.policy)
		}
	}
	for _, e := range ledger {
		if e.LastVerifiedAt == nil || !e.LastVerifiedAt.After(stale.Time) || e.ARN == "" {
			t.Errorf("ledger entry %s = %+v, want re-verified with its ARN", e.Name, e)
		}
	}
}
