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
	"errors"
	"strings"
	"testing"
	"time"

	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/smithy-go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientpkg "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func setupQueue(t *testing.T, client *fakeSQS, namespace, crName, name string, deletionPolicy depsv1alpha1.DeletionPolicy, force bool) []depsv1alpha1.ManagedResource {
	t.Helper()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: name, DeletionPolicy: deletionPolicy, Force: force},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, namespace, crName, "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}
	return ledger
}

func findResult(results []CleanupResult, name string) *CleanupResult {
	for i := range results {
		if results[i].Name == name {
			return &results[i]
		}
	}
	return nil
}

func TestCleanup_RetainsByDefaultWhenRemovedFromSpec(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyRetain, false)

	updated, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonRetained {
		t.Errorf("expected orders to be reported Retained, got %+v", results)
	}
	if status.HasManagedResource(updated, "sqs", "orders") {
		t.Error("expected a retained entry that pins no key to leave the ledger")
	}
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected Retain policy to leave the AWS queue in place")
	}
}

func TestCleanup_RelinquishesOwnershipTagForRetainedResource(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyRetain, false)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if !cloudctlaws.IsOwnedBy(client.queues[queueName].tags, "default", "checkout-service", "uid-1") {
		t.Fatal("test setup broken: expected the queue to start out owned by us")
	}

	_, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if cloudctlaws.IsOwnedBy(client.queues[queueName].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the ownership tag to be relinquished once a Retain resource is no longer declared")
	}
}

func TestCleanup_TreatsUnsetDeletionPolicyAsRetain(t *testing.T) {
	// Defensive-coding verification: Cleanup checks "!= Delete", not
	// "== Retain", specifically so a DeletionPolicy that's somehow truly
	// unset (Go's zero value, bypassing the CRD's own default) still falls
	// to the safe side rather than an undefined one. Every other test
	// exercises an explicitly-set DeletionPolicyRetain, which never
	// actually proves this - this one constructs the ledger entry directly
	// with the field left at its zero value.
	client := newFakeSQS()
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	_, err := client.CreateQueue(context.Background(), &sqs.CreateQueueInput{
		QueueName: &queueName,
		Tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	})
	if err != nil {
		t.Fatalf("test setup: CreateQueue() error = %v", err)
	}
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type: resourceType,
			Name: "orders",
			ARN:  "arn:aws:sqs:us-east-1:000000000000:" + queueName,
			// DeletionPolicy deliberately left unset (zero value).
		},
	}

	updated, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonRetained {
		t.Errorf("expected an unset DeletionPolicy to be treated as Retained, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected the queue to survive - an unset DeletionPolicy must never be treated as Delete")
	}
	if status.HasManagedResource(updated, "sqs", "orders") {
		t.Error("expected a retained entry that pins no key to leave the ledger")
	}
}

func TestCleanup_RelinquishIsIdempotent(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyRetain, false)

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil); err != nil {
		t.Fatalf("second Cleanup() on an already-relinquished resource should be a no-op, got error: %v", err)
	}
}

func TestCleanup_HoldsNewlyEligibleQueueForQuietWindowBeforeDeleting(t *testing.T) {
	// Regression-shaped test for the GetQueueAttributes consistency gap:
	// AWS documents its message counters as approximate/eventually
	// consistent, so a queue that looks empty on the very first pass it
	// comes up for deletion must NOT be deleted immediately - only denied
	// and held. Only once the quiet window has elapsed AND it's still
	// confirmed empty should it actually delete.
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)

	updated, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Fatalf("expected orders to be held PendingDeletion on first encounter, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Fatal("expected the queue to survive the first pass even though it's empty right now")
	}
	entry, entryFound := status.FindManagedResource(updated, "sqs", "orders")
	if !entryFound || entry.PendingDeletionSince == nil {
		t.Fatal("expected PendingDeletionSince to be recorded on first encounter")
	}

	updated, results, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, updated, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Fatalf("expected orders to still be PendingDeletion while inside the quiet window, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Fatal("expected the queue to still survive while inside the quiet window")
	}

	past := metav1.NewTime(time.Now().Add(-2 * deletionQuietWindow))
	entry, _ = status.FindManagedResource(updated, "sqs", "orders")
	entry.PendingDeletionSince = &past
	status.UpsertManagedResource(&updated, entry)

	updated, results, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, updated, false, false, nil)
	if err != nil {
		t.Fatalf("third Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r != nil {
		t.Errorf("expected no pending result once actually deleted, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; stillExists {
		t.Error("expected the queue to be deleted once the quiet window elapsed and it's confirmed empty")
	}
	if status.HasManagedResource(updated, "sqs", "orders") {
		t.Error("expected the ledger entry to be removed after deletion")
	}
}

func TestCleanup_KeepsDeclaredResourcesAlone(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	stillDeclared := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	updated, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", stillDeclared, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected no results for a still-declared resource, got %v", results)
	}
	if !status.HasManagedResource(updated, "sqs", "orders") {
		t.Error("expected the still-declared entry to remain in the ledger")
	}
}

func TestCleanup_MakesNoAWSCallsForDeclaredResourceWithNoPendingMarker(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	// If Cleanup does anything beyond an in-memory check for a still-
	// declared resource that was never marked pending deletion, this
	// induced error surfaces it - a still-declared, never-pending resource
	// should be a pure no-op with zero AWS calls.
	client.getQueueUrlErr = errors.New("should not be called: no AWS call is needed here")

	stillDeclared := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}
	_, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", stillDeclared, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v — expected a still-declared, never-pending resource to require no AWS calls at all", err)
	}
}

// advancePastQuietWindow pushes a ledger entry's PendingDeletionSince into
// the past so a subsequent Cleanup() call evaluates the actual emptiness
// check instead of just holding through the mandatory quiet window.
func advancePastQuietWindow(t *testing.T, ledger []depsv1alpha1.ManagedResource, name string) {
	t.Helper()
	entry, entryFound := status.FindManagedResource(ledger, "sqs", name)
	if !entryFound {
		t.Fatalf("test setup broken: no ledger entry named %q", name)
	}
	past := metav1.NewTime(time.Now().Add(-2 * deletionQuietWindow))
	entry.PendingDeletionSince = &past
	status.UpsertManagedResource(&ledger, entry)
}

// advancePastEmptyCheckBackoffStart pushes PendingDeletionSince back far
// enough that status.NeedsEmptyCheck's backoff window has started.
func advancePastEmptyCheckBackoffStart(t *testing.T, ledger []depsv1alpha1.ManagedResource, name string) {
	t.Helper()
	entry, entryFound := status.FindManagedResource(ledger, "sqs", name)
	if !entryFound {
		t.Fatalf("test setup broken: no ledger entry named %q", name)
	}
	past := metav1.NewTime(time.Now().Add(-status.EmptyCheckBackoffStartAfter - time.Minute))
	entry.PendingDeletionSince = &past
	status.UpsertManagedResource(&ledger, entry)
}

// pushLastEmptyCheckIntoThePast backdates a ledger entry's LastEmptyCheckAt
// by d, so a subsequent Cleanup() call sees the backoff interval as elapsed.
func pushLastEmptyCheckIntoThePast(t *testing.T, ledger []depsv1alpha1.ManagedResource, name string, d time.Duration) {
	t.Helper()
	entry, entryFound := status.FindManagedResource(ledger, "sqs", name)
	if !entryFound {
		t.Fatalf("test setup broken: no ledger entry named %q", name)
	}
	past := metav1.NewTime(time.Now().Add(-d))
	entry.LastEmptyCheckAt = &past
	status.UpsertManagedResource(&ledger, entry)
}

func TestCleanup_PendingDeletion_FirstCheckPastBackoffStartStillRunsAndStamps(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastEmptyCheckBackoffStart(t, ledger, "orders")

	client.getQueueAttributesCalls = 0
	updated, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if client.getQueueAttributesCalls != 1 {
		t.Errorf("expected a real check on first encounter past the backoff start, got %d calls", client.getQueueAttributesCalls)
	}
	entry, entryFound := status.FindManagedResource(updated, "sqs", "orders")
	if !entryFound || entry.LastEmptyCheckAt == nil {
		t.Error("expected LastEmptyCheckAt to be stamped after a real check")
	}
}

func TestCleanup_PendingDeletion_SkipsRealCheckWhileBackoffIntervalNotElapsed(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastEmptyCheckBackoffStart(t, ledger, "orders")
	ledger, _, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}

	client.getQueueAttributesCalls = 0
	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("third Cleanup() error = %v", err)
	}
	if client.getQueueAttributesCalls != 0 {
		t.Errorf("expected the backoff interval to skip the real check, got %d calls", client.getQueueAttributesCalls)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected orders to keep reporting PendingDeletion while backed off, got %+v", results)
	}
}

func TestCleanup_PendingDeletion_ChecksAndDeletesOnceBackoffIntervalElapses(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastEmptyCheckBackoffStart(t, ledger, "orders")
	ledger, _, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}

	client.queues[queueName].approxMessages = "0"
	pushLastEmptyCheckIntoThePast(t, ledger, "orders", status.EmptyCheckBaseInterval+time.Minute)

	client.getQueueAttributesCalls = 0
	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("third Cleanup() error = %v", err)
	}
	if client.getQueueAttributesCalls != 1 {
		t.Errorf("expected the elapsed backoff interval to allow a real check, got %d calls", client.getQueueAttributesCalls)
	}
	if _, stillExists := client.queues[queueName]; stillExists {
		t.Error("expected the now-empty queue to be deleted once backoff allowed a re-check")
	}
	if r := findResult(results, "orders"); r != nil {
		t.Errorf("expected no pending-deletion result for a queue that was actually deleted, got %+v", r)
	}
}

func TestCleanup_ReappearedInSpec_ClearsLastEmptyCheckAt(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastEmptyCheckBackoffStart(t, ledger, "orders")
	ledger, _, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if entry, entryFound := status.FindManagedResource(ledger, "sqs", "orders"); !entryFound || entry.LastEmptyCheckAt == nil {
		t.Fatal("test setup broken: expected LastEmptyCheckAt to be stamped before the reappearance check")
	}

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
	}}
	updated, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup (reappeared) error = %v", err)
	}
	entry, entryFound := status.FindManagedResource(updated, "sqs", "orders")
	if !entryFound {
		t.Fatal("expected the ledger entry to survive reappearance")
	}
	if entry.LastEmptyCheckAt != nil {
		t.Error("expected LastEmptyCheckAt cleared alongside PendingDeletionSince on reappearance")
	}
}

func TestCleanup_BlocksDeletingNonEmptyQueueWithoutForce(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	// First pass only enters the mandatory quiet window - the counters
	// aren't evaluated yet on first encounter.
	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastQuietWindow(t, ledger, "orders")

	updated, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected orders to be PendingDeletion, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected the non-empty queue to NOT be deleted")
	}
	entry, entryFound := status.FindManagedResource(updated, "sqs", "orders")
	if !entryFound || entry.PendingDeletionSince == nil {
		t.Error("expected PendingDeletionSince to remain recorded")
	}
}

func TestCleanup_BlocksDeletingQueueWithOnlyInFlightMessages(t *testing.T) {
	// Regression test: ApproximateNumberOfMessages (visible) can read zero
	// while ApproximateNumberOfMessagesNotVisible (in-flight, sent to a
	// consumer but not yet deleted or expired) is non-zero - these are
	// independent counters. A guard checking only the first one would
	// delete a queue a consumer is actively mid-processing on.
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "0"
	client.queues[queueName].approxMessagesHidden = "3"

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastQuietWindow(t, ledger, "orders")

	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected orders to be PendingDeletion due to in-flight messages, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected the queue with in-flight messages to NOT be deleted despite zero visible messages")
	}
}

func TestCleanup_BlocksDeletingQueueWithOnlyDelayedMessages(t *testing.T) {
	// Same regression, for ApproximateNumberOfMessagesDelayed - messages
	// scheduled via DelaySeconds that aren't yet readable.
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "0"
	client.queues[queueName].approxMessagesDelayed = "2"

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastQuietWindow(t, ledger, "orders")

	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected orders to be PendingDeletion due to delayed messages, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected the queue with delayed messages to NOT be deleted despite zero visible messages")
	}
}

func TestCleanup_AddsDenyPolicyWhenMarkingPendingDeletion(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	_, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	policy := client.queues[queueName].policy
	if !strings.Contains(policy, pendingDeletionDenySid) {
		t.Errorf("expected a send-blocking deny policy to be attached once pending deletion, got policy=%s", policy)
	}
	if !strings.Contains(policy, `"sqs:SendMessage"`) {
		t.Errorf("expected the pending-deletion deny to block sqs:SendMessage, got policy=%s", policy)
	}
	if strings.Contains(policy, "SendMessageBatch") {
		t.Errorf("expected no SendMessageBatch action - it's not a recognized SQS action, sqs:SendMessage alone covers batch sends too, got policy=%s", policy)
	}
}

func TestCleanup_RemovesDenyPolicyWhenResourceReturnsToSpec(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	if !strings.Contains(client.queues[queueName].policy, pendingDeletionDenySid) {
		t.Fatal("test setup broken: expected the deny policy to be attached after the first pass")
	}

	backInSpec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", backInSpec, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}

	if strings.Contains(client.queues[queueName].policy, pendingDeletionDenySid) {
		t.Errorf("expected the deny policy to be removed once the resource is declared again, got policy=%s", client.queues[queueName].policy)
	}
	if entry, entryFound := status.FindManagedResource(ledger, "sqs", "orders"); !entryFound || entry.PendingDeletionSince != nil {
		t.Errorf("expected PendingDeletionSince to be cleared once the resource is declared again, got %+v", entry)
	}
}

func TestCleanup_EscalatesToStuckAfterGracePeriod(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	longAgo := metav1.NewTime(time.Now().Add(-2 * PendingDeletionGracePeriod))
	entry, _ := status.FindManagedResource(ledger, "sqs", "orders")
	entry.PendingDeletionSince = &longAgo
	status.UpsertManagedResource(&ledger, entry)

	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonStuckPendingDeletion {
		t.Errorf("expected orders to escalate to StuckPendingDeletion, got %+v", results)
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected the stuck queue to still NOT be force-deleted automatically - that decision is left to a human")
	}
}

func TestCleanup_ForceDeletesNonEmptyQueue(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, true)

	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected force to override the non-empty guard, got %v", results)
	}
	if _, stillExists := client.queues[queueName]; stillExists {
		t.Error("expected force:true to delete the non-empty queue")
	}
}

func TestCleanup_TreatsAlreadyGoneQueueAsSuccess(t *testing.T) {
	// Without treating "already gone" as success, retrying cleanup on a
	// queue a previous attempt had already deleted (e.g. after a transient
	// failure removing the finalizer itself) would wrongly report a
	// failure for a queue that was, in fact, correctly cleaned up already.
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)

	advancePastQuietWindow(t, ledger, "orders")
	// Simulate the queue already having been deleted out from under us.
	delete(client.queues, queueName)

	updated, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v — expected an already-gone queue to be treated as already cleaned up, not a failure", err)
	}
	if status.HasManagedResource(updated, "sqs", "orders") {
		t.Error("expected the ledger entry to be removed for an already-gone queue")
	}
}

func TestCleanup_DoesNotForgetQueueOnTransientLookupError(t *testing.T) {
	// GetQueueUrl failing for any reason (throttling, a permission gap, a
	// network blip) must NOT be treated the same as "the queue doesn't
	// exist" - doing so would silently drop a queue that still exists from
	// the ledger, abandoning it without ever actually deleting or
	// retaining it per policy.
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	advancePastQuietWindow(t, ledger, "orders")
	client.getQueueUrlErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultServer}

	updated, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err == nil {
		t.Fatal("expected a transient GetQueueUrl failure to be reported as an error, not silently swallowed")
	}
	if !status.HasManagedResource(updated, "sqs", "orders") {
		t.Error("expected the ledger entry to survive a transient lookup failure, not be silently forgotten")
	}
}

func TestCleanup_RefusesDeletingUnverifiedOwnership(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	// Simulate the queue's tags having changed out-of-band since we last
	// verified it - e.g. manually re-tagged, or replaced by something else
	// entirely under the same name.
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].tags = map[string]string{"team": "someone-else"}

	_, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err == nil {
		t.Fatal("expected Cleanup to refuse deleting a queue whose ownership tags no longer verify, even though the ledger says we created it")
	}
	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected the queue to NOT be deleted when ownership can't be re-verified")
	}
}

func TestCleanup_KeepsDLQWhenStillDeclared(t *testing.T) {
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DLQ: true, DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected no results for a still-declared queue and its DLQ, got %v", results)
	}
	dlqQueueName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")
	if _, stillExists := client.queues[dlqQueueName]; !stillExists {
		t.Error("expected the DLQ to remain untouched while dlq:true is still declared")
	}
}

func TestCleanup_RemovesDLQWhenDLQDisabled(t *testing.T) {
	client := newFakeSQS()
	withDLQ := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DLQ: true, DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", withDLQ, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	// dlq toggled off, main queue still declared.
	withoutDLQ := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DLQ: false, DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
	}}
	ledger, _, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", withoutDLQ, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastQuietWindow(t, ledger, cloudctlaws.DerivedKey("orders", "dlq"))

	updated, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", withoutDLQ, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}

	dlqQueueName := cloudctlaws.DerivedResourceName("default", "checkout-service", "sqs", 80, "orders", "dlq")
	if _, stillExists := client.queues[dlqQueueName]; stillExists {
		t.Error("expected the DLQ to be deleted once dlq is toggled off (deletionPolicy inherited as Delete)")
	}
	if status.HasManagedResource(updated, "sqs", cloudctlaws.DerivedKey("orders", "dlq")) {
		t.Error("expected the DLQ's ledger entry to be removed")
	}
	mainQueueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	if _, stillExists := client.queues[mainQueueName]; !stillExists {
		t.Error("expected the main queue to be untouched by disabling its DLQ")
	}
}

func TestCleanup_DeletesFIFOQueueByARNDerivedName(t *testing.T) {
	// Regression test: Cleanup must not recompute the AWS queue name from
	// namespace/crName/key (which wouldn't know to append .fifo once the
	// spec entry, and its fifo:true, is gone) - it must derive the real
	// name from the ledger's stored ARN instead.
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", FIFO: true, DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	fifoName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80) + ".fifo"
	if _, exists := client.queues[fifoName]; !exists {
		t.Fatalf("test setup broken: expected FIFO queue %q to exist", fifoName)
	}

	ledger, _, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	advancePastQuietWindow(t, ledger, "orders")

	_, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected a clean delete with no pending results, got %v", results)
	}
	if _, stillExists := client.queues[fifoName]; stillExists {
		t.Error("expected the FIFO queue to actually be deleted, not silently treated as already-gone due to a name mismatch")
	}
}

func TestCleanup_ContinuesToOtherResourcesAfterOneFails(t *testing.T) {
	// Regression test: a failure cleaning up one ledger entry must not
	// prevent an unrelated entry from being processed in the same pass.
	client := newFakeSQS()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
		{Name: "receipts", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	// Corrupt orders' ownership out-of-band so its cleanup fails.
	ordersName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[ordersName].tags = map[string]string{"team": "someone-else"}

	updated, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err == nil {
		t.Fatal("expected an error reported for the corrupted-ownership queue")
	}

	// receipts is a fresh delete candidate, so this first pass only enters
	// its mandatory quiet window rather than deleting it outright - what
	// matters for this regression test is that it was processed at all
	// (i.e. orders failing didn't stop the loop before reaching it).
	if entry, entryFound := status.FindManagedResource(updated, "sqs", "receipts"); !entryFound || entry.PendingDeletionSince == nil {
		t.Error("expected receipts to still be processed into its own pending-deletion window despite orders failing")
	}
	if !status.HasManagedResource(updated, "sqs", "orders") {
		t.Error("expected the failed orders entry to remain in the ledger for retry")
	}
}

func TestCleanup_RelinquishingQueue_EmitsEvent(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyRetain, false)
	recordEvent, events := newEventCollector()

	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, recordEvent); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if len(*events) != 1 || (*events)[0].reason != "QueueOwnershipRelinquished" {
		t.Errorf("expected exactly one QueueOwnershipRelinquished event, got %+v", *events)
	}
}

func TestCleanup_FirstNoticedForDeletion_EmitsPendingEvent(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	recordEvent, events := newEventCollector()

	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, recordEvent); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if len(*events) != 1 || (*events)[0].reason != "QueueDeletionPending" {
		t.Errorf("expected exactly one QueueDeletionPending event, got %+v", *events)
	}
}

func TestCleanup_RedeclaredWhilePending_EmitsCancelledEvent(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}

	recordEvent, events := newEventCollector()
	backInSpec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete}}}
	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", backInSpec, ledger, false, false, recordEvent); err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}

	if len(*events) != 1 || (*events)[0].reason != "QueueDeletionCancelled" {
		t.Errorf("expected exactly one QueueDeletionCancelled event, got %+v", *events)
	}
}

func TestCleanup_DeletingQueue_EmitsDeletedEvent(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)

	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	past := metav1.NewTime(time.Now().Add(-2 * deletionQuietWindow))
	entry, _ := status.FindManagedResource(ledger, "sqs", "orders")
	entry.PendingDeletionSince = &past
	status.UpsertManagedResource(&ledger, entry)

	recordEvent, events := newEventCollector()
	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, recordEvent); err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}

	if len(*events) != 1 || (*events)[0].reason != "QueueDeleted" {
		t.Errorf("expected exactly one QueueDeleted event, got %+v", *events)
	}
}

func TestCleanup_ForceDeleteAll_DeletesNonEmptyQueueImmediately(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	updated, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, true, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if _, stillExists := client.queues[queueName]; stillExists {
		t.Error("expected forceDeleteAll to delete a non-empty queue outright, on the very first pass, " +
			"instead of entering the quiet-window/pending-deletion flow")
	}
	if entry, entryFound := status.FindManagedResource(updated, "sqs", "orders"); entryFound {
		t.Errorf("expected the ledger entry to be removed once actually deleted, got %+v", entry)
	}
}

func TestCleanup_WithoutForceDeleteAll_NonEmptyQueueStaysPendingRegardlessOfForceOverride(t *testing.T) {
	// Companion to the test above: same fixture, forceDeleteAll left false,
	// confirms the override is what made the difference rather than some
	// other change in the fixture.
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	client.queues[queueName].approxMessages = "5"

	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if _, stillExists := client.queues[queueName]; !stillExists {
		t.Error("expected the non-empty queue to survive without forceDeleteAll")
	}
}

func TestCleanup_QueueRemovedFromSpec_TearsDownItsOrphanedSubscriptions(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger := []depsv1alpha1.ManagedResource{
		{Type: resourceType, Name: "orders", ARN: queueARN, DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
	}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, ledger, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}
	if len(snsClient.subscriptions) != 1 {
		t.Fatalf("setup: expected one real subscription, got %d", len(snsClient.subscriptions))
	}

	// "orders" is no longer declared in spec at all - its queue entry
	// stays Retained (relinquished, not deleted), but its subscription is
	// an active delivery path and must be torn down regardless.
	updated, _, err := Cleanup(context.Background(), sqsClient, snsClient, k8sClient,
		"default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if len(snsClient.unsubscribed) != 1 {
		t.Errorf("expected Cleanup to tear down the orphaned subscription, got %d Unsubscribe calls", len(snsClient.unsubscribed))
	}
	ledgerName := subscriptionLedgerName("orders", ref)
	if status.HasManagedResource(updated, subscriptionResourceType, ledgerName) {
		t.Error("expected the subscription ledger entry to be removed")
	}
}

func TestCleanup_StillDeclaredQueue_PrunesSubscriptionWhoseAuthorizationWasRevoked(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger := []depsv1alpha1.ManagedResource{
		{Type: resourceType, Name: "orders", ARN: queueARN, DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
	}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, ledger, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}

	// Producer revokes sharedWith, but "orders" itself (and its
	// subscribesTo entry) is still declared in spec - CleanupSubscriptions
	// re-checks authorization every pass, not just on removal from spec.
	producer.Spec.SNS.Resources[0].SharedWith = nil
	if err := k8sClient.Update(context.Background(), producer); err != nil {
		t.Fatalf("revoking sharedWith: %v", err)
	}

	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, SubscribesTo: []depsv1alpha1.ConsumeRef{ref}},
	}}
	updated, _, err := Cleanup(context.Background(), sqsClient, snsClient, k8sClient,
		"default", "checkout-service", "uid-1", spec, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if len(snsClient.unsubscribed) != 1 {
		t.Errorf("expected Cleanup to tear down the now-unauthorized subscription even though the queue is still declared, got %d Unsubscribe calls", len(snsClient.unsubscribed))
	}
	ledgerName := subscriptionLedgerName("orders", ref)
	if status.HasManagedResource(updated, subscriptionResourceType, ledgerName) {
		t.Error("expected the subscription ledger entry to be removed")
	}
}

// A pending queue waiting out the quiet window or the empty-check backoff
// costs no AWS call at all: the ownership re-check only matters ahead of
// something that changes it.
func TestCleanup_PendingDeletion_ReadsNothingWhileWaiting(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	client.queues[cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)].approxMessages = "5"
	cleanup := func() ([]depsv1alpha1.ManagedResource, []CleanupResult) {
		t.Helper()
		updated, results, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
		if err != nil {
			t.Fatalf("Cleanup() error = %v", err)
		}
		return updated, results
	}

	ledger, _ = cleanup()
	reads := client.getQueueUrlCalls
	for _, phase := range []string{"quiet window", "backoff"} {
		if phase == "backoff" {
			advancePastEmptyCheckBackoffStart(t, ledger, "orders")
			ledger, _ = cleanup() // the real check, which stamps LastEmptyCheckAt
			reads = client.getQueueUrlCalls
		}
		var results []CleanupResult
		ledger, results = cleanup()
		if got := client.getQueueUrlCalls; got != reads {
			t.Errorf("%s: %d reads while waiting, want none", phase, got-reads)
		}
		if r := findResult(results, "orders"); r == nil || r.Reason != CleanupReasonPendingDeletion {
			t.Errorf("%s: expected PendingDeletion, got %+v", phase, results)
		}
	}
}

// subscribedQueue sets up a queue with one authorized SNS subscription and
// returns what a teardown test needs.
func subscribedQueue(t *testing.T, deletionPolicy depsv1alpha1.DeletionPolicy, force bool) (*fakeSQS, *fakeSNSSubscriber, clientpkg.Client, []depsv1alpha1.ManagedResource, string, depsv1alpha1.ConsumeRef) {
	t.Helper()
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	ledger := setupQueue(t, sqsClient, "default", "checkout-service", "orders", deletionPolicy, force)
	queueName := cloudctlaws.ResourceName("default", "checkout-service", "sqs", "orders", 80)
	queue := sqsClient.queues[queueName]
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", queueName, queue.url, queue.arn,
		[]depsv1alpha1.ConsumeRef{ref}, ledger, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}
	if len(snsClient.subscriptions) != 1 {
		t.Fatalf("setup: expected one real subscription, got %d", len(snsClient.subscriptions))
	}
	return sqsClient, snsClient, k8sClient, ledger, queueName, ref
}

// SNS keeps a queue's subscriptions after the queue is deleted, and every
// publish to the topic then fails delivery for them.
func TestCleanup_QueueDeletedInThisPass_StillTearsDownItsSubscriptions(t *testing.T) {
	sqsClient, snsClient, k8sClient, ledger, queueName, ref := subscribedQueue(t, depsv1alpha1.DeletionPolicyDelete, true)

	updated, _, err := Cleanup(context.Background(), sqsClient, snsClient, k8sClient,
		"default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if _, stillExists := sqsClient.queues[queueName]; stillExists {
		t.Fatal("setup: expected the forced queue to be deleted in this pass")
	}
	if len(snsClient.unsubscribed) != 1 {
		t.Errorf("expected the subscription to be removed after its queue was deleted, got %d Unsubscribe calls", len(snsClient.unsubscribed))
	}
	if status.HasManagedResource(updated, subscriptionResourceType, subscriptionLedgerName(queueName, ref)) {
		t.Error("expected the subscription ledger entry to be removed")
	}
}

func TestCleanup_QueueDeletedByHand_StillTearsDownItsSubscriptions(t *testing.T) {
	sqsClient, snsClient, k8sClient, ledger, queueName, ref := subscribedQueue(t, depsv1alpha1.DeletionPolicyRetain, false)
	delete(sqsClient.queues, queueName)

	updated, _, err := Cleanup(context.Background(), sqsClient, snsClient, k8sClient,
		"default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, true, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if len(snsClient.unsubscribed) != 1 {
		t.Errorf("expected the subscription to be removed although its queue is gone, got %d Unsubscribe calls", len(snsClient.unsubscribed))
	}
	if status.HasManagedResource(updated, subscriptionResourceType, subscriptionLedgerName(queueName, ref)) {
		t.Error("expected the subscription ledger entry to be removed, or the CR's deletion would finish with it left behind")
	}
}

// A failed lookup says nothing about whether the queue exists, so it must be
// reported, not skipped. The queue stays declared here so that nothing else in
// the pass reads it first and reports the same failure.
func TestCleanup_ThrottledQueueLookup_IsReportedNotSkippedBySubscriptionTeardown(t *testing.T) {
	sqsClient, snsClient, k8sClient, ledger, queueName, ref := subscribedQueue(t, depsv1alpha1.DeletionPolicyRetain, false)
	sqsClient.getQueueUrlErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultServer}
	// Still declared, no longer subscribed: the subscription is to be removed.
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}

	updated, _, err := Cleanup(context.Background(), sqsClient, snsClient, k8sClient,
		"default", "checkout-service", "uid-1", spec, ledger, false, false, nil)
	if err == nil {
		t.Fatal("expected the throttled lookup to be reported: swallowing it lets a deletion finish, or a repair be skipped, with no sign of it")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Errorf("expected a retryable error for a throttle, got %v", err)
	}
	if len(snsClient.unsubscribed) != 0 {
		t.Errorf("expected no Unsubscribe while the queue's state is unknown, got %d", len(snsClient.unsubscribed))
	}
	if !status.HasManagedResource(updated, subscriptionResourceType, subscriptionLedgerName(queueName, ref)) {
		t.Error("expected the subscription entry to be kept for the next pass")
	}
}

// The URL is only needed to edit the policy of a subscription being removed.
func TestCleanup_ASubscriptionThatStaysCostsNoQueueLookup(t *testing.T) {
	sqsClient, snsClient, k8sClient, ledger, queueName, ref := subscribedQueue(t, depsv1alpha1.DeletionPolicyRetain, false)
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
		{Name: "orders", SubscribesTo: []depsv1alpha1.ConsumeRef{ref}},
	}}
	before := sqsClient.getQueueUrlCalls

	updated, _, err := Cleanup(context.Background(), sqsClient, snsClient, k8sClient,
		"default", "checkout-service", "uid-1", spec, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if got := sqsClient.getQueueUrlCalls - before; got != 0 {
		t.Errorf("GetQueueUrl calls = %d, want none with nothing to remove", got)
	}
	if !status.HasManagedResource(updated, subscriptionResourceType, subscriptionLedgerName(queueName, ref)) {
		t.Error("the subscription that stays was dropped")
	}
}

// A subscription removed elsewhere must not wedge the teardown for ever.
func TestCleanup_SubscriptionAlreadyRemovedInSNS_IsDroppedFromTheLedger(t *testing.T) {
	sqsClient, snsClient, k8sClient, ledger, queueName, ref := subscribedQueue(t, depsv1alpha1.DeletionPolicyRetain, false)
	delete(sqsClient.queues, queueName)
	snsClient.unsubscribeErr = &snstypes.NotFoundException{}

	updated, _, err := Cleanup(context.Background(), sqsClient, snsClient, k8sClient,
		"default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, true, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v, want an already-removed subscription to count as removed", err)
	}
	if status.HasManagedResource(updated, subscriptionResourceType, subscriptionLedgerName(queueName, ref)) {
		t.Error("expected the ledger entry to be dropped")
	}
}

// A ledger entry whose ARN can't be read is damaged. Skipping it would leave its
// subscriptions in place with nothing to say so.
func TestCleanup_MalformedQueueARN_IsReportedBySubscriptionTeardown(t *testing.T) {
	ledger := []depsv1alpha1.ManagedResource{{Type: resourceType, Name: "orders", ARN: "garbage"}}
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}}

	_, _, err := Cleanup(context.Background(), newFakeSQS(), newFakeSNSSubscriber(), nil,
		"default", "checkout-service", "uid-1", spec, ledger, false, false, nil)
	if err == nil {
		t.Fatal("expected the unreadable ARN to be reported")
	}
}
