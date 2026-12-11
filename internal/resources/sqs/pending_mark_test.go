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

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func TestEnsure_AQueueDeclaredAgainAfterTheTrustWindowHasItsDeletionCancelled(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyDelete, false)
	q := ordersQueue(t, client)
	q.approxMessages = "3" // not empty, so the deletion waits
	ledger, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if !strings.Contains(q.policy, pendingDeletionDenySid) {
		t.Fatalf("test setup broken: expected the pending-deletion deny, got %s", q.policy)
	}
	expireTrust(ledger)

	recordEvent, events := newEventCollector()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete}}}
	ledger, err = Ensure(context.Background(), client, nil, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, recordEvent)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "orders"); entry.PendingDeletionSince == nil {
		t.Fatal("the recheck dropped the pending deletion, leaving the cleanup nothing to cancel")
	}
	ledger, _, err = Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, false, false, recordEvent)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if strings.Contains(q.policy, pendingDeletionDenySid) {
		t.Errorf("a declared queue must accept sends, policy: %s", q.policy)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "orders"); entry.PendingDeletionSince != nil {
		t.Error("the pending deletion should be cancelled")
	}
	if countEvents(*events, "QueueDeletionCancelled") != 1 || countEvents(*events, "PendingDeletionDenyLifted") != 0 {
		t.Errorf("expected one QueueDeletionCancelled and no PendingDeletionDenyLifted, got %+v", *events)
	}
}

func TestCleanup_AQueueLetGoKeepsItsTagsUntilItsDenyIsGone(t *testing.T) {
	client := newFakeSQS()
	ledger := setupQueue(t, client, "default", "checkout-service", "orders", depsv1alpha1.DeletionPolicyRetain, false)
	q := ordersQueue(t, client)
	if err := addPendingDeletionDeny(context.Background(), client, q.url, q.arn); err != nil {
		t.Fatalf("addPendingDeletionDeny() error = %v", err)
	}

	client.setPolicyErr = errors.New("AccessDenied")
	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil); err == nil {
		t.Fatal("expected the failed policy write to fail the pass")
	}
	if !cloudctlaws.IsOwnedBy(q.tags, "default", "checkout-service", "uid-1") {
		t.Fatalf("the queue was let go with its deny still in place: tags %v", q.tags)
	}

	client.setPolicyErr = nil
	if _, _, err := Cleanup(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.SQSSpec{}, ledger, false, false, nil); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if strings.Contains(q.policy, pendingDeletionDenySid) {
		t.Errorf("a retained queue must accept sends, policy: %s", q.policy)
	}
	if cloudctlaws.IsOwnedBy(q.tags, "default", "checkout-service", "uid-1") {
		t.Errorf("the queue was not let go: tags %v", q.tags)
	}
}
