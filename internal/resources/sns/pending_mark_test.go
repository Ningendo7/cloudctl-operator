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
	"strings"
	"testing"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func TestEnsure_ATopicDeclaredAgainAfterTheTrustWindowHasItsDeletionCancelled(t *testing.T) {
	client := newFakeSNS()
	ledger := setupTopic(t, client, "default", "checkout-service", "events", depsv1alpha1.DeletionPolicyDelete, false)
	topic := eventsTopic(t, client)
	topic.subscriptions = 1 // not empty, so the deletion waits
	ledger, _, err := Cleanup(context.Background(), client, "default", "checkout-service", "uid-1", &depsv1alpha1.SNSSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if !strings.Contains(topic.policy, pendingDeletionDenySid) {
		t.Fatalf("test setup broken: expected the pending-deletion deny, got %s", topic.policy)
	}
	expireTrust(ledger)

	recordEvent, events := newEventCollector()
	spec := &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete}}}
	ledger, err = Ensure(context.Background(), client, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, recordEvent)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "events"); entry.PendingDeletionSince == nil {
		t.Fatal("the recheck dropped the pending deletion, leaving the cleanup nothing to cancel")
	}
	ledger, _, err = Cleanup(context.Background(), client, "default", "checkout-service", "uid-1", spec, ledger, false, false, recordEvent)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if strings.Contains(topic.policy, pendingDeletionDenySid) {
		t.Errorf("a declared topic must accept publishes, policy: %s", topic.policy)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "events"); entry.PendingDeletionSince != nil {
		t.Error("the pending deletion should be cancelled")
	}
	if countEvents(*events, "TopicDeletionCancelled") != 1 || countEvents(*events, "PendingDeletionDenyLifted") != 0 {
		t.Errorf("expected one TopicDeletionCancelled and no PendingDeletionDenyLifted, got %+v", *events)
	}
}

func TestCleanup_ATopicLetGoKeepsItsTagsUntilItsDenyIsGone(t *testing.T) {
	client := newFakeSNS()
	ledger := setupTopic(t, client, "default", "checkout-service", "events", depsv1alpha1.DeletionPolicyRetain, false)
	topic := eventsTopic(t, client)
	if err := addPendingDeletionDeny(context.Background(), client, topic.arn); err != nil {
		t.Fatalf("addPendingDeletionDeny() error = %v", err)
	}

	client.setPolicyErr = errors.New("AccessDenied")
	if _, _, err := Cleanup(context.Background(), client, "default", "checkout-service", "uid-1", &depsv1alpha1.SNSSpec{}, ledger, false, false, nil); err == nil {
		t.Fatal("expected the failed policy write to fail the pass")
	}
	if !cloudctlaws.IsOwnedBy(topic.tags, "default", "checkout-service", "uid-1") {
		t.Fatalf("the topic was let go with its deny still in place: tags %v", topic.tags)
	}

	client.setPolicyErr = nil
	if _, _, err := Cleanup(context.Background(), client, "default", "checkout-service", "uid-1", &depsv1alpha1.SNSSpec{}, ledger, false, false, nil); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if strings.Contains(topic.policy, pendingDeletionDenySid) {
		t.Errorf("a retained topic must accept publishes, policy: %s", topic.policy)
	}
	if cloudctlaws.IsOwnedBy(topic.tags, "default", "checkout-service", "uid-1") {
		t.Errorf("the topic was not let go: tags %v", topic.tags)
	}
}
