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
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func TestEnsure_ABucketDeclaredAgainAfterTheTrustWindowHasItsDeletionCancelled(t *testing.T) {
	client := newFakeS3()
	ledger := setupBucket(t, client, "default", "checkout-service", "receipts", depsv1alpha1.DeletionPolicyDelete, false)
	ledger, _, err := Cleanup(context.Background(), client, "default", "checkout-service", "uid-1", &depsv1alpha1.S3Spec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if !slices.Contains(statementsOf(t, client.buckets[receiptsBucket()].policy), pendingDeletionDenySid) {
		t.Fatal("test setup broken: expected the pending-deletion deny")
	}
	old := metav1.NewTime(time.Now().Add(-status.TrustWindow - time.Minute))
	for i := range ledger {
		ledger[i].LastVerifiedAt = &old
	}

	recordEvent, events := newEventCollector()
	spec := &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{{Name: "receipts", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete}}}
	ledger, err = Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", testRegion, testAccountID, spec, ledger, nil, recordEvent)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "receipts"); entry.PendingDeletionSince == nil {
		t.Fatal("the recheck dropped the pending deletion, leaving the cleanup nothing to cancel")
	}
	ledger, _, err = Cleanup(context.Background(), client, "default", "checkout-service", "uid-1", spec, ledger, false, false, recordEvent)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if slices.Contains(statementsOf(t, client.buckets[receiptsBucket()].policy), pendingDeletionDenySid) {
		t.Errorf("a declared bucket must accept uploads, policy: %s", client.buckets[receiptsBucket()].policy)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "receipts"); entry.PendingDeletionSince != nil {
		t.Error("the pending deletion should be cancelled")
	}
	if countEvents(*events, "BucketDeletionCancelled") != 1 || countEvents(*events, "PendingDeletionDenyLifted") != 0 {
		t.Errorf("expected one BucketDeletionCancelled and no PendingDeletionDenyLifted, got %+v", *events)
	}
}
