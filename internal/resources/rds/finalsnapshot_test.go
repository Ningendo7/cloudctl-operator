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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// stuckInstanceCleanup runs Cleanup for a stuck Delete instance, collecting
// event reasons.
type stuckInstanceCleanup struct {
	t      *testing.T
	client *fakeRDS
	ledger []depsv1alpha1.ManagedResource
	events []string
}

func newStuckInstanceCleanup(t *testing.T, snapshotStatus string) *stuckInstanceCleanup {
	t.Helper()
	client := newFakeRDS()
	client.snapshotStatus = snapshotStatus
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)
	return &stuckInstanceCleanup{t: t, client: client, ledger: ledger}
}

func (s *stuckInstanceCleanup) pass() *CleanupResult {
	s.t.Helper()
	record := func(_, reason, _ string) { s.events = append(s.events, reason) }
	ledger, results, err := Cleanup(context.Background(), s.client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, s.ledger, false, record)
	if err != nil {
		s.t.Fatalf("Cleanup() error = %v", err)
	}
	s.ledger = ledger
	return findCleanupResult(results, "orders-db")
}

func (s *stuckInstanceCleanup) snapshot() depsv1alpha1.ManagedResource {
	s.t.Helper()
	entry, found := status.FindManagedResource(s.ledger, snapshotResourceType, "orders-db")
	if !found {
		s.t.Fatal("no final snapshot on record")
	}
	return entry
}

// letRetryWaitPass ages the recorded failure past the retry wait.
func (s *stuckInstanceCleanup) letRetryWaitPass() {
	entry := s.snapshot()
	failedAt := metav1.NewTime(time.Now().Add(-finalSnapshotRetryAfter - time.Minute))
	entry.ObservedStatusSince = &failedAt
	status.UpsertManagedResource(&s.ledger, entry)
}

func (s *stuckInstanceCleanup) count(reason string) int {
	n := 0
	for _, r := range s.events {
		if r == reason {
			n++
		}
	}
	return n
}

// A failure that persists fails every attempt alike, so a few are taken, an
// hour apart, and then it is left to a person, reported once per attempt.
func TestCleanup_AFailedFinalSnapshotIsRetriedAFewTimesThenLeftToAPerson(t *testing.T) {
	s := newStuckInstanceCleanup(t, "failed")
	s.pass() // takes the first
	ids := map[string]bool{s.snapshot().ARN: true}

	for attempt := 1; attempt <= finalSnapshotAttempts; attempt++ {
		if res := s.pass(); res == nil || !res.SnapshotFailed {
			t.Fatalf("attempt %d: result = %+v, want the failure reported", attempt, res)
		}
		if got := s.count("FinalSnapshotFailed"); got != attempt {
			t.Fatalf("attempt %d: FinalSnapshotFailed events = %d, want one per failed attempt", attempt, got)
		}
		calls := s.client.createDBSnapshotCalls
		s.pass()
		if s.client.createDBSnapshotCalls != calls || s.count("FinalSnapshotFailed") != attempt {
			t.Fatalf("attempt %d: retried or reported again before the wait passed", attempt)
		}
		s.letRetryWaitPass()
		s.pass()
		if attempt < finalSnapshotAttempts {
			if s.client.createDBSnapshotCalls != calls+1 || ids[s.snapshot().ARN] {
				t.Fatalf("attempt %d: want a new snapshot under a new ID, got %d calls, %s", attempt, s.client.createDBSnapshotCalls, s.snapshot().ARN)
			}
			ids[s.snapshot().ARN] = true
		} else if s.client.createDBSnapshotCalls != calls {
			t.Fatalf("a snapshot was taken after the last attempt")
		}
	}

	describes := s.client.describeDBSnapshotsCalls
	if res := s.pass(); res == nil || !res.SnapshotFailed || res.Reason != CleanupReasonStuckPendingDeletion {
		t.Errorf("after the last attempt: result = %+v, want the failure still reported", res)
	}
	if s.client.describeDBSnapshotsCalls != describes {
		t.Error("the failed snapshot is still read every pass")
	}
	if got := s.count("FinalSnapshotFailed"); got != finalSnapshotAttempts {
		t.Errorf("FinalSnapshotFailed events = %d, want %d", got, finalSnapshotAttempts)
	}
}

// A later attempt that succeeds is this episode's snapshot, not one of an
// older episode to retire.
func TestCleanup_ARetriedFinalSnapshotThatSucceedsIsKept(t *testing.T) {
	s := newStuckInstanceCleanup(t, "failed")
	s.pass()
	s.pass()
	s.letRetryWaitPass()
	s.pass()
	retried := s.snapshot().ARN
	s.client.setSnapshotStatus(retried, "available")

	if res := s.pass(); res == nil || res.SnapshotFailed {
		t.Errorf("result = %+v, want no failure once a snapshot is available", res)
	}
	entry := s.snapshot()
	if entry.ARN != retried || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("snapshot = %+v, want the retried one Verified", entry)
	}
	if s.client.deleteDBSnapshotCalls != 0 {
		t.Error("the retried snapshot was deleted as if superseded")
	}
}

// With its instance gone there is nothing left to snapshot, and the entry
// would hold the key and be read every pass.
func TestCleanup_AFailedFinalSnapshotOfAGoneInstanceIsDroppedOnce(t *testing.T) {
	s := newStuckInstanceCleanup(t, "failed")
	s.pass()
	for id := range s.client.instances {
		delete(s.client.instances, id)
	}

	s.pass()
	if status.HasManagedResource(s.ledger, snapshotResourceType, "orders-db") {
		t.Fatal("the failed snapshot of a gone instance is still on record")
	}
	if got := s.count("FinalSnapshotFailedInstanceGone"); got != 1 {
		t.Errorf("FinalSnapshotFailedInstanceGone events = %d, want 1", got)
	}
	describes := s.client.describeDBSnapshotsCalls
	s.pass()
	if s.client.describeDBSnapshotsCalls != describes {
		t.Error("something is still read every pass")
	}
}
