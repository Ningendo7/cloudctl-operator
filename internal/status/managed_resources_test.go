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

package status

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
)

func TestUpsertAndFindManagedResource(t *testing.T) {
	var ledger []depsv1alpha1.ManagedResource

	UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{Type: "sqs", Name: "orders", ARN: "arn:1"})
	if got, ok := FindManagedResource(ledger, "sqs", "orders"); !ok || got.ARN != "arn:1" {
		t.Fatalf("expected to find inserted entry, got %+v", got)
	}

	UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{Type: "sqs", Name: "orders", ARN: "arn:2"})
	if len(ledger) != 1 {
		t.Fatalf("expected upsert to update in place, not append; got %d entries", len(ledger))
	}
	if got, _ := FindManagedResource(ledger, "sqs", "orders"); got.ARN != "arn:2" {
		t.Fatalf("expected updated ARN, got %+v", got)
	}
}

func TestRemoveManagedResource(t *testing.T) {
	ledger := []depsv1alpha1.ManagedResource{
		{Type: "sqs", Name: "orders"},
		{Type: "sqs", Name: "receipts"},
	}

	RemoveManagedResource(&ledger, "sqs", "orders")
	if len(ledger) != 1 || ledger[0].Name != "receipts" {
		t.Fatalf("expected only receipts to remain, got %+v", ledger)
	}

	// Removing something absent is a no-op, not an error.
	RemoveManagedResource(&ledger, "sqs", "does-not-exist")
	if len(ledger) != 1 {
		t.Fatalf("expected no change removing an absent entry, got %+v", ledger)
	}
}

func TestNeedsRevalidation(t *testing.T) {
	now := time.Now()
	stale := metav1.NewTime(now.Add(-2 * TrustWindow))
	fresh := metav1.NewTime(now.Add(-1 * time.Minute))
	future := metav1.NewTime(now.Add(24 * time.Hour))

	cases := []struct {
		name  string
		entry depsv1alpha1.ManagedResource
		want  bool
	}{
		{"never verified", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateVerified}, true},
		{"tag pending is always revalidated", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateTagPending, LastVerifiedAt: &fresh}, true},
		{"verified and fresh", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateVerified, LastVerifiedAt: &fresh}, false},
		{"verified but stale", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateVerified, LastVerifiedAt: &stale}, true},
		{"verified in the future", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateVerified, LastVerifiedAt: &future}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NeedsRevalidation(tc.entry); got != tc.want {
				t.Errorf("NeedsRevalidation() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNeedsEmptyCheck(t *testing.T) {
	now := time.Now()
	since := func(age time.Duration) *metav1.Time {
		t := metav1.NewTime(now.Add(-age))
		return &t
	}

	cases := []struct {
		name  string
		entry depsv1alpha1.ManagedResource
		want  bool
	}{
		{
			"never marked pending",
			depsv1alpha1.ManagedResource{},
			true,
		},
		{
			"within the no-backoff window, never checked",
			depsv1alpha1.ManagedResource{PendingDeletionSince: since(1 * time.Hour)},
			true,
		},
		{
			"within the no-backoff window, checked a minute ago",
			depsv1alpha1.ManagedResource{
				PendingDeletionSince: since(1 * time.Hour),
				LastEmptyCheckAt:     since(1 * time.Minute),
			},
			true,
		},
		{
			"backoff just started, never checked",
			depsv1alpha1.ManagedResource{PendingDeletionSince: since(EmptyCheckBackoffStartAfter + time.Minute)},
			true,
		},
		{
			"backoff just started, checked well inside the base interval",
			depsv1alpha1.ManagedResource{
				PendingDeletionSince: since(EmptyCheckBackoffStartAfter + time.Minute),
				LastEmptyCheckAt:     since(1 * time.Minute),
			},
			false,
		},
		{
			"backoff just started, base interval elapsed",
			depsv1alpha1.ManagedResource{
				PendingDeletionSince: since(EmptyCheckBackoffStartAfter + time.Minute),
				LastEmptyCheckAt:     since(EmptyCheckBaseInterval + time.Minute),
			},
			true,
		},
		{
			"one day into backoff, interval has doubled",
			depsv1alpha1.ManagedResource{
				PendingDeletionSince: since(EmptyCheckBackoffStartAfter + 24*time.Hour),
				LastEmptyCheckAt:     since(EmptyCheckBaseInterval + time.Minute),
			},
			false,
		},
		{
			"far past the cap, interval never exceeds EmptyCheckMaxInterval",
			depsv1alpha1.ManagedResource{
				PendingDeletionSince: since(EmptyCheckBackoffStartAfter + 30*24*time.Hour),
				LastEmptyCheckAt:     since(EmptyCheckMaxInterval - time.Minute),
			},
			false,
		},
		{
			"far past the cap, interval elapsed",
			depsv1alpha1.ManagedResource{
				PendingDeletionSince: since(EmptyCheckBackoffStartAfter + 30*24*time.Hour),
				LastEmptyCheckAt:     since(EmptyCheckMaxInterval + time.Minute),
			},
			true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NeedsEmptyCheck(tc.entry); got != tc.want {
				t.Errorf("NeedsEmptyCheck() = %v, want %v", got, tc.want)
			}
		})
	}
}

// Resource packages rebuild entries from scratch; the key ARN recorded on
// an entry must survive that, or the key could be deleted under its data.
func TestUpsertManagedResource_KeepsTheRecordedKMSKeyARN(t *testing.T) {
	ledger := []depsv1alpha1.ManagedResource{{Type: "sqs", Name: "orders", KMSKeyARN: "arn:key-a"}}
	UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{Type: "sqs", Name: "orders", State: depsv1alpha1.ManagedResourceStateVerified})
	if ledger[0].KMSKeyARN != "arn:key-a" {
		t.Errorf("rebuilt entry lost its key ARN: %+v", ledger[0])
	}
	UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{Type: "sqs", Name: "orders", KMSKeyARN: "arn:key-b"})
	if ledger[0].KMSKeyARN != "arn:key-b" {
		t.Errorf("an explicit new key ARN should replace the old one: %+v", ledger[0])
	}
}

func TestUpsertManagedResource_KeepsThePreviousKeysUnlessGivenNew(t *testing.T) {
	ledger := []depsv1alpha1.ManagedResource{{Type: "sqs", Name: "orders", PreviousKMSKeyARNs: []string{"arn:key-a"}}}
	UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{Type: "sqs", Name: "orders", State: depsv1alpha1.ManagedResourceStateVerified})
	if len(ledger[0].PreviousKMSKeyARNs) != 1 || ledger[0].PreviousKMSKeyARNs[0] != "arn:key-a" {
		t.Errorf("rebuilt entry lost its previous keys: %+v", ledger[0])
	}
	UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{Type: "sqs", Name: "orders", PreviousKMSKeyARNs: []string{}})
	if len(ledger[0].PreviousKMSKeyARNs) != 0 {
		t.Errorf("an explicit empty list should clear the previous keys: %+v", ledger[0])
	}
}

func TestNeedsRelinquishedRecheck(t *testing.T) {
	at := func(age time.Duration) *metav1.Time {
		ts := metav1.NewTime(time.Now().Add(-age))
		return &ts
	}
	tests := []struct {
		name  string
		entry depsv1alpha1.ManagedResource
		want  bool
	}{
		{"just relinquished", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateRelinquished, LastVerifiedAt: at(time.Minute)}, false},
		{"due", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateRelinquished, LastVerifiedAt: at(RelinquishedRecheckInterval + time.Minute)}, true},
		{"never looked at", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateRelinquished}, true},
		{"not relinquished", depsv1alpha1.ManagedResource{State: depsv1alpha1.ManagedResourceStateVerified, LastVerifiedAt: at(48 * time.Hour)}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := NeedsRelinquishedRecheck(tc.entry); got != tc.want {
				t.Errorf("NeedsRelinquishedRecheck() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestUpsertManagedResource_KeepsTheStampedDecisionsOfARebuiltEntry(t *testing.T) {
	ledger := []depsv1alpha1.ManagedResource{{
		Type: "kms", Name: "shared", OnDelete: depsv1alpha1.OnDeleteRetain, HeldBy: []string{"sqs/orders"},
	}}

	UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{Type: "kms", Name: "shared", ARN: "arn:aws:kms:us-east-1:123456789012:key/k"})

	if ledger[0].OnDelete != depsv1alpha1.OnDeleteRetain || len(ledger[0].HeldBy) != 1 {
		t.Errorf("a rebuilt entry should keep onDelete and heldBy until they are stamped again, got %+v", ledger[0])
	}
}

func TestVerifiedSince(t *testing.T) {
	now := metav1.Now()
	earlier := metav1.NewTime(now.Add(-time.Minute))
	at := func(v *metav1.Time) depsv1alpha1.ManagedResource {
		return depsv1alpha1.ManagedResource{LastVerifiedAt: v}
	}

	for name, tc := range map[string]struct {
		before, after depsv1alpha1.ManagedResource
		want          bool
	}{
		"verified for the first time": {at(nil), at(&now), true},
		"verified again":              {at(&earlier), at(&now), true},
		"trusted from the ledger":     {at(&now), at(&now), false},
		"never verified":              {at(nil), at(nil), false},
		"verification lost":           {at(&now), at(nil), false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := VerifiedSince(tc.before, tc.after); got != tc.want {
				t.Errorf("VerifiedSince() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestKeepRecorded_ARebuiltEntryKeepsItsCreationAndPendingDeletion(t *testing.T) {
	created := metav1.NewTime(time.Now().Add(-48 * time.Hour))
	since := metav1.NewTime(time.Now().Add(-time.Hour))
	checked := metav1.NewTime(time.Now().Add(-time.Minute))
	ledger := []depsv1alpha1.ManagedResource{{
		Type: "sqs", Name: "orders", CreatedAt: created, PendingDeletionSince: &since, LastEmptyCheckAt: &checked,
	}}

	rebuilt := depsv1alpha1.ManagedResource{Type: "sqs", Name: "orders", CreatedAt: metav1.Now()}
	KeepRecorded(ledger, &rebuilt)
	if !rebuilt.CreatedAt.Equal(&created) || rebuilt.PendingDeletionSince != &since || rebuilt.LastEmptyCheckAt != &checked {
		t.Errorf("rebuilt entry lost what was recorded: %+v", rebuilt)
	}

	fresh := depsv1alpha1.ManagedResource{Type: "sqs", Name: "payments", CreatedAt: metav1.Now()}
	want := fresh.CreatedAt
	KeepRecorded(ledger, &fresh)
	if !fresh.CreatedAt.Equal(&want) || fresh.PendingDeletionSince != nil {
		t.Errorf("an entry with nothing recorded should be left as built: %+v", fresh)
	}
}
