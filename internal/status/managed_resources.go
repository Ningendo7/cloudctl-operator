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
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"context"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
)

// TrustWindow is how long a Verified ledger entry is trusted before it must
// be revalidated against the AWS-side ownership tag again. A stale-but-
// present ledger entry is enough to justify a read/re-check; it is never by
// itself enough to justify a mutating or destructive action once its
// window has expired.
const TrustWindow = 10 * time.Minute

// FindManagedResource returns a copy of the ledger entry for the given
// type/name. A copy, not a pointer into resources: a later Upsert can
// reallocate the slice and leave a pointer reading stale data, and a write
// through one would silently not reach the ledger. Change an entry by
// passing the modified copy to UpsertManagedResource.
func FindManagedResource(resources []depsv1alpha1.ManagedResource, resourceType, name string) (depsv1alpha1.ManagedResource, bool) {
	for _, r := range resources {
		if r.Type == resourceType && r.Name == name {
			return r, true
		}
	}
	return depsv1alpha1.ManagedResource{}, false
}

// FindHeldResource is FindManagedResource for a resource the CR still holds.
// A relinquished entry stays only to keep its key and to notice the resource
// going, so nothing is granted, published or mirrored on it.
func FindHeldResource(resources []depsv1alpha1.ManagedResource, resourceType, name string) (depsv1alpha1.ManagedResource, bool) {
	entry, found := FindManagedResource(resources, resourceType, name)
	return entry, found && entry.State != depsv1alpha1.ManagedResourceStateRelinquished
}

// KeepRecorded copies onto a rebuilt entry what the check that rebuilt it
// can't know: when the resource was created, and a pending deletion, which
// the cleanup in the same pass cancels, lifting its deny. Without it, a
// resource declared again after its trust window had no deletion left to
// cancel.
func KeepRecorded(resources []depsv1alpha1.ManagedResource, entry *depsv1alpha1.ManagedResource) {
	existing, found := FindManagedResource(resources, entry.Type, entry.Name)
	if !found {
		return
	}
	entry.CreatedAt = existing.CreatedAt
	entry.PendingDeletionSince = existing.PendingDeletionSince
	entry.LastEmptyCheckAt = existing.LastEmptyCheckAt
}

// HasManagedResource reports whether the ledger has an entry for the given
// type/name.
func HasManagedResource(resources []depsv1alpha1.ManagedResource, resourceType, name string) bool {
	_, ok := FindManagedResource(resources, resourceType, name)
	return ok
}

// UpsertManagedResource inserts or updates a ledger entry, matched by
// type+name. An update that doesn't set KMSKeyARN or PreviousKMSKeyARNs keeps
// what is already recorded: the resource packages rebuild entries from
// scratch, and losing them would let a key be deleted while data it encrypts
// still exists.
// OnDelete and HeldBy are kept the same way, since they are stamped once at
// the end of a pass and a rebuilt entry would otherwise change status twice.
func UpsertManagedResource(resources *[]depsv1alpha1.ManagedResource, entry depsv1alpha1.ManagedResource) {
	for i := range *resources {
		if (*resources)[i].Type == entry.Type && (*resources)[i].Name == entry.Name {
			if entry.KMSKeyARN == "" {
				entry.KMSKeyARN = (*resources)[i].KMSKeyARN
			}
			if entry.PreviousKMSKeyARNs == nil {
				entry.PreviousKMSKeyARNs = (*resources)[i].PreviousKMSKeyARNs
			}
			if entry.OnDelete == "" {
				entry.OnDelete = (*resources)[i].OnDelete
			}
			if entry.HeldBy == nil {
				entry.HeldBy = (*resources)[i].HeldBy
			}
			(*resources)[i] = entry
			return
		}
	}
	*resources = append(*resources, entry)
}

// RemoveManagedResource deletes a ledger entry by type+name. No-op if absent.
func RemoveManagedResource(resources *[]depsv1alpha1.ManagedResource, resourceType, name string) {
	filtered := make([]depsv1alpha1.ManagedResource, 0, len(*resources))
	for _, r := range *resources {
		if r.Type == resourceType && r.Name == name {
			continue
		}
		filtered = append(filtered, r)
	}
	*resources = filtered
}

// Relinquished marks entry as no longer tagged as ours, so declaring it
// again needs adopt at once. LastVerifiedAt becomes the time it was last
// looked at, which NeedsRelinquishedRecheck counts from.
func Relinquished(entry depsv1alpha1.ManagedResource) depsv1alpha1.ManagedResource {
	now := metav1.Now()
	entry.State = depsv1alpha1.ManagedResourceStateRelinquished
	entry.LastVerifiedAt = &now
	return entry
}

// RelinquishedRecheckInterval is how often a relinquished entry is checked
// for its resource still existing. Nothing else reads such a resource, and an
// entry for one deleted by hand would keep its encryption key and its
// security group alive.
const RelinquishedRecheckInterval = 24 * time.Hour

// NeedsRelinquishedRecheck reports whether a relinquished entry is due its
// check that the resource still exists.
func NeedsRelinquishedRecheck(entry depsv1alpha1.ManagedResource) bool {
	if entry.State != depsv1alpha1.ManagedResourceStateRelinquished {
		return false
	}
	return entry.LastVerifiedAt == nil || time.Since(entry.LastVerifiedAt.Time) > RelinquishedRecheckInterval
}

// NeedsRevalidation reports whether a ledger entry's trust window has
// expired (or it was never verified, or it isn't Verified in the first
// place) and must be re-checked against the AWS-side ownership tag before
// being used for any mutating action.
func NeedsRevalidation(entry depsv1alpha1.ManagedResource) bool {
	if entry.State != depsv1alpha1.ManagedResourceStateVerified {
		return true
	}
	if entry.LastVerifiedAt == nil {
		return true
	}
	// A time in the future was not written by this operator's clock, so it
	// proves nothing; trusting it would never expire.
	age := time.Since(entry.LastVerifiedAt.Time)
	return age < 0 || age > TrustWindow
}

// VerifiedSince reports whether after was verified against AWS later than
// before was: the entry went through a full ownership check in between, as
// opposed to being trusted from the ledger. Work that only needs doing once
// per trust window, not on every pass, keys off it.
func VerifiedSince(before, after depsv1alpha1.ManagedResource) bool {
	if after.LastVerifiedAt == nil {
		return false
	}
	return before.LastVerifiedAt == nil || after.LastVerifiedAt.After(before.LastVerifiedAt.Time)
}

// EmptyCheckBackoffStartAfter is how long a resource can sit pending
// deletion before its emptiness checks start backing off at all - long
// enough that an actively-managed drain is never affected by it.
const EmptyCheckBackoffStartAfter = 24 * time.Hour

// EmptyCheckBaseInterval is the required gap once backoff starts, doubling
// once per additional elapsed day.
const EmptyCheckBaseInterval = 10 * time.Minute

// EmptyCheckMaxInterval caps how infrequently a long-neglected resource
// pending deletion gets checked, so it's never abandoned outright.
const EmptyCheckMaxInterval = 20 * time.Hour

// NeedsEmptyCheck reports whether enough time has passed to justify
// another real AWS emptiness check for a resource pending deletion. Always
// true within EmptyCheckBackoffStartAfter of PendingDeletionSince or before
// any check has run; after that, gated by the doubling interval above.
func NeedsEmptyCheck(entry depsv1alpha1.ManagedResource) bool {
	if entry.PendingDeletionSince == nil {
		return true
	}
	age := time.Since(entry.PendingDeletionSince.Time)
	if age < EmptyCheckBackoffStartAfter || entry.LastEmptyCheckAt == nil {
		return true
	}
	return time.Since(entry.LastEmptyCheckAt.Time) >= emptyCheckInterval(age)
}

func emptyCheckInterval(age time.Duration) time.Duration {
	interval := EmptyCheckBaseInterval
	for daysPastStart := int((age - EmptyCheckBackoffStartAfter) / (24 * time.Hour)); daysPastStart > 0; daysPastStart-- {
		interval *= 2
		if interval >= EmptyCheckMaxInterval {
			return EmptyCheckMaxInterval
		}
	}
	return interval
}

// EntryVerifier decides whether a ledger entry may be acted on: whether it is
// one the operator would have written for cr. Anyone allowed to write a CR's
// status can write its ledger, so a package that reads another CR's ledger
// asks this first. The controller provides it.
type EntryVerifier func(ctx context.Context, cr *depsv1alpha1.AppDependencies, entry depsv1alpha1.ManagedResource) error

type entryVerifierKey struct{}

// WithEntryVerifier carries v to everything a pass calls.
func WithEntryVerifier(ctx context.Context, v EntryVerifier) context.Context {
	return context.WithValue(ctx, entryVerifierKey{}, v)
}

// VerifyEntry runs the verifier ctx carries. Without one, as in a single
// package's tests, every entry passes; the controller always sets one.
func VerifyEntry(ctx context.Context, cr *depsv1alpha1.AppDependencies, entry depsv1alpha1.ManagedResource) error {
	if v, ok := ctx.Value(entryVerifierKey{}).(EntryVerifier); ok && v != nil {
		return v(ctx, cr, entry)
	}
	return nil
}
