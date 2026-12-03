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

// Package lifecycletest is a shared test harness, not production code: it
// runs one common set of ownership-lifecycle scenarios (create, adopt,
// foreign-resource refusal, retain/relinquish, delete-safety,
// pending-deletion cancellation) against every resource package's own real
// Ensure/Cleanup, through a small per-package adapter implementing Subject.
// It exists to guarantee the five resource packages' test *coverage* stays
// equivalent for the lifecycle they all share - it never replaces or
// duplicates each package's own resource-specific tests (S3's atomic
// tagging, SQS's RedrivePolicy clearing, DynamoDB's async CREATING/ACTIVE
// split, and so on), and it must never be imported by production code.
package lifecycletest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/smithy-go/middleware"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/decisions"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// ErrUnsupported is returned by SetNonEmpty for a resource type with no
// "still in use" concept at all (KMS: deletion is gated by AWS's own
// ScheduleKeyDeletion wait, not an emptiness check).
var ErrUnsupported = errors.New("lifecycletest: not supported by this resource type")

// preTestQuietWindow safely clears every resource type's 10-minute
// deletion quiet window while staying well under the shared 7-day
// PendingDeletionGracePeriod, so the same value works for every scenario
// below regardless of which resource type is under test.
const preTestQuietWindow = 15 * time.Minute

// OwnerIdentity is the (namespace, crName, crUID) triple every resource
// type's ownership tag is keyed on.
type OwnerIdentity struct {
	Namespace, CRName, CRUID string
}

// EnsureOpts is the minimal spec surface every resource type's Ensure
// needs to vary across these scenarios - nothing resource-specific.
type EnsureOpts struct {
	DeletionPolicy depsv1alpha1.DeletionPolicy
	Adopt          bool
}

// CleanupReason mirrors each resource package's own CleanupReason enum,
// normalized to one shared type the scenarios below can compare against.
type CleanupReason string

const (
	CleanupReasonRetained             CleanupReason = "Retained"
	CleanupReasonPendingDeletion      CleanupReason = "PendingDeletion"
	CleanupReasonStuckPendingDeletion CleanupReason = "StuckPendingDeletion"
)

// CleanupResult mirrors each resource package's own CleanupResult struct.
type CleanupResult struct {
	Name   string
	Reason CleanupReason
}

// Subject adapts one resource package's real Ensure/Cleanup to a shape
// every scenario below can drive identically, regardless of that
// package's actual signatures, spec types, or extra dependencies
// (region/accountID, a KMS client for dedicated-key encryption, ...).
type Subject interface {
	// ResourceType is the ledger's Type discriminator for this resource
	// package (e.g. "sqs"), so scenarios can look up entries generically
	// via status.FindManagedResource.
	ResourceType() string

	// EnsureOne declares exactly one resource named name with opts and
	// reconciles it once, against a fixed owner identity the adapter was
	// built with.
	EnsureOne(ctx context.Context, ledger []depsv1alpha1.ManagedResource, name string, opts EnsureOpts) ([]depsv1alpha1.ManagedResource, error)

	// Cleanup runs this resource type's declared-vs-ledger diff. declared
	// lists which previously-EnsureOne'd names are still in spec.
	Cleanup(ctx context.Context, ledger []depsv1alpha1.ManagedResource, declared []string, deleting bool) ([]depsv1alpha1.ManagedResource, []CleanupResult, error)

	// SeedForeign creates name directly against the fake AWS backend,
	// bypassing Ensure entirely. A nil owner leaves it untagged (genuinely
	// foreign); a non-nil owner tags it for that identity instead of this
	// subject's own.
	SeedForeign(name string, owner *OwnerIdentity) error

	// SetNonEmpty flips this resource type's own "still in use" signal
	// (message count, subscriptions, bucket objects, table rows), or
	// returns ErrUnsupported if this resource type has no such concept.
	SetNonEmpty(name string, nonEmpty bool) error

	// DeleteOutOfBand removes the resource from the fake AWS backend, as if
	// someone had deleted it by hand.
	DeleteOutOfBand(name string) error

	// Tags returns the tags on the named resource in the fake AWS backend.
	Tags(name string) map[string]string

	// PutTag sets one tag on the named resource, as someone else's tooling
	// would.
	PutTag(name, key, value string) error

	// KeepsRelinquishedEntries is true for a resource type whose ledger entry
	// stays after the resource is let go even when it pins no key (KMS keys
	// themselves); the others drop it.
	KeepsRelinquishedEntries() bool
}

// pinned stamps the named entry with a key, as the controller does for an
// encrypted resource, so it stays in the ledger after being relinquished.
func pinned(ledger []depsv1alpha1.ManagedResource, resourceType, name string) []depsv1alpha1.ManagedResource {
	entry, found := status.FindManagedResource(ledger, resourceType, name)
	if !found {
		return ledger
	}
	entry.KMSKeyARN = "arn:aws:kms:us-east-1:123456789012:key/pinned-by-the-scenario"
	status.UpsertManagedResource(&ledger, entry)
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

func markPastQuietWindow(ledger []depsv1alpha1.ManagedResource, resourceType string) []depsv1alpha1.ManagedResource {
	entry, entryFound := status.FindManagedResource(ledger, resourceType, "widget")
	if !entryFound {
		return ledger
	}
	past := metav1.NewTime(time.Now().Add(-preTestQuietWindow))
	entry.PendingDeletionSince = &past
	status.UpsertManagedResource(&ledger, entry)
	return ledger
}

// Run drives the shared lifecycle scenario list against subject, one
// t.Run per scenario. Each scenario uses its own resource name so they
// never interfere with each other even though they share one subject.
func Run(t *testing.T, newSubject func(t *testing.T) Subject) {
	t.Helper()
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) { sc.run(t, newSubject) })
	}
}

// scenarios is the shared lifecycle scenario list, in the order they run.
var scenarios = []struct {
	name string
	run  func(t *testing.T, newSubject func(t *testing.T) Subject)
}{
	{"Create", scenarioCreate},
	{"AdoptsForeignResourceWhenAdoptTrue", scenarioAdoptsForeignResourceWhenAdoptTrue},
	{"RefusesForeignResourceWithoutAdopt", scenarioRefusesForeignResourceWithoutAdopt},
	{"RefusesResourceOwnedByADifferentCR", scenarioRefusesResourceOwnedByADifferentCR},
	{"RetainRelinquishesOwnershipOnRemoval", scenarioRetainRelinquishesOwnershipOnRemoval},
	{"RetainedEntryThatPinsNoKeyLeavesTheLedgerButStillNeedsAdopt", scenarioRetainedEntryThatPinsNoKeyLeavesTheLedgerButStillNeedsAdopt},
	{"RelinquishedEntryIsKeptAndNeedsAdoptToComeBack", scenarioRelinquishedEntryIsKeptAndNeedsAdoptToComeBack},
	{"RelinquishedEntryIsDroppedOnceItsResourceIsGone", scenarioRelinquishedEntryIsDroppedOnceItsResourceIsGone},
	{"RelinquishedEntryStaysWhileItsResourceExists", scenarioRelinquishedEntryStaysWhileItsResourceExists},
	{"DeleteBlockedWhenNonEmpty", scenarioDeleteBlockedWhenNonEmpty},
	{"DeleteRemovesWhenEmpty", scenarioDeleteRemovesWhenEmpty},
	{"LettingGoLeavesProvenanceAndKeepsOtherTags", scenarioLettingGoLeavesProvenanceAndKeepsOtherTags},
	{"LettingGoLeavesNoProvenanceWhenTurnedOff", scenarioLettingGoLeavesNoProvenanceWhenTurnedOff},
	{"AdoptingAgainRemovesOnlyTheReleasedTags", scenarioAdoptingAgainRemovesOnlyTheReleasedTags},
	{"OnDeleteRetainMatchesCleanup", scenarioOnDeleteRetainMatchesCleanup},
	{"OnDeleteDeleteMatchesCleanup", scenarioOnDeleteDeleteMatchesCleanup},
	{"OnDeleteForcedMatchesCleanup", scenarioOnDeleteForcedMatchesCleanup},
	{"CancelsPendingDeletionOnReappearance", scenarioCancelsPendingDeletionOnReappearance},
	{"ClaimsItsOwnResourceForThisCluster", scenarioClaimsItsOwnResourceForThisCluster},
	{"RefusesAnotherClustersResourceUntilHandedOver", scenarioRefusesAnotherClustersResourceUntilHandedOver},
	{"CleanupLeavesAResourceAnotherClusterTookOver", scenarioCleanupLeavesAResourceAnotherClusterTookOver},
	{"DefaultTagsFillWhatIsMissing", scenarioDefaultTagsFillWhatIsMissing},
}

// --default-tags go on what the operator creates, and on what it adopts
// without replacing a value someone already set.
func scenarioDefaultTagsFillWhatIsMissing(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	const env = "prod"
	cloudctlaws.SetDefaultTags(map[string]string{"env": env, "team": "platform"})
	t.Cleanup(func() { cloudctlaws.SetDefaultTags(nil) })

	if _, err := s.EnsureOne(context.Background(), nil, "created", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain}); err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if tags := s.Tags("created"); tags["env"] != env || tags["team"] != "platform" {
		t.Errorf("a created resource has tags %v, want the default tags", tags)
	}

	if err := s.SeedForeign("adopted", nil); err != nil {
		t.Fatalf("SeedForeign() error = %v", err)
	}
	if err := s.PutTag("adopted", "team", otherTool); err != nil {
		t.Fatalf("PutTag() error = %v", err)
	}
	if _, err := s.EnsureOne(context.Background(), nil, "adopted", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, Adopt: true}); err != nil {
		t.Fatalf("EnsureOne() with adopt error = %v", err)
	}
	if tags := s.Tags("adopted"); tags["env"] != env || tags["team"] != otherTool {
		t.Errorf("an adopted resource has tags %v, want env added and its own team kept", tags)
	}
}

// thisCluster is the cluster the cluster scenarios run in; otherTool's value is
// a tag someone else's tooling set.
const (
	thisCluster = "green"
	otherTool   = "payments"
)

// inCluster runs the rest of the test as the operator in the named cluster.
func inCluster(t *testing.T, eksName string) {
	t.Helper()
	cloudctlaws.SetCluster(eksName, "uid-"+eksName)
	t.Cleanup(func() { cloudctlaws.SetCluster("", "") })
}

// dueForCheck makes the named entry's trust window lapse, so the next pass
// re-reads its ownership tags.
func dueForCheck(ledger []depsv1alpha1.ManagedResource, resourceType string) []depsv1alpha1.ManagedResource {
	entry, found := status.FindManagedResource(ledger, resourceType, "widget")
	if !found {
		return ledger
	}
	entry.LastVerifiedAt = nil
	status.UpsertManagedResource(&ledger, entry)
	return ledger
}

// A resource made before clusters were recorded gets this cluster's tag at
// its next ownership check, so a second cluster can no longer act on it.
func scenarioClaimsItsOwnResourceForThisCluster(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.PutTag("widget", "team", otherTool); err != nil {
		t.Fatalf("PutTag() error = %v", err)
	}
	if _, tagged := s.Tags("widget")[cloudctlaws.ClusterTagKey]; tagged {
		t.Fatal("test setup broken: no cluster was set, so none should be tagged")
	}

	inCluster(t, thisCluster)
	if _, err := s.EnsureOne(ctx, dueForCheck(ledger, s.ResourceType()), "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain}); err != nil {
		t.Fatalf("EnsureOne() after the upgrade error = %v", err)
	}
	tags := s.Tags("widget")
	if tags[cloudctlaws.ClusterTagKey] != thisCluster {
		t.Errorf("cluster tag = %q, want the resource claimed for green", tags[cloudctlaws.ClusterTagKey])
	}
	if tags["team"] != otherTool {
		t.Errorf("another tool's tag was lost: %v", tags)
	}
}

// A cluster built from another's etcd backup has the same CR with the same
// UID; adopt:true is not enough to take the other cluster's resource.
func scenarioRefusesAnotherClustersResourceUntilHandedOver(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	inCluster(t, "blue")
	ledger, err := s.EnsureOne(context.Background(), nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() in blue error = %v", err)
	}
	uid := s.Tags("widget")[cloudctlaws.OwnerUIDTagKey]

	inCluster(t, thisCluster)
	ledger = dueForCheck(ledger, s.ResourceType())
	_, err = s.EnsureOne(context.Background(), ledger, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, Adopt: true})
	var refused *cloudctlaws.ReconcileError
	if !errors.As(err, &refused) || refused.Reason != reasons.OwnedByAnotherCluster {
		t.Fatalf("EnsureOne() without the handover annotation error = %v, want %s", err, reasons.OwnedByAnotherCluster)
	}
	if got := s.Tags("widget")[cloudctlaws.ClusterTagKey]; got != "blue" {
		t.Fatalf("the refusal changed the cluster tag to %q", got)
	}

	handover := cloudctlaws.WithAdoptFromUID(context.Background(), "blue/"+uid)
	if _, err := s.EnsureOne(handover, ledger, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain}); err != nil {
		t.Fatalf("EnsureOne() with the handover error = %v", err)
	}
	if got := s.Tags("widget")[cloudctlaws.ClusterTagKey]; got != thisCluster {
		t.Errorf("cluster tag = %q after the handover, want green", got)
	}
}

// Once another cluster took a resource over, deleting the old CR drops it from
// the ledger and leaves it in place, Delete policy or not.
func scenarioCleanupLeavesAResourceAnotherClusterTookOver(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	inCluster(t, "blue")
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyDelete})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.SetNonEmpty("widget", false); err != nil && !errors.Is(err, ErrUnsupported) {
		t.Fatalf("SetNonEmpty() error = %v", err)
	}
	if err := s.PutTag("widget", cloudctlaws.ClusterTagKey, thisCluster); err != nil {
		t.Fatalf("PutTag() error = %v", err)
	}

	for range 2 {
		if ledger, _, err = s.Cleanup(ctx, markPastQuietWindow(ledger, s.ResourceType()), nil, true); err != nil {
			t.Fatalf("Cleanup() error = %v, want the resource left to green", err)
		}
	}
	if status.HasManagedResource(ledger, s.ResourceType(), "widget") {
		t.Error("expected the entry dropped from the ledger")
	}
	if tags := s.Tags("widget"); tags == nil || tags[cloudctlaws.ClusterTagKey] != thisCluster {
		t.Errorf("expected the resource still there, green's; tags = %v", tags)
	}
}

func scenarioCreate(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ledger, err := s.EnsureOne(context.Background(), nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	entry, entryFound := status.FindManagedResource(ledger, s.ResourceType(), "widget")
	if !entryFound {
		t.Fatal("expected a ledger entry after EnsureOne")
	}
	if entry.ARN == "" {
		t.Error("expected a non-empty ARN")
	}
}

func scenarioAdoptsForeignResourceWhenAdoptTrue(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	if err := s.SeedForeign("widget", nil); err != nil {
		t.Fatalf("SeedForeign() error = %v", err)
	}
	ledger, err := s.EnsureOne(context.Background(), nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, Adopt: true})
	if err != nil {
		t.Fatalf("expected adopt:true to succeed against a foreign resource, got %v", err)
	}
	if !status.HasManagedResource(ledger, s.ResourceType(), "widget") {
		t.Error("expected a ledger entry after adopting")
	}
}

func scenarioRefusesForeignResourceWithoutAdopt(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	if err := s.SeedForeign("widget", nil); err != nil {
		t.Fatalf("SeedForeign() error = %v", err)
	}
	_, err := s.EnsureOne(context.Background(), nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err == nil {
		t.Error("expected EnsureOne to refuse a foreign resource without adopt:true")
	}
}

func scenarioRefusesResourceOwnedByADifferentCR(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	if err := s.SeedForeign("widget", &OwnerIdentity{Namespace: "other-ns", CRName: "someone-else", CRUID: "other-uid"}); err != nil {
		t.Fatalf("SeedForeign() error = %v", err)
	}
	_, err := s.EnsureOne(context.Background(), nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, Adopt: true})
	if err == nil {
		t.Error("expected EnsureOne to refuse adopting a resource already owned by a different CR")
	}
}

func scenarioRetainRelinquishesOwnershipOnRemoval(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	_, results, err := s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findResult(results, "widget"); r == nil || r.Reason != CleanupReasonRetained {
		t.Errorf("expected a Retained result once removed from spec, got %+v", results)
	}
}

func scenarioRetainedEntryThatPinsNoKeyLeavesTheLedgerButStillNeedsAdopt(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	if s.KeepsRelinquishedEntries() {
		t.Skip("this resource type keeps its entry after it is let go")
	}
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "unpinned", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	var results []CleanupResult
	if ledger, results, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findResult(results, "unpinned"); r == nil || r.Reason != CleanupReasonRetained {
		t.Fatalf("expected a Retained result, got %+v", results)
	}
	if status.HasManagedResource(ledger, s.ResourceType(), "unpinned") {
		t.Fatal("expected an entry that pins no key to leave the ledger once the resource is let go")
	}

	// With no entry the resource is found untagged, which needs adopt, as
	// a relinquished entry did.
	if _, err := s.EnsureOne(ctx, ledger, "unpinned", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain}); err == nil {
		t.Fatal("expected re-declaring a retained resource without adopt to be refused")
	}
	ledger, err = s.EnsureOne(ctx, ledger, "unpinned", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, Adopt: true})
	if err != nil {
		t.Fatalf("EnsureOne() with adopt error = %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "unpinned"); entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected the adopted entry to be Verified, got %s", entry.State)
	}

	t.Run("an entry relinquished by an earlier version goes without a read", func(t *testing.T) {
		ledger, err := s.EnsureOne(ctx, nil, "older", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
		if err != nil {
			t.Fatalf("EnsureOne() error = %v", err)
		}
		entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "older")
		status.UpsertManagedResource(&ledger, status.Relinquished(entry))
		if ledger, _, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
			t.Fatalf("Cleanup() error = %v", err)
		}
		if status.HasManagedResource(ledger, s.ResourceType(), "older") {
			t.Error("expected the old relinquished entry to be dropped")
		}
	})
}

func scenarioRelinquishedEntryIsKeptAndNeedsAdoptToComeBack(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "kept", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	ledger = pinned(ledger, s.ResourceType(), "kept") // as an encrypted resource is
	for range 2 {
		var results []CleanupResult
		if ledger, results, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
			t.Fatalf("Cleanup() error = %v", err)
		}
		if r := findResult(results, "kept"); r == nil || r.Reason != CleanupReasonRetained {
			t.Fatalf("expected a Retained result, got %+v", results)
		}
	}
	// The entry is what keeps the key its data is encrypted with.
	entry, found := status.FindManagedResource(ledger, s.ResourceType(), "kept")
	if !found || entry.State != depsv1alpha1.ManagedResourceStateRelinquished {
		t.Fatalf("expected the entry kept as Relinquished, got %+v (found=%v)", entry, found)
	}

	// Its last verification is recent, but its tags are gone: declaring
	// it again must not trust it.
	if _, err := s.EnsureOne(ctx, ledger, "kept", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain}); err == nil {
		t.Fatal("expected re-declaring a relinquished resource without adopt to be refused")
	}
	ledger, err = s.EnsureOne(ctx, ledger, "kept", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, Adopt: true})
	if err != nil {
		t.Fatalf("EnsureOne() with adopt error = %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "kept"); entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected the adopted entry to be Verified, got %s", entry.State)
	}
}

func scenarioRelinquishedEntryIsDroppedOnceItsResourceIsGone(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "vanishing", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	ledger = pinned(ledger, s.ResourceType(), "vanishing") // as an encrypted resource is
	cleanup := func() {
		t.Helper()
		if ledger, _, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
			t.Fatalf("Cleanup() error = %v", err)
		}
	}
	backdate := func() {
		t.Helper()
		entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "vanishing")
		old := metav1.NewTime(time.Now().Add(-status.RelinquishedRecheckInterval - time.Hour))
		entry.LastVerifiedAt = &old
		status.UpsertManagedResource(&ledger, entry)
	}
	tracked := func() bool { return status.HasManagedResource(ledger, s.ResourceType(), "vanishing") }

	cleanup() // relinquishes
	if err := s.DeleteOutOfBand("vanishing"); err != nil {
		t.Fatalf("DeleteOutOfBand() error = %v", err)
	}
	cleanup()
	if !tracked() {
		t.Fatal("a relinquished entry must not be read again within the recheck interval")
	}
	backdate()
	cleanup()
	if tracked() {
		t.Error("expected the entry dropped once its resource is gone and the recheck is due")
	}
}

func scenarioRelinquishedEntryStaysWhileItsResourceExists(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "kept", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	ledger = pinned(ledger, s.ResourceType(), "kept") // as an encrypted resource is
	if ledger, _, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "kept")
	old := metav1.NewTime(time.Now().Add(-status.RelinquishedRecheckInterval - time.Hour))
	entry.LastVerifiedAt = &old
	status.UpsertManagedResource(&ledger, entry)

	if ledger, _, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	entry, found := status.FindManagedResource(ledger, s.ResourceType(), "kept")
	if !found || entry.State != depsv1alpha1.ManagedResourceStateRelinquished {
		t.Fatalf("expected the entry kept as Relinquished, got %+v (found=%v)", entry, found)
	}
	if time.Since(entry.LastVerifiedAt.Time) > time.Minute {
		t.Error("expected the recheck to restart the interval")
	}
}

func scenarioDeleteBlockedWhenNonEmpty(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyDelete})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.SetNonEmpty("widget", true); errors.Is(err, ErrUnsupported) {
		t.Skip("this resource type has no emptiness concept")
	} else if err != nil {
		t.Fatalf("SetNonEmpty() error = %v", err)
	}

	ledger, _, err = s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	ledger = markPastQuietWindow(ledger, s.ResourceType())

	_, results, err := s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if r := findResult(results, "widget"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected a non-empty resource to stay PendingDeletion, got %+v", results)
	}
}

func scenarioDeleteRemovesWhenEmpty(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyDelete})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.SetNonEmpty("widget", false); err != nil && !errors.Is(err, ErrUnsupported) {
		t.Fatalf("SetNonEmpty() error = %v", err)
	}

	ledger, _, err = s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	ledger = markPastQuietWindow(ledger, s.ResourceType())

	updated, _, err := s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if entry, entryFound := status.FindManagedResource(updated, s.ResourceType(), "widget"); entryFound {
		t.Errorf("expected the ledger entry removed once actually deleted, got %+v", entry)
	}
}

func scenarioLettingGoLeavesProvenanceAndKeepsOtherTags(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.PutTag("widget", "team", otherTool); err != nil {
		t.Fatalf("PutTag() error = %v", err)
	}
	if _, _, err := s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	tags := s.Tags("widget")
	if tags[cloudctlaws.ReleasedFromTagKey] != "default/lifecycle-test" {
		t.Errorf("released-from = %q, want the CR it came from", tags[cloudctlaws.ReleasedFromTagKey])
	}
	if tags[cloudctlaws.ReleasedAtTagKey] != time.Now().UTC().Format(time.DateOnly) {
		t.Errorf("released-at = %q, want today's UTC date", tags[cloudctlaws.ReleasedAtTagKey])
	}
	if _, owned := tags[cloudctlaws.OwnerTagKey]; owned {
		t.Error("the ownership tag should be gone")
	}
	if tags["team"] != otherTool {
		t.Errorf("another tool's tag was lost: %v", tags)
	}
}

func scenarioLettingGoLeavesNoProvenanceWhenTurnedOff(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := cloudctlaws.WithReleaseTags(context.Background(), false)
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if _, _, err := s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if cloudctlaws.HasReleaseTags(s.Tags("widget")) {
		t.Errorf("no released tags expected when turned off, got %v", s.Tags("widget"))
	}
}

func scenarioAdoptingAgainRemovesOnlyTheReleasedTags(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.PutTag("widget", "team", otherTool); err != nil {
		t.Fatalf("PutTag() error = %v", err)
	}
	if ledger, _, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if !cloudctlaws.HasReleaseTags(s.Tags("widget")) {
		t.Fatal("test setup broken: expected the released tags after letting go")
	}
	// A relinquished entry that stays in the ledger (KMS, or a pinned key)
	// re-adopts through the same path as one that left it.
	if _, err = s.EnsureOne(ctx, ledger, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, Adopt: true}); err != nil {
		t.Fatalf("EnsureOne() with adopt error = %v", err)
	}

	tags := s.Tags("widget")
	if cloudctlaws.HasReleaseTags(tags) {
		t.Errorf("the released tags should go when the resource is owned again, got %v", tags)
	}
	if tags["team"] != otherTool {
		t.Errorf("another tool's tag was lost: %v", tags)
	}
	if tags[cloudctlaws.OwnerTagKey] != "default/lifecycle-test" {
		t.Errorf("the ownership tag should be back, got %v", tags)
	}
}

// What status publishes as onDelete must be what Cleanup does.
func scenarioOnDeleteRetainMatchesCleanup(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyRetain})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "widget")
	if got := decisions.OnDelete(entry); got != depsv1alpha1.OnDeleteRetain {
		t.Fatalf("OnDelete() = %s, want Retain", got)
	}
	if _, results, err := s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	} else if r := findResult(results, "widget"); r == nil || r.Reason != CleanupReasonRetained {
		t.Errorf("onDelete says Retain but Cleanup did %+v", results)
	}
}

func scenarioOnDeleteDeleteMatchesCleanup(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyDelete})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "widget")
	if got := decisions.OnDelete(entry); got != depsv1alpha1.OnDeleteDelete {
		t.Fatalf("OnDelete() = %s, want Delete", got)
	}
	if err := s.SetNonEmpty("widget", false); err != nil && !errors.Is(err, ErrUnsupported) {
		t.Fatalf("SetNonEmpty() error = %v", err)
	}
	ledger, _, err = s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	ledger = markPastQuietWindow(ledger, s.ResourceType())
	if ledger, _, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if status.HasManagedResource(ledger, s.ResourceType(), "widget") {
		t.Error("onDelete says Delete but the resource was not deleted")
	}
}

func scenarioOnDeleteForcedMatchesCleanup(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyDelete})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.SetNonEmpty("widget", true); errors.Is(err, ErrUnsupported) {
		t.Skip("this resource type has no emptiness check for force to bypass")
	} else if err != nil {
		t.Fatalf("SetNonEmpty() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, s.ResourceType(), "widget")
	entry.Force = true
	status.UpsertManagedResource(&ledger, entry)
	if got := decisions.OnDelete(entry); got != depsv1alpha1.OnDeleteEvenIfNotEmpty {
		t.Fatalf("OnDelete() = %s, want DeleteEvenIfNotEmpty", got)
	}
	ledger, _, err = s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	ledger = markPastQuietWindow(ledger, s.ResourceType())
	if ledger, _, err = s.Cleanup(ctx, ledger, nil, false); err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if status.HasManagedResource(ledger, s.ResourceType(), "widget") {
		t.Error("onDelete says DeleteEvenIfNotEmpty but a non-empty resource was kept")
	}
}

func scenarioCancelsPendingDeletionOnReappearance(t *testing.T, newSubject func(t *testing.T) Subject) {
	s := newSubject(t)
	ctx := context.Background()
	ledger, err := s.EnsureOne(ctx, nil, "widget", EnsureOpts{DeletionPolicy: depsv1alpha1.DeletionPolicyDelete})
	if err != nil {
		t.Fatalf("EnsureOne() error = %v", err)
	}
	if err := s.SetNonEmpty("widget", true); err != nil && !errors.Is(err, ErrUnsupported) {
		t.Fatalf("SetNonEmpty() error = %v", err)
	}

	ledger, _, err = s.Cleanup(ctx, ledger, nil, false)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	if entry, entryFound := status.FindManagedResource(ledger, s.ResourceType(), "widget"); !entryFound || entry.PendingDeletionSince == nil {
		t.Fatal("test setup broken: expected the resource marked pending deletion before reappearance")
	}

	updated, _, err := s.Cleanup(ctx, ledger, []string{"widget"}, false)
	if err != nil {
		t.Fatalf("Cleanup (reappeared) error = %v", err)
	}
	entry, entryFound := status.FindManagedResource(updated, s.ResourceType(), "widget")
	if !entryFound {
		t.Fatal("expected the ledger entry to survive reappearance")
	}
	if entry.PendingDeletionSince != nil {
		t.Error("expected PendingDeletionSince cleared on reappearance")
	}
}

// WriteRecorder records the AWS operations that aren't reads.
type WriteRecorder struct {
	mu  sync.Mutex
	ops []string
}

// Config returns a copy of cfg whose clients are recorded.
func (w *WriteRecorder) Config(cfg aws.Config) aws.Config {
	recorded := cfg.Copy()
	recorded.APIOptions = append(slices.Clone(cfg.APIOptions), func(stack *middleware.Stack) error {
		return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("RecordWrites", func(
			ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler,
		) (middleware.InitializeOutput, middleware.Metadata, error) {
			w.record(middleware.GetOperationName(ctx))
			return next.HandleInitialize(ctx, in)
		}), middleware.Before)
	})
	return recorded
}

func (w *WriteRecorder) record(op string) {
	for _, read := range []string{"Get", "List", "Describe", "Head"} {
		if strings.HasPrefix(op, read) {
			return
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.ops = append(w.ops, op)
}

// Take returns what was recorded since the last Take.
func (w *WriteRecorder) Take() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	ops := w.ops
	w.ops = nil
	return ops
}

// RealResource is one resource on AWS or an emulator, owned by a CR with this
// UID.
type RealResource struct {
	UID string
	// Ensure runs one pass that checks ownership. Its first call creates the
	// resource, unless the test already did after SetRealDefaultTags.
	Ensure func(ctx context.Context) error
	Tags   func(ctx context.Context) (map[string]string, error)
	// Writes records every client Ensure uses.
	Writes *WriteRecorder
}

const (
	realTag, realTagValue = "cloudctl-live-test", "created"
	realAddedTag          = "cloudctl-live-added"
)

// SetRealDefaultTags sets the default tags RunReal expects on a new resource.
func SetRealDefaultTags(t *testing.T) {
	t.Helper()
	cloudctlaws.SetDefaultTags(map[string]string{realTag: realTagValue})
	t.Cleanup(func() { cloudctlaws.SetDefaultTags(nil) })
}

// RunReal checks, on one real resource, that its default tags are written,
// that it is claimed for a cluster and handed over to another, and that a pass
// with nothing left to do writes nothing. The rest of t runs as the second
// cluster. Clusters are named by UID only, so every resource keeps its name.
func RunReal(t *testing.T, r RealResource) {
	t.Helper()
	const blue, green = "cloudctl-live-blue", "cloudctl-live-green"
	ctx := context.Background()
	t.Cleanup(func() { cloudctlaws.SetCluster("", "") })

	SetRealDefaultTags(t)
	if err := r.settled(ctx); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	r.waitForTags(t, "the default tag and no cluster", func(tags map[string]string) bool {
		_, hasCluster := tags[cloudctlaws.ClusterTagKey]
		return tags[realTag] == realTagValue && !hasCluster
	})

	cloudctlaws.SetDefaultTags(map[string]string{realTag: "changed", realAddedTag: "yes"})
	cloudctlaws.SetCluster("", blue)
	if err := r.settled(ctx); err != nil {
		t.Fatalf("Ensure() claiming it for %s error = %v", blue, err)
	}
	r.waitForTags(t, "blue, its own value kept and the missing default added", func(tags map[string]string) bool {
		return tags[cloudctlaws.ClusterTagKey] == blue && tags[realTag] == realTagValue && tags[realAddedTag] == "yes"
	})

	cloudctlaws.SetCluster("", green)
	var refused *cloudctlaws.ReconcileError
	if err := r.settled(ctx); !errors.As(err, &refused) || refused.Reason != reasons.OwnedByAnotherCluster {
		t.Fatalf("Ensure() from %s error = %v, want %s", green, err, reasons.OwnedByAnotherCluster)
	}
	r.waitForTags(t, "still blue after the refusal", func(tags map[string]string) bool {
		return tags[cloudctlaws.ClusterTagKey] == blue
	})

	r.Writes.Take()
	if err := r.settled(cloudctlaws.WithAdoptFromUID(ctx, blue+"/"+r.UID)); err != nil {
		t.Fatalf("Ensure() with the handover error = %v", err)
	}
	if len(r.Writes.Take()) == 0 {
		t.Fatal("the handover recorded no write: the recorder isn't on the clients Ensure uses")
	}
	r.waitForTags(t, "green after the handover", func(tags map[string]string) bool {
		return tags[cloudctlaws.ClusterTagKey] == green
	})

	// Earlier changes may take a moment to read back; a comparison that
	// can never match writes on every pass.
	var writes []string
	if !eventually(time.Minute, func() bool {
		r.Writes.Take()
		err := r.settled(ctx)
		writes = r.Writes.Take()
		if err != nil {
			t.Fatalf("Ensure() with nothing to do error = %v", err)
		}
		return len(writes) == 0
	}) {
		t.Errorf("a pass with nothing to do still wrote: %v", writes)
	}
}

// settled runs Ensure until it succeeds or fails with an error the operator
// doesn't retry.
func (r RealResource) settled(ctx context.Context) error {
	var err error
	eventually(5*time.Minute, func() bool {
		err = r.Ensure(ctx)
		if err == nil {
			return true
		}
		var reconcileErr *cloudctlaws.ReconcileError
		return !cloudctlaws.IsRetryable(err) && (!errors.As(err, &reconcileErr) || !reconcileErr.Retryable)
	})
	return err
}

func (r RealResource) waitForTags(t *testing.T, want string, ok func(map[string]string) bool) {
	t.Helper()
	var tags map[string]string
	var err error
	if !eventually(2*time.Minute, func() bool {
		tags, err = r.Tags(context.Background())
		return err == nil && ok(tags)
	}) {
		t.Fatalf("tags = %v (error %v), want %s", tags, err, want)
	}
}

func eventually(within time.Duration, check func() bool) bool {
	for deadline := time.Now().Add(within); !check(); time.Sleep(3 * time.Second) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}
