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
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// setupInstance creates and verifies one rds ledger entry via two Ensure
// passes (create, then verify) exactly as a real reconcile loop would,
// bypassing the security-group/subnet-group-grant machinery that isn't
// what cleanup_test.go is exercising.
func setupInstance(t *testing.T, client *fakeRDS, namespace, crName, name string, deletionPolicy depsv1alpha1.DeletionPolicy) []depsv1alpha1.ManagedResource {
	t.Helper()
	return addInstance(t, client, namespace, crName, name, deletionPolicy, nil)
}

// addInstance is setupInstance onto an existing ledger.
func addInstance(t *testing.T, client *fakeRDS, namespace, crName, name string, deletionPolicy depsv1alpha1.DeletionPolicy, ledger []depsv1alpha1.ManagedResource) []depsv1alpha1.ManagedResource {
	t.Helper()
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, namespace, crName, resourceType, name, 63)
	ledger, err := createInstance(context.Background(), client, namespace, crName, "uid-1", instanceID, name,
		instanceOptions{deletionPolicy: deletionPolicy, engine: "postgres", engineVersion: "16.3", instanceClass: "db.t4g.micro", dbSubnetGroupName: "sg", securityGroupID: "sg-1"},
		ledger, nil)
	if err != nil {
		t.Fatalf("setup createInstance() error = %v", err)
	}
	ledger, err = ensureInstance(context.Background(), client, namespace, crName, "uid-1", name,
		instanceOptions{deletionPolicy: deletionPolicy, engine: "postgres", engineVersion: "16.3", instanceClass: "db.t4g.micro", dbSubnetGroupName: "sg", securityGroupID: "sg-1"},
		ledger, nil)
	if err != nil {
		t.Fatalf("setup ensureInstance() error = %v", err)
	}
	return ledger
}

func findCleanupResult(results []CleanupResult, name string) *CleanupResult {
	for i := range results {
		if results[i].Name == name {
			return &results[i]
		}
	}
	return nil
}

func backdatePendingDeletion(ledger []depsv1alpha1.ManagedResource, name string, d time.Duration) []depsv1alpha1.ManagedResource {
	return setPendingDeletionSince(ledger, name, time.Now().Add(-d))
}

func setPendingDeletionSince(ledger []depsv1alpha1.ManagedResource, name string, since time.Time) []depsv1alpha1.ManagedResource {
	entry, _ := status.FindManagedResource(ledger, resourceType, name)
	t := metav1.NewTime(since)
	updated := entry
	updated.PendingDeletionSince = &t
	status.UpsertManagedResource(&ledger, updated)
	return ledger
}

func TestCleanup_RetainsByDefaultWhenRemovedFromSpec(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)

	updated, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonRetained {
		t.Errorf("expected orders-db to be reported Retained, got %+v", results)
	}
	if !status.HasManagedResource(updated, resourceType, "orders-db") {
		t.Error("expected retained entry to stay in the ledger")
	}
	if client.createDBSnapshotCalls != 0 {
		t.Error("a Retain-policy instance should never trigger a final snapshot")
	}
}

func TestCleanup_RelinquishesOwnershipTagOnRetainedInstance(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	instance := client.findByARN(entry.ARN)

	_, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonRetained {
		t.Fatalf("expected Retained, got %+v", results)
	}
	if _, stillOwned := instance.tags[cloudctlaws.OwnerTagKey]; stillOwned {
		t.Error("expected the ownership tag to be removed from a relinquished instance")
	}
}

func TestCleanup_RelinquishIsIdempotent(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)

	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("first Cleanup() error = %v", err)
	}
	// Second pass: ownership tag is already gone - must not error just
	// because there's nothing left to relinquish.
	_, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonRetained {
		t.Errorf("expected Retained again, got %+v", results)
	}
}

func TestCleanup_ReappearingInSpecCancelsPendingDeletion(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)

	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	if entry.PendingDeletionSince == nil {
		t.Fatal("expected PendingDeletionSince to be set once removed from spec")
	}

	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected no CleanupResult for a re-declared instance, got %+v", results)
	}
	entry, _ = status.FindManagedResource(ledger, resourceType, "orders-db")
	if entry.PendingDeletionSince != nil {
		t.Error("expected PendingDeletionSince to be cleared once the instance reappeared in spec")
	}
}

func TestCleanup_DeletePolicy_FirstPassMarksPendingDeletion(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)

	ledger, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected PendingDeletion, got %+v", results)
	}
	if !status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Error("expected the instance to remain in the ledger - this package never deletes it")
	}
	if client.createDBSnapshotCalls != 0 {
		t.Error("should not take a snapshot before the quiet window elapses")
	}
}

func TestCleanup_DeletePolicy_WithinQuietWindowStaysPending(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = backdatePendingDeletion(setMarked(t, client, ledger, "orders-db"), "orders-db", deletionQuietWindow/2)

	_, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected PendingDeletion within the quiet window, got %+v", results)
	}
	if client.createDBSnapshotCalls != 0 {
		t.Error("should not take a snapshot before the quiet window elapses")
	}
}

// TestCleanup_SnapshotFiresBeforeStuck proves the snapshot timing is fully
// decoupled from the Stuck/alert escalation: well past deletionQuietWindow
// but short of PendingDeletionGracePeriod, the instance must already have
// its proactive snapshot, while still only being reported PendingDeletion,
// not StuckPendingDeletion.
func TestCleanup_SnapshotFiresBeforeStuck(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)

	if PendingDeletionGracePeriod <= deletionQuietWindow+time.Minute {
		t.Fatal("test assumption broken: PendingDeletionGracePeriod must be well beyond deletionQuietWindow")
	}

	ledger, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected PendingDeletion (not yet Stuck), got %+v", results)
	}
	if client.createDBSnapshotCalls != 1 {
		t.Errorf("expected the snapshot to already be taken despite not being Stuck yet, got %d CreateDBSnapshot calls", client.createDBSnapshotCalls)
	}
	if !status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected a snapshot ledger entry before the instance is ever Stuck")
	}
}

// setMarked runs one Cleanup pass purely to get PendingDeletionSince set on
// the ledger, so backdatePendingDeletion has something to overwrite -
// kept separate from TestCleanup_DeletePolicy_FirstPassMarksPendingDeletion
// so each test's intent stays singular.
func setMarked(t *testing.T, client *fakeRDS, ledger []depsv1alpha1.ManagedResource, name string) []depsv1alpha1.ManagedResource {
	t.Helper()
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("setup Cleanup() error = %v", err)
	}
	return ledger
}

func TestCleanup_DeletePolicy_PastGracePeriodEscalatesToStuck(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)

	ledger, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonStuckPendingDeletion {
		t.Fatalf("expected StuckPendingDeletion, got %+v", results)
	}
	if client.createDBSnapshotCalls != 1 {
		t.Errorf("expected exactly one CreateDBSnapshot call, got %d", client.createDBSnapshotCalls)
	}
	snapshotEntry, snapshotEntryFound := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !snapshotEntryFound {
		t.Fatal("expected a proactive final-snapshot ledger entry")
	}
	if snapshotEntry.State != depsv1alpha1.ManagedResourceStateCreating {
		t.Errorf("expected the fresh snapshot entry to start Creating, got %s", snapshotEntry.State)
	}
	if snapshotEntry.DeletionPolicy != depsv1alpha1.DeletionPolicyRetain {
		t.Errorf("a final snapshot must never be auto-deleted itself, got policy %s", snapshotEntry.DeletionPolicy)
	}
	// The instance itself is never actually deleted.
	if !status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Error("expected the stuck instance to remain in the ledger - DeleteDBInstance is never called")
	}
}

func TestCleanup_StuckInstance_SnapshotRequestedOnlyOnce(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "creating"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)

	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("first stuck Cleanup() error = %v", err)
	}
	if client.createDBSnapshotCalls != 1 {
		t.Fatalf("expected one CreateDBSnapshot call after the first stuck pass, got %d", client.createDBSnapshotCalls)
	}

	// Second pass: snapshot is still "creating" - must poll via
	// DescribeDBSnapshots, not request a brand new one.
	ledger, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("second stuck Cleanup() error = %v", err)
	}
	if client.createDBSnapshotCalls != 1 {
		t.Errorf("expected CreateDBSnapshot still only called once, got %d", client.createDBSnapshotCalls)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonStuckPendingDeletion {
		t.Errorf("expected to remain StuckPendingDeletion, got %+v", results)
	}
	snapshotEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if snapshotEntry.State != depsv1alpha1.ManagedResourceStateCreating {
		t.Errorf("expected snapshot entry to remain Creating while AWS reports %q, got %s", "creating", snapshotEntry.State)
	}
}

func TestCleanup_StuckInstance_SnapshotBecomesAvailable(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "creating"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)

	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("first stuck Cleanup() error = %v", err)
	}
	snapshotIDEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	snapshotID := snapshotIDEntry.ARN
	client.setSnapshotStatus(snapshotID, "available")

	var events []string
	recordEvent := func(eventType, reason, message string) { events = append(events, reason) }
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, recordEvent)
	if err != nil {
		t.Fatalf("second stuck Cleanup() error = %v", err)
	}
	snapshotEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if snapshotEntry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected snapshot entry to become Verified once AWS reports available, got %s", snapshotEntry.State)
	}
	if snapshotEntry.LastVerifiedAt == nil {
		t.Error("expected LastVerifiedAt to be set once the snapshot is confirmed available")
	}
	if !containsString(events, "FinalSnapshotReady") {
		t.Errorf("expected a FinalSnapshotReady event, got %v", events)
	}

	// Third pass: already Verified - must not re-describe or re-create.
	callsBefore := client.createDBSnapshotCalls
	_, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("third stuck Cleanup() error = %v", err)
	}
	if client.createDBSnapshotCalls != callsBefore {
		t.Error("expected no further CreateDBSnapshot calls once the snapshot is Verified")
	}
}

func TestCleanup_StuckInstance_SnapshotFailureIsSurfacedAsEvent(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "failed"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)
	// First pass creates it still reporting "creating" internally via
	// CreateDBSnapshotOutput, then the second pass's Describe call is what
	// actually observes the failed status - matching how AWS's own
	// snapshot status is only ever knowable asynchronously.
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("first stuck Cleanup() error = %v", err)
	}

	var events []string
	recordEvent := func(eventType, reason, message string) { events = append(events, reason) }
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, recordEvent)
	if err != nil {
		t.Fatalf("second stuck Cleanup() error = %v", err)
	}
	if !containsString(events, "FinalSnapshotFailed") {
		t.Errorf("expected a FinalSnapshotFailed event, got %v", events)
	}
	snapshotEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if snapshotEntry.State == depsv1alpha1.ManagedResourceStateVerified {
		t.Error("a failed snapshot must never be marked Verified")
	}
}

func TestCleanup_CreateDBSnapshotAlreadyExists_RecoversGracefully(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)

	// Simulate a snapshot that already exists in AWS (e.g. a previous
	// Cleanup pass's CreateDBSnapshot call succeeded but crashed before the
	// ledger write landed) by pre-creating it under the exact deterministic
	// ID this package will compute - which folds in this episode's own
	// PendingDeletionSince, not just the resource name (see
	// ensureFinalSnapshot's own comment for why).
	instanceEntry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	episodeID := strconv.FormatInt(instanceEntry.PendingDeletionSince.Unix(), 10)
	snapshotID := cloudctlaws.DerivedResourceName("default", "checkout-service", resourceType, 255, "orders-db", "final-snapshot", episodeID)
	instanceID, err := instanceIDFromARN(instanceEntry.ARN)
	if err != nil {
		t.Fatalf("instanceIDFromARN() error = %v", err)
	}
	client.snapshots[snapshotID] = &fakeSnapshot{id: snapshotID, arn: "arn:aws:rds:us-east-1:123456789012:snapshot:" + snapshotID, instanceID: instanceID, status: "available"}

	ledger, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonStuckPendingDeletion {
		t.Fatalf("expected StuckPendingDeletion despite the AlreadyExists recovery, got %+v", results)
	}
	snapshotEntry, snapshotEntryFound := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !snapshotEntryFound {
		t.Fatal("expected the ledger to record the pre-existing snapshot rather than erroring out")
	}
	if snapshotEntry.ARN != snapshotID {
		t.Errorf("expected the ledger to adopt the pre-existing snapshot ID %q, got %q", snapshotID, snapshotEntry.ARN)
	}
	if client.createDBSnapshotCalls != 1 {
		t.Errorf("expected exactly one CreateDBSnapshot attempt (the one that hit AlreadyExists), got %d", client.createDBSnapshotCalls)
	}
}

// --- Trigger A: "back in use" retirement ---

func TestCleanup_BackInUse_DeletesVerifiedSnapshot(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("snapshot-creating Cleanup() error = %v", err)
	}
	snapshotIDEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	snapshotID := snapshotIDEntry.ARN
	client.setSnapshotStatus(snapshotID, "available")

	var events []string
	recordEvent := func(eventType, reason, message string) { events = append(events, reason) }
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, recordEvent)
	if err != nil {
		t.Fatalf("redeclare Cleanup() error = %v", err)
	}

	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the snapshot's ledger entry to be removed once retired")
	}
	if _, stillExists := client.snapshots[snapshotID]; stillExists {
		t.Error("expected the AWS-side snapshot to actually be deleted once the instance is back in use")
	}
	if client.deleteDBSnapshotCalls != 1 || len(client.deletedSnapshotIDs) != 1 || client.deletedSnapshotIDs[0] != snapshotID {
		t.Errorf("expected exactly one DeleteDBSnapshot call for %q, got calls=%d ids=%v", snapshotID, client.deleteDBSnapshotCalls, client.deletedSnapshotIDs)
	}
	if !containsString(events, "FinalSnapshotRetired") {
		t.Errorf("expected a FinalSnapshotRetired event, got %v", events)
	}

	// Second pass: already gone - must not error or re-attempt deletion.
	callsBefore := client.deleteDBSnapshotCalls
	_, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("second redeclare Cleanup() error = %v", err)
	}
	if client.deleteDBSnapshotCalls != callsBefore {
		t.Error("expected no further DeleteDBSnapshot calls once already retired")
	}
}

func TestCleanup_BackInUse_SnapshotStillCreating_KeepsPollingUntilDeletable(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "creating"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("snapshot-creating Cleanup() error = %v", err)
	}
	snapshotIDEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	snapshotID := snapshotIDEntry.ARN

	// Redeclared while the snapshot is still mid-creation - must not
	// attempt to delete it (AWS only allows deleting an available/failed
	// snapshot), and must keep tracking it rather than abandoning it.
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("redeclare Cleanup() error = %v", err)
	}
	if client.deleteDBSnapshotCalls != 0 {
		t.Errorf("expected no DeleteDBSnapshot call while still creating, got %d", client.deleteDBSnapshotCalls)
	}
	if !status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Fatal("expected the snapshot to still be tracked, not abandoned")
	}

	// Now it finishes - the very next pass (instance still declared) must
	// delete it.
	client.setSnapshotStatus(snapshotID, "available")
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("follow-up redeclared Cleanup() error = %v", err)
	}
	if client.deleteDBSnapshotCalls != 1 {
		t.Errorf("expected the now-available snapshot to be deleted, got %d DeleteDBSnapshot calls", client.deleteDBSnapshotCalls)
	}
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the snapshot's ledger entry to finally be removed")
	}
}

func TestCleanup_BackInUse_FailedSnapshot_DropsTrackingWithoutDeleteCall(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "failed"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("snapshot-creating Cleanup() error = %v", err)
	}

	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("redeclare Cleanup() error = %v", err)
	}
	if client.deleteDBSnapshotCalls != 0 {
		t.Errorf("expected no DeleteDBSnapshot call for a failed snapshot, got %d", client.deleteDBSnapshotCalls)
	}
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the failed snapshot's tracking entry to be dropped")
	}
}

func TestCleanup_BackInUse_NoTrackedSnapshot_NoOp(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	// Removed and immediately redeclared, well within the quiet window -
	// no snapshot was ever taken.
	ledger = setMarked(t, client, ledger, "orders-db")

	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	_, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if client.deleteDBSnapshotCalls != 0 || client.describeDBSnapshotsCalls != 0 {
		t.Errorf("expected zero snapshot-related AWS calls when nothing is tracked, got delete=%d describe=%d",
			client.deleteDBSnapshotCalls, client.describeDBSnapshotsCalls)
	}
}

func TestCleanup_BackInUse_PropagatesDescribeFailure(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "creating"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("snapshot-creating Cleanup() error = %v", err)
	}

	client.describeDBSnapshotsErr = &fakeAWSError{code: "ThrottlingException"}
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err == nil {
		t.Fatal("expected DescribeDBSnapshots' failure to propagate")
	}
	if !status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the snapshot to remain tracked after a failed check, not silently dropped")
	}
}

func TestCleanup_BackInUse_PropagatesDeleteFailure(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("snapshot-creating Cleanup() error = %v", err)
	}
	snapshotIDEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	snapshotID := snapshotIDEntry.ARN
	client.setSnapshotStatus(snapshotID, "available")

	client.deleteDBSnapshotErr = &fakeAWSError{code: "ThrottlingException"}
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err == nil {
		t.Fatal("expected DeleteDBSnapshot's failure to propagate")
	}
	if !status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the snapshot to remain tracked after a failed delete, not silently dropped")
	}
}

func TestCleanup_BackInUse_DeleteNotFound_TreatedAsSuccess(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("snapshot-creating Cleanup() error = %v", err)
	}
	snapshotIDEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	snapshotID := snapshotIDEntry.ARN
	client.setSnapshotStatus(snapshotID, "available")
	// Simulate the snapshot having already been deleted out-of-band (e.g.
	// by a human in the AWS console) between our last check and now.
	delete(client.snapshots, snapshotID)

	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("expected a NotFound on delete to be treated as success, got error: %v", err)
	}
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the ledger entry to be removed even though AWS already lacked the snapshot")
	}
}

func TestCleanup_BackInUse_OnlyTouchesItsOwnInstanceSnapshot(t *testing.T) {
	client := newFakeRDS()
	ledgerA := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledgerB, err := createInstance(context.Background(), client, "default", "checkout-service", "uid-1",
		cloudctlaws.ResourceName("default", "checkout-service", resourceType, "invoices-db", 63), "invoices-db",
		instanceOptions{deletionPolicy: depsv1alpha1.DeletionPolicyDelete, engine: "mysql", engineVersion: "8.0", instanceClass: "db.t4g.micro", dbSubnetGroupName: "sg", securityGroupID: "sg-2"},
		ledgerA, nil)
	if err != nil {
		t.Fatalf("setup second createInstance() error = %v", err)
	}
	ledgerB, err = ensureInstance(context.Background(), client, "default", "checkout-service", "uid-1", "invoices-db",
		instanceOptions{deletionPolicy: depsv1alpha1.DeletionPolicyDelete, engine: "mysql", engineVersion: "8.0", instanceClass: "db.t4g.micro", dbSubnetGroupName: "sg", securityGroupID: "sg-2"},
		ledgerB, nil)
	if err != nil {
		t.Fatalf("setup second ensureInstance() error = %v", err)
	}

	// Only orders-db gets removed and snapshotted - invoices-db stays
	// declared the whole time.
	ledgerB = setMarked(t, client, ledgerB, "orders-db")
	ledgerB = backdatePendingDeletion(ledgerB, "orders-db", deletionQuietWindow+time.Minute)
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "invoices-db"}}}
	ledgerB, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledgerB, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	ordersSnapshotIDEntry, _ := status.FindManagedResource(ledgerB, snapshotResourceType, "orders-db")
	ordersSnapshotID := ordersSnapshotIDEntry.ARN
	client.setSnapshotStatus(ordersSnapshotID, "available")

	// Redeclare orders-db too - must only ever retire orders-db's own
	// snapshot, never touch invoices-db (which never had one).
	spec = &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}, {Name: "invoices-db"}}}
	ledgerB, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledgerB, false, nil)
	if err != nil {
		t.Fatalf("redeclare Cleanup() error = %v", err)
	}
	if client.deleteDBSnapshotCalls != 1 || client.deletedSnapshotIDs[0] != ordersSnapshotID {
		t.Errorf("expected exactly one delete, for orders-db's own snapshot, got calls=%d ids=%v", client.deleteDBSnapshotCalls, client.deletedSnapshotIDs)
	}
	if status.HasManagedResource(ledgerB, snapshotResourceType, "invoices-db") {
		t.Error("expected invoices-db to have no snapshot entry at all - it was never removed from spec")
	}
}

// --- Trigger B: superseded-by-a-newer-episode retirement ---

// cleanupPass runs one Cleanup pass for the CR these tests share.
func cleanupPass(t *testing.T, client *fakeRDS, spec *depsv1alpha1.RDSSpec, ledger []depsv1alpha1.ManagedResource, pass string) []depsv1alpha1.ManagedResource {
	t.Helper()
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("%s Cleanup() error = %v", pass, err)
	}
	return ledger
}

// TestCleanup_SupersededEpisode_FullLifecycle drives the full, rare
// overlap scenario end to end: an instance is removed, snapshotted,
// redeclared while that snapshot is still mid-creation (so trigger A
// can't retire it yet), then removed again - starting a second episode
// while the first's snapshot is still tracked. Proves: the second episode
// never creates its own snapshot until the first is fully retired, the
// two snapshots never collide, and nothing is ever deleted before AWS
// confirms it's safe to.
func TestCleanup_SupersededEpisode_FullLifecycle(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "creating"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)

	// Episode timestamps are set explicitly, not derived from two
	// back-to-back metav1.Now() calls: metav1.Time only round-trips to
	// whole seconds, and two real Now() calls executing within the same
	// wall-clock second would derive the SAME episode ID, silently
	// defeating the very thing this test is checking.
	episode1Since := time.Now().Add(-2 * time.Hour)
	episode2Since := time.Now().Add(-1 * time.Hour)

	// Episode 1: removed, past the quiet window, snapshot requested.
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = setPendingDeletionSince(ledger, "orders-db", episode1Since)
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode-1")
	if client.createDBSnapshotCalls != 1 {
		t.Fatalf("expected one CreateDBSnapshot call for episode 1, got %d", client.createDBSnapshotCalls)
	}
	firstSnapshotIDEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	firstSnapshotID := firstSnapshotIDEntry.ARN

	// Redeclared while episode 1's snapshot is still mid-creation -
	// trigger A can't retire it yet, so it stays tracked.
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger = cleanupPass(t, client, spec, ledger, "redeclare")
	if client.deleteDBSnapshotCalls != 0 {
		t.Fatalf("expected episode 1's snapshot to survive the redeclare (still creating), got %d deletes", client.deleteDBSnapshotCalls)
	}

	// Removed again before episode 1's snapshot ever resolved - episode 2
	// starts, at a distinctly later point in time than episode 1.
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode-2 first-pass")
	if client.createDBSnapshotCalls != 1 {
		t.Fatalf("expected no new snapshot yet on episode 2's first pass, got %d total CreateDBSnapshot calls", client.createDBSnapshotCalls)
	}
	ledger = setPendingDeletionSince(ledger, "orders-db", episode2Since)

	// Episode 2 past its own quiet window: finds episode 1's snapshot
	// still tracked under a different (older) ID - detects supersession,
	// but episode 1's snapshot is still "creating", so nothing is deleted
	// and episode 2's own snapshot does NOT start yet either (serialized).
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode-2 supersede-detect")
	if client.createDBSnapshotCalls != 1 {
		t.Errorf("expected episode 2's snapshot creation to wait for episode 1's retirement, got %d total CreateDBSnapshot calls", client.createDBSnapshotCalls)
	}
	if client.deleteDBSnapshotCalls != 0 {
		t.Errorf("expected no delete yet - episode 1's snapshot is still creating, got %d", client.deleteDBSnapshotCalls)
	}
	stillTracked, stillTrackedFound := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !stillTrackedFound || stillTracked.ARN != firstSnapshotID {
		t.Fatalf("expected episode 1's snapshot %q to still be the tracked one, got %+v", firstSnapshotID, stillTracked)
	}

	// Episode 1's snapshot finally resolves - the next pass must retire
	// it (delete it), but STILL not start episode 2's snapshot in the
	// same pass.
	client.setSnapshotStatus(firstSnapshotID, "available")
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode-2 retire-old")
	if client.deleteDBSnapshotCalls != 1 || client.deletedSnapshotIDs[0] != firstSnapshotID {
		t.Fatalf("expected episode 1's snapshot to be deleted now, got calls=%d ids=%v", client.deleteDBSnapshotCalls, client.deletedSnapshotIDs)
	}
	if client.createDBSnapshotCalls != 1 {
		t.Errorf("expected episode 2's snapshot to still not have started in the same pass as the retirement, got %d total CreateDBSnapshot calls", client.createDBSnapshotCalls)
	}
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Fatal("expected the slot to be free after retirement")
	}

	// Next pass: the slot is free - episode 2's own snapshot finally
	// starts, under a genuinely different ID than episode 1's.
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode-2 fresh-snapshot")
	if client.createDBSnapshotCalls != 2 {
		t.Errorf("expected episode 2's own CreateDBSnapshot call now, got %d total calls", client.createDBSnapshotCalls)
	}
	secondEntry, secondEntryFound := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !secondEntryFound {
		t.Fatal("expected episode 2's snapshot to now be tracked")
	}
	if secondEntry.ARN == firstSnapshotID {
		t.Errorf("expected episode 2's snapshot ID to differ from episode 1's %q, got the same ID", firstSnapshotID)
	}
	if _, firstStillExistsInAWS := client.snapshots[firstSnapshotID]; firstStillExistsInAWS {
		t.Error("expected episode 1's snapshot to have actually been deleted from AWS, not just untracked")
	}
}

func TestCleanup_SupersededEpisode_PropagatesRetireFailure(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("episode-1 Cleanup() error = %v", err)
	}
	firstSnapshotIDEntry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	firstSnapshotID := firstSnapshotIDEntry.ARN
	client.setSnapshotStatus(firstSnapshotID, "available")

	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, nil)
	if err != nil {
		t.Fatalf("redeclare Cleanup() error = %v", err)
	}
	// Redeclaring with the snapshot already available retires it via
	// trigger A, before episode 2 ever gets a chance to - re-verify that
	// happened so the next step genuinely exercises trigger B, not A.
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Fatal("test setup: expected trigger A to have already retired episode 1's snapshot")
	}

	// Re-seed a tracked "old episode" entry directly to force the
	// superseded path in ensureFinalSnapshot without relying on timing.
	instance := client.instances[instanceIdentifier("default", "checkout-service", "orders-db")]
	client.snapshots["some-older-snapshot-id"] = &fakeSnapshot{
		id: "some-older-snapshot-id", arn: "arn:aws:rds:us-east-1:123456789012:snapshot:some-older-snapshot-id",
		instanceID: "x", dbiResourceID: instance.dbiResourceID, status: "available",
		tags: cloudctlaws.OwnerTags("default", "checkout-service", "uid-1"),
	}
	status.UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{
		Type: snapshotResourceType, Name: "orders-db", ARN: "some-older-snapshot-id",
		State: depsv1alpha1.ManagedResourceStateVerified, DeletionPolicy: depsv1alpha1.DeletionPolicyRetain, CreatedAt: metav1.Now(),
	})
	client.deleteDBSnapshotErr = &fakeAWSError{code: "ThrottlingException"}

	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("setup-remove-again Cleanup() error = %v", err)
	}
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)

	_, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err == nil {
		t.Fatal("expected the superseded snapshot's delete failure to propagate")
	}
}

func TestCleanup_PropagatesCreateDBSnapshotFailure(t *testing.T) {
	client := newFakeRDS()
	client.createDBSnapshotErr = &fakeAWSError{code: "ThrottlingException"}
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)

	_, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err == nil {
		t.Fatal("expected CreateDBSnapshot's failure to propagate")
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonStuckPendingDeletion {
		t.Errorf("expected the result to still report StuckPendingDeletion even though the snapshot step failed, got %+v", results)
	}
}

func TestCleanup_PropagatesDescribeDBSnapshotsFailure(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "creating"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("first stuck Cleanup() error = %v", err)
	}

	client.describeDBSnapshotsErr = &fakeAWSError{code: "ThrottlingException"}
	_, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err == nil {
		t.Fatal("expected DescribeDBSnapshots' failure to propagate")
	}
}

func TestCleanup_PropagatesRemoveTagsFailure(t *testing.T) {
	client := newFakeRDS()
	client.removeTagsFromResourceErr = &fakeAWSError{code: "ThrottlingException"}
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)

	_, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err == nil {
		t.Fatal("expected RemoveTagsFromResource's failure to propagate")
	}
}

func TestCleanup_PropagatesListTagsFailureDuringRelinquish(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)
	client.listTagsForResourceErr = &fakeAWSError{code: "ThrottlingException"}

	_, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err == nil {
		t.Fatal("expected ListTagsForResource's failure during relinquish to propagate")
	}
}

func TestCleanup_DeletingTrue_IgnoresSpecEntirely(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	// Even though spec still declares the instance, deleting=true (the
	// finalize path) must treat every ledger entry as no longer declared -
	// a CR being deleted doesn't care what its own spec still says.
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}

	_, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, true, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if r := findCleanupResult(results, "orders-db"); r == nil || r.Reason != CleanupReasonPendingDeletion {
		t.Errorf("expected PendingDeletion during finalize regardless of spec, got %+v", results)
	}
}

func TestCleanup_IgnoresLedgerEntriesOfOtherResourceTypes(t *testing.T) {
	client := newFakeRDS()
	ledger := []depsv1alpha1.ManagedResource{
		{Type: "iam", Name: "role", ARN: "arn:aws:iam::123456789012:role/foo", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
		{Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName, ARN: "arn:aws:ec2:us-east-1:123456789012:security-group/sg-1", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete},
	}

	updated, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if len(results) != 0 {
		t.Errorf("expected no results for non-rds ledger entries, got %+v", results)
	}
	if len(updated) != 2 {
		t.Errorf("expected both unrelated entries left untouched, got %+v", updated)
	}
}

func TestInstanceIDFromARN(t *testing.T) {
	tests := []struct {
		name    string
		arn     string
		want    string
		wantErr bool
	}{
		{name: "well-formed", arn: "arn:aws:rds:us-east-1:123456789012:db:default-checkout-service-orders-db-abc123", want: "default-checkout-service-orders-db-abc123"},
		{name: "empty string", arn: "", wantErr: true},
		{name: "trailing colon", arn: "arn:aws:rds:us-east-1:123456789012:db:", wantErr: true},
		{name: "no colon at all", arn: "not-an-arn", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := instanceIDFromARN(tc.arn)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected an error for %q, got id %q", tc.arn, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("instanceIDFromARN(%q) error = %v", tc.arn, err)
			}
			if got != tc.want {
				t.Errorf("instanceIDFromARN(%q) = %q, want %q", tc.arn, got, tc.want)
			}
		})
	}
}

func containsString(haystack []string, needle string) bool {
	return slices.Contains(haystack, needle)
}

func instanceTags(client *fakeRDS, namespace, crName, name string) map[string]string {
	return client.instances[cloudctlaws.ResourceName(namespace, crName, resourceType, name, 63)].tags
}

func TestCleanup_DeletePolicy_RefusesToActOnInstanceNoLongerOwned(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	delete(instanceTags(client, "default", "checkout-service", "orders-db"), cloudctlaws.OwnerTagKey)

	ledger, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err == nil || !strings.Contains(err.Error(), "no longer verified as owned") {
		t.Fatalf("expected an ownership refusal, got %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db"); entry.PendingDeletionSince != nil {
		t.Error("expected the instance not to be marked pending deletion before ownership is verified")
	}
	if findCleanupResult(results, "orders-db") != nil {
		t.Error("expected no stuck/pending report for an instance this CR no longer owns")
	}

	// Past the quiet window it still must not snapshot a foreign instance.
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	if _, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil); err == nil {
		t.Fatal("expected the refusal to hold past the quiet window")
	}
	if client.createDBSnapshotCalls != 0 {
		t.Errorf("expected no snapshot of an instance that isn't ours, got %d calls", client.createDBSnapshotCalls)
	}
}

func TestCleanup_DeletePolicy_InstanceAlreadyGone_DropsLedgerEntry(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	delete(client.instances, cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63))

	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Error("expected an instance already gone from AWS to be dropped from the ledger")
	}
}

func TestCleanup_FinalSnapshotIsTaggedAsOwned(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !cloudctlaws.IsOwnedBy(client.snapshots[entry.ARN].tags, "default", "checkout-service", "uid-1") {
		t.Errorf("expected the final snapshot to carry this CR's ownership tags, got %v", client.snapshots[entry.ARN].tags)
	}
}

func TestCleanup_BackInUse_DoesNotDeleteSnapshotNoLongerOwned(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	client.setSnapshotStatus(entry.ARN, "available")
	client.snapshots[entry.ARN].tags = map[string]string{}

	var events []string
	recordEvent := func(_, reason, _ string) { events = append(events, reason) }
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false, recordEvent)
	if err != nil {
		t.Fatalf("redeclare Cleanup() error = %v", err)
	}
	if client.deleteDBSnapshotCalls != 0 {
		t.Errorf("expected no DeleteDBSnapshot for a snapshot that isn't tagged as ours, got %d", client.deleteDBSnapshotCalls)
	}
	if _, stillExists := client.snapshots[entry.ARN]; !stillExists {
		t.Error("expected the snapshot to be left in AWS")
	}
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the snapshot to stop being tracked")
	}
	if !containsString(events, "FinalSnapshotNotOwned") {
		t.Errorf("expected a FinalSnapshotNotOwned warning, got %v", events)
	}
}

func TestCleanup_RetainedInstanceDeletedByHand_IsForgotten(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)
	delete(client.instances, cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63))

	updated, results, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if status.HasManagedResource(updated, resourceType, "orders-db") {
		t.Error("expected the ledger entry to be dropped once the retained instance is gone, so declaring it again creates a fresh one")
	}
	if findCleanupResult(results, "orders-db") != nil {
		t.Errorf("expected nothing to report for an instance that no longer exists, got %+v", results)
	}
}

func TestCleanup_ARetainedInstanceIsRelinquishedOnceAndKeptInTheLedger(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)
	cleanup := func() {
		t.Helper()
		var err error
		if ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil); err != nil {
			t.Fatalf("Cleanup() error = %v", err)
		}
	}

	cleanup()
	entry, found := status.FindManagedResource(ledger, resourceType, "orders-db")
	if !found || entry.State != depsv1alpha1.ManagedResourceStateRelinquished {
		t.Fatalf("expected the entry kept as Relinquished, got %+v (found=%v)", entry, found)
	}
	reads := client.listTagsForResourceCalls
	cleanup()
	if client.listTagsForResourceCalls != reads {
		t.Errorf("tag reads on a relinquished instance = %d, want none", client.listTagsForResourceCalls-reads)
	}
}

// A relinquished instance is not read on every pass, so one deleted by hand
// would keep its entry, and with it its key and its security group, unless it
// is looked at now and then.
func TestCleanup_ARelinquishedInstanceDeletedByHandIsForgottenAtTheNextRecheck(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)
	cleanup := func() {
		t.Helper()
		var err error
		if ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil); err != nil {
			t.Fatalf("Cleanup() error = %v", err)
		}
	}
	tracked := func() bool { return status.HasManagedResource(ledger, resourceType, "orders-db") }

	cleanup() // relinquishes
	delete(client.instances, cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63))

	cleanup()
	if !tracked() {
		t.Fatal("a relinquished entry must not be read again within the recheck interval")
	}
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	old := metav1.NewTime(time.Now().Add(-status.RelinquishedRecheckInterval - time.Hour))
	entry.LastVerifiedAt = &old
	status.UpsertManagedResource(&ledger, entry)

	cleanup()
	if tracked() {
		t.Error("expected the entry dropped once the instance is gone and the recheck is due")
	}
}

// Once someone deletes a stuck instance, nothing else notices its final
// snapshot being deleted too, and its entry would keep the snapshot's key.
func TestCleanup_AFinalSnapshotEntryGoesOnceItsInstanceAndSnapshotAreGone(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "available"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", PendingDeletionGracePeriod+time.Hour)
	cleanup := func() {
		t.Helper()
		var err error
		if ledger, _, err = Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil); err != nil {
			t.Fatalf("Cleanup() error = %v", err)
		}
	}
	cleanup() // takes the snapshot
	cleanup() // sees it available
	snapshot, found := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !found || snapshot.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Fatalf("test setup: snapshot entry %+v (found=%v), want Verified", snapshot, found)
	}

	delete(client.instances, cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63))
	cleanup() // the instance entry goes
	if status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Fatal("test setup: the instance entry should be gone")
	}
	if !status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Fatal("the snapshot is still there, so its entry must stay")
	}

	delete(client.snapshots, snapshot.ARN)
	cleanup()
	if !status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Fatal("a snapshot entry must not be read again within the recheck interval")
	}
	snapshot, _ = status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	old := metav1.NewTime(time.Now().Add(-status.RelinquishedRecheckInterval - time.Hour))
	snapshot.LastVerifiedAt = &old
	status.UpsertManagedResource(&ledger, snapshot)

	cleanup()
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("expected the entry dropped once the instance and the snapshot are both gone")
	}
}

// snapshotOfRemovedInstance takes orders-db out of spec, with its entry on
// key "k1", and returns once its final snapshot is available and Verified.
func snapshotOfRemovedInstance(t *testing.T, client *fakeRDS) (ledger []depsv1alpha1.ManagedResource, snapshotID string) {
	t.Helper()
	ledger = setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	entry.KMSKeyARN = "k1"
	status.UpsertManagedResource(&ledger, entry)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = backdatePendingDeletion(ledger, "orders-db", deletionQuietWindow+time.Minute)
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "snapshot")
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "verify")
	snapshot, found := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !found || snapshot.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Fatalf("test setup: snapshot entry %+v (found=%v), want Verified", snapshot, found)
	}
	return ledger, snapshot.ARN
}

// assertSnapshotKept checks the snapshot was not deleted and is tracked under
// its own name, still holding its key.
func assertSnapshotKept(t *testing.T, client *fakeRDS, ledger []depsv1alpha1.ManagedResource, snapshotID string) {
	t.Helper()
	if client.deleteDBSnapshotCalls != 0 {
		t.Fatalf("DeleteDBSnapshot called %d times for %v, want none", client.deleteDBSnapshotCalls, client.deletedSnapshotIDs)
	}
	if _, exists := client.snapshots[snapshotID]; !exists {
		t.Fatal("the snapshot of the deleted instance is gone")
	}
	kept, found := status.FindManagedResource(ledger, snapshotResourceType, cloudctlaws.DerivedKey("orders-db", snapshotID))
	if !found {
		t.Fatalf("no entry for the kept snapshot in %+v", ledger)
	}
	if kept.ARN != snapshotID || kept.KMSKeyARN != "k1" || kept.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("kept entry = %+v, want ARN %q, key k1, Verified", kept, snapshotID)
	}
}

func TestCleanup_ANewInstanceUnderTheNameKeepsTheSnapshotOfTheDeletedOne(t *testing.T) {
	client := newFakeRDS()
	ledger, snapshotID := snapshotOfRemovedInstance(t, client)

	delete(client.instances, instanceIdentifier("default", "checkout-service", "orders-db"))
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "deleted by hand")
	if status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Fatal("test setup: the instance entry should be gone")
	}

	ledger = addInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete, ledger)
	var events []string
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger, _, err := Cleanup(context.Background(), client, nil, "default", "checkout-service", "uid-1", spec, ledger, false,
		func(_, reason, _ string) { events = append(events, reason) })
	if err != nil {
		t.Fatalf("redeclare Cleanup() error = %v", err)
	}

	assertSnapshotKept(t, client, ledger, snapshotID)
	if status.HasManagedResource(ledger, snapshotResourceType, "orders-db") {
		t.Error("the name should be free for the new instance's own snapshot")
	}
	if !containsString(events, "FinalSnapshotKept") {
		t.Errorf("events = %v, want FinalSnapshotKept", events)
	}

	delete(client.snapshots, snapshotID)
	keptName := cloudctlaws.DerivedKey("orders-db", snapshotID)
	kept, _ := status.FindManagedResource(ledger, snapshotResourceType, keptName)
	old := metav1.NewTime(time.Now().Add(-status.RelinquishedRecheckInterval - time.Hour))
	kept.LastVerifiedAt = &old
	status.UpsertManagedResource(&ledger, kept)
	ledger = cleanupPass(t, client, spec, ledger, "deleted the snapshot by hand")
	if status.HasManagedResource(ledger, snapshotResourceType, keptName) {
		t.Error("expected the kept entry dropped once its snapshot was deleted")
	}
}

func TestCleanup_RedeclaringAnInstanceDeletedByHandKeepsItsSnapshot(t *testing.T) {
	client := newFakeRDS()
	ledger, snapshotID := snapshotOfRemovedInstance(t, client)

	// Declared again before a pass saw the instance go: the entry is still there.
	delete(client.instances, instanceIdentifier("default", "checkout-service", "orders-db"))
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger = cleanupPass(t, client, spec, ledger, "redeclare")

	assertSnapshotKept(t, client, ledger, snapshotID)
}

func TestCleanup_ANewEpisodeKeepsTheSnapshotOfAReplacedInstance(t *testing.T) {
	client := newFakeRDS()
	client.snapshotStatus = "creating"
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyDelete)
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	entry.KMSKeyARN = "k1"
	status.UpsertManagedResource(&ledger, entry)
	ledger = setMarked(t, client, ledger, "orders-db")
	ledger = setPendingDeletionSince(ledger, "orders-db", time.Now().Add(-2*time.Hour))
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode 1")
	first, _ := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")

	// Replaced by hand while the snapshot was still being taken.
	client.instances[instanceIdentifier("default", "checkout-service", "orders-db")].dbiResourceID = "db-replacement"
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db"}}}
	ledger = cleanupPass(t, client, spec, ledger, "redeclare")
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode 2 first pass")
	ledger = setPendingDeletionSince(ledger, "orders-db", time.Now().Add(-time.Hour))
	client.setSnapshotStatus(first.ARN, "available")
	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode 2 supersede")

	assertSnapshotKept(t, client, ledger, first.ARN)

	ledger = cleanupPass(t, client, &depsv1alpha1.RDSSpec{}, ledger, "episode 2 snapshot")
	second, found := status.FindManagedResource(ledger, snapshotResourceType, "orders-db")
	if !found || second.ARN == first.ARN || client.createDBSnapshotCalls != 2 {
		t.Errorf("episode 2 snapshot entry %+v (found=%v), %d CreateDBSnapshot calls; want a second snapshot", second, found, client.createDBSnapshotCalls)
	}
}
