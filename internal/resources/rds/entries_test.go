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
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"
	"github.com/aws/smithy-go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// Declared again after more than a trust window, the instance is checked by
// Ensure before Cleanup sees it, and its pending deletion must survive that.
func TestEnsure_AnInstanceDeclaredAgainLateStillHasItsDeletionCancelled(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyDelete)
	if err := s.cleanup(false); err != nil {
		t.Fatalf("Cleanup() (removed from spec) error = %v", err)
	}
	if s.entry().PendingDeletionSince == nil {
		t.Fatal("setup: the instance isn't pending deletion")
	}
	s.expireTrust()

	if err := s.ensure(s.spec); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if s.entry().PendingDeletionSince == nil {
		t.Fatal("Ensure() dropped the pending deletion before Cleanup could cancel it")
	}
	var events []string
	record := func(_, reason, _ string) { events = append(events, reason) }
	s.ledger, _, _ = Cleanup(context.Background(), s.rds, s.ec2, "default", "checkout-service", "uid-1",
		&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{s.spec}}, s.ledger, false, record)

	if !slices.Contains(events, "InstanceDeletionCancelled") {
		t.Errorf("events = %v, want InstanceDeletionCancelled", events)
	}
	if s.entry().PendingDeletionSince != nil {
		t.Error("the pending deletion wasn't cleared")
	}
}

// An instance deleted by hand after it was let go leaves its entry for up to
// a day. One created under its name is a new database, with nothing of the
// old one's key.
func TestEnsure_ANewInstanceUnderALetGoNameInheritsNoKey(t *testing.T) {
	rdsClient, ec2Client := newFakeRDS(), newFakeEC2()
	k8sClient := newFakeK8sClientWithScheme(t, newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default"))
	old := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{{
		Type: resourceType, Name: "orders-db", ARN: "arn:aws:rds:us-east-1:123456789012:db:old-orders-db",
		State: depsv1alpha1.ManagedResourceStateRelinquished, DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
		CreatedAt: old, LastVerifiedAt: &old,
		KMSKeyARN:          "arn:aws:kms:us-east-1:123456789012:key/old",
		PreviousKMSKeyARNs: []string{"arn:aws:kms:us-east-1:123456789012:key/older"},
	}}

	ledger, err := Ensure(context.Background(), rdsClient, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1",
		testRegion, testAccountID, &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	if entry.State != depsv1alpha1.ManagedResourceStateCreating || entry.ARN == "arn:aws:rds:us-east-1:123456789012:db:old-orders-db" {
		t.Fatalf("entry = %+v, want the new instance Creating", entry)
	}
	if entry.KMSKeyARN != "" || len(entry.PreviousKMSKeyARNs) != 0 {
		t.Errorf("new instance's entry holds keys %q and %v, want none", entry.KMSKeyARN, entry.PreviousKMSKeyARNs)
	}
}

// A major version asked for without permission is refused, and everything
// else in the spec still goes out.
func TestEnsure_ARefusedMajorVersionHoldsBackNoOtherChange(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.rds.upgradeTargets = []types.UpgradeTarget{majorUpgradeTarget}
	s.spec.EngineVersion = "17.2"
	s.spec.AllocatedStorage = 50

	err := s.ensure(s.spec)
	if err == nil || !strings.Contains(err.Error(), "allowMajorVersionUpgrade") {
		t.Fatalf("Ensure() error = %v, want the refused major version", err)
	}

	modify := s.rds.lastModifyDBInstanceInput
	if modify == nil || aws.ToInt32(modify.AllocatedStorage) != 50 {
		t.Fatalf("modify = %+v, want the storage growth sent", modify)
	}
	if modify.EngineVersion != nil {
		t.Errorf("engine version sent as %q, want it held back", *modify.EngineVersion)
	}
}

// The instance's group exists once created, so it is on record even when the
// pass fails right after, or a later pass would not know to delete it.
func TestEnsure_TheInstanceGroupIsRecordedEvenWhenThePassFailsAfterIt(t *testing.T) {
	rdsClient, ec2Client := newFakeRDS(), newFakeEC2()
	rdsClient.describeDBInstancesErr = &fakeAWSError{code: "Throttling", fault: smithy.FaultClient}
	k8sClient := newFakeK8sClientWithScheme(t, newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default"))

	ledger, err := Ensure(context.Background(), rdsClient, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1",
		testRegion, testAccountID, &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}, nil, nil, nil)
	if err == nil {
		t.Fatal("expected the failed instance read returned")
	}
	if len(ec2Client.groups) != 1 {
		t.Fatalf("setup: groups = %d, want the instance's group created", len(ec2Client.groups))
	}
	entry, found := status.FindManagedResource(ledger, podNetworkIdentityResourceType, instanceSecurityGroupLedgerName("orders-db"))
	if !found {
		t.Fatal("the created group isn't on record")
	}
	for id := range ec2Client.groups {
		if SecurityGroupIDFromARN(entry.ARN) != id {
			t.Errorf("recorded group = %s, want %s", SecurityGroupIDFromARN(entry.ARN), id)
		}
	}
}
