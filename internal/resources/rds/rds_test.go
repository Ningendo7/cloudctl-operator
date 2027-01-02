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
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"
	"github.com/aws/smithy-go"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientpkg "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kms"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kmstest"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("corev1.AddToScheme: %v", err)
	}
	if err := depsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	return scheme
}

// newAuthorizedSubnetGroupGrant builds a grant authorizing namespace to
// use dbSubnetGroupName - the fixture every test exercising a real
// Ensure() call (not specifically testing the authorization check itself)
// starts from, since Ensure() refuses to proceed at all otherwise.
func newAuthorizedSubnetGroupGrant(dbSubnetGroupName, namespace string) *depsv1alpha1.RDSSubnetGroupGrant {
	return &depsv1alpha1.RDSSubnetGroupGrant{
		Name: "test-grant",
		Spec: depsv1alpha1.RDSSubnetGroupGrantSpec{
			DBSubnetGroupName: dbSubnetGroupName,
			AllowedNamespaces: []string{namespace},
		},
	}
}

func baseInstanceSpec(name string) depsv1alpha1.RDSInstanceSpec {
	return depsv1alpha1.RDSInstanceSpec{
		Name:              name,
		DBSubnetGroupName: "prod-private-data-tier",
		Engine:            "postgres",
		EngineVersion:     "16.3",
		InstanceClass:     "db.t4g.micro",
		AllocatedStorage:  20,
	}
}

func TestEnsure_NilSpec_ReturnsLedgerUnchanged(t *testing.T) {
	client := newFakeRDS()
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), nil, nil, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if ledger != nil {
		t.Errorf("expected a nil ledger unchanged, got %+v", ledger)
	}
}

func TestEnsure_CreatesNewInstance(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, entryFound := status.FindManagedResource(ledger, resourceType, "orders-db")
	if !entryFound {
		t.Fatal("expected a ledger entry for the created instance")
	}
	if entry.State != depsv1alpha1.ManagedResourceStateCreating {
		t.Errorf("expected State Creating right after CreateDBInstance, got %v", entry.State)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	instance, ok := client.instances[instanceID]
	if !ok {
		t.Fatal("expected the instance to have been created")
	}
	if !cloudctlaws.IsOwnedBy(instance.tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the instance to be tagged as owned by this CR at creation")
	}
}

// TestEnsure_NeverSetsStaticMasterPassword guards the design invariant
// that AWS Secrets Manager - via RDS's own ManageMasterUserPassword
// feature - is the sole, permanent source of truth for this instance's
// credentials. This operator must never supply a literal
// MasterUserPassword of its own; doing so would make it a second,
// competing authority for credentials AWS is supposed to own and rotate
// entirely by itself.
func TestEnsure_NeverSetsStaticMasterPassword(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	in := client.lastCreateDBInstanceInput
	if in == nil {
		t.Fatal("expected CreateDBInstance to have been called")
	}
	if in.MasterUserPassword != nil {
		t.Errorf("expected MasterUserPassword to never be set, got %q - Secrets Manager must be the only source of truth for credentials", *in.MasterUserPassword)
	}
	if in.ManageMasterUserPassword == nil || !*in.ManageMasterUserPassword {
		t.Error("expected ManageMasterUserPassword=true so AWS itself owns provisioning and rotating the credentials")
	}
}

func TestEnsure_ReplicationRequested_ReturnsHardUnsupportedError(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}
	spec.Resources[0].Replication = &depsv1alpha1.RDSReplicationSpec{Enabled: true, Region: "us-west-2"}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error for a replication-enabled instance")
	}
	if !errors.Is(err, ErrReplicationNotSupported) {
		t.Errorf("expected errors.Is(err, ErrReplicationNotSupported), got %v", err)
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Retryable || reconcileErr.Reason != reasons.NotSupported {
		t.Errorf("expected a non-retryable NotSupported error, got %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if _, created := client.instances[instanceID]; created {
		t.Error("expected no CreateDBInstance call for a replication-enabled instance - it should fail before touching AWS at all")
	}
}

func TestEnsure_ReplicationRequested_DoesNotBlockOtherInstances(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	replicated := baseInstanceSpec("orders-db")
	replicated.Replication = &depsv1alpha1.RDSReplicationSpec{Enabled: true, Region: "us-west-2"}
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{replicated, baseInstanceSpec("invoices-db")}}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error from the replication-enabled instance")
	}
	if !status.HasManagedResource(ledger, resourceType, "invoices-db") {
		t.Error("expected the unaffected instance to still be created despite the other one's unsupported replication request")
	}
}

func TestEnsure_ReplicationDisabled_ProceedsNormally(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	spec.Replication = &depsv1alpha1.RDSReplicationSpec{Enabled: false}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012",
		&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Error("expected the instance to be created normally when replication is declared but disabled")
	}
}

func TestEnsure_StillCreating_IsRetryable(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "creating"

	_, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil)
	if err == nil {
		t.Fatal("expected an error while the instance is still creating")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError, got %v", err)
	}
}

// TestEnsure_UnrecognizedStatus_DefaultsToRetryable is the one behavior
// deliberately the opposite of DynamoDB's own status handling: RDS's
// DBInstanceStatus is a free-form string with a much larger, less
// predictable set of non-terminal values than DynamoDB's four states, so
// an unrecognized one must never be silently treated as usable.
func TestEnsure_UnrecognizedStatus_DefaultsToRetryable(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "some-status-aws-adds-later"

	_, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil)
	if err == nil {
		t.Fatal("expected an unrecognized status to be treated as not-yet-usable, not silently accepted")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError for an unrecognized status, got %v", err)
	}
}

func TestEnsure_FailedStatus_IsHardError(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "failed"

	_, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil)
	if err == nil {
		t.Fatal("expected an error when the instance status is failed")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if errors.As(err, &reconcileErr) && reconcileErr.Retryable {
		t.Error("expected a failed instance to be a hard error, not retryable - it needs manual investigation")
	}
}

func TestEnsure_BecomingAvailable_EmitsAvailableEvent(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	var events []string
	recordEvent := func(eventType, reason, message string) { events = append(events, reason) }

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, recordEvent)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	if !contains(events, "InstanceCreating") {
		t.Errorf("expected an InstanceCreating event, got %v", events)
	}

	events = nil
	_, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, recordEvent)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if !contains(events, "InstanceAvailable") {
		t.Errorf("expected an InstanceAvailable event once the instance transitions out of Creating, got %v", events)
	}
}

func TestEnsure_IsIdempotentAndPreservesCreatedAt(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	firstCreatedAtEntry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	firstCreatedAt := firstCreatedAtEntry.CreatedAt

	ledger, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if len(client.instances) != 1 {
		t.Fatalf("expected exactly one instance after re-reconciling, got %d", len(client.instances))
	}
	gotEntry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	got := gotEntry.CreatedAt
	if !got.Equal(&firstCreatedAt) {
		t.Errorf("expected CreatedAt to be preserved across reconciles, got %v want %v", got, firstCreatedAt)
	}
}

func TestEnsure_RefusesUnownedExistingInstance(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID] = &fakeInstance{
		arn: "arn:aws:rds:us-east-1:123456789012:db:" + instanceID, status: "available",
		tags: map[string]string{"team": "someone-else"},
	}

	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}
	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when a same-named instance exists without our ownership tag")
	}
}

func TestEnsure_ARefusedInstanceGetsNoDedicatedKey(t *testing.T) {
	client := newFakeRDS()
	kmsClient := kmstest.NewFakeKMSClient()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Encryption = &depsv1alpha1.EncryptionSpec{Enabled: true}
	client.instances[instanceID] = existingInstanceMatching(instanceID, spec)
	client.instances[instanceID].tags = map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "other-service")}

	ledger, err := Ensure(context.Background(), client, kmsClient, newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.OwnedByAnotherCR {
		t.Fatalf("expected reason %s, got %v", reasons.OwnedByAnotherCR, err)
	}
	if kmsClient.KeyCount() != 0 || status.HasManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName(resourceType, "orders-db")) {
		t.Errorf("a refused instance must not get a key: %d keys, ledger %+v", kmsClient.KeyCount(), ledger)
	}
}

// TestEnsure_RefusesUnownedInstanceStillProvisioning proves ownership is
// checked before the status gate, not after: a foreign instance that
// hasn't even finished creating yet must still be refused immediately,
// not reported as a retryable "still creating" - tags are set atomically
// at CreateDBInstance, so there's no reason to wait out the full
// provisioning window just to learn a problem that was never going away.
func TestEnsure_RefusesUnownedInstanceStillProvisioning(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID] = &fakeInstance{
		arn: "arn:aws:rds:us-east-1:123456789012:db:" + instanceID, status: "creating",
		tags: map[string]string{"team": "someone-else"},
	}

	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}
	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error for an unowned instance even while still provisioning")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if errors.As(err, &reconcileErr) && reconcileErr.Retryable {
		t.Errorf("expected a non-retryable ownership error, not the retryable still-provisioning one, got %v", err)
	}
}

func TestEnsure_AdoptsUntaggedInstance(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	client.instances[instanceID] = existingInstanceMatching(instanceID, spec)
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if entry, entryFound := status.FindManagedResource(ledger, resourceType, "orders-db"); !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected a Verified ledger entry after adoption, got %+v", entry)
	}
	if !cloudctlaws.IsOwnedBy(client.instances[instanceID].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the instance to be tagged as owned by this CR after adoption")
	}
}

func TestEnsure_RefusesAdoptingInstanceOwnedByDifferentCR(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID] = &fakeInstance{
		arn: "arn:aws:rds:us-east-1:123456789012:db:" + instanceID, status: "available",
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "some-other-cr"),
			cloudctlaws.OwnerUIDTagKey: "different-uid",
		},
	}

	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override an instance already owned by a different AppDependencies CR")
	}
}

// TestEnsure_RefusesAdoptingInstanceWithStaleUIDEvenWithAdoptTrue guards
// against the deleted-and-recreated-CR case: an instance tagged with this
// exact CR's own namespace/name, but a different UID, must never be
// silently re-adopted just because adopt:true is set.
func TestEnsure_RefusesAdoptingInstanceWithStaleUIDEvenWithAdoptTrue(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID] = &fakeInstance{
		arn: "arn:aws:rds:us-east-1:123456789012:db:" + instanceID, status: "available",
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "old-uid",
		},
	}

	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "new-uid", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override an instance tagged with this CR's name but a stale (different) UID")
	}
}

func TestEnsure_SubnetGroupNotAuthorized_IsRetryable(t *testing.T) {
	client := newFakeRDS()
	// No RDSSubnetGroupGrant exists at all.
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error - no grant authorizes this namespace for this subnet group")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError (a grant may be created later), got %v", err)
	}
	if len(client.instances) != 0 {
		t.Error("expected no instance to be created when the subnet group isn't authorized")
	}
}

// Withdrawing a grant stops new placements, but must not freeze access control:
// a consumer the owner has removed from sharedWith has to lose its network
// access even then.
func TestEnsure_WithdrawnGrant_StillRevokesARemovedConsumerAndChangesNothingElse(t *testing.T) {
	client := newFakeRDS()
	ec2Client := newFakeEC2()
	consumer1 := newConsumerWithPodIdentity("fulfillment", "fulfillment-service", "arn:aws:ec2:us-east-1:123456789012:security-group/sg-consumer1")
	consumer2 := newConsumerWithPodIdentity("analytics", "analytics-service", "arn:aws:ec2:us-east-1:123456789012:security-group/sg-consumer2")
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	withGrant := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant, consumer1, consumer2).Build()
	withoutGrant := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(consumer1, consumer2).Build()

	instance := baseInstanceSpec("orders-db")
	instance.SharedWith = []depsv1alpha1.SharedWithEntry{
		{Namespace: "fulfillment", Name: "fulfillment-service"},
		{Namespace: "analytics", Name: "analytics-service"},
	}
	run := func(k8sClient clientpkg.Client, spec depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
		return Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012",
			&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, nil)
	}

	ledger, err := run(withGrant, instance, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	sgID := SecurityGroupIDFromARN(ledger[indexOfLedgerEntry(ledger, podNetworkIdentityResourceType)].ARN)
	if len(ec2Client.groups[sgID].ingress) != 2 {
		t.Fatalf("setup: expected both consumers granted, got %+v", ec2Client.groups[sgID].ingress)
	}
	modifiesBefore := client.modifyDBInstanceCalls
	authorizesBefore := ec2Client.authorizeSecurityGroupIngressCalls

	// The admin withdraws the grant, and the owner removes fulfillment from sharedWith.
	instance.SharedWith = instance.SharedWith[1:]
	instance.InstanceClass = "db.t4g.large" // a change that would otherwise be applied
	_, err = run(withoutGrant, instance, ledger)

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable || !reconcileErr.WakesOnChange {
		t.Fatalf("expected the section to keep reporting that the grant is missing, got %v", err)
	}
	if rules := ec2Client.groups[sgID].ingress; len(rules) != 1 || rules[0].sourceGroupID != "sg-consumer2" {
		t.Errorf("expected only sg-consumer2 to keep access, got %+v", rules)
	}
	if client.modifyDBInstanceCalls != modifiesBefore {
		t.Error("the instance was modified although its subnet group is no longer granted")
	}
	if ec2Client.authorizeSecurityGroupIngressCalls != authorizesBefore {
		t.Error("ingress was added although its subnet group is no longer granted: narrowing must only remove access")
	}
}

func indexOfLedgerEntry(ledger []depsv1alpha1.ManagedResource, resourceType string) int {
	for i, e := range ledger {
		if e.Type == resourceType {
			return i
		}
	}
	return -1
}

func TestEnsure_SubnetGroupGrantCoversDifferentNamespace_IsNotAuthorized(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "fulfillment")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error - the grant covers a different namespace")
	}
}

// TestEnsure_ListsSubnetGroupGrantsOnceAcrossMultipleResources guards
// against re-listing every RDSSubnetGroupGrant once per declared
// instance - the same grant set authorizes every instance in one pass,
// so it only needs fetching once.
func TestEnsure_ListsSubnetGroupGrantsOnceAcrossMultipleResources(t *testing.T) {
	rdsClient := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")

	var listCalls int
	k8sClient := interceptor.NewClient(
		fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build(),
		interceptor.Funcs{
			List: func(ctx context.Context, c clientpkg.WithWatch, list clientpkg.ObjectList, opts ...clientpkg.ListOption) error {
				if _, ok := list.(*depsv1alpha1.RDSSubnetGroupGrantList); ok {
					listCalls++
				}
				return c.List(ctx, list, opts...)
			},
		},
	)
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{
		baseInstanceSpec("orders-db"),
		baseInstanceSpec("invoices-db"),
	}}

	if _, err := Ensure(context.Background(), rdsClient, nil, ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if listCalls != 1 {
		t.Errorf("expected exactly 1 RDSSubnetGroupGrant list across 2 resources, got %d", listCalls)
	}
}

func TestEnsure_ProvisionsDedicatedKeyWhenEncryptionEnabled(t *testing.T) {
	client := newFakeRDS()
	kmsClient := kmstest.NewFakeKMSClient()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()

	spec := baseInstanceSpec("orders-db")
	spec.Encryption = &depsv1alpha1.EncryptionSpec{Enabled: true}

	ledger, err := Ensure(context.Background(), client, kmsClient, ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, keyEntryFound := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName(resourceType, "orders-db"))
	if !keyEntryFound {
		t.Fatal("expected a dedicated KMS key ledger entry")
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	instance, ok := client.instances[instanceID]
	if !ok {
		t.Fatal("expected the instance to have been created")
	}
	if instance.kmsKeyARN != keyEntry.ARN {
		t.Errorf("instance kmsKeyARN = %q, want %q", instance.kmsKeyARN, keyEntry.ARN)
	}
}

func TestEnsure_KMSKeyRefRetriesWhenKeyNotYetCreated(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()

	spec := baseInstanceSpec("orders-db")
	spec.Encryption = &depsv1alpha1.EncryptionSpec{
		KMSKeyRef: "shared-key",
	}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error - the key isn't in the ledger yet")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError (self-resolving forward reference), got %v", err)
	}
}

func TestEnsure_KMSKeyRefResolvesAKeyInThisCRsLedger(t *testing.T) {
	client := newFakeRDS()
	keyLedger := []depsv1alpha1.ManagedResource{{Type: "kms", Name: "shared-key", ARN: "arn:aws:kms:us-east-1:123456789012:key/shared-id"}}
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()

	spec := baseInstanceSpec("orders-db")
	spec.Encryption = &depsv1alpha1.EncryptionSpec{
		KMSKeyRef: "shared-key",
	}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, keyLedger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if client.instances[instanceID].kmsKeyARN != "arn:aws:kms:us-east-1:123456789012:key/shared-id" {
		t.Errorf("expected the instance to be encrypted with the shared key ARN, got %q", client.instances[instanceID].kmsKeyARN)
	}
	if !status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Fatal("expected a ledger entry for the instance")
	}
}

func TestEnsure_ContinuesToOtherInstancesAfterOneFails(t *testing.T) {
	client := newFakeRDS()
	// Only "prod-private-data-tier" is authorized - "orders-db" references
	// an unauthorized subnet group and should fail without blocking
	// "sessions-db".
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()

	failing := baseInstanceSpec("orders-db")
	failing.DBSubnetGroupName = "some-unauthorized-subnet-group"
	succeeding := baseInstanceSpec("sessions-db")

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012",
		&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{failing, succeeding}}, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error from the failing instance")
	}
	if !status.HasManagedResource(ledger, resourceType, "sessions-db") {
		t.Error("expected the second instance to still be created despite the first one failing")
	}
	if status.HasManagedResource(ledger, resourceType, "orders-db") {
		t.Error("expected no ledger entry for the unauthorized instance")
	}
}

func TestEnsure_HighAvailabilityAndBackupFlowThroughToCreateCall(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()

	spec := baseInstanceSpec("orders-db")
	spec.HighAvailability = &depsv1alpha1.RDSHighAvailabilitySpec{Enabled: true}
	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: true}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	instance := client.instances[instanceID]
	if !instance.multiAZ {
		t.Error("expected multiAZ to be true when highAvailability.enabled is true")
	}
	if instance.backupRetentionPeriod != defaultBackupRetentionDays {
		t.Errorf("backupRetentionPeriod = %d, want %d", instance.backupRetentionPeriod, defaultBackupRetentionDays)
	}
}

func TestEnsure_ClassifiesTransientAWSErrorsAsRetryable(t *testing.T) {
	client := newFakeRDS()
	client.describeDBInstancesErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when the instance lookup fails")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError for a throttling error, got %v", err)
	}
}

func contains(haystack []string, needle string) bool {
	return slices.Contains(haystack, needle)
}

func TestEnsure_CreatesNewInstance_PassesThroughAllFields(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	instance := client.instances[instanceID]
	if instance.engine != "postgres" {
		t.Errorf("engine = %q, want postgres", instance.engine)
	}
	if instance.engineVersion != "16.3" {
		t.Errorf("engineVersion = %q, want 16.3", instance.engineVersion)
	}
	if instance.instanceClass != "db.t4g.micro" {
		t.Errorf("instanceClass = %q, want db.t4g.micro", instance.instanceClass)
	}
	if instance.dbSubnetGroupName != "prod-private-data-tier" {
		t.Errorf("dbSubnetGroupName = %q, want prod-private-data-tier", instance.dbSubnetGroupName)
	}
	if instance.masterUsername != masterUsername {
		t.Errorf("masterUsername = %q, want %q", instance.masterUsername, masterUsername)
	}
	if !instance.manageMasterPassword {
		t.Error("expected ManageMasterUserPassword to be true - the operator must never generate its own password")
	}
}

func TestEnsure_BackupDisabled_SetsRetentionPeriodToZero(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: false}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if got := client.instances[instanceID].backupRetentionPeriod; got != 0 {
		t.Errorf("backupRetentionPeriod = %d, want 0 when backup is disabled", got)
	}
}

// Encryption can never be added to an existing instance, so a spec that
// forgets it must not leave a permanently unencrypted database.
func TestEnsure_EncryptsANewInstanceByDefault(t *testing.T) {
	client := newFakeRDS()
	if _, err := ensureOnce(t, client, baseInstanceSpec("orders-db"), nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	in := client.lastCreateDBInstanceInput
	if !aws.ToBool(in.StorageEncrypted) || in.KmsKeyId != nil {
		t.Errorf("StorageEncrypted=%v KmsKeyId=%v, want encrypted with AWS's RDS key (no key named)", aws.ToBool(in.StorageEncrypted), in.KmsKeyId)
	}
}

func TestEnsure_EncryptionCanBeTurnedOffExplicitly(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	spec.Encryption = &depsv1alpha1.EncryptionSpec{Enabled: false}
	if _, err := ensureOnce(t, client, spec, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if aws.ToBool(client.lastCreateDBInstanceInput.StorageEncrypted) {
		t.Error("expected encryption: {enabled: false} to create an unencrypted instance")
	}
}

// TestEnsure_WithinTrustWindow_SkipsReVerification proves a reconcile
// that finds an already-Verified, not-yet-stale ledger entry never calls
// ListTagsForResource again - the same property every other resource
// package's own trust-window test already proves, ported here since
// Ensure's own trust-window branch is identical in shape to DynamoDB's.
func TestEnsure_WithinTrustWindow_SkipsReVerification(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	// First pass only creates the instance (status Creating in our
	// ledger) - no tag check happens yet, same as real AWS, since
	// there's nothing to verify ownership of until it's usable.
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	// Second pass finds the (fake, immediately-available) instance and
	// the ledger entry still marked Creating, so NeedsRevalidation is
	// true - this is the pass that actually calls ListTagsForResource
	// and marks the entry Verified.
	ledger, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	callsAfterVerify := client.listTagsForResourceCalls
	if callsAfterVerify == 0 {
		t.Fatal("expected ListTagsForResource to be called once the instance needed its first real verification")
	}

	// Third pass is now within the trust window - should skip entirely.
	ledger, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}
	if client.listTagsForResourceCalls != callsAfterVerify {
		t.Errorf("expected ListTagsForResource not to be called again within the trust window, got %d more calls", client.listTagsForResourceCalls-callsAfterVerify)
	}

	// Backdating LastVerifiedAt past the trust window should make the
	// next reconcile re-verify for real.
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	stale := metav1.NewTime(entry.LastVerifiedAt.Add(-2 * status.TrustWindow))
	entry.LastVerifiedAt = &stale
	status.UpsertManagedResource(&ledger, entry)

	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil); err != nil {
		t.Fatalf("fourth Ensure() error = %v", err)
	}
	if client.listTagsForResourceCalls <= callsAfterVerify {
		t.Error("expected ListTagsForResource to be called again once the trust window has expired")
	}
}

func TestEnsure_CreateDBInstanceFails_IsClassifiedCorrectly(t *testing.T) {
	client := newFakeRDS()
	client.createDBInstanceErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when CreateDBInstance fails")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError for a throttling error, got %v", err)
	}
}

func TestEnsure_AddTagsToResourceFails_DuringAdoption(t *testing.T) {
	client := newFakeRDS()
	client.addTagsToResourceErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	client.instances[instanceID] = existingInstanceMatching(instanceID, spec)
	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when AddTagsToResource fails during adoption")
	}
}

func TestEnsure_ListTagsForResourceFails(t *testing.T) {
	client := newFakeRDS()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID] = &fakeInstance{
		arn: "arn:aws:rds:us-east-1:123456789012:db:" + instanceID, status: "available",
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}
	client.listTagsForResourceErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error when ListTagsForResource fails - ownership can't be re-verified without it")
	}
}

func TestEnsure_AdoptingInstance_EmitsAdoptedEvent(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	client.instances[instanceID] = existingInstanceMatching(instanceID, spec)

	var events []string
	recordEvent := func(eventType, reason, message string) { events = append(events, reason) }

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, recordEvent)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !contains(events, "InstanceAdopted") {
		t.Errorf("expected an InstanceAdopted event, got %v", events)
	}
}

// --- Attribute drift-correction (ModifyDBInstance) ---

func TestEnsure_UpdatesInstanceClassWhenChanged(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	rdsSpec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}

	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	// User resizes the instance in spec.
	spec.InstanceClass = "db.t4g.small"
	spec.ApplyImmediately = true
	rdsSpec = &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	ledger, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	if client.modifyDBInstanceCalls != 1 {
		t.Fatalf("expected exactly one ModifyDBInstance call, got %d", client.modifyDBInstanceCalls)
	}
	in := client.lastModifyDBInstanceInput
	if in.DBInstanceClass == nil || *in.DBInstanceClass != "db.t4g.small" {
		t.Errorf("expected DBInstanceClass=db.t4g.small in the Modify call, got %v", in.DBInstanceClass)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if client.instances[instanceID].instanceClass != "db.t4g.small" {
		t.Errorf("expected the fake instance's class to actually update, got %q", client.instances[instanceID].instanceClass)
	}
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	if entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected the instance to still verify successfully after a modify, got state %s", entry.State)
	}
}

func TestEnsure_EnablesMultiAZWhenHighAvailabilityToggledOn(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	rdsSpec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.HighAvailability = &depsv1alpha1.RDSHighAvailabilitySpec{Enabled: true}
	rdsSpec = &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	in := client.lastModifyDBInstanceInput
	if in == nil || in.MultiAZ == nil || !*in.MultiAZ {
		t.Errorf("expected MultiAZ=true in the Modify call, got %v", in)
	}
}

func TestEnsure_DisablesMultiAZWhenHighAvailabilityToggledOff(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	spec.HighAvailability = &depsv1alpha1.RDSHighAvailabilitySpec{Enabled: true}
	rdsSpec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.HighAvailability = &depsv1alpha1.RDSHighAvailabilitySpec{Enabled: false}
	rdsSpec = &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	in := client.lastModifyDBInstanceInput
	if in == nil || in.MultiAZ == nil || *in.MultiAZ {
		t.Errorf("expected MultiAZ=false in the Modify call, got %v", in)
	}
}

func TestEnsure_UpdatesBackupRetentionWhenBackupToggled(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: false}
	rdsSpec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: true, RetentionDays: aws.Int32(14)}
	rdsSpec = &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	in := client.lastModifyDBInstanceInput
	if in == nil || in.BackupRetentionPeriod == nil || *in.BackupRetentionPeriod != 14 {
		t.Errorf("expected BackupRetentionPeriod=14 in the Modify call, got %v", in)
	}
}

func TestEnsure_NoModifyCallWhenNothingChanged(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	if client.modifyDBInstanceCalls != 0 {
		t.Errorf("expected no ModifyDBInstance call when spec matches AWS already, got %d", client.modifyDBInstanceCalls)
	}
}

func TestEnsure_DoesNotCallModifyOnFreshCreate(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}

	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if client.modifyDBInstanceCalls != 0 {
		t.Errorf("expected no ModifyDBInstance call on the very first, create-only pass, got %d", client.modifyDBInstanceCalls)
	}
}

func TestEnsure_PropagatesModifyDBInstanceFailure(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	rdsSpec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.InstanceClass = "db.t4g.small"
	rdsSpec = &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	client.modifyDBInstanceErr = &fakeAWSError{code: "ThrottlingException"}
	_, err = Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, ledger, nil, nil)
	if err == nil {
		t.Fatal("expected ModifyDBInstance's failure to propagate")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError for a throttling error, got %v", err)
	}
}

func TestEnsure_ModifiesMultipleAttributesInOneCall(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := baseInstanceSpec("orders-db")
	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: false}
	rdsSpec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.InstanceClass = "db.t4g.small"
	spec.HighAvailability = &depsv1alpha1.RDSHighAvailabilitySpec{Enabled: true}
	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: true}
	rdsSpec = &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}
	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", rdsSpec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	if client.modifyDBInstanceCalls != 1 {
		t.Fatalf("expected all three changes to be sent in exactly one ModifyDBInstance call, got %d calls", client.modifyDBInstanceCalls)
	}
	in := client.lastModifyDBInstanceInput
	if in.DBInstanceClass == nil || *in.DBInstanceClass != "db.t4g.small" {
		t.Error("expected DBInstanceClass in the combined Modify call")
	}
	if in.MultiAZ == nil || !*in.MultiAZ {
		t.Error("expected MultiAZ in the combined Modify call")
	}
	if in.BackupRetentionPeriod == nil || *in.BackupRetentionPeriod != defaultBackupRetentionDays {
		t.Error("expected BackupRetentionPeriod in the combined Modify call")
	}
}

func ensureOnce(t *testing.T, client *fakeRDS, spec depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
	t.Helper()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	return Ensure(context.Background(), client, kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, nil)
}

// customerKey is a key someone else manages, not named by any spec here.
const customerKey = "arn:aws:kms:us-east-1:123456789012:key/abc"

// kmsWithRDSKey knows the AWS-managed key RDS encrypts with by default, and
// one customer-managed key.
func kmsWithRDSKey() *kmstest.FakeKMSClient {
	kmsClient := kmstest.NewFakeKMSClient()
	kmsClient.AddKey(awsManagedRDSKey, true)
	kmsClient.AddKey(customerKey, false)
	return kmsClient
}

func TestEnsure_ModifyRejectedWhileInTransition_IsRetryable(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.InstanceClass = "db.t4g.small"
	client.modifyDBInstanceErr = &fakeAWSError{code: "InvalidDBInstanceState", fault: smithy.FaultClient}
	_, err = ensureOnce(t, client, spec, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError for an in-transition rejection, got %v", err)
	}
}

func TestIsInTransitionError(t *testing.T) {
	for code, want := range map[string]bool{
		"InvalidDBInstanceState": true,
		"InvalidDBSnapshotState": true,
		"InvalidParameterValue":  false,
	} {
		if got := isInTransitionError(&fakeAWSError{code: code}); got != want {
			t.Errorf("isInTransitionError(%q) = %v, want %v", code, got, want)
		}
	}
	if isInTransitionError(errors.New("plain error")) {
		t.Error("a non-AWS error must not count as in-transition")
	}
}

func TestEnsure_PendingModificationIsNotResent(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].pending = &types.PendingModifiedValues{DBInstanceClass: aws.String("db.t4g.small")}
	spec.InstanceClass = "db.t4g.small"
	if _, err := ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if client.modifyDBInstanceCalls != 0 {
		t.Errorf("expected no ModifyDBInstance for a change AWS already accepted, got %d calls", client.modifyDBInstanceCalls)
	}

	spec.InstanceClass = "db.t4g.medium"
	if _, err := ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}
	if client.modifyDBInstanceCalls != 1 {
		t.Errorf("expected a spec edit differing from the pending value to still be sent, got %d calls", client.modifyDBInstanceCalls)
	}
}

func TestEnsure_ReattachesDedicatedSecurityGroupKeepingExistingOnes(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	dedicated := client.lastCreateDBInstanceInput.VpcSecurityGroupIds[0]

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].securityGroupIDs = []string{"sg-pre-existing"}
	if _, err := ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	if got := client.instances[instanceID].securityGroupIDs; !slices.Equal(got, []string{"sg-pre-existing", dedicated}) {
		t.Errorf("security groups = %v, want the pre-existing group plus %s", got, dedicated)
	}
}

func TestEnsure_ServingStatuses_AreReadyButNotModified(t *testing.T) {
	for _, serving := range []string{"backing-up", "storage-optimization"} {
		t.Run(serving, func(t *testing.T) {
			client := newFakeRDS()
			spec := baseInstanceSpec("orders-db")
			ledger, err := ensureOnce(t, client, spec, nil)
			if err != nil {
				t.Fatalf("first Ensure() error = %v", err)
			}
			instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
			client.instances[instanceID].status = serving

			spec.InstanceClass = "db.t4g.small"
			ledger, err = ensureOnce(t, client, spec, ledger)
			if err != nil {
				t.Fatalf("expected %q to count as ready, got %v", serving, err)
			}
			if entry, entryFound := status.FindManagedResource(ledger, resourceType, "orders-db"); !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified {
				t.Errorf("expected a Verified ledger entry, got %+v", entry)
			}
			if client.modifyDBInstanceCalls != 0 {
				t.Errorf("expected no ModifyDBInstance while %s, got %d calls", serving, client.modifyDBInstanceCalls)
			}
		})
	}
}

func TestEnsure_ModifyingStatus_StillRetries(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "modifying"

	_, err = ensureOnce(t, client, spec, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable error while modifying, got %v", err)
	}
}

func ensureRecording(t *testing.T, client *fakeRDS, spec depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource, recorded *[]string) ([]depsv1alpha1.ManagedResource, error) {
	t.Helper()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	record := func(_, reason, _ string) { *recorded = append(*recorded, reason) }
	return Ensure(context.Background(), client, kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, record)
}

func TestEnsure_ChangesDeferToMaintenanceWindowByDefault(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.InstanceClass = "db.t4g.small"
	var recorded []string
	ledger, err = ensureRecording(t, client, spec, ledger, &recorded)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if in := client.lastModifyDBInstanceInput; in.ApplyImmediately == nil || *in.ApplyImmediately {
		t.Errorf("expected ApplyImmediately=false by default, got %v", in.ApplyImmediately)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if got := client.instances[instanceID].instanceClass; got != "db.t4g.micro" {
		t.Errorf("expected the live class untouched until the window, got %q", got)
	}
	if !contains(recorded, "ChangeDeferred") {
		t.Errorf("expected a ChangeDeferred event so the wait is visible, got %v", recorded)
	}

	if _, err := ensureRecording(t, client, spec, ledger, &recorded); err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}
	if client.modifyDBInstanceCalls != 1 {
		t.Errorf("expected the pending change not to be re-sent, got %d modify calls", client.modifyDBInstanceCalls)
	}
}

func TestEnsure_SecondEditBeforeTheWindowReplacesThePendingChange(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.InstanceClass = "db.t4g.small"
	if ledger, err = ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	spec.InstanceClass = "db.t4g.medium"
	if _, err = ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}

	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	pending := client.instances[instanceID].pending
	if client.modifyDBInstanceCalls != 2 || pending == nil || aws.ToString(pending.DBInstanceClass) != "db.t4g.medium" {
		t.Errorf("expected the second edit to replace the pending class, calls=%d pending=%+v", client.modifyDBInstanceCalls, pending)
	}
}

func TestEnsure_ApplyImmediately_AppliesNow(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.InstanceClass = "db.t4g.small"
	spec.ApplyImmediately = true
	var recorded []string
	if _, err := ensureRecording(t, client, spec, ledger, &recorded); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if in := client.lastModifyDBInstanceInput; in.ApplyImmediately == nil || !*in.ApplyImmediately {
		t.Error("expected ApplyImmediately=true when the spec opts in")
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if got := client.instances[instanceID].instanceClass; got != "db.t4g.small" {
		t.Errorf("expected the class applied now, got %q", got)
	}
	if contains(recorded, "ChangeDeferred") {
		t.Error("an immediate change must not report itself as deferred")
	}
}

func TestEnsure_SecurityGroupReattach_NeedsNoDeferralEvent(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].securityGroupIDs = []string{"sg-pre-existing"}

	var recorded []string
	if _, err := ensureRecording(t, client, spec, ledger, &recorded); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if contains(recorded, "ChangeDeferred") {
		t.Error("a security group change applies at once and must not be reported as deferred")
	}
}

var (
	minorUpgradeTarget = types.UpgradeTarget{EngineVersion: aws.String("16.6"), IsMajorVersionUpgrade: aws.Bool(false)}
	majorUpgradeTarget = types.UpgradeTarget{EngineVersion: aws.String("17.2"), IsMajorVersionUpgrade: aws.Bool(true)}
)

func TestEnsure_EngineVersionUpgrade_MinorUpgradeIsDeferredAndNotMajor(t *testing.T) {
	client := newFakeRDS()
	client.upgradeTargets = []types.UpgradeTarget{minorUpgradeTarget, majorUpgradeTarget}
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	spec.EngineVersion = "16.6"
	if ledger, err = ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	in := client.lastModifyDBInstanceInput
	if aws.ToString(in.EngineVersion) != "16.6" || in.AllowMajorVersionUpgrade != nil || *in.ApplyImmediately {
		t.Errorf("unexpected modify input: %+v", in)
	}
	if _, err := ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}
	if client.modifyDBInstanceCalls != 1 {
		t.Errorf("expected the pending upgrade not to be re-sent, got %d modify calls", client.modifyDBInstanceCalls)
	}
}

func TestEnsure_EngineVersionUpgrade_MajorUpgradeSetsTheAllowFlag(t *testing.T) {
	client := newFakeRDS()
	client.upgradeTargets = []types.UpgradeTarget{minorUpgradeTarget, majorUpgradeTarget}
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	spec.EngineVersion = "17"
	spec.AllowMajorVersionUpgrade = true
	if _, err = ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if in := client.lastModifyDBInstanceInput; !aws.ToBool(in.AllowMajorVersionUpgrade) {
		t.Errorf("expected AllowMajorVersionUpgrade for a major upgrade, got %+v", in)
	}
}

func TestEnsure_EngineVersionUpgrade_MajorUpgradeIsRefusedWithoutTheOptIn(t *testing.T) {
	client := newFakeRDS()
	client.upgradeTargets = []types.UpgradeTarget{minorUpgradeTarget, majorUpgradeTarget}
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	spec.EngineVersion = "17"
	_, err = ensureOnce(t, client, spec, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if err == nil || (errors.As(err, &reconcileErr) && reconcileErr.Retryable) {
		t.Fatalf("expected a non-retryable refusal, got %v", err)
	}
	if client.modifyDBInstanceCalls != 0 {
		t.Errorf("a refused major upgrade must send nothing, got %d modify calls", client.modifyDBInstanceCalls)
	}
}

func TestEnsure_EngineVersionUpgrade_InstanceAheadOfSpecIsLeftAlone(t *testing.T) {
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	client.instances[instanceID].engineVersion = "16.8"
	if _, err = ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if client.modifyDBInstanceCalls != 0 || client.describeEngineVersionsCalls != 0 {
		t.Errorf("expected no AWS calls for an instance past spec, got modify=%d describe=%d", client.modifyDBInstanceCalls, client.describeEngineVersionsCalls)
	}
}

func TestEnsure_EngineVersionUpgrade_InvalidTargetIsAPermanentError(t *testing.T) {
	client := newFakeRDS()
	client.upgradeTargets = []types.UpgradeTarget{minorUpgradeTarget}
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	spec.EngineVersion = "18.1"
	_, err = ensureOnce(t, client, spec, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if err == nil || (errors.As(err, &reconcileErr) && reconcileErr.Retryable) {
		t.Errorf("expected a non-retryable error for an unreachable version, got %v", err)
	}
}

func TestEnsure_BackupsAreNeverTurnedOffByDrift(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: true}
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	for name, tc := range map[string]struct {
		backup *depsv1alpha1.RDSBackupSpec
		warns  bool
	}{
		"omitted, which means on": {nil, false},
		"disabled":                {&depsv1alpha1.RDSBackupSpec{Enabled: false}, true},
		"a shorter retention":     {&depsv1alpha1.RDSBackupSpec{Enabled: true, RetentionDays: aws.Int32(3)}, false},
	} {
		t.Run(name, func(t *testing.T) {
			spec.Backup = tc.backup
			var recorded []string
			if _, err := ensureRecording(t, client, spec, ledger, &recorded); err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
			if got := client.instances[instanceID].backupRetentionPeriod; got != defaultBackupRetentionDays {
				t.Errorf("retention = %d, want it left at %d", got, defaultBackupRetentionDays)
			}
			if client.modifyDBInstanceCalls != 0 {
				t.Errorf("expected no modify call, got %d", client.modifyDBInstanceCalls)
			}
			if got := contains(recorded, "BackupsLeftEnabled"); got != tc.warns {
				t.Errorf("BackupsLeftEnabled warning = %v, want %v; events %v", got, tc.warns, recorded)
			}
		})
	}
}

// Backups are on for an instance whose spec says nothing about them.
func TestEnsure_ANewInstanceHasBackupsUnlessTheSpecTurnsThemOff(t *testing.T) {
	for name, tc := range map[string]struct {
		backup *depsv1alpha1.RDSBackupSpec
		want   int32
	}{
		"omitted":            {nil, defaultBackupRetentionDays},
		"a longer retention": {&depsv1alpha1.RDSBackupSpec{Enabled: true, RetentionDays: aws.Int32(21)}, 21},
		"disabled":           {&depsv1alpha1.RDSBackupSpec{Enabled: false}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			spec := baseInstanceSpec("orders-db")
			spec.Backup = tc.backup
			if _, err := ensureOnce(t, client, spec, nil); err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if got := aws.ToInt32(client.lastCreateDBInstanceInput.BackupRetentionPeriod); got != tc.want {
				t.Errorf("BackupRetentionPeriod = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestEnsure_BackupRetentionIsOnlyRaised(t *testing.T) {
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Backup = &depsv1alpha1.RDSBackupSpec{Enabled: true}

	t.Run("longer retention set elsewhere is kept", func(t *testing.T) {
		client := newFakeRDS()
		ledger, err := ensureOnce(t, client, spec, nil)
		if err != nil {
			t.Fatalf("first Ensure() error = %v", err)
		}
		client.instances[instanceID].backupRetentionPeriod = 14
		if _, err := ensureOnce(t, client, spec, ledger); err != nil {
			t.Fatalf("second Ensure() error = %v", err)
		}
		if client.modifyDBInstanceCalls != 0 {
			t.Errorf("expected 14 days to satisfy a 7-day spec, got %d modify calls", client.modifyDBInstanceCalls)
		}
	})

	t.Run("shorter retention is raised", func(t *testing.T) {
		client := newFakeRDS()
		ledger, err := ensureOnce(t, client, spec, nil)
		if err != nil {
			t.Fatalf("first Ensure() error = %v", err)
		}
		client.instances[instanceID].backupRetentionPeriod = 3
		if _, err := ensureOnce(t, client, spec, ledger); err != nil {
			t.Fatalf("second Ensure() error = %v", err)
		}
		if got := aws.ToInt32(client.lastModifyDBInstanceInput.BackupRetentionPeriod); got != defaultBackupRetentionDays {
			t.Errorf("requested retention = %d, want %d", got, defaultBackupRetentionDays)
		}
	})
}

func TestEnsure_StorageGrowthAlone_AppliesAtOnce(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	spec.AllocatedStorage = 40
	var recorded []string
	if _, err := ensureRecording(t, client, spec, ledger, &recorded); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if !aws.ToBool(client.lastModifyDBInstanceInput.ApplyImmediately) || client.instances[instanceID].allocatedStorage != 40 {
		t.Errorf("expected storage growth applied at once, got input %+v", client.lastModifyDBInstanceInput)
	}
	if contains(recorded, "ChangeDeferred") {
		t.Error("an immediate growth must not report itself as deferred")
	}
}

func TestEnsure_StorageGrowthWaitsBehindAPendingChange(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	spec.InstanceClass = "db.t4g.small"
	if ledger, err = ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	spec.AllocatedStorage = 40
	if _, err := ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	if aws.ToBool(client.lastModifyDBInstanceInput.ApplyImmediately) {
		t.Error("an immediate growth would apply the pending class change too")
	}
	if got := client.instances[instanceID].instanceClass; got != "db.t4g.micro" {
		t.Errorf("expected the pending class change untouched, got %q", got)
	}
}

func TestEnsure_StorageGrowthOnProvisionedIOPSVolumeCarriesIops(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].storageType = "io1"
	client.instances[instanceID].iops = aws.Int32(3000)

	spec.AllocatedStorage = 40
	if _, err := ensureOnce(t, client, spec, ledger); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if got := aws.ToInt32(client.lastModifyDBInstanceInput.Iops); got != 3000 {
		t.Errorf("Iops = %d, want the current 3000 carried through", got)
	}
}

func TestEnsure_RecordsObservedStatusOnTheLedger(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)

	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	if entry.ObservedStatus != "creating" || entry.ObservedStatusSince == nil {
		t.Fatalf("expected the fresh instance to be recorded as creating, got %+v", entry)
	}

	// Backdate so "moved" and "unchanged" are distinguishable.
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	entry.ObservedStatusSince = &old
	status.UpsertManagedResource(&ledger, entry)

	ledger, err = ensureOnce(t, client, spec, ledger)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	entry, _ = status.FindManagedResource(ledger, resourceType, "orders-db")
	if entry.ObservedStatus != "available" || entry.ObservedStatusSince == nil || !entry.ObservedStatusSince.After(old.Time) {
		t.Fatalf("expected available with a refreshed since-time, got %+v", entry)
	}

	entry.ObservedStatusSince = &old
	status.UpsertManagedResource(&ledger, entry)
	ledger, err = ensureOnce(t, client, spec, ledger)
	if err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}
	entry, _ = status.FindManagedResource(ledger, resourceType, "orders-db")
	if !entry.ObservedStatusSince.Equal(&old) {
		t.Errorf("expected an unchanged status not to move the since-time, got %v", entry.ObservedStatusSince)
	}

	client.instances[instanceID].status = "modifying"
	ledger, err = ensureOnce(t, client, spec, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != "InstanceModifying" {
		t.Fatalf("expected a retryable error with reason InstanceModifying, got %v", err)
	}
	entry, _ = status.FindManagedResource(ledger, resourceType, "orders-db")
	if entry.ObservedStatus != "modifying" || !entry.ObservedStatusSince.After(old.Time) {
		t.Errorf("expected the status to be recorded even on the early-return path, got %+v", entry)
	}
}

func TestEnsure_FailedStatus_HasInstanceFailedReasonAndIsRecorded(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "failed"

	ledger, err = ensureOnce(t, client, spec, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != "InstanceFailed" || reconcileErr.Retryable {
		t.Fatalf("expected a non-retryable InstanceFailed error, got %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db"); entry.ObservedStatus != "failed" {
		t.Errorf("expected failed to be recorded, got %q", entry.ObservedStatus)
	}
}

func TestInstanceStatusReason(t *testing.T) {
	cases := map[string]string{
		"creating":                        "InstanceCreating",
		"configuring-enhanced-monitoring": "InstanceConfiguringEnhancedMonitoring",
		"incompatible-parameters":         "InstanceIncompatibleParameters",
		"some_status.aws-adds":            "InstanceSomeStatusAwsAdds",
		"":                                "Instance",
	}
	for in, want := range cases {
		if got := reasons.InstanceStatus(in); got != want {
			t.Errorf("reasons.InstanceStatus(%q) = %q, want %q", in, got, want)
		}
	}
}

// existingInstanceMatching is an untagged, pre-existing instance whose
// settings equal spec's - the only kind adoption accepts.
func existingInstanceMatching(instanceID string, spec depsv1alpha1.RDSInstanceSpec) *fakeInstance {
	instance := &fakeInstance{
		arn:               "arn:aws:rds:us-east-1:123456789012:db:" + instanceID,
		status:            "available",
		engine:            spec.Engine,
		engineVersion:     spec.EngineVersion,
		instanceClass:     spec.InstanceClass,
		allocatedStorage:  spec.AllocatedStorage,
		dbSubnetGroupName: spec.DBSubnetGroupName,
	}
	if spec.Encryption == nil {
		instance.kmsKeyARN = awsManagedRDSKey
	}
	return instance
}

func TestEnsure_AdoptionRefusesMismatchedInstance(t *testing.T) {
	cases := map[string]struct {
		mutate  func(*fakeInstance)
		wantMsg string
	}{
		"engine":                               {func(i *fakeInstance) { i.engine = "mysql" }, "engine is mysql (spec: postgres)"},
		"subnet group":                         {func(i *fakeInstance) { i.dbSubnetGroupName = "other-vpc" }, "dbSubnetGroupName is other-vpc"},
		"unencrypted but encryption requested": {func(i *fakeInstance) {}, "storage is not encrypted"},
		"encrypted with a key nobody named":    {func(i *fakeInstance) { i.kmsKeyARN = customerKey }, "which this CR doesn't manage"},
		"larger class than spec":               {func(i *fakeInstance) { i.instanceClass = "db.r6g.xlarge" }, "instanceClass is db.r6g.xlarge"},
		"multi-AZ on, spec off":                {func(i *fakeInstance) { i.multiAZ = true }, "multiAZ is true (spec: false)"},
		"smaller storage than spec":            {func(i *fakeInstance) { i.allocatedStorage = 10 }, "would grow it"},
		"older version than spec":              {func(i *fakeInstance) { i.engineVersion = "15.4" }, "would upgrade it"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			ec2Client := newFakeEC2()
			grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
			k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
			instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)

			spec := baseInstanceSpec("orders-db")
			spec.Adopt = true
			if name == "unencrypted but encryption requested" {
				spec.Encryption = &depsv1alpha1.EncryptionSpec{Enabled: true}
			}
			existing := existingInstanceMatching(instanceID, spec)
			tc.mutate(existing)
			client.instances[instanceID] = existing

			ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.AdoptionConflict || reconcileErr.Retryable {
				t.Fatalf("expected a non-retryable AdoptionConflict error, got %v", err)
			}
			if !strings.Contains(err.Error(), tc.wantMsg) {
				t.Errorf("expected the error to mention %q, got %v", tc.wantMsg, err)
			}

			// Nothing may have been touched: no tag, no modify, no security
			// group, no ledger entry.
			if _, owned := existing.tags[cloudctlaws.OwnerTagKey]; owned {
				t.Error("expected the refused instance to stay untagged")
			}
			if client.modifyDBInstanceCalls != 0 {
				t.Errorf("expected no ModifyDBInstance call, got %d", client.modifyDBInstanceCalls)
			}
			if len(ec2Client.groups) != 0 {
				t.Errorf("expected no security group to be created, got %d", len(ec2Client.groups))
			}
			if status.HasManagedResource(ledger, resourceType, "orders-db") {
				t.Error("expected no ledger entry for a refused adoption")
			}
		})
	}
}

func TestEnsure_AdoptionReportsEveryConflictAtOnce(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	existing := existingInstanceMatching(instanceID, spec)
	existing.engine = "mysql"
	existing.instanceClass = "db.r6g.xlarge"
	client.instances[instanceID] = existing

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "engine is mysql") || !strings.Contains(err.Error(), "instanceClass is db.r6g.xlarge") {
		t.Fatalf("expected both conflicts in one error, got %v", err)
	}
}

func TestEnsure_AdoptionAcceptsInstanceAheadOfSpec(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	existing := existingInstanceMatching(instanceID, spec)
	existing.allocatedStorage = 500
	existing.engineVersion = "16.9"
	client.instances[instanceID] = existing

	if _, err := Ensure(context.Background(), client, kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil); err != nil {
		t.Fatalf("expected an instance with more storage and a newer version than the spec minimums to be adopted, got %v", err)
	}
}

func TestEnsure_AdoptionRefusesDifferentKMSKeyThanKeyRef(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	spec.Encryption = &depsv1alpha1.EncryptionSpec{KMSKeyRef: "shared"}
	existing := existingInstanceMatching(instanceID, spec)
	existing.kmsKeyARN = "arn:aws:kms:us-east-1:123456789012:key/someone-elses"
	client.instances[instanceID] = existing
	ledger := []depsv1alpha1.ManagedResource{{
		Type: "kms", Name: "shared", ARN: "arn:aws:kms:us-east-1:123456789012:key/ours",
		State: depsv1alpha1.ManagedResourceStateVerified, DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
	}}

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "kms key is") {
		t.Fatalf("expected a kms key conflict, got %v", err)
	}
}

func TestEnsure_AdoptionConflictDoesNotMaskOwnershipRefusals(t *testing.T) {
	client := newFakeRDS()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	existing := existingInstanceMatching(instanceID, spec)
	existing.engine = "mysql"
	existing.tags = cloudctlaws.OwnerTags("other-ns", "other-cr", "uid-9")
	client.instances[instanceID] = existing

	_, err := Ensure(context.Background(), client, kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012", &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "already owned by a different AppDependencies CR") {
		t.Fatalf("expected the ownership refusal to win over the settings conflict, got %v", err)
	}
}

func TestEnsure_RecordsTheInstanceSecurityGroupInTheLedger(t *testing.T) {
	ledger, err := ensureOnce(t, newFakeRDS(), baseInstanceSpec("orders-db"), nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	entry, found := status.FindManagedResource(ledger, podNetworkIdentityResourceType, instanceSecurityGroupLedgerName("orders-db"))
	if !found || !strings.Contains(entry.ARN, ":security-group/sg-") {
		t.Errorf("expected the instance's security group in the ledger, got %+v", ledger)
	}
}

func TestEnsure_CreatesInstancePrivate(t *testing.T) {
	client := newFakeRDS()
	if _, err := ensureOnce(t, client, baseInstanceSpec("orders-db"), nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	got := client.lastCreateDBInstanceInput.PubliclyAccessible
	if got == nil || *got {
		t.Errorf("expected PubliclyAccessible to be explicitly false, got %v", got)
	}
}

func TestEnsure_PubliclyAccessibleInstance_WarnsButIsNotChanged(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].publiclyAccessible = true

	var recorded []string
	if _, err = ensureRecording(t, client, spec, ledger, &recorded); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if !contains(recorded, "InstancePubliclyAccessible") {
		t.Errorf("expected an InstancePubliclyAccessible warning, got %v", recorded)
	}
	if client.modifyDBInstanceCalls != 0 {
		t.Errorf("expected the setting to be left alone, got %d modify calls", client.modifyDBInstanceCalls)
	}
}

func TestEnsure_AdoptionRefusesPubliclyAccessibleInstance(t *testing.T) {
	client := newFakeRDS()
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	spec := baseInstanceSpec("orders-db")
	spec.Adopt = true
	existing := existingInstanceMatching(instanceID, spec)
	existing.publiclyAccessible = true
	client.instances[instanceID] = existing

	_, err := ensureOnce(t, client, spec, nil)
	if err == nil || !strings.Contains(err.Error(), "publicly accessible") {
		t.Fatalf("expected adoption to be refused for a public instance, got %v", err)
	}
}

func TestEnsure_InstanceDeletedOutOfBand_IsALoudErrorNotARecreate(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	// Past the just-created grace period, as any real deletion would be.
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	entry.State = depsv1alpha1.ManagedResourceStateVerified
	entry.CreatedAt = metav1.NewTime(time.Now().Add(-time.Hour))
	status.UpsertManagedResource(&ledger, entry)
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	delete(client.instances, instanceID)
	client.lastCreateDBInstanceInput = nil

	var recorded []string
	_, err = ensureRecording(t, client, spec, ledger, &recorded)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.InstanceMissing || reconcileErr.Retryable {
		t.Fatalf("expected a non-retryable InstanceMissing error, got %v", err)
	}
	if !strings.Contains(err.Error(), "adopt: true") || !strings.Contains(err.Error(), "remove it from spec") {
		t.Errorf("expected the error to say how to recover, got %v", err)
	}
	if client.lastCreateDBInstanceInput != nil {
		t.Error("expected no replacement instance to be created")
	}
	if !contains(recorded, "InstanceMissing") {
		t.Errorf("expected an InstanceMissing warning, got %v", recorded)
	}
}

func TestEnsure_JustCreatedInstanceNotYetVisible_IsRetryable(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	delete(client.instances, instanceID)

	_, err = ensureOnce(t, client, spec, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable || reconcileErr.Reason == reasons.InstanceMissing {
		t.Fatalf("expected a retryable not-visible-yet error right after creation, got %v", err)
	}
}

func TestEnsure_RestoredInstanceCanBeAdoptedAfterItWasMissing(t *testing.T) {
	client := newFakeRDS()
	spec := baseInstanceSpec("orders-db")
	ledger, err := ensureOnce(t, client, spec, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")
	entry.State = depsv1alpha1.ManagedResourceStateVerified
	entry.CreatedAt = metav1.NewTime(time.Now().Add(-time.Hour))
	status.UpsertManagedResource(&ledger, entry)
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	delete(client.instances, instanceID)

	// A human restores it under the same identifier; it comes back untagged.
	spec.Adopt = true
	client.instances[instanceID] = existingInstanceMatching(instanceID, spec)
	ledger, err = ensureOnce(t, client, spec, ledger)
	if err != nil {
		t.Fatalf("expected the restored instance to be adopted, got %v", err)
	}
	if !cloudctlaws.IsOwnedBy(client.instances[instanceID].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the restored instance to be tagged as owned after adoption")
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db"); entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected a Verified entry, got %+v", entry)
	}
}

func protectionSpec(protect *bool) depsv1alpha1.RDSInstanceSpec {
	spec := baseInstanceSpec("orders-db")
	spec.DeletionProtection = protect
	return spec
}

func TestEnsure_NewInstanceHasDeletionProtectionUnlessTheSpecSaysOtherwise(t *testing.T) {
	for name, tc := range map[string]struct {
		field *bool
		want  bool
	}{"unset": {nil, true}, "true": {aws.Bool(true), true}, "false": {aws.Bool(false), false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			if _, err := ensureOnce(t, client, protectionSpec(tc.field), nil); err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if got := aws.ToBool(client.lastCreateDBInstanceInput.DeletionProtection); got != tc.want {
				t.Errorf("DeletionProtection = %v, want %v", got, tc.want)
			}
		})
	}
}

// The operator never deletes a database, so one it created stays protected
// while declared: protection turned off by hand comes back, and only the
// spec can turn it off.
func TestEnsure_KeepsDeletionProtectionInLineWithTheSpecForAnInstanceItCreated(t *testing.T) {
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63)
	for name, tc := range map[string]struct {
		field       *bool
		have, want  bool
		wantWarning bool
	}{
		"turned off by hand": {nil, false, true, true},
		"spec turns it off":  {aws.Bool(false), true, false, false},
		"already as wanted":  {nil, true, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			ledger, err := ensureOnce(t, client, protectionSpec(tc.field), nil)
			if err != nil {
				t.Fatalf("first Ensure() error = %v", err)
			}
			client.instances[instanceID].deletionProtection = tc.have
			var recorded []string
			if _, err := ensureRecording(t, client, protectionSpec(tc.field), ledger, &recorded); err != nil {
				t.Fatalf("second Ensure() error = %v", err)
			}
			if got := client.instances[instanceID].deletionProtection; got != tc.want {
				t.Errorf("deletion protection = %v, want %v", got, tc.want)
			}
			if got := slices.Contains(recorded, "DeletionProtectionEnabled"); got != tc.wantWarning {
				t.Errorf("DeletionProtectionEnabled warning = %v, want %v (events %v)", got, tc.wantWarning, recorded)
			}
		})
	}
}

// Someone else's database keeps its own setting unless the spec says
// otherwise; the operator only reports that it is off.
func TestEnsure_LeavesAnAdoptedInstancesDeletionProtectionAloneUnlessTheSpecSetsIt(t *testing.T) {
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63)
	for name, tc := range map[string]struct {
		field       *bool
		want        bool
		wantWarning bool
	}{"unset": {nil, false, true}, "set to true": {aws.Bool(true), true, false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			spec := protectionSpec(tc.field)
			spec.Adopt = true
			client.instances[instanceID] = existingInstanceMatching(instanceID, spec)
			var recorded []string
			if _, err := ensureRecording(t, client, spec, nil, &recorded); err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if got := client.instances[instanceID].deletionProtection; got != tc.want {
				t.Errorf("deletion protection = %v, want %v", got, tc.want)
			}
			if got := slices.Contains(recorded, "DeletionProtectionOff"); got != tc.wantWarning {
				t.Errorf("DeletionProtectionOff warning = %v, want %v (events %v)", got, tc.wantWarning, recorded)
			}
		})
	}
}

// RDS can never change an instance's encryption, so adoption has to match
// what exists, and an unset encryption now means AWS's RDS key.
func TestEnsure_AdoptionChecksEncryptionAgainstTheNewDefault(t *testing.T) {
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63)
	for name, tc := range map[string]struct {
		encryption *depsv1alpha1.EncryptionSpec
		key        string
		wantMsg    string
	}{
		"unset, instance unencrypted":         {nil, "", "set encryption: {enabled: false}"},
		"unset, AWS's RDS key":                {nil, awsManagedRDSKey, ""},
		"unset, a customer key":               {nil, customerKey, "which this CR doesn't manage"},
		"enabled, instance already encrypted": {&depsv1alpha1.EncryptionSpec{Enabled: true}, awsManagedRDSKey, "asks for a new one"},
		"turned off, instance encrypted":      {&depsv1alpha1.EncryptionSpec{Enabled: false}, awsManagedRDSKey, "spec: encryption.enabled: false"},
		"turned off, instance unencrypted":    {&depsv1alpha1.EncryptionSpec{Enabled: false}, "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			spec := baseInstanceSpec("orders-db")
			spec.Adopt = true
			spec.Encryption = tc.encryption
			instance := existingInstanceMatching(instanceID, spec)
			instance.kmsKeyARN = tc.key
			client.instances[instanceID] = instance

			_, err := ensureOnce(t, client, spec, nil)
			if tc.wantMsg == "" {
				if err != nil {
					t.Fatalf("expected the instance adopted, got %v", err)
				}
				return
			}
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.AdoptionConflict || !strings.Contains(err.Error(), tc.wantMsg) {
				t.Fatalf("expected an AdoptionConflict mentioning %q, got %v", tc.wantMsg, err)
			}
		})
	}
}

func TestEnsure_TakesOverAnInstanceFromTheUIDItWasTold(t *testing.T) {
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63)
	for name, tc := range map[string]struct {
		from        string
		transferred bool
	}{"the previous UID": {"old-uid", true}, "a different UID": {"another-uid", false}, "no UID": {"", false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			spec := baseInstanceSpec("orders-db")
			instance := existingInstanceMatching(instanceID, spec)
			instance.tags = map[string]string{
				cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
				cloudctlaws.OwnerUIDTagKey: "old-uid",
				"team":                     "payments",
			}
			client.instances[instanceID] = instance
			var events []string
			record := func(_, reason, _ string) { events = append(events, reason) }

			grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
			k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
			ctx := cloudctlaws.WithAdoptFromUID(context.Background(), tc.from)
			_, err := Ensure(ctx, client, kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "new-uid", "us-east-1", "123456789012",
				&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, nil, nil, record)

			tags := client.instances[instanceID].tags
			if !tc.transferred {
				if err == nil || tags[cloudctlaws.OwnerUIDTagKey] != "old-uid" {
					t.Fatalf("expected a refusal that leaves the tags alone, got err=%v tags=%v", err, tags)
				}
				return
			}
			if err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if tags[cloudctlaws.OwnerUIDTagKey] != "new-uid" || tags["team"] != "payments" {
				t.Errorf("expected the new UID with other tags kept, got %v", tags)
			}
			if !slices.Contains(events, cloudctlaws.EventOwnershipTransferred) || slices.Contains(events, "InstanceAdopted") {
				t.Errorf("expected OwnershipTransferred and no adoption event, got %v", events)
			}
		})
	}
}

// The CRD forbids editing an instance's engine or subnet group, but removing
// the entry and adding it back with other values passes that rule. The
// instance was retained, so it is adopted again, and must be compared with
// the spec like any other untagged one.
func TestEnsure_ARelinquishedInstanceIsComparedWithTheSpecWhenDeclaredAgain(t *testing.T) {
	client := newFakeRDS()
	ec2Client := newFakeEC2()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ensure := func(spec depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
		return Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012",
			&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, nil)
	}

	spec := baseInstanceSpec("orders-db")
	spec.DeletionPolicy = depsv1alpha1.DeletionPolicyRetain
	ledger, err := ensure(spec, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	// Available, as a real instance is after a while.
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "available"
	ledger, _, err = Cleanup(context.Background(), client, ec2Client, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db"); entry.State != depsv1alpha1.ManagedResourceStateRelinquished {
		t.Fatalf("test setup: entry state = %s, want Relinquished", entry.State)
	}
	modifies := client.modifyDBInstanceCalls

	other := spec
	other.Adopt = true
	other.Engine = "mysql"
	_, err = ensure(other, ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.AdoptionConflict {
		t.Fatalf("expected an AdoptionConflict for another engine, got %v", err)
	}
	if client.modifyDBInstanceCalls != modifies {
		t.Error("a refused re-adoption must not modify the instance")
	}

	same := spec
	same.Adopt = true
	if _, err := ensure(same, ledger); err != nil {
		t.Fatalf("declaring it again with the same settings should be accepted: %v", err)
	}
}

// A Delete-policy instance removed from spec is never deleted by the
// operator, so it stays tracked, pending. Adding the entry back with another
// engine passes the CRD's rule, and must be refused rather than reconciled.
func TestEnsure_ATrackedInstanceRefusesAnotherEngineOrSubnetGroup(t *testing.T) {
	client := newFakeRDS()
	ec2Client := newFakeEC2()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	other := newAuthorizedSubnetGroupGrant("other-tier", "default")
	other.Name = "other-grant"
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant, other).Build()
	ensure := func(spec depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
		return Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012",
			&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, nil)
	}

	spec := baseInstanceSpec("orders-db")
	spec.DeletionPolicy = depsv1alpha1.DeletionPolicyDelete
	ledger, err := ensure(spec, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "available"
	if ledger, _, err = Cleanup(context.Background(), client, ec2Client, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	for name, mutate := range map[string]func(*depsv1alpha1.RDSInstanceSpec){
		"engine":       func(s *depsv1alpha1.RDSInstanceSpec) { s.Engine = "mysql" },
		"subnet group": func(s *depsv1alpha1.RDSInstanceSpec) { s.DBSubnetGroupName = "other-tier" },
		"encryption turned off": func(s *depsv1alpha1.RDSInstanceSpec) {
			s.Encryption = &depsv1alpha1.EncryptionSpec{Enabled: false}
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := spec
			mutate(&changed)
			modifies := client.modifyDBInstanceCalls
			_, err := ensure(changed, ledger)
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.ImmutableSettingChanged || reconcileErr.Retryable {
				t.Fatalf("expected a permanent %s error, got %v", reasons.ImmutableSettingChanged, err)
			}
			if client.modifyDBInstanceCalls != modifies {
				t.Error("a refused change must not modify the instance")
			}
		})
	}

	if _, err := ensure(spec, ledger); err != nil {
		t.Fatalf("declaring it again unchanged should be accepted: %v", err)
	}
}

func TestEnsure_ASmallerStorageSpecIsReportedNotIgnoredSilently(t *testing.T) {
	client := newFakeRDS()
	ec2Client := newFakeEC2()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	spec := baseInstanceSpec("orders-db")
	var events []string
	record := func(eventType, reason, _ string) { events = append(events, eventType+"/"+reason) }
	ensure := func(ledger []depsv1alpha1.ManagedResource) []depsv1alpha1.ManagedResource {
		t.Helper()
		ledger, err := Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012",
			&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, record)
		if err != nil {
			t.Fatalf("Ensure() error = %v", err)
		}
		return ledger
	}

	ledger := ensure(nil)
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "available"
	ensure(ledger)
	if slices.Contains(events, "Warning/StorageLargerThanSpec") {
		t.Fatal("no warning expected while the instance matches the spec")
	}

	client.instances[instanceID].allocatedStorage = spec.AllocatedStorage + 50 // grew on its own
	modifies := client.modifyDBInstanceCalls
	ensure(ledger)
	if !slices.Contains(events, "Warning/StorageLargerThanSpec") {
		t.Errorf("expected a StorageLargerThanSpec warning, got %v", events)
	}
	if client.modifyDBInstanceCalls != modifies {
		t.Error("storage must never be shrunk")
	}
}

func TestReleasedTagsFollowAnInstanceThatIsLetGoAndComesBack(t *testing.T) {
	client := newFakeRDS()
	ec2Client := newFakeEC2()
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ensure := func(spec depsv1alpha1.RDSInstanceSpec, ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
		return Ensure(context.Background(), client, kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", "us-east-1", "123456789012",
			&depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, ledger, nil, nil)
	}
	spec := baseInstanceSpec("orders-db")
	spec.DeletionPolicy = depsv1alpha1.DeletionPolicyRetain
	ledger, err := ensure(spec, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	instanceID := cloudctlaws.ResourceName("default", "checkout-service", resourceType, "orders-db", 63)
	client.instances[instanceID].status = "available"
	client.instances[instanceID].tags["team"] = "payments"

	ledger, _, err = Cleanup(context.Background(), client, ec2Client, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	tags := client.instances[instanceID].tags
	if tags[cloudctlaws.ReleasedFromTagKey] != "default/checkout-service" || tags["team"] != "payments" {
		t.Fatalf("letting go should leave the released tags and keep the others, got %v", tags)
	}
	if _, owned := tags[cloudctlaws.OwnerTagKey]; owned {
		t.Error("the ownership tag should be gone")
	}

	spec.Adopt = true
	if _, err := ensure(spec, ledger); err != nil {
		t.Fatalf("adopting it again error = %v", err)
	}
	tags = client.instances[instanceID].tags
	if cloudctlaws.HasReleaseTags(tags) || tags["team"] != "payments" || tags[cloudctlaws.OwnerTagKey] == "" {
		t.Errorf("adopting should remove only the released tags and restore ownership, got %v", tags)
	}
}

func TestCleanup_LeavesNoReleasedTagsWhenTurnedOff(t *testing.T) {
	client := newFakeRDS()
	ledger := setupInstance(t, client, "default", "checkout-service", "orders-db", depsv1alpha1.DeletionPolicyRetain)
	entry, _ := status.FindManagedResource(ledger, resourceType, "orders-db")

	ctx := cloudctlaws.WithReleaseTags(context.Background(), false)
	if _, _, err := Cleanup(ctx, client, nil, "default", "checkout-service", "uid-1", &depsv1alpha1.RDSSpec{}, ledger, false, nil); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if cloudctlaws.HasReleaseTags(client.findByARN(entry.ARN).tags) {
		t.Errorf("no released tags expected when turned off, got %v", client.findByARN(entry.ARN).tags)
	}
}

func TestEnsure_NewInstanceCopiesItsTagsToSnapshotsAndAutoscalesOnlyWhenAsked(t *testing.T) {
	for name, tc := range map[string]struct {
		ceiling *int32
	}{"no ceiling": {nil}, "ceiling": {aws.Int32(100)}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			spec := baseInstanceSpec("orders-db")
			spec.MaxAllocatedStorage = tc.ceiling
			if _, err := ensureOnce(t, client, spec, nil); err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			in := client.lastCreateDBInstanceInput
			if !aws.ToBool(in.CopyTagsToSnapshot) {
				t.Error("CopyTagsToSnapshot = false, want true")
			}
			if aws.ToInt32(in.MaxAllocatedStorage) != aws.ToInt32(tc.ceiling) {
				t.Errorf("MaxAllocatedStorage = %v, want %v", in.MaxAllocatedStorage, tc.ceiling)
			}
		})
	}
}

// The API's default storage type is gp2, which on a small volume has a small
// fraction of gp3's baseline performance for about the same price.
func TestEnsure_NewInstanceUsesGp3Storage(t *testing.T) {
	client := newFakeRDS()
	if _, err := ensureOnce(t, client, baseInstanceSpec("orders-db"), nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if got := aws.ToString(client.lastCreateDBInstanceInput.StorageType); got != "gp3" {
		t.Errorf("StorageType = %q, want gp3", got)
	}
}

func TestEnsure_TurnsTagCopyingBackOnForAnInstanceItCreatedButNotForAnAdoptedOne(t *testing.T) {
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63)
	t.Run("created", func(t *testing.T) {
		client := newFakeRDS()
		spec := baseInstanceSpec("orders-db")
		ledger, err := ensureOnce(t, client, spec, nil)
		if err != nil {
			t.Fatalf("first Ensure() error = %v", err)
		}
		client.instances[instanceID].copyTagsToSnapshot = false
		if _, err := ensureOnce(t, client, spec, ledger); err != nil {
			t.Fatalf("second Ensure() error = %v", err)
		}
		if !client.instances[instanceID].copyTagsToSnapshot {
			t.Error("expected tag copying to be turned back on")
		}
	})
	t.Run("adopted", func(t *testing.T) {
		client := newFakeRDS()
		spec := baseInstanceSpec("orders-db")
		spec.Adopt = true
		client.instances[instanceID] = existingInstanceMatching(instanceID, spec)
		if _, err := ensureOnce(t, client, spec, nil); err != nil {
			t.Fatalf("Ensure() error = %v", err)
		}
		if client.instances[instanceID].copyTagsToSnapshot {
			t.Error("an adopted instance's own setting must be left alone")
		}
	})
}

func TestEnsure_AppliesTheAutoscalingCeilingOnlyWhenTheSpecNamesOne(t *testing.T) {
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63)
	for name, tc := range map[string]struct {
		specCeiling, have *int32
		want              *int32
		wantModify        bool
	}{
		"added to a running instance": {aws.Int32(100), nil, aws.Int32(100), true},
		"raised":                      {aws.Int32(200), aws.Int32(100), aws.Int32(200), true},
		"already as declared":         {aws.Int32(100), aws.Int32(100), aws.Int32(100), false},
		"removed from the spec":       {nil, aws.Int32(100), aws.Int32(100), false},
	} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			spec := baseInstanceSpec("orders-db")
			ledger, err := ensureOnce(t, client, spec, nil)
			if err != nil {
				t.Fatalf("first Ensure() error = %v", err)
			}
			client.instances[instanceID].maxAllocatedStorage = tc.have
			spec.MaxAllocatedStorage = tc.specCeiling
			modifies := client.modifyDBInstanceCalls
			if _, err := ensureOnce(t, client, spec, ledger); err != nil {
				t.Fatalf("second Ensure() error = %v", err)
			}
			if got := aws.ToInt32(client.instances[instanceID].maxAllocatedStorage); got != aws.ToInt32(tc.want) {
				t.Errorf("ceiling = %d, want %d", got, aws.ToInt32(tc.want))
			}
			if got := client.modifyDBInstanceCalls != modifies; got != tc.wantModify {
				t.Errorf("modify sent = %v, want %v", got, tc.wantModify)
			}
		})
	}
}

// RDS growing an instance within its ceiling is what autoscaling is for, so
// it is not a spec out of date.
func TestEnsure_DoesNotReportStorageAutoscalingMadeLargerThanTheSpec(t *testing.T) {
	instanceID := cloudctlaws.ResourceNameFor(cloudctlaws.NameStyleRDS, "default", "checkout-service", resourceType, "orders-db", 63)
	for name, tc := range map[string]struct {
		actual      int32
		wantWarning bool
	}{"within the ceiling": {70, false}, "past the ceiling": {120, true}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeRDS()
			spec := baseInstanceSpec("orders-db")
			spec.MaxAllocatedStorage = aws.Int32(100)
			ledger, err := ensureOnce(t, client, spec, nil)
			if err != nil {
				t.Fatalf("first Ensure() error = %v", err)
			}
			client.instances[instanceID].allocatedStorage = tc.actual
			var recorded []string
			if _, err := ensureRecording(t, client, spec, ledger, &recorded); err != nil {
				t.Fatalf("second Ensure() error = %v", err)
			}
			if got := slices.Contains(recorded, "StorageLargerThanSpec"); got != tc.wantWarning {
				t.Errorf("StorageLargerThanSpec = %v, want %v (events %v)", got, tc.wantWarning, recorded)
			}
		})
	}
}

func TestCheckLedgerEntry_PassesWhatEnsureRecordsAndRefusesAnotherInstance(t *testing.T) {
	id := cloudctlaws.NewIdentity("us-east-1", "123456789012")
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}
	ledger, err := Ensure(context.Background(), newFakeRDS(), kmsWithRDSKey(), newFakeEC2(), k8sClient, "default", "checkout-service", "uid-1", id.Region, id.AccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	checks := map[string]func(cloudctlaws.Identity, string, string, depsv1alpha1.ManagedResource) error{
		resourceType:              CheckLedgerEntry,
		SecurityGroupResourceType: CheckSecurityGroupEntry,
	}
	seen := map[string]bool{}
	for _, e := range ledger {
		check, ok := checks[e.Type]
		if !ok || e.ARN == "" {
			continue
		}
		seen[e.Type] = true
		if err := check(id, "default", "checkout-service", e); err != nil {
			t.Errorf("the entry Ensure recorded fails the check: %v", err)
		}
	}
	for typ := range checks {
		if !seen[typ] {
			t.Errorf("Ensure recorded no %s entry; the test no longer covers it", typ)
		}
	}

	forged := depsv1alpha1.ManagedResource{Type: resourceType, Name: "orders-db", ARN: id.RegionalARN("rds", "db:"+instanceIdentifier("payments", "billing", "orders-db"))}
	if CheckLedgerEntry(id, "default", "checkout-service", forged) == nil {
		t.Errorf("another CR's instance %s passed the check", forged.ARN)
	}
}

func TestSecurityGroupOwnedBy(t *testing.T) {
	id := cloudctlaws.NewIdentity("us-east-1", "123456789012")
	grant := newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(grant).Build()
	ec2Client := newFakeEC2()
	spec := &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{baseInstanceSpec("orders-db")}}
	ledger, err := Ensure(context.Background(), newFakeRDS(), kmsWithRDSKey(), ec2Client, k8sClient, "default", "checkout-service", "uid-1", id.Region, id.AccountID, spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	var groupARN string
	for _, e := range ledger {
		if e.Type == SecurityGroupResourceType {
			groupARN = e.ARN
		}
	}
	if groupARN == "" {
		t.Fatal("Ensure recorded no security group")
	}

	for name, tc := range map[string]struct {
		arn, crName, uid string
		owned, found     bool
	}{
		"its own group":           {groupARN, "checkout-service", "uid-1", true, true},
		"another CR's view of it": {groupARN, "billing", "uid-2", false, true},
		"a group that is gone":    {id.RegionalARN("ec2", "security-group/sg-00000000000000000"), "checkout-service", "uid-1", false, false},
	} {
		t.Run(name, func(t *testing.T) {
			owned, found, err := SecurityGroupOwnedBy(context.Background(), ec2Client, tc.arn, "default", tc.crName, tc.uid)
			if err != nil || owned != tc.owned || found != tc.found {
				t.Errorf("SecurityGroupOwnedBy() = %v, %v, %v; want %v, %v, nil", owned, found, err, tc.owned, tc.found)
			}
		})
	}
}

// A consumer's ledger can name any security group; only one the verifier
// accepts is given ingress.
func TestConsumerPodSecurityGroupARN_AGroupTheOperatorDidNotWriteGetsNoIngress(t *testing.T) {
	instance := depsv1alpha1.ConsumeRef{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}
	nodeGroup := "arn:aws:ec2:us-east-1:123456789012:security-group/sg-0node0group0000000"
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "team-b", Name: "reporting",
		Spec: depsv1alpha1.AppDependenciesSpec{RDS: &depsv1alpha1.RDSSpec{Consumes: []depsv1alpha1.ConsumeRef{instance}}},
	}
	consumer.Status.ManagedResources = []depsv1alpha1.ManagedResource{
		{Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName, ARN: nodeGroup},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(consumer).Build()

	refuse := func(context.Context, *depsv1alpha1.AppDependencies, depsv1alpha1.ManagedResource) error {
		return &cloudctlaws.LedgerMismatchError{Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName, ARN: nodeGroup}
	}
	arn, ok, err := consumerPodSecurityGroupARN(status.WithEntryVerifier(context.Background(), refuse), k8sClient, "team-b", "reporting", instance)
	if err != nil || ok || arn != "" {
		t.Fatalf("consumerPodSecurityGroupARN() = %q, %v, %v; want no group", arn, ok, err)
	}

	unreadable := errors.New("tags could not be read")
	failing := func(context.Context, *depsv1alpha1.AppDependencies, depsv1alpha1.ManagedResource) error {
		return unreadable
	}
	if _, _, err := consumerPodSecurityGroupARN(status.WithEntryVerifier(context.Background(), failing), k8sClient, "team-b", "reporting", instance); !errors.Is(err, unreadable) {
		t.Fatalf("consumerPodSecurityGroupARN() error = %v, want the check's own error", err)
	}
}

// An instance tagged before clusters were recorded is claimed at its next
// ownership check; one another cluster took over is not this cluster's.
func TestEnsureInstanceOwnership_ClaimsItsOwnAndRefusesAnotherClusters(t *testing.T) {
	cloudctlaws.SetCluster("green", "uid-green")
	t.Cleanup(func() { cloudctlaws.SetCluster("", "") })
	rdsClient := newFakeRDS()
	arn := "arn:aws:rds:us-east-1:123456789012:db:orders"
	instance := &fakeInstance{arn: arn, tags: map[string]string{
		cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1",
	}}
	rdsClient.instances["orders"] = instance

	if err := ensureInstanceOwnership(context.Background(), rdsClient, "default", "checkout-service", "uid-1", "orders", arn, false, nil); err != nil {
		t.Fatalf("ensureInstanceOwnership() error = %v", err)
	}
	if instance.tags[cloudctlaws.ClusterTagKey] != "green" {
		t.Fatalf("cluster tag = %q, want the instance claimed for green", instance.tags[cloudctlaws.ClusterTagKey])
	}

	instance.tags[cloudctlaws.ClusterTagKey] = "blue"
	err := ensureInstanceOwnership(context.Background(), rdsClient, "default", "checkout-service", "uid-1", "orders", arn, true, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.OwnedByAnotherCluster {
		t.Errorf("ensureInstanceOwnership() = %v, want %s even with adopt", err, reasons.OwnedByAnotherCluster)
	}
}
