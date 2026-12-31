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
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/serviceaccount"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// newProducerWithInstance builds a producer CR declaring one rds
// resource at the given name/subnet group - the fixture
// firstConsumedSubnetGroupName reads from.
func newProducerWithInstance(namespace, crName, resourceName, dbSubnetGroupName string) *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace: namespace, Name: crName,
		Spec: depsv1alpha1.AppDependenciesSpec{
			RDS: &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{
				{Name: resourceName, DBSubnetGroupName: dbSubnetGroupName},
			}},
		},
	}
}

func getSecurityGroupPolicy(t *testing.T, k8sClient client.Client, namespace, name string) *unstructured.Unstructured {
	t.Helper()
	policy := &unstructured.Unstructured{}
	policy.SetAPIVersion("vpcresources.k8s.aws/v1beta1")
	policy.SetKind("SecurityGroupPolicy")
	if err := k8sClient.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, policy); err != nil {
		t.Fatalf("getting SecurityGroupPolicy %s/%s: %v", namespace, name, err)
	}
	return policy
}

func TestEnsurePodNetworkIdentity_HappyPath(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	sa := consentingServiceAccount()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer, sa).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}

	entry, entryFound := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if !entryFound {
		t.Fatal("expected a published pod-network-identity ledger entry")
	}
	groupID := SecurityGroupIDFromARN(entry.ARN)
	group, ok := ec2Client.groups[groupID]
	if !ok {
		t.Fatal("expected a dedicated security group to have been created")
	}
	if group.vpcID != "vpc-prod-private-data-tier" {
		t.Errorf("security group VPC = %q, want the one resolved from the producer's subnet group", group.vpcID)
	}
	if !cloudctlaws.IsOwnedBy(group.tags, "fulfillment", "fulfillment-service", "uid-1") {
		t.Error("expected the pod security group to be tagged as owned by this CR")
	}

	var gotSA corev1.ServiceAccount
	if err := k8sClient.Get(context.Background(), client.ObjectKey{Namespace: "fulfillment", Name: "fulfillment-service"}, &gotSA); err != nil {
		t.Fatalf("getting ServiceAccount: %v", err)
	}
	if gotSA.Labels[serviceaccount.NetworkIdentityLabelKey] != "fulfillment-service" {
		t.Errorf("ServiceAccount label %s = %q, want %q", serviceaccount.NetworkIdentityLabelKey, gotSA.Labels[serviceaccount.NetworkIdentityLabelKey], "fulfillment-service")
	}

	policyName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg-policy", "network-identity", 255)
	policy := getSecurityGroupPolicy(t, k8sClient, "fulfillment", policyName)
	selector, found, err := unstructured.NestedStringMap(policy.Object, "spec", "serviceAccountSelector", "matchLabels")
	if err != nil || !found {
		t.Fatalf("reading serviceAccountSelector.matchLabels: found=%v err=%v", found, err)
	}
	if selector[serviceaccount.NetworkIdentityLabelKey] != "fulfillment-service" {
		t.Errorf("SecurityGroupPolicy selector = %v, want it keyed on the ServiceAccount's own name", selector)
	}
	groupIDs, found, err := unstructured.NestedStringSlice(policy.Object, "spec", "securityGroups", "groupIds")
	if err != nil || !found {
		t.Fatalf("reading securityGroups.groupIds: found=%v err=%v", found, err)
	}
	if len(groupIDs) != 1 || groupIDs[0] != groupID {
		t.Errorf("SecurityGroupPolicy groupIds = %v, want [%s]", groupIDs, groupID)
	}
}

func TestEnsurePodNetworkIdentity_IsCreatedInANamespaceStartingWithSG(t *testing.T) {
	ec2Client := newFakeEC2()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	sa := &corev1.ServiceAccount{
		Namespace: "sg-team", Name: "fulfillment-service",
		Annotations: map[string]string{serviceaccount.AllowClaimAnnotation: "fulfillment-service"}}
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer, sa).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), newFakeRDS(), ec2Client, k8sClient,
		"sg-team", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}
	if _, found := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName); !found {
		t.Fatal("expected a published pod-network-identity ledger entry")
	}
	if len(ec2Client.groups) != 1 {
		t.Errorf("security groups created = %d, want 1", len(ec2Client.groups))
	}
}

func TestEnsurePodNetworkIdentity_NoResolvedProducer_SkipsSilently(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build() // producer doesn't exist at all
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err != nil {
		t.Fatalf("expected no error for an unresolved forward reference, got %v", err)
	}
	if status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Error("expected no ledger entry to be published yet")
	}
	if len(ec2Client.groups) != 0 {
		t.Error("expected no security group to be created when nothing resolved")
	}
}

func TestEnsurePodNetworkIdentity_EmptyConsumes_SkipsSilently(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()

	_, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, nil, nil)
	if err != nil {
		t.Fatalf("expected no error for an empty consumes list, got %v", err)
	}
	if len(ec2Client.groups) != 0 {
		t.Error("expected no security group when nothing is being consumed")
	}
}

// TestEnsurePodNetworkIdentity_UsesFirstResolvedProducer proves a
// consumes list where the first entry's producer hasn't declared the
// referenced resource yet still resolves correctly using the second,
// rather than failing outright on the first miss.
func TestEnsurePodNetworkIdentity_UsesFirstResolvedProducer(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	// "checkout-service" exists but has no matching rds resource declared.
	unresolvedProducer := &depsv1alpha1.AppDependencies{Namespace: "default", Name: "checkout-service"}
	resolvedProducer := newProducerWithInstance("default", "billing-service", "invoices-db", "prod-private-data-tier")
	sa := consentingServiceAccount()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(unresolvedProducer, resolvedProducer, sa).Build()
	consumes := []depsv1alpha1.ConsumeRef{
		{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"},
		{Namespace: "default", Name: "billing-service", ResourceName: "invoices-db"},
	}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}
	if !status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Fatal("expected a published ledger entry using the second, resolved producer")
	}
}

func TestEnsurePodNetworkIdentity_IsIdempotent(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	sa := consentingServiceAccount()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer, sa).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err != nil {
		t.Fatalf("first EnsurePodNetworkIdentity() error = %v", err)
	}
	firstARNEntry, _ := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	firstARN := firstARNEntry.ARN

	ledger, err = EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, ledger)
	if err != nil {
		t.Fatalf("second EnsurePodNetworkIdentity() error = %v", err)
	}
	secondARNEntry, _ := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	secondARN := secondARNEntry.ARN

	if firstARN != secondARN {
		t.Errorf("expected the same security group across reconciles, got %q then %q", firstARN, secondARN)
	}
	if len(ec2Client.groups) != 1 {
		t.Errorf("expected exactly one security group after two reconciles, got %d", len(ec2Client.groups))
	}
}

func TestEnsurePodNetworkIdentity_PropagatesVPCResolutionFailure(t *testing.T) {
	rdsClient := newFakeRDS()
	rdsClient.describeDBSubnetGroupsErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	ec2Client := newFakeEC2()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	_, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err == nil {
		t.Fatal("expected an error when VPC resolution fails")
	}
}

func TestEnsurePodNetworkIdentity_PropagatesSecurityGroupCreationFailure(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	ec2Client.createSecurityGroupErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	_, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err == nil {
		t.Fatal("expected an error when CreateSecurityGroup fails")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError for a throttling error, got %v", err)
	}
}

func TestEnsurePodNetworkIdentity_DoesNotPublishLedgerEntryOnFailure(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	ec2Client.createSecurityGroupErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	ledger, _ := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Error("expected no ledger entry to be published when a dependent step failed")
	}
}

// TestEnsurePodNetworkIdentity_StaysInExistingVPC_WhenStillJustified proves
// resolution order flipping across reconciles (here, producerB simply
// sorts before producerA in consumes) must not move an already-created
// security group to a different VPC as long as some current consumes
// entry still justifies the VPC it's already in.
func TestEnsurePodNetworkIdentity_StaysInExistingVPC_WhenStillJustified(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	producerA := newProducerWithInstance("default", "billing-service", "invoices-db", "vpc-a-subnets")
	producerB := newProducerWithInstance("default", "checkout-service", "orders-db", "vpc-b-subnets")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producerA, producerB).Build()

	groupName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg", "network-identity", 255)
	existing, err := ec2Client.CreateSecurityGroup(context.Background(), &ec2.CreateSecurityGroupInput{
		GroupName: &groupName, VpcId: aws.String("vpc-vpc-a-subnets"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroup,
			Tags:         mapToEC2Tags(cloudctlaws.OwnerTags("fulfillment", "fulfillment-service", "uid-1")),
		}},
	})
	if err != nil {
		t.Fatalf("setup: creating pre-existing security group: %v", err)
	}
	existingLedger := []depsv1alpha1.ManagedResource{{
		Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName,
		ARN: "arn:aws:ec2:" + testRegion + ":" + testAccountID + ":security-group/" + *existing.GroupId,
	}}

	// Lists producerB (resolving to vpc-b) first - a naive from-scratch,
	// first-match resolution would pick vpc-b here, which is the VPC flip
	// the sticky check in EnsurePodNetworkIdentity must prevent.
	consumes := []depsv1alpha1.ConsumeRef{
		{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"},
		{Namespace: "default", Name: "billing-service", ResourceName: "invoices-db"},
	}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, existingLedger)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}

	if len(ec2Client.groups) != 1 {
		t.Fatalf("expected no new security group to be created, got %d groups", len(ec2Client.groups))
	}
	entry, entryFound := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if !entryFound || SecurityGroupIDFromARN(entry.ARN) != *existing.GroupId {
		t.Errorf("expected the ledger to keep pointing at the existing group %q, got %v", *existing.GroupId, entry)
	}
}

// TestEnsurePodNetworkIdentity_MigratesVPC_WhenNoLongerJustified proves the
// accepted other half of the tradeoff: once nothing in consumes resolves
// to the existing security group's VPC any more (a genuine change, not a
// transient resolution flip), a new group gets created in the newly
// resolved VPC rather than getting stuck forever on a stale one.
func TestEnsurePodNetworkIdentity_MigratesVPC_WhenNoLongerJustified(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	producerB := newProducerWithInstance("default", "checkout-service", "orders-db", "vpc-b-subnets")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producerB).Build()

	groupName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg", "network-identity", 255)
	existing, err := ec2Client.CreateSecurityGroup(context.Background(), &ec2.CreateSecurityGroupInput{
		GroupName: &groupName, VpcId: aws.String("vpc-vpc-a-subnets"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroup,
			Tags:         mapToEC2Tags(cloudctlaws.OwnerTags("fulfillment", "fulfillment-service", "uid-1")),
		}},
	})
	if err != nil {
		t.Fatalf("setup: creating pre-existing security group: %v", err)
	}
	existingLedger := []depsv1alpha1.ManagedResource{{
		Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName,
		ARN: "arn:aws:ec2:" + testRegion + ":" + testAccountID + ":security-group/" + *existing.GroupId,
	}}

	// producerA (the one that used to justify vpc-a) is gone from
	// consumes entirely now - nothing left resolves to vpc-a.
	consumes := []depsv1alpha1.ConsumeRef{
		{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"},
	}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, existingLedger)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}

	entry, entryFound := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if !entryFound {
		t.Fatal("expected a published ledger entry")
	}
	newGroupID := SecurityGroupIDFromARN(entry.ARN)
	if newGroupID == *existing.GroupId {
		t.Error("expected migration to a new security group once the old VPC is no longer justified")
	}
	newGroup, ok := ec2Client.groups[newGroupID]
	if !ok || newGroup.vpcID != "vpc-vpc-b-subnets" {
		t.Errorf("expected the new group to live in the newly resolved VPC, got %+v", newGroup)
	}
	if _, stillThere := ec2Client.groups[*existing.GroupId]; stillThere {
		t.Error("expected the group of the VPC no longer consumed deleted, not left behind")
	}
	if len(ledger) != 1 {
		t.Errorf("ledger = %+v, want only the new group's entry", ledger)
	}
}

// TestEnsurePodNetworkIdentity_SkipsVPCRecheckWithinTrustWindow proves the
// sticky-VPC check itself is gated by the same trust window every other
// ownership re-verification already uses - a Verified, recently-checked
// entry must not call DescribeDBSubnetGroups again on every single pass.
func TestEnsurePodNetworkIdentity_SkipsVPCRecheckWithinTrustWindow(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()

	groupName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg", "network-identity", 255)
	existing, err := ec2Client.CreateSecurityGroup(context.Background(), &ec2.CreateSecurityGroupInput{
		GroupName: &groupName, VpcId: aws.String("vpc-vpc-a-subnets"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroup,
			Tags:         mapToEC2Tags(cloudctlaws.OwnerTags("fulfillment", "fulfillment-service", "uid-1")),
		}},
	})
	if err != nil {
		t.Fatalf("setup: creating pre-existing security group: %v", err)
	}
	recentlyVerified := metav1.Now()
	existingLedger := []depsv1alpha1.ManagedResource{{
		Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName,
		ARN:   "arn:aws:ec2:" + testRegion + ":" + testAccountID + ":security-group/" + *existing.GroupId,
		State: depsv1alpha1.ManagedResourceStateVerified, LastVerifiedAt: &recentlyVerified,
	}}
	consumes := []depsv1alpha1.ConsumeRef{
		{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"},
	}
	// No producer CR exists for this consumes entry at all - if the sticky
	// check tried to re-verify, it couldn't resolve anything and the whole
	// call would bail out early (see NoResolvedProducer_SkipsSilently).
	// Succeeding here is itself proof the re-check never ran.
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, existingLedger)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}
	if rdsClient.describeDBSubnetGroupsCalls != 0 {
		t.Errorf("expected no DescribeDBSubnetGroups call within the trust window, got %d", rdsClient.describeDBSubnetGroupsCalls)
	}
	entry, entryFound := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if !entryFound || SecurityGroupIDFromARN(entry.ARN) != *existing.GroupId {
		t.Errorf("expected the ledger to keep pointing at the existing group %q, got %v", *existing.GroupId, entry)
	}
	if entry.LastVerifiedAt == nil || !entry.LastVerifiedAt.Time.Equal(recentlyVerified.Time) {
		t.Error("expected LastVerifiedAt to be preserved, not refreshed, on a skipped pass")
	}
}

// TestEnsurePodNetworkIdentity_RechecksVPCOnceTrustWindowExpires is the
// other half: once the window has elapsed, the real check must still run.
func TestEnsurePodNetworkIdentity_RechecksVPCOnceTrustWindowExpires(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	producerA := newProducerWithInstance("default", "checkout-service", "orders-db", "vpc-a-subnets")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producerA).Build()

	groupName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg", "network-identity", 255)
	existing, err := ec2Client.CreateSecurityGroup(context.Background(), &ec2.CreateSecurityGroupInput{
		GroupName: &groupName, VpcId: aws.String("vpc-vpc-a-subnets"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroup,
			Tags:         mapToEC2Tags(cloudctlaws.OwnerTags("fulfillment", "fulfillment-service", "uid-1")),
		}},
	})
	if err != nil {
		t.Fatalf("setup: creating pre-existing security group: %v", err)
	}
	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	existingLedger := []depsv1alpha1.ManagedResource{{
		Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName,
		ARN:   "arn:aws:ec2:" + testRegion + ":" + testAccountID + ":security-group/" + *existing.GroupId,
		State: depsv1alpha1.ManagedResourceStateVerified, LastVerifiedAt: &stale,
	}}
	consumes := []depsv1alpha1.ConsumeRef{
		{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"},
	}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, existingLedger)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}
	if rdsClient.describeDBSubnetGroupsCalls != 1 {
		t.Errorf("expected exactly 1 DescribeDBSubnetGroups call once the trust window expired, got %d", rdsClient.describeDBSubnetGroupsCalls)
	}
	entry, entryFound := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if !entryFound || entry.LastVerifiedAt == nil || !entry.LastVerifiedAt.After(stale.Time) {
		t.Error("expected LastVerifiedAt to be refreshed after a real re-verification")
	}
}

// --- CleanupPodNetworkIdentity ---

func securityGroupPolicyExists(ctx context.Context, k8sClient client.Client, namespace, name string) bool {
	policy := &unstructured.Unstructured{}
	policy.SetAPIVersion("vpcresources.k8s.aws/v1beta1")
	policy.SetKind("SecurityGroupPolicy")
	return k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, policy) == nil
}

// setUpPodNetworkIdentity drives EnsurePodNetworkIdentity to a fully
// established state - the fixture every cleanup test tears down from.
func setUpPodNetworkIdentity(t *testing.T, rdsClient rdsAPI, ec2Client cloudctlaws.EC2Client, k8sClient client.Client) []depsv1alpha1.ManagedResource {
	t.Helper()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	if err := k8sClient.Create(context.Background(), producer); err != nil {
		t.Fatalf("setup: creating producer: %v", err)
	}
	sa := consentingServiceAccount()
	if err := k8sClient.Create(context.Background(), sa); err != nil {
		t.Fatalf("setup: creating ServiceAccount: %v", err)
	}
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)
	if err != nil {
		t.Fatalf("setup EnsurePodNetworkIdentity() error = %v", err)
	}
	if !status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Fatal("setup: expected a published pod-network-identity ledger entry")
	}
	return ledger
}

func TestCleanupPodNetworkIdentity_NoEntryIsNoOp(t *testing.T) {
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()

	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", nil)
	if err != nil {
		t.Fatalf("CleanupPodNetworkIdentity() error = %v", err)
	}
	if len(ledger) != 0 {
		t.Errorf("expected an unchanged empty ledger, got %+v", ledger)
	}
	if ec2Client.deleteSecurityGroupCalls != 0 {
		t.Errorf("expected no DeleteSecurityGroup call when nothing is tracked, got %d", ec2Client.deleteSecurityGroupCalls)
	}
}

func TestCleanupPodNetworkIdentity_TearsDownEverything(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := setUpPodNetworkIdentity(t, rdsClient, ec2Client, k8sClient)
	entry, _ := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	groupID := SecurityGroupIDFromARN(entry.ARN)
	policyName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg-policy", "network-identity", 255)

	if _, stillExists := ec2Client.groups[groupID]; !stillExists {
		t.Fatal("setup: expected the security group to exist before cleanup")
	}
	if !securityGroupPolicyExists(context.Background(), k8sClient, "fulfillment", policyName) {
		t.Fatal("setup: expected the SecurityGroupPolicy to exist before cleanup")
	}

	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err != nil {
		t.Fatalf("CleanupPodNetworkIdentity() error = %v", err)
	}

	if _, stillExists := ec2Client.groups[groupID]; stillExists {
		t.Error("expected the security group to be deleted")
	}
	if securityGroupPolicyExists(context.Background(), k8sClient, "fulfillment", policyName) {
		t.Error("expected the SecurityGroupPolicy to be deleted")
	}
	var sa corev1.ServiceAccount
	if err := k8sClient.Get(context.Background(), client.ObjectKey{Namespace: "fulfillment", Name: "fulfillment-service"}, &sa); err != nil {
		t.Fatalf("getting ServiceAccount: %v", err)
	}
	if _, stillLabeled := sa.Labels[serviceaccount.NetworkIdentityLabelKey]; stillLabeled {
		t.Error("expected the network-identity label to be released from the ServiceAccount")
	}
	if status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Error("expected the ledger entry to be removed")
	}
}

func TestCleanupPodNetworkIdentity_SecurityGroupAlreadyGone_TreatedAsSuccess(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := setUpPodNetworkIdentity(t, rdsClient, ec2Client, k8sClient)
	entry, _ := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	groupID := SecurityGroupIDFromARN(entry.ARN)
	delete(ec2Client.groups, groupID) // deleted out-of-band already

	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err != nil {
		t.Fatalf("expected an already-gone security group to be treated as success, got %v", err)
	}
	if status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Error("expected the ledger entry to still be removed")
	}
}

func TestCleanupPodNetworkIdentity_PropagatesDeleteSecurityGroupFailure(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := setUpPodNetworkIdentity(t, rdsClient, ec2Client, k8sClient)

	ec2Client.deleteSecurityGroupErr = &fakeAWSError{code: "ThrottlingException", fault: smithy.FaultClient}
	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err == nil {
		t.Fatal("expected a real (non-NotFound) DeleteSecurityGroup failure to propagate")
	}
	if !status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Error("expected the ledger entry to remain tracked after a failed cleanup, not silently dropped")
	}
}

func TestCleanupPodNetworkIdentity_PropagatesSecurityGroupPolicyDeleteFailure(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	failingClient := interceptor.NewClient(
		fake.NewClientBuilder().WithScheme(newScheme(t)).Build(),
		interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*unstructured.Unstructured); ok {
					return errors.New("injected delete failure")
				}
				return c.Delete(ctx, obj, opts...)
			},
		},
	)
	ledger := setUpPodNetworkIdentity(t, rdsClient, ec2Client, failingClient)

	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, failingClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err == nil {
		t.Fatal("expected the SecurityGroupPolicy delete failure to propagate")
	}
	if !status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Error("expected the ledger entry to remain tracked after a failed cleanup, not silently dropped")
	}
}

func TestCleanupPodNetworkIdentity_IsIdempotent(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := setUpPodNetworkIdentity(t, rdsClient, ec2Client, k8sClient)

	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err != nil {
		t.Fatalf("first CleanupPodNetworkIdentity() error = %v", err)
	}
	callsBefore := ec2Client.deleteSecurityGroupCalls

	ledger, err = CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err != nil {
		t.Fatalf("second CleanupPodNetworkIdentity() error = %v", err)
	}
	if ec2Client.deleteSecurityGroupCalls != callsBefore {
		t.Errorf("expected no further DeleteSecurityGroup calls once already cleaned up, got %d more", ec2Client.deleteSecurityGroupCalls-callsBefore)
	}
	if len(ledger) != 0 {
		t.Errorf("expected the ledger to stay empty, got %+v", ledger)
	}
}

// --- PodNetworkIdentityARN ---

func TestPodNetworkIdentityARN_NotPublished(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{}
	arn, ok := PodNetworkIdentityARN(cr)
	if ok || arn != "" {
		t.Errorf("expected (\"\", false) for a CR with no ledger entries, got (%q, %v)", arn, ok)
	}
}

func TestPodNetworkIdentityARN_Published(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{Status: depsv1alpha1.AppDependenciesStatus{
		ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName, ARN: "arn:aws:ec2:us-east-1:123456789012:security-group/sg-abc"},
		},
	}}
	arn, ok := PodNetworkIdentityARN(cr)
	if !ok || arn != "arn:aws:ec2:us-east-1:123456789012:security-group/sg-abc" {
		t.Errorf("got (%q, %v), want the published ARN and true", arn, ok)
	}
}

func TestPodNetworkIdentityARN_IgnoresOtherLedgerEntries(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{Status: depsv1alpha1.AppDependenciesStatus{
		ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: resourceType, Name: "orders-db", ARN: "arn:aws:rds:us-east-1:123456789012:db:orders-db"},
		},
	}}
	if _, ok := PodNetworkIdentityARN(cr); ok {
		t.Error("expected false when only unrelated ledger entries are present")
	}
}

func TestCleanupPodNetworkIdentity_DoesNotDeleteAGroupItNoLongerOwns(t *testing.T) {
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	groupName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg", "network-identity", 255)
	created, err := ec2Client.CreateSecurityGroup(context.Background(), &ec2.CreateSecurityGroupInput{
		GroupName: &groupName, VpcId: aws.String("vpc-a"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroup,
			Tags:         mapToEC2Tags(cloudctlaws.OwnerTags("someone", "else", "uid-9")),
		}},
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	ledger := []depsv1alpha1.ManagedResource{{
		Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName,
		ARN: "arn:aws:ec2:" + testRegion + ":" + testAccountID + ":security-group/" + *created.GroupId,
	}}

	ledger, err = CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err != nil {
		t.Fatalf("CleanupPodNetworkIdentity() error = %v", err)
	}
	if _, stillThere := ec2Client.groups[*created.GroupId]; !stillThere {
		t.Error("a group that isn't tagged as ours must not be deleted")
	}
	if len(ledger) != 0 {
		t.Errorf("expected the ledger entry dropped even though the group was left alone, got %+v", ledger)
	}
}

func podGroupID(t *testing.T, ledger []depsv1alpha1.ManagedResource) string {
	t.Helper()
	entry, found := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if !found {
		t.Fatal("expected a pod-network-identity ledger entry")
	}
	return SecurityGroupIDFromARN(entry.ARN)
}

// The owner's ingress rule names the consumer's group, and AWS refuses to
// delete a group that a rule still names. The consumer therefore has to stop
// being a valid grantee first (so the owner revokes), keep its entry while it
// waits, and finish once the rule is gone. Deleting the group first, as
// before, left both sides waiting on each other forever.
func TestCleanupPodNetworkIdentity_ReleasesBeforeDeletingAndWaitsForTheOwnersRule(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := setUpPodNetworkIdentity(t, rdsClient, ec2Client, k8sClient)
	groupID := podGroupID(t, ledger)
	ec2Client.groups["sg-owner"] = &fakeSecurityGroup{
		id: "sg-owner", name: "owner", vpcID: "vpc-prod-private-data-tier",
		ingress: []fakeIngressRule{{sourceGroupID: groupID, fromPort: 5432, toPort: 5432}},
	}
	policyName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg-policy", "network-identity", 255)

	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable || reconcileErr.Reason != "WaitingForRuleRelease" {
		t.Fatalf("expected a retryable WaitingForRuleRelease error while the owner's rule remains, got %v", err)
	}
	entry, kept := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if !kept || entry.PendingDeletionSince == nil {
		t.Fatalf("expected the entry kept and marked as releasing, got %+v", entry)
	}
	if _, published := PodNetworkIdentityARN(&depsv1alpha1.AppDependencies{Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: ledger}}); published {
		t.Error("a releasing group must read as unpublished, or the owner never revokes its rule")
	}
	if securityGroupPolicyExists(context.Background(), k8sClient, "fulfillment", policyName) {
		t.Error("expected the SecurityGroupPolicy gone, so new pods stop getting the group")
	}

	ec2Client.groups["sg-owner"].ingress = nil // the owner revoked
	ledger, err = CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err != nil {
		t.Fatalf("second CleanupPodNetworkIdentity() error = %v", err)
	}
	if _, exists := ec2Client.groups[groupID]; exists {
		t.Error("expected the group deleted once nothing references it")
	}
	if status.HasManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName) {
		t.Error("expected the ledger entry removed")
	}
}

func TestEnsurePodNetworkIdentity_ReappearingConsumesCancelsTheRelease(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := setUpPodNetworkIdentity(t, rdsClient, ec2Client, k8sClient)
	groupID := podGroupID(t, ledger)
	ec2Client.groups["sg-owner"] = &fakeSecurityGroup{
		id: "sg-owner", name: "owner", vpcID: "vpc-prod-private-data-tier",
		ingress: []fakeIngressRule{{sourceGroupID: groupID, fromPort: 5432, toPort: 5432}},
	}
	ledger, _ = CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)

	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}
	ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, ledger)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}
	entry, _ := status.FindManagedResource(ledger, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if entry.PendingDeletionSince != nil {
		t.Error("expected consuming again to clear the releasing marker")
	}
	if got := podGroupID(t, ledger); got != groupID {
		t.Errorf("group = %s, want the existing %s reused", got, groupID)
	}
}

func TestPodNetworkIdentityARN_ReleasingIsNotPublished(t *testing.T) {
	releasing := metav1.Now()
	cr := &depsv1alpha1.AppDependencies{Status: depsv1alpha1.AppDependenciesStatus{
		ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName, ARN: "arn:aws:ec2:us-east-1:123456789012:security-group/sg-abc", PendingDeletionSince: &releasing},
		},
	}}
	if arn, ok := PodNetworkIdentityARN(cr); ok {
		t.Errorf("got (%q, true), want unpublished while releasing", arn)
	}
}

func policyGroupIDs(t *testing.T, k8sClient client.Client) []string {
	t.Helper()
	policyName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg-policy", "network-identity", 255)
	policy := getSecurityGroupPolicy(t, k8sClient, "fulfillment", policyName)
	ids, _, err := unstructured.NestedStringSlice(policy.Object, "spec", "securityGroups", "groupIds")
	if err != nil {
		t.Fatalf("reading groupIds: %v", err)
	}
	return ids
}

func ensureWith(t *testing.T, k8sClient client.Client, opts ...PodIdentityOption) []depsv1alpha1.ManagedResource {
	t.Helper()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	sa := consentingServiceAccount()
	_ = k8sClient.Create(context.Background(), producer)
	_ = k8sClient.Create(context.Background(), sa)
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}
	ledger, err := EnsurePodNetworkIdentity(context.Background(), newFakeRDS(), newFakeEC2(), k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil, opts...)
	if err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}
	return ledger
}

// With Security Groups for Pods the groups in the policy replace the pod's
// own, and a group with no ingress rules admits nothing: Service traffic,
// load balancers and kubelet probes included. The pod's normal groups have
// to stay attached next to the database group.
func TestEnsurePodNetworkIdentity_KeepsThePodsBaseSecurityGroups(t *testing.T) {
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := ensureWith(t, k8sClient, WithBaseSecurityGroups([]string{"sg-cluster", "sg-extra"}))

	got := policyGroupIDs(t, k8sClient)
	want := []string{"sg-cluster", "sg-extra", podGroupID(t, ledger)}
	if !slices.Equal(got, want) {
		t.Errorf("SecurityGroupPolicy groupIds = %v, want %v", got, want)
	}
}

func TestEnsurePodNetworkIdentity_WarnsWhenNoBaseSecurityGroupsAreConfigured(t *testing.T) {
	var events []string
	record := func(eventType, reason, _ string) { events = append(events, eventType+"/"+reason) }

	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := ensureWith(t, k8sClient, WithEventRecorder(record))
	if got := policyGroupIDs(t, k8sClient); !slices.Equal(got, []string{podGroupID(t, ledger)}) {
		t.Errorf("groupIds = %v, want only the pod group when nothing is configured", got)
	}
	if !slices.Contains(events, "Warning/PodBaseSecurityGroupsUnset") {
		t.Errorf("expected a PodBaseSecurityGroupsUnset warning, got %v", events)
	}

	events = nil
	ensureWith(t, fake.NewClientBuilder().WithScheme(newScheme(t)).Build(),
		WithEventRecorder(record), WithBaseSecurityGroups([]string{"sg-cluster"}))
	if len(events) != 0 {
		t.Errorf("expected no warning once base groups are configured, got %v", events)
	}
}

func TestEnsurePodNetworkIdentity_ChangingTheBaseGroupsUpdatesThePolicy(t *testing.T) {
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	ledger := ensureWith(t, k8sClient, WithBaseSecurityGroups([]string{"sg-old"}))

	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}
	if _, err := EnsurePodNetworkIdentity(context.Background(), newFakeRDS(), newFakeEC2(), k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, ledger,
		WithBaseSecurityGroups([]string{"sg-new"})); err != nil {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
	}
	if got := policyGroupIDs(t, k8sClient); slices.Contains(got, "sg-old") || !slices.Contains(got, "sg-new") {
		t.Errorf("groupIds = %v, want sg-old replaced by sg-new", got)
	}
}

func TestEnsureSecurityGroupPolicy_AppliesOnlyWhenTheSpecChanges(t *testing.T) {
	k8sClient, applies := countingApplies(t)
	ensure := func(serviceAccountName string, groupIDs ...string) {
		t.Helper()
		if err := ensureSecurityGroupPolicy(context.Background(), k8sClient, "fulfillment", "fulfillment-service", serviceAccountName, groupIDs); err != nil {
			t.Fatalf("ensureSecurityGroupPolicy: %v", err)
		}
	}

	ensure("worker", "sg-base", "sg-db")
	ensure("worker", "sg-base", "sg-db")
	if *applies != 1 {
		t.Fatalf("applies = %d after two passes with nothing changed, want 1", *applies)
	}
	ensure("worker", "sg-base", "sg-db-2")
	if *applies != 2 {
		t.Fatalf("applies = %d after the group changed, want 2", *applies)
	}
	ensure("other-worker", "sg-base", "sg-db-2")
	if *applies != 3 {
		t.Errorf("applies = %d after the ServiceAccount changed, want 3", *applies)
	}
}

func TestEnsurePodNetworkIdentity_AnExistingGroupIsDescribedOnce(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	sa := consentingServiceAccount()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer, sa).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}
	ensure := func(ledger []depsv1alpha1.ManagedResource) []depsv1alpha1.ManagedResource {
		t.Helper()
		ledger, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
			"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, ledger)
		if err != nil {
			t.Fatalf("EnsurePodNetworkIdentity() error = %v", err)
		}
		return ledger
	}

	ledger := ensure(nil)
	before := ec2Client.describeSecurityGroupsCalls
	ensure(ledger)
	if got := ec2Client.describeSecurityGroupsCalls - before; got != 1 {
		t.Errorf("DescribeSecurityGroups calls on a steady-state pass = %d, want 1", got)
	}
	if len(ec2Client.groups) != 1 {
		t.Errorf("groups = %d, want the existing one reused", len(ec2Client.groups))
	}
}

// A producer that cannot be read is not the same as one that does not exist:
// the pass must fail and be retried, not end quietly without a security group.
func TestEnsurePodNetworkIdentity_AFailedProducerReadIsAnErrorNotAMissingProducer(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	sa := consentingServiceAccount()
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer, sa).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, isCR := obj.(*depsv1alpha1.AppDependencies); isCR {
					return errors.New("etcd request timed out")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	_, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, nil)

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("EnsurePodNetworkIdentity() error = %v, want a retryable error naming the failed read", err)
	}
}

func TestAnyConsumedVPCMatches_OnlyAGoneSubnetGroupCountsAsNoMatch(t *testing.T) {
	producer := newProducerWithInstance("default", "checkout-service", "orders-db", "prod-private-data-tier")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producer).Build()
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}

	for name, tc := range map[string]struct {
		describeErr error
		wantMatch   bool
		wantErr     bool
	}{
		"same VPC":                     {nil, true, false},
		"subnet group no longer there": {&smithy.GenericAPIError{Code: errCodeDBSubnetGroupNotFound}, false, false},
		"throttled":                    {&smithy.GenericAPIError{Code: "ThrottlingException", Fault: smithy.FaultClient}, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			rdsClient := newFakeRDS()
			rdsClient.describeDBSubnetGroupsErr = tc.describeErr

			got, err := anyConsumedVPCMatches(context.Background(), rdsClient, k8sClient, consumes, "vpc-prod-private-data-tier")

			if (err != nil) != tc.wantErr || got != tc.wantMatch {
				t.Errorf("anyConsumedVPCMatches() = %v, %v; want match %v, error %v", got, err, tc.wantMatch, tc.wantErr)
			}
		})
	}
}

// consentingServiceAccount is a ServiceAccount the team created and handed to
// the CR that uses it, as the operator requires for one it did not create.
func consentingServiceAccount() *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		Namespace: "fulfillment", Name: "fulfillment-service",
		Annotations: map[string]string{serviceaccount.AllowClaimAnnotation: "fulfillment-service"}}
}

// movePodGroupToVPCB records a pod group in vpc-a for a consumer that now
// consumes only an instance in vpc-b.
func movePodGroupToVPCB(t *testing.T, ec2Client *fakeEC2) (client.Client, []depsv1alpha1.ConsumeRef, []depsv1alpha1.ManagedResource, string) {
	t.Helper()
	producerB := newProducerWithInstance("default", "checkout-service", "orders-db", "vpc-b-subnets")
	k8sClient := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(producerB, consentingServiceAccount()).Build()
	groupName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg", "network-identity", 255)
	existing, err := ec2Client.CreateSecurityGroup(context.Background(), &ec2.CreateSecurityGroupInput{
		GroupName: &groupName, VpcId: aws.String("vpc-vpc-a-subnets"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeSecurityGroup,
			Tags:         mapToEC2Tags(cloudctlaws.OwnerTags("fulfillment", "fulfillment-service", "uid-1")),
		}},
	})
	if err != nil {
		t.Fatalf("setup: creating the vpc-a group: %v", err)
	}
	ledger := []depsv1alpha1.ManagedResource{{
		Type: podNetworkIdentityResourceType, Name: podNetworkIdentityLedgerName,
		ARN: "arn:aws:ec2:" + testRegion + ":" + testAccountID + ":security-group/" + *existing.GroupId,
	}}
	consumes := []depsv1alpha1.ConsumeRef{{Namespace: "default", Name: "checkout-service", ResourceName: "orders-db"}}
	return k8sClient, consumes, ledger, *existing.GroupId
}

// Pods started before the switch keep the old group until they restart, and a
// producer's rule may still name it. The pods are moved to the new group at
// once, and the old one is kept on record until it can go.
func TestEnsurePodNetworkIdentity_AReplacedGroupInUseIsKeptOnRecordUntilItCanGo(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient, consumes, ledger, oldGroupID := movePodGroupToVPCB(t, ec2Client)
	ec2Client.groups["sg-owner"] = &fakeSecurityGroup{
		id: "sg-owner", name: "owner", vpcID: "vpc-vpc-a-subnets",
		ingress: []fakeIngressRule{{sourceGroupID: oldGroupID, fromPort: 5432, toPort: 5432}},
	}
	ensure := func(ledger []depsv1alpha1.ManagedResource) ([]depsv1alpha1.ManagedResource, error) {
		return EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
			"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, ledger)
	}

	ledger, err := ensure(ledger)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable || reconcileErr.Reason != "WaitingForRuleRelease" {
		t.Fatalf("expected a retryable WaitingForRuleRelease error while the old group is in use, got %v", err)
	}
	newGroupID := podGroupID(t, ledger)
	if newGroupID == oldGroupID || ec2Client.groups[newGroupID].vpcID != "vpc-vpc-b-subnets" {
		t.Fatalf("expected the new group in vpc-b published, got %s", newGroupID)
	}
	policyName := cloudctlaws.ResourceName("fulfillment", "fulfillment-service", "rds-pod-sg-policy", "network-identity", 255)
	groupIDs, _, _ := unstructured.NestedStringSlice(getSecurityGroupPolicy(t, k8sClient, "fulfillment", policyName).Object, "spec", "securityGroups", "groupIds")
	if !slices.Contains(groupIDs, newGroupID) || slices.Contains(groupIDs, oldGroupID) {
		t.Errorf("policy groups = %v, want the new group and not the old", groupIDs)
	}
	replaced, kept := status.FindManagedResource(ledger, podNetworkIdentityResourceType, replacedPodGroupPrefix+oldGroupID)
	if !kept || SecurityGroupIDFromARN(replaced.ARN) != oldGroupID || replaced.PendingDeletionSince == nil {
		t.Fatalf("expected the old group kept on record as being deleted, got %+v", replaced)
	}

	ec2Client.groups["sg-owner"].ingress = nil
	ledger, err = ensure(ledger)
	if err != nil {
		t.Fatalf("second EnsurePodNetworkIdentity() error = %v", err)
	}
	if _, exists := ec2Client.groups[oldGroupID]; exists {
		t.Error("expected the old group deleted once nothing uses it")
	}
	if status.HasManagedResource(ledger, podNetworkIdentityResourceType, replacedPodGroupPrefix+oldGroupID) {
		t.Error("expected the old group's entry removed")
	}
	if podGroupID(t, ledger) != newGroupID {
		t.Error("expected the new group still published")
	}
}

// A consumer deleted while a replaced group is still waiting deletes that
// group too, so neither is left behind.
func TestCleanupPodNetworkIdentity_DeletesAReplacedGroupToo(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient, consumes, ledger, oldGroupID := movePodGroupToVPCB(t, ec2Client)
	ec2Client.groups["sg-owner"] = &fakeSecurityGroup{
		id: "sg-owner", name: "owner", vpcID: "vpc-vpc-a-subnets",
		ingress: []fakeIngressRule{{sourceGroupID: oldGroupID, fromPort: 5432, toPort: 5432}},
	}
	ledger, _ = EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, ledger)
	newGroupID := podGroupID(t, ledger)
	ec2Client.groups["sg-owner"].ingress = nil

	ledger, err := CleanupPodNetworkIdentity(context.Background(), ec2Client, k8sClient, "fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", ledger)
	if err != nil {
		t.Fatalf("CleanupPodNetworkIdentity() error = %v", err)
	}
	for _, id := range []string{oldGroupID, newGroupID} {
		if _, exists := ec2Client.groups[id]; exists {
			t.Errorf("expected group %s deleted", id)
		}
	}
	if len(ledger) != 0 {
		t.Errorf("ledger = %+v, want empty", ledger)
	}
}

// A failed read of the recorded group is not a missing group: taking it for
// one would resolve the VPC afresh and could create a second group elsewhere.
func TestEnsurePodNetworkIdentity_AFailedReadOfTheRecordedGroupIsAnError(t *testing.T) {
	rdsClient := newFakeRDS()
	ec2Client := newFakeEC2()
	k8sClient, consumes, ledger, _ := movePodGroupToVPCB(t, ec2Client)
	ec2Client.describeGroupByIDErr = &fakeAWSError{code: "RequestLimitExceeded", fault: smithy.FaultClient}

	_, err := EnsurePodNetworkIdentity(context.Background(), rdsClient, ec2Client, k8sClient,
		"fulfillment", "fulfillment-service", "uid-1", "fulfillment-service", testRegion, testAccountID, consumes, ledger)
	if err == nil {
		t.Fatal("expected the failed read returned as an error")
	}
	if len(ec2Client.groups) != 1 {
		t.Errorf("groups = %d, want no new group created on a failed read", len(ec2Client.groups))
	}
}
