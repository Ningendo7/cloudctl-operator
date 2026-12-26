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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

const (
	webPodGroupARN = "arn:aws:ec2:us-east-1:123456789012:security-group/sg-web"
	apiPodGroupARN = "arn:aws:ec2:us-east-1:123456789012:security-group/sg-api"
)

// sharedInstance is orders-db, shared with team-b/web, after the Ensure passes
// that created and verified it and let web's pods in.
type sharedInstance struct {
	t      *testing.T
	rds    *fakeRDS
	ec2    *fakeEC2
	sm     *fakeSecretsManager
	k8s    client.Client
	spec   depsv1alpha1.RDSInstanceSpec
	ledger []depsv1alpha1.ManagedResource
}

func newSharedInstance(t *testing.T, policy depsv1alpha1.DeletionPolicy) *sharedInstance {
	t.Helper()
	s := &sharedInstance{
		t: t, rds: newFakeRDS(), ec2: newFakeEC2(), sm: newFakeSecretsManager(),
		k8s: newFakeK8sClientWithScheme(t,
			newAuthorizedSubnetGroupGrant("prod-private-data-tier", "default"),
			newConsumerWithPodIdentity("team-b", "web", webPodGroupARN),
			newConsumerWithPodIdentity("team-b", "api", apiPodGroupARN)),
	}
	s.spec = baseInstanceSpec("orders-db")
	s.spec.DeletionPolicy = policy
	s.spec.SharedWith = []depsv1alpha1.SharedWithEntry{{Namespace: "team-b", Name: "web"}}
	for range 2 { // creates it, then verifies it
		if err := s.ensure(s.spec); err != nil {
			t.Fatalf("test setup: Ensure() error = %v", err)
		}
	}
	if s.entry().State != depsv1alpha1.ManagedResourceStateVerified {
		t.Fatalf("test setup: entry state = %s, want Verified", s.entry().State)
	}
	if got := s.letIn(); len(got) != 1 || got[0] != "sg-web" {
		t.Fatalf("test setup: group lets in %v, want [sg-web]", got)
	}

	instance := s.instance()
	instance.endpointAddress, instance.endpointPort = "orders-db.abc123.us-east-1.rds.amazonaws.com", 5432
	instance.masterUserSecretARN = "arn:aws:secretsmanager:us-east-1:123456789012:secret:rds!db-orders"
	s.sm.secrets[instance.masterUserSecretARN] = `{"username":"admin","password":"hunter2"}`
	return s
}

func (s *sharedInstance) ensure(specs ...depsv1alpha1.RDSInstanceSpec) error {
	var err error
	s.ledger, err = Ensure(context.Background(), s.rds, kmsWithRDSKey(), s.ec2, s.k8s, "default", "checkout-service", "uid-1",
		testRegion, testAccountID, &depsv1alpha1.RDSSpec{Resources: specs}, s.ledger, nil, nil)
	return err
}

func (s *sharedInstance) cleanup(deleting bool, specs ...depsv1alpha1.RDSInstanceSpec) error {
	var err error
	s.ledger, _, err = Cleanup(context.Background(), s.rds, s.ec2, "default", "checkout-service", "uid-1",
		&depsv1alpha1.RDSSpec{Resources: specs}, s.ledger, deleting, nil)
	return err
}

func (s *sharedInstance) instance() *fakeInstance {
	return s.rds.instances[instanceIdentifier("default", "checkout-service", "orders-db")]
}

func (s *sharedInstance) entry() depsv1alpha1.ManagedResource {
	entry, _ := status.FindManagedResource(s.ledger, resourceType, "orders-db")
	return entry
}

// letIn returns the pod groups the instance's group lets in.
func (s *sharedInstance) letIn() []string {
	s.t.Helper()
	group, found := status.FindManagedResource(s.ledger, podNetworkIdentityResourceType, instanceSecurityGroupLedgerName("orders-db"))
	if !found {
		s.t.Fatal("no security group recorded for orders-db")
	}
	rules := s.ec2.groups[SecurityGroupIDFromARN(group.ARN)].ingress
	ids := make([]string, 0, len(rules))
	for _, rule := range rules {
		ids = append(ids, rule.sourceGroupID)
	}
	return ids
}

// expireTrust makes the next Ensure read the instance's tags again.
func (s *sharedInstance) expireTrust() {
	entry := s.entry()
	old := metav1.NewTime(time.Now().Add(-status.TrustWindow - time.Minute))
	entry.LastVerifiedAt = &old
	status.UpsertManagedResource(&s.ledger, entry)
}

func (s *sharedInstance) credentials() map[string]string {
	s.t.Helper()
	cr := &depsv1alpha1.AppDependencies{
		Spec:   depsv1alpha1.AppDependenciesSpec{RDS: &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{s.spec}}},
		Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: s.ledger},
	}
	data, err := buildCredentialsData(context.Background(), s.sm, s.rds, cr)
	if err != nil {
		s.t.Fatalf("buildCredentialsData() error = %v", err)
	}
	return data
}

func TestCleanup_ARetainedInstanceLetsNoConsumerInOnceLetGo(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)

	if err := s.cleanup(false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if got := s.letIn(); len(got) != 0 {
		t.Errorf("group still lets in %v after the instance left spec", got)
	}
	if s.entry().State != depsv1alpha1.ManagedResourceStateRelinquished {
		t.Errorf("entry state = %s, want Relinquished", s.entry().State)
	}

	describes := s.ec2.describeSecurityGroupsCalls
	if err := s.cleanup(false); err != nil {
		t.Fatalf("second Cleanup() error = %v", err)
	}
	if s.ec2.describeSecurityGroupsCalls != describes {
		t.Error("a relinquished instance's group should be read again only at its recheck")
	}
}

func TestCleanup_AFailedRevokeKeepsTheInstanceUntilItWorks(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.ec2.revokeSecurityGroupIngressErr = &fakeAWSError{code: "UnauthorizedOperation"}

	if err := s.cleanup(false); err == nil {
		t.Fatal("expected the failed revoke to be reported")
	}
	if s.entry().State == depsv1alpha1.ManagedResourceStateRelinquished {
		t.Error("the instance was let go with its consumer's rule still in place")
	}

	s.ec2.revokeSecurityGroupIngressErr = nil
	if err := s.cleanup(false); err != nil {
		t.Fatalf("Cleanup() after the fault cleared: %v", err)
	}
	if got := s.letIn(); len(got) != 0 || s.entry().State != depsv1alpha1.ManagedResourceStateRelinquished {
		t.Errorf("group lets in %v, entry %s; want none and Relinquished", got, s.entry().State)
	}
}

func TestCleanup_APendingDeletionLetsNoConsumerIn(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyDelete)

	if err := s.cleanup(false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if got := s.letIn(); len(got) != 0 {
		t.Errorf("group still lets in %v while the instance waits to be deleted", got)
	}
	if s.entry().PendingDeletionSince == nil {
		t.Error("expected the instance marked pending deletion")
	}
}

func TestCleanup_DeletingTheCRLetsNoConsumerIn(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)

	if err := s.cleanup(true, s.spec); err != nil {
		t.Fatalf("Cleanup(deleting) error = %v", err)
	}
	if got := s.letIn(); len(got) != 0 {
		t.Errorf("group still lets in %v after its CR was deleted", got)
	}
}

func TestEnsure_ALetGoInstanceDeclaredAgainWithoutAdoptGetsNothing(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	if err := s.cleanup(false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	err := s.ensure(s.spec)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.AdoptRequired {
		t.Fatalf("Ensure() = %v, want %s", err, reasons.AdoptRequired)
	}
	if got := s.letIn(); len(got) != 0 {
		t.Errorf("a refused instance let in %v", got)
	}
	if got := s.credentials(); len(got) != 0 {
		t.Errorf("a refused instance's password was mirrored: %v", got)
	}

	adopted := s.spec
	adopted.Adopt = true
	if err := s.ensure(adopted); err != nil {
		t.Fatalf("Ensure() with adopt: %v", err)
	}
	if got := s.letIn(); len(got) != 1 || len(s.credentials()) == 0 {
		t.Errorf("after adopting: group lets in %v, credentials %v; want web and the password", got, s.credentials())
	}
}

func TestEnsure_AnInstanceTakenOverLetsNoNewConsumerIn(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	if len(s.credentials()) == 0 {
		t.Fatal("test setup: expected the password mirrored")
	}
	s.instance().tags = cloudctlaws.OwnerTags("default", "someone-else", "uid-9")
	s.expireTrust()
	both := s.spec
	both.SharedWith = append(both.SharedWith, depsv1alpha1.SharedWithEntry{Namespace: "team-b", Name: "api"})

	err := s.ensure(both)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.OwnedByAnotherCR {
		t.Fatalf("Ensure() = %v, want %s", err, reasons.OwnedByAnotherCR)
	}
	if s.entry().State != depsv1alpha1.ManagedResourceStateRelinquished {
		t.Errorf("entry state = %s, want Relinquished", s.entry().State)
	}
	if got := s.letIn(); len(got) != 1 || got[0] != "sg-web" {
		t.Errorf("group lets in %v, want web only: nothing new on an instance this CR doesn't own", got)
	}
	if got := s.credentials(); len(got) != 0 {
		t.Errorf("another owner's password was mirrored: %v", got)
	}

	s.instance().tags = cloudctlaws.OwnerTags("default", "checkout-service", "uid-1")
	if err := s.ensure(both); err != nil {
		t.Fatalf("Ensure() once the tags are this CR's again: %v", err)
	}
	if s.entry().State != depsv1alpha1.ManagedResourceStateVerified || len(s.letIn()) != 2 {
		t.Errorf("entry %s, group lets in %v; want Verified and both consumers", s.entry().State, s.letIn())
	}
}

func TestEnsure_AnInstanceWhoseTagsWereRemovedKeepsServing(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.instance().tags = map[string]string{}
	s.expireTrust()

	err := s.ensure(s.spec)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.AdoptRequired {
		t.Fatalf("Ensure() = %v, want %s", err, reasons.AdoptRequired)
	}
	if s.entry().State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("entry state = %s, want Verified: missing tags are not another owner", s.entry().State)
	}
	if len(s.credentials()) == 0 || len(s.letIn()) != 1 {
		t.Error("an instance whose tags were removed lost its password or its consumer")
	}
}
