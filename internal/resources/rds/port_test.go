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

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// rules returns the instance group's ingress rules.
func (s *sharedInstance) rules() []fakeIngressRule {
	s.t.Helper()
	group, found := status.FindManagedResource(s.ledger, podNetworkIdentityResourceType, instanceSecurityGroupLedgerName("orders-db"))
	if !found {
		s.t.Fatal("no security group recorded for orders-db")
	}
	return slices.Clone(s.ec2.groups[SecurityGroupIDFromARN(group.ARN)].ingress)
}

func onPort(groupID string, port int32) fakeIngressRule {
	return fakeIngressRule{sourceGroupID: groupID, fromPort: port, toPort: port}
}

func TestEnsure_ANewInstanceLetsConsumersInOnTheEnginesDefaultPort(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)

	if got, want := s.rules(), []fakeIngressRule{onPort("sg-web", 5432)}; !slices.Equal(got, want) {
		t.Errorf("rules = %+v, want %+v", got, want)
	}
}

type recordedEvent struct{ kind, reason, message string }

func (s *sharedInstance) ensureWithEvents(spec depsv1alpha1.RDSInstanceSpec) (events []recordedEvent, err error) {
	record := func(kind, reason, message string) { events = append(events, recordedEvent{kind, reason, message}) }
	s.ledger, err = Ensure(context.Background(), s.rds, kmsWithRDSKey(), s.ec2, s.k8s, "default", "checkout-service", "uid-1",
		testRegion, testAccountID, &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, s.ledger, nil, record)
	return events, err
}

func withReason(events []recordedEvent, reason string) []recordedEvent {
	var matching []recordedEvent
	for _, e := range events {
		if e.reason == reason {
			matching = append(matching, e)
		}
	}
	return matching
}

// An instance on another port, adopted or changed in AWS, is reached on that
// port; the rule on the default port reaches nothing and goes, with a warning,
// since it may be someone else's.
func TestEnsure_ConsumersAreLetInOnThePortTheInstanceListensOn(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.instance().endpointPort = 6543

	events, err := s.ensureWithEvents(s.spec)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got, want := s.rules(), []fakeIngressRule{onPort("sg-web", 6543)}; !slices.Equal(got, want) {
		t.Errorf("rules = %+v, want %+v", got, want)
	}
	removed := withReason(events, "IngressOnOtherPortRemoved")
	if len(removed) != 1 || removed[0].kind != "Warning" {
		t.Fatalf("events = %+v, want one IngressOnOtherPortRemoved warning", events)
	}
	for _, want := range []string{"port 5432", "sg-web", "listens on port 6543"} {
		if !strings.Contains(removed[0].message, want) {
			t.Errorf("message = %q, want it to mention %q", removed[0].message, want)
		}
	}

	if events, err := s.ensureWithEvents(s.spec); err != nil || len(withReason(events, "IngressOnOtherPortRemoved")) != 0 {
		t.Errorf("next pass: events = %+v, error = %v; want no warning once the rule is gone", events, err)
	}
}

// A consumer dropped from sharedWith is the owner's decision, not a surprise.
func TestEnsure_RevokingAConsumerOnTheInstancesPortWarnsOfNothing(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.spec.SharedWith = nil

	events, err := s.ensureWithEvents(s.spec)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got := s.rules(); len(got) != 0 {
		t.Errorf("rules = %+v, want none", got)
	}
	if removed := withReason(events, "IngressOnOtherPortRemoved"); len(removed) != 0 {
		t.Errorf("events = %+v, want no IngressOnOtherPortRemoved", removed)
	}
}

func TestEnsure_AFailedRemovalOnAnotherPortIsNotReportedAsDone(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.instance().endpointPort = 6543
	s.ec2.revokeSecurityGroupIngressErr = &fakeAWSError{code: "UnauthorizedOperation"}

	events, err := s.ensureWithEvents(s.spec)
	if err == nil {
		t.Fatal("Ensure() error = nil, want the failed revoke")
	}

	if removed := withReason(events, "IngressOnOtherPortRemoved"); len(removed) != 0 {
		t.Errorf("events = %+v, want no IngressOnOtherPortRemoved", removed)
	}
}

// Without the instance's port nothing is let in, but a consumer no longer
// shared with still loses its rule.
func TestEnsure_AFailedInstanceReadStillRevokesAndLetsNoOneIn(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.spec.SharedWith = []depsv1alpha1.SharedWithEntry{{Namespace: "team-b", Name: "api"}}
	readErr := &fakeAWSError{code: "Throttling"}
	s.rds.describeDBInstancesErr = readErr

	err := s.ensure(s.spec)
	if !errors.Is(err, readErr) {
		t.Fatalf("Ensure() error = %v, want the read error", err)
	}

	if got := s.rules(); len(got) != 0 {
		t.Errorf("rules = %+v, want none", got)
	}
}

func TestEnsure_AnInstanceWithoutAGrantNarrowsOnItsOwnPort(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.instance().endpointPort = 6543
	if err := s.ensure(s.spec); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	grant := &depsv1alpha1.RDSSubnetGroupGrant{Name: "test-grant"}
	if err := s.k8s.Delete(context.Background(), grant); err != nil {
		t.Fatalf("deleting the grant: %v", err)
	}
	s.spec.SharedWith = nil

	if err := s.ensure(s.spec); err == nil {
		t.Fatal("Ensure() error = nil, want the missing grant")
	}

	if got := s.rules(); len(got) != 0 {
		t.Errorf("rules = %+v, want none", got)
	}
}

func TestCleanup_ARetainedInstanceOnAnotherPortLetsNoConsumerIn(t *testing.T) {
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.instance().endpointPort = 6543
	if err := s.ensure(s.spec); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if err := s.cleanup(false); err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}

	if got := s.rules(); len(got) != 0 {
		t.Errorf("rules = %+v, want none", got)
	}
}
