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
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
)

// newFullInstance is the shared orders-db once its 20 GiB are full.
func newFullInstance(t *testing.T) *sharedInstance {
	t.Helper()
	s := newSharedInstance(t, depsv1alpha1.DeletionPolicyRetain)
	s.instance().status = statusStorageFull
	s.rds.modifyDBInstanceCalls, s.rds.lastModifyDBInstanceInput = 0, nil
	return s
}

func (s *sharedInstance) ensureRecording(spec depsv1alpha1.RDSInstanceSpec) (events []string, err error) {
	record := func(_, reason, _ string) { events = append(events, reason) }
	s.ledger, err = Ensure(context.Background(), s.rds, kmsWithRDSKey(), s.ec2, s.k8s, "default", "checkout-service", "uid-1",
		testRegion, testAccountID, &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{spec}}, s.ledger, nil, record)
	return events, err
}

func storageFullReason(t *testing.T, err error) {
	t.Helper()
	rerr, ok := errors.AsType[*cloudctlaws.ReconcileError](err)
	if !ok || rerr.Reason != reasons.InstanceStatus(statusStorageFull) || !rerr.Retryable {
		t.Fatalf("Ensure() error = %v, want a retryable %s", err, reasons.InstanceStatus(statusStorageFull))
	}
}

func TestEnsure_AFullInstanceGetsTheLargerStorageAtOnceAndNothingElse(t *testing.T) {
	s := newFullInstance(t)
	s.spec.AllocatedStorage = 50
	s.spec.InstanceClass = "db.t4g.small"

	events, err := s.ensureRecording(s.spec)

	storageFullReason(t, err)
	modify := s.rds.lastModifyDBInstanceInput
	if s.rds.modifyDBInstanceCalls != 1 || modify == nil {
		t.Fatalf("ModifyDBInstance calls = %d, want 1", s.rds.modifyDBInstanceCalls)
	}
	if aws.ToInt32(modify.AllocatedStorage) != 50 || !aws.ToBool(modify.ApplyImmediately) {
		t.Errorf("modify = %d GiB, immediate %v; want 50 GiB at once", aws.ToInt32(modify.AllocatedStorage), aws.ToBool(modify.ApplyImmediately))
	}
	if modify.DBInstanceClass != nil {
		t.Errorf("instance class sent as %q while full, want it left for later", *modify.DBInstanceClass)
	}
	if len(events) != 1 || events[0] != "StorageFullGrowing" {
		t.Errorf("events = %v, want [StorageFullGrowing]", events)
	}
}

func TestEnsure_AFullInstanceWithoutMoreStorageInSpecSaysToRaiseIt(t *testing.T) {
	s := newFullInstance(t)

	_, err := s.ensureRecording(s.spec)

	storageFullReason(t, err)
	if !strings.Contains(err.Error(), "raise allocatedStorage above 20 GiB") {
		t.Errorf("Ensure() error = %v, want it to say to raise allocatedStorage", err)
	}
	if s.rds.modifyDBInstanceCalls != 0 {
		t.Errorf("ModifyDBInstance calls = %d, want none", s.rds.modifyDBInstanceCalls)
	}
}

func TestEnsure_AFullInstanceKeepsALargerIncreaseAlreadyPending(t *testing.T) {
	s := newFullInstance(t)
	s.instance().pending = &types.PendingModifiedValues{AllocatedStorage: aws.Int32(100)}
	s.spec.AllocatedStorage = 50

	events, err := s.ensureRecording(s.spec)

	storageFullReason(t, err)
	if got := aws.ToInt32(s.rds.lastModifyDBInstanceInput.AllocatedStorage); got != 100 {
		t.Errorf("modify = %d GiB, want the pending 100", got)
	}
	if len(events) != 1 {
		t.Errorf("events = %v, want one", events)
	}
}

func TestEnsure_AFullProvisionedIopsInstanceSendsItsIops(t *testing.T) {
	s := newFullInstance(t)
	s.instance().storageType, s.instance().iops = "io2", aws.Int32(3000)
	s.spec.AllocatedStorage = 50

	_, err := s.ensureRecording(s.spec)

	storageFullReason(t, err)
	if got := aws.ToInt32(s.rds.lastModifyDBInstanceInput.Iops); got != 3000 {
		t.Errorf("modify Iops = %d, want 3000", got)
	}
}

func TestEnsure_AFullInstanceIsNotGrownUntilItsOwnershipIsChecked(t *testing.T) {
	s := newFullInstance(t)
	s.instance().tags[cloudctlaws.OwnerTagKey] = "other/cr"
	s.expireTrust()
	s.spec.AllocatedStorage = 50

	_, err := s.ensureRecording(s.spec)

	if _, ok := errors.AsType[*takenOverError](err); !ok {
		t.Fatalf("Ensure() error = %v, want the ownership refusal", err)
	}
	if s.rds.modifyDBInstanceCalls != 0 {
		t.Errorf("ModifyDBInstance calls = %d, want none", s.rds.modifyDBInstanceCalls)
	}
}

func TestEnsure_AFailedGrowthIsReported(t *testing.T) {
	s := newFullInstance(t)
	s.rds.modifyDBInstanceErr = &fakeAWSError{code: "InvalidDBInstanceState"}
	s.spec.AllocatedStorage = 50

	events, err := s.ensureRecording(s.spec)

	if err == nil || !strings.Contains(err.Error(), "growing the storage") {
		t.Fatalf("Ensure() error = %v, want the failed growth", err)
	}
	if len(events) != 0 {
		t.Errorf("events = %v, want none", events)
	}
}
