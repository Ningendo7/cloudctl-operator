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

package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
)

func queueCR() *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service", UID: "uid-1",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}},
		},
	}
}

func failStatusPatches(r *AppDependenciesReconciler) {
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("the API server is unavailable")
		},
	})
}

func TestReconcileDelete_AFailedStatusWriteIsReturnedWhileResourcesRemain(t *testing.T) {
	cr := newStuckDeletionCR()
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)
	seedOwnedNonEmptyQueue(r.AWSClients.SQS.(*fakeSQSClient), cr)
	failStatusPatches(r)

	_, err := r.reconcileDelete(context.Background(), cr)
	if err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("reconcileDelete() error = %v, want the failed status write, so it is retried", err)
	}
	if !hasFinalizer(cr) {
		t.Error("the finalizer must stay while resources remain")
	}
}

func TestReconcileDelete_AFailedStatusWriteDoesNotHoldUpAFinishedDeletion(t *testing.T) {
	cr := newStuckDeletionCR()
	cr.Annotations = map[string]string{ForceDeleteAllAnnotation: "true"}
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)
	seedOwnedNonEmptyQueue(r.AWSClients.SQS.(*fakeSQSClient), cr)
	failStatusPatches(r)

	if _, err := r.reconcileDelete(context.Background(), cr); err != nil {
		t.Fatalf("reconcileDelete() error = %v, a status nobody will read must not block the finalizer", err)
	}
	if hasFinalizer(cr) {
		t.Error("the finalizer should be removed once everything is gone")
	}
}

func TestReconcileDelete_AnUnchangedStatusIsNotWritten(t *testing.T) {
	cr := newStuckDeletionCR()
	cr.Status = depsv1alpha1.AppDependenciesStatus{}
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)

	if _, err := r.reconcileDelete(context.Background(), cr); err != nil {
		t.Fatalf("reconcileDelete() error = %v", err)
	}
	if patchCount != 0 {
		t.Errorf("a deletion pass that changed no status wrote it %d times", patchCount)
	}
	if hasFinalizer(cr) {
		t.Error("with nothing to delete the finalizer should be removed")
	}
}

// --- a CR in deletion whose resources are in another region ---

func deletingCRIn(region string) *depsv1alpha1.AppDependencies {
	cr := newStuckDeletionCR()
	cr.Status.ManagedResources[0].ARN = "arn:aws:sqs:" + region + ":123456789012:" + stuckQueueName
	return cr
}

func TestReconcileDelete_AnOtherRegionCRIsRefusedWithoutTheAnnotation(t *testing.T) {
	cr := deletingCRIn("eu-west-1")
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)

	result, err := r.reconcileDelete(context.Background(), cr)

	if err != nil || result.RequeueAfter == 0 {
		t.Fatalf("reconcileDelete() = %+v, %v; want a requeue and no error", result, err)
	}
	if !hasFinalizer(cr) {
		t.Error("the finalizer must stay: nothing says the resources may be left behind")
	}
}

func TestReconcileDelete_AbandonOtherRegionReleasesTheCRAndLeavesTheResources(t *testing.T) {
	cr := deletingCRIn("eu-west-1")
	cr.Annotations = map[string]string{AbandonOtherRegionAnnotation: "true"}
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)
	recorder := events.NewFakeRecorder(5)
	r.Recorder = recorder
	fakeSQS := r.AWSClients.SQS.(*fakeSQSClient)
	seedOwnedNonEmptyQueue(fakeSQS, cr)

	result, err := r.reconcileDelete(context.Background(), cr)

	if err != nil || result.RequeueAfter != 0 {
		t.Fatalf("reconcileDelete() = %+v, %v; want it to finish", result, err)
	}
	if hasFinalizer(cr) {
		t.Error("the finalizer should be released")
	}
	if _, stillThere := fakeSQS.queues[stuckQueueName]; !stillThere {
		t.Error("abandoning must not touch the resources")
	}
	select {
	case got := <-recorder.Events:
		if !strings.Contains(got, "ResourcesAbandoned") || !strings.Contains(got, "arn:aws:sqs:eu-west-1:123456789012:"+stuckQueueName) {
			t.Errorf("the event should name what is left behind, got %q", got)
		}
	default:
		t.Error("no event says what was left in AWS")
	}
}

// The annotation is only for resources the operator cannot reach. It is not a
// way around the non-empty guard for resources it can.
func TestReconcileDelete_AbandonOtherRegionDoesNotBypassTheGuardInTheOperatorsRegion(t *testing.T) {
	cr := deletingCRIn("us-east-1")
	cr.Annotations = map[string]string{AbandonOtherRegionAnnotation: "true"}
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)
	seedOwnedNonEmptyQueue(r.AWSClients.SQS.(*fakeSQSClient), cr)

	if _, err := r.reconcileDelete(context.Background(), cr); err != nil {
		t.Fatalf("reconcileDelete() error = %v", err)
	}
	if !hasFinalizer(cr) {
		t.Error("a non-empty queue in this region must still hold the deletion")
	}
}

// newStuckDeletionCR builds a CR mid-deletion, owning one sqs resource
// whose ledger entry is Delete-policy, force:false, and no longer declared
// in spec (removed, the common real-world path into this state) - the
// minimal fixture for F9: a non-empty, force:false resource with nothing
// left in spec to ever flip force back to true.
// stuckQueueName is the queue the operator names for newStuckDeletionCR's
// "orders", so its ledger entry passes the ledger check.
var stuckQueueName = cloudctlaws.QueueName("default", "checkout-service", false, "orders")

func newStuckDeletionCR() *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace:         "default",
		Name:              "checkout-service",
		UID:               "uid-1",
		Finalizers:        []string{finalizerName},
		DeletionTimestamp: &metav1.Time{Time: metav1.Now().Time},
		Status: depsv1alpha1.AppDependenciesStatus{
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue, Reason: "AllSectionsReady", Message: "all declared sections are ready", ObservedGeneration: 1},
			},
			ManagedResources: []depsv1alpha1.ManagedResource{
				{
					Type:           "sqs",
					Name:           "orders",
					ARN:            "arn:aws:sqs:us-east-1:123456789012:" + stuckQueueName,
					State:          depsv1alpha1.ManagedResourceStateVerified,
					DeletionPolicy: depsv1alpha1.DeletionPolicyDelete,
					Force:          false,
				},
			},
		},
	}
}

// seedOwnedNonEmptyQueue makes the "orders" queue exist, tagged as owned by
// cr, and non-empty - the real-AWS-side half of the stuck-deletion fixture.
func seedOwnedNonEmptyQueue(f *fakeSQSClient, cr *depsv1alpha1.AppDependencies) {
	f.queues[stuckQueueName] = &fakeQueue{
		url: "https://sqs.us-east-1.amazonaws.com/123456789012/" + stuckQueueName,
		arn: "arn:aws:sqs:us-east-1:123456789012:" + stuckQueueName,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue(cr.Namespace, cr.Name),
			cloudctlaws.OwnerUIDTagKey: string(cr.UID),
		},
		approxMessages:        "5",
		approxMessagesHidden:  "0",
		approxMessagesDelayed: "0",
	}
}

func TestReconcileDelete_BlockedByNonEmptyGuard_SetsDeletionBlockedAndClearsReady(t *testing.T) {
	cr := newStuckDeletionCR()
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)
	seedOwnedNonEmptyQueue(r.AWSClients.SQS.(*fakeSQSClient), cr)

	result, err := r.reconcileDelete(context.Background(), cr)
	if err != nil {
		t.Fatalf("reconcileDelete() error = %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatal("expected a RequeueAfter while deletion is blocked, got zero")
	}
	if !hasFinalizer(cr) {
		t.Error("expected the finalizer to remain in place while a resource is still blocked")
	}

	blocked := apimeta.FindStatusCondition(cr.Status.Conditions, "DeletionBlocked")
	if blocked == nil {
		t.Fatal("expected a DeletionBlocked condition, got none - this is the regression F9 guards against: " +
			"a stuck deletion must be visible in status, not silent")
	}
	if blocked.Status != metav1.ConditionTrue {
		t.Errorf("DeletionBlocked status = %v, want True", blocked.Status)
	}
	if !strings.Contains(blocked.Message, "orders") {
		t.Errorf("expected DeletionBlocked message to name the blocking resource, got %q", blocked.Message)
	}

	ready := apimeta.FindStatusCondition(cr.Status.Conditions, "Ready")
	if ready == nil {
		t.Fatal("expected a Ready condition")
	}
	if ready.Status != metav1.ConditionFalse {
		t.Errorf("Ready status = %v, want False - a CR stuck mid-deletion must not keep reporting "+
			"whatever Ready said before deletion started", ready.Status)
	}
	if ready.Reason != "DeletionBlocked" {
		t.Errorf("Ready reason = %q, want DeletionBlocked", ready.Reason)
	}
}

func TestReconcileDelete_ForceDeleteAllAnnotation_UnsticksBlockedDeletion(t *testing.T) {
	cr := newStuckDeletionCR()
	cr.Annotations = map[string]string{ForceDeleteAllAnnotation: "true"}
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)
	fakeSQS := r.AWSClients.SQS.(*fakeSQSClient)
	seedOwnedNonEmptyQueue(fakeSQS, cr)

	result, err := r.reconcileDelete(context.Background(), cr)
	if err != nil {
		t.Fatalf("reconcileDelete() error = %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Errorf("expected deletion to complete (no requeue) with the override set, got RequeueAfter = %v", result.RequeueAfter)
	}
	if hasFinalizer(cr) {
		t.Error("expected the finalizer to be removed once the override forced the blocked resource through")
	}
	if _, stillExists := fakeSQS.queues[stuckQueueName]; stillExists {
		t.Error("expected the non-empty queue to actually be deleted under the override, not just marked done internally")
	}

	if blocked := apimeta.FindStatusCondition(cr.Status.Conditions, "DeletionBlocked"); blocked != nil {
		t.Errorf("expected no DeletionBlocked condition once the override let deletion complete, got %+v", blocked)
	}
}

func TestReconcileDelete_WithoutForceDeleteAllAnnotation_QueueSurvives(t *testing.T) {
	// Companion to the override test above: confirms the default (no
	// annotation) behavior really is "leave it alone", not a fluke of the
	// fixture - the same non-empty queue must still exist afterward.
	cr := newStuckDeletionCR()
	patchCount := 0
	r := newCountingReconciler(t, &patchCount, cr)
	fakeSQS := r.AWSClients.SQS.(*fakeSQSClient)
	seedOwnedNonEmptyQueue(fakeSQS, cr)

	if _, err := r.reconcileDelete(context.Background(), cr); err != nil {
		t.Fatalf("reconcileDelete() error = %v", err)
	}

	if _, stillExists := fakeSQS.queues[stuckQueueName]; !stillExists {
		t.Error("expected the non-empty queue to survive without the override annotation")
	}
}

// The reason has to be on the CR, not only in the logs: that is where
// whoever is waiting on the deletion will look.
func TestReconcileDelete_ARoleWithExternalAttachmentsShowsOnTheCR(t *testing.T) {
	roleName := cloudctlaws.ResourceName("default", "checkout-service", "iam", "role", 64)
	cr := newStuckDeletionCR()
	cr.Status.ManagedResources = []depsv1alpha1.ManagedResource{{
		Type: "iam", Name: "role", ARN: "arn:aws:iam::123456789012:role/" + roleName,
		State: depsv1alpha1.ManagedResourceStateVerified, DeletionPolicy: depsv1alpha1.DeletionPolicyDelete,
	}}
	patches := 0
	r := newCountingReconciler(t, &patches, cr)
	iamFake := r.AWSClients.IAM.(*fakeIAMClient)
	iamFake.roles[roleName] = &fakeRole{
		arn: cr.Status.ManagedResources[0].ARN, policies: map[string]string{},
		tags:             map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		attachedPolicies: []string{"arn:aws:iam::aws:policy/AdministratorAccess"},
	}

	if _, err := r.reconcileDelete(context.Background(), cr); err != nil {
		t.Fatalf("reconcileDelete() error = %v, want a requeue", err)
	}

	cond := apimeta.FindStatusCondition(cr.Status.Conditions, "DeletionBlocked")
	if cond == nil || cond.Status != metav1.ConditionTrue || !strings.Contains(cond.Message, "AdministratorAccess") {
		t.Fatalf("expected DeletionBlocked naming the attached policy, got %+v", cond)
	}
}
