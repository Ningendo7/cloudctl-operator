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
	"fmt"
	"strings"
	"testing"

	"github.com/aws/smithy-go"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
)

var (
	errAccessDenied = &smithy.GenericAPIError{Code: "AccessDeniedException", Message: "not allowed", Fault: smithy.FaultClient}
	errThrottled    = &smithy.GenericAPIError{Code: "ThrottlingException", Message: "slow down", Fault: smithy.FaultClient}
)

// restartedWithUnreadableKeys is ledgerTestCR after a good pass, in an
// operator that has since restarted and can no longer read its keys' tags.
func restartedWithUnreadableKeys(t *testing.T, tagErr error) (*AppDependenciesReconciler, reconcile.Request, *events.FakeRecorder) {
	t.Helper()
	cr := ledgerTestCR()
	patches := 0
	r := newCountingReconciler(t, &patches, cr)
	request := reconcile.Request{Namespace: cr.Namespace, Name: cr.Name}
	if _, err := r.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("setup: Reconcile() error = %v", err)
	}
	r.verifiedIDs.Clear()
	r.AWSClients.KMS.(*fakeKMSClient).listResourceTagsErr = tagErr
	recorder := events.NewFakeRecorder(50)
	r.Recorder = recorder
	return r, request, recorder
}

func storedCR(t *testing.T, r *AppDependenciesReconciler, request reconcile.Request) *depsv1alpha1.AppDependencies {
	t.Helper()
	var stored depsv1alpha1.AppDependencies
	if err := r.Get(context.Background(), request.NamespacedName, &stored); err != nil {
		t.Fatal(err)
	}
	return &stored
}

func eventsWith(recorder *events.FakeRecorder, reason string) []string {
	var matching []string
	for {
		select {
		case e := <-recorder.Events:
			if strings.Contains(e, " "+reason+" ") {
				matching = append(matching, e)
			}
		default:
			return matching
		}
	}
}

// A CR whose keys can't be read reconciles nothing, and its status must say
// so rather than keep the last good pass's Ready.
func TestReconcile_AnUnreadableLedgerKeyShowsOnTheCR(t *testing.T) {
	r, request, recorder := restartedWithUnreadableKeys(t, errAccessDenied)
	calls := countAWSCalls(r.AWSClients)

	_, err := r.Reconcile(context.Background(), request)
	if !errors.Is(err, errAccessDenied) {
		t.Fatalf("Reconcile() error = %v, want the denied read", err)
	}

	stored := storedCR(t, r, request)
	kmsReady := apimeta.FindStatusCondition(stored.Status.Conditions, conditionTypeKMSReady)
	if kmsReady == nil || kmsReady.Status != metav1.ConditionFalse || kmsReady.Reason != reasons.PermissionDenied ||
		!strings.Contains(kmsReady.Message, "checking the tags") {
		t.Errorf("KMSReady = %+v, want False, %s, naming the tag check", kmsReady, reasons.PermissionDenied)
	}
	if ready := apimeta.FindStatusCondition(stored.Status.Conditions, "Ready"); ready == nil || ready.Status != metav1.ConditionFalse {
		t.Errorf("Ready = %+v, want False", ready)
	}
	if got := eventsWith(recorder, reasons.PermissionDenied); len(got) != 1 {
		t.Errorf("PermissionDenied events = %v, want one", got)
	}
	if writes := calls.writes(); len(writes) != 0 {
		t.Errorf("a pass that couldn't check its ledger wrote to AWS: %v", writes)
	}
}

func TestReconcile_AThrottledLedgerKeyReadIsRetriedAtTheTransientPace(t *testing.T) {
	r, request, _ := restartedWithUnreadableKeys(t, errThrottled)

	result, err := r.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatalf("Reconcile() error = %v, want a requeue instead", err)
	}
	if result.RequeueAfter <= 0 || result.RequeueAfter > transientMaxDelay {
		t.Errorf("RequeueAfter = %v, want the transient pace", result.RequeueAfter)
	}

	kmsReady := apimeta.FindStatusCondition(storedCR(t, r, request).Status.Conditions, conditionTypeKMSReady)
	if kmsReady == nil || kmsReady.Reason != reasons.TransientError {
		t.Errorf("KMSReady = %+v, want %s", kmsReady, reasons.TransientError)
	}
}

func TestReconcileDelete_AnUnreadableLedgerKeyShowsInDeletionBlocked(t *testing.T) {
	r, request, _ := restartedWithUnreadableKeys(t, errAccessDenied)
	if err := r.Delete(context.Background(), storedCR(t, r, request)); err != nil {
		t.Fatal(err)
	}

	if _, err := r.Reconcile(context.Background(), request); !errors.Is(err, errAccessDenied) {
		t.Fatalf("Reconcile() error = %v, want the denied read", err)
	}

	stored := storedCR(t, r, request)
	blocked := apimeta.FindStatusCondition(stored.Status.Conditions, "DeletionBlocked")
	if blocked == nil || blocked.Status != metav1.ConditionTrue ||
		!strings.Contains(blocked.Message, conditionTypeKMSReady+": checking the tags") {
		t.Errorf("DeletionBlocked = %+v, want it to name the tag check", blocked)
	}
	if !hasFinalizer(stored) {
		t.Error("the finalizer must stay")
	}
}

// A section failing during deletion is a wait like any other, so it is
// listed with the resources still draining.
func TestReconcileDelete_AFailingSectionShowsInDeletionBlocked(t *testing.T) {
	cr := newStuckDeletionCR()
	patches := 0
	r := newCountingReconciler(t, &patches, cr)
	sqsFake := r.AWSClients.SQS.(*fakeSQSClient)
	seedOwnedNonEmptyQueue(sqsFake, cr)
	sqsFake.getQueueUrlErr = errThrottled
	recorder := events.NewFakeRecorder(50)
	r.Recorder = recorder

	if _, err := r.reconcileDelete(context.Background(), cr); err != nil {
		t.Fatalf("reconcileDelete() error = %v, want a requeue", err)
	}

	blocked := apimeta.FindStatusCondition(cr.Status.Conditions, "DeletionBlocked")
	if blocked == nil || !strings.Contains(blocked.Message, conditionTypeSQSReady+": ") || !strings.Contains(blocked.Message, "slow down") {
		t.Fatalf("DeletionBlocked = %+v, want the SQS section's error", blocked)
	}
	if ready := apimeta.FindStatusCondition(cr.Status.Conditions, "Ready"); ready == nil || ready.Status != metav1.ConditionFalse {
		t.Errorf("Ready = %+v, want False", ready)
	}
	if got := eventsWith(recorder, reasons.TransientError); len(got) != 1 {
		t.Errorf("TransientError events = %v, want one", got)
	}
}

// The operator's own rate limit says nothing about the CR's resources.
func TestReconcileDelete_TheOperatorsOwnRateLimitIsNotListed(t *testing.T) {
	cr := newStuckDeletionCR()
	patches := 0
	r := newCountingReconciler(t, &patches, cr)
	sqsFake := r.AWSClients.SQS.(*fakeSQSClient)
	seedOwnedNonEmptyQueue(sqsFake, cr)
	sqsFake.getQueueUrlErr = fmt.Errorf("rate limit wait: %w", cloudctlaws.ErrRateLimitWait)
	recorder := events.NewFakeRecorder(50)
	r.Recorder = recorder

	if _, err := r.reconcileDelete(context.Background(), cr); err != nil {
		t.Fatalf("reconcileDelete() error = %v, want a requeue", err)
	}

	if blocked := apimeta.FindStatusCondition(cr.Status.Conditions, "DeletionBlocked"); blocked != nil {
		t.Errorf("DeletionBlocked = %+v, want none for a rate-limit wait", blocked)
	}
	if n := len(recorder.Events); n != 0 {
		t.Errorf("%d events recorded, want none", n)
	}
}
