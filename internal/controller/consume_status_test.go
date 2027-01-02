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
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/status"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
)

func consumerWithDanglingRef() *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service", Generation: 1,
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "nonexistent-producer", ResourceName: "orders"},
			}},
		},
	}
}

func TestCheckConsumeReferences_ProducerExists_ReportsTrue(t *testing.T) {
	producer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "nonexistent-producer",
		Spec: depsv1alpha1.AppDependenciesSpec{SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
			{Name: "orders", SharedWith: []depsv1alpha1.SharedWithEntry{{Namespace: "default", Name: "checkout-service"}}},
		}}},
	}
	c := fake.NewClientBuilder().WithScheme(newSharedWithScheme(t)).WithObjects(producer).Build()

	consumer := consumerWithDanglingRef()
	checkConsumeReferences(context.Background(), c, consumer)

	cond := apimeta.FindStatusCondition(consumer.Status.Conditions, conditionTypeConsumeReferences)
	if cond == nil {
		t.Fatal("expected a ConsumeReferencesValid condition to be set")
	}
	if cond.Status != metav1.ConditionTrue {
		t.Errorf("expected ConditionTrue, got %v (%s: %s)", cond.Status, cond.Reason, cond.Message)
	}
}

func TestCheckConsumeReferences_MissingProducer_ReportsFalseWithoutImplyingMisconfiguration(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newSharedWithScheme(t)).Build()

	consumer := consumerWithDanglingRef()
	checkConsumeReferences(context.Background(), c, consumer)

	cond := apimeta.FindStatusCondition(consumer.Status.Conditions, conditionTypeConsumeReferences)
	if cond == nil {
		t.Fatal("expected a ConsumeReferencesValid condition to be set")
	}
	if cond.Status != metav1.ConditionFalse {
		t.Fatalf("expected ConditionFalse, got %v", cond.Status)
	}
	if cond.Reason != reasons.ProducerNotFoundYet {
		t.Errorf("reason = %q, want ProducerNotFoundYet on first sighting", cond.Reason)
	}
	if strings.Contains(cond.Message, "misconfiguration") {
		t.Errorf("message = %q, should not yet claim misconfiguration on first sighting", cond.Message)
	}
}

func TestCheckConsumeReferences_StillMissingPastThreshold_EscalatesReason(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newSharedWithScheme(t)).Build()

	consumer := consumerWithDanglingRef()
	// Simulate the condition already having been False for longer than the
	// escalation threshold, rather than sleeping in the test.
	consumer.Status.Conditions = []metav1.Condition{{
		Type:               conditionTypeConsumeReferences,
		Status:             metav1.ConditionFalse,
		Reason:             reasons.ProducerNotFoundYet,
		Message:            "stale",
		LastTransitionTime: metav1.NewTime(time.Now().Add(-consumeReferenceDanglingThreshold - time.Minute)),
		ObservedGeneration: consumer.Generation,
	}}

	checkConsumeReferences(context.Background(), c, consumer)

	cond := apimeta.FindStatusCondition(consumer.Status.Conditions, conditionTypeConsumeReferences)
	if cond == nil {
		t.Fatal("expected a ConsumeReferencesValid condition to be set")
	}
	if cond.Reason != reasons.ProducerLikelyMisconfigured {
		t.Errorf("reason = %q, want ProducerLikelyMisconfigured once past the dangling threshold", cond.Reason)
	}
	if !strings.Contains(cond.Message, "misconfiguration") {
		t.Errorf("message = %q, want it to flag likely misconfiguration once past the threshold", cond.Message)
	}
}

// A reference False for another reason for longer than the threshold, whose
// producer then goes missing, has only just started waiting for it.
func TestCheckConsumeReferences_TheWaitForAProducerStartsWhenItGoesMissing(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newSharedWithScheme(t)).Build()
	consumer := consumerWithDanglingRef()
	consumer.Status.Conditions = []metav1.Condition{{
		Type:               conditionTypeConsumeReferences,
		Status:             metav1.ConditionFalse,
		Reason:             reasons.ConsumeNotAuthorized,
		Message:            "stale",
		LastTransitionTime: metav1.NewTime(time.Now().Add(-consumeReferenceDanglingThreshold - time.Hour)),
		ObservedGeneration: consumer.Generation,
	}}

	for pass := 1; pass <= 2; pass++ {
		checkConsumeReferences(context.Background(), c, consumer)
		cond := apimeta.FindStatusCondition(consumer.Status.Conditions, conditionTypeConsumeReferences)
		if cond == nil || cond.Reason != reasons.ProducerNotFoundYet {
			t.Fatalf("pass %d: condition = %+v, want %s", pass, cond, reasons.ProducerNotFoundYet)
		}
		if time.Since(cond.LastTransitionTime.Time) > time.Minute {
			t.Errorf("pass %d: the wait is timed from %v, before the producer went missing", pass, cond.LastTransitionTime)
		}
	}
}

func TestCheckConsumeReferences_ManyDanglingRefsStayWithinTheMessageLimit(t *testing.T) {
	consumer := consumerWithDanglingRef()
	refs := make([]depsv1alpha1.ConsumeRef, 1000)
	for i := range refs {
		refs[i] = depsv1alpha1.ConsumeRef{Namespace: "default", Name: fmt.Sprintf("missing-producer-%04d", i), ResourceName: "orders"}
	}
	consumer.Spec.SQS.Consumes = refs
	c := fake.NewClientBuilder().WithScheme(newSharedWithScheme(t)).Build()

	checkConsumeReferences(context.Background(), c, consumer)

	cond := apimeta.FindStatusCondition(consumer.Status.Conditions, conditionTypeConsumeReferences)
	if cond == nil || len(cond.Message) > status.MaxMessageLength {
		t.Fatalf("expected a message within %d bytes, got %v", status.MaxMessageLength, cond)
	}
}

var checkoutGrant = []depsv1alpha1.SharedWithEntry{{Namespace: "shop", Name: "checkout"}}

// platformProducer declares one resource of each kind a consumer can
// reference, each granted to shop/checkout unless granted is false.
func platformProducer(granted bool) *depsv1alpha1.AppDependencies {
	var grant []depsv1alpha1.SharedWithEntry
	if granted {
		grant = checkoutGrant
	}
	return &depsv1alpha1.AppDependencies{
		Namespace: "data", Name: "platform",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders", SharedWith: grant}}},
			SNS: &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events", SharedWith: grant}}},
			RDS: &depsv1alpha1.RDSSpec{Resources: []depsv1alpha1.RDSInstanceSpec{{Name: "orders-db", SharedWith: grant}}},
		},
	}
}

func platformRef(resourceName string) depsv1alpha1.ConsumeRef {
	return depsv1alpha1.ConsumeRef{Namespace: "data", Name: "platform", ResourceName: resourceName}
}

// checkoutConsumer references the platform's resources through the given
// spec field.
func checkoutConsumer(field string, ref depsv1alpha1.ConsumeRef) *depsv1alpha1.AppDependencies {
	cr := &depsv1alpha1.AppDependencies{Namespace: "shop", Name: "checkout", Generation: 1}
	switch field {
	case "rds.consumes":
		cr.Spec.RDS = &depsv1alpha1.RDSSpec{Consumes: []depsv1alpha1.ConsumeRef{ref}}
	case "subscribesTo":
		cr.Spec.SQS = &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "inbox", SubscribesTo: []depsv1alpha1.ConsumeRef{ref}}}}
	case "alarms.snsTopicRef":
		cr.Spec.Alarms = &depsv1alpha1.AlarmsSpec{Enabled: true, SnsTopicRef: &ref}
	default:
		cr.Spec.SQS = &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{ref}}
	}
	return cr
}

func TestCheckConsumeReferences_EveryKindOfReferenceIsChecked(t *testing.T) {
	type refCase struct{ field, resourceName, typo string }
	fields := []refCase{
		{"sqs.consumes", "orders", "ordres"},
		{"rds.consumes", "orders-db", "orders-bd"},
		{"subscribesTo", "events", "evnts"},
		{"alarms.snsTopicRef", "events", "evnts"},
	}
	for _, f := range fields {
		missing := depsv1alpha1.ConsumeRef{Namespace: "data", Name: "plattform", ResourceName: f.resourceName}
		for name, tc := range map[string]struct {
			producer   *depsv1alpha1.AppDependencies
			ref        depsv1alpha1.ConsumeRef
			wantStatus metav1.ConditionStatus
			wantReason string
		}{
			"resolves":                {platformProducer(true), platformRef(f.resourceName), metav1.ConditionTrue, reasons.AllProducersExist},
			"producer CR is misnamed": {platformProducer(true), missing, metav1.ConditionFalse, reasons.ProducerNotFoundYet},
			"resourceName is a typo":  {platformProducer(true), platformRef(f.typo), metav1.ConditionFalse, reasons.ConsumedResourceNotDeclared},
			"owner never granted it":  {platformProducer(false), platformRef(f.resourceName), metav1.ConditionFalse, reasons.ConsumeNotAuthorized},
		} {
			t.Run(f.field+"/"+name, func(t *testing.T) {
				c := fake.NewClientBuilder().WithScheme(newSharedWithScheme(t)).WithObjects(tc.producer).Build()
				consumer := checkoutConsumer(f.field, tc.ref)

				checkConsumeReferences(context.Background(), c, consumer)

				cond := apimeta.FindStatusCondition(consumer.Status.Conditions, conditionTypeConsumeReferences)
				if cond == nil || cond.Status != tc.wantStatus || cond.Reason != tc.wantReason {
					t.Fatalf("ConsumeReferencesValid = %+v, want %s with reason %s", cond, tc.wantStatus, tc.wantReason)
				}
				if tc.wantStatus == metav1.ConditionFalse && !strings.Contains(cond.Message, f.field) {
					t.Errorf("the message should say which field is wrong (%s), got %q", f.field, cond.Message)
				}
			})
		}
	}
}

func TestCheckConsumeReferences_AFailedReadIsUnknownNotResolved(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newSharedWithScheme(t)).WithObjects(platformProducer(true)).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return errors.New("etcd request timed out")
			},
		}).Build()
	consumer := checkoutConsumer("sqs.consumes", platformRef("orders"))

	checkConsumeReferences(context.Background(), c, consumer)

	cond := apimeta.FindStatusCondition(consumer.Status.Conditions, conditionTypeConsumeReferences)
	if cond == nil || cond.Status != metav1.ConditionUnknown || cond.Reason != reasons.ReferencesUnknown {
		t.Fatalf("ConsumeReferencesValid = %+v, want Unknown with reason %s", cond, reasons.ReferencesUnknown)
	}
	if !strings.Contains(cond.Message, "timed out") {
		t.Errorf("the message should carry the read error, got %q", cond.Message)
	}
}
