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

package iam

import (
	"context"
	"fmt"
	"strings"
	"testing"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// A producer's revocation takes effect while the consumer's own policy is too
// big to write; the grants the consumer adds meanwhile wait until it fits.
func TestEnsure_ARevokedGrantIsRemovedWhileThePolicyIsTooBig(t *testing.T) {
	iamClient := newFakeIAM()
	const ordersARN = "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders"
	const billingARN = "arn:aws:sqs:us-east-1:123456789012:default-billing-service-orders"
	shared := []depsv1alpha1.SharedWithEntry{{Namespace: "default", Name: "fulfillment-service"}}
	billing := producerCR("default", "billing-service", shared, billingARN)
	k8s := newFakeK8sClient(producerCR("default", "checkout-service", shared, ordersARN), billing)
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service", UID: "uid-2",
		Spec: depsv1alpha1.AppDependenciesSpec{SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
			{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			{Namespace: "default", Name: "billing-service", ResourceName: "orders"},
		}}},
	}
	settings := RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}
	ledger, _, err := Ensure(context.Background(), iamClient, k8s, settings, consumer, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	policy := func() string {
		return iamClient.roles[roleName("default", "fulfillment-service")].policies[roleInlinePolicyName]
	}

	// Enough queues of its own to go over the limit, and billing revoked.
	for i := range 200 {
		name := fmt.Sprintf("a-queue-with-a-fairly-long-name-%03d", i)
		consumer.Spec.SQS.Resources = append(consumer.Spec.SQS.Resources, depsv1alpha1.SQSQueueSpec{Name: name})
		ledger = append(ledger, depsv1alpha1.ManagedResource{Type: "sqs", Name: name, ARN: "arn:aws:sqs:us-east-1:123456789012:default-fulfillment-service-" + name})
	}
	consumer.Status.ManagedResources = ledger
	billing.Spec.SQS.Resources[0].SharedWith = nil
	if err := k8s.Update(context.Background(), billing); err != nil {
		t.Fatal(err)
	}
	ledger, _, err = Ensure(context.Background(), iamClient, k8s, settings, consumer, ledger)
	if err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("Ensure() error = %v, want the size limit reported", err)
	}

	if strings.Contains(policy(), billingARN) {
		t.Errorf("the revoked queue is still in the policy: %s", policy())
	}
	if !strings.Contains(policy(), ordersARN) {
		t.Errorf("the queue still shared was dropped: %s", policy())
	}
	if strings.Contains(policy(), "a-queue-with-a-fairly-long-name") {
		t.Error("grants added while over the limit were written")
	}
	if entry, _ := status.FindManagedResource(ledger, resourceType, roleLedgerName); entry.AppliedDigest != "" {
		t.Errorf("the role still records digest %q of the policy before it was narrowed", entry.AppliedDigest)
	}
}

// A role that is no longer this CR's is not written to.
func TestNarrowRolePolicy_LeavesAnotherCRsRoleAlone(t *testing.T) {
	iamClient := newFakeIAM()
	cr := ownedCR("checkout-service")
	name := roleName("default", "checkout-service")
	const before = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:SendMessage"],"Resource":["arn:aws:sqs:us-east-1:123456789012:gone"]}]}`
	iamClient.roles[name] = &fakeRole{
		arn:      "arn:aws:iam::123456789012:role/" + name,
		tags:     map[string]string{"team": "someone-else"},
		policies: map[string]string{roleInlinePolicyName: before},
	}
	ledger := []depsv1alpha1.ManagedResource{{Type: resourceType, Name: roleLedgerName, ARN: iamClient.roles[name].arn}}

	if _, err := narrowRolePolicy(context.Background(), iamClient, cr, ledger, nil); err == nil {
		t.Error("narrowRolePolicy() = nil for a role tagged as someone else's")
	}
	if got := iamClient.roles[name].policies[roleInlinePolicyName]; got != before || iamClient.putRolePolicyCalls != 0 {
		t.Errorf("the policy was changed to %q", got)
	}
}

func TestWithoutRevoked(t *testing.T) {
	const queue = "arn:aws:sqs:us-east-1:123456789012:q"
	desired := `{"Version":"2012-10-17","Statement":[{"Sid":"sqs","Effect":"Allow","Action":["sqs:ReceiveMessage"],"Resource":["` + queue + `"]}]}`
	cases := map[string]struct {
		current string
		want    string // "" for nothing left
	}{
		"still allowed stays": {
			current: desired,
			want:    desired,
		},
		"a narrowed action set loses the resource": {
			current: `{"Version":"2012-10-17","Statement":[{"Sid":"sqs","Effect":"Allow","Action":["sqs:ReceiveMessage","sqs:SendMessage"],"Resource":["` + queue + `"]}]}`,
		},
		"a single string is read as a list": {
			current: `{"Version":"2012-10-17","Statement":[{"Sid":"sqs","Effect":"Allow","Action":"sqs:ReceiveMessage","Resource":"` + queue + `"}]}`,
			want:    desired,
		},
		"a single statement is read as a list": {
			current: `{"Version":"2012-10-17","Statement":{"Sid":"sqs","Effect":"Allow","Action":["sqs:ReceiveMessage"],"Resource":["` + queue + `"]}}`,
			want:    desired,
		},
		"a statement with a condition is dropped": {
			current: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:ReceiveMessage"],"Resource":["` + queue + `"],"Condition":{}}]}`,
		},
		"a statement with no actions is dropped": {
			current: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[],"Resource":["` + queue + `"]}]}`,
		},
		"an unreadable document keeps nothing": {
			current: `not json`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, _ := withoutRevoked(tc.current, desired)
			if tc.want == "" && got != "" {
				t.Errorf("withoutRevoked() = %s, want nothing left", got)
			}
			if tc.want != "" && !policyDocumentEquivalent(got, tc.want) {
				t.Errorf("withoutRevoked() = %s, want %s", got, tc.want)
			}
		})
	}
}
