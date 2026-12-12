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
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/smithy-go"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

const (
	testOIDCArn = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE"
	testOIDCURL = "oidc.eks.us-east-1.amazonaws.com/id/EXAMPLE"
)

func ownedCR(name string) *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: name, UID: "uid-1",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "sqs", Name: "orders", ARN: "arn:aws:sqs:us-east-1:123456789012:default-" + name + "-orders"},
			},
		},
	}
}

func TestEnsure_ReturnsNoRoleWhenNothingNeedsIAM(t *testing.T) {
	client := newFakeIAM()
	cr := &depsv1alpha1.AppDependencies{Namespace: "default", Name: "empty-cr", UID: "uid-1"}

	ledger, arn, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if arn != "" {
		t.Errorf("expected no role ARN for a CR needing no IAM, got %q", arn)
	}
	if len(ledger) != 0 {
		t.Errorf("expected an unchanged empty ledger, got %+v", ledger)
	}
	if len(client.roles) != 0 {
		t.Error("expected no role to have been created")
	}
}

func TestEnsure_ErrorsWhenOIDCNotConfiguredButNeeded(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{}, cr, nil)
	if err == nil {
		t.Fatal("expected an error when OIDC config is missing but a role is actually needed")
	}
	if len(client.roles) != 0 {
		t.Error("expected no role creation attempt without OIDC config")
	}
}

func TestEnsure_CreatesRoleWithTrustPolicyAndPermissions(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")

	ledger, arn, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if arn == "" {
		t.Fatal("expected a role ARN")
	}

	name := roleName("default", "checkout-service")
	role, ok := client.roles[name]
	if !ok {
		t.Fatalf("expected role %q to exist", name)
	}
	if !cloudctlaws.IsOwnedBy(role.tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the role to be tagged as owned by this CR")
	}

	trust, err := url.QueryUnescape(role.trustPolicy)
	if err != nil {
		t.Fatalf("failed to decode stored trust policy: %v", err)
	}
	if !strings.Contains(trust, "system:serviceaccount:default:checkout-service") {
		t.Errorf("expected the trust policy to scope to the default ServiceAccount name (the CR name), got %s", trust)
	}

	policy, ok := role.policies[roleInlinePolicyName]
	if !ok {
		t.Fatal("expected an inline permissions policy to be attached")
	}
	if !strings.Contains(policy, "sqs:SendMessage") {
		t.Errorf("expected the owned queue's full access to be in the policy, got %s", policy)
	}

	entry, entryFound := status.FindManagedResource(ledger, "iam", "role")
	if !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified || entry.ARN != arn {
		t.Errorf("expected a Verified iam/role ledger entry matching the returned ARN, got %+v", entry)
	}
}

func TestEnsure_UsesConfiguredServiceAccountName(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")
	cr.Spec.ServiceAccountName = "custom-sa"

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	role := client.roles[roleName("default", "checkout-service")]
	trust, _ := url.QueryUnescape(role.trustPolicy)
	if !strings.Contains(trust, "system:serviceaccount:default:custom-sa") {
		t.Errorf("expected the trust policy to use the configured ServiceAccount name, got %s", trust)
	}
}

func TestEnsure_IsIdempotentAndPreservesCreatedAt(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")

	ledger, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	firstEntry, _ := status.FindManagedResource(ledger, "iam", "role")

	ledger, _, err = Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, ledger)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	secondEntry, _ := status.FindManagedResource(ledger, "iam", "role")

	if !firstEntry.CreatedAt.Equal(&secondEntry.CreatedAt) {
		t.Errorf("expected CreatedAt to be preserved across reconciles, got %v then %v", firstEntry.CreatedAt, secondEntry.CreatedAt)
	}
	if len(client.roles) != 1 {
		t.Errorf("expected exactly one role to exist, not a duplicate, got %d", len(client.roles))
	}
}

func TestEnsure_CorrectsTrustPolicyDriftOnExistingRole(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")
	name := roleName("default", "checkout-service")
	client.roles[name] = &fakeRole{
		arn: "arn:aws:iam::123456789012:role/" + name,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
		trustPolicy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Principal":{"Service":"ec2.amazonaws.com"}}]}`,
		policies:    map[string]string{},
	}

	if _, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	trust, _ := url.QueryUnescape(client.roles[name].trustPolicy)
	if !strings.Contains(trust, "AssumeRoleWithWebIdentity") {
		t.Errorf("expected the stale EC2 trust policy to be corrected to the IRSA one, got %s", trust)
	}
}

func TestEnsure_DoesNotUpdateTrustPolicyWhenAlreadyCorrect(t *testing.T) {
	// Regression test for the URL-encoding fix: GetRole returns the trust
	// policy URL-encoded (confirmed via AWS's own docs). Comparing that
	// directly against a freshly-built plain-JSON policy would always
	// mismatch and call UpdateAssumeRolePolicy on every single reconcile
	// regardless of whether anything actually changed.
	client := newFakeIAM()
	cr := ownedCR("checkout-service")
	saName := "checkout-service"
	trustPolicy, err := buildTrustPolicy(testOIDCArn, testOIDCURL, "default", saName)
	if err != nil {
		t.Fatalf("buildTrustPolicy() error = %v", err)
	}

	name := roleName("default", "checkout-service")
	client.roles[name] = &fakeRole{
		arn: "arn:aws:iam::123456789012:role/" + name,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
		// Stored URL-encoded, matching what a real GetRole call returns.
		trustPolicy: url.QueryEscape(trustPolicy),
		policies:    map[string]string{},
	}
	client.updateAssumeRolePolicyErr = &fakeAWSError{code: "ShouldNotBeCalled"}

	if _, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil); err != nil {
		t.Fatalf("Ensure() error = %v — expected no UpdateAssumeRolePolicy call when the trust policy already matches", err)
	}
}

// TestEnsure_DoesNotCallPutRolePolicyWhenAlreadyCorrect mirrors
// TestEnsure_DoesNotUpdateTrustPolicyWhenAlreadyCorrect for the
// permissions policy: PutRolePolicy must not be called on every single
// reconcile regardless of whether the derived policy actually changed.
func TestEnsure_DoesNotCallPutRolePolicyWhenAlreadyCorrect(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")

	if _, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil); err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	callsAfterFirst := client.putRolePolicyCalls
	if callsAfterFirst == 0 {
		t.Fatal("expected the first Ensure() to write the policy at least once")
	}

	if _, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if client.putRolePolicyCalls != callsAfterFirst {
		t.Errorf("expected no additional PutRolePolicy call once the policy already matches, got %d more", client.putRolePolicyCalls-callsAfterFirst)
	}
}

// TestEnsure_CallsPutRolePolicyWhenGrantsChange is the other half: once
// the derived policy genuinely differs, the write must still happen.
func TestEnsure_CallsPutRolePolicyWhenGrantsChange(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")

	if _, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil); err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	callsAfterFirst := client.putRolePolicyCalls

	cr.Spec.SNS = &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{Name: "events"}}}
	cr.Status.ManagedResources = append(cr.Status.ManagedResources,
		depsv1alpha1.ManagedResource{Type: "sns", Name: "events", ARN: "arn:aws:sns:us-east-1:123456789012:default-checkout-service-events"})

	if _, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if client.putRolePolicyCalls != callsAfterFirst+1 {
		t.Errorf("expected exactly one more PutRolePolicy call once the grants changed, got %d more", client.putRolePolicyCalls-callsAfterFirst)
	}
	if !strings.Contains(client.roles[roleName("default", "checkout-service")].policies[roleInlinePolicyName], "sns:Publish") {
		t.Error("expected the updated policy to actually reflect the new grant")
	}
}

func TestEnsure_RefusesRoleOwnedByDifferentCR(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")
	name := roleName("default", "checkout-service")
	client.roles[name] = &fakeRole{
		arn:         "arn:aws:iam::123456789012:role/" + name,
		tags:        map[string]string{"team": "someone-else"},
		trustPolicy: "{}",
		policies:    map[string]string{},
	}

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error for a role name collision with a differently-owned role")
	}
}

func TestEnsure_ClassifiesPermissionErrorsAsNotRetryable(t *testing.T) {
	client := newFakeIAM()
	client.createRoleErr = &fakeAWSError{code: "AccessDenied", fault: smithy.FaultClient}
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected a permission-denied error to be classified as not retryable")
	}
}

func TestEnsure_ClassifiesTransientErrorsAsRetryable(t *testing.T) {
	client := newFakeIAM()
	client.createRoleErr = &fakeAWSError{code: "ServiceFailure", fault: smithy.FaultServer}
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !cloudctlaws.IsRetryable(err) {
		t.Error("expected a server-fault error to be classified as retryable")
	}
}

// TestEnsure_ClassifiesConcurrentModificationAsRetryable exercises
// CreateRole's real documented ConcurrentModification error
// ("multiple requests to change this object were submitted
// simultaneously... wait and retry") end-to-end through Ensure, not just
// in isolation against IsRetryable directly.
func TestEnsure_ClassifiesConcurrentModificationAsRetryable(t *testing.T) {
	client := newFakeIAM()
	client.createRoleErr = &fakeAWSError{code: "ConcurrentModification", fault: smithy.FaultClient}
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !cloudctlaws.IsRetryable(err) {
		t.Error("expected ConcurrentModification to be classified as retryable")
	}
}

// The following exercise real, documented CreateRole/PutRolePolicy errors
// that are client-fault by HTTP status and carry no special-cased
// retryable treatment - each should surface as a hard, non-retryable
// failure rather than being silently retried forever.

func TestEnsure_ClassifiesEntityAlreadyExistsAsNotRetryable(t *testing.T) {
	client := newFakeIAM()
	client.createRoleErr = &fakeAWSError{code: "EntityAlreadyExists", fault: smithy.FaultClient}
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected EntityAlreadyExists to be classified as not retryable")
	}
}

func TestEnsure_ClassifiesLimitExceededAsNotRetryable(t *testing.T) {
	client := newFakeIAM()
	client.createRoleErr = &fakeAWSError{code: "LimitExceeded", fault: smithy.FaultClient}
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected LimitExceeded to be classified as not retryable")
	}
}

func TestEnsure_ClassifiesInvalidInputAsNotRetryable(t *testing.T) {
	client := newFakeIAM()
	client.createRoleErr = &fakeAWSError{code: "InvalidInput", fault: smithy.FaultClient}
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected InvalidInput to be classified as not retryable")
	}
}

func TestEnsure_ClassifiesMalformedPolicyDocumentAsNotRetryable(t *testing.T) {
	client := newFakeIAM()
	client.putRolePolicyErr = &fakeAWSError{code: "MalformedPolicyDocument", fault: smithy.FaultClient}
	cr := ownedCR("checkout-service")

	_, _, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected MalformedPolicyDocument to be classified as not retryable")
	}
}

func TestEnsure_TruncatesRoleNameExceedingIAMLimit(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR(strings.Repeat("a", 70))

	_, arn, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if len(arn) == 0 {
		t.Fatal("expected a role to have been created despite the over-length name")
	}
	if len(roleName(cr.Namespace, cr.Name)) > iamRoleNameMaxLen {
		t.Errorf("computed role name is %d characters, want <= %d", len(roleName(cr.Namespace, cr.Name)), iamRoleNameMaxLen)
	}
}

func TestEnsure_GrantsConsumedResourceFromAnotherCR(t *testing.T) {
	client := newFakeIAM()
	producer := producerCR("default", "checkout-service", []depsv1alpha1.SharedWithEntry{
		{Namespace: "default", Name: "fulfillment-service", Access: depsv1alpha1.AccessLevelReadWrite},
	}, "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders")

	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service", UID: "uid-2",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}

	_, arn, err := Ensure(context.Background(), client, newFakeK8sClient(producer), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, consumer, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if arn == "" {
		t.Fatal("expected a role to be created for the consumer")
	}

	role := client.roles[roleName("default", "fulfillment-service")]
	policy := role.policies[roleInlinePolicyName]
	if !strings.Contains(policy, "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders") {
		t.Errorf("expected the consumed queue's ARN in the consumer's policy, got %s", policy)
	}
	if !strings.Contains(policy, "sqs:SendMessage") {
		t.Errorf("expected ReadWrite access (SendMessage) granted, got %s", policy)
	}
}

func TestPolicyDocumentEquivalent_IgnoresKeyOrderingDivergence(t *testing.T) {
	desired := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"arn:aws:iam::123456789012:oidc-provider/x"},"Action":"sts:AssumeRoleWithWebIdentity"}]}`
	// Same document, but with keys in a different order and URL-encoded -
	// a stored policy may come back reformatted rather than byte-identical
	// to what was submitted, so comparison must be semantic, not raw-string.
	reordered := `{"Statement":[{"Action":"sts:AssumeRoleWithWebIdentity","Principal":{"Federated":"arn:aws:iam::123456789012:oidc-provider/x"},"Effect":"Allow"}],"Version":"2012-10-17"}`
	currentEncoded := url.QueryEscape(reordered)

	if !policyDocumentEquivalent(currentEncoded, desired) {
		t.Error("expected differently-ordered but semantically identical policies to be equivalent")
	}
}

func TestPolicyDocumentEquivalent_AnIdenticalDocumentIsEquivalent(t *testing.T) {
	desired := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:SendMessage"],"Resource":["arn:aws:sqs:us-east-1:123456789012:q"]}]}`

	if !policyDocumentEquivalent(url.QueryEscape(desired), desired) {
		t.Error("expected a document identical to the desired one to be equivalent")
	}
}

func TestPolicyDocumentEquivalent_AOneItemListIsItsItem(t *testing.T) {
	stored := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:SendMessage","Resource":"arn:aws:sqs:us-east-1:123:a"}]}`
	desired := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:SendMessage"],"Resource":["arn:aws:sqs:us-east-1:123:a"]}]}`
	if !policyDocumentEquivalent(url.QueryEscape(stored), desired) {
		t.Error("a one-item list should match the bare item")
	}

	grown := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:SendMessage","sqs:DeleteMessage"],"Resource":["arn:aws:sqs:us-east-1:123:a"]}]}`
	if policyDocumentEquivalent(url.QueryEscape(stored), grown) {
		t.Error("an action added to the list is a real difference")
	}
}

func TestPolicyDocumentEquivalent_DetectsRealDifference(t *testing.T) {
	desired := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"arn:aws:iam::123456789012:oidc-provider/x"},"Action":"sts:AssumeRoleWithWebIdentity"}]}`
	different := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":{"Federated":"arn:aws:iam::123456789012:oidc-provider/x"},"Action":"sts:AssumeRoleWithWebIdentity"}]}`
	currentEncoded := url.QueryEscape(different)

	if policyDocumentEquivalent(currentEncoded, desired) {
		t.Error("expected a genuinely different policy to not be equivalent")
	}
}

func TestEnsure_ReportsSkippedConsumesButStillCreatesRoleForResolvedGrants(t *testing.T) {
	cr := ownedCR("checkout-service")
	cr.Spec.SQS.Consumes = []depsv1alpha1.ConsumeRef{
		{Namespace: "default", Name: "nonexistent-producer", ResourceName: "orders"},
	}
	client := newFakeIAM()

	_, arn, err := Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, nil)
	if arn == "" {
		t.Fatal("expected the role to still be created for the resolved owned grant")
	}
	if err == nil {
		t.Fatal("expected an error surfacing the unresolvable consume reference")
	}
	if !strings.Contains(err.Error(), "nonexistent-producer") {
		t.Errorf("expected the error to name the unresolved reference, got %v", err)
	}
}

func TestEnsure_ReadsTagsAndPolicyOnlyOncePerTrustWindow(t *testing.T) {
	client := newFakeIAM()
	cr := ownedCR("checkout-service")
	var ledger []depsv1alpha1.ManagedResource
	pass := func() {
		t.Helper()
		var err error
		if ledger, _, err = Ensure(context.Background(), client, newFakeK8sClient(), RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, cr, ledger); err != nil {
			t.Fatalf("Ensure() error = %v", err)
		}
	}
	reads := func() (int, int) { return client.listRoleTagsCalls, client.getRolePolicyCalls }

	pass()
	tags, policies := reads()
	firstVerified := ledger[0].LastVerifiedAt.Time

	pass()
	if gotTags, gotPolicies := reads(); gotTags != tags || gotPolicies != policies {
		t.Fatalf("inside the trust window: %d tag reads and %d policy reads, want none", gotTags-tags, gotPolicies-policies)
	}
	if !ledger[0].LastVerifiedAt.Time.Equal(firstVerified) {
		t.Error("a pass that didn't read the tags must not extend the trust window")
	}

	t.Run("a changed policy is written at once", func(t *testing.T) {
		cr.Spec.SQS.Resources = append(cr.Spec.SQS.Resources, depsv1alpha1.SQSQueueSpec{Name: "payments"})
		cr.Status.ManagedResources = append(cr.Status.ManagedResources, depsv1alpha1.ManagedResource{
			Type: "sqs", Name: "payments", ARN: "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-payments"})
		puts := client.putRolePolicyCalls
		pass()
		if client.putRolePolicyCalls != puts+1 {
			t.Errorf("PutRolePolicy calls = %d, want %d", client.putRolePolicyCalls, puts+1)
		}
	})

	t.Run("a role deleted by hand gets its policy back", func(t *testing.T) {
		delete(client.roles, roleName("default", "checkout-service"))
		pass()
		if len(client.roles[roleName("default", "checkout-service")].policies) == 0 {
			t.Error("the recreated role has no permissions policy")
		}
	})

	t.Run("once the window expires both are read again", func(t *testing.T) {
		expired := metav1.NewTime(time.Now().Add(-status.TrustWindow - time.Minute))
		ledger[0].LastVerifiedAt = &expired
		tags, policies := reads()
		pass()
		if gotTags, gotPolicies := reads(); gotTags == tags || gotPolicies == policies {
			t.Errorf("after the trust window: %d tag reads and %d policy reads, want both", gotTags-tags, gotPolicies-policies)
		}
		if !ledger[0].LastVerifiedAt.After(expired.Time) {
			t.Error("a pass that read the tags must restart the trust window")
		}
	})
}

func TestEnsure_RevokingOneOfTwoGrantsNarrowsThePolicy(t *testing.T) {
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
	ledger, _, err := Ensure(context.Background(), iamClient, k8s, RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, consumer, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	policy := func() string {
		return iamClient.roles[roleName("default", "fulfillment-service")].policies[roleInlinePolicyName]
	}
	if !strings.Contains(policy(), billingARN) || !strings.Contains(policy(), ordersARN) {
		t.Fatalf("test setup: expected both queues granted, got %s", policy())
	}

	billing.Spec.SQS.Resources[0].SharedWith = nil
	if err := k8s.Update(context.Background(), billing); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Ensure(context.Background(), iamClient, k8s, RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}, consumer, ledger); err == nil {
		t.Error("expected the revoked queue to be reported as not granted")
	}

	if strings.Contains(policy(), billingARN) {
		t.Errorf("the revoked queue is still in the policy: %s", policy())
	}
	if !strings.Contains(policy(), ordersARN) {
		t.Errorf("the queue still shared was dropped: %s", policy())
	}
}

// Pods keep the role ARN they started with, so a role named before
// --eks-cluster-name keeps its name; a CR's first role is the cluster's own.
func TestEnsure_EachClusterGetsItsOwnRoleAndExistingRolesKeepTheirNames(t *testing.T) {
	ctx := context.Background()
	settings := RoleSettings{OIDCProviderARN: testOIDCArn, OIDCProviderURL: testOIDCURL}
	client := newFakeIAM()
	cr := ownedCR("checkout-service")
	ledger, sharedARN, err := Ensure(ctx, client, newFakeK8sClient(), settings, cr, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	cloudctlaws.SetCluster("green", "uid-green")
	t.Cleanup(func() { cloudctlaws.SetCluster("", "") })
	entry, _ := status.FindManagedResource(ledger, "iam", "role")
	entry.LastVerifiedAt = nil
	status.UpsertManagedResource(&ledger, entry)
	if _, arn, err := Ensure(ctx, client, newFakeK8sClient(), settings, cr, ledger); err != nil || arn != sharedARN {
		t.Fatalf("Ensure() = %q, %v; want the existing role %q kept", arn, err, sharedARN)
	}
	if len(client.roles) != 1 {
		t.Errorf("expected no second role for a CR that has one, got %d", len(client.roles))
	}
	if got := client.roles[sharedRoleName("default", "checkout-service")].tags[cloudctlaws.ClusterTagKey]; got != "green" {
		t.Errorf("cluster tag on the kept role = %q, want it claimed for green", got)
	}

	newCR := ownedCR("payments")
	_, arn, err := Ensure(ctx, client, newFakeK8sClient(), settings, newCR, nil)
	if err != nil {
		t.Fatalf("Ensure() for a new CR error = %v", err)
	}
	if name := roleName("default", "payments"); name == sharedRoleName("default", "payments") || !strings.HasSuffix(arn, "/"+name) {
		t.Errorf("new CR's role = %q, want green's own name %q", arn, name)
	}

	id := cloudctlaws.NewIdentity("us-east-1", "123456789012")
	for _, tc := range []struct {
		cr, arn string
		ok      bool
	}{
		{"checkout-service", sharedARN, true},
		{"payments", arn, true},
		{"payments", "arn:aws:iam::123456789012:role/" + cloudctlaws.ClusterResourceName("blue", "default", "payments", "iam", "role", iamRoleNameMaxLen), false},
	} {
		err := CheckLedgerEntry(id, "default", tc.cr, depsv1alpha1.ManagedResource{Type: "iam", Name: "role", ARN: tc.arn})
		if (err == nil) != tc.ok {
			t.Errorf("CheckLedgerEntry(%s) = %v, want ok=%v", tc.arn, err, tc.ok)
		}
	}
}
