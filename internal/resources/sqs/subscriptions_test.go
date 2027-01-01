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

package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sns"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// policyStatementCount parses a queue's resource-policy JSON (empty string
// is valid - a cleared policy) and returns how many statements it has.
func policyStatementCount(t *testing.T, policyJSON string) int {
	t.Helper()
	if policyJSON == "" {
		return 0
	}
	var doc policyDocument
	if err := json.Unmarshal([]byte(policyJSON), &doc); err != nil {
		t.Fatalf("parsing policy JSON: %v", err)
	}
	return len(doc.Statement)
}

// fakeSNSSubscriber is a minimal stand-in for cloudctlaws.SNSClient,
// implementing only Subscribe/Unsubscribe for real (every other method
// panics if called - this package's subscription logic never calls them,
// and a panic surfaces that loudly instead of a silently-wrong zero value).
type fakeSNSSubscriber struct {
	subscriptions  map[string]string // topicArn+"|"+endpoint -> subscriptionArn
	nextID         int
	subscribeCalls int
	subscribeErr   error
	unsubscribeErr error
	unsubscribed   []string // subscriptionArns passed to Unsubscribe, in order
}

func newFakeSNSSubscriber() *fakeSNSSubscriber {
	return &fakeSNSSubscriber{subscriptions: map[string]string{}}
}

func (f *fakeSNSSubscriber) Subscribe(_ context.Context, in *sns.SubscribeInput, _ ...func(*sns.Options)) (*sns.SubscribeOutput, error) {
	if f.subscribeErr != nil {
		return nil, f.subscribeErr
	}
	f.subscribeCalls++
	// As in AWS, subscribing the same endpoint again returns the existing ARN.
	key := *in.TopicArn + "|" + *in.Endpoint
	if arn, ok := f.subscriptions[key]; ok {
		return &sns.SubscribeOutput{SubscriptionArn: &arn}, nil
	}
	f.nextID++
	arn := fmt.Sprintf("%s:subscription-%d", *in.TopicArn, f.nextID)
	f.subscriptions[key] = arn
	return &sns.SubscribeOutput{SubscriptionArn: &arn}, nil
}

func (f *fakeSNSSubscriber) Unsubscribe(_ context.Context, in *sns.UnsubscribeInput, _ ...func(*sns.Options)) (*sns.UnsubscribeOutput, error) {
	if f.unsubscribeErr != nil {
		return nil, f.unsubscribeErr
	}
	f.unsubscribed = append(f.unsubscribed, *in.SubscriptionArn)
	for k, v := range f.subscriptions {
		if v == *in.SubscriptionArn {
			delete(f.subscriptions, k)
		}
	}
	return &sns.UnsubscribeOutput{}, nil
}

func (f *fakeSNSSubscriber) CreateTopic(context.Context, *sns.CreateTopicInput, ...func(*sns.Options)) (*sns.CreateTopicOutput, error) {
	panic("not used by subscription tests")
}
func (f *fakeSNSSubscriber) GetTopicAttributes(context.Context, *sns.GetTopicAttributesInput, ...func(*sns.Options)) (*sns.GetTopicAttributesOutput, error) {
	panic("not used by subscription tests")
}
func (f *fakeSNSSubscriber) SetTopicAttributes(context.Context, *sns.SetTopicAttributesInput, ...func(*sns.Options)) (*sns.SetTopicAttributesOutput, error) {
	panic("not used by subscription tests")
}
func (f *fakeSNSSubscriber) ListTagsForResource(context.Context, *sns.ListTagsForResourceInput, ...func(*sns.Options)) (*sns.ListTagsForResourceOutput, error) {
	panic("not used by subscription tests")
}
func (f *fakeSNSSubscriber) TagResource(context.Context, *sns.TagResourceInput, ...func(*sns.Options)) (*sns.TagResourceOutput, error) {
	panic("not used by subscription tests")
}
func (f *fakeSNSSubscriber) UntagResource(context.Context, *sns.UntagResourceInput, ...func(*sns.Options)) (*sns.UntagResourceOutput, error) {
	panic("not used by subscription tests")
}
func (f *fakeSNSSubscriber) DeleteTopic(context.Context, *sns.DeleteTopicInput, ...func(*sns.Options)) (*sns.DeleteTopicOutput, error) {
	panic("not used by subscription tests")
}
func (f *fakeSNSSubscriber) ListSubscriptionsByTopic(context.Context, *sns.ListSubscriptionsByTopicInput, ...func(*sns.Options)) (*sns.ListSubscriptionsByTopicOutput, error) {
	panic("not used by subscription tests")
}

// newSubscriptionTestQueue seeds a fake SQS queue directly (bypassing
// Ensure/CreateQueue) with a deterministic ARN, mirroring how a real
// queue would already exist by the time subscription management runs
// against it.
func newSubscriptionTestQueue(sqsClient *fakeSQS, name string) (queueURL, queueARN string) {
	queueURL = "https://sqs.us-east-1.amazonaws.com/000000000000/" + name
	queueARN = "arn:aws:sqs:us-east-1:000000000000:" + name
	sqsClient.queues[name] = &fakeQueue{url: queueURL, arn: queueARN}
	return queueURL, queueARN
}

// newAuthorizedTopicProducer builds a producer CR that owns an SNS topic
// and has granted it to the given consumer - the fixture every
// authorized-resolution test in this file starts from.
func newAuthorizedTopicProducer(producerNS, producerName, topicName, topicARN, consumerNS, consumerName string) *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace: producerNS, Name: producerName,
		Spec: depsv1alpha1.AppDependenciesSpec{
			SNS: &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{
				{Name: topicName, SharedWith: []depsv1alpha1.SharedWithEntry{
					{Namespace: consumerNS, Name: consumerName},
				}},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "sns", Name: topicName, ARN: topicARN},
			},
		},
	}
}

func TestEnsureSubscriptions_CreatesSubscriptionAndGrantsQueuePolicy(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")

	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}

	ledgerName := subscriptionLedgerName("orders", ref)
	entry, entryFound := status.FindManagedResource(ledger, subscriptionResourceType, ledgerName)
	if !entryFound {
		t.Fatal("expected a ledger entry for the new subscription")
	}
	if entry.ARN == "" {
		t.Error("expected the ledger entry to record the real SubscriptionArn")
	}

	q := sqsClient.queues["orders"]
	if policyStatementCount(t, q.policy) == 0 {
		t.Error("expected a queue policy statement granting the topic send access")
	}
}

func TestEnsureSubscriptions_NotYetAuthorized_SkipsSilently(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).Build() // producer doesn't exist yet

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("expected no error for an unauthorized/not-yet-resolved ref, got %v", err)
	}
	if len(ledger) != 0 {
		t.Errorf("expected no ledger entry to be created, got %d", len(ledger))
	}
	if len(snsClient.subscriptions) != 0 {
		t.Error("expected no real Subscribe call to have been made")
	}
}

func TestEnsureSubscriptions_AlreadySubscribed_DoesNotResubscribeButReassertsPolicy(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("first EnsureSubscriptions() error = %v", err)
	}
	if len(snsClient.subscriptions) != 1 {
		t.Fatalf("expected exactly one real subscription after the first call, got %d", len(snsClient.subscriptions))
	}

	// Drift: something external wiped the queue policy. A second
	// reconcile should NOT call Subscribe again (already ledger-tracked),
	// but SHOULD repair the policy grant.
	sqsClient.queues["orders"].policy = ""
	ledger, err = EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, ledger, nil)
	if err != nil {
		t.Fatalf("second EnsureSubscriptions() error = %v", err)
	}
	if snsClient.subscribeCalls != 1 {
		t.Errorf("expected no Subscribe call within the trust window, got %d calls in total", snsClient.subscribeCalls)
	}
	if sqsClient.queues["orders"].policy == "" {
		t.Error("expected the queue policy grant to be reasserted after drift")
	}
	if len(ledger) != 1 {
		t.Errorf("expected exactly one ledger entry, got %d", len(ledger))
	}
}

// A subscription can vanish behind the ledger's back: unsubscribed by hand,
// or deleted with its topic when the producer's topic is recreated. Messages
// then never arrive while the queue reports Ready, so it is re-checked once
// per trust window.
func TestEnsureSubscriptions_RepairsASubscriptionThatVanished(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()
	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	ledger := []depsv1alpha1.ManagedResource{{
		Type: subscriptionResourceType, Name: subscriptionLedgerName("orders", ref),
		ARN: "arn:aws:sns:us-east-1:123456789012:events:gone", State: depsv1alpha1.ManagedResourceStateVerified,
		DeletionPolicy: depsv1alpha1.DeletionPolicyDelete, CreatedAt: stale, LastVerifiedAt: &stale,
	}}
	var events []string
	record := func(eventType, reason, _ string) { events = append(events, eventType+"/"+reason) }

	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, ledger, record)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}
	if len(snsClient.subscriptions) != 1 {
		t.Fatalf("expected the subscription to exist again, got %d", len(snsClient.subscriptions))
	}
	entry, _ := status.FindManagedResource(ledger, subscriptionResourceType, subscriptionLedgerName("orders", ref))
	for _, arn := range snsClient.subscriptions {
		if entry.ARN != arn {
			t.Errorf("ledger ARN = %q, want the live subscription %q", entry.ARN, arn)
		}
	}
	if entry.LastVerifiedAt == nil || !entry.LastVerifiedAt.After(stale.Time) {
		t.Error("expected LastVerifiedAt to be refreshed")
	}
	if !slices.Contains(events, "Warning/SubscriptionRepaired") {
		t.Errorf("expected a SubscriptionRepaired warning, got %v", events)
	}
}

func TestCleanupSubscriptions_RemovedFromSpec_Unsubscribes(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}

	// subscribesTo is now empty - the ref was removed from spec.
	ledger, err = CleanupSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL,
		nil, ledger, nil)
	if err != nil {
		t.Fatalf("CleanupSubscriptions() error = %v", err)
	}

	if len(snsClient.unsubscribed) != 1 {
		t.Fatalf("expected exactly one Unsubscribe call, got %d", len(snsClient.unsubscribed))
	}
	ledgerName := subscriptionLedgerName("orders", ref)
	if status.HasManagedResource(ledger, subscriptionResourceType, ledgerName) {
		t.Error("expected the ledger entry to be removed")
	}
	if policyStatementCount(t, sqsClient.queues["orders"].policy) != 0 {
		t.Error("expected the queue policy grant to be revoked")
	}
}

func TestCleanupSubscriptions_SharedWithRevoked_StillDeclared_Unsubscribes(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}

	// Producer revokes sharedWith, but the consumer's spec still declares
	// the ref (hasn't noticed/updated yet) - must still be torn down.
	producer.Spec.SNS.Resources[0].SharedWith = nil
	if err := k8sClient.Update(context.Background(), producer); err != nil {
		t.Fatalf("revoking sharedWith: %v", err)
	}

	ledger, err = CleanupSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL,
		[]depsv1alpha1.ConsumeRef{ref}, ledger, nil)
	if err != nil {
		t.Fatalf("CleanupSubscriptions() error = %v", err)
	}

	if len(snsClient.unsubscribed) != 1 {
		t.Fatalf("expected the revoked subscription to be torn down, got %d Unsubscribe calls", len(snsClient.unsubscribed))
	}
	ledgerName := subscriptionLedgerName("orders", ref)
	if status.HasManagedResource(ledger, subscriptionResourceType, ledgerName) {
		t.Error("expected the ledger entry to be removed")
	}
}

func TestCleanupSubscriptions_StillDeclaredAndAuthorized_LeavesAlone(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()

	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN,
		[]depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}

	ledger, err = CleanupSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL,
		[]depsv1alpha1.ConsumeRef{ref}, ledger, nil)
	if err != nil {
		t.Fatalf("CleanupSubscriptions() error = %v", err)
	}

	if len(snsClient.unsubscribed) != 0 {
		t.Errorf("expected the still-authorized subscription to be left alone, got %d Unsubscribe calls", len(snsClient.unsubscribed))
	}
	ledgerName := subscriptionLedgerName("orders", ref)
	if !status.HasManagedResource(ledger, subscriptionResourceType, ledgerName) {
		t.Error("expected the ledger entry to still be present")
	}
}

func TestSubscriptionLedgerName_UniquePerQueueAndRef(t *testing.T) {
	refA := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	refB := depsv1alpha1.ConsumeRef{Namespace: "team-c", Name: "billing-service", ResourceName: "invoices"}

	if subscriptionLedgerName("orders", refA) == subscriptionLedgerName("orders", refB) {
		t.Error("expected different refs on the same queue to produce different ledger names")
	}
	if subscriptionLedgerName("orders", refA) == subscriptionLedgerName("shipments", refA) {
		t.Error("expected the same ref on different queues to produce different ledger names")
	}
}

// withFailingCRReadsSub wraps c so that reading any AppDependencies fails, as
// a cache or API-server hiccup would, once *failing is true.
func withFailingCRReadsSub(c client.WithWatch, failing *bool) client.Client {
	return interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isCR := obj.(*depsv1alpha1.AppDependencies); isCR && *failing {
				return errors.New("injected: API server unavailable")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
}

func TestCleanupSubscriptions_KeepsSubscriptionsWhenTheTopicOwnerCannotBeRead(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	failing := false
	k8sClient := withFailingCRReadsSub(fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build(), &failing)
	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN, []depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}

	failing = true
	ledger, err = CleanupSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, []depsv1alpha1.ConsumeRef{ref}, ledger, nil)
	if err == nil {
		t.Fatal("expected an error, not an unsubscribe, when the topic owner can't be read")
	}
	if len(snsClient.unsubscribed) != 0 || len(snsClient.subscriptions) != 1 {
		t.Errorf("unsubscribed %v because the topic owner couldn't be read", snsClient.unsubscribed)
	}
	if !status.HasManagedResource(ledger, subscriptionResourceType, subscriptionLedgerName("orders", ref)) {
		t.Error("the subscription's ledger entry was dropped")
	}
}

func TestEnsureSubscriptions_WritesThePolicyOnlyWhenAGrantIsMissingOrDiffers(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	events := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	audit := newAuthorizedTopicProducer("team-c", "audit-service", "audit",
		"arn:aws:sns:us-east-1:123456789012:audit", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(events, audit).Build()
	refs := []depsv1alpha1.ConsumeRef{
		{Namespace: "team-b", Name: "platform-service", ResourceName: "events"},
		{Namespace: "team-c", Name: "audit-service", ResourceName: "audit"},
	}
	var ledger []depsv1alpha1.ManagedResource
	pass := func() {
		t.Helper()
		var err error
		ledger, err = EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
			"default", "checkout-service", "orders", queueURL, queueARN, refs, ledger, nil)
		if err != nil {
			t.Fatalf("EnsureSubscriptions() error = %v", err)
		}
	}
	q := sqsClient.queues["orders"]

	pass()
	if sqsClient.setQueueAttributesCalls != 1 || policyStatementCount(t, q.policy) != 2 {
		t.Fatalf("first pass: %d writes and %d statements, want one write with both grants", sqsClient.setQueueAttributesCalls, policyStatementCount(t, q.policy))
	}

	// A stored policy may come back with one-element lists collapsed, and
	// with statements someone else added.
	q.policy = strings.ReplaceAll(q.policy, `["sqs:SendMessage"]`, `"sqs:SendMessage"`)
	var doc policyDocument
	if err := json.Unmarshal([]byte(q.policy), &doc); err != nil {
		t.Fatal(err)
	}
	doc.Statement = append(doc.Statement, json.RawMessage(`{"Sid":"team-owned","Effect":"Allow","Principal":"*","Action":"sqs:GetQueueUrl","Resource":"*"}`))
	encoded, _ := json.Marshal(doc)
	q.policy = string(encoded)

	pass()
	if sqsClient.setQueueAttributesCalls != 1 {
		t.Fatalf("writes = %d after a pass with every grant in place, want still 1", sqsClient.setQueueAttributesCalls)
	}

	q.policy = strings.Replace(q.policy, "arn:aws:sns:us-east-1:123456789012:audit", "arn:aws:sns:us-east-1:123456789012:other", 1)
	pass()
	if sqsClient.setQueueAttributesCalls != 2 {
		t.Fatalf("writes = %d after a grant was changed by hand, want 2", sqsClient.setQueueAttributesCalls)
	}
	if !strings.Contains(q.policy, "team-owned") || !strings.Contains(q.policy, ":audit") || strings.Contains(q.policy, ":other") {
		t.Errorf("expected the grant repaired and the other statement kept, got %s", q.policy)
	}
}

func TestEnsure_ASubscribedQueueIsLookedUpOncePerPass(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()
	spec := &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{
		Name:         "orders",
		SubscribesTo: []depsv1alpha1.ConsumeRef{{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}},
	}}}

	ledger, err := Ensure(context.Background(), sqsClient, nil, snsClient, k8sClient, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	before := sqsClient.getQueueUrlCalls
	if _, err := Ensure(context.Background(), sqsClient, nil, snsClient, k8sClient, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if got := sqsClient.getQueueUrlCalls - before; got != 1 {
		t.Errorf("GetQueueUrl calls in a steady-state pass = %d, want 1", got)
	}
}

// Names can contain "-", so team-a/orders/events and team/a-orders/events
// read the same once their "/" become "-". Each topic still needs a grant of
// its own, or one topic's deliveries are dropped.
func TestEnsureSubscriptions_RefsThatReadAlikeGetAGrantEach(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "inbox")
	first := newAuthorizedTopicProducer("team-a", "orders", "events",
		"arn:aws:sns:us-east-1:123456789012:first", "default", "checkout-service")
	second := newAuthorizedTopicProducer("team", "a-orders", "events",
		"arn:aws:sns:us-east-1:123456789012:second", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(first, second).Build()
	refs := []depsv1alpha1.ConsumeRef{
		{Namespace: "team-a", Name: "orders", ResourceName: "events"},
		{Namespace: "team", Name: "a-orders", ResourceName: "events"},
	}
	var ledger []depsv1alpha1.ManagedResource
	pass := func(refs []depsv1alpha1.ConsumeRef) {
		t.Helper()
		var err error
		ledger, err = EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
			"default", "checkout-service", "inbox", queueURL, queueARN, refs, ledger, nil)
		if err != nil {
			t.Fatalf("EnsureSubscriptions() error = %v", err)
		}
	}
	q := sqsClient.queues["inbox"]

	pass(refs)
	if policyStatementCount(t, q.policy) != 2 || !strings.Contains(q.policy, ":first") || !strings.Contains(q.policy, ":second") {
		t.Fatalf("policy = %s, want a grant for each topic", q.policy)
	}
	writes := sqsClient.setQueueAttributesCalls
	pass(refs)
	if sqsClient.setQueueAttributesCalls != writes {
		t.Error("the policy is rewritten on a pass that changes nothing")
	}

	if _, err := CleanupSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "inbox", queueURL, refs[1:], ledger, nil); err != nil {
		t.Fatalf("CleanupSubscriptions() error = %v", err)
	}
	if policyStatementCount(t, q.policy) != 1 || !strings.Contains(q.policy, ":second") {
		t.Errorf("policy = %s, want only the remaining topic's grant", q.policy)
	}
}

// A queue granted by an earlier version keeps its statement under the old
// Sid. It is replaced, not left next to the new one where removing the
// subscription would never reach it.
func TestEnsureSubscriptions_ReplacesAGrantUnderTheOldSid(t *testing.T) {
	sqsClient := newFakeSQS()
	snsClient := newFakeSNSSubscriber()
	queueURL, queueARN := newSubscriptionTestQueue(sqsClient, "orders")
	producer := newAuthorizedTopicProducer("team-b", "platform-service", "events",
		"arn:aws:sns:us-east-1:123456789012:events", "default", "checkout-service")
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).WithObjects(producer).Build()
	ref := depsv1alpha1.ConsumeRef{Namespace: "team-b", Name: "platform-service", ResourceName: "events"}
	ledgerName := subscriptionLedgerName("orders", ref)
	old, err := json.Marshal(policyDocument{Version: "2012-10-17", Statement: []json.RawMessage{mustMarshal(t,
		subscriptionAllow(legacySubscriptionAllowSid(ledgerName), queueARN, "arn:aws:sns:us-east-1:123456789012:events"))}})
	if err != nil {
		t.Fatal(err)
	}
	sqsClient.queues["orders"].policy = string(old)

	ledger, err := EnsureSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, queueARN, []depsv1alpha1.ConsumeRef{ref}, nil, nil)
	if err != nil {
		t.Fatalf("EnsureSubscriptions() error = %v", err)
	}
	q := sqsClient.queues["orders"]
	if policyStatementCount(t, q.policy) != 1 || strings.Contains(q.policy, legacySubscriptionAllowSid(ledgerName)) ||
		!strings.Contains(q.policy, subscriptionAllowSid(ledgerName)) {
		t.Fatalf("policy = %s, want the grant under the new Sid only", q.policy)
	}

	// Removing the subscription removes a statement under the old Sid too.
	sqsClient.queues["orders"].policy = string(old)
	if _, err := CleanupSubscriptions(context.Background(), snsClient, sqsClient, k8sClient,
		"default", "checkout-service", "orders", queueURL, nil, ledger, nil); err != nil {
		t.Fatalf("CleanupSubscriptions() error = %v", err)
	}
	if policyStatementCount(t, q.policy) != 0 {
		t.Errorf("policy = %s, want the old grant removed with the subscription", q.policy)
	}
}

func mustMarshal(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
