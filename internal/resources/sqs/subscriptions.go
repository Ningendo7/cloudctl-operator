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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/awspolicy"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/iam"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

const resourceTypeSNS = "sns"
const subscriptionResourceType = SubscriptionResourceType

// SubscriptionResourceType is the ledger type of a queue's SNS subscription.
const SubscriptionResourceType = "sqssubscription"
const subscriptionLedgerSeparator = "/subscribes-to/"

// subscriptionLedgerName derives a deterministic, unique ledger key for
// one (queue, topic-reference) pair - unique per queue (the prefix
// CleanupSubscriptions matches on to scope itself to one queue's own
// entries) and per ref (so a queue subscribed to two topics gets two
// independent ledger entries).
func subscriptionLedgerName(queueName string, ref depsv1alpha1.ConsumeRef) string {
	return queueName + subscriptionLedgerSeparator + ref.Namespace + "/" + ref.Name + "/" + ref.ResourceName
}

// subscriptionAllowSid derives the queue resource-policy Sid for one
// subscription from its own ledger name, rather than from the ConsumeRef
// separately - so Ensure and Cleanup always compute the identical Sid
// from the same string, with nothing to keep in sync by hand. It is a hash:
// names can contain "-", so any readable joining of them can make two
// subscriptions share a Sid.
func subscriptionAllowSid(ledgerName string) string {
	sum := sha256.Sum256([]byte(ledgerName))
	return "cloudctl-sub-" + hex.EncodeToString(sum[:])[:16]
}

// legacySubscriptionAllowSid is the Sid earlier versions wrote, removed
// wherever the current one is written or removed.
func legacySubscriptionAllowSid(ledgerName string) string {
	return "cloudctl-sub-" + strings.ReplaceAll(ledgerName, "/", "-")
}

// resolveTopicARN resolves a ConsumeRef against a producer's sns section,
// authorized through sharedWith exactly like any other cross-CR
// reference. Builds a minimal stand-in CR from just namespace/name -
// resolveConsume (via iam.ResolveConsumeARN) only ever reads those two
// fields off the consumer - the same pattern kms.ResolveSharedKeyARN
// already establishes for this package's other cross-CR reference
// (encryption.kmsKeyRef), reused here rather than threading the whole CR
// object through Ensure/Cleanup's per-queue call chain.
func resolveTopicARN(ctx context.Context, k8sClient client.Client, namespace, crName string, ref depsv1alpha1.ConsumeRef) (string, bool, error) {
	consumer := &depsv1alpha1.AppDependencies{Namespace: namespace, Name: crName}
	return iam.ResolveConsumeARN(ctx, k8sClient, consumer, resourceTypeSNS, ref)
}

// EnsureSubscriptions creates a real SNS subscription (protocol "sqs")
// for each subscribesTo entry that's currently authorized, and grants
// the matching queue resource-policy statement so delivery actually
// works - an SQS-endpoint subscription needs both halves; AWS doesn't
// fail the Subscribe call if the policy grant is missing, it just
// silently drops every message the topic tries to deliver.
//
// An entry that doesn't resolve yet (producer CR not created, topic not
// reconciled there yet, sharedWith not granted) is skipped silently, the
// same forward-reference tolerance as collectGrants - the next reconcile
// picks it up once it resolves. A tracked subscription is re-checked once
// per trust window; the queue policy grants are checked every reconcile
// and written only when one is missing or differs.
func EnsureSubscriptions(
	ctx context.Context,
	snsClient cloudctlaws.SNSClient,
	sqsClient sqsAPI,
	k8sClient client.Client,
	namespace, crName, queueName, queueURL, queueARN string,
	subscribesTo []depsv1alpha1.ConsumeRef,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	var firstErr error
	var allows []subscriptionAllowStatement
	var legacy []string
	for _, ref := range subscribesTo {
		topicARN, ok, err := resolveTopicARN(ctx, k8sClient, namespace, crName, ref)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if !ok {
			continue
		}

		ledgerName := subscriptionLedgerName(queueName, ref)
		// Subscribe returns the existing ARN for an identical subscription,
		// so calling it once per trust window also brings back one that was
		// removed by hand or deleted along with a recreated topic.
		entry, found := status.FindManagedResource(ledger, subscriptionResourceType, ledgerName)
		if !found || status.NeedsRevalidation(entry) {
			out, err := snsClient.Subscribe(ctx, &sns.SubscribeInput{
				TopicArn:              aws.String(topicARN),
				Protocol:              aws.String("sqs"),
				Endpoint:              aws.String(queueARN),
				ReturnSubscriptionArn: true,
			})
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("subscribing queue %q to %s/%s/%s: %w", queueName, ref.Namespace, ref.Name, ref.ResourceName, err)
				}
				continue
			}
			now := metav1.Now()
			createdAt := now
			if found {
				createdAt = entry.CreatedAt
			}
			status.UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{
				Type:           subscriptionResourceType,
				Name:           ledgerName,
				ARN:            *out.SubscriptionArn,
				DeletionPolicy: depsv1alpha1.DeletionPolicyDelete,
				State:          depsv1alpha1.ManagedResourceStateVerified,
				CreatedAt:      createdAt,
				LastVerifiedAt: &now,
			})
			switch {
			case recordEvent == nil:
			case !found:
				recordEvent("Normal", "SubscriptionCreated",
					fmt.Sprintf("Subscribed queue %s to %s/%s/%s", queueName, ref.Namespace, ref.Name, ref.ResourceName))
			case entry.ARN != *out.SubscriptionArn:
				recordEvent("Warning", "SubscriptionRepaired",
					fmt.Sprintf("Subscription of queue %s to %s/%s/%s had disappeared and was recreated; messages published meanwhile were not delivered",
						queueName, ref.Namespace, ref.Name, ref.ResourceName))
			}
		}

		allows = append(allows, subscriptionAllow(subscriptionAllowSid(ledgerName), queueARN, topicARN))
		legacy = append(legacy, legacySubscriptionAllowSid(ledgerName))
	}
	if err := ensureSubscriptionAllows(ctx, sqsClient, queueURL, allows, legacy); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("granting subscribed topics send access to queue %q: %w", queueName, err)
	}
	return ledger, firstErr
}

// hasSubscriptionEntries reports whether the ledger tracks any subscription
// of the named queue.
func hasSubscriptionEntries(ledger []depsv1alpha1.ManagedResource, queueName string) bool {
	prefix := queueName + subscriptionLedgerSeparator
	for _, entry := range ledger {
		if entry.Type == subscriptionResourceType && strings.HasPrefix(entry.Name, prefix) {
			return true
		}
	}
	return false
}

// CleanupSubscriptions unsubscribes and revokes the queue-policy grant
// for any ledger-tracked subscription belonging to this queue that's
// either no longer declared in subscribesTo, or no longer authorized
// (the producer's sharedWith was revoked) - re-checked here, not just in
// Ensure, because a subscription is an active delivery path: unlike an
// IAM grant, which just stops being offered, a revoked subscription has
// to be actively torn down or the consumer keeps receiving messages it's
// no longer allowed to see.
func CleanupSubscriptions(
	ctx context.Context,
	snsClient cloudctlaws.SNSClient,
	sqsClient sqsAPI,
	k8sClient client.Client,
	namespace, crName, queueName, queueURL string,
	subscribesTo []depsv1alpha1.ConsumeRef,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	return cleanupSubscriptions(ctx, snsClient, sqsClient, k8sClient, namespace, crName, queueName,
		func() (string, error) { return queueURL, nil }, subscribesTo, ledger, recordEvent)
}

// cleanupSubscriptions is CleanupSubscriptions with the queue URL resolved
// only once a subscription is to be removed. "" is a queue that is gone.
func cleanupSubscriptions(
	ctx context.Context,
	snsClient cloudctlaws.SNSClient,
	sqsClient sqsAPI,
	k8sClient client.Client,
	namespace, crName, queueName string,
	resolveQueueURL func() (string, error),
	subscribesTo []depsv1alpha1.ConsumeRef,
	ledger []depsv1alpha1.ManagedResource,
	recordEvent status.EventRecorder,
) ([]depsv1alpha1.ManagedResource, error) {
	authorized := map[string]bool{}
	for _, ref := range subscribesTo {
		_, ok, err := resolveTopicARN(ctx, k8sClient, namespace, crName, ref)
		if err != nil {
			// A failed read is not a revocation: unsubscribing on it would
			// drop messages until the next pass.
			return ledger, err
		}
		if ok {
			authorized[subscriptionLedgerName(queueName, ref)] = true
		}
	}

	prefix := queueName + subscriptionLedgerSeparator
	var firstErr error
	for _, entry := range ledger {
		if entry.Type != subscriptionResourceType || !strings.HasPrefix(entry.Name, prefix) {
			continue
		}
		if authorized[entry.Name] {
			continue
		}
		queueURL, err := resolveQueueURL()
		if err != nil {
			return ledger, err
		}
		if err := removeSubscription(ctx, snsClient, sqsClient, queueURL, entry); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		status.RemoveManagedResource(&ledger, subscriptionResourceType, entry.Name)
		if recordEvent != nil {
			recordEvent("Normal", "SubscriptionRemoved", fmt.Sprintf("Unsubscribed queue %s: %s no longer declared or authorized", queueName, entry.Name))
		}
	}
	return ledger, firstErr
}

// removeSubscription unsubscribes and removes the topic's grant from the
// queue policy. With the queue gone, queueURL is "" and there is no policy to
// edit.
func removeSubscription(ctx context.Context, snsClient cloudctlaws.SNSClient, sqsClient sqsAPI, queueURL string, entry depsv1alpha1.ManagedResource) error {
	arn := entry.ARN
	var notFound *snstypes.NotFoundException
	if _, err := snsClient.Unsubscribe(ctx, &sns.UnsubscribeInput{SubscriptionArn: &arn}); err != nil && !errors.As(err, &notFound) {
		return fmt.Errorf("unsubscribing %q: %w", entry.Name, err)
	}
	if queueURL == "" {
		return nil
	}
	if err := removeSubscriptionAllow(ctx, sqsClient, queueURL, subscriptionAllowSid(entry.Name), legacySubscriptionAllowSid(entry.Name)); err != nil {
		return fmt.Errorf("revoking queue policy grant for %q: %w", entry.Name, err)
	}
	return nil
}

// subscriptionAllowStatement grants one SNS topic permission to deliver
// into this queue - scoped by SourceArn so a grant for one topic can
// never be (ab)used by a different one.
type subscriptionAllowStatement struct {
	Sid       string                       `json:"Sid"`
	Effect    string                       `json:"Effect"`
	Principal map[string]string            `json:"Principal"`
	Action    []string                     `json:"Action"`
	Resource  string                       `json:"Resource"`
	Condition map[string]map[string]string `json:"Condition"`
}

// subscriptionAllow lets one topic send to the queue. Without it Subscribe
// succeeds and AWS silently drops every message.
func subscriptionAllow(sid, queueArn, topicArn string) subscriptionAllowStatement {
	return subscriptionAllowStatement{
		Sid:       sid,
		Effect:    "Allow",
		Principal: map[string]string{"Service": "sns.amazonaws.com"},
		Action:    []string{"sqs:SendMessage"},
		Resource:  queueArn,
		Condition: map[string]map[string]string{"ArnEquals": {"aws:SourceArn": topicArn}},
	}
}

// ensureSubscriptionAllows merges allows into the queue policy by Sid, drops
// the legacy Sids, and writes only when something changed, to lose fewer
// concurrent edits.
func ensureSubscriptionAllows(ctx context.Context, sqsClient sqsAPI, queueURL string, allows []subscriptionAllowStatement, legacy []string) error {
	if len(allows) == 0 {
		return nil
	}
	doc, err := readPolicy(ctx, sqsClient, queueURL)
	if err != nil {
		return err
	}
	changed := false
	for _, sid := range legacy {
		var removed bool
		doc.Statement, removed = awspolicy.Remove(doc.Statement, sid)
		changed = changed || removed
	}
	for _, allow := range allows {
		statements, statementChanged, err := awspolicy.Upsert(doc.Statement, allow.Sid, allow)
		if err != nil {
			return err
		}
		doc.Statement, changed = statements, changed || statementChanged
	}
	if !changed {
		return nil
	}
	return writePolicy(ctx, sqsClient, queueURL, doc)
}

// removeSubscriptionAllow removes exactly the Sids named, leaving any other
// pre-existing policy statements (including other topics' own grants)
// untouched.
func removeSubscriptionAllow(ctx context.Context, sqsClient sqsAPI, queueURL string, sids ...string) error {
	doc, err := readPolicy(ctx, sqsClient, queueURL)
	if err != nil {
		return err
	}
	changed := false
	for _, sid := range sids {
		var removed bool
		doc.Statement, removed = awspolicy.Remove(doc.Statement, sid)
		changed = changed || removed
	}
	if !changed {
		return nil
	}
	if len(doc.Statement) == 0 {
		_, err := sqsClient.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
			QueueUrl:   &queueURL,
			Attributes: map[string]string{string(types.QueueAttributeNamePolicy): ""},
		})
		return err
	}
	return writePolicy(ctx, sqsClient, queueURL, doc)
}
