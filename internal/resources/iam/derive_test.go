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
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func newFakeK8sClient(objs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	if err := depsv1alpha1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

func TestCollectGrants_OwnedResourceAlwaysGrantedRegardlessOfSharing(t *testing.T) {
	// Directly validates that owned resources are never gated behind
	// sharedWith/consumes - declaring a dependency as your own already
	// implies needing to use it.
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "sqs", Name: "orders", ARN: "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders"},
			},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}
	if len(grants) != 1 || grants[0].resourceType != "sqs" || !grants[0].readWrite {
		t.Errorf("expected one full-access sqs grant, got %+v", grants)
	}
}

func TestCollectGrants_EncryptedOwnedSQSResourceAlsoGrantsItsDedicatedKey(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
				{Name: "orders", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "sqs", Name: "orders", ARN: "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders"},
				{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("sqs", "orders"), ARN: "arn:aws:kms:us-east-1:123456789012:key/dedicated-id"},
			},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}
	if len(grants) != 2 {
		t.Fatalf("expected an sqs grant and a kms grant, got %+v", grants)
	}

	var kmsGrant *grant
	for i := range grants {
		if grants[i].resourceType == "kms" {
			kmsGrant = &grants[i]
		}
	}
	if kmsGrant == nil {
		t.Fatal("expected a kms grant for the dedicated key")
	}
	if kmsGrant.arn != "arn:aws:kms:us-east-1:123456789012:key/dedicated-id" {
		t.Errorf("kms grant arn = %q, want the dedicated key's ARN", kmsGrant.arn)
	}
	if !kmsGrant.readWrite {
		t.Error("expected the kms grant to be full access, matching the owned queue it protects")
	}

	policy, err := buildPolicyDocument(grants)
	if err != nil {
		t.Fatalf("buildPolicyDocument: %v", err)
	}
	for _, action := range []string{kmsActionDecrypt, kmsActionGenerateDataKey} {
		if !strings.Contains(policy, action) {
			t.Errorf("expected derived policy to include %q, got %s", action, policy)
		}
	}
}

func TestCollectGrants_EncryptedOwnedSNSResourceAlsoGrantsItsDedicatedKey(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SNS: &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{
				{Name: "events", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "sns", Name: "events", ARN: "arn:aws:sns:us-east-1:123456789012:default-checkout-service-events"},
				{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("sns", "events"), ARN: "arn:aws:kms:us-east-1:123456789012:key/dedicated-id"},
			},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}

	var kmsGrant *grant
	for i := range grants {
		if grants[i].resourceType == "kms" {
			kmsGrant = &grants[i]
		}
	}
	if kmsGrant == nil {
		t.Fatal("expected a kms grant for the dedicated key")
	}
	if kmsGrant.arn != "arn:aws:kms:us-east-1:123456789012:key/dedicated-id" {
		t.Errorf("kms grant arn = %q, want the dedicated key's ARN", kmsGrant.arn)
	}
}

func TestCollectGrants_EncryptedOwnedS3ResourceAlsoGrantsItsDedicatedKey(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			S3: &depsv1alpha1.S3Spec{Resources: []depsv1alpha1.S3BucketSpec{
				{Name: "receipts", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "s3", Name: "receipts", ARN: "arn:aws:s3:::default-checkout-service-receipts-ab12cd34"},
				{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("s3", "receipts"), ARN: "arn:aws:kms:us-east-1:123456789012:key/dedicated-id"},
			},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}

	var kmsGrant *grant
	for i := range grants {
		if grants[i].resourceType == "kms" {
			kmsGrant = &grants[i]
		}
	}
	if kmsGrant == nil {
		t.Fatal("expected a kms grant for the dedicated key")
	}
	if kmsGrant.arn != "arn:aws:kms:us-east-1:123456789012:key/dedicated-id" {
		t.Errorf("kms grant arn = %q, want the dedicated key's ARN", kmsGrant.arn)
	}
}

func TestCollectGrants_EncryptedOwnedDynamoDBResourceAlsoGrantsItsDedicatedKey(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			DynamoDB: &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
				{Name: "sessions", PartitionKey: "id", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "dynamodb", Name: "sessions", ARN: "arn:aws:dynamodb:us-east-1:123456789012:table/default-checkout-service-sessions"},
				{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("dynamodb", "sessions"), ARN: "arn:aws:kms:us-east-1:123456789012:key/dedicated-id"},
			},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}

	var kmsGrant *grant
	for i := range grants {
		if grants[i].resourceType == "kms" {
			kmsGrant = &grants[i]
		}
	}
	if kmsGrant == nil {
		t.Fatal("expected a kms grant for the dedicated key")
	}
	if kmsGrant.arn != "arn:aws:kms:us-east-1:123456789012:key/dedicated-id" {
		t.Errorf("kms grant arn = %q, want the dedicated key's ARN", kmsGrant.arn)
	}
}

func TestCollectGrants_UnencryptedOwnedSQSResourceGrantsNoKMSAccess(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "sqs", Name: "orders", ARN: "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders"},
			},
		},
	}

	grants, _, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)
	for _, g := range grants {
		if g.resourceType == "kms" {
			t.Fatalf("expected no kms grant for a queue with no encryption declared, got %+v", g)
		}
	}
}

func TestCollectGrants_OwnedResourceWithoutLedgerEntryIsSkippedWithReason(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}},
		},
		// No ManagedResources - as if creation hasn't succeeded yet.
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)
	if len(grants) != 0 {
		t.Errorf("expected no grants for an unreconciled owned resource, got %+v", grants)
	}
	if len(skipped) != 1 || !strings.Contains(skipped[0], "orders") {
		t.Errorf("expected a skip reason naming the unreconciled resource, got %v", skipped)
	}
}

func producerCR(namespace, name string, sharedWith []depsv1alpha1.SharedWithEntry, arn string) *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace: namespace, Name: name,
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
				{Name: "orders", SharedWith: sharedWith},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{
			ManagedResources: []depsv1alpha1.ManagedResource{
				{Type: "sqs", Name: "orders", ARN: arn},
			},
		},
	}
}

func TestCollectGrants_ConsumedResourceGrantedWhenSharedWithMatches(t *testing.T) {
	producer := producerCR("default", "checkout-service", []depsv1alpha1.SharedWithEntry{
		{Namespace: "default", Name: "fulfillment-service", Access: depsv1alpha1.AccessLevelReadWrite},
	}, "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders")

	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), consumer)
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}
	if len(grants) != 1 || !grants[0].readWrite {
		t.Errorf("expected one ReadWrite sqs grant, got %+v", grants)
	}
}

func TestCollectGrants_ConsumedResourceDefaultsToReadOnly(t *testing.T) {
	producer := producerCR("default", "checkout-service", []depsv1alpha1.SharedWithEntry{
		{Namespace: "default", Name: "fulfillment-service"}, // Access left unset
	}, "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders")

	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}

	grants, _, _ := collectGrants(context.Background(), newFakeK8sClient(producer), consumer)
	if len(grants) != 1 || grants[0].readWrite {
		t.Errorf("expected an unset Access to default to ReadOnly, got %+v", grants)
	}
}

const consumedKeyARN = "arn:aws:kms:us-east-1:123456789012:key/producer-key"

// encryptedProducer shares an SQS queue encrypted with either its dedicated
// key or a key it declares.
func encryptedProducer(encryption *depsv1alpha1.EncryptionSpec, keyLedgerName string, keyInLedger bool) *depsv1alpha1.AppDependencies {
	producer := producerCR("default", "checkout-service", []depsv1alpha1.SharedWithEntry{
		{Namespace: "default", Name: "fulfillment-service", Access: depsv1alpha1.AccessLevelReadWrite},
	}, "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders")
	producer.Spec.SQS.Resources[0].Encryption = encryption
	if keyInLedger {
		producer.Status.ManagedResources = append(producer.Status.ManagedResources,
			depsv1alpha1.ManagedResource{Type: "kms", Name: keyLedgerName, ARN: consumedKeyARN})
	}
	return producer
}

func ordersConsumer() *depsv1alpha1.AppDependencies {
	return &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}
}

// Sending to or receiving from an SSE-KMS queue needs the key too, or the
// consumer's workload gets AccessDenied while both CRs report Ready.
func TestCollectGrants_ConsumedEncryptedResourceAlsoGrantsItsKey(t *testing.T) {
	producer := encryptedProducer(&depsv1alpha1.EncryptionSpec{Enabled: true},
		cloudctlaws.DedicatedKeyLedgerName("sqs", "orders"), true)

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), ordersConsumer())
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}
	key := findGrant(grants, "kms")
	if key == nil || key.arn != consumedKeyARN || !key.readWrite {
		t.Errorf("expected a read-write kms grant on %s, got %+v", consumedKeyARN, grants)
	}
}

func TestCollectGrants_ConsumedResourceUsingADeclaredKeyGrantsThatKey(t *testing.T) {
	producer := encryptedProducer(&depsv1alpha1.EncryptionSpec{KMSKeyRef: "shared"}, "shared", true)
	producer.Spec.SQS.Resources[0].SharedWith[0].Access = ""

	grants, _, _ := collectGrants(context.Background(), newFakeK8sClient(producer), ordersConsumer())
	key := findGrant(grants, "kms")
	if key == nil || key.arn != consumedKeyARN || key.readWrite {
		t.Errorf("expected a read-only kms grant on %s, got %+v", consumedKeyARN, grants)
	}
}

// Granting the resource without its key would hand the workload a policy
// that fails on every call, so the consume waits for the key instead.
func TestCollectGrants_ConsumedResourceWhoseKeyIsNotReconciledYetIsSkipped(t *testing.T) {
	producer := encryptedProducer(&depsv1alpha1.EncryptionSpec{Enabled: true},
		cloudctlaws.DedicatedKeyLedgerName("sqs", "orders"), false)

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), ordersConsumer())
	if len(grants) != 0 {
		t.Errorf("expected no grants until the key is reconciled, got %+v", grants)
	}
	if len(skipped) != 1 || !strings.Contains(skipped[0], "key") {
		t.Errorf("expected one skip reason naming the key, got %v", skipped)
	}
}

// DynamoDB uses the key on the caller's behalf through its own grant, so a
// consumer needs no key permission.
func TestCollectGrants_ConsumedEncryptedTableGrantsNoKey(t *testing.T) {
	producer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			DynamoDB: &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{
				Name:       "sessions",
				Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true},
				SharedWith: []depsv1alpha1.SharedWithEntry{{Namespace: "default", Name: "fulfillment-service"}},
			}}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: "dynamodb", Name: "sessions", ARN: "arn:aws:dynamodb:us-east-1:123456789012:table/sessions"},
			{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("dynamodb", "sessions"), ARN: consumedKeyARN},
		}},
	}
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			DynamoDB: &depsv1alpha1.DynamoDBSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "sessions"},
			}},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), consumer)
	if len(skipped) != 0 || len(grants) != 1 || grants[0].resourceType != "dynamodb" {
		t.Errorf("expected only the table grant, got grants=%+v skipped=%v", grants, skipped)
	}
}

func findGrant(grants []grant, resourceType string) *grant {
	for i := range grants {
		if grants[i].resourceType == resourceType {
			return &grants[i]
		}
	}
	return nil
}

func TestCollectGrants_SkipsWhenProducerNotFound(t *testing.T) {
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), consumer)
	if len(grants) != 0 {
		t.Errorf("expected no grants when the producer doesn't exist, got %+v", grants)
	}
	if len(skipped) != 1 || !strings.Contains(skipped[0], "not found") {
		t.Errorf("expected a 'producer CR not found' reason, got %v", skipped)
	}
}

func TestCollectGrants_SkipsWhenResourceNotDeclaredOnProducer(t *testing.T) {
	producer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{SQS: &depsv1alpha1.SQSSpec{}}, // no "orders" declared
	}
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}

	_, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), consumer)
	if len(skipped) != 1 || !strings.Contains(skipped[0], "not declared") {
		t.Errorf("expected a 'resource not declared' reason, got %v", skipped)
	}
}

func TestCollectGrants_SkipsWhenNotAuthorized(t *testing.T) {
	producer := producerCR("default", "checkout-service", nil, "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders")
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}

	_, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), consumer)
	if len(skipped) != 1 || !strings.Contains(skipped[0], "not authorized") {
		t.Errorf("expected a 'not authorized' reason, got %v", skipped)
	}
}

func TestCollectGrants_SkipsWhenProducerResourceNotYetReconciled(t *testing.T) {
	producer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
				{Name: "orders", SharedWith: []depsv1alpha1.SharedWithEntry{{Namespace: "default", Name: "fulfillment-service"}}},
			}},
		},
		// No ManagedResources yet.
	}
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Consumes: []depsv1alpha1.ConsumeRef{
				{Namespace: "default", Name: "checkout-service", ResourceName: "orders"},
			}},
		},
	}

	_, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), consumer)
	if len(skipped) != 1 || !strings.Contains(skipped[0], "not reconciled") {
		t.Errorf("expected a 'not reconciled' reason, got %v", skipped)
	}
}

func TestBuildPolicyDocument_S3ProducesBucketAndObjectStatements(t *testing.T) {
	doc, err := buildPolicyDocument([]grant{{resourceType: "s3", arn: "arn:aws:s3:::my-bucket", readWrite: false}})
	if err != nil {
		t.Fatalf("buildPolicyDocument() error = %v", err)
	}

	var parsed policyDocument
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatalf("failed to parse generated policy: %v", err)
	}
	if len(parsed.Statement) != 2 {
		t.Fatalf("expected two statements (bucket-level + object-level) for one s3 grant, got %d", len(parsed.Statement))
	}

	var bucketStmt, objectStmt *policyStatement
	for i := range parsed.Statement {
		switch parsed.Statement[i].Resource[0] {
		case "arn:aws:s3:::my-bucket":
			bucketStmt = &parsed.Statement[i]
		case "arn:aws:s3:::my-bucket/*":
			objectStmt = &parsed.Statement[i]
		}
	}
	if bucketStmt == nil || objectStmt == nil {
		t.Fatalf("expected one bucket-scoped and one object-scoped statement, got %+v", parsed.Statement)
	}
	if !containsAction(bucketStmt.Action, "s3:ListBucket") {
		t.Error("expected ListBucket on the bucket-level statement")
	}
	if containsAction(objectStmt.Action, "s3:ListBucket") {
		t.Error("expected ListBucket to NOT appear on the object-level statement")
	}
	if !containsAction(objectStmt.Action, "s3:GetObject") {
		t.Error("expected GetObject on the object-level statement")
	}
	if containsAction(objectStmt.Action, "s3:PutObject") {
		t.Error("expected PutObject to be excluded for a ReadOnly grant")
	}
}

func TestBuildPolicyDocument_ReadWriteAddsWriteActions(t *testing.T) {
	doc, err := buildPolicyDocument([]grant{{resourceType: "sqs", arn: "arn:aws:sqs:us-east-1:123456789012:orders", readWrite: true}})
	if err != nil {
		t.Fatalf("buildPolicyDocument() error = %v", err)
	}
	var parsed policyDocument
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatalf("failed to parse generated policy: %v", err)
	}
	if len(parsed.Statement) != 1 {
		t.Fatalf("expected one statement for one sqs grant, got %d", len(parsed.Statement))
	}
	if !containsAction(parsed.Statement[0].Action, "sqs:SendMessage") {
		t.Error("expected SendMessage to be included for a ReadWrite grant")
	}
	if !containsAction(parsed.Statement[0].Action, "sqs:DeleteMessage") {
		t.Error("expected DeleteMessage (baseline) to still be included alongside ReadWrite actions")
	}
}

func TestBuildPolicyDocument_ReadOnlyExcludesWriteActions(t *testing.T) {
	doc, err := buildPolicyDocument([]grant{{resourceType: "sqs", arn: "arn:aws:sqs:us-east-1:123456789012:orders", readWrite: false}})
	if err != nil {
		t.Fatalf("buildPolicyDocument() error = %v", err)
	}
	var parsed policyDocument
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatalf("failed to parse generated policy: %v", err)
	}
	if containsAction(parsed.Statement[0].Action, "sqs:SendMessage") {
		t.Error("expected SendMessage to be excluded for a ReadOnly grant")
	}
}

func containsAction(actions []string, want string) bool {
	return slices.Contains(actions, want)
}

// keyReferencingCR builds a CR that declares one key under kms.resources
// and has a queue encrypted through kmsKeyRef, with the key's ledger entry
// present or not. Keys are never shared across CRs, so the role gets access
// to the key as an owned resource.
func keyReferencingCR(keyInLedger bool) *depsv1alpha1.AppDependencies {
	ledger := []depsv1alpha1.ManagedResource{
		{Type: "sqs", Name: "orders", ARN: "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders"},
	}
	if keyInLedger {
		ledger = append(ledger, depsv1alpha1.ManagedResource{Type: "kms", Name: "shared-key", ARN: "arn:aws:kms:us-east-1:123456789012:key/shared-id"})
	}
	return &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			KMS: &depsv1alpha1.KMSSpec{Resources: []depsv1alpha1.KMSKeySpec{{Name: "shared-key"}}},
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
				{Name: "orders", Encryption: &depsv1alpha1.EncryptionSpec{KMSKeyRef: "shared-key"}},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: ledger},
	}
}

func TestCollectGrants_ResourceEncryptedViaKMSKeyRefCanUseItsOwnKey(t *testing.T) {
	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), keyReferencingCR(true))
	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}

	var kmsGrants []grant
	for _, g := range grants {
		if g.resourceType == "kms" {
			kmsGrants = append(kmsGrants, g)
		}
	}
	if len(kmsGrants) != 1 {
		t.Fatalf("expected exactly one kms grant (the key is granted once, however many resources reference it), got %+v", kmsGrants)
	}
	if kmsGrants[0].arn != "arn:aws:kms:us-east-1:123456789012:key/shared-id" || !kmsGrants[0].readWrite {
		t.Errorf("expected full access to the declared key, got %+v", kmsGrants[0])
	}

	policy, err := buildPolicyDocument(grants)
	if err != nil {
		t.Fatalf("buildPolicyDocument: %v", err)
	}
	for _, action := range []string{kmsActionDecrypt, kmsActionGenerateDataKey} {
		if !strings.Contains(policy, action) {
			t.Errorf("expected derived policy to include %q, got %s", action, policy)
		}
	}
}

func TestCollectGrants_KMSKeyNotCreatedYetIsReportedNotSilentlyDropped(t *testing.T) {
	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(), keyReferencingCR(false))
	for _, g := range grants {
		if g.resourceType == "kms" {
			t.Fatalf("expected no kms grant before the key exists, got %+v", g)
		}
	}
	if len(skipped) != 1 || !strings.Contains(skipped[0], "not reconciled yet") {
		t.Errorf("expected a 'not reconciled yet' reason for the missing key, got %v", skipped)
	}
}

func policyActions(t *testing.T, grants []grant) []string {
	t.Helper()
	doc, err := buildPolicyDocument(grants)
	if err != nil {
		t.Fatalf("buildPolicyDocument() error = %v", err)
	}
	var parsed policyDocument
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatalf("policy is not JSON: %v", err)
	}
	var actions []string
	for _, st := range parsed.Statement {
		actions = append(actions, st.Action...)
	}
	return actions
}

// A consumer that could subscribe could point the owner's topic at any
// endpoint, and that subscription would keep receiving after the owner
// revoked it. Consumers get messages through subscribesTo instead, which
// the operator removes on revocation.
func TestCollectGrants_TopicConsumersCannotSubscribeButOwnersCan(t *testing.T) {
	const topicARN = "arn:aws:sns:us-east-1:123456789012:default-checkout-service-events"
	producer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{SNS: &depsv1alpha1.SNSSpec{Resources: []depsv1alpha1.SNSTopicSpec{{
			Name: "events", SharedWith: []depsv1alpha1.SharedWithEntry{
				{Namespace: "default", Name: "fulfillment-service", Access: depsv1alpha1.AccessLevelReadWrite},
			},
		}}}},
		Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: "sns", Name: "events", ARN: topicARN},
		}},
	}
	consumer := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "fulfillment-service",
		Spec: depsv1alpha1.AppDependenciesSpec{SNS: &depsv1alpha1.SNSSpec{Consumes: []depsv1alpha1.ConsumeRef{
			{Namespace: "default", Name: "checkout-service", ResourceName: "events"},
		}}},
	}
	k8sClient := newFakeK8sClient(producer)

	consumed, _, err := collectGrants(context.Background(), k8sClient, consumer)
	if err != nil {
		t.Fatalf("collectGrants(consumer) error = %v", err)
	}
	actions := policyActions(t, consumed)
	if slices.Contains(actions, "sns:Subscribe") || slices.Contains(actions, "sns:Unsubscribe") {
		t.Errorf("a consumer can subscribe: %v", actions)
	}
	if !slices.Contains(actions, "sns:Publish") {
		t.Errorf("a ReadWrite consumer should still publish: %v", actions)
	}

	owned, _, err := collectGrants(context.Background(), k8sClient, producer)
	if err != nil {
		t.Fatalf("collectGrants(owner) error = %v", err)
	}
	if !slices.Contains(policyActions(t, owned), "sns:Subscribe") {
		t.Error("the topic's owner should keep sns:Subscribe on its own topic")
	}
}

func TestSkippedToError_StaysWithinTheMessageLimit(t *testing.T) {
	skipped := make([]string, 400)
	for i := range skipped {
		skipped[i] = fmt.Sprintf("team-a/consumer consumes team-b/producer-%03d's %q: not reconciled there yet", i, "orders")
	}
	err := skippedToError(skipped)
	if err == nil || len(err.Error()) > status.MaxMessageLength+200 {
		t.Fatalf("expected an error of about %d bytes at most, got %d", status.MaxMessageLength, len(err.Error()))
	}
	if !strings.Contains(err.Error(), "… and ") {
		t.Errorf("expected the error to say how many were left out: %.120s", err.Error())
	}
}

func TestEnsureRole_TakesOverARoleFromTheUIDItWasTold(t *testing.T) {
	for name, tc := range map[string]struct {
		from        string
		transferred bool
	}{"the previous UID": {"old-uid", true}, "a different UID": {"another-uid", false}, "no UID": {"", false}} {
		t.Run(name, func(t *testing.T) {
			iamClient := newFakeIAM()
			role := roleName("default", "checkout-service")
			iamClient.roles[role] = &fakeRole{
				arn: "arn:aws:iam::123456789012:role/" + role, policies: map[string]string{},
				tags: map[string]string{
					cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
					cloudctlaws.OwnerUIDTagKey: "old-uid",
					"team":                     "payments",
				},
			}
			ctx := cloudctlaws.WithAdoptFromUID(context.Background(), tc.from)
			_, _, err := ensureRole(ctx, iamClient, "default", "checkout-service", "new-uid", desiredRole{name: role, trustPolicy: "{}"}, true)

			tags := iamClient.roles[role].tags
			if !tc.transferred {
				if err == nil || tags[cloudctlaws.OwnerUIDTagKey] != "old-uid" {
					t.Fatalf("expected a refusal that leaves the tags alone, got err=%v tags=%v", err, tags)
				}
				return
			}
			if err != nil {
				t.Fatalf("ensureRole() error = %v", err)
			}
			if tags[cloudctlaws.OwnerUIDTagKey] != "new-uid" || tags["team"] != "payments" {
				t.Errorf("expected the new UID with other tags kept, got %v", tags)
			}
		})
	}
}

// Transactions are authorized by the item actions they contain: IAM has no
// TransactGetItems or TransactWriteItems action, and a policy that names them
// grants nothing.
func TestBuildPolicyDocument_DynamoDBCoversIndexesAndLeavesOutActionsIAMDoesNotHave(t *testing.T) {
	const table = "arn:aws:dynamodb:us-east-1:123456789012:table/sessions"
	statementFor := func(readWrite bool) policyStatement {
		t.Helper()
		doc, err := buildPolicyDocument([]grant{{resourceType: "dynamodb", arn: table, readWrite: readWrite}})
		if err != nil {
			t.Fatal(err)
		}
		var parsed policyDocument
		if err := json.Unmarshal([]byte(doc), &parsed); err != nil || len(parsed.Statement) != 1 {
			t.Fatalf("expected one statement, got %v (%v)", parsed.Statement, err)
		}
		return parsed.Statement[0]
	}

	readOnly := statementFor(false)
	if !slices.Equal(readOnly.Resource, []string{table, table + "/index/*"}) {
		t.Errorf("Resource = %v, want the table and its indexes", readOnly.Resource)
	}
	for _, notAnAction := range []string{"dynamodb:TransactGetItems", "dynamodb:TransactWriteItems"} {
		for _, readWrite := range []bool{false, true} {
			if containsAction(statementFor(readWrite).Action, notAnAction) {
				t.Errorf("%s is not an IAM action, but the grant (readWrite=%v) names it", notAnAction, readWrite)
			}
		}
	}
	for _, write := range []string{"dynamodb:ConditionCheckItem", "dynamodb:PutItem"} {
		if containsAction(readOnly.Action, write) {
			t.Errorf("a read-only grant must not allow %s", write)
		}
		if !containsAction(statementFor(true).Action, write) {
			t.Errorf("expected a ReadWrite grant to allow %s", write)
		}
	}
}

func TestBuildPolicyDocument_S3ReadWriteCanAbortItsMultipartUploads(t *testing.T) {
	object := func(readWrite bool) policyStatement {
		t.Helper()
		doc, err := buildPolicyDocument([]grant{{resourceType: "s3", arn: "arn:aws:s3:::my-bucket", readWrite: readWrite}})
		if err != nil {
			t.Fatal(err)
		}
		var parsed policyDocument
		if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
			t.Fatal(err)
		}
		for _, s := range parsed.Statement {
			if slices.Contains(s.Resource, "arn:aws:s3:::my-bucket/*") {
				return s
			}
		}
		t.Fatal("no object-level statement")
		return policyStatement{}
	}
	if !containsAction(object(true).Action, "s3:AbortMultipartUpload") {
		t.Error("expected ReadWrite to allow AbortMultipartUpload")
	}
	if containsAction(object(false).Action, "s3:AbortMultipartUpload") {
		t.Error("a read-only grant must not allow AbortMultipartUpload")
	}
}

func kmsGrants(grants []grant) map[string]grant {
	keys := map[string]grant{}
	for _, g := range grants {
		if g.resourceType == "kms" {
			if _, dup := keys[g.arn]; dup {
				panic("key granted twice: " + g.arn)
			}
			keys[g.arn] = g
		}
	}
	return keys
}

const (
	ownedQueueARN = "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders"
	oldKeyARN     = "arn:aws:kms:us-east-1:123456789012:key/old"
	newKeyARN     = "arn:aws:kms:us-east-1:123456789012:key/new"
)

// Removing the encryption block leaves the queue encrypted with its key, so
// the role has to keep using it.
func TestCollectGrants_OwnedResourceWhoseEncryptionWasRemovedKeepsItsKey(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: "sqs", Name: "orders", ARN: ownedQueueARN, KMSKeyARN: oldKeyARN},
			{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("sqs", "orders"), ARN: oldKeyARN},
		}},
	}

	grants, _, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)

	if key, ok := kmsGrants(grants)[oldKeyARN]; !ok || !key.readWrite {
		t.Errorf("expected a read-write grant on the key the queue is still encrypted with, got %+v", grants)
	}
}

// After a switch the old key only decrypts what was stored before it.
func TestCollectGrants_OwnedResourceMovedToAnotherKeyCanStillDecryptWithTheOldOne(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			KMS: &depsv1alpha1.KMSSpec{Resources: []depsv1alpha1.KMSKeySpec{{Name: "shared"}}},
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{
				{Name: "orders", Encryption: &depsv1alpha1.EncryptionSpec{KMSKeyRef: "shared"}},
			}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: "sqs", Name: "orders", ARN: ownedQueueARN, KMSKeyARN: newKeyARN, PreviousKMSKeyARNs: []string{oldKeyARN}},
			{Type: "kms", Name: "shared", ARN: newKeyARN},
			{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("sqs", "orders"), ARN: oldKeyARN},
		}},
	}

	grants, _, _ := collectGrants(context.Background(), newFakeK8sClient(), cr)

	keys := kmsGrants(grants)
	if g, ok := keys[newKeyARN]; !ok || !g.readWrite {
		t.Errorf("expected a read-write grant on the current key, got %+v", keys)
	}
	if g, ok := keys[oldKeyARN]; !ok || g.readWrite {
		t.Errorf("expected a decrypt-only grant on the old key, got %+v", keys)
	}
}

// A consumer keeps the key of a queue whose encryption block was removed,
// since its messages are still encrypted with it.
func TestCollectGrants_ConsumedResourceWhoseEncryptionWasRemovedKeepsItsKey(t *testing.T) {
	keyName := cloudctlaws.DedicatedKeyLedgerName("sqs", "orders")
	producer := encryptedProducer(nil, keyName, true)
	producer.Status.ManagedResources[0].KMSKeyARN = consumedKeyARN

	grants, skipped, _ := collectGrants(context.Background(), newFakeK8sClient(producer), ordersConsumer())

	if len(skipped) != 0 {
		t.Fatalf("expected no skipped entries, got %v", skipped)
	}
	if key, ok := kmsGrants(grants)[consumedKeyARN]; !ok || !key.readWrite {
		t.Errorf("expected a read-write grant on %s, got %+v", consumedKeyARN, grants)
	}
}

func TestCollectGrants_ConsumedResourceMovedToAnotherKeyGrantsTheOldOneForDecryptOnly(t *testing.T) {
	producer := encryptedProducer(&depsv1alpha1.EncryptionSpec{KMSKeyRef: "shared"}, "shared", true)
	producer.Status.ManagedResources[0].KMSKeyARN = consumedKeyARN
	producer.Status.ManagedResources[0].PreviousKMSKeyARNs = []string{oldKeyARN}
	producer.Status.ManagedResources = append(producer.Status.ManagedResources,
		depsv1alpha1.ManagedResource{Type: "kms", Name: cloudctlaws.DedicatedKeyLedgerName("sqs", "orders"), ARN: oldKeyARN})

	grants, _, _ := collectGrants(context.Background(), newFakeK8sClient(producer), ordersConsumer())

	keys := kmsGrants(grants)
	if g, ok := keys[consumedKeyARN]; !ok || !g.readWrite {
		t.Errorf("expected the shared read-write access on the current key, got %+v", keys)
	}
	if g, ok := keys[oldKeyARN]; !ok || g.readWrite {
		t.Errorf("expected a decrypt-only grant on the old key, got %+v", keys)
	}
}

func TestDropCoveredKeyGrants_ListsEachKeyOnceWithTheWiderAccess(t *testing.T) {
	grants := dropCoveredKeyGrants([]grant{
		{resourceType: "kms", arn: oldKeyARN},
		{resourceType: "sqs", arn: ownedQueueARN, readWrite: true},
		{resourceType: "kms", arn: oldKeyARN, readWrite: true},
		{resourceType: "kms", arn: newKeyARN},
		{resourceType: "kms", arn: newKeyARN},
	})

	want := []grant{
		{resourceType: "sqs", arn: ownedQueueARN, readWrite: true},
		{resourceType: "kms", arn: oldKeyARN, readWrite: true},
		{resourceType: "kms", arn: newKeyARN},
	}
	if !slices.Equal(grants, want) {
		t.Errorf("dropCoveredKeyGrants() = %+v, want %+v", grants, want)
	}
}

// A relinquished entry stays only to keep its key. Declared again, the name
// gets nothing until Ensure takes the resource back.
func TestCollectGrants_ALetGoResourceDeclaredAgainIsNotGranted(t *testing.T) {
	cr := &depsv1alpha1.AppDependencies{
		Namespace: "default", Name: "checkout-service",
		Spec: depsv1alpha1.AppDependenciesSpec{
			SQS: &depsv1alpha1.SQSSpec{Resources: []depsv1alpha1.SQSQueueSpec{{Name: "orders"}}},
		},
		Status: depsv1alpha1.AppDependenciesStatus{ManagedResources: []depsv1alpha1.ManagedResource{
			{Type: "sqs", Name: "orders", ARN: "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders",
				State: depsv1alpha1.ManagedResourceStateRelinquished, KMSKeyARN: consumedKeyARN},
			{Type: "kms", Name: "cmk", ARN: consumedKeyARN},
		}},
	}

	grants, skipped, err := collectGrants(context.Background(), newFakeK8sClient(), cr)
	if err != nil {
		t.Fatalf("collectGrants() error = %v", err)
	}
	if len(grants) != 0 {
		t.Errorf("grants = %+v, want none on a resource the CR let go", grants)
	}
	if len(skipped) != 1 || !strings.Contains(skipped[0], "let go") {
		t.Errorf("skipped = %v, want one reason saying it was let go", skipped)
	}
}

func TestCollectGrants_AConsumerOfALetGoResourceIsNotGranted(t *testing.T) {
	producer := producerCR("default", "checkout-service", []depsv1alpha1.SharedWithEntry{
		{Namespace: "default", Name: "fulfillment-service", Access: depsv1alpha1.AccessLevelReadWrite},
	}, "arn:aws:sqs:us-east-1:123456789012:default-checkout-service-orders")
	producer.Status.ManagedResources[0].State = depsv1alpha1.ManagedResourceStateRelinquished

	grants, skipped, err := collectGrants(context.Background(), newFakeK8sClient(producer), ordersConsumer())
	if err != nil {
		t.Fatalf("collectGrants() error = %v", err)
	}
	if len(grants) != 0 || len(skipped) != 1 {
		t.Errorf("grants = %+v, skipped = %v; want no grant and one reason", grants, skipped)
	}
}
