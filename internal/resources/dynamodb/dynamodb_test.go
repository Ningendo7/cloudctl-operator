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

package dynamodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kms"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/kmstest"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

func newSchemeForKMSKeyRefTest(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := depsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	return scheme
}

func TestEnsure_CreatesTableWithOwnerTagsAndOnDemandBilling(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	table, ok := client.tables[tableName]
	if !ok {
		t.Fatalf("expected table %q to be created", tableName)
	}
	if table.billingMode != types.BillingModePayPerRequest {
		t.Errorf("expected BillingMode PAY_PER_REQUEST, got %s", table.billingMode)
	}
	if !cloudctlaws.IsOwnedBy(table.tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the table to be tagged as owned by this CR at creation")
	}

	entry, entryFound := status.FindManagedResource(ledger, "dynamodb", "sessions")
	if !entryFound {
		t.Fatal("expected a ledger entry after creation")
	}
	if entry.State != depsv1alpha1.ManagedResourceStateCreating {
		t.Errorf("expected a freshly-created table to be recorded as Creating (DynamoDB creation is asynchronous), got %s", entry.State)
	}
	if entry.ARN != table.arn {
		t.Errorf("expected the ledger ARN to match the created table's ARN, got %s want %s", entry.ARN, table.arn)
	}
}

func TestEnsure_CreatesCompositeKeyWhenSortKeySet(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "events", PartitionKey: "pk", SortKey: "sk"},
	}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	// The fake doesn't retain KeySchema itself (not needed for any other
	// assertion in this suite), so this test's real value is simply that
	// CreateTable didn't error with a sort key set - a malformed
	// AttributeDefinitions/KeySchema pairing would surface as an error from
	// a real AWS call, which this package's own logic must construct
	// correctly regardless of what the fake checks.
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "events", 255)
	if _, ok := client.tables[tableName]; !ok {
		t.Fatalf("expected table %q to be created", tableName)
	}
}

func TestEnsure_MovesToVerifiedOnceTableIsActive(t *testing.T) {
	// Regression test for the async-creation gap: a table already ACTIVE
	// by the time Ensure is called again (e.g. next reconcile after
	// creation) must progress from Creating to Verified.
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	if entry, entryFound := status.FindManagedResource(ledger, "dynamodb", "sessions"); !entryFound || entry.State != depsv1alpha1.ManagedResourceStateCreating {
		t.Fatalf("test setup broken: expected Creating after first Ensure(), got %+v", entry)
	}

	ledger, err = Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	entry, entryFound := status.FindManagedResource(ledger, "dynamodb", "sessions")
	if !entryFound || entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Errorf("expected the table to be Verified once ACTIVE, got %+v", entry)
	}
	if entry.LastVerifiedAt == nil {
		t.Error("expected LastVerifiedAt to be set once verified")
	}
}

func TestEnsure_ReturnsRetryableErrorWhileTableIsStillCreating(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:    "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status: types.TableStatusCreating,
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error while the table is still CREATING")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) {
		t.Fatalf("expected a *cloudctlaws.ReconcileError in the chain, got %v", err)
	}
	if !reconcileErr.Retryable {
		t.Errorf("expected a still-CREATING table to be reported as retryable, got %v", err)
	}
}

func TestEnsure_ProvisionsDedicatedKeyWhenEncryptionEnabled(t *testing.T) {
	client := newFakeDynamoDB()
	kmsClient := kmstest.NewFakeKMSClient()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, keyEntryFound := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("dynamodb", "sessions"))
	if !keyEntryFound {
		t.Fatal("expected a dedicated KMS key ledger entry named \"sessions-key\"")
	}

	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	table, ok := client.tables[tableName]
	if !ok {
		t.Fatal("expected the table to have been created")
	}
	if table.kmsKeyARN != keyEntry.ARN {
		t.Errorf("table's KMS key ARN = %q, want %q (set atomically at CreateTable)", table.kmsKeyARN, keyEntry.ARN)
	}
}

func TestEnsure_ARefusedTableGetsNoDedicatedKey(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tags   map[string]string
		reason string
	}{
		{"another CR's", map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "other-service")}, reasons.OwnedByAnotherCR},
		{"untagged without adopt", map[string]string{}, reasons.AdoptRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newFakeDynamoDB()
			kmsClient := kmstest.NewFakeKMSClient()
			tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
			client.tables[tableName] = &fakeTable{
				arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
				status:       types.TableStatusActive,
				tags:         tc.tags,
				partitionKey: "id",
			}
			spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
				{Name: "sessions", PartitionKey: "id", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
			}}

			ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != tc.reason {
				t.Fatalf("expected reason %s, got %v", tc.reason, err)
			}
			if kmsClient.KeyCount() != 0 || len(ledger) != 0 {
				t.Errorf("a refused table must not get a key: %d keys, ledger %+v", kmsClient.KeyCount(), ledger)
			}
		})
	}
}

// A table deleted by hand after it was let go leaves its entry behind. One
// created under its name is a new table, with nothing of the old one's key.
func TestEnsure_ANewTableUnderALetGoNameInheritsNoKey(t *testing.T) {
	client := newFakeDynamoDB()
	old := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{{
		Type: resourceType, Name: "sessions", ARN: "arn:aws:dynamodb:us-east-1:123456789012:table/old-sessions",
		State: depsv1alpha1.ManagedResourceStateRelinquished, DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
		CreatedAt: old, LastVerifiedAt: &old,
		KMSKeyARN:          "arn:aws:kms:us-east-1:123456789012:key/old",
		PreviousKMSKeyARNs: []string{"arn:aws:kms:us-east-1:123456789012:key/older"},
	}}
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, _ := status.FindManagedResource(ledger, resourceType, "sessions")
	if entry.State != depsv1alpha1.ManagedResourceStateCreating || entry.ARN == "arn:aws:dynamodb:us-east-1:123456789012:table/old-sessions" {
		t.Fatalf("entry = %+v, want the new table Creating", entry)
	}
	if entry.KMSKeyARN != "" || len(entry.PreviousKMSKeyARNs) != 0 {
		t.Errorf("new table's entry holds keys %q and %v, want none", entry.KMSKeyARN, entry.PreviousKMSKeyARNs)
	}
}

func TestEnsure_CorrectsKMSKeyDriftOnActiveTable(t *testing.T) {
	client := newFakeDynamoDB()
	kmsClient := kmstest.NewFakeKMSClient()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		tags:         map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		partitionKey: "id",
		billingMode:  types.BillingModePayPerRequest,
	}
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	keyEntry, _ := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("dynamodb", "sessions"))
	if client.tables[tableName].kmsKeyARN != keyEntry.ARN {
		t.Errorf("expected drift correction to set the table's KMS key to %q, got %q", keyEntry.ARN, client.tables[tableName].kmsKeyARN)
	}
}

// Each UpdateTable leaves the table UPDATING, and DynamoDB refuses another
// until it is ACTIVE, so three corrections take a pass each and none fails.
func TestEnsure_CorrectionsToATableGoOneUpdatePerPass(t *testing.T) {
	client := newFakeDynamoDB()
	client.updatesTakeTime = true
	kmsClient := kmstest.NewFakeKMSClient()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		tags:         map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		partitionKey: "id",
		billingMode:  types.BillingModeProvisioned,
	}
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", DeletionProtection: aws.Bool(true), Encryption: &depsv1alpha1.EncryptionSpec{Enabled: true}},
	}}

	var ledger []depsv1alpha1.ManagedResource
	for pass := 1; pass <= 3; pass++ {
		var err error
		ledger, err = Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
		if err != nil {
			t.Fatalf("pass %d: Ensure() error = %v", pass, err)
		}
		if client.updateTableCalls != pass {
			t.Fatalf("pass %d: %d UpdateTable calls so far, want %d", pass, client.updateTableCalls, pass)
		}
		client.tables[tableName].status = types.TableStatusActive
	}

	table := client.tables[tableName]
	keyEntry, _ := status.FindManagedResource(ledger, "kms", kms.DedicatedKeyLedgerName("dynamodb", "sessions"))
	if table.billingMode != types.BillingModePayPerRequest || !table.deletionProtection || table.kmsKeyARN != keyEntry.ARN {
		t.Errorf("table = billing %s, protection %v, key %q; want all three corrected", table.billingMode, table.deletionProtection, table.kmsKeyARN)
	}
	if _, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil || client.updateTableCalls != 3 {
		t.Errorf("a table in line with the spec: err %v, %d UpdateTable calls, want none more", err, client.updateTableCalls)
	}
}

func TestEnsure_KMSKeyRefRetriesWhenKeyNotYetCreated(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Encryption: &depsv1alpha1.EncryptionSpec{
			KMSKeyRef: "shared-key",
		}},
	}}
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).Build()

	_, err := Ensure(context.Background(), client, nil, k8sClient, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error - the producer CR doesn't exist yet")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable ReconcileError (self-resolving forward reference), got %v", err)
	}
}

func TestEnsure_KMSKeyRefResolvesAKeyInThisCRsLedger(t *testing.T) {
	client := newFakeDynamoDB()
	ledger := []depsv1alpha1.ManagedResource{{Type: "kms", Name: "shared-key", ARN: "arn:aws:kms:us-east-1:123456789012:key/shared-id"}}
	k8sClient := fake.NewClientBuilder().WithScheme(newSchemeForKMSKeyRefTest(t)).Build()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Encryption: &depsv1alpha1.EncryptionSpec{
			KMSKeyRef: "shared-key",
		}},
	}}

	_, err := Ensure(context.Background(), client, nil, k8sClient, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	table, ok := client.tables[tableName]
	if !ok {
		t.Fatal("expected the table to have been created")
	}
	if table.kmsKeyARN != "arn:aws:kms:us-east-1:123456789012:key/shared-id" {
		t.Errorf("table's KMS key ARN = %q, want the shared key's ARN", table.kmsKeyARN)
	}
}

func TestEnsure_EnablesPointInTimeRecoveryWhenBackupRequested(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	// Second pass: table is now ACTIVE, so PITR reconciliation actually runs.
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	if !client.tables[tableName].pitrEnabled {
		t.Error("expected point-in-time recovery to be enabled")
	}
}

func TestEnsure_SetsCustomRetentionDaysWhenBackupEnabled(t *testing.T) {
	client := newFakeDynamoDB()
	retentionDays := int32(14)
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{
			Enabled: true, RetentionDays: &retentionDays,
		}},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	table := client.tables[tableName]
	if !table.pitrEnabled {
		t.Fatal("expected PITR to be enabled")
	}
	if table.retentionDays != 14 {
		t.Errorf("expected retention days to be set to 14, got %d", table.retentionDays)
	}
}

func TestEnsure_DefaultsToThirtyFiveDayRetentionWhenUnset(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{Enabled: true}},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil); err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}

	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	if got := client.tables[tableName].retentionDays; got != 35 {
		t.Errorf("expected AWS's default 35-day retention when unset, got %d", got)
	}
}

func TestEnsure_ExtendsPointInTimeRecoveryWhenTheSpecAsksForMore(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:           "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:        types.TableStatusActive,
		billingMode:   types.BillingModePayPerRequest,
		pitrEnabled:   true,
		retentionDays: 7,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}

	retentionDays := int32(14)
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{
			Enabled: true, RetentionDays: &retentionDays,
		}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if got := client.tables[tableName].retentionDays; got != 14 {
		t.Errorf("expected the window to be extended to 14 days, got %d", got)
	}
}

// Shortening the window discards the oldest part of the restore range, and a
// table may be protected for a reason the spec doesn't know about.
func TestEnsure_NeverShortensPointInTimeRecoveryRetention(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:           "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:        types.TableStatusActive,
		billingMode:   types.BillingModePayPerRequest,
		pitrEnabled:   true,
		retentionDays: 35,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}

	client.updateContinuousBackupsErr = errors.New("should not be called: the table already keeps longer than the spec asks")

	retentionDays := int32(7)
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{
			Enabled: true, RetentionDays: &retentionDays,
		}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if got := client.tables[tableName].retentionDays; got != 35 {
		t.Errorf("expected the 35-day window to be left alone, got %d", got)
	}
}

// Something else (AWS Backup, an organisation rule) may have turned point-in-
// time recovery on with a longer window. A spec that says nothing about backup
// asks for it on, and must not shorten it either.
func TestEnsure_LeavesPointInTimeRecoveryOnWhenTheSpecHasNoBackupSection(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:           "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:        types.TableStatusActive,
		billingMode:   types.BillingModePayPerRequest,
		pitrEnabled:   true,
		retentionDays: 35,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}

	client.updateContinuousBackupsErr = errors.New("should not be called: the spec has no backup section")

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !client.tables[tableName].pitrEnabled {
		t.Error("point-in-time recovery was turned off")
	}
}

// Point-in-time recovery is on for a table whose spec says nothing about it.
func TestEnsure_TurnsPointInTimeRecoveryOnWhenTheSpecHasNoBackupSection(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:         "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:      types.TableStatusActive,
		billingMode: types.BillingModePayPerRequest,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if table := client.tables[tableName]; !table.pitrEnabled || table.retentionDays != defaultPITRRetentionDays {
		t.Errorf("point-in-time recovery = %v for %d days, want on for %d", table.pitrEnabled, table.retentionDays, defaultPITRRetentionDays)
	}
}

func TestEnsure_LeavesPointInTimeRecoveryOnWhenTheSpecDisablesItAndWarns(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:           "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:        types.TableStatusActive,
		billingMode:   types.BillingModePayPerRequest,
		pitrEnabled:   true,
		retentionDays: 35,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}

	client.updateContinuousBackupsErr = errors.New("should not be called: turning it off discards the restore window")
	recordEvent, events := newEventCollector()

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{Enabled: false}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !client.tables[tableName].pitrEnabled {
		t.Error("point-in-time recovery was turned off")
	}
	warned := false
	for _, e := range *events {
		warned = warned || (e.eventType == "Warning" && e.reason == "BackupsLeftEnabled")
	}
	if !warned {
		t.Errorf("expected a BackupsLeftEnabled warning, got %+v", *events)
	}
}

func TestEnsure_EnablesPointInTimeRecoveryOnATableThatHasItOff(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:           "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:        types.TableStatusActive,
		billingMode:   types.BillingModePayPerRequest,
		pitrEnabled:   false,
		retentionDays: 0,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{Enabled: true}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !client.tables[tableName].pitrEnabled {
		t.Error("expected point-in-time recovery to be turned on")
	}
}

func TestEnsure_DoesNotTouchContinuousBackupsWhenNothingChanged(t *testing.T) {
	// Idempotency regression: once PITR is enabled with the desired
	// retention, a repeat reconcile must not call UpdateContinuousBackups
	// at all - proven here by making any such call an unmistakable failure.
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:           "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:        types.TableStatusActive,
		billingMode:   types.BillingModePayPerRequest,
		pitrEnabled:   true,
		retentionDays: 14,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}
	client.updateContinuousBackupsErr = errors.New("should not be called: nothing changed")

	retentionDays := int32(14)
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{
			Enabled: true, RetentionDays: &retentionDays,
		}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v — expected no UpdateContinuousBackups call when nothing changed", err)
	}
}

func TestEnsure_DoesNotCompareRetentionDaysWhilePITRDisabled(t *testing.T) {
	// Perpetual-delta guard: retention days is meaningless while PITR is
	// disabled, so it must never be compared (and never trigger a spurious
	// UpdateContinuousBackups call) in that state.
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:         "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:      types.TableStatusActive,
		billingMode: types.BillingModePayPerRequest,
		pitrEnabled: false,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}
	client.updateContinuousBackupsErr = errors.New("should not be called: PITR is disabled, retention days is moot")

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Backup: &depsv1alpha1.DynamoDBBackupSpec{Enabled: false, RetentionDays: aws.Int32(7)}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v — expected no UpdateContinuousBackups call while PITR stays disabled", err)
	}
}

func TestEnsure_CorrectsBillingModeDriftOnExistingTable(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:         "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:      types.TableStatusActive,
		billingMode: types.BillingModeProvisioned,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if client.tables[tableName].billingMode != types.BillingModePayPerRequest {
		t.Errorf("expected billing mode drift to be corrected to PAY_PER_REQUEST, got %s", client.tables[tableName].billingMode)
	}
}

func TestEnsure_CreatesTableWithProvisionedBillingModeWhenRequested(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Overrides: &depsv1alpha1.DynamoDBOverrides{
			BillingMode: depsv1alpha1.DynamoDBBillingModeProvisioned,
		}},
	}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	if client.tables[tableName].billingMode != types.BillingModeProvisioned {
		t.Errorf("expected billing mode Provisioned, got %s", client.tables[tableName].billingMode)
	}
}

// The only capacity the operator could set is a placeholder of 5 and 5 units,
// which would throttle a busy on-demand table the moment it applied.
func TestEnsure_RefusesSwitchingAnOnDemandTableToProvisioned(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:         "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:      types.TableStatusActive,
		billingMode: types.BillingModePayPerRequest,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}
	client.updateTableErr = errors.New("should not be called: the switch is refused")

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Overrides: &depsv1alpha1.DynamoDBOverrides{
			BillingMode: depsv1alpha1.DynamoDBBillingModeProvisioned,
		}},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.ProvisionedCapacityNeeded || reconcileErr.Retryable {
		t.Fatalf("expected a non-retryable %s refusal, got %v", reasons.ProvisionedCapacityNeeded, err)
	}
	if client.tables[tableName].billingMode != types.BillingModePayPerRequest {
		t.Errorf("billing mode changed to %s, want it left on-demand", client.tables[tableName].billingMode)
	}
}

func TestEnsure_NewTablesAreDeletionProtected(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	if !client.tables[tableName].deletionProtection {
		t.Error("expected a table the operator creates to be deletion protected: it never recreates one that disappears")
	}
}

func TestEnsure_UnrecognisedTableStatusIsRetriedNotTreatedAsActive(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:    "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status: types.TableStatus("SOMETHING_NEW"),
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}

	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable {
		t.Fatalf("expected a retryable error for a status the operator does not know, got %v", err)
	}
}

func TestEnsure_TreatsNilBillingModeSummaryAsAlreadyProvisioned(t *testing.T) {
	// Regression test: a table predating the BillingMode field entirely
	// (nil BillingModeSummary) is implicitly Provisioned - AWS's only mode
	// before PAY_PER_REQUEST existed. A CR that wants Provisioned on such a
	// legacy adopted table must see it as already correct, not call
	// UpdateTable every single reconcile because nil was misread as "not
	// yet PayPerRequest" (the bug this replaced) or "not yet Provisioned".
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:    "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status: types.TableStatusActive,
		// billingMode left at its zero value - the fake reports this as a
		// nil BillingModeSummary in DescribeTable, same as a real legacy table.
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Overrides: &depsv1alpha1.DynamoDBOverrides{
			BillingMode: depsv1alpha1.DynamoDBBillingModeProvisioned,
		}},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	// UpdateTable would have set a non-empty billingMode on the fake if it
	// were (wrongly) called; the zero value surviving proves it wasn't.
	if client.tables[tableName].billingMode != "" {
		t.Errorf("expected no UpdateTable call for an already-Provisioned legacy table, but billing mode changed to %s", client.tables[tableName].billingMode)
	}
}

func TestReconcileTableAttributes_TreatsResourceInUseAsRetryable(t *testing.T) {
	// Regression test for the retry-classification gap: UpdateTable (and
	// UpdateContinuousBackups, DeleteTable) can all hit ResourceInUseException
	// when a table is mid-transition from a previous operation - this must
	// surface as retryable, not a hard failure, the same way CreateTable's
	// own ResourceInUseException already does.
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:         "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:      types.TableStatusActive,
		billingMode: types.BillingModeProvisioned,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-1",
		},
	}
	client.updateTableErr = &fakeAWSError{code: "ResourceInUseException", fault: smithy.FaultClient}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"}, // on-demand by default: a provisioned table is switched
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error from the failing UpdateTable call")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) {
		t.Fatalf("expected a *cloudctlaws.ReconcileError in the chain, got %v", err)
	}
	if !reconcileErr.Retryable {
		t.Error("expected ResourceInUseException from UpdateTable to be classified as retryable")
	}
}

func TestEnsure_RefusesUnownedTableWithoutAdopt(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:    "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status: types.TableStatusActive,
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error for an untagged pre-existing table without adopt:true")
	}
}

func TestEnsure_AdoptsUntaggedTableWhenRequested(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		tags:         map[string]string{"team": "someone-else"},
		partitionKey: "id",
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Adopt: true},
	}}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if !cloudctlaws.IsOwnedBy(client.tables[tableName].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the table to be tagged as owned by this CR after adoption")
	}
	if client.tables[tableName].tags["team"] != "someone-else" {
		t.Error("expected pre-existing tags to be preserved during adoption")
	}
}

func TestEnsure_RejectsTableOwnedByDifferentCREvenWithAdopt(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:    "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status: types.TableStatusActive,
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "other-service"),
			cloudctlaws.OwnerUIDTagKey: "uid-2",
		},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Adopt: true},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to still refuse a table owned by a different AppDependencies CR")
	}
}

// TestEnsure_RejectsTableWithStaleUIDEvenWithAdopt guards against the
// deleted-and-recreated-CR case: a table tagged with this exact CR's own
// namespace/name, but a different UID, must never be silently re-adopted
// just because adopt:true is set - a name match alone is never ownership.
func TestEnsure_RejectsTableWithStaleUIDEvenWithAdopt(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		partitionKey: "id",
		tags: map[string]string{
			cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
			cloudctlaws.OwnerUIDTagKey: "old-uid",
		},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Adopt: true},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "new-uid", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to never override a table tagged with this CR's name but a stale (different) UID")
	}
}

func TestEnsure_RefusesAdoptingTableWithMismatchedKeySchema(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		tags:         map[string]string{"team": "someone-else"},
		partitionKey: "userId", // spec below declares "id"
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Adopt: true},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to still refuse a table whose actual key schema doesn't match spec")
	}
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.KeySchemaMismatch {
		t.Errorf("expected reason %s, got %v", reasons.KeySchemaMismatch, err)
	}
	if cloudctlaws.IsOwnedBy(client.tables[tableName].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the mismatched table to not be tagged as owned — adoption must not proceed")
	}
}

func TestEnsure_RefusesAdoptingTableMissingASortKey(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		tags:         map[string]string{"team": "someone-else"},
		partitionKey: "id", // matches, but spec below also declares a sort key the table doesn't have
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", SortKey: "createdAt", Adopt: true},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected adopt:true to still refuse a table missing a sort key the spec declares")
	}
}

func TestEnsure_TruncatesTableNameExceedingDynamoDBLimit(t *testing.T) {
	client := newFakeDynamoDB()
	longKey := strings.Repeat("a", 250)
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: longKey, PartitionKey: "id"},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !status.HasManagedResource(ledger, resourceType, longKey) {
		t.Error("expected a ledger entry for the table despite the over-length name")
	}
}

func TestEnsure_ClassifiesPermissionErrorsAsNotRetryable(t *testing.T) {
	client := newFakeDynamoDB()
	client.createTableErr = &fakeAWSError{code: "AccessDeniedException", fault: smithy.FaultClient}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error")
	}
	if cloudctlaws.IsRetryable(err) {
		t.Error("expected a permission-denied error to be classified as not retryable")
	}
}

func TestEnsure_ContinuesToOtherTablesAfterOneFails(t *testing.T) {
	client := newFakeDynamoDB()
	badTableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[badTableName] = &fakeTable{
		arn:    "arn:aws:dynamodb:us-east-1:123456789012:table/" + badTableName,
		status: types.TableStatusActive,
		tags:   map[string]string{"team": "someone-else"},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"}, // fails: untagged, no adopt
		{Name: "orders", PartitionKey: "id"},   // should still succeed
	}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err == nil {
		t.Fatal("expected an error reported for the unowned sessions table")
	}
	if !status.HasManagedResource(ledger, "dynamodb", "orders") {
		t.Error("expected orders to still be created despite sessions failing")
	}
}

func TestEnsure_SkipsRevalidationWithinTrustWindow(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	tableArn := "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName
	client.tables[tableName] = &fakeTable{
		arn:          tableArn,
		status:       types.TableStatusActive,
		tags:         map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		partitionKey: "id",
	}
	// DescribeTable must still succeed (status is checked regardless of the
	// trust window), but ListTagsOfResource - the ownership re-verification
	// call - must never be reached if the skip actually happens.
	client.listTagsOfResourceErr = errors.New("should not be called: trust window should have skipped this")

	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "sessions",
			ARN:            tableArn,
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", DeletionPolicy: depsv1alpha1.DeletionPolicyRetain},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v — expected the trust window to skip the ownership tag check", err)
	}

	entry, entryFound := status.FindManagedResource(updatedLedger, "dynamodb", "sessions")
	if !entryFound {
		t.Fatal("expected the ledger entry to survive the skip path")
	}
	if entry.LastVerifiedAt == nil || !entry.LastVerifiedAt.Equal(&fresh) {
		t.Error("expected LastVerifiedAt to stay unchanged since no real verification occurred")
	}
}

func TestEnsure_UpdatesLocalFieldsEvenWhenSkippingRevalidation(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	tableArn := "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName
	client.tables[tableName] = &fakeTable{
		arn:          tableArn,
		status:       types.TableStatusActive,
		tags:         map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		partitionKey: "id",
	}
	client.listTagsOfResourceErr = errors.New("should not be called: trust window should have skipped this")

	fresh := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{
		{
			Type:           resourceType,
			Name:           "sessions",
			ARN:            tableArn,
			State:          depsv1alpha1.ManagedResourceStateVerified,
			DeletionPolicy: depsv1alpha1.DeletionPolicyRetain,
			Force:          false,
			CreatedAt:      fresh,
			LastVerifiedAt: &fresh,
		},
	}

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", DeletionPolicy: depsv1alpha1.DeletionPolicyDelete, Force: true},
	}}
	updatedLedger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	entry, _ := status.FindManagedResource(updatedLedger, "dynamodb", "sessions")
	if entry.DeletionPolicy != depsv1alpha1.DeletionPolicyDelete {
		t.Errorf("expected deletionPolicy to update to Delete even while skipping revalidation, got %s", entry.DeletionPolicy)
	}
	if !entry.Force {
		t.Error("expected force to update to true even while skipping revalidation")
	}
}

func TestEnsure_RevalidatesAfterTrustWindowExpires(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("setup Ensure() error = %v", err)
	}

	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	entry, _ := status.FindManagedResource(ledger, "dynamodb", "sessions")
	entry.LastVerifiedAt = &stale
	status.UpsertManagedResource(&ledger, entry)

	updatedLedger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	updatedEntry, _ := status.FindManagedResource(updatedLedger, "dynamodb", "sessions")
	if updatedEntry.LastVerifiedAt.Equal(&stale) {
		t.Error("expected LastVerifiedAt to be refreshed once the trust window expired and revalidation ran")
	}
}

type recordedEvent struct {
	eventType, reason, message string
}

func newEventCollector() (status.EventRecorder, *[]recordedEvent) {
	events := []recordedEvent{}
	return func(eventType, reason, message string) {
		events = append(events, recordedEvent{eventType, reason, message})
	}, &events
}

func TestEnsure_CreatingTable_EmitsCreatingEvent(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if len(*events) != 1 || (*events)[0].reason != "TableCreating" {
		t.Errorf("expected exactly one TableCreating event, got %+v", *events)
	}
}

// The fake's CreateTable puts a table straight into ACTIVE (unlike real
// DynamoDB), so the second Ensure() call here exercises the exact same
// Creating-to-Verified transition TestEnsure_MovesToVerifiedOnceTableIsActive
// covers - this test only adds the event assertion on top of it.
func TestEnsure_TableBecomesActive_EmitsActiveEventOnlyOnTransition(t *testing.T) {
	client := newFakeDynamoDB()
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id"},
	}}

	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}

	recordEvent, events := newEventCollector()
	ledger, err = Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, recordEvent)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if len(*events) != 1 || (*events)[0].reason != "TableActive" {
		t.Errorf("expected exactly one TableActive event on the Creating-to-Verified transition, got %+v", *events)
	}

	// A third call, now already Verified and within the trust window, must
	// not re-fire TableActive - it's a one-time transition event, not a
	// steady-state health signal.
	recordEvent, events = newEventCollector()
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, ledger, nil, recordEvent); err != nil {
		t.Fatalf("third Ensure() error = %v", err)
	}
	if len(*events) != 0 {
		t.Errorf("expected no event once already Verified, got %+v", *events)
	}
}

func TestEnsure_AdoptingTable_EmitsAdoptedEvent(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		tags:         map[string]string{"team": "someone-else"},
		partitionKey: "id",
	}
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Adopt: true},
	}}
	recordEvent, events := newEventCollector()

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, recordEvent); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}

	if len(*events) != 1 || (*events)[0].reason != "TableAdopted" {
		t.Errorf("expected exactly one TableAdopted event, got %+v", *events)
	}
}

func TestEnsure_RefusesToAdoptATableEncryptedWithAKeyItDoesNotManage(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	const key = "arn:aws:kms:us-east-1:123456789012:key/team-owned"
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusActive,
		tags:         map[string]string{},
		partitionKey: "id",
		kmsKeyARN:    key,
	}
	kmsClient := kmstest.NewFakeKMSClient()
	kmsClient.AddKey(key, false)

	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id", Adopt: true}}}
	_, err := Ensure(context.Background(), client, kmsClient, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != "AdoptionConflict" {
		t.Fatalf("expected an AdoptionConflict for a resource encrypted with a key the spec doesn't name, got %v", err)
	}
	if cloudctlaws.IsOwnedBy(client.tables[tableName].tags, "default", "checkout-service", "uid-1") {
		t.Error("a refused table must not be tagged as owned")
	}
}

func sessionsSpec(adopt bool) *depsv1alpha1.DynamoDBSpec {
	return &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "id", Adopt: adopt},
	}}
}

// verifiedSessionsTable creates the table and runs a second pass, which
// confirms it and leaves a Verified ledger entry.
func verifiedSessionsTable(t *testing.T, client *fakeDynamoDB) []depsv1alpha1.ManagedResource {
	t.Helper()
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", sessionsSpec(false), nil, nil, nil)
	if err != nil {
		t.Fatalf("first Ensure() error = %v", err)
	}
	ledger, err = Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", sessionsSpec(false), ledger, nil, nil)
	if err != nil {
		t.Fatalf("second Ensure() error = %v", err)
	}
	if entry, _ := status.FindManagedResource(ledger, "dynamodb", "sessions"); entry.State != depsv1alpha1.ManagedResourceStateVerified {
		t.Fatalf("setup: entry state = %s, want Verified", entry.State)
	}
	return ledger
}

func sessionsTableName() string {
	return cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
}

// A table the operator already created and that is now gone was deleted
// outside it. Recreating it would hand the app an empty table, reported
// Ready, and anything it writes there diverges from the backups of the old
// one. Say so, and let the owner decide, as RDS instances do.
func TestEnsure_RefusesToRecreateATableDeletedOutOfBand(t *testing.T) {
	client := newFakeDynamoDB()
	ledger := verifiedSessionsTable(t, client)
	delete(client.tables, sessionsTableName())

	var events []string
	record := func(eventType, reason, _ string) { events = append(events, eventType+"/"+reason) }
	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", sessionsSpec(false), ledger, nil, record)

	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || reconcileErr.Reason != "TableMissing" || reconcileErr.Retryable {
		t.Fatalf("expected a non-retryable TableMissing error, got %v", err)
	}
	if !strings.Contains(err.Error(), "adopt: true") {
		t.Errorf("the error should say how to restore it: %v", err)
	}
	if _, recreated := client.tables[sessionsTableName()]; recreated {
		t.Error("an empty replacement table was created")
	}
	if !slices.Contains(events, "Warning/TableMissing") {
		t.Errorf("expected a TableMissing warning, got %v", events)
	}
}

// DynamoDB can answer "no such table" for a moment after CreateTable, so a
// table the operator created seconds ago is waited for, not reported lost.
func TestEnsure_ATableCreatedMomentsAgoThatIsNotVisibleYetIsRetried(t *testing.T) {
	client := newFakeDynamoDB()
	now := metav1.Now()
	ledger := []depsv1alpha1.ManagedResource{{
		Type: "dynamodb", Name: "sessions", ARN: "arn:aws:dynamodb:us-east-1:123456789012:table/" + sessionsTableName(),
		State: depsv1alpha1.ManagedResourceStateCreating, CreatedAt: now,
	}}
	var events []string
	record := func(_, reason, _ string) { events = append(events, reason) }

	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", sessionsSpec(false), ledger, nil, record)
	var reconcileErr *cloudctlaws.ReconcileError
	if !errors.As(err, &reconcileErr) || !reconcileErr.Retryable || reconcileErr.Reason == "TableMissing" {
		t.Fatalf("expected a retryable error that is not TableMissing, got %v", err)
	}
	if len(events) != 0 {
		t.Errorf("no warning while the table may just be slow to appear, got %v", events)
	}
}

// The recovery the error describes: restore a backup under the same name
// and adopt it. The ledger still holds the old entry, and the restored
// table carries none of the operator's tags.
func TestEnsure_ARestoredTableIsAdoptedWhenTheEntryStillExists(t *testing.T) {
	client := newFakeDynamoDB()
	ledger := verifiedSessionsTable(t, client)
	delete(client.tables, sessionsTableName())
	client.tables[sessionsTableName()] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + sessionsTableName(),
		status:       types.TableStatusActive,
		tags:         map[string]string{},
		partitionKey: "id",
	}

	// Ownership is re-checked once the entry's trust window has passed.
	stale := metav1.NewTime(time.Now().Add(-2 * status.TrustWindow))
	for i := range ledger {
		ledger[i].LastVerifiedAt = &stale
	}
	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", sessionsSpec(true), ledger, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if !cloudctlaws.IsOwnedBy(client.tables[sessionsTableName()].tags, "default", "checkout-service", "uid-1") {
		t.Error("expected the restored table to be tagged as owned after adoption")
	}
}

func TestCleanup_AMissingTableIsDroppedFromTheLedgerOnceRemovedFromSpec(t *testing.T) {
	client := newFakeDynamoDB()
	ledger, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", sessionsSpec(false), nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	delete(client.tables, sessionsTableName())

	updated, _, err := Cleanup(context.Background(), client, "default", "checkout-service", "uid-1", &depsv1alpha1.DynamoDBSpec{}, ledger, false, false, nil)
	if err != nil {
		t.Fatalf("Cleanup() error = %v", err)
	}
	if status.HasManagedResource(updated, "dynamodb", "sessions") {
		t.Error("expected the entry of a table that no longer exists to be dropped, so the name can be used again")
	}
}

func TestEnsure_TakesOverATableFromTheUIDItWasTold(t *testing.T) {
	for name, tc := range map[string]struct {
		from        string
		transferred bool
	}{"the previous UID": {"old-uid", true}, "a different UID": {"another-uid", false}, "no UID": {"", false}} {
		t.Run(name, func(t *testing.T) {
			client := newFakeDynamoDB()
			tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
			client.tables[tableName] = &fakeTable{
				arn: "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName, status: types.TableStatusActive, partitionKey: "id",
				tags: map[string]string{
					cloudctlaws.OwnerTagKey:    cloudctlaws.OwnerTagValue("default", "checkout-service"),
					cloudctlaws.OwnerUIDTagKey: "old-uid",
					"team":                     "payments",
				},
			}
			var events []string
			record := func(_, reason, _ string) { events = append(events, reason) }

			spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}
			ctx := cloudctlaws.WithAdoptFromUID(context.Background(), tc.from)
			_, err := Ensure(ctx, client, nil, nil, "default", "checkout-service", "new-uid", spec, nil, nil, record)

			tags := client.tables[tableName].tags
			if !tc.transferred {
				if err == nil || tags[cloudctlaws.OwnerUIDTagKey] != "old-uid" {
					t.Fatalf("expected a refusal that leaves the tags alone, got err=%v tags=%v", err, tags)
				}
				return
			}
			if err != nil {
				t.Fatalf("Ensure() error = %v", err)
			}
			if tags[cloudctlaws.OwnerUIDTagKey] != "new-uid" || tags["team"] != "payments" {
				t.Errorf("expected the new UID with other tags kept, got %v", tags)
			}
			if !slices.Contains(events, cloudctlaws.EventOwnershipTransferred) || slices.Contains(events, "TableAdopted") {
				t.Errorf("expected OwnershipTransferred and no adoption event, got %v", events)
			}
		})
	}
}

func TestEnsure_DescribesTheTableOncePerPass(t *testing.T) {
	client := newFakeDynamoDB()
	ledger := verifiedSessionsTable(t, client)

	// Inside the trust window, and then past it: both read the table once.
	for _, name := range []string{"inside the trust window", "past the trust window"} {
		if name == "past the trust window" {
			stale := metav1.NewTime(time.Now().Add(-status.TrustWindow - time.Minute))
			ledger[0].LastVerifiedAt = &stale
		}
		before := client.describeCalls
		var err error
		if ledger, err = Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", sessionsSpec(false), ledger, nil, nil); err != nil {
			t.Fatalf("%s: Ensure() error = %v", name, err)
		}
		if got := client.describeCalls - before; got != 1 {
			t.Errorf("%s: DescribeTable calls = %d, want 1", name, got)
		}
	}
}

// The CRD forbids editing a table's keys, but removing the entry and adding it
// back with other keys passes that rule while the old table is still tracked.
func TestEnsure_RefusesOtherKeysOnATableTheCRStillTracks(t *testing.T) {
	client := newFakeDynamoDB()
	ledger := verifiedSessionsTable(t, client)
	otherKeys := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
		{Name: "sessions", PartitionKey: "accountId"},
	}}

	_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", otherKeys, ledger, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "key schema") {
		t.Fatalf("expected a key schema refusal, got %v", err)
	}

	t.Run("a relinquished entry is checked at adoption instead", func(t *testing.T) {
		released := slices.Clone(ledger)
		released[0] = status.Relinquished(released[0])
		client.tables[sessionsTableName()].tags = map[string]string{} // as after relinquishing

		_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", otherKeys, released, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "adopt") {
			t.Fatalf("expected the untagged table to need adopt:true, got %v", err)
		}
		adopting := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{
			{Name: "sessions", PartitionKey: "accountId", Adopt: true},
		}}
		if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", adopting, released, nil, nil); err == nil || !strings.Contains(err.Error(), "key schema") {
			t.Fatalf("expected adopt:true to still refuse other keys, got %v", err)
		}
	})
}

// A table whose KMS key can't be used is unusable for the app, so it must
// not be carried on with as if it were ACTIVE and reported Ready.
func TestEnsure_TableWhoseKeyCannotBeUsedIsReported(t *testing.T) {
	for _, tableStatus := range []types.TableStatus{
		types.TableStatusInaccessibleEncryptionCredentials,
		types.TableStatusArchiving,
		types.TableStatusArchived,
	} {
		t.Run(string(tableStatus), func(t *testing.T) {
			client := newFakeDynamoDB()
			tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
			client.tables[tableName] = &fakeTable{
				arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
				status:       tableStatus,
				tags:         map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
				partitionKey: "id",
			}
			spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}
			recordEvent, events := newEventCollector()

			_, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, recordEvent)
			var reconcileErr *cloudctlaws.ReconcileError
			if !errors.As(err, &reconcileErr) || reconcileErr.Reason != reasons.KeyUnavailable || reconcileErr.Retryable {
				t.Fatalf("expected a non-retryable KeyUnavailable error, got %v", err)
			}
			if len(*events) != 1 || (*events)[0].eventType != "Warning" || (*events)[0].reason != reasons.KeyUnavailable {
				t.Errorf("expected one KeyUnavailable warning, got %+v", *events)
			}
		})
	}
}

// Global table replication is not something this operator sets up, so a
// replica's authorization state says nothing about the table here.
func TestEnsure_ReplicationNotAuthorizedIsTreatedAsActive(t *testing.T) {
	client := newFakeDynamoDB()
	tableName := cloudctlaws.ResourceName("default", "checkout-service", "dynamodb", "sessions", 255)
	client.tables[tableName] = &fakeTable{
		arn:          "arn:aws:dynamodb:us-east-1:123456789012:table/" + tableName,
		status:       types.TableStatusReplicationNotAuthorized,
		tags:         map[string]string{cloudctlaws.OwnerTagKey: cloudctlaws.OwnerTagValue("default", "checkout-service"), cloudctlaws.OwnerUIDTagKey: "uid-1"},
		partitionKey: "id",
	}
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}

	if _, err := Ensure(context.Background(), client, nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil); err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
}

func TestCheckLedgerEntry_PassesWhatEnsureRecordsAndRefusesAnotherTable(t *testing.T) {
	id := cloudctlaws.NewIdentity("us-east-1", "123456789012")
	spec := &depsv1alpha1.DynamoDBSpec{Resources: []depsv1alpha1.DynamoDBTableSpec{{Name: "sessions", PartitionKey: "id"}}}
	ledger, err := Ensure(context.Background(), newFakeDynamoDB(), nil, nil, "default", "checkout-service", "uid-1", spec, nil, nil, nil)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	if len(ledger) == 0 {
		t.Fatal("Ensure() recorded nothing")
	}
	for _, e := range ledger {
		if err := CheckLedgerEntry(id, "default", "checkout-service", e); err != nil {
			t.Errorf("the entry Ensure recorded fails the check: %v", err)
		}
		e.ARN = id.RegionalARN("dynamodb", "table/"+cloudctlaws.TableName("payments", "billing", e.Name))
		if CheckLedgerEntry(id, "default", "checkout-service", e) == nil {
			t.Errorf("another CR's table %s passed the check", e.ARN)
		}
	}
}
