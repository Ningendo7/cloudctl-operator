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
	"fmt"
	"maps"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
)

// fakeAWSError is a minimal smithy.APIError implementation for injecting
// AWS-style errors (throttling, permission-denied, ...) into fakeDynamoDB
// calls, so error-classification behavior is actually exercisable in
// tests, not just in internal/aws's own unit tests.
type fakeAWSError struct {
	code  string
	fault smithy.ErrorFault
}

func (e *fakeAWSError) Error() string                 { return e.code }
func (e *fakeAWSError) ErrorCode() string             { return e.code }
func (e *fakeAWSError) ErrorMessage() string          { return e.code }
func (e *fakeAWSError) ErrorFault() smithy.ErrorFault { return e.fault }

// fakeTable and fakeDynamoDB are a minimal in-memory stand-in for the real
// DynamoDB client, implementing just the dynamodbAPI methods this package
// calls, so Ensure/Cleanup can be tested without hitting real AWS.
type fakeTable struct {
	arn string
	// pageEndsEarly makes Scan return no items but a LastEvaluatedKey, as a
	// page can when it stops before reaching an item.
	pageEndsEarly bool
	tags          map[string]string
	status        types.TableStatus
	billingMode   types.BillingMode
	pitrEnabled   bool
	retentionDays int32
	// deletionProtection makes DeleteTable fail, as it does on AWS, until it
	// is switched off with UpdateTable.
	deletionProtection bool
	// policy and policyRevision back the resource-policy calls, with the
	// revision handling the real ones have: a write names the revision it
	// read, or NO_POLICY.
	policy         string
	policyRevision int
	// partitionKey/sortKey back DescribeTable's KeySchema response, so
	// adopt-path key-schema-mismatch checks are actually exercisable
	// against a fake table pre-seeded with a different schema than spec
	// declares.
	partitionKey string
	sortKey      string
	// kmsKeyARN backs DescribeTable's SSEDescription response - empty
	// means AWS-owned-key encryption (the default), matching how a real
	// table with no customer key looks.
	kmsKeyARN string
	// itemCount drives Scan's Count response — 0 means empty, anything
	// else means the count-limited Scan finds at least one item.
	itemCount int
}

type fakeDynamoDB struct {
	tables map[string]*fakeTable // keyed by table name

	createTableErr   error
	describeTableErr error
	updateTableErr   error
	// updatesTakeTime leaves a table UPDATING after an UpdateTable and
	// refuses another until the test sets it ACTIVE, as DynamoDB does.
	updatesTakeTime            bool
	updateTableCalls           int
	updateContinuousBackupsErr error
	listTagsOfResourceErr      error

	policyWrites    int
	putPolicyErr    error
	getPolicyErr    error
	deletePolicyErr error

	scanCalls           int
	listTagsCalls       int
	describeCalls       int
	describeBackupCalls int
}

func newFakeDynamoDB() *fakeDynamoDB {
	return &fakeDynamoDB{tables: map[string]*fakeTable{}}
}

func (f *fakeDynamoDB) CreateTable(_ context.Context, in *dynamodb.CreateTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	if f.createTableErr != nil {
		return nil, f.createTableErr
	}
	name := *in.TableName
	arn := "arn:aws:dynamodb:us-east-1:123456789012:table/" + name
	partitionKey, sortKey := tableKeySchema(in.KeySchema)
	var kmsKeyARN string
	if in.SSESpecification != nil && in.SSESpecification.KMSMasterKeyId != nil {
		kmsKeyARN = *in.SSESpecification.KMSMasterKeyId
	}
	f.tables[name] = &fakeTable{
		arn:          arn,
		tags:         tagsToMap(in.Tags),
		status:       types.TableStatusActive,
		billingMode:  in.BillingMode,
		partitionKey: partitionKey,
		sortKey:      sortKey,
		kmsKeyARN:    kmsKeyARN,

		deletionProtection: aws.ToBool(in.DeletionProtectionEnabled),
	}
	return &dynamodb.CreateTableOutput{
		TableDescription: &types.TableDescription{
			TableArn:    &arn,
			TableName:   &name,
			TableStatus: types.TableStatusActive,
		},
	}, nil
}

func (f *fakeDynamoDB) DescribeTable(_ context.Context, in *dynamodb.DescribeTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	f.describeCalls++
	if f.describeTableErr != nil {
		return nil, f.describeTableErr
	}
	t, ok := f.tables[*in.TableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{}
	}
	name := *in.TableName
	var billingSummary *types.BillingModeSummary
	if t.billingMode != "" {
		billingSummary = &types.BillingModeSummary{BillingMode: t.billingMode}
	}
	var keySchema []types.KeySchemaElement
	if t.partitionKey != "" {
		keySchema = append(keySchema, types.KeySchemaElement{AttributeName: &t.partitionKey, KeyType: types.KeyTypeHash})
	}
	if t.sortKey != "" {
		keySchema = append(keySchema, types.KeySchemaElement{AttributeName: &t.sortKey, KeyType: types.KeyTypeRange})
	}
	var sseDesc *types.SSEDescription
	if t.kmsKeyARN != "" {
		sseDesc = &types.SSEDescription{KMSMasterKeyArn: &t.kmsKeyARN, SSEType: types.SSETypeKms}
	}
	return &dynamodb.DescribeTableOutput{
		Table: &types.TableDescription{
			TableArn:           &t.arn,
			TableName:          &name,
			TableStatus:        t.status,
			BillingModeSummary: billingSummary,
			KeySchema:          keySchema,
			SSEDescription:     sseDesc,

			DeletionProtectionEnabled: &t.deletionProtection,
		},
	}, nil
}

func (f *fakeDynamoDB) UpdateTable(_ context.Context, in *dynamodb.UpdateTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error) {
	if f.updateTableErr != nil {
		return nil, f.updateTableErr
	}
	t, ok := f.tables[*in.TableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{}
	}
	f.updateTableCalls++
	if f.updatesTakeTime {
		if t.status == types.TableStatusUpdating {
			return nil, &fakeAWSError{code: "ResourceInUseException", fault: smithy.FaultClient}
		}
		t.status = types.TableStatusUpdating
	}
	if in.BillingMode != "" {
		t.billingMode = in.BillingMode
	}
	if in.DeletionProtectionEnabled != nil {
		t.deletionProtection = *in.DeletionProtectionEnabled
	}
	if in.SSESpecification != nil && in.SSESpecification.KMSMasterKeyId != nil {
		t.kmsKeyARN = *in.SSESpecification.KMSMasterKeyId
	}
	return &dynamodb.UpdateTableOutput{}, nil
}

func (f *fakeDynamoDB) DeleteTable(_ context.Context, in *dynamodb.DeleteTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	t, ok := f.tables[*in.TableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{}
	}
	if t.deletionProtection {
		return nil, &fakeAWSError{code: "ValidationException", fault: smithy.FaultClient}
	}
	delete(f.tables, *in.TableName)
	return &dynamodb.DeleteTableOutput{}, nil
}

func (f *fakeDynamoDB) ListTagsOfResource(_ context.Context, in *dynamodb.ListTagsOfResourceInput, _ ...func(*dynamodb.Options)) (*dynamodb.ListTagsOfResourceOutput, error) {
	f.listTagsCalls++
	if f.listTagsOfResourceErr != nil {
		return nil, f.listTagsOfResourceErr
	}
	t := f.findByARN(*in.ResourceArn)
	if t == nil {
		return nil, &types.ResourceNotFoundException{}
	}
	return &dynamodb.ListTagsOfResourceOutput{Tags: mapToTags(t.tags)}, nil
}

func (f *fakeDynamoDB) TagResource(_ context.Context, in *dynamodb.TagResourceInput, _ ...func(*dynamodb.Options)) (*dynamodb.TagResourceOutput, error) {
	t := f.findByARN(*in.ResourceArn)
	if t == nil {
		return nil, &types.ResourceNotFoundException{}
	}
	if t.tags == nil {
		t.tags = map[string]string{}
	}
	maps.Copy(t.tags, tagsToMap(in.Tags))
	return &dynamodb.TagResourceOutput{}, nil
}

func (f *fakeDynamoDB) UntagResource(_ context.Context, in *dynamodb.UntagResourceInput, _ ...func(*dynamodb.Options)) (*dynamodb.UntagResourceOutput, error) {
	t := f.findByARN(*in.ResourceArn)
	if t == nil {
		return nil, &types.ResourceNotFoundException{}
	}
	for _, k := range in.TagKeys {
		delete(t.tags, k)
	}
	return &dynamodb.UntagResourceOutput{}, nil
}

func (f *fakeDynamoDB) UpdateContinuousBackups(_ context.Context, in *dynamodb.UpdateContinuousBackupsInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateContinuousBackupsOutput, error) {
	if f.updateContinuousBackupsErr != nil {
		return nil, f.updateContinuousBackupsErr
	}
	t, ok := f.tables[*in.TableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{}
	}
	if in.PointInTimeRecoverySpecification != nil {
		t.pitrEnabled = in.PointInTimeRecoverySpecification.PointInTimeRecoveryEnabled != nil && *in.PointInTimeRecoverySpecification.PointInTimeRecoveryEnabled
		if in.PointInTimeRecoverySpecification.RecoveryPeriodInDays != nil {
			t.retentionDays = *in.PointInTimeRecoverySpecification.RecoveryPeriodInDays
		}
	}
	return &dynamodb.UpdateContinuousBackupsOutput{}, nil
}

func (f *fakeDynamoDB) DescribeContinuousBackups(_ context.Context, in *dynamodb.DescribeContinuousBackupsInput, _ ...func(*dynamodb.Options)) (*dynamodb.DescribeContinuousBackupsOutput, error) {
	f.describeBackupCalls++
	t, ok := f.tables[*in.TableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{}
	}
	status := types.PointInTimeRecoveryStatusDisabled
	if t.pitrEnabled {
		status = types.PointInTimeRecoveryStatusEnabled
	}
	var retentionDays *int32
	if t.retentionDays != 0 {
		retentionDays = &t.retentionDays
	}
	return &dynamodb.DescribeContinuousBackupsOutput{
		ContinuousBackupsDescription: &types.ContinuousBackupsDescription{
			PointInTimeRecoveryDescription: &types.PointInTimeRecoveryDescription{
				PointInTimeRecoveryStatus: status,
				RecoveryPeriodInDays:      retentionDays,
			},
		},
	}, nil
}

func (f *fakeDynamoDB) Scan(_ context.Context, in *dynamodb.ScanInput, _ ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	f.scanCalls++
	t, ok := f.tables[*in.TableName]
	if !ok {
		return nil, &types.ResourceNotFoundException{}
	}
	if t.pageEndsEarly {
		return &dynamodb.ScanOutput{Count: 0, LastEvaluatedKey: map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "next"}}}, nil
	}
	if t.itemCount == 0 {
		return &dynamodb.ScanOutput{Count: 0}, nil
	}
	return &dynamodb.ScanOutput{Count: 1}, nil
}

func (f *fakeDynamoDB) findByARN(arn string) *fakeTable {
	for _, t := range f.tables {
		if t.arn == arn {
			return t
		}
	}
	return nil
}

func (f *fakeDynamoDB) tableByARN(arn string) *fakeTable {
	for _, t := range f.tables {
		if t.arn == arn {
			return t
		}
	}
	return nil
}

func (f *fakeDynamoDB) GetResourcePolicy(_ context.Context, in *dynamodb.GetResourcePolicyInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetResourcePolicyOutput, error) {
	if f.getPolicyErr != nil {
		return nil, f.getPolicyErr
	}
	t := f.tableByARN(*in.ResourceArn)
	if t == nil {
		return nil, &types.ResourceNotFoundException{}
	}
	if t.policy == "" {
		return nil, &types.PolicyNotFoundException{}
	}
	revision := fmt.Sprint(t.policyRevision)
	return &dynamodb.GetResourcePolicyOutput{Policy: aws.String(t.policy), RevisionId: &revision}, nil
}

// checkRevision mirrors ExpectedRevisionId: NO_POLICY means "only if there is
// none", anything else must be the current revision, and a mismatch is a
// PolicyNotFoundException.
func (t *fakeTable) checkRevision(expected *string) error {
	switch {
	case expected == nil:
		return nil
	case *expected == noPolicyRevision && t.policy == "":
		return nil
	case *expected == fmt.Sprint(t.policyRevision) && t.policy != "":
		return nil
	}
	return &types.PolicyNotFoundException{}
}

func (f *fakeDynamoDB) PutResourcePolicy(_ context.Context, in *dynamodb.PutResourcePolicyInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutResourcePolicyOutput, error) {
	if f.putPolicyErr != nil {
		return nil, f.putPolicyErr
	}
	t := f.tableByARN(*in.ResourceArn)
	if t == nil {
		return nil, &types.ResourceNotFoundException{}
	}
	if err := t.checkRevision(in.ExpectedRevisionId); err != nil {
		return nil, err
	}
	t.policy = *in.Policy
	t.policyRevision++
	f.policyWrites++
	revision := fmt.Sprint(t.policyRevision)
	return &dynamodb.PutResourcePolicyOutput{RevisionId: &revision}, nil
}

func (f *fakeDynamoDB) DeleteResourcePolicy(_ context.Context, in *dynamodb.DeleteResourcePolicyInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteResourcePolicyOutput, error) {
	if f.deletePolicyErr != nil {
		return nil, f.deletePolicyErr
	}
	t := f.tableByARN(*in.ResourceArn)
	if t == nil {
		return nil, &types.ResourceNotFoundException{}
	}
	if err := t.checkRevision(in.ExpectedRevisionId); err != nil {
		return nil, err
	}
	t.policy = ""
	f.policyWrites++
	return &dynamodb.DeleteResourcePolicyOutput{}, nil
}
