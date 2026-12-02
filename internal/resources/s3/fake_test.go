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

package s3

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// fakeHTTPStatusError builds a generic, un-typed error carrying only an
// HTTP status code — the shape HeadBucket's own docs confirm it returns for
// a missing/forbidden/relocated bucket instead of a typed exception with a
// message body.
func fakeHTTPStatusError(status int) error {
	return &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
			Err:      errors.New("generic HTTP status error"),
		},
	}
}

// fakeAWSError is a minimal smithy.APIError implementation for injecting
// AWS-style errors (NoSuchTagSet, throttling, permission-denied, ...) into
// fakeS3 calls, so error-classification behavior is actually exercisable
// in tests.
type fakeAWSError struct {
	code  string
	fault smithy.ErrorFault
}

func (e *fakeAWSError) Error() string                 { return e.code }
func (e *fakeAWSError) ErrorCode() string             { return e.code }
func (e *fakeAWSError) ErrorMessage() string          { return e.code }
func (e *fakeAWSError) ErrorFault() smithy.ErrorFault { return e.fault }

// fakeObjectVersion and fakeUpload model just enough of a bucket's contents
// to exercise the emptiness check and the deletion sequence (object
// versions + delete markers + in-progress multipart uploads).
type fakeObjectVersion struct {
	key            string
	versionID      string
	isDeleteMarker bool
}

type fakeUpload struct {
	key      string
	uploadID string
}

type fakeBucket struct {
	tags             map[string]string
	versioningStatus types.BucketVersioningStatus
	hasLifecycle     bool
	lifecycleRules   []types.LifecycleRule
	minTransition    types.TransitionDefaultMinimumObjectSize
	versions         []fakeObjectVersion
	uploads          []fakeUpload
	// kmsKeyARN backs GetBucketEncryption's response - empty means no
	// PutBucketEncryption call has ever been made for this bucket, the
	// same "not found" state a real, never-explicitly-configured bucket
	// reports despite already using default SSE-S3 encryption.
	kmsKeyARN string
	// bucketKeyEnabled backs the same response's BucketKeyEnabled.
	bucketKeyEnabled bool
	// policy backs GetBucketPolicy's response - empty means no
	// PutBucketPolicy call has ever been made, matching a real bucket's
	// NoSuchBucketPolicy response.
	policy string
	// website, policyPublic, publicBlock and aclGrants back the exposure
	// reads. A nil publicBlock is a bucket with none configured.
	website      bool
	policyPublic bool
	publicBlock  *types.PublicAccessBlockConfiguration
	aclGrants    []types.Grant
}

type fakeS3 struct {
	buckets map[string]*fakeBucket // keyed by bucket name

	createBucketErr         error
	headBucketErr           error
	getBucketTaggingErr     error
	putBucketTaggingErr     error
	abortMultipartUploadErr error
	deleteObjectsErr        error
	getBucketWebsiteErr     error
	getPublicAccessBlockErr error
	getBucketAclErr         error

	// policyWrites counts PutBucketPolicy and DeleteBucketPolicy calls.
	policyWrites int

	// multipartPageSize caps ListMultipartUploads pages (0 = unlimited);
	// uploadsMu guards uploads and aborts since aborts run concurrently;
	// afterAborts, if set, runs after each abort with the running count.
	multipartPageSize int
	uploadsMu         sync.Mutex
	aborts            int
	afterAborts       func(abortsSoFar int)

	// lifecycleWrites counts Put and Delete lifecycle calls together.
	lifecycleWrites int

	// getBucketTaggingCalls/putBucketTaggingCalls let tests assert that the
	// atomic-tag-on-create path never triggers the separate tagging round
	// trip that only adopting a pre-existing bucket still needs.
	getBucketTaggingCalls    int
	putBucketTaggingCalls    int
	putBucketEncryptionCalls int
	listObjectVersionsCalls  int
	// failToDeleteKey, if set, makes DeleteObjects report that one key
	// failed (via Errors) while leaving it in place, simulating S3's
	// documented partial-failure behavior within an otherwise-successful call.
	failToDeleteKey string
}

func newFakeS3() *fakeS3 {
	return &fakeS3{buckets: map[string]*fakeBucket{}}
}

func (f *fakeS3) HeadBucket(_ context.Context, in *s3sdk.HeadBucketInput, _ ...func(*s3sdk.Options)) (*s3sdk.HeadBucketOutput, error) {
	if f.headBucketErr != nil {
		return nil, f.headBucketErr
	}
	if _, ok := f.buckets[*in.Bucket]; !ok {
		return nil, &types.NotFound{}
	}
	return &s3sdk.HeadBucketOutput{}, nil
}

func (f *fakeS3) CreateBucket(_ context.Context, in *s3sdk.CreateBucketInput, _ ...func(*s3sdk.Options)) (*s3sdk.CreateBucketOutput, error) {
	if f.createBucketErr != nil {
		return nil, f.createBucketErr
	}
	for _, reserved := range []string{"xn--", "sthree-", "amzn-s3-demo-"} {
		if strings.HasPrefix(*in.Bucket, reserved) {
			return nil, &fakeAWSError{code: "InvalidBucketName"}
		}
	}
	b := &fakeBucket{}
	if in.CreateBucketConfiguration != nil && len(in.CreateBucketConfiguration.Tags) > 0 {
		b.tags = tagsToMap(in.CreateBucketConfiguration.Tags)
	}
	f.buckets[*in.Bucket] = b
	return &s3sdk.CreateBucketOutput{}, nil
}

func (f *fakeS3) DeleteBucket(_ context.Context, in *s3sdk.DeleteBucketInput, _ ...func(*s3sdk.Options)) (*s3sdk.DeleteBucketOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if len(b.versions) > 0 || len(b.uploads) > 0 {
		return nil, &fakeAWSError{code: "BucketNotEmpty"}
	}
	delete(f.buckets, *in.Bucket)
	return &s3sdk.DeleteBucketOutput{}, nil
}

func (f *fakeS3) GetBucketTagging(_ context.Context, in *s3sdk.GetBucketTaggingInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketTaggingOutput, error) {
	f.getBucketTaggingCalls++
	if f.getBucketTaggingErr != nil {
		return nil, f.getBucketTaggingErr
	}
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if len(b.tags) == 0 {
		return nil, noSuchTagSetError()
	}
	return &s3sdk.GetBucketTaggingOutput{TagSet: mapToTags(b.tags)}, nil
}

func (f *fakeS3) PutBucketTagging(_ context.Context, in *s3sdk.PutBucketTaggingInput, _ ...func(*s3sdk.Options)) (*s3sdk.PutBucketTaggingOutput, error) {
	f.putBucketTaggingCalls++
	if f.putBucketTaggingErr != nil {
		return nil, f.putBucketTaggingErr
	}
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	// A bucket holds at most 50 tags.
	if len(in.Tagging.TagSet) > 50 {
		return nil, &fakeAWSError{code: "BadRequest", fault: smithy.FaultClient}
	}
	b.tags = tagsToMap(in.Tagging.TagSet)
	return &s3sdk.PutBucketTaggingOutput{}, nil
}

func (f *fakeS3) GetBucketPolicy(_ context.Context, in *s3sdk.GetBucketPolicyInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketPolicyOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if b.policy == "" {
		return nil, &fakeAWSError{code: "NoSuchBucketPolicy"}
	}
	policy := b.policy
	return &s3sdk.GetBucketPolicyOutput{Policy: &policy}, nil
}

func (f *fakeS3) PutBucketPolicy(_ context.Context, in *s3sdk.PutBucketPolicyInput, _ ...func(*s3sdk.Options)) (*s3sdk.PutBucketPolicyOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	b.policy = *in.Policy
	f.policyWrites++
	return &s3sdk.PutBucketPolicyOutput{}, nil
}

func (f *fakeS3) DeleteBucketPolicy(_ context.Context, in *s3sdk.DeleteBucketPolicyInput, _ ...func(*s3sdk.Options)) (*s3sdk.DeleteBucketPolicyOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	b.policy = ""
	f.policyWrites++
	return &s3sdk.DeleteBucketPolicyOutput{}, nil
}

func (f *fakeS3) PutBucketVersioning(_ context.Context, in *s3sdk.PutBucketVersioningInput, _ ...func(*s3sdk.Options)) (*s3sdk.PutBucketVersioningOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	b.versioningStatus = in.VersioningConfiguration.Status
	return &s3sdk.PutBucketVersioningOutput{}, nil
}

func (f *fakeS3) GetBucketVersioning(_ context.Context, in *s3sdk.GetBucketVersioningInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketVersioningOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	return &s3sdk.GetBucketVersioningOutput{Status: b.versioningStatus}, nil
}

func (f *fakeS3) PutBucketEncryption(_ context.Context, in *s3sdk.PutBucketEncryptionInput, _ ...func(*s3sdk.Options)) (*s3sdk.PutBucketEncryptionOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	for _, rule := range in.ServerSideEncryptionConfiguration.Rules {
		if rule.ApplyServerSideEncryptionByDefault != nil && rule.ApplyServerSideEncryptionByDefault.KMSMasterKeyID != nil {
			b.kmsKeyARN = *rule.ApplyServerSideEncryptionByDefault.KMSMasterKeyID
			b.bucketKeyEnabled = aws.ToBool(rule.BucketKeyEnabled)
		}
	}
	f.putBucketEncryptionCalls++
	return &s3sdk.PutBucketEncryptionOutput{}, nil
}

func (f *fakeS3) GetBucketEncryption(_ context.Context, in *s3sdk.GetBucketEncryptionInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketEncryptionOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if b.kmsKeyARN == "" {
		return nil, &fakeAWSError{code: "ServerSideEncryptionConfigurationNotFoundError"}
	}
	keyARN := b.kmsKeyARN
	return &s3sdk.GetBucketEncryptionOutput{
		ServerSideEncryptionConfiguration: &types.ServerSideEncryptionConfiguration{
			Rules: []types.ServerSideEncryptionRule{
				{ApplyServerSideEncryptionByDefault: &types.ServerSideEncryptionByDefault{
					SSEAlgorithm:   types.ServerSideEncryptionAwsKms,
					KMSMasterKeyID: &keyARN,
				}, BucketKeyEnabled: aws.Bool(b.bucketKeyEnabled)},
			},
		},
	}, nil
}

func (f *fakeS3) GetBucketLifecycleConfiguration(_ context.Context, in *s3sdk.GetBucketLifecycleConfigurationInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketLifecycleConfigurationOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if !b.hasLifecycle {
		return nil, &fakeAWSError{code: "NoSuchLifecycleConfiguration"}
	}
	return &s3sdk.GetBucketLifecycleConfigurationOutput{Rules: b.lifecycleRules, TransitionDefaultMinimumObjectSize: b.minTransition}, nil
}

func (f *fakeS3) PutBucketLifecycleConfiguration(_ context.Context, in *s3sdk.PutBucketLifecycleConfigurationInput, _ ...func(*s3sdk.Options)) (*s3sdk.PutBucketLifecycleConfigurationOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	f.lifecycleWrites++
	b.hasLifecycle = true
	b.lifecycleRules = in.LifecycleConfiguration.Rules
	b.minTransition = in.TransitionDefaultMinimumObjectSize
	if b.minTransition == "" {
		b.minTransition = types.TransitionDefaultMinimumObjectSizeAllStorageClasses128k
	}
	return &s3sdk.PutBucketLifecycleConfigurationOutput{}, nil
}

func (f *fakeS3) DeleteBucketLifecycle(_ context.Context, in *s3sdk.DeleteBucketLifecycleInput, _ ...func(*s3sdk.Options)) (*s3sdk.DeleteBucketLifecycleOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	f.lifecycleWrites++
	b.hasLifecycle = false
	b.lifecycleRules = nil
	return &s3sdk.DeleteBucketLifecycleOutput{}, nil
}

func (f *fakeS3) ListObjectVersions(_ context.Context, in *s3sdk.ListObjectVersionsInput, _ ...func(*s3sdk.Options)) (*s3sdk.ListObjectVersionsOutput, error) {
	f.listObjectVersionsCalls++
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}

	var versions []types.ObjectVersion
	var markers []types.DeleteMarkerEntry
	for _, v := range b.versions {
		key, versionID := v.key, v.versionID
		if v.isDeleteMarker {
			markers = append(markers, types.DeleteMarkerEntry{Key: &key, VersionId: &versionID})
		} else {
			versions = append(versions, types.ObjectVersion{Key: &key, VersionId: &versionID})
		}
	}
	return &s3sdk.ListObjectVersionsOutput{Versions: versions, DeleteMarkers: markers}, nil
}

func (f *fakeS3) DeleteObjects(_ context.Context, in *s3sdk.DeleteObjectsInput, _ ...func(*s3sdk.Options)) (*s3sdk.DeleteObjectsOutput, error) {
	if f.deleteObjectsErr != nil {
		return nil, f.deleteObjectsErr
	}
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	toDelete := map[string]bool{}
	for _, o := range in.Delete.Objects {
		toDelete[fmt.Sprintf("%s/%s", *o.Key, versionOf(o.VersionId))] = true
	}
	var remaining []fakeObjectVersion
	var partialErrors []types.Error
	for _, v := range b.versions {
		if !toDelete[fmt.Sprintf("%s/%s", v.key, v.versionID)] {
			remaining = append(remaining, v)
			continue
		}
		if v.key == f.failToDeleteKey {
			// Simulate a real, documented S3 behavior: DeleteObjects can
			// return 200 OK overall while individual objects within the
			// batch failed - the object stays present, and its failure is
			// reported in Errors instead of Deleted.
			remaining = append(remaining, v)
			msg := "simulated per-object failure"
			partialErrors = append(partialErrors, types.Error{Key: &v.key, Message: &msg})
		}
	}
	b.versions = remaining
	return &s3sdk.DeleteObjectsOutput{Errors: partialErrors}, nil
}

func (f *fakeS3) ListMultipartUploads(_ context.Context, in *s3sdk.ListMultipartUploadsInput, _ ...func(*s3sdk.Options)) (*s3sdk.ListMultipartUploadsOutput, error) {
	f.uploadsMu.Lock()
	defer f.uploadsMu.Unlock()
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	// Like S3: ordered by key then upload ID, returning what sorts after the
	// markers, so paging still works when earlier uploads are aborted.
	sorted := slices.Clone(b.uploads)
	slices.SortFunc(sorted, func(a, c fakeUpload) int {
		return cmp.Or(cmp.Compare(a.key, c.key), cmp.Compare(a.uploadID, c.uploadID))
	})
	var uploads []types.MultipartUpload
	truncated := false
	for _, u := range sorted {
		if in.KeyMarker != nil {
			after := cmp.Or(cmp.Compare(u.key, *in.KeyMarker), cmp.Compare(u.uploadID, aws.ToString(in.UploadIdMarker)))
			if after <= 0 {
				continue
			}
		}
		if f.multipartPageSize > 0 && len(uploads) == f.multipartPageSize {
			truncated = true
			break
		}
		key, uploadID := u.key, u.uploadID
		uploads = append(uploads, types.MultipartUpload{Key: &key, UploadId: &uploadID})
	}
	out := &s3sdk.ListMultipartUploadsOutput{Uploads: uploads, IsTruncated: &truncated}
	if truncated {
		out.NextKeyMarker, out.NextUploadIdMarker = uploads[len(uploads)-1].Key, uploads[len(uploads)-1].UploadId
	}
	return out, nil
}

func (f *fakeS3) AbortMultipartUpload(_ context.Context, in *s3sdk.AbortMultipartUploadInput, _ ...func(*s3sdk.Options)) (*s3sdk.AbortMultipartUploadOutput, error) {
	f.uploadsMu.Lock()
	defer f.uploadsMu.Unlock()
	f.aborts++
	if f.afterAborts != nil {
		defer f.afterAborts(f.aborts)
	}
	if f.abortMultipartUploadErr != nil {
		return nil, f.abortMultipartUploadErr
	}
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	var remaining []fakeUpload
	found := false
	for _, u := range b.uploads {
		if u.key == *in.Key && u.uploadID == *in.UploadId {
			found = true
			continue
		}
		remaining = append(remaining, u)
	}
	if !found {
		return nil, &types.NoSuchUpload{}
	}
	b.uploads = remaining
	return &s3sdk.AbortMultipartUploadOutput{}, nil
}

func versionOf(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

// noSuchTagSetError is how S3 answers GetBucketTagging for a bucket without
// tags: the error code with a 404 status.
func noSuchTagSetError() error {
	return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusNotFound}},
		Err:      &smithy.GenericAPIError{Code: "NoSuchTagSet"},
	}}
}

func (f *fakeS3) GetBucketWebsite(_ context.Context, in *s3sdk.GetBucketWebsiteInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketWebsiteOutput, error) {
	if f.getBucketWebsiteErr != nil {
		return nil, f.getBucketWebsiteErr
	}
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if !b.website {
		return nil, &fakeAWSError{code: errCodeNoSuchWebsite}
	}
	return &s3sdk.GetBucketWebsiteOutput{}, nil
}

func (f *fakeS3) GetBucketPolicyStatus(_ context.Context, in *s3sdk.GetBucketPolicyStatusInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketPolicyStatusOutput, error) {
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if b.policy == "" {
		return nil, &fakeAWSError{code: errCodeNoSuchPolicy}
	}
	public := b.policyPublic
	return &s3sdk.GetBucketPolicyStatusOutput{PolicyStatus: &types.PolicyStatus{IsPublic: &public}}, nil
}

func (f *fakeS3) GetPublicAccessBlock(_ context.Context, in *s3sdk.GetPublicAccessBlockInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetPublicAccessBlockOutput, error) {
	if f.getPublicAccessBlockErr != nil {
		return nil, f.getPublicAccessBlockErr
	}
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	if b.publicBlock == nil {
		return nil, &fakeAWSError{code: errCodeNoSuchPublicBlock}
	}
	return &s3sdk.GetPublicAccessBlockOutput{PublicAccessBlockConfiguration: b.publicBlock}, nil
}

func (f *fakeS3) GetBucketAcl(_ context.Context, in *s3sdk.GetBucketAclInput, _ ...func(*s3sdk.Options)) (*s3sdk.GetBucketAclOutput, error) {
	if f.getBucketAclErr != nil {
		return nil, f.getBucketAclErr
	}
	b, ok := f.buckets[*in.Bucket]
	if !ok {
		return nil, &types.NoSuchBucket{}
	}
	return &s3sdk.GetBucketAclOutput{Grants: b.aclGrants}, nil
}
