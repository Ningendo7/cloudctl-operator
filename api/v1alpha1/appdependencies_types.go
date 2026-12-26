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

package v1alpha1

import (
	"bytes"
	"encoding/json"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// DeletionPolicy controls what happens to the underlying AWS resource when a
// spec entry is removed or the owning CR is deleted.
// +kubebuilder:validation:Enum=Retain;Delete
type DeletionPolicy string

const (
	// DeletionPolicyRetain leaves the AWS resource in place and marks it
	// orphaned in status. Default for anything that can hold data.
	DeletionPolicyRetain DeletionPolicy = "Retain"
	// DeletionPolicyDelete removes the AWS resource, subject to a non-empty
	// guard (queues/buckets) unless Force is set.
	DeletionPolicyDelete DeletionPolicy = "Delete"
)

// AccessLevel controls how much access a sharedWith grant confers. Decided
// by the resource's owner via SharedWithEntry, never by the consumer's own
// consumes entry — a consumer must never be able to grant itself more
// access than the owner intended just by asking for it.
// +kubebuilder:validation:Enum=ReadOnly;ReadWrite
type AccessLevel string

const (
	AccessLevelReadOnly  AccessLevel = "ReadOnly"
	AccessLevelReadWrite AccessLevel = "ReadWrite"
)

// SharedWithEntry grants another AppDependencies CR permission to consume a
// resource owned by this one. Referencing a resource is not sufficient on
// its own — the owner must explicitly list the consumer here.
type SharedWithEntry struct {
	// namespace of the consuming AppDependencies CR.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Namespace string `json:"namespace"`

	// name of the consuming AppDependencies CR.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// access controls how much this grant confers. ReadOnly still includes
	// whatever's mechanically required just to consume the resource at all
	// (e.g. deleting an SQS message once received, or subscribing to an
	// SNS topic) — it's the ability to add new data (SendMessage, Publish,
	// PutObject, PutItem, ...) that ReadWrite adds on top.
	// +optional
	// +kubebuilder:default=ReadOnly
	Access AccessLevel `json:"access,omitempty"`
}

// ConsumeRef references a resource owned by another AppDependencies CR. The
// owning CR must list this CR in the target resource's sharedWith grants, or
// the reference is reported as unauthorized rather than silently honored.
type ConsumeRef struct {
	// namespace of the AppDependencies CR that owns the resource.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Namespace string `json:"namespace"`

	// name of the AppDependencies CR that owns the resource.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// resourceName is the `name` of the specific resource entry within the
	// owning CR's section (e.g. the queue name under its sqs.resources list).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	ResourceName string `json:"resourceName"`
}

// EncryptionSpec configures storage encryption with a KMS key for one
// resource. enabled provisions a dedicated, operator-owned key just for
// this resource — the common case, no kms section ever needs to be
// touched. kmsKeyRef instead names a key declared under this CR's own
// kms.resources, for deliberate reuse of one key across several of this
// CR's resources. Keys are never shared across CRs: a resource encrypted
// with another team's key would depend on that team for its own data's
// availability. The two are mutually exclusive: reusing a key and owning
// a dedicated one are different decisions, not a spectrum.
// +kubebuilder:validation:XValidation:rule="!(self.enabled == true && has(self.kmsKeyRef))",message="enabled and kmsKeyRef are mutually exclusive"
type EncryptionSpec struct {
	// +optional
	// +kubebuilder:default=false
	Enabled bool `json:"enabled,omitempty"`

	// kmsKeyRef is the name of an entry in this CR's kms.resources.
	// +optional
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_/-]+$`
	KMSKeyRef string `json:"kmsKeyRef,omitempty"`

	// LegacyKMSKeyRef is set when the object still carries the cross-CR
	// reference object kmsKeyRef had before v0.3.0 (a CRD upgrade leaves it
	// stored as an empty object). Not part of the API: it only lets such an
	// object decode, so the controller can refuse it by name instead of the
	// whole cache failing to list.
	LegacyKMSKeyRef bool `json:"-"`
}

// UnmarshalJSON accepts the pre-v0.3.0 object form of kmsKeyRef alongside the
// current string, recording that it was seen rather than failing the decode.
func (e *EncryptionSpec) UnmarshalJSON(data []byte) error {
	var raw struct {
		Enabled   bool            `json:"enabled,omitempty"`
		KMSKeyRef json.RawMessage `json:"kmsKeyRef,omitempty"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*e = EncryptionSpec{Enabled: raw.Enabled}
	ref := bytes.TrimSpace(raw.KMSKeyRef)
	switch {
	case len(ref) == 0 || string(ref) == "null":
		return nil
	case ref[0] == '{':
		e.LegacyKMSKeyRef = true
		return nil
	default:
		return json.Unmarshal(ref, &e.KMSKeyRef)
	}
}

// ---------------------------------------------------------------------------
// SQS
// ---------------------------------------------------------------------------

// SQSOverrides exposes advanced, non-default SQS configuration.
type SQSOverrides struct {
	// visibilityTimeoutSeconds overrides the default visibility timeout.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=43200
	VisibilityTimeoutSeconds *int32 `json:"visibilityTimeoutSeconds,omitempty"`

	// maxReceiveCount overrides the default DLQ redrive maxReceiveCount.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000
	MaxReceiveCount *int32 `json:"maxReceiveCount,omitempty"`

	// contentBasedDeduplication enables SQS FIFO's automatic
	// content-hash-based deduplication, so producers don't need to supply
	// an explicit MessageDeduplicationId. Only meaningful when fifo is true.
	// +optional
	ContentBasedDeduplication *bool `json:"contentBasedDeduplication,omitempty"`
}

// SQSQueueSpec declares a single SQS queue this app owns.
type SQSQueueSpec struct {
	// name of the queue, used to derive the actual AWS queue name.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=80
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_-]+$`
	Name string `json:"name"`

	// dlq enables a dead-letter queue with a standard redrive policy.
	// +optional
	DLQ bool `json:"dlq,omitempty"`

	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// force allows deleting a non-empty queue when deletionPolicy is Delete.
	// +optional
	Force bool `json:"force,omitempty"`

	// sharedWith grants other AppDependencies CRs permission to consume this queue.
	// +optional
	// +kubebuilder:validation:MaxItems=20
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	SharedWith []SharedWithEntry `json:"sharedWith,omitempty"`

	// adopt allows this CR to take ownership of a pre-existing AWS resource
	// found under this entry's deterministic name that isn't already tagged
	// as owned by this CR. Existence-by-name alone is never treated as
	// ownership — adopt:true is the explicit, deliberate opt-in required
	// before the controller will tag and start managing something it did
	// not create. Refused if the resource is already owned by a *different*
	// AppDependencies CR — that's a naming collision, not an adoption
	// target, and adopt:true must never silently paper over that.
	// +optional
	Adopt bool `json:"adopt,omitempty"`

	// fifo creates a FIFO queue (and its DLQ, if requested) instead of a
	// standard one — ordered, deduplicated delivery. Immutable once set;
	// AWS does not support converting between FIFO and standard queues.
	// +optional
	// +kubebuilder:default=false
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="fifo is immutable; AWS does not support converting between FIFO and standard queues"
	FIFO bool `json:"fifo,omitempty"`

	// overrides allows tuning advanced settings beyond the opinionated default.
	// +optional
	Overrides *SQSOverrides `json:"overrides,omitempty"`

	// encryption enables server-side encryption with a KMS key. See
	// EncryptionSpec.
	// +optional
	Encryption *EncryptionSpec `json:"encryption,omitempty"`

	// subscribesTo creates a real SNS subscription (and the matching
	// queue resource-policy grant) from each referenced topic into this
	// queue. Each reference must be authorized via the topic's own
	// sharedWith, the same as any other cross-CR reference. Each entry takes
	// one statement of the queue policy, which SQS limits to 20 in all.
	// +optional
	// +kubebuilder:validation:MaxItems=10
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +listMapKey=resourceName
	SubscribesTo []ConsumeRef `json:"subscribesTo,omitempty"`
}

// SQSSpec is the sqs section of an AppDependencies spec.
type SQSSpec struct {
	// resources this app owns.
	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=name
	Resources []SQSQueueSpec `json:"resources,omitempty"`

	// consumes references queues owned by other AppDependencies CRs.
	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +listMapKey=resourceName
	Consumes []ConsumeRef `json:"consumes,omitempty"`
}

// ---------------------------------------------------------------------------
// SNS
// ---------------------------------------------------------------------------

// SNSOverrides exposes advanced, non-default SNS configuration.
type SNSOverrides struct {
	// contentBasedDeduplication enables SNS FIFO's automatic
	// content-hash-based deduplication. Only meaningful when fifo is true.
	// +optional
	ContentBasedDeduplication *bool `json:"contentBasedDeduplication,omitempty"`
}

type SNSTopicSpec struct {
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_-]+$`
	Name string `json:"name"`

	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// +optional
	Force bool `json:"force,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxItems=20
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	SharedWith []SharedWithEntry `json:"sharedWith,omitempty"`

	// adopt allows this CR to take ownership of a pre-existing AWS resource
	// found under this entry's deterministic name that isn't already tagged
	// as owned by this CR. Same semantics as sqs's adopt field.
	// +optional
	Adopt bool `json:"adopt,omitempty"`

	// fifo creates a FIFO topic instead of a standard one — ordered,
	// deduplicated delivery, deliverable only to FIFO SQS subscriptions.
	// Immutable once set; AWS does not support converting between FIFO and
	// standard topics.
	// +optional
	// +kubebuilder:default=false
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="fifo is immutable; AWS does not support converting between FIFO and standard topics"
	FIFO bool `json:"fifo,omitempty"`

	// overrides allows tuning advanced settings beyond the opinionated default.
	// +optional
	Overrides *SNSOverrides `json:"overrides,omitempty"`

	// encryption enables server-side encryption with a KMS key. See
	// EncryptionSpec.
	// +optional
	Encryption *EncryptionSpec `json:"encryption,omitempty"`
}

type SNSSpec struct {
	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=name
	Resources []SNSTopicSpec `json:"resources,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +listMapKey=resourceName
	Consumes []ConsumeRef `json:"consumes,omitempty"`
}

// ---------------------------------------------------------------------------
// S3
// ---------------------------------------------------------------------------

// S3BackupSpec enables versioning + lifecycle-based point-in-time recovery.
// Deliberately separate from S3ReplicationSpec — see the design notes on
// why HA/backup/DR are kept as independent, explicit toggles.
type S3BackupSpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
}

// S3ReplicationSpec configures cross-region replication. Region is required
// when enabled — this is a self-contained check (only needs fields on this
// same object), so it's enforced here via CEL. The separate check that
// region must differ from the cluster's *primary* region needs controller
// configuration this object can't see, so that one is enforced at reconcile
// time instead, not here.
// +kubebuilder:validation:XValidation:rule="!self.enabled || size(self.region) > 0",message="region is required when replication is enabled"
// +kubebuilder:validation:XValidation:rule="!self.enabled",message="replication is not implemented yet: it needs a bucket and a role in a second region, which the operator cannot create"
type S3ReplicationSpec struct {
	// +optional
	// +kubebuilder:default=false
	Enabled bool `json:"enabled,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxLength=20
	Region string `json:"region,omitempty"`
}

// S3LifecycleRule overrides a single lifecycle transition/expiration rule.
// +kubebuilder:validation:XValidation:rule="!has(self.transitionStorageClass) || has(self.transitionAfterDays)",message="transitionAfterDays is required when transitionStorageClass is set"
type S3LifecycleRule struct {
	// id is a human-readable identifier for this rule.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	ID string `json:"id"`

	// transitionAfterDays moves objects to transitionStorageClass after this
	// many days. Both fields must be set together.
	// +optional
	// +kubebuilder:validation:Minimum=1
	TransitionAfterDays *int32 `json:"transitionAfterDays,omitempty"`

	// transitionStorageClass is the destination storage class for the
	// transition above.
	// +optional
	// +kubebuilder:validation:Enum=STANDARD_IA;ONEZONE_IA;GLACIER;DEEP_ARCHIVE;INTELLIGENT_TIERING
	TransitionStorageClass string `json:"transitionStorageClass,omitempty"`

	// expirationAfterDays permanently deletes the *current* version of an
	// object after this many days. Be careful pairing this with backup —
	// it deletes live data, not old versions; see
	// noncurrentVersionExpirationAfterDays for cleaning up superseded
	// versions instead.
	// +optional
	// +kubebuilder:validation:Minimum=1
	ExpirationAfterDays *int32 `json:"expirationAfterDays,omitempty"`

	// noncurrentVersionExpirationAfterDays permanently deletes *superseded*
	// (noncurrent) object versions this many days after they stop being
	// current. This is what actually bounds storage growth from
	// versioning without ever touching the live object — the default
	// backup lifecycle policy uses this, not expirationAfterDays.
	// +optional
	// +kubebuilder:validation:Minimum=1
	NoncurrentVersionExpirationAfterDays *int32 `json:"noncurrentVersionExpirationAfterDays,omitempty"`
}

// S3Overrides exposes advanced, non-default S3 configuration beyond the
// opinionated backup/replication toggles.
type S3Overrides struct {
	// versioningEnabled overrides the default versioning behavior. backup
	// and replication both imply versioning on their own; this lets
	// versioning be turned on independently of either, e.g. for a bucket
	// with neither backup nor replication enabled.
	// +optional
	VersioningEnabled *bool `json:"versioningEnabled,omitempty"`

	// lifecycleRules is the bucket's whole set of lifecycle rules: any other
	// rule on the bucket is removed, and an empty list removes them all. When
	// unset, rules the operator didn't add are kept, and backup's default
	// rule is added only to a bucket with no other rule. No omitempty, so
	// that an empty list stays distinct from unset.
	// +optional
	// +kubebuilder:validation:MaxItems=10
	// +listType=map
	// +listMapKey=id
	LifecycleRules []S3LifecycleRule `json:"lifecycleRules"`
}

type S3BucketSpec struct {
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9.-]+$`
	Name string `json:"name"`

	// +optional
	Backup *S3BackupSpec `json:"backup,omitempty"`

	// +optional
	Replication *S3ReplicationSpec `json:"replication,omitempty"`

	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// +optional
	Force bool `json:"force,omitempty"`

	// adopt allows this CR to take ownership of a pre-existing AWS resource
	// found under this entry's deterministic name that isn't already tagged
	// as owned by this CR. Same semantics as sqs/sns/dynamodb's adopt field.
	// +optional
	Adopt bool `json:"adopt,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxItems=20
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	SharedWith []SharedWithEntry `json:"sharedWith,omitempty"`

	// overrides allows tuning advanced S3 settings (versioning, lifecycle
	// rules) beyond the opinionated backup/replication defaults.
	// +optional
	Overrides *S3Overrides `json:"overrides,omitempty"`

	// encryption enables server-side encryption with a KMS key. See
	// EncryptionSpec.
	// +optional
	Encryption *EncryptionSpec `json:"encryption,omitempty"`
}

type S3Spec struct {
	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=name
	Resources []S3BucketSpec `json:"resources,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +listMapKey=resourceName
	Consumes []ConsumeRef `json:"consumes,omitempty"`
}

// ---------------------------------------------------------------------------
// DynamoDB
// ---------------------------------------------------------------------------

type DynamoDBBackupSpec struct {
	// enabled turns on point-in-time recovery. On unless set to false, also
	// when backup is left out.
	// +optional
	// +kubebuilder:default=true
	Enabled bool `json:"enabled"`

	// retentionDays sets how far back point-in-time recovery can restore
	// to. Only meaningful when enabled is true; AWS's own default (35
	// days) applies when left unset.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=35
	RetentionDays *int32 `json:"retentionDays,omitempty"`
}

// DynamoDBBillingMode is a decision, not a raw throughput configuration —
// PayPerRequest (the default) requires zero capacity planning and fits the
// overwhelming majority of workloads; Provisioned is the deliberate
// opt-out for a team with a steady, predictable access pattern who wants
// cost control via reserved capacity instead. Deliberately doesn't expose
// raw read/write capacity unit numbers — that's exactly the kind of
// "Terraform-in-YAML" configuration surface this CRD avoids. Provisioned
// tables get AWS's own long-standing default capacity; scale from there
// via Application Auto Scaling directly, not through this CRD.
// +kubebuilder:validation:Enum=PayPerRequest;Provisioned
type DynamoDBBillingMode string

const (
	DynamoDBBillingModePayPerRequest DynamoDBBillingMode = "PayPerRequest"
	DynamoDBBillingModeProvisioned   DynamoDBBillingMode = "Provisioned"
)

// DynamoDBOverrides exposes advanced, non-default DynamoDB configuration.
type DynamoDBOverrides struct {
	// billingMode chooses between AWS's on-demand (default) and
	// provisioned capacity modes.
	// +optional
	// +kubebuilder:default=PayPerRequest
	BillingMode DynamoDBBillingMode `json:"billingMode,omitempty"`
}

type DynamoDBTableSpec struct {
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_.-]+$`
	Name string `json:"name"`

	// partitionKey is the table's partition key attribute name. AWS does not
	// allow changing a table's key schema after creation, so this is
	// immutable once set.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="partitionKey is immutable; AWS does not support changing a table's key schema after creation"
	PartitionKey string `json:"partitionKey"`

	// sortKey is the table's optional sort key attribute name. Immutable
	// once set, for the same reason as partitionKey.
	// +optional
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="sortKey is immutable; AWS does not support changing a table's key schema after creation"
	SortKey string `json:"sortKey,omitempty"`

	// backup configures point-in-time recovery, which is on unless disabled
	// here.
	// +optional
	Backup *DynamoDBBackupSpec `json:"backup,omitempty"`

	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// +optional
	Force bool `json:"force,omitempty"`

	// adopt allows this CR to take ownership of a pre-existing AWS resource
	// found under this entry's deterministic name that isn't already tagged
	// as owned by this CR. Same semantics as sqs/sns's adopt field.
	// +optional
	Adopt bool `json:"adopt,omitempty"`

	// deletionProtection makes AWS refuse to delete the table until it is
	// turned off. Unset means on for a table this operator creates, and the
	// table is left as it is afterwards, adopted ones included; set, the
	// table is kept in line with it while declared. The operator turns it off
	// itself just before deleting a table it has decided to delete.
	// +optional
	DeletionProtection *bool `json:"deletionProtection,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxItems=20
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	SharedWith []SharedWithEntry `json:"sharedWith,omitempty"`

	// overrides allows tuning advanced settings beyond the opinionated default.
	// +optional
	Overrides *DynamoDBOverrides `json:"overrides,omitempty"`

	// encryption enables server-side encryption with a KMS key. See
	// EncryptionSpec.
	// +optional
	Encryption *EncryptionSpec `json:"encryption,omitempty"`
}

type DynamoDBSpec struct {
	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=name
	Resources []DynamoDBTableSpec `json:"resources,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +listMapKey=resourceName
	Consumes []ConsumeRef `json:"consumes,omitempty"`
}

// ---------------------------------------------------------------------------
// RDS
// ---------------------------------------------------------------------------

// RDSHighAvailabilitySpec enables Multi-AZ failover. Kept separate from
// RDSBackupSpec/RDSReplicationSpec because each protects against a
// different failure mode: Multi-AZ against infrastructure failure,
// backup against a logical/human mistake, cross-region replication
// against a regional outage - one combined flag would give a false sense
// of covering all three.
type RDSHighAvailabilitySpec struct {
	// +optional
	// +kubebuilder:default=false
	Enabled bool `json:"enabled,omitempty"`
}

// RDSBackupSpec enables automated backups and point-in-time recovery.
type RDSBackupSpec struct {
	// enabled turns on automated backups. On unless set to false, also when
	// backup is left out.
	// +optional
	// +kubebuilder:default=true
	Enabled bool `json:"enabled"`

	// retentionDays is how many days of automated backups are kept, 7 when
	// unset. It is raised to this value and never lowered.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=35
	RetentionDays *int32 `json:"retentionDays,omitempty"`
}

// RDSReplicationSpec configures a cross-region read replica for disaster
// recovery. Region is required when enabled: this is a self-contained
// check, enforced here rather than at reconcile time.
// +kubebuilder:validation:XValidation:rule="!self.enabled || size(self.region) > 0",message="region is required when replication is enabled"
// +kubebuilder:validation:XValidation:rule="!self.enabled",message="replication is not implemented yet: it needs clients in a second region, which the operator does not have"
type RDSReplicationSpec struct {
	// +optional
	// +kubebuilder:default=false
	Enabled bool `json:"enabled,omitempty"`

	// +optional
	// +kubebuilder:validation:MaxLength=20
	Region string `json:"region,omitempty"`
}

// RDSInstanceSpec declares a single RDS instance this app owns.
//
// encryption is immutable once set - unlike every other resource type's
// encryption flag, RDS's StorageEncrypted cannot be toggled on an
// existing instance; enabling it later requires a full snapshot-and-
// restore into a new instance, which this design doesn't attempt.
// +kubebuilder:validation:XValidation:rule="has(self.encryption) == has(oldSelf.encryption) && (!has(self.encryption) || self.encryption == oldSelf.encryption)",message="encryption is immutable on an RDS instance; AWS does not support enabling storage encryption after creation"
// engine is immutable - AWS never allows changing an instance's engine
// after creation, so this blocks the edit outright instead of silently
// accepting a change the controller could never apply.
// +kubebuilder:validation:XValidation:rule="self.engine == oldSelf.engine",message="engine is immutable on an RDS instance"
// dbSubnetGroupName is immutable here (though AWS itself allows changing
// it): doing so would mean re-resolving the instance's VPC and moving its
// dedicated security group, which this design doesn't attempt yet.
// +kubebuilder:validation:XValidation:rule="self.dbSubnetGroupName == oldSelf.dbSubnetGroupName",message="dbSubnetGroupName is immutable on an RDS instance for now - moving VPCs isn't supported"
// +kubebuilder:validation:XValidation:rule="!has(self.maxAllocatedStorage) || self.maxAllocatedStorage > self.allocatedStorage",message="maxAllocatedStorage must be larger than allocatedStorage"
type RDSInstanceSpec struct {
	// name of the instance, used to derive the actual AWS DB instance
	// identifier.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9-]+$`
	Name string `json:"name"`

	// dbSubnetGroupName references a DBSubnetGroup that must already
	// exist - this operator never creates VPC-level networking. The
	// referencing namespace must be covered by a matching
	// RDSSubnetGroupGrant, or reconciliation reports
	// SubnetGroupNotAuthorized.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	DBSubnetGroupName string `json:"dbSubnetGroupName"`

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=postgres;mysql;mariadb
	Engine string `json:"engine"`

	// engineVersion is the minimum engine version, as dotted numbers such as
	// "16" or "16.4". A higher version upgrades the instance (a major
	// upgrade included); an instance already at or past it is left alone,
	// since AWS applies minor upgrades itself and never downgrades.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=20
	// +kubebuilder:validation:Pattern=`^[0-9]+(\.[0-9]+)*$`
	EngineVersion string `json:"engineVersion"`

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=50
	// +kubebuilder:validation:Pattern=`^db\.[a-z0-9]+\.[a-z0-9]+$`
	InstanceClass string `json:"instanceClass"`

	// allocatedStorage in GiB. Can only grow once set. AWS rounds a growth
	// up to at least 10% more than the current size. Growth applies at once
	// when nothing else is pending, otherwise with the other changes.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=20
	// +kubebuilder:validation:Maximum=65536
	// +kubebuilder:validation:XValidation:rule="self >= oldSelf",message="allocatedStorage cannot be decreased"
	AllocatedStorage int32 `json:"allocatedStorage"`

	// maxAllocatedStorage turns on storage autoscaling: RDS grows the
	// instance on its own, up to this many GiB, when it runs low on space.
	// Off unless set, because growth is billed. Removing it leaves
	// autoscaling as it is.
	// +optional
	// +kubebuilder:validation:Minimum=21
	// +kubebuilder:validation:Maximum=65536
	MaxAllocatedStorage *int32 `json:"maxAllocatedStorage,omitempty"`

	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// allowMajorVersionUpgrade lets engineVersion move the instance to a new
	// major version. Without it a major upgrade is refused, since it can't be
	// undone and can break applications.
	// +optional
	AllowMajorVersionUpgrade bool `json:"allowMajorVersionUpgrade,omitempty"`

	// applyImmediately applies instance class, engine version, Multi-AZ,
	// backup and storage changes now instead of in the instance's next
	// weekly maintenance window. Class and engine changes cause downtime,
	// and an immediate change also applies any change already pending.
	// +optional
	ApplyImmediately bool `json:"applyImmediately,omitempty"`

	// adopt allows this CR to take ownership of a pre-existing AWS
	// resource found under this entry's deterministic name that isn't
	// already tagged as owned by this CR. Same semantics as every other
	// resource type's adopt field.
	// +optional
	Adopt bool `json:"adopt,omitempty"`

	// deletionProtection makes AWS refuse to delete the instance until it
	// is turned off. Unset means on for an instance this operator creates,
	// and the instance is kept in line with it while declared. Unset on an
	// adopted instance, the instance's own setting is left alone and only
	// reported when off.
	// +optional
	DeletionProtection *bool `json:"deletionProtection,omitempty"`

	// sharedWith grants other AppDependencies CRs network access to this
	// instance via a dedicated, operator-owned security group - not an
	// IAM grant. It authorizes network reachability only: a consumer gets
	// the host and port in its ConfigMap but never credentials, which stay
	// with the owner, who creates per-app database users.
	// Requires EKS Security Groups for Pods to be enabled on the cluster.
	// +optional
	// +kubebuilder:validation:MaxItems=20
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	SharedWith []SharedWithEntry `json:"sharedWith,omitempty"`

	// +optional
	HighAvailability *RDSHighAvailabilitySpec `json:"highAvailability,omitempty"`

	// backup configures automated backups, which are on unless disabled
	// here. They are only ever turned on or extended, never turned off or
	// shortened: that deletes existing backups, so do it in AWS directly if
	// intended.
	// +optional
	Backup *RDSBackupSpec `json:"backup,omitempty"`

	// +optional
	Replication *RDSReplicationSpec `json:"replication,omitempty"`

	// encryption chooses the KMS key for storage encryption. See
	// EncryptionSpec. Unset, storage is encrypted with AWS's own RDS key;
	// enabled: false without a kmsKeyRef leaves it unencrypted. Immutable:
	// AWS cannot change an instance's storage encryption in place, so it can
	// be neither added to, changed on, nor removed from an existing entry.
	// +optional
	Encryption *EncryptionSpec `json:"encryption,omitempty"`
}

// RDSSpec is the rds section of an AppDependencies spec.
type RDSSpec struct {
	// resources this app owns.
	// +optional
	// +kubebuilder:validation:MaxItems=20
	// +listType=map
	// +listMapKey=name
	Resources []RDSInstanceSpec `json:"resources,omitempty"`

	// consumes references RDS instances owned by other AppDependencies
	// CRs. Unlike every other resource type, this never feeds IAM policy
	// derivation - it only ever authorizes network reachability via the
	// producer's dedicated security group. This is included despite direct
	// cross-service database access being unusual (a shared multi-tenant instance,
	// direct reporting/analytics access, or temporary access during a migration).
	// +optional
	// +kubebuilder:validation:MaxItems=20
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	// +listMapKey=resourceName
	Consumes []ConsumeRef `json:"consumes,omitempty"`
}

// ---------------------------------------------------------------------------
// KMS
// ---------------------------------------------------------------------------

type KMSKeySpec struct {
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9_/-]+$`
	Name string `json:"name"`

	// +optional
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// adopt allows this CR to take ownership of a pre-existing AWS resource
	// found under this entry's deterministic alias that isn't already
	// tagged as owned by this CR. Same semantics as every other resource
	// type's adopt field. No force field: unlike every other resource
	// type, a KMS key isn't "non-empty" in a way force could ever
	// legitimately override — deleting one while anything still uses it to
	// encrypt data makes that data permanently unrecoverable elsewhere,
	// not just gone from this CR.
	// +optional
	Adopt bool `json:"adopt,omitempty"`
}

type KMSSpec struct {
	// +optional
	// +kubebuilder:validation:MaxItems=50
	// +listType=map
	// +listMapKey=name
	Resources []KMSKeySpec `json:"resources,omitempty"`
}

// ---------------------------------------------------------------------------
// Alarms
// ---------------------------------------------------------------------------

// AlarmsSpec turns on standard CloudWatch alarms (queue depth/age, error
// rates, throttling) for whatever SQS/SNS/DynamoDB resources are declared
// in this CR. A single CR-wide switch, not per-resource — a team declaring
// resources in one CR almost always wants uniform alerting across them.
type AlarmsSpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// snsTopicRef points at an SNS topic to notify when an alarm fires (and
	// clears), resolved through the exact same sharedWith/consumes
	// authorization path as any other cross-CR reference — the referenced
	// topic's owner must list this CR in its sharedWith. Left unset, alarms
	// are still created (visible in CloudWatch, e.g. for a dashboard) but
	// have no actions, so nothing pages anyone.
	// +optional
	SnsTopicRef *ConsumeRef `json:"snsTopicRef,omitempty"`
}

// ---------------------------------------------------------------------------
// Spec / Status
// ---------------------------------------------------------------------------

// AppDependenciesSpec defines the desired state of AppDependencies
type AppDependenciesSpec struct {
	// serviceAccountName is the ServiceAccount to annotate with the derived
	// IAM role's ARN (IRSA). If unset, the controller creates and owns one
	// named after this CR. Always resolved in this CR's own namespace —
	// cross-namespace targeting would let a CR attach its IAM permissions to
	// an identity it doesn't control, so there is no namespace field here.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// +optional
	SQS *SQSSpec `json:"sqs,omitempty"`

	// +optional
	SNS *SNSSpec `json:"sns,omitempty"`

	// +optional
	S3 *S3Spec `json:"s3,omitempty"`

	// +optional
	DynamoDB *DynamoDBSpec `json:"dynamodb,omitempty"`

	// +optional
	RDS *RDSSpec `json:"rds,omitempty"`

	// +optional
	KMS *KMSSpec `json:"kms,omitempty"`

	// +optional
	Alarms *AlarmsSpec `json:"alarms,omitempty"`

	// networkServiceAccountName overrides which ServiceAccount identifies
	// this CR's own pods for network-identity purposes (currently: which
	// pods get the dedicated security group letting them reach an RDS
	// instance this CR consumes). Defaults to serviceAccountName if unset
	// - the common case, since a CR's pods usually only ever have the one
	// ServiceAccount. Only needed when a CR's pod topology genuinely
	// diverges (e.g. only one component of a larger app needs database
	// access, not every pod under the CR's main ServiceAccount).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	NetworkServiceAccountName string `json:"networkServiceAccountName,omitempty"`
}

// ManagedResourceState reflects the ownership-ledger trust window for a
// single managed resource.
// +kubebuilder:validation:Enum=Creating;TagPending;Verified;NeedsVerification;Relinquished
type ManagedResourceState string

const (
	ManagedResourceStateCreating          ManagedResourceState = "Creating"
	ManagedResourceStateTagPending        ManagedResourceState = "TagPending"
	ManagedResourceStateVerified          ManagedResourceState = "Verified"
	ManagedResourceStateNeedsVerification ManagedResourceState = "NeedsVerification"
	// ManagedResourceStateRelinquished marks a retained resource whose
	// ownership tags were removed. The entry stays to keep its KMS key.
	ManagedResourceStateRelinquished ManagedResourceState = "Relinquished"
)

// ManagedResource is one entry in the ownership ledger — every AWS resource
// this CR has ever created. Used to detect orphans when a spec entry is
// removed (spec alone can't represent "used to exist, now gone"), and gated
// behind a trust window before being trusted for any mutating action.
type ManagedResource struct {
	// type of resource, e.g. "sqs", "s3", "sns", "dynamodb", "kms".
	// +kubebuilder:validation:Required
	Type string `json:"type"`

	// name is the resource-key from spec (e.g. the queue's `name`).
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// arn of the underlying AWS resource.
	// +kubebuilder:validation:Required
	ARN string `json:"arn"`

	// deletionPolicy captured from the spec entry at the time this resource
	// was created/last reconciled, so cleanup still knows what policy
	// applies even after the spec entry is removed — spec alone can't
	// represent "used to exist, now gone," which is this ledger's whole
	// reason for existing.
	// +kubebuilder:validation:Required
	DeletionPolicy DeletionPolicy `json:"deletionPolicy"`

	// force mirrors the spec entry's force flag at the same point.
	// +optional
	Force bool `json:"force,omitempty"`

	// state of the ownership ledger entry's trust window.
	// +kubebuilder:validation:Required
	State ManagedResourceState `json:"state"`

	// createdAt is when this controller created the resource.
	// +kubebuilder:validation:Required
	CreatedAt metav1.Time `json:"createdAt"`

	// lastVerifiedAt is the last time the ownership tag was confirmed to
	// still match this CR. Unset if never verified since creation.
	// +optional
	LastVerifiedAt *metav1.Time `json:"lastVerifiedAt,omitempty"`

	// pendingDeletionSince is set the first time this resource was found
	// non-empty while its deletionPolicy was Delete, so cleanup can tell
	// how long it's been stuck rather than retrying forever silently.
	// Cleared if the resource is re-added to spec.
	// +optional
	PendingDeletionSince *metav1.Time `json:"pendingDeletionSince,omitempty"`

	// lastEmptyCheckAt is the last time a real AWS "is it empty yet" call
	// was made while this resource sat pending deletion. Cleared alongside
	// pendingDeletionSince.
	// +optional
	LastEmptyCheckAt *metav1.Time `json:"lastEmptyCheckAt,omitempty"`

	// observedStatus is the provider-reported lifecycle status last seen for
	// this resource (RDS DBInstanceStatus, e.g. "creating", "modifying",
	// "available"). Only set for resource types with a long-running
	// lifecycle; informational, never used to gate any action.
	// +optional
	ObservedStatus string `json:"observedStatus,omitempty"`

	// observedStatusSince is when observedStatus last changed value, not
	// when it was last polled.
	// +optional
	ObservedStatusSince *metav1.Time `json:"observedStatusSince,omitempty"`

	// kmsKeyARN is the ARN of the KMS key this resource's data is encrypted
	// with, if any. Recorded so the key is kept for as long as the resource
	// is in the ledger, including after it leaves spec (pending deletion or
	// retained), when spec alone no longer says which key it used.
	// +optional
	KMSKeyARN string `json:"kmsKeyARN,omitempty"`

	// previousKMSKeyARNs are the keys this resource was encrypted with before
	// its encryption block named another one. Changing the key doesn't
	// re-encrypt data already stored, so these are kept, and the role can
	// still decrypt with them, for as long as the resource is in the ledger.
	// +optional
	PreviousKMSKeyARNs []string `json:"previousKMSKeyARNs,omitempty"`

	// appliedDigest is a digest of the policy document last confirmed on this
	// resource, so it isn't read back before the trust window expires.
	// +optional
	AppliedDigest string `json:"appliedDigest,omitempty"`

	// lifecycleRuleIDs are the lifecycle rules applied to this bucket from
	// overrides.lifecycleRules, so that unsetting it removes them and no
	// others. Set by the operator on S3 entries only.
	// +optional
	// +kubebuilder:validation:MaxItems=10
	LifecycleRuleIDs []string `json:"lifecycleRuleIDs,omitempty"`

	// onDelete is what the operator will do with this resource if the CR is
	// deleted or the entry leaves spec. Set by the operator on every pass.
	// +optional
	OnDelete OnDeleteOutcome `json:"onDelete,omitempty"`

	// heldBy lists the entries (type/name) that still need this KMS key, up to
	// 20, then "and N more". Set by the operator on key entries only.
	// +optional
	// +kubebuilder:validation:MaxItems=21
	HeldBy []string `json:"heldBy,omitempty"`
}

// OnDeleteOutcome says what happens to a resource when its CR is deleted or
// its entry leaves spec.
// +kubebuilder:validation:Enum=Retain;Delete;DeleteEvenIfNotEmpty;ManualDeletion
type OnDeleteOutcome string

const (
	// OnDeleteRetain leaves the resource in AWS and removes the ownership tags.
	OnDeleteRetain OnDeleteOutcome = "Retain"
	// OnDeleteDelete deletes it after the quiet window, once it is empty.
	OnDeleteDelete OnDeleteOutcome = "Delete"
	// OnDeleteEvenIfNotEmpty deletes it without the emptiness check (force).
	OnDeleteEvenIfNotEmpty OnDeleteOutcome = "DeleteEvenIfNotEmpty"
	// OnDeleteManual is an RDS instance: never deleted by the operator.
	OnDeleteManual OnDeleteOutcome = "ManualDeletion"
)

// AppDependenciesStatus defines the observed state of AppDependencies.
type AppDependenciesStatus struct {
	// conditions reflect per-section readiness (e.g. "SQSReady", "S3Ready",
	// "IAMReady") plus an aggregate "Ready".
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// managedResources is the ownership ledger described above.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +listMapKey=name
	ManagedResources []ManagedResource `json:"managedResources,omitempty"`

	// iamRoleARN is the ARN of the IAM role this operator derived and
	// manages for this CR's workload. Also present as a "iam"/"role" entry
	// in managedResources (reusing the same ownership/trust-window
	// machinery every other resource type uses) — this field exists for
	// direct visibility without having to filter that list.
	// +optional
	IAMRoleARN string `json:"iamRoleARN,omitempty"`

	// serviceAccountName is the ServiceAccount currently annotated with
	// iamRoleARN — either spec.serviceAccountName, or, when that's unset,
	// the operator-owned ServiceAccount named after this CR. Tracked here
	// (rather than re-derived from spec each reconcile) so that if
	// spec.serviceAccountName changes, the operator can find and clean up
	// the annotation it left on the *previous* target.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// Deployment is the operator deployment name (--cluster-name) this CR's
	// AWS resources are named with. An operator with another name stops
	// instead of naming new resources and losing track of these.
	// +optional
	Deployment string `json:"deployment,omitempty"`

	// Cluster is the cluster whose operator built this CR's resources: its
	// --eks-cluster-name, or its kube-system namespace UID. An operator in
	// another cluster, such as one restored from this cluster's etcd backup,
	// stops unless the CR is handed over to it.
	// +optional
	Cluster string `json:"cluster,omitempty"`

	// alarmsMayExist is false once a pass found no alarms owned by this CR,
	// so they aren't listed every pass. Unset means unknown.
	// +optional
	AlarmsMayExist *bool `json:"alarmsMayExist,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=appdeps
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 237",message="metadata.name is limited to 237 characters, so that the names generated from it, such as <name>-rds-credentials, fit in 253"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Message",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=="Ready")].message`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// AppDependencies is the Schema for the appdependencies API
type AppDependencies struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of AppDependencies
	// +required
	Spec AppDependenciesSpec `json:"spec"`

	// status defines the observed state of AppDependencies
	// +optional
	Status AppDependenciesStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AppDependenciesList contains a list of AppDependencies
type AppDependenciesList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AppDependencies `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &AppDependencies{}, &AppDependenciesList{})
		return nil
	})
}
