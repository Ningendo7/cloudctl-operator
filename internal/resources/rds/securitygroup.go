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

package rds

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/smithy-go"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// podNetworkIdentityResourceType and podNetworkIdentityLedgerName are the
// ledger key a consuming CR's own dedicated pod security group is
// published under - read here (on the producer side) to build this
// instance's ingress rule, written by the consumer-side logic that
// creates it (a separate, later piece). A forward reference that hasn't
// resolved yet (the consumer hasn't reconciled its own pod identity) is
// tolerated the same way every other cross-CR reference in this project
// is: skipped silently, picked up on a later pass once it exists.
const podNetworkIdentityResourceType = SecurityGroupResourceType

// SecurityGroupResourceType is the ledger type of every security group the
// operator creates: an instance's, and a consumer's pod group.
const SecurityGroupResourceType = "ec2-securitygroup"
const podNetworkIdentityLedgerName = "pod-network-identity"

// enginePort is the engine's default port, the one CreateDBInstance gives an
// instance when none is named.
func enginePort(engine string) int32 {
	if engine == enginePostgres {
		return 5432
	}
	return 3306 // mysql, mariadb
}

// portUnknown is the port of an instance that couldn't be read, and is only
// revoked with: a failed read must not keep a consumer in.
const portUnknown int32 = 0

// narrowInstanceIngress removes the rules of consumers that are no longer
// shared with, and adds nothing, so it can only ever reduce access. It does
// nothing when the recorded group is missing: there is no rule to remove, and
// creating a group is not narrowing.
func narrowInstanceIngress(
	ctx context.Context,
	ec2Client cloudctlaws.EC2Client,
	k8sClient client.Client,
	namespace, crName, crUID, resourceName string,
	sharedWith []depsv1alpha1.SharedWithEntry,
	recordedARN string,
) error {
	known, ok := describeOwnedGroup(ctx, ec2Client, recordedARN, namespace, crName, crUID)
	if !ok {
		return nil
	}
	return reconcileIngress(ctx, ec2Client, k8sClient, aws.ToString(known.GroupId), known.IpPermissions, portUnknown, namespace, crName, resourceName, sharedWith, true)
}

// revokeAllIngress removes every consumer rule from the group, when it is
// still this CR's. A group that is gone has none left.
func revokeAllIngress(ctx context.Context, ec2Client cloudctlaws.EC2Client, namespace, crName, crUID, groupARN string) error {
	groupID := SecurityGroupIDFromARN(groupARN)
	out, err := ec2Client.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{GroupIds: []string{groupID}})
	if isGroupNotFound(err) {
		return nil
	}
	if err != nil {
		return wrapEC2Error(err, fmt.Sprintf("reading security group %q", groupID))
	}
	if len(out.SecurityGroups) == 0 || !cloudctlaws.IsOwnedBy(ec2TagsToMap(out.SecurityGroups[0].Tags), namespace, crName, crUID) {
		return nil
	}
	plan := ingressPlan{groupID: groupID, have: ingressRules(out.SecurityGroups[0].IpPermissions)}
	return plan.revoke(ctx, ec2Client, nil)
}

// securityGroupName is ResourceName for an EC2 security group, which may not
// be named in the format sg-*, as a namespace called sg-team would make it.
func securityGroupName(namespace, crName, resourceType, key string) string {
	const maxLen = 255
	name := cloudctlaws.ResourceName(namespace, crName, resourceType, key, maxLen)
	if !strings.HasPrefix(name, "sg-") {
		return name
	}
	return "g-" + cloudctlaws.ResourceName(namespace, crName, resourceType, key, maxLen-len("g-"))
}

// instanceGroup is an instance's security group as one lookup found it.
type instanceGroup struct {
	arn, id string
	ingress []types.IpPermission
}

// instanceSecurityGroup finds or creates the one security group dedicated to
// this RDS instance, never a shared one, so its ingress rules can be
// corrected without overriding someone else's decision. recordedARN is the
// group the ledger already records, if any: a recorded group that still
// exists and is tagged as ours is used as it is, since the instance's subnet
// group can't change and a subnet group's VPC is immutable.
func instanceSecurityGroup(
	ctx context.Context,
	rdsClient rdsAPI,
	ec2Client cloudctlaws.EC2Client,
	namespace, crName, crUID, resourceName, dbSubnetGroupName, region, accountID string,
	adopt bool,
	recordedARN string,
) (instanceGroup, error) {
	var group instanceGroup
	if known, ok := describeOwnedGroup(ctx, ec2Client, recordedARN, namespace, crName, crUID); ok {
		group.id, group.ingress = aws.ToString(known.GroupId), known.IpPermissions
	} else {
		vpcID, err := resolveVPCID(ctx, rdsClient, dbSubnetGroupName)
		if err != nil {
			return instanceGroup{}, err
		}
		groupName := securityGroupName(namespace, crName, "rds-sg", resourceName)
		group.id, group.ingress, err = findOrCreateSecurityGroup(ctx, ec2Client, namespace, crName, crUID, groupName, vpcID, adopt)
		if err != nil {
			return instanceGroup{}, err
		}
	}
	group.arn = cloudctlaws.ARN("ec2", region, accountID, "security-group/"+group.id)
	return group, nil
}

// instanceSecurityGroupSuffix keeps an instance's security group apart from
// the pod identity entry in the ledger, whatever the instance is called.
const instanceSecurityGroupSuffix = "#securitygroup"

func instanceSecurityGroupLedgerName(instance string) string {
	return instance + instanceSecurityGroupSuffix
}

// recordInstanceSecurityGroup remembers an instance's security group in the
// ledger, so it can still be found and deleted after the instance is gone.
func recordInstanceSecurityGroup(ledger []depsv1alpha1.ManagedResource, instance, arn string) []depsv1alpha1.ManagedResource {
	now := metav1.Now()
	createdAt := now
	name := instanceSecurityGroupLedgerName(instance)
	if existing, found := status.FindManagedResource(ledger, podNetworkIdentityResourceType, name); found {
		createdAt = existing.CreatedAt
	}
	status.UpsertManagedResource(&ledger, depsv1alpha1.ManagedResource{
		Type:           podNetworkIdentityResourceType,
		Name:           name,
		ARN:            arn,
		DeletionPolicy: depsv1alpha1.DeletionPolicyDelete,
		State:          depsv1alpha1.ManagedResourceStateVerified,
		CreatedAt:      createdAt,
		LastVerifiedAt: &now,
	})
	return ledger
}

// CleanupInstanceSecurityGroups deletes the security group of every instance
// that is no longer declared and no longer tracked, which means it is gone
// from AWS: an instance is never deleted by the operator, only by hand. The
// group would otherwise count against the VPC quota forever, and its ingress
// rules, which name the consumers' groups, would keep those from being
// deleted. A group of an instance that still exists, or is still declared,
// is left alone.
func CleanupInstanceSecurityGroups(
	ctx context.Context,
	ec2Client cloudctlaws.EC2Client,
	namespace, crName, crUID string,
	spec *depsv1alpha1.RDSSpec,
	ledger []depsv1alpha1.ManagedResource,
	deleting bool,
) ([]depsv1alpha1.ManagedResource, error) {
	declared := map[string]bool{}
	if spec != nil && !deleting {
		for _, r := range spec.Resources {
			declared[r.Name] = true
		}
	}

	updated := ledger
	var firstErr error
	for _, entry := range ledger {
		instance, isInstanceGroup := strings.CutSuffix(entry.Name, instanceSecurityGroupSuffix)
		if entry.Type != podNetworkIdentityResourceType || !isInstanceGroup {
			continue
		}
		if declared[instance] || status.HasManagedResource(ledger, resourceType, instance) {
			continue
		}

		groupID := SecurityGroupIDFromARN(entry.ARN)
		owned, err := securityGroupOwnedBy(ctx, ec2Client, groupID, namespace, crName, crUID)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if owned {
			if _, err := ec2Client.DeleteSecurityGroup(ctx, &ec2.DeleteSecurityGroupInput{GroupId: &groupID}); err != nil && !isGroupNotFound(err) {
				if firstErr == nil {
					firstErr = deleteGroupError(err, fmt.Sprintf("deleting the security group of removed instance %q", instance))
				}
				continue
			}
		}
		status.RemoveManagedResource(&updated, podNetworkIdentityResourceType, entry.Name)
	}
	return updated, firstErr
}

// deleteGroupError classifies a failed DeleteSecurityGroup: a group another
// group's rule or a network interface still uses is waited out, not failed.
func deleteGroupError(err error, errContext string) error {
	if isDependencyViolation(err) {
		return &cloudctlaws.ReconcileError{
			Err:       fmt.Errorf("%s: still in use by another group's rule or a network interface; retrying: %w", errContext, err),
			Retryable: true,
			Reason:    reasons.WaitingForRuleRelease,
		}
	}
	return wrapEC2Error(err, errContext)
}

// SecurityGroupIDFromARN extracts the bare group ID EC2 calls like
// AuthorizeSecurityGroupIngress and CreateDBInstance's
// VpcSecurityGroupIds need, from the deterministically-constructed ARN
// this package stores in the ledger (EC2 never hands one back directly,
// unlike every other service this operator calls).
func SecurityGroupIDFromARN(arn string) string {
	_, after, ok := strings.CutLast(arn, "/")
	if !ok {
		return arn
	}
	return after
}

func resolveVPCID(ctx context.Context, rdsClient rdsAPI, dbSubnetGroupName string) (string, error) {
	out, err := rdsClient.DescribeDBSubnetGroups(ctx, &rds.DescribeDBSubnetGroupsInput{
		DBSubnetGroupName: &dbSubnetGroupName,
	})
	if err != nil {
		return "", wrapAWSError(err, "resolving VPC for DB subnet group")
	}
	if len(out.DBSubnetGroups) == 0 || out.DBSubnetGroups[0].VpcId == nil {
		return "", fmt.Errorf("DB subnet group %q did not report a VPC ID", dbSubnetGroupName)
	}
	return *out.DBSubnetGroups[0].VpcId, nil
}

// describeOwnedGroup returns the group arn names if it still exists and is
// tagged as this CR's. Anything else, an error included, is false, and the
// caller does the full lookup, which reports it properly.
func describeOwnedGroup(ctx context.Context, ec2Client cloudctlaws.EC2Client, arn, namespace, crName, crUID string) (types.SecurityGroup, bool) {
	group, found, err := describeRecordedGroup(ctx, ec2Client, arn, namespace, crName, crUID)
	return group, found && err == nil
}

// describeRecordedGroup is describeOwnedGroup for a caller with no lookup to
// fall back on: found is false only for a group that is gone or not this
// CR's, and a failed read is an error.
func describeRecordedGroup(ctx context.Context, ec2Client cloudctlaws.EC2Client, arn, namespace, crName, crUID string) (types.SecurityGroup, bool, error) {
	if arn == "" {
		return types.SecurityGroup{}, false, nil
	}
	groupID := SecurityGroupIDFromARN(arn)
	out, err := ec2Client.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{GroupIds: []string{groupID}})
	if isGroupNotFound(err) {
		return types.SecurityGroup{}, false, nil
	}
	if err != nil {
		return types.SecurityGroup{}, false, wrapEC2Error(err, fmt.Sprintf("reading security group %q", groupID))
	}
	if len(out.SecurityGroups) == 0 {
		return types.SecurityGroup{}, false, nil
	}
	group := out.SecurityGroups[0]
	tags := ec2TagsToMap(group.Tags)
	if !cloudctlaws.IsOwnedBy(tags, namespace, crName, crUID) {
		return types.SecurityGroup{}, false, nil
	}
	// A recorded group never reaches findOrCreateSecurityGroup, so it is
	// claimed for this cluster here.
	if cloudctlaws.NeedsClaim(tags) {
		if _, err := ec2Client.CreateTags(ctx, &ec2.CreateTagsInput{
			Resources: []string{aws.ToString(group.GroupId)},
			Tags:      mapToEC2Tags(cloudctlaws.ClaimTags(tags, namespace, crName, crUID)),
		}); err != nil {
			return types.SecurityGroup{}, false, wrapEC2Error(err, fmt.Sprintf("claiming security group %q", groupID))
		}
	}
	return group, true, nil
}

// mayTakeGroup refuses an existing group findOrCreateSecurityGroup may not
// take over.
func mayTakeGroup(ctx context.Context, tags map[string]string, namespace, crName, crUID, groupID string, adopt bool) error {
	if owner, ok := tags[cloudctlaws.OwnerTagKey]; ok && owner != cloudctlaws.OwnerTagValue(namespace, crName) {
		return cloudctlaws.OwnedByAnotherCRError("security group", groupID, owner)
	}
	from, stale := cloudctlaws.PreviousOwner(tags, namespace, crName, crUID)
	if stale && cloudctlaws.MayTransferFrom(ctx, from) {
		return nil
	}
	if _, otherCluster := cloudctlaws.HandedOver(tags, namespace, crName); adopt && !otherCluster {
		return nil
	}
	if stale {
		return cloudctlaws.PreviousIncarnationError("security group", groupID, from)
	}
	return cloudctlaws.AdoptRequiredError("security group", groupID)
}

// findOrCreateSecurityGroup returns the group named groupName in vpcID,
// creating it if absent. An existing group is only reused if it carries
// this CR's ownership tags: a name match alone is not ownership, and the
// operator goes on to rewrite this group's ingress rules. adopt takes over
// an untagged group, or one left by an earlier incarnation of this same CR
// (a retained instance outlives its CR); another CR's group is never taken,
// and another cluster's only with the handover annotation.
func findOrCreateSecurityGroup(ctx context.Context, ec2Client cloudctlaws.EC2Client, namespace, crName, crUID, groupName, vpcID string, adopt bool) (groupID string, ingress []types.IpPermission, err error) {
	describeOut, err := ec2Client.DescribeSecurityGroups(ctx, &ec2.DescribeSecurityGroupsInput{
		Filters: []types.Filter{
			{Name: aws.String("group-name"), Values: []string{groupName}},
			{Name: aws.String("vpc-id"), Values: []string{vpcID}},
		},
	})
	if err != nil {
		return "", nil, wrapEC2Error(err, "looking up security group")
	}
	if len(describeOut.SecurityGroups) > 0 {
		existing := describeOut.SecurityGroups[0]
		groupID = aws.ToString(existing.GroupId)
		tags := ec2TagsToMap(existing.Tags)
		owned := cloudctlaws.IsOwnedBy(tags, namespace, crName, crUID)
		if owned && !cloudctlaws.NeedsClaim(tags) {
			return groupID, existing.IpPermissions, nil
		}
		if !owned {
			if err := mayTakeGroup(ctx, tags, namespace, crName, crUID, groupID, adopt); err != nil {
				return "", nil, err
			}
		}
		if _, err := ec2Client.CreateTags(ctx, &ec2.CreateTagsInput{
			Resources: []string{groupID},
			Tags:      mapToEC2Tags(cloudctlaws.ClaimTags(tags, namespace, crName, crUID)),
		}); err != nil {
			return "", nil, wrapEC2Error(err, "adopting security group (tagging)")
		}
		return groupID, existing.IpPermissions, nil
	}

	createOut, err := ec2Client.CreateSecurityGroup(ctx, &ec2.CreateSecurityGroupInput{
		GroupName:   &groupName,
		Description: aws.String("cloudctl-operator: dedicated security group for one RDS instance"),
		VpcId:       &vpcID,
		TagSpecifications: []types.TagSpecification{{
			ResourceType: types.ResourceTypeSecurityGroup,
			Tags:         mapToEC2Tags(cloudctlaws.CreationTags(namespace, crName, crUID)),
		}},
	})
	if err != nil {
		if isDuplicateGroup(err) {
			// The lookup above missed a group an earlier pass created: EC2
			// reads lag its writes. The next pass finds it.
			return "", nil, &cloudctlaws.ReconcileError{
				Err:       fmt.Errorf("security group %q was created moments ago and is not visible yet: %w", groupName, err),
				Retryable: true,
			}
		}
		return "", nil, wrapEC2Error(err, "creating security group")
	}
	return *createOut.GroupId, nil, nil
}

// reconcileIngress grants the consumers missing from current, the rules the
// group lookup already returned, and revokes the ones no longer authorized.
// A grant that already exists would fail on every pass.
func reconcileIngress(
	ctx context.Context,
	ec2Client cloudctlaws.EC2Client,
	k8sClient client.Client,
	groupID string,
	current []types.IpPermission,
	port int32,
	ownerNamespace, ownerName, resourceName string,
	sharedWith []depsv1alpha1.SharedWithEntry,
	revokeOnly bool,
) error {
	plan, err := planIngress(ctx, k8sClient, groupID, current, port, ownerNamespace, ownerName, resourceName, sharedWith)
	if err != nil {
		return err
	}
	var firstErr error
	if !revokeOnly {
		firstErr = plan.grant(ctx, ec2Client)
	}
	if err := plan.revoke(ctx, ec2Client, nil); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// ingressPlan is who a group should let in on port, against who it lets in on
// each port now.
type ingressPlan struct {
	groupID string
	port    int32
	have    map[int32]map[string]bool
	desired map[string]bool
	missing []types.UserIdGroupPair
}

// planIngress resolves the consumers in sharedWith to their pod groups. A
// failed read is an error, never a revocation.
func planIngress(
	ctx context.Context,
	k8sClient client.Client,
	groupID string,
	current []types.IpPermission,
	port int32,
	ownerNamespace, ownerName, resourceName string,
	sharedWith []depsv1alpha1.SharedWithEntry,
) (ingressPlan, error) {
	plan := ingressPlan{groupID: groupID, port: port, have: ingressRules(current), desired: map[string]bool{}}
	for _, consumer := range sharedWith {
		consumerGroupARN, ok, err := consumerPodSecurityGroupARN(ctx, k8sClient, consumer.Namespace, consumer.Name,
			depsv1alpha1.ConsumeRef{Namespace: ownerNamespace, Name: ownerName, ResourceName: resourceName})
		if err != nil {
			return ingressPlan{}, err
		}
		if !ok {
			// Forward reference not resolved yet - self-resolves on a
			// later pass, same tolerance as every other cross-CR
			// reference in this project.
			continue
		}
		consumerGroupID := SecurityGroupIDFromARN(consumerGroupARN)
		if !plan.desired[consumerGroupID] && !plan.have[port][consumerGroupID] {
			plan.missing = append(plan.missing, types.UserIdGroupPair{GroupId: aws.String(consumerGroupID)})
		}
		plan.desired[consumerGroupID] = true
	}
	return plan, nil
}

// grant adds the rules of the consumers the group doesn't let in yet.
func (p ingressPlan) grant(ctx context.Context, ec2Client cloudctlaws.EC2Client) error {
	if len(p.missing) == 0 {
		return nil
	}
	_, err := ec2Client.AuthorizeSecurityGroupIngress(ctx, &ec2.AuthorizeSecurityGroupIngressInput{
		GroupId: &p.groupID,
		IpPermissions: []types.IpPermission{{
			IpProtocol:       aws.String("tcp"),
			FromPort:         aws.Int32(p.port),
			ToPort:           aws.Int32(p.port),
			UserIdGroupPairs: p.missing,
		}},
	})
	if err != nil && !isDuplicatePermission(err) {
		return wrapEC2Error(err, fmt.Sprintf("granting ingress to %d consumer group(s)", len(p.missing)))
	}
	return nil
}

// revoke removes the rules of the consumers no longer shared with, and every
// rule on a port the instance doesn't listen on: it reaches nothing, and it
// keeps the consumer's group from being deleted. Such a rule may be someone
// else's, so its removal is reported.
func (p ingressPlan) revoke(ctx context.Context, ec2Client cloudctlaws.EC2Client, recordEvent status.EventRecorder) error {
	var firstErr error
	for _, port := range slices.Sorted(maps.Keys(p.have)) {
		otherPort := p.port != portUnknown && port != p.port
		keep := p.desired
		if otherPort {
			keep = nil
		}
		revoked, err := revokeStaleIngress(ctx, ec2Client, p.groupID, port, p.have[port], keep)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if otherPort && len(revoked) > 0 && recordEvent != nil {
			recordEvent("Warning", "IngressOnOtherPortRemoved", fmt.Sprintf(
				"Removed ingress on port %d from %s in security group %s: the RDS instance listens on port %d, and the group is dedicated to it",
				port, strings.Join(revoked, ", "), p.groupID, p.port))
		}
	}
	return firstErr
}

// ingressRules returns, per port, the groups let in by rules shaped like the
// ones this package writes: tcp on one port, naming a group. Anything else,
// such as a CIDR or a port range, is left alone.
func ingressRules(current []types.IpPermission) map[int32]map[string]bool {
	have := map[int32]map[string]bool{}
	for _, perm := range current {
		if aws.ToString(perm.IpProtocol) != "tcp" || perm.FromPort == nil || aws.ToInt32(perm.ToPort) != *perm.FromPort {
			continue
		}
		for _, pair := range perm.UserIdGroupPairs {
			if pair.GroupId == nil {
				continue
			}
			if have[*perm.FromPort] == nil {
				have[*perm.FromPort] = map[string]bool{}
			}
			have[*perm.FromPort][*pair.GroupId] = true
		}
	}
	return have
}

// revokeStaleIngress removes the rules on port for any consumer group in
// have but not in desired, and returns the groups whose rule is gone.
func revokeStaleIngress(ctx context.Context, ec2Client cloudctlaws.EC2Client, groupID string, port int32, have, desired map[string]bool) (revoked []string, err error) {
	var firstErr error
	for _, staleGroupID := range slices.Sorted(maps.Keys(have)) {
		if desired[staleGroupID] {
			continue
		}
		_, err := ec2Client.RevokeSecurityGroupIngress(ctx, &ec2.RevokeSecurityGroupIngressInput{
			GroupId: &groupID,
			IpPermissions: []types.IpPermission{{
				IpProtocol:       aws.String("tcp"),
				FromPort:         aws.Int32(port),
				ToPort:           aws.Int32(port),
				UserIdGroupPairs: []types.UserIdGroupPair{{GroupId: aws.String(staleGroupID)}},
			}},
		})
		if err != nil && !isNotFoundPermission(err) {
			if firstErr == nil {
				firstErr = wrapEC2Error(err, fmt.Sprintf("revoking stale ingress for security group %q", staleGroupID))
			}
			continue
		}
		revoked = append(revoked, staleGroupID)
	}
	return revoked, firstErr
}

// consumerPodSecurityGroupARN reads a consuming CR's own published pod
// security group from its status ledger - the same "only ever read what
// the other side already published, never reach into its resources"
// split IAM policy derivation already uses for reading a producer's ARN,
// just inverted: here this instance (the producer) reads what a consumer
// published about itself. A consumer that is being deleted, or no longer
// lists this instance in rds.consumes, is not asked for access, and its
// group is not granted: it would only hold on to a group the consumer is
// trying to delete, and a CR named in sharedWith that never asked for the
// instance should not reach it.
func consumerPodSecurityGroupARN(ctx context.Context, k8sClient client.Client, namespace, crName string, instance depsv1alpha1.ConsumeRef) (string, bool, error) {
	var consumer depsv1alpha1.AppDependencies
	if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: crName}, &consumer); err != nil {
		if apierrors.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, &cloudctlaws.ReconcileError{Err: fmt.Errorf("reading consumer %s/%s: %w", namespace, crName, err), Retryable: true}
	}
	if consumer.DeletionTimestamp != nil || consumer.Spec.RDS == nil || !slices.Contains(consumer.Spec.RDS.Consumes, instance) {
		return "", false, nil
	}
	arn, ok := PodNetworkIdentityARN(&consumer)
	if !ok {
		return "", false, nil
	}
	// A group the consumer's ledger names but the operator didn't create for
	// it, such as a node group's, is not given access.
	entry, _ := status.FindManagedResource(consumer.Status.ManagedResources, podNetworkIdentityResourceType, podNetworkIdentityLedgerName)
	if err := status.VerifyEntry(ctx, &consumer, entry); err != nil {
		if _, tampered := errors.AsType[*cloudctlaws.LedgerMismatchError](err); tampered {
			return "", false, nil
		}
		return "", false, err
	}
	return arn, true, nil
}

func isDuplicateGroup(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == errCodeInvalidGroupDuplicate
}

func isDuplicatePermission(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == errCodeInvalidPermissionDuplicate
}

// isNotFoundPermission reports a revoke racing against (or retrying
// after) a rule that's already gone - treated as success, the same
// idempotent tolerance isDuplicatePermission gives the add side.
func isNotFoundPermission(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == errCodeInvalidPermissionNotFound
}

func ec2TagsToMap(tags []types.Tag) map[string]string {
	m := make(map[string]string, len(tags))
	for _, t := range tags {
		if t.Key != nil && t.Value != nil {
			m[*t.Key] = *t.Value
		}
	}
	return m
}

func mapToEC2Tags(m map[string]string) []types.Tag {
	tags := make([]types.Tag, 0, len(m))
	for k, v := range m {
		tags = append(tags, types.Tag{Key: aws.String(k), Value: aws.String(v)})
	}
	return tags
}

func wrapEC2Error(err error, errContext string) error {
	if err == nil {
		return nil
	}
	return &cloudctlaws.ReconcileError{
		Err:       fmt.Errorf("%s: %w", errContext, err),
		Retryable: cloudctlaws.IsRetryable(err),
	}
}
