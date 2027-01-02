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
	"errors"
	"fmt"
	"net/url"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/iam/types"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
)

// narrowRolePolicy takes off the role's current policy whatever the grants no
// longer allow, for a pass whose own policy is too big to write: a revoked
// share must not stay granted until the CR is split. It only removes, so what
// it writes is never more than the role already has.
func narrowRolePolicy(
	ctx context.Context, iamClient iamAPI, cr *depsv1alpha1.AppDependencies,
	ledger []depsv1alpha1.ManagedResource, grants []grant,
) ([]depsv1alpha1.ManagedResource, error) {
	entry := slices.IndexFunc(ledger, func(e depsv1alpha1.ManagedResource) bool {
		return e.Type == resourceType && e.Name == roleLedgerName
	})
	if entry < 0 {
		return ledger, nil
	}
	desired, err := buildPolicyDocument(grants)
	if err != nil {
		return ledger, err
	}
	name := roleInUse(cr.Namespace, cr.Name, ledger)
	out, err := iamClient.GetRolePolicy(ctx, &iam.GetRolePolicyInput{RoleName: &name, PolicyName: strPtr(roleInlinePolicyName)})
	if _, gone := errors.AsType[*types.NoSuchEntityException](err); gone {
		return ledger, nil
	}
	if err != nil {
		return ledger, wrapAWSError(err, "reading the role's policy to remove revoked grants")
	}
	narrowed, changed := withoutRevoked(aws.ToString(out.PolicyDocument), desired)
	if !changed {
		return ledger, nil
	}
	if err := verifyRoleOwnership(ctx, iamClient, cr.Namespace, cr.Name, string(cr.UID), name); err != nil {
		if _, gone := errors.AsType[*types.NoSuchEntityException](err); gone {
			return ledger, nil
		}
		return ledger, err
	}
	if narrowed == "" || len(narrowed) > rolePolicySizeLimit {
		_, err = iamClient.DeleteRolePolicy(ctx, &iam.DeleteRolePolicyInput{RoleName: &name, PolicyName: strPtr(roleInlinePolicyName)})
	} else {
		_, err = iamClient.PutRolePolicy(ctx, &iam.PutRolePolicyInput{RoleName: &name, PolicyName: strPtr(roleInlinePolicyName), PolicyDocument: &narrowed})
	}
	if err != nil {
		return ledger, wrapAWSError(err, "removing revoked grants from the role's policy")
	}
	// The digest was of the policy now narrowed: the full one must be
	// written once it fits, even if it is that same policy again.
	ledger[entry].AppliedDigest = ""
	return ledger, nil
}

// withoutRevoked returns the current policy with every resource taken out of
// a statement unless the desired policy allows each of that statement's
// actions on it. Statements that aren't a plain Allow of actions on resources
// are dropped, and a document that can't be read gives "": nothing in it can
// be shown to be still allowed. "" also means nothing is left.
func withoutRevoked(currentEncoded, desired string) (string, bool) {
	current, err := url.QueryUnescape(currentEncoded)
	statements, ok := readStatements(current)
	if err != nil || !ok {
		return "", true
	}
	allowed := allowedActions(desired)
	var kept []policyStatement
	changed := false
	for _, raw := range statements {
		stmt, plain := plainAllow(raw)
		var resources []string
		for _, resource := range stmt.Resource {
			if plain && allowsAll(allowed[resource], stmt.Action) {
				resources = append(resources, resource)
			}
		}
		if len(resources) != len(stmt.Resource) || !plain {
			changed = true
		}
		if len(resources) > 0 {
			stmt.Resource = resources
			kept = append(kept, stmt)
		}
	}
	if !changed {
		return current, false
	}
	if len(kept) == 0 {
		return "", true
	}
	encoded, err := json.Marshal(policyDocument{Version: iamPolicyVersion, Statement: kept})
	if err != nil {
		return "", true
	}
	return string(encoded), true
}

// readStatements reads a policy's statements, a list or a single one.
func readStatements(policy string) ([]map[string]json.RawMessage, bool) {
	var doc struct {
		Statement json.RawMessage `json:"Statement"`
	}
	if json.Unmarshal([]byte(policy), &doc) != nil {
		return nil, false
	}
	var list []map[string]json.RawMessage
	if json.Unmarshal(doc.Statement, &list) == nil {
		return list, true
	}
	var one map[string]json.RawMessage
	if json.Unmarshal(doc.Statement, &one) == nil {
		return []map[string]json.RawMessage{one}, true
	}
	return nil, false
}

// allowedActions maps each resource of a policy this package built to the
// actions it allows on it.
func allowedActions(policy string) map[string]map[string]bool {
	var doc policyDocument
	allowed := map[string]map[string]bool{}
	if json.Unmarshal([]byte(policy), &doc) != nil {
		return allowed
	}
	for _, stmt := range doc.Statement {
		for _, resource := range stmt.Resource {
			if allowed[resource] == nil {
				allowed[resource] = map[string]bool{}
			}
			for _, action := range stmt.Action {
				allowed[resource][action] = true
			}
		}
	}
	return allowed
}

func allowsAll(allowed map[string]bool, actions []string) bool {
	for _, action := range actions {
		if !allowed[action] {
			return false
		}
	}
	return len(actions) > 0
}

// plainAllow reads a statement that only allows actions on resources, the
// kind this package writes. Action and Resource may be a string or a list.
func plainAllow(raw map[string]json.RawMessage) (policyStatement, bool) {
	var stmt policyStatement
	for key, value := range raw {
		var err error
		switch key {
		case "Sid":
			err = json.Unmarshal(value, &stmt.Sid)
		case "Effect":
			err = json.Unmarshal(value, &stmt.Effect)
		case "Action":
			stmt.Action, err = stringOrList(value)
		case "Resource":
			stmt.Resource, err = stringOrList(value)
		default:
			err = fmt.Errorf("unexpected %s", key)
		}
		if err != nil {
			return policyStatement{}, false
		}
	}
	return stmt, stmt.Effect == effectAllow
}

func stringOrList(value json.RawMessage) ([]string, error) {
	var one string
	if json.Unmarshal(value, &one) == nil {
		return []string{one}, nil
	}
	var list []string
	err := json.Unmarshal(value, &list)
	return list, err
}
