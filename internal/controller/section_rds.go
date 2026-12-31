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

package controller

import (
	"context"
	"fmt"
	"strings"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
	cloudctlaws "github.com/Ningendo7/cloudctl-operator/internal/aws"
	"github.com/Ningendo7/cloudctl-operator/internal/reasons"
	"github.com/Ningendo7/cloudctl-operator/internal/resources/rds"
)

// rdsSection adapts the rds package's Ensure/EnsurePodNetworkIdentity/
// Cleanup to the orchestrator's uniform section shape. Takes the whole
// reconciler, like dynamodbSection, for the same reason: encryption's
// kmsKeyRef resolution and the subnet-group-grant/sharedWith checks all
// need r.Client for cross-CR lookups.
func rdsSection(r *AppDependenciesReconciler, original *depsv1alpha1.AppDependencies) section {
	return section{
		name: conditionTypeRDSReady,
		reconcile: func(ctx context.Context, cr *depsv1alpha1.AppDependencies) error {
			declared := 0
			if cr.Spec.RDS != nil {
				declared = len(cr.Spec.RDS.Resources)
			}
			ctx, cancel := sectionContext(ctx, cr.Status.ManagedResources, resourceTypeRDS, declared)
			defer cancel()

			ledger, ensureErr := rds.Ensure(
				ctx, r.AWSClients.RDS, r.AWSClients.KMS, r.AWSClients.EC2, r.Client,
				cr.Namespace, cr.Name, string(cr.UID), r.AWSClients.Region, r.AWSClients.AccountID,
				cr.Spec.RDS, cr.Status.ManagedResources, checkpointFor(r, cr, original), eventRecorderFor(r, cr),
			)
			cr.Status.ManagedResources = ledger

			// Only ever relevant for a CR that consumes an RDS instance -
			// one that only owns instances of its own has no pods needing
			// network identity for this purpose. Once consumes becomes
			// empty, any previously-set-up identity is torn down instead
			// of left dangling.
			var networkErr error
			if cr.Spec.RDS != nil && len(cr.Spec.RDS.Consumes) > 0 {
				ledger, networkErr = rds.EnsurePodNetworkIdentity(
					ctx, r.AWSClients.RDS, r.AWSClients.EC2, r.Client,
					cr.Namespace, cr.Name, string(cr.UID), rdsNetworkServiceAccountName(cr),
					r.AWSClients.Region, r.AWSClients.AccountID, cr.Spec.RDS.Consumes, cr.Status.ManagedResources,
					rds.WithBaseSecurityGroups(r.PodBaseSecurityGroupIDs), rds.WithEventRecorder(eventRecorderFor(r, cr)),
				)
				cr.Status.ManagedResources = ledger
			} else {
				ledger, networkErr = rds.CleanupPodNetworkIdentity(
					ctx, r.AWSClients.EC2, r.Client,
					cr.Namespace, cr.Name, string(cr.UID), rdsNetworkServiceAccountName(cr), cr.Status.ManagedResources,
				)
				cr.Status.ManagedResources = ledger
			}

			ledger, results, cleanupErr := rds.Cleanup(
				ctx, r.AWSClients.RDS, r.AWSClients.EC2, cr.Namespace, cr.Name, string(cr.UID),
				cr.Spec.RDS, cr.Status.ManagedResources, false, eventRecorderFor(r, cr),
			)
			cr.Status.ManagedResources = ledger

			ledger, groupErr := rds.CleanupInstanceSecurityGroups(
				ctx, r.AWSClients.EC2, cr.Namespace, cr.Name, string(cr.UID), cr.Spec.RDS, cr.Status.ManagedResources, false,
			)
			cr.Status.ManagedResources = ledger

			err := ensureErr
			if err == nil {
				err = networkErr
			}
			if err == nil {
				err = groupErr
			}
			if err == nil {
				err = cleanupErr
			}
			// Surface a stuck instance as a persistent, alertable condition
			// reason - drives the condition only, not reconcile's return
			// value, same as SetDeletionBlocked during finalize.
			conditionErr := err
			if conditionErr == nil {
				conditionErr = cleanupCondition(results)
			}
			setSectionCondition(ctx, cr, conditionTypeRDSReady, conditionErr, eventRecorderFor(r, cr))
			return err
		},
		finalize: func(ctx context.Context, cr *depsv1alpha1.AppDependencies) (bool, []string, error) {
			declared := 0
			if cr.Spec.RDS != nil {
				declared = len(cr.Spec.RDS.Resources)
			}
			ctx, cancel := sectionDeletionContext(ctx, cr.Status.ManagedResources, resourceTypeRDS, declared)
			defer cancel()

			ledger, networkErr := rds.CleanupPodNetworkIdentity(
				ctx, r.AWSClients.EC2, r.Client,
				cr.Namespace, cr.Name, string(cr.UID), rdsNetworkServiceAccountName(cr), cr.Status.ManagedResources,
			)
			cr.Status.ManagedResources = ledger
			if networkErr != nil {
				return false, nil, networkErr
			}

			ledger, results, err := rds.Cleanup(
				ctx, r.AWSClients.RDS, r.AWSClients.EC2, cr.Namespace, cr.Name, string(cr.UID),
				cr.Spec.RDS, cr.Status.ManagedResources, true, eventRecorderFor(r, cr),
			)
			cr.Status.ManagedResources = ledger
			if err != nil {
				return false, nil, err
			}
			ledger, err = rds.CleanupInstanceSecurityGroups(
				ctx, r.AWSClients.EC2, cr.Namespace, cr.Name, string(cr.UID), cr.Spec.RDS, cr.Status.ManagedResources, true,
			)
			cr.Status.ManagedResources = ledger
			if err != nil {
				return false, nil, err
			}
			var blocked []string
			for _, res := range results {
				if res.Reason == rds.CleanupReasonPendingDeletion || res.Reason == rds.CleanupReasonStuckPendingDeletion {
					blocked = append(blocked, fmt.Sprintf("rds %q: %s", res.Name, res.Reason))
				}
			}
			if len(blocked) > 0 {
				return false, blocked, nil
			}
			return true, nil, nil
		},
	}
}

// cleanupCondition is what the condition reports of a pass that otherwise
// succeeded. A failed final snapshot comes first: deleted by hand, its
// instance would leave no restore point.
func cleanupCondition(results []rds.CleanupResult) error {
	var failed []string
	for _, res := range results {
		if res.SnapshotFailed {
			failed = append(failed, res.Name)
		}
	}
	if len(failed) > 0 {
		return &cloudctlaws.ReconcileError{
			Err:    fmt.Errorf("the final snapshot of instance(s) %s failed - do not delete them until one is available", strings.Join(failed, ", ")),
			Reason: reasons.FinalSnapshotFailed,
		}
	}
	if names := stuckInstanceNames(results); len(names) > 0 {
		return &cloudctlaws.ReconcileError{
			Err:    fmt.Errorf("instance(s) %s removed from spec and stuck pending manual deletion - billing continues, this operator will never delete them automatically", strings.Join(names, ", ")),
			Reason: reasons.InstanceStuckPendingDeletion,
		}
	}
	return nil
}

// stuckInstanceNames returns the names of every rds result reported
// StuckPendingDeletion, in order - never PendingDeletion, which is still
// within the grace period and might yet resolve on its own.
func stuckInstanceNames(results []rds.CleanupResult) []string {
	var names []string
	for _, res := range results {
		if res.Reason == rds.CleanupReasonStuckPendingDeletion {
			names = append(names, res.Name)
		}
	}
	return names
}

// rdsNetworkServiceAccountName resolves which ServiceAccount identifies
// this CR's own pods for RDS network-identity purposes: an explicit
// networkServiceAccountName override, falling back to the same
// serviceAccountName (and its own cr.Name default) IRSA already uses -
// see NetworkServiceAccountName's own field comment for why these two
// concerns default to the same ServiceAccount but can diverge.
func rdsNetworkServiceAccountName(cr *depsv1alpha1.AppDependencies) string {
	if cr.Spec.NetworkServiceAccountName != "" {
		return cr.Spec.NetworkServiceAccountName
	}
	if cr.Spec.ServiceAccountName != "" {
		return cr.Spec.ServiceAccountName
	}
	return cr.Name
}
