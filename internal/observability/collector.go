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
package observability

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	depsv1alpha1 "github.com/Ningendo7/cloudctl-operator/api/v1alpha1"
)

// DefaultPendingDeletionGrace is how long a resource may sit pending
// deletion before it is reported stuck, for resource types that have no
// entry of their own in the grace map given to NewStateCollector.
const DefaultPendingDeletionGrace = 7 * 24 * time.Hour

const (
	rdsType         = "rds"
	scrapeListLimit = 10 * time.Second

	// conditionReady is the aggregate condition; every section's condition
	// is its name followed by it.
	conditionReady = "Ready"
)

// StateCollector reports the operator's view of what it manages, computed
// from the AppDependencies in the manager's cache on every scrape. Nothing
// is stored, so there is no state to keep in sync and a deleted CR's series
// simply stops being emitted.
type StateCollector struct {
	reader client.Reader
	grace  map[string]time.Duration

	managed         *prometheus.Desc
	pendingDeletion *prometheus.Desc
	rdsInstances    *prometheus.Desc
	appReady        *prometheus.Desc
	appSectionReady *prometheus.Desc
	generationLag   *prometheus.Desc
	verifiedAge     *prometheus.Desc

	namespaceResources *prometheus.Desc
	rdsStorage         *prometheus.Desc
	rdsDeclared        *prometheus.Desc
	dynamodbTables     *prometheus.Desc
}

// NewStateCollector builds the collector. graceByType gives, per ledger
// resource type, how long a resource may sit pending deletion before it is
// reported stuck; it comes from the resource packages' own constants, which
// this package cannot import without a cycle.
func NewStateCollector(reader client.Reader, graceByType map[string]time.Duration) *StateCollector {
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(namespace, "", name), help, labels, nil)
	}
	return &StateCollector{
		reader: reader,
		grace:  graceByType,
		managed: desc("managed_resources",
			"Resources the operator manages, by type and ledger state (Creating, TagPending, Verified, NeedsVerification, Relinquished).",
			"type", "state"),
		pendingDeletion: desc("pending_deletion_resources",
			"Resources removed from spec and awaiting deletion, by type; stuck=\"true\" once past that type's grace period.",
			"type", "stuck"),
		rdsInstances: desc("rds_instances",
			"RDS instances by the status AWS last reported for them.",
			"status"),
		appReady: desc("app_ready",
			"1 if the AppDependencies' aggregate Ready condition is True, else 0.",
			"namespace", "name"),
		appSectionReady: desc("app_section_ready",
			"1 if a section's Ready condition is True, else 0, per AppDependencies and section.",
			"namespace", "name", "section"),
		generationLag: desc("app_generation_lag",
			"How many spec generations the aggregate Ready condition is behind the CR; 0 once the operator has caught up with the latest spec.",
			"namespace", "name"),
		verifiedAge: desc("resource_verified_age_seconds",
			"Age in seconds of the oldest ownership re-verification among a type's ledger entries.",
			"type"),
		namespaceResources: desc("namespace_resources",
			"Resources the operator manages, by namespace and type, not counting ones it has let go.",
			"namespace", "type"),
		rdsStorage: desc("rds_declared_storage_gib",
			"Storage declared for RDS instances in GiB, by namespace, instance class and Multi-AZ. Autoscaling can grow an instance past it.",
			"namespace", "instance_class", "multi_az"),
		rdsDeclared: desc("rds_declared_instances",
			"RDS instances declared, by namespace, instance class and Multi-AZ.",
			"namespace", "instance_class", "multi_az"),
		dynamodbTables: desc("dynamodb_declared_tables",
			"DynamoDB tables declared, by namespace and billing mode. A provisioned table the operator creates gets 5 read and 5 write capacity units.",
			"namespace", "billing_mode"),
	}
}

func (c *StateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.managed
	ch <- c.pendingDeletion
	ch <- c.rdsInstances
	ch <- c.appReady
	ch <- c.appSectionReady
	ch <- c.generationLag
	ch <- c.verifiedAge
	ch <- c.namespaceResources
	ch <- c.rdsStorage
	ch <- c.rdsDeclared
	ch <- c.dynamodbTables
}

func (c *StateCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeListLimit)
	defer cancel()

	var list depsv1alpha1.AppDependenciesList
	// Read-only, so the cache needn't copy what it returns.
	if err := c.reader.List(ctx, &list, client.UnsafeDisableDeepCopy); err != nil {
		// Emit nothing rather than zeros: absent series read as "unknown",
		// while zeros would read as "nothing is stuck".
		logf.Log.WithName("metrics").Error(err, "Listing AppDependencies for the state collector failed; skipping this scrape's state metrics")
		return
	}

	type pair struct{ a, b string }
	managed := map[pair]int{}
	pending := map[pair]int{}
	rdsStatus := map[string]int{}
	oldestVerified := map[string]float64{}
	drivers := newCostDrivers()
	now := time.Now()

	for i := range list.Items {
		cr := &list.Items[i]

		for _, r := range cr.Status.ManagedResources {
			managed[pair{r.Type, string(r.State)}]++
			if r.PendingDeletionSince != nil {
				stuck := now.Sub(r.PendingDeletionSince.Time) > c.graceFor(r.Type)
				pending[pair{r.Type, boolLabel(stuck)}]++
			}
			if r.Type == rdsType && r.ObservedStatus != "" {
				rdsStatus[r.ObservedStatus]++
			}
			if r.LastVerifiedAt != nil {
				oldestVerified[r.Type] = max(oldestVerified[r.Type], now.Sub(r.LastVerifiedAt.Time).Seconds())
			}
		}
		c.emitConditions(ch, cr)
		drivers.add(cr)
	}
	drivers.emit(c, ch)

	for k, n := range managed {
		ch <- prometheus.MustNewConstMetric(c.managed, prometheus.GaugeValue, float64(n), k.a, k.b)
	}
	for k, n := range pending {
		ch <- prometheus.MustNewConstMetric(c.pendingDeletion, prometheus.GaugeValue, float64(n), k.a, k.b)
	}
	for status, n := range rdsStatus {
		ch <- prometheus.MustNewConstMetric(c.rdsInstances, prometheus.GaugeValue, float64(n), status)
	}
	for resourceType, age := range oldestVerified {
		ch <- prometheus.MustNewConstMetric(c.verifiedAge, prometheus.GaugeValue, age, resourceType)
	}
}

// emitConditions reports one CR's readiness, its sections', and how far the
// operator is behind its spec.
func (c *StateCollector) emitConditions(ch chan<- prometheus.Metric, cr *depsv1alpha1.AppDependencies) {
	ready, observed := 0.0, int64(0)
	for _, cond := range cr.Status.Conditions {
		if cond.Type == conditionReady {
			ready, observed = condValue(cond.Status), cond.ObservedGeneration
			continue
		}
		if section, ok := strings.CutSuffix(cond.Type, conditionReady); ok && section != "" {
			ch <- prometheus.MustNewConstMetric(c.appSectionReady, prometheus.GaugeValue, condValue(cond.Status),
				cr.Namespace, cr.Name, strings.ToLower(section))
		}
	}
	ch <- prometheus.MustNewConstMetric(c.appReady, prometheus.GaugeValue, ready, cr.Namespace, cr.Name)
	ch <- prometheus.MustNewConstMetric(c.generationLag, prometheus.GaugeValue,
		float64(max(cr.Generation-observed, 0)), cr.Namespace, cr.Name)
}

// costDrivers are what AWS bills by, counted so a dashboard can price them.
// The operator knows no prices. RDS and DynamoDB are counted as declared:
// their class, storage and billing mode are in the spec.
type costDrivers struct {
	resources map[[2]string]int
	rdsGiB    map[[3]string]float64
	rds       map[[3]string]int
	tables    map[[2]string]int
}

func newCostDrivers() *costDrivers {
	return &costDrivers{
		resources: map[[2]string]int{}, rdsGiB: map[[3]string]float64{},
		rds: map[[3]string]int{}, tables: map[[2]string]int{},
	}
}

func (d *costDrivers) add(cr *depsv1alpha1.AppDependencies) {
	for _, r := range cr.Status.ManagedResources {
		if r.State != depsv1alpha1.ManagedResourceStateRelinquished {
			d.resources[[2]string{cr.Namespace, r.Type}]++
		}
	}
	if cr.Spec.RDS != nil {
		for _, db := range cr.Spec.RDS.Resources {
			key := [3]string{cr.Namespace, db.InstanceClass, boolLabel(db.HighAvailability != nil && db.HighAvailability.Enabled)}
			d.rds[key]++
			d.rdsGiB[key] += float64(db.AllocatedStorage)
		}
	}
	if cr.Spec.DynamoDB != nil {
		for _, t := range cr.Spec.DynamoDB.Resources {
			mode := string(depsv1alpha1.DynamoDBBillingModePayPerRequest)
			if t.Overrides != nil && t.Overrides.BillingMode != "" {
				mode = string(t.Overrides.BillingMode)
			}
			d.tables[[2]string{cr.Namespace, mode}]++
		}
	}
}

func (d *costDrivers) emit(c *StateCollector, ch chan<- prometheus.Metric) {
	for k, n := range d.resources {
		ch <- prometheus.MustNewConstMetric(c.namespaceResources, prometheus.GaugeValue, float64(n), k[0], k[1])
	}
	for k, n := range d.rds {
		ch <- prometheus.MustNewConstMetric(c.rdsDeclared, prometheus.GaugeValue, float64(n), k[0], k[1], k[2])
		ch <- prometheus.MustNewConstMetric(c.rdsStorage, prometheus.GaugeValue, d.rdsGiB[k], k[0], k[1], k[2])
	}
	for k, n := range d.tables {
		ch <- prometheus.MustNewConstMetric(c.dynamodbTables, prometheus.GaugeValue, float64(n), k[0], k[1])
	}
}

func (c *StateCollector) graceFor(resourceType string) time.Duration {
	if d, ok := c.grace[resourceType]; ok {
		return d
	}
	return DefaultPendingDeletionGrace
}

func boolLabel(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func condValue(status metav1.ConditionStatus) float64 {
	if status == metav1.ConditionTrue {
		return 1
	}
	return 0
}
