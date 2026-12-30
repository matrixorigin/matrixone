// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cache

import (
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

var (
	accountLoads = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mo_catalog_cache_account_load_total",
		Help: "Completed account load attempts, excluding callers sharing a load.",
	}, []string{"result"})
	accountLoadOK       = accountLoads.WithLabelValues("success")
	accountLoadError    = accountLoads.WithLabelValues("error")
	accountLoadDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "mo_catalog_cache_account_load_duration_seconds",
		Help:    "Successful account load duration from admission through publication, including queued DDL replay.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 20),
	})
	accountEvictions = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "mo_catalog_cache_account_evict_total",
		Help: "Accounts unloaded to meet the catalog memory budget.",
	})
	tableLoads = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mo_catalog_cache_table_load_total",
		Help: "Individual table reads for partial accounts, excluding shared waiters and ID-to-name lookups.",
	}, []string{"result"})
	tableLoadOK      = tableLoads.WithLabelValues("success")
	tableLoadMissing = tableLoads.WithLabelValues("missing")
	tableLoadError   = tableLoads.WithLabelValues("error")
	schemaDecodes    = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "mo_catalog_cache_schema_decode_total",
		Help: "Binary schema decode attempts on cold reads, excluding shared waiters.",
	})
	cacheBytes = prometheus.NewDesc("mo_catalog_cache_bytes",
		"Estimated account and decoded schema weights, and encoded schema payload bytes across active CNs.",
		[]string{"kind"}, nil)
	activeCatalogs catalogCollector
)

func init() {
	v2.GetPrometheusRegistry().MustRegister(accountLoads, accountLoadDuration, accountEvictions, tableLoads, schemaDecodes, &activeCatalogs)
}

// TrackCatalogCache tracks the engine's slot, not a cache generation. Reconnect swaps its value.
// Only the GC scheduler registers a slot, for the lifetime of that scheduler.
func TrackCatalogCache(slot *atomic.Pointer[CatalogCache]) func() {
	activeCatalogs.slots.Store(slot, struct{}{})
	return func() { activeCatalogs.slots.Delete(slot) }
}

type catalogCollector struct {
	slots sync.Map // *atomic.Pointer[CatalogCache] -> struct{}
}

func (*catalogCollector) Describe(ch chan<- *prometheus.Desc) { ch <- cacheBytes }

func (c *catalogCollector) Collect(ch chan<- prometheus.Metric) {
	var accounts, decoded, encoded int64
	c.slots.Range(func(key, _ any) bool {
		cc := key.(*atomic.Pointer[CatalogCache]).Load()
		if cc == nil {
			return true
		}
		// Read just the aggregate; AccountCacheStats also walks all tenants.
		if cc.accounts != nil {
			cc.tableChange.RLock()
			accounts += cc.accounts.weight
			cc.tableChange.RUnlock()
		}
		stats := cc.SchemaCacheStats()
		decoded += stats.ResidentBytes
		encoded += stats.EncodedBytes
		return true
	})
	ch <- prometheus.MustNewConstMetric(cacheBytes, prometheus.GaugeValue, float64(accounts), "account")
	ch <- prometheus.MustNewConstMetric(cacheBytes, prometheus.GaugeValue, float64(decoded), "decoded")
	ch <- prometheus.MustNewConstMetric(cacheBytes, prometheus.GaugeValue, float64(encoded), "encoded")
}
