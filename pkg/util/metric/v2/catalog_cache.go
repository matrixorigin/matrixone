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

package v2

import "github.com/prometheus/client_golang/prometheus"

// The catalog cache of a CN holds the accounts in use, with their databases and
// tables, and the definitions of the tables, decoded or encoded.
var (
	catalogCacheBytesGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "catalog_cache",
			Name:      "bytes",
			Help:      "Estimated memory of the catalog cache. The sum of the types is compared with the budget.",
		}, []string{"type"})
	CatalogCacheAccountBytesGauge = catalogCacheBytesGauge.WithLabelValues("account")
	CatalogCacheDecodedBytesGauge = catalogCacheBytesGauge.WithLabelValues("decoded")
	CatalogCacheEncodedBytesGauge = catalogCacheBytesGauge.WithLabelValues("encoded")

	CatalogCacheBudgetGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "catalog_cache",
			Name:      "budget_bytes",
			Help:      "Memory budget of the catalog cache.",
		})
	CatalogCacheAccountsGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "catalog_cache",
			Name:      "accounts",
			Help:      "Number of accounts in the catalog cache.",
		})

	CatalogCacheAccountHitCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "catalog_cache",
			Name:      "account_hit_total",
			Help:      "Number of times that an account was in the catalog cache.",
		})

	// Each observation is a miss.
	catalogCacheLoadDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "catalog_cache",
			Name:      "load_duration_seconds",
			Help:      "Bucketed histogram of the time to load an account or a table, or to decode a definition.",
			Buckets:   getDurationBuckets(),
		}, []string{"type"})
	CatalogCacheLoadAccountDuration      = catalogCacheLoadDuration.WithLabelValues("account")
	CatalogCacheLoadTableDuration        = catalogCacheLoadDuration.WithLabelValues("table")
	CatalogCacheDecodeDefinitionDuration = catalogCacheLoadDuration.WithLabelValues("definition")

	catalogCacheEvictionCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "catalog_cache",
			Name:      "eviction_total",
			Help:      "Number of accounts that were unloaded, and of decoded definitions that were dropped.",
		}, []string{"type"})
	CatalogCacheEvictAccountCounter    = catalogCacheEvictionCounter.WithLabelValues("account")
	CatalogCacheEvictDefinitionCounter = catalogCacheEvictionCounter.WithLabelValues("definition")

	CatalogCacheReadStorageCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "catalog_cache",
			Name:      "read_storage_total",
			Help:      "Number of lookups that read storage, because the cache cannot serve their snapshot.",
		})

	SubscribedTablesGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "subscribed_tables",
			Name:      "count",
			Help:      "Number of tables that a CN has subscribed.",
		})
	SubscribedTablesBytesGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "subscribed_tables",
			Name:      "bytes",
			Help:      "Estimated memory of the partition states and the statistics of the subscribed tables.",
		})
)

func initCatalogCacheMetrics() {
	registry.MustRegister(catalogCacheBytesGauge)
	registry.MustRegister(CatalogCacheBudgetGauge)
	registry.MustRegister(CatalogCacheAccountsGauge)
	registry.MustRegister(CatalogCacheAccountHitCounter)
	registry.MustRegister(catalogCacheLoadDuration)
	registry.MustRegister(catalogCacheEvictionCounter)
	registry.MustRegister(CatalogCacheReadStorageCounter)
	registry.MustRegister(SubscribedTablesGauge)
	registry.MustRegister(SubscribedTablesBytesGauge)
}
