// Copyright 2023 Matrix Origin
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

import (
	"github.com/prometheus/client_golang/prometheus"
)

var (
	sqlTaskControlFailureCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "mo",
		Subsystem: "task",
		Name:      "sql_control_failure_total",
		Help:      "Total failed SQL task control attempts by fixed stage.",
	}, []string{"stage"})

	SQLTaskDiscoveryFailureCounter   = sqlTaskControlFailureCounter.WithLabelValues("discovery")
	SQLTaskCronAddFailureCounter     = sqlTaskControlFailureCounter.WithLabelValues("cron_add")
	SQLTaskCronQueryFailureCounter   = sqlTaskControlFailureCounter.WithLabelValues("cron_query")
	SQLTaskCronParseFailureCounter   = sqlTaskControlFailureCounter.WithLabelValues("cron_parse")
	SQLTaskCronTriggerFailureCounter = sqlTaskControlFailureCounter.WithLabelValues("cron_trigger")
	SQLTaskSyncCommitFailureCounter  = sqlTaskControlFailureCounter.WithLabelValues("sync_commit")
	SQLTaskAllocationFailureCounter  = sqlTaskControlFailureCounter.WithLabelValues("allocation")
	SQLTaskExpiryFailureCounter      = sqlTaskControlFailureCounter.WithLabelValues("expiry")
	SQLTaskReceiptRetryCounter       = sqlTaskControlFailureCounter.WithLabelValues("receipt_retry")
	SQLTaskReceiptCapacityCounter    = sqlTaskControlFailureCounter.WithLabelValues("receipt_capacity")
	SQLTaskReceiptAbandonedCounter   = sqlTaskControlFailureCounter.WithLabelValues("receipt_abandoned")
	SQLTaskUnclaimedFailureCounter   = sqlTaskControlFailureCounter.WithLabelValues("unclaimed")

	sqlTaskPendingGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "mo", Subsystem: "task", Name: "sql_metadata_pending",
		Help: "SQL task outcomes awaiting metadata reconciliation by fixed class.",
	}, []string{"class"})
	SQLTaskManualPendingGauge    = sqlTaskPendingGauge.WithLabelValues("manual")
	SQLTaskScheduledPendingGauge = sqlTaskPendingGauge.WithLabelValues("scheduled")
)

var (
	taskShortDurationHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "short_duration_seconds",
			Help:      "Bucketed histogram of short tn task execute duration.",
			Buckets:   getDurationBuckets(),
		}, []string{"type"})

	TaskFlushTableTailDurationHistogram  = taskShortDurationHistogram.WithLabelValues("flush_table_tail")
	TaskCommitTableTailDurationHistogram = taskShortDurationHistogram.WithLabelValues("commit_table_tail")
	GetObjectStatsDurationHistogram      = taskShortDurationHistogram.WithLabelValues("get_object_stats")

	// storage usage / show accounts metrics
	TaskGCkpCollectUsageDurationHistogram          = taskShortDurationHistogram.WithLabelValues("gckp_collect_usage")
	TaskICkpCollectUsageDurationHistogram          = taskShortDurationHistogram.WithLabelValues("ickp_collect_usage")
	TaskCompactedCollectUsageDurationHistogram     = taskShortDurationHistogram.WithLabelValues("compacted_collect_usage")
	TaskStorageUsageReqDurationHistogram           = taskShortDurationHistogram.WithLabelValues("handle_usage_request")
	TaskShowAccountsGetTableStatsDurationHistogram = taskShortDurationHistogram.WithLabelValues("show_accounts_get_table_stats")
	TaskShowAccountsGetUsageDurationHistogram      = taskShortDurationHistogram.WithLabelValues("show_accounts_get_storage_usage")
	TaskShowAccountsTotalDurationHistogram         = taskShortDurationHistogram.WithLabelValues("show_accounts_total_duration")
	TaskSnapshotReadReqDurationHistogram           = taskShortDurationHistogram.WithLabelValues("handle_snapshot_read")

	taskLongDurationHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "long_duration_seconds",
			Help:      "Bucketed histogram of long tn task execute duration.",
			Buckets:   prometheus.ExponentialBuckets(1, 2.0, 13),
		}, []string{"type"})

	TaskCkpEntryPendingDurationHistogram = taskLongDurationHistogram.WithLabelValues("ckp_entry_pending")
)

var (
	taskCheckpointRetryCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "checkpoint_retry_total",
			Help:      "Total number of checkpoint-related retries by reason.",
		}, []string{"reason"})

	TaskForceICKPPendingRetryCounter = taskCheckpointRetryCounter.WithLabelValues(
		"force_ickp_pending",
	)
	TaskForceICKPNoProgressRetryCounter = taskCheckpointRetryCounter.WithLabelValues(
		"force_ickp_no_progress",
	)
	TaskForceGCKPFreshICKPRetryCounter = taskCheckpointRetryCounter.WithLabelValues(
		"force_gckp_fresh_ickp",
	)
	TaskSnapshotReadRetryCounter = taskCheckpointRetryCounter.WithLabelValues(
		"snapshot_read_lag",
	)
)

var (
	taskDNMergeStuffCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "merge_stuff_total",
			Help:      "Total number of stuff a merge task have generated",
		}, []string{"type", "source"})

	TaskDataInputSizeCounter      = taskDNMergeStuffCounter.WithLabelValues("input_size", "data")
	TaskTombstoneInputSizeCounter = taskDNMergeStuffCounter.WithLabelValues("input_size", "tombstone")
	TaskDataMergeSizeCounter      = taskDNMergeStuffCounter.WithLabelValues("merged_size", "data")
	TaskTombstoneMergeSizeCounter = taskDNMergeStuffCounter.WithLabelValues("merged_size", "tombstone")

	taskDNMergeDurationHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "merge_duration_seconds",
			Help:      "Bucketed histogram of merge duration.",
			Buckets:   getDurationBuckets(),
		}, []string{"type", "source"})

	TaskCommitDataMergeDurationHistogram      = taskDNMergeDurationHistogram.WithLabelValues("commit_merge", "data")
	TaskCommitTombstoneMergeDurationHistogram = taskDNMergeDurationHistogram.WithLabelValues("commit_merge", "tombstone")
	TaskDataMergeDurationHistogram            = taskDNMergeDurationHistogram.WithLabelValues("merge", "data")
	TaskTombstoneMergeDurationHistogram       = taskDNMergeDurationHistogram.WithLabelValues("merge", "tombstone")
)

var (
	TaskMergeTransferPageLengthGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "merge_transfer_page_size",
			Help:      "Size of merge generated transfer page",
		})

	TaskStorageUsageCacheMemUsedGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "storage_usage_cache_size",
			Help:      "Size of the storage usage cache used",
		})

	TaskMergeDeniedCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "merge_denied_total",
			Help:      "Total number of DN merges that did not start because their memory could not be reserved. One is counted again at each attempt.",
		})

	TaskMergeAvailableMemoryGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "task",
			Name:      "merge_available_memory_bytes",
			Help:      "Available memory observed by the DN merge scheduler.",
		})
)

// transfer page metrics
var (
	transferPageHitHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "mo",
		Subsystem: "task",
		Name:      "transfer_page_hit_count",
		Help:      "The total number of transfer hit counter.",
	}, []string{"type"})

	TransferPageTotalHitHistogram = transferPageHitHistogram.WithLabelValues("total")

	TransferPageRowHistogram = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "mo",
		Subsystem: "task",
		Name:      "transfer_page_row",
		Help:      "The total number of transfer row.",
	})

	transferDurationHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{

		Namespace: "mo",
		Subsystem: "task",
		Name:      "transfer_duration",
		Buckets:   getDurationBuckets(),
	}, []string{"type"})

	TransferDiskLatencyHistogram         = transferDurationHistogram.WithLabelValues("disk_latency")
	TransferTableRunTTLDurationHistogram = transferDurationHistogram.WithLabelValues("table_run_ttl_duration")
	TransferPageFlushLatencyHistogram    = transferDurationHistogram.WithLabelValues("page_flush_latency")
	TransferPageMergeLatencyHistogram    = transferDurationHistogram.WithLabelValues("page_merge_latency")

	transferPageWriteCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "mo",
		Subsystem: "task",
		Name:      "transfer_page_write_retry_total",
		Help:      "Total number of transfer page write retries by outcome.",
	}, []string{"outcome"})

	TransferPageWriteRetrySucceededCounter = transferPageWriteCounter.WithLabelValues("succeeded")
	TransferPageWriteRetryExhaustedCounter = transferPageWriteCounter.WithLabelValues("exhausted")

	transferShortDurationHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "mo",
		Subsystem: "task",
		Name:      "transfer_short_duration",
		Buckets:   getDurationBuckets(),
	}, []string{"type"})

	TransferMemLatencyHistogram = transferShortDurationHistogram.WithLabelValues("mem_latency")
)

// Mo table stats metrics
var (
	moTableStatsDurHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "mo",
		Subsystem: "task",
		Name:      "mo_table_stats_duration",
		Buckets:   getDurationBuckets(),
	}, []string{"type"})

	AlphaTaskDurationHistogram        = moTableStatsDurHistogram.WithLabelValues("alpha_task_duration")
	GamaTaskDurationHistogram         = moTableStatsDurHistogram.WithLabelValues("gama_task_duration")
	BulkUpdateOnlyTSDurationHistogram = moTableStatsDurHistogram.WithLabelValues("bulk_update_only_ts_duration")
	BulkUpdateStatsDurationHistogram  = moTableStatsDurHistogram.WithLabelValues("bulk_update_stats_duration")
	CalculateStatsDurationHistogram   = moTableStatsDurHistogram.WithLabelValues("calculate_stats_duration")

	MoTableSizeRowsNormalDurationHistogram          = moTableStatsDurHistogram.WithLabelValues("mo_table_size_rows_normal_duration")
	MoTableSizeRowsForceUpdateDurationHistogram     = moTableStatsDurHistogram.WithLabelValues("mo_table_size_rows_force_update_duration")
	MoTableSizeRowsResetUpdateTimeDurationHistogram = moTableStatsDurHistogram.WithLabelValues("mo_table_size_rows_reset_update_duration")

	moTableStatsCountingHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "mo",
		Subsystem: "task",
		Name:      "mo_table_stats_total",
		Buckets:   prometheus.ExponentialBuckets(1, 2, 12),
	}, []string{"type"})

	AlphaTaskCountingHistogram        = moTableStatsCountingHistogram.WithLabelValues("alpha_task_counting")
	GamaTaskCountingHistogram         = moTableStatsCountingHistogram.WithLabelValues("gama_task_counting")
	BulkUpdateOnlyTSCountingHistogram = moTableStatsCountingHistogram.WithLabelValues("bulk_update_only_ts_counting")
	BulkUpdateStatsCountingHistogram  = moTableStatsCountingHistogram.WithLabelValues("bulk_update_stats_counting")

	MoTableSizeRowsNormalCountingHistogram          = moTableStatsCountingHistogram.WithLabelValues("mo_table_size_rows_normal_counting")
	MoTableSizeRowsForceUpdateCountingHistogram     = moTableStatsCountingHistogram.WithLabelValues("mo_table_size_rows_force_update_counting")
	MoTableSizeRowsResetUpdateTimeCountingHistogram = moTableStatsCountingHistogram.WithLabelValues("mo_table_size_rows_reset_update_counting")
)

// GC task metrics
var (
	TaskGCDurationHistogram                = taskLongDurationHistogram.WithLabelValues("gc_total")
	TaskGCScanDurationHistogram            = taskLongDurationHistogram.WithLabelValues("gc_scan")
	TaskGCDeleteDurationHistogram          = taskLongDurationHistogram.WithLabelValues("gc_delete")
	TaskGCCollectUsageDurationHistogram    = taskLongDurationHistogram.WithLabelValues("gc_collect_usage")
	TaskGCMergeCheckpointDurationHistogram = taskLongDurationHistogram.WithLabelValues("gc_merge_checkpoint")
)
