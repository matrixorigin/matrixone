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

const taskMetrics subsystem = "task"

var (
	taskShortDurationHistogram = taskMetrics.histogramVec(
		"short_duration_seconds", "Bucketed histogram of short tn task execute duration.",
		getDurationBuckets(), "type",
	)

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

	taskLongDurationHistogram = taskMetrics.histogramVec(
		"long_duration_seconds", "Bucketed histogram of long tn task execute duration.",
		prometheus.ExponentialBuckets(1, 2.0, 13), "type",
	)

	TaskCkpEntryPendingDurationHistogram = taskLongDurationHistogram.WithLabelValues("ckp_entry_pending")
)

var (
	taskCheckpointRetryCounter = taskMetrics.counterVec(
		"checkpoint_retry_total", "Total number of forced checkpoint retries by reason.",
		"reason",
	)

	TaskForceICKPPendingRetryCounter = taskCheckpointRetryCounter.WithLabelValues(
		"force_ickp_pending",
	)
	TaskForceICKPNoProgressRetryCounter = taskCheckpointRetryCounter.WithLabelValues(
		"force_ickp_no_progress",
	)
	TaskForceGCKPFreshICKPRetryCounter = taskCheckpointRetryCounter.WithLabelValues(
		"force_gckp_fresh_ickp",
	)
)

var (
	taskDNMergeStuffCounter = taskMetrics.counterVec(
		"merge_stuff_total", "Total number of stuff a merge task have generated",
		"type", "source",
	)

	TaskDataInputSizeCounter      = taskDNMergeStuffCounter.WithLabelValues("input_size", "data")
	TaskTombstoneInputSizeCounter = taskDNMergeStuffCounter.WithLabelValues("input_size", "tombstone")
	TaskDataMergeSizeCounter      = taskDNMergeStuffCounter.WithLabelValues("merged_size", "data")
	TaskTombstoneMergeSizeCounter = taskDNMergeStuffCounter.WithLabelValues("merged_size", "tombstone")

	taskDNMergeDurationHistogram = taskMetrics.histogramVec(
		"merge_duration_seconds", "Bucketed histogram of merge duration.",
		getDurationBuckets(), "type", "source",
	)

	TaskCommitDataMergeDurationHistogram      = taskDNMergeDurationHistogram.WithLabelValues("commit_merge", "data")
	TaskCommitTombstoneMergeDurationHistogram = taskDNMergeDurationHistogram.WithLabelValues("commit_merge", "tombstone")
	TaskDataMergeDurationHistogram            = taskDNMergeDurationHistogram.WithLabelValues("merge", "data")
	TaskTombstoneMergeDurationHistogram       = taskDNMergeDurationHistogram.WithLabelValues("merge", "tombstone")
)

var (
	TaskMergeTransferPageLengthGauge = taskMetrics.gauge("merge_transfer_page_size", "Size of merge generated transfer page")

	TaskStorageUsageCacheMemUsedGauge = taskMetrics.gauge("storage_usage_cache_size", "Size of the storage usage cache used")

	TaskMergeOOMPauseCounter = taskMetrics.counter(
		"merge_oom_pause_total", "Total number of DN merge scheduler pauses caused by low available memory.",
	)

	TaskMergeAvailableMemoryGauge = taskMetrics.gauge("merge_available_memory_bytes", "Available memory observed by the DN merge scheduler.")
)

// transfer page metrics
var (
	transferPageHitHistogram = taskMetrics.histogramVec("transfer_page_hit_count", "The total number of transfer hit counter.", nil, "type")

	TransferPageTotalHitHistogram = transferPageHitHistogram.WithLabelValues("total")

	TransferPageRowHistogram = taskMetrics.histogram("transfer_page_row", "The total number of transfer row.", nil)

	transferDurationHistogram = taskMetrics.histogramVec("transfer_duration", "", getDurationBuckets(), "type")

	TransferDiskLatencyHistogram         = transferDurationHistogram.WithLabelValues("disk_latency")
	TransferTableRunTTLDurationHistogram = transferDurationHistogram.WithLabelValues("table_run_ttl_duration")
	TransferPageFlushLatencyHistogram    = transferDurationHistogram.WithLabelValues("page_flush_latency")
	TransferPageMergeLatencyHistogram    = transferDurationHistogram.WithLabelValues("page_merge_latency")

	transferPageWriteCounter = taskMetrics.counterVec(
		"transfer_page_write_retry_total", "Total number of transfer page write retries by outcome.",
		"outcome",
	)

	TransferPageWriteRetrySucceededCounter = transferPageWriteCounter.WithLabelValues("succeeded")
	TransferPageWriteRetryExhaustedCounter = transferPageWriteCounter.WithLabelValues("exhausted")

	transferShortDurationHistogram = taskMetrics.histogramVec("transfer_short_duration", "", getDurationBuckets(), "type")

	TransferMemLatencyHistogram = transferShortDurationHistogram.WithLabelValues("mem_latency")
)

// Mo table stats metrics
var (
	moTableStatsDurHistogram = taskMetrics.histogramVec("mo_table_stats_duration", "", getDurationBuckets(), "type")

	AlphaTaskDurationHistogram        = moTableStatsDurHistogram.WithLabelValues("alpha_task_duration")
	GamaTaskDurationHistogram         = moTableStatsDurHistogram.WithLabelValues("gama_task_duration")
	BulkUpdateOnlyTSDurationHistogram = moTableStatsDurHistogram.WithLabelValues("bulk_update_only_ts_duration")
	BulkUpdateStatsDurationHistogram  = moTableStatsDurHistogram.WithLabelValues("bulk_update_stats_duration")
	CalculateStatsDurationHistogram   = moTableStatsDurHistogram.WithLabelValues("calculate_stats_duration")

	MoTableSizeRowsNormalDurationHistogram          = moTableStatsDurHistogram.WithLabelValues("mo_table_size_rows_normal_duration")
	MoTableSizeRowsForceUpdateDurationHistogram     = moTableStatsDurHistogram.WithLabelValues("mo_table_size_rows_force_update_duration")
	MoTableSizeRowsResetUpdateTimeDurationHistogram = moTableStatsDurHistogram.WithLabelValues("mo_table_size_rows_reset_update_duration")

	moTableStatsCountingHistogram = taskMetrics.histogramVec("mo_table_stats_total", "", prometheus.ExponentialBuckets(1, 2, 12), "type")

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
