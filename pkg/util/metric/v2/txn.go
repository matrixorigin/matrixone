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

const txnMetrics subsystem = "txn"

var (
	txnCounter               = txnMetrics.counterVec("total", "Total number of txn created.", "type")
	TxnUserCounter           = txnCounter.WithLabelValues("user")
	TxnInternalCounter       = txnCounter.WithLabelValues("internal")
	TxnLeakCounter           = txnCounter.WithLabelValues("leak")
	TxnLongRunningCounter    = txnCounter.WithLabelValues("long running")
	TxnInCommitCounter       = txnCounter.WithLabelValues("stuck in commit")
	TxnInRollbackCounter     = txnCounter.WithLabelValues("stuck in rollback")
	TxnInIncrStmtCounter     = txnCounter.WithLabelValues("stuck in incr statement")
	TxnInRollbackStmtCounter = txnCounter.WithLabelValues("stuck in rollback statement")

	txnStatementCounter                    = txnMetrics.counterVec("statement_total", "Total number of txn statement executed.", "type")
	TxnStatementTotalCounter               = txnStatementCounter.WithLabelValues("total")
	TxnStatementRetryCounter               = txnStatementCounter.WithLabelValues("retry")
	TxnStatementInsertS3FlushBypassCounter = txnStatementCounter.WithLabelValues("insert-s3-flush-bypass")

	txnCommitCounter          = txnMetrics.counterVec("commit_total", "Total number of txn commit handled.", "type")
	TxnCNCommitCounter        = txnCommitCounter.WithLabelValues("cn")
	TxnTNReceiveCommitCounter = txnCommitCounter.WithLabelValues("tn-receive")
	TxnTNCommitHandledCounter = txnCommitCounter.WithLabelValues("tn-handle")

	TxnRollbackCounter = txnMetrics.counter("rollback_total", "Total number of txn rollback handled.")

	TxnUserRollbackCounter = txnMetrics.counter("user_rollback_total", "Total number of user-initiated txn rollback handled.")

	TxnRollbackLastStatementCounter = txnMetrics.counter("rollback_last_statement_total", "Total number of rollback last statement handled.")

	txnLockCounter            = txnMetrics.counterVec("lock_total", "Total number of lock op counter.", "type")
	TxnLockTotalCounter       = txnLockCounter.WithLabelValues("total")
	TxnLocalLockTotalCounter  = txnLockCounter.WithLabelValues("local")
	TxnRemoteLockTotalCounter = txnLockCounter.WithLabelValues("remote")
	// TxnLockWaitTimeoutCeilingClampedCounter counts positive caller budgets
	// reduced by the lockservice safety ceiling; zero-value injection is normal
	// fallback behavior and is intentionally excluded.
	TxnLockWaitTimeoutCeilingClampedCounter = txnLockCounter.WithLabelValues("wait-timeout-ceiling-clamped")

	TxnDeadlockDetectorEnqueueCounter = lockserviceMetrics.counterVec(
		"deadlock_detector_enqueue_total", "Total number of lockservice deadlock detector enqueue attempts.",
		"result",
	)

	TxnDeadlockOwnerLocalCounter = lockserviceMetrics.counterVec(
		"deadlock_owner_local_total", "Total number of owner-local deadlock fast path results.",
		"result",
	)

	TxnRemoteLockOwnerTimeoutCounter = lockserviceMetrics.counterVec(
		"remote_lock_owner_timeout_total", "Total number of remote lock owner-side wait timeouts.",
		"granularity", "mode",
	)

	TxnLockActiveTxnRecoveryCounter = lockserviceMetrics.counterVec(
		"active_txn_recovery_total", "Total number of active transaction recovery events.",
		"result",
	)

	TxnLockRPCQueueRejectCounter = lockserviceMetrics.counterVec(
		"rpc_queue_rejected_total", "Total number of lockservice RPC requests rejected before worker admission.",
		"reason",
	)

	txnPKChangeCheckCounter        = txnMetrics.counterVec("pk_change_check_total", "Total number of pk change check.", "type")
	TxnPKChangeCheckTotalCounter   = txnPKChangeCheckCounter.WithLabelValues("total")
	TxnPKChangeCheckChangedCounter = txnPKChangeCheckCounter.WithLabelValues("changed")
	TxnPKChangeCheckIOCounter      = txnPKChangeCheckCounter.WithLabelValues("io")
	TxnPKChangeCheckBailoutCounter = txnPKChangeCheckCounter.WithLabelValues("bailout")

	txnPKMayBeChangedCounter              = txnMetrics.counterVec("pk_may_be_changed_total", "Total number of pk may be changed check.", "type")
	TxnPKMayBeChangedTotalCounter         = txnPKMayBeChangedCounter.WithLabelValues("total")
	TxnPKMayBeChangedMemHitCounter        = txnPKMayBeChangedCounter.WithLabelValues("mem_hit")
	TxnPKMayBeChangedMemNotFlushedCounter = txnPKMayBeChangedCounter.WithLabelValues("mem_not_flushed")
	TxnPKMayBeChangedPersistedCounter     = txnPKMayBeChangedCounter.WithLabelValues("persisted")
)

var (
	txnQueueSizeGauge           = txnMetrics.gaugeVec("queue_size", "Size of txn queues.", "type")
	TxnCommitQueueSizeGauge     = txnQueueSizeGauge.WithLabelValues("commit")
	TxnWaitActiveQueueSizeGauge = txnQueueSizeGauge.WithLabelValues("wait-active")
	TxnActiveQueueSizeGauge     = txnQueueSizeGauge.WithLabelValues("active")
	TxnLockRPCQueueSizeGauge    = txnQueueSizeGauge.WithLabelValues("lock-rpc")

	TxnDeadlockDetectorQueueDepthGauge = lockserviceMetrics.gauge(
		"deadlock_detector_queue_depth", "Current depth of the lockservice deadlock detector queue.",
	)

	txnCNCommittedLocationQuantityGauge = txnMetrics.gaugeVec(
		"cn_committed_location_quantity_size", "Quantity of object location the cn have committed to tn.",
		"type",
	)

	TxnCNCommittedMetaLocationQuantityGauge  = txnCNCommittedLocationQuantityGauge.WithLabelValues("meta_location")
	TxnCNCommittedDeltaLocationQuantityGauge = txnCNCommittedLocationQuantityGauge.WithLabelValues("delta_location")
)

var (
	txnCommitDurationHistogram = txnMetrics.histogramVec(
		"commit_duration_seconds", "Bucketed histogram of txn commit duration.",
		getDurationBuckets(), "type",
	)
	TxnCNCommitDurationHistogram            = txnCommitDurationHistogram.WithLabelValues("cn")
	TxnCNSendCommitDurationHistogram        = txnCommitDurationHistogram.WithLabelValues("cn-send")
	TxnCNCommitResponseDurationHistogram    = txnCommitDurationHistogram.WithLabelValues("cn-resp")
	TxnCNCommitWaitLogtailDurationHistogram = txnCommitDurationHistogram.WithLabelValues("cn-wait-logtail")
	TxnTNCommitDurationHistogram            = txnCommitDurationHistogram.WithLabelValues("tn")

	TxnLifeCycleDurationHistogram = txnMetrics.histogram(
		"life_duration_seconds", "Bucketed histogram of txn life cycle duration.",
		getDurationBuckets(),
	)

	TxnLifeCycleStatementsTotalHistogram = txnMetrics.histogram(
		"life_statements_total", "Bucketed histogram of statement total in a txn.",
		prometheus.ExponentialBuckets(1, 2.0, 10),
	)

	TxnUnlockTableTotalHistogram = txnMetrics.histogram(
		"unlock_table_total", "Size of txn unlock tables count.",
		prometheus.ExponentialBuckets(1, 2.0, 4),
	)

	txnCreateDurationHistogram = txnMetrics.histogramVec(
		"create_duration_seconds", "Bucketed histogram of txn create txn duration.",
		getDurationBuckets(), "type",
	)
	TxnCreateTotalDurationHistogram       = txnCreateDurationHistogram.WithLabelValues("total")
	TxnDetermineSnapshotDurationHistogram = txnCreateDurationHistogram.WithLabelValues("determine-snapshot")
	TxnWaitActiveDurationHistogram        = txnCreateDurationHistogram.WithLabelValues("wait-active")

	txnStatementDurationHistogram = txnMetrics.histogramVec(
		"statement_duration_seconds", "Bucketed histogram of txn statement duration.",
		getDurationBuckets(), "type",
	)
	TxnStatementBuildPlanDurationHistogram      = txnStatementDurationHistogram.WithLabelValues("build-plan")
	TxnStatementExecuteDurationHistogram        = txnStatementDurationHistogram.WithLabelValues("execute")
	TxnStatementExecuteLatencyDurationHistogram = txnStatementDurationHistogram.WithLabelValues("execute-latency")
	TxnStatementCompileDurationHistogram        = txnStatementDurationHistogram.WithLabelValues("compile")
	TxnStatementScanDurationHistogram           = txnStatementDurationHistogram.WithLabelValues("scan")
	TxnStatementExternalScanDurationHistogram   = txnStatementDurationHistogram.WithLabelValues("external-scan")
	TxnStatementInsertS3DurationHistogram       = txnStatementDurationHistogram.WithLabelValues("insert-s3")
	TxnStatementStatsDurationHistogram          = txnStatementDurationHistogram.WithLabelValues("stats")
	TxnStatementResolveDurationHistogram        = txnStatementDurationHistogram.WithLabelValues("resolve")
	TxnStatementResolveUdfDurationHistogram     = txnStatementDurationHistogram.WithLabelValues("resolve-udf")
	TxnStatementUpdateStatsDurationHistogram    = txnStatementDurationHistogram.WithLabelValues("update-stats")
	TxnStatementUpdateInfoFromZonemapHistogram  = txnStatementDurationHistogram.WithLabelValues("update-info-from-zonemap")
	TxnStatementUpdateStatsInfoMapHistogram     = txnStatementDurationHistogram.WithLabelValues("update-stats-info-map")
	TxnStatementNodesHistogram                  = txnStatementDurationHistogram.WithLabelValues("nodes")
	TxnStatementCompileScopeHistogram           = txnStatementDurationHistogram.WithLabelValues("compileScope")
	TxnStatementCompileQueryHistogram           = txnStatementDurationHistogram.WithLabelValues("compileQuery")
	TxnStatementCompilePlanScopeHistogram       = txnStatementDurationHistogram.WithLabelValues("compilePlanScope")
	TxnStatementBuildPlanHistogram              = txnStatementDurationHistogram.WithLabelValues("BuildPlan")
	TxnStatementBuildSelectHistogram            = txnStatementDurationHistogram.WithLabelValues("BuildSelect")
	TxnStatementBuildInsertHistogram            = txnStatementDurationHistogram.WithLabelValues("BuildInsert")
	TxnStatementBuildExplainHistogram           = txnStatementDurationHistogram.WithLabelValues("BuildExplain")
	TxnStatementBuildReplaceHistogram           = txnStatementDurationHistogram.WithLabelValues("BuildReplace")
	TxnStatementBuildUpdateHistogram            = txnStatementDurationHistogram.WithLabelValues("BuildUpdate")
	TxnStatementBuildDeleteHistogram            = txnStatementDurationHistogram.WithLabelValues("BuildDelete")
	TxnStatementBuildLoadHistogram              = txnStatementDurationHistogram.WithLabelValues("BuildLoad")

	txnLockDurationHistogram = txnMetrics.histogramVec(
		"lock_duration_seconds", "Bucketed histogram of acquire lock duration.",
		getDurationBuckets(), "type",
	)
	TxnAcquireLockDurationHistogram     = txnLockDurationHistogram.WithLabelValues("acquire")
	TxnAcquireLockWaitDurationHistogram = txnLockDurationHistogram.WithLabelValues("acquire-wait")
	TxnHoldLockDurationHistogram        = txnLockDurationHistogram.WithLabelValues("hold")

	txnUnlockDurationHistogram = txnMetrics.histogramVec(
		"unlock_duration_seconds", "Bucketed histogram of release lock duration.",
		getDurationBuckets(), "type",
	)
	TxnUnlockDurationHistogram             = txnUnlockDurationHistogram.WithLabelValues("total")
	TxnUnlockBtreeGetLockDurationHistogram = txnUnlockDurationHistogram.WithLabelValues("btree-get-lock")
	TxnUnlockBtreeTotalDurationHistogram   = txnUnlockDurationHistogram.WithLabelValues("btree-total")
	TxnLockWorkerHandleDurationHistogram   = txnUnlockDurationHistogram.WithLabelValues("worker-handle")

	TxnLockWaitersTotalHistogram = txnMetrics.histogram(
		"lock_waiters_total", "Bucketed histogram of waiters count in one lock.",
		prometheus.ExponentialBuckets(1, 2.0, 10),
	)

	TxnTableRangeDurationHistogram = txnMetrics.histogram(
		"ranges_duration_seconds", "Bucketed histogram of txn table ranges duration.",
		getDurationBuckets(),
	)

	TxnCheckPKDupDurationHistogram = txnMetrics.histogram(
		"check_pk_dup_duration_seconds", "Bucketed histogram of txn check pk dup duration.",
		getDurationBuckets(),
	)

	TxnPKMayBeChangedDurationHistogram = txnMetrics.histogram(
		"pk_may_be_changed_duration_seconds", "Bucketed histogram of txn pk may be changed check duration.",
		getDurationBuckets(),
	)

	TxnLazyLoadCkpDurationHistogram = txnMetrics.histogram(
		"lazy_load_ckp_duration_seconds", "Bucketed histogram of txn lazy load checkpoint duration.",
		getDurationBuckets(),
	)

	TxnPKExistInMemDurationHistogram = txnMetrics.histogram(
		"pk_exist_in_mem_duration_seconds", "Bucketed histogram of txn pk exist in memory check duration.",
		getDurationBuckets(),
	)

	txnTableRangeTotalHistogram = txnMetrics.histogramVec(
		"ranges_selected_block_cnt_total", "Bucketed histogram of txn table ranges selected block cnt.",
		prometheus.ExponentialBuckets(1, 2.0, 15), "type",
	)

	TxnRangesSlowPathSelectedBlockCntHistogram = txnTableRangeTotalHistogram.WithLabelValues("slow_path_selected_block_cnt")
	TxnRangesFastPathSelectedBlockCntHistogram = txnTableRangeTotalHistogram.WithLabelValues("fast_path_selected_block_cnt")
	TxnRangesFastPathLoadObjCntHistogram       = txnTableRangeTotalHistogram.WithLabelValues("fast_path_load_obj_cnt")
	TxnRangesSlowPathLoadObjCntHistogram       = txnTableRangeTotalHistogram.WithLabelValues("slow_path_load_obj_cnt")

	txnTNSideDurationHistogram = txnMetrics.histogramVec(
		"tn_side_duration_seconds", "Bucketed histogram of txn duration on tn side.",
		getDurationBuckets(), "step",
	)

	TxnPreparingWaitDurationHistogram  = txnTNSideDurationHistogram.WithLabelValues("1-PreparingWait")
	TxnPreparingDurationHistogram      = txnTNSideDurationHistogram.WithLabelValues("2-Preparing")
	TxnPrepareWalWaitDurationHistogram = txnTNSideDurationHistogram.WithLabelValues("3-PrepareWalWait")
	TxnPrepareWalDurationHistogram     = txnTNSideDurationHistogram.WithLabelValues("4-PrepareWal")
	TxnPreparedWaitDurationHistogram   = txnTNSideDurationHistogram.WithLabelValues("5-PreparedWait")
	TxnPreparedDurationHistogram       = txnTNSideDurationHistogram.WithLabelValues("6-Prepared")

	txnS3TombstoneCounter                   = txnMetrics.counterVec("S3_tombstone", "Total number of transfer in S3 tombstone", "type")
	TxnS3TombstoneSoftdeleteObjectCounter   = txnS3TombstoneCounter.WithLabelValues("softdelete objects")
	TxnS3TombstoneTransferDataObjectCounter = txnS3TombstoneCounter.WithLabelValues("transfer data objects")
	TxnS3TombstoneTransferStatsCounter      = txnS3TombstoneCounter.WithLabelValues("transfer tombstones")

	txnS3TombstoneDurationHistogram = txnMetrics.histogramVec(
		"S3_tombstone_duration", "Bucketed histogram of txn duration on S3 transfer deletes",
		getDurationBuckets(), "step",
	)

	TxnS3TombstoneTransferGetSoftdeleteObjectsHistogram = txnS3TombstoneDurationHistogram.WithLabelValues("1-GetSoftdeleteObjects")
	TxnS3TombstoneTransferFindTombstonesHistogram       = txnS3TombstoneDurationHistogram.WithLabelValues("2-FindTombstonesOfObject")
	TxnS3TombstoneTransferReadTombstoneHistogram        = txnS3TombstoneDurationHistogram.WithLabelValues("3-ReadTombstone")
	TxnS3TombstoneTransferDeleteRowsHistogram           = txnS3TombstoneDurationHistogram.WithLabelValues("4-TransferDeleteRows")

	TxnBeforeCommitDurationHistogram = txnTNSideDurationHistogram.WithLabelValues("before_txn_commit")

	txnTNDeduplicateDurationHistogram = txnMetrics.histogramVec(
		"tn_deduplicate_duration_seconds", "Bucketed histogram of txn duration on tn side",
		getDurationBuckets(), "type",
	)

	TxnTNAppendDeduplicateDurationHistogram     = txnTNDeduplicateDurationHistogram.WithLabelValues("append_deduplicate")
	TxnTNPrePrepareDeduplicateDurationHistogram = txnTNDeduplicateDurationHistogram.WithLabelValues("prePrepare_deduplicate")

	TxnTNLogServiceAppendDurationHistogram = txnMetrics.histogram(
		"tn_logservice_append_duration_seconds", "Bucketed histogram of txn tn logservice append duration.",
		getDurationBuckets(),
	)

	txnMpoolDurationHistogram = txnMetrics.histogramVec(
		"mpool_duration_seconds", "Bucketed histogram of txn mpool duration.",
		getDurationBuckets(), "type",
	)
	TxnMpoolNewDurationHistogram    = txnMpoolDurationHistogram.WithLabelValues("new")
	TxnMpoolDeleteDurationHistogram = txnMpoolDurationHistogram.WithLabelValues("delete")

	txnReaderDurationHistogram = txnMetrics.histogramVec(
		"reader_duration_seconds", "Bucketed histogram of reader read duration.",
		getDurationBuckets(), "type",
	)
	TxnBlockReaderDurationHistogram      = txnReaderDurationHistogram.WithLabelValues("block-reader")
	TxnMergeReaderDurationHistogram      = txnReaderDurationHistogram.WithLabelValues("merge-reader")
	TxnBlockMergeReaderDurationHistogram = txnReaderDurationHistogram.WithLabelValues("block-merge-reader")

	txnRangesSelectivityHistogram = txnMetrics.histogramVec(
		"ranges_selectivity_percentage", "Bucketed histogram of fast ranges selectivity percentage.",
		prometheus.ExponentialBucketsRange(0.001, 1, 21), "type",
	)
	TxnRangesSlowPathBlockSelectivityHistogram          = txnRangesSelectivityHistogram.WithLabelValues("slow_path_block_selectivity")
	TxnRangesFastPathBlkTotalSelectivityHistogram       = txnRangesSelectivityHistogram.WithLabelValues("fast_path_block_selectivity")
	TxnRangesFastPathObjSortKeyZMapSelectivityHistogram = txnRangesSelectivityHistogram.WithLabelValues("fast_path_obj_sort_key_zm_selectivity")
	TxnRangesFastPathObjColumnZMapSelectivityHistogram  = txnRangesSelectivityHistogram.WithLabelValues("fast_path_obj_column_zm_selectivity")
	TxnRangesFastPathBlkColumnZMapSelectivityHistogram  = txnRangesSelectivityHistogram.WithLabelValues("fast_path_blk_column_zm_selectivity")
)

var (
	TxnReaderScannedTotalTombstoneHistogram = txnMetrics.histogram(
		"reader_scanned_total_tombstone", "Bucketed histogram of read scanned total tombstone.",
		prometheus.ExponentialBuckets(1, 2.0, 11),
	)

	TxnReaderEachBLKLoadedTombstoneHistogram = txnMetrics.histogram(
		"reader_each_blk_loaded", "Bucketed histogram of read each blk loaded.",
		prometheus.ExponentialBuckets(1, 2.0, 11),
	)

	txnReaderTombstoneSelectivityHistogram = txnMetrics.histogramVec(
		"reader_tombstone_selectivity", "Bucketed histogram of read tombstone.",
		prometheus.ExponentialBucketsRange(0.001, 1, 21), "type",
	)

	TxnReaderTombstoneZMSelectivityHistogram = txnReaderTombstoneSelectivityHistogram.WithLabelValues("zm_selectivity")
	TxnReaderTombstoneBLSelectivityHistogram = txnReaderTombstoneSelectivityHistogram.WithLabelValues("bl_selectivity")
	TransferTombstonesCountHistogram         = txnMetrics.histogram("transfer_tombstones_count", "The total number of transfer tombstones.", nil)

	txnTransferDurationHistogram = txnMetrics.histogramVec(
		"transfer_duration", "Bucketed histogram of tombstones transfer durations.",
		getDurationBuckets(), "type",
	)

	TransferTombstonesDurationHistogram      = txnTransferDurationHistogram.WithLabelValues("tombstones")
	BatchTransferTombstonesDurationHistogram = txnTransferDurationHistogram.WithLabelValues("batch")
)

var (
	TxnExtraWorkspaceQuotaGauge = txnMetrics.gauge("extra_workspace_quota", "Extra workspace quota for txn.")
)

// selectivity metrics for read filter and column
var (
	txnSelectivityHistogram = txnMetrics.histogramVec(
		"selectivity", "Bucketed histogram of selectivity for read filter and column.",
		prometheus.ExponentialBuckets(1, 2.0, 15), "type",
	)

	// Read filter metrics: track filter effectiveness
	// Total: total number of filter operations per read (observe 1.0 for each operation)
	// Filtered: number of operations where all rows were filtered out (observe 1.0 when len(sels) == 0)
	TxnSelReadFilterTotal    = txnSelectivityHistogram.WithLabelValues("readfilter_total")
	TxnSelReadFilterFiltered = txnSelectivityHistogram.WithLabelValues("readfilter_filtered")
)

// Column read histogram metrics: track per-read column counts
var (
	txnColumnReadHistogram = txnMetrics.histogramVec(
		"column_read_count", "Bucketed histogram of column read count per read operation.",
		prometheus.ExponentialBuckets(1, 2.0, 15), "type",
	)

	// Column read count: number of columns actually read per operation
	TxnColumnReadCountHistogram = txnColumnReadHistogram.WithLabelValues("read")
	// Column total count: total number of columns in table per operation
	TxnColumnTotalCountHistogram = txnColumnReadHistogram.WithLabelValues("total")
)

// Read size histogram metrics: track per-read operation read sizes
var (
	txnReadSizeHistogram = txnMetrics.histogramVec(
		"read_size_bytes", "Bucketed histogram of read size per read operation (bytes).",
		prometheus.ExponentialBuckets(1024, 2.0, 20), "type",
	) // 1KB to ~1GB

	// Total read size: actual bytes read from storage layer (excluding rowid tombstone)
	TxnReadSizeHistogram = txnReadSizeHistogram.WithLabelValues("total")
	// S3 read size: actual bytes read from S3 (excluding rowid tombstone)
	TxnS3ReadSizeHistogram = txnReadSizeHistogram.WithLabelValues("s3")
	// Disk read size: actual bytes read from disk cache (excluding rowid tombstone)
	TxnDiskReadSizeHistogram = txnReadSizeHistogram.WithLabelValues("disk")
)

// StarCount (SELECT COUNT(*) optimization) metrics
var (
	starcountPathCounter = txnMetrics.counterVec(
		"starcount_path_total", "Total number of StarCount path taken: fast (metadata only) or per_block (scan blocks with tombstones).",
		"path",
	)
	StarcountPathFastCounter     = starcountPathCounter.WithLabelValues("fast")
	StarcountPathPerBlockCounter = starcountPathCounter.WithLabelValues("per_block")

	// StarCount total duration (rel.StarCount() on fast path)
	StarcountDurationHistogram = txnMetrics.histogram(
		"starcount_duration_seconds", "Duration of StarCount() on fast path (metadata only, no block scan).",
		getDurationBuckets(),
	)

	// StarCount result: visible row count (per fast-path call)
	StarcountResultRowsHistogram = txnMetrics.histogram(
		"starcount_result_rows", "StarCount result: total visible row count (per fast-path call).",
		prometheus.ExponentialBuckets(1, 10, 14),
	) // 1 to 1e13

	// Estimated tombstone stats (upper bound, no dedup) when deciding path
	StarcountEstimateTombstoneRowsHistogram = txnMetrics.histogram(
		"starcount_estimate_tombstone_rows", "Estimated committed tombstone row count when deciding StarCount path (upper bound, no dedup).",
		prometheus.ExponentialBuckets(1, 10, 12),
	) // 1 to 1e11

	StarcountEstimateTombstoneObjectsHistogram = txnMetrics.histogram(
		"starcount_estimate_tombstone_objects", "Number of committed tombstone objects when estimating (used for StarCount path decision).",
		prometheus.ExponentialBuckets(1, 5, 10),
	) // 1 to ~2e6

	// Ratio estimate/actual when both are available (e.g. in CountRows). High ratio = estimate much larger than actual (bad signal).
	StarcountEstimateOverActualRatioHistogram = txnMetrics.histogram(
		"starcount_estimate_over_actual_ratio", "Ratio of estimated tombstone rows over actual (dedup) tombstone rows. High ratio (e.g. 100x) means estimate is loose.",
		prometheus.ExponentialBuckets(1, 2, 14),
	) // 1, 2, 4, ..., 8192

	// Appendable data object scan (S3 I/O) when counting visible rows by commit_ts
	StarcountAppendableScanDurationSecondsHistogram = txnMetrics.histogram(
		"starcount_appendable_scan_duration_seconds", "Duration of scanning appendable data objects (S3 I/O) to count rows by commit_ts. Use for monitoring StarCount appendable path cost.",
		getDurationBuckets(),
	)
	StarcountAppendableObjectsScannedHistogram = txnMetrics.histogram(
		"starcount_appendable_objects_scanned", "Number of appendable data objects scanned (S3 I/O) per CollectDataStats call. Use for monitoring appendable scan volume.",
		prometheus.ExponentialBuckets(1, 5, 10),
	) // 1 to ~2e6
)
