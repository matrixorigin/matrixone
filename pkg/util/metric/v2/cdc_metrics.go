// Copyright 2024 Matrix Origin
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

const cdcMetrics subsystem = "cdc"

// CDC Task Lifecycle Metrics
var (
	// CdcTaskTotalGauge tracks total number of CDC tasks by state
	CdcTaskTotalGauge = cdcMetrics.gaugeVec("task_total", "Total number of CDC tasks by state (running, pausing, paused, failed)", "state")

	// CdcTaskStateChangeCounter tracks task state changes
	CdcTaskStateChangeCounter = cdcMetrics.counterVec(
		"task_state_change_total", "Total number of CDC task state changes",
		"from_state", "to_state",
	)

	// CdcTaskErrorCounter tracks task errors by type
	CdcTaskErrorCounter = cdcMetrics.counterVec("task_error_total", "Total number of CDC task errors by type", "error_type", "retryable")
)

// CDC Table Stream Metrics
var (
	// CdcTableStreamTotalGauge tracks active table streams
	CdcTableStreamTotalGauge = cdcMetrics.gaugeVec("table_stream_total", "Total number of active CDC table streams by state", "state")

	// CdcTableStreamRoundCounter tracks processing rounds
	CdcTableStreamRoundCounter = cdcMetrics.counterVec(
		"table_stream_round_total", "Total number of table stream processing rounds",
		"table", "status",
	)

	// CdcTableStreamRoundDuration tracks round processing duration
	CdcTableStreamRoundDuration = cdcMetrics.histogramVec(
		"table_stream_round_duration_seconds", "Duration of table stream processing rounds",
		prometheus.ExponentialBuckets(0.001, 2, 15), "table",
	) // 1ms to 16s

	// CdcTableStreamRetryCounter tracks retry attempts by error type and outcome
	CdcTableStreamRetryCounter = cdcMetrics.counterVec(
		"table_stream_retry_total", "Total number of table stream retry attempts by error type and outcome",
		"table", "error_type", "outcome",
	) // outcome: attempted, succeeded, exhausted, failed

	// CdcTableStreamRetryDelayHistogram tracks retry backoff delays
	CdcTableStreamRetryDelayHistogram = cdcMetrics.histogramVec(
		"table_stream_retry_delay_seconds", "Retry backoff delay duration for table streams",
		prometheus.ExponentialBuckets(0.005, 2, 12), "table", "error_type",
	) // 5ms to 10s

	// CdcTableStreamAuxiliaryErrorCounter tracks auxiliary errors that don't replace original errors
	CdcTableStreamAuxiliaryErrorCounter = cdcMetrics.counterVec(
		"table_stream_auxiliary_error_total", "Total number of auxiliary errors encountered during retries (preserved original error)",
		"table", "auxiliary_error_type",
	)

	// CdcTableStreamOriginalErrorPreservedCounter tracks when original errors are preserved
	CdcTableStreamOriginalErrorPreservedCounter = cdcMetrics.counterVec(
		"table_stream_original_error_preserved_total", "Total number of times original error was preserved during retries",
		"table", "original_error_type",
	)
)

// CDC Data Processing Metrics
var (
	// CdcRowsProcessedCounter tracks rows processed (read and sink separately)
	CdcRowsProcessedCounter = cdcMetrics.counterVec("rows_processed_total", "Total number of rows processed by CDC", "operation", "table") // operation: read, insert, delete

	// CdcBytesProcessedCounter tracks bytes processed
	CdcBytesProcessedCounter = cdcMetrics.counterVec("bytes_processed_total", "Total number of bytes processed by CDC", "operation", "table")

	// CdcBatchSizeHistogram tracks batch sizes
	CdcBatchSizeHistogram = cdcMetrics.histogramVec(
		"batch_size_rows", "Distribution of CDC batch sizes in rows",
		prometheus.ExponentialBuckets(1, 2, 20), "type",
	) // 1 to 1M rows // type: snapshot, tail
)

// CDC Watermark Metrics
var (
	// CdcWatermarkUpdateCounter tracks watermark updates to memory cache
	// This counts calls to UpdateWatermarkOnly(), which buffers watermarks in memory.
	// Watermarks are persisted to database in batches every 3 seconds (not per call).
	// Note: This is NOT the database commit count - use CdcWatermarkCommitBatchCounter for that.
	CdcWatermarkUpdateCounter = cdcMetrics.counterVec(
		"watermark_update_total", "Total number of watermark updates to memory cache (buffered, not yet persisted to database)",
		"table", "update_type",
	) // update_type: commit, heartbeat

	// CdcWatermarkLagSeconds tracks watermark lag (current time - watermark time)
	CdcWatermarkLagSeconds = cdcMetrics.gaugeVec("watermark_lag_seconds", "Time lag between current time and watermark", "table")

	// CdcWatermarkLagRatio tracks the ratio of actual lag to expected lag
	// Baseline: 3 seconds (realistic for batch processing delays and network latency)
	// Value < 2: normal (lag < 6s), 2-5: warning (lag 6-15s), > 5: critical (lag > 15s)
	// This metric is frequency-agnostic and suitable for unified alerting
	CdcWatermarkLagRatio = cdcMetrics.gaugeVec(
		"watermark_lag_ratio", "Ratio of actual watermark lag to expected lag (baseline: 3s, normal < 2, warning 2-5, critical > 5)",
		"table",
	)

	// CdcWatermarkCommitBatchCounter tracks actual database commit batches
	// This counts successful batch commits to the database (one batch per execBatchUpdateWM() call).
	// Each batch may contain multiple watermark keys. Batches occur every ~3 seconds via cronJob.
	CdcWatermarkCommitBatchCounter = cdcMetrics.counter(
		"watermark_commit_batch_total", "Total number of batch commits to database (each batch may contain multiple watermark keys)",
	)

	// CdcWatermarkCommitDuration tracks watermark commit duration
	// This measures the time to execute the batch UPDATE SQL statement that persists
	// watermarks from cacheCommitting to the database (mo_cdc_watermark table).
	// This is the actual database transaction duration.
	CdcWatermarkCommitDuration = cdcMetrics.histogram(
		"watermark_commit_duration_seconds", "Duration of batch UPDATE SQL execution to persist watermarks to database (database transaction duration)",
		prometheus.ExponentialBuckets(0.0001, 2, 15),
	) // 0.1ms to 1.6s

	// CdcWatermarkCacheGauge tracks watermark cache sizes
	// Three-tier cache architecture:
	// - uncommitted: Watermarks buffered in memory by UpdateWatermarkOnly(), not yet persisted
	// - committing: Watermarks being persisted to database (transitional state during batch commit)
	// - committed: Watermarks successfully persisted to database (synced with mo_cdc_watermark table)
	// Note: Each watermark key (account_id.task_id.db_name.table_name) appears once per tier.
	// Normally uncommitted > 0 while watermarks are buffered, and committed contains all persisted keys.
	CdcWatermarkCacheGauge = cdcMetrics.gaugeVec(
		"watermark_cache_size", "Number of watermarks in each cache tier (uncommitted: buffered in memory, committing: being persisted, committed: persisted to database)",
		"tier",
	) // tier: uncommitted, committing, committed

	// CdcWatermarkCommitErrorCounter tracks commit failures by reason
	CdcWatermarkCommitErrorCounter = cdcMetrics.counterVec(
		"watermark_commit_error_total", "Total number of watermark commit errors grouped by reason",
		"reason",
	) // reason: sql, circuit_skip

	// CdcWatermarkCircuitEventCounter tracks circuit breaker events
	CdcWatermarkCircuitEventCounter = cdcMetrics.counterVec(
		"watermark_circuit_event_total", "Total number of watermark circuit breaker events grouped by type",
		"event",
	) // event: opened, reset, skip

	// CdcWatermarkCircuitOpenGauge tracks the number of open circuits
	CdcWatermarkCircuitOpenGauge = cdcMetrics.gauge(
		"watermark_circuit_open_total", "Current number of watermark circuit breakers that are open",
	)
)

// CDC Sinker Metrics
var (
	// CdcSinkerTransactionCounter tracks transaction operations
	CdcSinkerTransactionCounter = cdcMetrics.counterVec(
		"sinker_transaction_total", "Total number of sinker transaction operations",
		"operation", "status",
	) // operation: begin, commit, rollback; status: success, error

	// CdcSinkerSQLCounter tracks SQL execution
	CdcSinkerSQLCounter = cdcMetrics.counterVec("sinker_sql_total", "Total number of SQLs executed by sinker", "sql_type", "status") // sql_type: insert, delete, ddl

	// CdcSinkerSQLDuration tracks SQL execution duration
	CdcSinkerSQLDuration = cdcMetrics.histogramVec(
		"sinker_sql_duration_seconds", "Duration of SQL execution in sinker",
		prometheus.ExponentialBuckets(0.0001, 2, 15), "sql_type",
	)

	// CdcSinkerRetryCounter tracks retry attempts and outcomes
	CdcSinkerRetryCounter = cdcMetrics.counterVec(
		"sinker_retry_total", "Total number of sinker retry attempts grouped by sink type, reason and result",
		"sink", "reason", "result",
	)

	// CdcSinkerCircuitStateGauge tracks circuit breaker state per sink
	CdcSinkerCircuitStateGauge = cdcMetrics.gaugeVec("sinker_circuit_state", "Circuit breaker state for sinkers (0=closed, 1=open)", "sink")
)

// CDC Health Metrics
var (
	// CdcHeartbeatCounter tracks heartbeat updates (watermark advance without data)
	CdcHeartbeatCounter = cdcMetrics.counterVec("heartbeat_total", "Total number of heartbeat watermark updates (no data)", "table")

	// CdcTableStuckGauge indicates tables with stuck watermark
	CdcTableStuckGauge = cdcMetrics.gaugeVec("table_stuck", "Tables with watermark stuck for >threshold time (1=stuck, 0=normal)", "table")

	// CdcTableLastActivityTimestamp tracks last activity time for each table
	CdcTableLastActivityTimestamp = cdcMetrics.gaugeVec(
		"table_last_activity_timestamp", "Unix timestamp of last activity for each table",
		"table",
	)

	// CdcTableNoProgressCounter counts rounds where snapshot did not advance
	CdcTableNoProgressCounter = cdcMetrics.counterVec(
		"table_snapshot_no_progress_total", "Number of times a table round observed snapshot timestamp not advancing",
		"table",
	)

	// CdcTableNonRetryableErrorGauge tracks tables with non-retryable errors
	// Value: 1 = has non-retryable error, 0 = no error or error cleared
	// Labels: table (account_id.task_id.db_name.table_name), error_type (extracted from error message)
	CdcTableNonRetryableErrorGauge = cdcMetrics.gaugeVec(
		"table_non_retryable_error", "Tables with non-retryable errors (1=has error, 0=no error)",
		"table", "error_type",
	)

	// CdcTableNonRetryableErrorTotalGauge tracks total count of tables with non-retryable errors
	CdcTableNonRetryableErrorTotalGauge = cdcMetrics.gauge(
		"table_non_retryable_error_total", "Total number of tables with non-retryable errors",
	)
)

// CDC Initial Sync Metrics
var (
	// CdcInitialSyncStatusGauge tracks initial sync status per table
	CdcInitialSyncStatusGauge = cdcMetrics.gaugeVec(
		"initial_sync_status", "Initial synchronization status per table (0=not started, 1=running, 2=success, 3=failed)",
		"table",
	)

	// CdcInitialSyncStartTimestamp records initial sync start time
	CdcInitialSyncStartTimestamp = cdcMetrics.gaugeVec(
		"initial_sync_start_timestamp", "Unix timestamp when initial synchronization started",
		"table",
	)

	// CdcInitialSyncEndTimestamp records initial sync end time
	CdcInitialSyncEndTimestamp = cdcMetrics.gaugeVec(
		"initial_sync_end_timestamp", "Unix timestamp when initial synchronization finished (success or failure)",
		"table",
	)

	// CdcInitialSyncDurationHistogram tracks initial sync duration
	CdcInitialSyncDurationHistogram = cdcMetrics.histogramVec(
		"initial_sync_duration_seconds", "Duration of CDC initial synchronization for a table",
		prometheus.ExponentialBuckets(1, 2, 20), "table",
	) // 1s to ~2^19 s (~6 days)

	// CdcInitialSyncRowsGauge tracks number of rows processed during initial sync
	CdcInitialSyncRowsGauge = cdcMetrics.gaugeVec("initial_sync_rows", "Total rows processed during initial synchronization", "table")

	// CdcInitialSyncBytesGauge tracks estimated bytes processed during initial sync
	CdcInitialSyncBytesGauge = cdcMetrics.gaugeVec("initial_sync_bytes", "Estimated bytes processed during initial synchronization", "table")

	// CdcInitialSyncSQLGauge tracks SQL statements executed during initial sync
	CdcInitialSyncSQLGauge = cdcMetrics.gaugeVec(
		"initial_sync_sql_total", "Number of SQL statements executed during initial synchronization",
		"table",
	)
)

// CDC Performance Metrics
var (
	// CdcThroughputRowsPerSecond tracks current throughput
	CdcThroughputRowsPerSecond = cdcMetrics.gaugeVec("throughput_rows_per_second", "Current CDC throughput in rows per second", "table")

	// CdcLatencyHistogram tracks end-to-end latency (write to source -> sink to target)
	CdcLatencyHistogram = cdcMetrics.histogramVec(
		"latency_seconds", "End-to-end CDC latency from source write to target sink",
		prometheus.ExponentialBuckets(0.01, 2, 15), "table",
	) // 10ms to 163s
)

func init() {
	initCDCMetrics()
}

func initCDCMetrics() {
	// Task metrics
	registry.MustRegister(CdcTaskTotalGauge)
	registry.MustRegister(CdcTaskStateChangeCounter)
	registry.MustRegister(CdcTaskErrorCounter)

	// Table stream metrics
	registry.MustRegister(CdcTableStreamTotalGauge)
	registry.MustRegister(CdcTableStreamRoundCounter)
	registry.MustRegister(CdcTableStreamRoundDuration)
	registry.MustRegister(CdcTableStreamRetryCounter)
	registry.MustRegister(CdcTableStreamRetryDelayHistogram)
	registry.MustRegister(CdcTableStreamAuxiliaryErrorCounter)
	registry.MustRegister(CdcTableStreamOriginalErrorPreservedCounter)

	// Data processing metrics
	registry.MustRegister(CdcRowsProcessedCounter)
	registry.MustRegister(CdcBytesProcessedCounter)
	registry.MustRegister(CdcBatchSizeHistogram)

	// Watermark metrics
	registry.MustRegister(CdcWatermarkUpdateCounter)
	registry.MustRegister(CdcWatermarkCommitBatchCounter)
	registry.MustRegister(CdcWatermarkLagSeconds)
	registry.MustRegister(CdcWatermarkLagRatio)
	registry.MustRegister(CdcWatermarkCommitDuration)
	registry.MustRegister(CdcWatermarkCacheGauge)
	registry.MustRegister(CdcWatermarkCommitErrorCounter)
	registry.MustRegister(CdcWatermarkCircuitEventCounter)
	registry.MustRegister(CdcWatermarkCircuitOpenGauge)

	// Sinker metrics
	registry.MustRegister(CdcSinkerTransactionCounter)
	registry.MustRegister(CdcSinkerSQLCounter)
	registry.MustRegister(CdcSinkerSQLDuration)
	registry.MustRegister(CdcSinkerRetryCounter)
	registry.MustRegister(CdcSinkerCircuitStateGauge)

	// Health metrics
	registry.MustRegister(CdcHeartbeatCounter)
	registry.MustRegister(CdcTableStuckGauge)
	registry.MustRegister(CdcTableLastActivityTimestamp)
	registry.MustRegister(CdcTableNoProgressCounter)
	registry.MustRegister(CdcTableNonRetryableErrorGauge)
	registry.MustRegister(CdcTableNonRetryableErrorTotalGauge)

	// Initial sync metrics
	registry.MustRegister(CdcInitialSyncStatusGauge)
	registry.MustRegister(CdcInitialSyncStartTimestamp)
	registry.MustRegister(CdcInitialSyncEndTimestamp)
	registry.MustRegister(CdcInitialSyncDurationHistogram)
	registry.MustRegister(CdcInitialSyncRowsGauge)
	registry.MustRegister(CdcInitialSyncBytesGauge)
	registry.MustRegister(CdcInitialSyncSQLGauge)

	// Performance metrics
	registry.MustRegister(CdcThroughputRowsPerSecond)
	registry.MustRegister(CdcLatencyHistogram)
}
