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

// ============================================================================
// CCPR Task Counters
// ============================================================================

const ccprMetrics subsystem = "ccpr"

var (
	ccprTaskCounter          = ccprMetrics.counterVec("task_total", "Total number of CCPR tasks by status.", "status")
	CCPRTaskPendingCounter   = ccprTaskCounter.WithLabelValues("pending")
	CCPRTaskRunningCounter   = ccprTaskCounter.WithLabelValues("running")
	CCPRTaskCompletedCounter = ccprTaskCounter.WithLabelValues("completed")
	CCPRTaskErrorCounter     = ccprTaskCounter.WithLabelValues("error")
	CCPRTaskCanceledCounter  = ccprTaskCounter.WithLabelValues("canceled")
)

// ============================================================================
// CCPR Iteration Counters
// ============================================================================

var (
	ccprIterationCounter          = ccprMetrics.counterVec("iteration_total", "Total number of CCPR iterations by status.", "status")
	CCPRIterationStartedCounter   = ccprIterationCounter.WithLabelValues("started")
	CCPRIterationCompletedCounter = ccprIterationCounter.WithLabelValues("completed")
	CCPRIterationErrorCounter     = ccprIterationCounter.WithLabelValues("error")
)

// ============================================================================
// CCPR Object Processing Counters
// ============================================================================

var (
	ccprObjectCounter          = ccprMetrics.counterVec("object_total", "Total number of objects processed by type and operation.", "type", "operation")
	CCPRDataInsertCounter      = ccprObjectCounter.WithLabelValues("data", "insert")
	CCPRDataDeleteCounter      = ccprObjectCounter.WithLabelValues("data", "delete")
	CCPRTombstoneInsertCounter = ccprObjectCounter.WithLabelValues("tombstone", "insert")
	CCPRTombstoneDeleteCounter = ccprObjectCounter.WithLabelValues("tombstone", "delete")

	ccprObjectBytesCounter      = ccprMetrics.counterVec("object_bytes_total", "Total bytes of objects processed.", "type")
	CCPRObjectReadBytesCounter  = ccprObjectBytesCounter.WithLabelValues("read")
	CCPRObjectWriteBytesCounter = ccprObjectBytesCounter.WithLabelValues("write")
)

// ============================================================================
// CCPR Job Counters
// ============================================================================

var (
	ccprJobCounter                      = ccprMetrics.counterVec("job_total", "Total number of jobs by type and status.", "type", "status")
	CCPRFilterObjectJobCompletedCounter = ccprJobCounter.WithLabelValues("filter_object", "completed")
	CCPRFilterObjectJobErrorCounter     = ccprJobCounter.WithLabelValues("filter_object", "error")
	CCPRGetChunkJobCompletedCounter     = ccprJobCounter.WithLabelValues("get_chunk", "completed")
	CCPRGetChunkJobErrorCounter         = ccprJobCounter.WithLabelValues("get_chunk", "error")
	CCPRWriteObjectJobCompletedCounter  = ccprJobCounter.WithLabelValues("write_object", "completed")
	CCPRWriteObjectJobErrorCounter      = ccprJobCounter.WithLabelValues("write_object", "error")
	CCPRGetMetaJobCompletedCounter      = ccprJobCounter.WithLabelValues("get_meta", "completed")
	CCPRGetMetaJobErrorCounter          = ccprJobCounter.WithLabelValues("get_meta", "error")
)

// ============================================================================
// CCPR Error and Retry Counters
// ============================================================================

var (
	ccprErrorCounter             = ccprMetrics.counterVec("error_total", "Total number of errors by type.", "type")
	CCPRRetryableErrorCounter    = ccprErrorCounter.WithLabelValues("retryable")
	CCPRNonRetryableErrorCounter = ccprErrorCounter.WithLabelValues("non_retryable")
	CCPRTimeoutErrorCounter      = ccprErrorCounter.WithLabelValues("timeout")
	CCPRNetworkErrorCounter      = ccprErrorCounter.WithLabelValues("network")

	CCPRRetryCounter = ccprMetrics.counter("retry_total", "Total number of retries.")
)

// ============================================================================
// CCPR DDL Counters
// ============================================================================

var (
	ccprDDLCounter       = ccprMetrics.counterVec("ddl_total", "Total number of DDL operations by type.", "type")
	CCPRDDLCreateCounter = ccprDDLCounter.WithLabelValues("create")
	CCPRDDLAlterCounter  = ccprDDLCounter.WithLabelValues("alter")
	CCPRDDLDropCounter   = ccprDDLCounter.WithLabelValues("drop")
)

// ============================================================================
// CCPR Duration Histograms
// ============================================================================

var (
	ccprIterationDurationHistogram = ccprMetrics.histogramVec(
		"iteration_duration_seconds", "Bucketed histogram of iteration duration.",
		getDurationBuckets(), "step",
	)
	CCPRIterationTotalDurationHistogram      = ccprIterationDurationHistogram.WithLabelValues("total")
	CCPRIterationInitDurationHistogram       = ccprIterationDurationHistogram.WithLabelValues("init")
	CCPRIterationDDLDurationHistogram        = ccprIterationDurationHistogram.WithLabelValues("ddl")
	CCPRIterationSnapshotDurationHistogram   = ccprIterationDurationHistogram.WithLabelValues("snapshot")
	CCPRIterationObjectListDurationHistogram = ccprIterationDurationHistogram.WithLabelValues("object_list")
	CCPRIterationApplyDurationHistogram      = ccprIterationDurationHistogram.WithLabelValues("apply")
	CCPRIterationCommitDurationHistogram     = ccprIterationDurationHistogram.WithLabelValues("commit")
)

var (
	ccprJobDurationHistogram = ccprMetrics.histogramVec(
		"job_duration_seconds", "Bucketed histogram of job duration by type.",
		getDurationBuckets(), "type",
	)
	CCPRFilterObjectJobDurationHistogram = ccprJobDurationHistogram.WithLabelValues("filter_object")
	CCPRGetChunkJobDurationHistogram     = ccprJobDurationHistogram.WithLabelValues("get_chunk")
	CCPRWriteObjectJobDurationHistogram  = ccprJobDurationHistogram.WithLabelValues("write_object")
	CCPRGetMetaJobDurationHistogram      = ccprJobDurationHistogram.WithLabelValues("get_meta")
)

var (
	CCPRObjectSizeBytesHistogram = ccprMetrics.histogram(
		"object_size_bytes", "Bucketed histogram of object sizes in bytes.",
		prometheus.ExponentialBuckets(1024, 2.0, 20),
	) // 1KB to 1GB

	CCPRChunkSizeBytesHistogram = ccprMetrics.histogram(
		"chunk_size_bytes", "Bucketed histogram of chunk sizes in bytes.",
		prometheus.ExponentialBuckets(1024, 2.0, 20),
	) // 1KB to 1GB
)

// ============================================================================
// CCPR Queue Size Gauges
// ============================================================================

var (
	ccprQueueSizeGauge             = ccprMetrics.gaugeVec("queue_size", "Current size of CCPR queues.", "type")
	CCPRFilterObjectQueueSizeGauge = ccprQueueSizeGauge.WithLabelValues("filter_object")
	CCPRGetChunkQueueSizeGauge     = ccprQueueSizeGauge.WithLabelValues("get_chunk")
	CCPRWriteObjectQueueSizeGauge  = ccprQueueSizeGauge.WithLabelValues("write_object")
	CCPRPublicationQueueSizeGauge  = ccprQueueSizeGauge.WithLabelValues("publication")
)

// ============================================================================
// CCPR Running Gauges
// ============================================================================

var (
	ccprRunningGauge                 = ccprMetrics.gaugeVec("running", "Current number of running jobs/tasks.", "type")
	CCPRRunningTasksGauge            = ccprRunningGauge.WithLabelValues("tasks")
	CCPRRunningIterationsGauge       = ccprRunningGauge.WithLabelValues("iterations")
	CCPRRunningFilterObjectJobsGauge = ccprRunningGauge.WithLabelValues("filter_object_jobs")
	CCPRRunningGetChunkJobsGauge     = ccprRunningGauge.WithLabelValues("get_chunk_jobs")
	CCPRRunningWriteObjectJobsGauge  = ccprRunningGauge.WithLabelValues("write_object_jobs")
)

// ============================================================================
// CCPR AObject Map Gauge
// ============================================================================

var (
	CCPRAObjectMapSizeGauge = ccprMetrics.gauge("aobject_map_size", "Current size of AObject mapping table.")
)

// ============================================================================
// CCPR Snapshot Metrics
// ============================================================================

var (
	ccprSnapshotCounter        = ccprMetrics.counterVec("snapshot_total", "Total number of snapshot operations.", "operation")
	CCPRSnapshotCreateCounter  = ccprSnapshotCounter.WithLabelValues("create")
	CCPRSnapshotWaitCounter    = ccprSnapshotCounter.WithLabelValues("wait")
	CCPRSnapshotCleanupCounter = ccprSnapshotCounter.WithLabelValues("cleanup")
)

// ============================================================================
// CCPR GC Metrics
// ============================================================================

var (
	CCPRGCRunCounter = ccprMetrics.counter("gc_run_total", "Total number of GC runs.")

	CCPRGCDurationHistogram = ccprMetrics.histogram("gc_duration_seconds", "Bucketed histogram of GC duration.", getDurationBuckets())
)

// ============================================================================
// CCPR Sync Protection Metrics
// ============================================================================

var (
	ccprSyncProtectionCounter           = ccprMetrics.counterVec("sync_protection_total", "Total number of sync protection operations.", "operation")
	CCPRSyncProtectionRegisterCounter   = ccprSyncProtectionCounter.WithLabelValues("register")
	CCPRSyncProtectionRenewCounter      = ccprSyncProtectionCounter.WithLabelValues("renew")
	CCPRSyncProtectionUnregisterCounter = ccprSyncProtectionCounter.WithLabelValues("unregister")
	CCPRSyncProtectionExpiredCounter    = ccprSyncProtectionCounter.WithLabelValues("expired")
)

// ============================================================================
// CCPR Memory Pool Metrics
// ============================================================================

var (
	// Memory allocation gauges - current memory usage by type
	ccprMemoryGauge                 = ccprMetrics.gaugeVec("memory_bytes", "Current memory usage in bytes by type.", "type")
	CCPRMemoryObjectContentGauge    = ccprMemoryGauge.WithLabelValues("object_content")
	CCPRMemoryDecompressBufferGauge = ccprMemoryGauge.WithLabelValues("decompress_buffer")
	CCPRMemorySortIndexGauge        = ccprMemoryGauge.WithLabelValues("sort_index")
	CCPRMemoryRowOffsetMapGauge     = ccprMemoryGauge.WithLabelValues("row_offset_map")
	CCPRMemoryTotalGauge            = ccprMemoryGauge.WithLabelValues("total")

	// Memory allocation counters - total allocations
	ccprMemoryAllocCounter                 = ccprMetrics.counterVec("memory_alloc_total", "Total number of memory allocations by type.", "type")
	CCPRMemoryAllocObjectContentCounter    = ccprMemoryAllocCounter.WithLabelValues("object_content")
	CCPRMemoryAllocDecompressBufferCounter = ccprMemoryAllocCounter.WithLabelValues("decompress_buffer")
	CCPRMemoryAllocSortIndexCounter        = ccprMemoryAllocCounter.WithLabelValues("sort_index")
	CCPRMemoryAllocRowOffsetMapCounter     = ccprMemoryAllocCounter.WithLabelValues("row_offset_map")

	// Memory allocation bytes counters - total bytes allocated
	ccprMemoryAllocBytesCounter                 = ccprMetrics.counterVec("memory_alloc_bytes_total", "Total bytes allocated by type.", "type")
	CCPRMemoryAllocBytesObjectContentCounter    = ccprMemoryAllocBytesCounter.WithLabelValues("object_content")
	CCPRMemoryAllocBytesDecompressBufferCounter = ccprMemoryAllocBytesCounter.WithLabelValues("decompress_buffer")
	CCPRMemoryAllocBytesSortIndexCounter        = ccprMemoryAllocBytesCounter.WithLabelValues("sort_index")
	CCPRMemoryAllocBytesRowOffsetMapCounter     = ccprMemoryAllocBytesCounter.WithLabelValues("row_offset_map")

	// Memory free counters
	ccprMemoryFreeCounter                 = ccprMetrics.counterVec("memory_free_total", "Total number of memory frees by type.", "type")
	CCPRMemoryFreeObjectContentCounter    = ccprMemoryFreeCounter.WithLabelValues("object_content")
	CCPRMemoryFreeDecompressBufferCounter = ccprMemoryFreeCounter.WithLabelValues("decompress_buffer")
	CCPRMemoryFreeSortIndexCounter        = ccprMemoryFreeCounter.WithLabelValues("sort_index")
	CCPRMemoryFreeRowOffsetMapCounter     = ccprMemoryFreeCounter.WithLabelValues("row_offset_map")

	// Memory pool hit/miss counters for sync.Pool
	ccprPoolCounter                    = ccprMetrics.counterVec("pool_total", "Total number of pool operations by type and result.", "type", "result")
	CCPRPoolGetChunkJobHitCounter      = ccprPoolCounter.WithLabelValues("get_chunk_job", "hit")
	CCPRPoolGetChunkJobMissCounter     = ccprPoolCounter.WithLabelValues("get_chunk_job", "miss")
	CCPRPoolWriteObjectJobHitCounter   = ccprPoolCounter.WithLabelValues("write_object_job", "hit")
	CCPRPoolWriteObjectJobMissCounter  = ccprPoolCounter.WithLabelValues("write_object_job", "miss")
	CCPRPoolFilterObjectJobHitCounter  = ccprPoolCounter.WithLabelValues("filter_object_job", "hit")
	CCPRPoolFilterObjectJobMissCounter = ccprPoolCounter.WithLabelValues("filter_object_job", "miss")
	CCPRPoolAObjectMappingHitCounter   = ccprPoolCounter.WithLabelValues("aobject_mapping", "hit")
	CCPRPoolAObjectMappingMissCounter  = ccprPoolCounter.WithLabelValues("aobject_mapping", "miss")

	// Memory allocation size histogram
	CCPRMemoryAllocSizeHistogram = ccprMetrics.histogramVec(
		"memory_alloc_size_bytes", "Bucketed histogram of memory allocation sizes.",
		prometheus.ExponentialBuckets(1024, 2.0, 24), "type",
	) // 1KB to 16GB

	// Memory wait time histogram (when memory limit is reached)
	CCPRMemoryWaitDurationHistogram = ccprMetrics.histogram(
		"memory_wait_duration_seconds", "Bucketed histogram of memory wait duration when limit is reached.",
		getDurationBuckets(),
	)

	// Memory limit gauge
	CCPRMemoryLimitGauge = ccprMetrics.gauge("memory_limit_bytes", "Configured memory limit in bytes.")

	// Replication lag gauge
	CCPRReplicationLagGauge = ccprMetrics.gaugeVec(
		"replication_lag_seconds", "Replication lag in seconds between upstream and downstream.",
		"task_id",
	)
)
