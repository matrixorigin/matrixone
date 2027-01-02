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

const gcMetrics subsystem = "gc"

var (
	// GC execution counters
	gcExecutionCounter = gcMetrics.counterVec("execution_total", "Total number of GC executions.", "type", "status")

	GCCheckpointExecutionCounter      = gcExecutionCounter.WithLabelValues("checkpoint", "success")
	GCCheckpointExecutionErrorCounter = gcExecutionCounter.WithLabelValues("checkpoint", "error")
	GCMergeExecutionCounter           = gcExecutionCounter.WithLabelValues("merge", "success")
	GCMergeExecutionErrorCounter      = gcExecutionCounter.WithLabelValues("merge", "error")
	GCSnapshotExecutionCounter        = gcExecutionCounter.WithLabelValues("snapshot", "success")
	GCSnapshotExecutionErrorCounter   = gcExecutionCounter.WithLabelValues("snapshot", "error")

	// GC file deletion counters
	gcFileDeletionCounter = gcMetrics.counterVec("file_deletion_total", "Total number of files deleted by GC.", "type", "reason")

	GCDataFileDeletionCounter       = gcFileDeletionCounter.WithLabelValues("data", "expired")
	GCCheckpointFileDeletionCounter = gcFileDeletionCounter.WithLabelValues("checkpoint", "merged")
	GCMetaFileDeletionCounter       = gcFileDeletionCounter.WithLabelValues("meta", "stale")
	GCSnapshotFileDeletionCounter   = gcFileDeletionCounter.WithLabelValues("snapshot", "stale")

	// GC execution duration statistics
	gcDurationHistogram = gcMetrics.histogramVec(
		"duration_seconds", "Bucketed histogram of GC execution duration.",
		getDurationBuckets(), "type", "phase",
	)

	// Checkpoint GC phases
	GCCheckpointScanDurationHistogram   = gcDurationHistogram.WithLabelValues("checkpoint", "scan")
	GCCheckpointFilterDurationHistogram = gcDurationHistogram.WithLabelValues("checkpoint", "filter")
	GCCheckpointDeleteDurationHistogram = gcDurationHistogram.WithLabelValues("checkpoint", "delete")
	GCCheckpointTotalDurationHistogram  = gcDurationHistogram.WithLabelValues("checkpoint", "total")

	// Merge GC phases
	GCMergeCollectDurationHistogram = gcDurationHistogram.WithLabelValues("merge", "collect")
	GCMergeWriteDurationHistogram   = gcDurationHistogram.WithLabelValues("merge", "write")
	GCMergeTotalDurationHistogram   = gcDurationHistogram.WithLabelValues("merge", "total")
	GCMergeTableDurationHistogram   = gcDurationHistogram.WithLabelValues("merge", "table")

	// Snapshot GC phases
	GCSnapshotScanDurationHistogram    = gcDurationHistogram.WithLabelValues("snapshot", "scan")
	GCSnapshotCollectDurationHistogram = gcDurationHistogram.WithLabelValues("snapshot", "collect")
	GCSnapshotDeleteDurationHistogram  = gcDurationHistogram.WithLabelValues("snapshot", "delete")
	GCSnapshotTotalDurationHistogram   = gcDurationHistogram.WithLabelValues("snapshot", "total")

	// GC object statistics
	gcObjectCounter = gcMetrics.counterVec("object_total", "Total number of objects processed by GC.", "type", "action")

	GCObjectScannedCounter   = gcObjectCounter.WithLabelValues("object", "scanned")
	GCObjectDeletedCounter   = gcObjectCounter.WithLabelValues("object", "deleted")
	GCObjectProtectedCounter = gcObjectCounter.WithLabelValues("object", "protected")
	GCObjectSkippedCounter   = gcObjectCounter.WithLabelValues("object", "skipped")

	// GC table statistics
	gcTableCounter = gcMetrics.counterVec("table_total", "Total number of tables processed by GC.", "type", "action")

	GCTableScannedCounter   = gcTableCounter.WithLabelValues("table", "scanned")
	GCTableProtectedCounter = gcTableCounter.WithLabelValues("table", "protected")

	// GC memory usage statistics
	gcMemoryGauge = gcMetrics.gaugeVec("memory_bytes", "Memory usage of GC operations.", "type")

	GCMemoryBufferGauge  = gcMemoryGauge.WithLabelValues("buffer")
	GCMemoryObjectsGauge = gcMemoryGauge.WithLabelValues("objects")

	// GC queue statistics
	gcQueueGauge = gcMetrics.gaugeVec("queue_size", "Size of GC queues.", "type")

	GCQueuePendingGauge    = gcQueueGauge.WithLabelValues("pending")
	GCQueueProcessingGauge = gcQueueGauge.WithLabelValues("processing")
	GCQueueCompletedGauge  = gcQueueGauge.WithLabelValues("completed")

	// GC error statistics
	gcErrorCounter = gcMetrics.counterVec("error_total", "Total number of GC errors.", "type", "error")

	GCErrorIOErrorCounter = gcErrorCounter.WithLabelValues("file", "io_error")

	// GC checkpoint statistics
	gcCheckpointCounter = gcMetrics.counterVec("checkpoint_total", "Total number of checkpoints processed by GC.", "action")

	GCCheckpointMergedCounter  = gcCheckpointCounter.WithLabelValues("merged")
	GCCheckpointDeletedCounter = gcCheckpointCounter.WithLabelValues("deleted")

	// GC checkpoint row statistics
	gcCheckpointRowCounter = gcMetrics.counterVec("checkpoint_rows_total", "Total number of checkpoint rows processed by GC.", "type")

	GCCheckpointRowsMergedCounter  = gcCheckpointRowCounter.WithLabelValues("merged")
	GCCheckpointRowsScannedCounter = gcCheckpointRowCounter.WithLabelValues("scanned")
)

func initGCMetrics() {
	registry.MustRegister(gcExecutionCounter)
	registry.MustRegister(gcFileDeletionCounter)
	registry.MustRegister(gcDurationHistogram)
	registry.MustRegister(gcObjectCounter)
	registry.MustRegister(gcTableCounter)
	registry.MustRegister(gcMemoryGauge)
	registry.MustRegister(gcQueueGauge)
	registry.MustRegister(gcErrorCounter)
	registry.MustRegister(gcCheckpointCounter)
	registry.MustRegister(gcCheckpointRowCounter)
}
