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

const memMetrics subsystem = "mem"

// MemObjectIOPooledSerialBytesGauge records Go-heap serialization capacity
// owned by parked object-writing arenas, excluding active writers.
var MemObjectIOPooledSerialBytesGauge = memMetrics.gauge(
	"objectio_pooled_serial_bytes", "Retained Go-heap serialization-buffer capacity in pooled object writers.",
)

var (
	memMPoolAllocatedSizeGauge = memMetrics.gaugeVec("mpool_allocated_size", "Size of mpool have allocated.", "type")

	MemTAEDefaultAllocatorGauge           = memMPoolAllocatedSizeGauge.WithLabelValues("tae_default")
	MemTAEMutableAllocatorGauge           = memMPoolAllocatedSizeGauge.WithLabelValues("tae_mutable")
	MemTAESmallAllocatorGauge             = memMPoolAllocatedSizeGauge.WithLabelValues("tae_small")
	MemTAEVectorPoolDefaultAllocatorGauge = memMPoolAllocatedSizeGauge.WithLabelValues("vectorpool_default")
	MemTAELogtailAllocatorGauge           = memMPoolAllocatedSizeGauge.WithLabelValues("tae_logtail")
	MemTAECheckpointAllocatorGauge        = memMPoolAllocatedSizeGauge.WithLabelValues("tae_checkpoint")
	MemTAEMergeAllocatorGauge             = memMPoolAllocatedSizeGauge.WithLabelValues("tae_merge")
	MemTAEWorkSpaceAllocatorGauge         = memMPoolAllocatedSizeGauge.WithLabelValues("tae_workspace")
	MemTAEDebugAllocatorGauge             = memMPoolAllocatedSizeGauge.WithLabelValues("tae_debug")
	MemGlobalStatsAllocatedGauge          = memMPoolAllocatedSizeGauge.WithLabelValues("global_stats_allocated")

	memMPoolHighWaterMarkGauge = memMetrics.gaugeVec("mpool_high_water_mark_size", "Size of high water mark mp have ever reached", "type")

	MemTAEDefaultHighWaterMarkGauge           = memMPoolHighWaterMarkGauge.WithLabelValues("tae_default_high_water_mark")
	MemTAEMutableHighWaterMarkGauge           = memMPoolHighWaterMarkGauge.WithLabelValues("tae_mutable_high_water_mark")
	MemTAESmallHighWaterMarkGauge             = memMPoolHighWaterMarkGauge.WithLabelValues("tae_small_high_water_mark")
	MemTAEVectorPoolDefaultHighWaterMarkGauge = memMPoolHighWaterMarkGauge.WithLabelValues("vectorpool_default_high_water_mark")
	MemTAELogtailHighWaterMarkGauge           = memMPoolHighWaterMarkGauge.WithLabelValues("tae_logtail_high_water_mark")
	MemTAECheckpointHighWaterMarkGauge        = memMPoolHighWaterMarkGauge.WithLabelValues("tae_checkpoint_high_water_mark")
	MemTAEMergeHighWaterMarkGauge             = memMPoolHighWaterMarkGauge.WithLabelValues("tae_merge_high_water_mark")
	MemTAEWorkSpaceHighWaterMarkGauge         = memMPoolHighWaterMarkGauge.WithLabelValues("tae_workspace_high_water_mark")
	MemTAEDebugHighWaterMarkGauge             = memMPoolHighWaterMarkGauge.WithLabelValues("tae_debug_high_water_mark")
	MemGlobalStatsHighWaterMarkGauge          = memMPoolHighWaterMarkGauge.WithLabelValues("global_stats_allocated_high_water_mark")
)

var (
	MemMPoolOnHeapOutstandingBytesGauge = memMetrics.gauge(
		"mpool_onheap_outstanding_bytes", "Go-heap-backed bytes still logically owned by MPool and awaiting Free.",
	)
	MemMPoolOnHeapOutstandingObjectsGauge = memMetrics.gauge(
		"mpool_onheap_outstanding_objects", "Go-heap-backed objects still logically owned by MPool and awaiting Free.",
	)
)

var (
	MemTotalCrossPoolFreeCounter = memMetrics.counter("cross_pool_free_total", "Total number of cross pool free")
)

var (
	MallocCounter = memMetrics.counterVec("malloc_counter", "malloc counter", "type")

	MallocGauge = memMetrics.gaugeVec("malloc_gauge", "malloc gauge", "type")

	OffHeapInuseGauge = memMetrics.gaugeVec(
		"offheap_inuse_bytes", "Current off-heap bytes allocated via C malloc/calloc/realloc; labeled by component (mpool, memory-cache, io, session, hashmap, default, etc.)",
		"type",
	)
)
