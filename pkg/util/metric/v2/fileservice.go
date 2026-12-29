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
	sharedDecodeCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "mo", Subsystem: "fs", Name: "shared_decode_total", Help: "Scoped decompression sharing outcomes.",
	}, []string{"type"})
	SharedDecodeConversions = sharedDecodeCounter.WithLabelValues("conversion")
	SharedDecodeLeaders     = sharedDecodeCounter.WithLabelValues("leader")
	SharedDecodeReuses      = sharedDecodeCounter.WithLabelValues("reuse")
	SharedDecodeAdmission   = sharedDecodeCounter.WithLabelValues("bypass_admission")
	SharedDecodeTimeout     = sharedDecodeCounter.WithLabelValues("bypass_timeout")
	SharedDecodeAbandoned   = sharedDecodeCounter.WithLabelValues("bypass_abandoned")
	SharedDecodeClosed      = sharedDecodeCounter.WithLabelValues("closed")
	SharedDecodeActive      = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "mo", Subsystem: "fs", Name: "shared_decode_active", Help: "Live decoded-read generations, including cleanup."})
	SharedDecodeReserved    = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "mo", Subsystem: "fs", Name: "shared_decode_reserved_bytes", Help: "Backing bytes reserved for active decoded-read sharing."})
)

var (
	fsReadCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "read_total",
			Help:      "Total number of read count.",
		}, []string{"type"})
	FSReadS3Counter        = fsReadCounter.WithLabelValues("s3")
	FSReadLocalCounter     = fsReadCounter.WithLabelValues("local")
	FSReadHitMemCounter    = fsReadCounter.WithLabelValues("hit-mem")
	FSReadHitDiskCounter   = fsReadCounter.WithLabelValues("hit-disk")
	FSReadHitRemoteCounter = fsReadCounter.WithLabelValues("hit-remote")
	FSReadHitMetaCounter   = fsReadCounter.WithLabelValues("hit-meta")
	FSReadReadMemCounter   = fsReadCounter.WithLabelValues("read-mem")
	FSReadReadDiskCounter  = fsReadCounter.WithLabelValues("read-disk")
	FSReadReadMetaCounter  = fsReadCounter.WithLabelValues("read-meta")
)

var (
	s3IOBytesHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "s3_io_bytes",
			Help:      "Bucketed histogram of s3 io bytes.",
			Buckets:   prometheus.ExponentialBuckets(1, 2.0, 10),
		}, []string{"type"})
	S3WriteIOBytesHistogram = s3IOBytesHistogram.WithLabelValues("write")
	S3ReadIOBytesHistogram  = s3IOBytesHistogram.WithLabelValues("read")

	s3ConnDurationHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "s3_conn_duration_seconds",
			Help:      "Bucketed histogram of s3 get conn duration.",
			Buckets:   getDurationBuckets(),
		}, []string{"type"})
	S3GetConnDurationHistogram          = s3ConnDurationHistogram.WithLabelValues("get-conn")
	S3GotFirstResponseDurationHistogram = s3ConnDurationHistogram.WithLabelValues("got-first-response")
	S3DNSResolveDurationHistogram       = s3ConnDurationHistogram.WithLabelValues("dns-resolve")
	S3ConnectDurationHistogram          = s3ConnDurationHistogram.WithLabelValues("connect")
	S3TLSHandshakeDurationHistogram     = s3ConnDurationHistogram.WithLabelValues("tls-handshake")

	localIOBytesHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "local_io_bytes",
			Help:      "Bucketed histogram of local io bytes.",
			Buckets:   prometheus.ExponentialBuckets(1, 2.0, 10),
		}, []string{"type"})
	LocalWriteIOBytesHistogram = localIOBytesHistogram.WithLabelValues("write")
	LocalReadIOBytesHistogram  = localIOBytesHistogram.WithLabelValues("read")
)

var (
	ioMergerCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "io_merger_counter",
			Help:      "io merger counter",
		},
		[]string{"type"},
	)
	IOMergerCounterInitiate = ioMergerCounter.WithLabelValues("initiate")
	IOMergerCounterWait     = ioMergerCounter.WithLabelValues("wait")

	ioMergerDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "io_merger_duration_seconds",
			Help:      "io merger duration seconds",
			Buckets:   getDurationBuckets(),
		}, []string{"type"})
	IOMergerDurationInitiate = ioMergerDuration.WithLabelValues("initiate")
	IOMergerDurationWait     = ioMergerDuration.WithLabelValues("wait")
)

var (
	fsReadWriteDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "read_write_duration",
			Help:      "read write duration",
			Buckets:   getDurationBuckets(),
		},
		[]string{"type"},
	)
	FSReadDurationReadVectorCache   = fsReadWriteDuration.WithLabelValues("read-vector-cache")
	FSReadDurationUpdateVectorCache = fsReadWriteDuration.WithLabelValues("update-vector-cache")
	FSReadDurationUpdateMemoryCache = fsReadWriteDuration.WithLabelValues("update-memory-cache")
	FSReadDurationReadDiskCache     = fsReadWriteDuration.WithLabelValues("read-disk-cache")
	FSReadDurationUpdateDiskCache   = fsReadWriteDuration.WithLabelValues("update-disk-cache")
	FSReadDurationReadRemoteCache   = fsReadWriteDuration.WithLabelValues("read-remote-cache")
	FSReadDurationGetReader         = fsReadWriteDuration.WithLabelValues("get-reader")
	FSReadDurationGetContent        = fsReadWriteDuration.WithLabelValues("get-content")
	FSReadDurationGetEntryData      = fsReadWriteDuration.WithLabelValues("get-entry-data")
	FSReadDurationWriteToWriter     = fsReadWriteDuration.WithLabelValues("write-to-writer")
	FSReadDurationSetCachedData     = fsReadWriteDuration.WithLabelValues("set-cached-data")
	FSReadDurationDiskCacheSetFile  = fsReadWriteDuration.WithLabelValues("disk-cache-set-file")
	FSReadDurationList              = fsReadWriteDuration.WithLabelValues("list")
	FSReadDurationStat              = fsReadWriteDuration.WithLabelValues("stat")
	FSReadDurationIOReadAll         = fsReadWriteDuration.WithLabelValues("io-read-all")

	FSWriteDurationWrite = fsReadWriteDuration.WithLabelValues("write")

	// S3FS Read internal phase metrics
	FSReadDurationTotal    = fsReadWriteDuration.WithLabelValues("s3fs-read-total")
	FSReadDurationIOMerger = fsReadWriteDuration.WithLabelValues("s3fs-read-io-merger")
	FSReadDurationS3Read   = fsReadWriteDuration.WithLabelValues("s3fs-read-s3")

	// S3FS Write internal phase metrics
	FSWriteDurationExists       = fsReadWriteDuration.WithLabelValues("s3fs-write-exists")
	FSWriteDurationStorage      = fsReadWriteDuration.WithLabelValues("s3fs-write-storage")
	FSWriteDurationDiskCacheSet = fsReadWriteDuration.WithLabelValues("s3fs-write-disk-cache-setfile")
)

var (
	fsMultipartInitCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "multipart_init_total",
			Help:      "Total number of multipart initialization lifecycle events.",
		}, []string{"event"})
	FSMultipartInitAttemptCounter   = fsMultipartInitCounter.WithLabelValues("attempt")
	FSMultipartInitAmbiguousCounter = fsMultipartInitCounter.WithLabelValues("ambiguous")
	FSMultipartInitRecoveredCounter = fsMultipartInitCounter.WithLabelValues("recovered")
	FSMultipartInitCleanupCounter   = fsMultipartInitCounter.WithLabelValues("cleanup")
)

var (
	FSObjectStorageOperations = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "object_storage_operations",
			Help:      "object storage operations",
		},
		[]string{
			"name",
			"op",
		},
	)

	// FSObjectStorageRequestsGauge is the requests of the object storage servers running
	// and waiting for room, by class.
	FSObjectStorageRequestsGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "object_storage_requests",
			Help:      "Object-storage requests running and waiting for room, by class",
		}, []string{"class", "state"})
	FSObjectStorageRequestsForegroundRunning = FSObjectStorageRequestsGauge.WithLabelValues("foreground", "running")
	FSObjectStorageRequestsForegroundWaiting = FSObjectStorageRequestsGauge.WithLabelValues("foreground", "waiting")
	FSObjectStorageRequestsBackgroundRunning = FSObjectStorageRequestsGauge.WithLabelValues("background", "running")
	FSObjectStorageRequestsBackgroundWaiting = FSObjectStorageRequestsGauge.WithLabelValues("background", "waiting")

	// FSObjectStorageRoom is the room of the object storage server of each file service.
	FSObjectStorageRoom = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "object_storage_room",
			Help:      "Requests the object storage server of a file service runs at once",
		}, []string{"name"})

	// FSObjectStorageMemoryGauge is the memory each object storage server holds, by class.
	FSObjectStorageMemoryGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "object_storage_memory_bytes",
			Help:      "Memory each object storage server holds, by class",
		}, []string{"name", "class"})
)

var (
	fsCacheBytes = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "cache_bytes",
			Help:      "Total bytes of fs cache.",
		}, []string{"service", "component", "type"})
	fsCacheAllocatorArenas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs_cache",
			Name:      "allocator_arenas",
			Help:      "Number of jemalloc arenas contributing to an fs cache component.",
		}, []string{"service", "component"})
)

var (
	fsCachePressureCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "cache_pressure_total",
			Help:      "Total number of fs cache pressure events.",
		}, []string{"component", "event"})

	FSCachePressureTriggerCounter     = fsCachePressureCounter.WithLabelValues("rss", "trigger")
	FSCachePressureMemoryEvictCounter = fsCachePressureCounter.WithLabelValues("memory", "evict")
	FSCachePressureMetaEvictCounter   = fsCachePressureCounter.WithLabelValues("meta", "evict")
	FSCachePressureMemorySkipCounter  = fsCachePressureCounter.WithLabelValues("memory", "admission-skip")
	FSCachePressureMetaSkipCounter    = fsCachePressureCounter.WithLabelValues("meta", "admission-skip")
)

var (
	fsCachePressureEvictDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "cache_pressure_evict_duration_seconds",
			Help:      "Bucketed histogram of fs cache pressure eviction duration.",
			Buckets:   getDurationBuckets(),
		}, []string{"component"})

	FSCachePressureMemoryEvictDuration = fsCachePressureEvictDuration.WithLabelValues("memory")
	FSCachePressureMetaEvictDuration   = fsCachePressureEvictDuration.WithLabelValues("meta")
)

// GetFsCacheBytesGauge returns physical in-use and capacity gauges.
// {typ} should be [mem, disk, meta].
func GetFsCacheBytesGauge(name, typ string) (inuse prometheus.Gauge, capacity prometheus.Gauge) {
	return GetFsCacheBytesGaugeWithScope("", name, typ)
}

// GetFsCacheBytesGaugeWithScope returns physical in-use and capacity gauges
// for one service. scope is empty for callers that do not have a service
// identity, such as standalone tools and unit tests.
func GetFsCacheBytesGaugeWithScope(scope, name, typ string) (inuse prometheus.Gauge, capacity prometheus.Gauge) {
	return getFsCacheBytesGauge(scope, name, typ, "inuse"),
		getFsCacheBytesGauge(scope, name, typ, "cap")
}

// GetFsCacheLogicalBytesGauge returns the logical payload gauge for a cache.
// Physical cache capacity and admission are exposed through GetFsCacheBytesGauge.
func GetFsCacheLogicalBytesGauge(name, typ string) prometheus.Gauge {
	return GetFsCacheLogicalBytesGaugeWithScope("", name, typ)
}

// GetFsCacheLogicalBytesGaugeWithScope returns the logical payload gauge for
// one service cache.
func GetFsCacheLogicalBytesGaugeWithScope(scope, name, typ string) prometheus.Gauge {
	return getFsCacheBytesGauge(scope, name, typ, "logical")
}

// GetFsCacheBackingOverheadBytesGauge returns capacity retained by the cache
// but not used by its logical payload. It includes allocator size-class
// rounding and any caller-supplied slice capacity beyond the payload length.
func GetFsCacheBackingOverheadBytesGauge(name, typ string) prometheus.Gauge {
	return GetFsCacheBackingOverheadBytesGaugeWithScope("", name, typ)
}

// GetFsCacheBackingOverheadBytesGaugeWithScope returns the bytes retained by
// one service cache beyond its logical payload.
func GetFsCacheBackingOverheadBytesGaugeWithScope(scope, name, typ string) prometheus.Gauge {
	return getFsCacheBytesGauge(scope, name, typ, "backing-overhead")
}

// FsCacheAllocatorStatsGauges expose allocator state for one cache component.
// Allocated is the allocator's size-class-rounded live payload; Fragmentation
// is Active-Allocated and therefore excludes caller-visible slice rounding,
// which is reported separately by backing-overhead.
type FsCacheAllocatorStatsGauges struct {
	Arenas        prometheus.Gauge
	Allocated     prometheus.Gauge
	Active        prometheus.Gauge
	Fragmentation prometheus.Gauge
	Metadata      prometheus.Gauge
	Resident      prometheus.Gauge
	Mapped        prometheus.Gauge
	Retained      prometheus.Gauge
	Dirty         prometheus.Gauge
	Muzzy         prometheus.Gauge
}

// GetFsCacheAllocatorStatsGauges returns allocator gauges for a cache. The
// values describe only the cache's dedicated allocator arena.
func GetFsCacheAllocatorStatsGauges(name, typ string) FsCacheAllocatorStatsGauges {
	return GetFsCacheAllocatorStatsGaugesWithScope("", name, typ)
}

// GetFsCacheAllocatorStatsGaugesWithScope returns allocator gauges for one
// cache in one service.
func GetFsCacheAllocatorStatsGaugesWithScope(scope, name, typ string) FsCacheAllocatorStatsGauges {
	component := fsCacheComponent(name, typ)
	return FsCacheAllocatorStatsGauges{
		Arenas:        fsCacheAllocatorArenas.WithLabelValues(scope, component),
		Allocated:     getFsCacheBytesGauge(scope, name, typ, "allocator-allocated"),
		Active:        getFsCacheBytesGauge(scope, name, typ, "allocator-active"),
		Fragmentation: getFsCacheBytesGauge(scope, name, typ, "allocator-fragmentation"),
		Metadata:      getFsCacheBytesGauge(scope, name, typ, "allocator-metadata"),
		Resident:      getFsCacheBytesGauge(scope, name, typ, "allocator-resident"),
		Mapped:        getFsCacheBytesGauge(scope, name, typ, "allocator-mapped"),
		Retained:      getFsCacheBytesGauge(scope, name, typ, "allocator-retained"),
		Dirty:         getFsCacheBytesGauge(scope, name, typ, "allocator-dirty"),
		Muzzy:         getFsCacheBytesGauge(scope, name, typ, "allocator-muzzy"),
	}
}

func getFsCacheBytesGauge(scope, name, typ, metricType string) prometheus.Gauge {
	return fsCacheBytes.WithLabelValues(scope, fsCacheComponent(name, typ), metricType)
}

func fsCacheComponent(name, typ string) string {
	var component string
	if name == "" {
		component = typ
	} else {
		component = name + "-" + typ
	}
	return component
}

var (
	FSHTTPTraceCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "http_trace",
			Help:      "http trace statistics",
		},
		[]string{
			"op",
		},
	)
)

// S3 connection pool state metrics
// Tracks the current number of active (in-use) HTTP connections
var (
	// S3ConnActiveGauge tracks the current number of active S3 HTTP connections
	// Active connections are connections currently being used for HTTP requests
	S3ConnActiveGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "s3_conn_active",
			Help:      "Current number of active S3 HTTP connections (connections currently in use)",
		},
	)
)

// Disk cache metrics
var (
	// FSDiskCacheEvictCounter tracks the number of disk cache evictions
	// Evictions occur when cache capacity is exceeded and old entries are removed
	FSDiskCacheEvictCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "disk_cache_evict_total",
			Help:      "Total number of disk cache evictions",
		},
	)

	// FSDiskCacheErrorCounter tracks the number of disk cache errors
	// Errors include file I/O failures, permission issues, etc.
	FSDiskCacheErrorCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "disk_cache_error_total",
			Help:      "Total number of disk cache errors",
		},
	)

	// FSDiskCacheDownloadReadCounter counts the reads of objects being downloaded to the
	// disk cache, by how each was served: from bytes already written, after waiting
	// for them, or by a read of its own after the download stopped or the wait expired.
	FSDiskCacheDownloadReadCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "disk_cache_download_read_total",
			Help:      "Total number of reads of objects being downloaded to the disk cache, by outcome",
		}, []string{"type"})
	FSDiskCacheDownloadReadWrittenCounter  = FSDiskCacheDownloadReadCounter.WithLabelValues("written")
	FSDiskCacheDownloadReadWaitedCounter   = FSDiskCacheDownloadReadCounter.WithLabelValues("waited")
	FSDiskCacheDownloadReadStoppedCounter  = FSDiskCacheDownloadReadCounter.WithLabelValues("stopped")
	FSDiskCacheDownloadReadTimedOutCounter = FSDiskCacheDownloadReadCounter.WithLabelValues("timed-out")

	// FSPrefetchReadCounter counts the reads that download whole objects themselves: no
	// prefetch had the object, or a prefetch worker took it and had not started its
	// download.
	FSPrefetchReadCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "prefetch_read_total",
			Help:      "Reads of whole objects by what they found of the object's prefetch",
		}, []string{"state"})
	FSPrefetchReadOwnDownloadCounter = FSPrefetchReadCounter.WithLabelValues("own")
	FSPrefetchReadOwnRunningCounter  = FSPrefetchReadCounter.WithLabelValues("own_running")

	// FSPrefetchObjectCounter counts the object prefetches by what became of them: queued;
	// merged into one queued; skipped as cached or downloading; downloaded; failed;
	// missed, as a read reached the object first and read its
	// ranges; ended, as the reads they were for ended; dropped, as the queue was full.
	FSPrefetchObjectCounter = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "prefetch_object_total",
			Help:      "Object prefetches by what became of them",
		}, []string{"result"})
	FSPrefetchQueuedCounter     = FSPrefetchObjectCounter.WithLabelValues("queued")
	FSPrefetchMergedCounter     = FSPrefetchObjectCounter.WithLabelValues("merged")
	FSPrefetchCachedCounter     = FSPrefetchObjectCounter.WithLabelValues("cached")
	FSPrefetchDownloadedCounter = FSPrefetchObjectCounter.WithLabelValues("downloaded")
	FSPrefetchFailedCounter     = FSPrefetchObjectCounter.WithLabelValues("failed")
	FSPrefetchMissedCounter     = FSPrefetchObjectCounter.WithLabelValues("missed")
	FSPrefetchEndedCounter      = FSPrefetchObjectCounter.WithLabelValues("ended")
	FSPrefetchDroppedCounter    = FSPrefetchObjectCounter.WithLabelValues("dropped")

	// FSPrefetchObjectWaitingGauge is the prefetch objects of runs waiting for their
	// resources, by what they wait for: a slot of their prefetch or room of the object
	// storage server.
	FSPrefetchObjectWaitingGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "prefetch_object_waiting",
			Help:      "Prefetch objects of runs waiting for their resources, by what they wait for",
		}, []string{"for"})
	FSPrefetchObjectWaitingSlot = FSPrefetchObjectWaitingGauge.WithLabelValues("slot")
	FSPrefetchObjectWaitingRoom = FSPrefetchObjectWaitingGauge.WithLabelValues("room")

	// FSPrefetchObjectWaitDuration is how long the prefetch objects of runs waited for their
	// resources, each wait, however it ended.
	FSPrefetchObjectWaitDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "prefetch_object_wait_duration_seconds",
			Help:      "Time prefetch objects of runs waited for their resources, each wait",
			Buckets:   getDurationBuckets(),
		})

	// FSDiskCachePublisherGauge is the publications of the cache publishers, by state:
	// queued, or waiting for room in the queue.
	FSDiskCachePublisherGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "disk_cache_publisher_publications",
			Help:      "Publications of the cache publishers, queued or waiting for room in the queue",
		}, []string{"state"})
	FSDiskCachePublisherQueued  = FSDiskCachePublisherGauge.WithLabelValues("queued")
	FSDiskCachePublisherWaiting = FSDiskCachePublisherGauge.WithLabelValues("waiting")

	// FSDiskCachePublisherWaitDuration is how long each submission waited for room in the
	// queue of its cache's publisher, however the wait ended.
	FSDiskCachePublisherWaitDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "fs",
			Name:      "disk_cache_publisher_wait_duration_seconds",
			Help:      "Time submissions waited for room in the queue of a cache publisher",
			Buckets:   getDurationBuckets(),
		})
)

var (
	FSFillBodyFirstByte = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "mo", Subsystem: "fs", Name: "fill_body_first_byte_seconds",
		Help: "Time from receiving range response headers to the first body bytes.", Buckets: getDurationBuckets(),
	})
	FSFillBodyGap = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "mo", Subsystem: "fs", Name: "fill_body_gap_seconds",
		Help: "Time between successive body progress events of a range attempt.", Buckets: getDurationBuckets(),
	})
	FSFillWaiterDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "mo", Subsystem: "fs", Name: "fill_waiter_duration_seconds",
		Help: "Time from requesting unavailable shared fill bytes until satisfaction, cancellation, or failure.", Buckets: getDurationBuckets(),
	})
	FSFillWaiters = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "mo", Subsystem: "fs", Name: "fill_waiters",
		Help: "Readers currently waiting for shared fill bytes.",
	})
	FSFillRecovery = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "mo", Subsystem: "fs", Name: "fill_recovery_total",
		Help: "Shared range stalls by trigger and recovery outcome.",
	}, []string{"reason", "result"})
	FSFillAttempts = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "mo", Subsystem: "fs", Name: "fill_attempts",
		Help: "Open attempts per recoverable buffered fill.", Buckets: []float64{1, 2, 3, 4, 6, 8, 16, 32, 64, 128, 130},
	})
	FSFillCloseDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "mo", Subsystem: "fs", Name: "fill_close_duration_seconds",
		Help: "Time to close a stalled range body after its canceled read returns.", Buckets: getDurationBuckets(),
	})
)
