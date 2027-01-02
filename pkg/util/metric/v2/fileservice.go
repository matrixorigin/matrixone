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

const fsMetrics subsystem = "fs"

var (
	FSSlowReadLogsSuppressed = fsMetrics.counterVec(
		"slow_read_logs_suppressed_total", "Detailed slow S3 read events suppressed by the process log rate limit.",
		"class",
	)
	sharedDecodeCounter     = fsMetrics.counterVec("shared_decode_total", "Scoped decompression sharing outcomes.", "type")
	SharedDecodeConversions = sharedDecodeCounter.WithLabelValues("conversion")
	SharedDecodeLeaders     = sharedDecodeCounter.WithLabelValues("leader")
	SharedDecodeReuses      = sharedDecodeCounter.WithLabelValues("reuse")
	SharedDecodeAdmission   = sharedDecodeCounter.WithLabelValues("bypass_admission")
	SharedDecodeTimeout     = sharedDecodeCounter.WithLabelValues("bypass_timeout")
	SharedDecodeAbandoned   = sharedDecodeCounter.WithLabelValues("bypass_abandoned")
	SharedDecodeClosed      = sharedDecodeCounter.WithLabelValues("closed")
	SharedDecodeActive      = fsMetrics.gauge("shared_decode_active", "Live decoded-read generations, including cleanup.")
	SharedDecodeReserved    = fsMetrics.gauge(
		"shared_decode_reserved_bytes", "Addressable backing bytes reserved for active decoded-read sharing.",
	)
)

var (
	fsReadCounter          = fsMetrics.counterVec("read_total", "Total number of read count.", "type")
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
	s3IOBytesHistogram = fsMetrics.histogramVec(
		"s3_io_bytes", "Bucketed histogram of s3 io bytes.",
		prometheus.ExponentialBuckets(1, 2.0, 10), "type",
	)
	S3WriteIOBytesHistogram = s3IOBytesHistogram.WithLabelValues("write")
	S3ReadIOBytesHistogram  = s3IOBytesHistogram.WithLabelValues("read")

	s3ConnDurationHistogram = fsMetrics.histogramVec(
		"s3_conn_duration_seconds", "Bucketed histogram of s3 get conn duration.",
		getDurationBuckets(), "type",
	)
	S3GetConnDurationHistogram          = s3ConnDurationHistogram.WithLabelValues("get-conn")
	S3GotFirstResponseDurationHistogram = s3ConnDurationHistogram.WithLabelValues("got-first-response")
	S3DNSResolveDurationHistogram       = s3ConnDurationHistogram.WithLabelValues("dns-resolve")
	S3ConnectDurationHistogram          = s3ConnDurationHistogram.WithLabelValues("connect")
	S3TLSHandshakeDurationHistogram     = s3ConnDurationHistogram.WithLabelValues("tls-handshake")

	localIOBytesHistogram = fsMetrics.histogramVec(
		"local_io_bytes", "Bucketed histogram of local io bytes.",
		prometheus.ExponentialBuckets(1, 2.0, 10), "type",
	)
	LocalWriteIOBytesHistogram = localIOBytesHistogram.WithLabelValues("write")
	LocalReadIOBytesHistogram  = localIOBytesHistogram.WithLabelValues("read")
)

var (
	ioMergerCounter         = fsMetrics.counterVec("io_merger_counter", "io merger counter", "type")
	IOMergerCounterInitiate = ioMergerCounter.WithLabelValues("initiate")
	IOMergerCounterWait     = ioMergerCounter.WithLabelValues("wait")

	ioMergerDuration         = fsMetrics.histogramVec("io_merger_duration_seconds", "io merger duration seconds", getDurationBuckets(), "type")
	IOMergerDurationInitiate = ioMergerDuration.WithLabelValues("initiate")
	IOMergerDurationWait     = ioMergerDuration.WithLabelValues("wait")
)

var (
	fsReadWriteDuration             = fsMetrics.histogramVec("read_write_duration", "read write duration", getDurationBuckets(), "type")
	FSReadDurationReadVectorCache   = fsReadWriteDuration.WithLabelValues("read-vector-cache")
	FSReadDurationUpdateVectorCache = fsReadWriteDuration.WithLabelValues("update-vector-cache")
	FSReadDurationReadMemoryCache   = fsReadWriteDuration.WithLabelValues("read-memory-cache")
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
	fsMultipartInitCounter = fsMetrics.counterVec(
		"multipart_init_total", "Total number of multipart initialization lifecycle events.",
		"event",
	)
	FSMultipartInitAttemptCounter   = fsMultipartInitCounter.WithLabelValues("attempt")
	FSMultipartInitAmbiguousCounter = fsMultipartInitCounter.WithLabelValues("ambiguous")
	FSMultipartInitRecoveredCounter = fsMultipartInitCounter.WithLabelValues("recovered")
	FSMultipartInitCleanupCounter   = fsMultipartInitCounter.WithLabelValues("cleanup")
)

var (
	FSObjectStorageOperations = fsMetrics.gaugeVec(
		"object_storage_operations", "object storage operations",
		"name",
		"op",
	)
)

var (
	fsCacheBytes = fsMetrics.gaugeVec("cache_bytes", "Total bytes of fs cache.", "component", "type")
)

var (
	fsCachePressureCounter = fsMetrics.counterVec("cache_pressure_total", "Total number of fs cache pressure events.", "component", "event")

	FSCachePressureTriggerCounter     = fsCachePressureCounter.WithLabelValues("rss", "trigger")
	FSCachePressureMemoryEvictCounter = fsCachePressureCounter.WithLabelValues("memory", "evict")
	FSCachePressureMetaEvictCounter   = fsCachePressureCounter.WithLabelValues("meta", "evict")
	FSCachePressureMemorySkipCounter  = fsCachePressureCounter.WithLabelValues("memory", "admission-skip")
	FSCachePressureMetaSkipCounter    = fsCachePressureCounter.WithLabelValues("meta", "admission-skip")
)

var (
	fsCachePressureEvictDuration = fsMetrics.histogramVec(
		"cache_pressure_evict_duration_seconds", "Bucketed histogram of fs cache pressure eviction duration.",
		getDurationBuckets(), "component",
	)

	FSCachePressureMemoryEvictDuration = fsCachePressureEvictDuration.WithLabelValues("memory")
	FSCachePressureMetaEvictDuration   = fsCachePressureEvictDuration.WithLabelValues("meta")
)

// GetFsCacheBytesGauge return inuse, cap Gauge metric
// {typ} should be [mem, disk, meta]
func GetFsCacheBytesGauge(name, typ string) (inuse prometheus.Gauge, capacity prometheus.Gauge) {
	var component string
	if name == "" {
		component = typ
	} else {
		component = name + "-" + typ
	}
	return fsCacheBytes.WithLabelValues(component, "inuse"),
		fsCacheBytes.WithLabelValues(component, "cap")
}

var (
	FSHTTPTraceCounter = fsMetrics.counterVec("http_trace", "http trace statistics", "op")
)

// S3 connection pool state metrics
// Tracks the current number of active (in-use) HTTP connections
var (
	// S3ConnActiveGauge tracks the current number of active S3 HTTP connections
	// Active connections are connections currently being used for HTTP requests
	S3ConnActiveGauge = fsMetrics.gauge("s3_conn_active", "Current number of active S3 HTTP connections (connections currently in use)")
)

// Disk cache metrics
var (
	// FSDiskCacheEvictCounter tracks the number of disk cache evictions
	// Evictions occur when cache capacity is exceeded and old entries are removed
	FSDiskCacheEvictCounter = fsMetrics.counter("disk_cache_evict_total", "Total number of disk cache evictions")

	// FSDiskCacheErrorCounter tracks the number of disk cache errors
	// Errors include file I/O failures, permission issues, etc.
	FSDiskCacheErrorCounter = fsMetrics.counter("disk_cache_error_total", "Total number of disk cache errors")

	// FSDiskCacheDownloadReadCounter counts the reads of objects being downloaded to the
	// disk cache, by how each was served: from bytes already written, after waiting
	// for them, or by a range read after a timed-out or declined wait.
	FSDiskCacheDownloadReadCounter = fsMetrics.counterVec(
		"disk_cache_download_read_total", "Total number of reads of objects being downloaded to the disk cache, by outcome",
		"type",
	)
	FSDiskCacheDownloadReadWrittenCounter  = FSDiskCacheDownloadReadCounter.WithLabelValues("written")
	FSDiskCacheDownloadReadWaitedCounter   = FSDiskCacheDownloadReadCounter.WithLabelValues("waited")
	FSDiskCacheDownloadReadTimedOutCounter = FSDiskCacheDownloadReadCounter.WithLabelValues("timed-out")
	FSDiskCacheDownloadReadDeclinedCounter = FSDiskCacheDownloadReadCounter.WithLabelValues("declined")

	// FSDiskCacheDownloadDeclinedBytesCounter counts the bytes that reads of objects being
	// downloaded fetch again from object storage instead of waiting for the download.
	FSDiskCacheDownloadDeclinedBytesCounter = fsMetrics.counter(
		"disk_cache_download_declined_bytes_total", "Total bytes read from object storage by reads that did not wait for the download of their object",
	)

	// FSDiskCacheAsyncUpdateDroppedCounter tracks optional cache fills that are
	// dropped when the bounded asynchronous queue cannot admit more work.
	FSDiskCacheAsyncUpdateDroppedCounter = fsMetrics.counter(
		"disk_cache_async_update_dropped_total", "Total number of disk cache async updates dropped by admission control",
	)

	// FSDiskCacheAsyncCallbackPanicCounter tracks callback panics contained at
	// the disk-cache-owned async goroutine boundary.
	FSDiskCacheAsyncCallbackPanicCounter = fsMetrics.counter(
		"disk_cache_async_callback_panic_total", "Total number of panics contained in disk cache async callbacks",
	)
)
