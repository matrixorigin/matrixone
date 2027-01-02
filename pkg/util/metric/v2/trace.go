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

import "github.com/prometheus/client_golang/prometheus"

// trace.go observe motrace, mometric those packages' behavior

func initTraceMetrics() {
	registry.MustRegister(SlowLockDiagnosticsSuppressedCounter)
	registry.MustRegister(traceCollectorDurationHistogram)
	registry.MustRegister(traceCollectorSignalTotal)
	registry.MustRegister(traceCollectorDiscardCounter)
	registry.MustRegister(traceCollectorCollectHungCounter)
	registry.MustRegister(traceCollectorDiscardItemCounter)
	registry.MustRegister(traceCollectorStatusCounter)
	registry.MustRegister(traceCollectorQueueLength)
	registry.MustRegister(traceNegativeCUCounter)
	registry.MustRegister(traceETLMergeCounter)
	registry.MustRegister(traceMOLoggerExportDataHistogram)
	registry.MustRegister(traceCheckStorageUsageCounter)
	registry.MustRegister(traceMOLoggerErrorCounter)
	registry.MustRegister(traceMOLoggerBufferActionCounter)
	registry.MustRegister(traceMOLoggerAggrCounter)
	registry.MustRegister(traceMOLoggerLogToLongCounter)
	registry.MustRegister(traceCollectorContentQueueLength)
}

const traceMetrics subsystem = "trace"

var (
	SlowLockDiagnosticsSuppressedCounter = traceMetrics.counter(
		"slow_lock_diagnostics_suppressed_total", "Terminal slow locking read diagnostics suppressed by the CN rate budget.",
	)

	traceCollectorDurationHistogram = traceMetrics.histogramVec(
		"collector_duration_seconds", "Bucketed histogram of trace collector duration.",
		[]float64{0.001, 0.05, 0.5, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20, 40, 60, 80}, "type",
	)
	TraceCollectorCollectDurationHistogram              = traceCollectorDurationHistogram.WithLabelValues("collect")
	TraceCollectorConsumeDurationHistogram              = traceCollectorDurationHistogram.WithLabelValues("consume")
	TraceCollectorConsumeDelayDurationHistogram         = traceCollectorDurationHistogram.WithLabelValues("consume_delay")
	TraceCollectorGenerateAwareDurationHistogram        = traceCollectorDurationHistogram.WithLabelValues("generate_awake")
	TraceCollectorGenerateAwareDiscardDurationHistogram = traceCollectorDurationHistogram.WithLabelValues("generate_awake_discard")
	TraceCollectorGenerateDelayDurationHistogram        = traceCollectorDurationHistogram.WithLabelValues("generate_delay")
	TraceCollectorGenerateDurationHistogram             = traceCollectorDurationHistogram.WithLabelValues("generate")
	TraceCollectorGenerateDiscardDurationHistogram      = traceCollectorDurationHistogram.WithLabelValues("generate_discard")
	TraceCollectorExportDurationHistogram               = traceCollectorDurationHistogram.WithLabelValues("export")

	traceCollectorSignalTotal = traceMetrics.counterVec("collector_signal_total", "Count of collector act signal", "type", "reason")

	traceCollectorDiscardCounter = traceMetrics.counterVec(
		"collector_discard_total", "Count of trace collector discard wait-generate total.",
		"type",
	)

	traceCollectorCollectHungCounter = traceMetrics.counterVec(
		"collector_collect_hung_total", "Count of trace collector hung collect total",
		"type", "reason",
	)

	traceCollectorDiscardItemCounter = traceMetrics.counterVec(
		"collector_discard_item_total", "Count of trace collector discard item total.",
		"type",
	)

	traceCollectorStatusCounter   = traceMetrics.counterVec("collector_status_total", "Count of trace collector discard total.", "type")
	TraceCollectorDisposedCounter = traceCollectorStatusCounter.WithLabelValues("disposed")
	TraceCollectorTimeoutCounter  = traceCollectorStatusCounter.WithLabelValues("timeout")
	TraceCollectorEmptyCounter    = traceCollectorStatusCounter.WithLabelValues("empty")

	traceCollectorQueueLength         = traceMetrics.gaugeVec("collector_queue_length", "The itmes that mologger collector queue hold.", "type")
	TraceCollectorMoLoggerQueueLength = traceCollectorQueueLength.WithLabelValues("mologger")
	TraceCollectorMetricQueueLength   = traceCollectorQueueLength.WithLabelValues("metric")
	TraceCollectorContentQueueLength  = traceCollectorQueueLength.WithLabelValues("content")
	TraceCollectorExportQueueLength   = traceCollectorQueueLength.WithLabelValues("export")
	TraceCollectorWritingQueueLength  = traceCollectorQueueLength.WithLabelValues("writing")

	traceCollectorContentQueueLength = traceMetrics.counterVec(
		"collector_content_queue_length", "Count of mologger collector consume 'content' instance",
		"type",
	)
	TraceCollectorContentQueueLengthMetric = traceCollectorContentQueueLength.WithLabelValues("metric")

	traceNegativeCUCounter = traceMetrics.counterVec("negative_cu_total", "Count of negative cu to backend", "type")

	traceETLMergeCounter        = traceMetrics.counterVec("etl_merge_total", "Count of background task ETLMerge", "type")
	TraceETLMergeJobCounter     = traceETLMergeCounter.WithLabelValues("job")
	TraceETLMergeSuccessCounter = traceETLMergeCounter.WithLabelValues("success")
	// TraceETLMergeExistCounter record already exist, against delete failed.
	TraceETLMergeExistCounter        = traceETLMergeCounter.WithLabelValues("exist")
	TraceETLMergeExistFailedCounter  = traceETLMergeCounter.WithLabelValues("exist_failed")
	TraceETLMergeOpenFailedCounter   = traceETLMergeCounter.WithLabelValues("open_failed")
	TraceETLMergeReadFailedCounter   = traceETLMergeCounter.WithLabelValues("read_failed")
	TraceETLMergeWriteFailedCounter  = traceETLMergeCounter.WithLabelValues("write_failed")
	TraceETLMergeDeleteFailedCounter = traceETLMergeCounter.WithLabelValues("delete_failed")

	traceMOLoggerExportDataHistogram = traceMetrics.histogramVec(
		"mologger_export_data_bytes", "Bucketed histogram of mo_logger exec sql bytes, or write bytes.",
		prometheus.ExponentialBuckets(1<<20, 1.35, 20), "type",
	)
	TraceMOLoggerExportSqlHistogram = traceMOLoggerExportDataHistogram.WithLabelValues("sql")
	TraceMOLoggerExportCsvHistogram = traceMOLoggerExportDataHistogram.WithLabelValues("csv")

	traceCheckStorageUsageCounter = traceMetrics.counterVec("check_storage_usage_total", "Count of cron_task MetricStorageUsage.", "type")

	traceMOLoggerErrorCounter          = traceMetrics.counterVec("mologger_error_total", "Count of mologger error", "type")
	TraceMOLoggerErrorWriteItemCounter = traceMOLoggerErrorCounter.WithLabelValues("write_item")
	TraceMOLoggerErrorFlushCounter     = traceMOLoggerErrorCounter.WithLabelValues("flush")
	TraceMOLoggerErrorConnDBCounter    = traceMOLoggerErrorCounter.WithLabelValues("conn_db")
	TraceMOLoggerErrorPingDBCounter    = traceMOLoggerErrorCounter.WithLabelValues("ping_db")

	traceMOLoggerBufferActionCounter = traceMetrics.counterVec(
		"mologger_buffer_action_total", "Count of mologger metric used buffer count",
		"type",
	)
	TraceMOLoggerBufferMetricAlloc      = traceMOLoggerBufferActionCounter.WithLabelValues("metric_alloc")
	TraceMOLoggerBufferContentAlloc     = traceMOLoggerBufferActionCounter.WithLabelValues("content_alloc")
	TraceMOLoggerBufferMetricFree       = traceMOLoggerBufferActionCounter.WithLabelValues("metric_free")
	TraceMOLoggerBufferNoCallback       = traceMOLoggerBufferActionCounter.WithLabelValues("no_callback")
	TraceMOLoggerBufferCallback         = traceMOLoggerBufferActionCounter.WithLabelValues("callback")
	TraceMOLoggerBufferSetCallBack      = traceMOLoggerBufferActionCounter.WithLabelValues("set_callback")
	TraceMOLoggerBufferSetCallBackNil   = traceMOLoggerBufferActionCounter.WithLabelValues("set_callback_nil")
	TraceMOLoggerBufferCallbackSet      = traceMOLoggerBufferActionCounter.WithLabelValues("callback_set")
	TraceMOLoggerBufferCallbackSetNil   = traceMOLoggerBufferActionCounter.WithLabelValues("callback_set_nil")
	TraceMOLoggerBufferLoopWriteSQL     = traceMOLoggerBufferActionCounter.WithLabelValues("loop_write_sql")
	TraceMOLoggerBufferLoopBackOff      = traceMOLoggerBufferActionCounter.WithLabelValues("loop_backoff")
	TraceMOLoggerBufferWriteSQL         = traceMOLoggerBufferActionCounter.WithLabelValues("write_sql")
	TraceMOLoggerBufferWriteCSV         = traceMOLoggerBufferActionCounter.WithLabelValues("write_csv")
	TraceMOLoggerBufferWriteFailed      = traceMOLoggerBufferActionCounter.WithLabelValues("write_failed")
	TraceMOLoggerBufferReactWrite       = traceMOLoggerBufferActionCounter.WithLabelValues("react_write")
	TraceMOLoggerBufferReactWriteFailed = traceMOLoggerBufferActionCounter.WithLabelValues("react_write_failed")

	traceMOLoggerAggrCounter = traceMetrics.counterVec("mologger_aggr_total", "Count of mologger aggr records.", "type")

	// need alert
	traceMOLoggerLogToLongCounter  = traceMetrics.counterVec("mologger_log_too_long_total", "Count of mologger catch log too long", "type")
	TraceMOLoggerLogMessageTooLong = traceMOLoggerLogToLongCounter.WithLabelValues("message")
	TraceMOLoggerLogExtraTooLong   = traceMOLoggerLogToLongCounter.WithLabelValues("extra")
)

func GetTraceCollectorSignalTotal(typ, reason string) prometheus.Counter {
	return traceCollectorSignalTotal.WithLabelValues(typ, reason)
}

func GetTraceNegativeCUCounter(typ string) prometheus.Counter {
	return traceNegativeCUCounter.WithLabelValues(typ)
}

// GetTraceCollectorDiscardCounter count wait-generate discard.
func GetTraceCollectorDiscardCounter(typ string) prometheus.Counter {
	return traceCollectorDiscardCounter.WithLabelValues(typ)
}

func GetTraceCheckStorageUsageAllCounter() prometheus.Counter {
	return traceCheckStorageUsageCounter.WithLabelValues("all")
}
func GetTraceCheckStorageUsageNewCounter() prometheus.Counter {
	return traceCheckStorageUsageCounter.WithLabelValues("new")
}
func GetTraceCheckStorageUsageNewIncCounter() prometheus.Counter {
	return traceCheckStorageUsageCounter.WithLabelValues("inc")
}

func GetTraceCollectorDiscardItemCounter(typ string) prometheus.Counter {
	return traceCollectorDiscardItemCounter.WithLabelValues(typ)
}

func GetTraceCollectorCollectHungCounter(typ string, reason string) prometheus.Counter {
	return traceCollectorCollectHungCounter.WithLabelValues(typ, reason)
}

func GetTraceCollectorMOLoggerQueueLength() prometheus.Gauge {
	return TraceCollectorMoLoggerQueueLength
}

func GetTraceMOLoggerAggrCounter(typ string) prometheus.Counter {
	return traceMOLoggerAggrCounter.WithLabelValues(typ)
}

func GetTraceCollectorContentQueueLength(typ string) prometheus.Counter {
	return traceCollectorContentQueueLength.WithLabelValues(typ)
}
