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

const rpcMetrics subsystem = "rpc"

var (
	RPCClientCreateCounter = rpcMetrics.counterVec("client_create_total", "Total number of morpc client created.", "name")

	rpcMessageCounter = rpcMetrics.counterVec("message_total", "Total number of morpc message transfer.", "name", "type")

	rpcBackendCreateCounter = rpcMetrics.counterVec("backend_create_total", "Total number of morpc backend created.", "name")

	rpcBackendClosedCounter = rpcMetrics.counterVec("backend_close_total", "Total number of morpc backend created.", "name")

	rpcBackendConnectCounter = rpcMetrics.counterVec("backend_connect_total", "Total number of morpc backend connect.", "name", "type")

	rpcNetworkBytesCounter = rpcMetrics.counterVec("network_bytes_total", "Total bytes of rpc network transfer.", "type")

	rpcGCChannelDropCounter = rpcMetrics.counterVec(
		"gc_channel_drop_total", "Total number of GC task requests dropped due to channel full.",
		"type",
	)

	rpcGCIdleBackendsCleanedCounter = rpcMetrics.counter(
		"gc_idle_backends_cleaned_total", "Total number of idle backends cleaned by GC idle loop.",
	)

	rpcGCInactiveProcessedCounter = rpcMetrics.counter(
		"gc_inactive_processed_total", "Total number of inactive backend cleanup requests processed.",
	)

	rpcGCCreateProcessedCounter = rpcMetrics.counter("gc_create_processed_total", "Total number of backend creation requests processed.")

	rpcBackendAutoCreateTimeoutCounter = rpcMetrics.counterVec(
		"backend_auto_create_timeout_total", "Total number of auto-create backend wait timeouts.",
		"name",
	)

	rpcBackendAutoCreateTimeoutEventCounter = rpcMetrics.counterVec(
		"backend_auto_create_timeout_event_total", "Total number of distinct backend-create states that caused one or more auto-create wait timeouts.",
		"name",
	)

	rpcBackendUnavailableCounter = rpcMetrics.counterVec(
		"backend_unavailable_total", "Total number of backend unavailable errors (pool has backends but all down).",
		"name",
	)

	rpcCircuitBreakerStateGauge = rpcMetrics.gaugeVec(
		"circuit_breaker_state", "Circuit breaker state (0=closed, 1=half-open, 2=open).",
		"name", "backend",
	)

	rpcCircuitBreakerTripsCounter = rpcMetrics.counterVec(
		"circuit_breaker_trips_total", "Total number of circuit breaker trips (closed -> open).",
		"name", "backend",
	)

	rpcBackendErrorCounter = rpcMetrics.counterVec(
		"backend_error_total", "Total number of classified morpc backend errors.",
		"name", "backend", "phase", "error_type",
	)

	lockserviceRemoteRPCErrorCounter = lockserviceMetrics.counterVec(
		"remote_rpc_error_total", "Total number of classified lockservice remote RPC errors.",
		"method", "error_type",
	)
)

var (
	rpcBackendPoolSizeGauge = rpcMetrics.gaugeVec("backend_pool_size", "Size of backend connection pool size.", "name")

	rpcSendingQueueSizeGauge = rpcMetrics.gaugeVec("sending_queue_size", "Size of sending queue size.", "name", "side")

	rpcSendingBatchSizeGauge = rpcMetrics.gaugeVec("sending_batch_size", "Size of sending batch size.", "name", "side")

	rpcServerSessionSizeGauge = rpcMetrics.gaugeVec("server_session_size", "Size of server sessions size.", "name")

	rpcServerStreamStateGauge = rpcMetrics.gaugeVec(
		"server_stream_state_size", "Current server-side stream sequence and fragment-cache entries.",
		"name", "type",
	)

	rpcGCRegisteredClientsGauge = rpcMetrics.gauge("gc_registered_clients_total", "Number of clients registered with the global GC manager.")

	rpcGCChannelQueueLengthGauge = rpcMetrics.gaugeVec("gc_channel_queue_length", "Current queue length of GC task channels.", "type")

	rpcBackendActiveRequestsGauge = rpcMetrics.gaugeVec(
		"backend_active_requests", "Current number of active requests (futures) per backend.",
		"name",
	)

	rpcBackendWriteQueueLengthGauge = rpcMetrics.gaugeVec(
		"backend_write_queue_length", "Current length of write queue (writeC channel) per backend.",
		"name",
	)

	rpcBackendBusyGauge = rpcMetrics.gaugeVec("backend_busy", "Whether backend is busy (1) or not (0).", "name")

	rpcClientActiveGauge = rpcMetrics.gaugeVec("client_active", "Current number of active RPC clients.", "name")
)

var (
	rpcBackendConnectDurationHistogram = rpcMetrics.histogramVec(
		"backend_connect_duration_seconds", "Bucketed histogram of write data into socket duration.",
		getDurationBuckets(), "name",
	)

	rpcWriteDurationHistogram = rpcMetrics.histogramVec(
		"write_duration_seconds", "Bucketed histogram of write data into socket duration.",
		getDurationBuckets(), "name", "side",
	)

	rpcWriteLatencyDurationHistogram = rpcMetrics.histogramVec(
		"write_latency_duration_seconds", "Bucketed histogram of write latency duration.",
		getDurationBuckets(), "name", "side",
	)

	rpcBackendDoneDurationHistogram = rpcMetrics.histogramVec(
		"backend_done_duration_seconds", "Bucketed histogram of request done duration.",
		getDurationBuckets(), "name",
	)
)

func NewRPCMessageSendCounterByName(name string) prometheus.Counter {
	return rpcMessageCounter.WithLabelValues(name, "send")
}

func NewRPCMessageReceiveCounterByName(name string) prometheus.Counter {
	return rpcMessageCounter.WithLabelValues(name, "receive")
}

func NewRPCBackendCreateCounterByName(name string) prometheus.Counter {
	return rpcBackendCreateCounter.WithLabelValues(name)
}

func NewRPCBackendCloseCounterByName(name string) prometheus.Counter {
	return rpcBackendClosedCounter.WithLabelValues(name)
}

func NewRPCBackendPoolSizeGaugeByName(name string) prometheus.Gauge {
	return rpcBackendPoolSizeGauge.WithLabelValues(name)
}

func NewRPCBackendConnectCounterByName(name string) prometheus.Counter {
	return rpcBackendConnectCounter.WithLabelValues(name, "total")
}

func NewRPCBackendConnectFailedCounterByName(name string) prometheus.Counter {
	return rpcBackendConnectCounter.WithLabelValues(name, "failed")
}

func NewRPCBackendSendingQueueSizeGaugeByName(name string) prometheus.Gauge {
	return rpcSendingQueueSizeGauge.WithLabelValues(name, "client")
}

func NewRPCServerSendingQueueSizeGaugeByName(name string) prometheus.Gauge {
	return rpcSendingQueueSizeGauge.WithLabelValues(name, "server")
}

func NewRPCBackendSendingBatchSizeGaugeByName(name string) prometheus.Gauge {
	return rpcSendingBatchSizeGauge.WithLabelValues(name, "client")
}

func NewRPCServerSendingBatchSizeGaugeByName(name string) prometheus.Gauge {
	return rpcSendingBatchSizeGauge.WithLabelValues(name, "server")
}

func NewRPCBackendWriteDurationHistogramByName(name string) prometheus.Observer {
	return rpcWriteDurationHistogram.WithLabelValues(name, "client")
}

func NewRPCServerWriteDurationHistogramByName(name string) prometheus.Observer {
	return rpcWriteDurationHistogram.WithLabelValues(name, "server")
}

func NewRPCBackendWriteLatencyDurationHistogramByName(name string) prometheus.Observer {
	return rpcWriteLatencyDurationHistogram.WithLabelValues(name, "client")
}

func NewRPCServerWriteLatencyDurationHistogramByName(name string) prometheus.Observer {
	return rpcWriteLatencyDurationHistogram.WithLabelValues(name, "server")
}

func NewRPCBackendConnectDurationHistogramByName(name string) prometheus.Observer {
	return rpcBackendConnectDurationHistogram.WithLabelValues(name)
}

func NewRPCBackendDoneDurationHistogramByName(name string) prometheus.Observer {
	return rpcBackendDoneDurationHistogram.WithLabelValues(name)
}

func NewRPCServerSessionSizeGaugeByName(name string) prometheus.Gauge {
	return rpcServerSessionSizeGauge.WithLabelValues(name)
}

func NewRPCServerStreamStateGaugeByName(name, stateType string) prometheus.Gauge {
	return rpcServerStreamStateGauge.WithLabelValues(name, stateType)
}

func NewRPCInputCounter() prometheus.Counter {
	return rpcNetworkBytesCounter.WithLabelValues("input")
}

func NewRPCOutputCounter() prometheus.Counter {
	return rpcNetworkBytesCounter.WithLabelValues("output")
}

func NewRPCGCChannelDropCounter(channelType string) prometheus.Counter {
	return rpcGCChannelDropCounter.WithLabelValues(channelType)
}

func GetRPCGCIdleBackendsCleanedCounter() prometheus.Counter {
	return rpcGCIdleBackendsCleanedCounter
}

func GetRPCGCInactiveProcessedCounter() prometheus.Counter {
	return rpcGCInactiveProcessedCounter
}

func NewRPCBackendAutoCreateTimeoutCounterByName(name string) prometheus.Counter {
	return rpcBackendAutoCreateTimeoutCounter.WithLabelValues(name)
}

func NewRPCBackendAutoCreateTimeoutEventCounterByName(name string) prometheus.Counter {
	return rpcBackendAutoCreateTimeoutEventCounter.WithLabelValues(name)
}

func NewRPCBackendUnavailableCounterByName(name string) prometheus.Counter {
	return rpcBackendUnavailableCounter.WithLabelValues(name)
}

func NewRPCCircuitBreakerStateGauge(name, backend string) prometheus.Gauge {
	return rpcCircuitBreakerStateGauge.WithLabelValues(name, backend)
}

func NewRPCCircuitBreakerTripsCounter(name, backend string) prometheus.Counter {
	return rpcCircuitBreakerTripsCounter.WithLabelValues(name, backend)
}

func NewRPCBackendErrorCounter(name, backend, phase, errorType string) prometheus.Counter {
	return rpcBackendErrorCounter.WithLabelValues(name, backend, phase, errorType)
}

func NewLockserviceRemoteRPCErrorCounter(method, errorType string) prometheus.Counter {
	return lockserviceRemoteRPCErrorCounter.WithLabelValues(method, errorType)
}

func GetRPCGCCreateProcessedCounter() prometheus.Counter {
	return rpcGCCreateProcessedCounter
}

func GetRPCGCRegisteredClientsGauge() prometheus.Gauge {
	return rpcGCRegisteredClientsGauge
}

func NewRPCGCChannelQueueLengthGauge(channelType string) prometheus.Gauge {
	return rpcGCChannelQueueLengthGauge.WithLabelValues(channelType)
}

func NewRPCBackendActiveRequestsGaugeByName(name string) prometheus.Gauge {
	return rpcBackendActiveRequestsGauge.WithLabelValues(name)
}

func NewRPCBackendWriteQueueLengthGaugeByName(name string) prometheus.Gauge {
	return rpcBackendWriteQueueLengthGauge.WithLabelValues(name)
}

func NewRPCBackendBusyGaugeByName(name string) prometheus.Gauge {
	return rpcBackendBusyGauge.WithLabelValues(name)
}

func NewRPCClientActiveGaugeByName(name string) prometheus.Gauge {
	return rpcClientActiveGauge.WithLabelValues(name)
}
