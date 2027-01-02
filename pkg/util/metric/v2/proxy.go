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

const proxyMetrics subsystem = "proxy"

var (
	proxyConnectCounter           = proxyMetrics.counterVec("connect_counter", "Total number of proxy connection events.", "type")
	ProxyConnectAcceptedCounter   = proxyConnectCounter.WithLabelValues("accepted")
	ProxyConnectClosedCounter     = proxyConnectCounter.WithLabelValues("closed")
	ProxyConnectSuccessCounter    = proxyConnectCounter.WithLabelValues("success")
	ProxyConnectCacheHitCounter   = proxyConnectCounter.WithLabelValues("cache-hit")
	ProxyConnectRouteFailCounter  = proxyConnectCounter.WithLabelValues("route-fail")
	ProxyConnectCommonFailCounter = proxyConnectCounter.WithLabelValues("common-fail")
	ProxyConnectRetryCounter      = proxyConnectCounter.WithLabelValues("retry")
	ProxyConnectSelectCounter     = proxyConnectCounter.WithLabelValues("select")
	ProxyConnectRejectCounter     = proxyConnectCounter.WithLabelValues("reject")
	// ProxyConnectCNHealthTripCounter counts how many times a CN server's
	// health breaker tripped (was marked temporarily unhealthy).
	ProxyConnectCNHealthTripCounter = proxyConnectCounter.WithLabelValues("cn-health-trip")
	// ProxyConnectCNHealthRetripCounter counts re-trips, i.e. a half-open
	// probe failed and the CN was put back into cooldown with a longer backoff.
	ProxyConnectCNHealthRetripCounter = proxyConnectCounter.WithLabelValues("cn-health-retrip")
	// ProxyConnectCNHealthProbeCounter counts half-open probe connections
	// handed out to a recovering CN server.
	ProxyConnectCNHealthProbeCounter = proxyConnectCounter.WithLabelValues("cn-health-probe")
	// ProxyConnectCNAllBusyCounter counts route attempts that fast-failed
	// because every candidate CN server was temporarily unhealthy.
	ProxyConnectCNAllBusyCounter = proxyConnectCounter.WithLabelValues("cn-all-busy")

	// Current connections can decrease, so keep this out of the Counter family.
	ProxyConnectionsCurrentGauge = proxyMetrics.gauge("connections_current", "Current number of active proxy client connections.")

	proxyDisconnectCounter       = proxyMetrics.counterVec("disconnect_counter", "Count of proxy disconnect with server or client", "type")
	ProxyServerDisconnectCounter = proxyDisconnectCounter.WithLabelValues("server")
	ProxyClientDisconnectCounter = proxyDisconnectCounter.WithLabelValues("client")

	proxyTransferCounter        = proxyMetrics.counterVec("connection_transfer_counter", "Count of proxy transfer connections", "type")
	ProxyTransferSuccessCounter = proxyTransferCounter.WithLabelValues("success")
	ProxyTransferFailCounter    = proxyTransferCounter.WithLabelValues("fail")
	ProxyTransferAbortCounter   = proxyTransferCounter.WithLabelValues("abort")

	ProxyTransferDurationHistogram = proxyMetrics.histogram(
		"connection_transfer_duration", "Histogram of proxy transfer connections duration",
		prometheus.ExponentialBuckets(0.00001, 2.0, 20),
	)

	ProxyDrainCounter = proxyMetrics.counter("drain_counter", "Count of proxy drain CN servers")

	ProxyAvailableBackendServerNumGauge = proxyMetrics.gaugeVec(
		"available_backend_server_num", "Count of available backend servers",
		"account",
	)

	ProxyTransferQueueSizeGauge = proxyMetrics.gauge("transfer_queue_size", "Size of proxy transfer queue")

	ProxyConnectionsNeedToTransferGauge = proxyMetrics.gauge("connections_need_to_transfer", "Proxy connections need to transfer")

	ProxyConnectionsTransferIntentGauge = proxyMetrics.gauge("connections_transfer_intent", "Proxy connections in transfer intent state")

	ProxyCNHealthCounter = proxyMetrics.counterVec("cn_health_total", "Total number of proxy CN health checker events.", "event")

	ProxyBackendHandshakeDurationHistogram = proxyMetrics.histogramVec(
		"backend_handshake_duration_seconds", "Bucketed histogram of proxy backend CN handshake duration.",
		getDurationBuckets(), "result",
	)

	ProxyBackendHandshakeInflightGauge = proxyMetrics.gauge(
		"backend_handshake_inflight", "Current number of proxy backend CN handshakes in flight.",
	)

	ProxyBackendHandshakeEventCounter = proxyMetrics.counterVec(
		"backend_handshake_event_total", "Total number of proxy backend handshake diagnostic events.",
		"event", "stage",
	)
)
