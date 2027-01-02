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

import "github.com/prometheus/client_golang/prometheus"

const pipelineMetrics subsystem = "pipeline"

var (
	PipelineServerDurationHistogram = pipelineMetrics.histogram(
		"server_duration_seconds", "Bucketed histogram of server processing duration seconds of pipeline.",
		getDurationBuckets(),
	)

	// Gauge (not Counter): "living" senders must Inc() on create and Dec() on close.
	// Counter only ever increases; calling .Desc() does not decrement (Desc is metric metadata).
	pipelineStreamGauge = pipelineMetrics.gaugeVec(
		"stream_connection", "Current number of stream connections to send messages to other CN (living senders).",
		"type",
	)
	PipelineMessageSenderGauge = pipelineStreamGauge.WithLabelValues("living")

	PipelineCleanupEventCounter = pipelineMetrics.counterVec("cleanup_event", "Total number of abnormal pipeline cleanup events.", "event")

	PipelineStreamTeardownCounter = pipelineMetrics.counterVec("stream_teardown_total", "Pipeline stream teardown outcomes by event.", "event")

	PipelineStreamLifecycleGauge = pipelineMetrics.gauge(
		"stream_lifecycle_active", "Current number of server-side FIN lifecycle registrations.",
	)

	PipelineStreamFinishDurationHistogram = pipelineMetrics.histogram(
		"stream_finish_duration_seconds", "FIN to FIN_ACK completion latency in seconds.",
		getDurationBuckets(),
	)

	PipelineRemoteReceiverWaitDurationHistogram = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "mo",
			Subsystem: "pipeline",
			Name:      "remote_receiver_wait_duration_seconds",
			Help:      "Remote receiver registration wait duration by terminal outcome.",
			// Registration is normally sub-millisecond but may legitimately
			// wait through scheduler or overload delays. This compact range
			// covers multi-minute lifecycle waits while avoiding the
			// repository-wide high-resolution duration buckets.
			Buckets: prometheus.ExponentialBuckets(0.000001, 4, 15),
		}, []string{"outcome"})
	PipelineRemoteReceiverWaitReadyHistogram            = PipelineRemoteReceiverWaitDurationHistogram.WithLabelValues("ready")
	PipelineRemoteReceiverWaitConnectionClosedHistogram = PipelineRemoteReceiverWaitDurationHistogram.WithLabelValues(
		"connection_closed",
	)
	PipelineRemoteReceiverWaitMessageCanceledHistogram = PipelineRemoteReceiverWaitDurationHistogram.WithLabelValues(
		"message_canceled",
	)
	PipelineRemoteReceiverWaitAlreadyAttachedHistogram = PipelineRemoteReceiverWaitDurationHistogram.WithLabelValues(
		"already_attached",
	)
	PipelineRemoteReceiverWaitAlreadyClosedHistogram = PipelineRemoteReceiverWaitDurationHistogram.WithLabelValues(
		"already_closed",
	)
	PipelineRemoteNotifyRetryCounter = pipelineMetrics.counter(
		"remote_notify_legacy_retry_total", "Total compatibility retries after a peer reports that a remote receiver is not registered yet.",
	)
)
