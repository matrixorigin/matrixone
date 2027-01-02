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

const logtailMetrics subsystem = "logtail"

var (
	LogtailLoadCheckpointCounter = logtailMetrics.counter("load_checkpoint_total", "Total number of load checkpoint handled.")

	logtailReceivedCounter            = logtailMetrics.counterVec("received_total", "Total number of received logtail.", "type")
	LogtailTotalReceivedCounter       = logtailReceivedCounter.WithLabelValues("total")
	LogtailSubscribeReceivedCounter   = logtailReceivedCounter.WithLabelValues("subscribe")
	LogtailUnsubscribeReceivedCounter = logtailReceivedCounter.WithLabelValues("unsubscribe")
	LogtailUpdateReceivedCounter      = logtailReceivedCounter.WithLabelValues("update")
	LogtailHeartbeatReceivedCounter   = logtailReceivedCounter.WithLabelValues("heartbeat")
)

var (
	logTailQueueSizeGauge        = logtailMetrics.gaugeVec("queue_size", "Size of logtail queue size.", "type")
	LogTailSendQueueSizeGauge    = logTailQueueSizeGauge.WithLabelValues("send")
	LogTailReceiveQueueSizeGauge = logTailQueueSizeGauge.WithLabelValues("receive")
	LogTailApplyQueueSizeGauge   = logTailQueueSizeGauge.WithLabelValues("apply")
)

var (
	LogTailBytesHistogram = logtailMetrics.histogram(
		"bytes", "Bucketed histogram of logtail log bytes.",
		prometheus.ExponentialBuckets(1, 2.0, 30),
	)

	logTailApplyDurationHistogram = logtailMetrics.histogramVec(
		"apply_duration_seconds", "Bucketed histogram of apply log tail into mem-table duration.",
		getDurationBuckets(), "step",
	)
	LogTailApplyDurationHistogram              = logTailApplyDurationHistogram.WithLabelValues("apply")
	LogTailApplyLatencyDurationHistogram       = logTailApplyDurationHistogram.WithLabelValues("apply-latency")
	LogTailApplyNotifyDurationHistogram        = logTailApplyDurationHistogram.WithLabelValues("apply-notify")
	LogTailApplyNotifyLatencyDurationHistogram = logTailApplyDurationHistogram.WithLabelValues("apply-notify-latency")

	logtailUpdatePartitionDurationHistogram = logtailMetrics.histogramVec(
		"update_partition_duration_seconds", "Bucketed histogram of partiton update duration.",
		getDurationBuckets(), "step",
	)
	LogtailUpdatePartitonEnqueueGlobalStatsDurationHistogram                       = logtailUpdatePartitionDurationHistogram.WithLabelValues("enqueue-global-stats")
	LogtailUpdatePartitonGetPartitionDurationHistogram                             = logtailUpdatePartitionDurationHistogram.WithLabelValues("get-partition")
	LogtailUpdatePartitonGetLockDurationHistogram                                  = logtailUpdatePartitionDurationHistogram.WithLabelValues("get-lock")
	LogtailUpdatePartitonGetCatalogDurationHistogram                               = logtailUpdatePartitionDurationHistogram.WithLabelValues("get-catalog")
	LogtailUpdatePartitonHandleCheckpointDurationHistogram                         = logtailUpdatePartitionDurationHistogram.WithLabelValues("handle-checkpoint")
	LogtailUpdatePartitonConsumeLogtailDurationHistogram                           = logtailUpdatePartitionDurationHistogram.WithLabelValues("consume")
	LogtailUpdatePartitonConsumeLogtailCatalogTableDurationHistogram               = logtailUpdatePartitionDurationHistogram.WithLabelValues("consume-catalog-table")
	LogtailUpdatePartitonConsumeLogtailCommandsDurationHistogram                   = logtailUpdatePartitionDurationHistogram.WithLabelValues("consume-commands")
	LogtailUpdatePartitonConsumeLogtailOneEntryDurationHistogram                   = logtailUpdatePartitionDurationHistogram.WithLabelValues("consume-one-entry")
	LogtailUpdatePartitonConsumeLogtailOneEntryLogtailReplayDurationHistogram      = logtailUpdatePartitionDurationHistogram.WithLabelValues("consume-one-entry-logtailreplay")
	LogtailUpdatePartitonConsumeLogtailOneEntryUpdateCatalogCacheDurationHistogram = logtailUpdatePartitionDurationHistogram.WithLabelValues("consume-one-entry-catalog-cache")
	LogtailUpdatePartitonUpdateTimestampsDurationHistogram                         = logtailUpdatePartitionDurationHistogram.WithLabelValues("update-timestamps")

	LogTailAppendDurationHistogram = logtailMetrics.histogram(
		"append_duration_seconds", "Bucketed histogram of append log tail into logservice duration.",
		getDurationBuckets(),
	)

	logTailSendDurationHistogram = logtailMetrics.histogramVec(
		"send_duration_seconds", "Bucketed histogram of send logtail log duration.",
		prometheus.ExponentialBuckets(0.00001, 2.0, 10), "step",
	)
	LogtailSendTotalHistogram   = logTailSendDurationHistogram.WithLabelValues("total")
	LogtailSendLatencyHistogram = logTailSendDurationHistogram.WithLabelValues("latency")
	LogtailSendNetworkHistogram = logTailSendDurationHistogram.WithLabelValues("network")

	LogTailLoadCheckpointDurationHistogram = logtailMetrics.histogram(
		"load_checkpoint_duration_seconds", "Bucketed histogram of load check point duration.",
		getDurationBuckets(),
	)

	LogTailPullCollectionPhase1DurationHistogram = logtailMetrics.histogram(
		"pull_collection_phase1_duration_seconds", "Bucketed histogram of logtail pull type collection duration of phase1.",
		getDurationBuckets(),
	)

	LogTailPullCollectionPhase2DurationHistogram = logtailMetrics.histogram(
		"pull_collection_phase2_duration_seconds", "Bucketed histogram of logtail pull type collection duration of phase2.",
		getDurationBuckets(),
	)

	LogTailPushCollectionDurationHistogram = logtailMetrics.histogram(
		"push_collection_duration_seconds", "Bucketed histogram of logtail push type collection duration.",
		getDurationBuckets(),
	)

	logTailTransmitCounter      = logtailMetrics.counterVec("transmit_total", "Total number of transmit count.", "type")
	LogTailServerSendCounter    = logTailTransmitCounter.WithLabelValues("server-send")
	LogTailClientReceiveCounter = logTailTransmitCounter.WithLabelValues("client-receive")
)

var (
	LogTailSubscriptionCounter = logtailMetrics.counter(
		"subscription_request_total", "Total numbers of logtail subscription the tn have received.",
	)
)
