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

package dashboard

import (
	"github.com/K-Phoen/grabana/axis"
	"github.com/K-Phoen/grabana/dashboard"
)

func (c *DashboardCreator) initLogTailDashboard() (string, []dashboard.Option) {
	return "Logtail Metrics", []dashboard.Option{
		c.initLogtailOverviewRow(),
		c.initLogtailQueueRow(),
		c.initLogtailBytesRow(),
		c.initLogtailLoadCheckpointRow(),
		c.initLogtailCollectRow(),
		c.initLogtailTransmitRow(),
		c.initLogtailSubscriptionRow(),
		c.initLogtailUpdatePartitionRow(),
	}
}

func (c *DashboardCreator) initLogtailCollectRow() dashboard.Option {
	return dashboard.Row(
		"Logtail collect duration",
		c.getHistogram("pull type phase1 collection duration",
			c.getMetricWithFilter("mo_logtail_pull_collection_phase1_duration_seconds_bucket", ``),
			standardPercentiles(), 4, axis.Unit("s"), axis.Min(0)),
		c.getHistogram("pull type phase2 collection duration",
			c.getMetricWithFilter("mo_logtail_pull_collection_phase2_duration_seconds_bucket", ``),
			standardPercentiles(), 4, axis.Unit("s"), axis.Min(0)),
		c.getHistogram("push type collection duration",
			c.getMetricWithFilter("mo_logtail_push_collection_duration_seconds_bucket", ``),
			standardPercentiles(), 4, axis.Unit("s"), axis.Min(0)),
	)
}

func (c *DashboardCreator) initLogtailSubscriptionRow() dashboard.Option {
	return dashboard.Row(
		"logtail subscription the tn have received",
		c.withGraph("logtail subscription average increase", 6,
			`sum(increase(`+c.getMetricWithFilter("mo_logtail_subscription_request_total", "")+`[$interval])) by (`+c.by+`)`,
			"{{ "+c.by+" }}"),
		c.withGraph("logtail subscription average increase, sensitive", 6,
			`sum(increase(`+c.getMetricWithFilter("mo_logtail_subscription_request_total", "")+`[$interval])) by (`+c.by+`)`,
			"{{ "+c.by+" }}"),
	)
}

func (c *DashboardCreator) initLogtailQueueRow() dashboard.Option {
	return dashboard.Row(
		"Logtail Queue Status",
		c.withMultiGraph("CN Received status", 4,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_logtail_received_total", `type="total"`) + `[$interval])) by (` + c.by + `)`, "{{ " + c.by + " }}: total"},
				{`sum(rate(` + c.getMetricWithFilter("mo_logtail_received_total", `type="subscribe"`) + `[$interval])) by (` + c.by + `)`, "{{ " + c.by + " }}: subscribe"},
				{`sum(rate(` + c.getMetricWithFilter("mo_logtail_received_total", `type="unsubscribe"`) + `[$interval])) by (` + c.by + `)`, "{{ " + c.by + " }}: unsubscribe"},
				{`sum(rate(` + c.getMetricWithFilter("mo_logtail_received_total", `type="update"`) + `[$interval])) by (` + c.by + `)`, "{{ " + c.by + " }}: update"},
				{`sum(rate(` + c.getMetricWithFilter("mo_logtail_received_total", `type="heartbeat"`) + `[$interval])) by (` + c.by + `)`, "{{ " + c.by + " }}: heartbeat"},
			}),

		c.withMultiGraph("Queue status", 4,
			[]series{
				{`sum(` + c.getMetricWithFilter("mo_logtail_queue_size", `type="send"`) + `)`, "send"},
				{`sum(` + c.getMetricWithFilter("mo_logtail_queue_size", `type="receive"`) + `)`, "receive"},
				{`sum(` + c.getMetricWithFilter("mo_logtail_queue_size", `type="apply"`) + `)`, "apply"},
			}),
		c.withGraph("Checkpoint logtail", 4,
			`sum(rate(`+c.getMetricWithFilter("mo_logtail_load_checkpoint_total", "")+`[$interval])) by (`+c.by+`)`,
			"{{ "+c.by+" }}"),
	)
}

func (c *DashboardCreator) initLogtailBytesRow() dashboard.Option {
	return dashboard.Row(
		"LogEntry Size",
		c.getHistogram("LogEntry Size",
			c.getMetricWithFilter(`mo_logtail_bytes_bucket`, ``),
			standardPercentiles(), 12, axis.Unit("bytes"), axis.Min(0)),
	)
}

func (c *DashboardCreator) initLogtailOverviewRow() dashboard.Option {
	return dashboard.Row(
		"Logtail overview",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_logtail_append_duration_seconds_bucket`, ``), "append"},
				{c.getMetricWithFilter(`mo_logtail_send_duration_seconds_bucket`, `step="total"`), "send"},
				{c.getMetricWithFilter(`mo_logtail_send_duration_seconds_bucket`, `step="latency"`), "send-latency"},
				{c.getMetricWithFilter(`mo_logtail_send_duration_seconds_bucket`, `step="network"`), "send-network"},
				{c.getMetricWithFilter(`mo_logtail_apply_duration_seconds_bucket`, `step="apply"`), "apply"},
				{c.getMetricWithFilter(`mo_logtail_apply_duration_seconds_bucket`, `step="apply-latency"`), "apply-latency"},
				{c.getMetricWithFilter(`mo_logtail_apply_duration_seconds_bucket`, `step="apply-notify"`), "apply-notify"},
				{c.getMetricWithFilter(`mo_logtail_apply_duration_seconds_bucket`, `step="apply-notify-latency"`), "apply-notify-latency"},
				{c.getMetricWithFilter(`mo_txn_commit_duration_seconds_bucket`, `type="cn-wait-logtail"`), "wait-commit-apply"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initLogtailUpdatePartitionRow() dashboard.Option {
	return dashboard.Row(
		"Logtail update partition",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="enqueue-global-stats"`), "enqueue-global-stats"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="get-partition"`), "get-partition"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="get-lock"`), "get-lock"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="get-catalog"`), "get-catalog"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="handle-checkpoint"`), "handle-checkpoint"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="consume"`), "consume"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="consume-catalog-table"`), "consume-catalog-table"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="consume-catalog-table"`), "consume-catalog-table"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="consume-one-entry"`), "consume-one-entry"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="consume-one-entry-logtailreplay"`), "consume-one-entry-logtailreplay"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="consume-one-entry-catalog-cache"`), "consume-one-entry-catalog-cache"},
				{c.getMetricWithFilter(`mo_logtail_update_partition_duration_seconds_bucket`, `step="update-timestamps"`), "update-timestamps"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initLogtailLoadCheckpointRow() dashboard.Option {
	return dashboard.Row(
		"Logtail load checkpoint",
		c.getHistogram("Logtail load checkpoint",
			c.getMetricWithFilter(`mo_logtail_load_checkpoint_duration_seconds_bucket`, ``),
			standardPercentiles(), 12, axis.Unit("s"), axis.Min(0)),
	)
}

func (c *DashboardCreator) initLogtailTransmitRow() dashboard.Option {
	return dashboard.Row(
		"Logtail Transmit counter",
		c.withGraph("Server Send", 6,
			`sum(rate(`+c.getMetricWithFilter("mo_logtail_transmit_total", `type="server-send"`)+`[$interval]))`,
			""),
		c.withGraph("Client Receive", 6,
			`sum(rate(`+c.getMetricWithFilter("mo_logtail_transmit_total", `type="client-receive"`)+`[$interval]))`,
			""),
	)
}
