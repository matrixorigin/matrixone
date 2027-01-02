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

func (c *DashboardCreator) initTraceDashboard() (string, []dashboard.Option) {
	return "Trace Metrics", []dashboard.Option{
		//c.initTraceDurationRow(),
		c.initTraceCollectorOverviewRow(),
		c.initTraceMoLoggerExportDataRow(),
		c.initCronTaskRow(),
		c.initCUStatusRow(),
		c.initLogMessageRow(),
	}
}

func (c *DashboardCreator) initTraceMoLoggerExportDataRow() dashboard.Option {

	// export data bytes
	panels := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_trace_mologger_export_data_bytes_bucket`, `type="csv"`), "csv"},
			{c.getMetricWithFilter(`mo_trace_mologger_export_data_bytes_bucket`, `type="sql"`), "sql"},
		},
		[]float64{0.50, 0.99}, 3, axis.Unit("bytes"), axis.Min(0),
	)

	// export files count
	panels = append(panels, c.withMultiGraph("files (per minute)", 3,
		[]series{{`60 * sum(rate(` + c.getMetricWithFilter("mo_trace_mologger_export_data_bytes_count", "") + `[$__rate_interval])) by (type)`, "{{type}}"}}),
	)

	// ETLMerge files count
	panels = append(panels, c.withMultiGraph("ETLMerge files (per 15s)", 3,
		[]series{
			{`sum(delta(` + c.getMetricWithFilter("mo_trace_etl_merge_total", "") + `[$interval:15s]))`, "total"},
			{`sum(delta(` + c.getMetricWithFilter("mo_trace_etl_merge_total", `type=~".+"`) + `[$interval:15s])) by (type)`, "{{ type }}"},
		}),
	)

	return dashboard.Row(
		"MOLogger Export",
		panels...,
	)
}

func (c *DashboardCreator) initTraceCollectorOverviewRow() dashboard.Option {

	panelP00Cost := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="collect"`), "collect"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="consume"`), "consume"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="consume_delay"`), "consume_delay"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="generate_awake"`), "generate_awake"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="generate_awake_discard"`), "generate_awake_discard"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="generate_delay"`), "generate_delay"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="generate"`), "generate"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="generate_discard"`), "generate_discard"},
			{c.getMetricWithFilter(`mo_trace_collector_duration_seconds_bucket`, `type="export"`), "export"},
		},
		[]float64{0.50, 0.99}, 3, axis.Unit("s"), axis.Min(0))

	return dashboard.Row(
		"Collector Overview",

		// ------------- next row ------------
		c.withMultiGraph("rate (sum)", 3,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="collect"`) + `[$interval]))`, "collect"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="consume"`) + `[$interval]))`, "consume"},
			}),

		c.withMultiGraph("rate (sum) - no collect", 3,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="generate_awake"`) + `[$interval]))`, "generate_awake"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="generate_awake_discard"`) + `[$interval]))`, "generate_awake_discard"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="generate_delay"`) + `[$interval]))`, "generate_delay"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="generate"`) + `[$interval]))`, "generate"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="generate_discard"`) + `[$interval]))`, "generate_discard"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="export"`) + `[$interval]))`, "export"},
			}),

		panelP00Cost[0], // P50
		panelP00Cost[1], // P99

		// ------------- next row ------------
		c.withMultiGraph("MoLogger Consume - Rate", 3,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_count", `type="consume"`) + `[$interval:1m]))`, "comsume"}}),
		c.withMultiGraph("MoLogger Consume - Check Cost (avg)", 3,
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_collector_duration_seconds_sum", `type="consume_delay"`) + `[$interval:1m]))` + `/` + `sum(delta(` + c.getMetricWithFilter("mo_trace_collector_status_total", "") + `[$interval:1m]))`, "{{ type }}"}},
			axis.Unit("s"),
		),
		c.withMultiGraph("MoLogger Consume - Check result", 3,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_status_total", "") + `[$interval:1m])) by(type)`, "{{ type }}"}}),
		c.withMultiGraph("MOLogger error count", 3,
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_mologger_error_total", "") + `[$interval:1m])) by (type)`, "{{ type }}"}}),

		// ------------- next row ------------
		c.withMultiGraph("Collect hung (1ms/op)", 3,
			// try interval: 1ms
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_collector_collect_hung_total", "") + `[$interval:1m])) by (type, reason)`, "{{ type }} / {{reason}}"}},
			axis.Unit("ms"),
		),
		c.withMultiGraph("Discard Count", 3,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_discard_total", `type="statement_info"`) + `[$interval]))`, "statement_info"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_discard_total", `type="rawlog"`) + `[$interval]))`, "rawlog"},
				{`sum(rate(` + c.getMetricWithFilter("mo_trace_collector_discard_total", `type="metric"`) + `[$interval]))`, "metric"},
			}),
		c.withMultiGraph("Discard item Total", 3,
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_collector_discard_item_total", "") + `[$interval:1m])) by (type)`, "{{ type }}"}}),
		c.withMultiGraph("Generate Aggregated Records (count)", 3,
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_mologger_aggr_total", ``) + `[$interval])) by (type)`, "{{ type }}"}},
		),

		// ------------- next row ------------
		c.withMultiGraph("Collector Buffer Action (per minute)", 9,
			[]series{
				{`60 * sum(rate(` + c.getMetricWithFilter("mo_trace_mologger_buffer_action_total", ``) + `[$interval])) by (type)`, "{{ type }}"},
				{`60 * sum(rate(` + c.getMetricWithFilter("mo_trace_collector_content_queue_length", ``) + `[$interval])) by (type)`, "release / {{ type }}"},
				{`60 * sum(rate(` + c.getMetricWithFilter("mo_trace_collector_queue_length", `type="content"`) + `[$interval])) by (type)`, "alloc / {{ type }}"},
				{`60 * sum(rate(` + c.getMetricWithFilter("mo_trace_collector_signal_total", ``) + `[$interval])) by (type, reason)`, "signal / {{ type }} / {{reason}}"},
			},
		),
		c.withMultiGraph("Collector Queue Length", 3,
			[]series{{`sum(` + c.getMetricWithFilter("mo_trace_collector_queue_length", ``) + `) by (type)`, "{{ type }}"}},
		),

		// ------------- next row ------------
	)
}

func (c *DashboardCreator) initCUStatusRow() dashboard.Option {
	return dashboard.Row(
		"CU Status",
		c.withMultiGraph("Negative CU status", 6,
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_negative_cu_total", "") + `[$interval:1m])) by (type)`, "{{ type }}"}}),
	)
}

func (c *DashboardCreator) initCronTaskRow() dashboard.Option {
	return dashboard.Row(
		"CronTask StorageUsage",
		c.withMultiGraph("Check Count", 3,
			[]series{
				{`sum(delta(` + c.getMetricWithFilter("mo_trace_check_storage_usage_total", `type="all"`) + `[$interval:1m])) by (type)`, "check_all"},
				{`sum(delta(` + c.getMetricWithFilter("mo_trace_check_storage_usage_total", `type="new"`) + `[$interval:1m])) by (type)`, "check_new"},
			}),
		c.withMultiGraph("New Account Count", 3,
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_check_storage_usage_total", `type="inc"`) + `[$interval:1m])) by (type)`, "new_inc"}}),
	)
}

func (c *DashboardCreator) initLogMessageRow() dashboard.Option {
	return dashboard.Row(
		"Log Status",
		c.withMultiGraph("Row Count (rate)", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_log_message_count", ``) + `[$interval])) by (pod, type)`, "{{ pod }} / {{type}}"}}),
		c.withMultiGraph("Too Long (count)", 6,
			[]series{{`sum(delta(` + c.getMetricWithFilter("mo_trace_mologger_log_too_long_total", ``) + `[$interval])) by (type)`, "{{ type }}"}}),
	)
}
