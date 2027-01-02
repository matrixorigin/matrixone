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

package dashboard

import (
	"github.com/K-Phoen/grabana/axis"
	"github.com/K-Phoen/grabana/dashboard"
	"github.com/K-Phoen/grabana/timeseries"
	tsaxis "github.com/K-Phoen/grabana/timeseries/axis"
	"github.com/K-Phoen/sdk"
)

// floatPtr returns a pointer to the given float64 value
func floatPtr(f float64) *float64 {
	return &f
}

// thresholdStep represents a threshold step in Grafana
type thresholdStep struct {
	Value *float64
	Color string
}

// withThresholds adds threshold configuration to a timeseries panel
func (c *DashboardCreator) withThresholds(mode string, steps []thresholdStep) timeseries.Option {
	return func(ts *timeseries.TimeSeries) error {
		// Initialize Thresholds if not already set
		if ts.Builder.TimeseriesPanel.FieldConfig.Defaults.Thresholds.Mode == "" {
			ts.Builder.TimeseriesPanel.FieldConfig.Defaults.Thresholds.Mode = mode
		}
		ts.Builder.TimeseriesPanel.FieldConfig.Defaults.Thresholds.Steps = make([]sdk.ThresholdStep, 0, len(steps))

		for _, step := range steps {
			thresholdStep := sdk.ThresholdStep{
				Color: step.Color,
				Value: step.Value,
			}
			ts.Builder.TimeseriesPanel.FieldConfig.Defaults.Thresholds.Steps = append(
				ts.Builder.TimeseriesPanel.FieldConfig.Defaults.Thresholds.Steps,
				thresholdStep,
			)
		}
		return nil
	}
}

func (c *DashboardCreator) initCDCDashboard() (string, []dashboard.Option) {
	return "CDC Metrics", []dashboard.Option{
		c.initCDCOverviewRow(),
		c.initCDCTaskRow(),
		c.initCDCWatermarkRow(),
		c.initCDCProcessingRow(),
		c.initCDCDurationRow(),
		c.initCDCTableStreamRow(),
		c.initCDCSinkerRow(),
		c.initCDCHealthRow(),
	}
}

// initCDCOverviewRow creates a high-level overview with the most important CDC metrics
// This consolidates the frontend Cdc Overview into the main CDC dashboard
// Overview focuses on key metrics: task status, throughput, latency, and errors
func (c *DashboardCreator) initCDCOverviewRow() dashboard.Option {
	return dashboard.Row(
		"CDC Overview",
		c.withTimeSeries("Tasks by State", 4,
			[]series{{`sum(` + c.getMetricWithFilter("mo_cdc_task_total", "") + `) by (state)`, "{{ state }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
			SpanNulls(true),
		),
		c.withTimeSeries("Throughput (rows/s)", 4,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_rows_processed_total", `operation="insert"`) + `[$interval]))`, "insert"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Max Watermark Lag (s)", 4,
			[]series{{`max(` + c.getMetricWithFilter("mo_cdc_watermark_lag_seconds", "") + `)`, "max lag"}},
			timeseries.Axis(tsaxis.Unit("s")),
			SpanNulls(true),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},            // < 6s: normal
				{Value: floatPtr(6.0), Color: "yellow"}, // 6-15s: warning
				{Value: floatPtr(15.0), Color: "red"},   // > 15s: critical
			}),
		),
		c.withTimeSeries("Error Rate /s", 4,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_cdc_task_error_total", "") + `[$interval]))`, "task errors"},
				{`sum(rate(` + c.getMetricWithFilter("mo_cdc_sinker_retry_total", `outcome="failed"`) + `[$interval]))`, "sinker failures"},
			},
			timeseries.Axis(tsaxis.Unit("short")),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},             // < 0.01/s: normal
				{Value: floatPtr(0.01), Color: "yellow"}, // 0.01-0.1/s: warning
				{Value: floatPtr(0.1), Color: "red"},     // > 0.1/s: critical
			}),
		),
	)
}

func (c *DashboardCreator) initCDCTaskRow() dashboard.Option {
	return dashboard.Row(
		"CDC Task Details",
		// Note: "Tasks by State" moved to CDC Overview row to avoid duplication
		c.withTimeSeries("State Changes /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_task_state_change_total", "") + `[$interval])) by (from_state, to_state)`, "{{ from_state }} -> {{ to_state }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Task Errors /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_task_error_total", "") + `[$interval])) by (error_type)`, "{{ error_type }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},             // < 0.01/s: normal
				{Value: floatPtr(0.01), Color: "yellow"}, // 0.01-0.1/s: warning
				{Value: floatPtr(0.1), Color: "red"},     // > 0.1/s: critical
			}),
		),
		c.withTimeSeries("MySQL Connection Errors /s", 6,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_frontend_cdc_error_count", `type="mysql-conn"`) + `[$interval]))`, "mysql-conn"},
				{`sum(rate(` + c.getMetricWithFilter("mo_frontend_cdc_error_count", `type="mysql-sink"`) + `[$interval]))`, "mysql-sink"},
			},
			timeseries.Axis(tsaxis.Unit("short")),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},             // < 0.01/s: normal
				{Value: floatPtr(0.01), Color: "yellow"}, // 0.01-0.1/s: warning
				{Value: floatPtr(0.1), Color: "red"},     // > 0.1/s: critical
			}),
		),
	)
}

func (c *DashboardCreator) initCDCWatermarkRow() dashboard.Option {
	return dashboard.Row(
		"Watermark Health",
		c.withTimeSeries("Top Watermark Lag (s)", 6,
			[]series{{`topk(10, ` + c.getMetricWithFilter("mo_cdc_watermark_lag_seconds", "") + `)`, "{{ table }}"}},
			timeseries.Axis(tsaxis.Unit("s")),
			SpanNulls(true),
		),
		c.withTimeSeries("Top Watermark Lag Ratio", 6,
			[]series{{`topk(10, ` + c.getMetricWithFilter("mo_cdc_watermark_lag_ratio", "") + `)`, "{{ table }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
			SpanNulls(true),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},            // < 2: normal (lag < 6s)
				{Value: floatPtr(2.0), Color: "yellow"}, // 2-5: warning (lag 6-15s)
				{Value: floatPtr(5.0), Color: "red"},    // > 5: critical (lag > 15s)
			}),
		),
		c.withTimeSeries("Watermark Cache Size", 6,
			[]series{
				{`sum(` + c.getMetricWithFilter("mo_cdc_watermark_cache_size", `tier="uncommitted"`) + `)`, "uncommitted (buffered in memory, not yet persisted to DB)"},
				{`sum(` + c.getMetricWithFilter("mo_cdc_watermark_cache_size", `tier="committing"`) + `)`, "committing (being persisted to database, transitional state)"},
				{`sum(` + c.getMetricWithFilter("mo_cdc_watermark_cache_size", `tier="committed"`) + `)`, "committed (persisted to database, synced with mo_cdc_watermark table)"},
			},
			timeseries.Axis(tsaxis.Unit("short")),
			SpanNulls(true),
		),
		c.withTimeSeries("Watermark Memory Updates /s", 3,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_watermark_update_total", "") + `[$interval])) by (update_type)`, "{{ update_type }} (memory cache)"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Watermark DB Commits /s", 3,
			[]series{{`rate(` + c.getMetricWithFilter("mo_cdc_watermark_commit_batch_total", "") + `[$interval])`, "batch commits to database"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.getPercentHist("Watermark DB Commit Duration (UPDATE SQL)",
			c.getMetricWithFilter("mo_cdc_watermark_commit_duration_seconds_bucket", ""),
			[]float64{0.50, 0.90, 0.99},
			timeseries.Axis(tsaxis.Unit("s")),
		),
	)
}

func (c *DashboardCreator) initCDCProcessingRow() dashboard.Option {
	return dashboard.Row(
		"Data Processing",
		c.withTimeSeries("Memory Usage (bytes)", 6,
			[]series{
				{`sum(` + c.getMetricWithFilter("mo_frontend_cdc_memory", `type="mpool-inuse"`) + `)`, "mpool-inuse"},
				{`sum(` + c.getMetricWithFilter("mo_frontend_cdc_memory", `type="hold-changes"`) + `)`, "hold-changes"},
			},
			timeseries.Axis(tsaxis.Unit("bytes")),
			SpanNulls(true),
		),
		c.withTimeSeries("Processing Record Count", 6,
			[]series{{`sum(` + c.getMetricWithFilter("mo_frontend_cdc_processing_record_count", `type="total"`) + `)`, "total (read but not sunk)"}},
			timeseries.Axis(tsaxis.Unit("short")),
			SpanNulls(true),
		),
		c.withTimeSeries("Rows Processed /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_rows_processed_total", "") + `[$interval])) by (operation)`, "{{ operation }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Bytes Processed /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_bytes_processed_total", "") + `[$interval])) by (operation)`, "{{ operation }}"}},
			timeseries.Axis(tsaxis.Unit("bytes")),
		),
		c.getHistogramWithExtraBy("Batch Size (rows)",
			c.getMetricWithFilter("mo_cdc_batch_size_rows_bucket", ""),
			[]float64{0.50, 0.90, 0.99},
			6,
			"type",
			axis.Unit("short"), axis.Min(0),
		),
		c.withTimeSeries("Throughput (rows/s)", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_rows_processed_total", `operation="insert"`) + `[$interval])) by (table)`, "{{ table }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.getHistogramWithExtraBy("End-to-end Latency (s)",
			c.getMetricWithFilter("mo_cdc_latency_seconds_bucket", ""),
			[]float64{0.50, 0.90, 0.99},
			6,
			"table",
			axis.Unit("s"), axis.Min(0),
		),
	)
}

func (c *DashboardCreator) initCDCDurationRow() dashboard.Option {
	return dashboard.Row(
		"CDC Phase Duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_frontend_cdc_duration_bucket`, `type="read"`), "read"},
				{c.getMetricWithFilter(`mo_frontend_cdc_duration_bucket`, `type="append"`), "append"},
				{c.getMetricWithFilter(`mo_frontend_cdc_duration_bucket`, `type="sink"`), "sink"},
				{c.getMetricWithFilter(`mo_frontend_cdc_duration_bucket`, `type="send-sql"`), "send-sql"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initCDCTableStreamRow() dashboard.Option {
	return dashboard.Row(
		"Table Stream Execution",
		c.withTimeSeries("Streams by State", 6,
			[]series{{`sum(` + c.getMetricWithFilter("mo_cdc_table_stream_total", "") + `) by (state)`, "{{ state }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Round Success /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_table_stream_round_total", `status="success"`) + `[$interval])) by (table)`, "{{ table }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Round Failures /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_table_stream_round_total", `status!="success"`) + `[$interval])) by (table, status)`, "{{ table }} ({{ status }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.getHistogramWithExtraBy("Round Duration (s)",
			c.getMetricWithFilter("mo_cdc_table_stream_round_duration_seconds_bucket", ""),
			[]float64{0.50, 0.90, 0.99},
			6,
			"table",
			axis.Unit("s"), axis.Min(0),
		),
		c.withTimeSeries("Retry Attempts /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_table_stream_retry_total", `outcome="attempted"`) + `[$interval])) by (table, error_type)`, "{{ table }} ({{ error_type }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},            // < 1/s: normal
				{Value: floatPtr(1.0), Color: "yellow"}, // 1-5/s: warning
				{Value: floatPtr(5.0), Color: "red"},    // > 5/s: critical
			}),
		),
		c.withTimeSeries("Retry Outcomes /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_table_stream_retry_total", `outcome!="attempted"`) + `[$interval])) by (table, error_type, outcome)`, "{{ table }} ({{ error_type }}, {{ outcome }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.getHistogramWithExtraBy("Retry Backoff Delay (s)",
			c.getMetricWithFilter("mo_cdc_table_stream_retry_delay_seconds_bucket", ""),
			[]float64{0.50, 0.90, 0.99},
			6,
			"error_type",
			axis.Unit("s"), axis.Min(0),
		),
		c.withTimeSeries("Auxiliary Errors /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_table_stream_auxiliary_error_total", "") + `[$interval])) by (table, auxiliary_error_type)`, "{{ table }} ({{ auxiliary_error_type }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Original Error Preserved /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_table_stream_original_error_preserved_total", "") + `[$interval])) by (table, original_error_type)`, "{{ table }} ({{ original_error_type }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
	)
}

func (c *DashboardCreator) initCDCSinkerRow() dashboard.Option {
	return dashboard.Row(
		"Sinker Performance",
		c.withTimeSeries("Transaction Rate /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_sinker_transaction_total", "") + `[$interval])) by (operation, status)`, "{{ operation }} ({{ status }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("SQL Executions /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_sinker_sql_total", "") + `[$interval])) by (sql_type, status)`, "{{ sql_type }} ({{ status }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.getHistogramWithExtraBy("SQL Duration (s)",
			c.getMetricWithFilter("mo_cdc_sinker_sql_duration_seconds_bucket", ""),
			[]float64{0.50, 0.90, 0.99},
			6,
			"sql_type",
			axis.Unit("s"), axis.Min(0),
		),
		c.withTimeSeries("Retry Rate /s", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_sinker_retry_total", "") + `[$interval])) by (reason, result)`, "{{ reason }} ({{ result }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
	)
}

func (c *DashboardCreator) initCDCHealthRow() dashboard.Option {
	return dashboard.Row(
		"Heartbeat & Table Health",
		c.withTimeSeries("Heartbeat Rate /s", 4,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_cdc_heartbeat_total", "") + `[$interval])) by (table)`, "{{ table }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Stuck Tables", 4,
			[]series{{`max(` + c.getMetricWithFilter("mo_cdc_table_stuck", "") + `) by (table)`, "{{ table }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
		c.withTimeSeries("Last Activity (seconds ago)", 4,
			[]series{{`(time() - max(` + c.getMetricWithFilter("mo_cdc_table_last_activity_timestamp", "") + `) by (table))`, "{{ table }}"}},
			timeseries.Axis(tsaxis.Unit("s")),
		),
		c.withTimeSeries("Non-Retryable Errors", 4,
			[]series{{`sum(` + c.getMetricWithFilter("mo_cdc_table_non_retryable_error", "") + `) by (table, error_type)`, "{{ table }} ({{ error_type }})"}},
			timeseries.Axis(tsaxis.Unit("short")),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},            // 0: no error
				{Value: floatPtr(0.5), Color: "yellow"}, // 0.5-1: warning
				{Value: floatPtr(1.0), Color: "red"},    // 1: has error
			}),
		),
		c.withTimeSeries("Total Non-Retryable Errors", 4,
			[]series{{c.getMetricWithFilter("mo_cdc_table_non_retryable_error_total", ""), "total"}},
			timeseries.Axis(tsaxis.Unit("short")),
			c.withThresholds("absolute", []thresholdStep{
				{Value: nil, Color: "green"},            // 0: no errors
				{Value: floatPtr(1.0), Color: "yellow"}, // 1-5: warning
				{Value: floatPtr(5.0), Color: "red"},    // > 5: critical
			}),
		),
		c.withTimeSeries("Non-Retryable Errors by Type", 4,
			[]series{{`sum(` + c.getMetricWithFilter("mo_cdc_table_non_retryable_error", "") + `) by (error_type)`, "{{ error_type }}"}},
			timeseries.Axis(tsaxis.Unit("short")),
		),
	)
}
