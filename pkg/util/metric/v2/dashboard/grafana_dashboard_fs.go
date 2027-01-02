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
	"github.com/K-Phoen/grabana/row"
	"github.com/K-Phoen/grabana/timeseries"
	tsaxis "github.com/K-Phoen/grabana/timeseries/axis"
	"github.com/K-Phoen/grabana/timeseries/fields"
)

func (c *DashboardCreator) initFileServiceDashboard() (string, []dashboard.Option) {
	return "FileService Metrics", []dashboard.Option{
		c.initFSOverviewRow(),
		c.initFSCacheRow(),
		c.initFSCacheEvictErrorRow(),
		c.initFSObjectStorageRow(),
		c.initFSIOMergerDurationRow(),
		c.initFSReadWriteDurationRow(),
		c.initFSHTTPTraceRow(),
		c.initFSReadWriteBytesRow(),
		c.initFSS3ConnOverviewRow(),
		c.initFSS3ConnDurationRow(),
	}
}

func (c *DashboardCreator) initFSOverviewRow() dashboard.Option {

	cacheHitQuery := func(hitType, readType string) string {
		// example result:
		// sum(rate(mo_fs_read_total{type="hit-disk",instance=~"$instance"}[$interval])) / sum(rate(mo_fs_read_total{type="read-disk",instance=~"$instance"}[$interval]))
		hitMetricFilter := `type="` + hitType + `"`
		readMetricFilter := `type="` + readType + `"`
		return `sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", hitMetricFilter) + `[$interval]))` +
			`/ sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", readMetricFilter) + `[$interval]))`
	}

	return dashboard.Row(
		"FileService Overview",
		c.withMultiGraph("S3 Read requests", 6,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", `type="s3"`) + `[$interval]))`, "s3"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", `type="local"`) + `[$interval]))`, "local"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", `type="hit-mem"`) + `[$interval]))`, "hit-mem"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", `type="hit-disk"`) + `[$interval]))`, "hit-disk"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", `type="hit-remote"`) + `[$interval]))`, "hit-remote"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_read_total", `type="hit-meta"`) + `[$interval]))`, "hit-meta"},
			}),

		c.withMultiGraph("Cache Hit", 6,
			[]series{
				{cacheHitQuery("hit-mem", "read-mem"), "mem"},
				{cacheHitQuery("hit-disk", "read-disk"), "disk"},
				{cacheHitQuery("hit-meta", "read-meta"), "meta"},
			},
			UnitPercent01,
		),
	)
}

func (c *DashboardCreator) initFSCacheRow() dashboard.Option {

	cacheUsingPercent := func(componentFilter string) string {
		// example result:
		// sum by(component) (mo_fs_cache_bytes{instance=~"$instance", type="inuse", component=~".*mem"}) / sum by(component) (mo_fs_cache_bytes{instance=~"$instance", type="cap", component=~".*mem"})
		inuseFilter := `type="inuse",` + componentFilter
		capilter := `type="cap",` + componentFilter
		return `sum by(component) (` + c.getMetricWithFilter("mo_fs_cache_bytes", inuseFilter) + `)` +
			` / sum by(component) (` + c.getMetricWithFilter("mo_fs_cache_bytes", capilter) + `)`
	}

	onePanel := func(title, componentFilter string) row.Option {
		return c.withTimeSeries(
			title,
			3,
			[]series{
				{`sum by (component) (` + c.getMetricWithFilter("mo_fs_cache_bytes", `type="inuse", `+componentFilter) + `)`, "{{component}} - inuse"},
				{`sum by (component) (` + c.getMetricWithFilter("mo_fs_cache_bytes", `type="cap", `+componentFilter) + `)`, "{{component}} - cap"},
				{cacheUsingPercent(componentFilter), "{{component}} - Usage"},
			},
			timeseries.Axis(tsaxis.Unit("bytes")),
			/* like:
			"overrides": [
			{
			   "matcher": { "id": "byRegexp", "options": "/.*Usage/" },
			   "properties": [
			     { "id": "custom.axisPlacement", "value": "right" },
			     { "id": "unit", "value": "percentunit" }
			   ]
			 }
			]*/
			timeseries.FieldOverride( // override right-axis
				fields.ByRegex("/.*Usage/"),
				fields.AxisPlacement(tsaxis.Right),
				fields.Unit("percentunit"),
				fields.FillOpacity(0),
				ScaleDistributionLinear(),
			),
		)
	}

	return dashboard.Row(
		"FileService Cache",
		onePanel("Mem", `component=~".*mem"`),
		onePanel("Meta", `component=~".*meta"`),
		onePanel("Disk", `component=~".*disk"`),
	)
}

func (c *DashboardCreator) initFSCacheEvictErrorRow() dashboard.Option {
	return dashboard.Row(
		"FileService Cache Evict & Error",
		c.withMultiGraph("Disk Cache Evict Rate", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_fs_disk_cache_evict_total", "") + `[$interval]))`, "evict"}},
			axis.Unit("short"), axis.Min(0),
		),
		c.withMultiGraph("Disk Cache Error Rate", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_fs_disk_cache_error_total", "") + `[$interval]))`, "error"}},
			axis.Unit("short"), axis.Min(0),
		),
	)
}

// initFSReadWriteBytesRow initializes the FileService read/write bytes metrics row.
// It displays throughput (bytes per second) for S3 and local IO operations.
//
// Metric Definition:
// The histogram metrics (s3_io_bytes, local_io_bytes) record the bytes transferred per IO operation.
// Each Observe() call records one IO operation with its byte size.
//
// Prometheus Histogram Structure:
// Prometheus automatically generates three series for each histogram:
// - _bucket: cumulative counters for each bucket boundary (used for percentile calculations)
// - _sum: total sum of all observed values (used for throughput calculation)
// - _count: total count of observations (used for operation rate calculations)
//
// Dashboard Panel:
// Throughput Panel: sum(rate(..._sum[$interval]))
//   - Calculates average bytes transferred per second over the time window
//   - Formula: rate(_sum[$interval]) = (sum of all bytes) / time_window_seconds
//   - This is the most important metric for understanding actual data transfer performance
//   - Represents the actual bandwidth utilization (bytes/sec)
//
// Note: Percentile panels (P50/P80/P90/P99) for IO operation sizes are not included
// because the histogram bucket configuration (ExponentialBuckets(1, 2.0, 10)) has a
// maximum bucket of 512B. Since most IO operations are larger than 256B, all percentiles
// would show as 512B, providing no useful information. The throughput metric is the
// primary and most useful metric for understanding IO performance.
func (c *DashboardCreator) initFSReadWriteBytesRow() dashboard.Option {
	// Size percentiles saturate at the largest finite bucket. Use byte throughput instead.
	// rate(_sum[$interval]) computes the average rate of increase of the sum over the time window
	// This gives us the actual data transfer rate in bytes per second
	throughput := []series{
		{`sum(rate(` + c.getMetricWithFilter(`mo_fs_s3_io_bytes_sum`, `type="read"`) + `[$interval]))`, "s3-read"},
		{`sum(rate(` + c.getMetricWithFilter(`mo_fs_s3_io_bytes_sum`, `type="write"`) + `[$interval]))`, "s3-write"},
		{`sum(rate(` + c.getMetricWithFilter(`mo_fs_local_io_bytes_sum`, `type="read"`) + `[$interval]))`, "local-read"},
		{`sum(rate(` + c.getMetricWithFilter(`mo_fs_local_io_bytes_sum`, `type="write"`) + `[$interval]))`, "local-write"},
	}
	return dashboard.Row(
		"FileService IO Throughput",
		c.withMultiGraph("Throughput (bytes/sec)", 12,
			throughput,
			axis.Unit("bytes"), // Grafana will auto-format as bytes/s for rate() queries
			axis.Min(0),
		),
	)
}

// initFSS3ConnOverviewRow initializes the S3 connection overview row.
// It displays connection establishment rates and current connection pool state.
func (c *DashboardCreator) initFSS3ConnOverviewRow() dashboard.Option {
	return dashboard.Row(
		"FileService S3 connection overview",
		// Connection establishment rate: new TCP connections per second
		c.withTimeSeries("TCP Connections/sec", 3,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_fs_s3_conn_duration_seconds_count", `type="connect"`) + `[$interval]))`, "connections/sec"}},
			timeseries.Axis(tsaxis.Unit("short")), // connections per second
			timeseries.FillOpacity(0),
		),
		// DNS resolution rate: DNS lookups per second
		c.withTimeSeries("DNS Resolutions/sec", 3,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_fs_s3_conn_duration_seconds_count", `type="dns-resolve"`) + `[$interval]))`, "resolutions/sec"}},
			timeseries.Axis(tsaxis.Unit("short")), // resolutions per second
			timeseries.FillOpacity(0),
		),
		// Active connections: current number of connections currently in use for HTTP requests
		// This is tracked accurately via GotConn callback in httptrace
		// Higher values indicate more concurrent requests to S3
		c.withTimeSeries("Active Connections", 6,
			[]series{{c.getMetricWithFilter("mo_fs_s3_conn_active", ""), "active"}},
			timeseries.Axis(tsaxis.Unit("short")), // connection count
			timeseries.FillOpacity(0),
		),
	)
}

func (c *DashboardCreator) initFSS3ConnDurationRow() dashboard.Option {
	return dashboard.Row(
		"FileService s3 connection duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_fs_s3_conn_duration_seconds_bucket`, `type="connect"`), "connect"},
				{c.getMetricWithFilter(`mo_fs_s3_conn_duration_seconds_bucket`, `type="get-conn"`), "get-conn"},
				{c.getMetricWithFilter(`mo_fs_s3_conn_duration_seconds_bucket`, `type="got-first-response"`), "got-first-response"},
				{c.getMetricWithFilter(`mo_fs_s3_conn_duration_seconds_bucket`, `type="dns-resolve"`), "dns-resolve"},
				{c.getMetricWithFilter(`mo_fs_s3_conn_duration_seconds_bucket`, `type="tls-handshake"`), "tls-handshake"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initFSIOMergerDurationRow() dashboard.Option {
	return dashboard.Row(
		"FileService io merger duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_fs_io_merger_duration_seconds_bucket`, `type="wait"`), "wait"},
				{c.getMetricWithFilter(`mo_fs_io_merger_duration_seconds_bucket`, `type="initiate"`), "initiate"},
			},
			[]float64{0.90, 0.99, 1}, 3, axis.Unit("seconds"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initFSReadWriteDurationRow() dashboard.Option {
	return dashboard.Row(
		"FileService read write duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="read-vector-cache"`), "read-vector-cache"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="update-vector-cache"`), "update-vector-cache"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="read-memory-cache"`), "read-memory-cache"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="update-memory-cache"`), "update-memory-cache"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="read-disk-cache"`), "read-disk-cache"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="update-disk-cache"`), "update-disk-cache"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="read-remote-cache"`), "read-remote-cache"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="get-reader"`), "get-reader"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="get-content"`), "get-content"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="get-entry-data "`), "get-entry-data "},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="write-to-writer"`), "write-to-writer"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="set-cached-data"`), "set-cached-data"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="disk-cache-set-file"`), "disk-cache-set-file"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="list"`), "list"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="stat"`), "stat"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="write"`), "write"},
				{c.getMetricWithFilter(`mo_fs_read_write_duration_bucket`, `type="io-read-all"`), "io-read-all"},
			},
			[]float64{0.90, 0.99, 1}, 3, axis.Unit("seconds"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initFSObjectStorageRow() dashboard.Option {
	return dashboard.Row(
		"Object Storage",

		c.withMultiGraph("s3 operations", 3,
			[]series{
				{c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="read"`), "read"},
				{c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="active-read"`), "active-read"},
				{c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="write"`), "write"},
				{c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="delete"`), "delete"},
				{c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="list"`), "list"},
				{c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="exists"`), "exists"},
				{c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="stat"`), "stat"},
			},
		),

		c.withMultiGraph("s3 operations rate", 3,
			[]series{
				{`rate(` + c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="read"`) + `[$interval])`, "read"},
				{`rate(` + c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="active-read"`) + `[$interval])`, "active-read"},
				{`rate(` + c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="write"`) + `[$interval])`, "write"},
				{`rate(` + c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="delete"`) + `[$interval])`, "delete"},
				{`rate(` + c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="list"`) + `[$interval])`, "list"},
				{`rate(` + c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="exists"`) + `[$interval])`, "exists"},
				{`rate(` + c.getMetricWithFilter("mo_fs_object_storage_operations", `name="s3",op="stat"`) + `[$interval])`, "stat"},
			},
		),
	)
}

// initFSHTTPTraceRow initializes the HTTP trace metrics row for FileService.
// It displays connection-related metrics including connection acquisition, reuse, and connection establishment phases.
// All metrics are shown as rates (per second) for better observability.
func (c *DashboardCreator) initFSHTTPTraceRow() dashboard.Option {
	gotConnRate := `sum(rate(` + c.getMetricWithFilter("mo_fs_http_trace", `op="GotConn"`) + `[$interval]))`
	gotConnReusedRate := `sum(rate(` + c.getMetricWithFilter("mo_fs_http_trace", `op="GotConnReused"`) + `[$interval]))`
	gotConnIdleRate := `sum(rate(` + c.getMetricWithFilter("mo_fs_http_trace", `op="GotConnIdle"`) + `[$interval]))`
	getConnRate := `sum(rate(` + c.getMetricWithFilter("mo_fs_http_trace", `op="GetConn"`) + `[$interval]))`

	return dashboard.Row(
		"HTTP Trace",

		c.withMultiGraph("trace", 4,
			[]series{
				{gotConnRate, "GotConn"},
				{gotConnReusedRate, "GotConnReused"},
				{gotConnIdleRate, "GotConnIdle"},
				{getConnRate + ` - ` + gotConnRate, "GetConnFailed"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_http_trace", `op="DNSStart"`) + `[$interval]))`, "DNSStart"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_http_trace", `op="ConnectStart"`) + `[$interval]))`, "ConnectStart"},
				{`sum(rate(` + c.getMetricWithFilter("mo_fs_http_trace", `op="TSLHandshakeStart"`) + `[$interval]))`, "TLSHandshakeStart"},
			},
		),

		// Connection ratio metrics: shows percentages of connection reuse, idle pool usage, and failure rates
		// Grafana will automatically handle NaN values (from division by zero) by not displaying them
		c.withTimeSeries("Connection Ratios (%)", 4,
			[]series{
				{`( ` + gotConnReusedRate + ` / ` + gotConnRate + ` ) * 100`, "Reuse Rate"},
				{`( ` + gotConnIdleRate + ` / ` + gotConnRate + ` ) * 100`, "Idle Pool Rate"},
				{`( ( ` + gotConnRate + ` - ` + gotConnReusedRate + ` ) / ` + gotConnRate + ` ) * 100`, "New Connection Rate"},
				{`( ( ` + getConnRate + ` - ` + gotConnRate + ` ) / ` + getConnRate + ` ) * 100`, "Failure Rate"},
			},
			timeseries.Axis(tsaxis.Unit("percent")), // percentage unit
			timeseries.FillOpacity(20),              // slight fill for better visualization (0-100 range)
		),
	)
}
