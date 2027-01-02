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
	"fmt"

	"github.com/K-Phoen/grabana/axis"
	"github.com/K-Phoen/grabana/dashboard"
	"github.com/K-Phoen/grabana/row"
	"github.com/K-Phoen/grabana/timeseries"
)

func (c *DashboardCreator) initTxnDashboard() (string, []dashboard.Option) {
	return "Transaction Metrics", []dashboard.Option{
		// Overview and high-level metrics
		c.initTxnOverviewRow(),
		// Transaction lifecycle: Creation -> Execution -> Commit
		c.initTxnDurationRow(),
		c.initTxnStatementDurationRow(),
		c.initTxnStatementsCountRow(),
		c.initTxnCommitDurationRow(),
		c.initTxnTNSideRow(),
		// Lock operations
		c.initTxnLockDurationRow(),
		// Data access: Range scan, Read selectivity, Reader, Read Size
		c.initTxnTableRangesRow(),
		c.initTxnReadSelectivityRow(),
		c.initTxnReaderDurationRow(),
		c.initTxnReadSizeRow(),
		// Primary key operations
		c.initTxnPKMayBeChangedRow(),
		// Tombstone operations
		c.initTxnTombstoneRow(),
		// StarCount (SELECT COUNT(*) optimization)
		c.initTxnStarcountRow(),
		// Resource management
		c.initTxnMpoolRow(),
		c.initTxnExtraWorkspaceQuota(),
		// Special operations
		c.initTxnShowAccountsRow(),
		c.initCNCommittedObjectQuantityRow(),
	}
}

func (c *DashboardCreator) initCNCommittedObjectQuantityRow() dashboard.Option {
	return dashboard.Row(
		"Committed Object Locations (CN to TN)",
		c.withGraph("Meta Location", 6,
			`sum(`+c.getMetricWithFilter("mo_txn_cn_committed_location_quantity_size", `type="meta_location"`)+`)`,
			""),

		c.withGraph("Delta Location", 6,
			`sum(`+c.getMetricWithFilter("mo_txn_cn_committed_location_quantity_size", `type="delta_location"`)+`)`,
			""),
	)
}

func (c *DashboardCreator) initTxnTableRangesRow() dashboard.Option {
	durationHistogram := c.getHistogram("Table Range Scan Duration",
		c.getMetricWithFilter(`mo_txn_ranges_duration_seconds_bucket`, ``),
		standardPercentiles(), 4, axis.Unit("s"), axis.Min(0))

	selectivityHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_ranges_selectivity_percentage_bucket`, `type="slow_path_block_selectivity"`), "Slow Path (Block)"},
			{c.getMetricWithFilter(`mo_txn_ranges_selectivity_percentage_bucket`, `type="fast_path_block_selectivity"`), "Fast Path (Block)"},
			{c.getMetricWithFilter(`mo_txn_ranges_selectivity_percentage_bucket`, `type="fast_path_obj_sort_key_zm_selectivity"`), "Fast Path (Object Sort Key Zone Map)"},
			{c.getMetricWithFilter(`mo_txn_ranges_selectivity_percentage_bucket`, `type="fast_path_obj_column_zm_selectivity"`), "Fast Path (Object Column Zone Map)"},
			{c.getMetricWithFilter(`mo_txn_ranges_selectivity_percentage_bucket`, `type="fast_path_blk_column_zm_selectivity"`), "Fast Path (Block Column Zone Map)"},
		},
		standardPercentiles(),
		3,
		axis.Min(0))

	countHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_ranges_selected_block_cnt_total_bucket`, `type="slow_path_selected_block_cnt"`), "Slow Path Selected Blocks"},
			{c.getMetricWithFilter(`mo_txn_ranges_selected_block_cnt_total_bucket`, `type="fast_path_selected_block_cnt"`), "Fast Path Selected Blocks"},
			{c.getMetricWithFilter(`mo_txn_ranges_selected_block_cnt_total_bucket`, `type="fast_path_load_obj_cnt"`), "Fast Path Loaded Objects"},
			{c.getMetricWithFilter(`mo_txn_ranges_selected_block_cnt_total_bucket`, `type="slow_path_load_obj_cnt"`), "Slow Path Loaded Objects"},
		},
		standardPercentiles(),
		3,
		axis.Min(0))

	options := []row.Option{durationHistogram}
	options = append(options, selectivityHistograms...)
	options = append(options, countHistograms...)

	return dashboard.Row(
		"Table Range Scan",
		options...,
	)
}

func (c *DashboardCreator) initTxnTombstoneRow() dashboard.Option {
	statisticsHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_reader_scanned_total_tombstone_bucket`, ``), "Total Scanned per Read"},
			{c.getMetricWithFilter(`mo_txn_reader_each_blk_loaded_bucket`, ``), "Total Loaded per Read"},
			{c.getMetricWithFilter(`mo_txn_reader_tombstone_selectivity_bucket`, `type="zm_selectivity"`), "Zone Map Selectivity (Object)"},
			{c.getMetricWithFilter(`mo_txn_reader_tombstone_selectivity_bucket`, `type="bl_selectivity"`), "Block List Selectivity (Block)"},
		},
		standardPercentiles(),
		3,
		axis.Min(0))

	transferTimeSeries := c.getTimeSeries("Transferred Tombstones Count",
		[]series{{fmt.Sprintf("sum (increase(%s[$interval]))", c.getMetricWithFilter(`mo_txn_transfer_tombstones_count_sum`, "")), "Count"}},
		timeseries.Span(3))

	transferHistograms := []row.Option{
		c.getPercentHist("Tombstone Transfer Duration",
			c.getMetricWithFilter(`mo_txn_transfer_duration_bucket`, `type="tombstones"`),
			standardPercentiles(),
			SpanNulls(true),
			timeseries.Span(3)),
		c.getPercentHist("Batch Tombstone Transfer Duration",
			c.getMetricWithFilter(`mo_txn_transfer_duration_bucket`, `type="batch"`),
			standardPercentiles(),
			SpanNulls(true),
			timeseries.Span(3)),
	}

	s3CounterGraph := c.withMultiGraph("S3 Tombstone Operations", 3,
		[]series{
			{`sum(rate(` + c.getMetricWithFilter("mo_txn_S3_tombstone", `type="softdelete objects"`) + `[$interval]))`, "Soft Delete Objects"},
			{`sum(rate(` + c.getMetricWithFilter("mo_txn_S3_tombstone", `type="transfer data objects"`) + `[$interval]))`, "Transfer Data Objects"},
			{`sum(rate(` + c.getMetricWithFilter("mo_txn_S3_tombstone", `type="transfer tombstones"`) + `[$interval]))`, "Transfer Tombstones"},
		})

	s3DurationHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_S3_tombstone_duration_bucket`, `step="1-GetSoftdeleteObjects"`), "Get Soft Delete Objects"},
			{c.getMetricWithFilter(`mo_txn_S3_tombstone_duration_bucket`, `step="2-FindTombstonesOfObject"`), "Find Tombstones of Object"},
			{c.getMetricWithFilter(`mo_txn_S3_tombstone_duration_bucket`, `step="3-ReadTombstone"`), "Read Tombstone"},
			{c.getMetricWithFilter(`mo_txn_S3_tombstone_duration_bucket`, `step="4-TransferDeleteRows"`), "Transfer Delete Rows"},
		},
		standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))

	options := append([]row.Option{}, statisticsHistograms...)
	options = append(options, transferTimeSeries)
	options = append(options, transferHistograms...)
	options = append(options, s3CounterGraph)
	options = append(options, s3DurationHistograms...)

	return dashboard.Row(
		"Tombstone Operations",
		options...,
	)
}

func (c *DashboardCreator) initTxnStarcountRow() dashboard.Option {
	pathRate := c.getTimeSeries("StarCount Path Rate",
		[]series{{fmt.Sprintf(`sum(rate(%s[$interval])) by (path)`, c.getMetricWithFilter("mo_txn_starcount_path_total", "")), "path"}},
		timeseries.Span(4))

	durationHistogram := c.getHistogram("StarCount Duration (总耗时)",
		c.getMetricWithFilter(`mo_txn_starcount_duration_seconds_bucket`, ``),
		standardPercentiles(), 6, axis.Unit("s"), axis.Min(0))

	resultRowsHistogram := c.getHistogram("StarCount Result Rows (总行数)",
		c.getMetricWithFilter(`mo_txn_starcount_result_rows_bucket`, ``),
		standardPercentiles(),
		6,
		axis.Min(0))

	estimateHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_starcount_estimate_tombstone_rows_bucket`, ``), "Estimated Tombstone Rows (Tombstone总行数, upper bound)"},
			{c.getMetricWithFilter(`mo_txn_starcount_estimate_tombstone_objects_bucket`, ``), "Estimated Tombstone Objects (Tombstone objects 数量)"},
		},
		standardPercentiles(),
		3,
		axis.Min(0))

	// High ratio = estimate much larger than actual (e.g. 100x) = bad signal
	ratioHistogram := c.getHistogram("Estimate / Actual Ratio (estimate 远大于 actual 时比值大)",
		c.getMetricWithFilter(`mo_txn_starcount_estimate_over_actual_ratio_bucket`, ``),
		standardPercentiles(),
		6,
		axis.Min(1))

	// Appendable data object scan (S3 I/O when counting rows by commit_ts)
	appendableScanDurationHistogram := c.getHistogram("StarCount Appendable Scan Duration (appendable 块扫描 S3 耗时)",
		c.getMetricWithFilter(`mo_txn_starcount_appendable_scan_duration_seconds_bucket`, ``),
		standardPercentiles(), 6, axis.Unit("s"), axis.Min(0))
	appendableObjectsScannedHistogram := c.getHistogram("StarCount Appendable Objects Scanned (每次调用扫描的 appendable 对象数)",
		c.getMetricWithFilter(`mo_txn_starcount_appendable_objects_scanned_bucket`, ``),
		standardPercentiles(),
		6,
		axis.Min(0))

	options := []row.Option{pathRate, durationHistogram, resultRowsHistogram, ratioHistogram, appendableScanDurationHistogram, appendableObjectsScannedHistogram}
	options = append(options, estimateHistograms...)

	return dashboard.Row(
		"StarCount (SELECT COUNT(*) Optimization)",
		options...,
	)
}

func (c *DashboardCreator) initTxnReadSelectivityRow() dashboard.Option {
	// Block filter operations rate: number of blocks with filter operations per second
	// This metric records each block read that performs a filter operation, not high-level filter requests
	readFilterRequestRate := c.getTimeSeries("Block filter operations rate",
		[]series{{fmt.Sprintf("sum(rate(%s[$interval])) by (%s)", c.getMetricWithFilter(`mo_txn_selectivity_count`, `type="readfilter_total"`), c.by), fmt.Sprintf("blocks/sec-{{ %s }}", c.by)}},
		timeseries.Span(4),
	)

	// Read filter completely filtered rate: rate of operations where all rows were filtered (len(sels) == 0)
	// Filtered_count / Total_count gives the ratio of completely filtered operations
	readFilterCompletelyFilteredRate := c.getTimeSeries("Read filter completely filtered rate",
		[]series{{fmt.Sprintf(`sum(rate(%s[$interval])) by (%s) / on(%s) sum(rate(%s[$interval])) by (%s)`, c.getMetricWithFilter(`mo_txn_selectivity_count`, `type="readfilter_filtered"`), c.by, c.by, c.getMetricWithFilter(`mo_txn_selectivity_count`, `type="readfilter_total"`), c.by), fmt.Sprintf("completely-filtered-rate-{{ %s }}", c.by)}},
		timeseries.Span(4),
	)

	// Column read histogram: show per-read column count percentiles
	// P50, P90, P99 of column read count per read operation
	columnReadCountHistogram := c.getHistogram("Column read count per operation",
		c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="read"`),
		[]float64{0.50, 0.90, 0.99},
		6,
		axis.Min(0))

	// Column total histogram: show per-read total column count percentiles
	// P50, P90, P99 of total column count per read operation
	columnTotalCountHistogram := c.getHistogram("Column total count per operation",
		c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="total"`),
		[]float64{0.50, 0.90, 0.99},
		6,
		axis.Min(0))

	// Column read ratio histogram: show ratio (read/total) percentiles
	// P50, P90, P99 of column read ratio per operation
	columnReadRatioHistogram := c.getTimeSeries("Column read ratio per operation",
		[]series{
			{fmt.Sprintf("histogram_quantile(0.50, sum(rate(%s[$interval])) by (le)) / histogram_quantile(0.50, sum(rate(%s[$interval])) by (le))", c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="read"`), c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="total"`)), "P50"},
			{fmt.Sprintf("histogram_quantile(0.90, sum(rate(%s[$interval])) by (le)) / histogram_quantile(0.90, sum(rate(%s[$interval])) by (le))", c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="read"`), c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="total"`)), "P90"},
			{fmt.Sprintf("histogram_quantile(0.99, sum(rate(%s[$interval])) by (le)) / histogram_quantile(0.99, sum(rate(%s[$interval])) by (le))", c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="read"`), c.getMetricWithFilter(`mo_txn_column_read_count_bucket`, `type="total"`)), "P99"},
		},
		timeseries.Span(6),
	)

	return dashboard.Row(
		"Read Selectivity",
		readFilterRequestRate,
		readFilterCompletelyFilteredRate,
		columnReadCountHistogram,
		columnTotalCountHistogram,
		columnReadRatioHistogram,
	)
}

func (c *DashboardCreator) initTxnPKMayBeChangedRow() dashboard.Option {
	histograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_lazy_load_ckp_duration_seconds_bucket`, ``), "Lazy Load Checkpoint"},
			{c.getMetricWithFilter(`mo_txn_pk_exist_in_mem_duration_seconds_bucket`, ``), "Primary Key Exist in Memory"},
		},
		standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))

	options := []row.Option{
		c.getHistogram("Primary Key Duplicate Check Duration",
			c.getMetricWithFilter(`mo_txn_check_pk_dup_duration_seconds_bucket`, ``),
			standardPercentiles(), 6, axis.Unit("s"), axis.Min(0)),
		c.getHistogram("Primary Key Change Detection Duration",
			c.getMetricWithFilter(`mo_txn_pk_may_be_changed_duration_seconds_bucket`, ``),
			standardPercentiles(), 6, axis.Unit("s"), axis.Min(0)),
	}
	options = append(options, histograms...)
	options = append(options,
		c.withMultiGraph("Primary Key Change Detection Paths", 4,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_pk_may_be_changed_total", `type="total"`) + `[$interval]))`, "Total Checks"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_pk_may_be_changed_total", `type="mem_hit"`) + `[$interval]))`, "Memory Hit"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_pk_may_be_changed_total", `type="mem_not_flushed"`) + `[$interval]))`, "Memory Not Flushed"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_pk_may_be_changed_total", `type="persisted"`) + `[$interval]))`, "Persisted Storage"},
			}),
		c.withMultiGraph("Persisted Primary Key Change Check", 3,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_pk_change_check_total", `type="total"`) + `[$interval]))`, "Total Checks"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_pk_change_check_total", `type="changed"`) + `[$interval]))`, "Changed Keys"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_pk_change_check_total", `type="io"`) + `[$interval]))`, "I/O Operations"},
			}))

	return dashboard.Row(
		"Primary Key Operations",
		options...,
	)
}

func (c *DashboardCreator) initTxnOverviewRow() dashboard.Option {
	return dashboard.Row(
		"Transaction Overview",
		c.withMultiGraph("Transaction Requests", 3,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_total", `type="user"`) + `[$interval]))`, "User Transaction"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_total", `type="internal"`) + `[$interval]))`, "Internal Transaction"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_total", `type="leak"`) + `[$interval]))`, "Leaked Transaction"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_total", `type="long-running"`) + `[$interval]))`, "Long Running Transaction"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_total", `type="stuck-in-commit"`) + `[$interval]))`, "Stuck in Commit"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_total", `type="stuck-in-rollback"`) + `[$interval]))`, "Stuck in Rollback"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_statement_total", `type="total"`) + `[$interval]))`, "Statement"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_statement_total", `type="retry"`) + `[$interval]))`, "Statement Retry"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_lock_total", `type="total"`) + `[$interval]))`, "Lock Operations"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_lock_total", `type="local"`) + `[$interval]))`, "Local Lock"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_lock_total", `type="remote"`) + `[$interval]))`, "Remote Lock"},
			}),

		c.withMultiGraph("Commit Operations", 3,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_commit_total", `type="cn"`) + `[$interval]))`, "CN Side"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_commit_total", `type="tn-receive"`) + `[$interval]))`, "TN Receive"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_commit_total", `type="tn-handle"`) + `[$interval]))`, "TN Handle"},
			}),

		c.withMultiGraph("Rollback Operations", 3,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_rollback_total", "") + `[$interval])) by (` + c.by + `)`, "Total Rollback"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_rollback_last_statement_total", "") + `[$interval])) by (` + c.by + `)`, "Rollback Last Statement"},
				{`sum(rate(` + c.getMetricWithFilter("mo_txn_user_rollback_total", "") + `[$interval])) by (` + c.by + `)`, "User Rollback"},
			}),

		c.withMultiGraph("Transaction Queue Status", 3,
			[]series{
				{`sum(` + c.getMetricWithFilter("mo_txn_queue_size", `type="active"`) + `)`, "Active Queue"},
				{`sum(` + c.getMetricWithFilter("mo_txn_queue_size", `type="wait-active"`) + `)`, "Wait Active Queue"},
				{`sum(` + c.getMetricWithFilter("mo_txn_queue_size", `type="commit"`) + `)`, "Commit Queue"},
				{`sum(` + c.getMetricWithFilter("mo_txn_queue_size", `type="lock-rpc"`) + `)`, "Lock RPC Queue"},
			}),
	)
}

func (c *DashboardCreator) initTxnDurationRow() dashboard.Option {
	return dashboard.Row(
		"Transaction Creation",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_txn_life_duration_seconds_bucket`, ``), "Transaction Lifecycle"},
				{c.getMetricWithFilter(`mo_txn_create_duration_seconds_bucket`, `type="total"`), "Total Creation Time"},
				{c.getMetricWithFilter(`mo_txn_create_duration_seconds_bucket`, `type="wait-active"`), "Wait for Active Transaction"},
				{c.getMetricWithFilter(`mo_txn_create_duration_seconds_bucket`, `type="determine-snapshot"`), "Determine Snapshot"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initTxnCommitDurationRow() dashboard.Option {
	return dashboard.Row(
		"Transaction Commit (CN Side)",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter("mo_txn_commit_duration_seconds_bucket", `type="cn"`), "Total Commit Time"},
				{c.getMetricWithFilter(`mo_txn_commit_duration_seconds_bucket`, `type="cn-send"`), "Send Commit Request"},
				{c.getMetricWithFilter(`mo_txn_commit_duration_seconds_bucket`, `type="cn-resp"`), "Receive Commit Response"},
				{c.getMetricWithFilter(`mo_txn_commit_duration_seconds_bucket`, `type="cn-wait-logtail"`), "Wait for Logtail Applied"},
				{c.getMetricWithFilter(`mo_txn_commit_duration_seconds_bucket`, `type="tn"`), "TN Side Processing"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initTxnTNSideRow() dashboard.Option {
	prepareWALHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter("mo_txn_tn_side_duration_seconds_bucket", `step="1-PreparingWait"`), "Preparing Wait"},
			{c.getMetricWithFilter("mo_txn_tn_side_duration_seconds_bucket", `step="2-Preparing"`), "Preparing"},
			{c.getMetricWithFilter("mo_txn_tn_side_duration_seconds_bucket", `step="3-PrepareWalWait"`), "Prepare WAL Wait"},
			{c.getMetricWithFilter("mo_txn_tn_side_duration_seconds_bucket", `step="4-PrepareWal"`), "Prepare WAL"},
			{c.getMetricWithFilter("mo_txn_tn_side_duration_seconds_bucket", `step="5-PreparedWait"`), "Prepared Wait"},
			{c.getMetricWithFilter("mo_txn_tn_side_duration_seconds_bucket", `step="6-Prepared"`), "Prepared"},
		},
		[]float64{0.80, 0.90, 0.95, 0.99}, 3, axis.Unit("s"), axis.Min(0))

	deduplicateHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter("mo_txn_tn_deduplicate_duration_seconds_bucket", `type="append_deduplicate"`), "Append Deduplicate"},
			{c.getMetricWithFilter("mo_txn_tn_deduplicate_duration_seconds_bucket", `type="prePrepare_deduplicate"`), "Pre-Prepare Deduplicate"},
		},
		[]float64{0.80, 0.90, 0.95, 0.99}, 3, axis.Unit("s"), axis.Min(0))

	options := append([]row.Option{}, prepareWALHistograms...)
	options = append(options, deduplicateHistograms...)
	options = append(options,
		c.getHistogram("LogService Append Duration",
			c.getMetricWithFilter("mo_txn_tn_logservice_append_duration_seconds_bucket", ``),
			[]float64{0.50, 0.90, 0.99}, 4, axis.Unit("s"), axis.Min(0)),
		c.getHistogram("Handle Commit Before Transaction Commit",
			c.getMetricWithFilter("mo_txn_tn_side_duration_seconds_bucket", `step="before_txn_commit"`),
			standardPercentiles(), 4, axis.Unit("s"), axis.Min(0)))

	return dashboard.Row(
		"Transaction Processing (TN Side)",
		options...,
	)
}

func (c *DashboardCreator) initTxnStatementDurationRow() dashboard.Option {
	return dashboard.Row(
		"Statement Execution",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="execute"`), "Execute"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="execute-latency"`), "Execute Latency"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="build-plan"`), "Build Plan"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="compile"`), "Compile"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="scan"`), "Scan"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="external-scan"`), "External Scan"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="insert-s3"`), "Insert to S3"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="stats"`), "Statistics"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="resolve"`), "Resolve"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="resolve-udf"`), "Resolve UDF"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="update-stats"`), "Update Statistics"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="update-info-from-zonemap"`), "Update Info from Zone Map"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="update-stats-info-map"`), "Update Stats Info Map"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="nodes"`), "Nodes"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="compileScope"`), "Compile Scope"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="compileQuery"`), "Compile Query"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="compilePlanScope"`), "Compile Plan Scope"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildPlan"`), "Build Plan"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildSelect"`), "Build Select"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildInsert"`), "Build Insert"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildExplain"`), "Build Explain"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildReplace"`), "Build Replace"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildUpdate"`), "Build Update"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildDelete"`), "Build Delete"},
				{c.getMetricWithFilter(`mo_txn_statement_duration_seconds_bucket`, `type="BuildLoad"`), "Build Load"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initTxnStatementsCountRow() dashboard.Option {
	return dashboard.Row(
		"Statements per Transaction",
		c.getMultiHistogram(
			[]series{{c.getMetricWithFilter(`mo_txn_life_statements_total_bucket`, ``), "Statements per Transaction"}},
			standardPercentiles(),
			3)...,
	)
}

func (c *DashboardCreator) initTxnShowAccountsRow() dashboard.Option {
	return dashboard.Row(
		"Show Accounts",
		c.getHistogram("Show Accounts Duration",
			c.getMetricWithFilter(`mo_txn_show_accounts_duration_seconds_bucket`, ``),
			standardPercentiles(), 12, axis.Unit("s"), axis.Min(0)),
	)
}

func (c *DashboardCreator) initTxnLockDurationRow() dashboard.Option {
	lockDurationHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_lock_duration_seconds_bucket`, `type="acquire"`), "Acquire Lock"},
			{c.getMetricWithFilter(`mo_txn_lock_duration_seconds_bucket`, `type="acquire-wait"`), "Acquire Lock Wait"},
			{c.getMetricWithFilter(`mo_txn_unlock_duration_seconds_bucket`, `type="total"`), "Unlock Total"},
			{c.getMetricWithFilter(`mo_txn_unlock_duration_seconds_bucket`, `type="btree-get-lock"`), "Unlock BTree Get Lock"},
			{c.getMetricWithFilter(`mo_txn_unlock_duration_seconds_bucket`, `type="btree-total"`), "Unlock BTree Total"},
			{c.getMetricWithFilter(`mo_txn_unlock_duration_seconds_bucket`, `type="worker-handle"`), "Worker Handle"},
		},
		standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))

	lockStatsHistograms := c.getMultiHistogram(
		[]series{
			{c.getMetricWithFilter(`mo_txn_lock_waiters_total_bucket`, ``), "Number of Waiters per Lock"},
			{c.getMetricWithFilter(`mo_txn_unlock_table_total_bucket`, ``), "Number of Tables per Unlock"},
		},
		standardPercentiles(),
		3)

	options := append([]row.Option{}, lockDurationHistograms...)
	options = append(options, lockStatsHistograms...)

	return dashboard.Row(
		"Lock Operations",
		options...,
	)
}

func (c *DashboardCreator) initTxnMpoolRow() dashboard.Option {
	return dashboard.Row(
		"Memory Pool Operations",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_txn_mpool_duration_seconds_bucket`, `type="new"`), "Allocate"},
				{c.getMetricWithFilter(`mo_txn_mpool_duration_seconds_bucket`, `type="delete"`), "Deallocate"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initTxnReaderDurationRow() dashboard.Option {
	return dashboard.Row(
		"Data Reader",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_txn_reader_duration_seconds_bucket`, `type="block-reader"`), "Block Reader"},
				{c.getMetricWithFilter(`mo_txn_reader_duration_seconds_bucket`, `type="merge-reader"`), "Merge Reader"},
				{c.getMetricWithFilter(`mo_txn_reader_duration_seconds_bucket`, `type="block-merge-reader"`), "Block Merge Reader"},
			},
			[]float64{0.80, 0.90, 0.95, 0.99}, 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initTxnReadSizeRow() dashboard.Option {
	return dashboard.Row(
		"Read Size",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_txn_read_size_bytes_bucket`, `type="total"`), "Total Read Size"},
				{c.getMetricWithFilter(`mo_txn_read_size_bytes_bucket`, `type="s3"`), "S3 Read Size"},
				{c.getMetricWithFilter(`mo_txn_read_size_bytes_bucket`, `type="disk"`), "Disk Read Size"},
			},
			standardPercentiles(), 4, axis.Unit("decbytes"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initTxnExtraWorkspaceQuota() dashboard.Option {
	return dashboard.Row(
		"Extra Workspace Quota",
		c.withGraph("Extra Workspace Quota", 12,
			`sum(`+c.getMetricWithFilter("mo_txn_extra_workspace_quota", ``)+`)`,
			"{{ "+c.by+" }}", axis.Unit("decbytes")),
	)
}
