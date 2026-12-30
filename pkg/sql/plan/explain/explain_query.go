// Copyright 2021 - 2022 Matrix Origin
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

package explain

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

const (
	Label_Table_Name                = "Full table name"
	Label_Table_Columns             = "Columns"
	Label_Total_Columns             = "Total columns"
	Label_Scan_Columns              = "Scan columns"
	Label_List_Expression           = "List of expressions"
	Label_Grouping_Keys             = "Grouping keys"
	Label_Grouping_Hash_Keys        = "Grouping hash keys"
	Label_Agg_Functions             = "Aggregate functions"
	Label_Filter_Conditions         = "Filter conditions"
	Label_Block_Filter_Conditions   = "Block Filter conditions"
	Label_Join_Type                 = "Join type"
	Label_Join_Conditions           = "Join conditions"
	Label_Left_NodeId               = "Left node id"
	Label_Right_NodeId              = "Right node id"
	Label_Sort_Keys                 = "Sort keys"
	Label_List_Values               = "List of values"
	Label_Union_Expressions         = "Union expressions"
	Label_Union_All_Expressions     = "Union all expressions"
	Label_Intersect_Expressions     = "Intersect expressions"
	Label_Intersect_All_Expressions = "Intersect all expressions"
	Label_Minus_Expressions         = "Minus expressions"
	Label_Pre_Insert                = "Pre insert"
	Label_Pre_InsertUk              = "Pre insert uk"
	Label_Pre_InsertSk              = "Pre insert sk"
	Label_Pre_Delete                = "Pre delete"
	Label_Sink                      = "Sink"
	Label_Sink_Scan                 = "Sink scan"
	Label_Recursive_SCAN            = "Recursive scan"
	Label_Recursive_CTE             = "CTE scan"
	Label_Recursive_Dedup_Key       = "Dedup key"
	Label_Lock_Op                   = "Lock op"
	Label_Row_Number                = "Number of rows"
	Label_Offset                    = "Offset"

	Label_Time_Window       = "Time window"
	Label_Partition         = "Partition"
	Label_Fill              = "Fill"
	Label_Boardcast         = "Boardcast"
	Label_Split             = "Split"
	Label_Gather            = "Gather"
	Label_Assert            = "Assert"
	Label_Fuzzy_Filter      = "Fuzzy filter"
	Label_External_Function = "External Function"
	Label_Distinct          = "Distinct"
	Label_Sample            = "Sample"
	Label_Window            = "Window"
	Label_Minus_All         = "Minus All"
	Label_Unique            = "Unique"
	Label_Unknown           = "Unknown"
	Label_Material          = "Material"
	Label_Dedup_Join        = "Dedup join"
	Label_Apply             = "Apply"
	Label_PostDml           = "PostDml"
	Label_Table_Clone       = "Table Clone"
)

const (
	maxDefaultExpandedBackgroundQueries = 2
	Statistic_Unit_ns                   = "ns"
	Statistic_Unit_count                = "count"
	Statistic_Unit_byte                 = "byte"

	maxVerboseBackgroundQueryPrefix = 3
	maxVerboseBackgroundQuerySuffix = 2
)

var _ ExplainQuery = &ExplainQueryImpl{}

type ExplainQueryImpl struct {
	QueryPlan *plan.Query
}

func NewExplainQueryImpl(query *plan.Query) *ExplainQueryImpl {
	return &ExplainQueryImpl{
		QueryPlan: query,
	}
}

func checkPlanOneExpr(ctx context.Context, lines []string, checkExpr string) ([]string, error) {
	for i, line := range lines {
		// regex match checkExpr in line
		match, err := regexp.MatchString(checkExpr, line)
		if err != nil {
			return nil, err
		}
		if match {
			return lines[i:], nil
		}
	}
	return nil, moerr.NewInvalidInputf(ctx, "check expr %s not found", checkExpr)
}

func checkPlan(ctx context.Context, lines []string, checkExpr []string) error {
	if len(checkExpr) == 0 {
		return nil
	}

	remainingLines, err := checkPlanOneExpr(ctx, lines, checkExpr[0])
	if err != nil {
		return err
	}
	return checkPlan(ctx, remainingLines, checkExpr[1:])
}

func (e *ExplainQueryImpl) ExplainPlan(ctx context.Context, buffer *ExplainDataBuffer, options *ExplainOptions) error {
	if options == nil {
		options = NewExplainDefaultOptions()
	}
	if buffer == nil {
		return moerr.NewInvalidInput(ctx, "explain data buffer is nil")
	}
	if options.Format == EXPLAIN_FORMAT_JSON {
		if options.Analyze {
			return moerr.NewNotSupported(ctx, "EXPLAIN ANALYZE FORMAT=JSON is not supported")
		}
		if len(options.CheckExpr) > 0 {
			return moerr.NewNotSupported(ctx, "EXPLAIN FORMAT=JSON does not support CHECK")
		}
		data, err := buildSQLJSONPlan(ctx, e.QueryPlan, options.firstVisit)
		if err != nil {
			return err
		}
		buffer.Start = 0
		buffer.End = 0
		buffer.CurrentLine = 0
		buffer.Lines = []string{string(data)}
		return nil
	}
	if options.Analyze && options.ResultRowsOnly {
		outline := *options
		outline.Analyze = false
		outline.Verbose = false
		// Avoid reporting background-query outcomes or per-operator estimates
		// and counts. Those operators may run before the role-rule filter.
		if err := explainSinglePlan(e.QueryPlan, ctx, buffer, &outline); err != nil {
			return err
		}
		buffer.PushNewLine("Execution details hidden by role policy", false, 0)
		if options.ResultRowsLine != "" {
			buffer.PushNewLine(options.ResultRowsLine, false, 0)
		}
		return checkPlan(ctx, buffer.Lines, options.CheckExpr)
	}
	err := explainPlanTree(e.QueryPlan, ctx, buffer, options)
	if err != nil {
		return err
	}

	if options.Analyze && options.Verbose && options.Format == EXPLAIN_FORMAT_TEXT && len(options.Cardinality) > 0 {
		buffer.PushNewLine("Observed output by node, inputs first (firstLargeGap requires at least 10x and 1000 rows)", false, 0)
		for _, line := range options.Cardinality {
			buffer.PushNewLine(line, false, 0)
		}
	}
	return checkPlan(ctx, buffer.Lines, options.CheckExpr)
}

// ResultRowsLine reports the completed SELECT's client output. The compiler
// places the coordinator Output above execution-time limits and remote merges.
// Dependent and producer operators do not write to that output.
func ResultRowsLine(qry *plan.Query, phy *models.PhyPlan) string {
	if qry == nil || qry.StmtType != plan.Query_SELECT || phy == nil {
		return ""
	}
	var rows int64
	found := false
	for _, scope := range phy.LocalScope {
		root := scope.RootOperator
		if root != nil && root.OpName == vm.Output.String() && root.OpStats != nil {
			rows += root.OpStats.OutputRows
			found = true
		}
	}
	if found {
		return fmt.Sprintf("Result: outputRows=%d", rows)
	}
	return ""
}

func explainPlanTree(qry *plan.Query, ctx context.Context, buffer *ExplainDataBuffer, options *ExplainOptions) error {
	err := explainSinglePlan(qry, ctx, buffer, options)
	if err != nil {
		return err
	}

	if w := sqlplan.ChooseWitness(qry); w != nil && options.Verbose {
		buffer.PushNewLine(fmt.Sprintf("Shared witness scan [%d] eligible on one CN for semi [%d] and anti [%d]", w.Scan, w.Semi, w.Anti), false, 0)
	}
	rounds, executions, backgroundQueries := splitIvfSearchDiagnostics(qry.BackgroundQueries)
	if options.Analyze && len(rounds) > 0 {
		explainIvfSearchDiagnostics(rounds, buffer, options.Verbose)
	}
	if options.Analyze && len(executions) > 0 {
		explainIvfExecutionDiagnostics(executions, buffer)
	}
	if len(backgroundQueries) == 0 {
		return nil
	}

	if !options.Verbose {
		if len(backgroundQueries) <= maxDefaultExpandedBackgroundQueries {
			return explainVerboseBackgroundQueries(backgroundQueries, ctx, buffer, options)
		}
		summary := summarizeBackgroundQueries(&plan.Query{BackgroundQueries: backgroundQueries})
		if summary != "" {
			buffer.PushNewLine(summary, false, 0)
		}
		return nil
	}

	return explainVerboseBackgroundQueries(backgroundQueries, ctx, buffer, options)
}

func splitIvfSearchDiagnostics(backgroundQueries []*plan.Query) (
	[]vectorindex.IvfSearchRoundDiagnostic,
	[]vectorindex.IvfExecutionDiagnostic,
	[]*plan.Query,
) {
	rounds := make([]vectorindex.IvfSearchRoundDiagnostic, 0, len(backgroundQueries))
	executions := make([]vectorindex.IvfExecutionDiagnostic, 0, len(backgroundQueries))
	remaining := make([]*plan.Query, 0, len(backgroundQueries))
	for _, query := range backgroundQueries {
		if diagnostic, ok := vectorindex.DecodeIvfSearchRoundDiagnostic(query); ok {
			rounds = append(rounds, diagnostic)
			continue
		}
		if diagnostic, ok := vectorindex.DecodeIvfExecutionDiagnostic(query); ok {
			executions = append(executions, diagnostic)
			continue
		}
		remaining = append(remaining, query)
	}
	return rounds, executions, remaining
}

func explainIvfExecutionDiagnostics(
	diagnostics []vectorindex.IvfExecutionDiagnostic,
	buffer *ExplainDataBuffer,
) {
	var summary vectorindex.IvfExecutionDiagnostic
	for _, diagnostic := range diagnostics {
		summary.Merge(diagnostic)
	}
	buffer.PushNewLine(fmt.Sprintf(
		"Vector Index Execution: search_count=%d readers=%d metadata_blocks=%d metadata_rows=%d metadata_time_ns=%d centroid_blocks=%d centroid_rows=%d centroid_time_ns=%d entry_blocks_selected=%d entry_blocks_read=%d entry_output_rows=%d entry_time_ns=%d storage_filter_rows=%d:%d vector_rows_scored=%d vector_chunks=%d vector_chunk_cache_hits=%d vector_compressed_bytes=%d vector_decoded_bytes=%d block_topk_rows=%d output_rows=%d selection_filter_time_ns=%d selection_rows=%d selection_list_time_ns=%d selection_list_rows=%d selection_search_time_ns=%d",
		summary.SearchCount,
		summary.ReaderCount,
		summary.MetadataBlocks,
		summary.MetadataRows,
		summary.MetadataTimeNS,
		summary.CentroidBlocks,
		summary.CentroidRows,
		summary.CentroidTimeNS,
		summary.EntryBlocksSelected,
		summary.EntryBlocksRead,
		summary.EntryOutputRows,
		summary.EntryTimeNS,
		summary.StorageFilterInputRows,
		summary.StorageFilterOutputRows,
		summary.VectorRowsScored,
		summary.VectorChunksRead,
		summary.VectorChunkCacheHits,
		summary.VectorCompressedBytes,
		summary.VectorDecodedBytes,
		summary.TopKOutputRows,
		summary.OutputRows,
		summary.SelectionFilterTimeNS,
		summary.SelectionRows,
		summary.SelectionListTimeNS,
		summary.SelectionListRows,
		summary.SelectionSearchTimeNS,
	), false, 0)
}

func explainIvfSearchDiagnostics(
	rounds []vectorindex.IvfSearchRoundDiagnostic,
	buffer *ExplainDataBuffer,
	verbose bool,
) {
	if len(rounds) == 0 {
		return
	}
	if verbose {
		prefix := min(len(rounds), maxVerboseBackgroundQueryPrefix)
		suffixStart := prefix
		if len(rounds) > maxVerboseBackgroundQueryPrefix+maxVerboseBackgroundQuerySuffix {
			suffixStart = len(rounds) - maxVerboseBackgroundQuerySuffix
		}
		for _, round := range rounds[:prefix] {
			buffer.PushNewLine(formatIvfSearchRound(round), false, 0)
		}
		if suffixStart > prefix {
			buffer.PushNewLine(fmt.Sprintf(
				"Vector Index Search Rounds: skipped %d middle round(s)", suffixStart-prefix), false, 0)
			for _, round := range rounds[suffixStart:] {
				buffer.PushNewLine(formatIvfSearchRound(round), false, 0)
			}
		} else {
			for _, round := range rounds[prefix:] {
				buffer.PushNewLine(formatIvfSearchRound(round), false, 0)
			}
		}
	}
	buffer.PushNewLine(summarizeIvfSearchDiagnostics(rounds), false, 0)
	if line, ok := summarizeIvfAutoDecisions(rounds); ok {
		buffer.PushNewLine(line, false, 0)
	}
}

// summarizeIvfAutoDecisions sums the counted rows of every search's auto decision and
// reports the decision, or the number of searches that took each decision when they differ.
func summarizeIvfAutoDecisions(rounds []vectorindex.IvfSearchRoundDiagnostic) (string, bool) {
	var counted, exact, index uint64
	for _, round := range rounds {
		if !round.AutoCounted {
			continue
		}
		counted += round.AutoCount
		exact += round.AutoExact
		index += round.AutoIndex
	}
	var decision string
	switch {
	case exact == 0 && index == 0:
		return "", false
	case index == 0:
		decision = "exact"
	case exact == 0:
		decision = "index"
	default:
		decision = fmt.Sprintf("exact:%d,index:%d", exact, index)
	}
	return fmt.Sprintf("Vector Index Auto Decision: counted_rows=%d decision=%s", counted, decision), true
}

func formatIvfSearchRound(round vectorindex.IvfSearchRoundDiagnostic) string {
	return fmt.Sprintf(
		"Vector Index Search Round %d: bucket_window=%d:%d row_limit=%d output_rows=%d exhausted=%t",
		round.Round,
		round.BucketOffset,
		round.BucketOffset+round.BucketCount,
		round.RowLimit,
		round.OutputRows,
		round.Exhausted,
	)
}

func summarizeIvfSearchDiagnostics(rounds []vectorindex.IvfSearchRoundDiagnostic) string {
	windows := make([]string, 0, len(rounds))
	limits := make([]string, 0, len(rounds))
	searchCount := 0
	emptyRounds := 0
	var bucketsSearched uint64
	for _, round := range rounds {
		if round.Round == 1 {
			searchCount++
		}
		if round.OutputRows == 0 {
			emptyRounds++
		}
		bucketsSearched += round.BucketCount
		windows = append(windows, fmt.Sprintf("%d:%d", round.BucketOffset, round.BucketOffset+round.BucketCount))
		limits = append(limits, strconv.FormatUint(round.RowLimit, 10))
	}
	return fmt.Sprintf(
		"Vector Index Search Summary: search_count=%d round_count=%d buckets_searched=%d bucket_windows=%s row_limits=%s empty_rounds=%d",
		searchCount,
		len(rounds),
		bucketsSearched,
		truncateDiagnosticList(windows),
		truncateDiagnosticList(limits),
		emptyRounds,
	)
}

func truncateDiagnosticList(items []string) string {
	if len(items) <= maxVerboseBackgroundQueryPrefix+maxVerboseBackgroundQuerySuffix {
		return strings.Join(items, ", ")
	}
	visible := append([]string{}, items[:maxVerboseBackgroundQueryPrefix]...)
	visible = append(visible, fmt.Sprintf("...(%d skipped)...",
		len(items)-maxVerboseBackgroundQueryPrefix-maxVerboseBackgroundQuerySuffix))
	visible = append(visible, items[len(items)-maxVerboseBackgroundQuerySuffix:]...)
	return strings.Join(visible, ", ")
}

func explainVerboseBackgroundQueries(backgroundQueries []*plan.Query, ctx context.Context, buffer *ExplainDataBuffer, options *ExplainOptions) error {
	total := len(backgroundQueries)
	if total == 0 {
		return nil
	}

	if total <= maxVerboseBackgroundQueryPrefix+maxVerboseBackgroundQuerySuffix {
		for _, bq := range backgroundQueries {
			if err := explainPlanTree(bq, ctx, buffer, options); err != nil {
				return err
			}
		}
		return nil
	}

	for _, bq := range backgroundQueries[:maxVerboseBackgroundQueryPrefix] {
		if err := explainPlanTree(bq, ctx, buffer, options); err != nil {
			return err
		}
	}

	skipped := total - maxVerboseBackgroundQueryPrefix - maxVerboseBackgroundQuerySuffix
	buffer.PushNewLine(
		fmt.Sprintf("Background Queries: skipped %d middle plan(s); use fewer rounds to inspect every round plan", skipped),
		false,
		0,
	)

	for _, bq := range backgroundQueries[total-maxVerboseBackgroundQuerySuffix:] {
		if err := explainPlanTree(bq, ctx, buffer, options); err != nil {
			return err
		}
	}
	return nil
}

func summarizeBackgroundQueries(qry *plan.Query) string {
	if len(qry.BackgroundQueries) == 0 {
		return ""
	}

	roundCount := len(qry.BackgroundQueries)
	roundLimits := make([]string, 0, roundCount)
	bucketWindows := make([]string, 0, roundCount)
	nextWindowOffset := 0
	emptyRounds := 0

	for _, bq := range qry.BackgroundQueries {
		sql := backgroundQuerySQL(bq)
		if limit, ok := extractSQLLimit(sql); ok {
			roundLimits = append(roundLimits, strconv.FormatUint(uint64(limit), 10))
		}
		if bucketCount, ok := extractSQLInListCount(sql); ok {
			end := nextWindowOffset + bucketCount
			bucketWindows = append(bucketWindows, fmt.Sprintf("%d:%d", nextWindowOffset, end))
			nextWindowOffset = end
		}
		if queryOutputRows(bq) == 0 {
			emptyRounds++
		}
	}

	parts := []string{fmt.Sprintf("Background Queries: round_count=%d", roundCount)}
	if len(bucketWindows) > 0 {
		parts = append(parts, "bucket_windows="+truncateSummaryList(bucketWindows, 4))
	}
	if len(roundLimits) > 0 {
		parts = append(parts, "round_limits="+truncateSummaryList(roundLimits, 4))
	}
	parts = append(parts, fmt.Sprintf("empty_rounds=%d", emptyRounds))
	parts = append(parts, "use EXPLAIN ANALYZE VERBOSE to expand")
	return strings.Join(parts, " ")
}

func backgroundQuerySQL(qry *plan.Query) string {
	if qry == nil {
		return ""
	}
	for _, rootID := range qry.Steps {
		if int(rootID) >= len(qry.Nodes) || qry.Nodes[rootID] == nil {
			continue
		}
		if qry.Nodes[rootID].Stats != nil {
			if sql := qry.Nodes[rootID].Stats.GetSql(); sql != "" {
				return sql
			}
		}
	}
	for _, node := range qry.Nodes {
		if node == nil || node.Stats == nil {
			continue
		}
		if sql := node.Stats.GetSql(); sql != "" {
			return sql
		}
	}
	return ""
}

func extractSQLLimit(sql string) (int, bool) {
	upper := strings.ToUpper(sql)
	idx := strings.LastIndex(upper, " LIMIT ")
	if idx < 0 {
		return 0, false
	}
	value := strings.TrimSpace(sql[idx+len(" LIMIT "):])
	if value == "" {
		return 0, false
	}
	limit, err := strconv.Atoi(value)
	if err != nil {
		return 0, false
	}
	return limit, true
}

func extractSQLInListCount(sql string) (int, bool) {
	upper := strings.ToUpper(sql)
	inIdx := strings.LastIndex(upper, " IN (")
	if inIdx < 0 {
		return 0, false
	}
	listStart := inIdx + len(" IN (")
	listEnd := strings.Index(sql[listStart:], ")")
	if listEnd < 0 {
		return 0, false
	}
	content := strings.TrimSpace(sql[listStart : listStart+listEnd])
	if content == "" {
		return 0, false
	}
	return strings.Count(content, ",") + 1, true
}

func queryOutputRows(qry *plan.Query) int64 {
	if qry == nil {
		return 0
	}
	for _, rootID := range qry.Steps {
		if int(rootID) >= len(qry.Nodes) || qry.Nodes[rootID] == nil {
			continue
		}
		if analyze := qry.Nodes[rootID].AnalyzeInfo; analyze != nil {
			return analyze.OutputRows
		}
	}
	return 0
}

func truncateSummaryList(items []string, maxItems int) string {
	if len(items) <= maxItems {
		return strings.Join(items, ", ")
	}
	visible := append([]string{}, items[:maxItems]...)
	visible = append(visible, "...")
	return strings.Join(visible, ", ")
}

func explainSinglePlan(qry *plan.Query, ctx context.Context, buffer *ExplainDataBuffer, options *ExplainOptions) error {
	nodes := qry.Nodes

	isForest := false
	if len(qry.Steps) > 1 {
		isForest = true
	}

	for index, rootNodeID := range qry.Steps {
		logutil.Debugf("------------------------------------Query Plan-%v ---------------------------------------------", index)
		settings := FormatSettings{buffer: buffer, domains: qry.LocalRuntimeFilterDomains}

		if isForest {
			title := fmt.Sprintf("Plan %v:", index)
			settings.buffer.PushPlanTitle(title)
		}

		err := traversalPlan(ctx, nodes[rootNodeID], nodes, &settings, options)
		if err != nil {
			return err
		}
	}

	return nil
}

func BuildJsonPlan(ctx context.Context, uuid uuid.UUID, options *ExplainOptions, query *plan.Query) *models.ExplainData {
	nodes := query.Nodes
	expdata := models.NewExplainData(uuid)
	for index, rootNodeId := range query.Steps {
		graphData := models.NewGraphData(len(nodes))
		err := PreOrderPlan(ctx, nodes[rootNodeId], nodes, graphData, options)
		if err != nil {
			var errdata *models.ExplainData
			if moErr, ok := err.(*moerr.Error); ok {
				errdata = models.NewExplainDataFail(uuid, moErr.MySQLCode(), moErr.Error())
			} else {
				newError := moerr.NewInternalError(ctx, "An error occurred when plan is serialized to json")
				errdata = models.NewExplainDataFail(uuid, newError.MySQLCode(), newError.Error())
			}
			return errdata
		}
		err = graphData.StatisticsGlobalResource(ctx)
		if err != nil {
			var errdata *models.ExplainData
			if moErr, ok := err.(*moerr.Error); ok {
				errdata = models.NewExplainDataFail(uuid, moErr.MySQLCode(), moErr.Error())
			} else {
				newError := moerr.NewInternalError(ctx, "An error occurred when plan is serialized to json")
				errdata = models.NewExplainDataFail(uuid, newError.MySQLCode(), newError.Error())
			}
			return errdata
		}

		step := models.NewStep(index)
		step.GraphData = *graphData

		expdata.Steps = append(expdata.Steps, *step)
	}
	if stats := statistic.StatsInfoFromContext(ctx); stats != nil {
		expdata.NewPlanStats = stats.Snapshot()
	}
	return expdata
}

func DebugPlan(pl *plan.Plan) string {
	if qry, ok := pl.Plan.(*plan.Plan_Query); ok {
		impl := NewExplainQueryImpl(qry.Query)
		buffer := NewExplainDataBuffer()
		opt := &ExplainOptions{
			Verbose: false,
			Analyze: false,
			Format:  EXPLAIN_FORMAT_TEXT,
		}
		err := impl.ExplainPlan(context.TODO(), buffer, opt)
		if err != nil {
			return fmt.Sprintf("debug plan error %s", err.Error())
		}
		return buffer.ToString()
	} else {
		return "only support to debug query plan"
	}
}

// keyBitmapColumns returns the columns that the scan scanID filters by a join's
// build keys with a filter that may become an exact bitmap.
func keyBitmapColumns(domains []*plan.LocalRuntimeFilterDomain, scanID int32) []string {
	var columns []string
	for _, d := range domains {
		if d == nil || !d.KeyBitmap {
			continue
		}
		for _, target := range d.Targets {
			if target.ScanNodeId == scanID {
				columns = append(columns, target.ColumnName)
			}
		}
	}
	return columns
}

func explainStep(ctx context.Context, step *plan.Node, nodes []*plan.Node, settings *FormatSettings, options *ExplainOptions) error {
	nodedescImpl := NewNodeDescriptionImpl(step)

	if options.Format == EXPLAIN_FORMAT_TEXT {
		basicNodeInfo, err1 := nodedescImpl.GetNodeBasicInfo(ctx, options)
		if err1 != nil {
			return nil
		}
		settings.buffer.PushNewLine(basicNodeInfo, true, settings.level)

		if nodedescImpl.Node.NodeType == plan.Node_SINK_SCAN {
			msg := "DataSource: "
			for i, s := range nodedescImpl.Node.SourceStep {
				if i > 0 {
					msg += ", "
				}
				msg += fmt.Sprintf("Plan %v", s)
			}
			settings.buffer.PushNewLine(msg, false, settings.level)
		}

		if nodedescImpl.Node.NodeType == plan.Node_RECURSIVE_SCAN {
			msg := "DataSource: "
			for i, s := range nodedescImpl.Node.SourceStep {
				if i > 0 {
					msg += ", "
				}
				msg += fmt.Sprintf("Plan %v", s)
			}
			settings.buffer.PushNewLine(msg, false, settings.level)
		}

		if nodedescImpl.Node.NodeType == plan.Node_RECURSIVE_CTE {
			msg := "DataSource: "
			for i, s := range nodedescImpl.Node.SourceStep {
				if i > 0 {
					msg += ", "
				}
				msg += fmt.Sprintf("Plan %v", s)
			}
			settings.buffer.PushNewLine(msg, false, settings.level)
			if keys := recursiveDedupKeyColumns(step.RecursiveDedupKey); len(keys) > 0 {
				settings.buffer.PushNewLine("Dedup Key: "+strings.Join(keys, ", "), false, settings.level)
			} else if key := options.firstVisit; key != nil && key.node == step {
				settings.buffer.PushNewLine("First Visit Key: "+key.columns, false, settings.level)
			}
		}

		// Process verbose optioan information , "Output:"
		if options.Verbose {
			if nodedescImpl.Node.GetProjectList() != nil {
				projecrtInfo, err := nodedescImpl.GetProjectListInfo(ctx, options)
				if err != nil {
					return err
				}
				settings.buffer.PushNewLine(projecrtInfo, false, settings.level)
			}

			if nodedescImpl.Node.NodeType == plan.Node_TABLE_SCAN {
				if nodedescImpl.Node.TableDef != nil {
					tableDef, err := nodedescImpl.GetTableDef(ctx, options)
					if err != nil {
						return err
					}
					settings.buffer.PushNewLine(tableDef, false, settings.level)
				}
			}

			if columns := keyBitmapColumns(settings.domains, step.NodeId); len(columns) != 0 {
				settings.buffer.PushNewLine("Join Key Bitmap: "+strings.Join(columns, ", "), false, settings.level)
			}

			if nodedescImpl.Node.NodeType == plan.Node_VALUE_SCAN {
				if nodedescImpl.Node.RowsetData != nil {
					rowsetDataDescImpl := &RowsetDataDescribeImpl{
						TableDef:   nodedescImpl.Node.TableDef,
						RowsetData: nodedescImpl.Node.RowsetData,
					}
					// Provide a relatively balanced initial capacity [360] for byte slice to prevent multiple memory requests
					buf := bytes.NewBuffer(make([]byte, 0, 360))
					err := rowsetDataDescImpl.GetDescription(ctx, options, buf)
					if err != nil {
						return err
					}
					settings.buffer.PushNewLine(buf.String(), false, settings.level)
				}
			}

			if nodedescImpl.Node.NodeType == plan.Node_LOCK_OP {
				if len(nodedescImpl.Node.LockTargets) > 0 {
					buf := bytes.NewBuffer(make([]byte, 0, 360))
					buf.WriteString("Lock level: ")
					if nodedescImpl.Node.LockTargets[0].LockTable {
						buf.WriteString("Table level lock")
					} else {
						buf.WriteString("Row level lock")
					}
					settings.buffer.PushNewLine(buf.String(), false, settings.level)
				}
			}

			if nodedescImpl.Node.NodeType == plan.Node_MULTI_UPDATE {
				msgInfo, err := nodedescImpl.GetUpdateCtxInfo(ctx, options)
				if err != nil {
					return err
				}
				for _, line := range msgInfo {
					settings.buffer.PushNewLine(line, false, settings.level)
				}
			}

			if nodedescImpl.Node.DedupJoinCtx != nil {
				msgInfo, err := nodedescImpl.GetDedupJoinCtxInfo(ctx, options)
				if err != nil {
					return err
				}
				for _, line := range msgInfo {
					settings.buffer.PushNewLine(line, false, settings.level)
				}
			}

			if nodedescImpl.Node.NodeType == plan.Node_FUZZY_FILTER {
				buf := bytes.NewBuffer(make([]byte, 0, 360))
				buf.WriteString("Build on: ")
				var sinkScan, tableScan *plan.Node
				for _, childNodeID := range step.Children {
					index, err := serachNodeIndex(ctx, childNodeID, nodes)
					if err != nil {
						return err
					}
					childNode := nodes[index]
					if childNode.NodeType == plan.Node_TABLE_SCAN {
						tableScan = childNode
					} else {
						sinkScan = childNode
					}
				}
				buildOnTable := step.FuzzyBuildSide ==
					plan.Node_FUZZY_BUILD_SIDE_TABLE ||
					(step.FuzzyBuildSide ==
						plan.Node_FUZZY_BUILD_SIDE_UNSPECIFIED &&
						(tableScan.Stats.Cost/sinkScan.Stats.Cost) < 0.3)
				if buildOnTable {
					buf.WriteString("TableScan")
					if step.IfInsertFromUnique {
						buf.WriteString(" (InsertFromUnique)")
					}
				} else {
					buf.WriteString("SinkScan")
				}
				settings.buffer.PushNewLine(buf.String(), false, settings.level)
			}
		}

		// print out the actual operation information
		if options.Analyze {
			if nodedescImpl.Node.AnalyzeInfo != nil {
				analyze, err := nodedescImpl.GetActualAnalyzeInfo(ctx, options)
				if err != nil {
					return err
				}
				settings.buffer.PushNewLine(analyze, false, settings.level)
			}
		}

		// Get other node descriptions, such as "Filter:", "Group Key:", "Sort Key:"
		extraInfo, err := nodedescImpl.GetExtraInfo(ctx, options)
		if err != nil {
			return err
		}
		for _, line := range extraInfo {
			settings.buffer.PushNewLine(line, false, settings.level)
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return moerr.NewNYI(ctx, "explain format dot")
	}
	return nil
}

func traversalPlan(ctx context.Context, node *plan.Node, Nodes []*plan.Node, settings *FormatSettings, options *ExplainOptions) error {
	if node == nil {
		return nil
	}
	err1 := explainStep(ctx, node, Nodes, settings, options)
	if err1 != nil {
		return err1
	}
	settings.level++
	// Recursive traversal Query Plan
	if len(node.Children) > 0 {
		for _, childNodeID := range node.Children {
			index, err := serachNodeIndex(ctx, childNodeID, Nodes)
			if err != nil {
				return err
			}
			err = traversalPlan(ctx, Nodes[index], Nodes, settings, options)
			if err != nil {
				return err
			}
		}
	}
	settings.level--
	return nil
}

// serach target node's index in Nodes slice
func serachNodeIndex(ctx context.Context, nodeID int32, Nodes []*plan.Node) (int32, error) {
	for i, node := range Nodes {
		if node.NodeId == nodeID {
			return int32(i), nil
		}
	}
	return -1, moerr.NewInvalidInputf(ctx, "invliad plan nodeID %d", nodeID)
}

func PreOrderPlan(ctx context.Context, node *plan.Node, Nodes []*plan.Node, graphData *models.GraphData, options *ExplainOptions) error {
	if node != nil {
		newNode, err := ConvertNode(ctx, node, options)
		if err != nil {
			return err
		}
		graphData.Nodes = append(graphData.Nodes, *newNode)
		if len(node.Children) > 0 {
			for _, childNodeID := range node.Children {
				index, err2 := serachNodeIndex(ctx, childNodeID, Nodes)
				if err2 != nil {
					return err2
				}

				edge := buildEdge(node, Nodes[index], index)
				graphData.Edges = append(graphData.Edges, *edge)

				err = PreOrderPlan(ctx, Nodes[index], Nodes, graphData, options)
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}
