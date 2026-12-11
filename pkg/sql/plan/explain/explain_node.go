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
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
)

var _ NodeDescribe = &NodeDescribeImpl{}

const MB = 1024 * 1024
const GB = MB * 1024
const MILLION = 1000000

type NodeDescribeImpl struct {
	Node *plan.Node
}

func NewNodeDescriptionImpl(node *plan.Node) *NodeDescribeImpl {
	return &NodeDescribeImpl{
		Node: node,
	}
}

const TableScan = "Table Scan"
const IndexTableScan = "Index Table Scan"
const ExternalScan = "External Scan"

// mongodbExplainOperation also recognizes the planner-form selector. The
// execution compiler later removes __mo_query predicates and stores validated
// BSON on MongoScan, but EXPLAIN renders the logical plan before that step. It
// must still report the operation without rendering the source query text.
func mongodbExplainOperation(ctx context.Context, node *plan.Node, scan *plan.MongoScan) (string, string) {
	operation := "find"
	digest := "none"
	if scan.UserQueryKind != 0 {
		switch scan.UserQueryKind {
		case int32(sqlmongodb.UserQueryFilter):
			operation = "find-filter"
		case int32(sqlmongodb.UserQueryPipeline):
			operation = "aggregate"
		default:
			operation = "invalid"
		}
		digest = scan.UserQueryDigest
	} else if source, found, valid := mongodbExplainQuerySource(node); found {
		// The compiler can evaluate constant expressions that EXPLAIN cannot
		// reduce without a process. Keep those shapes redacted and describe them
		// generically instead of incorrectly calling a supported constant invalid.
		operation = "explicit"
		if valid {
			query, err := sqlmongodb.ParseUserQuery(ctx, source)
			if err == nil {
				switch query.Kind {
				case sqlmongodb.UserQueryFilter:
					operation = "find-filter"
				case sqlmongodb.UserQueryPipeline:
					operation = "aggregate"
				}
				digest = query.Digest
			}
		}
	}
	if len(digest) > 12 {
		digest = digest[:12]
	}
	return operation, digest
}

// mongodbExplainQuerySource extracts the one simple constant equality form
// accepted by the MongoDB MVP. Any expression that references the synthetic
// column remains sensitive even when its shape is invalid, so callers redact
// it independently of this return value.
func mongodbExplainQuerySource(node *plan.Node) (source string, found, valid bool) {
	count := 0
	for _, filter := range node.FilterList {
		if !mongodbExplainExprUsesQueryColumn(node, filter) {
			continue
		}
		found = true
		function := filter.GetF()
		if function == nil || function.Func == nil || function.Func.ObjName != "=" || len(function.Args) != 2 {
			continue
		}
		for index := range 2 {
			if !mongodbExplainExprUsesQueryColumn(node, function.Args[index]) {
				continue
			}
			literal := function.Args[1-index].GetLit()
			if literal == nil {
				continue
			}
			if _, ok := literal.Value.(*plan.Literal_Sval); !ok {
				continue
			}
			count++
			source = literal.GetSval()
			break
		}
	}
	return source, found, count == 1
}

func mongodbExplainExprUsesQueryColumn(node *plan.Node, expr *plan.Expr) bool {
	if node == nil || expr == nil {
		return false
	}
	switch typed := expr.Expr.(type) {
	case *plan.Expr_Col:
		if typed.Col == nil {
			return false
		}
		position := int(typed.Col.ColPos)
		if node.TableDef != nil && position >= 0 && position < len(node.TableDef.Cols) {
			return catalog.IsForeignQueryCol(node.TableDef.Cols[position].Name, node.TableDef.Cols[position].ColId)
		}
		// Planner expressions normally retain a valid ColPos. Preserve the
		// conservative name-only fallback for incomplete diagnostic-only nodes,
		// but never mistake a valid legacy column with this name for the
		// synthetic carrier.
		return strings.EqualFold(typed.Col.Name, catalog.ExternalQuery)
	case *plan.Expr_F:
		if typed.F == nil {
			return false
		}
		for _, argument := range typed.F.Args {
			if mongodbExplainExprUsesQueryColumn(node, argument) {
				return true
			}
		}
	case *plan.Expr_List:
		if typed.List == nil {
			return false
		}
		for _, item := range typed.List.List {
			if mongodbExplainExprUsesQueryColumn(node, item) {
				return true
			}
		}
	}
	return false
}

func explainFilterList(node *plan.Node) []*plan.Expr {
	if node == nil {
		return nil
	}
	if node.ExternScan == nil || node.ExternScan.MongodbScan == nil {
		return node.FilterList
	}
	filters := make([]*plan.Expr, 0, len(node.FilterList))
	for _, filter := range node.FilterList {
		if !mongodbExplainExprUsesQueryColumn(node, filter) {
			filters = append(filters, filter)
		}
	}
	return filters
}

func (ndesc *NodeDescribeImpl) GetNodeBasicInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 400))
	var pname string /* node type name for text output */

	// Get the Node Name
	switch ndesc.Node.NodeType {
	case plan.Node_UNKNOWN:
		pname = "UnKnow Node"
	case plan.Node_VALUE_SCAN:
		pname = "Values Scan"
	case plan.Node_TABLE_SCAN:
		pname = TableScan
		if ndesc.Node.IndexScanInfo.IsIndexScan {
			pname = IndexTableScan
		}
	case plan.Node_EXTERNAL_SCAN:
		pname = ExternalScan
	case plan.Node_MATERIAL_SCAN:
		pname = "Material Scan"
	case plan.Node_PROJECT:
		pname = "Project"
	case plan.Node_EXTERNAL_FUNCTION:
		pname = "External Function"
	case plan.Node_MATERIAL:
		pname = "Material"
	case plan.Node_SINK:
		pname = "Sink"
	case plan.Node_SINK_SCAN:
		pname = "Sink Scan"
	case plan.Node_RECURSIVE_SCAN:
		pname = "Recursive Scan"
	case plan.Node_RECURSIVE_CTE:
		pname = "CTE Scan"
	case plan.Node_AGG:
		pname = "Aggregate"
	case plan.Node_DISTINCT:
		pname = "Distinct"
	case plan.Node_FILTER:
		pname = "Filter"
	case plan.Node_JOIN:
		pname = "Join"
	case plan.Node_SAMPLE:
		pname = "Sample"
	case plan.Node_SORT:
		pname = "Sort"
	case plan.Node_ADAPTIVE_TOP:
		pname = "Adaptive Top"
	case plan.Node_VECTOR_QUERY_TOP:
		pname = "Scalar Vector Query"
	case plan.Node_VECTOR_QUERY_SOURCE:
		pname = "Scalar Vector Source"
	case plan.Node_PARTITION:
		pname = "Partition"
		if ndesc.Node.Limit != nil && ndesc.Node.PartitionByCount > 0 {
			pname = "Partition Top N"
		} else if ndesc.Node.PartitionAlgorithm == plan.Node_PARTITION_ALGORITHM_HASH {
			pname = "Hash Partition"
		}
	case plan.Node_UNION:
		pname = "Union"
	case plan.Node_UNION_ALL:
		pname = "Union All"
	case plan.Node_UNIQUE:
		pname = "Unique"
	case plan.Node_WINDOW:
		pname = "Window"
	case plan.Node_TIME_WINDOW:
		pname = "Time window"
	case plan.Node_FILL:
		pname = "Fill"
	case plan.Node_BROADCAST:
		pname = "Broadcast"
	case plan.Node_SPLIT:
		pname = "Split"
	case plan.Node_GATHER:
		pname = "Gather"
	case plan.Node_ASSERT:
		pname = "Assert"
	case plan.Node_INSERT:
		pname = "Insert"
	case plan.Node_DELETE:
		pname = "Delete"
	case plan.Node_INTERSECT:
		pname = "Intersect"
	case plan.Node_INTERSECT_ALL:
		pname = "Intersect All"
	case plan.Node_MINUS:
		pname = "Minus"
	case plan.Node_MINUS_ALL:
		pname = "Minus All"
	case plan.Node_FUNCTION_SCAN:
		pname = "Table Function"
	case plan.Node_INDEX_SEARCH_SCAN:
		pname = IndexSearchScanLabel(ndesc.Node.IndexSearchScan)
	case plan.Node_PRE_INSERT:
		pname = "PreInsert"
	case plan.Node_PRE_INSERT_UK:
		pname = "PreInsert UniqueKey"
	case plan.Node_PRE_INSERT_SK:
		pname = "PreInsert SecondaryKey"
	case plan.Node_ODKU_OVERLAY:
		pname = "OdkuOverlay"
	case plan.Node_FUZZY_FILTER:
		pname = "Fuzzy Filter for duplicate key"
	case plan.Node_LOCK_OP:
		pname = "Lock"
	case plan.Node_APPLY:
		if ndesc.Node.ApplyType == plan.Node_OUTERAPPLY {
			pname = "OUTER APPLY"
		} else {
			pname = "CROSS APPLY"
		}
	case plan.Node_MULTI_UPDATE:
		pname = "Multi Update"
	case plan.Node_POSTDML:
		pname = "Post DML"
	default:
		panic("error node type")
	}

	// Get Node's operator object info ,such as table, view
	if options.Format == EXPLAIN_FORMAT_TEXT {
		if options.Verbose {
			buf.WriteString(fmt.Sprintf("%s[%d]", pname, ndesc.Node.NodeId))
		} else {
			buf.WriteString(pname)
		}

		switch ndesc.Node.NodeType {
		case plan.Node_VALUE_SCAN:
			buf.WriteString(" \"*VALUES*\" ")
		case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_MATERIAL_SCAN, plan.Node_INSERT:
			buf.WriteString(" on ")
			if ndesc.Node.ObjRef != nil {
				if ndesc.Node.IndexScanInfo.IsIndexScan {
					buf.WriteString(ndesc.Node.IndexScanInfo.BelongToTable + "." + ndesc.Node.IndexScanInfo.IndexName)
				} else {
					buf.WriteString(ndesc.Node.ObjRef.GetSchemaName() + "." + ndesc.Node.ObjRef.GetObjName())
				}
			} else if ndesc.Node.TableDef != nil {
				buf.WriteString(ndesc.Node.TableDef.GetName())
			}
			if ndesc.Node.Stats.ForceOneCN {
				buf.WriteString(" [ForceOneCN]")
			}
		case plan.Node_FUNCTION_SCAN:
			buf.WriteString(" on ")
			if ndesc.Node.TableDef != nil && ndesc.Node.TableDef.TblFunc != nil {
				buf.WriteString(ndesc.Node.TableDef.TblFunc.Name)
			}
		case plan.Node_INDEX_SEARCH_SCAN:
			buf.WriteString(" on ")
			if spec := ndesc.Node.IndexSearchScan; spec != nil && spec.Index != nil {
				buf.WriteString(spec.Index.IndexName)
				if spec.DistanceFunction != "" {
					buf.WriteString(" [")
					buf.WriteString(spec.DistanceFunction)
					buf.WriteString("]")
				}
				if work := spec.ScanWork; work != nil && !options.ResultRowsOnly {
					fmt.Fprintf(buf, " [Estimated Scan Rows: %.0f, Blocks: %d, Vector Bytes/Row: %.0f, Objects: %d, Planned DOP: %d]",
						work.Rows, work.Blocks, work.VectorBytesPerRow, work.Objects, ndesc.Node.Stats.GetDop())
				}
			}
		case plan.Node_DELETE:
			buf.WriteString(" on ")
			if ndesc.Node.DeleteCtx != nil {
				ctx := ndesc.Node.DeleteCtx.Ref
				buf.WriteString(ctx.SchemaName + "." + ctx.ObjName)
			}
		case plan.Node_PRE_INSERT:
			buf.WriteString(" on ")
			if ndesc.Node.PreInsertCtx != nil {
				if ndesc.Node.PreInsertCtx.Ref != nil {
					buf.WriteString(ndesc.Node.PreInsertCtx.Ref.GetSchemaName() + "." + ndesc.Node.PreInsertCtx.Ref.GetObjName())
				} else if ndesc.Node.PreInsertCtx.TableDef != nil {
					buf.WriteString(ndesc.Node.TableDef.GetName())
				}
			}
		case plan.Node_POSTDML:
			buf.WriteString(" on ")
			if ndesc.Node.PostDmlCtx != nil && ndesc.Node.PostDmlCtx.Ref != nil {
				buf.WriteString(ndesc.Node.PostDmlCtx.Ref.GetSchemaName() + "." + ndesc.Node.PostDmlCtx.Ref.GetObjName())
			}
		case plan.Node_ODKU_OVERLAY:
			buf.WriteString(" on ")
			if ndesc.Node.OdkuOverlayCtx != nil && ndesc.Node.OdkuOverlayCtx.BaseObjRef != nil {
				buf.WriteString(ndesc.Node.OdkuOverlayCtx.BaseObjRef.GetSchemaName() + "." + ndesc.Node.OdkuOverlayCtx.BaseObjRef.GetObjName())
			}
		}
	}

	// Get Costs info of Node
	if options.Format == EXPLAIN_FORMAT_TEXT {
		//result += " (cost=%.2f..%.2f rows=%.0f width=%f)"
		if options.Verbose {
			costDescImpl := &CostDescribeImpl{
				Stats: ndesc.Node.GetStats(),
			}
			err := costDescImpl.GetDescription(ctx, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetActualAnalyzeInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 400))
	buf.WriteString("Analyze: ")
	if ndesc.Node.AnalyzeInfo != nil {
		impl := NewAnalyzeInfoDescribeImpl(ndesc.Node.AnalyzeInfo)
		options.NodeType = ndesc.Node.NodeType
		err := impl.GetDescription(ctx, options, buf)
		if err != nil {
			return "", err
		}
	} else {
		buf.WriteString("timeConsumed=0ns waitTime=0ns inputRows=0  outputRows=0 inputSize=0 bytes outputSize:0 bytes, memorySize=0 bytes")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetTableDef(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Table: ")
	if ndesc.Node.NodeType == plan.Node_TABLE_SCAN {
		tableDef := ndesc.Node.TableDef
		buf.WriteString("'" + tableDef.Name + "' (")
		first := true
		for i, col := range tableDef.Cols {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			buf.WriteString(strconv.Itoa(i) + ":'" + col.Name + "'")
		}
		buf.WriteString(")")

		if ndesc.Node.Stats.HashmapStats.Shuffle {
			shuffleType := ndesc.Node.Stats.HashmapStats.ShuffleType
			var firstSortColName string
			if tableDef.ClusterBy != nil {
				firstSortColName = util.GetClusterByFirstColumn(tableDef.ClusterBy.Name)
			} else {
				firstSortColName = tableDef.Pkey.Names[0]
			}

			if ndesc.Node.Stats.HashmapStats.ShuffleMethod == plan.ShuffleMethod_Reuse {
				buf.WriteString(" shuffle: REUSE")
			} else {
				if shuffleType == plan.ShuffleType_Hash {
					buf.WriteString(" shuffle: hash(")
					buf.WriteString(firstSortColName)
					buf.WriteString(")")
				} else {
					buf.WriteString(" shuffle: range(")
					buf.WriteString(firstSortColName)
					buf.WriteString(")")
				}

				if ndesc.Node.Stats.HashmapStats.ShuffleTypeForMultiCN == plan.ShuffleTypeForMultiCN_Hybrid {
					buf.WriteString(" HYBRID ")
				}
			}
		}
	} else {
		panic("implement me")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetExtraInfo(ctx context.Context, options *ExplainOptions) ([]string, error) {
	lines := make([]string, 0)

	if ndesc.Node.NodeType == plan.Node_EXTERNAL_SCAN &&
		ndesc.Node.GetExternScan() != nil &&
		ndesc.Node.GetExternScan().GetIcebergScan() != nil {
		icebergInfo, err := ndesc.GetIcebergScanInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, icebergInfo)
	}
	if ndesc.Node.NodeType == plan.Node_EXTERNAL_SCAN &&
		ndesc.Node.GetExternScan() != nil && ndesc.Node.GetExternScan().GetMongodbScan() != nil {
		scan := ndesc.Node.GetExternScan().GetMongodbScan()
		pushed := 0
		var countPredicate func(*plan.MongoPredicate)
		countPredicate = func(predicate *plan.MongoPredicate) {
			if predicate == nil {
				return
			}
			if predicate.Op != plan.MongoPredicateOp_MONGO_PREDICATE_AND {
				pushed++
			}
			for _, child := range predicate.Children {
				countPredicate(child)
			}
		}
		countPredicate(scan.PushedPredicate)
		operation, queryDigest := mongodbExplainOperation(ctx, ndesc.Node, scan)
		if scan.EmptyResult {
			operation = "empty"
		}
		lines = append(lines, fmt.Sprintf("MongoDB Scan: table=%d columns=%d pushed=%d residual=%s operation=%s query_digest=%s",
			scan.TableId, len(scan.Columns), pushed, scan.ResidualFilterDigest, operation, queryDigest))
	}

	// Get Sort list info
	if len(ndesc.Node.OrderBy) > 0 {
		if ndesc.Node.NodeType == plan.Node_PARTITION && ndesc.Node.Limit != nil &&
			ndesc.Node.PartitionByCount > 0 && int(ndesc.Node.PartitionByCount) < len(ndesc.Node.OrderBy) {
			for _, item := range []struct {
				label string
				specs []*plan.OrderBySpec
			}{
				{label: "Partition Key: ", specs: ndesc.Node.OrderBy[:ndesc.Node.PartitionByCount]},
				{label: "Sort Key: ", specs: ndesc.Node.OrderBy[ndesc.Node.PartitionByCount:]},
			} {
				buf := bytes.NewBuffer(make([]byte, 0, 300))
				buf.WriteString(item.label)
				if err := NewOrderByDescribeImpl(item.specs).GetDescription(ctx, options, buf); err != nil {
					return nil, err
				}
				lines = append(lines, buf.String())
			}
		} else {
			orderByInfo, err := ndesc.GetOrderByInfo(ctx, options)
			if err != nil {
				return nil, err
			}
			lines = append(lines, orderByInfo)
		}
	}

	// Get Sort list info
	if ndesc.Node.IndexReaderParam != nil {
		orderByInfo, err := ndesc.GetIndexReaderParamInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, orderByInfo)
	}

	// Get Join type info
	if ndesc.Node.NodeType == plan.Node_JOIN {
		joinTypeInfo, err := ndesc.GetJoinTypeInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, joinTypeInfo)
	}

	// Get Join Condition info
	if len(ndesc.Node.OnList) > 0 {
		joinOnInfo, err := ndesc.GetJoinConditionInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, joinOnInfo)
	}

	// Get Group key info
	if len(ndesc.Node.GroupBy) > 0 {
		groupByInfo, err := ndesc.GetGroupByInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, groupByInfo)
		if len(ndesc.Node.GroupByHashKey) > 0 {
			hashKeyInfo, err := ndesc.getGroupByHashKeyInfo(ctx, options)
			if err != nil {
				return nil, err
			}
			lines = append(lines, hashKeyInfo)
		}
	}
	if ndesc.Node.NodeType == plan.Node_TIME_WINDOW && ndesc.Node.GapFillMode == plan.Node_GAP_FILL_PARTITION {
		lines = append(lines, "Gap Fill: Partition")
	}

	if ndesc.Node.NodeType == plan.Node_FILL {
		fillCoslInfo, err := ndesc.GetFillColsInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fillCoslInfo)
		fillModelInfo, err := ndesc.GetFillModeInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fillModelInfo)
	}

	// Get Aggregate function info
	if len(ndesc.Node.AggList) > 0 && ndesc.Node.NodeType != plan.Node_FILL {
		var listInfo string
		var err error
		if ndesc.Node.NodeType == plan.Node_SAMPLE {
			listInfo, err = ndesc.GetSampleFuncInfo(ctx, options)
		} else {
			listInfo, err = ndesc.GetAggregationInfo(ctx, options)
		}
		if err != nil {
			return nil, err
		}
		lines = append(lines, listInfo)
	}

	// Get Window function info
	if ndesc.Node.NodeType == plan.Node_WINDOW {
		windowSpecListInfo, err := ndesc.GetWindowSpectListInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, windowSpecListInfo)
	}

	// Get Filter list info
	if len(ndesc.Node.FilterList) > 0 {
		filterInfo, err := ndesc.GetFilterConditionInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		if filterInfo != "" {
			lines = append(lines, filterInfo)
		}
	}

	// Get Block Filter list info
	if len(ndesc.Node.BlockFilterList) > 0 {
		filterInfo, err := ndesc.GetBlockFilterConditionInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		lines = append(lines, filterInfo)
	}

	if len(ndesc.Node.RuntimeFilterProbeList) > 0 {
		filterInfo, err := ndesc.GetRuntimeFilteProbeInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		if len(filterInfo) > 0 {
			lines = append(lines, filterInfo)
		}
	}

	if len(ndesc.Node.RuntimeFilterBuildList) > 0 {
		filterInfo, err := ndesc.GetRuntimeFilterBuildInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		if len(filterInfo) > 0 {
			lines = append(lines, filterInfo)
		}
	}

	// Get Limit And Offset info
	if ndesc.Node.Limit != nil {
		buf := bytes.NewBuffer(make([]byte, 0, 160))
		buf.WriteString("Limit: ")
		err := describeExpr(ctx, ndesc.Node.Limit, options, buf)
		if err != nil {
			return nil, err
		}
		if ndesc.Node.Offset != nil {
			buf.WriteString(", Offset: ")
			err := describeExpr(ctx, ndesc.Node.Offset, options, buf)
			if err != nil {
				return nil, err
			}
		}
		lines = append(lines, buf.String())
	}

	if len(ndesc.Node.SendMsgList) > 0 {
		msgInfo, err := ndesc.GetSendMessageInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		if len(msgInfo) > 0 {
			lines = append(lines, msgInfo)
		}
	}

	if len(ndesc.Node.RecvMsgList) > 0 {
		msgInfo, err := ndesc.GetRecvMessageInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		if len(msgInfo) > 0 {
			lines = append(lines, msgInfo)
		}
	}

	if ndesc.Node.NodeType == plan.Node_FUNCTION_SCAN || ndesc.Node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		msg, err := ndesc.GetFullTextSql(ctx, options)
		if err != nil {
			return nil, err
		}
		if len(msg) > 0 {
			lines = append(lines, msg)
		}
	}
	if ndesc.Node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		msg, err := ndesc.GetIndexSearchScanInfo(ctx, options)
		if err != nil {
			return nil, err
		}
		if msg != "" {
			lines = append(lines, msg)
		}
	}
	return lines, nil
}

func (ndesc *NodeDescribeImpl) GetIndexSearchScanInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	spec := ndesc.Node.GetIndexSearchScan()
	if spec == nil || spec.GetIndex() == nil {
		return "", nil
	}
	buf := bytes.NewBuffer(make([]byte, 0, 192))
	isFulltext := isFulltextIndexSearchScan(spec)
	if !isFulltext {
		buf.WriteString("Vector Index: ")
		buf.WriteString(spec.GetIndex().GetIndexName())
		buf.WriteString(", Metric: ")
		buf.WriteString(spec.GetDistanceFunction())
	} else {
		buf.WriteString("Fulltext Index: ")
		buf.WriteString(spec.GetIndex().GetIndexName())
	}
	if spec.GetCandidateLimit() != nil {
		buf.WriteString(", Candidate Limit: ")
		if err := describeExpr(ctx, spec.GetCandidateLimit(), options, buf); err != nil {
			return "", err
		}
	}
	// Keep the compact fulltext summary stable; explicit VERBOSE includes its
	// static semantics. SQL JSON requests the complete settings separately.
	if !isFulltext || options != nil && options.Verbose {
		settings, err := indexSearchScanSettings(spec, options != nil && options.Verbose)
		if err != nil {
			return "", err
		}
		for _, setting := range settings {
			buf.WriteString(", ")
			buf.WriteString(setting)
		}
	}
	for _, knob := range []struct {
		name  string
		value uint64
	}{
		{"Internal Top-K", spec.GetInternalTopk()},
		{"Max Internal Top-K", spec.GetMaxInternalTopk()},
		{"Max NProbe", spec.GetMaxNprobe()},
	} {
		if knob.value != 0 {
			buf.WriteString(", ")
			buf.WriteString(knob.name)
			buf.WriteString(": ")
			buf.WriteString(strconv.FormatUint(knob.value, 10))
		}
	}
	if len(spec.GetPreFilters()) > 0 {
		buf.WriteString(", Index Filter: ")
		filters := NewExprListDescribeImpl(spec.GetPreFilters())
		if err := filters.GetDescription(ctx, options, buf); err != nil {
			return "", err
		}
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetIcebergScanInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	scan := ndesc.Node.GetExternScan().GetIcebergScan()
	parts := []string{
		"catalog_id=" + strconv.FormatUint(scan.GetCatalogId(), 10),
	}
	if scan.GetMappingId() != 0 {
		parts = append(parts, "mapping_id="+strconv.FormatUint(scan.GetMappingId(), 10))
	}
	if scan.GetNamespace() != "" {
		parts = append(parts, "namespace="+scan.GetNamespace())
	}
	if scan.GetTable() != "" {
		parts = append(parts, "table="+scan.GetTable())
	}
	if scan.GetRef() != "" {
		parts = append(parts, "ref="+scan.GetRef())
	}
	if scan.GetSnapshotId() != 0 {
		parts = append(parts, "snapshot_id="+strconv.FormatInt(scan.GetSnapshotId(), 10))
	}
	if scan.GetTimestampAsOf() != 0 {
		parts = append(parts, "timestamp_as_of_ms="+strconv.FormatInt(scan.GetTimestampAsOf(), 10))
	}
	if scan.GetReadMode() != "" {
		parts = append(parts, "read_mode="+scan.GetReadMode())
	}
	if len(scan.GetProjectedFieldIds()) > 0 {
		parts = append(parts, fmt.Sprintf("projected_field_ids=%v", scan.GetProjectedFieldIds()))
	}
	if scan.GetFilterDigest() != "" {
		parts = append(parts, "filter_digest="+scan.GetFilterDigest())
	}
	parts = append(parts, fmt.Sprintf("residual_filter=%t", len(ndesc.Node.GetFilterList()) > 0 || scan.GetFilterDigest() != ""))
	return "Iceberg: " + strings.Join(parts, ", "), nil
}

func (ndesc *NodeDescribeImpl) GetFullTextSql(ctx context.Context, options *ExplainOptions) (string, error) {
	if options.Verbose && ndesc.Node.Stats != nil && len(ndesc.Node.Stats.Sql) > 0 {
		result := "Sql: " + ndesc.Node.Stats.Sql
		return result, nil
	}
	return "", nil
}

func (ndesc *NodeDescribeImpl) GetProjectListInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 400))
	buf.WriteString("Output: ")
	exprs := NewExprListDescribeImpl(ndesc.Node.ProjectList)
	err := exprs.GetDescription(ctx, options, buf)
	if err != nil {
		return "", err
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetJoinTypeInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	result := "Join Type: "
	switch ndesc.Node.JoinType {
	case plan.Node_OUTER:
		// FULL OUTER JOIN — IsRightJoin here is just an internal build-side flag
		// (we always use the right side as hash build for FOJ), not a semantic swap.
		result += "FULL OUTER"
	default:
		if ndesc.Node.IsRightJoin && ndesc.Node.JoinType != plan.Node_RIGHT {
			result += "RIGHT " + ndesc.Node.JoinType.String()
		} else {
			result += ndesc.Node.JoinType.String()
		}
	}
	if ndesc.Node.JoinType == plan.Node_DEDUP {
		result += " (" + ndesc.Node.OnDuplicateAction.String() + ")"
	}
	if ndesc.Node.Stats.HashmapStats != nil && ndesc.Node.Stats.HashmapStats.HashOnPK {
		result += "   hashOnPK"
	}
	return result, nil
}

func (ndesc *NodeDescribeImpl) GetJoinConditionInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Join Cond: ")
	exprs := NewExprListDescribeImpl(ndesc.Node.OnList)
	err := exprs.GetDescription(ctx, options, buf)
	if err != nil {
		return "", err
	}

	if ndesc.Node.Stats.HashmapStats.Shuffle {
		idx := ndesc.Node.Stats.HashmapStats.ShuffleColIdx
		shuffleType := ndesc.Node.Stats.HashmapStats.ShuffleType
		var hashCol *plan.Expr
		switch exprImpl := ndesc.Node.OnList[idx].Expr.(type) {
		case *plan.Expr_F:
			hashCol = exprImpl.F.Args[0]
		}

		if ndesc.Node.Stats.HashmapStats.ShuffleMethod == plan.ShuffleMethod_Reuse {
			buf.WriteString(" shuffle: REUSE")
		} else {
			if shuffleType == plan.ShuffleType_Hash {
				buf.WriteString(" shuffle: hash(")
				err := describeExpr(ctx, hashCol, options, buf)
				if err != nil {
					return "", err
				}
				buf.WriteString(")")
			} else {
				buf.WriteString(" shuffle: range(")
				err := describeExpr(ctx, hashCol, options, buf)
				if err != nil {
					return "", err
				}
				buf.WriteString(")")
			}

			if ndesc.Node.Stats.HashmapStats.ShuffleTypeForMultiCN == plan.ShuffleTypeForMultiCN_Hybrid {
				buf.WriteString(" HYBRID ")
			}
		}
	}

	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetUpdateCtxInfo(ctx context.Context, options *ExplainOptions) ([]string, error) {
	var lines []string
	if options.Format == EXPLAIN_FORMAT_TEXT {
		for _, updateCtx := range ndesc.Node.UpdateCtxList {
			buf := bytes.NewBuffer(make([]byte, 0, 512))
			buf.WriteString("Table: " + updateCtx.TableDef.Name)
			if len(updateCtx.InsertCols) > 0 {
				buf.WriteString(" Insert Columns: ")
				first := true
				for i := range updateCtx.InsertCols {
					if !first {
						buf.WriteString(", ")
					}
					first = false
					describeColRef(&updateCtx.InsertCols[i], buf)
				}
			}
			if len(updateCtx.DeleteCols) > 0 {
				buf.WriteString(" Delete Columns: ")
				first := true
				for i := range updateCtx.DeleteCols {
					if !first {
						buf.WriteString(", ")
					}
					first = false
					describeColRef(&updateCtx.DeleteCols[i], buf)
				}
			}
			if len(updateCtx.PartitionCols) > 0 {
				buf.WriteString(" Partition Columns: ")
				first := true
				for i := range updateCtx.PartitionCols {
					if !first {
						buf.WriteString(", ")
					}
					first = false
					describeColRef(&updateCtx.PartitionCols[i], buf)
				}
			}
			lines = append(lines, buf.String())
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return nil, moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return nil, moerr.NewNYI(ctx, "explain format dot")
	}
	return lines, nil
}

func (ndesc *NodeDescribeImpl) GetDedupJoinCtxInfo(ctx context.Context, options *ExplainOptions) ([]string, error) {
	var lines []string
	if options.Format == EXPLAIN_FORMAT_TEXT {
		dedupJoinCtx := ndesc.Node.DedupJoinCtx
		buf := bytes.NewBuffer(make([]byte, 0, 512))
		buf.WriteString("Old columns: ")
		first := true
		for i := range dedupJoinCtx.OldColList {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			describeColRef(&dedupJoinCtx.OldColList[i], buf)
		}

		buf.WriteString(" Update index list: ")
		first = true
		for i := range dedupJoinCtx.UpdateColIdxList {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			buf.WriteString(strconv.Itoa(int(dedupJoinCtx.UpdateColIdxList[i])))
		}

		buf.WriteString(" Update expr list: ")
		first = true
		for i := range dedupJoinCtx.UpdateColIdxList {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			describeExpr(ctx, dedupJoinCtx.UpdateColExprList[i], options, buf)
		}

		lines = append(lines, buf.String())
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return nil, moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return nil, moerr.NewNYI(ctx, "explain format dot")
	}
	return lines, nil
}
func (ndesc *NodeDescribeImpl) GetFilterConditionInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	filters := explainFilterList(ndesc.Node)
	if len(filters) == 0 {
		return "", nil
	}
	buf := bytes.NewBuffer(make([]byte, 0, 512))
	if ndesc.Node.NodeType == plan.Node_ASSERT {
		buf.WriteString("Assert Cond: ")
	} else {
		buf.WriteString("Filter Cond: ")
	}
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range filters {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return "", err
			}
		}

		// Add optimization hints for cast expressions
		hint := getDecimalCastOptimizationHint(filters)
		if hint != "" {
			buf.WriteString("\n              ")
			buf.WriteString(hint)
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetBlockFilterConditionInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Block Filter Cond: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.BlockFilterList {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetRuntimeFilteProbeInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	if !hasRuntimeFilterProbeExpr(ndesc.Node.RuntimeFilterProbeList) {
		return "", nil
	}
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Runtime Filter Probe: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.RuntimeFilterProbeList {
			if v == nil || v.Expr == nil {
				// Expression-less specs are control or transport markers, not
				// predicates that EXPLAIN can render.
				continue
			}
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v.Expr, options, buf)
			if err != nil {
				return "", err
			}
			if v.MatchPrefix {
				buf.WriteString(" Match Prefix")
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetRuntimeFilterBuildInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	if !hasRuntimeFilterBuildExpr(ndesc.Node.RuntimeFilterBuildList) {
		return "", nil
	}
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Runtime Filter Build: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.RuntimeFilterBuildList {
			expr := runtimeFilterBuildExpr(v)
			if expr == nil {
				continue
			}
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, expr, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func hasRuntimeFilterProbeExpr(specs []*plan.RuntimeFilterSpec) bool {
	for _, spec := range specs {
		if spec != nil && spec.Expr != nil {
			return true
		}
	}
	return false
}

func hasRuntimeFilterBuildExpr(specs []*plan.RuntimeFilterSpec) bool {
	for _, spec := range specs {
		if runtimeFilterBuildExpr(spec) != nil {
			return true
		}
	}
	return false
}

func runtimeFilterBuildExpr(spec *plan.RuntimeFilterSpec) *plan.Expr {
	if spec == nil {
		return nil
	}
	if spec.BuildExpr != nil {
		return spec.BuildExpr
	}
	return spec.Expr
}

func (ndesc *NodeDescribeImpl) GetSendMessageInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.SendMsgList {
			if v.GetMsgType() == int32(message.MsgJoinMap) {
				continue
			}
			if first {
				buf.WriteString("Send Message: ")
			} else {
				buf.WriteString(", ")
			}
			first = false
			describeMessage(&v, buf)
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetRecvMessageInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.RecvMsgList {
			if v.GetMsgType() == int32(message.MsgJoinMap) {
				continue
			}
			if first {
				buf.WriteString("Recv Message: ")
			} else {
				buf.WriteString(", ")
			}
			first = false
			describeMessage(&v, buf)
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetGroupByInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Group Key: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.GetGroupBy() {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}

	if ndesc.Node.Stats.HashmapStats != nil && ndesc.Node.Stats.HashmapStats.Shuffle {
		idx := ndesc.Node.Stats.HashmapStats.ShuffleColIdx
		shuffleType := ndesc.Node.Stats.HashmapStats.ShuffleType
		if ndesc.Node.Stats.HashmapStats.ShuffleMethod != plan.ShuffleMethod_Reuse {
			if shuffleType == plan.ShuffleType_Hash {
				buf.WriteString(" shuffle: hash(")
				err := describeExpr(ctx, ndesc.Node.GroupBy[idx], options, buf)
				if err != nil {
					return "", err
				}
				buf.WriteString(")")
			} else {
				buf.WriteString(" shuffle: range(")
				err := describeExpr(ctx, ndesc.Node.GroupBy[idx], options, buf)
				if err != nil {
					return "", err
				}
				buf.WriteString(")")
			}
		}

		if ndesc.Node.Stats.HashmapStats.ShuffleMethod == plan.ShuffleMethod_Reuse {
			buf.WriteString(" shuffle: REUSE")
		}
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) getGroupByHashKeyInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 100))
	buf.WriteString("Hash Key: ")
	for i, idx := range ndesc.Node.GroupByHashKey {
		if i > 0 {
			buf.WriteString(", ")
		}
		if idx < 0 || int(idx) >= len(ndesc.Node.GroupBy) {
			return "", moerr.NewInternalErrorf(ctx, "invalid group-by hash key index %d", idx)
		}
		if err := describeExpr(ctx, ndesc.Node.GroupBy[idx], options, buf); err != nil {
			return "", err
		}
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetAggregationInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Aggregate Functions: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.GetAggList() {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetSampleFuncInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	if ndesc.Node.SampleFunc.Rows == plan2.NotSampleByRows {
		buf.WriteString(fmt.Sprintf("Sample %.2f Percent by: ", ndesc.Node.SampleFunc.Percent))
	} else {
		buf.WriteString(fmt.Sprintf("Sample %d Rows by: ", ndesc.Node.SampleFunc.Rows))
	}

	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.GetAggList() {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetFillColsInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Fill Columns: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.GetAggList() {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetFillModeInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Fill Mode: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		switch ndesc.Node.FillType {
		case plan.Node_NONE:
			buf.WriteString("None")
		case plan.Node_LINEAR:
			buf.WriteString("Linear")
		case plan.Node_NULL:
			buf.WriteString("Null")
		case plan.Node_VALUE:
			buf.WriteString("Value")
		case plan.Node_PREV:
			buf.WriteString("Prev")
		case plan.Node_NEXT:
			buf.WriteString("Next")
		}
		if len(ndesc.Node.FillVal) > 0 {
			buf.WriteString(" Fill Value: ")
			first := true
			for _, v := range ndesc.Node.GetFillVal() {
				if !first {
					buf.WriteString(", ")
				}
				first = false
				err := describeExpr(ctx, v, options, buf)
				if err != nil {
					return "", err
				}
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetWindowSpectListInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	buf.WriteString("Window Function: ")
	if options.Format == EXPLAIN_FORMAT_TEXT {
		first := true
		for _, v := range ndesc.Node.GetWinSpecList() {
			if !first {
				buf.WriteString("\n")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return "", err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetOrderByInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	if options.Format == EXPLAIN_FORMAT_TEXT {
		buf.WriteString("Sort Key: ")
		orderByDescImpl := NewOrderByDescribeImpl(ndesc.Node.OrderBy)
		err := orderByDescImpl.GetDescription(ctx, options, buf)
		if err != nil {
			return "", err
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

func (ndesc *NodeDescribeImpl) GetIndexReaderParamInfo(ctx context.Context, options *ExplainOptions) (string, error) {
	buf := bytes.NewBuffer(make([]byte, 0, 300))
	param := ndesc.Node.IndexReaderParam
	if options.Format == EXPLAIN_FORMAT_TEXT {
		buf.WriteString("Index Reader Param:")
		if len(param.OrderBy) > 0 {
			buf.WriteString("  Sort Key: ")
			orderByDescImpl := NewOrderByDescribeImpl(param.OrderBy)
			err := orderByDescImpl.GetDescription(ctx, options, buf)
			if err != nil {
				return "", err
			}
		}

		if param.Limit != nil {
			buf.WriteString("  Limit: ")
			err := describeExpr(ctx, param.Limit, options, buf)
			if err != nil {
				return "", err
			}
		}

		// OverFetchLimit is the plan-time over-fetched candidate budget for a
		// literal LIMIT (the TVF fetches this many so k rows survive the
		// post-filter). It is 0 for a prepared LIMIT ? (over-fetch computed at
		// EXECUTE); shown only when known so EXPLAIN reflects the real budget
		// rather than the raw k on Limit.
		if param.OverFetchLimit != 0 {
			fmt.Fprintf(buf, "  OverFetchLimit: %d", param.OverFetchLimit)
		}

		if param.DistRange != nil {
			if param.DistRange.LowerBoundType != plan.BoundType_UNBOUNDED || param.DistRange.UpperBoundType != plan.BoundType_UNBOUNDED {
				buf.WriteString("  DistRange: ")
				if param.DistRange.LowerBoundType == plan.BoundType_UNBOUNDED {
					buf.WriteString("(-Inf")
				} else {
					if param.DistRange.LowerBoundType == plan.BoundType_INCLUSIVE {
						buf.WriteString("[")
					} else {
						buf.WriteString("(")
					}

					err := describeExpr(ctx, param.DistRange.LowerBound, options, buf)
					if err != nil {
						return "", err
					}
				}

				buf.WriteString(",")

				if param.DistRange.UpperBoundType == plan.BoundType_UNBOUNDED {
					buf.WriteString("Inf)")
				} else {
					err := describeExpr(ctx, param.DistRange.UpperBound, options, buf)
					if err != nil {
						return "", err
					}

					if param.DistRange.UpperBoundType == plan.BoundType_INCLUSIVE {
						buf.WriteString("]")
					} else {
						buf.WriteString(")")
					}
				}
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return "", moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return "", moerr.NewNYI(ctx, "explain format dot")
	}
	return buf.String(), nil
}

var _ NodeElemDescribe = (*CostDescribeImpl)(nil)
var _ NodeElemDescribe = (*ExprListDescribeImpl)(nil)
var _ NodeElemDescribe = (*OrderByDescribeImpl)(nil)
var _ NodeElemDescribe = (*WinSpecDescribeImpl)(nil)
var _ NodeElemDescribe = (*RowsetDataDescribeImpl)(nil)
var _ NodeElemDescribe = (*AnalyzeInfoDescribeImpl)(nil)

type AnalyzeInfoDescribeImpl struct {
	AnalyzeInfo *plan.AnalyzeInfo
}

func NewAnalyzeInfoDescribeImpl(analyze *plan.AnalyzeInfo) *AnalyzeInfoDescribeImpl {
	return &AnalyzeInfoDescribeImpl{
		AnalyzeInfo: analyze,
	}
}

func (a AnalyzeInfoDescribeImpl) GetDescription(ctx context.Context, options *ExplainOptions, buf *bytes.Buffer) error {
	fmt.Fprintf(buf, "timeConsumed=%dms", a.AnalyzeInfo.TimeConsumed/1000000)

	var majorStr, minorStr string
	switch options.NodeType {
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN:
		majorStr = "scan"
		minorStr = "filter"
	case plan.Node_JOIN:
		majorStr = "probe"
		minorStr = "build"
	case plan.Node_AGG:
		majorStr = "group"
		minorStr = "mergegroup"
	case plan.Node_SORT:
		majorStr = "sort"
		minorStr = "mergesort"
	case plan.Node_FILTER, plan.Node_ASSERT:
		majorStr = ""
		minorStr = "filter"
	}

	majordop := len(a.AnalyzeInfo.TimeConsumedArrayMajor)
	if majordop > 1 {
		fmt.Fprintf(buf, " %v_time=[", majorStr)
		slices.Sort(a.AnalyzeInfo.TimeConsumedArrayMajor)
		if majordop > 4 {
			var totalTime int64
			for i := range a.AnalyzeInfo.TimeConsumedArrayMajor {
				totalTime += a.AnalyzeInfo.TimeConsumedArrayMajor[i]
			}
			fmt.Fprintf(buf,
				"total=%vms,min=%vms,max=%vms,dop=%v]",
				totalTime/MILLION,
				a.AnalyzeInfo.TimeConsumedArrayMajor[0]/MILLION,
				a.AnalyzeInfo.TimeConsumedArrayMajor[len(a.AnalyzeInfo.TimeConsumedArrayMajor)-1]/MILLION,
				majordop)
		} else {
			for i := range a.AnalyzeInfo.TimeConsumedArrayMajor {
				if i != 0 {
					fmt.Fprintf(buf, ",")
				}
				fmt.Fprintf(buf, "%vms", a.AnalyzeInfo.TimeConsumedArrayMajor[i]/MILLION)
			}
			fmt.Fprintf(buf, "]")
		}

		minordop := len(a.AnalyzeInfo.TimeConsumedArrayMinor)
		if minordop > 0 {
			if minorStr == "mergegroup" || minorStr == "mergesort" {
				for i := range a.AnalyzeInfo.TimeConsumedArrayMinor {
					if i != 0 {
						a.AnalyzeInfo.TimeConsumedArrayMinor[0] += a.AnalyzeInfo.TimeConsumedArrayMinor[i]
					}
				}
				a.AnalyzeInfo.TimeConsumedArrayMinor = a.AnalyzeInfo.TimeConsumedArrayMinor[:1]
			}

			fmt.Fprintf(buf, " %v_time=[", minorStr)
			slices.Sort(a.AnalyzeInfo.TimeConsumedArrayMinor)
			if minordop > 4 {
				var totalTime int64
				for i := range a.AnalyzeInfo.TimeConsumedArrayMinor {
					totalTime += a.AnalyzeInfo.TimeConsumedArrayMinor[i]
				}
				fmt.Fprintf(buf,
					"total=%vms,min=%vms,max=%vms,dop=%v]",
					totalTime/MILLION,
					a.AnalyzeInfo.TimeConsumedArrayMinor[0]/MILLION,
					a.AnalyzeInfo.TimeConsumedArrayMinor[len(a.AnalyzeInfo.TimeConsumedArrayMinor)-1]/MILLION,
					majordop)
			} else {
				for i := range a.AnalyzeInfo.TimeConsumedArrayMinor {
					if i != 0 {
						fmt.Fprintf(buf, ",")
					}
					fmt.Fprintf(buf, "%vms", a.AnalyzeInfo.TimeConsumedArrayMinor[i]/MILLION)
				}
				fmt.Fprintf(buf, "]")
			}
		}
	}

	fmt.Fprintf(buf, " waitTime=%dms", a.AnalyzeInfo.WaitTimeConsumed/MILLION)
	if options.NodeType == plan.Node_TABLE_SCAN {
		fmt.Fprintf(buf, " inputBlocks=%d", a.AnalyzeInfo.InputBlocks)
	}
	fmt.Fprintf(buf, " inputRows=%d", a.AnalyzeInfo.InputRows)
	fmt.Fprintf(buf, " outputRows=%d (min=%d, max=%d)",
		a.AnalyzeInfo.OutputRows,
		a.AnalyzeInfo.OutrowsMin,
		a.AnalyzeInfo.OutrowsMax)

	fmt.Fprintf(buf, " InputSize=%s", common.ConvertBytesToHumanReadable(a.AnalyzeInfo.InputSize))
	fmt.Fprintf(buf, " OutputSize=%s", common.ConvertBytesToHumanReadable(a.AnalyzeInfo.OutputSize))

	// ReadSize format: ReadSize=total|s3|disk
	fmt.Fprintf(buf, " ReadSize=%s|%s|%s",
		common.ConvertBytesToHumanReadable(a.AnalyzeInfo.ReadSize),
		common.ConvertBytesToHumanReadable(a.AnalyzeInfo.S3ReadSize),
		common.ConvertBytesToHumanReadable(a.AnalyzeInfo.DiskReadSize))

	fmt.Fprintf(buf, " MemorySize=%s (min=%s, max=%s)",
		common.ConvertBytesToHumanReadable(a.AnalyzeInfo.MemorySize),
		common.ConvertBytesToHumanReadable(a.AnalyzeInfo.MemoryMin),
		common.ConvertBytesToHumanReadable(a.AnalyzeInfo.MemoryMax))

	if a.AnalyzeInfo.SpillSize > 0 {
		fmt.Fprintf(buf, " SpillRows=%d SpillSize=%s (min=%s, max=%s)",
			a.AnalyzeInfo.SpillRows,
			common.ConvertBytesToHumanReadable(a.AnalyzeInfo.SpillSize),
			common.ConvertBytesToHumanReadable(a.AnalyzeInfo.SpillMin),
			common.ConvertBytesToHumanReadable(a.AnalyzeInfo.SpillMax))
	}

	return nil
}

type CostDescribeImpl struct {
	Stats *plan.Stats
}

func (c *CostDescribeImpl) GetDescription(ctx context.Context, options *ExplainOptions, buf *bytes.Buffer) error {
	//var result string
	if c.Stats == nil {
		buf.WriteString(" (cost=0)")
	} else {
		var blockNumStr, hashmapSizeStr string
		if c.Stats.BlockNum > 0 {
			blockNumStr = " blockNum=" + strconv.FormatInt(int64(c.Stats.BlockNum), 10)
		}
		if c.Stats.HashmapStats != nil && c.Stats.HashmapStats.HashmapSize > 1 {
			hashmapSizeStr = " hashmapSize=" + strconv.FormatFloat(c.Stats.HashmapStats.HashmapSize, 'f', 2, 64)
		}
		var rowsizeStr string
		if c.Stats.Rowsize > 0 {
			rowsizeStr = " rowsize=" + strconv.FormatFloat(c.Stats.Rowsize, 'f', 2, 64)
		}
		buf.WriteString(" (cost=" + strconv.FormatFloat(c.Stats.Cost, 'f', 2, 64) +
			" outcnt=" + strconv.FormatFloat(c.Stats.Outcnt, 'f', 2, 64) +
			" selectivity=" + strconv.FormatFloat(c.Stats.Selectivity, 'f', 4, 64) +
			" dop=" + strconv.FormatInt(int64(c.Stats.Dop), 10) +
			blockNumStr + hashmapSizeStr + rowsizeStr + ")")
	}
	return nil
}

type ExprListDescribeImpl struct {
	ExprList []*plan.Expr // ProjectList,OnList,FilterList,GroupBy,GroupingSet and so on
}

func NewExprListDescribeImpl(ExprList []*plan.Expr) *ExprListDescribeImpl {
	return &ExprListDescribeImpl{
		ExprList: ExprList,
	}
}

func (e *ExprListDescribeImpl) GetDescription(ctx context.Context, options *ExplainOptions, buf *bytes.Buffer) error {
	first := true
	if options.Format == EXPLAIN_FORMAT_TEXT {
		for _, v := range e.ExprList {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v, options, buf)
			if err != nil {
				return err
				//return result, err
			}
		}
	} else if options.Format == EXPLAIN_FORMAT_JSON {
		return moerr.NewNYI(ctx, "explain format json")
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return moerr.NewNYI(ctx, "explain format dot")
	}
	return nil
}

type OrderByDescribeImpl struct {
	OrderBy []*plan.OrderBySpec
}

func NewOrderByDescribeImpl(OrderBy []*plan.OrderBySpec) *OrderByDescribeImpl {
	return &OrderByDescribeImpl{
		OrderBy: OrderBy,
	}
}

func (o *OrderByDescribeImpl) GetDescription(ctx context.Context, options *ExplainOptions, buf *bytes.Buffer) error {
	//var result string
	//buf := bytes.NewBuffer(make([]byte, 0, 120))
	if options.Format == EXPLAIN_FORMAT_TEXT || options.Format == EXPLAIN_FORMAT_JSON {
		first := true
		for _, v := range o.OrderBy {
			if !first {
				buf.WriteString(", ")
			}
			first = false
			err := describeExpr(ctx, v.Expr, options, buf)
			if err != nil {
				return err
			}

			flagKey := int32(v.Flag)
			orderbyFlag := plan.OrderBySpec_OrderByFlag_name[flagKey]
			buf.WriteString(" " + orderbyFlag)
		}
	} else if options.Format == EXPLAIN_FORMAT_DOT {
		return moerr.NewNYI(ctx, "explain format dot")
	}
	return nil
}

type WinSpecDescribeImpl struct {
	WinSpec *plan.WindowSpec
}

func (w *WinSpecDescribeImpl) GetDescription(ctx context.Context, options *ExplainOptions, buf *bytes.Buffer) error {
	// TODO implement me
	panic("implement me")
}

type RowsetDataDescribeImpl struct {
	TableDef   *plan.TableDef
	RowsetData *plan.RowsetData
}

func (r *RowsetDataDescribeImpl) GetDescription(ctx context.Context, options *ExplainOptions, buf *bytes.Buffer) error {
	buf.WriteString("Value:")
	if r.RowsetData == nil {
		return nil
	}

	first := true
	for _, col := range r.TableDef.Cols {
		if !first {
			buf.WriteString(", ")
		}
		first = false
		buf.WriteString("\"*VALUES*\"." + col.Name)
	}
	return nil
}

// getDecimalCastOptimizationHint analyzes filter expressions and returns optimization hints
func getDecimalCastOptimizationHint(filterList []*plan.Expr) string {
	for _, expr := range filterList {
		hint := analyzeExprForCastHint(expr)
		if hint != "" {
			return hint
		}
	}
	return ""
}

// analyzeExprForCastHint recursively analyzes an expression for cast optimization hints
func analyzeExprForCastHint(expr *plan.Expr) string {
	if expr == nil {
		return ""
	}

	// Check if this is a function expression
	if funcExpr, ok := expr.Expr.(*plan.Expr_F); ok {
		funcName := funcExpr.F.Func.ObjName

		// Check for comparison functions with cast
		if funcName == "=" || funcName == ">" || funcName == "<" ||
			funcName == ">=" || funcName == "<=" || funcName == "!=" {
			if len(funcExpr.F.Args) == 2 {
				// Check if either side has a cast
				leftHint := checkCastInComparison(funcExpr.F.Args[0], funcExpr.F.Args[1])
				if leftHint != "" {
					return leftHint
				}
				rightHint := checkCastInComparison(funcExpr.F.Args[1], funcExpr.F.Args[0])
				if rightHint != "" {
					return rightHint
				}
			}
		}

		// Recursively check arguments
		for _, arg := range funcExpr.F.Args {
			hint := analyzeExprForCastHint(arg)
			if hint != "" {
				return hint
			}
		}
	}

	return ""
}

// checkCastInComparison checks if an expression contains a cast and generates a hint
func checkCastInComparison(expr *plan.Expr, otherExpr *plan.Expr) string {
	if funcExpr, ok := expr.Expr.(*plan.Expr_F); ok {
		if funcExpr.F.Func.ObjName == "cast" && len(funcExpr.F.Args) > 0 {
			// This is a cast expression
			castArg := funcExpr.F.Args[0]

			// Check if casting a column reference
			if colRef, ok := castArg.Expr.(*plan.Expr_Col); ok {
				// Get column type
				colType := castArg.Typ
				castToType := expr.Typ

				// Check if it's a decimal cast
				if isDecimalType(colType.Id) && isDecimalType(castToType.Id) {
					// Check if the other side is a literal
					if isLiteral(otherExpr) {
						constType := otherExpr.Typ
						if isDecimalType(constType.Id) {
							// Generate hint about precision mismatch
							return fmt.Sprintf("-- HINT: Cast cannot be removed due to precision mismatch (column: %d,%d vs constant: %d,%d)",
								colType.Width, colType.Scale, constType.Width, constType.Scale)
						}
					}
				}

				// Generic cast hint
				_ = colRef // Use the variable
				return "-- HINT: Cast expression may prevent index usage"
			}
		}
	}
	return ""
}

// isDecimalType checks if a type ID represents a decimal type
func isDecimalType(typeId int32) bool {
	return typeId == 19 || typeId == 20 // T_decimal64 = 19, T_decimal128 = 20
}

// isLiteral checks if an expression is a literal constant
func isLiteral(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	_, ok := expr.Expr.(*plan.Expr_Lit)
	return ok
}

// IndexSearchScanLabel is the EXPLAIN name of an index search scan: "Fulltext
// Index Scan" for a registered non-vector index, "Vector Index Scan" otherwise.
func IndexSearchScanLabel(spec *plan.IndexSearchScan) string {
	if isFulltextIndexSearchScan(spec) {
		return "Fulltext Index Scan"
	}
	return "Vector Index Scan"
}

// isFulltextIndexSearchScan reports whether the index of spec is registered and
// is not a vector index.
func isFulltextIndexSearchScan(spec *plan.IndexSearchScan) bool {
	p, ok := indexplugin.Get(spec.GetIndex().GetIndexAlgo())
	return ok && !p.Catalog().IsVectorIndex()
}

// indexSearchScanSettings returns the EXPLAIN fragments the search plugin of
// spec describes for its algorithm settings.
func indexSearchScanSettings(spec *plan.IndexSearchScan, detailed bool) ([]string, error) {
	p, ok := indexplugin.Get(spec.GetIndex().GetIndexAlgo())
	if !ok {
		return nil, nil
	}
	searcher, ok := p.(indexplugin.SearchPlugin)
	if !ok {
		return nil, nil
	}
	explainer, ok := searcher.Search().(searchplugin.ExplainHooks)
	if !ok {
		return nil, nil
	}
	return explainer.ExplainSettings(spec, detailed)
}
