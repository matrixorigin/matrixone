// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/objectkey"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	sqldatastream "github.com/matrixorigin/matrixone/pkg/sql/datastream"
	"github.com/matrixorigin/matrixone/pkg/sql/foreignext"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlkafka "github.com/matrixorigin/matrixone/pkg/sql/kafka"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"

	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
)

type snapshotNotFoundError struct {
	cause error
}

func (e *snapshotNotFoundError) Error() string {
	if e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

func (e *snapshotNotFoundError) Unwrap() error {
	return e.cause
}

func IsSnapshotNotFound(err error) bool {
	var target *snapshotNotFoundError
	return errors.As(err, &target)
}

func NewQueryBuilder(queryType plan.Query_StatementType, ctx CompilerContext, isPrepareStatement bool, skipStats bool) *QueryBuilder {
	//
	// There is a class of variables that controls SQL behavior.  To add such a variable, first
	// add it to the frontend/variables.go file.  Like the following sql_mode and agg_spill_mem.
	//
	// Once added, user can issue
	//     SET @@sql_mode = '';
	// then it will be effedctive within this session.   Note that if, sql result or plan is cached,
	// query does not go through this query builder and this won't be applied.
	//
	// sql_mode is easy -- it only needs to apply at plan time.
	//
	// agg_spill_mem is more complicated.  It needs to apply at run time, well, we call it "compile time",
	// and exec time, but anyway, we need to send agg_spill_mem to multi CNs.
	// See plan.proto and pipeline.proto.   Of course, you still need to change code to copy this value.
	//
	// Our terminology is a total mess.  Session, Process, Plan time, Compile time, Scope, Dispatch,
	// FUBAR.

	var mysqlCompatible bool
	var mysqlFullGroupByCompat bool
	var noUnsignedSubtraction bool
	var noBackslashEscapes bool

	mode, err := ctx.ResolveVariable("sql_mode", true, false)
	if err == nil {
		if modeStr, ok := mode.(string); ok {
			onlyFullGroupBy := mysql.HasSQLMode(modeStr, "ONLY_FULL_GROUP_BY")
			mysqlCompatible = !onlyFullGroupBy
			mysqlFullGroupByCompat = onlyFullGroupBy && !mysql.HasMatrixOneNativeSQLMode(modeStr)
			noUnsignedSubtraction = mysql.HasSQLMode(modeStr, mysql.SQLModeNoUnsignedSubtraction)
			noBackslashEscapes = mysql.HasSQLMode(modeStr, "NO_BACKSLASH_ESCAPES")
		}
	}

	var aggSpillMem int64
	aggSpillMemInt, err := ctx.ResolveVariable("agg_spill_mem", true, false)
	if err == nil {
		if aggSpillMemVal, ok := aggSpillMemInt.(int64); ok {
			aggSpillMem = aggSpillMemVal
		}
	}

	var joinSpillMem int64
	joinSpillMemInt, err := ctx.ResolveVariable("join_spill_mem", true, false)
	if err == nil {
		if joinSpillMemVal, ok := joinSpillMemInt.(int64); ok {
			joinSpillMem = joinSpillMemVal
		}
	}

	var sortSpillMem int64
	sortSpillMemInt, err := ctx.ResolveVariable("sort_spill_mem", true, false)
	if err == nil {
		if sortSpillMemVal, ok := sortSpillMemInt.(int64); ok {
			sortSpillMem = sortSpillMemVal
		}
	}

	var maxDop int64
	maxDopInt, err := ctx.ResolveVariable("max_dop", true, false)
	if err == nil {
		if maxDopVal, ok := maxDopInt.(int64); ok {
			maxDop = maxDopVal
		}
	}

	var bindingSetExpression bool
	if binding, ok := ctx.(interface{ BindingSetExpression() bool }); ok {
		bindingSetExpression = binding.BindingSetExpression()
	}
	return &QueryBuilder{
		qry: &Query{
			StmtType: queryType,
			MaxDop:   int64(maxDop),
		},
		compCtx:                          ctx,
		ctxByNode:                        []*BindContext{},
		nameByColRef:                     make(map[[2]int32]string),
		protectedScans:                   make(map[int32]int),
		projectSpecialGuards:             make(map[int32]*specialIndexGuard),
		mysqlSpecialStorageByDisplayNode: make(map[[2]int32]int32),
		indexHintOwnerByNode:             make(map[int32]int32),
		nextBindTag:                      0,
		mysqlCompatible:                  mysqlCompatible,
		mysqlFullGroupByCompat:           mysqlFullGroupByCompat,
		noUnsignedSubtraction:            noUnsignedSubtraction,
		noBackslashEscapes:               noBackslashEscapes,
		aggSpillMem:                      aggSpillMem,
		joinSpillMem:                     joinSpillMem,
		sortSpillMem:                     sortSpillMem,
		tag2Table:                        make(map[int32]*TableDef),
		tag2NodeID:                       make(map[int32]int32),
		isPrepareStatement:               isPrepareStatement,
		bindingSetExpression:             bindingSetExpression,
		deleteStreams:                    make(map[uint64]deleteStream),
		skipStats:                        skipStats,
		optimizationHistory:              make([]string, 0),
		// -1 means "no old-row delete maintenance" (set only on ODKU into an
		// irregular-index table); step 0 is a valid index so it cannot be the zero value.
		irregularMaintDeleteStep: -1,
		returningSourceStep:      -1,
	}
}

// buildRemapErrorMessage constructs a human-readable error message for column remapping failures.
// This function provides detailed context to help debug issues where a column reference cannot
// be found in the remapping context.
//
// Example error scenario:
//   - A filter expression like "o.id = cast(d.id AS INT)" is incorrectly deduced during join
//   - The deduced predicate "m.id = cast(d.id AS INT)" references d.id which is not available
//   - in the m-side context, causing remap failure
//
// Debugging tips:
//  1. Check if the expression contains columns from multiple tables (cross-table reference)
//  2. Verify that predicate deduction (deduceNewFilterList) is correct
//  3. Ensure column pruning (remapAllColRefs) hasn't removed necessary columns
//  4. Review the node type and tip to understand the remapping context
//
// Parameters:
//   - missingCol: The column reference that cannot be found [RelPos, ColPos]
//   - colName: The name of the missing column (for readability)
//   - colMap: The available column mapping in the current context
//   - remapInfo: Context information about the remapping operation
//   - builder: QueryBuilder instance for accessing column name mappings
//
// Returns:
//
//	A formatted error message string with:
//	- Clear error description
//	- Missing column information (name and position)
//	- Available columns list (formatted)
//	- Related expression (if available)
//	- Node type and context information
func (builder *QueryBuilder) buildRemapErrorMessage(
	missingCol [2]int32,
	colName string,
	colMap map[[2]int32][2]int32,
	remapInfo *RemapInfo,
) string {
	var sb strings.Builder

	// Header: Error description
	sb.WriteString("Column remapping failed: cannot find column reference\n")

	// Missing column information
	sb.WriteString("❌ Missing Column:\n")
	sb.WriteString(fmt.Sprintf("   Position: [RelPos=%d, ColPos=%d]\n", missingCol[0], missingCol[1]))
	sb.WriteString(fmt.Sprintf("   Name: %s\n", colName))
	sb.WriteString("\n")

	// Context information
	if remapInfo != nil && remapInfo.node != nil {
		sb.WriteString("📍 Context:\n")
		sb.WriteString(fmt.Sprintf("   Step: %d\n", remapInfo.step))
		sb.WriteString(fmt.Sprintf("   Node ID: %d\n", remapInfo.node.NodeId))
		sb.WriteString(fmt.Sprintf("   Node Type: %s\n", remapInfo.node.NodeType))
		if remapInfo.tip != "" {
			sb.WriteString(fmt.Sprintf("   Tip: %s\n", remapInfo.tip))
		}
		if remapInfo.srcExprIdx >= 0 {
			sb.WriteString(fmt.Sprintf("   Expression Index: %d\n", remapInfo.srcExprIdx))
		}
		sb.WriteString("\n")

		// Related expression
		var exprStr string
		if remapInfo.node != nil {
			var expr *plan.Expr
			switch remapInfo.node.NodeType {
			case plan.Node_FILTER:
				if remapInfo.srcExprIdx >= 0 && remapInfo.srcExprIdx < len(remapInfo.node.FilterList) {
					expr = remapInfo.node.FilterList[remapInfo.srcExprIdx]
				}
			case plan.Node_PROJECT:
				if remapInfo.srcExprIdx >= 0 && remapInfo.srcExprIdx < len(remapInfo.node.ProjectList) {
					expr = remapInfo.node.ProjectList[remapInfo.srcExprIdx]
				}
			case plan.Node_AGG:
				if remapInfo.srcExprIdx >= 0 && remapInfo.srcExprIdx < len(remapInfo.node.AggList) {
					expr = remapInfo.node.AggList[remapInfo.srcExprIdx]
				}
			}
			if expr != nil {
				// Format the expression using FormatExpr for better readability
				option := FormatOption{
					ExpandVec:       false,
					ExpandVecMaxLen: 0,
					MaxDepth:        7, // Limit depth to avoid overly long output
				}
				exprStr = FormatExpr(expr, option)
			}
		}
		if exprStr != "" {
			sb.WriteString("🔍 Related Expression:\n")
			sb.WriteString(fmt.Sprintf("   %s\n", exprStr))
			sb.WriteString("\n")
		}
	}

	// Optimization history
	if len(builder.optimizationHistory) > 0 {
		sb.WriteString("🔧 Optimization History:\n")
		for _, hist := range builder.optimizationHistory {
			sb.WriteString(fmt.Sprintf("   - %s\n", hist))
		}
		sb.WriteString("\n")
	} else {
		sb.WriteString("🔧 Optimization History: (no associatelaw applied)\n\n")
	}

	// Available columns
	if len(colMap) > 0 {
		sb.WriteString("✅ Available Columns in Context:\n")
		var keyPairs []string
		for k := range colMap {
			name := builder.nameByColRef[k]
			if name == "" {
				name = "<unknown>"
			}
			keyPairs = append(keyPairs, fmt.Sprintf("   [RelPos=%d, ColPos=%d] -> %s", k[0], k[1], name))
		}
		slices.Sort(keyPairs)
		for _, pair := range keyPairs {
			sb.WriteString(pair)
			sb.WriteString("\n")
		}
		sb.WriteString("\n")
	} else {
		sb.WriteString("⚠️  No columns available in context\n\n")
	}

	return sb.String()
}

func (builder *QueryBuilder) remapSingleColRef(col *plan.ColRef, colMap map[[2]int32][2]int32, remapInfo *RemapInfo) error {
	mapID := [2]int32{col.RelPos, col.ColPos}
	if mappedCol, ok := colMap[mapID]; ok {
		col.RelPos = mappedCol[0]
		col.ColPos = mappedCol[1]
		col.Name = builder.nameByColRef[mapID]
		if remapInfo != nil && len(remapInfo.originalScanCols) > 0 &&
			mapID[0] == remapInfo.node.BindingTags[0] && mapID[1] >= 0 &&
			int(mapID[1]) < len(remapInfo.originalScanCols) {
			// Keep the exact qualifier: alias and physical column names can
			// both contain dots, so consumers cannot infer the split from Name.
			column := remapInfo.originalScanCols[mapID[1]].Name
			if strings.HasSuffix(col.Name, "."+column) {
				col.TblName = strings.TrimSuffix(col.Name, "."+column)
			}
		}
	} else {
		colName := "<unknown>"
		if builder != nil {
			colName = builder.nameByColRef[mapID]
		}
		errorMsg := builder.buildRemapErrorMessage(mapID, colName, colMap, remapInfo)
		return moerr.NewParseErrorf(builder.GetContext(), "%s", errorMsg)
	}
	return nil
}

func (builder *QueryBuilder) remapColRefForExpr(expr *Expr, colMap map[[2]int32][2]int32, remapInfo *RemapInfo) error {
	switch ne := expr.Expr.(type) {
	case *plan.Expr_Col:
		return builder.remapSingleColRef(ne.Col, colMap, remapInfo)

	case *plan.Expr_F:
		for _, arg := range ne.F.GetArgs() {
			err := builder.remapColRefForExpr(arg, colMap, remapInfo)
			if err != nil {
				return err
			}
		}
	case *plan.Expr_W:
		err := builder.remapColRefForExpr(ne.W.WindowFunc, colMap, remapInfo)
		if err != nil {
			return err
		}
		for _, order := range ne.W.OrderBy {
			err = builder.remapColRefForExpr(order.Expr, colMap, remapInfo)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func exprNotNullableWithColResolver(
	expr *plan.Expr,
	resolveCol func(*plan.Expr) bool,
) bool {
	if expr == nil {
		return false
	}

	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return resolveCol(expr)

	case *plan.Expr_F:
		if impl.F.Func == nil {
			return false
		}
		effectiveArgs := make([]*plan.Expr, len(impl.F.Args))
		for i, arg := range impl.F.Args {
			if arg == nil {
				return false
			}
			argCopy := *arg
			argCopy.Typ.NotNullable = exprNotNullableWithColResolver(arg, resolveCol)
			effectiveArgs[i] = &argCopy
		}
		if isIfNullCase(impl.F) {
			// IFNULL(x, y) is rewritten as CASE WHEN ISNULL(x) THEN y ELSE x.
			// The generic CASE rule treats ELSE x as independently nullable and
			// loses the correlation with ISNULL(x). Preserve the IFNULL contract
			// while using the current input nullability after joins/remapping.
			return effectiveArgs[1].Typ.NotNullable || effectiveArgs[2].Typ.NotNullable
		}
		return function.DeduceNotNullable(impl.F.Func.Obj, effectiveArgs)

	default:
		return expr.Typ.NotNullable
	}
}

func isIfNullCase(fn *plan.Function) bool {
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "case" || len(fn.Args) != 3 {
		return false
	}
	condition := fn.Args[0].GetF()
	return condition != nil && condition.Func != nil && condition.Func.ObjName == "isnull" &&
		len(condition.Args) == 1 && ifNullCaseSourceMatches(condition.Args[0], fn.Args[2])
}

// CASE type reconciliation can add CAST nodes around IFNULL's ELSE source.
// Ignore those binder-introduced casts when recognizing the rewrite; the
// initial IFNULL metadata calculation uses the same source relationship.
func ifNullCaseSourceMatches(source, elseExpr *plan.Expr) bool {
	for {
		fn := elseExpr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) == 0 {
			return exprStructuralEqual(source, elseExpr)
		}
		elseExpr = fn.Args[0]
	}
}

// exprProvenNotNullableWithColResolver is the stronger proof required by
// bucket-local MARK execution. A STRICT function only guarantees NULL input
// propagation; it may still return NULL for non-NULL values. Accept functions
// only when their registry contract guarantees a non-NULL result, plus the two
// serialized-key constructors supported directly by shuffle.
func exprProvenNotNullableWithColResolver(
	expr *plan.Expr,
	resolveCol func(*plan.Expr) bool,
) bool {
	if expr == nil {
		return false
	}

	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return resolveCol(expr)

	case *plan.Expr_Lit:
		return impl.Lit != nil && !impl.Lit.Isnull

	case *plan.Expr_W:
		if impl.W == nil || impl.W.WindowFunc == nil {
			return false
		}
		// A window is a materialization boundary. Prove the value produced by
		// the window function itself; the wrapper's bind-time type can be stale
		// or optimistic for partition boundaries and empty frames.
		if fn := impl.W.WindowFunc.GetF(); fn != nil && fn.Func != nil {
			if function.GetFunctionIsWinOrderFunById(fn.Func.Obj) {
				return true
			}
			if function.GetFunctionIsWinValueFunByName(fn.Func.ObjName) {
				effectiveArgs := make([]*plan.Expr, len(fn.Args))
				for i, arg := range fn.Args {
					if arg == nil {
						return false
					}
					argCopy := *arg
					argCopy.Typ.NotNullable =
						exprProvenNotNullableWithColResolver(arg, resolveCol)
					effectiveArgs[i] = &argCopy
				}
				return function.DeduceNotNullable(fn.Func.Obj, effectiveArgs)
			}
		}
		return exprProvenNotNullableWithColResolver(impl.W.WindowFunc, resolveCol)

	case *plan.Expr_F:
		if impl.F.Func == nil {
			return false
		}
		if function.ProducesNoNull(impl.F.Func.Obj) {
			return true
		}
		if impl.F.Func.ObjName == "cast" {
			if paginationCastConversionSafe(expr) {
				return exprProvenNotNullableWithColResolver(impl.F.Args[0], resolveCol)
			}
			if input, ok := losslessIntegerCastInput(expr); ok {
				return exprProvenNotNullableWithColResolver(input, resolveCol)
			}
		}
		if impl.F.Func.ObjName != "serial" && impl.F.Func.ObjName != "serial_full" {
			return false
		}
		for _, arg := range impl.F.Args {
			if !exprProvenNotNullableWithColResolver(arg, resolveCol) {
				return false
			}
		}
		return true

	default:
		return expr.Typ.NotNullable
	}
}

// exprEffectivelyNotNullable derives an expression's runtime nullability from
// the materialized inputs it references. Expr.Typ describes the expression at
// bind time, but an outer join can make a NOT NULL base column nullable before
// the expression reaches its parent.
func exprEffectivelyNotNullable(expr *plan.Expr, inputs ...[]*plan.Expr) bool {
	return exprNotNullableWithColResolver(expr, func(colExpr *plan.Expr) bool {
		col := colExpr.GetCol()
		if col == nil {
			return false
		}
		relPos, colPos := int(col.RelPos), int(col.ColPos)
		if relPos < 0 || relPos >= len(inputs) ||
			colPos < 0 || colPos >= len(inputs[relPos]) ||
			inputs[relPos][colPos] == nil {
			return false
		}
		return inputs[relPos][colPos].Typ.NotNullable
	})
}

func exprProvenNotNullableFromInputs(expr *plan.Expr, inputs ...[]*plan.Expr) bool {
	return exprProvenNotNullableWithColResolver(expr, func(colExpr *plan.Expr) bool {
		if colExpr == nil || !colExpr.Typ.NotNullable {
			return false
		}
		col := colExpr.GetCol()
		if col == nil {
			return false
		}
		relPos, colPos := int(col.RelPos), int(col.ColPos)
		return relPos >= 0 && relPos < len(inputs) &&
			colPos >= 0 && colPos < len(inputs[relPos]) &&
			inputs[relPos][colPos] != nil &&
			inputs[relPos][colPos].Typ.NotNullable
	})
}

func refreshExprNullabilityFromInputs(expr *plan.Expr, inputs ...[]*plan.Expr) {
	if expr == nil {
		return
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			refreshExprNullabilityFromInputs(arg, inputs...)
		}
	}
	expr.Typ.NotNullable = exprEffectivelyNotNullable(expr, inputs...)
}

// IsJoinExprEffectivelyNotNullable derives the runtime nullability of an
// expression after join-column remapping from the actual outputs of the two
// children. This is the contract used by broadcast MARK joins, which share
// global build-side NULL facts.
func IsJoinExprEffectivelyNotNullable(expr *plan.Expr, left, right *plan.Node) bool {
	if left == nil || right == nil {
		return false
	}
	return exprEffectivelyNotNullable(expr, left.ProjectList, right.ProjectList)
}

// IsJoinExprProvenNotNullable applies the stronger proof required by
// bucket-local MARK execution. Besides the materialized child contracts, it
// requires the remapped expression itself to be proven incapable of producing
// NULL from non-NULL inputs.
func IsJoinExprProvenNotNullable(expr *plan.Expr, left, right *plan.Node) bool {
	if left == nil || right == nil {
		return false
	}
	return exprProvenNotNullableFromInputs(expr, left.ProjectList, right.ProjectList)
}

// nodeNullExtendsChild reports whether rows emitted by node can contain NULLs
// in place of a child row that did not exist. Keep this as the single source of
// truth for both pre-remap eligibility checks and remapped output types.
func nodeNullExtendsChild(node *plan.Node, childIdx int) bool {
	if node == nil {
		return false
	}
	switch node.NodeType {
	case plan.Node_JOIN:
		switch node.JoinType {
		case plan.Node_LEFT:
			return childIdx == 1
		case plan.Node_RIGHT:
			return childIdx == 0
		case plan.Node_OUTER:
			return childIdx == 0 || childIdx == 1
		case plan.Node_SINGLE:
			if node.IsRightJoin {
				return childIdx == 0
			}
			return childIdx == 1
		}
	case plan.Node_APPLY:
		return node.ApplyType == plan.Node_OUTERAPPLY && childIdx == 1
	}
	return false
}

func outputTypeAfterNullExtension(node *plan.Node, childIdx int, typ plan.Type) plan.Type {
	if nodeNullExtendsChild(node, childIdx) {
		typ.NotNullable = false
	}
	return typ
}

// setOperationOutputType derives the type contract of one materialized set
// column. UNION can emit a value from either input, so it is NOT NULL only
// when both inputs are. INTERSECT and MINUS emit rows from their left input;
// retaining the left contract is safe and avoids changing their existing
// optimization behavior based on facts from the filtering input.
func setOperationOutputType(
	nodeType plan.Node_NodeType,
	leftType, rightType plan.Type,
) plan.Type {
	switch nodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL:
		leftType.NotNullable = leftType.NotNullable && rightType.NotNullable
	}
	return leftType
}

type ColRefRemapping struct {
	globalToLocal map[[2]int32][2]int32
	localToGlobal [][2]int32
	// A reachable node must preserve rows even when none of its values are consumed.
	preserveRowCount bool
}

func (m *ColRefRemapping) addColRef(colRef [2]int32) {
	m.globalToLocal[colRef] = [2]int32{0, int32(len(m.localToGlobal))}
	m.localToGlobal = append(m.localToGlobal, colRef)
}

func (m *ColRefRemapping) String() string {
	if m == nil {
		return "empty ColRefRemapping"
	}
	sb := strings.Builder{}
	sb.WriteString("ColRefRemapping{")
	sb.WriteString("globalToLocal")
	for k, v := range m.globalToLocal {
		sb.WriteString(fmt.Sprintf("[%v : %v]", k, v))
	}
	sb.WriteString("localToGlobal")
	for k, v := range m.localToGlobal {
		sb.WriteString(fmt.Sprintf("[%v : %v]", k, v))
	}
	sb.WriteString("}")
	return sb.String()
}

// XXX: It's dangerous to copy binding/message tags if both old and new nodes are eventually used.
func (builder *QueryBuilder) copyNode(ctx *BindContext, nodeId int32) int32 {
	node := builder.qry.Nodes[nodeId]
	newNode := DeepCopyNode(node)
	newNode.Children = make([]int32, 0, len(node.Children))
	for _, child := range node.Children {
		newNode.Children = append(newNode.Children, builder.copyNode(ctx, child))
	}
	newNodeId := builder.appendNode(newNode, ctx)
	builder.inheritIndexHints(newNodeId, nodeId)
	if _, ok := builder.correlatedDerivedSetBoundary[nodeId]; ok {
		builder.correlatedDerivedSetBoundary[newNodeId] = struct{}{}
	}
	return newNodeId
}

func aggregateDependsOnInputOrder(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "group_concat", "json_arrayagg", "json_objectagg":
		return true
	default:
		return false
	}
}

type rowCarrierCost struct {
	aggregateCost int
	varlen        bool
	width         int64
}

func getRowCarrierTypeCost(typ plan.Type) rowCarrierCost {
	if typ.Id < 0 || typ.Id > int32(^uint8(0)) {
		return rowCarrierCost{varlen: true, width: int64(^uint32(0) >> 1)}
	}
	switch types.T(typ.Id) {
	case types.T_bool, types.T_int8, types.T_uint8:
		return rowCarrierCost{width: 1}
	case types.T_int16, types.T_uint16, types.T_year, types.T_enum:
		return rowCarrierCost{width: 2}
	case types.T_int32, types.T_uint32, types.T_date, types.T_float32:
		return rowCarrierCost{width: 4}
	case types.T_bit, types.T_int64, types.T_uint64, types.T_datetime, types.T_time,
		types.T_float64, types.T_timestamp, types.T_decimal64:
		return rowCarrierCost{width: 8}
	case types.T_TS:
		return rowCarrierCost{width: types.TxnTsSize}
	case types.T_uuid, types.T_decimal128:
		return rowCarrierCost{width: 16}
	case types.T_Blockid:
		return rowCarrierCost{width: types.BlockidSize}
	case types.T_Rowid:
		return rowCarrierCost{width: types.RowidSize}
	case types.T_decimal256:
		return rowCarrierCost{width: 32}
	case types.T_char, types.T_varchar, types.T_blob, types.T_json, types.T_text,
		types.T_binary, types.T_varbinary, types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
		types.T_datalink, types.T_geometry, types.T_geometry32:
		width := int64(typ.Width)
		if width <= 0 {
			width = int64(^uint32(0) >> 1)
		}
		return rowCarrierCost{varlen: true, width: width}
	default:
		return rowCarrierCost{varlen: true, width: int64(^uint32(0) >> 1)}
	}
}

func getRowCarrierCost(expr *plan.Expr, aggregate bool) rowCarrierCost {
	cost := rowCarrierCost{width: 1}
	if expr != nil {
		cost = getRowCarrierTypeCost(expr.Typ)
	}
	if !aggregate || expr == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return cost
	}
	for _, arg := range expr.GetF().Args {
		cost = addRowCarrierCost(cost, getRowCarrierCost(arg, false))
	}

	switch expr.GetF().Func.ObjName {
	case "starcount":
		cost.aggregateCost = 0
	case "count", "min", "max", "any_value", "bit_and", "bit_or", "bit_xor", "sum":
		cost.aggregateCost = 1
	case "avg":
		cost.aggregateCost = 2
	case "group_concat", "json_arrayagg", "json_objectagg":
		cost.aggregateCost = 100
	default:
		cost.aggregateCost = 10
	}
	return cost
}

func addRowCarrierCost(left, right rowCarrierCost) rowCarrierCost {
	return rowCarrierCost{
		aggregateCost: left.aggregateCost + right.aggregateCost,
		varlen:        left.varlen || right.varlen,
		width:         left.width + right.width,
	}
}

func rowCarrierCostLess(left, right rowCarrierCost) bool {
	if left.aggregateCost != right.aggregateCost {
		return left.aggregateCost < right.aggregateCost
	}
	if left.varlen != right.varlen {
		return !left.varlen
	}
	return left.width < right.width
}

func chooseRowCarrier(exprs []*plan.Expr, aggregate bool) int {
	best := -1
	var bestCost rowCarrierCost
	for i, expr := range exprs {
		cost := getRowCarrierCost(expr, aggregate)
		if best < 0 || rowCarrierCostLess(cost, bestCost) {
			best = i
			bestCost = cost
		}
	}
	return best
}

func chooseTableRowCarrier(nodeType plan.Node_NodeType, cols []*plan.ColDef) int {
	best := -1
	var bestCost rowCarrierCost
	for i, col := range cols {
		if col == nil || nodeType == plan.Node_EXTERNAL_SCAN && col.Hidden {
			continue
		}
		cost := getRowCarrierCost(&plan.Expr{Typ: col.Typ}, false)
		if best < 0 || rowCarrierCostLess(cost, bestCost) {
			best = i
			bestCost = cost
		}
	}
	return best
}

func chooseUnionRowCarrier(left, right []*plan.Expr, size int) int {
	best := -1
	var bestCost rowCarrierCost
	for i := 0; i < size && i < len(left) && i < len(right); i++ {
		cost := addRowCarrierCost(getRowCarrierCost(left[i], false), getRowCarrierCost(right[i], false))
		if best < 0 || rowCarrierCostLess(cost, bestCost) {
			best = i
			bestCost = cost
		}
	}
	return best
}

// A filter introduced by pushdown passes its child's output slots through.
// Before remapping it has no projection of its own, so inspect the owner of
// those slots when deciding which set-operation columns must be preserved.
func (builder *QueryBuilder) setInputProjection(node *plan.Node) *plan.Node {
	for node.NodeType == plan.Node_FILTER && len(node.BindingTags) == 0 && len(node.ProjectList) == 0 && len(node.Children) == 1 {
		node = builder.qry.Nodes[node.Children[0]]
	}
	return node
}

// A nested set may need more columns for duplicate elimination than
// UNION ALL consumes. Project only after the child has compared whole rows.
func (builder *QueryBuilder) projectSetInput(parent *plan.Node, side int, tag int32, input, output *ColRefRemapping) error {
	childID := parent.Children[side]
	child := builder.qry.Nodes[childID]
	cols := make([]*Expr, len(output.localToGlobal))
	for i, ref := range output.localToGlobal {
		source := [2]int32{tag, ref[1]}
		slot, ok := input.globalToLocal[source]
		if !ok || slot[1] < 0 || int(slot[1]) >= len(child.ProjectList) {
			return moerr.NewInternalErrorf(builder.GetContext(), "missing set input column %d after remap", ref[1])
		}
		cols[i] = GetColExpr(child.ProjectList[slot[1]].Typ, 0, slot[1])
	}
	parent.Children[side] = builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{childID}, ProjectList: cols,
	}, nil)
	// Set expressions reference only the left input. Its original slots
	// have all been read, so reuse the mapping for the projected layout.
	if side == 0 {
		clear(input.globalToLocal)
		input.localToGlobal = input.localToGlobal[:0]
		for _, ref := range output.localToGlobal {
			input.addColRef([2]int32{tag, ref[1]})
		}
	}
	return nil
}

func canPruneSampleExprs(node, child *plan.Node) bool {
	if len(node.AggList) <= 1 {
		return true
	}
	if child.NodeType != plan.Node_TABLE_SCAN || child.TableDef == nil || len(child.BindingTags) == 0 {
		return false
	}

	tag := child.BindingTags[0]
	for _, expr := range node.AggList {
		col := expr.GetCol()
		if col == nil || col.RelPos != tag || col.ColPos < 0 || int(col.ColPos) >= len(child.TableDef.Cols) {
			return false
		}
		tableCol := child.TableDef.Cols[col.ColPos]
		if tableCol == nil || !expr.Typ.NotNullable || !tableCol.Typ.NotNullable {
			return false
		}
	}
	return true
}

// retainInputOrder keeps windows on each order-transparent input path.
// Order-sensitive aggregates expose the input sequence in their result, even
// when a window's own output column is not referenced. Stacked windows must all
// remain because an earlier ordering can determine tie order in a later one.
// The returned references are temporary and must be released after child
// remapping.
func (builder *QueryBuilder) retainInputOrder(nodeID int32, colRefCnt map[[2]int32]int, refs [][2]int32) [][2]int32 {
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_WINDOW:
		if len(node.BindingTags) > 0 {
			ref := [2]int32{node.BindingTags[0], node.GetWindowIdx()}
			if colRefCnt[ref] == 0 {
				colRefCnt[ref]++
				refs = append(refs, ref)
			}
		}
		if len(node.Children) == 1 {
			refs = builder.retainInputOrder(node.Children[0], colRefCnt, refs)
		}
		return refs

	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_MATERIAL, plan.Node_PARTITION:
		if len(node.Children) == 1 {
			return builder.retainInputOrder(node.Children[0], colRefCnt, refs)
		}

	case plan.Node_UNION_ALL:
		for _, childID := range node.Children {
			refs = builder.retainInputOrder(childID, colRefCnt, refs)
		}
		return refs
	}

	return refs
}

func releaseRetainedOrderRefs(colRefCnt map[[2]int32]int, refs [][2]int32) {
	for _, ref := range refs {
		colRefCnt[ref]--
	}
}

// externalScanTolerates reports whether the query still references one of the
// columns that turn an external scan's parse errors into rows
// (__mo_error_message / __mo_error_text). __mo_file_line is deliberately not
// one of them: it is position metadata, and asking for it alone must not stop
// a bad record from failing the query.
func externalScanTolerates(node *plan.Node, colTag int32, colRefCnt map[[2]int32]int) bool {
	for i, col := range node.TableDef.Cols {
		if colRefCnt[[2]int32{colTag, int32(i)}] == 0 {
			continue
		}
		if catalog.IsExternalErrorToleranceCol(col.Name, col.ColId) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) remapAllColRefs(nodeID int32, step int32, colRefCnt map[[2]int32]int, colRefBool map[[2]int32]bool, sinkColRef map[[2]int32]int) (*ColRefRemapping, error) {
	node := builder.qry.Nodes[nodeID]

	remapping := &ColRefRemapping{
		globalToLocal:    make(map[[2]int32][2]int32),
		preserveRowCount: true,
	}
	remapInfo := RemapInfo{
		step:       step,
		node:       node,
		colRefCnt:  colRefCnt,
		colRefBool: colRefBool,
		sinkColRef: sinkColRef,
		remapping:  remapping,
	}

	switch node.NodeType {
	case plan.Node_VECTOR_QUERY_TOP:
		return builder.remapVectorQuery(node, step, colRefCnt, colRefBool, sinkColRef)
	case plan.Node_FUNCTION_SCAN, plan.Node_VECTOR_QUERY_SOURCE:
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		internalRemapping := &ColRefRemapping{
			globalToLocal: make(map[[2]int32][2]int32),
		}

		tag := node.BindingTags[0]
		newTableDef := CloneTableDefForPlan(node.TableDef, false)
		// The IVF emitter and the distributed candidate merge use the first
		// two physical slots for the primary key and the raw distance.
		keepIvfInputs := isIvfSearchFunctionScan(node)

		rankOrder := node.GetIndexReaderParam().GetOrderBy()
		if keepIvfInputs {
			for _, order := range rankOrder {
				increaseRefCnt(order.Expr, 1, colRefCnt)
			}
		}
		for i, col := range node.TableDef.Cols {
			globalRef := [2]int32{tag, int32(i)}
			if colRefCnt[globalRef] == 0 && !(keepIvfInputs && i < 2) {
				continue
			}

			internalRemapping.addColRef(globalRef)

			newTableDef.Cols = append(newTableDef.Cols, col)
		}

		if remapping.preserveRowCount && len(newTableDef.Cols) == 0 {
			carrier := chooseTableRowCarrier(node.NodeType, node.TableDef.Cols)
			if carrier >= 0 {
				internalRemapping.addColRef([2]int32{tag, int32(carrier)})
				newTableDef.Cols = append(newTableDef.Cols, node.TableDef.Cols[carrier])
			}
		}

		node.TableDef = newTableDef

		if keepIvfInputs {
			remapInfo.tip = "IVF candidate order"
			for _, order := range rankOrder {
				increaseRefCnt(order.Expr, -1, colRefCnt)
				if err := builder.remapColRefForExpr(order.Expr, internalRemapping.globalToLocal, &remapInfo); err != nil {
					return nil, err
				}
			}
		}

		remapInfo.tip = "FilterList"
		remapInfo.interRemapping = internalRemapping
		for idx, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, internalRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

		for i, col := range node.TableDef.Cols {
			if colRefCnt[internalRemapping.localToGlobal[i]] == 0 {
				continue
			}

			remapping.addColRef(internalRemapping.localToGlobal[i])

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: col.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   col.Name,
					},
				},
			})
		}

		if remapping.preserveRowCount && len(node.ProjectList) == 0 && len(node.TableDef.Cols) > 0 {
			remapping.addColRef(internalRemapping.localToGlobal[0])
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: node.TableDef.Cols[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
						Name:   node.TableDef.Cols[0].Name,
					},
				},
			})
		}

		if len(node.Children) == 0 {
			break
		}

		childId := node.Children[0]
		for _, expr := range node.TblFuncExprList {
			increaseRefCnt(expr, 1, colRefCnt)
		}
		childMap, err := builder.remapAllColRefs(childId, step, colRefCnt, colRefBool, sinkColRef)

		if err != nil {
			return nil, err
		}

		remapInfo.tip = "TblFuncExprList"
		remapInfo.interRemapping = internalRemapping
		for idx, expr := range node.TblFuncExprList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err = builder.remapColRefForExpr(expr, childMap.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

	case plan.Node_TABLE_SCAN, plan.Node_MATERIAL_SCAN,
		plan.Node_EXTERNAL_SCAN, plan.Node_TABLE_CLONE:
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		var blockColRefs map[[2]int32]int
		if node.NodeType == plan.Node_TABLE_SCAN && len(node.BlockFilterList) > 0 {
			// Block filters inspect relation metadata; they do not consume row
			// vectors. Keep their columns out of the scan reader unless another
			// expression also needs those columns as row data.
			blockColRefs = make(map[[2]int32]int)
			for _, expr := range node.BlockFilterList {
				increaseRefCnt(expr, 1, blockColRefs)
			}
		} else {
			for _, expr := range node.BlockFilterList {
				increaseRefCnt(expr, 1, colRefCnt)
			}
		}

		for _, rfSpec := range node.RuntimeFilterProbeList {
			if rfSpec.Expr != nil {
				increaseRefCnt(rfSpec.Expr, 1, colRefCnt)
			}
		}

		for _, orderBy := range node.OrderBy {
			increaseRefCnt(orderBy.Expr, 1, colRefCnt)
		}

		if node.IndexReaderParam != nil {
			for _, orderBy := range node.IndexReaderParam.OrderBy {
				increaseRefCnt(orderBy.Expr, 1, colRefCnt)
			}
		}

		internalRemapping := &ColRefRemapping{
			globalToLocal: make(map[[2]int32][2]int32),
			localToGlobal: make([][2]int32, 0),
		}

		colTag := node.BindingTags[0]
		originalCols := node.TableDef.Cols
		if node.NodeType == plan.Node_TABLE_SCAN {
			remapInfo.originalScanCols = originalCols
		}
		newTableDef := CloneTableDefForPlan(node.TableDef, false)

		// An external scan that reports parse errors must read the whole
		// record. Whether a record failed is a property of the record, not of
		// the projection: pruning the column that fails to convert would make
		// `select __mo_error_message from t` -- the query that asks which
		// records failed -- answer "none", because nothing was converted.
		keepAllRecordCols := node.NodeType == plan.Node_EXTERNAL_SCAN &&
			externalScanTolerates(node, colTag, colRefCnt)

		for i, col := range node.TableDef.Cols {
			globalRef := [2]int32{colTag, int32(i)}
			if colRefCnt[globalRef] == 0 {
				if !keepAllRecordCols || col.Hidden || catalog.IsReservedExternalColName(col.Name) {
					continue
				}
			}

			internalRemapping.addColRef(globalRef)
			newTableDef.Cols = append(newTableDef.Cols, col)
		}

		if len(node.BindingTags) > 1 {
			orderFuncTag := node.BindingTags[1]
			internalRemapping.addColRef([2]int32{orderFuncTag, 0})

		}

		if remapping.preserveRowCount && len(newTableDef.Cols) == 0 {
			carrier := chooseTableRowCarrier(node.NodeType, node.TableDef.Cols)
			if carrier >= 0 {
				internalRemapping.addColRef([2]int32{colTag, int32(carrier)})
				newTableDef.Cols = append(newTableDef.Cols, node.TableDef.Cols[carrier])
			}
		}

		node.TableDef = newTableDef

		colMap := maps.Clone(internalRemapping.globalToLocal)
		for localIdx, global := range internalRemapping.localToGlobal {
			colMap[[2]int32{0, int32(localIdx)}] = global
		}
		blockColMap := colMap
		if blockColRefs != nil {
			blockColMap = maps.Clone(colMap)
			// Share positions with row columns. Give omitted metadata columns
			// separate slots so combined runtime and block filters cannot map
			// the same ColPos to different physical columns.
			nextPos := int32(len(internalRemapping.localToGlobal))
			for i := range originalCols {
				globalRef := [2]int32{colTag, int32(i)}
				if blockColRefs[globalRef] == 0 {
					continue
				}
				if _, ok := blockColMap[globalRef]; ok {
					continue
				}
				blockColMap[globalRef] = [2]int32{0, nextPos}
				blockColMap[[2]int32{0, nextPos}] = globalRef
				nextPos++
			}
		}

		remapInfo.tip = "FilterList"
		remapInfo.interRemapping = internalRemapping
		for idx, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, colMap, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

		remapInfo.tip = "BlockFilterList"
		for idx, expr := range node.BlockFilterList {
			if blockColRefs == nil {
				increaseRefCnt(expr, -1, colRefCnt)
			}
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, blockColMap, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

		remapInfo.tip = "RuntimeFilterProbeList"
		for idx, rfSpec := range node.RuntimeFilterProbeList {
			if rfSpec.Expr != nil {
				increaseRefCnt(rfSpec.Expr, -1, colRefCnt)
				remapInfo.srcExprIdx = idx
				err := builder.remapColRefForExpr(rfSpec.Expr, colMap, &remapInfo)
				if err != nil {
					return nil, err
				}
				col := rfSpec.Expr.GetCol()
				if len(col.Name) == 0 {
					col.Name = node.TableDef.Cols[col.ColPos].Name
				}
			}
		}

		remapInfo.tip = "OrderBy"
		for idx, orderBy := range node.OrderBy {
			increaseRefCnt(orderBy.Expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(orderBy.Expr, colMap, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

		remapInfo.tip = "IndexOrderBy"
		if node.IndexReaderParam != nil {
			for idx, orderBy := range node.IndexReaderParam.OrderBy {
				increaseRefCnt(orderBy.Expr, -1, colRefCnt)
				remapInfo.srcExprIdx = idx
				err := builder.remapColRefForExpr(orderBy.Expr, colMap, &remapInfo)
				if err != nil {
					return nil, err
				}
			}
		}

		for i, col := range node.TableDef.Cols {
			if colRefCnt[internalRemapping.localToGlobal[i]] == 0 {
				continue
			}

			remapping.addColRef(internalRemapping.localToGlobal[i])

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: col.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[internalRemapping.localToGlobal[i]],
					},
				},
			})
		}

		if len(node.BindingTags) > 1 {
			orderFuncTag := node.BindingTags[1]

			if colRefCnt[[2]int32{orderFuncTag, 0}] > 0 {
				remapping.addColRef([2]int32{orderFuncTag, 0})

				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: node.IndexReaderParam.OrderBy[0].Expr.Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: 0,
							ColPos: int32(len(node.TableDef.Cols)),
							Name:   "__dist_func__",
						},
					},
				})
			}
		}

		if remapping.preserveRowCount && len(node.ProjectList) == 0 && len(node.TableDef.Cols) > 0 {
			remapping.addColRef(internalRemapping.localToGlobal[0])
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: node.TableDef.Cols[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
						Name:   builder.nameByColRef[internalRemapping.localToGlobal[0]],
					},
				},
			})
		}

		if err := builder.refreshMongoScanPushdown(node); err != nil {
			return nil, err
		}

	case plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL:

		thisTag := node.BindingTags[0]
		leftOutput := builder.setInputProjection(builder.qry.Nodes[node.Children[0]])
		rightOutput := builder.setInputProjection(builder.qry.Nodes[node.Children[1]])
		pruneOutput := node.NodeType == plan.Node_UNION_ALL
		allowAutoIncrement := pruneOutput && inInformationSchemaTables(leftOutput)
		for i, expr := range node.ProjectList {
			globalRef := [2]int32{thisTag, int32(i)}
			// Only UNION ALL can discard unused positions. Other set
			// operators compare the entire tuple, including hidden keys.
			if pruneOutput && colRefCnt[globalRef] == 0 &&
				(i >= len(leftOutput.ProjectList) || canDiscardProjection(leftOutput.ProjectList[i], allowAutoIncrement)) &&
				(i >= len(rightOutput.ProjectList) || exprCanRemoveProject(rightOutput.ProjectList[i])) {
				continue
			}
			increaseRefCnt(expr, 1, colRefCnt)
			remapping.addColRef(globalRef)
		}
		if remapping.preserveRowCount && len(remapping.localToGlobal) == 0 && len(node.ProjectList) > 0 {
			carrier := chooseUnionRowCarrier(leftOutput.ProjectList, rightOutput.ProjectList, len(node.ProjectList))
			if carrier < 0 {
				carrier = chooseRowCarrier(node.ProjectList, false)
			}
			if carrier >= 0 {
				increaseRefCnt(node.ProjectList[carrier], 1, colRefCnt)
				remapping.addColRef([2]int32{thisTag, int32(carrier)})
			}
		}

		switch rightOutput.NodeType {
		case plan.Node_PROJECT, plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
			for _, ref := range remapping.localToGlobal {
				colRefCnt[[2]int32{rightOutput.BindingTags[0], ref[1]}]++
			}
		}
		width := len(remapping.localToGlobal)
		var leftRemapping *ColRefRemapping
		for side, output := range [2]*plan.Node{leftOutput, rightOutput} {
			childID := node.Children[side]
			tags := output.BindingTags
			childMap, err := builder.remapAllColRefs(childID, step, colRefCnt, colRefBool, sinkColRef)
			if err != nil {
				return nil, err
			}
			if pruneOutput && len(tags) == 1 && len(builder.qry.Nodes[childID].ProjectList) > width &&
				(isSetOperation(output.NodeType) || output.NodeType == plan.Node_MINUS_ALL) {
				if err := builder.projectSetInput(node, side, tags[0], childMap, remapping); err != nil {
					return nil, err
				}
			}
			if side == 0 {
				leftRemapping = childMap
			}
		}
		leftNode, rightNode := builder.qry.Nodes[node.Children[0]], builder.qry.Nodes[node.Children[1]]
		if len(leftNode.ProjectList) != width || len(rightNode.ProjectList) != width {
			return nil, moerr.NewInternalErrorf(builder.GetContext(),
				"set operation child projection width mismatch after remap: left %d, right %d, output %d",
				len(leftNode.ProjectList), len(rightNode.ProjectList), width)
		}

		remapInfo.tip = "ProjectList"
		for i, ref := range remapping.localToGlobal {
			expr := node.ProjectList[ref[1]]
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = int(ref[1])
			if err := builder.remapColRefForExpr(expr, leftRemapping.globalToLocal, &remapInfo); err != nil {
				return nil, err
			}
			expr.Typ = setOperationOutputType(node.NodeType, leftNode.ProjectList[i].Typ, rightNode.ProjectList[i].Typ)
			node.ProjectList[i] = expr
		}
		clear(node.ProjectList[width:])
		node.ProjectList = node.ProjectList[:width]

		if !pruneOutput && int(nodeID) < len(builder.ctxByNode) {
			if err := builder.ctxByNode[nodeID].bindSetGroupKeys(builder.GetContext(), node); err != nil {
				return nil, err
			}
		}

		// Only a surviving UNION can authorize local duplicate suppression.
		// Its children now have their final probe orientation and projections.
		if node.NodeType == plan.Node_UNION && slices.Contains(builder.distinctPageUnions, nodeID) && builder.canUseDistinctPageProbe() {
			for _, child := range node.Children {
				if join := builder.distinctProbeJoin(child); join != nil {
					join.ExtraOptions = UnionDistinctProbe
				}
			}
		}

	case plan.Node_JOIN:
		node.SpillMem = builder.joinSpillMem

		var markOperandNotNullable [][]bool
		if node.JoinType == plan.Node_MARK && len(node.Children) == 2 {
			if builder.nullableInsertFKMarks[nodeID] {
				builder.selectInsertFKMarkKey(node)
			}
			leftTags := make(map[int32]bool)
			for _, tag := range builder.enumerateTags(node.Children[0]) {
				leftTags[tag] = true
			}
			rightTags := make(map[int32]bool)
			for _, tag := range builder.enumerateTags(node.Children[1]) {
				rightTags[tag] = true
			}
			markOperandNotNullable = make([][]bool, len(node.OnList))
			for conditionIdx, condition := range node.OnList {
				fn := condition.GetF()
				if fn == nil {
					continue
				}
				markOperandNotNullable[conditionIdx] = make([]bool, len(fn.Args))
				for argIdx, arg := range fn.Args {
					leftRef := exprRefsAnyTag(arg, leftTags)
					rightRef := exprRefsAnyTag(arg, rightTags)
					if leftRef == rightRef {
						continue
					}
					childID := node.Children[1]
					if leftRef {
						childID = node.Children[0]
					}
					markOperandNotNullable[conditionIdx][argIdx] =
						builder.exprEffectivelyNotNullableBeforeRemap(arg, childID)
				}
			}
		}

		for _, expr := range node.OnList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		if node.SingleJoinDistinctKey != nil {
			increaseRefCnt(node.SingleJoinDistinctKey, 1, colRefCnt)
		}
		if node.DedupJoinCtx != nil {
			for _, col := range node.DedupJoinCtx.OldColList {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]++
			}

			// OldColCaptureList: build_placeholder points to the build-side
			// (right child) NULL column whose slot will receive the captured
			// probe value; probe_source points to the probe-side (left child)
			// column to capture. Both must survive refcount pruning.
			for _, cap := range node.DedupJoinCtx.OldColCaptureList {
				colRefCnt[[2]int32{cap.BuildPlaceholder.RelPos, cap.BuildPlaceholder.ColPos}]++
				colRefCnt[[2]int32{cap.ProbeSource.RelPos, cap.ProbeSource.ColPos}]++
			}
		}

		leftID := node.Children[0]
		leftRemapping, err := builder.remapAllColRefs(leftID, step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		internalMap := maps.Clone(leftRemapping.globalToLocal)

		rightID := node.Children[1]
		rightRemapping, err := builder.remapAllColRefs(rightID, step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		for k, v := range rightRemapping.globalToLocal {
			internalMap[k] = [2]int32{1, v[1]}
		}

		remapInfo.tip = "OnList"
		for idx, expr := range node.OnList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, internalMap, &remapInfo)
			if err != nil {
				return nil, err
			}
			refreshExprNullabilityFromInputs(
				expr,
				builder.qry.Nodes[leftID].ProjectList,
				builder.qry.Nodes[rightID].ProjectList,
			)
			if idx < len(markOperandNotNullable) {
				if fn := expr.GetF(); fn != nil {
					for argIdx, provenNotNullable := range markOperandNotNullable[idx] {
						if argIdx < len(fn.Args) {
							fn.Args[argIdx].Typ.NotNullable =
								fn.Args[argIdx].Typ.NotNullable && provenNotNullable
						}
					}
				}
			}
		}
		if node.JoinType == plan.Node_MARK &&
			node.Stats != nil && node.Stats.HashmapStats != nil &&
			node.Stats.HashmapStats.Shuffle &&
			!markJoinSupportsShuffle(node, builder, nil, nil, true) {
			node.Stats.HashmapStats.Shuffle = false
			node.Stats.HashmapStats.ShuffleColIdx = -1
		}

		if key := node.SingleJoinDistinctKey; key != nil {
			remapInfo.tip = "SingleJoinDistinctKey"
			increaseRefCnt(key, -1, colRefCnt)
			if err := builder.remapColRefForExpr(key, internalMap, &remapInfo); err != nil {
				return nil, err
			}
			if col := key.GetCol(); col == nil || col.RelPos != 1 {
				return nil, moerr.NewInternalError(builder.GetContext(), "scalar DISTINCT key is not a build column")
			}
		}

		remapInfo.tip = "DedupJoinCtx"
		if node.DedupJoinCtx != nil {
			for i, col := range node.DedupJoinCtx.OldColList {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				err := builder.remapSingleColRef(&node.DedupJoinCtx.OldColList[i], internalMap, &remapInfo)
				if err != nil {
					return nil, err
				}
			}

			for i := range node.DedupJoinCtx.OldColCaptureList {
				cap := &node.DedupJoinCtx.OldColCaptureList[i]
				colRefCnt[[2]int32{cap.BuildPlaceholder.RelPos, cap.BuildPlaceholder.ColPos}]--
				if err := builder.remapSingleColRef(&cap.BuildPlaceholder, internalMap, &remapInfo); err != nil {
					return nil, err
				}
				colRefCnt[[2]int32{cap.ProbeSource.RelPos, cap.ProbeSource.ColPos}]--
				if err := builder.remapSingleColRef(&cap.ProbeSource, internalMap, &remapInfo); err != nil {
					return nil, err
				}
			}
		}

		if node.JoinType == plan.Node_DEDUP && len(node.DedupColTypes) == 0 {
			node.DedupColTypes = []plan.Type{node.OnList[0].GetF().Args[0].Typ}
		}

		childProjList := builder.qry.Nodes[leftID].ProjectList
		for i, globalRef := range leftRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)
			outputType := outputTypeAfterNullExtension(node, 0, childProjList[i].Typ)
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: outputType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		if node.JoinType == plan.Node_MARK {
			globalRef := [2]int32{node.BindingTags[0], 0}
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: plan.Type{
					Id:          int32(types.T_bool),
					NotNullable: false,
				},
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: -1,
						ColPos: 0,
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		} else {
			childProjList = builder.qry.Nodes[rightID].ProjectList
			for i, globalRef := range rightRemapping.localToGlobal {
				if colRefCnt[globalRef] == 0 {
					continue
				}

				remapping.addColRef(globalRef)

				outputType := outputTypeAfterNullExtension(node, 1, childProjList[i].Typ)

				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: outputType,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: 1,
							ColPos: int32(i),
							Name:   builder.nameByColRef[globalRef],
						},
					},
				})
			}
		}

		if len(node.ProjectList) == 0 && len(leftRemapping.localToGlobal) > 0 {
			globalRef := leftRemapping.localToGlobal[0]
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: builder.qry.Nodes[leftID].ProjectList[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

	case plan.Node_AGG:
		// Some DML duplicate-check aggregates intentionally expose positional
		// output. They are already fully projected and cannot participate in the
		// global-tag pruning protocol used by regular aggregates.
		if len(node.BindingTags) < 2 {
			for i := range node.ProjectList {
				remapping.addColRef([2]int32{0, int32(i)})
			}
			return remapping, nil
		}
		if len(node.GroupByHashKey) > 0 {
			// DISTINCT lowering's positional projection is provisional.
			node.ProjectList = nil
		}
		groupTag := node.BindingTags[0]
		aggregateTag := node.BindingTags[1]
		groupSize := int32(len(node.GroupBy))

		// HAVING is evaluated inside the aggregate node, so its output refs are
		// consumers even when the outer projection does not expose them.
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		neededAggCount := int32(0)
		firstNeededAgg := int32(-1)
		for i, expr := range node.AggList {
			if colRefCnt[[2]int32{aggregateTag, int32(i)}] > 0 || !exprCanRemoveProject(expr) {
				neededAggCount++
				if firstNeededAgg < 0 {
					firstNeededAgg = int32(i)
				}
			}
		}
		// A scalar aggregate must still produce exactly one row, including for
		// empty input. Keep one aggregate as the row-producing carrier when its
		// value is discarded by an outer constant projection.
		keepCarrier := false
		if remapping.preserveRowCount && groupSize == 0 && len(node.AggList) > 0 && neededAggCount == 0 {
			neededAggCount = 1
			firstNeededAgg = int32(chooseRowCarrier(node.AggList, true))
			keepCarrier = true
		}

		// Allocate a position map only when aggregate slots are actually
		// compacted. The common no-pruning path keeps the original zero-allocation
		// remapping behavior.
		pruneAgg := int(neededAggCount) < len(node.AggList)
		var aggPos []int32
		if pruneAgg {
			aggPos = make([]int32, len(node.AggList))
			for i := range aggPos {
				aggPos[i] = -1
			}
			newPos := int32(0)
			for i := range node.AggList {
				globalRef := [2]int32{aggregateTag, int32(i)}
				if colRefCnt[globalRef] == 0 && exprCanRemoveProject(node.AggList[i]) &&
					!(keepCarrier && int32(i) == firstNeededAgg) {
					continue
				}
				aggPos[i] = newPos
				newPos++
			}
		}

		for _, expr := range node.GroupBy {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		for i, expr := range node.AggList {
			if !pruneAgg || aggPos[i] >= 0 {
				increaseRefCnt(expr, 1, colRefCnt)
			}
		}

		var retainedOrderRefs [][2]int32
		for i, expr := range node.AggList {
			if pruneAgg && aggPos[i] < 0 {
				continue
			}
			// A scalar aggregate can be retained only as a row-count carrier.
			// Its discarded value cannot observe input order.
			if colRefCnt[[2]int32{aggregateTag, int32(i)}] == 0 {
				continue
			}
			if aggregateDependsOnInputOrder(expr) {
				retainedOrderRefs = builder.retainInputOrder(node.Children[0], colRefCnt, retainedOrderRefs)
				break
			}
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		releaseRetainedOrderRefs(colRefCnt, retainedOrderRefs)
		if err != nil {
			return nil, err
		}

		for _, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			if err = builder.remapHavingClause(expr, groupTag, aggregateTag, groupSize, int32(len(node.AggList)), aggPos); err != nil {
				return nil, err
			}
		}

		remapInfo.tip = "GroupBy"
		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for idx, expr := range node.GroupBy {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			refreshExprNullabilityFromInputs(expr, childProjList)

			globalRef := [2]int32{groupTag, int32(idx)}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: -1,
						ColPos: int32(idx),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		remapInfo.tip = "AggList"
		newAggList := node.AggList[:0]
		for idx, expr := range node.AggList {
			if pruneAgg && aggPos[idx] < 0 {
				continue
			}
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			newAggIdx := int32(len(newAggList))
			newAggList = append(newAggList, expr)

			globalRef := [2]int32{aggregateTag, int32(idx)}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			outputType := expr.Typ
			outputType.NotNullable =
				exprProvenNotNullableFromInputs(expr, childProjList)
			node.ProjectList = append(node.ProjectList, &Expr{
				Typ: outputType,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: -2,
						ColPos: newAggIdx + groupSize,
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}
		clear(node.AggList[len(newAggList):])
		node.AggList = newAggList

		if len(node.ProjectList) == 0 {
			if groupSize > 0 {
				globalRef := [2]int32{groupTag, 0}
				remapping.addColRef(globalRef)

				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: node.GroupBy[0].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: -1,
							ColPos: 0,
							Name:   builder.nameByColRef[globalRef],
						},
					},
				})
			} else {
				globalRef := [2]int32{aggregateTag, firstNeededAgg}
				remapping.addColRef(globalRef)

				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: node.AggList[0].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: -2,
							ColPos: 0,
							Name:   builder.nameByColRef[globalRef],
						},
					},
				})
			}
		}

		child := builder.qry.Nodes[node.Children[0]]
		if child.NodeType == plan.Node_TABLE_SCAN && len(child.FilterList) == 0 && len(node.GroupBy) == 0 && child.Limit == nil && child.Offset == nil {
			child.AggList = make([]*Expr, 0, len(node.AggList))
			for _, agg := range node.AggList {
				switch agg.GetF().Func.ObjName {
				case "starcount", "count", "min", "max":
					child.AggList = append(child.AggList, DeepCopyExpr(agg))
				default:
					child.AggList = nil
				}
				if child.AggList == nil {
					break
				}
			}
		}

	case plan.Node_SAMPLE:
		groupTag := node.BindingTags[0]
		sampleTag := node.BindingTags[1]
		groupSize := int32(len(node.GroupBy))

		// HAVING is evaluated inside the sample node, so its output refs are
		// consumers even when the outer projection does not expose them.
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		neededSampleCount := 0
		for i, expr := range node.AggList {
			if colRefCnt[[2]int32{sampleTag, int32(i)}] > 0 || !exprCanRemoveProject(expr) {
				neededSampleCount++
			}
		}

		// Multi-column sampling maintains capacity independently for each
		// expression. Only direct NOT NULL table columns provide a strict enough
		// runtime guarantee that removing an expression cannot change the sampled
		// row set. Function nullability inference is intentionally insufficient:
		// functions such as json_extract can return NULL for non-NULL arguments.
		canPruneSample := canPruneSampleExprs(node, builder.qry.Nodes[node.Children[0]])

		keepCarrier := false
		carrier := -1
		if canPruneSample && remapping.preserveRowCount && len(node.AggList) > 0 && neededSampleCount == 0 {
			carrier = chooseRowCarrier(node.AggList, false)
			neededSampleCount = 1
			keepCarrier = true
		}

		pruneSample := canPruneSample && neededSampleCount < len(node.AggList)
		var samplePos []int32
		if pruneSample {
			samplePos = make([]int32, len(node.AggList))
			for i := range samplePos {
				samplePos[i] = -1
			}
			newPos := int32(0)
			for i, expr := range node.AggList {
				globalRef := [2]int32{sampleTag, int32(i)}
				if colRefCnt[globalRef] == 0 && exprCanRemoveProject(expr) && !(keepCarrier && i == carrier) {
					continue
				}
				samplePos[i] = newPos
				newPos++
			}
		}

		increaseRefCntForExprList(node.GroupBy, 1, colRefCnt)
		for i, expr := range node.AggList {
			if !pruneSample || samplePos[i] >= 0 {
				increaseRefCnt(expr, 1, colRefCnt)
			}
		}

		// the result order of sample will follow [group by columns, sample columns, other columns].
		// and the projection list needs to be based on the result order.
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		for _, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			if err = builder.remapHavingClause(
				expr, groupTag, sampleTag, groupSize, int32(len(node.AggList)), samplePos,
			); err != nil {
				return nil, err
			}
		}

		remapInfo.tip = "GroupBy"
		// deal with group col and sample col.
		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, expr := range node.GroupBy {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = i
			err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			refreshExprNullabilityFromInputs(expr, childProjList)

			globalRef := [2]int32{groupTag, int32(i)}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: expr.Typ,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: -1,
						ColPos: int32(len(node.ProjectList)),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		offsetSize := groupSize
		remapInfo.tip = "AggList"
		newAggList := node.AggList[:0]
		for i, expr := range node.AggList {
			if pruneSample && samplePos[i] < 0 {
				continue
			}
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = i
			err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			newSampleIdx := int32(len(newAggList))
			newAggList = append(newAggList, expr)

			globalRef := [2]int32{sampleTag, int32(i)}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			outputType := expr.Typ
			outputType.NotNullable =
				exprProvenNotNullableFromInputs(expr, childProjList)
			node.ProjectList = append(node.ProjectList, &Expr{
				Typ: outputType,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: -2,
						ColPos: newSampleIdx + offsetSize,
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}
		clear(node.AggList[len(newAggList):])
		node.AggList = newAggList

		offsetSize += int32(len(node.AggList))
		childProjectionList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjectionList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i) + offsetSize,
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

	case plan.Node_TIME_WINDOW:
		timeTag := node.BindingTags[0]
		groupTag := node.BindingTags[1]

		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		// Decide what survives before touching colRefCnt: a `_wstart`/`_wend`
		// entry of AggList is a column reference to its own {timeTag, k}, so
		// counting the AggList as a consumer would make every boundary look
		// referenced by itself.
		retained := make([]bool, len(node.AggList))
		anyRetained := false
		for k, expr := range node.AggList {
			if colRefCnt[[2]int32{timeTag, int32(k)}] > 0 || !exprCanRemoveProject(expr) {
				retained[k] = true
				anyRetained = true
			}
		}
		// calRes sizes the output off Vecs[0], so the operator cannot emit a
		// zero-column batch, and the window count is the row count an outer
		// constant projection still depends on. Keep one carrier: a boundary
		// first, since it runs no aggregate.
		if !anyRetained && len(node.AggList) > 0 {
			carrier := 0
			for k, expr := range node.AggList {
				if isBoundary, _ := isTimeWindowBoundary(expr); isBoundary {
					carrier = k
					break
				}
			}
			retained[carrier] = true
		}

		// The partition keys decide which rows share a window, so they are
		// never pruned: dropping one would merge groups that must stay apart.
		// Record where each one came from before remapping rewrites it to a
		// child-local reference.
		partitionSrc := make([]int32, len(node.TimeWindowPartitionBy))
		for p, expr := range node.TimeWindowPartitionBy {
			partitionSrc[p] = -1
			if col := expr.GetCol(); col != nil {
				partitionSrc[p] = col.ColPos
			}
		}

		// Only retained aggregates consume child columns. Withholding the
		// pruned ones here is what lets the child AGG drop their inputs too.
		for k, expr := range node.AggList {
			if isBoundary, _ := isTimeWindowBoundary(expr); isBoundary || !retained[k] {
				continue
			}
			increaseRefCnt(expr, 1, colRefCnt)
		}
		increaseRefCnt(node.GroupBy[0], 1, colRefCnt)
		for _, orderBy := range node.OrderBy {
			increaseRefCnt(orderBy.Expr, 1, colRefCnt)
		}
		for _, expr := range node.TimeWindowPartitionBy {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		increaseRefCnt(node.GroupBy[0], -1, colRefCnt)
		remapInfo.tip = "GroupBy[0]"
		remapInfo.srcExprIdx = 0
		err = builder.remapColRefForExpr(node.GroupBy[0], childRemapping.globalToLocal, &remapInfo)
		if err != nil {
			return nil, err
		}
		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		refreshExprNullabilityFromInputs(node.GroupBy[0], childProjList)

		remapInfo.tip = "OrderBy"
		for idx, orderBy := range node.OrderBy {
			increaseRefCnt(orderBy.Expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err = builder.remapColRefForExpr(orderBy.Expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			refreshExprNullabilityFromInputs(orderBy.Expr, childProjList)
		}

		remapInfo.tip = "TimeWindowPartitionBy"
		for idx, expr := range node.TimeWindowPartitionBy {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			refreshExprNullabilityFromInputs(expr, childProjList)
		}

		remapInfo.tip = "AggList"
		newAggList := make([]*plan.Expr, 0, len(node.AggList))
		// The outer query still addresses these values by their original
		// AggList position, so keep the compacted index's origin.
		newToOld := make([]int32, 0, len(node.AggList))
		for k, expr := range node.AggList {
			if !retained[k] {
				continue
			}
			if isBoundary, _ := isTimeWindowBoundary(expr); !isBoundary {
				increaseRefCnt(expr, -1, colRefCnt)
				remapInfo.srcExprIdx = k
				err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
				if err != nil {
					return nil, err
				}
			}
			newAggList = append(newAggList, expr)
			newToOld = append(newToOld, int32(k))
		}
		node.AggList = newAggList

		// Address slots through the same layout the operator is built from,
		// and emit in slot order so the aggregates stay a prefix -- FILL reads
		// this projection positionally.
		layout := BuildTimeWindowLayout(node)
		for slot := int32(0); slot < layout.ColCnt; slot++ {
			for k, expr := range node.AggList {
				if layout.Slot[k] != slot {
					continue
				}
				globalRef := [2]int32{timeTag, newToOld[k]}
				if colRefCnt[globalRef] == 0 {
					continue
				}
				remapping.addColRef(globalRef)

				typ := expr.Typ
				if isBoundary, name := isTimeWindowBoundary(expr); isBoundary {
					typ = timeWindowColumnType(TimeWindowBoundaryType(node.Timestamp.Typ), name)
				} else {
					typ.NotNullable =
						exprProvenNotNullableFromInputs(expr, childProjList)
				}
				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: typ,
					Expr: &plan.Expr_Col{
						Col: &ColRef{
							RelPos: -1,
							ColPos: slot,
							Name:   builder.nameByColRef[globalRef],
						},
					},
				})
			}
		}

		// Partition keys are carried through so a GROUP BY column stays
		// selectable next to the window's aggregates. The operator always
		// evaluates them to find its boundaries, so only their output is
		// optional.
		for p, slot := range layout.PartitionSlot {
			if partitionSrc[p] < 0 {
				continue
			}
			globalRef := [2]int32{groupTag, partitionSrc[p]}
			if colRefCnt[globalRef] == 0 {
				continue
			}
			remapping.addColRef(globalRef)

			outputType := node.TimeWindowPartitionBy[p].Typ
			outputType.NotNullable = exprProvenNotNullableFromInputs(
				node.TimeWindowPartitionBy[p],
				childProjList,
			)
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: outputType,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: -1,
						ColPos: slot,
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		if len(node.FilterList) > 0 {
			outputMap := make(map[[2]int32][2]int32, len(newToOld)+len(layout.PartitionSlot))
			for k, oldIdx := range newToOld {
				slot := layout.Slot[k]
				if slot == TimeWindowSlotNone {
					continue
				}
				outputMap[[2]int32{timeTag, oldIdx}] = [2]int32{0, slot}
			}
			for p, slot := range layout.PartitionSlot {
				if partitionSrc[p] < 0 {
					continue
				}
				outputMap[[2]int32{groupTag, partitionSrc[p]}] = [2]int32{0, slot}
			}

			remapInfo.tip = "FilterList"
			for idx, expr := range node.FilterList {
				increaseRefCnt(expr, -1, colRefCnt)
				remapInfo.srcExprIdx = idx
				err = builder.remapColRefForExpr(expr, outputMap, &remapInfo)
				if err != nil {
					return nil, err
				}
			}
		}

	case plan.Node_WINDOW:
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		windowTag := node.BindingTags[0]
		windowRef := [2]int32{windowTag, node.GetWindowIdx()}
		canPruneWindow := colRefCnt[windowRef] == 0
		for _, expr := range node.WinSpecList {
			if !exprCanRemoveProject(expr) {
				canPruneWindow = false
				break
			}
		}
		if canPruneWindow {
			// The window result is neither projected nor consumed by a post-window
			// filter. Bypass both the window and its dedicated PARTITION node so
			// partition/order-only columns do not reach the scan.
			childID := node.Children[0]
			child := builder.qry.Nodes[childID]
			if child.NodeType == plan.Node_PARTITION && len(child.Children) == 1 {
				childID = child.Children[0]
				node.Children[0] = childID
			}
			childRemapping, err := builder.remapAllColRefs(childID, step, colRefCnt, colRefBool, sinkColRef)
			if err != nil {
				return nil, err
			}

			remapInfo.tip = "FilterList"
			for idx, expr := range node.FilterList {
				increaseRefCnt(expr, -1, colRefCnt)
				remapInfo.srcExprIdx = idx
				if err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo); err != nil {
					return nil, err
				}
			}

			childProjList := builder.qry.Nodes[childID].ProjectList
			node.ProjectList = nil
			for i, globalRef := range childRemapping.localToGlobal {
				if colRefCnt[globalRef] == 0 {
					continue
				}
				remapping.addColRef(globalRef)
				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: childProjList[i].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					}},
				})
			}
			if len(node.ProjectList) == 0 && len(childRemapping.localToGlobal) > 0 {
				globalRef := childRemapping.localToGlobal[0]
				remapping.addColRef(globalRef)
				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: childProjList[0].Typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
						Name:   builder.nameByColRef[globalRef],
					}},
				})
			}

			node.WinSpecList = nil
			if len(node.FilterList) == 0 {
				node.NodeType = plan.Node_PROJECT
			} else {
				node.NodeType = plan.Node_FILTER
			}
			node.BindingTags = nil
			return remapping, nil
		}

		for _, expr := range node.WinSpecList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		// remap children node
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		l := len(childProjList)

		// In the window function node,
		// the filtering conditions also need to be remapped
		remapInfo.tip = "FilterList"
		for idx, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			// get col pos from remap info
			err = builder.remapWindowClause(
				expr,
				windowTag,
				node.GetWindowIdx(),
				int32(l),
				childRemapping.globalToLocal,
				&remapInfo)
			if err != nil {
				return nil, err
			}
		}

		// append children projection list
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		// remap all window function
		remapInfo.tip = "WinSpecList"
		for idx, expr := range node.WinSpecList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}

			globalRef := [2]int32{windowTag, node.GetWindowIdx()}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			outputType := expr.Typ
			outputType.NotNullable =
				exprProvenNotNullableFromInputs(expr, childProjList)
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: outputType,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: -1,
						ColPos: int32(l),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

	case plan.Node_FILL:

		// The fill operator addresses its input positionally: it fills
		// Vecs[0..ColLen), which must line up with the aggregates the child
		// TIME_WINDOW projects. That child prunes the aggregates the outer
		// query does not reference, so drop the matching fill columns here or
		// the operator walks off the end of the batch.
		//
		// The decision has to be made before the FillVal refcounts below,
		// because fill(linear) builds its FillVal out of references to those
		// very aggregates and would otherwise keep every one of them alive.
		var sideEffectRefs [][2]int32
		// fill(prev/next/linear) must not carry values across a partition
		// boundary, so the operator needs the partition keys in its input.
		// Force the child window to project them -- the count is dropped after
		// the child is remapped, exactly like the side-effect refs below -- and
		// resolve their positions once the child's projection exists.
		var fillPartitionRefs [][2]int32
		child := builder.qry.Nodes[node.Children[0]]
		fillNeedsPartitions := node.FillType == plan.Node_PREV ||
			node.FillType == plan.Node_NEXT || node.FillType == plan.Node_LINEAR
		if child.NodeType == plan.Node_TIME_WINDOW && len(child.TimeWindowPartitionBy) > 0 && fillNeedsPartitions {
			childGroupTag := child.BindingTags[1]
			for _, expr := range child.TimeWindowPartitionBy {
				if col := expr.GetCol(); col != nil {
					ref := [2]int32{childGroupTag, col.ColPos}
					colRefCnt[ref]++
					fillPartitionRefs = append(fillPartitionRefs, ref)
				}
			}
		}
		if child.NodeType == plan.Node_TIME_WINDOW && len(node.AggList) > 0 {
			timeTag := child.BindingTags[0]
			childLayout := BuildTimeWindowLayout(child)

			newAggList := node.AggList[:0]
			newFillVal := node.FillVal[:0]
			for i := range node.AggList {
				if i >= len(childLayout.AggIdx) {
					break
				}
				// node.AggList[i] is the i'th real aggregate of the child's
				// AggList: both were built from the same ctx.times, skipping
				// the `_wstart`/`_wend` carriers.
				if colRefCnt[[2]int32{timeTag, childLayout.AggIdx[i]}] == 0 {
					// A side-effecting fill value (e.g. fill(value, sleep(1)))
					// is observable even when the filled column is discarded.
					// Keep the column and register this node as its consumer,
					// so the child window retains the matching aggregate slot.
					// The count is released after the child is remapped: no
					// one above reads the column, so FILL must not project it.
					if i < len(node.FillVal) && !exprCanRemoveProject(node.FillVal[i]) {
						ref := [2]int32{timeTag, childLayout.AggIdx[i]}
						colRefCnt[ref]++
						sideEffectRefs = append(sideEffectRefs, ref)
					} else {
						continue
					}
				}
				newAggList = append(newAggList, node.AggList[i])
				if i < len(node.FillVal) {
					newFillVal = append(newFillVal, node.FillVal[i])
				}
			}
			clear(node.AggList[len(newAggList):])
			node.AggList = newAggList
			if node.FillVal != nil {
				clear(node.FillVal[len(newFillVal):])
				node.FillVal = newFillVal
			}
		}

		for _, expr := range node.FillVal {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		for _, ref := range sideEffectRefs {
			colRefCnt[ref]--
		}
		node.TimeWindowPartitionColPos = node.TimeWindowPartitionColPos[:0]
		for _, ref := range fillPartitionRefs {
			colRefCnt[ref]--
			localRef, ok := childRemapping.globalToLocal[ref]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(),
					"fill: partition key missing from the time window's projection")
			}
			node.TimeWindowPartitionColPos = append(node.TimeWindowPartitionColPos, localRef[1])
		}

		for _, expr := range node.FillVal {
			increaseRefCnt(expr, -1, colRefCnt)
			err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		//for _, expr := range node.AggList {
		//	increaseRefCnt(expr, -1, colRefCnt)
		//	err = builder.remapColRefForExpr(expr, childRemapping.globalToLocal)
		//	if err != nil {
		//		return nil, err
		//	}
		//}

	case plan.Node_SORT, plan.Node_PARTITION:
		for _, orderBy := range node.OrderBy {
			increaseRefCnt(orderBy.Expr, 1, colRefCnt)
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		remapInfo.tip = "OrderBy"
		for idx, orderBy := range node.OrderBy {
			increaseRefCnt(orderBy.Expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(orderBy.Expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		// compilePartition sorts each input and then evaluates the partition
		// keys again during merge. Materialize volatile keys once after column
		// remapping, preserving every existing input slot and its visible type.
		if node.NodeType == plan.Node_PARTITION {
			var projects []*plan.Expr
			for _, order := range node.OrderBy {
				if !scalarResultMayChangeWhenRepeated(order.Expr) {
					continue
				}
				if projects == nil {
					for i, expr := range childProjList {
						projects = append(projects, GetColExpr(expr.Typ, 0, int32(i)))
					}
				}
				key := *order.Expr
				*order.Expr = *GetColExpr(key.Typ, 0, int32(len(projects)))
				projects = append(projects, &key)
			}
			if projects != nil {
				node.Children[0] = builder.appendNode(&plan.Node{
					NodeType: plan.Node_PROJECT, Children: []int32{node.Children[0]},
					ProjectList: projects, NotCacheable: true,
				}, builder.ctxByNode[nodeID])
			}
		}
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		if len(node.ProjectList) == 0 && len(childRemapping.localToGlobal) > 0 {
			globalRef := childRemapping.localToGlobal[0]
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

	case plan.Node_FILTER:
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		remapInfo.tip = "FilterList"
		for idx, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

		if _, boundToInput := builder.rowBoundFilters[nodeID]; boundToInput {
			// Discard the binding-time projection before adding the remapped columns.
			node.ProjectList = node.ProjectList[:0]
		}
		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		if len(node.ProjectList) == 0 {
			if len(childRemapping.localToGlobal) > 0 {
				remapping.addColRef(childRemapping.localToGlobal[0])
			}

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
					},
				},
			})
		}

	case plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
		if len(node.BindingTags) == 0 {
			node.BindingTags = []int32{0}
		}
		tag := node.BindingTags[0]
		var newProjList []*plan.Expr
		if _, preserve := builder.preserveScanProjection[nodeID]; preserve {
			for i := range node.ProjectList {
				// Pin the scan slot without discarding references from
				// validation filters and their consumers.
				ref := [2]int32{tag, int32(i)}
				colRefCnt[ref] = max(1, colRefCnt[ref])
			}
		}

		for i, expr := range node.ProjectList {
			globalRef := [2]int32{tag, int32(i)}
			if colRefCnt[globalRef] == 0 {
				continue
			}
			outputType := expr.Typ
			if node.NodeType == plan.Node_SINK_SCAN {
				outputType.NotNullable =
					builder.sinkScanOutputEffectivelyNotNullableBeforeRemap(node, i)
			}
			newProjList = append(newProjList, &plan.Expr{
				Typ: outputType,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: 0,
						ColPos: int32(i),
					},
				},
			})
			remapping.addColRef(globalRef)
			for _, sourceStep := range node.SourceStep {
				if sourceStep >= step {
					continue
				}
				colRefBool[[2]int32{sourceStep, int32(i)}] = true
			}

		}
		if len(newProjList) == 0 && len(node.ProjectList) > 0 {
			for i, expr := range node.ProjectList {
				globalRef := [2]int32{tag, int32(i)}
				newProjList = append(newProjList, &plan.Expr{
					Typ: expr.Typ,
					Expr: &plan.Expr_Col{Col: &ColRef{
						RelPos: 0,
						ColPos: int32(i),
					}},
				})
				remapping.addColRef(globalRef)
			}
		}
		node.ProjectList = newProjList

	case plan.Node_SINK:
		childNode := builder.qry.Nodes[node.Children[0]]
		if len(childNode.BindingTags) == 0 {
			childNode.BindingTags = []int32{0}
		}
		resultTag := childNode.BindingTags[0]
		if _, preserve := builder.preserveSinkProjection[nodeID]; preserve {
			for i := range node.ProjectList {
				colRefBool[[2]int32{step, int32(i)}] = true
			}
		}
		for i := range childNode.ProjectList {
			if colRefBool[[2]int32{step, int32(i)}] {
				colRefCnt[[2]int32{resultTag, int32(i)}] = 1
			}
		}

		deleteKeySource := step == builder.irregularMaintDeleteStep && nodeID == builder.qry.Steps[step]
		if deleteKeySource {
			colRefCnt[builder.irregularMaintDeletePkRef]++
		}
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		if deleteKeySource {
			colRefCnt[builder.irregularMaintDeletePkRef]--
			pos, ok := childRemapping.globalToLocal[builder.irregularMaintDeletePkRef]
			if !ok || pos[0] != 0 || pos[1] < 0 || int(pos[1]) >= len(childNode.ProjectList) {
				return nil, moerr.NewInternalError(builder.GetContext(), "irregular index delete key is missing from materialized image")
			}
			typ := childNode.ProjectList[pos[1]].Typ
			want := builder.irregularMaintDeletePkTyp
			if typ.Id != want.Id || typ.Width != want.Width || typ.Scale != want.Scale {
				return nil, moerr.NewInternalError(builder.GetContext(), "irregular index delete key type changed during remapping")
			}
			builder.irregularMaintDeletePkPos = pos[1]
			builder.irregularMaintDeletePkTyp = typ
		}
		var newProjList []*plan.Expr
		for i, expr := range node.ProjectList {
			if !colRefBool[[2]int32{step, int32(i)}] {
				continue
			}
			sinkColRef[[2]int32{step, int32(i)}] = len(newProjList)
			childPos := childRemapping.globalToLocal[[2]int32{resultTag, int32(i)}][1]
			outputType := expr.Typ
			if childPos >= 0 && int(childPos) < len(childNode.ProjectList) {
				outputType = childNode.ProjectList[childPos].Typ
			}
			newProjList = append(newProjList, &plan.Expr{
				Typ: outputType,
				Expr: &plan.Expr_Col{
					Col: &ColRef{
						RelPos: 0,
						ColPos: childPos,
						// Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		node.ProjectList = newProjList

	case plan.Node_PROJECT, plan.Node_MATERIAL:
		projectTag := node.BindingTags[0]

		keepKeys := builder.groupingProjections[node]
		var neededProj []int32

		for i, expr := range node.ProjectList {
			globalRef := [2]int32{projectTag, int32(i)}
			// A publication projection has just one required expression
			// (NEXTVAL or its cast). Plain key columns have already proved
			// uniqueness and need not be copied to the spillable source.
			if colRefCnt[globalRef] == 0 && (!keepKeys || (node.ExtraOptions == SequencePublication && expr.GetCol() != nil)) {
				continue
			}

			neededProj = append(neededProj, int32(i))
			increaseRefCnt(expr, 1, colRefCnt)
		}

		if len(neededProj) == 0 {
			increaseRefCnt(node.ProjectList[0], 1, colRefCnt)
			neededProj = append(neededProj, 0)
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		var newProjList []*plan.Expr
		remapInfo.tip = "neededProj"
		for idx, needed := range neededProj {
			expr := node.ProjectList[needed]
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}

			refreshExprNullabilityFromInputs(expr, childProjList)

			globalRef := [2]int32{projectTag, needed}
			remapping.addColRef(globalRef)

			newProjList = append(newProjList, expr)
		}

		node.ProjectList = newProjList

	case plan.Node_DISTINCT:
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		// Rewrite DISTINCT to AGG
		node.NodeType = plan.Node_AGG
		preNode := builder.qry.Nodes[node.Children[0]]
		node.GroupBy = make([]*Expr, len(preNode.ProjectList))
		node.ProjectList = make([]*Expr, len(preNode.ProjectList))
		node.SpillMem = builder.aggSpillMem

		for i, prjExpr := range preNode.ProjectList {
			node.GroupBy[i] = &plan.Expr{
				Typ: prjExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
					},
				},
			}

			node.ProjectList[i] = &plan.Expr{
				Typ: prjExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: -1,
						ColPos: int32(i),
					},
				},
			}
		}
		groups, hashKeys, keyErr := MaterializeSetEqualityKeys(builder.GetContext(), node.GroupBy, nil)
		if keyErr != nil {
			return nil, keyErr
		}
		node.GroupBy = groups
		node.GroupByHashKey = hashKeys

		remapping = childRemapping

	case plan.Node_VALUE_SCAN:
		node.NotCacheable = true
		// VALUE_SCAN always have one column now
		if node.TableDef == nil { // like select 1,2
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
			})
		} else {
			tag := node.BindingTags[0]
			newCols := make([]*plan.ColDef, 0, len(node.TableDef.Cols))
			newData := make([]*plan.ColData, 0, len(node.RowsetData.Cols))

			for i, col := range node.TableDef.Cols {
				globalRef := [2]int32{tag, int32(i)}
				if colRefCnt[globalRef] == 0 {
					continue
				}

				remapping.addColRef(globalRef)

				newCols = append(newCols, node.TableDef.Cols[i])
				newData = append(newData, node.RowsetData.Cols[i])
				node.ProjectList = append(node.ProjectList, &plan.Expr{
					Typ: col.Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: 0,
							ColPos: int32(len(node.ProjectList)),
							Name:   col.Name,
						},
					},
				})
			}

			node.TableDef.Cols = newCols
			node.RowsetData.Cols = newData
		}

	case plan.Node_LOCK_OP:
		preNode := builder.qry.Nodes[node.Children[0]]
		_, preserveProjection := builder.preserveLockProjection[nodeID]
		if preserveProjection {
			// FILTER passes through its child's binding. Preserve the full row
			// through the validation boundary just as for a direct PROJECT.
			projectionNode := preNode
			for projectionNode.NodeType == plan.Node_FILTER && len(projectionNode.Children) == 1 {
				projectionNode = builder.qry.Nodes[projectionNode.Children[0]]
			}
			if len(projectionNode.BindingTags) > 0 {
				for i := range projectionNode.ProjectList {
					colRefCnt[[2]int32{projectionNode.BindingTags[0], int32(i)}]++
				}
			}
		}

		var pkExprs []*plan.Expr
		var oldPkPos [][2]int32
		var partitionExprs []*plan.Expr
		var oldPartitionPos [][2]int32
		for _, lockTarget := range node.LockTargets {
			if lockTarget.HasPartitionCol {
				partitionExpr := &plan.Expr{
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: lockTarget.PrimaryColRelPos,
							ColPos: lockTarget.PartitionColIdxInBat,
						},
					},
				}
				increaseRefCnt(partitionExpr, 1, colRefCnt)
				partitionExprs = append(partitionExprs, partitionExpr)
				oldPartitionPos = append(oldPartitionPos, [2]int32{lockTarget.PrimaryColRelPos, lockTarget.PartitionColIdxInBat})
			} else {
				partitionExprs = append(partitionExprs, nil)
				oldPartitionPos = append(oldPartitionPos, [2]int32{})
			}
			pkExpr := &plan.Expr{
				// Typ: node.LockTargets[0].GetPrimaryColTyp(),
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: lockTarget.PrimaryColRelPos,
						ColPos: lockTarget.PrimaryColIdxInBat,
					},
				},
			}
			increaseRefCnt(pkExpr, 1, colRefCnt)
			pkExprs = append(pkExprs, pkExpr)
			oldPkPos = append(oldPkPos, [2]int32{lockTarget.PrimaryColRelPos, lockTarget.PrimaryColIdxInBat})
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		for idx, lockTarget := range node.LockTargets {
			if lockTarget.HasPartitionCol {
				if newPos, ok := childRemapping.globalToLocal[oldPartitionPos[idx]]; ok {
					lockTarget.PartitionColIdxInBat = newPos[1]
				}
				increaseRefCnt(partitionExprs[idx], -1, colRefCnt)
			}
			if newPos, ok := childRemapping.globalToLocal[oldPkPos[idx]]; ok {
				lockTarget.PrimaryColRelPos = newPos[0]
				lockTarget.PrimaryColIdxInBat = newPos[1]
			}
			increaseRefCnt(pkExprs[idx], -1, colRefCnt)
		}

		for i, globalRef := range childRemapping.localToGlobal {
			if !preserveProjection && colRefCnt[globalRef] == 0 {
				continue
			}
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: preNode.ProjectList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

	case plan.Node_APPLY:
		internalMap := make(map[[2]int32][2]int32)

		right := builder.qry.Nodes[node.Children[1]]
		rightTag := right.BindingTags[0]

		for _, expr := range right.TblFuncExprList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		leftID := node.Children[0]
		leftRemapping, err := builder.remapAllColRefs(leftID, step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		for k, v := range leftRemapping.globalToLocal {
			internalMap[k] = v
		}

		childProjList := builder.qry.Nodes[leftID].ProjectList
		for i, globalRef := range leftRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		for i, col := range right.TableDef.Cols {
			globalRef := [2]int32{rightTag, int32(i)}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: outputTypeAfterNullExtension(node, 1, col.Typ),
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 1,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		for idx, expr := range right.TblFuncExprList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, internalMap, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

	case plan.Node_INSERT, plan.Node_DELETE:
		if _, preserve := builder.preserveInsertProjection[nodeID]; preserve {
			for _, expr := range builder.qry.Nodes[node.Children[0]].ProjectList {
				increaseRefCnt(expr, 1, colRefCnt)
			}
		}
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		if len(node.ProjectList) == 0 {
			if len(childRemapping.localToGlobal) > 0 {
				remapping.addColRef(childRemapping.localToGlobal[0])
			}

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
					},
				},
			})
		}

	case plan.Node_MULTI_UPDATE:
		for _, updateCtx := range node.UpdateCtxList {
			for _, col := range updateCtx.InsertCols {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]++
			}

			for _, col := range updateCtx.DeleteCols {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]++
			}

			for _, col := range updateCtx.PartitionCols {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]++
			}
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		remapInfo.tip = "UpdateCtxList"
		for idx, updateCtx := range node.UpdateCtxList {
			remapInfo.srcExprIdx = idx
			for i, col := range updateCtx.InsertCols {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				err := builder.remapSingleColRef(&updateCtx.InsertCols[i], childRemapping.globalToLocal, &remapInfo)
				if err != nil {
					return nil, err
				}
			}

			for i, col := range updateCtx.DeleteCols {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				err := builder.remapSingleColRef(&updateCtx.DeleteCols[i], childRemapping.globalToLocal, &remapInfo)
				if err != nil {
					return nil, err
				}
			}

			for i, col := range updateCtx.PartitionCols {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				err := builder.remapSingleColRef(&updateCtx.PartitionCols[i], childRemapping.globalToLocal, &remapInfo)
				if err != nil {
					return nil, err
				}
			}
		}

		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		if len(node.ProjectList) == 0 {
			if len(childRemapping.localToGlobal) > 0 {
				remapping.addColRef(childRemapping.localToGlobal[0])
			}

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[0].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: 0,
					},
				},
			})
		}

	case plan.Node_PRE_INSERT_UK, plan.Node_UPDATE_UNIQUE:
		exprs := node.ProjectList
		if node.UpdateUniqueCtx.GetKeepLast() {
			// The final ownership flag is produced by UPDATE_UNIQUE itself.
			// Only the preceding key and payload columns belong to the child.
			exprs = exprs[:len(exprs)-1]
		}
		if node.NodeType == plan.Node_PRE_INSERT_UK {
			actions := node.PreInsertUkCtx.GetOdkuActions()
			if actions == nil {
				return nil, moerr.NewNotSupported(builder.GetContext(), "ODKU requires the ordered action operator")
			}
			exprs = append(append([]*plan.Expr{}, node.ProjectList...), odkuSourceExpressions(actions)...)
		}
		for _, expr := range exprs {
			increaseRefCnt(expr, 1, colRefCnt)
		}
		childMap, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		for _, expr := range exprs {
			increaseRefCnt(expr, -1, colRefCnt)
			if err := builder.remapColRefForExpr(expr, childMap.globalToLocal, &remapInfo); err != nil {
				return nil, err
			}
		}
		for i := range node.ProjectList {
			remapping.addColRef([2]int32{node.BindingTags[0], int32(i)})
		}
	case plan.Node_PRE_INSERT:
		if _, preserve := builder.preservePreInsertProjection[nodeID]; preserve {
			for _, expr := range builder.qry.Nodes[node.Children[0]].ProjectList {
				increaseRefCnt(expr, 1, colRefCnt)
			}
		}
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: childProjList[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: 0,
						ColPos: int32(i),
						Name:   builder.nameByColRef[globalRef],
					},
				},
			})
		}

		if node.PreInsertCtx.CompPkeyExpr != nil {
			globalRef := [2]int32{node.BindingTags[0], 0}
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: node.PreInsertCtx.CompPkeyExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: -1,
						ColPos: 0,
					},
				},
			})
		} else if node.PreInsertCtx.ClusterByExpr != nil {
			globalRef := [2]int32{node.BindingTags[0], 0}
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ: node.PreInsertCtx.ClusterByExpr.Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: -1,
						ColPos: 0,
					},
				},
			})
		}

	default:
		return nil, moerr.NewInternalError(builder.GetContext(), "unsupport node type")
	}

	node.BindingTags = nil

	return remapping, nil
}

func (builder *QueryBuilder) markSinkProject(nodeID int32, step int32, colRefBool map[[2]int32]bool) {
	node := builder.qry.Nodes[nodeID]

	switch node.NodeType {
	case plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
		for _, i := range node.SourceStep {
			if i >= step {
				for _, expr := range node.ProjectList {
					colRefBool[[2]int32{i, expr.GetCol().ColPos}] = true
				}
			}
		}
	default:
		for i := range node.Children {
			builder.markSinkProject(node.Children[i], step, colRefBool)
		}
	}
}

func (builder *QueryBuilder) rewriteStarApproxCount(nodeID int32) {
	node := builder.qry.Nodes[nodeID]

	switch node.NodeType {
	case plan.Node_AGG:
		if len(node.GroupBy) == 0 && len(node.AggList) == 1 {
			if agg := node.AggList[0].GetF(); agg != nil && agg.Func.ObjName == "approx_count" {
				if len(node.Children) == 1 {
					child := builder.qry.Nodes[node.Children[0]]
					if child.NodeType == plan.Node_TABLE_SCAN && child.QueryPublicationRef == 0 && len(child.FilterList) == 0 {
						agg.Func.ObjName = "sum"
						fr, _ := function.GetFunctionByName(context.TODO(), "sum", []types.Type{types.T_int64.ToType()})
						agg.Func.Obj = fr.GetEncodedOverloadID()
						agg.Args[0] = &plan.Expr{
							Expr: &plan.Expr_Col{
								Col: &plan.ColRef{
									RelPos: 0,
									ColPos: Metadata_Rows_Cnt_Pos,
								},
							},
						}

						var exprs []*plan.Expr
						str := child.ObjRef.SchemaName + "." + child.TableDef.Name
						exprs = append(exprs, &plan.Expr{
							Typ: Type{
								Id:          int32(types.T_varchar),
								NotNullable: true,
								Width:       int32(len(str)),
							},
							Expr: &plan.Expr_Lit{
								Lit: &plan.Literal{
									Value: &plan.Literal_Sval{
										Sval: str,
									},
								},
							},
						})
						str = child.TableDef.Cols[0].Name
						exprs = append(exprs, &plan.Expr{
							Typ: Type{
								Id:          int32(types.T_varchar),
								NotNullable: true,
								Width:       int32(len(str)),
							},
							Expr: &plan.Expr_Lit{
								Lit: &plan.Literal{
									Value: &plan.Literal_Sval{
										Sval: str,
									},
								},
							},
						})
						scanNode := &plan.Node{
							NodeType: plan.Node_VALUE_SCAN,
						}
						childId := builder.appendNode(scanNode, nil)
						children := []int32{childId}
						node.Children[0] = builder.buildMetadataScan(nil, nil, exprs, children)
						child = builder.qry.Nodes[node.Children[0]]
						switch expr := agg.Args[0].Expr.(type) {
						case *plan.Expr_Col:
							expr.Col.RelPos = child.BindingTags[0]
							agg.Args[0].Typ = child.TableDef.Cols[expr.Col.ColPos].Typ
						}
					}
				}
			}
		}
	default:
		for i := range node.Children {
			builder.rewriteStarApproxCount(node.Children[i])
		}
	}
}

func (builder *QueryBuilder) removeUnnecessaryProjections(nodeID int32) int32 {
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) == 0 {
		return nodeID
	}

	for i, childID := range node.Children {
		node.Children[i] = builder.removeUnnecessaryProjections(childID)
	}

	if node.NodeType != plan.Node_PROJECT {
		return nodeID
	}
	childNodeID := node.Children[0]
	childNode := builder.qry.Nodes[childNodeID]
	if len(childNode.ProjectList) != 0 {
		return nodeID
	}
	if childNode.NodeType == plan.Node_JOIN {
		return nodeID
	}
	childNode.ProjectList = node.ProjectList
	return childNodeID
}

func (builder *QueryBuilder) createQuery() (*Query, error) {
	var err error
	colRefBool := make(map[[2]int32]bool)
	sinkColRef := make(map[[2]int32]int)

	builder.applyEnumSetHashKeys()
	builder.parseOptimizeHints()
	if builder.sqlCalcFoundRows {
		if builder.optimizerHints == nil {
			builder.optimizerHints = &OptimizerHints{}
		}
		// Preserve the complete input stream for FOUND_ROWS(); this hint is
		// internal and overrides global limit-pushdown settings for this query.
		builder.optimizerHints.pushDownLimitToScan = 1
		builder.optimizerHints.pushDownTopThroughLeftJoin = 1
	}
	for i, rootID := range builder.qry.Steps {
		deferredPoints := make(map[int32]struct{})
		builder.skipStats = builder.canSkipStats()
		if err = builder.rewriteDistinctToAGG(rootID); err != nil {
			return nil, err
		}
		builder.rewriteEffectlessAggToProject(rootID)
		builder.retainQueryPublicationProjections(rootID)
		rootID = builder.optimizeFilters(rootID, deferredPoints)
		// Multi-step plans can reuse a producer across different consumers.
		if len(builder.qry.Steps) == 1 && !builder.skipStats {
			for _, id := range builder.distinctPageUnions {
				for _, arm := range builder.qry.Nodes[id].Children {
					builder.groupDistinctSetArm(arm)
				}
			}
		}
		builder.pushdownLimitToTableScan(rootID)

		colRefCnt := make(map[[2]int32]int)
		builder.countColRefs(rootID, colRefCnt)
		builder.removeSimpleProjections(rootID, plan.Node_UNKNOWN, false, colRefCnt)
		ReCalcNodeStats(rootID, builder, true, false, true)
		builder.determineBuildAndProbeSide(rootID, true)
		determineHashOnPK(rootID, builder)
		tagCnt := make(map[int32]int)
		rootID = builder.removeEffectlessLeftJoins(rootID, tagCnt)
		builder.pushdownTopThroughLeftJoin(rootID)
		ReCalcNodeStats(rootID, builder, true, false, true)

		rootID = builder.aggPushDown(rootID)
		ReCalcNodeStats(rootID, builder, true, false, true)
		rootID = builder.determineJoinOrder(rootID)
		colMap := make(map[[2]int32]int)
		colGroup := make([]int, 0)
		builder.removeRedundantJoinCond(rootID, colMap, colGroup)
		ReCalcNodeStats(rootID, builder, true, false, true)
		rootID = builder.applyAssociativeLaw(rootID)
		builder.determineBuildAndProbeSide(rootID, true)
		rootID = builder.aggPullup(rootID, rootID)
		ReCalcNodeStats(rootID, builder, true, false, true)
		rootID = builder.pushdownSemiAntiJoins(rootID)
		builder.optimizeDistinctAgg(rootID, builder.singleConsumerCheck(rootID))
		ReCalcNodeStats(rootID, builder, true, false, true)
		builder.determineBuildAndProbeSide(rootID, true)
		builder.disableMemoryUnsafeRightDedup(rootID)

		builder.qry.Steps[i] = rootID

		// XXX: This will be removed soon, after merging implementation of all hash-join operators
		builder.swapJoinChildren(rootID)
		reCalcNodeStatsAfterSwap(rootID, builder, true, true, true)

		determineHashOnPK(rootID, builder)
		determineShuffleMethod(rootID, builder)
		determineShuffleMethod2(rootID, -1, builder)
		if builder.optimizerHints != nil && builder.optimizerHints.printShuffle == 1 && HasShuffleInPlan(builder.qry) {
			logutil.Infof("has shuffle node in plan! sql: %v", builder.compCtx.GetRootSql())
		}
		// after determine shuffle, be careful when calling ReCalcNodeStats again.
		// needResetHashMapStats should always be false from here
		builder.prepareSpecialIndexGuards(rootID)
		// Preserve correlated key points across index rewrites that may move a
		// component predicate into the index and remove it from the base scan.
		if builder.addCompositePointCandidates(rootID, deferredPoints) {
			clear(colRefCnt)
			builder.countColRefs(rootID, colRefCnt)
		}
		idxColMap := make(map[[2]int32]*plan.Expr)
		protected := builder.qry.Nodes[rootID].ExtraOptions == PublishedViewStreamOption
		if !protected {
			rootID, err = builder.applyScanOrderingAndHints(rootID, colRefCnt, idxColMap)
			if err == nil {
				rootID, err = builder.applyIndices(rootID, colRefCnt, idxColMap)
			}
		}
		builder.resetSpecialIndexGuards()
		if err != nil {
			return nil, err
		}
		// 标量向量选择器会替换根节点，后续 remap 必须使用新根。
		builder.qry.Steps[i] = rootID
		compositePartBlockFilters, needsLate := builder.collectCompositePartBlockFilters(rootID, true, nil)
		if needsLate {
			builder.mergeFiltersOnCompositeKey(rootID, false, nil)
			builder.retainConsumedCompositePartBlockFilters(compositePartBlockFilters)
		}
		reCalcNodeStatsAfterSwap(rootID, builder, true, false, false)
		if needsLate {
			builder.appendCompoundKeyBlockFilters(rootID)
			builder.appendCompositePartBlockFilters(compositePartBlockFilters)
			sortFilterListByStats(builder.GetContext(), rootID, builder)
			clear(colRefCnt)
			builder.countColRefs(rootID, colRefCnt)
		}

		builder.generateRuntimeFilters(rootID)
		builder.pushdownVectorIndexTopToTableScan(rootID)
		builder.queryPublicationJoinRewritesDone = true
		builder.removeSimpleProjections(rootID, plan.Node_UNKNOWN, false, colRefCnt)
		builder.queryPublicationJoinRewritesDone = false
		reCalcNodeStatsAfterSwap(rootID, builder, true, false, false)
		if exact, _ := builder.GetContext().Value(defines.IvfExactSearch{}).(bool); exact &&
			(builder.optimizerHints == nil || builder.optimizerHints.blockFilter != 2) {
			builder.addIvfExactPkBlockFilters(rootID)
		}
		builder.deduplicateBlockFilters(rootID)
		builder.forceJoinOnOneCN(rootID, false)
		// after this ,never call ReCalcNodeStats again !!!

		if builder.isForUpdate {
			reCheckifNeedLockWholeTable(builder)
		}

		builder.handleMessages(rootID)

		if !protected {
			builder.rewriteStarApproxCount(rootID)
		}

		if builder.qry.StmtType != plan.Query_SELECT {
			builder.updateLocksOnDemand(rootID)
		}
		rootNode := builder.qry.Nodes[rootID]

		for j := range rootNode.ProjectList {
			colRefBool[[2]int32{int32(i), int32(j)}] = false
			if i == len(builder.qry.Steps)-1 {
				colRefBool[[2]int32{int32(i), int32(j)}] = true
			}
		}
	}

	for i := range builder.qry.Steps {
		rootID := builder.qry.Steps[i]
		builder.markSinkProject(rootID, int32(i), colRefBool)
	}

	for i := len(builder.qry.Steps) - 1; i >= 0; i-- {
		rootID := builder.qry.Steps[i]
		rootNode := builder.qry.Nodes[rootID]
		colRefCnt := make(map[[2]int32]int)
		if len(rootNode.BindingTags) > 0 {
			resultTag := rootNode.BindingTags[0]
			for j := range rootNode.ProjectList {
				colRefCnt[[2]int32{resultTag, int32(j)}] = 1
			}
		}
		_, err = builder.remapAllColRefs(rootID, int32(i), colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		builder.qry.Steps[i] = builder.removeUnnecessaryProjections(rootID)
	}

	// Keep the SINK metadata remap for ordinary logical SINK_SCAN consumers.
	// Irregular maintenance separately resolved the physical child key above.
	builder.sinkColRef = sinkColRef
	for nodeID := range builder.positionalSinkScans {
		node := builder.qry.Nodes[nodeID]
		if node.NodeType != plan.Node_SINK_SCAN || len(node.SourceStep) == 0 {
			continue
		}
		for _, expr := range node.ProjectList {
			col, ok := expr.Expr.(*plan.Expr_Col)
			if !ok {
				continue
			}
			if newPos, ok := sinkColRef[[2]int32{node.SourceStep[0], col.Col.ColPos}]; ok {
				col.Col.ColPos = int32(newPos)
			}
		}
	}

	err = builder.lockTableIfLockNoRowsAtTheEndForDelAndUpdate()
	if err != nil {
		return nil, err
	}

	//for i := 1; i < len(builder.qry.Steps); i++ {
	//	builder.remapSinkScanColRefs(builder.qry.Steps[i], int32(i), sinkColRef)
	//}
	builder.hintQueryType()
	builder.prefilterDeleteIndexes()
	if err := builder.finalizeZeroScalarAuthorizationSources(); err != nil {
		return nil, err
	}
	for _, scan := range builder.windowValidationScans {
		if scan == nil {
			continue
		}
		scan.NodeId = int32(len(builder.qry.Nodes))
		builder.qry.Nodes = append(builder.qry.Nodes, scan)
		builder.ctxByNode = append(builder.ctxByNode, nil)
	}
	if builder.publishedViews != nil {
		if _, err := ValidatePublishedViewStreams(builder.GetContext(), builder.qry, builder.publishedViews.requirements); err != nil {
			return nil, err
		}
	}
	if builder.hasUntrackedSessionDependency && len(builder.qry.Steps) != 0 {
		// Contexts without a dependency owner cannot reuse session-bound plans.
		builder.qry.Nodes[builder.qry.Steps[len(builder.qry.Steps)-1]].NotCacheable = true
	}
	if err := builder.materializeSetEqualityKeys(); err != nil {
		return nil, err
	}
	sanitizeQueryPlanCollations(builder.qry)
	if builder.publishedViews != nil {
		// The compiler checks the same stream layout after planner-only text
		// collation markers have been lowered in the query.
		for i := range builder.publishedViews.requirements {
			for j := range builder.publishedViews.requirements[i].Output {
				sanitizePlannerCollationType(&builder.publishedViews.requirements[i].Output[j], false)
			}
		}
	}
	return builder.qry, nil
}

// materializeSetEqualityKeys preserves UCA set-membership equality before
// planner-only collation markers (224/255) are lowered at planner exit.
func (builder *QueryBuilder) materializeSetEqualityKeys() error {
	for _, node := range builder.qry.Nodes {
		if node == nil || len(node.ProjectList) == 0 {
			continue
		}
		if len(node.GroupBy) > 0 && len(node.GroupBy) != len(node.ProjectList) {
			continue
		}
		switch node.NodeType {
		case plan.Node_UNION, plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
		default:
			continue
		}
		for i, expr := range node.ProjectList {
			if expr == nil || !types.T(expr.Typ.Id).IsMySQLString() || !isUCAPlannerCollation(expr.Typ.EnumEncoding) {
				continue
			}
			if len(node.GroupBy) == len(node.ProjectList) && node.GroupBy[i].GetF() != nil {
				continue
			}
			typ := expr.Typ
			if node.NodeType == plan.Node_UNION {
				typ.NotNullable = false
			}
			key, ok, err := PhysicalEqualityKey(builder.GetContext(), GetColExpr(typ, 0, int32(i)))
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			if len(node.GroupBy) == 0 {
				node.GroupBy = slices.Clone(node.ProjectList)
			}
			node.GroupBy[i] = key
		}
	}
	return nil
}

func (builder *QueryBuilder) buildUnion(stmt *tree.UnionClause, astOrderBy tree.OrderBy, astLimit *tree.Limit, astRankOption *tree.RankOption, ctx *BindContext, isRoot bool) (int32, error) {
	return builder.buildUnionWithResultLen(stmt, astOrderBy, astLimit, astRankOption, ctx, isRoot, 0, nil, false)
}

func (builder *QueryBuilder) buildUnionWithResultLen(
	stmt *tree.UnionClause,
	astOrderBy tree.OrderBy,
	astLimit *tree.Limit,
	astRankOption *tree.RankOption,
	ctx *BindContext,
	isRoot bool,
	hiddenResultLen int,
	// groupingOrderResolve is only set on the grouping-set path (nil for
	// ordinary UNION). It defers grouping-related ORDER BY resolution to this
	// point, where the star-expanded visible width (resultLen) is known: hidden
	// sort keys resolve into the projection tail, deferred DISTINCT matches
	// resolve past the star expansion, and positional references are validated
	// against resultLen so hidden keys are not addressable by ordinal.
	groupingOrderResolve *groupingSetOrderResolution,
	// distinct requests whole-result de-duplication above the (UNION ALL) branch
	// chain, applied by a DISTINCT node after PROJECT and before SORT. Used by the
	// grouping-set SELECT DISTINCT path; ordinary UNION passes false.
	distinct bool,
) (int32, error) {
	if builder.isForUpdate {
		return 0, moerr.NewInternalError(builder.GetContext(), "not support select union for update")
	}

	var selectStmts []tree.Statement
	var unionTypes []plan.Node_NodeType

	// get Union selectStmts
	err := getUnionSelects(builder.GetContext(), stmt, &selectStmts, &unionTypes)
	if err != nil {
		return 0, err
	}
	identicalUnion := len(selectStmts) == 2 && len(unionTypes) == 1 && unionTypes[0] == plan.Node_UNION &&
		tree.String(selectStmts[0], dialect.MYSQL) == tree.String(selectStmts[1], dialect.MYSQL)

	// UNION preserves non-emptiness regardless of duplicate elimination.
	// OFFSET, ranking and other set operators can observe branch values.
	existenceOnly := ctx.existenceOnly && astLimit == nil && astRankOption == nil &&
		groupingOrderResolve == nil && !slices.ContainsFunc(unionTypes, func(t plan.Node_NodeType) bool {
		return t != plan.Node_UNION && t != plan.Node_UNION_ALL
	})
	hasSetEquality := slices.ContainsFunc(unionTypes, func(op plan.Node_NodeType) bool {
		return op != plan.Node_UNION_ALL
	})
	filterUnion := (ctx.memberConsumer == derivedMember || ctx.memberConsumer == unionAllMember) &&
		!hasSetEquality && !distinct && groupingOrderResolve == nil && astLimit == nil && astRankOption == nil
	// build selects
	var projectTypList [][]types.Type
	selectStmtLength := len(selectStmts)
	setProjectionTypes := builder.numericSetProjectionTypes(ctx, selectStmts)
	nodes := make([]int32, selectStmtLength)
	subCtxList := make([]*BindContext, selectStmtLength)
	var projectLength int
	var nodeID int32
	var storageOrders []groupingSetStorageOrder
	initialHiddenResultLen := hiddenResultLen
	for idx, sltStmt := range selectStmts {
		subCtx := NewBindContext(builder, ctx)
		subCtx.existenceOnly = existenceOnly
		// A membership test compares each arm. A derived UNION instead
		// materializes the declared column types.
		if ctx.memberConsumer == quantifiedMember {
			subCtx.memberConsumer = quantifiedMember
			subCtx.division.working = ctx.division.working
		} else if filterUnion {
			subCtx.memberConsumer = unionAllMember
		}
		subCtx.numericProjectionTypes = setProjectionTypes
		subCtx.normalizeGroupingSetDistinct = distinct && groupingOrderResolve != nil
		savedIsForUpdate := builder.isForUpdate
		slt, ok := sltStmt.(*tree.Select)
		if !ok {
			slt = &tree.Select{Select: sltStmt}
		}
		var branchOrders *groupingSetBranchOrders
		if groupingOrderResolve != nil {
			branchOrders = &groupingSetBranchOrders{hiddenCount: initialHiddenResultLen}
			branchOrders.prepare = func(binder *ProjectionBinder, visible int) map[int]bool {
				if idx == 0 {
					storageOrders = builder.groupingSetStorageOrders(binder.ctx, astOrderBy, groupingOrderResolve, visible, distinct)
					if !distinct {
						for _, order := range storageOrders {
							if !order.existing && !order.materialized {
								groupingOrderResolve.hiddenIdx[order.index] = hiddenResultLen
								hiddenResultLen++
							}
						}
					}
				}
				// Reserve the original hidden positions without binding a
				// duplicate scalar expression or its qualified operands.
				var skip map[int]bool
				for _, order := range storageOrders {
					if order.existing && order.materialized {
						if skip == nil {
							skip = make(map[int]bool)
						}
						skip[visible+groupingOrderResolve.hiddenIdx[order.index]] = true
					}
				}
				return skip
			}
			branchOrders.bind = func(binder *ProjectionBinder, width int) (map[int32]int32, error) {
				visible := width - initialHiddenResultLen
				if len(storageOrders) == 0 {
					return nil, nil
				}
				rawGroups := make(map[int32]int32)
				payloads := make(map[int32]int32)
				var materializedOrders []groupingSetStorageOrder
				if distinct {
					materializedOrders = storageOrders
				} else {
					if err := builder.bindGroupingSetStorageOrders(binder, astOrderBy, groupingOrderResolve, storageOrders, visible, rawGroups, payloads); err != nil {
						return nil, err
					}
					for _, order := range storageOrders {
						if order.materialized {
							materializedOrders = append(materializedOrders, order)
						}
					}
				}
				err := builder.bindGroupingSetRawStorage(binder.ctx, materializedOrders, rawGroups, payloads)
				if idx == 0 {
					hiddenResultLen += len(binder.ctx.mysqlSpecialRawProjectPositions)
				}
				return payloads, err
			}
		}
		nodeID, err = builder.bindSelectWithGroupingOrder(slt, subCtx, isRoot, branchOrders)
		builder.isForUpdate = savedIsForUpdate
		if err != nil {
			return 0, err
		}
		if subCtx.isCorrelated {
			ctx.isCorrelated = true
			builder.hasCorrelatedSet = true
		}
		// A DISTINCT subquery can expose a stored ENUM/SET representative so
		// its parent can retain the special type. Set operands, however, must
		// enter type coercion with their SQL display values, just like ordinary
		// projections. Keep the raw value inside that expression for the cases
		// where the set result retains the special type.
		for i, expr := range subCtx.results {
			if !isEnumOrSetPlanType(&expr.Typ) {
				continue
			}
			display, displayErr := makeEnumOrSetDisplayValue(builder.GetContext(), expr)
			if displayErr != nil {
				return 0, displayErr
			}
			subCtx.results[i] = display
			builder.qry.Nodes[nodeID].ProjectList[i] = display
		}

		if idx == 0 {
			projectLength = len(subCtx.results)
			projectTypList = make([][]types.Type, projectLength)
			for i := 0; i < projectLength; i++ {
				projectTypList[i] = make([]types.Type, selectStmtLength)
			}
		} else if projectLength != len(subCtx.results) {
			return 0, moerr.NewParseError(builder.GetContext(), "SELECT statements have different number of columns")
		}

		for i, expr := range subCtx.results {
			typ := expr.Typ
			if d, ok := subCtx.quotients.columns[int32(i)]; filterUnion && ok {
				typ = d.typ
			}
			projectTypList[i][idx] = makeTypeByPlan2Type(typ)
		}
		subCtxList[idx] = subCtx
		nodes[idx] = nodeID
	}
	// Type coercion below mutates branch project expressions in place, including
	// the ENUM display expression and the type attached to a literal NULL.
	// Capture both kinds of provenance before that mutation so a pure NULL can
	// remain neutral without mistaking an explicit CAST(NULL AS string) for a
	// neutral branch.
	setBranchPureNull := make([][]bool, len(subCtxList))
	setBranchOrderTypes := make([][]*plan.Type, len(subCtxList))
	for branchIdx, branchCtx := range subCtxList {
		setBranchPureNull[branchIdx] = make([]bool, projectLength)
		setBranchOrderTypes[branchIdx] = make([]*plan.Type, projectLength)
		for colIdx := 0; colIdx < projectLength && colIdx < len(branchCtx.projects); colIdx++ {
			setBranchPureNull[branchIdx][colIdx] = isNullLiteralExpr(branchCtx.projects[colIdx])
			setBranchOrderTypes[branchIdx][colIdx] = branchCtx.mysqlSpecialOrderTypeForProject(int32(colIdx))
		}
	}

	// Keep the logical width for coercion and ORDER BY. Branches can have
	// different scale slots even when their SQL columns match exactly.
	var scales [][]*Expr
	if filterUnion && slices.ContainsFunc(subCtxList, func(arm *BindContext) bool { return len(arm.quotients.columns) != 0 }) {
		scales = make([][]*Expr, len(nodes))
	}

	// Use COALESCE coercion for each output column. In a comparison
	// domain a bare NULL must not turn numeric keys into text.
	comparison := ctx.isCorrelated || ctx.memberConsumer == quantifiedMember
	var setLikeCollations []likeWalkResult
	var setFlatBranches [][]setOpBranchExpr
	var unicodeOutputs []int
	var literalOutputs []int
	for columnIdx, argsType := range projectTypList {
		// we don't cast null as any type in function
		// but we will cast null as some target type in union/intersect/minus
		var tmpArgsType []types.Type
		decimalFilter := scales != nil && slices.ContainsFunc(subCtxList, func(arm *BindContext) bool {
			_, ok := arm.quotients.columns[int32(columnIdx)]
			return ok
		})
		for i, typ := range argsType {
			if typ.Oid != types.T_any && !((comparison || decimalFilter) && setBranchPureNull[i][columnIdx]) {
				tmpArgsType = append(tmpArgsType, typ)
			}
		}

		if len(tmpArgsType) > 0 {
			fGet, err := function.GetFunctionByName(builder.GetContext(), "coalesce", tmpArgsType)
			if err != nil {
				return 0, moerr.NewParseErrorf(builder.GetContext(), "the %d column cann't cast to a same type", columnIdx)
			}
			argsCastType, _ := fGet.ShouldDoImplicitTypeCast()

			if len(argsCastType) > 0 && int(argsCastType[0].Oid) == int(types.T_datetime) {
				for i := 0; i < len(argsCastType); i++ {
					argsCastType[i].Scale = 0
				}
			}
			var targetType plan.Type
			var targetArgType types.Type
			if len(argsCastType) == 0 {
				targetArgType = tmpArgsType[0]
				// if string union string, different length may cause error.
				if targetArgType.Oid == types.T_varchar || targetArgType.Oid == types.T_char {
					for _, typ := range argsType {
						if targetArgType.Width < typ.Width {
							targetArgType.Width = typ.Width
						}
					}
				}
			} else {
				targetArgType = argsCastType[0]
			}

			preserveGroupingBinary := distinct && groupingOrderResolve != nil &&
				(tmpArgsType[0].Oid == types.T_binary || tmpArgsType[0].Oid == types.T_varbinary)
			for _, typ := range tmpArgsType[1:] {
				if typ.Oid != tmpArgsType[0].Oid {
					preserveGroupingBinary = false
					break
				}
			}
			if preserveGroupingBinary {
				targetArgType = tmpArgsType[0]
				for _, typ := range tmpArgsType[1:] {
					if typ.Width > targetArgType.Width {
						targetArgType.Width = typ.Width
					}
				}
			} else if targetArgType.Oid == types.T_binary || targetArgType.Oid == types.T_varbinary {
				targetArgType = types.T_blob.ToType()
			}
			targetType = makePlan2Type(&targetArgType)
			if decimalFilter && targetArgType.Oid.IsDecimal() {
				targetType = builder.unionFilterType(ctx, subCtxList, nodes, scales, int32(columnIdx), targetType)
				targetArgType = makeTypeByPlan2Type(targetType)
			}
			var setCollation stringCollation
			var hasSetCollation bool
			if targetArgType.Oid.IsMySQLString() {
				setLike, unionCol, hasUnionCol, setResolveVars, flatBranches := builder.resolveSetOpCollation(subCtxList, columnIdx)
				if setLike.ok || setLike.hasUserVar {
					if setLikeCollations == nil {
						setLikeCollations = make([]likeWalkResult, projectLength)
					}
					setLikeCollations[columnIdx] = setLike
				}
				if len(flatBranches) > 0 {
					if setFlatBranches == nil {
						setFlatBranches = make([][]setOpBranchExpr, projectLength)
					}
					setFlatBranches[columnIdx] = flatBranches
				}
				branches := make([]*Expr, len(subCtxList))
				for i, branch := range subCtxList {
					branches[i] = branch.results[columnIdx]
				}
				setCollation, hasSetCollation = stringComparisonCollation(branches, nil)
				if hasUnionCol {
					// Always adopt resolved provenance (including conflicts) so
					// comparing set-ops reject 1267 before physical key selection
					// and UNION ALL stamps rank-1 NONE rather than a stale branch.
					setCollation = unionCol
					hasSetCollation = true
				}
				// Legacy literals need no physical conversion. Preserve their
				// resolved rank on the set output, even when casts wrap a branch.
				if setCollation.identity == types.EnumCollationLegacy && setCollation.rank == 4 {
					literalOutputs = append(literalOutputs, columnIdx)
				}
				if hasSetCollation {
					hasSetComparison := distinct || slices.ContainsFunc(unionTypes, func(op plan.Node_NodeType) bool {
						return op != plan.Node_UNION_ALL
					})
					if setCollation.hasConflict() && (hasSetComparison || setCollation.rank == 0) {
						return 0, setCollation.conflictError(builder.GetContext(), "UNION")
					}
					if !setCollation.hasConflict() && isCollatedTextIdentity(setCollation.identity) &&
						(targetArgType.Oid == types.T_blob || targetArgType.Oid == types.T_varbinary || targetArgType.Oid == types.T_binary) {
						targetArgType = types.T_varchar.ToType()
						targetType = makePlan2Type(&targetArgType)
					}
					setCollation.apply(&targetType)
					if !setCollation.hasConflict() && isCollatedTextIdentity(setCollation.identity) {
						for idx, tmpID := range nodes {
							node := builder.qry.Nodes[tmpID]
							orig := node.ProjectList[columnIdx]
							converted, convertErr := coerceWeakerBinaryExprTree(
								builder.GetContext(),
								orig,
								setCollation,
								subCtxList[idx],
								builder,
								setResolveVars,
							)
							if convertErr != nil {
								return 0, convertErr
							}
							if converted != orig {
								node.ProjectList[columnIdx] = converted
								if argsType[idx].Oid != types.T_any && !isNullLiteralExpr(converted) {
									argsType[idx] = makeTypeByPlan2Type(converted.Typ)
								}
							}
						}
					}
					// Resolve the logical domain in each branch before casts
					// erase its provenance. Keep the existing physical type.
					if !setCollation.hasConflict() && (setCollation.identity == unicodeCILiteralCollation ||
						(setCollation.identity == types.EnumCollationGeneralCI && unicodeCISetOutput(subCtxList, columnIdx))) {
						unicodeOutputs = append(unicodeOutputs, columnIdx)
					}
				}
			}

			for idx, tmpID := range nodes {
				node := builder.qry.Nodes[tmpID]
				if hasSetCollation {
					converted, convertErr := coerceWeakerBinaryStrings(builder.GetContext(), []*Expr{node.ProjectList[columnIdx]}, setCollation)
					if convertErr != nil {
						return 0, convertErr
					}
					node.ProjectList[columnIdx] = converted[0]
				}
				actual := argsType[idx]
				if decimalFilter {
					actual = makeTypeByPlan2Expr(node.ProjectList[columnIdx])
					if !targetArgType.Oid.IsDecimal() && !actual.Eq(argsType[idx]) {
						// Text conversions must not expose guard digits.
						node.ProjectList[columnIdx], err = appendCastBeforeExpr(builder.GetContext(), node.ProjectList[columnIdx], makePlan2Type(&argsType[idx]))
						if err != nil {
							return 0, err
						}
						actual = argsType[idx]
					}
				}
				if !actual.Eq(targetArgType) {
					// Retype a NULL literal directly; an explicit CAST is still
					// an expression and can affect the common set-operation type.
					if argsType[idx].Oid == types.T_any || isNullLiteralExpr(node.ProjectList[columnIdx]) {
						node.ProjectList[columnIdx].Typ = targetType
					} else {
						castTarget := targetType
						sanitizePlannerCollationType(&castTarget, false)
						node.ProjectList[columnIdx], err = appendCastBeforeExpr(builder.GetContext(), node.ProjectList[columnIdx], castTarget)
						if err != nil {
							return 0, err
						}
					}
				}
				if hasSetCollation {
					setCollation.apply(&node.ProjectList[columnIdx].Typ)
				}
			}
		}
	}

	for i, slots := range scales {
		node := builder.qry.Nodes[nodes[i]]
		node.ProjectList = append(node.ProjectList[:projectLength], slots...)
	}

	// set ctx's headings  projects  results
	ctx.headings = append(ctx.headings, subCtxList[0].headings...)

	getProjectList := func(
		nodeType plan.Node_NodeType,
		leftNodeID, rightNodeID int32,
		tag, thisTag int32,
	) []*plan.Expr {
		leftProjectList := builder.qry.Nodes[leftNodeID].ProjectList
		rightProjectList := builder.qry.Nodes[rightNodeID].ProjectList
		projectList := make([]*plan.Expr, len(leftProjectList))
		for i, expr := range leftProjectList {
			projectList[i] = &plan.Expr{
				Typ: setOperationOutputType(nodeType, expr.Typ, rightProjectList[i].Typ),
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: tag,
						ColPos: int32(i),
					},
				},
			}
			if i < len(ctx.headings) {
				builder.nameByColRef[[2]int32{thisTag, int32(i)}] = ctx.headings[i]
			}
		}
		for _, idx := range literalOutputs {
			(stringCollation{identity: types.EnumCollationLegacy, rank: 4}).apply(&projectList[idx].Typ)
		}
		// Keep the resolved identity on intermediate set outputs too. A
		// repeated UNION may also become a DISTINCT on this projection.
		for _, idx := range unicodeOutputs {
			ctx.rememberUnicodeCI(projectList[idx], true)
		}
		return projectList
	}

	// Matching SQL text is only a candidate: both bound operands must also be
	// repeatable and have the same DISTINCT and UNION equality semantics.
	repeatableUnion := identicalUnion && builder.canReuseRepeatableUnionInputs(nodes[0], nodes[1])
	reuseUnionInput := repeatableUnion && builder.unionDistinctHasMatchingEquality(nodes[0], nodes[1])
	if repeatableUnion && subCtxList[0].hasSingleRow && astLimit == nil && len(astOrderBy) == 0 &&
		astRankOption == nil && groupingOrderResolve == nil && !distinct && hiddenResultLen == 0 {
		source := subCtxList[0]
		sameResultType := true
		for i := range source.results {
			if source.mysqlSpecialOrderTypeForProject(int32(i)) != nil {
				sameResultType = false
				break
			}
		}
		if sameResultType {
			// A singleton input is already distinct. Keep its original bind
			// context so scalar aggregate empty-input behavior remains owned by
			// that plan.
			ctx.projects, ctx.results = source.projects, source.results
			ctx.hasSingleRow, ctx.isCorrelated = source.hasSingleRow, source.isCorrelated
			return nodes[0], nil
		}
	}

	// build intersect node first.  because intersect has higher precedence then UNION and MINUS
	var newNodes []int32
	var newUnionType []plan.Node_NodeType
	var lastTag int32
	newNodes = append(newNodes, nodes[0])
	for i := 1; i < len(nodes); i++ {
		utIdx := i - 1
		lastNewNodeIdx := len(newNodes) - 1
		if unionTypes[utIdx] == plan.Node_INTERSECT || unionTypes[utIdx] == plan.Node_INTERSECT_ALL {
			lastTag = builder.genNewBindTag()
			leftNodeID := newNodes[lastNewNodeIdx]
			leftNodeTag := builder.qry.Nodes[leftNodeID].BindingTags[0]
			newNodeID := builder.appendNode(&plan.Node{
				NodeType:    unionTypes[utIdx],
				Children:    []int32{leftNodeID, nodes[i]},
				BindingTags: []int32{lastTag},
				ProjectList: getProjectList(
					unionTypes[utIdx],
					leftNodeID,
					nodes[i],
					leftNodeTag,
					lastTag,
				),
			}, ctx)
			newNodes[lastNewNodeIdx] = newNodeID
		} else {
			newNodes = append(newNodes, nodes[i])
			newUnionType = append(newUnionType, unionTypes[utIdx])
		}
	}

	// build UNION/MINUS node one by one
	lastNodeID := newNodes[0]
	var reusedOutputID int32
	if reuseUnionInput {
		// Materialize the set result's type before DISTINCT. A branch expression
		// can retain an ENUM ordinal even when UNION itself produces text.
		lastTag = builder.genNewBindTag()
		inputTag := builder.qry.Nodes[nodes[0]].BindingTags[0]
		reusedOutputID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{nodes[0]},
			BindingTags: []int32{lastTag},
			ProjectList: getProjectList(plan.Node_UNION, nodes[0], nodes[1], inputTag, lastTag),
		}, ctx)
		lastNodeID = builder.appendDistinctNode(ctx, reusedOutputID)
	}
	for i := 1; i < len(newNodes) && !reuseUnionInput; i++ {
		utIdx := i - 1
		lastTag = builder.genNewBindTag()
		leftNodeTag := builder.qry.Nodes[lastNodeID].BindingTags[0]

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    newUnionType[utIdx],
			Children:    []int32{lastNodeID, newNodes[i]},
			BindingTags: []int32{lastTag},
			ProjectList: getProjectList(
				newUnionType[utIdx],
				lastNodeID,
				newNodes[i],
				leftNodeTag,
				lastTag,
			),
		}, ctx)
	}
	if len(setLikeCollations) > 0 {
		if builder.setOpLikeCollations == nil {
			builder.setOpLikeCollations = make(map[[2]int32]likeWalkResult)
		}
		for colIdx, res := range setLikeCollations {
			if !res.ok && !res.hasUserVar {
				continue
			}
			builder.setOpLikeCollations[[2]int32{lastNodeID, int32(colIdx)}] = res
			if reuseUnionInput {
				builder.setOpLikeCollations[[2]int32{reusedOutputID, int32(colIdx)}] = res
			}
		}
	}
	if len(setFlatBranches) > 0 {
		if builder.setOpFlatBranches == nil {
			builder.setOpFlatBranches = make(map[[2]int32][]setOpBranchExpr)
		}
		for colIdx, brs := range setFlatBranches {
			if len(brs) == 0 {
				continue
			}
			builder.setOpFlatBranches[[2]int32{lastNodeID, int32(colIdx)}] = brs
			if reuseUnionInput {
				builder.setOpFlatBranches[[2]int32{reusedOutputID, int32(colIdx)}] = brs
			}
		}
	}

	// set ctx base on selects[0] and it's ctx
	ctx.groupTag = builder.genNewBindTag()
	ctx.aggregateTag = builder.genNewBindTag()
	ctx.projectTag = builder.genNewBindTag()
	setOutputProjectList := builder.qry.Nodes[lastNodeID].ProjectList
	if reuseUnionInput {
		setOutputProjectList = builder.qry.Nodes[reusedOutputID].ProjectList
	}
	if scales != nil {
		setOutputProjectList = setOutputProjectList[:projectLength]
	}
	// Determine the star-expanded visible width before exposing ORDER BY names.
	// Appended branch sort keys are internal projections, even when their
	// display headings coincide with a visible column or alias.
	resultLen := len(setOutputProjectList)
	if hiddenResultLen > resultLen {
		return 0, moerr.NewInternalError(builder.GetContext(), "hidden UNION result length exceeds project length")
	}
	resultLen -= hiddenResultLen
	for i, heading := range ctx.headings {
		builder.nameByColRef[[2]int32{ctx.projectTag, int32(i)}] = heading
		if i >= resultLen {
			continue
		}
		name := heading
		if groupingOrderResolve != nil {
			name = sqlcompat.ToLower(heading)
		}
		ctx.aliasMap[name] = &aliasItem{idx: int32(i)}
		ctx.aliasFrequency[name]++
	}
	if groupingOrderResolve != nil && !distinct {
		// The branch distinguishes explicit aliases from display headings and
		// records their positions after star expansion. Preserve that precedence
		// and frequency while exposing only references to materialized values.
		branchCtx := subCtxList[0]
		for name, alias := range branchCtx.aliasMap {
			if alias.idx >= 0 && int(alias.idx) < resultLen {
				ctx.aliasMap[name] = &aliasItem{idx: alias.idx}
				ctx.aliasFrequency[name] = branchCtx.aliasFrequency[name]
			}
		}
	}
	for i, expr := range setOutputProjectList {
		pos := int32(i)
		ctx.projects = append(ctx.projects, GetColExpr(expr.Typ, lastTag, pos))
		if slot := ctx.quotients.columns[pos].digits.GetCol(); slot != nil {
			slot.RelPos = lastTag
		}
	}
	for _, idx := range unicodeOutputs {
		ctx.rememberUnicodeCI(ctx.projects[idx], true)
	}
	// A SQL set operation preserves a special type only when a single branch
	// supplies it and all other branches are untyped NULLs. Two ENUM/SET
	// branches merge to a string even if their definitions are identical.
	// Grouping sets use UNION ALL internally but do not change the SQL type.
	for colIdx, output := range ctx.projects {
		if !types.T(output.Typ.Id).IsMySQLString() {
			continue
		}
		var candidate *plan.Type
		compatible := true
		for branchIdx := range subCtxList {
			branchType := setBranchOrderTypes[branchIdx][colIdx]
			if branchType == nil {
				if colIdx >= len(setBranchPureNull[branchIdx]) || !setBranchPureNull[branchIdx][colIdx] {
					compatible = false
					break
				}
				continue
			}
			if candidate == nil {
				candidate = branchType
				continue
			}
			if groupingOrderResolve == nil || !mysqlSpecialOrderTypesCompatible(candidate, branchType) {
				compatible = false
				break
			}
		}
		if compatible && candidate != nil {
			ctx.setMySQLSpecialOrderType(int32(colIdx), candidate)
		}
	}
	if groupingOrderResolve != nil && distinct {
		ctx.mysqlSpecialRawProjectPositions = maps.Clone(subCtxList[0].mysqlSpecialRawProjectPositions)
	}
	// Set membership owns row equality even when the parent only counts rows.
	// Carry the logical ENUM ordinal before later projection binding so its
	// physical equality key does not depend on what the parent selects.
	if groupingOrderResolve == nil && hasSetEquality {
		for colIdx, output := range ctx.projects {
			domain := ctx.mysqlSpecialOrderTypeForProject(int32(colIdx))
			if !isEnumPlanType(domain) {
				continue
			}
			if _, _, err := builder.projectedEnumOrdinal(output, domain); err != nil {
				return 0, err
			}
		}
	}
	havingBinder := NewHavingBinder(builder, ctx)
	projectionBinder := NewProjectionBinder(builder, ctx, havingBinder)

	// bind orderBy BEFORE creating PROJECT node, so that any new expressions
	// added to ctx.projects by ORDER BY are included in the PROJECT node
	var orderBys []*plan.OrderBySpec
	if astOrderBy != nil {
		// The grouping-set rewrite builds a UNION context whose DISTINCT flag is
		// otherwise lost with the generated branches. Restore it while binding
		// ORDER BY so ordinary expressions use the same projected-column-only
		// rules as a non-rewritten SELECT DISTINCT.
		ctx.isDistinct = distinct
		var distinctBranchOrderBinder *OrderBinder
		if groupingOrderResolve != nil && distinct {
			branchCtx := subCtxList[0]
			branchProjectionBinder := NewProjectionBinder(builder, branchCtx, NewHavingBinder(builder, branchCtx))
			distinctBranchOrderBinder = NewOrderBinder(branchProjectionBinder, nil)
			distinctBranchOrderBinder.visibleProjects = resultLen
		}
		orderBinder := NewOrderBinder(projectionBinder, nil)
		orderBys = make([]*plan.OrderBySpec, 0, len(astOrderBy))

		for oi, order := range astOrderBy {
			if isNullAstExpr(unwrapParenExpr(order.Expr)) {
				continue
			}

			var storageOrder *groupingSetStorageOrder
			for i := range storageOrders {
				if storageOrders[i].index == oi {
					storageOrder = &storageOrders[i]
					break
				}
			}
			var expr *plan.Expr
			switch {
			case storageOrder != nil && storageOrder.rawExpr != nil &&
				(storageOrder.materialized || groupingOrderResolve.bindDistinct[oi]):
				// Bind the scalar key to materialized values, including any raw shadows.
				// GROUPING and direct aggregate operands retain their visible slots;
				// a volatile visible alias is evaluated only in its branch.
				branchCtx := subCtxList[0]
				branchFields := branchCtx.projectByAst
				branchCtx.projectByAst = branchFields[:min(resultLen, len(branchFields))]
				binder := newMaterializedOrderBinder(NewProjectionBinder(builder, branchCtx, NewHavingBinder(builder, branchCtx)), !distinct)
				binder.groupingOrder = true
				branchExpr, bindErr := binder.BindExpr(storageOrder.rawExpr, 0, true)
				branchCtx.projectByAst = branchFields
				if bindErr != nil {
					if bindErr == errDistinctOrderNotProjected {
						return 0, moerr.NewSyntaxError(builder.GetContext(), "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
					}
					return 0, bindErr
				}
				expr, bindErr = remapGroupingSetDistinctOrderExpr(builder.GetContext(), branchExpr, branchCtx, ctx, resultLen, true)
				if bindErr != nil {
					return 0, bindErr
				}
			case groupingOrderResolve != nil && oi < len(groupingOrderResolve.hiddenIdx) && groupingOrderResolve.hiddenIdx[oi] >= 0:
				// Reference to a hidden grouping-set sort key. Hidden projections
				// occupy the star-expanded projection tail [resultLen, projectLen);
				// the k-th appended hidden column lives at resultLen+k.
				colPos := resultLen + groupingOrderResolve.hiddenIdx[oi]
				if colPos < 0 || colPos >= len(ctx.projects) {
					return 0, moerr.NewInternalError(builder.GetContext(), "hidden grouping order column out of range")
				}
				expr = &plan.Expr{
					Typ: ctx.projects[colPos].Typ,
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{
							RelPos: ctx.projectTag,
							ColPos: int32(colPos),
						},
					},
				}
			case groupingOrderResolve != nil && oi < len(groupingOrderResolve.bindVisible) && groupingOrderResolve.bindVisible[oi]:
				// Rebind an expression that exactly matches a visible select item
				// against the first grouping-set branch. The branch retains source
				// bindings and knows the post-star-expansion projection position.
				branchCtx := subCtxList[0]
				branchProjectionBinder := NewProjectionBinder(builder, branchCtx, NewHavingBinder(builder, branchCtx))
				branchOrderBinder := NewOrderBinder(branchProjectionBinder, nil)
				// Rebinding must also exclude hidden fields from bare-name
				// ambiguity checks against the branch's select list.
				branchFields := branchCtx.projectByAst
				branchCtx.projectByAst = branchFields[:min(resultLen, len(branchFields))]
				branchOrderBinder.visibleProjects = resultLen
				branchExpr, bindErr := branchOrderBinder.BindExpr(groupingOrderResolve.visibleExpr[oi])
				branchCtx.projectByAst = branchFields
				if bindErr != nil {
					return 0, bindErr
				}
				if err = remapBranchOrderExprToUnion(builder.GetContext(), branchExpr, branchCtx.projectTag, resultLen, ctx); err != nil {
					return 0, err
				}
				appendJSONMergeWarningsInExpr(builder.GetContext(), order.Expr)
				expr = branchExpr
			case groupingOrderResolve != nil && oi < len(groupingOrderResolve.bindDistinct) && groupingOrderResolve.bindDistinct[oi]:
				// Bind against the first generated grouping-set branch, where
				// table bindings and grouping-column identities are available,
				// then remap every selected subexpression to the visible UNION
				// projection. This accepts derived expressions such as
				// GROUPING(a)+b without allowing an unselected GROUPING(a) to be
				// recomputed after its grouping provenance has been materialized.
				branchCtx := subCtxList[0]
				qualifiedOrderExpr, qualifyErr := qualifyBoundGroupingOrderExpr(branchCtx, order.Expr)
				if qualifyErr != nil {
					return 0, qualifyErr
				}
				// As in OrderBinder, a fresh GROUP_CONCAT sort expression may
				// reuse an exact visible expression. Match after source qualification
				// and before binding, which would allocate another aggregate slot.
				usesGroupConcat, bound := orderGroupConcatUsage(qualifiedOrderExpr, branchCtx.groupConcatByExpr)
				if usesGroupConcat && !bound {
					for _, field := range branchCtx.projectByAst {
						if field.pos >= 0 && int(field.pos) < resultLen && orderExprEqual(qualifiedOrderExpr, field.ast) {
							appendJSONMergeWarningsInExpr(builder.GetContext(), qualifiedOrderExpr)
							expr = GetColExpr(ctx.projects[field.pos].Typ, ctx.projectTag, field.pos)
							break
						}
					}
					if expr != nil {
						break
					}
				}
				branchProjectionBinder := NewProjectionBinder(builder, branchCtx, NewHavingBinder(builder, branchCtx))
				if usesGroupConcat {
					// Only directly projected aggregates can be read from the UNION.
					// The regular projection binder can reuse those slots when a fresh
					// sort operand has identical aggregate syntax. The remapper still
					// enforces visibility of every operand, including GROUPING().
					branchProjectionBinder.orderAggregates = branchCtx.directGroupConcatOrderSlots(resultLen)
				}
				branchExpr, bindErr := branchProjectionBinder.BindExpr(qualifiedOrderExpr, 0, true)
				if bindErr != nil {
					return 0, bindErr
				}
				expr, bindErr = remapGroupingSetDistinctOrderExpr(
					builder.GetContext(),
					branchExpr,
					branchCtx,
					ctx,
					resultLen,
					true,
				)
				if bindErr != nil {
					return 0, bindErr
				}
			case groupingOrderResolve != nil && distinct:
				// Bind ordinary DISTINCT sort keys with the original source scope.
				// The UNION headings alone cannot distinguish explicit aliases
				// from source columns, including source columns omitted from the
				// select list. OrderBinder enforces the original clause precedence.
				branchCtx := subCtxList[0]
				// Bind only those operand occurrences whose typed scalar
				// contract consumes storage through their raw shadows.
				sortExpr := order.Expr
				if storageOrder != nil && storageOrder.rawExpr != nil {
					sortExpr = storageOrder.rawExpr
				}
				expr, err = distinctBranchOrderBinder.BindExpr(sortExpr)
				if err != nil {
					return 0, err
				}
				// The bound expression reads materialized branch projections.
				// Keep scalar operations and explicit collations intact and
				// redirect only those references to the visible UNION outputs.
				if err = remapBranchOrderExprToUnion(builder.GetContext(), expr, branchCtx.projectTag, resultLen+hiddenResultLen, ctx); err != nil {
					return 0, err
				}
			default:
				// On the grouping-set path a positional ORDER BY may only address
				// the visible (star-expanded) select list, not hidden sort keys,
				// so validate against resultLen rather than the full projection.
				if groupingOrderResolve != nil {
					if numVal, ok := order.Expr.(*tree.NumVal); ok && numVal.Kind() == tree.Int {
						colPos, _ := numVal.Int64()
						if numVal.Negative() {
							colPos = -colPos
						}
						if colPos < 1 || int(colPos) > resultLen {
							return 0, moerr.WithMySQLDiagnostic(moerr.NewSyntaxErrorf(builder.GetContext(), "ORDER BY position %v is not in select list", colPos), moerr.ER_BAD_FIELD_ERROR, "42S22")
						}
					}
				}
				var err error
				expr, err = orderBinder.BindExpr(order.Expr)
				if err != nil {
					return 0, err
				}
			}

			expr, err = builder.rewriteMySQLSpecialOrderByExpr(ctx, expr)
			if err != nil {
				return 0, err
			}

			orderBy := &plan.OrderBySpec{
				Expr: expr,
				Flag: plan.OrderBySpec_INTERNAL,
			}

			switch order.Direction {
			case tree.Ascending:
				orderBy.Flag |= plan.OrderBySpec_ASC
			case tree.Descending:
				orderBy.Flag |= plan.OrderBySpec_DESC
			}

			switch order.NullsPosition {
			case tree.NullsFirst:
				orderBy.Flag |= plan.OrderBySpec_NULLS_FIRST
			case tree.NullsLast:
				orderBy.Flag |= plan.OrderBySpec_NULLS_LAST
			}

			orderBys = append(orderBys, orderBy)
		}
	}

	// The DISTINCT tuple contains visible columns only. Derived ORDER BY keys are
	// materialized after duplicate elimination below. Non-DISTINCT queries keep
	// their hidden grouping sort keys in this initial PROJECT.
	if distinct {
		// Retained storage shadows are payloads with the same equality key
		// as their visible column. distinctGroupKeys excludes them from the
		// tuple used for duplicate elimination.
		ctx.projects = ctx.projects[:resultLen+hiddenResultLen]
	}
	lastNodeID = builder.appendScaledProject(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: ctx.projects,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{ctx.projectTag},
	}, ctx)

	// append DISTINCT node (whole-result de-duplication for SELECT DISTINCT over a
	// grouping-set UNION ALL). Placed after PROJECT and before SORT, mirroring the
	// ordinary select path. The PROJECT emits the resultLen visible columns
	// being de-duped, followed by any equality-neutral storage shadows.
	// Each grouping-set branch materializes grouping NULLs before UNION ALL while
	// its grouping provenance is still available. This final aggregate therefore
	// sees ordinary values and performs one global visible-tuple de-duplication.
	if distinct {
		lastNodeID = builder.appendDistinctNode(ctx, lastNodeID)
	}

	// An existential page observes only cardinality, even with OFFSET.
	// Bind first and discard only ordering by visible set columns.
	if ctx.existenceOnly && ctx.isCorrelated && astRankOption == nil && len(ctx.projects) == resultLen &&
		!slices.ContainsFunc(orderBys, func(order *plan.OrderBySpec) bool {
			col := order.Expr.GetCol()
			return col == nil || col.RelPos != ctx.projectTag || col.ColPos < 0 || int(col.ColPos) >= resultLen
		}) {
		orderBys = nil
	}

	resultSourceTag := ctx.projectTag
	if len(orderBys) > 0 {
		lastNodeID, resultSourceTag, err = builder.appendOrderProjectionNode(ctx, lastNodeID, orderBys)
		if err != nil {
			return 0, err
		}
	}

	// append orderBy (SORT node)
	if len(orderBys) > 0 {
		lastNodeID = builder.appendNode(&plan.Node{
			NodeType: plan.Node_SORT,
			Children: []int32{lastNodeID},
			OrderBy:  orderBys,
			SpillMem: builder.sortSpillMem,
		}, ctx)
	}

	// append limit / rank option
	boundOffset, boundLimit, unionRankOption, err := builder.bindLimit(ctx, astLimit, astRankOption)
	if err != nil {
		return 0, err
	}
	if boundLimit != nil || boundOffset != nil || unionRankOption != nil {
		node := builder.qry.Nodes[lastNodeID]
		node.Limit = boundLimit
		node.Offset = boundOffset
		if unionRankOption != nil {
			node.RankOption = unionRankOption
		}
	}

	// append result PROJECT node
	// Use resultLen to exclude ORDER BY expressions from the final output
	if builder.qry.Nodes[lastNodeID].NodeType != plan.Node_PROJECT {
		for i := 0; i < resultLen; i++ {
			ctx.results = append(ctx.results, &plan.Expr{
				Typ: *projectedColumnType(ctx.projects[i]),
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: resultSourceTag,
						ColPos: int32(i),
					},
				},
			})
		}
		ctx.resultTag = builder.genNewBindTag()

		lastNodeID = builder.appendScaledProject(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: ctx.results,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{ctx.resultTag},
		}, ctx)
	} else {
		ctx.results = ctx.projects[:resultLen]
	}

	ctx.headings = ctx.headings[:resultLen]

	// set heading
	if isRoot {
		builder.qry.Headings = append(builder.qry.Headings, ctx.headings...)
	}

	return lastNodeID, nil
}

// A UNION ALL filter can consume an arm before its common-type cast. Keep
// the declared UNION type for readers and enough digits for that filter.
func (builder *QueryBuilder) unionFilterType(
	ctx *BindContext, arms []*BindContext, nodes []int32, scales [][]*Expr, pos int32, declared Type,
) Type {
	working := declared
	minimum := declared.Scale
	for _, arm := range arms {
		t := arm.results[pos].Typ
		if types.T(t.Id) == types.T_any {
			continue
		}
		if !types.T(t.Id).IsDecimal() {
			return declared // a type conversion blocks predicate pushdown
		}
		scale := t.Scale
		d := arm.quotients.columns[pos]
		if d.digits.GetCol() != nil {
			scale = d.minimum
		}
		minimum = min(minimum, scale)
		working.Scale = max(working.Scale, t.Scale)
	}
	working.Width += working.Scale - declared.Scale
	if working.Width > 38 {
		working.Id = int32(types.T_decimal256)
		working.Width = min(76, working.Width)
	}
	d := divisionDisplay{typ: declared, selectedScale: selectedScale{minimum: minimum}}
	if minimum < working.Scale {
		// Capture fixed scales before coercion overwrites the input types.
		for i, arm := range arms {
			var scale *Expr
			if slot := arm.quotients.columns[pos].digits.GetCol(); slot != nil {
				scale = builder.qry.Nodes[nodes[i]].ProjectList[slot.ColPos]
			} else {
				scale = makePlan2Int64ConstExprWithType(int64(arm.results[pos].Typ.Scale))
			}
			scales[i] = append(scales[i], scale)
		}
		// The UNION output tag is assigned when its arms are linked.
		slot := len(scales[0]) - 1
		d.digits = GetColExpr(scales[0][slot].Typ, 0, int32(len(arms[0].results)+slot))
	}
	if ctx.quotients.columns == nil {
		ctx.quotients.columns = make(map[int32]divisionDisplay)
		ctx.division.working = true
		ctx.quotients.filterOnly = true
	}
	ctx.quotients.columns[pos] = d
	return working
}

func (builder *QueryBuilder) numericSetProjectionTypes(ctx *BindContext, stmts []tree.Statement) []Type {
	if len(ctx.numericProjectionTypes) == 0 || len(stmts) < 2 {
		return ctx.numericProjectionTypes
	}
	binder := NewProjectionBinder(builder, ctx, nil)
	var merged []numericAstTypeScan
	for _, stmt := range stmts {
		var owner *tree.Select
		switch selectStmt := stmt.(type) {
		case *tree.Select:
			owner = selectStmt
		case tree.SelectStatement:
			owner = &tree.Select{Select: selectStmt}
		default:
			return ctx.numericProjectionTypes
		}
		_, scans, ok, err := binder.numericScalarStatementOutputs(
			owner, owner.Select, 0, make(map[*tree.Select]bool), nil,
		)
		if err != nil || !ok {
			return ctx.numericProjectionTypes
		}
		if merged == nil {
			merged = append([]numericAstTypeScan(nil), scans...)
			continue
		}
		if len(merged) != len(scans) {
			return ctx.numericProjectionTypes
		}
		for i := range merged {
			merged[i] = merged[i].merge(scans[i])
		}
	}
	resolved := append([]Type(nil), ctx.numericProjectionTypes...)
	for i := 0; i < len(resolved) && i < len(merged); i++ {
		if resolved[i].Id == int32(types.T_year) {
			// Set operations resolve their own common result type. Do not push
			// YEAR's direct ENUM/SET storage semantics into individual branches.
			resolved[i] = Type{}
			continue
		}
		if resolved[i].Id == 0 || merged[i].incompatible {
			continue
		}
		if typ, ok := numericTypeFromAstScan(merged[i], &resolved[i]); ok {
			resolved[i] = typ
		}
	}
	return resolved
}

const NameGroupConcat = "group_concat"
const NameClusterCenters = "cluster_centers"
const NameApproxPercentile = "approx_percentile"

func (builder *QueryBuilder) bindNoRecursiveCte(
	ctx *BindContext,
	s *tree.Select,
	cteRef *CTERef,
	table string) (nodeID int32, err error) {
	subCtx := newNonRecursiveCTEContext(builder, cteRef, table)
	subCtx.memberConsumer = derivedMember
	if targets := ctx.numericTableProjectionTypes[sqlcompat.ToLower(table)]; len(targets) > 0 {
		subCtx.numericProjectionTypes = targets
	}
	cteRef.isRecursive = false

	oldSnapshot := builder.compCtx.GetSnapshot()
	builder.compCtx.SetSnapshot(subCtx.snapshot)
	// A CTE body is a nested SELECT and must not inherit the outer FOR UPDATE
	// state. Otherwise the CTE would emit its own LOCK_OP (e.g. above its
	// LIMIT) on top of the outer LOCK_OP that collectLockTargets injects
	// after the outer query's FROM, locking rows that fall outside the final
	// result set.
	savedIsForUpdate := builder.isForUpdate
	builder.isForUpdate = false
	nodeID, err = builder.bindSelect(s, subCtx, false)
	builder.isForUpdate = savedIsForUpdate
	builder.compCtx.SetSnapshot(oldSnapshot)
	if err != nil {
		return
	}

	if subCtx.hasSingleRow {
		ctx.hasSingleRow = true
	}

	cols := cteRef.ast.Name.Cols

	if len(cols) > 0 && len(cols) != len(subCtx.headings) {
		return 0, moerr.NewSyntaxErrorf(builder.GetContext(), "table %q has %d columns available but %d columns specified", table, len(subCtx.headings), len(cols))
	}

	for i, col := range cols {
		subCtx.headings[i] = string(col)
	}

	if len(cteRef.occurrences) == 0 {
		builder.cteRefs = append(builder.cteRefs, cteRef)
	}
	if ctx.bindingNonRecurCte() {
		cteRef.hasNestedUse = true
		if ctx.cteState.cte != nil {
			ctx.cteState.cte.hasNestedRef = true
		}
	}
	types := make([]plan.Type, len(builder.qry.Nodes[nodeID].ProjectList))
	for i, expr := range builder.qry.Nodes[nodeID].ProjectList {
		types[i] = expr.Typ
	}
	cteRef.occurrences = append(cteRef.occurrences, cteOccurrence{
		rootID:       nodeID,
		rootTag:      subCtx.rootTag(),
		ctx:          subCtx,
		headings:     append([]string(nil), subCtx.headings...),
		types:        types,
		isCorrelated: subCtx.isCorrelated,
	})
	return nodeID, nil
}

func setMaterializedProjectionNullability(node *plan.Node, notNullable []bool) {
	if node == nil {
		return
	}
	for i := range node.ProjectList {
		if i >= len(notNullable) {
			break
		}
		node.ProjectList[i].Typ.NotNullable = notNullable[i]
	}
	if node.TableDef != nil {
		for i := range node.TableDef.Cols {
			if i >= len(notNullable) {
				break
			}
			if node.TableDef.Cols[i] != nil {
				node.TableDef.Cols[i].Typ.NotNullable = notNullable[i]
			}
		}
	}
}

func (builder *QueryBuilder) outputSlotEffectivelyNotNullableBeforeRemap(
	nodeID int32,
	colPos int,
) bool {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	if node == nil || colPos < 0 || colPos >= len(node.ProjectList) {
		return false
	}
	if isSetOperation(node.NodeType) {
		if len(node.BindingTags) == 0 {
			return false
		}
		ref := GetColExpr(node.ProjectList[colPos].Typ, node.BindingTags[0], int32(colPos))
		return builder.colRefEffectivelyNotNullableBeforeRemap(ref, nodeID)
	}
	if node.NodeType == plan.Node_JOIN {
		return builder.exprEffectivelyNotNullableBeforeRemap(node.ProjectList[colPos], nodeID)
	}
	if len(node.Children) == 1 {
		return builder.exprEffectivelyNotNullableBeforeRemap(
			node.ProjectList[colPos],
			node.Children[0],
		)
	}
	return node.ProjectList[colPos].Typ.NotNullable
}

// deriveRecursiveCTENullability computes the greatest safe NOT NULL contract
// shared by the seed and every recursive member. Recursive expressions can
// depend on columns whose contract is weakened by another member, so one
// left-to-right pass is insufficient; iterating from the seed contract reaches
// a fixed point, and each column can only change from NOT NULL to nullable.
func (builder *QueryBuilder) deriveRecursiveCTENullability(
	seedProjects []*plan.Expr,
	seedRootID int32,
	recursiveSteps []int32,
	recursiveScanNodeIDs []int32,
) []bool {
	seedNotNullable := make([]bool, len(seedProjects))
	for i := range seedProjects {
		seedNotNullable[i] =
			builder.outputSlotEffectivelyNotNullableBeforeRemap(seedRootID, i)
	}
	notNullable := slices.Clone(seedNotNullable)

	setRecursiveScanContracts := func() {
		for _, nodeID := range recursiveScanNodeIDs {
			if nodeID >= 0 && int(nodeID) < len(builder.qry.Nodes) {
				setMaterializedProjectionNullability(builder.qry.Nodes[nodeID], notNullable)
			}
		}
	}
	setRecursiveScanContracts()

	for {
		next := slices.Clone(seedNotNullable)
		for _, step := range recursiveSteps {
			if step < 0 || int(step) >= len(builder.qry.Steps) {
				clear(next)
				break
			}
			memberRootID := builder.qry.Steps[step]
			for colPos := range next {
				if next[colPos] &&
					!builder.outputSlotEffectivelyNotNullableBeforeRemap(memberRootID, colPos) {
					next[colPos] = false
				}
			}
		}

		if slices.Equal(notNullable, next) {
			return notNullable
		}
		notNullable = next
		setRecursiveScanContracts()
	}
}

func (builder *QueryBuilder) bindRecursiveCte(
	ctx *BindContext,
	s *tree.Select,
	cteRef *CTERef,
	table string,
	left *tree.SelectStatement,
	stmts []tree.SelectStatement,
	distinct bool,
) (nodeID int32, err error) {
	if len(s.OrderBy) > 0 {
		return 0, moerr.NewParseError(builder.GetContext(), "not support ORDER BY in recursive cte")
	}
	if builder.isForUpdate {
		// The outer SELECT is FOR UPDATE but the recursive CTE body emits a
		// SINK_SCAN to the outer query. collectLockTargets does not follow
		// SourceStep, so the outer LOCK_OP would never reach the underlying
		// base tables -- the query would silently take no lock. Reject this
		// up front instead of letting the user think rows are locked.
		return 0, moerr.NewNotSupported(builder.GetContext(), "SELECT ... FOR UPDATE on a recursive CTE")
	}
	//1. bind initial statement
	targets := ctx.numericTableProjectionTypes[sqlcompat.ToLower(table)]
	initCtx := NewBindContext(builder, cteRef.declarationCtx)
	initCtx.cteName = table
	if len(targets) > 0 {
		initCtx.numericProjectionTypes = targets
	}
	initCtx.recordCteInBinding(table,
		CteBindState{
			cteBindType:   CteBindTypeInitStmt,
			cte:           cteRef,
			recScanNodeId: -1})
	initCtx.sinkTag = builder.genNewBindTag()
	initLastNodeID, err1 := builder.bindSelect(&tree.Select{Select: *left}, initCtx, false)
	if err1 != nil {
		err = err1
		return
	}

	//2. add Sink Node on top of initial statement
	initLastNodeID = appendSinkNodeWithTag(builder, initCtx, initLastNodeID, initCtx.sinkTag)
	builder.qry.Nodes[initLastNodeID].RecursiveCte = false

	projects := builder.qry.Nodes[builder.qry.Nodes[initLastNodeID].Children[0]].ProjectList
	// recursive statement
	recursiveLastNodeID := initLastNodeID
	initSourceStep := int32(len(builder.qry.Steps))
	recursiveSteps := make([]int32, len(stmts))
	recursiveNodeIDs := make([]int32, len(stmts))

	//3. bind recursive parts
	for i, r := range stmts {
		subCtx := NewBindContext(builder, cteRef.declarationCtx)
		subCtx.cteName = table
		subCtx.sinkTag = initCtx.sinkTag
		if len(targets) > 0 {
			subCtx.numericProjectionTypes = targets
		}
		//3.0 add initial statement as table binding into the subCtx of recursive part
		err = builder.addBinding(initLastNodeID, *cteRef.ast.Name, subCtx)
		if err != nil {
			return
		}
		//3.1 add recursive cte Node
		_ = builder.appendStep(recursiveLastNodeID)
		recScanId := appendRecursiveScanNode(builder, subCtx, initSourceStep, subCtx.sinkTag)
		recursiveNodeIDs[i] = recScanId
		recursiveSteps[i] = int32(len(builder.qry.Steps))

		subCtx.recordCteInBinding(table,
			CteBindState{
				cteBindType:   CteBindTypeRecurStmt,
				cte:           cteRef,
				recScanNodeId: recScanId})

		recursiveLastNodeID, err = builder.bindSelect(&tree.Select{Select: r}, subCtx, false)
		if err != nil {
			return
		}
		//3.2 add Sink Node on the top of single recursive part
		recursiveLastNodeID = appendSinkNodeWithTag(builder, subCtx, recursiveLastNodeID, subCtx.sinkTag)
		builder.qry.Nodes[recursiveLastNodeID].RecursiveCte = true
		// Coerce every recursive member to the initial projection types.
		n := builder.qry.Nodes[builder.qry.Nodes[recursiveLastNodeID].Children[0]]
		if len(projects) != len(n.ProjectList) {
			return 0, moerr.NewParseErrorf(builder.GetContext(), "recursive cte %s projection error", table)
		}
		for i := range n.ProjectList {
			projTyp := projects[i].GetTyp()
			if projTyp.Id == int32(types.T_char) || projTyp.Id == int32(types.T_varchar) {
				// MySQL fixes recursive CTE column types from the anchor, but
				// applies the width policy at execution time: strict sql_mode
				// rejects an over-width value while non-strict mode truncates it.
				// The assignment-cast selector uses cast_strict before MORPC v5
				// so this plan can run on every CN during a rolling upgrade. At
				// MORPC v5 it uses volatile cast_assign, letting a prepared CTE
				// observe the sql_mode of each execution.
				n.ProjectList[i], err = builder.forceAssignmentCastExpr(n.ProjectList[i], projTyp, false)
			} else {
				n.ProjectList[i], err = makePlan2CastExpr(builder.GetContext(), n.ProjectList[i], projTyp)
			}
			if err != nil {
				return
			}
		}
		if subCtx.hasSingleRow {
			ctx.hasSingleRow = true
		}

		cols := cteRef.ast.Name.Cols

		if len(cols) > len(subCtx.headings) {
			return 0, moerr.NewSyntaxErrorf(builder.GetContext(), "table %q has %d columns available but %d columns specified", table, len(subCtx.headings), len(cols))
		}

		for i, col := range cols {
			subCtx.headings[i] = string(col)
		}
	}
	// A recursive CTE materializes special-type anchors as strings. Suppress
	// provenance explicitly so the final binding cannot rediscover it from the
	// anchor expression.
	for colIdx := range projects {
		initCtx.setMySQLSpecialOrderType(int32(colIdx), nil)
	}

	// union all statement
	offsetExpr, limitExpr, _, err := builder.bindLimit(initCtx, s.Limit, nil)
	if err != nil {
		return 0, err
	}

	//4. add CTE Scan Node
	_ = builder.appendStep(recursiveLastNodeID)
	recursiveNotNullable := builder.deriveRecursiveCTENullability(
		projects,
		initLastNodeID,
		recursiveSteps,
		recursiveNodeIDs,
	)
	nodeID = appendCTEScanNode(builder, ctx, initSourceStep, initCtx.sinkTag)
	builder.qry.Nodes[nodeID].RecursiveUnionDistinct = distinct
	setMaterializedProjectionNullability(builder.qry.Nodes[nodeID], recursiveNotNullable)
	if limitExpr != nil || offsetExpr != nil {
		node := builder.qry.Nodes[nodeID]
		node.Limit = limitExpr
		node.Offset = offsetExpr
	}
	//4.1 make recursive parts as the source step of the CTE Scan Node besides initSourceStep of initial statement
	for i := 0; i < len(recursiveSteps); i++ {
		builder.qry.Nodes[nodeID].SourceStep = append(builder.qry.Nodes[nodeID].SourceStep, recursiveSteps[i])
	}

	//4.2 make CTE scan as the source step of the Recursive cte Node
	curStep := int32(len(builder.qry.Steps))
	for _, id := range recursiveNodeIDs {
		builder.qry.Nodes[id].SourceStep[0] = curStep
	}

	//4.3 add Sink Node on top of CTE Scan Node
	unionAllLastNodeID := appendSinkNodeWithTag(builder, ctx, nodeID, ctx.sinkTag)
	builder.qry.Nodes[unionAllLastNodeID].RecursiveSink = true

	//5. bind final statement
	ctx.sinkTag = initCtx.sinkTag
	//5.0 add initial statement as table binding into the ctx of main query
	err = builder.addBinding(initLastNodeID, *cteRef.ast.Name, ctx)
	if err != nil {
		return
	}
	//5.1 add Sink Scan Node as the scan node of the recursive cte
	sourceStep := builder.appendStep(unionAllLastNodeID)
	nodeID = appendSinkScanNodeWithTag(builder, ctx, sourceStep, initCtx.sinkTag)
	return
}

// check if binding cte currently
func (bc *BindContext) bindingCte() bool {
	return bc.cteState.cteBindType != CteBindTypeNone
}

// check if binding non recursive cte currently
func (bc *BindContext) bindingNonRecurCte() bool {
	return bc.cteState.cteBindType == CteBindTypeNonRecur
}

// check if binding recursive cte currently
func (bc *BindContext) bindingRecurCte() bool {
	return bc.cteState.cteBindType == CteBindTypeInitStmt ||
		bc.cteState.cteBindType == CteBindTypeRecurStmt
}

// check if binding recursive part of recursive cte currently
func (bc *BindContext) bindingRecurStmt() bool {
	return bc.cteState.cteBindType == CteBindTypeRecurStmt
}

func (builder *QueryBuilder) bindCte(
	ctx *BindContext,
	stmt tree.NodeFormatter,
	cteRef *CTERef,
	table string,
) (nodeID int32, err error) {
	viewCount := len(cteRef.declarationCtx.views)
	s := cteSelectBody(cteRef.ast)
	if s == nil {
		err = moerr.NewParseErrorf(builder.GetContext(), "unexpected statement: '%v'", tree.String(stmt, dialect.MYSQL))
		return
	}

	var left *tree.SelectStatement
	var stmts []tree.SelectStatement
	var distinct bool
	left, distinct, err = builder.splitRecursiveMember(&s.Select, table, &stmts)
	if err != nil {
		return 0, err
	}
	isR := len(stmts) > 0

	if isR && !cteRef.isRecursive {
		err = moerr.NewParseErrorf(builder.GetContext(), "not declare RECURSIVE: '%v'", tree.String(stmt, dialect.MYSQL))
	} else if !isR {
		nodeID, err = builder.bindNoRecursiveCte(ctx, s, cteRef, table)
		if err != nil {
			return 0, err
		}
	} else {
		nodeID, err = builder.bindRecursiveCte(ctx, s, cteRef, table, left, stmts, distinct)
		if err != nil {
			return 0, err
		}
	}
	// The declaration context is detached from the use-site context for name
	// resolution, so forward root-owned view dependencies explicitly.
	ctx.recordViews(cteRef.declarationCtx.views[viewCount:])
	return
}

// cteSelectBody matches the SELECT that bindCte hands to bindSelect. Unlike
// parentheses encountered inside bindSelect, these wrappers are skipped before
// any WITH is installed.
func cteSelectBody(cte *tree.CTE) *tree.Select {
	switch stmt := cte.Stmt.(type) {
	case *tree.Select:
		return getSelectTree(stmt)
	case *tree.ParenSelect:
		return getSelectTree(stmt.Select)
	default:
		return nil
	}
}

func (builder *QueryBuilder) preprocessCte(stmt *tree.Select, ctx *BindContext) error {
	// preprocess CTEs
	if stmt.With != nil {
		ctx.cteByName = make(map[string]*CTERef)
		maskedNames := make([]string, len(stmt.With.CTEs))

		for i := range stmt.With.CTEs {
			idx := len(stmt.With.CTEs) - i - 1
			cte := stmt.With.CTEs[idx]

			name := string(cte.Name.Alias)
			if _, ok := ctx.cteByName[name]; ok {
				return moerr.NewSyntaxErrorf(builder.GetContext(), "WITH query name %q specified more than once", name)
			}

			var maskedCTEs map[string]bool
			if len(maskedNames) > 0 {
				maskedCTEs = make(map[string]bool)
				for _, mask := range maskedNames {
					maskedCTEs[mask] = true
				}
			}

			maskedNames[i] = name

			cteRef := &CTERef{
				ast:         cte,
				isRecursive: stmt.With.IsRecursive,
				maskedCTEs:  maskedCTEs,
			}
			ctx.cteByName[name] = cteRef
			cteRef.declarationCtx = newCTEDeclarationContext(builder, ctx)
		}
	}
	return nil
}

func (builder *QueryBuilder) bindSelect(stmt *tree.Select, ctx *BindContext, isRoot bool) (int32, error) {
	return builder.bindSelectWithGroupingOrder(stmt, ctx, isRoot, nil)
}

func (builder *QueryBuilder) bindSelectWithGroupingOrder(
	stmt *tree.Select, ctx *BindContext, isRoot bool,
	branchOrders *groupingSetBranchOrders,
) (nodeID int32, err error) {
	ctx.queryBlockOwner = ctx
	if ctx.bindingRecurStmt() && ctx.cteState.recursiveRefQueryBlock == nil {
		ctx.cteState.recursiveRefQueryBlock = ctx
	}
	if scope := builder.showMetadata; scope != nil && stmt == scope.base {
		first := len(builder.qry.Nodes)
		defer func() {
			for _, n := range builder.qry.Nodes[first:] {
				if n.NodeType == plan.Node_TABLE_SCAN {
					n.ExtraOptions = showMetadataScanOption
				}
			}
		}()
	}
	if stmt.RewriteOption != nil {
		ctx.remapOption = stmt.RewriteOption
	}
	if ctx.publishedView == nil {
		registerNumericCteDefinitions(stmt, ctx)
		seedPreparedNumericAggregateTableProjectionTypes(builder, stmt, ctx)
		seedNumericTableProjectionTypes(builder, stmt, ctx)
		seedNumericCteProjectionTypes(builder, ctx)
	}

	// preprocess CTEs
	if err = builder.preprocessCte(stmt, ctx); err != nil {
		return
	}

	var projectionBinder *ProjectionBinder
	var havingBinder *HavingBinder
	var boundHavingList []*plan.Expr
	var selectList tree.SelectExprs
	var resultLen int
	var lockNode *plan.Node
	var notCacheable bool
	var helpFunc *helpFunc
	var boundTimeWindowGroupBy *plan.Expr
	var rollupFilter bool

	astOrderBy := stmt.OrderBy
	astLimit := stmt.Limit
	astRankOption := stmt.RankOption
	astTimeWindow := stmt.TimeWindow

	ctx.groupTag = builder.genNewBindTag()
	ctx.aggregateTag = builder.genNewBindTag()
	ctx.projectTag = builder.genNewBindTag()
	ctx.windowTag = builder.genNewBindTag()
	ctx.sampleTag = builder.genNewBindTag()
	if astTimeWindow != nil {
		ctx.timeTag = builder.genNewBindTag() // ctx.timeTag > 0
		// GAPFILL uses the same second-stage aggregate state machine as an
		// explicit sliding window even when its external SQL is a tumbling
		// INTERVAL. Mark it before aggregate binding so SUM/COUNT/AVG are
		// remapped to consume the child aggregate's partial-result type and the
		// projected type matches the executor's actual vector.
		if astTimeWindow.Sliding != nil || astTimeWindow.GapFill {
			ctx.sliding = true
		}
		ctx.explicitSliding = astTimeWindow.Sliding != nil

		if helpFunc, err = makeHelpFuncForTimeWindow(astTimeWindow); err != nil {
			return
		}
	}

	effectiveSelectLockInfo := stmt.SelectLockInfo

	// strip parentheses
	// ((select a from t1)) order by b  [ is equal ] select a from t1 order by b
	// (((select a from t1)) order by b) [ is equal ] select a from t1 order by b
	//
	// (select a from t1 union/union all select aa from t2) order by a
	//       => we will strip parentheses, but order by only can use 'a' column from the union's output projectlist
	for {
		if selectClause, ok := stmt.Select.(*tree.ParenSelect); ok {
			if selectClause.Select.OrderBy != nil {
				if astOrderBy != nil {
					return 0, moerr.NewSyntaxError(builder.GetContext(), "multiple ORDER BY clauses not allowed")
				}
				astOrderBy = selectClause.Select.OrderBy
			}
			if selectClause.Select.Limit != nil {
				if astLimit != nil {
					return 0, moerr.NewSyntaxError(builder.GetContext(), "multiple LIMIT clauses not allowed")
				}
				astLimit = selectClause.Select.Limit
			}
			if selectClause.Select.RankOption != nil {
				if astRankOption != nil {
					return 0, moerr.NewSyntaxError(builder.GetContext(), "multiple BY RANK clauses not allowed")
				}
				astRankOption = selectClause.Select.RankOption
			}
			stmt = selectClause.Select
			if stmt.SelectLockInfo != nil {
				effectiveSelectLockInfo = stmt.SelectLockInfo
			}

			//stmt may be replaced above.
			//do preprocess CTEs again
			err = builder.preprocessCte(stmt, ctx)
			if err != nil {
				return 0, err
			}
		} else {
			break
		}
	}

	selectLockMode := lockpb.LockMode_Exclusive
	selectLockNoWait := false
	if effectiveSelectLockInfo != nil {
		switch effectiveSelectLockInfo.LockType {
		case tree.SelectLockForUpdate, tree.SelectLockForUpdateNoWait, tree.SelectLockForUpdateSkipLocked,
			tree.SelectLockForShare, tree.SelectLockForShareNoWait:
			builder.isForUpdate = true
			if effectiveSelectLockInfo.LockType == tree.SelectLockForShare ||
				effectiveSelectLockInfo.LockType == tree.SelectLockForShareNoWait {
				selectLockMode = lockpb.LockMode_Shared
			}
			if effectiveSelectLockInfo.LockType == tree.SelectLockForUpdateNoWait ||
				effectiveSelectLockInfo.LockType == tree.SelectLockForShareNoWait {
				selectLockNoWait = true
			}
			// Nested binders may clear isForUpdate, but their plans can still
			// contribute scan targets to an enclosing locking SELECT.
			savedLockingSelect := builder.inLockingSelect
			builder.inLockingSelect = true
			defer func() { builder.inLockingSelect = savedLockingSelect }()
		}
	}

	switch selectClause := stmt.Select.(type) {
	case *tree.SelectClause:
		block, inspectErr := inspectBlockFunctions(builder.GetContext(), selectClause, astOrderBy)
		if inspectErr != nil {
			return 0, inspectErr
		}
		selectClause, astOrderBy, err = expandNamedWindowReferences(builder.GetContext(), selectClause, astOrderBy)
		if err != nil {
			return 0, err
		}
		if ctx.existenceOnly && selectClause.Where != nil && astLimit == nil && astTimeWindow == nil && astRankOption == nil &&
			len(astOrderBy) == 0 && selectClause.GroupBy == nil && selectClause.Having == nil && len(selectClause.Windows) == 0 && effectiveSelectLockInfo == nil {
			ctx.witnessJoin = true
			for _, item := range selectClause.Exprs {
				if !zeroLimitSourceExprSafe(item.Expr, false, 0) {
					ctx.witnessJoin = false
					break
				}
			}
		}
		// Keep the original SELECT shape: bindWhere reuses witnessJoin for
		// positive witnesses and may clear it before an enclosing bind reads it.
		if ctx.witnessJoin && ctx.parent != nil {
			parent := ctx.parent
			ctx.deepExistenceInput = parent.deepNotExistsCandidates != nil ||
				(parent.deepExistenceInput && parent.parent != nil && parent.parent.deepNotExistsCandidates != nil)
		}
		if selectClause.GroupBy != nil && (selectClause.GroupBy.Rollup || selectClause.GroupBy.Cube) {
			// ROLLUP/CUBE expansion rewrites the clause below. CTE bodies may bind
			// the same parsed SELECT once per reference, so keep the declaration
			// AST as an immutable template and expand a per-bind shallow copy.
			nextSelectClause := *selectClause
			nextGroupBy := *selectClause.GroupBy
			nextGroupBy.GroupByExprsList = append([]tree.Exprs(nil), selectClause.GroupBy.GroupByExprsList...)
			nextSelectClause.GroupBy = &nextGroupBy
			if selectClause.Having != nil {
				nextHaving := *selectClause.Having
				nextSelectClause.Having = &nextHaving
			}
			selectClause = &nextSelectClause
		}
		if selectClause.GroupBy != nil {
			groupByExprsList := selectClause.GroupBy.GroupByExprsList
			if selectClause.GroupBy.Rollup {
				groupByExprsList = append([]tree.Exprs(nil), groupByExprsList...)
				for i := len(groupByExprsList[0]) - 1; i > 0; i-- {
					groupByExprsList = append(groupByExprsList, groupByExprsList[0][0:i])
				}
				groupByExprsList = append(groupByExprsList, nil)
			}
			if selectClause.GroupBy.Cube {
				subsets := func(Exprs []tree.Expr) [][]tree.Expr {
					result := [][]tree.Expr{}
					var backtrack func(start int, current []tree.Expr)
					backtrack = func(start int, current []tree.Expr) {
						result = append(result, append([]tree.Expr{}, current...))
						for i := start; i < len(Exprs); i++ {
							current = append(current, Exprs[i])
							backtrack(i+1, current)
							current = current[:len(current)-1]
						}
					}
					backtrack(0, []tree.Expr{})
					return result
				}
				Exprs := groupByExprsList[0]
				groupByExprsList = nil
				for _, subset := range subsets(Exprs) {
					groupByExprsList = append(groupByExprsList, subset)
				}
			}
			selectClause.GroupBy.GroupByExprsList = groupByExprsList
			if len(groupByExprsList) > 1 && !selectClause.GroupBy.Apart {
				if rewrittenSelect, hasWindow := rewriteRollupWindowSelectWithContext(builder.GetContext(), selectClause, astOrderBy, astLimit, astRankOption); hasWindow {
					if rewrittenSelect == nil {
						return 0, moerr.NewNotSupported(builder.GetContext(), "window functions with ROLLUP or CUBE for this expression")
					}
					rewrittenSelect.SelectLockInfo = effectiveSelectLockInfo
					return builder.bindSelect(rewrittenSelect, ctx, isRoot)
				}

				var branchExprs tree.SelectExprs
				var unionOrderBy tree.OrderBy
				var groupingOrderResolve *groupingSetOrderResolution
				branchExprs, unionOrderBy, groupingOrderResolve, err = prepareGroupingSetOrderByProjects(builder, astOrderBy, selectClause.Exprs, selectClause.Distinct)
				if err != nil {
					return 0, err
				}
				hiddenResultLen := len(branchExprs) - len(selectClause.Exprs)
				groupingCount := len(groupByExprsList)
				selectStmts := make([]*tree.SelectClause, groupingCount)
				if groupingCount > 1 {
					for i, list := range groupByExprsList {
						if selectClause.Having != nil {
							selectClause.Having.RollupHaving = true
						}
						selectStmts[i] = &tree.SelectClause{
							// Keep branch-local duplicate elimination after
							// grouping NULL normalization to reduce rows before
							// UNION ALL. A separate global DISTINCT still removes
							// duplicates that occur across grouping-set branches.
							Distinct: selectClause.Distinct,
							Exprs:    branchExprs,
							From:     selectClause.From,
							Where:    selectClause.Where,
							GroupBy: &tree.GroupByClause{
								GroupByExprsList: groupByExprsList,
								GroupingSet:      list,
								Apart:            true,
								Cube:             false,
								Rollup:           false,
							},
							Having:               selectClause.Having,
							Windows:              selectClause.Windows,
							SkipWindowCountCheck: true,
							Option:               selectClause.Option,
						}
					}
				}
				// Branches are stitched with UNION ALL so every grouping-set row is
				// preserved (a de-duplicating UNION here makes the optimizer fold the
				// same-source branches into one scan, dropping ROLLUP super-aggregate
				// and grand-total rows). For SELECT DISTINCT, whole-result
				// de-duplication is instead applied by a single DISTINCT node above
				// the union inside buildUnionWithResultLen.
				leftClause := &tree.UnionClause{Type: tree.UNION, Left: selectStmts[0], Right: selectStmts[1], All: true}
				for i, stmt := range selectStmts {
					if i == 0 || i == 1 {
						continue
					}
					leftClause = &tree.UnionClause{Type: tree.UNION, Left: leftClause, Right: stmt, All: true}
				}
				if nodeID, err = builder.buildUnionWithResultLen(
					leftClause,
					unionOrderBy,
					astLimit,
					astRankOption,
					ctx,
					false,
					hiddenResultLen,
					groupingOrderResolve,
					selectClause.Distinct,
				); err != nil {
					return
				}
				if isRoot {
					builder.qry.Headings = append(builder.qry.Headings, ctx.headings...)
				}
				return
			}
		}

		if nodeID, selectList, lockNode, notCacheable, boundTimeWindowGroupBy, havingBinder, boundHavingList, err = builder.bindSelectClause(
			ctx,
			selectClause,
			astLimit,
			astTimeWindow,
			helpFunc,
			selectLockMode,
			isRoot,
		); err != nil {
			return
		}
		if effectiveSelectLockInfo != nil && effectiveSelectLockInfo.LockType == tree.SelectLockForUpdateSkipLocked {
			if lockNode == nil || len(lockNode.LockTargets) != 1 || lockNode.LockTargets[0].HasPartitionCol {
				return 0, moerr.NewNotSupported(builder.GetContext(), "SKIP LOCKED requires a single non-partitioned lock target")
			}
			lockNode.ExtraOptions = LockSkipLocked
			lockNode.LockTargets[0].RequireExactRows = true
			lockNode.LockTargets[0].LockTableAtTheEnd = false
		}
		if selectLockNoWait && lockNode != nil {
			if len(lockNode.LockTargets) != 1 {
				return 0, moerr.NewNotSupported(builder.GetContext(), "NOWAIT requires a single lock target")
			}
			lockNode.ExtraOptions = LockNoWait
			lockNode.LockTargets[0].RequireExactRows = true
			lockNode.LockTargets[0].LockTable = false
			lockNode.LockTargets[0].LockTableAtTheEnd = false
		}
		if boundTimeWindowGroupBy != nil {
			setTimeWindowBoundaryType(ctx, TimeWindowBoundaryType(boundTimeWindowGroupBy.Typ))
		}
		if selectClause.Having != nil {
			rollupFilter = selectClause.Having.RollupHaving
		}
		if block.window {
			ctx.materializedWindow = !builder.singleInputRow(ctx, block.aggregate)
		}
		// A merged table exposes its input expression. For a non-merged
		// block only an eligible outer filter can see the unrounded value.
		// DISTINCT groups on the declared value. LIMIT still blocks pushdown.
		if (ctx.memberConsumer == derivedMember || ctx.memberConsumer == unionAllMember) &&
			!block.aggregate && !block.window && !ctx.isGroupingSet && astLimit == nil && astRankOption == nil && astTimeWindow == nil {
			ctx.division.working = true
			ctx.quotients.filterOnly = ctx.isDistinct || ctx.memberConsumer == unionAllMember ||
				len(ctx.bindings) == 0 || len(ctx.groups) != 0 || selectClause.Having != nil
		}
	case *tree.UnionClause:
		return builder.buildUnion(selectClause, astOrderBy, astLimit, astRankOption, ctx, isRoot)
	case *tree.ValuesClause:
		if nodeID, selectList, err = builder.bindValues(ctx, selectClause); err != nil {
			return
		}
	default:
		return 0, moerr.NewNYIf(builder.GetContext(), "statement '%s'", tree.String(stmt, dialect.MYSQL))
	}

	projectionBinder = NewProjectionBinder(builder, ctx, havingBinder)
	projectionBinder.clientProjection = isRoot && ctx.parent == nil && builder.qry.StmtType == plan.Query_SELECT &&
		!ctx.isDistinct && !ctx.isGroupingSet && !ctx.materializedWindow && !builder.bindingSetExpression
	if resultLen, notCacheable, err = builder.bindProjectionWithGroupingOrders(ctx, projectionBinder, selectList, notCacheable, branchOrders); err != nil {
		return
	}
	projectionBinder.clientProjection = false
	// Simple IN/ANY/ALL can ignore duplicate inputs. When grouping or
	// limiting affects the answer, membership sees the materialized rows.
	if ctx.memberConsumer == quantifiedMember && (len(boundHavingList) > 0 ||
		astLimit != nil || astRankOption != nil || ctx.isGroupingSet || len(ctx.aggregates) > 0 || len(ctx.windows) > 0) {
		ctx.memberConsumer = derivedMember
	}
	var groupingPayloads map[int32]int32
	if branchOrders != nil {
		groupingPayloads, err = branchOrders.bind(projectionBinder, resultLen)
		if err != nil {
			return
		}
		for _, project := range ctx.projects[resultLen:] {
			notCacheable = notCacheable || detectedExprWhetherTimeRelated(project, builder)
		}
		resultLen = len(ctx.projects)
	}
	// SHOW defines its own columns. Its internal SELECT must not expose catalog origins.
	if isRoot && ctx.parent == nil && builder.qry.StmtType == plan.Query_SELECT && builder.showMetadata == nil {
		builder.qry.ResultOrigins = builder.bindResultOrigins(ctx)
	}
	if builder.bindingSetExpression {
		for _, expr := range ctx.projects {
			if domain, ok := expressionStringCollation(expr); ok && needsConnectionCollation(expr, domain.rank) {
				domain, _ = expressionStringCollationForComparison(expr, ctx, uint32(projectionBinder.connectionStringCollation()))
				domain.apply(&expr.Typ)

			}
		}
	} else if isRoot && builder.qry.StmtType == plan.Query_SELECT && builder.isPrepareStatement {
		for _, expr := range ctx.projects {
			if v := expr.GetV(); v != nil && v.ValueKindBound && vector.PrepareParamKind(v.ValueKind) == vector.PrepareParamDecimal {
				// A top-level DECIMAL variable returns its current text.
				// Scalar subqueries and assignments materialize the bound domain.
				expr.Typ = makeSimplePlan2Type(types.T_text)
			}
		}
	}

	// bind ORDER BY clause
	var boundOrderBys []*plan.OrderBySpec
	if astOrderBy != nil {
		if boundOrderBys, err = builder.bindOrderBy(ctx, astOrderBy, projectionBinder, selectList); err != nil {
			return
		}
	}

	// ORDER BY can introduce additional aggregates. Bind FILL once, after
	// all time-window result columns are known.
	var fillType plan.Node_FillType
	var fillVals, fillCols []*Expr
	var interval, sliding, ts, wEnd *Expr
	var boundTimeWindowOrderBy *plan.OrderBySpec
	if astTimeWindow != nil {
		if fillType, fillVals, fillCols, interval, sliding, ts, wEnd, boundTimeWindowOrderBy, err = builder.bindTimeWindow(
			ctx,
			projectionBinder,
			astTimeWindow,
			boundTimeWindowGroupBy,
			helpFunc,
		); err != nil {
			return
		}
	}

	// bind limit/offset clause
	var boundOffsetExpr *Expr
	var boundCountExpr *Expr
	var rankOption *plan.RankOption
	if astLimit != nil || astRankOption != nil {
		if boundOffsetExpr, boundCountExpr, rankOption, err = builder.bindLimit(ctx, astLimit, astRankOption); err != nil {
			return
		}

		if astLimit != nil && lockNode != nil {
			if lockNode.ExtraOptions == LockSkipLocked {
				// An accepted lock is a result row only for row-preserving
				// projections. Never count input rows toward a group or DISTINCT limit.
				if ctx.isDistinct || ctx.isGroupingSet || len(ctx.groups) > 0 || len(ctx.aggregates) > 0 ||
					len(ctx.windows) > 0 || len(ctx.times) > 0 || ctx.sampleFunc.hasSampleFunc ||
					len(boundHavingList) > 0 || (havingBinder != nil && havingBinder.rowAlias != nil) ||
					builder.sqlCalcFoundRows || astTimeWindow != nil {
					return 0, moerr.NewNotSupported(builder.GetContext(), "SKIP LOCKED LIMIT requires a row-preserving projection")
				}
				// Order candidates before probing. A top-N here would lose
				// later candidates when one of the first N rows is busy.
				if _, literal := getLiteralUint64(boundCountExpr); !literal || boundOffsetExpr != nil || rankOption != nil {
					return 0, moerr.NewNotSupported(builder.GetContext(), "SKIP LOCKED requires a literal LIMIT without OFFSET")
				}
				if len(boundOrderBys) != 0 {
					keys := make([]*plan.OrderBySpec, len(boundOrderBys))
					for i, order := range boundOrderBys {
						col := order.Expr.GetCol()
						if col == nil || col.RelPos != ctx.projectTag || col.ColPos < 0 || int(col.ColPos) >= len(ctx.projects) || ctx.projects[col.ColPos].GetCol() == nil {
							return 0, moerr.NewNotSupported(builder.GetContext(), "SKIP LOCKED LIMIT requires column order keys")
						}
						keys[i] = &plan.OrderBySpec{Expr: DeepCopyExpr(ctx.projects[col.ColPos]), Flag: order.Flag}
					}
					nodeID = builder.appendSortNode(ctx, nodeID, keys)
				}
				lockNode.Limit = DeepCopyExpr(boundCountExpr)
			}
			lockNode.Children[0] = nodeID
			nodeID = builder.appendNode(lockNode, ctx)
		}
	}

	if ctx.sampleFunc.hasSampleFunc {
		// return err if it's not a legal SAMPLE function.
		if err = validSample(ctx, builder); err != nil {
			return 0, err
		}
	} else if len(ctx.groups) > 0 || len(ctx.aggregates) > 0 || len(ctx.times) > 0 {
		// sample can ignore these check because it supports the sql like 'select a, b, sample(c) from t group by a' whose b is not in group by clause.
		if len(projectionBinder.boundCols) > 0 {
			if !builder.mysqlCompatible {
				if builder.mysqlFullGroupByCompat {
					if rejectedColumn, rejected := builder.mysqlFullGroupByRejectedColumn(ctx, projectionBinder.boundCols); rejected {
						return 0, moerr.NewUngroupedColumn(builder.GetContext(), rejectedColumn, len(ctx.groups) != 0)
					}
				} else {
					return 0, moerr.NewUngroupedColumn(builder.GetContext(), projectionBinder.boundCols[0].name, len(ctx.groups) != 0)
				}
			}
		}

		if len(projectionBinder.boundCols) > 0 || len(boundHavingList) > 0 {
			if err = builder.wrapBareColRefsInAnyValue(ctx, boundHavingList); err != nil {
				return
			}
		}
	}

	// FIXME: delete this when SINGLE join is ready
	if len(ctx.groups) == 0 && len(ctx.aggregates) > 0 {
		ctx.hasSingleRow = true
	}

	// Flatten aggregate argument subqueries before building the AGG node.
	allowDemand := boundCountExpr == nil && boundOffsetExpr == nil && rankOption == nil
	limit, literal := getLiteralUint64(boundCountExpr)
	if !ctx.sampleFunc.hasSampleFunc && !ctx.bindingRecurStmt() {
		// A positive LIMIT applies to completed groups. Aggregate arguments
		// still consume the filtered input, subject to their CASE guards.
		aggregateDemand := allowDemand || rankOption == nil && literal && limit > 0
		for i, agg := range ctx.aggregates {
			if nodeID, ctx.aggregates[i], err = builder.flattenSubqueriesWithDemand(nodeID, agg, ctx, aggregateDemand); err != nil {
				return
			}
		}
	}

	// A predicate on a time-window result must see the final filled rows.
	var windowHaving []*plan.Expr
	if astTimeWindow != nil {
		boundHavingList, windowHaving = splitWindowDependentHavingFilters(boundHavingList, ctx.timeTag)
	}
	// append AGG node or SAMPLE node
	if ctx.sampleFunc.hasSampleFunc {
		if nodeID, err = builder.appendSampleNode(ctx, nodeID, boundHavingList); err != nil {
			return
		}
	} else if len(ctx.groups) > 0 || len(ctx.aggregates) > 0 {
		if nodeID, err = builder.appendAggNode(ctx, nodeID, boundHavingList, rollupFilter, groupingPayloads); err != nil {
			return
		}
	} else if len(boundHavingList) > 0 && len(ctx.times) == 0 {
		havingFilters := boundHavingList
		if len(ctx.windows) > 0 {
			havingFilters, _ = splitWindowDependentHavingFilters(boundHavingList, ctx.windowTag)
		}
		if len(havingFilters) > 0 {
			if nodeID, err = builder.appendNonAggregateHavingNode(ctx, nodeID, havingFilters); err != nil {
				return
			}
		}
	}

	// append TIME WINDOW node
	if len(ctx.times) > 0 {
		if nodeID, err = builder.appendTimeWindowNode(
			ctx,
			nodeID,
			boundTimeWindowOrderBy,
			boundTimeWindowGroupBy,
			fillType,
			fillVals, fillCols,
			interval, sliding, ts, wEnd,
			astTimeWindow,
		); err != nil {
			return
		}
	}

	if len(windowHaving) > 0 {
		for i, cond := range windowHaving {
			if nodeID, windowHaving[i], err = builder.flattenFilterSubqueries(nodeID, cond, ctx); err != nil {
				return
			}
		}
		nodeID = builder.appendRowBoundFilter(ctx, nodeID, windowHaving, nil)
	}
	// append WINDOW node
	if len(ctx.windows) > 0 {
		if nodeID, err = builder.appendWindowNode(ctx, nodeID, boundHavingList); err != nil {
			return
		}
	}

	// EXISTS consumes rows, not their projected values. Bind first so name,
	// type and access checks still apply. DISTINCT with OFFSET observes values.
	if ctx.existenceOnly && (!ctx.isDistinct || boundOffsetExpr == nil) && rankOption == nil {
		for i, project := range ctx.projects {
			if !hasSubquery(project) && !(ctx.witnessJoin && exprHasColRef(project)) {
				continue
			}
			if err = visitPlanExprTree(project, func(e *Expr) error {
				if sub := e.GetSub(); sub != nil {
					return builder.retainZeroScalarAuthorizationSources(sub.NodeId, false)
				}
				return nil
			}); err != nil {
				return
			}
			// Keep the original type for set-operation binding.
			ctx.projects[i] = makePlan2NullConstExprWithType()
			ctx.projects[i].Typ = project.Typ
			ctx.projects[i].Typ.NotNullable = false
		}
	}

	// An extra result projection can only see column references. Carry the
	// member value through it instead of trying to invert a display label.
	if !isRoot && !ctx.normalizeGroupingSetDistinct && (ctx.isDistinct || len(boundOrderBys) > 0 || (havingBinder != nil && havingBinder.rowAlias != nil)) {
		for i := 0; i < resultLen; i++ {
			if _, _, err = retainMemberProject(ctx, int32(i)); err != nil {
				return
			}
		}
	} else if ctx.memberConsumer == derivedMember && len(ctx.groups) == 0 && boundCountExpr == nil {
		// A merged derived table still exposes the original column. Do not
		// lose an ambiguous bitmap by emitting only its display string.
		for i, expr := range ctx.projects[:resultLen] {
			if raw := mysqlSpecialDisplayColumn(expr); raw.GetCol() != nil && ambiguousSetDisplay(expr) {
				ctx.projects[i] = raw
			}
		}
	}

	var rowFilter *plan.Expr
	if havingBinder != nil && havingBinder.rowAlias != nil {
		pos := havingBinder.rowAlias.idx
		if len(ctx.aggregates) != 0 || len(ctx.windows) != 0 || ctx.sampleFunc.hasSampleFunc {
			return 0, moerr.NewUngroupedColumn(builder.GetContext(), ctx.headings[pos], false)
		}
		// Refer to the projected slot rather than evaluating the alias twice.
		value := GetColExpr(ctx.projects[pos].Typ, ctx.projectTag, pos)
		if len(havingBinder.rowAliasCollations) > 0 {
			value, err = applyExplicitCollationChain(builder.GetContext(), builder, ctx, value, havingBinder.rowAliasCollations)
			if err != nil {
				return
			}
		}
		if types.T(value.Typ.Id).IsDecimal() {
			rowFilter, err = decimalTruthExpr(builder.GetContext(), value)
		} else {
			rowFilter, err = makePlan2CastExpr(builder.GetContext(), value, plan.Type{Id: int32(types.T_bool)})
		}
		if err != nil {
			return
		}
	}
	resultSourceTag := ctx.projectTag
	// LIMIT 0 keeps the original bindings but never demands a projected row.
	allowDemand = allowDemand || literal && limit == 0
	var sortKeys []bool
	var preProjectionOrderBys []*plan.OrderBySpec
	var deferSetProjection bool
	if !allowDemand && slices.ContainsFunc(ctx.projects, builder.hasDeferredSetSubquery) {
		// DISTINCT consumes every slot. Otherwise only bound sort keys
		// must be evaluated on rows that pagination may discard.
		if ctx.isDistinct {
			allowDemand = true
		} else {
			sortKeys = builder.requiredSortProjects(ctx, boundOrderBys)
			preProjectionOrderBys, deferSetProjection = builder.canDeferCorrelatedSetProjection(
				ctx, nodeID, resultLen, len(boundHavingList) != 0 || rowFilter != nil, boundOrderBys, sortKeys, rankOption,
			)
		}
	}
	if deferSetProjection {
		// ORDER BY is proven to use only the current input. Select the output
		// rows first, then evaluate correlated set projections for those rows.
		// Keep pagination on its own node even without ORDER BY. The domain
		// builder may need the complete input below this boundary.
		nodeID = builder.appendSortNode(ctx, nodeID, preProjectionOrderBys)
		if boundCountExpr != nil || boundOffsetExpr != nil {
			node := builder.qry.Nodes[nodeID]
			node.Limit = boundCountExpr
			node.Offset = boundOffsetExpr
		}
		nodeID, err = builder.appendProjectionNode(ctx, nodeID, notCacheable, true, nil)
		if err == nil && len(boundOrderBys) > 0 {
			// Flattening the scalar creates joins that may reorder the selected
			// rows. Restore the user-visible order after those joins.
			if nodeID, resultSourceTag, err = builder.appendOrderProjectionNode(ctx, nodeID, boundOrderBys); err != nil {
				return
			}
			nodeID = builder.appendSortNode(ctx, nodeID, boundOrderBys)
		}
	} else {
		if ctx.normalizeGroupingSetDistinct {
			nodeID, err = builder.appendGroupingSetDistinctProjectionNode(ctx, nodeID, resultLen, notCacheable, allowDemand)
		} else {
			nodeID, err = builder.appendProjectionNode(ctx, nodeID, notCacheable, allowDemand, sortKeys)
		}
		if err != nil {
			return
		}

		// Sorting and DISTINCT cannot change the single implicit group.
		// Leave its result directly above the aggregate so scalar pull-up
		// can evaluate it after null extension. Preserve any hidden key
		// that may fail, has a side effect, or carries a parameter.
		project := builder.qry.Nodes[nodeID]
		singleton := !isRoot && ctx.isCorrelated && resultLen == 1 && len(ctx.aggregates) > 0 &&
			(ctx.isDistinct || len(boundOrderBys) > 0) && rankOption == nil &&
			len(ctx.mysqlSpecialRawProjectPositions) == 0 && builder.isSingletonAggregate(project, ctx) &&
			!slices.ContainsFunc(project.ProjectList[resultLen:], func(key *plan.Expr) bool {
				return containsDynamicParam(key) || !existsAggregateExprErrorFree(key)
			})
		if singleton {
			project.ProjectList = project.ProjectList[:resultLen]
			ctx.projects = project.ProjectList
		}

		if rowFilter != nil {
			nodeID = builder.appendWhereNode(ctx, nodeID, []*plan.Expr{rowFilter}, notCacheable)
		}

		// append DISTINCT node
		if ctx.isDistinct && !singleton {
			nodeID = builder.appendDistinctNode(ctx, nodeID)
		}

		// append derived ORDER BY projection and SORT node (include limit, offset)
		if len(boundOrderBys) > 0 && !singleton {
			if nodeID, resultSourceTag, err = builder.appendOrderProjectionNode(ctx, nodeID, boundOrderBys); err != nil {
				return
			}
			nodeID = builder.appendSortNode(ctx, nodeID, boundOrderBys)
		}

		// attach limit/offset to last node
		if boundCountExpr != nil || boundOffsetExpr != nil || rankOption != nil {
			node := builder.qry.Nodes[nodeID]

			node.Limit = boundCountExpr
			node.Offset = boundOffsetExpr
			if rankOption != nil {
				node.RankOption = rankOption
			}
		}
	}
	if err != nil {
		return
	}

	nodeID, err = builder.appendResultProjectionNode(ctx, nodeID, resultLen, resultSourceTag, !isRoot && !ctx.normalizeGroupingSetDistinct)
	if err != nil {
		return
	}

	if isRoot {
		builder.qry.Headings = append(builder.qry.Headings, ctx.headings...)
	}

	return
}

// seedNumericTableProjectionTypes pushes numeric assignment targets through a
// projection that only forwards columns from one derived table or CTE. The
// mapping is intentionally conservative: ambiguous names and expressions stay
// on the existing default binding path, while stars advance across every source
// whose output width can be established.
func seedNumericTableProjectionTypes(builder *QueryBuilder, stmt *tree.Select, ctx *BindContext) []string {
	if len(ctx.numericProjectionTypes) == 0 {
		return nil
	}
	clause, ok := getSelectTree(stmt).Select.(*tree.SelectClause)
	if !ok || clause.From == nil || len(clause.From.Tables) != 1 {
		return nil
	}
	sources := collectNumericProjectionSources(clause.From.Tables[0], "", nil)
	resolveNumericProjectionSourceOutputs(builder, stmt, ctx, sources, make(map[*tree.Select]bool))
	for i := range sources {
		if !sources[i].outputKnown || sources[i].source == nil {
			continue
		}
		sources[i].targets = make([]Type, len(sources[i].outputNames))
		sources[i].targetAmbiguous = make([]bool, len(sources[i].outputNames))
	}

	targetPos := 0
	for _, selectExpr := range clause.Exprs {
		switch expr := selectExpr.Expr.(type) {
		case tree.UnqualifiedStar:
			cursor := 0
			outputs, ok := numericProjectionStarOutputs(clause.From.Tables[0], sources, &cursor)
			if !ok || cursor != len(sources) {
				return nil
			}
			for _, output := range outputs {
				if targetPos >= len(ctx.numericProjectionTypes) {
					break
				}
				for _, ref := range output.refs {
					if ref.pos < len(sources[ref.source].targets) {
						seedNumericSourceTarget(
							&sources[ref.source], ref.pos, ctx.numericProjectionTypes[targetPos],
						)
					}
				}
				targetPos++
			}
		case *tree.UnresolvedName:
			if expr.Star {
				sourceIdx := uniqueNumericStarSource(sources, expr.ColName())
				if sourceIdx < 0 {
					return nil
				}
				targetPos = seedNumericStarTargets(&sources[sourceIdx], ctx.numericProjectionTypes, targetPos)
				continue
			}
			if targetPos < len(ctx.numericProjectionTypes) {
				seedNumericColumnTarget(sources, expr, ctx.numericProjectionTypes[targetPos])
			}
			targetPos++
		default:
			if targetPos < len(ctx.numericProjectionTypes) {
				if target, ok := numericProjectionExprTarget(
					builder, ctx, expr, ctx.numericProjectionTypes[targetPos],
				); ok {
					binder := NewProjectionBinder(builder, ctx, nil)
					seedNumericExprColumnTargets(binder, sources, expr, target)
				}
			}
			targetPos++
		}
	}

	return storeNumericProjectionSourceTargets(ctx, sources, false)
}

func storeNumericProjectionSourceTargets(
	ctx *BindContext,
	sources []numericProjectionSourceInfo,
	mergeCompatibleNumericTargets bool,
) []string {
	var changed []string
	for i := range sources {
		if !hasNumericProjectionTarget(sources[i].targets) {
			continue
		}
		if ctx.numericTableProjectionTypes == nil {
			ctx.numericTableProjectionTypes = make(map[string][]Type)
		}
		if ctx.numericTableProjectionAmbiguous == nil {
			ctx.numericTableProjectionAmbiguous = make(map[string][]bool)
		}
		if storeNumericTableProjectionTargetsWithMerge(
			ctx.numericTableProjectionTypes, ctx.numericTableProjectionAmbiguous,
			sources[i].alias, sources[i].targets, mergeCompatibleNumericTargets,
		) {
			changed = append(changed, sqlcompat.ToLower(sources[i].alias))
		}
		if sources[i].sourceName != "" && sources[i].sourceSchema == "" {
			if storeNumericTableProjectionTargetsWithMerge(
				ctx.numericTableProjectionTypes, ctx.numericTableProjectionAmbiguous,
				sources[i].sourceName, sources[i].targets, mergeCompatibleNumericTargets,
			) {
				changed = append(changed, sqlcompat.ToLower(sources[i].sourceName))
			}
		}
	}
	return changed
}

// seedPreparedNumericAggregateTableProjectionTypes propagates the numeric
// contract of prepared SUM/AVG through a derived table or CTE before that
// source is bound. This is required when a marker is hidden behind a recursive
// CTE column: by aggregate binding time the ParamRef itself is no longer
// visible. Numeric projection targets only shape parameter-bearing expressions;
// they do not coerce ordinary string columns.
func seedPreparedNumericAggregateTableProjectionTypes(
	builder *QueryBuilder,
	stmt *tree.Select,
	ctx *BindContext,
) {
	if builder == nil || !builder.isPrepareStatement {
		return
	}
	clause, ok := getSelectTree(stmt).Select.(*tree.SelectClause)
	if !ok || clause.From == nil || len(clause.From.Tables) != 1 {
		return
	}

	sources := collectNumericProjectionSources(clause.From.Tables[0], "", nil)
	resolveNumericProjectionSourceOutputs(builder, stmt, ctx, sources, make(map[*tree.Select]bool))
	for i := range sources {
		if !sources[i].outputKnown || sources[i].source == nil {
			continue
		}
		sources[i].targets = make([]Type, len(sources[i].outputNames))
		sources[i].targetAmbiguous = make([]bool, len(sources[i].outputNames))
		sources[i].mergeCompatibleNumericTargets = true
	}

	binder := NewProjectionBinder(builder, ctx, nil)
	for _, selectExpr := range clause.Exprs {
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, selectExpr.Expr)
	}
	if clause.Having != nil {
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, clause.Having.Expr)
	}
	for _, order := range stmt.OrderBy {
		if order != nil {
			seedPreparedNumericAggregateExprColumnTargets(binder, sources, order.Expr)
		}
	}
	storeNumericProjectionSourceTargets(ctx, sources, true)
}

func seedPreparedNumericAggregateExprColumnTargets(
	binder *ProjectionBinder,
	sources []numericProjectionSourceInfo,
	expr tree.Expr,
) {
	switch item := expr.(type) {
	case *tree.FuncExpr:
		if isPreparedNumericAggregate(numericAstFunctionName(item), len(item.Exprs)) {
			numericType := types.T_float64.ToType()
			target := makePlan2Type(&numericType)
			scan, err := binder.numericAstTypesInternalWithHint(item.Exprs[0], 0, nil, nil)
			if err == nil && !scan.incompatible {
				if inferred, ok := numericTypeFromAstScan(scan, nil); ok {
					target = inferred
				}
			}
			seedNumericExprColumnTargets(binder, sources, item.Exprs[0], target)
		} else {
			for _, arg := range item.Exprs {
				seedPreparedNumericAggregateExprColumnTargets(binder, sources, arg)
			}
		}
		for _, order := range item.OrderBy {
			if order != nil {
				seedPreparedNumericAggregateExprColumnTargets(binder, sources, order.Expr)
			}
		}
		if item.WindowSpec != nil {
			for _, expr := range item.WindowSpec.PartitionBy {
				seedPreparedNumericAggregateExprColumnTargets(binder, sources, expr)
			}
			for _, order := range item.WindowSpec.OrderBy {
				if order != nil {
					seedPreparedNumericAggregateExprColumnTargets(binder, sources, order.Expr)
				}
			}
			if item.WindowSpec.Frame != nil {
				if item.WindowSpec.Frame.Start != nil {
					seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.WindowSpec.Frame.Start.Expr)
				}
				if item.WindowSpec.Frame.End != nil {
					seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.WindowSpec.Frame.End.Expr)
				}
			}
		}
	case *tree.BinaryExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Left)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Right)
	case *tree.ComparisonExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Left)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Right)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Escape)
	case *tree.AndExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Left)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Right)
	case *tree.XorExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Left)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Right)
	case *tree.OrExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Left)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Right)
	case *tree.NotExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsNullExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsNotNullExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsUnknownExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsNotUnknownExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsTrueExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsNotTrueExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsFalseExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.IsNotFalseExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.UnaryExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.ParenExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.CastExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.CollateExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.BitCastExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.Tuple:
		for _, expr := range item.Exprs {
			seedPreparedNumericAggregateExprColumnTargets(binder, sources, expr)
		}
	case *tree.RangeCond:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Left)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.From)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.To)
	case *tree.CaseExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
		for _, when := range item.Whens {
			if when == nil {
				continue
			}
			seedPreparedNumericAggregateExprColumnTargets(binder, sources, when.Cond)
			seedPreparedNumericAggregateExprColumnTargets(binder, sources, when.Val)
		}
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Else)
	case *tree.IntervalExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.DefaultVal:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.Expr)
	case *tree.SerialExtractExpr:
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.SerialExpr)
		seedPreparedNumericAggregateExprColumnTargets(binder, sources, item.IndexExpr)
	}
}

func numericProjectionExprTarget(
	builder *QueryBuilder,
	ctx *BindContext,
	expr tree.Expr,
	outer Type,
) (Type, bool) {
	if outer.Id == 0 {
		return Type{}, false
	}
	binder := NewProjectionBinder(builder, ctx, nil)
	if !isNumericProjectionContextRoot(binder, expr, outer) {
		return Type{}, false
	}
	scan, err := binder.numericAstTypesInternalWithHint(expr, 0, nil, &outer)
	if err != nil || scan.incompatible {
		return Type{}, false
	}
	return numericTypeFromAstScan(scan, &outer)
}

func isNumericProjectionContextRoot(binder *ProjectionBinder, expr tree.Expr, outer Type) bool {
	switch item := expr.(type) {
	case *tree.ParenExpr:
		return isNumericProjectionContextRoot(binder, item.Expr, outer)
	case *tree.CaseExpr:
		return true
	case *tree.FuncExpr:
		_, ok := numericFunctionResultArgs(numericAstFunctionName(item), len(item.Exprs))
		if ok {
			return true
		}
		_, ok = binder.resolveNumericFunctionContext(item, 0, nil, &outer)
		return ok
	default:
		return isNumericArithmeticRoot(expr)
	}
}

func seedNumericExprColumnTargets(
	binder *ProjectionBinder,
	sources []numericProjectionSourceInfo,
	expr tree.Expr,
	target Type,
) {
	switch item := expr.(type) {
	case *tree.ParenExpr:
		seedNumericExprColumnTargets(binder, sources, item.Expr, target)
	case *tree.BinaryExpr:
		if isNumericBinaryOp(item.Op) {
			seedNumericExprColumnTargets(binder, sources, item.Left, target)
			seedNumericExprColumnTargets(binder, sources, item.Right, target)
		}
	case *tree.UnaryExpr:
		if item.Op == tree.UNARY_PLUS || item.Op == tree.UNARY_MINUS {
			seedNumericExprColumnTargets(binder, sources, item.Expr, target)
		}
	case *tree.FuncExpr:
		indexes, ok := numericFunctionResultArgs(numericAstFunctionName(item), len(item.Exprs))
		if ok {
			for _, idx := range indexes {
				seedNumericExprColumnTargets(binder, sources, item.Exprs[idx], target)
			}
			return
		}
		context, ok := binder.resolveNumericFunctionContext(item, 0, nil, &target)
		if !ok {
			return
		}
		for idx, argType := range context.argTypes {
			if !context.dynamic[idx] || !makeTypeByPlan2Type(argType).IsNumeric() {
				continue
			}
			seedNumericExprColumnTargets(binder, sources, item.Exprs[idx], argType)
		}
	case *tree.CaseExpr:
		for _, when := range item.Whens {
			if when != nil {
				seedNumericExprColumnTargets(binder, sources, when.Val, target)
			}
		}
		if item.Else != nil {
			seedNumericExprColumnTargets(binder, sources, item.Else, target)
		}
	case *tree.UnresolvedName:
		if !item.Star {
			seedNumericColumnTarget(sources, item, target)
		}
	}
}

type numericProjectionStarRef struct {
	source int
	pos    int
}

type numericProjectionStarOutput struct {
	name string
	refs []numericProjectionStarRef
}

func numericProjectionStarOutputs(
	tableExpr tree.TableExpr,
	sources []numericProjectionSourceInfo,
	cursor *int,
) ([]numericProjectionStarOutput, bool) {
	switch expr := tableExpr.(type) {
	case *tree.JoinTableExpr:
		left, ok := numericProjectionStarOutputs(expr.Left, sources, cursor)
		if !ok {
			return nil, false
		}
		if expr.Right == nil {
			return left, true
		}
		right, ok := numericProjectionStarOutputs(expr.Right, sources, cursor)
		if !ok {
			return nil, false
		}
		using, ok := numericProjectionUsingColumns(expr, left, right)
		if !ok {
			return nil, false
		}
		if len(using) == 0 {
			return append(left, right...), true
		}
		merged := make([]numericProjectionStarOutput, 0, len(left)+len(right))
		usingSet := make(map[string]bool, len(using))
		for _, name := range using {
			leftPos, leftOK := uniqueNumericStarOutput(left, name)
			rightPos, rightOK := uniqueNumericStarOutput(right, name)
			if !leftOK || !rightOK {
				return nil, false
			}
			usingSet[name] = true
			refs := left[leftPos].refs
			switch expr.JoinType {
			case tree.JOIN_TYPE_RIGHT, tree.JOIN_TYPE_NATURAL_RIGHT:
				refs = right[rightPos].refs
			case tree.JOIN_TYPE_FULL, tree.JOIN_TYPE_NATURAL_FULL:
				refs = append(append([]numericProjectionStarRef(nil), refs...), right[rightPos].refs...)
			}
			merged = append(merged, numericProjectionStarOutput{name: name, refs: refs})
		}
		for _, output := range append(left, right...) {
			if !usingSet[output.name] {
				merged = append(merged, output)
			}
		}
		return merged, true
	case *tree.AliasedTableExpr:
		return numericProjectionStarOutputs(expr.Expr, sources, cursor)
	case *tree.ParenTableExpr:
		return numericProjectionStarOutputs(expr.Expr, sources, cursor)
	default:
		if *cursor >= len(sources) || !sources[*cursor].outputKnown {
			return nil, false
		}
		source := *cursor
		*cursor++
		outputs := make([]numericProjectionStarOutput, len(sources[source].outputNames))
		for pos, name := range sources[source].outputNames {
			outputs[pos] = numericProjectionStarOutput{
				name: name,
				refs: []numericProjectionStarRef{{source: source, pos: pos}},
			}
		}
		return outputs, true
	}
}

func numericProjectionUsingColumns(
	join *tree.JoinTableExpr,
	left []numericProjectionStarOutput,
	right []numericProjectionStarOutput,
) ([]string, bool) {
	if cond, ok := join.Cond.(*tree.UsingJoinCond); ok {
		columns := make([]string, len(cond.Cols))
		for i, col := range cond.Cols {
			columns[i] = sqlcompat.ToLower(string(col))
		}
		return columns, true
	}
	if join.JoinType != tree.JOIN_TYPE_NATURAL && join.JoinType != tree.JOIN_TYPE_NATURAL_LEFT &&
		join.JoinType != tree.JOIN_TYPE_NATURAL_RIGHT && join.JoinType != tree.JOIN_TYPE_NATURAL_FULL {
		return nil, true
	}
	columns := make([]string, 0)
	seen := make(map[string]bool)
	for _, output := range right {
		if output.name == "" || seen[output.name] {
			continue
		}
		if _, ok := uniqueNumericStarOutput(left, output.name); ok {
			columns = append(columns, output.name)
			seen[output.name] = true
		}
	}
	return columns, true
}

func uniqueNumericStarOutput(outputs []numericProjectionStarOutput, name string) (int, bool) {
	matched := -1
	for i, output := range outputs {
		if output.name != name {
			continue
		}
		if matched >= 0 {
			return -1, false
		}
		matched = i
	}
	return matched, matched >= 0
}

func sameNumericProjectionTarget(left, right Type) bool {
	return left.Id == right.Id && left.Width == right.Width && left.Scale == right.Scale
}

func mergeNumericProjectionTargets(left, right Type) (Type, bool) {
	resolved, ok := function.InferNumericParameterType(
		[]types.Type{makeTypeByPlan2Type(left), makeTypeByPlan2Type(right)}, nil,
	)
	if !ok {
		return Type{}, false
	}
	return makePlan2Type(&resolved), true
}

func storeNumericTableProjectionTargets(
	targetsByTable map[string][]Type,
	ambiguousByTable map[string][]bool,
	table string,
	targets []Type,
) bool {
	return storeNumericTableProjectionTargetsWithMerge(
		targetsByTable, ambiguousByTable, table, targets, false,
	)
}

func storeNumericTableProjectionTargetsWithMerge(
	targetsByTable map[string][]Type,
	ambiguousByTable map[string][]bool,
	table string,
	targets []Type,
	mergeCompatibleNumericTargets bool,
) bool {
	key := sqlcompat.ToLower(table)
	existing, ok := targetsByTable[key]
	if !ok {
		targetsByTable[key] = append([]Type(nil), targets...)
		ambiguousByTable[key] = make([]bool, len(targets))
		return true
	}
	if len(existing) != len(targets) {
		changed := existing != nil || ambiguousByTable[key] != nil
		targetsByTable[key] = nil
		ambiguousByTable[key] = nil
		return changed
	}
	ambiguous := ambiguousByTable[key]
	if len(ambiguous) != len(existing) {
		ambiguous = make([]bool, len(existing))
		ambiguousByTable[key] = ambiguous
	}
	changed := false
	for i := range existing {
		if ambiguous[i] {
			continue
		}
		if existing[i].Id == 0 {
			existing[i] = targets[i]
			if targets[i].Id != 0 {
				changed = true
			}
			continue
		}
		if targets[i].Id == 0 {
			continue
		}
		if sameNumericProjectionTarget(existing[i], targets[i]) {
			continue
		}
		if mergeCompatibleNumericTargets {
			if merged, ok := mergeNumericProjectionTargets(existing[i], targets[i]); ok {
				if !sameNumericProjectionTarget(existing[i], merged) {
					existing[i] = merged
					changed = true
				}
				continue
			}
		}
		existing[i] = Type{}
		ambiguous[i] = true
		changed = true
	}
	return changed
}

type numericProjectionSourceInfo struct {
	source                        *tree.Select
	sourceName                    string
	sourceSchema                  string
	alias                         string
	aliasCols                     tree.IdentifierList
	outputNames                   []string
	outputKnown                   bool
	targets                       []Type
	targetAmbiguous               []bool
	mergeCompatibleNumericTargets bool
}

func numericPhysicalTableVisibleCols(builder *QueryBuilder, source numericProjectionSourceInfo) []*plan.ColDef {
	if builder == nil {
		return nil
	}
	schema := source.sourceSchema
	if schema == "" {
		schema = builder.compCtx.DefaultDatabase()
	}
	_, tableDef, err := builder.compCtx.Resolve(schema, source.sourceName, nil)
	if err != nil || tableDef == nil {
		return nil
	}
	accountID, err := builder.compCtx.GetAccountId()
	if err != nil {
		return nil
	}
	isTenantClusterTable := accountID != catalog.System_Account && util.TableIsClusterTable(tableDef.TableType)
	cols := make([]*plan.ColDef, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col == nil || col.Hidden || catalog.ContainExternalHidenCol(col.Name) ||
			catalog.IsForeignQueryCol(col.Name, col.ColId) ||
			catalog.IsKafkaHiddenCol(col.Name, col.ColId) ||
			catalog.IsExternalErrorCol(col.Name, col.ColId) ||
			(isTenantClusterTable && util.IsClusterTableAttribute(col.Name)) {
			continue
		}
		cols = append(cols, col)
	}
	return cols
}

func numericPhysicalTableOutputNames(builder *QueryBuilder, source numericProjectionSourceInfo) []string {
	cols := numericPhysicalTableVisibleCols(builder, source)
	if cols == nil {
		return nil
	}
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = sqlcompat.ToLower(col.Name)
	}
	return names
}

func collectNumericProjectionSources(
	tableExpr tree.TableExpr,
	alias string,
	aliasCols tree.IdentifierList,
) []numericProjectionSourceInfo {
	switch expr := tableExpr.(type) {
	case *tree.JoinTableExpr:
		sources := collectNumericProjectionSources(expr.Left, alias, aliasCols)
		if expr.Right != nil {
			sources = append(sources, collectNumericProjectionSources(expr.Right, "", nil)...)
		}
		return sources
	case *tree.AliasedTableExpr:
		return collectNumericProjectionSources(expr.Expr, string(expr.As.Alias), expr.As.Cols)
	case *tree.ParenTableExpr:
		return collectNumericProjectionSources(expr.Expr, alias, aliasCols)
	case *tree.Select:
		return []numericProjectionSourceInfo{{source: expr, alias: alias, aliasCols: aliasCols}}
	case *tree.TableName:
		sourceName := string(expr.ObjectName)
		if alias == "" {
			alias = sourceName
		}
		return []numericProjectionSourceInfo{{
			sourceName: sourceName, sourceSchema: string(expr.SchemaName), alias: alias, aliasCols: aliasCols,
		}}
	default:
		return nil
	}
}

func resolveNumericProjectionSourceOutputs(
	builder *QueryBuilder,
	owner *tree.Select,
	ctx *BindContext,
	sources []numericProjectionSourceInfo,
	visiting map[*tree.Select]bool,
) {
	for i := range sources {
		if sources[i].source == nil && sources[i].sourceSchema == "" {
			sources[i].source, sources[i].aliasCols = numericProjectionCteSource(
				owner, ctx, sources[i].sourceName, sources[i].aliasCols,
			)
		}
		if sources[i].source == nil {
			if sources[i].sourceName != "" {
				sources[i].outputNames = numericPhysicalTableOutputNames(builder, sources[i])
				sources[i].outputKnown = sources[i].outputNames != nil
			}
			continue
		}
		sources[i].outputNames = numericProjectionOutputNames(builder, sources[i].source, ctx, visiting)
		sources[i].outputKnown = sources[i].outputNames != nil
		if len(sources[i].aliasCols) == 0 || !sources[i].outputKnown {
			continue
		}
		if len(sources[i].aliasCols) != len(sources[i].outputNames) {
			sources[i].outputNames = nil
			sources[i].outputKnown = false
			continue
		}
		sources[i].outputNames = make([]string, len(sources[i].aliasCols))
		for pos := range sources[i].aliasCols {
			sources[i].outputNames[pos] = sqlcompat.ToLower(string(sources[i].aliasCols[pos]))
		}
	}
}

func numericProjectionOutputNames(
	builder *QueryBuilder,
	source *tree.Select,
	ctx *BindContext,
	visiting map[*tree.Select]bool,
) []string {
	if visiting[source] {
		return nil
	}
	visiting[source] = true
	defer delete(visiting, source)
	return numericProjectionStatementOutputNames(builder, source, source.Select, ctx, visiting)
}

func numericProjectionStatementOutputNames(
	builder *QueryBuilder,
	owner *tree.Select,
	stmt tree.SelectStatement,
	ctx *BindContext,
	visiting map[*tree.Select]bool,
) []string {
	switch selectStmt := stmt.(type) {
	case *tree.ValuesClause:
		values := selectStmt
		if len(values.Rows) == 0 {
			return nil
		}
		width := len(values.Rows[0])
		for _, row := range values.Rows[1:] {
			if len(row) != width {
				return nil
			}
		}
		names := make([]string, width)
		for i := range names {
			names[i] = fmt.Sprintf("column_%d", i)
		}
		return names
	case *tree.ParenSelect:
		return numericProjectionOutputNames(builder, selectStmt.Select, ctx, visiting)
	case *tree.UnionClause:
		left := numericProjectionStatementOutputNames(builder, owner, selectStmt.Left, ctx, visiting)
		right := numericProjectionStatementOutputNames(builder, owner, selectStmt.Right, ctx, visiting)
		if left == nil || right == nil || len(left) != len(right) {
			return nil
		}
		return left
	case *tree.SelectClause:
		clause := selectStmt
		var sources []numericProjectionSourceInfo
		if clause.From != nil && len(clause.From.Tables) == 1 {
			sources = collectNumericProjectionSources(clause.From.Tables[0], "", nil)
			resolveNumericProjectionSourceOutputs(builder, owner, ctx, sources, visiting)
		}
		names := make([]string, 0, len(clause.Exprs))
		for _, expr := range clause.Exprs {
			if expr.As != nil && !expr.As.Empty() {
				names = append(names, sqlcompat.ToLower(expr.As.Origin()))
				continue
			}
			switch item := expr.Expr.(type) {
			case tree.UnqualifiedStar:
				if clause.From == nil || len(clause.From.Tables) != 1 {
					return nil
				}
				cursor := 0
				outputs, ok := numericProjectionStarOutputs(clause.From.Tables[0], sources, &cursor)
				if !ok || cursor != len(sources) {
					return nil
				}
				for _, output := range outputs {
					names = append(names, output.name)
				}
			case *tree.UnresolvedName:
				if item.Star {
					sourceIdx := uniqueNumericStarSource(sources, item.ColName())
					if sourceIdx < 0 {
						return nil
					}
					names = append(names, sources[sourceIdx].outputNames...)
				} else {
					names = append(names, sqlcompat.ToLower(item.ColName()))
				}
			default:
				names = append(names, "")
			}
		}
		return names
	default:
		return nil
	}
}

func numericProjectionCteSource(
	stmt *tree.Select,
	ctx *BindContext,
	table string,
	existingCols tree.IdentifierList,
) (*tree.Select, tree.IdentifierList) {
	var cte *tree.CTE
	if stmt.With != nil {
		for _, candidate := range stmt.With.CTEs {
			if sqlcompat.EqualFold(string(candidate.Name.Alias), table) {
				cte = candidate
				break
			}
		}
	}
	if cte == nil && ctx != nil {
		cte = ctx.numericCteByName[sqlcompat.ToLower(table)]
	}
	if cte == nil && ctx != nil {
		if ref := ctx.findCTE(table); ref != nil {
			cte = ref.ast
		}
	}
	if cte == nil {
		return nil, existingCols
	}
	if len(existingCols) == 0 {
		existingCols = cte.Name.Cols
	}
	switch source := cte.Stmt.(type) {
	case *tree.Select:
		return source, existingCols
	case *tree.ParenSelect:
		return source.Select, existingCols
	default:
		return nil, existingCols
	}
}

func registerNumericCteDefinitions(stmt *tree.Select, ctx *BindContext) {
	if stmt.With == nil {
		return
	}
	definitions := make(map[string]*tree.CTE, len(ctx.numericCteByName)+len(stmt.With.CTEs))
	for name, cte := range ctx.numericCteByName {
		definitions[name] = cte
	}
	for _, cte := range stmt.With.CTEs {
		definitions[sqlcompat.ToLower(string(cte.Name.Alias))] = cte
	}
	ctx.numericCteByName = definitions
}

func seedNumericCteProjectionTypes(builder *QueryBuilder, ctx *BindContext) {
	if len(ctx.numericCteByName) == 0 || len(ctx.numericTableProjectionTypes) == 0 {
		return
	}
	queue := make([]string, 0, len(ctx.numericCteByName))
	pending := make(map[string]bool, len(ctx.numericCteByName))
	for name := range ctx.numericCteByName {
		if len(ctx.numericTableProjectionTypes[name]) > 0 {
			queue = append(queue, name)
			pending[name] = true
		}
	}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		pending[name] = false
		cte := ctx.numericCteByName[name]
		targets := ctx.numericTableProjectionTypes[name]
		if cte == nil || len(targets) == 0 {
			continue
		}
		var source *tree.Select
		switch stmt := cte.Stmt.(type) {
		case *tree.Select:
			source = stmt
		case *tree.ParenSelect:
			source = stmt.Select
		}
		if source == nil {
			continue
		}
		subCtx := &BindContext{
			numericProjectionTypes:          targets,
			numericTableProjectionTypes:     ctx.numericTableProjectionTypes,
			numericTableProjectionAmbiguous: ctx.numericTableProjectionAmbiguous,
			numericCteByName:                ctx.numericCteByName,
		}
		for _, changed := range seedNumericTableProjectionTypes(builder, source, subCtx) {
			if ctx.numericCteByName[changed] != nil && !pending[changed] {
				queue = append(queue, changed)
				pending[changed] = true
			}
		}
	}
}

func uniqueNumericStarSource(sources []numericProjectionSourceInfo, qualifier string) int {
	matched := -1
	for i := range sources {
		if !sources[i].outputKnown {
			continue
		}
		if qualifier != "" && !sqlcompat.EqualFold(qualifier, sources[i].alias) {
			continue
		}
		if matched >= 0 {
			return -1
		}
		matched = i
	}
	return matched
}

func seedNumericStarTargets(source *numericProjectionSourceInfo, targets []Type, targetPos int) int {
	for pos := range source.outputNames {
		if targetPos >= len(targets) {
			return targetPos
		}
		if pos < len(source.targets) {
			seedNumericSourceTarget(source, pos, targets[targetPos])
		}
		targetPos++
	}
	return targetPos
}

func seedNumericColumnTarget(sources []numericProjectionSourceInfo, name *tree.UnresolvedName, target Type) {
	if target.Id == 0 {
		return
	}
	matchedSource, matchedPos := -1, -1
	for i := range sources {
		if qualifier := name.TblName(); qualifier != "" && !sqlcompat.EqualFold(qualifier, sources[i].alias) {
			continue
		}
		for pos, outputName := range sources[i].outputNames {
			if !SameColumnName(outputName, name.ColName()) {
				continue
			}
			if matchedSource >= 0 {
				return
			}
			matchedSource, matchedPos = i, pos
		}
	}
	if matchedSource >= 0 && matchedPos < len(sources[matchedSource].targets) {
		seedNumericSourceTarget(&sources[matchedSource], matchedPos, target)
	}
}

func seedNumericSourceTarget(source *numericProjectionSourceInfo, pos int, target Type) {
	if target.Id == 0 || pos < 0 || pos >= len(source.targets) ||
		pos >= len(source.targetAmbiguous) || source.targetAmbiguous[pos] {
		return
	}
	existing := source.targets[pos]
	if existing.Id == 0 {
		source.targets[pos] = target
		return
	}
	if sameNumericProjectionTarget(existing, target) {
		return
	}
	if source.mergeCompatibleNumericTargets {
		if merged, ok := mergeNumericProjectionTargets(existing, target); ok {
			source.targets[pos] = merged
			return
		}
	}
	source.targets[pos] = Type{}
	source.targetAmbiguous[pos] = true
}

func hasNumericProjectionTarget(targets []Type) bool {
	for _, target := range targets {
		if target.Id != 0 {
			return true
		}
	}
	return false
}

func rewriteRollupWindowSelect(
	selectClause *tree.SelectClause,
	astOrderBy tree.OrderBy,
	astLimit *tree.Limit,
	astRankOption *tree.RankOption,
) (*tree.Select, bool) {
	return rewriteRollupWindowSelectWithContext(context.TODO(), selectClause, astOrderBy, astLimit, astRankOption)
}

func rewriteRollupWindowSelectWithContext(
	ctx context.Context,
	selectClause *tree.SelectClause,
	astOrderBy tree.OrderBy,
	astLimit *tree.Limit,
	astRankOption *tree.RankOption,
) (*tree.Select, bool) {
	if selectClause == nil {
		return nil, false
	}

	hasWindow := false
	for _, selectExpr := range selectClause.Exprs {
		hasWindow = hasWindow || rollupWindowExprContainsWindow(selectExpr.Expr)
	}
	for _, order := range astOrderBy {
		hasWindow = hasWindow || rollupWindowExprContainsWindow(order.Expr)
	}
	if selectClause.Having != nil {
		hasWindow = hasWindow || rollupWindowExprContainsWindow(selectClause.Having.Expr)
	}
	if !hasWindow {
		return nil, false
	}
	if selectClause.GroupBy == nil || selectClause.GroupBy.Apart ||
		len(selectClause.GroupBy.GroupByExprsList) <= 1 ||
		selectClause.Distinct ||
		(selectClause.Having != nil && rollupWindowExprContainsWindow(selectClause.Having.Expr)) {
		return nil, true
	}

	rewriteState := newRollupWindowRewriteState(selectClause.Exprs)
	rewriteState.ctx = ctx
	outerExprs, ok := buildRollupWindowSelectExprs(selectClause.Exprs, rewriteState)
	if !ok {
		return nil, true
	}
	var rewrittenHaving *tree.Where
	if selectClause.Having != nil {
		// Keep HAVING in the original FROM scope so AliasAfterColumn can resolve
		// source columns (including ambiguity) before SELECT aliases. Hidden
		// projections retain the original non-window aliases for the fallback.
		rewriteState.addHavingAliasExprs(selectClause.Exprs)
		nextHaving := *selectClause.Having
		nextHaving.RollupHaving = true
		rewrittenHaving = &nextHaving
	}
	rewrittenOrderBy, ok := rewriteRollupWindowOrderByWithNameAliases(astOrderBy, rewriteState, rewriteState.outputAliases)
	if !ok {
		return nil, true
	}
	if len(rewriteState.innerExprs) == 0 {
		_, ok = rewriteState.ensureInnerExpr(tree.NewNumVal(int64(1), "1", false, tree.P_int64))
		if !ok {
			return nil, true
		}
	}

	groupingCount := len(selectClause.GroupBy.GroupByExprsList)
	selectStmts := make([]*tree.SelectClause, groupingCount)
	for i, list := range selectClause.GroupBy.GroupByExprsList {
		selectStmts[i] = &tree.SelectClause{
			Exprs:                append(tree.SelectExprs(nil), rewriteState.innerExprs...),
			From:                 selectClause.From,
			Where:                selectClause.Where,
			Windows:              selectClause.Windows,
			SkipWindowCountCheck: true,
			GroupBy: &tree.GroupByClause{
				GroupByExprsList: selectClause.GroupBy.GroupByExprsList,
				GroupingSet:      list,
				Apart:            true,
				Cube:             false,
				Rollup:           false,
			},
			Having: rewrittenHaving,
			Option: selectClause.Option,
		}
	}

	leftClause := &tree.UnionClause{Type: tree.UNION, Left: selectStmts[0], Right: selectStmts[1], All: true}
	for i, stmt := range selectStmts {
		if i == 0 || i == 1 {
			continue
		}
		leftClause = &tree.UnionClause{Type: tree.UNION, Left: leftClause, Right: stmt, All: true}
	}

	derived := &tree.Select{Select: leftClause}
	return &tree.Select{
		Select: &tree.SelectClause{
			Distinct:             selectClause.Distinct,
			Exprs:                outerExprs,
			SkipWindowCountCheck: true,
			From: &tree.From{
				Tables: tree.TableExprs{
					&tree.AliasedTableExpr{
						Expr: tree.NewParenTableExpr(derived),
						As: tree.AliasClause{
							Alias: tree.Identifier("__mo_rollup_window"),
						},
					},
				},
			},
		},
		OrderBy:    rewrittenOrderBy,
		Limit:      astLimit,
		RankOption: astRankOption,
	}, true
}

const rollupWindowInternalAliasPrefix = "__mo_rollup_window_col_"

type rollupWindowRewriteState struct {
	ctx               context.Context
	innerExprs        tree.SelectExprs
	exprAliases       map[tree.Expr]string
	outputAliases     map[string]string
	activeNameAliases map[string]string
	usedAliases       map[string]struct{}
	nextAlias         int
}

func newRollupWindowRewriteState(selectExprs tree.SelectExprs) *rollupWindowRewriteState {
	state := &rollupWindowRewriteState{
		innerExprs:    make(tree.SelectExprs, 0, len(selectExprs)),
		exprAliases:   make(map[tree.Expr]string),
		outputAliases: make(map[string]string),
		usedAliases:   make(map[string]struct{}),
	}
	for _, selectExpr := range selectExprs {
		if selectExpr.As != nil && !selectExpr.As.Empty() {
			alias := selectExpr.As.Origin()
			key := sqlcompat.ToLower(alias)
			state.usedAliases[key] = struct{}{}
			if _, exists := state.outputAliases[key]; !exists {
				state.outputAliases[key] = alias
			}
		}
		if colName, ok := rollupWindowBareColumnName(selectExpr.Expr); ok {
			state.usedAliases[sqlcompat.ToLower(colName)] = struct{}{}
		}
	}
	return state
}

func (state *rollupWindowRewriteState) addHavingAliasExprs(selectExprs tree.SelectExprs) {
	for _, selectExpr := range selectExprs {
		if selectExpr.As == nil || selectExpr.As.Empty() || rollupWindowExprContainsWindow(selectExpr.Expr) {
			continue
		}
		state.innerExprs = append(state.innerExprs, tree.SelectExpr{
			Expr: selectExpr.Expr,
			As:   selectExpr.As,
		})
	}
}

func (state *rollupWindowRewriteState) newInternalAlias() string {
	for {
		alias := fmt.Sprintf("%s%d", rollupWindowInternalAliasPrefix, state.nextAlias)
		state.nextAlias++
		key := sqlcompat.ToLower(alias)
		if _, exists := state.usedAliases[key]; exists {
			continue
		}
		state.usedAliases[key] = struct{}{}
		return alias
	}
}

func (state *rollupWindowRewriteState) ensureInnerExpr(expr tree.Expr) (string, bool) {
	if rollupWindowExprIsStar(expr) {
		return "", false
	}
	if alias, ok := state.lookupExprAlias(expr); ok {
		return alias, true
	}

	alias := state.newInternalAlias()
	state.innerExprs = append(state.innerExprs, tree.SelectExpr{
		Expr: expr,
		As:   tree.NewCStr(alias, 1),
	})
	state.addExprAlias(expr, alias)
	return alias, true
}

func (state *rollupWindowRewriteState) addExprAlias(expr tree.Expr, alias string) {
	// Reuse only the exact AST occurrence. Structural keys such as the SQL
	// text would incorrectly merge independent volatile calls like rand().
	if exprType := reflect.TypeOf(expr); exprType != nil && exprType.Comparable() {
		state.exprAliases[expr] = alias
	}
}

func (state *rollupWindowRewriteState) lookupExprAlias(expr tree.Expr) (string, bool) {
	if state.activeNameAliases != nil {
		if unresolvedName, ok := expr.(*tree.UnresolvedName); ok && !unresolvedName.Star && unresolvedName.NumParts == 1 {
			if alias, exists := state.activeNameAliases[sqlcompat.ToLower(unresolvedName.ColNameOrigin())]; exists {
				return alias, true
			}
		}
	}
	if exprType := reflect.TypeOf(expr); exprType == nil || !exprType.Comparable() {
		return "", false
	}
	alias, ok := state.exprAliases[expr]
	return alias, ok
}

func buildRollupWindowSelectExprs(selectExprs tree.SelectExprs, state *rollupWindowRewriteState) (tree.SelectExprs, bool) {
	if len(selectExprs) == 0 {
		return nil, false
	}

	outerExprs := make(tree.SelectExprs, 0, len(selectExprs))
	aliasesByIndex := make([]string, len(selectExprs))
	for i, selectExpr := range selectExprs {
		if rollupWindowExprContainsWindow(selectExpr.Expr) {
			continue
		}

		alias, ok := state.ensureInnerExpr(selectExpr.Expr)
		if !ok {
			return nil, false
		}
		aliasesByIndex[i] = alias
	}

	for i, selectExpr := range selectExprs {
		if rollupWindowExprContainsWindow(selectExpr.Expr) {
			rewrittenExpr, ok := rewriteRollupWindowExpr(selectExpr.Expr, state)
			if !ok {
				return nil, false
			}
			outerExprs = append(outerExprs, tree.SelectExpr{
				Expr: rewrittenExpr,
				As:   rollupWindowOutputAlias(selectExpr),
			})
			continue
		}

		outerExprs = append(outerExprs, tree.SelectExpr{
			Expr: tree.NewUnresolvedColName(aliasesByIndex[i]),
			As:   rollupWindowOutputAlias(selectExpr),
		})
	}

	return outerExprs, true
}

func rollupWindowOutputAlias(selectExpr tree.SelectExpr) *tree.CStr {
	if selectExpr.As != nil && !selectExpr.As.Empty() {
		return selectExpr.As
	}
	if colName, ok := rollupWindowBareColumnName(selectExpr.Expr); ok {
		return tree.NewCStr(colName, 1)
	}
	expr := selectExpr.Expr
	if selectExpr.DisplayExpr != nil {
		expr = selectExpr.DisplayExpr
	}
	for {
		parenExpr, ok := expr.(*tree.ParenExpr)
		if !ok {
			break
		}
		expr = parenExpr.Expr
	}
	if heading, ok := nameConstHeading(expr); ok {
		return tree.NewCStr(heading, 1)
	}
	return tree.NewCStr(tree.String(expr, dialect.MYSQL), 1)
}

func rollupWindowBareColumnName(expr tree.Expr) (string, bool) {
	unresolvedName, ok := expr.(*tree.UnresolvedName)
	if !ok || unresolvedName.Star || unresolvedName.NumParts == 0 {
		return "", false
	}
	return unresolvedName.ColNameOrigin(), true
}

func rollupWindowExprIsStar(expr tree.Expr) bool {
	switch e := expr.(type) {
	case *tree.UnresolvedName:
		return e.Star
	case tree.UnqualifiedStar:
		return true
	default:
		return false
	}
}

func rewriteRollupWindowExpr(expr tree.Expr, state *rollupWindowRewriteState) (tree.Expr, bool) {
	if funcExpr, ok := expr.(*tree.FuncExpr); ok && funcExpr.WindowSpec != nil && state.activeNameAliases != nil {
		return rewriteRollupWindowExprWithNameAliases(expr, state, nil)
	}
	if alias, ok := state.lookupExprAlias(expr); ok {
		return tree.NewUnresolvedColName(alias), true
	}

	switch e := expr.(type) {
	case *tree.FuncExpr:
		if requiresGrouping(e) {
			if rollupWindowExprContainsWindow(e) {
				return nil, false
			}
			alias, ok := state.ensureInnerExpr(e)
			if !ok {
				return nil, false
			}
			return tree.NewUnresolvedColName(alias), true
		}
		next := *e
		if len(e.Exprs) > 0 {
			exprs, ok := rewriteRollupWindowExprs(e.Exprs, state)
			if !ok {
				return nil, false
			}
			next.Exprs = exprs
		}
		if len(e.OrderBy) > 0 {
			orderBy, ok := rewriteRollupWindowOrderBy(e.OrderBy, state)
			if !ok {
				return nil, false
			}
			next.OrderBy = orderBy
		}
		if e.WindowSpec != nil {
			windowSpec, ok := rewriteRollupWindowSpec(e.WindowSpec, state)
			if !ok {
				return nil, false
			}
			next.WindowSpec = windowSpec
		}
		recordJSONMergeClone(state.ctx, e, &next)
		return &next, true
	case *tree.BinaryExpr:
		left, ok := rewriteRollupWindowExpr(e.Left, state)
		if !ok {
			return nil, false
		}
		right, ok := rewriteRollupWindowExpr(e.Right, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Left = left
		next.Right = right
		return &next, true
	case *tree.UnaryExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.ComparisonExpr:
		next := *e
		if e.Left != nil {
			left, ok := rewriteRollupWindowExpr(e.Left, state)
			if !ok {
				return nil, false
			}
			next.Left = left
		}
		if e.Right != nil {
			right, ok := rewriteRollupWindowExpr(e.Right, state)
			if !ok {
				return nil, false
			}
			next.Right = right
		}
		if e.Escape != nil {
			escape, ok := rewriteRollupWindowExpr(e.Escape, state)
			if !ok {
				return nil, false
			}
			next.Escape = escape
		}
		return &next, true
	case *tree.AndExpr:
		left, ok := rewriteRollupWindowExpr(e.Left, state)
		if !ok {
			return nil, false
		}
		right, ok := rewriteRollupWindowExpr(e.Right, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Left = left
		next.Right = right
		return &next, true
	case *tree.XorExpr:
		left, ok := rewriteRollupWindowExpr(e.Left, state)
		if !ok {
			return nil, false
		}
		right, ok := rewriteRollupWindowExpr(e.Right, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Left = left
		next.Right = right
		return &next, true
	case *tree.OrExpr:
		left, ok := rewriteRollupWindowExpr(e.Left, state)
		if !ok {
			return nil, false
		}
		right, ok := rewriteRollupWindowExpr(e.Right, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Left = left
		next.Right = right
		return &next, true
	case *tree.NotExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.ParenExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.CastExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.CollateExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.Tuple:
		exprs, ok := rewriteRollupWindowExprs(e.Exprs, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Exprs = exprs
		return &next, true
	case *tree.CaseExpr:
		next := *e
		if e.Expr != nil {
			caseExpr, ok := rewriteRollupWindowExpr(e.Expr, state)
			if !ok {
				return nil, false
			}
			next.Expr = caseExpr
		}
		if len(e.Whens) > 0 {
			next.Whens = make([]*tree.When, len(e.Whens))
			for i, when := range e.Whens {
				cond, ok := rewriteRollupWindowExpr(when.Cond, state)
				if !ok {
					return nil, false
				}
				val, ok := rewriteRollupWindowExpr(when.Val, state)
				if !ok {
					return nil, false
				}
				next.Whens[i] = &tree.When{Cond: cond, Val: val}
			}
		}
		if e.Else != nil {
			elseExpr, ok := rewriteRollupWindowExpr(e.Else, state)
			if !ok {
				return nil, false
			}
			next.Else = elseExpr
		}
		return &next, true
	case *tree.NumVal, *tree.StrVal, *tree.TimeUnitExpr, *tree.ParamExpr, *tree.VarExpr:
		return expr, true
	case *tree.UnresolvedName:
		if e.Star {
			return expr, true
		}
		alias, ok := state.ensureInnerExpr(expr)
		if !ok {
			return nil, false
		}
		return tree.NewUnresolvedColName(alias), true
	case tree.UnqualifiedStar:
		return expr, true
	default:
		if rollupWindowExprContainsWindow(expr) {
			return nil, false
		}
		alias, ok := state.ensureInnerExpr(expr)
		if !ok {
			return nil, false
		}
		return tree.NewUnresolvedColName(alias), true
	}
}

func rewriteRollupWindowExprWithNameAliases(
	expr tree.Expr,
	state *rollupWindowRewriteState,
	aliases map[string]string,
) (tree.Expr, bool) {
	previousAliases := state.activeNameAliases
	state.activeNameAliases = aliases
	rewritten, ok := rewriteRollupWindowExpr(expr, state)
	state.activeNameAliases = previousAliases
	return rewritten, ok
}

func requiresGrouping(expr *tree.FuncExpr) bool {
	if expr.WindowSpec != nil {
		return false
	}
	funcRef, ok := expr.Func.FunctionReference.(*tree.UnresolvedName)
	if !ok {
		return true
	}
	funcName := funcRef.ColName()
	return function.GetFunctionIsAggregateByName(funcName) || strings.EqualFold(funcName, "grouping")
}

func rewriteRollupWindowExprs(exprs tree.Exprs, state *rollupWindowRewriteState) (tree.Exprs, bool) {
	if len(exprs) == 0 {
		return nil, true
	}

	rewrittenExprs := make(tree.Exprs, len(exprs))
	for i, expr := range exprs {
		rewrittenExpr, ok := rewriteRollupWindowExpr(expr, state)
		if !ok {
			return nil, false
		}
		rewrittenExprs[i] = rewrittenExpr
	}
	return rewrittenExprs, true
}

func rewriteRollupWindowSpec(windowSpec *tree.WindowSpec, state *rollupWindowRewriteState) (*tree.WindowSpec, bool) {
	next := *windowSpec
	if len(windowSpec.PartitionBy) > 0 {
		partitionBy, ok := rewriteRollupWindowExprs(windowSpec.PartitionBy, state)
		if !ok {
			return nil, false
		}
		next.PartitionBy = partitionBy
	}
	if len(windowSpec.OrderBy) > 0 {
		orderBy, ok := rewriteRollupWindowOrderBy(windowSpec.OrderBy, state)
		if !ok {
			return nil, false
		}
		next.OrderBy = orderBy
	}
	if windowSpec.Frame != nil {
		frame, ok := rewriteRollupWindowFrame(windowSpec.Frame, state)
		if !ok {
			return nil, false
		}
		next.Frame = frame
	}
	return &next, true
}

func rewriteRollupWindowFrame(frame *tree.FrameClause, state *rollupWindowRewriteState) (*tree.FrameClause, bool) {
	next := *frame
	if frame.Start != nil {
		start, ok := rewriteRollupWindowFrameBound(frame.Start, state)
		if !ok {
			return nil, false
		}
		next.Start = start
	}
	if frame.End != nil {
		end, ok := rewriteRollupWindowFrameBound(frame.End, state)
		if !ok {
			return nil, false
		}
		next.End = end
	}
	return &next, true
}

func rewriteRollupWindowFrameBound(bound *tree.FrameBound, state *rollupWindowRewriteState) (*tree.FrameBound, bool) {
	next := *bound
	if bound.Expr != nil {
		expr, ok := rewriteRollupWindowExpr(bound.Expr, state)
		if !ok {
			return nil, false
		}
		next.Expr = expr
	}
	return &next, true
}

func rewriteRollupWindowOrderBy(orderBy tree.OrderBy, state *rollupWindowRewriteState) (tree.OrderBy, bool) {
	if len(orderBy) == 0 {
		return nil, true
	}

	rewrittenOrderBy := make(tree.OrderBy, len(orderBy))
	for i, order := range orderBy {
		expr, ok := rewriteRollupWindowExpr(order.Expr, state)
		if !ok {
			return nil, false
		}
		next := *order
		next.Expr = expr
		rewrittenOrderBy[i] = &next
	}
	return rewrittenOrderBy, true
}

func rewriteRollupWindowOrderByWithNameAliases(
	orderBy tree.OrderBy,
	state *rollupWindowRewriteState,
	aliases map[string]string,
) (tree.OrderBy, bool) {
	previousAliases := state.activeNameAliases
	state.activeNameAliases = aliases
	rewritten, ok := rewriteRollupWindowOrderBy(orderBy, state)
	state.activeNameAliases = previousAliases
	return rewritten, ok
}

func rollupWindowExprContainsWindow(expr tree.Expr) bool {
	switch e := expr.(type) {
	case *tree.FuncExpr:
		if e.WindowSpec != nil {
			return true
		}
		for _, child := range e.Exprs {
			if rollupWindowExprContainsWindow(child) {
				return true
			}
		}
		for _, order := range e.OrderBy {
			if rollupWindowExprContainsWindow(order.Expr) {
				return true
			}
		}
	case *tree.BinaryExpr:
		return rollupWindowExprContainsWindow(e.Left) || rollupWindowExprContainsWindow(e.Right)
	case *tree.UnaryExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.ComparisonExpr:
		return rollupWindowExprContainsWindow(e.Left) ||
			rollupWindowExprContainsWindow(e.Right) ||
			rollupWindowExprContainsWindow(e.Escape)
	case *tree.AndExpr:
		return rollupWindowExprContainsWindow(e.Left) || rollupWindowExprContainsWindow(e.Right)
	case *tree.XorExpr:
		return rollupWindowExprContainsWindow(e.Left) || rollupWindowExprContainsWindow(e.Right)
	case *tree.OrExpr:
		return rollupWindowExprContainsWindow(e.Left) || rollupWindowExprContainsWindow(e.Right)
	case *tree.NotExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsNullExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsNotNullExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsUnknownExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsNotUnknownExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsTrueExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsNotTrueExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsFalseExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.IsNotFalseExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.ExprList:
		for _, child := range e.Exprs {
			if rollupWindowExprContainsWindow(child) {
				return true
			}
		}
	case *tree.ParenExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.CastExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.CollateExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.BitCastExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.SerialExtractExpr:
		return rollupWindowExprContainsWindow(e.SerialExpr) || rollupWindowExprContainsWindow(e.IndexExpr)
	case *tree.Tuple:
		for _, child := range e.Exprs {
			if rollupWindowExprContainsWindow(child) {
				return true
			}
		}
	case *tree.RangeCond:
		return rollupWindowExprContainsWindow(e.Left) ||
			rollupWindowExprContainsWindow(e.From) ||
			rollupWindowExprContainsWindow(e.To)
	case *tree.CaseExpr:
		if rollupWindowExprContainsWindow(e.Expr) || rollupWindowExprContainsWindow(e.Else) {
			return true
		}
		for _, when := range e.Whens {
			if rollupWindowExprContainsWindow(when.Cond) || rollupWindowExprContainsWindow(when.Val) {
				return true
			}
		}
	case *tree.IntervalExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.DefaultVal:
		return rollupWindowExprContainsWindow(e.Expr)
	case *tree.VarExpr:
		return rollupWindowExprContainsWindow(e.Expr)
	}
	return false
}

func (builder *QueryBuilder) bindSelectClause(
	ctx *BindContext,
	clause *tree.SelectClause,
	astLimit *tree.Limit,
	astTimeWindow *tree.TimeWindow,
	helpFunc *helpFunc,
	selectLockMode lockpb.LockMode,
	isRoot bool,
) (
	nodeID int32,
	selectList tree.SelectExprs,
	lockNode *plan.Node,
	notCacheable bool,
	boundTimeWindowGroupBy *plan.Expr,
	havingBinder *HavingBinder,
	boundHavingList []*plan.Expr,
	err error,
) {
	if clause.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0 {
		builder.sqlCalcFoundRows = true
	}
	if ctx.bindingRecurStmt() && clause.Distinct {
		err = moerr.NewParseError(builder.GetContext(), "not support DISTINCT in recursive cte")
		return
	}

	// SQL_CALC_FOUND_ROWS needs a real table scan even for SELECT * LIMIT 0.
	// A columns-only descriptor lacks the relation identity used by the reader.
	if !builder.sqlCalcFoundRows && !builder.isForUpdate && len(clause.Exprs) == 1 {
		switch clause.Exprs[0].Expr.(type) {
		case tree.UnqualifiedStar:
			if astLimit != nil && astLimit.Count != nil {
				var limitExpr *plan.Expr
				limitBinder := NewLimitBinder(builder, ctx, false)
				if limitExpr, err = limitBinder.BindExpr(astLimit.Count, 0, true); err != nil {
					return
				}

				if cExpr, ok := limitExpr.Expr.(*plan.Expr_Lit); ok {
					if c, ok := cExpr.Lit.Value.(*plan.Literal_U64Val); ok {
						if c.U64Val == 0 {
							builder.isSkipResolveTableDef = true
						}
					}
				}
			}
		}
	}

	// build FROM clause
	ctx.fullGroupByInputReady = false
	ctx.fullGroupByProof = nil
	if nodeID, err = builder.buildFrom(clause.From.Tables, ctx, isRoot); err != nil {
		return
	}
	if sourceID := clause.InternalIndexBackfillSourceID; sourceID != 0 {
		if len(ctx.bindings) != 1 || ctx.bindings[0] == nil || ctx.bindings[0].tableID != sourceID {
			err = moerr.NewInternalError(builder.GetContext(), "index backfill source does not match its table binding")
			return
		}
		ctx.bindings[0].indexBackfillRaw = true
	}

	if builder.queryPublication != nil {
		builder.queryPublication.markNullableScans(builder.qry, nodeID, false)
	}
	ctx.binder = NewWhereBinder(builder, ctx)
	// unfold stars and generate headings
	if selectList, err = appendSelectList(builder, ctx, selectList, clause.Exprs...); err != nil {
		return
	}
	if builder.queryPublication != nil {
		builder.queryPublication.selectList = slices.Clone(selectList)
	}
	if len(selectList) == 0 {
		err = moerr.NewParseError(builder.GetContext(), "No tables used")
		return
	}

	// rewrite right join to left join
	builder.rewriteRightJoinToLeftJoin(nodeID)
	if clause.Where != nil {
		var boundFilterList []*plan.Expr
		allowDeepNotExists := ctx.allowDeepNotExists && isRoot && ctx.parent == nil && builder.qry.StmtType == plan.Query_SELECT &&
			!builder.isForUpdate && builder.showMetadata == nil && ctx.publishedView == nil &&
			clause.InternalIndexBackfillSourceID == 0 && builder.udfExpansionDepth == 0
		if nodeID, boundFilterList, notCacheable, err = builder.bindWhere(ctx, clause.Where, nodeID, allowDeepNotExists); err != nil {
			return
		}

		nodeID = builder.appendWhereNode(ctx, nodeID, boundFilterList, notCacheable)
	}
	ctx.fullGroupByInputNode = nodeID

	// Lock_OP must sit above WHERE/subquery rewrites so that EXISTS/IN/scalar
	// subqueries (which get flattened into SEMI/ANTI joins on top of the FROM
	// tree) restrict the row set the lock observes -- otherwise rows that the
	// final result set filters out would still get locked.
	if builder.isForUpdate {
		if queryPublicationBelow(builder.qry, nodeID) {
			err = moerr.NewNotSupported(builder.GetContext(), "locking reads of a query publication")
			return
		}
		lockTargets := builder.collectLockTargets(nodeID, ctx, selectLockMode)
		if len(lockTargets) > 0 {
			lockNode = &Node{
				NodeType:    plan.Node_LOCK_OP,
				Children:    []int32{nodeID},
				TableDef:    builder.qry.Nodes[nodeID].GetTableDef(),
				LockTargets: lockTargets,
				BindingTags: []int32{builder.genNewBindTag()},
			}

			if astLimit == nil {
				nodeID = builder.appendNode(lockNode, ctx)
			}
		}
	}

	// Preprocess aliases
	for i := range selectList {
		_, columnLike := bareUnresolvedName(selectList[i].Expr)
		if selectList[i].Expr, err = ctx.qualifyColumnNames(selectList[i].Expr, NoAlias); err != nil {
			return
		}

		builder.nameByColRef[[2]int32{ctx.projectTag, int32(i)}] = tree.String(selectList[i].Expr, dialect.MYSQL)

		if selectList[i].As != nil && !selectList[i].As.Empty() {
			ctx.aliasMap[selectList[i].As.Compare()] = &aliasItem{
				idx:     int32(i),
				astExpr: selectList[i].Expr,
			}
			ctx.aliasFrequency[selectList[i].As.Compare()]++
		}

		field := SelectField{ast: selectList[i].Expr, pos: int32(i)}
		if columnLike {
			key := windowExprAstKey(selectList[i].Expr)
			if _, exists := ctx.projectColByAst[key]; !exists {
				ctx.projectColByAst[key] = int32(i)
			}
		}

		if selectList[i].As != nil && !selectList[i].As.Empty() {
			field.aliasName = selectList[i].As.Compare()
		}
		ctx.projectByAst = append(ctx.projectByAst, field)
	}

	// bind GROUP BY clause
	if clause.GroupBy != nil || astTimeWindow != nil {
		if boundTimeWindowGroupBy, err = builder.bindGroupBy(ctx, clause.GroupBy, selectList, astTimeWindow, helpFunc); err != nil {
			return
		}
	}

	// bind HAVING clause
	ctx.fullGroupByInputReady = true
	havingBinder = NewHavingBinder(builder, ctx)
	if clause.Having != nil {
		if alias, collations := rowHavingAlias(ctx, clause, selectList, astTimeWindow != nil); alias != nil {
			havingBinder.rowAlias = alias
			havingBinder.rowAliasCollations = collations
		} else if boundHavingList, err = builder.bindHaving(ctx, clause.Having, havingBinder); err != nil {
			return
		}
	}
	if err = validateNamedWindowDefinitions(builder, ctx, clause.Windows); err != nil {
		return
	}

	// distinct
	ctx.isDistinct = clause.Distinct
	return
}

func (builder *QueryBuilder) bindWhere(
	ctx *BindContext,
	clause *tree.Where,
	nodeID int32,
	allowDeepNotExists bool,
) (newNodeID int32, boundFilterList []*plan.Expr, notCacheable bool, err error) {
	convertedExpr := normalizeSqlAutoIsNullPredicate(builder.convertAccountToAccountIdIfNeeded(ctx, clause.Expr))
	previous := ctx.deepNotExistsCandidates
	if allowDeepNotExists {
		ctx.deepNotExistsCandidates = []deepNotExistsCandidate{}
	}
	whereList, err := splitAndBindCondition(convertedExpr, NoAlias, ctx)
	candidates := ctx.deepNotExistsCandidates
	ctx.deepNotExistsCandidates = previous
	if err != nil {
		return
	}
	whereList, notCacheable, err = builder.rewriteSqlAutoIsNull(convertedExpr, whereList, nodeID)
	if err != nil {
		return
	}
	if len(candidates) != 0 {
		if err = builder.splitDeepNotExists(nodeID, whereList, candidates, ctx); err != nil {
			return
		}
	}
	whereList = builder.stageDeepNotExists(nodeID, whereList, ctx)
	if ctx.witnessJoin {
		exists, local := splitExistenceConjunct(whereList)
		ctx.witnessJoin = exists != nil
		if ctx.witnessJoin && len(local) > 0 {
			nodeID = builder.appendWhereNode(ctx, nodeID, local, false)
			whereList = []*Expr{exists}
		}
	}
	// Scalar-subquery decorrelation may need a safe outer-key domain while it
	// is flattening one conjunct. Publish the complete bound WHERE list before
	// walking it so the optimization is independent of SQL predicate order.
	// The list is replaced with the flattened predicates below.
	ctx.whereFilters = whereList
	var expr *plan.Expr
	for _, cond := range whereList {
		if nodeID, expr, err = builder.flattenWhereSubqueries(nodeID, cond, ctx); err != nil {
			return
		}
		boundFilterList = append(boundFilterList, expr)
	}

	for _, filter := range boundFilterList {
		if detectedExprWhetherTimeRelated(filter, builder) {
			notCacheable = true
		}
		if err = checkGrouping(ctx.binder.GetContext(), filter); err != nil {
			return
		}
	}
	ctx.whereFilters = boundFilterList

	newNodeID = nodeID
	return
}

// sqlAutoIsNullVariableName is the MySQL session system variable that enables
// the rewrite implemented by rewriteSqlAutoIsNull.
const sqlAutoIsNullVariableName = "sql_auto_is_null"

// rewriteSqlAutoIsNull implements the MySQL sql_auto_is_null contract as
// evidenced by MySQL's own regression suite (mysql-test suite
// engines/funcs/r/ai_sql_auto_is_null.result and r/odbc.result):
//
//   - With sql_auto_is_null = 1, a query whose whole WHERE clause is exactly
//     `<AUTO_INCREMENT column> IS NULL` is rewritten to
//     `<AUTO_INCREMENT column> = last_insert_id()`, returning the row
//     generated by this session's most recent successful INSERT. For a
//     multi-row INSERT that is the row holding the first generated value,
//     following LAST_INSERT_ID() semantics.
//   - Composite predicates (`id IS NULL AND b = 2`), HAVING, the SELECT list
//     and LEFT-JOIN null-extended references are never rewritten; they keep
//     plain IS NULL semantics, exactly as MySQL's tests show.
//   - With sql_auto_is_null = 0 nothing is rewritten.
//
// matchedSqlAutoIsNull reports that the WHERE clause matched the whole-clause
// shape on an AUTO_INCREMENT column regardless of the variable value. Such
// statements are always plan-cache-rejected: the rewrite decision depends on
// a session variable, so a cached plan would freeze whichever flag value
// built the plan first and SET toggling the flag would silently reuse the
// stale decision. The rewritten comparison keeps last_insert_id() a volatile
// runtime function, so prepared plans still evaluate the session value
// fresh on every execution.
func (builder *QueryBuilder) rewriteSqlAutoIsNull(
	whereAst tree.Expr,
	boundFilters []*plan.Expr,
	fromNodeID int32,
) (rewritten []*plan.Expr, matchedSqlAutoIsNull bool, err error) {
	// Parentheses are surface syntax: MySQL resolves
	// `WHERE (auto_increment_column IS NULL)` to the very same expression and
	// rewrites it, so the shape gate unwraps them before matching.
	for {
		paren, ok := whereAst.(*tree.ParenExpr)
		if !ok {
			break
		}
		whereAst = paren.Expr
	}
	if !sqlAutoIsNullWholeClauseExpr(whereAst) || len(boundFilters) != 1 {
		return boundFilters, false, nil
	}
	isNullFn := boundFilters[0].GetF()
	if isNullFn == nil || isNullFn.Func == nil || isNullFn.Func.ObjName != "isnull" ||
		len(isNullFn.Args) != 1 || isNullFn.Args[0].GetCol() == nil {
		return boundFilters, false, nil
	}
	colExpr := isNullFn.Args[0]
	// Typ.AutoIncr marks the table's AUTO_INCREMENT column. The bound type
	// keeps the declared column nullability, so the null-extended side of an
	// outer join must be excluded structurally below.
	if !colExpr.Typ.AutoIncr || !colExpr.Typ.NotNullable {
		return boundFilters, false, nil
	}
	// MySQL gates the sql_auto_is_null rewrite on the IS NULL argument being
	// a FIELD_ITEM (Item_func_isnull::fix_fields, item_cmpfunc.cc): a column
	// reference that resolves through a mergeable derived table or view
	// binding is an Item_view_ref (REF_ITEM) there, never a FIELD_ITEM, so
	// every outer derived/view reference keeps plain IS NULL semantics
	// (review 5693247633). Only a raw base-table binding stays eligible.
	if !builder.sqlAutoIsNullBaseFieldRef(fromNodeID, colExpr.GetCol()) {
		return boundFilters, false, nil
	}
	if builder.colRefOnOuterJoinNullSide(fromNodeID, colExpr.GetCol()) {
		// References reached through the null-extended side of an outer join
		// never participate in the rewrite: per MySQL's odbc.result they keep
		// plain IS NULL semantics and select the null-extended join rows.
		return boundFilters, false, nil
	}
	// The statement matched the MySQL `WHERE <auto_incr> IS NULL` shape.
	// Unless the session enables the rewrite, plain IS NULL semantics keep
	// applying, but the statement still must not enter the plan cache.
	// Optimization can remove the filter and projection under ORDER BY.
	// Preserve the dependency on the final query step as well.
	builder.hasUntrackedSessionDependency = true
	value, resolveErr := builder.compCtx.ResolveVariable(sqlAutoIsNullVariableName, true, false)
	if resolveErr != nil || !sqlAutoIsNullEnabled(value) {
		return boundFilters, true, nil
	}
	lastInsertID, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "last_insert_id", nil)
	if bindErr != nil {
		return nil, false, bindErr
	}
	eqExpr, bindErr := BindFuncExprImplByPlanExpr(
		builder.GetContext(), "=", []*plan.Expr{DeepCopyExpr(colExpr), lastInsertID})
	if bindErr != nil {
		return nil, false, bindErr
	}
	return []*plan.Expr{eqExpr}, true, nil
}

// MySQL folds NOT around a null test before applying sql_auto_is_null.
func normalizeSqlAutoIsNullPredicate(where tree.Expr) tree.Expr {
	expr := where
	negated := false
	for {
		switch test := expr.(type) {
		case *tree.ParenExpr:
			expr = test.Expr
		case *tree.NotExpr:
			negated = !negated
			expr = test.Expr
		case *tree.IsNotNullExpr:
			if negated {
				return tree.NewIsNullExpr(test.Expr)
			}
			return where
		case *tree.IsNullExpr:
			if !negated {
				return test
			}
			return where
		default:
			return where
		}
	}
}

// sqlAutoIsNullWholeClauseExpr reports whether the already paren-unwrapped
// whole-WHERE expression can carry the sql_auto_is_null rewrite. MySQL
// resolves the one-argument builtin ISNULL(x) to the same comparison
// predicate as x IS NULL (Item_func_isnull, item_create.cc, with the
// compatibility rewrite in item_cmpfunc.cc), so the whole-clause shape is
// exactly the IS NULL expression or the builtin function call with a single
// argument. Every other shape - qualified or user-defined functions, zero-
// or multi-argument calls, composite predicates - stays out. The argument
// itself keeps being judged by the bound-filter checks below, which retain
// every existing eligibility guard (raw base-table AUTO_INCREMENT field,
// outer-join null-side exclusion, session variable).
func sqlAutoIsNullWholeClauseExpr(whereAst tree.Expr) bool {
	switch expr := whereAst.(type) {
	case *tree.IsNullExpr:
		return true
	case *tree.FuncExpr:
		return len(expr.Exprs) == 1 &&
			expr.FuncName != nil && expr.FuncName.Compare() == "isnull"
	default:
		return false
	}
}

// sqlAutoIsNullEnabled interprets a resolved sql_auto_is_null value. Boolean
// system variables surface through more than one Go type depending on the
// resolving path (session store, compatibility cast, protocol text), so the
// accepted set stays explicit: any unknown representation disables the
// rewrite rather than guessing. A nil value comes from contexts that do not
// carry the variable (for example background sessions); the registered
// default of sql_auto_is_null is 0.
func sqlAutoIsNullEnabled(value interface{}) bool {
	switch v := value.(type) {
	case bool:
		return v
	case int:
		return v != 0
	case int8:
		return v != 0
	case int16:
		return v != 0
	case int32:
		return v != 0
	case int64:
		return v != 0
	case uint:
		return v != 0
	case uint8:
		return v != 0
	case uint16:
		return v != 0
	case uint32:
		return v != 0
	case uint64:
		return v != 0
	case float32:
		return v != 0
	case float64:
		return v != 0
	case string:
		switch strings.ToLower(v) {
		case "1", "on", "true":
			return true
		default:
			return false
		}
	default:
		return false
	}
}

// colOnOuterJoinNullSide reports whether the bound column's tag belongs to a
// relation that an outer join in the FROM tree rooted at fromNodeID
// null-extends. RIGHT joins are already rewritten to LEFT before WHERE
// binding, so the right children of LEFT joins are the
// ordinary null-extended sides; a FULL OUTER join null-extends both sides.
func (builder *QueryBuilder) colOnOuterJoinNullSide(fromNodeID int32, tag int32) bool {
	tags := make(map[int32]struct{})
	builder.collectOuterJoinNullSideTags(fromNodeID, tags)
	_, ok := tags[tag]
	return ok
}

func (builder *QueryBuilder) collectOuterJoinNullSideTags(nodeID int32, into map[int32]struct{}) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return
	}
	node := builder.qry.Nodes[nodeID]
	switch node.JoinType {
	case plan.Node_LEFT:
		if len(node.Children) == 2 {
			builder.collectSqlAutoIsNullScopeTags(node.Children[1], into)
		}
	case plan.Node_OUTER:
		for _, child := range node.Children {
			builder.collectSqlAutoIsNullScopeTags(child, into)
		}
	}
	for _, child := range node.Children {
		builder.collectOuterJoinNullSideTags(child, into)
	}
}

// collectSqlAutoIsNullScopeTags adds every binding tag registered under the
// nodeID subtree; the sql_auto_is_null gate uses it to detect references that
// reach a relation an outer join null-extends.
func (builder *QueryBuilder) collectSqlAutoIsNullScopeTags(nodeID int32, into map[int32]struct{}) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return
	}
	node := builder.qry.Nodes[nodeID]
	for _, tag := range node.BindingTags {
		into[tag] = struct{}{}
	}
	for _, child := range node.Children {
		builder.collectSqlAutoIsNullScopeTags(child, into)
	}
}

// colRefOnOuterJoinNullSide reports whether a bound reference reaches a
// relation an outer join null-extends. Only bare raw bindings can reach this
// check: sqlAutoIsNullBaseFieldRef already rejected every projected or
// materialized binding as a REF_ITEM, so a direct tag match decides. A
// null-extended reference keeps plain IS NULL semantics and selects the
// join's null-extended rows, exactly the MySQL odbc.result contract.
func (builder *QueryBuilder) colRefOnOuterJoinNullSide(fromNodeID int32, col *plan.ColRef) bool {
	if col == nil {
		return false
	}
	nullSideTags := make(map[int32]struct{})
	builder.collectOuterJoinNullSideTags(fromNodeID, nullSideTags)
	_, ok := nullSideTags[col.RelPos]
	return ok
}

// sqlAutoIsNullRawScanNode mirrors the relation node types addBinding treats
// as raw bindings; a reference landing on one is a plain column reference,
// not a materialized block output.
func sqlAutoIsNullRawScanNode(t plan.Node_NodeType) bool {
	switch t {
	case plan.Node_TABLE_SCAN, plan.Node_MATERIAL_SCAN, plan.Node_EXTERNAL_SCAN,
		plan.Node_FUNCTION_SCAN, plan.Node_VALUE_SCAN, plan.Node_SINK_SCAN,
		plan.Node_RECURSIVE_SCAN:
		return true
	}
	return false
}

// sqlAutoIsNullBaseFieldRef reports whether the bound column reference lands
// on a raw base-table binding: the MySQL FIELD_ITEM case. MySQL's
// Item_func_isnull::fix_fields enters the sql_auto_is_null rewrite only when
// args[0]->type() == FIELD_ITEM; a reference to a derived-table or view
// column resolves to an Item_view_ref (REF_ITEM) even when the derived table
// is mergeable, so every outer reference to a projected binding keeps plain
// IS NULL semantics (review 5693247633).
func (builder *QueryBuilder) sqlAutoIsNullBaseFieldRef(fromNodeID int32, col *plan.ColRef) bool {
	if col == nil || fromNodeID < 0 || int(fromNodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[fromNodeID]
	if slices.Contains(node.BindingTags, col.RelPos) {
		return len(node.ProjectList) == 0 && sqlAutoIsNullRawScanNode(node.NodeType)
	}
	for _, child := range node.Children {
		if builder.sqlAutoIsNullBaseFieldRef(child, col) {
			return true
		}
	}
	return false
}

// isAccountConvertibleTable checks if a binding refers to statement_info or metric table.
// It checks both binding.table (which might be an alias) and the actual table name from node.TableDef.Name.
func isAccountConvertibleTable(binding *Binding, builder *QueryBuilder, dbName, tableName string) bool {
	if binding == nil {
		return false
	}
	if binding.db != dbName {
		return false
	}
	// Check if binding.table matches (no alias case)
	if binding.table == tableName {
		return true
	}
	// Check the actual table name from node.TableDef.Name (alias case)
	if int(binding.nodeId) < len(builder.qry.Nodes) {
		node := builder.qry.Nodes[binding.nodeId]
		if node != nil && node.TableDef != nil && node.TableDef.Name == tableName {
			return true
		}
	}
	return false
}

// buildAccountConvertibleTableAliasMap builds a map of table aliases/names that refer to statement_info or metric table.
// The key is the table alias/name used in the query, the value indicates if it refers to statement_info or metric.
func (builder *QueryBuilder) buildAccountConvertibleTableAliasMap(ctx *BindContext) map[string]bool {
	tableAliasMap := make(map[string]bool)
	for tableName, binding := range ctx.bindingByTable {
		// Check for statement_info table in system database
		if isAccountConvertibleTable(binding, builder, catalog.MO_SYSTEM, catalog.MO_STATEMENT) {
			tableAliasMap[tableName] = true
			tableAliasMap[catalog.MO_STATEMENT] = true
		}
		// Check for metric table in system_metrics database
		if isAccountConvertibleTable(binding, builder, catalog.MO_SYSTEM_METRICS, catalog.MO_METRIC) {
			tableAliasMap[tableName] = true
			tableAliasMap[catalog.MO_METRIC] = true
		}
	}
	return tableAliasMap
}

// hasStatementInfoOrMetricTable checks if the query involves statement_info or metric table
// It checks both binding.table (which might be an alias) and the actual table name from node.TableDef.Name
func hasStatementInfoOrMetricTable(ctx *BindContext, builder *QueryBuilder) bool {
	for _, binding := range ctx.bindingByTable {
		if isAccountConvertibleTable(binding, builder, catalog.MO_SYSTEM, catalog.MO_STATEMENT) {
			return true
		}
		if isAccountConvertibleTable(binding, builder, catalog.MO_SYSTEM_METRICS, catalog.MO_METRIC) {
			return true
		}
	}
	return false
}

// convertAccountToAccountIdIfNeeded converts account to account_id if the query involves statement_info or metric table.
// This conversion is primarily designed for compatibility with mo-cloud's business-level usage of the account field.
// When mo-cloud queries statement_info or metric using account names (e.g., WHERE account = 'sys'), this function automatically
// converts the account filter to account_id filter by looking up the corresponding account_id from mo_catalog.mo_account.
// This provides a more user-friendly interface while maintaining compatibility with the underlying account_id-based storage.
func (builder *QueryBuilder) convertAccountToAccountIdIfNeeded(ctx *BindContext, expr tree.Expr) tree.Expr {
	if !hasStatementInfoOrMetricTable(ctx, builder) {
		return expr
	}

	currentAccountID, err := builder.compCtx.GetAccountId()
	if err != nil {
		return expr
	}

	isSystemAccount := currentAccountID == catalog.System_Account
	currentAccountName := "sys"
	if !isSystemAccount {
		currentAccountName = builder.compCtx.GetAccountName()
	}

	tableAliasMap := builder.buildAccountConvertibleTableAliasMap(ctx)
	// Create account_id resolver function that queries account_id from mo_catalog.mo_account
	accountIdResolver := func(accountName string) (uint32, error) {
		accountIds, err := builder.compCtx.ResolveAccountIds([]string{accountName})
		if err != nil {
			return 0, err
		}
		if len(accountIds) == 0 {
			// Account not found, return 0 to indicate not found
			return 0, nil
		}
		return accountIds[0], nil
	}
	convertedExpr, _ := util.ConvertAccountToAccountIdWithTableCheck(expr, isSystemAccount, currentAccountName, currentAccountID, tableAliasMap, accountIdResolver)
	return convertedExpr
}

func (builder *QueryBuilder) bindGroupBy(
	ctx *BindContext,
	clause *tree.GroupByClause,
	selectList tree.SelectExprs,
	astTimeWindow *tree.TimeWindow,
	helpFunc *helpFunc,
) (boundTimeWindowGroupBy *plan.Expr, err error) {
	if ctx.bindingRecurStmt() {
		err = moerr.NewParseErrorf(builder.GetContext(), "not support group by in recursive cte: '%v'", tree.String(clause, dialect.MYSQL))
		return
	}

	groupBinder := NewGroupBinder(builder, ctx, selectList)

	if clause != nil {
		for _, list := range clause.GroupByExprsList {
			for _, group := range list {
				if name, ok := group.(*tree.UnresolvedName); ok && name.TblName() == "" && name.ExplicitCollation == "" {
					col := name.ColName()
					_, sourceColumn := ctx.bindingByCol[col]
					alias, aliasExists := ctx.aliasMap[col]
					if !sourceColumn && aliasExists && alias.astExpr != nil && ctx.aliasFrequency[col] == 1 {
						if _, err = groupBinder.BindProjectionExpr(alias.idx); err != nil {
							return
						}
						continue
					}
				}
				if group, err = ctx.qualifyColumnNames(group, AliasAfterColumn); err != nil {
					return
				}
				if _, err = groupBinder.BindExpr(group, 0, true); err != nil {
					return
				}
			}
		}

		ctx.groupingFlag = make([]bool, len(ctx.groups))
		if clause.Apart {
			ctx.isGroupingSet = true
			for _, group := range clause.GroupingSet {
				if _, err = groupBinder.BindExpr(group, 0, true); err != nil {
					return
				}
			}
		} else {
			for i := range ctx.groupingFlag {
				ctx.groupingFlag[i] = true
			}
		}
	}

	if astTimeWindow != nil {
		var group tree.Expr
		if group, err = ctx.qualifyColumnNames(helpFunc.truncate, AliasAfterColumn); err != nil {
			return
		}

		if _, err = groupBinder.BindExpr(group, 0, true); err != nil {
			return
		}

		colPos := groupBinder.ctx.groupByAst[semanticAstKey(helpFunc.truncate)]
		boundTimeWindowGroupBy = &plan.Expr{
			Typ: groupBinder.ctx.groups[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: groupBinder.ctx.groupTag,
					ColPos: colPos,
				},
			},
		}
	}
	return
}

// A bare HAVING alias (optionally wrapped in outer parentheses or COLLATE) in
// a non-aggregate SELECT refers to the projected value. Keep source-column
// precedence and leave grouping and window validation to the usual HAVING binder.
func rowHavingAlias(ctx *BindContext, clause *tree.SelectClause, selects tree.SelectExprs, timeWindow bool) (*aliasItem, []string) {
	if clause.GroupBy != nil || timeWindow || ctx.bindingRecurStmt() || ctx.queryPublication || ctx.existenceOnly || clause.Having.RollupHaving {
		return nil, nil
	}
	inner, collations := unwrapCollateAndParenExpr(clause.Having.Expr)
	name, ok := inner.(*tree.UnresolvedName)
	if !ok || name.NumParts != 1 || name.Star {
		return nil, nil
	}
	key := name.ColName()
	if _, source := ctx.bindingByCol[key]; source || ctx.aliasFrequency[key] != 1 {
		return nil, nil
	}
	alias := ctx.aliasMap[key]
	if alias == nil || alias.astExpr == nil {
		return nil, nil
	}
	for _, item := range selects {
		eligible := true
		walkGroupingSetOrderByExpr(item.Expr, func(e tree.Expr) bool {
			switch v := e.(type) {
			case *tree.Subquery:
				eligible = false
			case *tree.FuncExpr:
				if v.WindowSpec != nil || requiresGrouping(v) {
					eligible = false
				}
			}
			return eligible
		})
		if !eligible {
			return nil, nil
		}
	}
	return alias, collations
}

func remapBranchOrderExprToUnion(
	sysCtx context.Context,
	expr *plan.Expr,
	branchProjectTag int32,
	maxCols int,
	unionCtx *BindContext,
) error {
	return visitPlanExprTree(expr, func(e *plan.Expr) error {
		col := e.GetCol()
		if col == nil {
			return nil
		}
		if col.RelPos != branchProjectTag || col.ColPos < 0 || int(col.ColPos) >= maxCols {
			return moerr.NewInternalError(sysCtx, "grouping order expression escaped visible projection")
		}
		typ := unionCtx.projects[col.ColPos].Typ
		if e.Typ.CollationCoercibilitySet && e.Typ.CollationCoercibility == 0 && types.T(typ.Id).IsMySQLString() {
			typ.EnumEncoding = e.Typ.EnumEncoding
			typ.CollationCoercibility = e.Typ.CollationCoercibility
			typ.CollationCoercibilitySet = true
		}
		*e = *GetColExpr(typ, unionCtx.projectTag, col.ColPos)
		return nil
	})
}

func (builder *QueryBuilder) bindHaving(
	ctx *BindContext,
	clause *tree.Where,
	havingBinder *HavingBinder,
) (boundHavingList []*plan.Expr, err error) {
	if ctx.bindingRecurStmt() {
		err = moerr.NewParseErrorf(builder.GetContext(), "not support having in recursive cte: '%v'", tree.String(clause, dialect.MYSQL))
		return
	}
	havingBinder.rollupHaving = clause.RollupHaving
	ctx.binder = havingBinder
	return splitAndBindCondition(clause.Expr, AliasAfterColumn, ctx)
}

// Capture direct column reads before decorrelation, index selection or
// projection folding can substitute a different physical expression.
func (builder *QueryBuilder) bindResultOrigins(ctx *BindContext) []plan.ResultColumnOrigin {
	var origins []plan.ResultColumnOrigin
	for i, expr := range ctx.projects {
		if raw := mysqlSpecialDisplayColumn(expr); raw != nil {
			expr = raw
		}
		col := expr.GetCol()
		if col == nil {
			continue
		}
		binding := ctx.bindingByTag[col.RelPos]
		if binding == nil || binding.nodeId < 0 || int(binding.nodeId) >= len(builder.qry.Nodes) {
			continue
		}
		scan := builder.qry.Nodes[binding.nodeId]
		if scan.NodeType != plan.Node_TABLE_SCAN || scan.QueryPublicationRef != 0 || scan.QueryPublicationBarrier ||
			scan.DirectView != "" || len(scan.OriginViews) != 0 ||
			col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.GetCols()) {
			continue
		}
		table := scan.TableDef
		source := table.Cols[col.ColPos]
		if source.Hidden {
			continue
		}
		if origins == nil {
			origins = make([]plan.ResultColumnOrigin, len(ctx.projects))
		}
		origin := &origins[i]
		*origin = plan.ResultColumnOrigin{Schema: binding.db, Table: table.Name, Alias: binding.table,
			Column: source.GetOriginCaseName(), TypeId: source.Typ.Id, EnumCollation: source.Typ.EnumCollation}
		for _, index := range table.Indexes {
			if len(index.Parts) > 0 && SameColumnName(index.Parts[0], source.Name) && (!index.Unique || len(index.Parts) > 1) {
				origin.MultipleKey = true
				break
			}
		}
	}
	return origins
}

func (builder *QueryBuilder) bindProjection(
	ctx *BindContext,
	projectionBinder *ProjectionBinder,
	selectList tree.SelectExprs,
	notCacheable bool,
) (resultLen int, newNotCacheable bool, err error) {
	return builder.bindProjectionWithGroupingOrders(ctx, projectionBinder, selectList, notCacheable, nil)
}

// groupingSetBranchOrders classifies the sort dependencies once the visible
// projections are bound, then adds any needed storage payloads after binding
// the remaining hidden keys.
type groupingSetBranchOrders struct {
	hiddenCount int
	prepare     func(*ProjectionBinder, int) map[int]bool
	bind        func(*ProjectionBinder, int) (map[int32]int32, error)
}

// Window buffering and DISTINCT only need a row representation when
// multiple rows are possible. Never infer this from cardinality estimates.
func (builder *QueryBuilder) singleInputRow(ctx *BindContext, aggregate bool) bool {
	if len(ctx.groups) != 0 {
		return false
	}
	if aggregate || (len(ctx.bindings) == 0 && ctx.hasSingleRow) {
		return true
	}
	if len(ctx.bindings) != 1 || len(ctx.whereFilters) == 0 {
		return false
	}
	scan := builder.qry.Nodes[ctx.bindings[0].nodeId]
	return scan.NodeType == plan.Node_TABLE_SCAN && singletonPKScan(scan, ctx.whereFilters, false)
}

// A membership predicate needs only a match. Other DISTINCT consumers
// compare stored values unless the projection is already unique.
func (builder *QueryBuilder) distinctStoresQuotients(ctx *BindContext) bool {
	if !ctx.isDistinct || len(ctx.quotients.columns) == 0 || ctx.memberConsumer == quantifiedMember ||
		builder.singleInputRow(ctx, len(ctx.aggregates) > 0) {
		return false
	}
	if len(ctx.bindings) != 1 || len(ctx.groups) != 0 {
		return true
	}
	binding := ctx.bindings[0]
	scan := builder.qry.Nodes[binding.nodeId]
	if scan.NodeType != plan.Node_TABLE_SCAN {
		return true
	}
	key, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(scan.TableDef)
	for _, pos := range key {
		if !slices.ContainsFunc(ctx.projects, func(e *Expr) bool { return exprIsCol(e, binding.tag, pos) }) {
			return true
		}
	}
	return !ok
}

func (builder *QueryBuilder) bindProjectionWithGroupingOrders(
	ctx *BindContext,
	projectionBinder *ProjectionBinder,
	selectList tree.SelectExprs,
	notCacheable bool,
	branchOrders *groupingSetBranchOrders,
) (resultLen int, newNotCacheable bool, err error) {
	if err = bindProjectionList(ctx, projectionBinder, selectList, branchOrders); err != nil {
		return
	}

	resultLen = len(ctx.projects)
	if !ctx.quotients.filterOnly && builder.distinctStoresQuotients(ctx) {
		// A constant cannot distinguish two rows. Keep its working value
		// for HAVING or assignment even when other keys need grouping.
		for pos, display := range ctx.quotients.columns {
			if !function.IsRuntimeConstant(ctx.projects[pos]) {
				ctx.projects[pos], err = appendCastBeforeExpr(builder.GetContext(), ctx.projects[pos], display.typ)
				if err != nil {
					return
				}
				delete(ctx.quotients.columns, pos)
			}
		}
	}
	for i, proj := range ctx.projects {
		exprKey, keyErr := projectExprKey(proj)
		if keyErr != nil {
			err = keyErr
			return
		}
		if _, ok := ctx.projectByExpr[exprKey]; !ok {
			ctx.projectByExpr[exprKey] = int32(i)
		}

		if col := proj.GetCol(); col != nil {
			if binding, ok := ctx.bindingByTag[col.RelPos]; ok {
				col.DbName = binding.db
				col.TblName = binding.table
			}
		}

		if !notCacheable {
			if detectedExprWhetherTimeRelated(proj, builder) {
				notCacheable = true
			}
		}
	}

	if branchOrders != nil && branchOrders.hiddenCount == 0 {
		branchOrders.prepare(projectionBinder, resultLen)
	}
	newNotCacheable = notCacheable
	return
}

func (builder *QueryBuilder) bindTimeWindow(
	ctx *BindContext,
	projectionBinder *ProjectionBinder,
	astTimeWindow *tree.TimeWindow,
	timeWindowGroup *plan.Expr,
	helpFunc *helpFunc,
) (
	fillType plan.Node_FillType,
	fillVals, fillCols []*Expr,
	interval, sliding, ts, wEnd *Expr,
	boundTimeWindowOrderBy *plan.OrderBySpec,
	err error,
) {
	h := projectionBinder.havingBinder
	col, err := ctx.qualifyColumnNames(astTimeWindow.Interval.Col, NoAlias)
	if err != nil {
		return
	}

	h.insideAgg = true
	if ts, err = h.BindExpr(col, 0, true); err != nil {
		return
	}
	h.insideAgg = false

	t := types.Type{Oid: types.T(ts.Typ.Id)}
	if !t.IsTemporal() {
		// If the column type is string (VARCHAR/CHAR/TEXT), try to cast it to DATETIME
		// This allows date_add() results (which return VARCHAR for MySQL compatibility) to be used in time windows
		if t.Oid == types.T_varchar || t.Oid == types.T_char || t.Oid == types.T_text {
			ts, err = appendCastBeforeExpr(builder.GetContext(), ts, plan.Type{
				Id: int32(types.T_datetime),
			})
			if err != nil {
				return
			}
		} else {
			err = moerr.NewNotSupportedf(builder.GetContext(), "the type of %s (%s) must be temporal in time window", tree.String(col, dialect.MYSQL), t.String())
			return
		}
	}
	boundaryType := TimeWindowBoundaryType(ts.Typ)
	setTimeWindowBoundaryType(ctx, boundaryType)

	// Copy rather than alias the group expression: remapping walks OrderBy and
	// GroupBy separately, and rewriting one shared pointer twice would resolve
	// an already-local column reference a second time.
	boundTimeWindowOrderBy = &plan.OrderBySpec{
		Expr: DeepCopyExpr(timeWindowGroup),
		Flag: plan.OrderBySpec_INTERNAL | plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_FIRST,
	}

	if interval, err = projectionBinder.BindExpr(helpFunc.interval, 0, true); err != nil {
		return
	}

	if astTimeWindow.Sliding != nil {
		if sliding, err = projectionBinder.BindExpr(helpFunc.sliding, 0, true); err != nil {
			return
		}
	} else {
		var tmp *plan.Expr
		if tmp, err = projectionBinder.BindExpr(helpFunc.dateAdd, 0, true); err != nil {
			return
		}
		if wEnd, err = appendCastBeforeExpr(builder.GetContext(), tmp, boundaryType); err != nil {
			return
		}
	}

	if fillType, fillVals, fillCols, err = builder.bindTimeWindowFill(ctx, projectionBinder, astTimeWindow); err != nil {
		return
	}
	return
}

func (builder *QueryBuilder) bindTimeWindowFill(
	ctx *BindContext,
	projectionBinder *ProjectionBinder,
	astTimeWindow *tree.TimeWindow,
) (
	fillType plan.Node_FillType,
	fillVals, fillCols []*Expr,
	err error,
) {
	if astTimeWindow == nil || astTimeWindow.Fill == nil ||
		astTimeWindow.Fill.Mode == tree.FillNone || astTimeWindow.Fill.Mode == tree.FillNull {
		return
	}

	switch astTimeWindow.Fill.Mode {
	case tree.FillPrev:
		fillType = plan.Node_PREV
	case tree.FillNext:
		fillType = plan.Node_NEXT
	case tree.FillValue:
		fillType = plan.Node_VALUE
	case tree.FillLinear:
		fillType = plan.Node_LINEAR
	}

	var v, castedExpr *Expr
	if astTimeWindow.Fill.Val != nil {
		if v, err = projectionBinder.BindExpr(astTimeWindow.Fill.Val, 0, true); err != nil {
			return
		}
	}

	for _, t := range ctx.times {
		if isTimeWindowFillBoundary(t) {
			continue
		}
		if astTimeWindow.Fill.Val != nil {
			if castedExpr, err = appendCastBeforeExpr(builder.GetContext(), v, t.Typ); err != nil {
				return
			}
			fillVals = append(fillVals, castedExpr)
		}
		fillCols = append(fillCols, t)
	}

	if astTimeWindow.Fill.Mode == tree.FillLinear {
		if err = builder.validateLinearFillTypes(fillCols); err != nil {
			return
		}

		// BindTimeWindowFunc records one AST for each unique aggregate, in slot order.
		for i, timeAst := range ctx.timeAsts {
			b := &tree.BinaryExpr{
				Op: tree.DIV,
				Left: &tree.ParenExpr{
					Expr: &tree.BinaryExpr{
						Op:    tree.PLUS,
						Left:  timeAst,
						Right: timeAst,
					},
				},
				Right: tree.NewNumVal(int64(2), "2", false, tree.P_int64),
			}
			if v, err = projectionBinder.BindExpr(b, 0, true); err != nil {
				return
			}
			if castedExpr, err = appendCastBeforeExpr(builder.GetContext(), v, fillCols[i].Typ); err != nil {
				return
			}
			fillVals = append(fillVals, castedExpr)
		}
	}
	return
}

func isTimeWindowFillBoundary(expr *Expr) bool {
	if expr == nil {
		return false
	}
	col := expr.GetCol()
	return col != nil && (col.Name == TimeWindowStart || col.Name == TimeWindowEnd)
}

func (builder *QueryBuilder) validateLinearFillTypes(fillCols []*Expr) error {
	for _, fillCol := range fillCols {
		fillColType := makeTypeByPlan2Type(fillCol.Typ)
		if !fillColType.IsNumeric() {
			return moerr.NewNotSupportedf(
				builder.GetContext(),
				"FILL(LINEAR) does not support aggregate result type %s",
				fillColType.String(),
			)
		}
	}
	return nil
}

func setTimeWindowBoundaryType(ctx *BindContext, typ plan.Type) {
	ctx.timeBoundaryType = DeepCopyType(&typ)
	// A repeated projection may carry only a slot, without the boundary name.
	for _, list := range [][]*Expr{ctx.times, ctx.projects, ctx.results} {
		for _, expr := range list {
			col := expr.GetCol()
			if col == nil || col.RelPos != ctx.timeTag || col.ColPos < 0 || int(col.ColPos) >= len(ctx.times) {
				continue
			}
			if carrier := ctx.times[col.ColPos].GetCol(); carrier != nil && (carrier.Name == TimeWindowStart || carrier.Name == TimeWindowEnd) {
				expr.Typ = timeWindowColumnType(typ, carrier.Name)
			}
		}
	}
}

// groupingSetOrderResolution carries, per ORDER BY entry of a grouping-set
// UNION, the information needed to resolve grouping-related sort keys in the
// star-expanded projection space. Positions computed against the raw AST select
// list are wrong as soon as the list contains '*' / 't.*', so anything that
// depends on the true visible width is deferred to buildUnionWithResultLen,
// where that width (resultLen) is known.
type groupingSetOrderResolution struct {
	// hiddenIdx[i] >= 0: ORDER BY entry i references the k-th appended hidden
	// grouping sort key, resolved to ColPos = resultLen + k. -1 otherwise.
	hiddenIdx []int
	// forceHidden[i] preserves a direct aggregate alias's own hidden key
	// when alias expansion matches a structurally identical sibling.
	forceHidden []bool
	// bindVisible[i] is true when a non-DISTINCT ORDER BY expression exactly
	// matches a selected expression. It must be rebound against a generated
	// branch so star expansion and source relation identity resolve to the
	// correct visible UNION column without evaluating the expression twice.
	bindVisible []bool
	// visibleExpr[i] is the selected AST expression matched by ORDER BY entry i.
	// Rebinding the selected spelling avoids reintroducing case-sensitive AST
	// lookup differences after semantic identifier matching has succeeded.
	visibleExpr []tree.Expr
	// bindDistinct[i] is true when a DISTINCT grouping-related ORDER BY entry
	// must be resolved after the first generated grouping-set branch is fully
	// bound. Binding there preserves source relation identity and normal
	// DISTINCT source-column precedence; textual pre-binding comparison cannot safely
	// distinguish same-named columns from different self-join inputs.
	bindDistinct []bool
}

func normalizeGroupingSetDistinctProjects(
	ctx context.Context,
	projects []*plan.Expr,
	originalProjects []*plan.Expr,
) ([]*plan.Expr, error) {
	normalized := make([]*plan.Expr, len(projects))
	for i, project := range projects {
		if fn := originalProjects[i].GetF(); fn != nil && fn.Func != nil &&
			strings.EqualFold(fn.Func.ObjName, "grouping") {
			normalized[i] = DeepCopyExpr(project)
			continue
		}
		groupingExpr, err := BindFuncExprImplByPlanExpr(ctx, "grouping", []*plan.Expr{DeepCopyExpr(project)})
		if err != nil {
			return nil, err
		}
		nullType := project.Typ
		nullType.NotNullable = false
		nullExpr := &plan.Expr{
			Typ: nullType,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{Isnull: true},
			},
		}
		normalized[i], err = BindFuncExprImplByPlanExpr(
			ctx,
			"if",
			[]*plan.Expr{groupingExpr, nullExpr, DeepCopyExpr(project)},
		)
		if err != nil {
			return nil, err
		}
		normalized[i].Typ.NotNullable = false
	}
	return normalized, nil
}

func remapGroupingSetDistinctOrderExpr(
	sysCtx context.Context,
	expr *plan.Expr,
	branchCtx *BindContext,
	unionCtx *BindContext,
	resultLen int,
	allowWholeProjection bool,
) (*plan.Expr, error) {
	if col := expr.GetCol(); col != nil && col.RelPos == branchCtx.projectTag && col.ColPos >= 0 {
		if int(col.ColPos) < resultLen {
			return GetColExpr(unionCtx.projects[col.ColPos].Typ, unionCtx.projectTag, col.ColPos), nil
		}
		for _, raw := range branchCtx.mysqlSpecialRawProjectPositions {
			if col.ColPos == raw && int(raw) < len(unionCtx.projects) {
				return GetColExpr(unionCtx.projects[raw].Typ, unionCtx.projectTag, raw), nil
			}
		}
	}

	exprKey, err := projectExprKey(expr)
	if err != nil {
		return nil, err
	}
	if colPos, ok := branchCtx.projectByExpr[exprKey]; ok && colPos >= 0 && int(colPos) < resultLen {
		directColumn := expr.GetCol() != nil
		groupingOutput := expr.GetF() != nil && expr.GetF().Func != nil &&
			strings.EqualFold(expr.GetF().Func.ObjName, "grouping")
		if allowWholeProjection || directColumn || groupingOutput {
			return GetColExpr(unionCtx.projects[colPos].Typ, unionCtx.projectTag, colPos), nil
		}
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		if exprImpl.F == nil || exprImpl.F.Func == nil ||
			strings.EqualFold(exprImpl.F.Func.ObjName, "grouping") {
			break
		}
		remapped := DeepCopyExpr(expr)
		for i, arg := range exprImpl.F.Args {
			remappedArg, remapErr := remapGroupingSetDistinctOrderExpr(
				sysCtx,
				arg,
				branchCtx,
				unionCtx,
				resultLen,
				false,
			)
			if remapErr != nil {
				return nil, remapErr
			}
			remapped.GetF().Args[i] = remappedArg
		}
		return remapped, nil

	case *plan.Expr_List:
		if exprImpl.List == nil {
			break
		}
		remapped := DeepCopyExpr(expr)
		for i, item := range exprImpl.List.List {
			remappedItem, remapErr := remapGroupingSetDistinctOrderExpr(
				sysCtx,
				item,
				branchCtx,
				unionCtx,
				resultLen,
				false,
			)
			if remapErr != nil {
				return nil, remapErr
			}
			remapped.GetList().List[i] = remappedItem
		}
		return remapped, nil

	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T, *plan.Expr_Vec:
		return DeepCopyExpr(expr), nil
	}

	return nil, moerr.NewSyntaxError(
		sysCtx,
		"for SELECT DISTINCT, ORDER BY expressions must appear in select list",
	)
}

func prepareGroupingSetOrderByProjects(
	builder *QueryBuilder,
	astOrderBy tree.OrderBy,
	selectList tree.SelectExprs,
	distinct bool,
) (tree.SelectExprs, tree.OrderBy, *groupingSetOrderResolution, error) {
	branchSelectList := append(tree.SelectExprs(nil), selectList...)
	unionOrderBy := make(tree.OrderBy, len(astOrderBy))

	// Note: we deliberately do NOT validate positional ORDER BY references here —
	// selectList is the pre-star-expansion AST list, so len(selectList) is not
	// the visible column count; that check lives in buildUnionWithResultLen.
	resolve := &groupingSetOrderResolution{
		hiddenIdx:    make([]int, len(astOrderBy)),
		forceHidden:  make([]bool, len(astOrderBy)),
		bindVisible:  make([]bool, len(astOrderBy)),
		visibleExpr:  make([]tree.Expr, len(astOrderBy)),
		bindDistinct: make([]bool, len(astOrderBy)),
	}
	for i := range resolve.hiddenIdx {
		resolve.hiddenIdx[i] = -1
	}

	// For SELECT DISTINCT we must not inject hidden order keys: they would
	// participate in the branch-level DISTINCT and then be trimmed from the
	// output, changing the visible result. Resolve these expressions only after
	// the first generated branch has been fully bound, using its regular
	// DISTINCT OrderBinder. That binder compares bound expressions and therefore
	// preserves both source relation identity and normal alias precedence.

	// Branch aggregate slots do not exist yet. Index the original alias
	// calls once so classification follows the same identity rule as OrderBinder.
	var aliasCalls map[*tree.FuncExpr]int32
	if !distinct && len(astOrderBy) > 0 {
		for i, item := range selectList {
			if item.As == nil || item.As.Empty() {
				continue
			}
			walkOrderGroupConcats(item.Expr, func(fn *tree.FuncExpr) {
				if aliasCalls == nil {
					aliasCalls = make(map[*tree.FuncExpr]int32)
				}
				aliasCalls[fn] = int32(i)
			})
		}
	}

	for i, order := range astOrderBy {
		orderCopy := *order
		orderCopy.Expr = cloneTreeExprWithContext(builder.GetContext(), order.Expr)
		unionOrderBy[i] = &orderCopy

		if _, isOrdinal := order.Expr.(*tree.NumVal); isOrdinal {
			continue
		}

		if distinct {
			resolve.bindDistinct[i] = containsGroupingFunction(order.Expr)
			continue
		}

		if name, ok := order.Expr.(*tree.UnresolvedName); ok && !name.Star && name.NumParts == 1 {
			for _, item := range selectList {
				if item.As != nil && !item.As.Empty() && item.As.Compare() == name.ColName() {
					// Let the branch detect ambiguity among explicit aliases and
					// visible source columns for a bare ORDER BY name.
					resolve.bindVisible[i] = true
					resolve.visibleExpr[i] = cloneTreeExprWithContext(builder.GetContext(), order.Expr)
					break
				}
			}
			if resolve.bindVisible[i] {
				continue
			}
		}
		if !containsGroupingFunction(order.Expr) {
			matchedSelectExpr, matchesSelect, forceHidden, matchErr := groupingSetOrderMatchesSelectExpr(builder, selectList, order.Expr, aliasCalls)
			if matchErr != nil {
				return nil, nil, nil, matchErr
			}
			if matchesSelect {
				resolve.bindVisible[i] = true
				if orderExprEqual(order.Expr, matchedSelectExpr) {
					// The ORDER BY syntax itself names the selected expression.
					// Rebind the SELECT spelling so identifier-case differences
					// cannot miss the branch projection's AST key.
					resolve.visibleExpr[i] = cloneTreeExprWithContext(builder.GetContext(), matchedSelectExpr)
				} else {
					// The match was produced by AliasBeforeColumn rewriting.
					// Preserve the ORDER BY alias so the branch binder resolves
					// it to the visible projection rather than recomputing the
					// selected expression against source columns.
					resolve.visibleExpr[i] = cloneTreeExprWithContext(builder.GetContext(), order.Expr)
				}
				continue
			}
			if !forceHidden && !groupingSetOrderNeedsHiddenProject(selectList, order.Expr) {
				continue
			}
			resolve.forceHidden[i] = forceHidden
		}

		hiddenExpr, err := qualifyGroupingOrderExpr(builder, selectList, order.Expr, true)
		if err != nil {
			return nil, nil, nil, err
		}

		// Record which appended hidden column this entry maps to (0-based). Its
		// absolute ordinal is resolved later against the star-expanded width.
		resolve.hiddenIdx[i] = len(branchSelectList) - len(selectList)
		branchSelectList = append(branchSelectList, tree.SelectExpr{Expr: hiddenExpr})
	}
	return branchSelectList, unionOrderBy, resolve, nil
}

func groupingSetOrderMatchesSelectExpr(
	builder *QueryBuilder,
	selectList tree.SelectExprs,
	astExpr tree.Expr,
	aliasCalls map[*tree.FuncExpr]int32,
) (tree.Expr, bool, bool, error) {
	qualifiedOrder, err := qualifyGroupingOrderExpr(builder, selectList, astExpr, true)
	if err != nil {
		return nil, false, false, err
	}
	if len(aliasCalls) > 0 {
		if _, bound := orderGroupConcatUsage(qualifiedOrder, aliasCalls); bound {
			// A bare alias can bind directly to its visible UNION column.
			if name, ok := bareUnresolvedName(astExpr); ok && name.NumParts == 1 {
				for _, selectExpr := range selectList {
					if selectExpr.As == nil || selectExpr.As.Empty() ||
						!SameColumnName(selectExpr.As.Compare(), name.ColName()) {
						continue
					}
					if orderExprEqual(qualifiedOrder, selectExpr.Expr) {
						return selectExpr.Expr, true, false, nil
					}
				}
			}
			// Preserve an explicit aggregate alias's branch slot when its
			// wrapper matches a structurally identical sibling projection.
			// A computed alias must instead be read from the UNION output to
			// avoid repeating scalar evaluations (for example RAND()).
			for _, selectExpr := range selectList {
				if !orderExprEqual(qualifiedOrder, selectExpr.Expr) {
					continue
				}
				allDirect := true
				walkOrderGroupConcats(qualifiedOrder, func(fn *tree.FuncExpr) {
					if pos, ok := aliasCalls[fn]; ok && unwrapParenExpr(selectList[pos].Expr) != fn {
						allDirect = false
					}
				})
				return nil, false, allDirect, nil
			}
			// With no sibling match, bind the wrapper against the materialized
			// visible columns unless its own expression requires a branch key.
			return nil, false, false, nil
		}
	}
	for _, selectExpr := range selectList {
		if orderExprEqual(qualifiedOrder, selectExpr.Expr) {
			return selectExpr.Expr, true, false, nil
		}
	}
	return nil, false, false, nil
}

// Formatted SQL can lose operator nesting. Compare the complete trees,
// normalizing identifier spelling only when the direct match fails.
func orderExprEqual(left, right tree.Expr) bool {
	left, right = unwrapParenExpr(left), unwrapParenExpr(right)
	if reflect.TypeOf(left) != reflect.TypeOf(right) {
		return false
	}
	if reflect.DeepEqual(left, right) {
		return true
	}
	return reflect.DeepEqual(normalizeOrderExprIdentifiers(left), normalizeOrderExprIdentifiers(right))
}

func normalizeOrderExprIdentifiers(expr tree.Expr) tree.Expr {
	normalized := cloneTreeExpr(expr)
	normalizeName := func(name *tree.UnresolvedName) {
		for i := 0; i < name.NumParts; i++ {
			if name.CStrParts[i] != nil {
				name.CStrParts[i] = tree.NewCStr(name.CStrParts[i].Compare(), 0)
			}
		}
	}
	walkGroupingSetOrderByExpr(normalized, func(node tree.Expr) bool {
		switch node := node.(type) {
		case *tree.FuncExpr:
			if node.FuncName != nil {
				node.FuncName = tree.NewCStr(node.FuncName.Compare(), 0)
			}
			// Function spelling is part of expression identity, even though
			// the function reference itself is not a column dependency.
			if name, ok := node.Func.FunctionReference.(*tree.UnresolvedName); ok {
				normalizeName(name)
			}
		case *tree.UnresolvedName:
			normalizeName(node)
		}
		return true
	})
	return normalized
}

func groupingSetOrderNeedsHiddenProject(selectList tree.SelectExprs, astExpr tree.Expr) bool {
	availableNames := make(map[string]struct{})
	for _, selectExpr := range selectList {
		if selectExpr.As != nil && !selectExpr.As.Empty() {
			availableNames[selectExpr.As.Compare()] = struct{}{}
			continue
		}
		name, ok := bareUnresolvedName(selectExpr.Expr)
		if ok && !name.Star {
			availableNames[name.ColName()] = struct{}{}
		}
	}

	needsHidden := false
	walkGroupingSetOrderByExpr(astExpr, func(expr tree.Expr) bool {
		switch typedExpr := expr.(type) {
		case *tree.Subquery:
			// A scalar subquery may contain correlated references to grouping
			// columns. Those bindings exist in each generated grouping-set
			// branch, but not above the UNION, so materialize the complete
			// subquery while its outer source scope is still available.
			needsHidden = true
			return false
		case *tree.FuncExpr:
			// Fresh aggregate and window calls need the original branch scope,
			// even when every column named by their arguments is visible.
			name := sqlcompat.ToLower(windowFuncAstName(typedExpr))
			if typedExpr.WindowSpec != nil || name == "grouping" || function.GetFunctionIsAggregateByName(name) ||
				function.GetFunctionIsWinFunByName(name) {
				needsHidden = true
				return false
			}
		case *tree.UnresolvedName:
			if typedExpr.Star {
				return true
			}
			if typedExpr.NumParts != 1 {
				needsHidden = true
				return false
			}
			if _, ok := availableNames[typedExpr.ColName()]; !ok {
				needsHidden = true
				return false
			}
		}
		return !needsHidden
	})
	return needsHidden
}

// groupingSetStorageOrder records a scalar key whose selected operands need
// special-type storage or whose computed alias must be read after projection.
type groupingSetStorageOrder struct {
	index        int
	columns      []int32
	existing     bool
	materialized bool
	rawExpr      tree.Expr
}

// groupingSetStorageProbe binds selected aggregate and GROUPING calls as
// synthetic columns, just like the other selected operands. Their arguments
// belong to the branch's materialized result rather than the sort expression.
type groupingSetStorageProbe struct {
	*GeneratedColBinder
	calls map[*tree.FuncExpr]*tree.UnresolvedName
}

func (b *groupingSetStorageProbe) BindExpr(expr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	if fn, ok := expr.(*tree.FuncExpr); ok {
		if name, found := b.calls[fn]; found {
			return b.BindColRef(name, depth, isRoot)
		}
	}
	return b.GeneratedColBinder.BindExpr(expr, depth, isRoot)
}

// groupingSetStorageOrders uses the regular scalar binder's overload and
// operand rules against the actual visible schema. The synthetic references
// are only used to distinguish numeric storage consumers from display
// consumers. No aggregate, UDF or volatile SELECT expression is rebound
// during this classification.
func (builder *QueryBuilder) groupingSetStorageOrders(
	ctx *BindContext, orders tree.OrderBy, resolve *groupingSetOrderResolution, visible int, distinct bool,
) []groupingSetStorageOrder {
	if len(orders) == 0 {
		return nil
	}
	columnTypes := make([]plan.Type, visible)
	special := make(map[int32]bool)
	for i := range columnTypes {
		columnTypes[i] = ctx.projects[i].Typ
		if typ := ctx.mysqlSpecialOrderTypeForProject(int32(i)); typ != nil {
			columnTypes[i] = *typ
			special[int32(i)] = true
		}
	}
	// Hidden branch projections are not bound yet. Only visible fields
	// can participate in source-identity matching.
	fields := ctx.projectByAst
	ctx.projectByAst = fields[:min(visible, len(fields))]
	defer func() { ctx.projectByAst = fields }()
	var operandBinder *distinctOrderBinder
	var result []groupingSetStorageOrder
	for i, order := range orders {
		switch unwrapped := unwrapParenExpr(order.Expr).(type) {
		case *tree.NumVal:
			if unwrapped.ExplicitCollation == "" {
				continue
			}
		case *tree.UnresolvedName:
			if unwrapped.ExplicitCollation == "" {
				continue
			}
		}
		if resolve.bindVisible[i] {
			continue
		}
		existing := resolve.hiddenIdx[i] >= 0
		if len(special) == 0 && (distinct || !existing) {
			continue
		}
		if operandBinder == nil {
			operandBinder = newMaterializedOrderBinder(NewProjectionBinder(builder, ctx, NewHavingBinder(builder, ctx)), !distinct)
		}
		expr := cloneTreeExprWithContext(builder.GetContext(), order.Expr)
		type operand struct {
			name     *tree.UnresolvedName
			original tree.UnresolvedName
			pos      int32
		}
		var operands []operand
		var probeNames []string
		var probeTypes []plan.Type
		calls := make(map[*tree.FuncExpr]*tree.UnresolvedName)
		var referenced []int32
		available := true
		materialized := false
		walkGroupingSetOrderByExpr(expr, func(node tree.Expr) bool {
			switch node := node.(type) {
			case *tree.Subquery, *tree.FullTextMatchExpr:
				available = false
			case *tree.FuncExpr:
				name := sqlcompat.ToLower(windowFuncAstName(node))
				allowProjectedCall := false
				if node.WindowSpec == nil {
					if distinct {
						allowProjectedCall = name == "grouping" || name == NameGroupConcat ||
							(resolve.bindDistinct[i] && function.GetFunctionIsAggregateByName(name))
					} else {
						// Non-DISTINCT materialized orders can reuse directly
						// projected GROUPING() and deduplicated aggregates,
						// while keeping fresh GROUP_CONCAT calls independent.
						allowProjectedCall = name == "grouping" ||
							(ctx.timeTag == 0 && function.GetFunctionIsAggregateByName(name) && name != NameGroupConcat)
					}
				}
				if allowProjectedCall {
					pos, err := operandBinder.directGroupingOrderOperandPosition(node)
					if err != nil || pos < 0 || int(pos) >= visible || (!distinct && special[pos]) {
						available = false
						return false
					}
					probeName := fmt.Sprintf("column_%d", len(operands))
					operands = append(operands, operand{pos: pos})
					probeNames = append(probeNames, probeName)
					probeTypes = append(probeTypes, columnTypes[pos])
					calls[node] = tree.NewUnresolvedColName(probeName)
					return false
				}
				if node.WindowSpec != nil || name == "grouping" ||
					function.GetFunctionIsAggregateByName(name) || function.GetFunctionIsWinFunByName(name) {
					available = false
				}
			case *tree.UnresolvedName:
				lookup := node
				if node.ExplicitCollation != "" {
					plain := *node
					plain.ExplicitCollation = ""
					lookup = &plain
				}
				pos, err := operandBinder.projectColPosition(lookup, false)
				if err != nil || pos < 0 || int(pos) >= visible {
					available = false
					break
				}
				if !distinct && node.NumParts == 1 {
					if alias := ctx.aliasMap[node.ColName()]; alias != nil && alias.idx == pos {
						if _, direct := bareUnresolvedName(alias.astExpr); !direct &&
							(ctx.projects[pos].GetLit() == nil || scalarResultMayChangeWhenRepeated(ctx.projects[pos])) {
							materialized = true
						}
					}
				}
				if special[pos] {
					referenced = append(referenced, pos)
				}
				// Give each occurrence its own position. A single selected
				// column can be consumed as both a label and a numeric value
				// within the same scalar expression.
				probeName := fmt.Sprintf("column_%d", len(operands))
				operands = append(operands, operand{node, *node, pos})
				probeNames = append(probeNames, probeName)
				probeTypes = append(probeTypes, columnTypes[pos])
				collation := node.ExplicitCollation
				*node = *tree.NewUnresolvedColName(probeName)
				node.ExplicitCollation = collation
			}
			return available
		})
		// A qualified operand may have forced a hidden branch key before
		// its source binding was known. Once every operand resolves to a
		// visible slot, keep computed aliases materialized even when none
		// of the operands requires special-type storage. Preserve keys
		// explicitly reserved to retain a direct aggregate alias's identity.
		reuseMaterialized := existing && materialized && !resolve.forceHidden[i]
		if !available || (len(referenced) == 0 && !reuseMaterialized) {
			continue
		}
		probeCtx := WithJSONMergeWarningOrigin(builder.GetContext(), JSONMergeWarningInternalReprepare)
		probe := &groupingSetStorageProbe{
			GeneratedColBinder: NewGeneratedColBinder(probeCtx, probeNames, probeTypes),
			calls:              calls,
		}
		probe.impl = probe
		bound, err := probe.BindExpr(expr, 0, true)
		if err != nil {
			// If the scalar cannot be classified without its query scope,
			// preserve the originating branch's binding semantics.
			if !distinct && len(referenced) > 0 {
				result = append(result, groupingSetStorageOrder{index: i, columns: referenced, existing: existing})
			}
			continue
		}
		for _, operand := range operands {
			if operand.name != nil {
				*operand.name = operand.original
			}
		}
		var columns []int32
		var visit func(*plan.Expr)
		visit = func(expr *plan.Expr) {
			if isEnumOrSetDisplayValueExpr(expr) {
				return
			}
			if fn := expr.GetF(); fn != nil {
				// A lexical ENUM equality can be optimized to an ordinal
				// comparison against an ENUM literal. Its SQL operand still
				// has a display contract.
				if fn.Func.ObjName == "_enum_param_compare" || slices.ContainsFunc(fn.Args, func(arg *plan.Expr) bool {
					lit := arg.GetLit()
					if lit == nil {
						return false
					}
					_, ok := lit.Value.(*plan.Literal_EnumVal)
					return ok
				}) {
					return
				}
			}
			if col := expr.GetCol(); col != nil && col.ColPos >= 0 && int(col.ColPos) < len(operands) {
				operand := operands[col.ColPos]
				if operand.name != nil && special[operand.pos] {
					operand.name.StoredValue = true
					if !slices.Contains(columns, operand.pos) {
						columns = append(columns, operand.pos)
					}
				}
			}
			for _, child := range scalarExprChildren(expr) {
				visit(child)
			}
		}
		visit(bound)
		if len(columns) > 0 || reuseMaterialized {
			result = append(result, groupingSetStorageOrder{index: i, columns: columns, existing: existing, materialized: materialized, rawExpr: expr})
		}
	}
	return result
}

// retainGroupingSetRawGroup keeps the storage representative alongside a
// grouped display value. The original grouping flag also controls the
// representative, so an omitted grouping key remains NULL in both slots.
func retainGroupingSetRawGroup(
	ctx *BindContext, groupPos int32, rawGroups, payloads map[int32]int32,
) (int32, bool) {
	if rawPos, exists := rawGroups[groupPos]; exists {
		return rawPos, true
	}
	raw := mysqlSpecialDisplayColumn(ctx.groups[groupPos])
	if raw == nil {
		return 0, false
	}
	rawPos := int32(len(ctx.groups))
	ctx.groups = append(ctx.groups, DeepCopyExpr(raw))
	ctx.groupingFlag = append(ctx.groupingFlag, ctx.groupingFlag[groupPos])
	if ctx.memberStorageGroups == nil {
		ctx.memberStorageGroups = make(map[int32]bool)
	}
	ctx.memberStorageGroups[rawPos] = true
	rawGroups[groupPos] = rawPos
	payloads[rawPos] = groupPos
	return rawPos, true
}

// Keep the requested ordinal/bitmap as an equality-neutral representative
// so the derived sort expression can read the original numeric value after
// materialization (and, for DISTINCT, visible-row deduplication).
func (builder *QueryBuilder) bindGroupingSetRawStorage(
	ctx *BindContext, orders []groupingSetStorageOrder, rawGroups, payloads map[int32]int32,
) error {
	for _, order := range orders {
		for _, pos := range order.columns {
			typ := ctx.mysqlSpecialOrderTypeForProject(pos)
			if typ == nil {
				continue
			}
			if _, exists := ctx.mysqlSpecialRawProjectPositions[pos]; exists {
				continue
			}
			raw, ok := storedMySQLSpecialTypeExpr(ctx.projects[pos])
			if !ok {
				if col := ctx.projects[pos].GetCol(); col != nil && col.RelPos == ctx.groupTag {
					if rawPos, found := retainGroupingSetRawGroup(ctx, col.ColPos, rawGroups, payloads); found {
						raw = GetColExpr(ctx.groups[rawPos].Typ, ctx.groupTag, rawPos)
						ok = true
					}
				}
			}
			if !ok && mysqlSpecialOrderTypeReversible(typ) {
				var err error
				raw, err = makeMySQLSpecialNumericValue(builder.GetContext(), ctx.projects[pos], typ)
				if err != nil {
					return err
				}
				ok = true
			}
			if !ok {
				return newNonReversibleMySQLSpecialOrderError(builder.GetContext())
			}
			// Set-operation coercion must see a numeric payload, independent
			// of the visible column's ENUM/SET display metadata.
			if isEnumPlanType(typ) {
				var err error
				raw, err = appendCastBeforeExpr(builder.GetContext(), raw, plan.Type{Id: int32(types.T_uint16)})
				if err != nil {
					return err
				}
			} else {
				raw = DeepCopyExpr(raw)
				raw.Typ.Enumvalues = ""
				raw.Typ.EnumEncoding = 0
				raw.Typ.EnumCollation = 0
			}
			if ctx.mysqlSpecialRawProjectPositions == nil {
				ctx.mysqlSpecialRawProjectPositions = make(map[int32]int32)
			}
			rawPos := int32(len(ctx.projects))
			ctx.mysqlSpecialRawProjectPositions[pos] = rawPos
			ctx.setMySQLSpecialOrderType(pos, typ)
			ctx.projects = append(ctx.projects, raw)
			ctx.headings = append(ctx.headings, ctx.headings[pos])
			builder.nameByColRef[[2]int32{ctx.projectTag, rawPos}] = ctx.headings[pos]
		}
	}
	return nil
}

// bindGroupingSetStorageOrders materializes the remaining numeric sort keys
// while the branch's group and aggregate bindings are still in scope.
func (builder *QueryBuilder) bindGroupingSetStorageOrders(
	binder *ProjectionBinder, orders tree.OrderBy, resolve *groupingSetOrderResolution,
	storageOrders []groupingSetStorageOrder, visible int, rawGroups, payloads map[int32]int32,
) error {
	ctx := binder.ctx
	if len(storageOrders) == 0 {
		return nil
	}
	originalGroupByAst := ctx.groupByAst
	defer func() { ctx.groupByAst = originalGroupByAst }()
	ctx.groupByAst = maps.Clone(ctx.groupByAst)
	for _, order := range storageOrders {
		if order.materialized {
			continue
		}
		// Grouping may retain a display value. Keep its original storage
		// representative for numeric sort operands, including ambiguous SET
		// labels, without changing the original group's equality key.
		needsPayload := false
		for _, pos := range order.columns {
			col := ctx.projects[pos].GetCol()
			if col == nil || col.RelPos != ctx.groupTag {
				continue
			}
			if _, ok := retainGroupingSetRawGroup(ctx, col.ColPos, rawGroups, payloads); ok {
				needsPayload = true
			}
		}
		if order.existing && !needsPayload {
			continue
		}
		for ast, pos := range originalGroupByAst {
			if rawPos, ok := rawGroups[pos]; ok {
				ctx.groupByAst[ast] = rawPos
			}
		}
		orderExpr := cloneTreeExprWithContext(builder.GetContext(), orders[order.index].Expr)
		protectedNames := protectGroupingFunctionArguments(orderExpr)
		qualified, err := ctx.qualifyColumnNames(orderExpr, AliasBeforeColumn)
		restoreProtectedGroupingFunctionArguments(protectedNames)
		if err != nil {
			return err
		}
		var groupArgErr error
		walkGroupingSetOrderByExpr(qualified, func(expr tree.Expr) bool {
			fn, ok := expr.(*tree.FuncExpr)
			if !ok || fn.WindowSpec != nil || !strings.EqualFold(windowFuncAstName(fn), "grouping") {
				return true
			}
			for i := range fn.Exprs {
				fn.Exprs[i], groupArgErr = ctx.qualifyColumnNames(fn.Exprs[i], NoAlias)
				if groupArgErr != nil {
					return false
				}
			}
			return false
		})
		if groupArgErr != nil {
			return groupArgErr
		}
		key, err := binder.BindExpr(qualified, 0, true)
		if err != nil {
			return err
		}
		pos := int32(visible + resolve.hiddenIdx[order.index])
		if order.existing {
			oldKey, err := projectExprKey(ctx.projects[pos])
			if err != nil {
				return err
			}
			if ctx.projectByExpr[oldKey] == pos {
				delete(ctx.projectByExpr, oldKey)
			}
			ctx.projects[pos] = key
		} else {
			if int(pos) != len(ctx.projects) {
				return moerr.NewInternalError(builder.GetContext(), "grouping-set storage order projection is out of sequence")
			}
			ctx.projects = append(ctx.projects, key)
			heading := tree.String(qualified, dialect.MYSQL)
			ctx.headings = append(ctx.headings, heading)
			builder.nameByColRef[[2]int32{ctx.projectTag, pos}] = heading
		}
		exprKey, err := projectExprKey(key)
		if err != nil {
			return err
		}
		if _, exists := ctx.projectByExpr[exprKey]; !exists {
			ctx.projectByExpr[exprKey] = pos
		}
	}
	return nil
}

// qualifyGroupingOrderExpr clones astExpr and canonicalizes it the same way a
// grouping-set order key is materialized: GROUPING() arguments are protected
// from alias rewriting, then, when useAlias is set, select-list aliases are
// resolved via AliasBeforeColumn. useAlias must reflect the binding semantics
// of the expression's clause: true for ORDER BY expressions (aliases shadow
// source columns), false for select-list expressions (bound with NoAlias, a
// name always means the source column). The returned expression is safe to
// append as a hidden branch projection.
func qualifyGroupingOrderExpr(
	builder *QueryBuilder,
	selectList tree.SelectExprs,
	astExpr tree.Expr,
	useAlias bool,
) (tree.Expr, error) {
	qualified := cloneTreeExprWithContext(builder.GetContext(), astExpr)
	if !useAlias {
		return qualified, nil
	}
	protectedNames := protectGroupingFunctionArguments(qualified)
	aliasCtx := NewBindContext(builder, nil)
	for selectIdx := range selectList {
		selectExpr := selectList[selectIdx]
		if selectExpr.As == nil || selectExpr.As.Empty() {
			continue
		}
		alias := selectExpr.As.Compare()
		// Preserve the visible projection's AST node identity (matching
		// bindSelectClause) so alias references inside hidden grouping-set
		// sort projections reuse the selected GROUP_CONCAT aggregate slot
		// without merging distinct aggregate calls.
		aliasCtx.aliasMap[alias] = &aliasItem{
			idx:     int32(selectIdx),
			astExpr: selectExpr.Expr,
		}
	}
	qualified, err := aliasCtx.qualifyColumnNames(qualified, AliasBeforeColumn)
	restoreProtectedGroupingFunctionArguments(protectedNames)
	if err != nil {
		return nil, err
	}
	return qualified, nil
}

// qualifyBoundGroupingOrderExpr applies the real branch binding semantics used
// by grouping-set ORDER BY expressions. GROUPING() arguments are source
// expressions, so they bind with NoAlias and retain concrete relation identity;
// the surrounding ORDER BY expression then binds with AliasBeforeColumn.
func qualifyBoundGroupingOrderExpr(ctx *BindContext, astExpr tree.Expr) (tree.Expr, error) {
	var cloneCtx context.Context
	if ctx != nil && ctx.binder != nil {
		cloneCtx = ctx.binder.GetContext()
	}
	qualified := cloneTreeExprWithContext(cloneCtx, astExpr)
	var bindErr error
	walkGroupingSetOrderByExpr(qualified, func(expr tree.Expr) bool {
		funcExpr, ok := expr.(*tree.FuncExpr)
		if !ok || funcExpr.FuncName == nil || !strings.EqualFold(funcExpr.FuncName.Origin(), "grouping") {
			return true
		}
		for i := range funcExpr.Exprs {
			funcExpr.Exprs[i], bindErr = ctx.qualifyColumnNames(funcExpr.Exprs[i], NoAlias)
			if bindErr != nil {
				return false
			}
		}
		// The complete GROUPING argument subtree is already source-qualified.
		return false
	})
	if bindErr != nil {
		return nil, bindErr
	}

	walkGroupingSetOrderByExpr(qualified, func(expr tree.Expr) bool {
		if fn, ok := expr.(*tree.FuncExpr); ok && fn.FuncName != nil &&
			strings.EqualFold(fn.FuncName.Origin(), "grouping") {
			return false
		}
		name, ok := expr.(*tree.UnresolvedName)
		if !ok || name.Star || name.NumParts != 1 {
			return true
		}
		col := name.ColName()
		if _, sourceColumn := ctx.bindingByCol[col]; !sourceColumn && ctx.aliasFrequency[col] > 1 {
			bindErr = moerr.NewInvalidInputf(ctx.binder.GetContext(), "Column '%s' in order clause is ambiguous", col)
			return false
		}
		return true
	})
	if bindErr != nil {
		return nil, bindErr
	}
	return ctx.qualifyColumnNames(qualified, NoAlias)
}

func cloneTreeExpr(astExpr tree.Expr) tree.Expr {
	return cloneTreeExprWithContext(context.TODO(), astExpr)
}

func cloneTreeExprWithContext(ctx context.Context, astExpr tree.Expr) tree.Expr {
	if astExpr == nil {
		return nil
	}
	return cloneTreeNodeWithContext(ctx, astExpr)
}

func cloneTreeNode[T tree.NodeFormatter](node T) T {
	return cloneTreeNodeWithContext(context.TODO(), node)
}

func cloneTreeNodeWithContext[T tree.NodeFormatter](ctx context.Context, node T) T {
	cloned := cloneTreeValueWithContext(ctx, reflect.ValueOf(node), make(map[treeClonePointer]reflect.Value))
	return cloned.Interface().(T)
}

type treeClonePointer struct {
	typ reflect.Type
	ptr uintptr
}

func cloneTreeValueWithContext(ctx context.Context, value reflect.Value, visited map[treeClonePointer]reflect.Value) reflect.Value {
	if !value.IsValid() {
		return value
	}

	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		cloned := cloneTreeValueWithContext(ctx, value.Elem(), visited)
		result := reflect.New(value.Type()).Elem()
		result.Set(cloned)
		return result
	case reflect.Pointer:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		key := treeClonePointer{typ: value.Type(), ptr: value.Pointer()}
		if cloned, ok := visited[key]; ok {
			return cloned
		}
		result := reflect.New(value.Type().Elem())
		visited[key] = result
		if value.Elem().Kind() == reflect.Struct {
			result.Elem().Set(value.Elem())
			cloneTreeStructFieldsWithContext(ctx, result.Elem(), value.Elem(), visited)
		} else {
			result.Elem().Set(cloneTreeValueWithContext(ctx, value.Elem(), visited))
		}
		if ctx != nil && value.CanInterface() {
			if srcFn, ok := value.Interface().(*tree.FuncExpr); ok {
				if dstFn, ok := result.Interface().(*tree.FuncExpr); ok {
					recordJSONMergeClone(ctx, srcFn, dstFn)
				}
			}
		}
		return result
	case reflect.Struct:
		result := reflect.New(value.Type()).Elem()
		result.Set(value)
		cloneTreeStructFieldsWithContext(ctx, result, value, visited)
		return result
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		key := treeClonePointer{typ: value.Type(), ptr: value.Pointer()}
		if cloned, ok := visited[key]; ok {
			return cloned
		}
		result := reflect.MakeMapWithSize(value.Type(), value.Len())
		visited[key] = result
		for entry := value.MapRange(); entry.Next(); {
			result.SetMapIndex(entry.Key(), cloneTreeValueWithContext(ctx, entry.Value(), visited))
		}
		return result
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for i := 0; i < value.Len(); i++ {
			result.Index(i).Set(cloneTreeValueWithContext(ctx, value.Index(i), visited))
		}
		return result
	case reflect.Array:
		result := reflect.New(value.Type()).Elem()
		for i := 0; i < value.Len(); i++ {
			result.Index(i).Set(cloneTreeValueWithContext(ctx, value.Index(i), visited))
		}
		return result
	default:
		return value
	}
}

func cloneTreeStructFieldsWithContext(ctx context.Context, dst, src reflect.Value, visited map[treeClonePointer]reflect.Value) {
	for i := 0; i < src.NumField(); i++ {
		if src.Type().Field(i).PkgPath != "" {
			continue
		}
		dst.Field(i).Set(cloneTreeValueWithContext(ctx, src.Field(i), visited))
	}
}

func protectGroupingFunctionArguments(astExpr tree.Expr) []*tree.UnresolvedName {
	var protectedNames []*tree.UnresolvedName
	walkGroupingSetOrderByExpr(astExpr, func(expr tree.Expr) bool {
		function, ok := expr.(*tree.FuncExpr)
		if !ok || function.FuncName == nil || function.FuncName.Compare() != "grouping" {
			return true
		}
		for _, arg := range function.Exprs {
			walkGroupingSetOrderByExpr(arg, func(argExpr tree.Expr) bool {
				name, ok := argExpr.(*tree.UnresolvedName)
				if ok && !name.Star && name.NumParts == 1 {
					name.NumParts = 2
					name.CStrParts[1] = tree.NewCStr("__mo_grouping_argument__", 0)
					protectedNames = append(protectedNames, name)
				}
				return true
			})
		}
		return false
	})
	return protectedNames
}

func restoreProtectedGroupingFunctionArguments(protectedNames []*tree.UnresolvedName) {
	for _, name := range protectedNames {
		name.NumParts = 1
		name.CStrParts[1] = nil
	}
}

func containsGroupingFunction(astExpr tree.Expr) bool {
	found := false
	walkGroupingSetOrderByExpr(unwrapParenExpr(astExpr), func(expr tree.Expr) bool {
		switch typedExpr := expr.(type) {
		case *tree.FuncExpr:
			if typedExpr.FuncName != nil && typedExpr.FuncName.Compare() == "grouping" {
				found = true
				return false
			}
		case *tree.Subquery:
			return false
		}
		return !found
	})
	return found
}

func walkGroupingSetOrderByExpr(astExpr tree.Expr, visit func(tree.Expr) bool) {
	visited := make(map[uintptr]struct{})
	var walk func(reflect.Value)
	walk = func(value reflect.Value) {
		if !value.IsValid() {
			return
		}
		if value.Kind() == reflect.Interface {
			if value.IsNil() {
				return
			}
			walk(value.Elem())
			return
		}
		if value.Kind() == reflect.Pointer {
			if value.IsNil() {
				return
			}
			pointer := value.Pointer()
			if _, ok := visited[pointer]; ok {
				return
			}
			visited[pointer] = struct{}{}
			if value.CanInterface() {
				if expr, ok := value.Interface().(tree.Expr); ok {
					if !visit(expr) {
						return
					}
					if fn, ok := expr.(*tree.FuncExpr); ok {
						// Func.FunctionReference may itself implement tree.Expr,
						// but names such as ABS are not column operands.
						walk(reflect.ValueOf(fn.Exprs))
						walk(reflect.ValueOf(fn.OrderBy))
						walk(reflect.ValueOf(fn.WindowSpec))
						return
					}
				}
			}
			walk(value.Elem())
			return
		}

		switch value.Kind() {
		case reflect.Struct:
			valueType := value.Type()
			for i := 0; i < value.NumField(); i++ {
				if valueType.Field(i).PkgPath == "" {
					walk(value.Field(i))
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < value.Len(); i++ {
				walk(value.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(astExpr))
}

func (builder *QueryBuilder) bindOrderBy(
	ctx *BindContext,
	astOrderBy tree.OrderBy,
	projectionBinder *ProjectionBinder,
	selectList tree.SelectExprs,
) (boundOrderBys []*plan.OrderBySpec, err error) {
	if ctx.bindingRecurStmt() {
		err = moerr.NewParseErrorf(builder.GetContext(), "not support order by in recursive cte: '%v'", tree.String(&astOrderBy, dialect.MYSQL))
		return
	}

	orderBinder := NewOrderBinder(projectionBinder, selectList)
	boundOrderBys = make([]*plan.OrderBySpec, 0, len(astOrderBy))
	for _, order := range astOrderBy {
		if isNullAstExpr(unwrapParenExpr(order.Expr)) {
			continue
		}

		var expr *plan.Expr
		if expr, err = orderBinder.BindExpr(order.Expr); err != nil {
			return
		}

		expr, err = builder.rewriteMySQLSpecialOrderByExpr(ctx, expr)
		if err != nil {
			return nil, err
		}

		orderBy := &plan.OrderBySpec{
			Expr: expr,
			Flag: plan.OrderBySpec_INTERNAL,
		}

		switch order.Direction {
		case tree.Ascending:
			orderBy.Flag |= plan.OrderBySpec_ASC
		case tree.Descending:
			orderBy.Flag |= plan.OrderBySpec_DESC
		}

		switch order.NullsPosition {
		case tree.NullsFirst:
			orderBy.Flag |= plan.OrderBySpec_NULLS_FIRST
		case tree.NullsLast:
			orderBy.Flag |= plan.OrderBySpec_NULLS_LAST
		}

		boundOrderBys = append(boundOrderBys, orderBy)
	}

	return
}

func bindCollatedOrderKey(ctx context.Context, bindCtx *BindContext, expr *plan.Expr) (*plan.Expr, bool, error) {
	if expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return expr, false, nil
	}
	if expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 1 {
		return nil, false, (stringCollation{rank: 1}).conflictError(ctx, "ORDER BY")
	}
	enc := expr.Typ.EnumEncoding
	if enc == types.EnumCollationGeneralCI && bindCtx.unicodeCIResult(expr) {
		enc = unicodeCILiteralCollation
	}
	switch enc {
	case uca0900AICollation:
		key, err := BindFuncExprImplByPlanExpr(ctx, "_uca0900_ai_ci_key", []*plan.Expr{expr})
		return key, true, err
	case uca0900ASCSCollation:
		key, err := BindFuncExprImplByPlanExpr(ctx, "_uca0900_ai_ci_key", []*plan.Expr{expr, makePlan2BoolConstExprWithType(true)})
		return key, true, err
	case unicodeCILiteralCollation:
		key, err := BindFuncExprImplByPlanExpr(ctx, "_unicode_ci_order_key", []*plan.Expr{expr})
		return key, true, err
	default:
		return expr, false, nil
	}
}

// rewriteMySQLSpecialOrderByExpr materializes a numeric ordering key
// as a hidden projection. In the originating query block the raw storage value
// is still available. Across a CTE/derived/set-operation boundary only a pure
// display ColRef carries provenance, so the visible value is safely converted
// back to its storage index.
func (builder *QueryBuilder) rewriteMySQLSpecialOrderByExpr(ctx *BindContext, expr *plan.Expr) (*plan.Expr, error) {
	col := expr.GetCol()
	if col == nil || col.RelPos != ctx.projectTag || col.ColPos < 0 || int(col.ColPos) >= len(ctx.projects) {
		if containsOnlyTags(expr, map[int32]bool{ctx.projectTag: true}) {
			if key, ok, err := bindCollatedOrderKey(builder.GetContext(), ctx, expr); ok || err != nil {
				return key, err
			}
		}
		return expr, nil
	}

	projectExpr := ctx.projects[col.ColPos]
	explicitCollate := expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0
	// A bare ORDER BY on a grouped label orders the output members. An
	// explicit numeric expression such as s+0 still reads the original bits.
	if !explicitCollate && !ctx.isGroupingSet && ctx.memberConsumer != quantifiedMember && (ctx.isDistinct || len(ctx.groups) > 0) && ambiguousSetDisplay(projectExpr) {
		key, err := builder.materializedSetBitmap(DeepCopyExpr(projectExpr), projectExpr.GetF().Args[1].Typ)
		if err != nil {
			return nil, err
		}
		pos, err := appendOrderByProjectExpr(ctx, key)
		if err != nil {
			return nil, err
		}
		return GetColExpr(key.Typ, ctx.projectTag, pos), nil
	}
	if !explicitCollate && ctx.isDistinct {
		pos, ok, err := retainMemberProject(ctx, col.ColPos)
		if err != nil {
			return nil, err
		}
		if ok {
			return GetColExpr(ctx.projects[pos].Typ, ctx.projectTag, pos), nil
		}
	}
	var orderKeyExpr *plan.Expr
	if !explicitCollate && ctx.decimalOrderKeys[projectExpr] != nil {
		// Ordering consumes the common decimal, before per-arm formatting.
		orderKeyExpr = DeepCopyExpr(ctx.decimalOrderKeys[projectExpr])
	} else if !explicitCollate && isEnumOrSetDisplayValueExpr(projectExpr) {
		fn := projectExpr.GetF()
		if !validMySQLSpecialDisplayCall(fn) || !isEnumOrSetPlanType(&fn.Args[1].Typ) {
			return expr, nil
		}
		if ctx.isDistinct && !mysqlSpecialOrderTypeReversible(&fn.Args[1].Typ) {
			return nil, newNonReversibleMySQLSpecialOrderError(builder.GetContext())
		}
		orderKeyExpr = DeepCopyExpr(fn.Args[1])
	} else if !explicitCollate && ctx.mysqlSpecialOrderTypeForProject(col.ColPos) != nil {
		var err error
		orderKeyExpr, err = makeMySQLSpecialOrderKey(builder.GetContext(), projectExpr, ctx.mysqlSpecialOrderTypeForProject(col.ColPos))
		if err != nil {
			return nil, err
		}
	} else {
		// Compute UCA sort keys from the already-projected column rather than
		// copying projectExpr into the same PROJECT so volatile expressions
		// (such as NEXTVAL()) are evaluated only once per row.
		if key, ok, err := bindCollatedOrderKey(builder.GetContext(), ctx, expr); ok || err != nil {
			return key, err
		}
		if explicitCollate && types.T(expr.Typ.Id).IsMySQLString() {
			if targetCollation := persistedTextCollation(expr.Typ.EnumEncoding); targetCollation != 0 {
				// Materialize an executable post-projection sort key with the
				// consumer's native charset so ORDER/TOP/merge/spill compare
				// under the requested collation without altering the visible
				// output column or re-evaluating volatile projections.
				colTyp := projectExpr.Typ
				sanitizePlannerCollationType(&colTyp, false)
				target := makeSimplePlan2Type(types.T_text)
				(stringCollation{identity: targetCollation, rank: 0}).apply(&target)
				return appendCastBeforeExpr(builder.GetContext(), GetColExpr(colTyp, col.RelPos, col.ColPos), target)
			}
		}
		return expr, nil
	}

	colPos, err := appendOrderByProjectExpr(ctx, orderKeyExpr)
	if err != nil {
		return nil, err
	}
	return GetColExpr(orderKeyExpr.Typ, ctx.projectTag, colPos), nil
}

// projectExprKey uses the full proto encoding so large ORDER BY expressions
// dedupe the same way as small ones.
func projectExprKey(expr *plan.Expr) (string, error) {
	exprBytes := make([]byte, expr.ProtoSize())
	if _, err := expr.MarshalToSizedBuffer(exprBytes); err != nil {
		return "", err
	}
	return string(exprBytes), nil
}

func appendOrderByProjectExpr(ctx *BindContext, expr *plan.Expr) (int32, error) {
	exprKey, err := projectExprKey(expr)
	if err != nil {
		return 0, err
	}

	if colPos, ok := ctx.projectByExpr[exprKey]; ok {
		return colPos, nil
	}

	colPos := int32(len(ctx.projects))
	ctx.projectByExpr[exprKey] = colPos
	ctx.projects = append(ctx.projects, expr)
	return colPos, nil
}

func (builder *QueryBuilder) bindLimit(
	ctx *BindContext,
	astLimit *tree.Limit,
	astRankOption *tree.RankOption,
) (boundOffsetExpr, boundCountExpr *Expr, rankOption *plan.RankOption, err error) {
	if astLimit != nil {
		if astLimit.Offset != nil {
			offsetBinder := NewLimitBinder(builder, ctx, true)
			if boundOffsetExpr, err = offsetBinder.BindExpr(astLimit.Offset, 0, true); err != nil {
				return
			}
		}
		if astLimit.Count != nil {
			limitBinder := NewLimitBinder(builder, ctx, false)
			if boundCountExpr, err = limitBinder.BindExpr(astLimit.Count, 0, true); err != nil {
				return
			}

			if cExpr, ok := boundCountExpr.Expr.(*plan.Expr_Lit); ok {
				if c, ok := cExpr.Lit.Value.(*plan.Literal_U64Val); ok {
					ctx.hasSingleRow = c.U64Val == 1
				}
			}
		}
	}
	if offset, ok := getLiteralUint64(boundOffsetExpr); ok && offset == 0 {
		boundOffsetExpr = nil
	}

	if astRankOption != nil && astRankOption.Option != nil {
		if rankOption, err = parseRankOption(astRankOption.Option, builder.GetContext()); err != nil {
			return nil, nil, nil, err
		}
	}

	return
}

func (builder *QueryBuilder) bindValues(
	ctx *BindContext,
	valuesClause *tree.ValuesClause,
) (nodeID int32, selectList tree.SelectExprs, err error) {
	rowCount := len(valuesClause.Rows)
	if len(valuesClause.Rows) == 0 {
		err = moerr.NewInternalError(builder.GetContext(), "values statement have not rows")
		return
	}

	colCnt := len(valuesClause.Rows[0])
	for j := 1; j < rowCount; j++ {
		if len(valuesClause.Rows[j]) != colCnt {
			err = moerr.NewInternalError(builder.GetContext(), fmt.Sprintf("have different column count in row '%v'", j))
			return
		}
	}

	ctx.hasSingleRow = rowCount == 1
	rowSetData := &plan.RowsetData{
		Cols: make([]*plan.ColData, colCnt),
	}
	tableDef := &plan.TableDef{
		TblId: 0,
		Name:  "",
		Cols:  make([]*plan.ColDef, colCnt),
	}
	valuesBinder := NewWhereBinder(builder, ctx)
	ctx.binder = valuesBinder
	for i := 0; i < colCnt; i++ {
		rowSetData.Cols[i] = &plan.ColData{Data: make([]*plan.RowsetExpr, 0, rowCount)}

		colName := fmt.Sprintf("column_%d", i) // like MySQL
		selectList = append(selectList, tree.SelectExpr{
			Expr: tree.NewUnresolvedColName(colName),
			As:   tree.NewCStr(colName, ctx.lower),
		})
		ctx.headings = append(ctx.headings, colName)
		tableDef.Cols[i] = &plan.ColDef{
			ColId: 0,
			Name:  colName,
		}

		for j := 0; j < rowCount; j++ {
			var planExpr *plan.Expr
			if i < len(ctx.numericProjectionTypes) &&
				isNumericAssignmentTarget(ctx.numericProjectionTypes[i]) {
				target := ctx.numericProjectionTypes[i]
				planExpr, err = valuesBinder.bindNumericExprWithContext(valuesClause.Rows[j][i], 0, &target)
			} else {
				planExpr, err = valuesBinder.BindExpr(valuesClause.Rows[j][i], 0, true)
			}
			if err != nil {
				return
			}

			rowSetData.Cols[i].Data = append(rowSetData.Cols[i].Data, &plan.RowsetExpr{
				Expr: planExpr,
			})
		}
		tableDef.Cols[i].Typ, err = bindValuesColumn(builder.GetContext(), rowSetData.Cols[i].Data)
		if err != nil {
			return
		}
	}
	nodeUUID, _ := uuid.NewV7()
	nodeID = builder.appendNode(&plan.Node{
		NodeType:     plan.Node_VALUE_SCAN,
		RowsetData:   rowSetData,
		TableDef:     tableDef,
		BindingTags:  []int32{builder.genNewBindTag()},
		Uuid:         nodeUUID[:],
		NotCacheable: true,
	}, ctx)

	err = builder.addBinding(nodeID, tree.AliasClause{Alias: "_valuescan"}, ctx)
	return
}

// A VALUE_SCAN allocates one vector per column. Both the constant loader and
// the executor copy into that vector without converting the source value.
// Resolve the domain once, before either path can see a row.
func bindValuesColumn(ctx context.Context, rows []*plan.RowsetExpr) (Type, error) {
	target := rows[0].Expr.Typ
	if len(rows) == 1 {
		return target, nil
	}

	notNull := true
	mixed := false
	for _, row := range rows {
		typ := row.Expr.Typ
		notNull = notNull && typ.NotNullable
		if typ.Id == int32(types.T_any) {
			continue
		}
		if target.Id == int32(types.T_any) {
			target = typ
		}
		if typ.Id != target.Id || typ.Scale != target.Scale || typ.Width != target.Width {
			mixed = true
		}
	}
	if mixed {
		// Follow UNION's COALESCE overload resolution. Bare NULL contributes
		// only nullability. A typed NULL still participates in type inference.
		inputs := make([]types.Type, 0, len(rows))
		for _, row := range rows {
			if row.Expr.Typ.Id != int32(types.T_any) {
				inputs = append(inputs, makeTypeByPlan2Expr(row.Expr))
			}
		}
		fn, err := function.GetFunctionByName(ctx, "coalesce", inputs)
		if err != nil {
			return Type{}, err
		}
		casts, implicit := fn.ShouldDoImplicitTypeCast()
		if implicit {
			target = makePlan2Type(&casts[0])
		}
		switch {
		case types.T(target.Id).IsFloat():
			target.Width, target.Scale = valuesFloatDomain(types.T(target.Id), inputs)
		case !implicit:
			// Direct matches can differ in string width or temporal precision.
			for _, input := range inputs {
				target.Width = max(target.Width, input.Width)
				target.Scale = max(target.Scale, input.Scale)
			}
		case types.T(target.Id).IsMySQLString():
			// COALESCE keeps the width of inputs already in the result
			// domain. A short first string must not truncate converted rows.
			for _, cast := range casts[1:] {
				target.Width = max(target.Width, cast.Width)
			}
		}
	}

	if types.T(target.Id).IsMySQLString() {
		args := make([]*Expr, len(rows))
		for i, row := range rows {
			args[i] = row.Expr
		}
		if collation, ok := stringComparisonCollation(args, nil); ok {
			collation.apply(&target)
			converted, err := coerceWeakerBinaryStrings(ctx, args, collation)
			if err != nil {
				return Type{}, err
			}
			for i, row := range rows {
				row.Expr = converted[i]
			}
		}
	}

	target.NotNullable = notNull
	for _, row := range rows {
		expr := row.Expr
		if isNullLiteralExpr(expr) {
			expr.Typ = target
			continue
		}
		// Widening metadata alone does not change the in-vector representation.
		if expr.Typ.Id == target.Id && (expr.Typ.Scale == target.Scale || types.T(target.Id).IsFloat()) {
			continue
		}
		castType := target
		var overload int32
		switch {
		case types.T(target.Id) == types.T_float64 && types.T(expr.Typ.Id) == types.T_float32:
			// Ordinary CAST reapplies the source FLOAT(M,D) scale even for
			// unrestricted DOUBLE. Widen the stored value without rounding.
			overload = function.WidenFloatCastOverload
		case types.T(target.Id).IsFloat() && types.T(expr.Typ.Id).IsDecimal():
			// The column already accommodates the decimal's scale. Convert to
			// the physical float once: rounding it again to (M,D) can erase
			// small negative values. Keep (M,D) on the column itself.
			castType.Width, castType.Scale = tree.NotDefineDisplayWidth, tree.NotDefineDec
		}
		cast, err := appendCastBeforeExprWithOverload(ctx, expr, castType, overload)
		if err != nil {
			return Type{}, err
		}
		row.Expr = cast
	}
	return target, nil
}

// COALESCE selects the floating type, but its per-argument casts do not
// describe the original ranges. A fixed (M,D) must fit both the largest
// integral part and the largest scale. Never round an unrestricted input.
func valuesFloatDomain(oid types.T, inputs []types.Type) (int32, int32) {
	var integral, scale int32
	for _, input := range inputs {
		if digits, ok := function.IntegerDecimalDigits(input); ok {
			integral = max(integral, digits)
			continue
		}
		if !(input.IsFloat() || input.IsDecimal()) || input.Width <= 0 || input.Scale < 0 {
			return tree.NotDefineDisplayWidth, tree.NotDefineDec
		}
		integral = max(integral, input.Width-input.Scale)
		scale = max(scale, input.Scale)
	}
	width := integral + scale
	// Stay within the SQL declaration limits (FLOAT with M >= 24 is DOUBLE).
	if width > 255 || scale > 30 || (oid == types.T_float32 && width >= 24) {
		return tree.NotDefineDisplayWidth, tree.NotDefineDec
	}
	return width, scale
}

func (builder *QueryBuilder) appendWhereNode(
	ctx *BindContext,
	nodeID int32,
	boundFilterList []*plan.Expr,
	notCacheable bool,
) int32 {
	return builder.appendNode(&plan.Node{
		NodeType:     plan.Node_FILTER,
		Children:     []int32{nodeID},
		FilterList:   boundFilterList,
		NotCacheable: notCacheable,
	}, ctx)
}

func (builder *QueryBuilder) appendNonAggregateHavingNode(
	ctx *BindContext,
	nodeID int32,
	boundHavingList []*plan.Expr,
) (newNodeID int32, err error) {
	newFilterList := make([]*plan.Expr, 0, len(boundHavingList))
	for _, cond := range boundHavingList {
		var expr *plan.Expr
		if nodeID, expr, err = builder.flattenFilterSubqueries(nodeID, cond, ctx); err != nil {
			return
		}
		newFilterList = append(newFilterList, expr)
	}
	return builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{nodeID},
		FilterList: newFilterList,
	}, ctx), nil
}

func (builder *QueryBuilder) appendSampleNode(
	ctx *BindContext,
	nodeID int32,
	boundHavingList []*plan.Expr,
) (newNodeID int32, err error) {
	nodeID = builder.appendNode(generateSamplePlanNode(ctx, nodeID), ctx)

	if len(boundHavingList) > 0 {
		var newFilterList []*plan.Expr
		var expr *plan.Expr

		for _, cond := range boundHavingList {
			if nodeID, expr, err = builder.flattenFilterSubqueries(nodeID, cond, ctx); err != nil {
				return
			}

			newFilterList = append(newFilterList, expr)
		}

		nodeID = builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{nodeID},
			FilterList: newFilterList,
		}, ctx)
	}

	for name, id := range ctx.groupByAst {
		builder.nameByColRef[[2]int32{ctx.groupTag, id}] = semanticAstDisplayName(name)
	}

	for name, id := range ctx.sampleByAst {
		builder.nameByColRef[[2]int32{ctx.sampleTag, id}] = semanticAstDisplayName(name)
	}

	newNodeID = nodeID
	return
}

// materializeVolatileGroupExprs evaluates volatile grouping expressions that
// require a separate physical equality key once in a child PROJECT, forwarding
// all other column inputs required by the aggregate node.
func (builder *QueryBuilder) materializeVolatileGroupExprs(
	ctx *BindContext,
	nodeID int32,
	groups []*plan.Expr,
	aggList []*plan.Expr,
	volatileMask []bool,
) (int32, []*plan.Expr, []*plan.Expr) {
	matTag := builder.genNewBindTag()
	var matProjects []*plan.Expr
	colSlots := make(map[[2]int32]int32)

	forwardCol := func(col *plan.ColRef, typ plan.Type) int32 {
		key := [2]int32{col.RelPos, col.ColPos}
		if slot, ok := colSlots[key]; ok {
			return slot
		}
		slot := int32(len(matProjects))
		colSlots[key] = slot
		matProjects = append(matProjects, GetColExpr(typ, col.RelPos, col.ColPos))
		return slot
	}
	rewriteCols := func(expr *plan.Expr) *plan.Expr {
		cloned := DeepCopyExpr(expr)
		_ = visitPlanExprTree(cloned, func(e *plan.Expr) error {
			if col := e.GetCol(); col != nil {
				slot := forwardCol(col, e.Typ)
				col.RelPos = matTag
				col.ColPos = slot
			}
			return nil
		})
		return cloned
	}

	newGroups := make([]*plan.Expr, len(groups))
	for i, expr := range groups {
		if volatileMask[i] {
			slot := int32(len(matProjects))
			matProjects = append(matProjects, expr)
			newGroups[i] = GetColExpr(expr.Typ, matTag, slot)
		} else {
			newGroups[i] = rewriteCols(expr)
		}
	}
	newAggs := make([]*plan.Expr, len(aggList))
	for i, agg := range aggList {
		newAggs[i] = rewriteCols(agg)
	}

	nodeID = builder.appendNode(&plan.Node{
		NodeType:     plan.Node_PROJECT,
		ProjectList:  matProjects,
		Children:     []int32{nodeID},
		BindingTags:  []int32{matTag},
		NotCacheable: true,
	}, ctx)
	return nodeID, newGroups, newAggs
}

func (builder *QueryBuilder) appendAggNode(
	ctx *BindContext,
	nodeID int32,
	boundHavingList []*plan.Expr,
	rollupFilter bool,
	groupingPayloads ...map[int32]int32,
) (newNodeID int32, err error) {
	if ctx.bindingRecurStmt() {
		err = moerr.NewInternalError(builder.GetContext(), "not support aggregate function recursive cte")
		return
	}

	groups := ctx.groups
	aggList := ctx.aggregates
	groupingFlags := ctx.groupingFlag
	var hashKeys []int32
	var physical []*plan.Expr
	var volatileMask []bool
	hasVolatilePhysical := false
	for i, expr := range groups {
		if i < len(groupingFlags) && !groupingFlags[i] {
			continue
		}
		equality := expr
		// A grouped SET can expose its bitmap to a column reference while
		// grouping by its visible label. Direct membership needs both bitmaps
		// even when the empty member and the empty set display identically.
		if ctx.memberStorageGroups[int32(i)] && isSetPlanType(&expr.Typ) && ctx.memberConsumer != quantifiedMember {
			equality, err = makeEnumOrSetDisplayValue(builder.GetContext(), expr)
			if err != nil {
				return
			}
		}
		key, _, keyErr := ctx.groupEqualityKey(builder.GetContext(), equality)
		if keyErr != nil {
			err = keyErr
			return
		}
		if key != expr {
			if physical == nil {
				physical = slices.Clone(groups)
			}
			physical[i] = key
			if scalarResultMayChangeWhenRepeated(expr) {
				if volatileMask == nil {
					volatileMask = make([]bool, len(groups))
				}
				volatileMask[i] = true
				hasVolatilePhysical = true
			}
		}
	}
	if hasVolatilePhysical {
		origUnicode := make([]bool, len(groups))
		for i, expr := range groups {
			origUnicode[i] = ctx.unicodeCIResult(expr)
		}
		nodeID, groups, aggList = builder.materializeVolatileGroupExprs(ctx, nodeID, groups, aggList, volatileMask)
		physical = slices.Clone(groups)
		for i, expr := range groups {
			if i < len(groupingFlags) && !groupingFlags[i] {
				continue
			}
			var key *plan.Expr
			var ok bool
			var keyErr error
			if origUnicode[i] && types.T(expr.Typ.Id).IsMySQLString() {
				key, keyErr = unicodeWeight(builder.GetContext(), expr)
				ok = keyErr == nil
			} else {
				key, ok, keyErr = PhysicalEqualityKey(builder.GetContext(), expr)
			}
			if keyErr != nil {
				err = keyErr
				return
			}
			if ok && key != expr {
				physical[i] = key
			}
		}
	}
	if len(groupingPayloads) > 0 && len(groupingPayloads[0]) > 0 {
		if physical == nil {
			physical = slices.Clone(groups)
		}
		for payload, source := range groupingPayloads[0] {
			physical[payload] = physical[source]
		}
	}
	if physical != nil {
		groups, hashKeys, err = CompactPhysicalGroupKeys(groups, physical, groupingFlags)
		if err != nil {
			return
		}
		if len(groupingFlags) > 0 && len(groups) > len(ctx.groups) {
			groupingFlags = slices.Clone(groupingFlags)
			for len(groupingFlags) < len(groups) {
				groupingFlags = append(groupingFlags, true)
			}
		}
	}
	nodeID = builder.appendNode(&plan.Node{
		NodeType:       plan.Node_AGG,
		Children:       []int32{nodeID},
		GroupBy:        groups,
		GroupByHashKey: hashKeys,
		GroupingFlag:   groupingFlags,
		AggList:        aggList,
		BindingTags:    []int32{ctx.groupTag, ctx.aggregateTag},
		SpillMem:       builder.aggSpillMem,
	}, ctx)

	// Plan-level rewrite: count(not_null_col) -> starcount (ObjName + Obj) so compile uses countStarExec.
	if aggNode := builder.qry.Nodes[nodeID]; len(aggNode.Children) > 0 {
		if childNode := builder.qry.Nodes[aggNode.Children[0]]; childNode.NodeType == plan.Node_TABLE_SCAN && childNode.TableDef != nil {
			RewriteCountNotNullColToStarcount(aggNode, childNode.TableDef)
		}
	}

	preWindowHavingList, _ := splitWindowDependentHavingFilters(boundHavingList, ctx.windowTag)
	if len(preWindowHavingList) > 0 {
		var newFilterList []*plan.Expr
		var expr *plan.Expr

		for _, cond := range preWindowHavingList {
			if nodeID, expr, err = builder.flattenFilterSubqueries(nodeID, cond, ctx); err != nil {
				return
			}

			newFilterList = append(newFilterList, expr)
		}

		nodeID = builder.appendNode(&plan.Node{
			NodeType:     plan.Node_FILTER,
			Children:     []int32{nodeID},
			FilterList:   newFilterList,
			RollupFilter: rollupFilter,
		}, ctx)
	}

	for name, id := range ctx.groupByAst {
		builder.nameByColRef[[2]int32{ctx.groupTag, id}] = semanticAstDisplayName(name)
	}

	for name, id := range ctx.aggregateByAst {
		builder.nameByColRef[[2]int32{ctx.aggregateTag, id}] = semanticAstDisplayName(name)
	}

	newNodeID = nodeID
	return
}

func (builder *QueryBuilder) appendTimeWindowNode(
	ctx *BindContext,
	nodeID int32,
	boundTimeWindowOrderBy *plan.OrderBySpec,
	boundTimeWindowGroupBy *plan.Expr,
	fillType plan.Node_FillType,
	fillVals, fillCols []*Expr,
	interval, sliding, ts, wEnd *Expr,
	astTimeWindow *tree.TimeWindow,
) (newNodeID int32, err error) {
	if ctx.bindingRecurStmt() {
		err = moerr.NewInternalError(builder.GetContext(), "not support time window in recursive cte")
		return
	}

	// A GROUP BY alongside the window puts extra keys in ctx.groups next to the
	// window's own truncated timestamp. Those keys partition the window: each
	// group gets its own window sequence rather than one stream shared by all.
	// Ordering by them first is what makes each partition contiguous for the
	// operator.
	var partitionBy []*plan.Expr
	orderBy := []*plan.OrderBySpec{boundTimeWindowOrderBy}
	if tsCol := boundTimeWindowGroupBy.GetCol(); tsCol != nil {
		partitionOrderBy := make([]*plan.OrderBySpec, 0, len(ctx.groups))
		for i := range ctx.groups {
			if int32(i) == tsCol.ColPos {
				continue
			}
			partitionCol := &plan.Expr{
				Typ: ctx.groups[i].Typ,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{
						RelPos: ctx.groupTag,
						ColPos: int32(i),
					},
				},
			}
			partitionBy = append(partitionBy, partitionCol)
			partitionOrderBy = append(partitionOrderBy, &plan.OrderBySpec{
				Expr: DeepCopyExpr(partitionCol),
				Flag: plan.OrderBySpec_INTERNAL | plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_FIRST,
			})
		}
		orderBy = append(partitionOrderBy, orderBy...)
	}

	nodeID = builder.appendNode(&plan.Node{
		NodeType:              plan.Node_TIME_WINDOW,
		Children:              []int32{nodeID},
		AggList:               ctx.times,
		BindingTags:           []int32{ctx.timeTag, ctx.groupTag},
		OrderBy:               orderBy,
		Interval:              interval,
		Sliding:               sliding,
		GroupBy:               []*plan.Expr{boundTimeWindowGroupBy},
		TimeWindowPartitionBy: partitionBy,
		Timestamp:             ts,
		WEnd:                  wEnd,
		GapFillMode: func() plan.Node_GapFillMode {
			if astTimeWindow.GapFill {
				return plan.Node_GAP_FILL_PARTITION
			}
			return plan.Node_GAP_FILL_NONE
		}(),
	}, ctx)

	for name, id := range ctx.timeByAst {
		builder.nameByColRef[[2]int32{ctx.timeTag, id}] = semanticAstDisplayName(name)
	}

	if astTimeWindow.Fill != nil {
		nodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_FILL,
			Children:    []int32{nodeID},
			AggList:     fillCols,
			BindingTags: []int32{ctx.timeTag},
			FillType:    fillType,
			FillVal:     fillVals,
		}, ctx)
	}

	newNodeID = nodeID
	return
}

func (builder *QueryBuilder) appendWindowNode(
	ctx *BindContext,
	nodeID int32,
	boundHavingList []*plan.Expr,
) (newNodeID int32, err error) {
	if ctx.bindingRecurStmt() {
		err = moerr.NewInternalError(builder.GetContext(), "not support window function in recursive cte")
		return
	}

	// All windows consume the same post-aggregation input. Materialize their
	// scalar producers before the first partition or window changes its layout.
	for _, w := range ctx.windows {
		var scope *subqueryFlattenScope
		err = applyWindowInputs(w.GetW(), func(input *Expr) (*Expr, error) {
			if !hasSubquery(input) {
				return input, nil
			}
			if scope == nil {
				scope = &subqueryFlattenScope{windowInput: true}
			}
			var err error
			nodeID, input, err = builder.flattenSubqueriesWithContext(nodeID, input, ctx, false, false, false, nil, scope)
			return input, err
		})
		if err != nil {
			return 0, err
		}
	}

	for i, w := range ctx.windows {
		e := w.GetW()
		if len(e.PartitionBy) > 0 {
			partitionBy := make([]*plan.OrderBySpec, 0, len(e.PartitionBy))
			for _, p := range e.PartitionBy {
				partitionBy = append(partitionBy, &plan.OrderBySpec{
					Expr: p,
					Flag: plan.OrderBySpec_INTERNAL,
				})
			}
			nodeID = builder.appendNode(&plan.Node{
				NodeType:    plan.Node_PARTITION,
				Children:    []int32{nodeID},
				OrderBy:     partitionBy,
				BindingTags: []int32{ctx.windowTag},
			}, ctx)
		}
		nodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_WINDOW,
			Children:    []int32{nodeID},
			WinSpecList: []*Expr{w},
			WindowIdx:   int32(i),
			BindingTags: []int32{ctx.windowTag},
		}, ctx)
	}

	for name, id := range ctx.windowByAst {
		builder.nameByColRef[[2]int32{ctx.windowTag, id}] = semanticAstDisplayName(name)
	}

	_, postWindowHavingList := splitWindowDependentHavingFilters(boundHavingList, ctx.windowTag)
	if len(postWindowHavingList) > 0 {
		var newFilterList []*plan.Expr
		var expr *plan.Expr

		for _, cond := range postWindowHavingList {
			if nodeID, expr, err = builder.flattenFilterSubqueries(nodeID, cond, ctx); err != nil {
				return
			}

			newFilterList = append(newFilterList, expr)
		}

		nodeID = builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{nodeID},
			FilterList: newFilterList,
		}, ctx)
	}
	newNodeID = nodeID
	return
}

func splitWindowDependentHavingFilters(boundHavingList []*plan.Expr, windowTag int32) (preWindow []*plan.Expr, postWindow []*plan.Expr) {
	if len(boundHavingList) == 0 {
		return nil, nil
	}
	if windowTag <= 0 {
		return boundHavingList, nil
	}

	preWindow = make([]*plan.Expr, 0, len(boundHavingList))
	postWindow = make([]*plan.Expr, 0, len(boundHavingList))
	for _, cond := range boundHavingList {
		if containsTag(cond, windowTag) {
			postWindow = append(postWindow, cond)
			continue
		}
		preWindow = append(preWindow, cond)
	}

	return preWindow, postWindow
}

func (builder *QueryBuilder) flattenProjectionSubqueries(ctx *BindContext, nodeID int32, allowDemand bool, sortKeys []bool) (int32, error) {
	// Record a bare scalar before lowering replaces it with a join column.
	if len(ctx.projects) > 0 && ctx.projects[0].GetSub() != nil {
		ctx.projectsScalarMemberLabel = builder.scalarMemberLabel(ctx.projects[0])
	}
	for i, proj := range ctx.projects {
		// ORDER BY and DISTINCT can append the raw operand of a visible
		// ENUM/SET display. Both copies refer to the same subquery plan.
		// Find its slot before flattening rewrites the operand in place.
		var rawPos int32
		if fn := proj.GetF(); validMySQLSpecialDisplayCallForBuilder(fn, builder) && hasSubquery(fn.Args[1]) {
			key, err := projectExprKey(fn.Args[1])
			if err != nil {
				return 0, err
			}
			rawPos = ctx.projectByExpr[key]
		}
		// A hidden sort key needs the shared operand before LIMIT too.
		shareRaw := int(rawPos) > i
		required := allowDemand || sortKeys != nil && (sortKeys[i] || shareRaw && sortKeys[rawPos])
		var err error
		nodeID, proj, err = builder.flattenSubqueriesWithDemand(nodeID, proj, ctx, required)
		if err != nil {
			return 0, err
		}
		ctx.projects[i] = proj
		if shareRaw {
			ctx.projects[rawPos] = DeepCopyExpr(proj.GetF().Args[1])
		}
	}
	return nodeID, nil
}

// Physical scale slots follow the selected row through the same projection
// and sort as the value. Keep them out of the logical result (in particular,
// a scalar subquery must still return exactly one column).
func (builder *QueryBuilder) appendScaledProject(node *plan.Node, ctx *BindContext) int32 {
	if len(ctx.quotients.columns) == 0 {
		return builder.appendNode(node, ctx)
	}
	tag := node.BindingTags[0]
	for i := range node.ProjectList {
		pos := int32(i)
		d, ok := ctx.quotients.columns[pos]
		if !ok || d.digits == nil || scalarResultMayChangeWhenRepeated(d.digits) {
			continue
		}
		if ctx.memberConsumer == scalarMember {
			// Constants and outer references need no inner slot. For
			// mixed expressions pull up only the local inputs.
			if !exprHasColRef(d.digits) {
				continue
			}
			if hasCorrCol(node.ProjectList[i]) && !hasCorrCol(d.digits) {
				// Its value is lifted by scalar decorrelation. Keep the
				// same evaluation boundary for the matching selector.
				lift := scalarLeafLifter(func(e *Expr) *Expr {
					return builder.pullupThroughProj(ctx, node, tag, e)
				})
				d.digits = lift(d.digits)
			} else {
				d.digits = builder.pullupThroughProj(ctx, node, tag, DeepCopyExpr(d.digits))
			}
		} else {
			ref := GetColExpr(d.digits.Typ, tag, int32(len(node.ProjectList)))
			node.ProjectList = append(node.ProjectList, DeepCopyExpr(d.digits))
			d.digits = ref
		}
		ctx.quotients.columns[pos] = d
	}
	return builder.appendNode(node, ctx)
}

func (builder *QueryBuilder) appendProjectionNode(
	ctx *BindContext,
	nodeID int32,
	notCacheable bool,
	allowDemand bool,
	sortKeys []bool,
) (newNodeID int32, err error) {
	nodeID, err = builder.flattenProjectionSubqueries(ctx, nodeID, allowDemand, sortKeys)
	if err != nil {
		return
	}

	project := &plan.Node{
		NodeType:     plan.Node_PROJECT,
		ProjectList:  ctx.projects,
		Children:     []int32{nodeID},
		BindingTags:  []int32{ctx.projectTag},
		NotCacheable: notCacheable,
	}
	return builder.appendScaledProject(project, ctx), nil
}

func (builder *QueryBuilder) appendGroupingSetDistinctProjectionNode(
	ctx *BindContext,
	nodeID int32,
	resultLen int,
	notCacheable bool,
	allowDemand bool,
) (newNodeID int32, err error) {
	nodeID, err = builder.flattenProjectionSubqueries(ctx, nodeID, allowDemand, nil)
	if err != nil {
		return
	}

	originalProjects := ctx.projects
	materializedTag := builder.genNewBindTag()
	nodeID = builder.appendNode(&plan.Node{
		NodeType:     plan.Node_PROJECT,
		ProjectList:  originalProjects,
		Children:     []int32{nodeID},
		BindingTags:  []int32{materializedTag},
		NotCacheable: notCacheable,
	}, ctx)

	materializedProjects := make([]*plan.Expr, len(originalProjects))
	for i, project := range originalProjects {
		materializedProjects[i] = GetColExpr(project.Typ, materializedTag, int32(i))
	}
	normalized, normalizeErr := normalizeGroupingSetDistinctProjects(
		builder.GetContext(),
		materializedProjects[:resultLen],
		originalProjects[:resultLen],
	)
	if normalizeErr != nil {
		err = normalizeErr
		return
	}
	ctx.projects = append(normalized, materializedProjects[resultLen:]...)

	nodeID = builder.appendNode(&plan.Node{
		NodeType:     plan.Node_PROJECT,
		ProjectList:  ctx.projects,
		Children:     []int32{nodeID},
		BindingTags:  []int32{ctx.projectTag},
		NotCacheable: notCacheable,
	}, ctx)
	newNodeID = nodeID
	return
}

func (builder *QueryBuilder) appendDistinctNode(ctx *BindContext, nodeID int32) int32 {
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_DISTINCT,
		Children: []int32{nodeID},
	}, ctx)
}

func (builder *QueryBuilder) appendSortNode(ctx *BindContext, nodeID int32, boundOrderBys []*plan.OrderBySpec) int32 {
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_SORT,
		Children: []int32{nodeID},
		OrderBy:  boundOrderBys,
		SpillMem: builder.sortSpillMem,
	}, ctx)
}

// appendOrderProjectionNode computes derived keys from projected values
// (such as DISTINCT derived expressions, correlated set order keys, and UCA
// sort keys), after any DISTINCT. This avoids re-evaluating volatile
// projections (e.g. NEXTVAL()) while keeping SORT and spill paths on column
// references.
func (builder *QueryBuilder) appendOrderProjectionNode(
	ctx *BindContext,
	nodeID int32,
	boundOrderBys []*plan.OrderBySpec,
) (newNodeID int32, outputTag int32, err error) {
	needsProjection := false
	for _, orderBy := range boundOrderBys {
		col := orderBy.Expr.GetCol()
		if col == nil || col.RelPos != ctx.projectTag {
			needsProjection = true
			break
		}
	}
	if !needsProjection {
		return nodeID, ctx.projectTag, nil
	}

	outputTag = builder.genNewBindTag()
	projects := make([]*plan.Expr, 0, len(ctx.projects)+len(boundOrderBys))
	for i, project := range ctx.projects {
		projects = append(projects, GetColExpr(project.Typ, ctx.projectTag, int32(i)))
	}

	derivedByExpr := make(map[string]int32, len(boundOrderBys))
	notCacheable := false
	for _, orderBy := range boundOrderBys {
		orderExpr := orderBy.Expr
		if col := orderExpr.GetCol(); col != nil && col.RelPos == ctx.projectTag {
			orderBy.Expr = GetColExpr(orderExpr.Typ, outputTag, col.ColPos)
			continue
		}

		// Check source references, including the left operand of IN, before
		// flattening adds its own tags above the SELECT projection.
		var hasSub bool
		err = visitExecutablePlanExprTree(orderExpr, func(e *Expr) error {
			hasSub = hasSub || e.GetSub() != nil
			if col := e.GetCol(); e.GetCorr() != nil || col != nil && col.RelPos != ctx.projectTag {
				return moerr.NewInternalError(builder.GetContext(), "ORDER BY expression escaped projection scope")
			}
			return nil
		})
		if err != nil {
			return 0, 0, err
		}
		key, keyErr := projectExprKey(orderExpr)
		if keyErr != nil {
			return 0, 0, keyErr
		}
		pos, exists := derivedByExpr[key]
		if !exists {
			if hasSub {
				nodeID, orderExpr, err = builder.flattenSubqueriesWithDemand(nodeID, orderExpr, ctx, true)
				if err != nil {
					return 0, 0, err
				}
			}
			pos = int32(len(projects))
			derivedByExpr[key] = pos
			projects = append(projects, orderExpr)
			if detectedExprWhetherTimeRelated(orderExpr, builder) {
				notCacheable = true
			}
		}
		orderBy.Expr = GetColExpr(orderExpr.Typ, outputTag, pos)
	}

	newNodeID = builder.appendScaledProject(&plan.Node{
		NodeType:     plan.Node_PROJECT,
		ProjectList:  projects,
		Children:     []int32{nodeID},
		BindingTags:  []int32{outputTag},
		NotCacheable: notCacheable,
	}, ctx)
	return newNodeID, outputTag, nil
}

// A materialized SET is read back by name. With an empty member (or
// duplicate labels) that can differ from the representative input bitmap.
// Do this after grouping, DISTINCT and sorting, never on the source key.
// An explicitly collated display remains a string at the result boundary.
func ambiguousSetDisplay(expr *Expr) bool {
	return !hasExplicitCollation(expr) && isSetDisplayValueExpr(expr) && !mysqlSpecialOrderTypeReversible(&expr.GetF().Args[1].Typ)
}

func (builder *QueryBuilder) materializedSetBitmap(display *Expr, domain Type) (*Expr, error) {
	// Use the visible string even when its raw input remains accessible.
	member, err := BindFuncExprImplByPlanExpr(builder.GetContext(), moSetCastValueToIndexFun, mysqlSpecialTypeArgs(&domain, display))
	if err != nil {
		return nil, err
	}
	domain.NotNullable = display.Typ.NotNullable
	member.Typ = domain
	return member, nil
}

func (builder *QueryBuilder) appendResultProjectionNode(
	ctx *BindContext, nodeID int32, resultLen int, sourceTag int32, restoreMember bool,
) (int32, error) {
	node := builder.qry.Nodes[nodeID]
	// DISTINCT/GROUP BY materialize labels. LIMIT does so for a derived
	// table, but never for a write's input projection. In particular, an
	// ordered DELETE needs the original bitmap to remove its index entry.
	// GROUPING SETS branches carry internal sort keys to the enclosing UNION.
	materialize := restoreMember && !ctx.isGroupingSet &&
		(ctx.memberConsumer == derivedMember || ctx.memberConsumer == projectedMember || ctx.memberConsumer == unionAllMember) &&
		(ctx.isDistinct || len(ctx.groups) > 0 || (ctx.memberConsumer == derivedMember && node.Limit != nil))
	if node.NodeType == plan.Node_PROJECT && (!materialize || !slices.ContainsFunc(ctx.projects[:resultLen], ambiguousSetDisplay)) {
		ctx.results = ctx.projects
		return nodeID, nil
	}
	for i, expr := range ctx.projects[:resultLen] {
		// UPDATE resolves DEFAULT against its target column after row
		// selection. Forward the marker itself, not its boolean slot.
		if isDefaultValExpr(expr) {
			ctx.results = append(ctx.results, expr)
			continue
		}
		pos := int32(i)
		if materialize && ambiguousSetDisplay(expr) {
			member, err := builder.materializedSetBitmap(GetColExpr(expr.Typ, sourceTag, pos), expr.GetF().Args[1].Typ)
			if err != nil {
				return 0, err
			}
			ctx.results = append(ctx.results, member)
			continue
		}
		if raw, ok := ctx.mysqlSpecialRawProjectPositions[pos]; ok && restoreMember && !hasExplicitCollation(expr) {
			pos = raw
		}
		// The transparent result slot after ORDER BY or DISTINCT must
		// retain the original expression's collation precedence.
		ref := GetColExpr(*projectedColumnType(ctx.projects[pos]), sourceTag, pos)
		// HAVING read the shared, unrounded slot. Apply its visible type in
		// the existing result projection without re-evaluating the alias.
		if display, ok := ctx.quotients.columns[pos]; ok && !ctx.division.working {
			var err error
			ref, err = appendCastBeforeExpr(builder.GetContext(), ref, display.typ)
			if err != nil {
				return 0, err
			}
		}
		ctx.results = append(ctx.results, ref)
	}

	ctx.resultTag = builder.genNewBindTag()
	project := &plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: ctx.results,
		Children:    []int32{nodeID},
		BindingTags: []int32{ctx.resultTag},
	}
	return builder.appendScaledProject(project, ctx), nil
}

type helpFunc struct {
	interval *tree.FuncExpr
	sliding  *tree.FuncExpr
	truncate *tree.FuncExpr
	dateAdd  *tree.FuncExpr
}

func makeHelpFuncForTimeWindow(astTimeWindow *tree.TimeWindow) (*helpFunc, error) {
	h := &helpFunc{}

	name := tree.NewUnresolvedColName("interval")
	arg2 := tree.NewTimeUnitExpr(astTimeWindow.Interval.Unit)
	h.interval = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(name),
		Exprs: tree.Exprs{astTimeWindow.Interval.Val, arg2},
	}

	expr := h.interval

	if astTimeWindow.Sliding != nil {
		name = tree.NewUnresolvedColName("interval")
		arg2 = tree.NewTimeUnitExpr(astTimeWindow.Sliding.Unit)
		h.sliding = &tree.FuncExpr{
			Func:  tree.FuncName2ResolvableFunctionReference(name),
			Exprs: tree.Exprs{astTimeWindow.Sliding.Val, arg2},
		}

		name = tree.NewUnresolvedColName("mo_win_divisor")
		div := &tree.FuncExpr{
			Func:  tree.FuncName2ResolvableFunctionReference(name),
			Exprs: tree.Exprs{h.interval, h.sliding},
		}

		name = tree.NewUnresolvedColName("interval")
		arg2 = tree.NewTimeUnitExpr("second")
		expr = &tree.FuncExpr{
			Func:  tree.FuncName2ResolvableFunctionReference(name),
			Exprs: tree.Exprs{div, arg2},
		}
	}

	name = tree.NewUnresolvedColName("mo_win_truncate")
	h.truncate = &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(name),
		Exprs: tree.Exprs{astTimeWindow.Interval.Col, expr},
	}

	if astTimeWindow.Sliding == nil {
		name = tree.NewUnresolvedColName("date_add")
		h.dateAdd = &tree.FuncExpr{
			Func:  tree.FuncName2ResolvableFunctionReference(name),
			Exprs: tree.Exprs{h.truncate, h.interval},
		}
	}
	return h, nil
}

func appendSelectList(
	builder *QueryBuilder,
	ctx *BindContext,
	selectList tree.SelectExprs, exprs ...tree.SelectExpr) (tree.SelectExprs, error) {
	accountId, err := builder.compCtx.GetAccountId()
	if err != nil {
		return nil, err
	}
	for _, selectExpr := range exprs {
		start := len(selectList)
		switch expr := selectExpr.Expr.(type) {
		case tree.UnqualifiedStar:
			cols, names, err := ctx.unfoldStar(builder.GetContext(), "", "", accountId == catalog.System_Account)
			if err != nil {
				return nil, err
			}
			for i, name := range names {
				selectList = append(selectList, cols[i])
				ctx.headings = append(ctx.headings, name)
			}

		case *tree.SampleExpr:
			var err error
			if err = ctx.sampleFunc.GenerateSampleFunc(expr); err != nil {
				return nil, err
			}

			oldLen := len(selectList)
			columns, isStar := expr.GetColumns()
			if isStar {
				if selectList, err = appendSelectList(builder, ctx, selectList, tree.SelectExpr{Expr: tree.UnqualifiedStar{}}); err != nil {
					return nil, err
				}
			} else {
				for _, column := range columns {
					if selectList, err = appendSelectList(builder, ctx, selectList, tree.SelectExpr{Expr: column}); err != nil {
						return nil, err
					}
				}
			}

			// deal with alias.
			sampleCount := len(selectList) - oldLen
			if selectExpr.As != nil && !selectExpr.As.Empty() {
				if sampleCount != 1 {
					return nil, moerr.NewSyntaxError(builder.GetContext(), "sample multi columns cannot have alias")
				}
				ctx.headings[len(ctx.headings)-1] = selectExpr.As.Origin()
				selectList[len(selectList)-1].As = selectExpr.As
			}

			ctx.sampleFunc.SetStartOffset(oldLen, sampleCount)

		case *tree.UnresolvedName:
			if expr.Star {
				// Star names omit the '*' part, so db.table.* occupies slots 1 and 0.
				cols, names, err := ctx.unfoldStar(builder.GetContext(), expr.TblName(), expr.ColName(), accountId == catalog.System_Account)
				if err != nil {
					return nil, err
				}
				selectList = append(selectList, cols...)
				ctx.headings = append(ctx.headings, names...)
			} else {
				if selectExpr.As != nil && !selectExpr.As.Empty() {
					ctx.headings = append(ctx.headings, selectExpr.As.Origin())
				} else {
					ctx.headings = append(ctx.headings, expr.ColNameOrigin())
				}

				newExpr, err := ctx.qualifyColumnNames(expr, NoAlias)
				if err != nil {
					return nil, err
				}

				selectList = append(selectList, tree.SelectExpr{
					Expr: newExpr,
					As:   selectExpr.As,
				})
			}
		case *tree.NumVal:
			if expr.ValType == tree.P_null {
				// SELECT exposes an untyped NULL as text. Do not rewrite the
				// caller's AST: it can also be used by SET or a prepared plan.
				copy := *expr
				copy.ValType = tree.P_nulltext
				expr = &copy
			}

			if selectExpr.As != nil && !selectExpr.As.Empty() {
				ctx.headings = append(ctx.headings, selectExpr.As.Origin())
			} else {
				ctx.headings = append(ctx.headings, tree.String(expr, dialect.MYSQL))
			}

			selectList = append(selectList, tree.SelectExpr{
				Expr: expr,
				As:   selectExpr.As,
			})
		default:
			if selectExpr.As != nil && !selectExpr.As.Empty() {
				ctx.headings = append(ctx.headings, selectExpr.As.Origin())
			} else {
				// Parentheses may carry COLLATE. Strip them for the heading
				// only, keeping the complete expression for binding.
				headingExpr := unwrapParenExpr(expr)
				if selectExpr.DisplayExpr != nil {
					headingExpr = unwrapParenExpr(selectExpr.DisplayExpr)
				}
				if heading, ok := nameConstHeading(headingExpr); ok {
					ctx.headings = append(ctx.headings, heading)
				} else {
					ctx.headings = append(ctx.headings, tree.String(headingExpr, dialect.MYSQL))
				}
			}

			newExpr, err := ctx.qualifyColumnNames(expr, NoAlias)
			if err != nil {
				return nil, err
			}

			selectList = append(selectList, tree.SelectExpr{
				Expr: newExpr,
				As:   selectExpr.As,
			})
		}
		if ctx.normalizeGroupingSetDistinct {
			// Qualification of a bare merged USING column and unqualified
			// star expansion emit COALESCE directly. Record these origins
			// before preprocessing loses the distinction from a user function.
			_, isStar := unwrapParenExpr(selectExpr.Expr).(tree.UnqualifiedStar)
			_, isBare := bareUnresolvedName(selectExpr.Expr)
			if isStar || isBare {
				for i := start; i < len(selectList); i++ {
					if _, merged := selectList[i].Expr.(*tree.FuncExpr); merged {
						key := windowExprAstKey(selectList[i].Expr)
						if _, exists := ctx.projectColByAst[key]; !exists {
							ctx.projectColByAst[key] = int32(i)
						}
					}
				}
			}
		}
	}
	return selectList, nil
}

func nameConstHeading(expr tree.Expr) (string, bool) {
	fn, ok := expr.(*tree.FuncExpr)
	if !ok || fn.FuncName == nil || !strings.EqualFold(fn.FuncName.Origin(), "name_const") || len(fn.Exprs) != 2 {
		return "", false
	}

	nameExpr := fn.Exprs[0]
	for {
		paren, ok := nameExpr.(*tree.ParenExpr)
		if !ok {
			break
		}
		nameExpr = paren.Expr
	}

	name, ok := nameExpr.(*tree.NumVal)
	if !ok || !validNameConstNameLiteral(name) {
		return "", false
	}
	return name.String(), true
}

func validNameConstNameLiteral(name *tree.NumVal) bool {
	switch name.ValType {
	case tree.P_null, tree.P_nulltext, tree.P_star:
		return false
	default:
		return true
	}
}

func bindProjectionList(
	ctx *BindContext,
	projectionBinder *ProjectionBinder,
	selectList tree.SelectExprs,
	branchOrders *groupingSetBranchOrders,
) error {
	ctx.binder = projectionBinder
	bindExpr := func(ast tree.Expr, pos int) (*plan.Expr, error) {
		if ctx.repeatedUpdateAssignments != nil {
			return ctx.repeatedUpdateAssignments.bindProjection(ctx, projectionBinder, ast, pos)
		}
		return bindProjectionExprWithNumericTarget(ctx, projectionBinder, ast, pos)
	}

	sampleRangeLeft, sampleRangeRight := ctx.sampleFunc.start, ctx.sampleFunc.start+ctx.sampleFunc.offset
	if ctx.sampleFunc.hasSampleFunc {
		// IF sample function exists, we should bind the sample column first.
		sampleList, err := ctx.sampleFunc.BindSampleColumn(ctx, projectionBinder, selectList[sampleRangeLeft:sampleRangeRight])
		if err != nil {
			return err
		}

		for i := range selectList[:sampleRangeLeft] {
			expr, err := bindExpr(selectList[i].Expr, i)
			if err != nil {
				return err
			}
			ctx.projects = append(ctx.projects, expr)
		}
		ctx.projects = append(ctx.projects, sampleList...)
	}

	var skipHidden map[int]bool
	for i := range selectList[sampleRangeRight:] {
		projectIdx := sampleRangeRight + i
		if branchOrders != nil && branchOrders.hiddenCount > 0 &&
			projectIdx == len(selectList)-branchOrders.hiddenCount {
			skipHidden = branchOrders.prepare(projectionBinder, projectIdx)
		}
		if skipHidden[projectIdx] {
			ctx.projects = append(ctx.projects, makePlan2Int64ConstExprWithType(0))
			continue
		}
		expr, err := bindExpr(selectList[projectIdx].Expr, projectIdx)
		if err != nil {
			return err
		}

		ctx.projects = append(ctx.projects, expr)
	}
	if assignments := ctx.repeatedUpdateAssignments; assignments != nil {
		if len(ctx.projects) != assignments.width {
			return moerr.NewInternalErrorNoCtx("invalid repeated UPDATE projection width")
		}
		ctx.projects = append(ctx.projects, assignments.source.project.ProjectList[assignments.width:]...)
	}
	return nil
}

func bindProjectionExprWithNumericTarget(
	ctx *BindContext,
	projectionBinder *ProjectionBinder,
	astExpr tree.Expr,
	projectIdx int,
) (*plan.Expr, error) {
	if projectIdx < len(ctx.numericProjectionTypes) {
		target := ctx.numericProjectionTypes[projectIdx]
		if target.Id != 0 {
			projectionBinder.numericTargetType = &target
			defer func() { projectionBinder.numericTargetType = nil }()
		}
	}
	// A bare HAVING alias is evaluated once, in its projected slot. Its
	// truth value is needed before the result is rounded for display.
	having := projectionBinder.havingBinder
	testsAlias := having != nil && having.rowAlias != nil && int(having.rowAlias.idx) == projectIdx
	if !ctx.division.working && !testsAlias {
		return projectionBinder.BindExpr(astExpr, 0, true)
	}
	outer := projectionBinder.division
	projectionBinder.division = divisionContext{working: true}
	defer func() { projectionBinder.division = outer }()
	expr, err := projectionBinder.BindExpr(astExpr, 0, true)
	if err != nil {
		return nil, err
	}
	display, tracked := projectionBinder.division.display[expr]
	// A membership test or HAVING alias consumes the result itself. Only
	// a subsequent numeric operand needs a physical scale slot.
	var scale selectedScale
	derived := ctx.memberConsumer == derivedMember || ctx.memberConsumer == unionAllMember
	if ctx.division.working && (derived || ctx.memberConsumer == scalarMember) &&
		(display.inputs != nil || display.digits != nil) {
		op, err := projectionBinder.prepareDivisionOperand(expr)
		if err != nil {
			return nil, err
		}
		expr, scale = op.value, op.selectedScale
	}
	if tracked && (testsAlias || ctx.isDistinct || ctx.memberConsumer == scalarMember || derived) {
		column := divisionDisplay{typ: display.typ, selectedScale: scale}
		if ctx.quotients.columns == nil {
			ctx.quotients.columns = make(map[int32]divisionDisplay)
		}
		ctx.quotients.columns[int32(projectIdx)] = column
	}
	return expr, err
}

func (builder *QueryBuilder) appendStep(nodeID int32) int32 {
	stepPos := len(builder.qry.Steps)
	builder.qry.Steps = append(builder.qry.Steps, nodeID)
	return int32(stepPos)
}

// Keep the predicate on the exact input rows that require evaluation.
func (builder *QueryBuilder) appendRowBoundFilter(bindCtx *BindContext, input int32, filters, projection []*plan.Expr) int32 {
	if builder.rowBoundFilters == nil {
		builder.rowBoundFilters = make(map[int32]struct{})
	}
	// Register the next node before appendNode calculates its statistics.
	builder.rowBoundFilters[int32(len(builder.qry.Nodes))] = struct{}{}
	return builder.appendNode(&plan.Node{
		NodeType:    plan.Node_FILTER,
		Children:    []int32{input},
		FilterList:  filters,
		ProjectList: projection,
	}, bindCtx)
}

func (builder *QueryBuilder) appendNode(node *plan.Node, ctx *BindContext) int32 {
	nodeID := int32(len(builder.qry.Nodes))
	if ctx != nil && ctx.publishedView == nil && len(ctx.viewChain) > 0 {
		if len(node.OriginViews) == 0 {
			node.OriginViews = append([]string{}, ctx.viewChain...)
		}
		if node.DirectView == "" {
			node.DirectView = ctx.directView
		}
	}
	node.NodeId = nodeID
	builder.qry.Nodes = append(builder.qry.Nodes, node)
	builder.ctxByNode = append(builder.ctxByNode, ctx)
	ReCalcNodeStats(nodeID, builder, false, true, true)
	for _, tag := range node.BindingTags {
		builder.tag2NodeID[tag] = nodeID
	}
	return nodeID
}

func (builder *QueryBuilder) rewriteRightJoinToLeftJoin(nodeID int32) {
	node := builder.qry.Nodes[nodeID]

	for i := range node.Children {
		builder.rewriteRightJoinToLeftJoin(node.Children[i])
	}

	if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_RIGHT {
		node.JoinType = plan.Node_LEFT
		node.Children[0], node.Children[1] = node.Children[1], node.Children[0]
	}
}

func (builder *QueryBuilder) buildFrom(stmt tree.TableExprs, ctx *BindContext, isRoot bool) (int32, error) {
	if len(stmt) == 1 {
		return builder.buildTable(stmt[0], ctx, nil)
	}
	return 0, moerr.NewInternalError(ctx.binder.GetContext(), "stmt's length should be zero")
	// for now, stmt'length always be zero. if someday that change in parser, you should uncomment these codes
	// leftCtx := NewBindContext(builder, ctx)
	// leftChildID, err := builder.buildTable(stmt[0], leftCtx)
	// if err != nil {
	// 	return 0, err
	// }

	// for i := 1; i < len(stmt); i++ {
	// 	rightCtx := NewBindContext(builder, ctx)
	// 	rightChildID, err := builder.buildTable(stmt[i], rightCtx)
	// 	if err != nil {
	// 		return 0, err
	// 	}

	// 	leftChildID = builder.appendNode(&plan.Node{
	// 		NodeType: plan.Node_JOIN,
	// 		Children: []int32{leftChildID, rightChildID},
	// 		JoinType: plan.Node_INNER,
	// 	}, nil)

	// 	if i == len(stmt)-1 {
	// 		builder.ctxByNode[leftChildID] = ctx
	// 		err = ctx.mergeContexts(leftCtx, rightCtx)
	// 		if err != nil {
	// 			return 0, err
	// 		}
	// 	} else {
	// 		newCtx := NewBindContext(builder, ctx)
	// 		builder.ctxByNode[leftChildID] = newCtx
	// 		err = newCtx.mergeContexts(leftCtx, rightCtx)
	// 		if err != nil {
	// 			return 0, err
	// 		}
	// 		leftCtx = newCtx
	// 	}
	// }

	// return leftChildID, err
}

func (builder *QueryBuilder) splitRecursiveMember(
	stmt *tree.SelectStatement,
	name string,
	stmts *[]tree.SelectStatement,
) (*tree.SelectStatement, bool, error) {
	var distinctMode *bool
	left, err := builder.splitRecursiveMemberWithMode(stmt, name, stmts, &distinctMode)
	if err != nil {
		return left, false, err
	}
	return left, distinctMode != nil && *distinctMode, nil
}

func (builder *QueryBuilder) splitRecursiveMemberWithMode(
	stmt *tree.SelectStatement,
	name string,
	stmts *[]tree.SelectStatement,
	distinctMode **bool,
) (*tree.SelectStatement, error) {
	ok, left, distinct, err := builder.checkRecursiveCTE(stmt, name, stmts)
	if !ok || err != nil {
		return left, err
	}
	if *distinctMode == nil {
		mode := distinct
		*distinctMode = &mode
	} else if **distinctMode != distinct {
		return left, moerr.NewParseError(
			builder.GetContext(),
			"mixing UNION ALL and UNION DISTINCT in recursive cte is not supported",
		)
	}
	return builder.splitRecursiveMemberWithMode(left, name, stmts, distinctMode)
}

func (builder *QueryBuilder) checkRecursiveCTE(
	left *tree.SelectStatement,
	name string,
	stmts *[]tree.SelectStatement,
) (bool, *tree.SelectStatement, bool, error) {
	if u, ok := (*left).(*tree.UnionClause); ok {
		if u.Type != tree.UNION {
			return false, left, false, nil
		}

		rt, ok := u.Right.(*tree.SelectClause)
		if !ok {
			return false, left, false, nil
		}

		count, err := builder.checkRecursiveTable(rt.From.Tables[0], name)
		if err != nil && count > 0 {
			return false, left, false, err
		}
		if count == 0 {
			return false, left, false, nil
		}
		if count > 1 {
			return false, left, false, moerr.NewParseErrorf(builder.GetContext(), "unsupport multiple recursive table expr in recursive CTE: %T", left)
		}
		*stmts = append(*stmts, u.Right)
		return true, &u.Left, !u.All, nil
	}
	return false, left, false, nil
}

func (builder *QueryBuilder) checkRecursiveTable(stmt tree.TableExpr, name string) (int, error) {
	switch tbl := stmt.(type) {
	case *tree.Select:
		return 0, moerr.NewParseErrorf(builder.GetContext(), "unsupport SUBQUERY in recursive CTE: %T", stmt)

	case *tree.TableName:
		table := string(tbl.ObjectName)
		if table == name {
			return 1, nil
		}
		return 0, nil

	case *tree.JoinTableExpr:
		var err, err0 error
		if tbl.JoinType == tree.JOIN_TYPE_LEFT || tbl.JoinType == tree.JOIN_TYPE_RIGHT || tbl.JoinType == tree.JOIN_TYPE_FULL || tbl.JoinType == tree.JOIN_TYPE_NATURAL_LEFT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_RIGHT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_FULL {
			err0 = moerr.NewParseErrorf(builder.GetContext(), "unsupport outer join (LEFT/RIGHT/FULL) in recursive CTE: %T", stmt)
		}
		c1, err1 := builder.checkRecursiveTable(tbl.Left, name)
		c2, err2 := builder.checkRecursiveTable(tbl.Right, name)
		if err0 != nil {
			err = err0
		} else if err1 != nil {
			err = err1
		} else {
			err = err2
		}
		c := c1 + c2
		return c, err

	case *tree.TableFunction:
		return 0, nil

	case *tree.ParenTableExpr:
		return builder.checkRecursiveTable(tbl.Expr, name)

	case *tree.AliasedTableExpr:
		return builder.checkRecursiveTable(tbl.Expr, name)

	default:
		return 0, nil
	}
}

func getSelectTree(s *tree.Select) *tree.Select {
	switch stmt := s.Select.(type) {
	case *tree.ParenSelect:
		return getSelectTree(stmt.Select)
	default:
		return s
	}
}

func (builder *QueryBuilder) bindView(
	ctx *BindContext,
	tableDef *TableDef,
	snapshot *Snapshot,
	obj *ObjectRef,
	schema, table string,
) (nodeID int32, err error) {
	return builder.bindViewDefinition(ctx, tableDef, snapshot, obj, schema, table, nil)
}

func (builder *QueryBuilder) bindViewDefinition(ctx *BindContext, tableDef *TableDef, snapshot *Snapshot, obj *ObjectRef, schema, table string, scope *publishedViewScope) (nodeID int32, err error) {
	viewDefString := tableDef.GetViewSql().GetView()
	if viewDefString == "" {
		return 0, nil
	}
	viewCtx := NewBindContext(builder, nil)
	viewCtx.remapOption = mandatoryRewrites(ctx.remapOption)
	if viewCtx.remapOption != nil && (IsSnapshotValid(snapshot) || obj.PubInfo != nil) {
		return 0, moerr.NewNotSupported(builder.GetContext(), "historical or published view cannot enforce active role rules")
	}
	viewCtx.snapshot = snapshot
	viewCtx.lower = ctx.lower
	viewCtx.publishedView = scope
	if obj.PubInfo != nil {
		viewCtx.viewSubscription = obj
	}
	if scope != nil {
		// ViewData has no creation-time table-name mode. Parse exactly and
		// admit only names with the same binding under the supported modes.
		viewCtx.lower = 0
		// Contexts survive through optimization; the lexical resolver does not.
		defer func() { scope.access = PublishedViewBindingAccess{} }()
	}

	viewData := ViewData{}
	err = json.Unmarshal([]byte(viewDefString), &viewData)
	if err != nil {
		return 0, err
	}

	parserSQLMode := legacyViewParserSQLMode
	if viewData.SQLMode != nil {
		parserSQLMode = *viewData.SQLMode
	}
	originStmts, err := mysql.ParseWithSQLMode(builder.GetContext(), viewData.Stmt, viewCtx.lower, parserSQLMode)
	defer func() {
		for _, s := range originStmts {
			s.Free()
		}
	}()
	if err != nil {
		return 0, err
	}
	if len(originStmts) == 0 || scope != nil && len(originStmts) != 1 {
		return 0, moerr.NewParseError(builder.GetContext(), "can not get a unique view statement")
	}
	viewStmt, ok := originStmts[0].(*tree.CreateView)

	// No createview stmt, check alterview stmt.
	if !ok {
		alterstmt, ok := originStmts[0].(*tree.AlterView)
		viewStmt = &tree.CreateView{}
		if !ok {
			return 0, moerr.NewParseError(builder.GetContext(), "can not get view statement")
		}
		viewStmt.Name = alterstmt.Name
		viewStmt.ColNames = alterstmt.ColNames
		viewStmt.AsSource = alterstmt.AsSource
	}

	defaultDatabase := viewData.DefaultDatabase
	if scope != nil {
		if scope.depth == 1 && scope.access.ClassifySource != nil && viewData.SecurityType != "" && !strings.EqualFold(viewData.SecurityType, "DEFINER") {
			return 0, publishedViewBindingUnsupported(builder.GetContext())
		}
		admission := publishedViewAdmission{builder: builder, defaultDatabase: defaultDatabase}
		if scope.access.ClassifySource != nil {
			// Check the whole definition before binding any edge, so JOIN
			// order cannot decide whether ordinary binding is still possible.
			admission.sourceDB = builder.publishedViews.requirements[scope.occurrence].Database
		}
		name := viewStmt.Name
		if name == nil || string(name.Name()) != table ||
			(name.ExplicitSchema && string(name.Schema()) != obj.SchemaName) ||
			!admission.tableAllowed(name) {
			return 0, publishedViewBindingUnsupported(builder.GetContext())
		}
		if !admission.selectAllowed(viewStmt.AsSource) {
			return 0, publishedViewBindingUnsupported(builder.GetContext())
		}
	} else if obj.PubInfo != nil {
		defaultDatabase = obj.SubscriptionName
	}
	viewCtx.defaultDatabase = defaultDatabase
	viewKey := objectkey.Encode(schema, table)
	viewKeyWithSnapshot := viewKey
	if IsSnapshotValid(snapshot) {
		viewKeyWithSnapshot = FormatViewKeyWithSnapshot(viewKey, snapshot)
	}
	viewDependencyKey, err := FormatViewDependencyKey(schema, table, snapshot)
	if err != nil {
		return 0, err
	}
	// The authorization chain needs the logical account and the snapshot
	// actually used by Resolve, which may differ from the written hint.
	viewPrivilegeKey := viewDependencyKey
	if resolver, ok := builder.compCtx.(interface {
		ResolveViewPrivilegeSnapshot(*Snapshot) (uint32, *Snapshot, error)
	}); ok {
		account, effectiveSnapshot, resolveErr := resolver.ResolveViewPrivilegeSnapshot(snapshot)
		if resolveErr != nil {
			return 0, resolveErr
		}
		viewPrivilegeKey, err = FormatViewPrivilegeKey(schema, table, effectiveSnapshot, account)
		if err != nil {
			return 0, err
		}
	}
	if ctx != nil && ctx.directView != "" {
		viewCtx.directView = ctx.directView
	} else {
		viewCtx.directView = viewKeyWithSnapshot
	}
	if ctx != nil && len(ctx.viewChain) > 0 {
		viewCtx.viewChain = append(append([]string{}, ctx.viewChain...), viewPrivilegeKey)
	} else {
		viewCtx.viewChain = []string{viewPrivilegeKey}
	}

	// A view starts a new SQL name scope, so walking BindContext.parent
	// misses cycles. Track only active expansions on this builder, using
	// the effective account and snapshot already resolved for privileges.
	if _, active := builder.activeViews[viewPrivilegeKey]; active {
		return 0, moerr.NewParseErrorf(builder.GetContext(), "view %s references itself", table)
	}
	if builder.activeViews == nil {
		builder.activeViews = make(map[string]struct{})
	}
	builder.activeViews[viewPrivilegeKey] = struct{}{}
	defer delete(builder.activeViews, viewPrivilegeKey)
	viewCtx.cteName = table
	viewCtx.cteDatabase = schema
	viewCtx.memberConsumer = derivedMember

	// A view body is a nested SELECT and must not inherit the outer FOR UPDATE
	// state. Otherwise the view body could emit its own LOCK_OP (e.g. above an
	// ORDER BY/LIMIT inside the view) on top of the outer LOCK_OP, locking
	// rows that fall outside the final result set.
	savedIsForUpdate := builder.isForUpdate
	builder.isForUpdate = false
	savedMode := builder.viewBindingMode
	// Views persisted before MySQL 8.0 RIGHT JOIN USING star ordering omit this
	// flag and expect the released left-then-right non-common expansion order.
	builder.legacyRightJoinUsingStar = !viewData.RightJoinUsingStarOrder
	builder.legacyIntegerCast = !viewData.IntegerCastDiagnostics
	// Missing on v4.2.9. Bind the entire SELECT in the saved mode, including
	// filters and joins whose results cannot be recovered by a projection cast.
	builder.legacyEpoch = !viewData.FreshEpochSemantics
	defer func() {
		builder.isForUpdate = savedIsForUpdate
		builder.viewBindingMode = savedMode
	}()
	previousWarningContext := builder.compCtx.GetContext()
	builder.compCtx.SetContext(WithJSONMergeWarningOrigin(
		previousWarningContext, JSONMergeWarningStoredView))
	defer builder.compCtx.SetContext(previousWarningContext)

	source, cleanup, err := builder.appendQueryPublicationMetadata(viewStmt.AsSource, tableDef, obj, snapshot)
	if err != nil {
		return 0, err
	}
	defer cleanup()
	nodeID, err = builder.bindSelect(source, viewCtx, false)
	if err != nil {
		return
	}
	if source != viewStmt.AsSource {
		// The stored view and the QUERY metadata source have independent
		// bindings. Keep consumer filters on the unified row projection.
		nodeID = builder.appendNode(&Node{
			NodeType: plan.Node_FILTER, Children: []int32{nodeID}, QueryPublicationBarrier: true,
			FilterList: []*Expr{MakePlan2BoolConstExprWithType(true)},
		}, viewCtx)
	}
	if len(viewStmt.ColNames) > 0 {
		if len(viewStmt.ColNames) != len(viewCtx.headings) {
			return 0, moerr.NewViewWrongList(builder.GetContext())
		}
		for i, colName := range viewStmt.ColNames {
			viewCtx.headings[i] = string(colName)
		}
	}
	if scope != nil {
		visible := make([]*ColDef, 0, len(tableDef.Cols))
		for _, col := range tableDef.Cols {
			if !col.Hidden {
				visible = append(visible, col)
			}
		}
		step := int32(len(builder.qry.Steps))
		nodeID, err = builder.finishPublishedViewOutput(nodeID, viewCtx, visible)
		if err != nil {
			return 0, err
		}
		req := &builder.publishedViews.requirements[scope.occurrence]
		req.Step, req.Consumer = step, builder.qry.Nodes[nodeID].Children[0]
		builder.qry.Nodes[builder.qry.Steps[step]].ExtraOptions = PublishedViewStreamOption
		builder.qry.Nodes[req.Consumer].ExtraOptions = PublishedViewStreamOption
		for _, slot := range builder.qry.Nodes[req.Consumer].ProjectList {
			req.Output = append(req.Output, slot.Typ)
		}
		if req.Parent < 0 || req.Named {
			ctx.recordViews([]string{viewDependencyKey})
		}
	} else {
		ctx.recordViews([]string{viewDependencyKey})
	}
	ctx.recordViews(viewCtx.views)
	if !builder.isPrepareStatement {
		// PREPARE collects view schemas from the binding context. Text plans
		// need the same dependency after expansion removes the view's scan.
		builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies,
			prepareSchemaRefWithSnapshot(obj, tableDef, snapshot))
	}
	return
}

// ViewData persisted before parser SQL mode was recorded used MatrixOne's
// legacy grammar where || meant concat.
const legacyViewParserSQLMode = "PIPES_AS_CONCAT"

type tableFunctionInput struct {
	nodeID               int32
	argCtx               *BindContext
	attachExecutionChild bool
}

// normalizeTransparentCorrelatedDerivedTable lets a correlation pass through
// one derived-table query block when that block contains transparent
// PROJECT/FILTER and set-operation nodes over TABLE_SCANs. It does not make a
// same-level FROM reference lateral: a correlation owned by the immediate FROM
// context remains rejected.  Binder-less derived contexts do not increment
// CorrColRef.Depth, so ownership, rather than depth alone, distinguishes that
// case from a reference to an ancestor outside the derived chain.
//
// Analysis is completed before any CorrColRef is changed so unsupported shapes
// cannot leave a partially normalized plan behind.
func (builder *QueryBuilder) normalizeTransparentCorrelatedDerivedTable(
	nodeID int32,
	ctx *BindContext,
) error {
	corrRefs := make(map[*plan.CorrColRef]struct{})
	var setBoundaries []int32
	if !builder.analyzeTransparentCorrelatedDerivedTable(nodeID, ctx, corrRefs, &setBoundaries) || len(corrRefs) == 0 {
		return moerr.NewNYI(builder.GetContext(), "correlated subquery in FROM clause")
	}

	for corr := range corrRefs {
		if corr.Depth > 1 {
			corr.Depth--
		}
	}
	ctx.isCorrelated = true
	// Retain the boundaries newly admitted by this normalization so later
	// planning can apply their correlation and hash-equality requirements.
	if len(setBoundaries) > 0 {
		builder.hasCorrelatedSet = true
		if builder.correlatedDerivedSetBoundary == nil {
			builder.correlatedDerivedSetBoundary = make(map[int32]struct{}, len(setBoundaries))
		}
		for _, id := range setBoundaries {
			builder.correlatedDerivedSetBoundary[id] = struct{}{}
		}
	}
	return nil
}

func (builder *QueryBuilder) analyzeTransparentCorrelatedDerivedTable(
	nodeID int32,
	ctx *BindContext,
	corrRefs map[*plan.CorrColRef]struct{},
	setBoundaries *[]int32,
) bool {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}

	node := builder.qry.Nodes[nodeID]
	if node == nil || len(node.OnList) > 0 || len(node.GroupBy) > 0 || len(node.AggList) > 0 ||
		len(node.WinSpecList) > 0 || len(node.OrderBy) > 0 || len(node.TblFuncExprList) > 0 ||
		node.Limit != nil || node.Offset != nil || node.RankOption != nil {
		return false
	}

	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_DISTINCT:
		if len(node.Children) != 1 || len(node.FilterList) > 0 || len(node.BlockFilterList) > 0 {
			return false
		}
		for _, expr := range node.ProjectList {
			if !transparentDerivedLocalExpr(expr) {
				return false
			}
		}
		if node.NodeType == plan.Node_DISTINCT {
			*setBoundaries = append(*setBoundaries, nodeID)
		}
		return builder.analyzeTransparentCorrelatedDerivedTable(node.Children[0], ctx, corrRefs, setBoundaries)

	case plan.Node_FILTER:
		if len(node.Children) != 1 || len(node.ProjectList) > 0 || len(node.BlockFilterList) > 0 {
			return false
		}
		for _, expr := range node.FilterList {
			if !analyzeTransparentDerivedFilter(expr, ctx, corrRefs) {
				return false
			}
		}
		return builder.analyzeTransparentCorrelatedDerivedTable(node.Children[0], ctx, corrRefs, setBoundaries)

	case plan.Node_TABLE_SCAN:
		if len(node.Children) != 0 || len(node.ProjectList) > 0 || len(node.BlockFilterList) > 0 {
			return false
		}
		for _, expr := range node.FilterList {
			if !analyzeTransparentDerivedFilter(expr, ctx, corrRefs) {
				return false
			}
		}
		return true

	case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
		if len(node.Children) != 2 || len(node.FilterList) > 0 || len(node.BlockFilterList) > 0 {
			return false
		}
		for _, expr := range node.ProjectList {
			if !transparentDerivedLocalExpr(expr) {
				return false
			}
		}
		*setBoundaries = append(*setBoundaries, nodeID)
		return builder.analyzeTransparentCorrelatedDerivedTable(node.Children[0], ctx, corrRefs, setBoundaries) &&
			builder.analyzeTransparentCorrelatedDerivedTable(node.Children[1], ctx, corrRefs, setBoundaries)

	default:
		return false
	}
}

func transparentDerivedLocalExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}

	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Corr, *plan.Expr_Sub, *plan.Expr_W:
		return false
	case *plan.Expr_F:
		for _, arg := range exprImpl.F.Args {
			if !transparentDerivedLocalExpr(arg) {
				return false
			}
		}
	case *plan.Expr_List:
		for _, item := range exprImpl.List.List {
			if !transparentDerivedLocalExpr(item) {
				return false
			}
		}
	}

	return true
}

func analyzeTransparentDerivedFilter(
	expr *plan.Expr,
	ctx *BindContext,
	corrRefs map[*plan.CorrColRef]struct{},
) bool {
	if !hasCorrCol(expr) {
		return transparentDerivedLocalExpr(expr)
	}

	fn := expr.GetF()
	if fn == nil || fn.Func.GetObjName() != "=" || len(fn.Args) != 2 {
		return false
	}

	leftCorr, rightCorr := fn.Args[0].GetCorr(), fn.Args[1].GetCorr()
	if (leftCorr == nil) == (rightCorr == nil) {
		return false
	}

	corr, local := leftCorr, fn.Args[1]
	if corr == nil {
		corr, local = rightCorr, fn.Args[0]
	}
	if corr.Depth <= 0 || local.GetCol() == nil {
		return false
	}
	if !transparentDerivedCorrelationTargetsNearestAncestor(ctx, corr) {
		return false
	}
	if !transparentDerivedLocalExpr(local) {
		return false
	}

	corrRefs[corr] = struct{}{}
	return true
}

func transparentDerivedCorrelationTargetsNearestAncestor(ctx *BindContext, corr *plan.CorrColRef) bool {
	if _, sameFromScope := ctx.bindingByTag[corr.RelPos]; sameFromScope {
		return false
	}
	if corr.Depth == 1 {
		return true
	}

	for ancestor := ctx.parent; ancestor != nil; ancestor = ancestor.parent {
		if _, ownsCorrelation := ancestor.bindingByTag[corr.RelPos]; ownsCorrelation {
			return true
		}
		// A bound query block is a real correlation level even when its FROM
		// clause is empty. Only contexts that have not installed a binder yet
		// are transparent while a derived table is being built.
		if ancestor.binder != nil || len(ancestor.bindingByTag) > 0 {
			return false
		}
	}
	return false
}

func isImplicitValueSource(schema, table string) bool {
	return len(table) == 0 || len(schema) == 0 && table == "dual"
}

func (builder *QueryBuilder) buildTable(stmt tree.TableExpr, ctx *BindContext, tableInput *tableFunctionInput) (nodeID int32, err error) {
	switch tbl := stmt.(type) {
	case *tree.Select:
		subCtx := NewBindContext(builder, ctx)
		subCtx.memberConsumer = derivedMember
		// Nested SELECT must not inherit FOR UPDATE: the outer collectLockTargets
		// recurses into all TABLE_SCAN nodes (including ones inside derived tables),
		// so the derived subplan itself should be built without lock injection.
		savedIsForUpdate := builder.isForUpdate
		builder.isForUpdate = false
		nodeID, err = builder.bindSelect(tbl, subCtx, false)
		builder.isForUpdate = savedIsForUpdate
		if err != nil {
			return 0, err
		}
		if subCtx.isCorrelated {
			if err = builder.normalizeTransparentCorrelatedDerivedTable(nodeID, ctx); err != nil {
				return 0, err
			}
		}

		if subCtx.hasSingleRow {
			ctx.hasSingleRow = true
		}

	case *tree.TableName:
		schema := string(tbl.SchemaName)
		table := string(tbl.ObjectName)
		originTableName := table
		if builder.queryPublication != nil {
			if schema == "" {
				schema = ctx.defaultDatabase
			}
			return builder.bindQueryPublicationSource(ctx, schema, table)
		}
		if isImplicitValueSource(schema, table) {
			//special dual cases.
			//CORNER CASE 1:
			//  create table `dual`(a int);
			//	select * from dual;
			//		mysql responses:  No tables used
			//		mysql treats it as the placeholder
			//		mo treats it also
			//
			//CORNER CASE 2: select * from `dual`;
			//  create table `dual`(a int);
			//	select * from `dual`;
			//  	mysql responses: success.
			//		mysql treats it as the normal table.
			//		mo treats it also the placeholder.
			//
			//CORNER CASE 3:
			//  create table `dual`(a int);
			//	select * from db.dual;
			//		mysql responses: success.
			//  select * from icp.`dual`;
			//		mysql responses: success.
			//Within quote, the mysql treats the 'dual' as the normal table. mo also.
			nodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_VALUE_SCAN,
			}, ctx)

			ctx.hasSingleRow = true

			break
		}

		if len(schema) == 0 && ctx.nonRecursiveCTESelfReference(table) {
			return 0, moerr.NewParseErrorf(builder.GetContext(), "In recursive query block of Recursive Common Table Expression %s, the recursive table must be referenced only once, and not in any subquery", table)
		} else if len(schema) == 0 {
			cteRef := ctx.findCTE(table)
			if cteRef != nil {
				if state, active := ctx.activeRecursiveCTE(cteRef); active {
					if state.cteBindType == CteBindTypeInitStmt {
						return 0, moerr.NewParseErrorf(builder.GetContext(),
							"In the initial statement of Recursive Common Table Expression %s, the recursive table must not be referenced", table)
					}
					if ctx.queryBlockOwner != state.recursiveRefQueryBlock {
						return 0, moerr.NewParseErrorf(builder.GetContext(),
							"In recursive query block of Recursive Common Table Expression %s, the recursive table must be referenced only once, and not in any subquery", table)
					}
					return state.recScanNodeId, nil
				}
				if ctx.cteInBinding(table) {
					if ctx.bindingNonRecurCte() {
						return 0, moerr.NewParseErrorf(builder.GetContext(), "cte %s reference itself", table)
					}
				}
				nodeID, err = builder.bindCte(ctx, stmt, cteRef, table)
				if err != nil {
					return 0, err
				}

				break
			}
			schema = ctx.defaultDatabase
		}

		if ctx.publishedView != nil {
			return builder.bindPublishedViewRelation(ctx, schema, table)
		}

		if ctx.remapOption != nil {
			// The map key must contain a database to prevent the following situation
			// /*+ { “rewrites” : {
			// “t1”: “select a, b, c from db2.t1”,
			// }} */
			// Select * from t1; // current database is db1
			// /*+ { “rewrites” : {
			// “t1”: “select a, b, c from db2.t1”,
			// }} */
			// Select * from db1.t1; // db2.t1?
			if len(schema) == 0 {
				schema = builder.compCtx.DefaultDatabase()
			}
			key := schema + "." + table
			roleKey, exact, ambiguous := roleRuleTarget(ctx.remapOption, schema, table)
			if ambiguous {
				return 0, moerr.NewInvalidInput(builder.GetContext(), "role rule target has an ambiguous case spelling")
			}
			if exact {
				key = roleKey
			}
			if chain, ok := ctx.remapOption.Rewrites[key]; ok && len(chain) > 0 {
				// Replacement SQL has its own table references. An explicit
				// qualifier on the replaced reference cannot be inherited safely.
				if len(ctx.remapOption.RoleRules) != 0 && (tbl.AtTsExpr != nil || tbl.IcebergRef != nil) {
					return 0, moerr.NewInvalidInput(builder.GetContext(), "table history qualifiers are not supported with active role-rule rewrites")
				}
				if targetID := ctx.remapOption.ProvenFoldedRoleTargets[roleKey]; exact && targetID != 0 {
					ref, def, err := builder.compCtx.Resolve(schema, table, ctx.snapshot)
					if err != nil {
						return 0, err
					}
					if ref == nil || def == nil || def.IsTemporary || ref.PubInfo != nil ||
						ref.SchemaName != schema || ref.ObjName != table || uint64(ref.Obj) != targetID {
						return 0, moerr.NewInvalidInput(builder.GetContext(), "role rule target identity is unverified")
					}
				}
				// Apply the rewrite chain as stacked views: build the outermost
				// (last) layer now. A reference to this same table inside that
				// layer's body resolves to the next inner layer (the chain minus
				// its last element); when the chain is exhausted it resolves to
				// the base table. Peeling one layer per nested reference also
				// guarantees termination.
				//
				// Optional layers keep mandatory rules for their other table
				// references. A trusted role rule resolves its own body against
				// base relations, which also terminates nested policy binding.
				top := chain[len(chain)-1]
				option := ctx.remapOption
				ctx.remapOption = nil
				if len(chain) > 1 || len(option.RoleRules[key]) == 0 {
					next := maps.Clone(option.RoleRules)
					if len(chain) > 1 {
						if next == nil {
							next = make(map[string][]*tree.Rewrite, 1)
						}
						next[key] = chain[:len(chain)-1]
					}
					if len(next) > 0 {
						ctx.remapOption = &tree.RewriteOption{
							Rewrites:                    next,
							RoleRules:                   option.RoleRules,
							RoleRuleLowerCaseTableNames: option.RoleRuleLowerCaseTableNames,
							ProvenFoldedRoleTargets:     option.ProvenFoldedRoleTargets,
						}
					}
				}
				nodeID, err = builder.buildTable(top.Stmt, ctx, tableInput)
				ctx.remapOption = option
				if err != nil {
					return
				}
				// Do not bind here to avoid double-binding. Instead, set the
				// subquery context name so the outer AliasedTableExpr binds once.
				if int(nodeID) < len(builder.ctxByNode) && builder.ctxByNode[nodeID] != nil {
					bindingName := key
					if exact {
						// The role key identifies the physical relation. Column
						// qualifiers use the ordinary unqualified binding name.
						bindingName = tree.NewCStr(table, option.RoleRuleLowerCaseTableNames).Compare()
					}
					builder.ctxByNode[nodeID].cteName = bindingName
					builder.ctxByNode[nodeID].cteDatabase = schema
				}
				return
			}
		}

		if tbl.AtTsExpr != nil {
			if tbl.IcebergRef != nil {
				return 0, moerr.NewInvalidInput(builder.GetContext(), "cannot combine MO snapshot hint with FOR ICEBERG time travel")
			}
			old := ctx.snapshot
			defer func() {
				ctx.snapshot = old
			}()

			ctx.snapshot, err = builder.ResolveTsHint(tbl.AtTsExpr)
			if err != nil {
				return 0, err
			}
		}

		var snapshot *Snapshot
		if ctx.snapshot != nil {
			snapshot = ctx.snapshot
		}

		// TODO
		schema, err = databaseIsValid(schema, builder.compCtx, snapshot)
		if err != nil {
			return 0, err
		}

		var subMeta *SubscriptionMeta
		inheritedRestoreSnapshot := snapshot != nil && snapshot == builder.viewDependencySnapshot &&
			tbl.AtTsExpr == nil && tbl.IcebergRef == nil && !builder.isForUpdate
		if inheritedRestoreSnapshot && builder.resolveRestoreViewSubscription != nil {
			subMeta, err = builder.resolveRestoreViewSubscription(schema)
			if err != nil {
				return 0, err
			}
		}
		if subMeta == nil {
			subMeta, err = builder.subscriptionMetaForBinding(schema, snapshot)
		}
		checkPublicDependency := builder.publishedViews != nil && builder.publishedViews.checkPublicDependency != nil
		if checkPublicDependency && err != nil {
			return 0, err
		}
		if err == nil && subMeta.GetQueryDefinition() != "" {
			if !queryPublicationExportMatches(subMeta.Name, table, ctx.lower) {
				return 0, moerr.NewNoSuchTable(builder.GetContext(), schema, table)
			}
			if checkPublicDependency {
				relation := PublishedViewBoundRelation{Schema: schema, Name: table, Meta: subMeta, Snapshot: snapshot}
				if err := builder.publishedViews.checkPublicDependency(builder.GetContext(), relation); err != nil {
					return 0, err
				}
			}
			// Only the inherited restore snapshot can use the schema-only
			// binding. A qualifier on a containing view supplies its own snapshot.
			if inheritedRestoreSnapshot {
				return builder.bindQueryPublicationDependency(subMeta, ctx, table)
			}
			return builder.bindQueryPublication(subMeta, ctx, snapshot, table)
		}
		if err == nil && builder.isSkipResolveTableDef && snapshot == nil && subMeta == nil && !checkPublicDependency {
			var tableDef *TableDef
			tableDef, err = builder.compCtx.BuildTableDefByMoColumns(schema, table)
			if err != nil {
				return 0, err
			}

			nodeID = builder.appendNode(&plan.Node{
				NodeType:     plan.Node_TABLE_SCAN,
				Stats:        nil,
				ObjRef:       &plan.ObjectRef{DbName: schema, SchemaName: table},
				TableDef:     tableDef,
				BindingTags:  []int32{builder.genNewBindTag()},
				ScanSnapshot: snapshot,
			}, ctx)

			return
		}

		var obj *ObjectRef
		var tableDef *TableDef
		var local bool
		if resolver, ok := builder.compCtx.(publishedViewRelationResolver); checkPublicDependency && ok {
			obj, tableDef, local, err = resolver.ResolvePublishedViewRelation(schema, table, snapshot)
		} else {
			obj, tableDef, err = builder.compCtx.Resolve(schema, table, snapshot)
		}
		if err != nil {
			return 0, err
		}
		if tableDef == nil {
			return 0, moerr.NewNoSuchTablef(builder.GetContext(), "SQL parser error: table %q does not exist", table)
		}
		relation := PublishedViewBoundRelation{Schema: schema, Name: table, Meta: subMeta, Snapshot: snapshot, Ref: obj, Def: tableDef, Local: local}
		if checkPublicDependency {
			if err := builder.publishedViews.checkPublicDependency(builder.GetContext(), relation); err != nil {
				return 0, err
			}
		} else if tableDef.TableType != catalog.SystemViewRel {
			builder.publishedViews.recordOrdinary(relation)
		}

		tableDef.Name2ColIndex = map[string]int32{}
		var tbColToDataCol map[string]int32 = make(map[string]int32, 0)
		for i := 0; i < len(tableDef.Cols); i++ {
			tableDef.Name2ColIndex[tableDef.Cols[i].Name] = int32(i)
			if !tableDef.Cols[i].Hidden {
				tbColToDataCol[tableDef.Cols[i].Name] = int32(i)
			}
		}
		nodeType := plan.Node_TABLE_SCAN
		var externScan *plan.ExternScan
		if tableDef.TableType == catalog.SystemExternalRel {
			nodeType = plan.Node_EXTERNAL_SCAN
			externType := plan.ExternType_EXTERNAL_TB
			var icebergEnv sqliceberg.CreateSQLEnvelope
			var mongoEnv sqlmongodb.CreateSQLEnvelope
			var datastreamCfg sqldatastream.Config
			var foreignCfg foreignext.Config
			var kafkaCfg sqlkafka.Config
			if env, found, err := sqliceberg.ParseCreateSQLEnvelope(builder.GetContext(), tableDef.Createsql); err != nil {
				return 0, err
			} else if found {
				icebergEnv = env
				externType = plan.ExternType_ICEBERG_TB
			} else {
				isMongoDB, err := IsMongoDBTableDef(builder.GetContext(), tableDef)
				if err != nil {
					return 0, err
				}
				if isMongoDB {
					mongoEnv, _, err = sqlmongodb.ParseCreateSQLEnvelope(builder.GetContext(), tableDef.Createsql)
					if err != nil {
						return 0, err
					}
					externType = plan.ExternType_MONGODB_TB
					if builder.isPrepareStatement {
						return 0, moerr.NewNotSupported(builder.GetContext(), "prepared MongoDB external scans")
					}
				} else {
					cfg, isDataStream, err := IsDataStreamTableDef(builder.GetContext(), tableDef)
					if err != nil {
						return 0, err
					}
					if isDataStream {
						datastreamCfg = cfg
						externType = plan.ExternType_DATASTREAM_TB
					} else {
						fcfg, isForeign, err := IsForeignTableDef(builder.GetContext(), tableDef)
						if err != nil {
							return 0, err
						}
						if isForeign {
							foreignCfg = fcfg
							externType = plan.ExternType_FOREIGN_TB
						} else {
							kcfg, isKafka, err := IsKafkaTableDef(builder.GetContext(), tableDef)
							if err != nil {
								return 0, err
							}
							if isKafka {
								kafkaCfg = kcfg
								externType = plan.ExternType_KAFKA_TB
							}
						}
					}
				}
			}
			externScan = &plan.ExternScan{
				Type:           int32(externType),
				TbColToDataCol: tbColToDataCol,
			}
			if externType == plan.ExternType_ICEBERG_TB {
				icebergScan := &plan.IcebergScan{
					MappingId: uint64(obj.Obj),
					CatalogId: icebergEnv.CatalogID,
					Namespace: icebergEnv.Namespace,
					Table:     icebergEnv.Table,
					Ref:       icebergEnv.DefaultRef,
					ReadMode:  icebergEnv.ReadMode,
				}
				if err = builder.applyIcebergRefToScan(icebergScan, tbl.IcebergRef); err != nil {
					return 0, err
				}
				externScan.IcebergScan = icebergScan
			} else if externType == plan.ExternType_MONGODB_TB {
				externScan.MongodbScan = &plan.MongoScan{
					TableId:        uint64(obj.Obj),
					Database:       mongoEnv.Database,
					Collection:     mongoEnv.Collection,
					Columns:        sqlmongodb.ColumnsToPlan(mongoEnv.Columns),
					ProjectedPaths: projectedMongoPaths(mongoEnv.Columns),
					MaxParallelism: 1,
				}
			} else if externType == plan.ExternType_DATASTREAM_TB {
				externScan.DatastreamScan = &plan.DataStreamScan{
					Server:  datastreamCfg.Server,
					Port:    datastreamCfg.Port,
					Table:   datastreamCfg.Table,
					Recheck: datastreamCfg.Recheck,
					ApiKey:  datastreamCfg.APIKey,
				}
			} else if externType == plan.ExternType_FOREIGN_TB {
				externScan.ForeignScan = &plan.ForeignScan{
					Kind:         foreignCfg.Kind,
					Config:       foreignCfg.ConfigJSON,
					DefaultQuery: foreignCfg.DefaultQuery,
					// Both the option and the plan field are the positive
					// form, so the zero value -- any path that forgets to set
					// it -- is the safe "send the query verbatim".
					Pushdown: foreignCfg.Pushdown,
				}
			} else if externType == plan.ExternType_KAFKA_TB {
				// Read-control defaults; compileKafkaScan overwrites them from
				// the __mo_read_* WHERE conjuncts.
				externScan.KafkaScan = &plan.KafkaScan{
					Brokers:        kafkaCfg.Brokers,
					Topic:          kafkaCfg.Topic,
					Partition:      kafkaCfg.Partition,
					Autocommit:     kafkaCfg.Autocommit,
					Group:          kafkaCfg.Group,
					Format:         kafkaCfg.Format,
					Separator:      kafkaCfg.Separator,
					HasStartId:     false,
					Size:           0,
					TimeoutSeconds: 10,
				}
			} else if tbl.IcebergRef != nil {
				return 0, moerr.NewInvalidInput(builder.GetContext(), "FOR ICEBERG requires an Iceberg external table")
			}
			// Error-mode columns for the text-format scans (issue #27517). They
			// are appended for every engine whose records go through the shared
			// CSV/JSONL parsing, so a bad record can be reported instead of
			// failing the query. Parquet/Iceberg/Mongo have their own typed
			// readers and are excluded. For FOREIGN_TB they must come BEFORE
			// __mo_query, which has to stay the last column.
			if externType == plan.ExternType_EXTERNAL_TB ||
				externType == plan.ExternType_KAFKA_TB ||
				externType == plan.ExternType_DATASTREAM_TB ||
				externType == plan.ExternType_FOREIGN_TB {
				varcharT := plan.Type{
					Id:    int32(types.T_varchar),
					Width: types.MaxVarcharLen,
					Table: table,
				}
				for _, ec := range []struct {
					id   uint64
					name string
					typ  plan.Type
				}{
					{catalog.ExternalFileLineColId, catalog.ExternalFileLine, plan.Type{Id: int32(types.T_int64), Table: table}},
					{catalog.ExternalErrorMessageColId, catalog.ExternalErrorMessage, varcharT},
					{catalog.ExternalErrorTextColId, catalog.ExternalErrorText, varcharT},
				} {
					tableDef.Cols = append(tableDef.Cols, &ColDef{
						ColId: ec.id, Name: ec.name, Typ: ec.typ,
					})
				}
			}
			if externType == plan.ExternType_EXTERNAL_TB {
				col := &ColDef{
					ColId: catalog.ExternalFilePathColId,
					Name:  catalog.ExternalFilePath,
					Typ: plan.Type{
						Id:    int32(types.T_varchar),
						Width: types.MaxVarcharLen,
						Table: table,
					},
				}
				tableDef.Cols = append(tableDef.Cols, col)
			} else if externType == plan.ExternType_FOREIGN_TB {
				// The hidden query-text column: `__mo_query = '<text>'`
				// predicates select what is sent to the foreign source, and
				// each returned row carries the text that produced it. Must
				// stay the LAST column (the query-level filter classifier
				// requires it).
				col := &ColDef{
					ColId: catalog.ExternalQueryColId,
					Name:  catalog.ExternalQuery,
					Typ: plan.Type{
						Id:    int32(types.T_varchar),
						Width: types.MaxVarcharLen,
						Table: table,
					},
				}
				tableDef.Cols = append(tableDef.Cols, col)
			} else if externType == plan.ExternType_KAFKA_TB {
				// Synthetic Kafka columns: four per-message metadata columns
				// and three WHERE-only read controls (their conjuncts are
				// consumed by compileKafkaScan; selecting one returns the
				// effective value the scan used). All are hidden from
				// SELECT * via catalog.IsKafkaHiddenCol.
				varcharT := plan.Type{
					Id:    int32(types.T_varchar),
					Width: types.MaxVarcharLen,
					Table: table,
				}
				bigintT := plan.Type{Id: int32(types.T_int64), Table: table}
				tsT := plan.Type{Id: int32(types.T_timestamp), Scale: 3, Table: table}
				for _, kc := range []struct {
					id   uint64
					name string
					typ  plan.Type
				}{
					{catalog.KafkaMessageIDColId, catalog.KafkaMessageID, bigintT},
					{catalog.KafkaMessageTSColId, catalog.KafkaMessageTS, tsT},
					{catalog.KafkaMessageKeyColId, catalog.KafkaMessageKey, varcharT},
					{catalog.KafkaMessageValueColId, catalog.KafkaMessageValue, varcharT},
					{catalog.KafkaReadStartIDColId, catalog.KafkaReadStartID, bigintT},
					{catalog.KafkaReadSizeColId, catalog.KafkaReadSize, bigintT},
					{catalog.KafkaReadTimeoutColId, catalog.KafkaReadTimeout, bigintT},
				} {
					tableDef.Cols = append(tableDef.Cols, &ColDef{
						ColId: kc.id, Name: kc.name, Typ: kc.typ,
					})
				}
			}
		} else if tableDef.TableType == catalog.SystemSourceRel {
			return 0, moerr.NewNotSupportedf(builder.GetContext(), "source table %s.%s", schema, table)
		} else if tableDef.TableType == catalog.SystemViewRel {
			// CREATE OR REPLACE VIEW and ALTER VIEW change the current catalog
			// object. A same-named View resolved from an explicit historical
			// snapshot belongs to a different catalog domain and is a valid source.
			if !builder.isHistoricalSnapshot(snapshot) {
				if yes, dbOfView, nameOfView := builder.compCtx.GetBuildingAlterView(); yes {
					lowerCaseTableNames := ctx.lower
					databaseMatches := tree.NewCStr(dbOfView, lowerCaseTableNames).Compare() ==
						tree.NewCStr(schema, lowerCaseTableNames).Compare()
					viewMatches := tree.NewCStr(nameOfView, lowerCaseTableNames).Compare() ==
						tree.NewCStr(table, lowerCaseTableNames).Compare()
					if databaseMatches && viewMatches {
						return 0, moerr.NewInternalErrorf(builder.GetContext(), "there is a recursive reference to the view %s", nameOfView)
					}
				}
			}

			// An Iceberg-qualified reference cannot use the current-read private
			// path. Leave the legacy public view binding unchanged.
			if tbl.IcebergRef == nil {
				if bound, handled, bindErr := builder.bindPublishedViewEntry(ctx, subMeta, schema, table, obj, tableDef); handled || bindErr != nil {
					return bound, bindErr
				}
			}
			builder.publishedViews.recordOrdinary(relation)
			nodeID, err = builder.bindView(ctx, tableDef, snapshot, obj, schema, table)
			if err != nil {
				return 0, err
			}
			if nodeID != 0 {
				return nodeID, nil
			}
		} else if tbl.IcebergRef != nil {
			return 0, moerr.NewInvalidInput(builder.GetContext(), "FOR ICEBERG requires an Iceberg external table")
		}

		nodeID = builder.appendNode(&plan.Node{
			NodeType:     nodeType,
			Stats:        nil,
			ObjRef:       obj,
			TableDef:     tableDef,
			ExternScan:   externScan,
			BindingTags:  []int32{builder.genNewBindTag()},
			ScanSnapshot: snapshot,
		}, ctx)

		node := builder.qry.Nodes[nodeID]
		if node.TableDef != nil {
			node.TableDef.OriginalName = originTableName
		}

	case *tree.JoinTableExpr:
		if tbl.Right == nil {
			return builder.buildTable(tbl.Left, ctx, tableInput)
		}
		return builder.buildJoinTable(tbl, ctx)

	case *tree.ApplyTableExpr:
		_, ok := tbl.Right.(*tree.TableFunction)
		if !ok {
			if _, ok = tbl.Right.(*tree.AliasedTableExpr); ok {
				_, ok = tbl.Right.(*tree.AliasedTableExpr).Expr.(*tree.TableFunction)
			}
		}
		if ok {
			return builder.buildApplyTable(tbl, ctx)
		} else {
			return 0, moerr.NewInternalError(builder.GetContext(), "must apply a table function")
		}

	case *tree.TableFunction:
		if tbl.JSONTable != nil {
			// Only a JSON_TABLE without an alias gets here.
			return 0, jsonTableAliasError(builder)
		}
		if tbl.Id() == "result_scan" {
			return builder.buildResultScan(tbl, ctx)
		}
		return builder.buildTableFunction(tbl, ctx, tableInput)

	case *tree.ParenTableExpr:
		return builder.buildTable(tbl.Expr, ctx, tableInput)

	case *tree.AliasedTableExpr: //allways AliasedTableExpr first
		derivedSelect := numericProjectionTableSelect(tbl.Expr)
		if derivedSelect != nil && tbl.As.Alias == "" {
			return 0, moerr.NewDerivedMustHaveAlias(builder.GetContext())
		}
		targets := ctx.numericTableProjectionTypes[sqlcompat.ToLower(string(tbl.As.Alias))]
		if derivedSelect != nil && len(targets) > 0 {
			subCtx := NewBindContext(builder, ctx)
			subCtx.memberConsumer = derivedMember
			subCtx.numericProjectionTypes = targets
			savedIsForUpdate := builder.isForUpdate
			builder.isForUpdate = false
			nodeID, err = builder.bindSelect(derivedSelect, subCtx, false)
			builder.isForUpdate = savedIsForUpdate
			if err != nil {
				return 0, err
			}
			if subCtx.isCorrelated {
				if err = builder.normalizeTransparentCorrelatedDerivedTable(nodeID, ctx); err != nil {
					return 0, err
				}
			}
			if subCtx.hasSingleRow {
				ctx.hasSingleRow = true
			}
		} else if tf, ok := tbl.Expr.(*tree.TableFunction); ok && tf.JSONTable != nil {
			// buildTable rejects a JSON_TABLE that has no alias, so build
			// the aliased one here.
			nodeID, err = builder.buildTableFunction(tf, ctx, tableInput)
		} else {
			nodeID, err = builder.buildTable(tbl.Expr, ctx, tableInput)
		}
		if err != nil {
			return
		}

		if derivedSelect != nil && len(tbl.As.Cols) > 0 {
			derivedCtx := builder.ctxByNode[nodeID]
			if len(tbl.As.Cols) != len(derivedCtx.headings) {
				return 0, moerr.NewViewWrongList(builder.GetContext())
			}
		}

		err = builder.addBinding(nodeID, tbl.As, ctx)
		if err != nil {
			return
		}

		//tableDef := builder.qry.Nodes[nodeID].GetTableDef()
		midNode := builder.qry.Nodes[nodeID]
		if midNode.NodeType == plan.Node_TABLE_SCAN {
			if err = builder.recordIndexHints(nodeID, midNode.TableDef, tbl.IndexHints); err != nil {
				return 0, err
			}
			// A covering index can replace the original scan entirely. Index
			// names belong to the parent, whose version changes on RENAME even
			// though the hidden table keeps its identity and version.
			if len(tbl.IndexHints) > 0 && midNode.ObjRef != nil && midNode.TableDef != nil {
				builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies,
					prepareSchemaRefWithSnapshot(midNode.ObjRef, midNode.TableDef, midNode.ScanSnapshot))
			}
		}
		//if it is the non-sys account and reads the cluster table,
		//we add an account_id filter to make sure that the non-sys account
		//can only read its own data.

		if midNode.NodeType == plan.Node_TABLE_SCAN {
			dbName := midNode.ObjRef.SchemaName
			tableName := midNode.TableDef.Name
			currentAccountID, err := builder.compCtx.GetAccountId()
			if err != nil {
				return 0, err
			}
			if scope := builder.showMetadata; scope != nil && tbl == scope.source {
				if dbName != catalog.MO_CATALOG || tableName != catalog.MO_TABLES {
					return 0, moerr.NewInternalError(builder.GetContext(), "unexpected SHOW metadata source")
				}
				currentAccountID = uint32(scope.sub.AccountId)
				midNode.NotCacheable = true
			} else if sub := builder.compCtx.GetQueryingSubscription(); sub != nil {
				currentAccountID = uint32(sub.AccountId)
				midNode.NotCacheable = true
			}
			if currentAccountID != catalog.System_Account {
				// add account filter for system table scan
				if dbName == catalog.MO_CATALOG && tableName == catalog.MO_DATABASE {
					modatabaseFilter := util.BuildMoDataBaseFilter(uint64(currentAccountID))
					ctx.binder = NewWhereBinder(builder, ctx)
					accountFilterExprs, err := splitAndBindCondition(modatabaseFilter, NoAlias, ctx)
					if err != nil {
						return 0, err
					}
					builder.qry.Nodes[nodeID].FilterList = accountFilterExprs
				} else if dbName == catalog.MO_SYSTEM_METRICS && (tableName == catalog.MO_METRIC || tableName == catalog.MO_SQL_STMT_CU) {
					motablesFilter := util.BuildSysMetricFilter(uint64(currentAccountID))
					ctx.binder = NewWhereBinder(builder, ctx)
					accountFilterExprs, err := splitAndBindCondition(motablesFilter, NoAlias, ctx)
					if err != nil {
						return 0, err
					}
					builder.qry.Nodes[nodeID].FilterList = accountFilterExprs
				} else if dbName == catalog.MO_SYSTEM && tableName == catalog.MO_STATEMENT {
					motablesFilter := util.BuildSysStatementInfoFilter(uint64(currentAccountID))
					ctx.binder = NewWhereBinder(builder, ctx)
					accountFilterExprs, err := splitAndBindCondition(motablesFilter, NoAlias, ctx)
					if err != nil {
						return 0, err
					}
					builder.qry.Nodes[nodeID].FilterList = accountFilterExprs
				} else if dbName == catalog.MO_CATALOG && tableName == catalog.MO_TABLES {
					motablesFilter := util.BuildMoTablesFilter(uint64(currentAccountID))
					ctx.binder = NewWhereBinder(builder, ctx)
					accountFilterExprs, err := splitAndBindCondition(motablesFilter, NoAlias, ctx)
					if err != nil {
						return 0, err
					}
					builder.qry.Nodes[nodeID].FilterList = accountFilterExprs
				} else if dbName == catalog.MO_CATALOG && tableName == catalog.MO_COLUMNS {
					moColumnsFilter := util.BuildMoColumnsFilter(uint64(currentAccountID))
					ctx.binder = NewWhereBinder(builder, ctx)
					accountFilterExprs, err := splitAndBindCondition(moColumnsFilter, NoAlias, ctx)
					if err != nil {
						return 0, err
					}
					builder.qry.Nodes[nodeID].FilterList = accountFilterExprs
				} else if util.TableIsClusterTable(midNode.GetTableDef().GetTableType()) {
					ctx.binder = NewWhereBinder(builder, ctx)
					left := tree.NewUnresolvedColName(util.GetClusterTableAttributeName())
					right := tree.NewNumVal(uint64(currentAccountID), strconv.Itoa(int(currentAccountID)), false, tree.P_uint64)
					//account_id = the accountId of the non-sys account
					accountFilter := &tree.ComparisonExpr{
						Op:    tree.EQUAL,
						Left:  left,
						Right: right,
					}
					accountFilterExprs, err := splitAndBindCondition(accountFilter, NoAlias, ctx)
					if err != nil {
						return 0, err
					}
					builder.qry.Nodes[nodeID].FilterList = accountFilterExprs
				}
			}
		}
		return
	case *tree.StatementSource:
		return 0, moerr.NewParseErrorf(builder.GetContext(), "unsupport table expr: %T", stmt)

	default:
		// Values table not support
		return 0, moerr.NewParseErrorf(builder.GetContext(), "unsupport table expr: %T", stmt)
	}

	return
}

func projectedMongoPaths(columns []sqlmongodb.ColumnMapping) []string {
	result := make([]string, 0, len(columns))
	seen := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		if _, ok := seen[column.Path]; ok {
			continue
		}
		seen[column.Path] = struct{}{}
		result = append(result, column.Path)
	}
	return result
}

// refreshMongoScanPushdown produces plan-time EXPLAIN evidence from the DDL
// envelope. Compile re-runs the same translation after validating and loading
// the authoritative catalog mapping. Keep the full definition snapshot on the
// plan for that validation; use only the retained TableDef columns to interpret
// compact filter ColPos values here.
func (builder *QueryBuilder) refreshMongoScanPushdown(node *plan.Node) error {
	if node == nil || node.ExternScan == nil || node.ExternScan.MongodbScan == nil {
		return nil
	}
	if node.TableDef == nil {
		return moerr.NewInternalError(builder.GetContext(), "MongoDB external scan is missing its table definition")
	}
	scan := node.ExternScan.MongodbScan
	names := make([]string, 0, len(node.TableDef.Cols))
	for _, column := range node.TableDef.Cols {
		if column != nil && !column.Hidden {
			names = append(names, column.Name)
		}
	}
	columns, err := sqlmongodb.ProjectColumnsByName(
		builder.GetContext(), sqlmongodb.ColumnsFromPlan(scan.Columns), names)
	if err != nil {
		return err
	}
	scan.PushedPredicate, scan.ResidualFilterDigest = sqlmongodb.PushdownPlanFilters(
		builder.GetContext(), node.FilterList, sqlmongodb.ColumnsToPlan(columns))
	return nil
}

func (builder *QueryBuilder) genNewBindTag() int32 {
	builder.nextBindTag++
	return builder.nextBindTag
}

func (builder *QueryBuilder) genNewMsgTag() (ret int32) {
	// start from 1, and 0 means do not handle with message
	builder.nextMsgTag++
	return builder.nextMsgTag
}

func (builder *QueryBuilder) addBinding(nodeID int32, alias tree.AliasClause, ctx *BindContext) error {
	node := builder.qry.Nodes[nodeID]

	var cols []string
	var colIsHidden []bool
	var types []*plan.Type
	var mysqlSpecialOrderTypes []*plan.Type
	var defaultVals []*plan.Default
	var binding *Binding
	var bindingToReplace *Binding
	var table string

	scanNodes := []plan.Node_NodeType{
		plan.Node_TABLE_SCAN,
		plan.Node_MATERIAL_SCAN,
		plan.Node_EXTERNAL_SCAN,
		plan.Node_FUNCTION_SCAN,
		plan.Node_VALUE_SCAN,
		plan.Node_SINK_SCAN,
		plan.Node_RECURSIVE_SCAN,
	}
	lower := ctx.lower
	if node.NodeType == plan.Node_SINK_SCAN && alias.Alias != "" && len(node.BindingTags) > 0 && len(ctx.bindings) == 1 {
		candidate := ctx.bindingByTag[node.BindingTags[0]]
		if ctx.bindings[0] == candidate {
			bindingToReplace = candidate
		}
	}
	if slices.Contains(scanNodes, node.NodeType) {
		if (node.NodeType == plan.Node_VALUE_SCAN || node.NodeType == plan.Node_SINK_SCAN || node.NodeType == plan.Node_RECURSIVE_SCAN) && node.TableDef == nil {
			return nil
		}
		if len(alias.Cols) > len(node.TableDef.Cols) {
			return moerr.NewSyntaxErrorf(builder.GetContext(), "table %q has %d columns available but %d columns specified", alias.Alias, len(node.TableDef.Cols), len(alias.Cols))
		}

		table = node.TableDef.Name
		if node.TableDef.OriginalName != "" {
			table = node.TableDef.OriginalName
		}
		if alias.Alias != "" {
			table = string(alias.Alias)
		} else {
			if node.NodeType == plan.Node_FUNCTION_SCAN {
				return moerr.NewSyntaxError(builder.GetContext(), "Every table function must have an alias")
			}
			if node.NodeType == plan.Node_RECURSIVE_SCAN || node.NodeType == plan.Node_SINK_SCAN {
				return nil
			}
			table = tree.NewCStr(table, lower).Compare()
		}

		if existing, ok := ctx.bindingByTable[table]; ok && existing != bindingToReplace {
			return moerr.NewSyntaxErrorf(builder.GetContext(), "table name %q specified more than once", table)
		}

		var unicodeCI []bool
		if node.NodeType == plan.Node_TABLE_SCAN {
			node.TableDef, unicodeCI = bindTableTextColumns(builder.GetContext(), node.TableDef)
		}
		colLength := len(node.TableDef.Cols)
		cols = make([]string, colLength)
		originCols := make([]string, colLength)
		colIsHidden = make([]bool, colLength)
		types = make([]*plan.Type, colLength)
		defaultVals = make([]*plan.Default, colLength)

		tag := node.BindingTags[0]

		for i, col := range node.TableDef.Cols {
			if i < len(alias.Cols) {
				cols[i] = string(alias.Cols[i])
			} else {
				cols[i] = col.Name
			}
			originCols[i] = cols[i]
			cols[i] = sqlcompat.ToLower(cols[i])
			// The synthetic __mo_query column of a foreign scan is hidden from
			// star expansion (identified by its reserved ColId, so a real
			// __mo_query column in a pre-existing schema stays visible).
			colIsHidden[i] = col.Hidden || catalog.IsForeignQueryCol(col.Name, col.ColId) ||
				catalog.IsKafkaHiddenCol(col.Name, col.ColId) ||
				catalog.IsExternalErrorCol(col.Name, col.ColId)
			types[i] = &col.Typ
			defaultVals[i] = col.Default
			name := table + "." + cols[i]
			builder.nameByColRef[[2]int32{tag, int32(i)}] = name
		}

		db := node.TableDef.DbName
		if node.ObjRef != nil {
			if node.ObjRef.SubscriptionName != "" {
				db = node.ObjRef.SubscriptionName
			} else if db == "" {
				db = node.ObjRef.SchemaName
			}
		}
		binding = NewBinding(tag, nodeID, db, table, node.TableDef.TblId, cols, colIsHidden, types,
			util.TableIsClusterTable(node.TableDef.TableType), defaultVals)
		binding.originCols = originCols
		binding.unicodeCI = unicodeCI
	} else {
		// Subquery
		subCtx := builder.ctxByNode[nodeID]
		tag := subCtx.rootTag()
		headings := subCtx.headings
		projects := subCtx.projects
		// A nested query can expose a representative storage value instead
		// of its display projection. Bind its consumers to the emitted type.
		if subCtx.resultTag > 0 && len(subCtx.results) >= len(headings) {
			projects = subCtx.results
		}

		if len(alias.Cols) > len(headings) {
			return moerr.NewSyntaxErrorf(builder.GetContext(), "table %q has %d columns available but %d columns specified", alias.Alias, len(headings), len(alias.Cols))
		}

		table = subCtx.cteName
		if len(alias.Alias) > 0 {
			table = string(alias.Alias)
		}
		if len(table) == 0 {
			table = fmt.Sprintf("mo_table_subquery_alias_%d", tag)
		}
		if _, ok := ctx.bindingByTable[table]; ok {
			return moerr.NewSyntaxErrorf(builder.GetContext(), "table name %q specified more than once", table)
		}

		colLength := len(headings)
		cols = make([]string, colLength)
		originCols := make([]string, colLength)
		colIsHidden = make([]bool, colLength)
		types = make([]*plan.Type, colLength)
		defaultVals = make([]*plan.Default, colLength)
		for i, col := range headings {
			if i < len(alias.Cols) {
				cols[i] = string(alias.Cols[i])
			} else {
				cols[i] = col
			}
			originCols[i] = cols[i]
			cols[i] = sqlcompat.ToLower(cols[i])
			types[i] = projectedColumnType(projects[i])
			colIsHidden[i] = false
			if orderType := subCtx.mysqlSpecialOrderTypeForProject(int32(i)); orderType != nil {
				if mysqlSpecialOrderTypes == nil {
					mysqlSpecialOrderTypes = make([]*plan.Type, colLength)
				}
				mysqlSpecialOrderTypes[i] = orderType
			}
			name := table + "." + cols[i]
			builder.nameByColRef[[2]int32{tag, int32(i)}] = name
		}

		binding = NewBinding(tag, nodeID, subCtx.cteDatabase, table, 0, cols, colIsHidden, types, false, defaultVals)
		binding.originCols = originCols
		binding.mysqlSpecialOrderTypes = mysqlSpecialOrderTypes
		if subCtx.division.working {
			binding.quotients = subCtx.quotients
		}
		for i := range headings {
			if subCtx.unicodeCIResult(projects[i]) {
				binding.markUnicodeCIColumn(i)
			}
		}
	}

	// resolve() routes through the subscriber alias. Names inside a stored
	// view refer to the publisher database in which that view was defined.
	if view := ctx.viewSubscription; view != nil && binding.db != "" && binding.db == view.SubscriptionName {
		binding.db = view.SchemaName
	}
	if bindingToReplace != nil {
		ctx.replaceBinding(bindingToReplace, binding)
	} else {
		ctx.bindings = append(ctx.bindings, binding)
		ctx.bindingByTag[binding.tag] = binding
		ctx.bindingByTable[binding.table] = binding
	}

	if bindingToReplace == nil && node.NodeType != plan.Node_RECURSIVE_SCAN && node.NodeType != plan.Node_SINK_SCAN {
		for _, col := range binding.cols {
			if _, ok := ctx.bindingByCol[col]; ok {
				ctx.bindingByCol[col] = nil
			} else {
				ctx.bindingByCol[col] = binding
			}
		}
	}

	ctx.bindingTree = &BindingTreeNode{binding: binding}

	return nil
}

func (builder *QueryBuilder) buildJoinTable(tbl *tree.JoinTableExpr, ctx *BindContext) (int32, error) {
	joinType := plan.Node_INNER

	switch tbl.JoinType {
	case tree.JOIN_TYPE_CROSS, tree.JOIN_TYPE_INNER, tree.JOIN_TYPE_NATURAL:
		joinType = plan.Node_INNER
	case tree.JOIN_TYPE_CENTROIDX:
		joinType = plan.Node_L2
		if len(tbl.Option) == 0 {
			return 0, moerr.NewSyntaxError(builder.GetContext(), "CENTROIDX without optype")
		}
	case tree.JOIN_TYPE_LEFT, tree.JOIN_TYPE_NATURAL_LEFT:
		joinType = plan.Node_LEFT
	case tree.JOIN_TYPE_RIGHT, tree.JOIN_TYPE_NATURAL_RIGHT:
		joinType = plan.Node_RIGHT
	case tree.JOIN_TYPE_FULL, tree.JOIN_TYPE_NATURAL_FULL:
		joinType = plan.Node_OUTER
	case tree.JOIN_TYPE_DEDUP:
		joinType = plan.Node_DEDUP
	}

	leftCtx := NewBindContext(builder, ctx)
	rightCtx := NewBindContext(builder, ctx)
	leftCtx.numericTableProjectionTypes = ctx.numericTableProjectionTypes
	rightCtx.numericTableProjectionTypes = ctx.numericTableProjectionTypes
	leftCtx.numericTableProjectionAmbiguous = ctx.numericTableProjectionAmbiguous
	rightCtx.numericTableProjectionAmbiguous = ctx.numericTableProjectionAmbiguous

	leftChildID, err := builder.buildTable(tbl.Left, leftCtx, nil)
	if err != nil {
		return 0, err
	}

	if tf, ok := tbl.Right.(*tree.TableFunction); ok {
		if tf.JSONTable != nil {
			return 0, jsonTableAliasError(builder)
		}
		return 0, moerr.NewSyntaxError(builder.GetContext(), "Every table function must have an alias")
	}
	// A JSON_TABLE that reads the left side runs once per left row through
	// APPLY, so it must not copy the left input as its own child.
	rightJSONTable := jsonTableOfTableExpr(tbl.Right) != nil
	rightChildID, err := builder.buildTable(tbl.Right, rightCtx, &tableFunctionInput{
		nodeID:               leftChildID,
		argCtx:               leftCtx,
		attachExecutionChild: !rightJSONTable,
	})
	if err != nil {
		return 0, err
	}

	if rightJSONTable {
		if builder.tableFunctionDependsOnInput(builder.qry.Nodes[rightChildID].TblFuncExprList, leftChildID) {
			return builder.buildJSONTableApply(tbl, joinType, ctx, leftCtx, rightCtx, leftChildID, rightChildID)
		}
	} else if builder.qry.Nodes[rightChildID].NodeType == plan.Node_FUNCTION_SCAN {
		if joinType != plan.Node_INNER {
			return 0, moerr.NewSyntaxError(builder.GetContext(), "table function can only be used in a inner join")
		}
	}

	err = ctx.mergeContexts(builder.GetContext(), leftCtx, rightCtx)
	if err != nil {
		return 0, err
	}
	if ctx.bindingTree != nil {
		_, hasUsingClause := tbl.Cond.(*tree.UsingJoinCond)
		ctx.bindingTree.rightJoinUsingStar = !builder.legacyRightJoinUsingStar &&
			joinType == plan.Node_RIGHT &&
			(hasUsingClause || tbl.JoinType == tree.JOIN_TYPE_NATURAL_RIGHT)
	}

	node := &plan.Node{
		NodeType:     plan.Node_JOIN,
		Children:     []int32{leftChildID, rightChildID},
		JoinType:     joinType,
		ExtraOptions: tbl.Option,
		SpillMem:     builder.joinSpillMem,
	}
	_, hasOn := tbl.Cond.(*tree.OnJoinCond)
	leftScalarOn := tbl.JoinType == tree.JOIN_TYPE_LEFT && hasOn &&
		builder.qry.StmtType == plan.Query_SELECT && !builder.isForUpdate && !builder.inLockingSelect
	nodeID := int32(-1)
	if !leftScalarOn {
		nodeID = builder.appendNode(node, ctx)
	}

	if joinType == plan.Node_INNER {
		ctx.binder = NewJoinOnBinder(builder, ctx)
	} else {
		ctx.binder = NewTableBinder(builder, ctx)
	}

	switch cond := tbl.Cond.(type) {
	case *tree.OnJoinCond:
		if leftScalarOn {
			node.Children[0], node.OnList, err = builder.bindLeftJoinOn(cond.Expr, leftChildID, ctx, leftCtx, rightCtx)
			if err != nil {
				return 0, err
			}
			return builder.appendNode(node, ctx), nil
		}

		joinConds, err := splitAndBindCondition(cond.Expr, NoAlias, ctx)
		if err != nil {
			return 0, err
		}

		// For INNER JOIN, subquery conditions are semantically equivalent to
		// WHERE. Separate them from join conditions, flatten via
		// flattenSubqueries (same as bindWhere), and wrap in a FILTER above
		// the join.
		if joinType == plan.Node_INNER {
			var onConds, filterConds []*plan.Expr
			for _, cond := range joinConds {
				if hasSubquery(cond) {
					nodeID, cond, err = builder.flattenFilterSubqueries(nodeID, cond, ctx)
					if err != nil {
						return 0, err
					}
					filterConds = append(filterConds, cond)
				} else {
					onConds = append(onConds, cond)
				}
			}
			joinConds = onConds
			if len(filterConds) > 0 {
				nodeID = builder.appendNode(&plan.Node{
					NodeType:   plan.Node_FILTER,
					Children:   []int32{nodeID},
					FilterList: filterConds,
				}, ctx)
			}
		}
		node.OnList = joinConds

	case *tree.UsingJoinCond:
		if tbl.JoinType == tree.JOIN_TYPE_CENTROIDX {
			for _, col := range cond.Cols {
				expr, err := ctx.addUsingColForCrossL2(string(col), joinType, leftCtx, rightCtx)
				if err != nil {
					return 0, err
				}
				node.OnList = append(node.OnList, expr)
			}
		} else {
			for _, col := range cond.Cols {
				expr, err := ctx.addUsingCol(string(col), joinType, leftCtx, rightCtx)
				if err != nil {
					return 0, err
				}
				node.OnList = append(node.OnList, expr)
			}
		}
	default:
		if tbl.JoinType == tree.JOIN_TYPE_NATURAL || tbl.JoinType == tree.JOIN_TYPE_NATURAL_LEFT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_RIGHT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_FULL {
			leftCols := make(map[string]bool)
			for _, binding := range leftCtx.bindings {
				for i, col := range binding.cols {
					if binding.colIsHidden[i] {
						continue
					}
					leftCols[col] = true
				}
			}

			var usingCols []string
			for _, binding := range rightCtx.bindings {
				for _, col := range binding.cols {
					if leftCols[col] {
						usingCols = append(usingCols, col)
					}
				}
			}

			for _, col := range usingCols {
				expr, err := ctx.addUsingCol(col, joinType, leftCtx, rightCtx)
				if err != nil {
					return 0, err
				}

				node.OnList = append(node.OnList, expr)
			}
		}
	}

	ctx.bindingTree.orderJoinUsingColumns()
	return nodeID, nil
}

func (builder *QueryBuilder) buildApplyTable(tbl *tree.ApplyTableExpr, ctx *BindContext) (int32, error) {
	var applyType plan.Node_ApplyType

	switch tbl.ApplyType {
	case tree.APPLY_TYPE_CROSS:
		applyType = plan.Node_CROSSAPPLY
	case tree.APPLY_TYPE_OUTER:
		applyType = plan.Node_OUTERAPPLY
	}

	leftCtx := NewBindContext(builder, ctx)
	rightCtx := NewBindContext(builder, ctx)

	leftChildID, err := builder.buildTable(tbl.Left, leftCtx, nil)
	if err != nil {
		return 0, err
	}

	// APPLY owns the left input at execution time.  The right-hand builder still
	// needs the input node for planning metadata and its bindings for argument
	// resolution, but must not attach a copy to the FUNCTION_SCAN tree.  The
	// apply operator evaluates the arguments and invokes the function once for
	// each left row itself.
	rightChildID, err := builder.buildTable(tbl.Right, rightCtx, &tableFunctionInput{
		nodeID: leftChildID,
		argCtx: leftCtx,
	})
	if err != nil {
		return 0, err
	}

	err = ctx.mergeContexts(builder.GetContext(), leftCtx, rightCtx)
	if err != nil {
		return 0, err
	}
	nodeID := builder.appendNode(&plan.Node{
		NodeType:  plan.Node_APPLY,
		Children:  []int32{leftChildID, rightChildID},
		ApplyType: applyType,
	}, ctx)
	return nodeID, nil
}

func (builder *QueryBuilder) buildTableFunction(tbl *tree.TableFunction, ctx *BindContext, input *tableFunctionInput) (int32, error) {
	var (
		err    error
		nodeId int32
	)

	// Argument visibility, planning metadata, and execution input are distinct
	// concepts.  JOIN and APPLY expose the same left bindings and node to their
	// right table-function builder, but only JOIN may make that node an execution
	// child.  APPLY supplies the left rows through its own operator.
	argCtx := ctx
	if input != nil && input.argCtx != nil {
		argCtx = input.argCtx
	}
	ctx.binder = NewTableBinder(builder, argCtx)

	exprs := make([]*plan.Expr, 0, len(tbl.Func.Exprs))
	for _, v := range tbl.Func.Exprs {
		curExpr, err := ctx.binder.BindExpr(v, 0, false)
		if err != nil {
			return 0, err
		}
		exprs = append(exprs, curExpr)
	}

	id := tbl.Id()

	// Plugin-registered table functions (hnsw_create / hnsw_search /
	// ivf_create / ivf_search / cagra_create / cagra_search /
	// ivfpq_create / ivfpq_search) live under
	// pkg/vectorindex/<algo>/plugin/plan/tablefunc.go. The plugin
	// registers each builder via planplugin.RegisterTableFunc at init
	// time; this lookup routes the parser-side dispatch through that
	// registry before the hardcoded switch below.
	if b, ok := planplugin.TableFunc(id); ok {
		nodeId, err = b(builder, tbl, ctx, exprs, nil)
	} else {
		switch id {
		case QueryPublicationTablesFunction, QueryPublicationColumnsFunction:
			nodeId, err = builder.buildQueryPublicationMetadataFunction(id, ctx, exprs)

		case "mo_current_roles":
			nodeId, err = builder.buildCurrentRoles(tbl, ctx, exprs, nil)
		case JSONTableFunctionName:
			nodeId, err = builder.buildJSONTable(tbl, ctx, exprs)
		case "unnest":
			nodeId, err = builder.buildUnnest(tbl, ctx, exprs, nil)
		case "generate_series":
			nodeId, err = builder.buildGenerateSeries(tbl, ctx, exprs, nil)
		case "generate_random_int64":
			nodeId = builder.buildGenerateRandomInt64(tbl, ctx, exprs, nil)
		case "generate_random_float64":
			nodeId = builder.buildGenerateRandomFloat64(tbl, ctx, exprs, nil)
		case "meta_scan":
			nodeId, err = builder.buildMetaScan(tbl, ctx, exprs, nil)
		case "current_account":
			nodeId, err = builder.buildCurrentAccount(tbl, ctx, exprs, nil)
		case "change_watermark":
			nodeId, err = builder.buildChangeWatermark(tbl, ctx, exprs, nil)
		case "table_changes":
			nodeId, err = builder.buildTableChanges(tbl, ctx, exprs, nil)
		case "metadata_scan":
			nodeId = builder.buildMetadataScan(tbl, ctx, exprs, nil)
		case "processlist", "mo_sessions":
			nodeId, err = builder.buildProcesslist(tbl, ctx, exprs, nil)
		case "mo_configurations":
			nodeId, err = builder.buildMoConfigurations(tbl, ctx, exprs, nil)
		case "mo_locks":
			nodeId, err = builder.buildMoLocks(tbl, ctx, exprs, nil)
		case "mo_transactions":
			nodeId, err = builder.buildMoTransactions(tbl, ctx, exprs, nil)
		case "mo_cache":
			nodeId, err = builder.buildMoCache(tbl, ctx, exprs, nil)
		case "mo_check_constraints":
			nodeId, err = builder.buildCheckConstraints(tbl, ctx, exprs, nil)
		case "fulltext_index_scan":
			nodeId, err = builder.buildFullTextIndexScan(tbl, ctx, exprs, nil)
		case "fulltext_index_tokenize":
			inputNodeID := int32(-1)
			if input != nil {
				inputNodeID = input.nodeID
			}
			nodeId, err = builder.buildFullTextIndexTokenize(tbl, ctx, exprs, nil, inputNodeID)
		case "stage_list":
			nodeId, err = builder.buildStageList(tbl, ctx, exprs, nil)
		case tree.MOPluginTableName:
			nodeId, err = builder.buildPluginExec(tbl, ctx, exprs, nil)
		case "parse_jsonl_data":
			nodeId, err = builder.buildParseJsonlData(tbl, ctx, exprs, nil)
		case "parse_jsonl_file":
			nodeId, err = builder.buildParseJsonlFile(tbl, ctx, exprs, nil)
		case "esql_tvf":
			nodeId, err = builder.buildEsqlTvf(tbl, ctx, exprs, nil)
		case tree.SQLTVFName:
			nodeId, err = builder.buildSqlTvf(tbl, ctx, exprs, nil)
		case "table_stats":
			nodeId = builder.buildTableStats(tbl, ctx, exprs, nil)
		case "load_file_chunks":
			nodeId = builder.buildLoadFileChunks(tbl, ctx, exprs, nil)
		default:
			err = moerr.NewNotSupportedf(builder.GetContext(), "table function '%s' not supported", id)
		}
	}
	if err != nil {
		return nodeId, err
	}

	// Builders may normalize or remove protocol-only arguments.  Inspect the
	// expressions the executor will actually evaluate, not the pre-builder
	// argument slice, before deciding whether the JOIN input is an execution
	// dependency.
	if input != nil && input.attachExecutionChild &&
		builder.tableFunctionDependsOnInput(builder.qry.Nodes[nodeId].TblFuncExprList, input.nodeID) {
		builder.qry.Nodes[nodeId].Children = []int32{builder.copyNode(ctx, input.nodeID)}
	}
	return nodeId, nil
}

// tableFunctionDependsOnInput reports whether any table-function argument
// reads a binding produced by inputNodeID.  FUNCTION_SCAN.Children is an
// execution dependency: the executor evaluates a function with a child once
// per child row, while a childless function is evaluated once as a source.
// Syntactic placement on a JOIN right side must not create that dependency.
func (builder *QueryBuilder) tableFunctionDependsOnInput(exprs []*plan.Expr, inputNodeID int32) bool {
	inputTags := make(map[int32]struct{})
	for _, tag := range builder.enumerateTags(inputNodeID) {
		inputTags[tag] = struct{}{}
	}

	for _, expr := range exprs {
		for tag := range inputTags {
			if containsTag(expr, tag) {
				return true
			}
		}
	}
	return false
}

func (builder *QueryBuilder) GetContext() context.Context {
	if builder == nil {
		return context.TODO()
	}
	return function.WithNoUnsignedSubtraction(builder.compCtx.GetContext(), builder.noUnsignedSubtraction)
}

// parseRankOption parses rank options from a map of option key-value pairs.
// Supported options are mode and nprobe. Unsupported keys and invalid values
// must fail here rather than silently falling back to session defaults.
func parseRankOption(options map[string]string, ctx context.Context) (*plan.RankOption, error) {
	if len(options) == 0 {
		return nil, nil
	}

	rankOption := &plan.RankOption{}
	for key, value := range options {
		switch strings.ToLower(key) {
		case "mode":
			// Validated below, retaining case-insensitive mode lookup.
		case "nprobe":
			nprobe, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			// Match the supported probe_limit session-variable domain.
			if err != nil || nprobe < 1 || nprobe > 80000 {
				return nil, moerr.NewInvalidInputf(ctx, "nprobe must be an integer between 1 and 80000, got '%s'", value)
			}
			rankOption.Nprobe = nprobe
		default:
			return nil, moerr.NewInvalidInputf(ctx, "unsupported rank option '%s'", key)
		}
	}

	// Helper function to get value from map case-insensitively
	getOptionValue := func(key string) (string, bool) {
		keyLower := strings.ToLower(key)
		for k, v := range options {
			if strings.ToLower(k) == keyLower {
				return v, true
			}
		}
		return "", false
	}

	if mode, ok := getOptionValue("mode"); ok {
		modeLower := strings.ToLower(strings.TrimSpace(mode))
		// Mode options:
		// - "pre": Enable vector index with BloomFilter pushdown
		// - "post": Enable vector index with standard behavior (post-filtering)
		// - "force": Force disable vector index, use full table scan
		// - "include": Enable explicit include-aware IVF optimization
		// - "auto": Adaptive mode that automatically selects the best strategy
		if modeLower != "pre" && modeLower != "post" && modeLower != "force" && modeLower != "include" && modeLower != "auto" {
			return nil, moerr.NewInvalidInputf(ctx, "mode must be 'pre', 'post', 'force', 'auto', or 'include', got '%s'", mode)
		}
		rankOption.Mode = modeLower
	}

	return rankOption, nil
}

func (builder *QueryBuilder) checkExprCanPushdown(expr *Expr, node *Node) bool {
	switch node.NodeType {
	case plan.Node_FUNCTION_SCAN:
		if onlyContainsTag(expr, node.BindingTags[0]) {
			return true
		}
		for _, childId := range node.Children {
			if builder.checkExprCanPushdown(expr, builder.qry.Nodes[childId]) {
				return true
			}
		}
		return false
	case plan.Node_TABLE_SCAN, plan.Node_EXTERNAL_SCAN:
		return onlyContainsTag(expr, node.BindingTags[0])
	case plan.Node_JOIN:
		if containsTag(expr, builder.qry.Nodes[node.Children[0]].BindingTags[0]) && containsTag(expr, builder.qry.Nodes[node.Children[1]].BindingTags[0]) {
			return true
		}
		for _, childId := range node.Children {
			if builder.checkExprCanPushdown(expr, builder.qry.Nodes[childId]) {
				return true
			}
		}
		return false

	default:
		for _, childId := range node.Children {
			if builder.checkExprCanPushdown(expr, builder.qry.Nodes[childId]) {
				return true
			}
		}
		return false
	}
}

func numericProjectionTableSelect(tableExpr tree.TableExpr) *tree.Select {
	for {
		switch expr := tableExpr.(type) {
		case *tree.ParenTableExpr:
			tableExpr = expr.Expr
		case *tree.Select:
			return expr
		default:
			return nil
		}
	}
}

func (builder *QueryBuilder) ResolveTsHint(tsExpr *tree.AtTimeStamp) (snapshot *Snapshot, err error) {
	if tsExpr == nil {
		return
	}

	conds := splitAstConjunction(tsExpr.Expr)
	if len(conds) != 1 {
		err = moerr.NewParseError(builder.GetContext(), "invalid timestamp hint")
		return
	}

	binder := NewDefaultBinder(builder.GetContext(), nil, nil, plan.Type{}, nil)
	binder.builder = builder
	defExpr, err := binder.BindExpr(conds[0], 0, false)
	if err != nil {
		return
	}
	exprLit, ok := defExpr.Expr.(*plan.Expr_Lit)
	if !ok {
		err = moerr.NewParseError(builder.GetContext(), "invalid timestamp hint")
		return
	}

	var tenant *SnapshotTenant
	if bgSnapshot := builder.compCtx.GetSnapshot(); IsSnapshotValid(bgSnapshot) {
		tenant = &SnapshotTenant{
			TenantName: bgSnapshot.Tenant.TenantName,
			TenantID:   bgSnapshot.Tenant.TenantID,
		}
	}

	switch lit := exprLit.Lit.Value.(type) {
	case *plan.Literal_Sval:
		if tsExpr.Type == tree.ATTIMESTAMPTIME {
			var ts time.Time
			if ts, err = time.Parse("2006-01-02 15:04:05.999999999", lit.Sval); err != nil {
				return
			}

			tsNano := ts.UTC().UnixNano()
			if tsNano <= 0 {
				err = moerr.NewInvalidArg(builder.GetContext(), "invalid timestamp value", lit.Sval)
				return
			}

			if time.Now().UTC().UnixNano()-tsNano <= options.DefaultGCTTL.Nanoseconds() && 0 <= time.Now().UTC().UnixNano()-tsNano {
				snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: tsNano}, Tenant: tenant}
			} else {
				var valid bool
				if valid, err = builder.compCtx.CheckTimeStampValid(tsNano); err != nil {
					return
				}

				if !valid {
					err = moerr.NewInvalidArg(builder.GetContext(), "invalid timestamp value, no corresponding snapshot ", lit.Sval)
					return
				}

				snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: tsNano}, Tenant: tenant}
			}
		} else if tsExpr.Type == tree.ATTIMESTAMPSNAPSHOT {
			snapshot, err = builder.compCtx.ResolveSnapshotWithSnapshotName(lit.Sval)
			if err != nil && strings.Contains(err.Error(), "find 0 snapshot records") {
				err = &snapshotNotFoundError{cause: err}
			}
			return
		} else if tsExpr.Type == tree.ATMOTIMESTAMP {
			// try human-readable datetime first, fall back to debug timestamp format
			if ts, err2 := time.Parse("2006-01-02 15:04:05.999999999", lit.Sval); err2 == nil {
				tsNano := ts.UTC().UnixNano()
				if tsNano <= 0 {
					err = moerr.NewInvalidArg(builder.GetContext(), "invalid timestamp value", lit.Sval)
					return
				}
				snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: tsNano}, Tenant: tenant}
			} else {
				var ts timestamp.Timestamp
				if ts, err = timestamp.ParseTimestamp(lit.Sval); err != nil {
					return
				}
				snapshot = &Snapshot{TS: &ts, Tenant: tenant}
			}
		} else if tsExpr.Type == tree.ASOFTIMESTAMP {
			var ts int64
			if ts, err = doResolveTimeStamp(lit.Sval); err != nil {
				return
			}
			tStamp := &timestamp.Timestamp{PhysicalTime: ts}
			snapshot = &Snapshot{TS: tStamp, Tenant: tenant}
		} else {
			err = moerr.NewInvalidArg(builder.GetContext(), "invalid timestamp hint type", tsExpr.Type.String())
			return
		}
	case *plan.Literal_I64Val:
		if tsExpr.Type == tree.ATTIMESTAMPTIME {
			if lit.I64Val <= 0 {
				err = moerr.NewInvalidArg(builder.GetContext(), "invalid timestamp value", lit.I64Val)
				return
			}
			snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: lit.I64Val}, Tenant: tenant}
		} else if tsExpr.Type == tree.ATMOTIMESTAMP {
			if lit.I64Val <= 0 {
				err = moerr.NewInvalidArg(builder.GetContext(), "invalid timestamp value", lit.I64Val)
				return
			}
			if bgSnapshot := builder.compCtx.GetSnapshot(); builder.isRestoreByTs {
				tenant = &SnapshotTenant{
					TenantName: bgSnapshot.Tenant.TenantName,
					TenantID:   bgSnapshot.Tenant.TenantID,
				}
			}
			snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: lit.I64Val}, Tenant: tenant}
		} else {
			err = moerr.NewInvalidArg(builder.GetContext(), "invalid timestamp hint for snapshot hint", lit.I64Val)
			return
		}
	default:
		err = moerr.NewInvalidArg(builder.GetContext(), "invalid input expr ", tsExpr.Expr.String())
	}

	return
}

func (builder *QueryBuilder) applyIcebergRefToScan(scan *plan.IcebergScan, ref *tree.IcebergRefSpec) error {
	if scan == nil || ref == nil || ref.Type == tree.IcebergRefNone {
		return nil
	}

	switch ref.Type {
	case tree.IcebergRefSnapshot:
		snapshotID, err := parseIcebergSnapshotID(builder.GetContext(), ref.Snapshot)
		if err != nil {
			return err
		}
		scan.SnapshotId = snapshotID
	case tree.IcebergRefTimestamp:
		timestampMS, err := builder.parseIcebergTimestampAsOfMS(ref.Timestamp)
		if err != nil {
			return err
		}
		scan.TimestampAsOf = timestampMS
	case tree.IcebergRefNamedRef:
		refName := string(ref.RefName)
		if refName == "" {
			return moerr.NewInvalidInput(builder.GetContext(), "FOR ICEBERG REF requires a ref name")
		}
		scan.Ref = refName
	default:
		return moerr.NewInvalidInput(builder.GetContext(), "unknown FOR ICEBERG ref type")
	}
	return nil
}

func parseIcebergSnapshotID(ctx context.Context, expr tree.Expr) (int64, error) {
	raw, err := icebergRefLiteralText(ctx, expr, "snapshot")
	if err != nil {
		return 0, err
	}
	snapshotID, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || snapshotID <= 0 {
		return 0, moerr.NewInvalidInputf(ctx, "FOR ICEBERG SNAPSHOT requires a positive int64 snapshot id: %s", raw)
	}
	return snapshotID, nil
}

func (builder *QueryBuilder) parseIcebergTimestampAsOfMS(expr tree.Expr) (int64, error) {
	raw, err := icebergRefLiteralText(builder.GetContext(), expr, "timestamp")
	if err != nil {
		return 0, err
	}

	loc := time.UTC
	if proc := builder.compCtx.GetProcess(); proc != nil && proc.GetSessionInfo() != nil && proc.GetSessionInfo().TimeZone != nil {
		loc = proc.GetSessionInfo().TimeZone
	}
	ts, err := types.ParseTimestamp(loc, raw, 6)
	if err != nil {
		return 0, moerr.NewInvalidInputf(builder.GetContext(), "invalid FOR ICEBERG TIMESTAMP AS OF value: %s", raw)
	}
	epochMicros := int64(ts) - int64(types.UnixToTimestamp(0))
	if epochMicros < 0 {
		return 0, moerr.NewInvalidInputf(builder.GetContext(), "FOR ICEBERG TIMESTAMP AS OF must be at or after Unix epoch: %s", raw)
	}
	return epochMicros / 1000, nil
}

func icebergRefLiteralText(ctx context.Context, expr tree.Expr, kind string) (string, error) {
	numVal, ok := expr.(*tree.NumVal)
	if !ok {
		return "", moerr.NewInvalidInputf(ctx, "FOR ICEBERG %s requires a literal", kind)
	}
	switch numVal.ValType {
	case tree.P_int64, tree.P_uint64, tree.P_char:
		raw := strings.TrimSpace(numVal.String())
		if raw == "" {
			return "", moerr.NewInvalidInputf(ctx, "FOR ICEBERG %s literal cannot be empty", kind)
		}
		return raw, nil
	default:
		return "", moerr.NewInvalidInputf(ctx, "FOR ICEBERG %s requires an integer or string literal", kind)
	}
}

func IsSnapshotValid(snapshot *Snapshot) bool {
	if snapshot == nil {
		return false
	}

	if snapshot.TS == nil || snapshot.TS.Equal(timestamp.Timestamp{PhysicalTime: 0, LogicalTime: 0}) {
		return false
	}

	return true
}

// collectLockTargets traverses the plan tree rooted at nodeID and collects
// LockTarget entries for all TABLE_SCAN nodes found. This supports SELECT ... FOR UPDATE
// with JOIN tables by locking rows from every table involved in the query.
//
// For SEMI / ANTI / SINGLE joins we only walk the left child: the right side
// (typically the flattened body of an EXISTS / IN / scalar subquery) does not
// contribute to the outer result rows and must not be locked, matching MySQL's
// rule that an outer FOR UPDATE does not lock subquery tables.
func (builder *QueryBuilder) collectLockTargets(nodeID int32, callerCtx *BindContext, mode lockpb.LockMode) []*plan.LockTarget {
	node := builder.qry.Nodes[nodeID]
	var targets []*plan.LockTarget

	nodeCtx := builder.ctxByNode[nodeID]
	if callerCtx != nil && !callerCtx.bindingCte() && nodeCtx != nil && nodeCtx.bindingCte() {
		return targets
	}

	if node.NodeType == plan.Node_JOIN {
		switch node.JoinType {
		case plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK:
			if len(node.Children) > 0 {
				targets = append(targets, builder.collectLockTargets(node.Children[0], callerCtx, mode)...)
			}
			return targets
		}
	}

	if node.NodeType == plan.Node_TABLE_SCAN {
		tableDef := node.GetTableDef()
		if tableDef != nil && tableDef.Pkey != nil {
			pkPos, pkTyp := getPkPos(tableDef, false)
			if pkPos >= 0 {
				lockTarget := &plan.LockTarget{
					ForShare:           mode == lockpb.LockMode_Shared,
					RequireExactRows:   builder.requiresExactLockingReadRows(node.ObjRef.GetSchemaName(), node.ObjRef.GetObjName(), mode),
					Mode:               mode,
					TableId:            tableDef.TblId,
					PrimaryColIdxInBat: int32(pkPos),
					PrimaryColRelPos:   node.BindingTags[0],
					PrimaryColTyp:      pkTyp,
					Block:              true,
					RefreshTsIdxInBat:  -1,
				}

				// Lock refresh can prune only when one projected input is sufficient.
				if cols := partitionColumns(tableDef); len(cols) == 1 && cols[0] >= 0 && int(cols[0]) < len(tableDef.Cols) {
					lockTarget.HasPartitionCol = true
					lockTarget.PartitionColIdxInBat = cols[0]
				}

				targets = append(targets, lockTarget)
			}
		}
	}

	for _, childID := range node.Children {
		targets = append(targets, builder.collectLockTargets(childID, callerCtx, mode)...)
	}

	return targets
}

// LockSkipLocked and LockNoWait are row conflict policies on a LOCK_OP plan node.
const (
	LockSkipLocked = "skip_locked"
	LockNoWait     = "nowait"
)

// isHistoricalSnapshot reports whether relation resolution will switch from
// the current transaction to the requested snapshot transaction.
func (builder *QueryBuilder) isHistoricalSnapshot(snapshot *Snapshot) bool {
	if !IsSnapshotValid(snapshot) {
		return false
	}

	proc := builder.compCtx.GetProcess()
	if proc == nil {
		return false
	}
	txnOp := proc.GetTxnOperator()
	if txnOp == nil {
		return false
	}
	return snapshot.TS.Less(txnOp.Txn().SnapshotTS)
}
