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
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/sql/features"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	sqldatastream "github.com/matrixorigin/matrixone/pkg/sql/datastream"
	"github.com/matrixorigin/matrixone/pkg/sql/foreignext"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	sqlkafka "github.com/matrixorigin/matrixone/pkg/sql/kafka"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/json"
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

func NewSnapshotNotFoundError(ctx context.Context, snapshotName string) error {
	return moerr.NewInvalidInputf(ctx, "snapshot '%s' not found", snapshotName)
}

func resolveDivPrecisionIncrement(ctx CompilerContext) int32 {
	value, err := ctx.ResolveVariable("div_precision_increment", true, false)
	if err == nil {
		if increment, ok := value.(int64); ok {
			return int32(increment)
		}
	}
	return function.DefaultDivPrecisionIncrement
}

// DDL expression binders are independent of QueryBuilder. Bind persisted
// expressions with the same statement setting as ordinary SELECT expressions.
func ddlExpressionContext(ctx CompilerContext, base context.Context) context.Context {
	bound := function.WithDivPrecisionIncrement(base, resolveDivPrecisionIncrement(ctx))
	if legacy, explicit := function.PersistedRadixBinding(ctx.GetContext()); explicit {
		bound = function.WithPersistedRadixBinding(bound, legacy)
	}
	if archive, ok := ctx.GetContext().Value(tableDumpRadixReplayKey{}).(bool); ok {
		bound = context.WithValue(bound, tableDumpRadixReplayKey{}, archive)
	}
	if ordinals, archiveReplay := TableDumpSchemaReplay(ctx.GetContext()); archiveReplay {
		bound = WithTableDumpSchemaReplay(bound, ordinals)
	} else if ctx.GetContext().Value(legacyTableExpressionReplayKey{}) != nil {
		bound = WithLegacyTableExpressionReplay(bound)
	}
	if function.LegacyFloatStringBounds(ctx.GetContext()) {
		bound = function.WithLegacyFloatStringBounds(bound)
	}
	if function.LegacySpecialConsumers(ctx.GetContext()) {
		bound = function.WithLegacySpecialConsumers(bound)
	}
	if function.LegacyDecimalIntegerDiv(ctx.GetContext()) {
		bound = function.WithLegacyDecimalIntegerDiv(bound)
	}
	if function.LegacyTimestampAddSecond(ctx.GetContext()) {
		bound = function.WithLegacyTimestampAddSecond(bound)
	}
	if function.LegacyTemporalNullability(ctx.GetContext()) {
		bound = function.WithLegacyTemporalNullability(bound)
	}
	if function.LegacyTimeDuration(ctx.GetContext()) {
		bound = function.WithLegacyTimeDuration(bound)
	}
	if function.LegacyTimeNullability(ctx.GetContext()) {
		bound = function.WithLegacyTimeNullability(bound)
	}
	if binding := function.UnixTimestampBindingFromContext(ctx.GetContext()); binding != function.UnixTimestampCurrent {
		bound = function.WithUnixTimestampBinding(bound, binding)
	}
	// D11 carrier two: standalone DDL binders take no QueryBuilder and no
	// BindContext, so the boolean-semantics statement setting rides this same
	// carrier. A native-mode session authors persisted expressions with the
	// exact pre-contract behavior, byte-identical to what SELECT binds.
	if !function.MySQLConditionalBooleanContractsFromProcess(ctx.GetProcess()) {
		bound = function.WithMySQLConditionalBooleanContracts(bound, false)
	}
	return bound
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
	var boolSumAvgCompat bool
	var noUnsignedSubtraction bool
	divPrecisionIncrement := resolveDivPrecisionIncrement(ctx)
	// D11 two-carrier scalar: resolve the statement's MatrixOneNativeMode
	// decision with the same single resolver the BindContext and DDL
	// expression contexts use, so the builder-scoped DML paths that resolve
	// through QueryBuilder.GetContext (UPDATE / ODKU assignment casts,
	// projected rewrites, plan checks) bind with the statement's actual
	// boolean-contracts decision instead of the absent-scalar MySQL default.
	matrixOneNativeMode := !function.MySQLConditionalBooleanContractsFromProcess(ctx.GetProcess())

	mode, err := ctx.ResolveVariable("sql_mode", true, false)
	if err == nil {
		if modeStr, ok := mode.(string); ok {
			onlyFullGroupBy := mysql.HasSQLMode(modeStr, "ONLY_FULL_GROUP_BY")
			mysqlCompatible = !onlyFullGroupBy
			mysqlFullGroupByCompat = onlyFullGroupBy && !mysql.HasMatrixOneNativeSQLMode(modeStr)
			boolSumAvgCompat = mysql.HasEnableBoolSumAvgSQLMode(modeStr)
			noUnsignedSubtraction = mysql.HasSQLMode(modeStr, "NO_UNSIGNED_SUBTRACTION")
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

	return &QueryBuilder{
		qry: &Query{
			StmtType: queryType,
			MaxDop:   int64(maxDop),
		},
		compCtx:                  ctx,
		ctxByNode:                []*BindContext{},
		nameByColRef:             make(map[[2]int32]string),
		scanTableAliasByTag:      make(map[int32]string),
		protectedScans:           make(map[int32]int),
		projectSpecialGuards:     make(map[int32]*specialIndexGuard),
		setBitmapByDisplayNode:   make(map[[2]int32]int32),
		indexHintOwnerByNode:     make(map[int32]int32),
		userWindowNodes:          make(map[int32]struct{}),
		internalTopNWindows:      make(map[int32]struct{}),
		partitionTopNWindowNodes: make(map[int32]struct{}),
		nextBindTag:              0,
		mysqlCompatible:          mysqlCompatible,
		mysqlFullGroupByCompat:   mysqlFullGroupByCompat,
		boolSumAvgCompat:         boolSumAvgCompat,
		noUnsignedSubtraction:    noUnsignedSubtraction,
		matrixOneNativeMode:      matrixOneNativeMode,
		divPrecisionIncrement:    divPrecisionIncrement,
		aggSpillMem:              aggSpillMem,
		joinSpillMem:             joinSpillMem,
		sortSpillMem:             sortSpillMem,
		tag2Table:                make(map[int32]*TableDef),
		tag2NodeID:               make(map[int32]int32),
		isPrepareStatement:       isPrepareStatement,
		deleteSteps:              make(map[deleteSourceKey]int32),
		skipStats:                skipStats,
		optimizationHistory:      make([]string, 0),
		// -1 means "no old-row delete maintenance" (set only on ODKU into an
		// irregular-index table); step 0 is a valid index so it cannot be the zero value.
		irregularMaintDeleteStep:           -1,
		irregularMaintInsertOnlySourceStep: -1,
		returningSourceStep:                -1,
		returningFilterPos:                 -1,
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
			case plan.Node_FILTER, plan.Node_ASSERT:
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
				option := util.FormatOption{
					ExpandVec:       false,
					ExpandVecMaxLen: 0,
					MaxDepth:        7, // Limit depth to avoid overly long output
				}
				exprStr = util.FormatExpr(expr, option)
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
		keyPairs := make([]string, 0, len(colMap))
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

// removeAliasDots replaces the dots in the alias of a scan with "_" in the
// names of its ColRefs, if the table has a dotted column. The scan finds its
// columns by these names only. With the columns `a.b` and `b`, the name
// "x.a.b" would be the first of them for the alias x, and the second one for
// the alias `x.a`. See sqlutil.ResolveColumnName.
func (builder *QueryBuilder) removeAliasDots(tag int32, cols []*plan.ColDef) {
	if !slices.ContainsFunc(cols, func(col *plan.ColDef) bool { return strings.Contains(col.Name, ".") }) {
		return
	}
	for i, col := range cols {
		ref := [2]int32{tag, int32(i)}
		suffix := "." + strings.ToLower(col.Name)
		if alias, ok := strings.CutSuffix(builder.nameByColRef[ref], suffix); ok {
			builder.nameByColRef[ref] = strings.ReplaceAll(alias, ".", "_") + suffix
		}
	}
}

// qualifiedColumnTableName removes the known column suffix, which may itself
// contain dots. Bound column names are normalized to lower case.
func qualifiedColumnTableName(name, column string) string {
	if table, ok := strings.CutSuffix(name, "."+column); ok {
		return table
	}
	if table, ok := strings.CutSuffix(name, "."+strings.ToLower(column)); ok {
		return table
	}
	return ""
}

// inheritScanTableAlias preserves the logical SQL binding when a scan gets a
// fresh tag, independently of the physical names registered for its columns.
func (builder *QueryBuilder) inheritScanTableAlias(sourceTag, targetTag int32) {
	if alias, ok := builder.scanTableAliasByTag[sourceTag]; ok {
		builder.scanTableAliasByTag[targetTag] = alias
	}
}

func (builder *QueryBuilder) scanProjectColRef(globalRef [2]int32, colPos int32) *plan.ColRef {
	return &plan.ColRef{
		RelPos:  0,
		ColPos:  colPos,
		Name:    builder.nameByColRef[globalRef],
		TblName: builder.scanTableAliasByTag[globalRef[0]],
	}
}

func (builder *QueryBuilder) remapSingleColRef(col *plan.ColRef, colMap map[[2]int32][2]int32, remapInfo *RemapInfo) error {
	mapID := [2]int32{col.RelPos, col.ColPos}
	if mappedCol, ok := colMap[mapID]; ok {
		col.RelPos = mappedCol[0]
		col.ColPos = mappedCol[1]
		col.Name = builder.nameByColRef[mapID]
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
	case *plan.Expr_List:
		for _, arg := range ne.List.List {
			if err := builder.remapColRefForExpr(arg, colMap, remapInfo); err != nil {
				return err
			}
		}
	case *plan.Expr_Dependent:
		for _, args := range [][]*plan.Expr{ne.Dependent.Inputs, ne.Dependent.Lhs} {
			for _, arg := range args {
				if err := builder.remapColRefForExpr(arg, colMap, remapInfo); err != nil {
					return err
				}
			}
		}
		// Comparison already addresses the materialized lhs/rhs tuples.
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
	source, elseSource, ok := ifNullCaseSources(fn)
	if !ok {
		return false
	}
	if source.AuxId < 0 && source.AuxId == elseSource.AuxId {
		return true
	}
	return exprStructuralEqual(source, elseSource)
}

func ifNullCaseSources(fn *plan.Function) (source, elseSource *plan.Expr, ok bool) {
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "case" || len(fn.Args) != 3 {
		return nil, nil, false
	}
	condition := fn.Args[0].GetF()
	if condition == nil || condition.Func == nil || condition.Func.ObjName != "isnull" || len(condition.Args) != 1 {
		return nil, nil, false
	}
	elseSource = ifNullCaseElseSource(fn.Args[2])
	if condition.Args[0] == nil || elseSource == nil {
		return nil, nil, false
	}
	return condition.Args[0], elseSource, true
}

// CASE type reconciliation can add CAST nodes around IFNULL's ELSE source.
// Ignore those binder-introduced casts when recognizing the rewrite.
func ifNullCaseElseSource(elseExpr *plan.Expr) *plan.Expr {
	for {
		fn := elseExpr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) == 0 ||
			fn.GetSyntaxExplicitCast() {
			return elseExpr
		}
		_, overload := function.DecodeOverloadID(fn.Func.Obj)
		if overload != 0 {
			return elseExpr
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
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		col := impl.Col
		if col == nil {
			expr.Typ.NotNullable = false
			return
		}
		relPos, colPos := int(col.RelPos), int(col.ColPos)
		expr.Typ.NotNullable = relPos >= 0 && relPos < len(inputs) &&
			colPos >= 0 && colPos < len(inputs[relPos]) &&
			inputs[relPos][colPos] != nil && inputs[relPos][colPos].Typ.NotNullable
	case *plan.Expr_F:
		fn := impl.F
		if fn == nil || fn.Func == nil {
			expr.Typ.NotNullable = false
			return
		}
		for _, arg := range fn.Args {
			if arg == nil {
				expr.Typ.NotNullable = false
				return
			}
			refreshExprNullabilityFromInputs(arg, inputs...)
		}
		// The children now carry their materialized input contracts. Deducing
		// from them directly avoids recursively rescanning each subtree.
		if isIfNullCase(fn) {
			expr.Typ.NotNullable = fn.Args[1].Typ.NotNullable || fn.Args[2].Typ.NotNullable
		} else {
			expr.Typ.NotNullable = function.DeduceNotNullable(fn.Func.Obj, fn.Args)
		}
	}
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
		case plan.Node_LEFT, plan.Node_ASOF_LEFT:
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
	leftType = setOperationDecimalAttributes(nodeType, leftType, rightType)
	switch nodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL:
		if commonType, ok := function.CommonMediumIntType([]types.Type{
			{Oid: types.T(leftType.Id), Width: leftType.Width, Scale: leftType.Scale},
			{Oid: types.T(rightType.Id), Width: rightType.Width, Scale: rightType.Scale},
		}); ok {
			leftType.Width = commonType.Width
		}
		leftType.NotNullable = leftType.NotNullable && rightType.NotNullable
	}
	return leftType
}

// setOperationDecimalAttributes derives the numeric attribute mask of one
// materialized set-operation column. Set outputs are derived rows: MySQL
// documents ZEROFILL as ignored for UNION queries, and the same materialized
// boundary applies uniformly to INTERSECT/MINUS. UNION/UNION ALL clear the
// ZEROFILL bit and keep UNSIGNED only when every branch carries it (the same
// shape as the NotNullable AND-merge); every other set operation clears both
// bits. Only numeric_attributes is touched; width/scale/nullability/collation
// stay byte-identical, and non-decimal branches are unaffected. Domain
// admission never keys on a set-op output mask: enforcement happens at
// attributed target writes, and a set-op output is not ProvenanceSingleSource,
// so CTAS over a UNION lands mask 0 under the computed-expression rule.
func setOperationDecimalAttributes(
	nodeType plan.Node_NodeType,
	leftType, rightType plan.Type,
) plan.Type {
	if !types.T(leftType.Id).IsDecimal() {
		return leftType
	}
	if nodeType == plan.Node_UNION || nodeType == plan.Node_UNION_ALL {
		leftType.NumericAttributes = leftType.NumericAttributes &
			rightType.NumericAttributes & types.NumericAttributeUnsigned
		return leftType
	}
	leftType.NumericAttributes = 0
	return leftType
}

// setOperationPureCharCommonType keeps a set operation made exclusively from
// CHAR expressions in the fixed-width CHAR domain. The conditional-expression
// resolver may promote CHAR with VARCHAR/TEXT to a variable string, but that
// rule is not valid for set-operation row materialization.
func setOperationPureCharCommonType(source []types.Type) (types.Type, bool) {
	if len(source) == 0 {
		return types.Type{}, false
	}
	// a RuneX CHAR branch is in the CHAR domain it stands for
	result := source[0].DeclaredType()
	if result.Oid != types.T_char {
		return types.Type{}, false
	}
	for _, typ := range source[1:] {
		if typ = typ.DeclaredType(); typ.Oid != types.T_char {
			return types.Type{}, false
		}
		if result.Width < typ.Width {
			result.Width = typ.Width
		}
	}
	result = types.MergeStringCollationMetadata(result, source)
	return result, true
}

// A set-operation column that combines DATE and TIME inputs must keep both
// domains: MySQL types it as DATETIME so the time-of-day survives, while
// coalesce-style scoring prefers DATE and silently discards it. Null-only
// branches are already filtered out of source. Any non-temporal input keeps
// the existing resolution, and a DATETIME or TIMESTAMP input contributes
// only its fractional-second precision. The result carries the widest
// fractional-second precision of the temporal inputs.
func setOperationDateTimeCommonType(source []types.Type) (types.Type, bool) {
	hasDate, hasTime := false, false
	var scale int32
	for _, typ := range source {
		switch typ.Oid {
		case types.T_date:
			hasDate = true
		case types.T_time:
			hasTime = true
		case types.T_datetime, types.T_timestamp:
		default:
			return types.Type{}, false
		}
		if typ.Scale > scale {
			scale = typ.Scale
		}
	}
	if !hasDate || !hasTime {
		return types.Type{}, false
	}
	return types.New(types.T_datetime, scale, scale), true
}

// Fixed-width binary branches must share one padded representation before a
// set operation compares or materializes their rows. A nonpositive width
// denotes an unspecified bound, so it must remain unbounded rather than
// inheriting a fixed width from another branch.
func setOperationPureBinaryCommonType(source []types.Type) (types.Type, bool) {
	if len(source) == 0 || source[0].Oid != types.T_binary {
		return types.Type{}, false
	}
	result := source[0]
	for _, typ := range source[1:] {
		if typ.Oid != types.T_binary {
			return types.Type{}, false
		}
	}
	for _, typ := range source {
		if typ.Width <= 0 {
			return types.New(types.T_blob, types.MaxLongTextLen, 0), true
		}
		if typ.Width > result.Width {
			result.Width = typ.Width
		}
	}
	return result, true
}

// A SQL set materializes its branches in a common string domain. A raw
// radix literal supplies bytes here, while its character-shaped type still
// describes the literal to other expressions and protocol consumers.
func setOperationMaterializedStringType(ctx context.Context, branches []*Expr, target Type) (Type, error) {
	chosen, _, err := resolveExpressionCollation(ctx, "union",
		expressionCollationCandidates(branches, expressionCollationIndexes("union", len(branches))))
	if err != nil {
		return Type{}, err
	}
	if chosen.charset != uint32(types.CharsetBinary) {
		chosen.apply(&target)
		applyMixedTextBinaryCollationType(&target)
		if oid := types.T(target.Id); oid == types.T_char || oid == types.T_varchar {
			for _, expr := range branches {
				if types.T(expr.Typ.Id).IsMySQLString() {
					target.Width = max(target.Width, expr.Typ.Width)
				}
			}
		}
		return target, nil
	}

	var width uint64
	for _, expr := range branches {
		input := makeTypeByPlan2Expr(expr)
		if function.IsBinaryCharacterType(input) {
			if literal := expr.GetLit(); literal != nil && !literal.Isnull && literal.Src == nil &&
				expr.GetPreparedNumeric().GetStringDomainSource() == nil {
				if value, ok := literal.Value.(*plan.Literal_Sval); ok {
					width = max(width, uint64(len(value.Sval)))
					continue
				}
			}
		}
		bound, known := function.StringResultByteBound(input)
		if !known || bound > uint64(types.MaxVarBinaryLen) {
			width = uint64(types.MaxVarBinaryLen) + 1
			break
		}
		width = max(width, bound)
	}
	byteType := types.T_blob.ToType()
	if width <= uint64(types.MaxVarBinaryLen) {
		byteType = types.New(types.T_varbinary, int32(width), 0)
	}
	target = makePlan2TypeValue(&byteType)
	chosen.apply(&target)
	return target, nil
}

// A set operation whose value-bearing branches are all legal BIT columns keeps
// the BIT domain. The coalesce resolver falls back to the integer domain and
// silently drops the declared bit width, which changes LENGTH bytes and the
// outer predicates of the materialized column. The common type keeps the
// widest declared width: narrower branches align through the supported
// bit->bit widening cast, and an empty typed branch still contributes its
// static width. A width outside 1..MaxBitLen is not a declared bound this rule
// understands, so such an input keeps the historical coalesce resolution
// instead of being silently capped.
func setOperationPureBitCommonType(source []types.Type) (types.Type, bool) {
	if len(source) == 0 {
		return types.Type{}, false
	}
	var maxWidth int32
	for _, typ := range source {
		if typ.Oid != types.T_bit {
			return types.Type{}, false
		}
		if typ.Width < 1 || typ.Width > types.MaxBitLen {
			return types.Type{}, false
		}
		if typ.Width > maxWidth {
			maxWidth = typ.Width
		}
	}
	result := types.T_bit.ToType()
	result.Width = maxWidth
	return result, true
}

// A winning text collation needs a text result type even when the safe common
// byte bound was first chosen in the binary domain. In particular, BLOB's
// result decoding does not preserve UTF-8 text for prepared parameters.
func applyMixedTextBinaryCollationType(typ *plan.Type) {
	if typ.Charset == uint32(types.CharsetBinary) {
		return
	}
	switch types.T(typ.Id) {
	case types.T_varbinary:
		typ.Id = int32(types.T_varchar)
	case types.T_blob:
		typ.Id = int32(types.T_text)
	}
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
	if _, protected := builder.existentialGateProjects[nodeId]; protected {
		builder.existentialGateProjects[newNodeId] = struct{}{}
	}
	if aliases, ok := builder.scalarReaggAliases[nodeId]; ok {
		builder.scalarReaggAliases[newNodeId] = append([]scalarReaggAlias(nil), aliases...)
	}
	return newNodeId
}

// aggregateDependsOnInputOrder reports whether an aggregate's result depends
// on the order of its input rows.
func aggregateDependsOnInputOrder(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	return aggexec.TraitsOfCall(int64(uint64(fn.Func.Obj)&function.DistinctMask), fn.AggConfig).OrderSensitive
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

	fid, _ := BuiltinFunctionID(expr.GetF())
	switch fid {
	case function.STARCOUNT:
		cost.aggregateCost = 0
	case function.COUNT, function.MIN, function.MAX, function.ANY_VALUE, function.BIT_AND, function.BIT_OR,
		function.BIT_XOR, function.SUM:
		cost.aggregateCost = 1
	case function.AVG:
		cost.aggregateCost = 2
	case function.GROUP_CONCAT, function.JSON_ARRAYAGG, function.JSON_OBJECTAGG:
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

	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_ASSERT, plan.Node_MATERIAL, plan.Node_PARTITION:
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

func (builder *QueryBuilder) remapRegularIndexPreInsert(
	nodeID int32, step int32, colRefCnt map[[2]int32]int,
	colRefBool map[[2]int32]bool, sinkColRef map[[2]int32]int,
	preInsertCtx *plan.PreInsertUkCtx,
) (*ColRefRemapping, error) {
	node := builder.qry.Nodes[nodeID]
	if preInsertCtx == nil || len(node.Children) != 1 {
		return nil, moerr.NewInternalError(builder.GetContext(), "invalid regular index pre-insert node")
	}
	child := builder.qry.Nodes[node.Children[0]]
	if len(child.BindingTags) != 1 {
		return nil, moerr.NewInternalError(builder.GetContext(), "invalid regular index pre-insert input")
	}
	if len(node.BindingTags) == 0 {
		node.BindingTags = []int32{builder.genNewBindTag()}
	}

	childTag := child.BindingTags[0]
	preservedRefs := make([][2]int32, len(child.ProjectList))
	for i := range child.ProjectList {
		ref := [2]int32{childTag, int32(i)}
		preservedRefs[i] = ref
		colRefCnt[ref]++
	}
	pkRef := [2]int32{childTag, preInsertCtx.PkColumn}
	childRemapping, err := builder.remapAllColRefs(
		node.Children[0], step, colRefCnt, colRefBool, sinkColRef,
	)
	if err != nil {
		return nil, err
	}
	for _, ref := range preservedRefs {
		colRefCnt[ref]--
	}
	for i, oldPos := range preInsertCtx.Columns {
		pos, ok := childRemapping.globalToLocal[[2]int32{childTag, oldPos}]
		if !ok {
			return nil, moerr.NewInternalError(builder.GetContext(), "missing regular index key column")
		}
		preInsertCtx.Columns[i] = pos[1]
	}
	pkPos, ok := childRemapping.globalToLocal[pkRef]
	if !ok {
		return nil, moerr.NewInternalError(builder.GetContext(), "missing regular index primary key column")
	}
	preInsertCtx.PkColumn = pkPos[1]

	remapping := &ColRefRemapping{
		globalToLocal:    make(map[[2]int32][2]int32),
		preserveRowCount: true,
	}
	for i, expr := range node.ProjectList {
		if col := expr.GetCol(); col != nil && col.RelPos >= 0 {
			col.RelPos = 0
			col.ColPos = int32(len(child.ProjectList) - 1)
		}
		remapping.addColRef([2]int32{node.BindingTags[0], int32(i)})
	}
	node.BindingTags = nil
	return remapping, nil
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

func isSetOperation(nodeType plan.Node_NodeType) bool {
	switch nodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
		return true
	}
	return false
}

// These untagged nodes preserve their child's logical output schema before remapping.
func isSchemaPreservingWrapper(node *plan.Node) bool {
	if len(node.BindingTags) != 0 || len(node.Children) != 1 {
		return false
	}
	switch node.NodeType {
	case plan.Node_FILTER, plan.Node_ASSERT, plan.Node_SORT, plan.Node_PARTITION:
		return true
	}
	return false
}

func (builder *QueryBuilder) setOperationInput(nodeID int32) *plan.Node {
	node := builder.qry.Nodes[nodeID]
	for isSchemaPreservingWrapper(node) {
		node = builder.qry.Nodes[node.Children[0]]
	}
	return node
}

func (builder *QueryBuilder) setOperationOutputCanPrune(node *plan.Node, pos int, memo map[[2]int32]bool) bool {
	key := [2]int32{node.NodeId, int32(pos)}
	if result, ok := memo[key]; ok {
		return result
	}
	// A false entry also closes a cyclic lineage conservatively, without a
	// second state table. Every owner/ordinal is expanded at most once.
	memo[key] = false
	if pos < 0 || pos >= len(node.ProjectList) {
		return false
	}
	if isSetOperation(node.NodeType) {
		// A nested set retains its own observable evaluations. Discarding an
		// already-evaluated output vector here neither removes nor repeats them.
		// Stopping at this owner also avoids rescanning a UNION chain at each level.
		memo[key] = true
		return true
	}
	expr := node.ProjectList[pos]
	result := canDiscardProjection(expr, inInformationSchemaTables(node)) && builder.setOperationAliasesCanPrune(expr, memo)
	memo[key] = result
	return result
}

// sharedCTESinkOutputCanPrune proves totality inside the producer subtree.
// Reader tags point back to SINK_SCAN, so following the global tag owner would
// close a self-reference rather than establish the producer output contract.
func (builder *QueryBuilder) sharedCTESinkOutputCanPrune(sink *plan.Node, pos int, memo map[[2]int32]bool) bool {
	if sink == nil || sink.NodeType != plan.Node_SINK || sink.ExtraOptions != materialized.CTESinkOption ||
		len(sink.BindingTags) != 1 || len(sink.Children) != 1 || pos < 0 || pos >= len(sink.ProjectList) {
		return false
	}
	if _, preserve := builder.preserveSinkProjection[sink.NodeId]; preserve {
		return false
	}
	root := sink.Children[0]
	if root < 0 || int(root) >= len(builder.qry.Nodes) || builder.qry.Nodes[root] == nil {
		return false
	}
	expr := sink.ProjectList[pos]
	if expr == nil {
		return false
	}
	col := expr.GetCol()
	if col == nil || col.RelPos != sink.BindingTags[0] || col.ColPos != int32(pos) {
		return false
	}
	key := [2]int32{sink.NodeId, int32(pos)}
	if result, ok := memo[key]; ok {
		return result
	}
	memo[key] = false
	var ctx *BindContext
	if int(sink.NodeId) < len(builder.ctxByNode) && sink.NodeId >= 0 {
		ctx = builder.ctxByNode[sink.NodeId]
	}
	result := builder.cteExprIsTotal(root, expr, ctx, make(map[[2]int32]bool))
	memo[key] = result
	return result
}

func (builder *QueryBuilder) sharedCTEScanOutputCanPrune(scan *plan.Node, pos int, memo map[[2]int32]bool) bool {
	if scan == nil || scan.NodeType != plan.Node_SINK_SCAN || len(scan.SourceStep) != 1 || len(scan.BindingTags) != 1 ||
		pos < 0 || pos >= len(scan.ProjectList) {
		return false
	}
	if _, preserve := builder.preserveScanProjection[scan.NodeId]; preserve {
		return false
	}
	step := scan.SourceStep[0]
	if step < 0 || int(step) >= len(builder.qry.Steps) {
		return false
	}
	sinkID := builder.qry.Steps[step]
	if sinkID < 0 || int(sinkID) >= len(builder.qry.Nodes) {
		return false
	}
	sink := builder.qry.Nodes[sinkID]
	expr := scan.ProjectList[pos]
	if expr == nil || sink == nil || len(scan.ProjectList) != len(sink.ProjectList) {
		return false
	}
	if pos >= len(sink.ProjectList) || sink.ProjectList[pos] == nil {
		return false
	}
	typ := sink.ProjectList[pos].Typ
	if expr.Typ.Id != typ.Id || expr.Typ.Width != typ.Width || expr.Typ.Scale != typ.Scale || expr.Typ.Enumvalues != typ.Enumvalues || expr.Typ.Charset != typ.Charset {
		return false
	}
	col := expr.GetCol()
	if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos != int32(pos) {
		return false
	}
	return builder.sharedCTESinkOutputCanPrune(sink, pos, memo)
}

// A pure expression may reference a side effect behind a projection alias.
// Follow column lineage even inside arithmetic/casts, using the existing tag owner.
func (builder *QueryBuilder) setOperationAliasesCanPrune(expr *plan.Expr, memo map[[2]int32]bool) bool {
	if col := expr.GetCol(); col != nil {
		sourceID, ok := builder.tag2NodeID[col.RelPos]
		if !ok {
			return false
		}
		source := builder.qry.Nodes[sourceID]
		switch source.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_VALUE_SCAN, plan.Node_EXTERNAL_SCAN, plan.Node_FUNCTION_SCAN:
			// Function scans retain their invocation, arguments, filters and row
			// carrier independently of pruning an unused output column.
			// Scan owners prune unused columns while retaining their own demands,
			// including full records needed by external error-reporting outputs.
			return true
		case plan.Node_AGG, plan.Node_SAMPLE, plan.Node_TIME_WINDOW:
			// These owners prune computed slots while retaining effects,
			// grouping/HAVING, time boundaries and row-count/row-set safeguards.
			return len(source.BindingTags) >= 2
		case plan.Node_WINDOW, plan.Node_FILL:
			// These owners retain effects, filter consumers and partition inputs.
			return len(source.BindingTags) == 1
		case plan.Node_PROJECT, plan.Node_MATERIAL:
			return builder.setOperationOutputCanPrune(source, int(col.ColPos), memo)
		case plan.Node_SINK_SCAN:
			return builder.sharedCTEScanOutputCanPrune(source, int(col.ColPos), memo)
		default:
			// Other schema owners can expose self references or computed slots,
			// not projection definitions. Preserve unresolved evaluations.
			return isSetOperation(source.NodeType)
		}
	}
	if f := expr.GetF(); f != nil {
		for _, arg := range f.Args {
			if !builder.setOperationAliasesCanPrune(arg, memo) {
				return false
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if !builder.setOperationAliasesCanPrune(item, memo) {
				return false
			}
		}
	}
	return true
}

// Align already-evaluated input vectors at this edge, keeping a nested set
// operator's complete equality tuple intact. The common identity layout adds no node.
func (builder *QueryBuilder) alignSetOperationInput(nodeID int32, refs [][2]int32, positions []int, mapping *ColRefRemapping) (int32, error) {
	node := builder.qry.Nodes[nodeID]
	identity := len(node.ProjectList) == len(positions)
	for i, pos := range positions {
		local, ok := mapping.globalToLocal[refs[pos]]
		if !ok || local[0] != 0 || local[1] < 0 || int(local[1]) >= len(node.ProjectList) {
			return 0, moerr.NewInternalError(builder.GetContext(), "missing set operation input column after remap")
		}
		identity = identity && local[1] == int32(i)
	}
	if identity {
		return nodeID, nil
	}
	projects := make([]*plan.Expr, len(positions))
	for i, pos := range positions {
		local := mapping.globalToLocal[refs[pos]]
		projects[i] = &plan.Expr{Typ: node.ProjectList[local[1]].Typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: local[1]}}}
	}
	// This is a physical projection added after logical remapping. Its stats
	// and cardinality are inherited; appendNode would recalculate logical stats.
	projectID := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
		NodeId: projectID, NodeType: plan.Node_PROJECT, Children: []int32{nodeID},
		ProjectList: projects, Stats: node.Stats,
	})
	builder.ctxByNode = append(builder.ctxByNode, nil)
	return projectID, nil
}

func (builder *QueryBuilder) remapSetOperation(node *plan.Node, step int32, colRefCnt map[[2]int32]int,
	colRefBool map[[2]int32]bool, sinkColRef map[[2]int32]int, remapping *ColRefRemapping) error {
	left := builder.setOperationInput(node.Children[0])
	right := builder.setOperationInput(node.Children[1])
	width := len(node.ProjectList)
	if len(left.BindingTags) != 1 || len(right.BindingTags) != 1 ||
		len(left.ProjectList) != width || len(right.ProjectList) != width {
		return moerr.NewInternalError(builder.GetContext(), "invalid set operation input schema before remap")
	}
	positions := make([]int, 0, width)
	var pruneMemo map[[2]int32]bool
	if node.NodeType == plan.Node_UNION_ALL {
		pruneMemo = make(map[[2]int32]bool)
	}
	for i := range node.ProjectList {
		if node.NodeType != plan.Node_UNION_ALL || colRefCnt[[2]int32{node.BindingTags[0], int32(i)}] != 0 ||
			!builder.setOperationOutputCanPrune(left, i, pruneMemo) || !builder.setOperationOutputCanPrune(right, i, pruneMemo) {
			positions = append(positions, i)
		}
	}
	if len(positions) == 0 && width > 0 {
		positions = append(positions, chooseUnionRowCarrier(left.ProjectList, right.ProjectList, width))
	}
	leftRefs := make([][2]int32, width)
	rightRefs := make([][2]int32, width)
	for i := range leftRefs {
		leftRefs[i] = [2]int32{left.BindingTags[0], int32(i)}
		rightRefs[i] = [2]int32{right.BindingTags[0], int32(i)}
	}
	for _, pos := range positions {
		colRefCnt[leftRefs[pos]]++
		colRefCnt[rightRefs[pos]]++
	}
	// Only these edge-owned demands are released, including child-remap failures.
	defer func() {
		for _, pos := range positions {
			colRefCnt[leftRefs[pos]]--
			colRefCnt[rightRefs[pos]]--
		}
	}()
	leftMapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
	if err != nil {
		return err
	}
	rightMapping, err := builder.remapAllColRefs(node.Children[1], step, colRefCnt, colRefBool, sinkColRef)
	if err != nil {
		return err
	}
	node.Children[0], err = builder.alignSetOperationInput(node.Children[0], leftRefs, positions, leftMapping)
	if err != nil {
		return err
	}
	node.Children[1], err = builder.alignSetOperationInput(node.Children[1], rightRefs, positions, rightMapping)
	if err != nil {
		return err
	}
	left = builder.qry.Nodes[node.Children[0]]
	right = builder.qry.Nodes[node.Children[1]]
	if len(left.ProjectList) != len(positions) || len(right.ProjectList) != len(positions) {
		return moerr.NewInternalError(builder.GetContext(), "set operation child projection width mismatch after remap")
	}
	alignedLeft := make(map[[2]int32][2]int32, len(positions))
	output := node.ProjectList[:0]
	for i, pos := range positions {
		expr := node.ProjectList[pos]
		alignedLeft[leftRefs[pos]] = [2]int32{0, int32(i)}
		expr.Expr = &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: int32(i)}}
		expr.Typ = setOperationOutputType(node.NodeType, left.ProjectList[i].Typ, right.ProjectList[i].Typ)
		output = append(output, expr)
		remapping.addColRef([2]int32{node.BindingTags[0], int32(pos)})
	}
	clear(node.ProjectList[len(output):])
	node.ProjectList = output
	info := RemapInfo{step: step, node: node, tip: "PhysicalEqualityKeyList"}
	for i, expr := range node.PhysicalEqualityKeyList {
		info.srcExprIdx = i
		if err := builder.remapColRefForExpr(expr, alignedLeft, &info); err != nil {
			return err
		}
	}
	return nil
}

// Demand analysis and column remapping must agree on which window inputs
// execute. An unused removable window also drops its dedicated partition.
func (builder *QueryBuilder) prunedWindowInput(node *plan.Node, used bool) (int32, bool) {
	if used {
		return 0, false
	}
	for _, expr := range node.WinSpecList {
		if !exprCanRemoveProject(expr) {
			return 0, false
		}
	}
	id := node.Children[0]
	if child := builder.qry.Nodes[id]; child.NodeType == plan.Node_PARTITION && len(child.Children) == 1 {
		id = child.Children[0]
	}
	return id, true
}

func (builder *QueryBuilder) remapAllColRefs(nodeID int32, step int32, colRefCnt map[[2]int32]int, colRefBool map[[2]int32]bool, sinkColRef map[[2]int32]int) (*ColRefRemapping, error) {
	return builder.remapAllColRefsForConsumer(
		nodeID, step, colRefCnt, colRefBool, sinkColRef, false)
}

// remapAllColRefsForConsumer carries physical consumer capabilities down one
// logical edge. The capability deliberately defaults to false at every other
// recursive call, so projections, alternate aggregates, grouping, and plan
// rewrites cannot accidentally inherit compressed multiplicity support.
func (builder *QueryBuilder) remapAllColRefsForConsumer(
	nodeID int32,
	step int32,
	colRefCnt map[[2]int32]int,
	colRefBool map[[2]int32]bool,
	sinkColRef map[[2]int32]int,
	acceptsCompressedRowCount bool,
) (*ColRefRemapping, error) {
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
		// Child 0 is control input, not the result schema. Keep the logical
		// producer reference explicit for prepared type refresh and metadata.
		outputChild := int32(1)
		if len(node.Children) != 3 {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid scalar vector query topology")
		}
		provider := builder.qry.Nodes[node.Children[0]]
		if len(provider.BindingTags) != 1 || len(provider.ProjectList) != 1 {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid scalar vector provider projection")
		}
		colRefCnt[[2]int32{provider.BindingTags[0], 0}]++
		if _, err := builder.remapAllColRefs(provider.NodeId, step, colRefCnt, colRefBool, sinkColRef); err != nil {
			return nil, err
		}
		resultChildren := node.Children[1:]
		if len(resultChildren) < 2 || len(node.BindingTags) > 1 {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid scalar vector query remapping topology")
		}
		needed := make([]int, 0, len(node.ProjectList))
		if len(node.BindingTags) == 1 {
			outputTag := node.BindingTags[0]
			for i := range node.ProjectList {
				if colRefCnt[[2]int32{outputTag, int32(i)}] > 0 {
					needed = append(needed, i)
				}
			}
		} else {
			// A SORT-anchored region has no output binding tag. Preserve its complete
			// positional schema; ancestors reference the underlying project tags.
			for i := range node.ProjectList {
				needed = append(needed, i)
			}
		}
		if len(needed) == 0 && len(node.ProjectList) > 0 {
			needed = append(needed, 0)
		}
		var first *ColRefRemapping
		for _, childID := range resultChildren {
			for _, pos := range needed {
				increaseRefCnt(node.ProjectList[pos], 1, colRefCnt)
			}
			// SORT-anchored candidates expose constants only positionally; those
			// expressions have no ColRef for increaseRefCnt to retain. Pin the
			// corresponding output project columns explicitly.
			for outputID := childID; outputID >= 0 && int(outputID) < len(builder.qry.Nodes); {
				output := builder.qry.Nodes[outputID]
				if output.NodeType == plan.Node_PROJECT && len(output.BindingTags) == 1 &&
					len(output.ProjectList) >= len(node.ProjectList) {
					for _, pos := range needed {
						colRefCnt[[2]int32{output.BindingTags[0], int32(pos)}]++
					}
					break
				}
				if len(output.Children) != 1 {
					break
				}
				outputID = output.Children[0]
			}
			childRemapping, err := builder.remapAllColRefs(childID, step, colRefCnt, colRefBool, sinkColRef)
			if err != nil {
				return nil, err
			}
			if first == nil {
				first = childRemapping
			} else if len(first.localToGlobal) != len(childRemapping.localToGlobal) {
				return nil, moerr.NewInternalError(builder.GetContext(), "scalar vector query candidate width changed during remapping")
			}
		}
		if len(node.BindingTags) == 0 {
			if first == nil {
				return nil, moerr.NewInternalError(builder.GetContext(), "scalar vector query has no candidate remapping")
			}
			node.ProjectList = make([]*plan.Expr, len(first.localToGlobal))
			for i, globalRef := range first.localToGlobal {
				node.ProjectList[i] = GetColExpr(builder.qry.Nodes[resultChildren[0]].ProjectList[i].Typ, outputChild, int32(i))
				remapping.addColRef(globalRef)
			}
			break
		}
		outputTag := node.BindingTags[0]
		newProjectList := make([]*plan.Expr, 0, len(needed))
		for _, pos := range needed {
			globalRef := [2]int32{outputTag, int32(pos)}
			remapping.addColRef(globalRef)
			newProjectList = append(newProjectList, GetColExpr(node.ProjectList[pos].Typ, outputChild, int32(len(newProjectList))))
		}
		node.ProjectList = newProjectList

	case plan.Node_FUNCTION_SCAN, plan.Node_INDEX_SEARCH_SCAN, plan.Node_VECTOR_QUERY_SOURCE:
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		internalRemapping := &ColRefRemapping{
			globalToLocal: make(map[[2]int32][2]int32),
		}

		tag := node.BindingTags[0]
		newTableDef := CloneTableDefForPlan(node.TableDef, false)
		// The watch operator materializes its fixed protocol row before the
		// surrounding SQL applies a filter or an output projection.
		fixedWatchSchema := node.NodeType == plan.Node_FUNCTION_SCAN &&
			node.TableDef.GetTblFunc().GetName() == moChangedTablesName

		for i, col := range node.TableDef.Cols {
			globalRef := [2]int32{tag, int32(i)}
			if !fixedWatchSchema && colRefCnt[globalRef] == 0 {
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

			inputType := col.Typ
			if node.NodeType == plan.Node_EXTERNAL_SCAN && node.ExternScan != nil &&
				node.ExternScan.Type == int32(plan.ExternType_LOAD) {
				inputType = loadTimeInputType(node.ExternScan.Format, inputType)
			}
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(inputType, 0, int32(i), col.Name))
		}

		if remapping.preserveRowCount && len(node.ProjectList) == 0 && len(node.TableDef.Cols) > 0 {
			remapping.addColRef(internalRemapping.localToGlobal[0])
			inputType := node.TableDef.Cols[0].Typ
			if node.NodeType == plan.Node_EXTERNAL_SCAN && node.ExternScan != nil &&
				node.ExternScan.Type == int32(plan.ExternType_LOAD) {
				inputType = loadTimeInputType(node.ExternScan.Format, inputType)
			}
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(inputType, 0, 0, node.TableDef.Cols[0].Name))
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
		builder.removeAliasDots(colTag, originalCols)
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
			var carrier int
			if node.NodeType == plan.Node_EXTERNAL_SCAN &&
				node.ExternScan.GetType() == int32(plan.ExternType_EXTERNAL_TB) &&
				node.ExternScan.GetFormat() == tree.MCAP {
				// Keep row cardinality through the regular scan pipeline
				// without forcing conversion of an unreferenced message field.
				carrier = slices.IndexFunc(originalCols, func(col *plan.ColDef) bool {
					return col.ColId == catalog.ExternalFilePathColId && col.Name == catalog.ExternalFilePath
				})
			} else {
				carrier = chooseTableRowCarrier(node.NodeType, originalCols)
			}
			if carrier >= 0 {
				internalRemapping.addColRef([2]int32{colTag, int32(carrier)})
				newTableDef.Cols = append(newTableDef.Cols, node.TableDef.Cols[carrier])
			}
		}

		if node.NodeType == plan.Node_TABLE_SCAN && readsSubsetOfColumns(originalCols, newTableDef.Cols) {
			readColumnRanges(node)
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
				Typ:  col.Typ,
				Expr: &plan.Expr_Col{Col: builder.scanProjectColRef(internalRemapping.localToGlobal[i], int32(i))},
			})
		}

		if len(node.BindingTags) > 1 {
			orderFuncTag := node.BindingTags[1]

			if colRefCnt[[2]int32{orderFuncTag, 0}] > 0 {
				remapping.addColRef([2]int32{orderFuncTag, 0})

				node.ProjectList = append(
					node.ProjectList,
					plan.NewColExpr(node.IndexReaderParam.OrderBy[0].Expr.Typ, 0, int32(len(node.TableDef.Cols)), "__dist_func__"),
				)
			}
		}

		if remapping.preserveRowCount && len(node.ProjectList) == 0 && len(node.TableDef.Cols) > 0 {
			remapping.addColRef(internalRemapping.localToGlobal[0])
			node.ProjectList = append(node.ProjectList, &plan.Expr{
				Typ:  node.TableDef.Cols[0].Typ,
				Expr: &plan.Expr_Col{Col: builder.scanProjectColRef(internalRemapping.localToGlobal[0], 0)},
			})
		}

		if err := builder.refreshMongoScanPushdown(node); err != nil {
			return nil, err
		}

	case plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL:

		if err := builder.remapSetOperation(node, step, colRefCnt, colRefBool, sinkColRef, remapping); err != nil {
			return nil, err
		}

	case plan.Node_JOIN:
		node.EmitCompressedRowCount = false
		node.SpillMem = builder.joinSpillMem
		logicalOutputs := node.ProjectList
		for _, expr := range logicalOutputs {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		var markOperandNotNullable [][]bool
		if node.JoinType == plan.Node_MARK && len(node.Children) == 2 {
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
		for _, expr := range node.DedupKeyExprs {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		if node.DedupJoinCtx != nil {
			for _, col := range node.DedupJoinCtx.OldColList {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]++
			}

			for _, expr := range node.DedupJoinCtx.UpdateColExprList {
				increaseRefCnt(expr, 1, colRefCnt)
			}
			for _, col := range dedupJoinMetadataCols(node.DedupJoinCtx) {
				if col != nil {
					colRefCnt[[2]int32{col.RelPos, col.ColPos}]++
				}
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
		if node.JoinType == plan.Node_ASOF || node.JoinType == plan.Node_ASOF_LEFT {
			if err := refreshAsofRightColAfterRemap(node); err != nil {
				return nil, err
			}
		}
		if node.JoinType == plan.Node_MARK &&
			node.Stats != nil && node.Stats.HashmapStats != nil &&
			node.Stats.HashmapStats.Shuffle &&
			!markJoinSupportsShuffle(node, builder, nil, nil, true) {
			node.Stats.HashmapStats.Shuffle = false
			node.Stats.HashmapStats.ShuffleColIdx = -1
		}

		remapInfo.tip = "DedupKeyExprs"
		for _, expr := range node.DedupKeyExprs {
			increaseRefCnt(expr, -1, colRefCnt)
			if err := builder.remapColRefForExpr(expr, internalMap, &remapInfo); err != nil {
				return nil, err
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

			for idx, expr := range node.DedupJoinCtx.UpdateColExprList {
				increaseRefCnt(expr, -1, colRefCnt)
				remapInfo.srcExprIdx = idx
				err := builder.remapColRefForExpr(expr, internalMap, &remapInfo)
				if err != nil {
					return nil, err
				}
			}
			for _, col := range dedupJoinMetadataCols(node.DedupJoinCtx) {
				if col == nil {
					continue
				}
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				if err := builder.remapSingleColRef(col, internalMap, &remapInfo); err != nil {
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

		node.ProjectList = nil
		childProjList := builder.qry.Nodes[leftID].ProjectList
		for i, globalRef := range leftRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)
			outputType := outputTypeAfterNullExtension(node, 0, childProjList[i].Typ)
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(outputType, 0, int32(i), builder.nameByColRef[globalRef]))
		}

		if node.JoinType == plan.Node_MARK {
			globalRef := [2]int32{node.BindingTags[0], 0}
			remapping.addColRef(globalRef)

			node.ProjectList = append(
				node.ProjectList,
				plan.NewColExpr(plan.Type{Id: int32(types.T_bool), NotNullable: false}, -1, 0, builder.nameByColRef[globalRef]),
			)
		} else {
			childProjList = builder.qry.Nodes[rightID].ProjectList
			for i, globalRef := range rightRemapping.localToGlobal {
				if colRefCnt[globalRef] == 0 {
					continue
				}

				remapping.addColRef(globalRef)

				outputType := outputTypeAfterNullExtension(node, 1, childProjList[i].Typ)

				node.ProjectList = append(node.ProjectList, plan.NewColExpr(outputType, 1, int32(i), builder.nameByColRef[globalRef]))
			}
		}

		if len(node.ProjectList) == 0 && acceptsCompressedRowCount &&
			isRowCountOnlyInnerEquiJoin(node) {
			node.EmitCompressedRowCount = true
		} else if len(node.ProjectList) == 0 && len(leftRemapping.localToGlobal) > 0 {
			globalRef := leftRemapping.localToGlobal[0]
			remapping.addColRef(globalRef)

			node.ProjectList = append(
				node.ProjectList,
				plan.NewColExpr(builder.qry.Nodes[leftID].ProjectList[0].Typ, 0, 0, builder.nameByColRef[globalRef]),
			)
		}
		if len(node.BindingTags) > 0 {
			for i, expr := range logicalOutputs {
				if col := expr.GetCol(); col != nil {
					if localRef, ok := remapping.globalToLocal[[2]int32{col.RelPos, col.ColPos}]; ok {
						remapping.globalToLocal[[2]int32{node.BindingTags[0], int32(i)}] = localRef
					}
				}
			}
		}
		for _, expr := range logicalOutputs {
			increaseRefCnt(expr, -1, colRefCnt)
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
		builder.dropConstantHashKeys(node)
		// DISTINCT lowering may provide a provisional positional projection to
		// earlier optimizer passes. Rebuild it from the demanded group and
		// aggregate slots below, as we do for other tagged operators.
		node.ProjectList = nil
		groupTag := node.BindingTags[0]
		aggregateTag := node.BindingTags[1]

		// Projection cleanup can inline the projection whose binding tag a scalar
		// reaggregation reuses, which renames this node's own HAVING refs too.
		builder.normalizeScalarReaggFilters(nodeID, groupTag, node.FilterList)
		// HAVING is evaluated inside the aggregate node, so its output refs are
		// consumers even when the outer projection does not expose them.
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}
		groupPos, groupSize := builder.rangeGroupPositions(node, colRefCnt)
		// Child remapping consumes input references. Snapshot demand for
		// passthrough aliases after all aggregate-local consumers are counted.
		aliasDemand := make(map[[2]int32]bool)
		for _, alias := range builder.scalarReaggAliases[nodeID] {
			aliasDemand[alias.ref] = colRefCnt[alias.ref] > 0
		}

		// Ordinary consumers retain effectful aggregates. EXISTS discards
		// result-only slots, but a reference introduced by pull-up still wins.
		needsAgg := func(i int) bool {
			ref := [2]int32{aggregateTag, int32(i)}
			return colRefCnt[ref] > 0 ||
				(!builder.discardedExistenceAggs[ref] && !exprCanRemoveProject(node.AggList[i]))
		}
		neededAggCount := int32(0)
		firstNeededAgg := int32(-1)
		for i := range node.AggList {
			if needsAgg(i) {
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
				if !needsAgg(i) && !(keepCarrier && int32(i) == firstNeededAgg) {
					continue
				}
				aggPos[i] = newPos
				newPos++
			}
		}

		for i, expr := range node.GroupBy {
			if groupPos != nil && groupPos[i] < 0 {
				continue
			}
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

		childRemapping, err := builder.remapAllColRefsForConsumer(
			node.Children[0], step, colRefCnt, colRefBool, sinkColRef,
			isSingleCountStarConsumer(node))
		releaseRetainedOrderRefs(colRefCnt, retainedOrderRefs)
		if err != nil {
			return nil, err
		}

		for _, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			if err = builder.remapHavingClause(expr, groupTag, aggregateTag, groupSize, int32(len(node.AggList)), groupPos, aggPos); err != nil {
				return nil, err
			}
		}

		remapInfo.tip = "GroupBy"
		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		var aliasesByGroup map[int32][][2]int32
		if aliases := builder.scalarReaggAliases[nodeID]; len(aliases) > 0 {
			aliasesByGroup = make(map[int32][][2]int32, len(aliases))
			for _, alias := range aliases {
				aliasesByGroup[alias.groupPos] = append(aliasesByGroup[alias.groupPos], alias.ref)
			}
		}
		for idx, expr := range node.GroupBy {
			pos := int32(idx)
			if groupPos != nil {
				pos = groupPos[idx]
				if pos < 0 {
					continue
				}
				node.GroupBy[pos] = expr
			}
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			refreshExprNullabilityFromInputs(expr, childProjList)

			globalRef := [2]int32{groupTag, int32(idx)}
			aliases := aliasesByGroup[int32(idx)]
			canonicalRef := globalRef
			for _, aliasRef := range aliases {
				if aliasDemand[aliasRef] {
					canonicalRef = aliasRef
					break
				}
			}
			if colRefCnt[globalRef] == 0 && canonicalRef == globalRef {
				continue
			}

			// The alias is the original output identity of a previously
			// computed scalar. Use it as the canonical output when demanded so
			// an enclosing JOIN carries it through its own column pruning.
			remapping.addColRef(canonicalRef)
			remapping.globalToLocal[globalRef] = remapping.globalToLocal[canonicalRef]
			for _, aliasRef := range aliases {
				remapping.globalToLocal[aliasRef] = remapping.globalToLocal[canonicalRef]
			}

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(groupingFlagOutputType(
				expr.Typ, node.GroupingFlag, int32(idx),
				IsSortRollupOption(node.ExtraOptions)), -1, pos, builder.nameByColRef[canonicalRef]))
		}

		if groupPos != nil {
			clear(node.GroupBy[groupSize:])
			node.GroupBy = node.GroupBy[:groupSize]
			// Alias positions referred to the global schema consumed above.
			delete(builder.scalarReaggAliases, nodeID)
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
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(outputType, -2, newAggIdx+groupSize, builder.nameByColRef[globalRef]))
		}
		clear(node.AggList[len(newAggList):])
		node.AggList = newAggList

		if len(node.ProjectList) == 0 {
			if groupSize > 0 {
				var first int32
				if groupPos != nil {
					first = int32(slices.Index(groupPos, int32(0)))
				}
				globalRef := [2]int32{groupTag, first}
				remapping.addColRef(globalRef)

				node.ProjectList = append(node.ProjectList, plan.NewColExpr(groupingFlagOutputType(
					node.GroupBy[0].Typ, node.GroupingFlag, 0,
					IsSortRollupOption(node.ExtraOptions)), -1, 0, builder.nameByColRef[globalRef]))
			} else {
				globalRef := [2]int32{aggregateTag, firstNeededAgg}
				remapping.addColRef(globalRef)

				node.ProjectList = append(node.ProjectList, plan.NewColExpr(node.AggList[0].Typ, -2, 0, builder.nameByColRef[globalRef]))
			}
		}

		child := builder.qry.Nodes[node.Children[0]]
		// A key-only group can be replaced by a projection during compilation.
		// Keep its key type identical to the scan output, including nullability.
		if len(node.AggList) > 0 && child.NodeType == plan.Node_TABLE_SCAN && len(child.FilterList) > 0 {
			// Scan filters address the input slots, before projection.
			for _, key := range node.GroupBy {
				col := key.GetCol()
				if col == nil || key.Typ.NotNullable || col.RelPos != 0 || col.ColPos < 0 || int(col.ColPos) >= len(childProjList) {
					continue
				}
				if scanRejectsNullKey(child, childProjList[col.ColPos].GetCol()) {
					key.Typ.NotNullable = true
				}
			}
		}
		if child.NodeType == plan.Node_TABLE_SCAN && len(child.FilterList) == 0 && len(node.GroupBy) == 0 && child.Limit == nil && child.Offset == nil {
			child.AggList = make([]*Expr, 0, len(node.AggList))
			for _, agg := range node.AggList {
				if IsBuiltinFunction(agg.GetF(), function.STARCOUNT, function.COUNT, function.MIN, function.MAX) {
					child.AggList = append(child.AggList, DeepCopyExpr(agg))
				} else {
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
				expr, groupTag, sampleTag, groupSize, int32(len(node.AggList)), nil, samplePos,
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
						// SAMPLE emits every GroupBy vector, including keys
						// omitted from its projection. Keep that producer slot.
						ColPos: int32(i),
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
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(outputType, -2, newSampleIdx+offsetSize, builder.nameByColRef[globalRef]))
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

			node.ProjectList = append(
				node.ProjectList,
				plan.NewColExpr(childProjectionList[i].Typ, 0, int32(i)+offsetSize, builder.nameByColRef[globalRef]),
			)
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
				if isBoundary, _ := isTimeWindowBoundary(expr); isBoundary {
					typ = node.Timestamp.Typ
					// NULL timestamps do not form a window, so every emitted
					// boundary is a concrete timestamp.
					typ.NotNullable = true
				} else {
					typ.NotNullable =
						exprProvenNotNullableFromInputs(expr, childProjList)
				}
				node.ProjectList = append(node.ProjectList, plan.NewColExpr(typ, -1, slot, builder.nameByColRef[globalRef]))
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
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(outputType, -1, slot, builder.nameByColRef[globalRef]))
		}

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

	case plan.Node_WINDOW:
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		windowTag := node.BindingTags[0]
		windowRef := [2]int32{windowTag, node.GetWindowIdx()}
		if childID, ok := builder.prunedWindowInput(node, colRefCnt[windowRef] != 0); ok {
			node.Children[0] = childID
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
				node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
			}
			if len(node.ProjectList) == 0 && len(childRemapping.localToGlobal) > 0 {
				globalRef := childRemapping.localToGlobal[0]
				remapping.addColRef(globalRef)
				node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[0].Typ, 0, 0, builder.nameByColRef[globalRef]))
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
		_, remapPartitionKeys := builder.partitionTopNWindowNodes[nodeID]
		// A partition key references the input of PARTITION. Its projection
		// may drop or reorder columns before WINDOW refreshes its own types.
		// Keep the two owners' bindings independent through remapping.
		separatePartition := builder.qry.Correlation != nil && builder.qry.Nodes[node.Children[0]].NodeType == plan.Node_PARTITION
		remapPartitionKeys = remapPartitionKeys || separatePartition
		if remapPartitionKeys {
			for _, expr := range node.WinSpecList {
				for i, partitionExpr := range expr.GetW().PartitionBy {
					if separatePartition {
						expr.GetW().PartitionBy[i] = DeepCopyExpr(partitionExpr)
					}
					increaseRefCnt(partitionExpr, 1, colRefCnt)
				}
			}
		}

		// remap children node
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		if remapPartitionKeys {
			for _, expr := range node.WinSpecList {
				for _, partitionExpr := range expr.GetW().PartitionBy {
					increaseRefCnt(partitionExpr, -1, colRefCnt)
				}
			}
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

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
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
			if remapPartitionKeys {
				for _, partitionExpr := range expr.GetW().PartitionBy {
					if err = builder.remapColRefForExpr(partitionExpr, childRemapping.globalToLocal, &remapInfo); err != nil {
						return nil, err
					}
				}
			}

			globalRef := [2]int32{windowTag, node.GetWindowIdx()}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			outputType := expr.Typ
			outputType.NotNullable =
				exprProvenNotNullableFromInputs(expr, childProjList)
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(outputType, -1, int32(l), builder.nameByColRef[globalRef]))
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

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}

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
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}

		if len(node.ProjectList) == 0 && len(childRemapping.localToGlobal) > 0 {
			globalRef := childRemapping.localToGlobal[0]
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[0].Typ, 0, 0, builder.nameByColRef[globalRef]))
		}

	case plan.Node_FILTER, plan.Node_ASSERT:
		_, preserveProjection := builder.preserveFilterProjection[nodeID]
		if preserveProjection && len(node.BindingTags) > 0 {
			for i := range node.ProjectList {
				colRefCnt[[2]int32{node.BindingTags[0], int32(i)}]++
			}
			node.ProjectList = nil
		}
		if node.NodeType == plan.Node_ASSERT || node.FilterIsBarrier {
			// Semantic-boundary filters have identity output. Rebuild their
			// projections from the parent reference counts so stale pre-pruning
			// child positions cannot survive into compileProjection.
			node.ProjectList = nil
		}
		for _, expr := range node.FilterList {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList

		remapInfo.tip = "FilterList"
		for idx, expr := range node.FilterList {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo)
			if err != nil {
				return nil, err
			}
			refreshExprNullabilityFromInputs(expr, childProjList)
		}

		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}

		if len(node.ProjectList) == 0 {
			if len(childRemapping.localToGlobal) > 0 {
				remapping.addColRef(childRemapping.localToGlobal[0])
			}

			node.ProjectList = append(node.ProjectList, GetColExpr(childProjList[0].Typ, 0, 0))
		}

	case plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
		if len(node.BindingTags) == 0 {
			node.BindingTags = []int32{0}
		}
		tag := node.BindingTags[0]
		var newProjList []*plan.Expr
		if _, preserve := builder.preserveScanProjection[nodeID]; preserve {
			for i := range node.ProjectList {
				ref := [2]int32{tag, int32(i)}
				if colRefCnt[ref] == 0 {
					colRefCnt[ref] = 1
				}
			}
		}
		for _, key := range node.RecursiveDedupKey {
			colRefCnt[[2]int32{tag, key}]++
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
			newProjList = append(newProjList, GetColExpr(outputType, 0, int32(i)))
			remapping.addColRef(globalRef)
			for _, sourceStep := range node.SourceStep {
				if sourceStep >= step {
					continue
				}
				colRefBool[[2]int32{sourceStep, int32(i)}] = true
			}

		}
		if len(newProjList) == 0 && len(node.ProjectList) > 0 {
			// A count-only reader still emits the fallback projection. Publish
			// those reads before a shared CTE producer compacts its output.
			sharedCTESource := int32(-1)
			if node.NodeType == plan.Node_SINK_SCAN && len(node.SourceStep) == 1 && node.SourceStep[0] < step {
				sourceStep := node.SourceStep[0]
				source := builder.qry.Nodes[builder.qry.Steps[sourceStep]]
				if source.NodeType == plan.Node_SINK && source.ExtraOptions == materialized.CTESinkOption {
					sharedCTESource = sourceStep
				}
			}
			for i, expr := range node.ProjectList {
				globalRef := [2]int32{tag, int32(i)}
				newProjList = append(newProjList, GetColExpr(expr.Typ, 0, int32(i)))
				remapping.addColRef(globalRef)
				if sharedCTESource >= 0 {
					colRefBool[[2]int32{sharedCTESource, int32(i)}] = true
				}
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

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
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
		if _, sharedCTE := builder.cteSinkNodes[nodeID]; sharedCTE && len(newProjList) > 0 {
			identity := len(newProjList) == len(childNode.ProjectList)
			for i, expr := range newProjList {
				identity = identity && expr.GetCol().ColPos == int32(i)
			}
			if !identity {
				// The child can retain evaluation-only columns, such as a
				// fallible SUM. Project its evaluated output at the remap owner,
				// where these references are known to use child-local positions.
				// Only actual shared CTE readers register for the matching
				// positional remap. Other CTESinkOption sources, such as DML
				// row images, retain their existing publication layout.
				projectID := int32(len(builder.qry.Nodes))
				builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
					NodeId: projectID, NodeType: plan.Node_PROJECT, Children: []int32{node.Children[0]},
					ProjectList: newProjList, Stats: childNode.Stats,
				})
				builder.ctxByNode = append(builder.ctxByNode, nil)
				node.Children[0] = projectID
				node.ProjectList = make([]*plan.Expr, len(newProjList))
				for i, expr := range newProjList {
					node.ProjectList[i] = GetColExpr(expr.Typ, 0, int32(i))
				}
			}
		}

	case plan.Node_PRE_INSERT_SK:
		return builder.remapRegularIndexPreInsert(
			nodeID, step, colRefCnt, colRefBool, sinkColRef, node.PreInsertSkCtx,
		)

	case plan.Node_PROJECT, plan.Node_MATERIAL:
		if err := builder.remapProjectInputs(&remapInfo); err != nil {
			return nil, err
		}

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
			node.GroupBy[i] = GetColExpr(prjExpr.Typ, 0, int32(i))

			node.ProjectList[i] = GetColExpr(prjExpr.Typ, -1, int32(i))
		}

		remapping = childRemapping

	case plan.Node_VALUE_SCAN:
		node.NotCacheable = true
		// VALUE_SCAN always have one column now
		if node.TableDef == nil { // like select 1,2
			node.ProjectList = append(
				node.ProjectList,
				plan.NewLiteralExpr(plan.Type{Id: int32(types.T_int64)}, &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}),
			)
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
				node.ProjectList = append(node.ProjectList, plan.NewColExpr(col.Typ, 0, int32(len(node.ProjectList)), col.Name))
			}

			node.TableDef.Cols = newCols
			node.RowsetData.Cols = newData
		}

	case plan.Node_LOCK_OP:
		preNode := builder.qry.Nodes[node.Children[0]]
		_, preserveProjection := builder.preserveLockProjection[nodeID]
		if preserveProjection && len(preNode.BindingTags) > 0 {
			for i := range preNode.ProjectList {
				colRefCnt[[2]int32{preNode.BindingTags[0], int32(i)}]++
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

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(preNode.ProjectList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}

	case plan.Node_APPLY:
		internalMap := make(map[[2]int32][2]int32)

		right := builder.qry.Nodes[node.Children[1]]
		rightTag := right.BindingTags[0]
		rightArgs := right.TblFuncExprList
		if right.NodeType == plan.Node_INDEX_SEARCH_SCAN && right.IndexSearchScan != nil {
			rightArgs = []*plan.Expr{right.IndexSearchScan.QueryPayload, right.IndexSearchScan.CandidateLimit}
		}

		for _, expr := range rightArgs {
			increaseRefCnt(expr, 1, colRefCnt)
		}

		for _, pred := range node.OnList {
			increaseRefCnt(pred, 1, colRefCnt)
		}
		leftID := node.Children[0]
		leftRemapping, err := builder.remapAllColRefs(leftID, step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		for k, v := range leftRemapping.globalToLocal {
			internalMap[k] = v
		}

		for i := range right.TableDef.Cols {
			internalMap[[2]int32{rightTag, int32(i)}] = [2]int32{1, int32(i)}
		}
		for i, pred := range node.OnList {
			increaseRefCnt(pred, -1, colRefCnt)
			remapInfo.srcExprIdx = i
			if err := builder.remapColRefForExpr(pred, internalMap, &remapInfo); err != nil {
				return nil, err
			}
		}
		childProjList := builder.qry.Nodes[leftID].ProjectList
		for i, globalRef := range leftRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)
			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}

		for i, col := range right.TableDef.Cols {
			globalRef := [2]int32{rightTag, int32(i)}
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)
			node.ProjectList = append(
				node.ProjectList,
				plan.NewColExpr(outputTypeAfterNullExtension(node, 1, col.Typ), 1, int32(i), builder.nameByColRef[globalRef]),
			)
		}

		for idx, expr := range rightArgs {
			increaseRefCnt(expr, -1, colRefCnt)
			remapInfo.srcExprIdx = idx
			err := builder.remapColRefForExpr(expr, internalMap, &remapInfo)
			if err != nil {
				return nil, err
			}
		}

	case plan.Node_INSERT, plan.Node_DELETE:
		_, preserveProjection := builder.preserveInsertProjection[nodeID]
		if preserveProjection {
			for _, expr := range builder.qry.Nodes[node.Children[0]].ProjectList {
				increaseRefCnt(expr, 1, colRefCnt)
			}
		}
		var deleteTag int32
		hasDeleteTag := false
		if preserveProjection && node.NodeType == plan.Node_DELETE && node.DeleteCtx != nil {
			child := builder.qry.Nodes[node.Children[0]]
			if len(child.BindingTags) > 0 {
				deleteTag = child.BindingTags[0]
				hasDeleteTag = true
				colRefCnt[[2]int32{deleteTag, node.DeleteCtx.RowIdIdx}]++
				colRefCnt[[2]int32{deleteTag, node.DeleteCtx.PrimaryKeyIdx}]++
			}
		}
		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		if hasDeleteTag {
			rowIDPos, ok := childRemapping.globalToLocal[[2]int32{deleteTag, node.DeleteCtx.RowIdIdx}]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "delete rowid column was pruned")
			}
			pkPos, ok := childRemapping.globalToLocal[[2]int32{deleteTag, node.DeleteCtx.PrimaryKeyIdx}]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "delete primary key column was pruned")
			}
			node.DeleteCtx.RowIdIdx = rowIDPos[1]
			node.DeleteCtx.PrimaryKeyIdx = pkPos[1]
		}
		childProjList := builder.qry.Nodes[node.Children[0]].ProjectList
		for i, globalRef := range childRemapping.localToGlobal {
			if colRefCnt[globalRef] == 0 {
				continue
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}

		if len(node.ProjectList) == 0 {
			if len(childRemapping.localToGlobal) > 0 {
				remapping.addColRef(childRemapping.localToGlobal[0])
			}

			node.ProjectList = append(node.ProjectList, GetColExpr(childProjList[0].Typ, 0, 0))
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
			if updateCtx.ChangedRowsCol != nil {
				colRefCnt[[2]int32{updateCtx.ChangedRowsCol.RelPos, updateCtx.ChangedRowsCol.ColPos}]++
			}
			for _, col := range []*plan.ColRef{updateCtx.AffectedRowsWeightCol, updateCtx.PhysicalChangedRowsCol} {
				if col != nil {
					colRefCnt[[2]int32{col.RelPos, col.ColPos}]++
				}
			}

			for _, col := range updateCtx.AffectedRowsCols {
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
			if updateCtx.ChangedRowsCol != nil {
				col := updateCtx.ChangedRowsCol
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				err := builder.remapSingleColRef(col, childRemapping.globalToLocal, &remapInfo)
				if err != nil {
					return nil, err
				}
			}
			for _, col := range []*plan.ColRef{updateCtx.AffectedRowsWeightCol, updateCtx.PhysicalChangedRowsCol} {
				if col == nil {
					continue
				}
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				if err := builder.remapSingleColRef(col, childRemapping.globalToLocal, &remapInfo); err != nil {
					return nil, err
				}
			}

			for i, col := range updateCtx.AffectedRowsCols {
				colRefCnt[[2]int32{col.RelPos, col.ColPos}]--
				err := builder.remapSingleColRef(&updateCtx.AffectedRowsCols[i], childRemapping.globalToLocal, &remapInfo)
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

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}

		if len(node.ProjectList) == 0 {
			if len(childRemapping.localToGlobal) > 0 {
				remapping.addColRef(childRemapping.localToGlobal[0])
			}

			node.ProjectList = append(node.ProjectList, GetColExpr(childProjList[0].Typ, 0, 0))
		}

	case plan.Node_PRE_INSERT:
		if node.PreInsertCtx.IsNewUpdate && len(node.BindingTags) == 1 && len(node.ProjectList) > 0 {
			if err := builder.remapProjectInputs(&remapInfo); err != nil {
				return nil, err
			}
			break
		}

		var selectorRefs [3][2]int32
		if node.PreInsertCtx.HasTargetSelector {
			selectorInput := builder.qry.Nodes[node.Children[0]]
			// Target-aware UPDATE can place pass-through ASSERT/FILTER nodes and
			// another PRE_INSERT between this operator and the project that owns
			// the selector columns. Walk through any single-child node without an
			// output binding instead of assuming only nested PRE_INSERT can occur.
			for len(selectorInput.BindingTags) == 0 {
				if len(selectorInput.Children) != 1 {
					return nil, moerr.NewInternalError(builder.GetContext(), "invalid PRE_INSERT target selector input")
				}
				selectorInput = builder.qry.Nodes[selectorInput.Children[0]]
			}
			if len(selectorInput.BindingTags) == 0 {
				return nil, moerr.NewInternalError(builder.GetContext(), "invalid PRE_INSERT target selector input")
			}
			selectorProject := selectorInput.ProjectList
			selectorPositions := []int32{
				node.PreInsertCtx.TargetRowNumberCol,
				node.PreInsertCtx.TargetActiveCol,
				node.PreInsertCtx.TargetRowIdCol,
			}
			for i, pos := range selectorPositions {
				if pos < 0 || int(pos) >= len(selectorProject) {
					return nil, moerr.NewInternalError(builder.GetContext(), "invalid PRE_INSERT target selector")
				}
				selectorRefs[i] = [2]int32{selectorInput.BindingTags[0], pos}
				colRefCnt[selectorRefs[i]]++
			}
		}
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
		selectorOutputPos := [3]int32{-1, -1, -1}
		hasHiddenKey := node.PreInsertCtx.CompPkeyExpr != nil || node.PreInsertCtx.ClusterByExpr != nil
		oldUpdateTrailingRowID := node.PreInsertCtx.IsOldUpdate && hasHiddenKey && len(childRemapping.localToGlobal) > 0
		inputLimit := len(childRemapping.localToGlobal)
		if oldUpdateTrailingRowID {
			inputLimit--
		}
		for i := 0; i < inputLimit; i++ {
			globalRef := childRemapping.localToGlobal[i]
			if colRefCnt[globalRef] == 0 {
				continue
			}
			if node.PreInsertCtx.HasTargetSelector {
				for selectorIdx, selectorRef := range selectorRefs {
					if globalRef == selectorRef {
						selectorOutputPos[selectorIdx] = int32(len(node.ProjectList))
					}
				}
			}

			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[i].Typ, 0, int32(i), builder.nameByColRef[globalRef]))
		}
		if node.PreInsertCtx.HasTargetSelector {
			for _, pos := range selectorOutputPos {
				if pos < 0 {
					return nil, moerr.NewInternalError(builder.GetContext(), "PRE_INSERT target selector was pruned")
				}
			}
			node.PreInsertCtx.TargetRowNumberCol = selectorOutputPos[0]
			node.PreInsertCtx.TargetActiveCol = selectorOutputPos[1]
			node.PreInsertCtx.TargetRowIdCol = selectorOutputPos[2]
		}

		if node.PreInsertCtx.CompPkeyExpr != nil {
			globalRef := [2]int32{node.BindingTags[0], 0}
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, GetColExpr(node.PreInsertCtx.CompPkeyExpr.Typ, -1, 0))
		} else if node.PreInsertCtx.ClusterByExpr != nil {
			globalRef := [2]int32{node.BindingTags[0], 0}
			remapping.addColRef(globalRef)

			node.ProjectList = append(node.ProjectList, GetColExpr(node.PreInsertCtx.ClusterByExpr.Typ, -1, 0))
		}
		if oldUpdateTrailingRowID {
			lastIdx := len(childRemapping.localToGlobal) - 1
			rowIDRef := childRemapping.localToGlobal[lastIdx]
			if colRefCnt[rowIDRef] > 0 {
				remapping.addColRef(rowIDRef)
				node.ProjectList = append(node.ProjectList, plan.NewColExpr(childProjList[lastIdx].Typ, 0, int32(lastIdx), builder.nameByColRef[rowIDRef]))
			}
		}
		if node.PreInsertCtx.TrackAutoIncrementGenerated || node.PreInsertCtx.TrackOdkuResult {
			markerRef := [2]int32{
				node.BindingTags[0],
				node.PreInsertCtx.AutoIncrementGeneratedColumn,
			}
			remapping.addColRef(markerRef)
			node.ProjectList = append(
				node.ProjectList,
				GetColExpr(plan.Type{Id: int32(types.T_bool)}, -1, node.PreInsertCtx.AutoIncrementGeneratedColumn),
			)
			if node.PreInsertCtx.TrackOdkuResult {
				ordinalRef := [2]int32{
					node.BindingTags[0],
					node.PreInsertCtx.OdkuOrdinalColumn,
				}
				remapping.addColRef(ordinalRef)
				node.ProjectList = append(node.ProjectList, GetColExpr(plan.Type{Id: int32(types.T_uint64)}, -1, node.PreInsertCtx.OdkuOrdinalColumn))
			}
		}

	case plan.Node_PRE_INSERT_UK:
		if node.PreInsertUkCtx == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid PRE_INSERT_UK node in query plan")
		}
		if !node.PreInsertUkCtx.InsertIgnoreMultiDedup &&
			!node.PreInsertUkCtx.OdkuTargetArbitration {
			return builder.remapRegularIndexPreInsert(
				nodeID, step, colRefCnt, colRefBool, sinkColRef, node.PreInsertUkCtx,
			)
		}

		child := builder.qry.Nodes[node.Children[0]]
		if len(child.BindingTags) != 1 {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid ordered unique-key arbitration input")
		}
		childTag := child.BindingTags[0]
		keyRefs := make([][2]int32, len(node.PreInsertUkCtx.KeyColumns))
		auxColumns := node.PreInsertUkCtx.ConflictColumns
		if node.PreInsertUkCtx.OdkuTargetArbitration {
			auxColumns = node.PreInsertUkCtx.TargetColumns
		}
		auxRefs := make([][2]int32, len(auxColumns))
		for i, pos := range node.PreInsertUkCtx.KeyColumns {
			keyRefs[i] = [2]int32{childTag, pos}
			colRefCnt[keyRefs[i]]++
		}
		for i, pos := range auxColumns {
			auxRefs[i] = [2]int32{childTag, pos}
			colRefCnt[auxRefs[i]]++
		}
		for _, exprs := range node.PreInsertUkCtx.KeyDiagnosticExprs {
			for _, expr := range exprs.GetList() {
				increaseRefCnt(expr, 1, colRefCnt)
			}
		}
		var autoIncrementRef, autoIncrementGeneratedRef [2]int32
		if node.PreInsertUkCtx.AutoIncrementReorder {
			autoIncrementRef = [2]int32{childTag, node.PreInsertUkCtx.AutoIncrementColumn}
			autoIncrementGeneratedRef = [2]int32{childTag, node.PreInsertUkCtx.AutoIncrementGeneratedColumn}
			colRefCnt[autoIncrementRef]++
			colRefCnt[autoIncrementGeneratedRef]++
		}
		var admissionCols []*plan.ColRef
		if ref := node.PreInsertUkCtx.InsertAdmitted; ref != nil {
			admissionCols = append(admissionCols, ref)
		}
		for _, fk := range node.PreInsertUkCtx.InsertForeignKeys {
			for i := range fk.OfferedCols {
				admissionCols = append(admissionCols, &fk.OfferedCols[i])
			}
		}
		for _, ref := range admissionCols {
			colRefCnt[[2]int32{ref.RelPos, ref.ColPos}]++
		}

		var pkRef [2]int32
		if node.PreInsertUkCtx.OdkuTargetArbitration {
			pkRef = [2]int32{childTag, node.PreInsertUkCtx.PkColumn}
			colRefCnt[pkRef]++
		}
		outputTag := node.BindingTags[0]
		targetOutputPos := int32(-1)
		if node.PreInsertUkCtx.OdkuTargetArbitration {
			targetOutputPos = int32(len(node.ProjectList) - 1)
		}
		remapInfo.retainProjection(false)

		childRemapping, err := builder.remapAllColRefs(node.Children[0], step, colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}

		for _, admission := range admissionCols {
			colRefCnt[[2]int32{admission.RelPos, admission.ColPos}]--
			if err := builder.remapSingleColRef(admission, childRemapping.globalToLocal, &remapInfo); err != nil {
				return nil, err
			}
		}

		for _, exprs := range node.PreInsertUkCtx.KeyDiagnosticExprs {
			for _, expr := range exprs.GetList() {
				increaseRefCnt(expr, -1, colRefCnt)
				if err := builder.remapColRefForExpr(expr, childRemapping.globalToLocal, &remapInfo); err != nil {
					return nil, err
				}
			}
		}
		for i, ref := range keyRefs {
			colRefCnt[ref]--
			pos, ok := childRemapping.globalToLocal[ref]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "missing ordered arbitration key column")
			}
			node.PreInsertUkCtx.KeyColumns[i] = pos[1]
		}
		for i, ref := range auxRefs {
			colRefCnt[ref]--
			pos, ok := childRemapping.globalToLocal[ref]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "missing ordered arbitration auxiliary column")
			}
			if node.PreInsertUkCtx.OdkuTargetArbitration {
				node.PreInsertUkCtx.TargetColumns[i] = pos[1]
			} else {
				node.PreInsertUkCtx.ConflictColumns[i] = pos[1]
			}
		}
		if node.PreInsertUkCtx.OdkuTargetArbitration {
			colRefCnt[pkRef]--
			pos, ok := childRemapping.globalToLocal[pkRef]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "missing ODKU incoming primary key column")
			}
			node.PreInsertUkCtx.PkColumn = pos[1]
		}
		if node.PreInsertUkCtx.AutoIncrementReorder {
			colRefCnt[autoIncrementRef]--
			pos, ok := childRemapping.globalToLocal[autoIncrementRef]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "missing INSERT IGNORE auto-increment column")
			}
			node.PreInsertUkCtx.AutoIncrementColumn = pos[1]
			colRefCnt[autoIncrementGeneratedRef]--
			pos, ok = childRemapping.globalToLocal[autoIncrementGeneratedRef]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "missing INSERT IGNORE auto-increment provenance column")
			}
			node.PreInsertUkCtx.AutoIncrementGeneratedColumn = pos[1]
		}

		remapInfo.tip = "PreInsertUkCtx"
		if err = builder.remapRetainedProjection(&remapInfo, childRemapping); err != nil {
			return nil, err
		}
		ctx := node.PreInsertUkCtx
		if ctx.AutoIncrementReorder {
			pos, ok := remapping.globalToLocal[[2]int32{outputTag, ctx.AutoIncrementOutputColumn}]
			if !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "INSERT IGNORE auto-increment output was pruned")
			}
			ctx.AutoIncrementOutputColumn = pos[1]
		}
		ctx.OutputColumns = int32(len(node.ProjectList))
		if ctx.OdkuTargetArbitration {
			// The final output is the resolved target identity, outside the
			// incoming row consumed by the arbiter.
			if _, ok := remapping.globalToLocal[[2]int32{outputTag, targetOutputPos}]; !ok {
				return nil, moerr.NewInternalError(builder.GetContext(), "ODKU target output was pruned")
			}
			ctx.OutputColumns--
		}

	default:
		return nil, moerr.NewInternalErrorf(builder.GetContext(), "unsupported node type %s", node.NodeType.String())
	}

	node.BindingTags = nil

	return remapping, nil
}

// isRowCountOnlyInnerEquiJoin reports the join shape whose executor can carry
// multiplicity in a zero-column batch.  Keep this deliberately narrower than
// IsEquiJoin2: one residual predicate would require materialized candidate
// rows, and outer/semi/anti joins have different row-preservation semantics.
func isRowCountOnlyInnerEquiJoin(node *plan.Node) bool {
	if node == nil || node.JoinType != plan.Node_INNER {
		return false
	}
	conditions := splitPlanConjunctions(node.OnList)
	if len(conditions) == 0 {
		return false
	}
	for _, condition := range conditions {
		if !IsEquiJoinCondition(condition) {
			return false
		}
	}
	return true
}

// isSingleCountStarConsumer is the only downstream shape that can consume a
// join's complete multiplicity without materializing or chunking its rows.
// Keep this check on the unpruned aggregate list so a multi-aggregate query
// cannot acquire the capability merely because an outer projection drops one
// of its results later.
func isSingleCountStarConsumer(node *plan.Node) bool {
	if node == nil || node.NodeType != plan.Node_AGG ||
		len(node.GroupBy) != 0 || len(node.AggList) != 1 {
		return false
	}
	agg := node.AggList[0].GetF()
	return IsBuiltinFunction(agg, function.STARCOUNT)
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
			if agg := node.AggList[0].GetF(); IsBuiltinFunction(agg, function.APPROX_COUNT) {
				if len(node.Children) == 1 {
					child := builder.qry.Nodes[node.Children[0]]
					// metadata_scan resolves a name in the caller's tenant.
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

						exprs := make([]*plan.Expr, 0, 2)
						str := child.ObjRef.SchemaName + "." + child.TableDef.Name
						exprs = append(exprs, makePlan2StringConstExprWithType(str))
						str = child.TableDef.Cols[0].Name
						exprs = append(exprs, makePlan2StringConstExprWithType(str))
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

	if node.NodeType != plan.Node_PROJECT || node.ValuesWarningRow() != 0 {
		return nodeID
	}
	if _, groupingSetExpand := DecodeGroupingSetExpandOption(node.ExtraOptions); groupingSetExpand {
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

func (builder *QueryBuilder) appendValidationPrivilegeCarriers() {
	if builder.qry == nil {
		return
	}
	for _, carrier := range builder.validationPrivilegeCarriers {
		if carrier == nil {
			continue
		}
		carrier.NodeId = int32(len(builder.qry.Nodes))
		carrier.ExtraOptions = validationPrivilegeCarrierExtraOptions
		builder.qry.Nodes = append(builder.qry.Nodes, carrier)
		builder.ctxByNode = append(builder.ctxByNode, nil)
	}
}

func (builder *QueryBuilder) createQuery() (*Query, error) {
	return builder.optimizeQuery(false)
}

func (builder *QueryBuilder) optimizeQuery(standaloneSelect bool) (*Query, error) {
	// An error return leaves the join-ordering estimate scope.
	defer func() { builder.orderingJoins = false }()
	defer func() { builder.queryCreated = true }()
	if err := builder.qry.ValidateIntegerPrecision(); err != nil {
		return nil, err
	}
	if err := builder.bindPreparedPredicateDiagnostics(); err != nil {
		return nil, err
	}
	if builder.hadPendingExistentials {
		if err := builder.checkPendingExistentials(); err != nil {
			return nil, err
		}
	}
	builder.finalizeCTEIdentity()
	builder.addAggregateGroupingFlags()
	if err := builder.foldGroupingFunctions(builder.groupingFlags); err != nil {
		return nil, err
	}
	if builder.qry.Correlation != nil {
		query, err := builder.createDependentQuery()
		if err != nil {
			return nil, err
		}
		if err := builder.validateZeroScalarLiveNodes(); err != nil {
			return nil, err
		}
		builder.appendValidationPrivilegeCarriers()
		return query, nil
	}
	builder.rewriteGroupedExtremumHaving()
	if standaloneSelect && len(builder.qry.Steps) == 1 {
		builder.rewriteGroupedAnyValueHaving(builder.qry.Steps[0])
	}
	var err error
	colRefBool := make(map[[2]int32]bool)
	sinkColRef := make(map[[2]int32]int)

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
	if standaloneSelect && !builder.sqlCalcFoundRows && !builder.isForUpdate && len(builder.qry.Steps) == 1 {
		builder.markStaticallyEmptyResults(builder.qry.Steps[0])
	}
	builder.deduplicateRangeScalarKeys()
	if standaloneSelect {
		builder.removeInSubquerySorts()
	}
	pointBudget := uint64(maxCompositePointBytes)
	for i, rootID := range builder.qry.Steps {
		if err = builder.checkPlanningCanceled(); err != nil {
			return nil, err
		}
		if standaloneSelect {
			builder.eliminateSecondaryUniqueLeftJoin(rootID)
		}
		builder.skipStats = builder.canSkipStats()
		if standaloneSelect {
			builder.replaceScalarRowNumberMax(rootID)
			builder.eliminateLiteralZeroValueWindow(rootID)
			builder.eliminateScalarMaxProductCount(rootID)
		}
		builder.rewriteLiteralDistinctToLimit(rootID)
		if err = builder.rewriteDistinctToAGG(rootID); err != nil {
			return nil, err
		}
		rootID = builder.rewriteEffectlessAggToProject(rootID)
		var rangeExists *rangeExistsCandidate
		if standaloneSelect {
			rangeExists = builder.captureRangeExists(rootID)
		}
		var points compositePointCapture
		rootID, points, err = builder.optimizeFilters(rootID, &pointBudget)
		if err != nil {
			return nil, err
		}
		if err = builder.rewriteRangeExists(rootID, rangeExists); err != nil {
			return nil, err
		}
		// WHERE predicates are initially represented by a Filter between AGG
		// and TABLE_SCAN.  Revisit the proof after filter pushdown so a unique
		// grouped scan can be eliminated without moving LIMIT below HAVING.
		rootID = builder.rewriteEffectlessAggToProject(rootID)
		if !builder.outerAntiPlanningDisabled() {
			var antiRewritten bool
			rootID, antiRewritten = builder.rewriteLeftJoinNullFiltersToAnti(rootID, make(map[int32]int))
			if antiRewritten {
				ReCalcNodeStats(rootID, builder, true, true, true)
			}
		}
		if err = builder.checkPlanningCanceled(); err != nil {
			return nil, err
		}
		builder.annotatePartitionTopN(rootID)
		builder.pushdownLimitToTableScan(rootID)
		builder.determineGroupByHashKeys(rootID)

		colRefCnt := make(map[[2]int32]int)
		builder.countColRefs(rootID, colRefCnt)
		builder.removeSimpleProjections(rootID, plan.Node_UNKNOWN, false, colRefCnt)
		if builder.rewriteDerivedScalarExtrema(rootID, i) {
			clear(colRefCnt)
			builder.countColRefs(rootID, colRefCnt)
			rootID, _ = builder.removeSimpleProjections(rootID, plan.Node_UNKNOWN, false, colRefCnt)
		}
		builder.collapseBoundedDerivedCount(rootID, i)
		builder.removeUnobservedCountSorts(rootID)
		// Safe derived aliases now expose the existing singleton proof shape.
		if err = builder.rewriteNumericDomainFilters(rootID, plan.Node_JOIN); err != nil {
			return nil, err
		}
		rootID, _ = builder.eliminateSingletonValuesProducts(rootID)
		rootID, _ = builder.fuseScalarAggregates(rootID)
		rootID, _ = builder.fuseConditionalScalarCounts(rootID)
		rootID, _ = builder.windowScalarTotals(rootID)
		clear(colRefCnt)
		builder.countColRefs(rootID, colRefCnt)
		// Removing a proof-eliminated aggregate can expose a direct Project ->
		// TableScan edge only after the first limit-pushdown pass. Re-run the
		// idempotent rule so the newly streaming path can honor source demand.
		builder.pushdownLimitToTableScan(rootID)
		builder.attachProjectedFullTextMatches(rootID)
		// Seed base-relation statistics so the early vector access-path builder
		// can cost the hidden entries work before replacing the source scan.
		ReCalcNodeStats(rootID, builder, true, false, true)
		// Vector access paths must participate in the global cost/join/distribution
		// passes. Build only those paths here; regular/fulltext index rewrites keep
		// their established late placement below.
		builder.prepareSpecialIndexGuards(rootID)
		// Keep the current root visible to vector rules that prove ancestor consumers.
		builder.qry.Steps[i] = rootID
		earlyIndexColMap := make(map[[2]int32]*plan.Expr)
		rootID, err = builder.applyVectorIndicesEarly(rootID, colRefCnt, earlyIndexColMap)
		builder.resetSpecialIndexGuards()
		if err != nil {
			return nil, err
		}
		// Join ordering reads the order of the inputs of the INNER joins it is
		// given, so they are ordered on its estimates (see fewKeysJoinRows).
		// The sides chosen for the other joins only set flags, on the bound.
		// Both read estimates made before any inputs are swapped.
		ReCalcNodeStats(rootID, builder, true, false, true)
		builder.determineJoinSides(rootID, false)
		// The rewrites from here to join ordering shape its input; they see
		// the same estimates as the ordering itself.
		builder.orderingJoins = true
		ReCalcNodeStats(rootID, builder, true, false, true)
		builder.determineJoinSides(rootID, true)
		determineHashOnPK(rootID, builder)
		tagCnt := make(map[int32]int)
		rootID = builder.removeEffectlessLeftJoinsInStep(rootID, tagCnt, i)
		builder.pushdownTopThroughUnionAll(rootID, i)
		builder.pushdownTopThroughLeftJoin(rootID)
		ReCalcNodeStats(rootID, builder, true, false, true)

		if builder.rewriteLeftJoinColumnCount(rootID) {
			ReCalcNodeStats(rootID, builder, true, false, true)
		}
		if builder.pushDownOuterCounts(rootID) {
			ReCalcNodeStats(rootID, builder, true, false, true)
		}
		rootID = builder.pushDownJoinCounts(rootID)
		rootID = builder.aggPushDown(rootID)
		builder.rewriteSmallOuterExistentialMarks(rootID)
		ReCalcNodeStats(rootID, builder, true, false, true)
		rootID = builder.determineJoinOrder(rootID)
		if err = builder.checkPlanningCanceled(); err != nil {
			return nil, err
		}
		builder.foldContradictedScanFilters(rootID)
		colMap := make(map[[2]int32]int)
		colGroup := make([]int, 0)
		builder.removeRedundantJoinCond(rootID, colMap, colGroup)
		ReCalcNodeStats(rootID, builder, true, false, true)
		// Eliminate adjacent ANTI joins before right-oriented physical planning
		// and pushdown expose projections that reference the removed witness.
		if builder.removeImpliedAntiJoins(rootID) {
			ReCalcNodeStats(rootID, builder, true, false, true)
		}
		rootID = builder.applyAssociativeLaw(rootID)
		ReCalcNodeStats(rootID, builder, true, false, true)
		builder.recordCapacityRows(rootID)
		builder.orderingJoins = false
		ReCalcNodeStats(rootID, builder, true, false, true)
		builder.determineBuildAndProbeSide(rootID, true)
		rootID = builder.aggPullup(rootID, rootID)
		rootID = builder.pushDownGroupedMeasures(rootID)
		// Preserve INNER-join reordering before introducing an existence boundary.
		// Otherwise a set arm can retain fact multiplicity behind a dimension SEMI.
		builder.reduceSetMembershipJoins(rootID, i)
		ReCalcNodeStats(rootID, builder, true, false, true)
		rootID = builder.pushdownSemiAntiJoins(rootID)
		rootID = builder.removeImpliedSemiJoins(rootID)
		if builder.groupUnequalWitnesses(rootID) {
			ReCalcNodeStats(rootID, builder, true, false, true)
		}
		// Keep qualification as SEMI through join ordering and pushdown before
		// carrying its grouped measure through the surviving dimension joins.
		if builder.reuseGroupedMeasures(rootID) {
			ReCalcNodeStats(rootID, builder, true, false, true)
		}
		if builder.restrictAggregateMembership(rootID) {
			ReCalcNodeStats(rootID, builder, true, false, true)
		}
		// Compare unique filtering joins against ANTI on their original fact-key
		// domain after the legacy existence-pushdown pass has finished.
		if !builder.outerAntiPlanningDisabled() &&
			(builder.optimizerHints == nil || builder.optimizerHints.joinOrdering == 0) {
			rootID, _ = builder.applyAntiJoinPreservedSideRule(rootID)
		}
		builder.pruneGroupedOuterDomains(rootID)
		if err = builder.optimizeDistinctAgg(rootID); err != nil {
			return nil, err
		}
		ReCalcNodeStats(rootID, builder, true, false, true)
		// The build side depends on the columns that are read above a join.
		builder.qry.Steps[i] = rootID
		builder.determineBuildAndProbeSide(rootID, true)
		if builder.graphArrival != nil && i == len(builder.qry.Steps)-1 {
			builder.buildGraphArrival(rootID)
		}
		builder.disableMemoryUnsafeRightDedup(rootID)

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
		// Projection and join rewrites above may duplicate or eliminate aliases.
		// Index-only costing must see the expressions that will actually consume
		// scan columns, not the pre-rewrite reference counts.
		clear(colRefCnt)
		builder.countColRefs(rootID, colRefCnt)
		builder.prepareSpecialIndexGuards(rootID)
		idxColMap := make(map[[2]int32]*plan.Expr)
		rootID, err = builder.applyScanOrderingAndHints(rootID, colRefCnt, idxColMap)
		if err == nil {
			builder.qry.Steps[i] = rootID
			rootID, err = builder.applyIndices(rootID, colRefCnt, idxColMap)
		}
		builder.resetSpecialIndexGuards()
		if err != nil {
			return nil, err
		}
		builder.qry.Steps[i] = rootID
		compositePartBlockFilters, needsLate := builder.collectCompositePartBlockFilters(rootID, true, nil)
		if needsLate {
			points.revalidate(builder)
			builder.mergeFiltersOnCompositeKey(rootID, false)
			builder.retainConsumedCompositePartBlockFilters(compositePartBlockFilters)
		}
		reCalcNodeStatsAfterSwap(rootID, builder, true, false, false)
		if needsLate {
			builder.appendCompoundKeyBlockFilters(rootID)
			builder.appendCompositePartBlockFilters(compositePartBlockFilters)
			sortFilterListByStats(builder.GetContext(), rootID, builder)
			clear(colRefCnt)
			builder.countColRefs(rootID, colRefCnt)
			points.snapshot()
		}

		builder.generateRuntimeFilters(rootID)
		builder.clearOuterFactUnderListFilter(rootID)
		builder.pushdownVectorIndexTopToTableScan(rootID)
		builder.removeSimpleProjections(rootID, plan.Node_UNKNOWN, false, colRefCnt)
		// Write sources can also be planned with Query_SELECT before write
		// steps are attached. Only the standalone SELECT entry enables this rule.
		if standaloneSelect {
			builder.pushDownProductDemand(rootID)
		}
		reCalcNodeStatsAfterSwap(rootID, builder, true, false, false)
		builder.determineWindowPartitionAlgorithms(rootID)
		builder.deduplicateBlockFilters(rootID)
		builder.forceJoinOnOneCN(rootID, false)
		builder.addBoundedDeleteIndexRuntimeFilters(rootID)
		if standaloneSelect {
			builder.fetchGroupColumnsLate(rootID)
			builder.groupByLabelKey(rootID)
		}
		// after this ,never call ReCalcNodeStats again !!!

		builder.handleMessages(rootID)

		builder.rewriteStarApproxCount(rootID)
		if err = points.publish(builder, rootID); err != nil {
			return nil, err
		}

		rootNode := builder.qry.Nodes[rootID]

		for j := range rootNode.ProjectList {
			colRefBool[[2]int32{int32(i), int32(j)}] = false
			if i == len(builder.qry.Steps)-1 {
				colRefBool[[2]int32{int32(i), int32(j)}] = true
			}
		}
	}
	applyLockTableFallback(builder)
	thresholdCatalog := thresholdMembershipCatalog(builder.qry)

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
			// A shared SINK reuses its producer tag. Seeding every root output
			// pins unused producer work even after readers narrow colRefBool.
			// Keep legacy seeding unless a real materialized column is demanded.
			pruneSharedSink := false
			if rootNode.NodeType == plan.Node_SINK && rootNode.ExtraOptions == materialized.CTESinkOption {
				for j := range rootNode.ProjectList {
					if colRefBool[[2]int32{int32(i), int32(j)}] {
						pruneSharedSink = true
						break
					}
				}
			}
			var sinkMemo map[[2]int32]bool
			for j := range rootNode.ProjectList {
				if pruneSharedSink && !colRefBool[[2]int32{int32(i), int32(j)}] {
					if sinkMemo == nil {
						sinkMemo = make(map[[2]int32]bool)
					}
					if builder.sharedCTESinkOutputCanPrune(rootNode, j, sinkMemo) {
						continue
					}
				}
				colRefCnt[[2]int32{resultTag, int32(j)}] = 1
			}
		}
		_, err = builder.remapAllColRefs(rootID, int32(i), colRefCnt, colRefBool, sinkColRef)
		if err != nil {
			return nil, err
		}
		builder.qry.Steps[i] = builder.removeUnnecessaryProjections(rootID)
		if !builder.subqueryPredicatePlanningDisabled() {
			builder.generateScalarPredicateRuntimeFilters(builder.qry.Steps[i])
		}
	}

	// Expose the SINK column remap so irregular-index maintenance sub-plans built
	// after createQuery can translate pre-prune positions into the materialized
	// sink's post-prune layout.
	builder.sinkColRef = sinkColRef
	if err = builder.remapRecursiveDedupKeys(sinkColRef); err != nil {
		return nil, err
	}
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
	builder.pushdownGroupingExpressions()
	if len(builder.userWindowNodes) > 1 {
		for _, rootID := range builder.qry.Steps {
			builder.fuseWindowNodes(rootID, make(map[int32]bool))
		}
	}
	builder.hintQueryType()
	builder.prefilterDeleteIndexes()
	markThresholdMembershipGroups(builder.qry, thresholdCatalog)
	if err := builder.validateZeroScalarLiveNodes(); err != nil {
		return nil, err
	}
	if builder.binarySelectors {
		bindProjectedTextRows(builder.qry)
	}
	builder.appendValidationPrivilegeCarriers()
	// Empty BlockFilterList can mean either a stats choice or an explicit
	// blockFilter=2 hint. Preserve the latter in the prepared plan so physical
	// compilation cannot backfill a block predicate for a later binding.
	if builder.optimizerHints != nil && builder.optimizerHints.blockFilter == 2 {
		for _, node := range builder.qry.Nodes {
			if node.NodeType == plan.Node_TABLE_SCAN && node.ExtraOptions == "" {
				node.ExtraOptions = PreparedBlockFilterDisabledScanOption
			}
		}
	}
	if builder.optimizerHints == nil || builder.optimizerHints.runtimeFilter == 0 {
		builder.qry.LocalRuntimeFilterDomains = localRuntimeFilterDomainsWithStats(builder.qry, func(tableID uint64) *pb.StatsInfo {
			stats := builder.getStatsInfoByTableID(tableID)
			if stats == nil {
				return nil
			}
			return stats.GetStats()
		})
		builder.sizeJoinBuildDomains(builder.qry.LocalRuntimeFilterDomains)
	}
	return builder.qry, nil
}

func (builder *QueryBuilder) buildUnion(stmt *tree.UnionClause, astOrderBy tree.OrderBy, astLimit *tree.Limit, astRankOption *tree.RankOption, ctx *BindContext, isRoot bool) (int32, error) {
	return builder.buildUnionWithResultLen(stmt, astOrderBy, astLimit, astRankOption, ctx, isRoot, 0, nil, false, stmt.GeneratedByGroupingSet)
}

// Preserve the source declaration through transparent projections. For UNION
// ALL every non-NULL arm must provide storage from that same declaration.
func (builder *QueryBuilder) projectedAssignmentStorage(expr *Expr, source, target *Type) (*Expr, bool) {
	if expr.GetCol() == nil || !canAssignMySQLSpecialStorage(source, target) {
		return nil, false
	}
	raw, ok := builder.materializeTransparentMySQLSpecialValue(expr)
	if !ok {
		matches := func(value *Expr) bool {
			fn := value.GetF()
			return validMySQLSpecialDisplayCall(fn) && mysqlSpecialOrderTypesCompatible(&fn.Args[1].Typ, source)
		}
		if !builder.isProjectedDisplayValueExpr(expr, matches, projectedStorageAssignment, nil) {
			return nil, false
		}
		raw, ok = builder.materializeProjectedStorage(expr, *source, nil)
		if !ok {
			return nil, false
		}
	}
	raw.Typ = *source
	raw.Typ.NotNullable = expr.Typ.NotNullable
	return raw, true
}

func (builder *QueryBuilder) preserveUnionStorage(nodes []int32, pureNull [][]bool, declarations [][]*Type, column int, target *Type) bool {
	if !isEnumOrSetPlanType(target) {
		return false
	}
	// Check all arms before changing any. A UINT64 with no declaration
	// is an integer even though SET uses the same physical representation.
	values := make([]*Expr, len(nodes))
	var source *Type
	for i, nodeID := range nodes {
		if pureNull[i][column] {
			continue
		}
		value := builder.qry.Nodes[nodeID].ProjectList[column]
		if fn := value.GetF(); validMySQLSpecialDisplayCall(fn) {
			value = fn.Args[1]
		}
		typ := &value.Typ
		if !isEnumOrSetPlanType(typ) && value.GetCol() != nil {
			typ = declarations[i][column]
		}
		if !canAssignMySQLSpecialStorage(typ, target) || (source != nil && !mysqlSpecialOrderTypesCompatible(source, typ)) {
			return false
		}
		source = typ
		values[i] = value
	}
	if source == nil {
		return false
	}
	for i, value := range values {
		if value != nil && !isEnumOrSetPlanType(&value.Typ) {
			raw, ok := builder.projectedAssignmentStorage(value, source, target)
			if !ok {
				return false
			}
			values[i] = raw
		}
	}
	for i, nodeID := range nodes {
		fields := builder.qry.Nodes[nodeID].ProjectList
		if pureNull[i][column] {
			fields[column].Typ = *DeepCopyType(source)
			fields[column].Typ.NotNullable = false
		} else {
			fields[column] = values[i]
		}
	}
	return true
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
	// shareGroupingInput is true only for the internal UNION ALL used to lower
	// one grouping-set SELECT. It allows the branches to share one typed,
	// deterministic input without changing ordinary UNION semantics.
	shareGroupingInput bool,
) (int32, error) {
	if builder.isForUpdate {
		return 0, moerr.NewInternalError(builder.GetContext(), "not support select union for update")
	}

	var selectStmts []tree.Statement
	var unionTypes []plan.Node_NodeType

	err := getUnionSelects(builder.GetContext(), stmt, &selectStmts, &unionTypes)
	if err != nil {
		return 0, err
	}

	// build selects
	var projectTypList [][]types.Type
	selectStmtLength := len(selectStmts)
	setProjectionTypes := builder.numericSetProjectionTypes(ctx, selectStmts)
	allUnionAll := !slices.ContainsFunc(unionTypes, func(op plan.Node_NodeType) bool { return op != plan.Node_UNION_ALL })
	nodes := make([]int32, selectStmtLength)
	subCtxList := make([]*BindContext, selectStmtLength)
	var projectLength int
	var nodeID int32
	for idx, sltStmt := range selectStmts {
		subCtx := NewBindContext(builder, ctx)
		subCtx.numericProjectionTypes = setProjectionTypes
		subCtx.normalizeGroupingSetDistinct = distinct && groupingOrderResolve != nil
		if groupingOrderResolve != nil {
			subCtx.groupingSetOrderHiddenCount = hiddenResultLen
			subCtx.preserveOrderSemanticKeys = true
		}
		savedIsForUpdate := builder.isForUpdate
		// Keep isRoot's binding semantics, but do not publish a branch's
		// temporary headings as extra visible Query outputs.
		savedHeadings := builder.qry.Headings
		if slt, ok := sltStmt.(*tree.Select); ok {
			nodeID, err = builder.bindSelect(slt, subCtx, isRoot)
		} else {
			nodeID, err = builder.bindSelect(&tree.Select{Select: sltStmt}, subCtx, isRoot)
		}
		builder.qry.Headings = savedHeadings
		builder.isForUpdate = savedIsForUpdate
		if err != nil {
			return 0, err
		}
		if subCtx.isCorrelated {
			ctx.isCorrelated = true
		}

		if idx == 0 {
			projectLength = len(builder.qry.Nodes[nodeID].ProjectList)
			projectTypList = make([][]types.Type, projectLength)
			for i := 0; i < projectLength; i++ {
				projectTypList[i] = make([]types.Type, selectStmtLength)
			}
		} else {
			if projectLength != len(builder.qry.Nodes[nodeID].ProjectList) {
				return 0, moerr.NewParseError(builder.GetContext(), "SELECT statements have different number of columns")
			}
		}

		for i, expr := range subCtx.results {
			projectTypList[i][idx] = makeTypeByPlan2Expr(expr)
		}
		subCtxList[idx] = subCtx
		nodes[idx] = nodeID
	}
	if shareGroupingInput {
		builder.registerGroupingSetInput(nodes, subCtxList)
	}
	// Type coercion below mutates branch project expressions in place, including
	// the ENUM display expression and the type attached to a literal NULL.
	// Capture both kinds of provenance before that mutation so a bare NULL can
	// remain neutral even after transparent derived-table or CTE projection,
	// without mistaking an explicit CAST(NULL AS string) for a neutral branch.
	integerBranches := make([][]uint32, len(subCtxList))
	setBranchPureNull := make([][]bool, len(subCtxList))
	setBranchOrderTypes := make([][]*plan.Type, len(subCtxList))
	setBranchPadSpaceProvenance := make([][]bool, len(subCtxList))
	setOperationKeyRequired := make([]bool, projectLength)
	for branchIdx, branchCtx := range subCtxList {
		setBranchPureNull[branchIdx] = make([]bool, projectLength)
		integerBranches[branchIdx] = make([]uint32, projectLength)
		setBranchOrderTypes[branchIdx] = make([]*plan.Type, projectLength)
		setBranchPadSpaceProvenance[branchIdx] = make([]bool, projectLength)
		for colIdx := 0; colIdx < projectLength && colIdx < len(branchCtx.projects); colIdx++ {
			setBranchPureNull[branchIdx][colIdx] =
				branchCtx.outputColumnProvenanceForProject(int32(colIdx)).State == ProvenancePureNull
			integerBranches[branchIdx][colIdx] = branchCtx.outputColumnProvenanceForProject(int32(colIdx)).IntegerPrecisionID
			setBranchOrderTypes[branchIdx][colIdx] = branchCtx.mysqlSpecialOrderTypeForProject(int32(colIdx))
			setBranchPadSpaceProvenance[branchIdx][colIdx] =
				hasPadSpaceStringProvenance(builder.qry.Nodes[nodes[branchIdx]].ProjectList[colIdx])
		}
	}

	// reset all select's return Projection(type cast up)
	// we use coalesce function's type check&type cast rule
	for columnIdx, argsType := range projectTypList {
		// Bind every arm with its own input semantics first. Preserve storage
		// only for a lossless UNION ALL with a single source declaration.
		if allUnionAll && !distinct && columnIdx < len(ctx.assignmentTargets) &&
			builder.preserveUnionStorage(nodes, setBranchPureNull, setBranchOrderTypes, columnIdx, ctx.assignmentTargets[columnIdx]) {
			continue
		}
		// we don't cast null as any type in function
		// but we will cast null as some target type in union/intersect/minus
		var tmpArgsType []types.Type
		hasDecimalInput := false
		for branchIdx, typ := range argsType {
			if !setBranchPureNull[branchIdx][columnIdx] && typ.Oid.IsDecimal() {
				hasDecimalInput = true
				break
			}
		}
		for branchIdx, typ := range argsType {
			// A top-level NULL is carried as legacy T_text only so the binder has
			// a concrete container. It has no collation or width of its own and
			// must not change the common type chosen from real values.
			if typ.Oid != types.T_any && !setBranchPureNull[branchIdx][columnIdx] {
				if hasDecimalInput && columnIdx < len(subCtxList[branchIdx].results) {
					if exact, ok := setOperationIntegerLiteralDecimalType(
						subCtxList[branchIdx].results[columnIdx],
					); ok {
						typ = exact
					}
				}
				tmpArgsType = append(tmpArgsType, typ)
			}
		}
		// Preserve the historical concrete text result when every branch is a
		// pure NULL; there is no real value from which to derive another type.
		if len(tmpArgsType) == 0 {
			for _, typ := range argsType {
				if typ.Oid != types.T_any {
					tmpArgsType = append(tmpArgsType, typ)
				}
			}
		}

		if len(tmpArgsType) > 0 {
			var targetType plan.Type
			var targetArgType types.Type
			pureBinaryType, pureFixedBinary := setOperationPureBinaryCommonType(tmpArgsType)
			mixedTextBinaryType, mixedTextBinary := function.MixedTextBinaryCommonType(tmpArgsType)
			if temporalType, ok := setOperationDateTimeCommonType(tmpArgsType); ok {
				targetArgType = temporalType
			} else if pureCharType, ok := setOperationPureCharCommonType(tmpArgsType); ok {
				targetArgType = pureCharType
			} else if pureFixedBinary {
				targetArgType = pureBinaryType
			} else if mixedTextBinary {
				targetArgType = mixedTextBinaryType
			} else if pureBitType, ok := setOperationPureBitCommonType(tmpArgsType); ok {
				targetArgType = pureBitType
			} else {
				fGet, err := function.GetFunctionByName(builder.GetContext(), "coalesce", tmpArgsType)
				if err != nil {
					return 0, moerr.NewParseErrorf(builder.GetContext(), "the %d column cann't cast to a same type", columnIdx)
				}
				argsCastType, _ := fGet.ShouldDoImplicitTypeCast()

				// Preserve the common temporal FSP selected by the coalesce type
				// checker. Dropping it here makes UNION/CTAS values round to seconds
				// while the expression metadata still claims fractional precision.
				if len(argsCastType) > 0 && (argsCastType[0].Oid == types.T_datetime ||
					argsCastType[0].Oid == types.T_time || argsCastType[0].Oid == types.T_timestamp) {
					for i := 1; i < len(tmpArgsType); i++ {
						if tmpArgsType[i].Scale > argsCastType[0].Scale {
							argsCastType[0].Scale = tmpArgsType[i].Scale
						}
					}
					argsCastType[0].Width = argsCastType[0].Scale
					for i := range argsCastType {
						argsCastType[i].Scale = argsCastType[0].Scale
						argsCastType[i].Width = argsCastType[0].Width
					}
				}
				if len(argsCastType) == 0 {
					targetArgType = tmpArgsType[0]
					// if string union string, different length may cause error.
					if targetArgType.Oid == types.T_varchar || targetArgType.Oid == types.T_char {
						for _, typ := range tmpArgsType {
							if targetArgType.Width < typ.Width {
								targetArgType.Width = typ.Width
							}
						}
					}
				} else {
					targetArgType = argsCastType[0]
				}
			}
			// A temporal branch converted to text can occupy more characters
			// than a leading string literal. Widen the common type before the
			// branch casts so the time component is not discarded.
			if targetArgType.Oid == types.T_char || targetArgType.Oid == types.T_varchar {
				for _, typ := range tmpArgsType {
					switch typ.Oid {
					case types.T_date, types.T_time, types.T_datetime, types.T_timestamp:
						if width, known := function.StringResultByteBound(typ); known &&
							width > uint64(targetArgType.Width) && width <= uint64(types.MaxVarcharLen) {
							targetArgType.Width = int32(width)
						}
					}
				}
			}
			allCharInputs := len(tmpArgsType) > 0
			for _, typ := range tmpArgsType {
				// a RuneX CHAR is a CHAR here
				if typ.DeclaredType().Oid != types.T_char {
					allCharInputs = false
					break
				}
			}
			if allCharInputs &&
				(targetArgType.Oid == types.T_varchar || targetArgType.Oid == types.T_text) {
				// The common-type resolver may promote CHAR-only inputs to
				// VARCHAR for ordinary value-selecting functions. A set operation
				// must retain the fixed-width CHAR contract so PAD_CHAR_TO_FULL_LENGTH
				// pads the visible representative to the common width as well as
				// comparing the branches in the right equality domain.
				for _, typ := range tmpArgsType {
					if typ.Width > targetArgType.Width {
						targetArgType.Width = typ.Width
					}
				}
				targetArgType.Oid = types.T_char
			}
			if targetArgType.Oid == types.T_char ||
				targetArgType.Oid == types.T_varchar || targetArgType.Oid == types.T_text {
				hasChar, hasPromotedChar := false, false
				for _, typ := range tmpArgsType {
					switch typ.DeclaredType().Oid {
					case types.T_char:
						hasChar = true
					}
				}
				for branchIdx := range setBranchPadSpaceProvenance {
					hasPromotedChar = hasPromotedChar || setBranchPadSpaceProvenance[branchIdx][columnIdx]
				}
				// CHAR equality is PAD SPACE even when every branch remains CHAR.
				// Keep its physical equality key separate from the visible row so
				// legacy H8/group hashing cannot compare representation-only padding.
				setOperationKeyRequired[columnIdx] = hasPromotedChar || hasChar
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
			} else if !pureFixedBinary && !mixedTextBinary &&
				(targetArgType.Oid == types.T_binary || targetArgType.Oid == types.T_varbinary) {
				targetArgType = types.T_blob.ToType()
			}
			targetType = makePlan2Type(&targetArgType)
			branchExprs := make([]*Expr, len(nodes))
			for i, id := range nodes {
				branchExprs[i] = builder.qry.Nodes[id].ProjectList[columnIdx]
			}
			materialize := !shareGroupingInput && groupingOrderResolve == nil &&
				types.T(targetType.Id).IsMySQLString() && slices.ContainsFunc(tmpArgsType, function.IsBinaryCharacterType)
			if materialize {
				valueBranches := branchExprs[:0]
				for i, expr := range branchExprs {
					if argsType[i].Oid != types.T_any && !setBranchPureNull[i][columnIdx] {
						valueBranches = append(valueBranches, expr)
					}
				}
				targetType, err = setOperationMaterializedStringType(builder.GetContext(), valueBranches, targetType)
				if err != nil {
					return 0, err
				}
			} else if err := setExpressionCollation(builder.GetContext(), "union", branchExprs, &targetType); err != nil {
				return 0, err
			}
			if materialize && targetType.Charset == uint32(types.CharsetBinary) {
				setOperationKeyRequired[columnIdx] = false
			} else if mixedTextBinary || materialize {
				applyMixedTextBinaryCollationType(&targetType)
				if types.T(targetType.Id) == types.T_varchar || types.T(targetType.Id) == types.T_text {
					for _, typ := range tmpArgsType {
						setOperationKeyRequired[columnIdx] = setOperationKeyRequired[columnIdx] || typ.Oid == types.T_char
					}
					for branchIdx := range setBranchPadSpaceProvenance {
						setOperationKeyRequired[columnIdx] = setOperationKeyRequired[columnIdx] ||
							setBranchPadSpaceProvenance[branchIdx][columnIdx]
					}
				}
			}

			targetArgType = makeTypeByPlan2Type(targetType)

			preparedDeferredColumn := false
			if builder.isPrepareStatement {
				for _, tmpID := range nodes {
					if preparedNodeOutputContainsParam(builder.qry, tmpID, int32(columnIdx), make(map[[2]int32]struct{})) {
						preparedDeferredColumn = true
						break
					}
				}
			}
			for idx, tmpID := range nodes {
				needsCast := !argsType[idx].Eq(targetArgType) ||
					(targetType.CollationCoercibilitySet && !builder.qry.Nodes[tmpID].ProjectList[columnIdx].Typ.SameCollation(targetType))
				sameMediumIntStorageWidth := argsType[idx].Oid == targetArgType.Oid &&
					(argsType[idx].IsMediumInt() || targetArgType.IsMediumInt()) &&
					argsType[idx].Scale == targetArgType.Scale &&
					argsType[idx].Width != targetArgType.Width
				node := builder.qry.Nodes[tmpID]
				if !needsCast && sameMediumIntStorageWidth {
					projected := node.ProjectList[columnIdx]
					if projected.GetCorr() != nil {
						// Keep the capture's declared type on the leaf. Only the
						// branch result has the set operation's common width.
						needsCast = true
					} else {
						// MEDIUMINT and INT share a physical vector type. Widen
						// the branch metadata without a per-row conversion.
						widened := *projected
						widened.Typ.Width = targetArgType.Width
						node.ProjectList[columnIdx] = &widened
					}
				}
				if needsCast {
					source := node.ProjectList[columnIdx]
					if isEnumPlanType(&source.Typ) && targetArgType.Oid.IsMySQLString() {
						// A set operation with a string arm exposes labels, not the
						// physical ENUM ordinals retained by a nested query.
						node.ProjectList[columnIdx], err = makeEnumOrSetDisplayValue(builder.GetContext(), source)
						if err != nil {
							return 0, err
						}
					}
					if argsType[idx].Oid == types.T_any || setBranchPureNull[idx][columnIdx] {
						node.ProjectList[columnIdx].Typ = targetType
					} else if targetArgType.Oid == types.T_char {
						node.ProjectList[columnIdx], err = appendSetOperationCastBeforeExpr(
							builder.GetContext(), node.ProjectList[columnIdx], targetType,
						)
						if err != nil {
							return 0, err
						}
					} else {
						node.ProjectList[columnIdx], err = appendCastBeforeExpr(builder.GetContext(), node.ProjectList[columnIdx], targetType)
						if err != nil {
							return 0, err
						}
					}
					if preparedDeferredColumn && targetArgType.Oid.IsMySQLString() &&
						preparedNumericCommonOperandType(argsType[idx].Oid) {
						attachPreparedRuntimeParamSource(node.ProjectList[columnIdx], DeepCopyExpr(source))
						metadata := ensurePreparedNumericMetadata(node.ProjectList[columnIdx])
						metadata.ProvisionalResultPeer = true
						metadata.ProvisionalResultPeerTypeId = source.Typ.Id
						metadata.ProvisionalResultPeerWidth = source.Typ.Width
						metadata.ProvisionalResultPeerScale = source.Typ.Scale
					}
				}
			}
		}
	}

	// set ctx's headings  projects  results
	headingOffset := int32(len(ctx.headings))
	ctx.headings = append(ctx.headings, subCtxList[0].headings...)
	mergeHeadingProvenances(&ctx.headingProvenance, subCtxList[0].headingProvenance, headingOffset)

	getProjectList := func(
		nodeType plan.Node_NodeType,
		leftNodeID, rightNodeID int32,
		tag, thisTag int32,
	) []*plan.Expr {
		leftProjectList := builder.qry.Nodes[leftNodeID].ProjectList
		rightProjectList := builder.qry.Nodes[rightNodeID].ProjectList
		projectList := make([]*plan.Expr, len(leftProjectList))
		for i, expr := range leftProjectList {
			projectList[i] = GetColExpr(setOperationOutputType(nodeType, expr.Typ, rightProjectList[i].Typ), tag, int32(i))
			if setOperationKeyRequired[i] &&
				(types.T(projectList[i].Typ.Id) == types.T_varchar ||
					types.T(projectList[i].Typ.Id) == types.T_text) {
				projectList[i].Typ.PadSpace = true
			}
			builder.nameByColRef[[2]int32{thisTag, int32(i)}] = ctx.headings[i]
		}
		return projectList
	}
	getSetOperationKeyList := func(projectList []*plan.Expr) ([]*plan.Expr, error) {
		return builder.buildPhysicalEqualityKeyList(projectList, setOperationKeyRequired)
	}
	appendSetOperationNode := func(
		nodeType plan.Node_NodeType,
		leftNodeID, rightNodeID int32,
		tag, thisTag int32,
	) (int32, error) {
		projectList := getProjectList(nodeType, leftNodeID, rightNodeID, tag, thisTag)
		var keyList []*plan.Expr
		var err error
		switch nodeType {
		case plan.Node_UNION, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL, plan.Node_MINUS, plan.Node_MINUS_ALL:
			keyList, err = getSetOperationKeyList(projectList)
			if err != nil {
				return 0, err
			}
		}
		return builder.appendNode(&plan.Node{
			NodeType:                nodeType,
			Children:                []int32{leftNodeID, rightNodeID},
			BindingTags:             []int32{thisTag},
			ProjectList:             projectList,
			PhysicalEqualityKeyList: keyList,
		}, ctx), nil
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
			newNodeID, err := appendSetOperationNode(
				unionTypes[utIdx], leftNodeID, nodes[i], leftNodeTag, lastTag,
			)
			if err != nil {
				return 0, err
			}
			newNodes[lastNewNodeIdx] = newNodeID
		} else {
			newNodes = append(newNodes, nodes[i])
			newUnionType = append(newUnionType, unionTypes[utIdx])
		}
	}

	// build UNION/MINUS node one by one
	lastNodeID := newNodes[0]
	for i := 1; i < len(newNodes); i++ {
		utIdx := i - 1
		lastTag = builder.genNewBindTag()
		leftNodeTag := builder.qry.Nodes[lastNodeID].BindingTags[0]
		previousNode := builder.qry.Nodes[lastNodeID]

		lastNodeID, err = appendSetOperationNode(
			newUnionType[utIdx], lastNodeID, newNodes[i], leftNodeTag, lastTag,
		)
		if err != nil {
			return 0, err
		}
		// Every branch already has the same common type. In a consecutive
		// UNION chain the final DISTINCT also removes the preceding UNION's
		// duplicates. Only demote a node made by this loop, never an independently
		// bound branch with its own casts, ordering, limit or multiplicity rules.
		// Keep variable-width/equality-key domains and prepared plans whose
		// types can specialize at execution on their existing paths.
		if !builder.isPrepareStatement && i > 1 && newUnionType[utIdx] == plan.Node_UNION &&
			previousNode.NodeType == plan.Node_UNION &&
			len(previousNode.PhysicalEqualityKeyList) == 0 {
			fixedWidth := true
			for _, expr := range previousNode.ProjectList {
				if !types.T(expr.Typ.Id).IsFixedLen() {
					fixedWidth = false
					break
				}
			}
			if fixedWidth {
				previousNode.NodeType = plan.Node_UNION_ALL
			}
		}
	}

	// set ctx base on selects[0] and it's ctx
	ctx.groupTag = builder.genNewBindTag()
	ctx.aggregateTag = builder.genNewBindTag()
	ctx.projectTag = builder.genNewBindTag()
	for i, heading := range ctx.headings {
		// Match the parser's ORDER BY identifier key while preserving the output heading.
		key := tree.NewCStr(heading, 1).Compare()
		ctx.aliasMap[key] = &aliasItem{
			idx: int32(i),
		}
		ctx.aliasFrequency[key]++
		builder.nameByColRef[[2]int32{ctx.projectTag, int32(i)}] = heading
	}
	setOutputProjectList := builder.qry.Nodes[lastNodeID].ProjectList
	for i, expr := range setOutputProjectList {
		ctx.projects = append(ctx.projects, GetColExpr(expr.Typ, lastTag, int32(i)))
	}
	ctx.clearOutputColumnProvenance()
	if g := builder.integerPrecision; g != nil {
		for colIdx, output := range ctx.projects {
			if !types.T(output.Typ.Id).IsInteger() {
				continue
			}
			id := integerBranches[0][colIdx]
			if !shareGroupingInput {
				var inputs []uint32
				for branchIdx := range subCtxList {
					if !setBranchPureNull[branchIdx][colIdx] {
						inputs = append(inputs, integerBranches[branchIdx][colIdx])
					}
				}
				g.captureFunction("case", inputs, output)
				id = g.reference(g.ids[output])
			}
			// Grouping branches bind the same SQL projection. Their UNION is
			// an execution rewrite: preserve that projection's source recipe
			// and root class, including literal/declared/reference roots.
			// Only a user-written set operation introduces a new SQL reference.
			if id != 0 {
				g.ids[output] = id
				ctx.setOutputColumnProvenance(int32(colIdx), OutputColumnProvenance{State: ProvenanceNone, IntegerPrecisionID: id})
			}
		}
	}
	// A set-operation output is itself pure NULL only when every branch is pure
	// NULL. Preserve that fact for another transparent derived-table or CTE
	// boundary so a later set operation still treats the column as neutral.
	for colIdx := range ctx.projects {
		allPureNull := true
		for branchIdx := range setBranchPureNull {
			if colIdx >= len(setBranchPureNull[branchIdx]) || !setBranchPureNull[branchIdx][colIdx] {
				allPureNull = false
				break
			}
		}
		if allPureNull {
			ctx.setOutputColumnProvenance(int32(colIdx), OutputColumnProvenance{State: ProvenancePureNull})
		}
	}
	// A set-operation result keeps ENUM/SET definition-order provenance only
	// when every non-NULL branch is the same pure display contract. A literal
	// NULL is neutral because it cannot introduce a competing comparison
	// contract. Mixed definitions, explicit string casts, and ordinary strings
	// intentionally clear provenance.
	for colIdx, output := range ctx.projects {
		if !types.T(output.Typ.Id).IsMySQLString() {
			continue
		}
		var candidate *plan.Type
		compatible := true
		valueCount, valueBranch := 0, 0
		for branchIdx := range subCtxList {
			if !setBranchPureNull[branchIdx][colIdx] {
				valueCount++
				valueBranch = branchIdx
			}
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
			if !mysqlSpecialOrderTypesCompatible(candidate, branchType) {
				compatible = false
				break
			}
		}
		if compatible && candidate != nil {
			ctx.setMySQLSpecialOrderType(int32(colIdx), candidate)
			// A single field with only bare NULL peers retains its domain.
			// Two fields or a computed value such as DEFAULT(e) produce text,
			// even if every arm shares the same definition order.
			if valueCount == 1 {
				field := mysqlSpecialTypeFromProvenance(subCtxList[valueBranch].outputColumnProvenanceForProject(int32(colIdx)))
				if field != nil {
					field.NotNullable = false
					ctx.setOutputColumnProvenance(int32(colIdx), OutputColumnProvenance{State: ProvenanceNone, EnumSetResultType: field})
				}
			}
		}
	}
	havingBinder := NewHavingBinder(builder, ctx)
	projectionBinder := NewProjectionBinder(builder, ctx, havingBinder)

	// Track the original number of columns before ORDER BY binding
	// ORDER BY may add new expressions to ctx.projects, but these should not be in the final output
	resultLen := len(ctx.projects)
	if hiddenResultLen > resultLen {
		return 0, moerr.NewInternalError(builder.GetContext(), "hidden UNION result length exceeds project length")
	}
	resultLen -= hiddenResultLen
	if groupingOrderResolve != nil {
		// The UNION projection replaces branch expressions with positional
		// columns. Preserve the first branch's visible select-list metadata and
		// semantic keys so duplicate output aliases retain normal ORDER BY
		// first-match/ambiguity behavior above the grouping-set UNION.
		ctx.projectSemanticKeys = make([]string, resultLen)
		first := subCtxList[0]
		ctx.sampledProjectFields = first.sampleFunc.hasSampleFunc || first.sampledProjectFields
		ctx.graphOutputColumns = first.graphOutputColumns
		for _, field := range first.projectByAst {
			if field.pos < 0 || int(field.pos) >= resultLen {
				continue
			}
			ctx.projectByAst = append(ctx.projectByAst, field)
			if int(field.pos) >= len(subCtxList[0].projectSemanticKeys) {
				return 0, moerr.NewInternalError(builder.GetContext(), "grouping ORDER BY select item has no semantic key")
			}
			ctx.projectSemanticKeys[field.pos] = subCtxList[0].projectSemanticKeys[field.pos]
		}
	} else if subCtxList[0].preserveOrderSemanticKeys {
		if len(subCtxList[0].projectSemanticKeys) < resultLen {
			return 0, moerr.NewInternalError(builder.GetContext(), "generated UNION output has no ORDER BY semantic key")
		}
		ctx.projectSemanticKeys = append(ctx.projectSemanticKeys, subCtxList[0].projectSemanticKeys[:resultLen]...)
		ctx.preserveOrderSemanticKeys = true
	}

	// bind orderBy BEFORE creating PROJECT node, so that any new expressions
	// added to ctx.projects by ORDER BY are included in the PROJECT node
	var orderBys []*plan.OrderBySpec
	if astOrderBy != nil {
		// The grouping-set rewrite builds a UNION context whose DISTINCT flag is
		// otherwise lost with the generated branches. Restore it while binding
		// ORDER BY so ordinary expressions use the same projected-column-only
		// rules as a non-rewritten SELECT DISTINCT.
		ctx.isDistinct = distinct
		orderBinder := NewOrderBinder(projectionBinder, nil)
		orderBys = make([]*plan.OrderBySpec, 0, len(astOrderBy))

		for oi, order := range astOrderBy {
			if isNullAstExpr(unwrapParenExpr(order.Expr)) {
				continue
			}

			var expr *plan.Expr
			switch {
			case groupingOrderResolve != nil && oi < len(groupingOrderResolve.hiddenIdx) && groupingOrderResolve.hiddenIdx[oi] >= 0:
				// Reference to a hidden grouping-set sort key. Hidden projections
				// occupy the star-expanded projection tail [resultLen, projectLen);
				// the k-th appended hidden column lives at resultLen+k.
				colPos := resultLen + groupingOrderResolve.hiddenIdx[oi]
				if colPos < 0 || colPos >= len(ctx.projects) {
					return 0, moerr.NewInternalError(builder.GetContext(), "hidden grouping order column out of range")
				}
				expr = GetColExpr(ctx.projects[colPos].Typ, ctx.projectTag, int32(colPos))
			case groupingOrderResolve != nil && oi < len(groupingOrderResolve.bindVisible) && groupingOrderResolve.bindVisible[oi]:
				// Rebind an expression that exactly matches a visible select item
				// against the first grouping-set branch. The branch retains source
				// bindings and knows the post-star-expansion projection position.
				branchCtx := subCtxList[0]
				branchProjectionBinder := NewProjectionBinder(builder, branchCtx, NewHavingBinder(builder, branchCtx))
				branchOrderBinder := NewOrderBinder(branchProjectionBinder, nil)
				branchExpr, bindErr := branchOrderBinder.BindExpr(groupingOrderResolve.visibleExpr[oi])
				if bindErr != nil {
					return 0, bindErr
				}
				branchCol := branchExpr.GetCol()
				if branchCol == nil || branchCol.RelPos != branchCtx.projectTag ||
					branchCol.ColPos < 0 || int(branchCol.ColPos) >= resultLen {
					return 0, moerr.NewInternalError(
						builder.GetContext(),
						"visible grouping order expression did not resolve to a visible projection",
					)
				}
				expr = GetColExpr(
					ctx.projects[branchCol.ColPos].Typ,
					ctx.projectTag,
					branchCol.ColPos,
				)
			case groupingOrderResolve != nil && oi < len(groupingOrderResolve.bindDistinct) && groupingOrderResolve.bindDistinct[oi]:
				// Bind against the first generated grouping-set branch, where
				// table bindings and grouping-column identities are available,
				// then remap every selected subexpression to the visible UNION
				// projection. This accepts derived expressions such as
				// GROUPING(a)+b without allowing an unselected GROUPING(a) to be
				// recomputed after its grouping provenance has been materialized.
				branchCtx := subCtxList[0]
				qualifiedOrderExpr, aliasOverrides, qualifyErr := qualifyOrderExpression(
					builder.GetContext(), branchCtx, order.Expr, true, true,
				)
				if qualifyErr != nil {
					return 0, qualifyErr
				}
				branchProjectionBinder := NewProjectionBinder(builder, branchCtx, NewHavingBinder(builder, branchCtx))
				branchExpr, bindErr := func() (*plan.Expr, error) {
					if len(aliasOverrides) == 0 {
						return branchProjectionBinder.BindExpr(qualifiedOrderExpr, 0, true)
					}
					originalAliases := branchCtx.aliasMap
					orderAliases := make(map[string]*aliasItem, len(originalAliases))
					for name, item := range originalAliases {
						orderAliases[name] = item
					}
					for name, item := range aliasOverrides {
						orderAliases[name] = item
					}
					branchCtx.aliasMap = orderAliases
					defer func() { branchCtx.aliasMap = originalAliases }()
					return branchProjectionBinder.BindExpr(qualifiedOrderExpr, 0, true)
				}()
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
							return 0, moerr.NewSyntaxErrorf(builder.GetContext(), "ORDER BY position %v is not in select list", colPos)
						}
					}
				}
				var err error
				ctx.compoundOrderInputTag = lastTag
				expr, err = orderBinder.BindExpr(order.Expr)
				ctx.compoundOrderInputTag = 0
				if err != nil {
					return 0, err
				}
			}

			expr, err = builder.rewriteMySQLSpecialOrderByExpr(ctx, expr)
			if err != nil {
				return 0, err
			}
			if err = rejectStandaloneIntervalOrderExpr(builder.GetContext(), expr); err != nil {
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
		ctx.projects = ctx.projects[:resultLen]
	}
	if astRankOption != nil {
		notNull, err := builder.vectorNotNullFilters(ctx, orderBys, true, false)
		if err != nil {
			return 0, err
		}
		if len(notNull) > 0 {
			lastNodeID = builder.appendWhereNode(ctx, lastNodeID, notNull, false)
		}
	}
	projectList := ctx.projects
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projectList,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{ctx.projectTag},
	}, ctx)

	// append DISTINCT node (whole-result de-duplication for SELECT DISTINCT over a
	// grouping-set UNION ALL). Placed after PROJECT and before SORT, mirroring the
	// ordinary select path; the grouping-set DISTINCT path adds no hidden order
	// key, so PROJECT emits exactly the resultLen visible columns being de-duped.
	// Each grouping-set branch materializes grouping NULLs before UNION ALL while
	// its grouping provenance is still available. This final aggregate therefore
	// sees ordinary values and performs one global visible-tuple de-duplication.
	if distinct {
		lastNodeID, err = builder.appendDistinctNode(ctx, lastNodeID)
		if err != nil {
			return 0, err
		}
	}

	resultSourceTag := ctx.projectTag
	if distinct && len(orderBys) > 0 {
		lastNodeID, resultSourceTag, err = builder.appendDistinctOrderProjectionNode(ctx, lastNodeID, orderBys)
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
		ctx.hasLimitOrOffset = true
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
			ctx.results = append(ctx.results, GetColExpr(ctx.projects[i].Typ, resultSourceTag, int32(i)))
		}
		ctx.resultTag = builder.genNewBindTag()

		lastNodeID = builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: ctx.results,
			Children:    []int32{lastNodeID},
			BindingTags: []int32{ctx.resultTag},
		}, ctx)
	} else {
		ctx.results = ctx.projects[:resultLen]
	}

	if shareGroupingInput && !distinct {
		// A grouping extension owns its sentinel NULLs only until this query
		// block's output. Keep them through its HAVING and ORDER BY, then expose
		// ordinary SQL values to outer grouping and set operations. Reuse the
		// final projection so branch sharing and direct expansion stay intact.
		result := builder.qry.Nodes[lastNodeID]
		normalized, normalizeErr := normalizeGroupingSetProjects(
			builder.GetContext(), result.ProjectList[:resultLen], subCtxList[0].projects[:resultLen], true)
		if normalizeErr != nil {
			return 0, normalizeErr
		}
		result.ProjectList = normalized
		ctx.results = normalized
	}

	ctx.headings = ctx.headings[:resultLen]
	truncateHeadingProvenances(&ctx.headingProvenance, int32(resultLen))

	// set heading
	if isRoot {
		builder.qry.Headings = append(builder.qry.Headings, ctx.headings...)
	}

	return lastNodeID, nil
}

// setOperationIntegerLiteralDecimalType returns the value domain of a direct
// integer literal when a set-operation column also contains DECIMAL values.
// MySQL joins literal precision, not the full BIGINT/UNSIGNED BIGINT domain:
// for example, 1 UNION 2.5 is DECIMAL(2,1), while an integer column or an
// explicit CAST(... AS SIGNED) continues to contribute its complete domain.
func setOperationIntegerLiteralDecimalType(expr *plan.Expr) (types.Type, bool) {
	for expr != nil {
		fn := expr.GetF()
		if fn == nil || fn.GetFunc() == nil || len(fn.Args) != 1 {
			break
		}
		switch fn.GetFunc().GetObjName() {
		case "unary_minus", "unary_plus":
			expr = fn.Args[0]
		default:
			return types.Type{}, false
		}
	}
	if expr == nil {
		return types.Type{}, false
	}
	literal := expr.GetLit()
	if literal == nil || literal.Isnull {
		return types.Type{}, false
	}

	var digits int
	switch value := literal.Value.(type) {
	case *plan.Literal_I8Val:
		digits = signedIntegerLiteralDigits(int64(value.I8Val))
	case *plan.Literal_I16Val:
		digits = signedIntegerLiteralDigits(int64(value.I16Val))
	case *plan.Literal_I32Val:
		digits = signedIntegerLiteralDigits(int64(value.I32Val))
	case *plan.Literal_I64Val:
		digits = signedIntegerLiteralDigits(value.I64Val)
	case *plan.Literal_U8Val:
		digits = len(strconv.FormatUint(uint64(value.U8Val), 10))
	case *plan.Literal_U16Val:
		digits = len(strconv.FormatUint(uint64(value.U16Val), 10))
	case *plan.Literal_U32Val:
		digits = len(strconv.FormatUint(uint64(value.U32Val), 10))
	case *plan.Literal_U64Val:
		digits = len(strconv.FormatUint(value.U64Val, 10))
	default:
		return types.Type{}, false
	}

	oid := types.T_decimal64
	if digits > 18 {
		oid = types.T_decimal128
	}
	return types.New(oid, int32(digits), 0), true
}

func signedIntegerLiteralDigits(value int64) int {
	formatted := strconv.FormatInt(value, 10)
	if formatted[0] == '-' {
		return len(formatted) - 1
	}
	return len(formatted)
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
		// SET uses UINT64 storage. Numeric inference would erase its member
		// declaration before UNION can check the domains of the bound arms.
		if isSetPlanType(&resolved[i]) || !isNumericAssignmentTarget(resolved[i]) || merged[i].incompatible {
			continue
		}
		if typ, ok := numericTypeFromAstScan(merged[i], &resolved[i]); ok {
			resolved[i] = typ
		}
	}
	return resolved
}

const NameGroupConcat = "group_concat"
const NameMedian = "median"
const NameApproxPercentile = "approx_percentile"
const NamePercentileCont = "percentile_cont"
const NamePercentileDisc = "percentile_disc"
const NameVectorMatmul = "vector_matmul"
const NameQuantileExactWeighted = "quantileExactWeighted"
const NameEwmMean = "ewmmean"
const NameEwmVar = "ewmvar"
const NameEwmStd = "ewmstd"
const NameEwmCov = "ewmcov"
const NameEwmCorr = "ewmcorr"
const NameEwmHalfLifeTag = "halflife"

func (builder *QueryBuilder) bindNoRecursiveCte(
	ctx *BindContext,
	s *tree.Select,
	cteRef *CTERef,
	table string) (nodeID int32, err error) {
	subCtx := NewBindContext(builder, cteRef.declarationCtx)
	subCtx.cteName = table
	// The CTE body is bound at its use site. A snapshot on the enclosing
	// View/query must reach its catalog reads, not just the CTE scan itself.
	subCtx.snapshot = ctx.snapshot
	if cteRef.snapshot != nil {
		subCtx.snapshot = cteRef.snapshot
	}
	if targets := ctx.numericTableProjectionTypes[cteBodySelect(cteRef)]; len(targets) > 0 {
		subCtx.numericProjectionTypes = targets
	}
	subCtx.recordCteInBinding(table,
		CteBindState{
			cteBindType:   CteBindTypeNonRecur,
			cte:           cteRef,
			recScanNodeId: -1})
	subCtx.cteOwnerChain = &cteOwnerNode{cte: cteRef, next: subCtx.cteOwnerChain}
	cteRef.isRecursive = false

	func() {
		oldSnapshot := builder.compCtx.GetSnapshot()
		builder.compCtx.SetSnapshot(subCtx.snapshot)
		defer builder.compCtx.SetSnapshot(oldSnapshot)
		// A nested CTE must not inherit FOR UPDATE. Restore both binding
		// domains before leaving this phase, including catalog panics.
		savedIsForUpdate := builder.isForUpdate
		builder.isForUpdate = false
		defer func() { builder.isForUpdate = savedIsForUpdate }()
		nodeID, err = builder.bindSelect(s, subCtx, false)
	}()
	if err != nil {
		return
	}
	if subCtx.restoreViewMySQLSpecialTypes {
		nodeID, err = builder.appendMySQLSpecialTypeBoundary(
			nodeID, subCtx, subCtx.outputColumnProvenanceForBoundary())
		if err != nil {
			return
		}
	}

	if subCtx.hasSingleRow {
		ctx.hasSingleRow = true
	}

	cols := cteRef.ast.Name.Cols

	if len(cols) > 0 && (len(cols) != len(builder.qry.Nodes[nodeID].ProjectList) ||
		len(cols) != len(subCtx.headings)) {
		return 0, moerr.NewSyntaxErrorf(builder.GetContext(), "table %q has %d columns available but %d columns specified", table, len(builder.qry.Nodes[nodeID].ProjectList), len(cteRef.ast.Name.Cols))
	}

	for i, col := range cols {
		subCtx.setHeading(i, string(col), headingProvenance{})
	}

	if len(cteRef.occurrences) == 0 {
		builder.cteRefs = append(builder.cteRefs, cteRef)
	}
	types := make([]plan.Type, len(builder.qry.Nodes[nodeID].ProjectList))
	for i, expr := range builder.qry.Nodes[nodeID].ProjectList {
		types[i] = expr.Typ
	}
	cteRef.occurrences = append(cteRef.occurrences, cteOccurrence{
		rootID:            nodeID,
		rootTag:           subCtx.rootTag(),
		ctx:               subCtx,
		headings:          append([]string(nil), subCtx.headings...),
		headingProvenance: cloneHeadingProvenances(subCtx.headingProvenance),
		types:             types,
		isCorrelated:      subCtx.isCorrelated,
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
	bodyScope *BindContext,
	effectiveLimit *tree.Limit,
	enclosingClauses []*tree.Limit,
	effectiveOrderBy tree.OrderBy,
) (nodeID int32, outputCtx *BindContext, err error) {
	// Recursive binding wires and coerces existing feedback nodes.
	builder.stableCTERoots = nil
	builder.cteRecursiveBindingDepth++
	defer func() {
		builder.cteRecursiveBindingDepth--
		builder.stableCTERoots = nil
	}()
	if len(s.OrderBy) > 0 || len(effectiveOrderBy) > 0 {
		return 0, nil, moerr.NewParseError(builder.GetContext(), "not support ORDER BY in recursive cte")
	}
	if builder.isForUpdate {
		// The outer SELECT is FOR UPDATE but the recursive CTE body emits a
		// SINK_SCAN to the outer query. collectLockTargets does not follow
		// SourceStep, so the outer LOCK_OP would never reach the underlying
		// base tables -- the query would silently take no lock. Reject this
		// up front instead of letting the user think rows are locked.
		return 0, nil, moerr.NewNotSupported(builder.GetContext(), "SELECT ... FOR UPDATE on a recursive CTE")
	}
	//1. bind initial statement
	targets := ctx.numericTableProjectionTypes[cteBodySelect(cteRef)]
	initParent := cteRef.declarationCtx
	if bodyScope != nil {
		initParent = bodyScope
	}
	initCtx := NewBindContext(builder, initParent)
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
	initCtx.cteOwnerChain = &cteOwnerNode{cte: cteRef, next: initCtx.cteOwnerChain}
	initLastNodeID, err1 := builder.bindSelect(&tree.Select{Select: *left}, initCtx, false)
	if err1 != nil {
		err = err1
		return
	}

	//2. add Sink Node on top of initial statement
	initLastNodeID = appendSinkNodeWithTag(builder, initCtx, initLastNodeID, initCtx.sinkTag)
	builder.qry.Nodes[initLastNodeID].RecursiveCte = false

	projects := builder.qry.Nodes[builder.qry.Nodes[initLastNodeID].Children[0]].ProjectList
	// A recursive CTE may expose the anchor's ENUM/SET display contract only if
	// every recursive member preserves the same contract. Capture the anchor
	// before recursive-member coercion; a literal NULL is neutral, while an
	// ordinary string expression starts (and keeps) the column incompatible.
	recursiveOrderTypes := make([]*plan.Type, len(projects))
	recursiveOrderCompatible := make([]bool, len(projects))
	for colIdx := range projects {
		if colIdx < len(initCtx.projects) {
			recursiveOrderTypes[colIdx] = initCtx.mysqlSpecialOrderTypeForProject(int32(colIdx))
			recursiveOrderCompatible[colIdx] = recursiveOrderTypes[colIdx] != nil ||
				isNullLiteralExpr(initCtx.projects[colIdx])
		}
	}
	// recursive statement
	initSourceStep := builder.appendStep(initLastNodeID)
	recursiveSteps := make([]int32, len(stmts))
	recursiveNodeIDs := make([]int32, len(stmts))

	//3. bind recursive parts
	for i, r := range stmts {
		if err = builder.checkPlanningCanceled(); err != nil {
			return
		}
		memberParent := cteRef.declarationCtx
		if bodyScope != nil {
			memberParent = bodyScope
		}
		subCtx := NewBindContext(builder, memberParent)
		subCtx.cteName = table
		subCtx.sinkTag = initCtx.sinkTag
		if len(targets) > 0 {
			subCtx.numericProjectionTypes = targets
		}
		//3.0 add initial statement as table binding into the subCtx of recursive part
		err = builder.addBinding(initLastNodeID, *cteRef.ast.Name, subCtx, "")
		if err != nil {
			return
		}
		//3.1 add recursive cte Node
		recScanId := appendRecursiveScanNode(builder, subCtx, initSourceStep, subCtx.sinkTag)
		recursiveNodeIDs[i] = recScanId

		subCtx.recordCteInBinding(table,
			CteBindState{
				cteBindType:   CteBindTypeRecurStmt,
				cte:           cteRef,
				recScanNodeId: recScanId})
		subCtx.cteOwnerChain = &cteOwnerNode{cte: cteRef, next: subCtx.cteOwnerChain}

		var recursiveLastNodeID int32
		recursiveLastNodeID, err = builder.bindSelect(&tree.Select{Select: r}, subCtx, false)
		if err != nil {
			return
		}
		// Snapshot the recursive member before it is coerced to the anchor's
		// projection types. A cast inserted below must not be mistaken for proof
		// that an ordinary string member has the anchor's definition order.
		for colIdx := range projects {
			if !recursiveOrderCompatible[colIdx] || colIdx >= len(subCtx.projects) {
				recursiveOrderCompatible[colIdx] = false
				continue
			}
			memberType := subCtx.mysqlSpecialOrderTypeForProject(int32(colIdx))
			if memberType == nil {
				if !isNullLiteralExpr(subCtx.projects[colIdx]) {
					recursiveOrderCompatible[colIdx] = false
				}
				continue
			}
			if recursiveOrderTypes[colIdx] == nil {
				recursiveOrderTypes[colIdx] = memberType
			} else if !mysqlSpecialOrderTypesCompatible(recursiveOrderTypes[colIdx], memberType) {
				recursiveOrderCompatible[colIdx] = false
			}
		}

		//3.2 add Sink Node on the top of single recursive part
		recursiveLastNodeID = appendSinkNodeWithTag(builder, subCtx, recursiveLastNodeID, subCtx.sinkTag)
		builder.qry.Nodes[recursiveLastNodeID].RecursiveCte = true
		// Coerce every recursive member to the initial projection types.
		n := builder.qry.Nodes[builder.qry.Nodes[recursiveLastNodeID].Children[0]]
		if len(projects) != len(n.ProjectList) {
			return 0, nil, moerr.NewParseErrorf(builder.GetContext(), "recursive cte %s projection error", table)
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
			return 0, nil, moerr.NewSyntaxErrorf(builder.GetContext(), "table %q has %d columns available but %d columns specified", table, len(subCtx.headings), len(cols))
		}

		for i, col := range cols {
			subCtx.setHeading(i, string(col), headingProvenance{})
		}
		// Binding a member can publish other CTEs. Record this sink
		// only when it is appended, after those producers.
		recursiveSteps[i] = builder.appendStep(recursiveLastNodeID)
	}
	// Record every column explicitly, including incompatible columns as nil.
	// The nil entry is a suppression sentinel: without it, the final binding
	// would rediscover provenance from the anchor expression alone.
	for colIdx := range projects {
		if recursiveOrderCompatible[colIdx] && recursiveOrderTypes[colIdx] != nil {
			initCtx.setMySQLSpecialOrderType(int32(colIdx), recursiveOrderTypes[colIdx])
		} else {
			initCtx.setMySQLSpecialOrderType(int32(colIdx), nil)
		}
	}

	// union all statement
	offsetExpr, limitExpr, _, err := builder.bindLimit(initCtx, effectiveLimit, nil)
	if err != nil {
		return 0, nil, err
	}
	// A prepared NULL OFFSET means skip-nothing on every channel the
	// innermost clause feeds: the emission cover's saturation bound and
	// the composed pagination seeds, matching the enclosing-stage
	// normalization below. NULL COUNT still yields no rows, and an absent
	// COUNT stays unbounded.
	if offsetExpr != nil && (offsetExpr.GetLit() == nil || offsetExpr.GetLit().Isnull) {
		zero := MakePlan2Uint64ConstExprWithType(0)
		if offsetExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce",
			[]*Expr{DeepCopyExpr(offsetExpr), zero}); err != nil {
			return 0, nil, err
		}
	}
	if offsetExpr != nil {
		// The emission cover copies LIMIT three times and OFFSET once, while the
		// result consumer owns OFFSET. Give each volatile expression a distinct
		// immutable memo identity so every copy reuses one evaluation per execution.
		for _, paginationExpr := range []*Expr{limitExpr, offsetExpr} {
			if paginationExpr == nil || !containsVolatileFunction(paginationExpr) || paginationExpr.AuxId < 0 {
				continue
			}
			memoID, memoErr := NewLimitBinder(builder, initCtx, true).allocateVolatileExprMemoID()
			if memoErr != nil {
				return 0, nil, memoErr
			}
			paginationExpr.AuxId = memoID
		}
	}

	//4. add CTE Scan Node
	recursiveNotNullable := builder.deriveRecursiveCTENullability(
		projects,
		initLastNodeID,
		recursiveSteps,
		recursiveNodeIDs,
	)
	nodeID = appendCTEScanNode(builder, ctx, initSourceStep, initCtx.sinkTag)
	if builder.recursiveCTEOwners == nil {
		builder.recursiveCTEOwners = make(map[int32]*CTERef)
	}
	builder.recursiveCTEOwners[nodeID] = cteRef
	builder.qry.Nodes[nodeID].RecursiveUnionDistinct = distinct
	builder.qry.Nodes[nodeID].RecursiveDedupKey, err = builder.recursiveDedupKeys(cteRef, distinct, len(projects))
	if err != nil {
		return 0, nil, err
	}
	setMaterializedProjectionNullability(builder.qry.Nodes[nodeID], recursiveNotNullable)
	builder.qry.Nodes[nodeID].Limit, err = recursiveCTEPrefixLimit(builder.GetContext(), limitExpr, offsetExpr)
	if err != nil {
		return 0, nil, err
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
	initCtx.clearOutputColumnProvenance()
	// Recursive result fields are nullable for DEFAULT, even when the
	// executor can prove that the seed and recursive steps never emit NULL.
	for i := range initCtx.outputColumnProvenance {
		initCtx.outputColumnProvenance[i] = OutputColumnProvenance{State: ProvenanceNone, DefaultFuncField: defaultFuncNullableField}
	}
	err = builder.addBinding(initLastNodeID, *cteRef.ast.Name, ctx, "")
	if err != nil {
		return
	}
	//5.1 add Sink Scan Node as the scan node of the recursive cte
	sourceStep := builder.appendStep(unionAllLastNodeID)
	nodeID = appendSinkScanNodeWithTag(builder, ctx, sourceStep, initCtx.sinkTag)
	// Pagination applies only on this non-feedback consumer; skipped rows
	// still reach the recursive member through the shared sink.
	// Every enclosing wrapper of the union's own block is one pagination
	// stage of the same query expression: compose the stages page by page
	// from the inside out, so each stage keeps its own offset and count
	// while the emission cover still bounds the recursion.
	if len(enclosingClauses) == 0 {
		// The recursion's own clause already saturates the emission cover;
		// the non-feedback output keeps the plain skip and the cover-bounded
		// stream, so explicit output limits must not reenter the bound.
		builder.qry.Nodes[nodeID].Offset = offsetExpr
		builder.qry.Nodes[nodeID].Limit = nil
		return nodeID, initCtx, nil
	}
	// Compose the pagination stages over an exact signed scale-zero decimal
	// carrier. MO's uint64 subtraction raises a typed out-of-range error on
	// underflow while the lazily guarded case form duplicates the prior
	// width per stage, so each channel references its growing prior
	// coordinate exactly once here: the floored width subtract and the
	// clamped start add operate on exact width-fixed decimal128 (never
	// floats), and both coordinates convert back exactly - already
	// clamped into the uint64 range - at the sink boundary.
	decimalTyp := types.T_decimal128.ToType()
	decPlanType := makePlan2Type(&decimalTyp)
	widen := func(e *Expr) (*Expr, error) {
		if e == nil {
			return nil, nil
		}
		return makePlan2CastExpr(builder.GetContext(), e, decPlanType)
	}
	decZero, zerr := widen(MakePlan2Uint64ConstExprWithType(0))
	if zerr != nil {
		return 0, nil, zerr
	}
	decMax, merr := widen(MakePlan2Uint64ConstExprWithType(math.MaxUint64))
	if merr != nil {
		return 0, nil, merr
	}
	startCarrier, oerr := widen(offsetExpr)
	if oerr != nil {
		return 0, nil, oerr
	}
	widthCarrier, werr := widen(limitExpr)
	if werr != nil {
		return 0, nil, werr
	}
	for _, stage := range enclosingClauses {
		stageOffset, stageLimit, _, serr := builder.bindLimit(ctx, stage, nil)
		if serr != nil {
			return 0, nil, serr
		}
		// A prepared NULL OFFSET means skip-nothing (coalesced to zero); a
		// prepared NULL COUNT keeps yielding empty rows and an absent COUNT
		// stays unbounded - only the offset is normalized here.
		if stageOffset != nil && (stageOffset.GetLit() == nil || stageOffset.GetLit().Isnull) {
			zero := MakePlan2Uint64ConstExprWithType(0)
			co, cerr := BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce",
				[]*Expr{DeepCopyExpr(stageOffset), zero})
			if cerr != nil {
				return 0, nil, cerr
			}
			stageOffset = co
		}
		skipDec, serr2 := widen(stageOffset)
		if serr2 != nil {
			return 0, nil, serr2
		}
		if skipDec != nil && startCarrier != nil {
			sum, aerr := BindFuncExprImplByPlanExpr(builder.GetContext(), "+",
				[]*Expr{startCarrier, skipDec})
			if aerr != nil {
				return 0, nil, aerr
			}
			if startCarrier, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "least",
				[]*Expr{sum, DeepCopyExpr(decMax)}); err != nil {
				return 0, nil, err
			}
		} else if skipDec != nil && startCarrier == nil {
			startCarrier = skipDec
		}
		if skipDec != nil && widthCarrier != nil {
			diff, derr2 := BindFuncExprImplByPlanExpr(builder.GetContext(), "-",
				[]*Expr{widthCarrier, skipDec})
			if derr2 != nil {
				return 0, nil, derr2
			}
			// Eager and exact: the carrier ranges within [-MaxUint64, MaxUint64],
			// so the floored subtract can afford one reference per stage and the
			// serialized tree stays linear in the number of admitted stages.
			if widthCarrier, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "greatest",
				[]*Expr{diff, DeepCopyExpr(decZero)}); err != nil {
				return 0, nil, err
			}
		}
		if stageLimit != nil {
			countDec, cerr2 := widen(stageLimit)
			if cerr2 != nil {
				return 0, nil, cerr2
			}
			if widthCarrier == nil {
				widthCarrier = countDec
			} else {
				negCount, nerr := BindFuncExprImplByPlanExpr(builder.GetContext(), "<",
					[]*Expr{DeepCopyExpr(countDec), DeepCopyExpr(decZero)})
				if nerr != nil {
					return 0, nil, nerr
				}
				intersected, ierr := BindFuncExprImplByPlanExpr(builder.GetContext(), "least",
					[]*Expr{widthCarrier, DeepCopyExpr(countDec)})
				if ierr != nil {
					return 0, nil, ierr
				}
				if widthCarrier, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case",
					[]*Expr{negCount, DeepCopyExpr(decZero), intersected}); err != nil {
					return 0, nil, err
				}
			}
		}
	}
	// Exact conversion at the consumer boundary: both carriers are already
	// clamped inside the uint64 range, so the casts are exact and never
	// approximate.
	u64Typ := types.T_uint64.ToType()
	u64PlanType := makePlan2Type(&u64Typ)
	if startCarrier != nil {
		if builder.qry.Nodes[nodeID].Offset, err = makePlan2CastExpr(builder.GetContext(), startCarrier, u64PlanType); err != nil {
			return 0, nil, err
		}
	}
	if widthCarrier != nil {
		if builder.qry.Nodes[nodeID].Limit, err = makePlan2CastExpr(builder.GetContext(), widthCarrier, u64PlanType); err != nil {
			return 0, nil, err
		}
	}
	outputCtx = initCtx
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

// bindingRecurQueryBlock reports whether the current context owns the
// recursive query block itself. Nested SELECT contexts inherit the recursive
// CTE state, but own an independent query block.
func (bc *BindContext) bindingRecurQueryBlock() bool {
	return bc.bindingRecurStmt() &&
		bc.queryBlockOwner == bc.cteState.recursiveRefQueryBlock
}

// bodyWithDeclaresName reports whether the body select's own WITH declares a
// CTE of the given spelling: such a declaration lexically shadows the outer
// CTE for every later reference in the body, so the union inspection cannot
// count those references as the outer name's self-reference.
func bodyWithDeclaresName(s *tree.Select, name string) bool {
	// Recursion classification must observe the UNION member's whole lexical
	// chain: a body can sit behind several parenthesized wrappers, and any of
	// them may carry its own WITH whose declarations shadow the inspected
	// name (an inner same-name CTE is then an ordinary shadowing declaration,
	// not a recursive self-reference). Walk the nested chain instead of
	// consulting only the first WITH-bearing select.
	for s != nil {
		if s.With != nil {
			for _, c := range s.With.CTEs {
				if c != nil && c.Name != nil && string(c.Name.Alias) == name {
					return true
				}
			}
		}
		switch stmt := s.Select.(type) {
		case *tree.ParenSelect:
			if stmt.Select == nil {
				return false
			}
			s = stmt.Select
		case *tree.Select:
			if stmt.Select == nil {
				return false
			}
			s = stmt
		default:
			return false
		}
	}
	return false
}

// selectTreePreservingWith peels parenthesized wrappers like getSelectTree but
// stops at the first node carrying its own WITH clause, so an inner WITH that
// sits behind intermediate wrappers still reaches bindSelect with its whole
// lexical scope.
func selectTreePreservingWith(s *tree.Select) *tree.Select {
	for s != nil {
		if s.With != nil {
			return s
		}
		switch stmt := s.Select.(type) {
		case *tree.ParenSelect:
			if stmt.Select == nil {
				return s
			}
			s = stmt.Select
		case *tree.Select:
			if stmt.Select == nil {
				return s
			}
			s = stmt
		default:
			return s
		}
	}
	return nil
}

// ordinaryPaginationWrap rewrites an ordinary CTE body whose parenthesized
// query expression carries enclosing OFFSET/LIMIT/ORDER BY stages into the
// equivalent derived-table nest. Each stage's clauses move to the wrapped
// select that consumes the inner result, so the stages compose inside out on
// single-clause selects that the existing binder and pager already validate;
// no stage is overwritten, skipped or reordered, and any WITH stays with the
// select it belongs to (a WITH-bearing level is never wrapped).
// registerSyntheticPages marks the wrap's generated page selects by pointer
// identity for the duration of one body bind: the star expansion then carries
// the sole derived binding's columns by ordinal, and never a user-authored
// star or an unrelated select.
func (builder *QueryBuilder) registerSyntheticPages(pages []*tree.Select) func() {
	if len(pages) == 0 {
		return func() {}
	}
	if builder.syntheticPageClauses == nil {
		builder.syntheticPageClauses = make(map[*tree.SelectClause]bool, len(pages))
	}
	// The window's ordinal keys: entries created while this page binds must
	// leave with it on success or error, so snapshot what already exists -
	// an enclosing page's live entries stay untouched and compose.
	priorOrdinals := make(map[*tree.UnresolvedName]struct{}, len(builder.syntheticStarOrdinals))
	for key := range builder.syntheticStarOrdinals {
		priorOrdinals[key] = struct{}{}
	}
	for _, node := range pages {
		if pageClause, isClause := node.Select.(*tree.SelectClause); isClause {
			builder.syntheticPageClauses[pageClause] = true
		}
	}
	return func() {
		for key := range builder.syntheticStarOrdinals {
			if _, preexisting := priorOrdinals[key]; !preexisting {
				delete(builder.syntheticStarOrdinals, key)
			}
		}
		for _, node := range pages {
			if pageClause, isClause := node.Select.(*tree.SelectClause); isClause {
				delete(builder.syntheticPageClauses, pageClause)
			}
		}
	}
}

// The binder unfolds ordinary joins in left-to-right source order.
// USING/NATURAL instead synthesize merged slots (and can reorder
// them), so both nested heading capture and outer star expansion
// must reject those shapes rather than concatenate partial inputs.
func walkUnmergedStarSources(te tree.TableExpr, visit func(tree.TableExpr) bool) bool {
	switch tbl := te.(type) {
	case *tree.JoinTableExpr:
		if tbl.Right == nil {
			return walkUnmergedStarSources(tbl.Left, visit)
		}
		switch tbl.JoinType {
		case "", tree.JOIN_TYPE_INNER, tree.JOIN_TYPE_CROSS, tree.JOIN_TYPE_STRAIGHT,
			tree.JOIN_TYPE_LEFT, tree.JOIN_TYPE_RIGHT, tree.JOIN_TYPE_FULL:
		default:
			return false
		}
		if tbl.Cond != nil {
			if _, on := tbl.Cond.(*tree.OnJoinCond); !on {
				return false
			}
		}
		return walkUnmergedStarSources(tbl.Left, visit) && walkUnmergedStarSources(tbl.Right, visit)
	case *tree.ParenTableExpr:
		return walkUnmergedStarSources(tbl.Expr, visit)
	case *tree.AliasedTableExpr:
		if pageTableFunctionSource(tbl.Expr) != nil {
			return visit(te)
		}
		switch source := tbl.Expr.(type) {
		case *tree.TableName, *tree.Select, *tree.Subquery:
			return visit(te)
		case *tree.ParenTableExpr:
			if tbl.As.Alias == "" {
				return walkUnmergedStarSources(source.Expr, visit)
			}
			if _, derived := source.Expr.(*tree.Select); derived {
				return visit(te)
			}
		case *tree.JoinTableExpr:
			return tbl.As.Alias == "" && walkUnmergedStarSources(source, visit)
		}
	case *tree.TableName, *tree.Select, *tree.Subquery, *tree.TableFunction:
		return visit(te)
	}
	return false
}

// findQualifiedPageStarSource follows FROM wrappers and joins, but never
// looks through an effective alias into its hidden sources. A qualified
// star unfolds only this binding, not the join's merged bare-star output.
func findQualifiedPageStarSource(tables tree.TableExprs, qualifier string) tree.TableExpr {
	if qualifier == "" {
		return nil
	}
	var found tree.TableExpr
	ambiguous := false
	add := func(te tree.TableExpr, name string) {
		if name != qualifier {
			return
		}
		if found != nil {
			ambiguous = true
			return
		}
		found = te
	}
	var visit func(tree.TableExpr)
	visit = func(te tree.TableExpr) {
		switch tbl := te.(type) {
		case *tree.AliasedTableExpr:
			if tbl.As.Alias != "" {
				add(tbl, string(tbl.As.Alias))
				return
			}
			switch inner := tbl.Expr.(type) {
			case *tree.TableName:
				add(tbl, string(inner.ObjectName))
			case *tree.JoinTableExpr, *tree.ParenTableExpr:
				visit(tbl.Expr)
			}
		case *tree.TableName:
			add(tbl, string(tbl.ObjectName))
		case *tree.JoinTableExpr:
			visit(tbl.Left)
			visit(tbl.Right)
		case *tree.ParenTableExpr:
			visit(tbl.Expr)
		}
	}
	for _, te := range tables {
		visit(te)
	}
	if ambiguous {
		return nil
	}
	return found
}

// cteDeclarationOutputNames derives the authored output names without
// planning the CTE body. The explicit column list wins; otherwise stars
// follow their actual bound source in the declaration's lexical scope,
// including earlier CTEs and snapshot-aware physical catalog columns.
// An unproved CTE must never fall through to a same-name physical table.
func (builder *QueryBuilder) cteDeclarationOutputNames(ref *CTERef, useCtx *BindContext) []string {
	return builder.cteScopedOutputNames(ref, useCtx, make(map[*tree.CTE]bool))
}

func valuesOutputNames(rows []tree.Exprs) []string {
	if len(rows) == 0 || len(rows[0]) == 0 {
		return nil
	}
	width := len(rows[0])
	for _, row := range rows[1:] {
		if len(row) != width {
			return nil
		}
	}
	names := make([]string, width)
	for i := range names {
		names[i] = fmt.Sprintf("column_%d", i)
	}
	return names
}

func directValuesOutputNames(stmt tree.SelectStatement, cteCols tree.IdentifierList) ([]string, bool) {
	for {
		switch n := stmt.(type) {
		case *tree.Select:
			stmt = n.Select
		case *tree.ParenSelect:
			if n.Select == nil {
				return nil, false
			}
			stmt = n.Select
		case *tree.ValuesStatement:
			return applyCTEColumnList(valuesOutputNames(n.Rows), cteCols, false), true
		case *tree.ValuesClause:
			return applyCTEColumnList(valuesOutputNames(n.Rows), cteCols, false), true
		default:
			return nil, false
		}
	}
}

func applyCTEColumnList(names []string, cteCols tree.IdentifierList, lowercase bool) []string {
	if len(cteCols) != 0 && len(cteCols) != len(names) {
		return nil
	}
	return applyDerivedAliasColumns(names, cteCols, lowercase)
}

func applyDerivedAliasColumns(names []string, aliasCols tree.IdentifierList, lowercase bool) []string {
	if len(aliasCols) == 0 {
		return names
	}
	if len(aliasCols) > len(names) {
		return nil
	}
	renamed := slices.Clone(names)
	for i, col := range aliasCols {
		name := string(col)
		if lowercase {
			name = strings.ToLower(name)
		}
		renamed[i] = name
	}
	return renamed
}

// visibleStarColumns mirrors appendBindingStar's name filter after alias
// renaming. Keep the original positions for target and type lookups, and
// keep the full input headings available to explicit column references.
func visibleStarColumns(names []string) iter.Seq2[int, string] {
	return func(yield func(int, string) bool) {
		for pos, name := range names {
			if catalog.ContainExternalHidenCol(strings.ToLower(name)) {
				continue
			}
			if !yield(pos, name) {
				return
			}
		}
	}
}

func (builder *QueryBuilder) cteScopedOutputNames(ref *CTERef, useCtx *BindContext, visiting map[*tree.CTE]bool) []string {
	if ref == nil || ref.ast == nil || ref.ast.Name == nil {
		return nil
	}
	if names, values := directValuesOutputNames(ref.ast.Stmt, ref.ast.Name.Cols); values {
		return names
	}
	if len(ref.ast.Name.Cols) > 0 {
		cols := make([]string, 0, len(ref.ast.Name.Cols))
		for _, c := range ref.ast.Name.Cols {
			cols = append(cols, string(c))
		}
		return cols
	}
	if visiting[ref.ast] {
		return nil
	}
	visiting[ref.ast] = true
	defer delete(visiting, ref.ast)
	// Same declaration parent, use-site snapshot, per-CTE snapshot override,
	// and masking owner as bindNoRecursiveCte; no live planner bindings are
	// installed or mutated. A nil scope is an AST-only proof.
	var scope *BindContext
	if useCtx != nil && ref.declarationCtx != nil {
		scope = NewBindContext(nil, ref.declarationCtx)
		scope.snapshot = useCtx.snapshot
		if ref.snapshot != nil {
			scope.snapshot = ref.snapshot
		}
		scope.recordCteInBinding(string(ref.ast.Name.Alias), CteBindState{
			cte: ref, cteBindType: CteBindTypeNonRecur, recScanNodeId: -1,
		})
		scope.cteOwnerChain = &cteOwnerNode{cte: ref, next: scope.cteOwnerChain}
	}
	var headings func(tree.SelectStatement, *BindContext) []string
	var leafHeadings func(tree.TableExpr, *BindContext) []string
	leafHeadings = func(leaf tree.TableExpr, scope *BindContext) []string {
		for leaf != nil {
			switch t := leaf.(type) {
			case *tree.AliasedTableExpr:
				if tf := pageTableFunctionSource(t.Expr); tf != nil {
					return builder.pageTableFunctionAliasNames(tf, t.As.Cols)
				}
				if len(t.As.Cols) > 0 {
					cols := make([]string, 0, len(t.As.Cols))
					for _, c := range t.As.Cols {
						if c == "" {
							return nil
						}
						cols = append(cols, string(c))
					}
					if inner := leafHeadings(t.Expr, scope); inner != nil {
						return applyDerivedAliasColumns(inner, t.As.Cols, false)
					}
					return cols
				}
				leaf = t.Expr
			case *tree.ParenTableExpr:
				leaf = t.Expr
			case *tree.Select:
				return headings(t, scope)
			case *tree.Subquery:
				if t.Select != nil {
					return headings(t.Select, scope)
				}
				return nil
			case *tree.TableFunction:
				return builder.tableFunctionOutputNames(t)
			case *tree.TableName:
				if scope == nil {
					return nil
				}
				if t.SchemaName == "" {
					if source := scope.findCTE(string(t.ObjectName)); source != nil {
						return builder.cteScopedOutputNames(source, scope, visiting)
					}
				}
				return builder.catalogRelationColumns(scope, t)
			default:
				return nil
			}
		}
		return nil
	}
	headings = func(stmt tree.SelectStatement, scope *BindContext) []string {
		switch n := stmt.(type) {
		case *tree.ParenSelect:
			if n.Select == nil {
				return nil
			}
			return headings(n.Select, scope)
		case *tree.Select:
			if n.Select == nil {
				return nil
			}
			if n.With != nil && scope != nil {
				// Private frame using the normal declaration preprocessing:
				// a local WITH shadows an outer CTE or physical table, and
				// local members see only declarations admitted by the binder.
				nested := NewBindContext(nil, scope)
				if err := builder.preprocessCte(n, nested); err != nil {
					return nil
				}
				scope = nested
			}
			return headings(n.Select, scope)
		case *tree.ValuesStatement:
			return valuesOutputNames(n.Rows)
		case *tree.ValuesClause:
			return valuesOutputNames(n.Rows)
		case *tree.UnionClause:
			return headings(n.Left, scope)
		case *tree.SelectClause:
			if n == nil {
				return nil
			}
			var out []string
			for i := range n.Exprs {
				if _, bare := n.Exprs[i].Expr.(tree.UnqualifiedStar); bare {
					if n.From == nil {
						return nil
					}
					// BindContext.unfoldStar enumerates unmerged join leaves
					// left-to-right. Prove each AST-derived input completely
					// before returning any outward headings; named leaves
					// use the declaration-scoped resolver above.
					for _, table := range n.From.Tables {
						if !walkUnmergedStarSources(table, func(leaf tree.TableExpr) bool {
							names := leafHeadings(leaf, scope)
							if len(names) == 0 {
								return false
							}
							for _, name := range visibleStarColumns(names) {
								out = append(out, name)
							}
							return true
						}) {
							return nil
						}
					}
					continue
				}
				if n.Exprs[i].As != nil && n.Exprs[i].As.Compare() != "" {
					out = append(out, n.Exprs[i].As.Compare())
					continue
				}
				if un, isUn := n.Exprs[i].Expr.(*tree.UnresolvedName); isUn && !un.Star && un.NumParts >= 1 && un.CStrParts[0] != nil {
					out = append(out, un.ColName())
					continue
				}
				// A qualified star is not the join's bare star. Prove only
				// the matched input, preserving its authored slot position.
				if un, ok := n.Exprs[i].Expr.(*tree.UnresolvedName); ok && un.Star && un.NumParts >= 1 && un.CStrParts[0] != nil && n.From != nil {
					names := leafHeadings(findQualifiedPageStarSource(n.From.Tables, un.ColName()), scope)
					if len(names) == 0 {
						return nil
					}
					for _, name := range visibleStarColumns(names) {
						out = append(out, name)
					}
					continue
				}
				return nil
			}
			// A proved star may contribute no visible columns. Only an
			// empty projection as a whole has no usable heading.
			if len(out) == 0 {
				return nil
			}
			return out
		}
		return nil
	}
	return headings(ref.ast.Stmt, scope)
}

// catalogRelationColumns returns the names a terminal FROM source can expose
// for the column ownership proof. A QUERY subscription has cataloged output
// names but no physical relation. Physical sources exclude hidden and helper
// columns, matching the projection a plain bind would expose.
func (builder *QueryBuilder) catalogRelationColumns(ctx *BindContext, tn *tree.TableName) []string {
	if tn == nil || builder.compCtx == nil {
		return nil
	}
	if isPlaceholderTableName(string(tn.SchemaName), string(tn.ObjectName)) {
		// The same nonphysical classification buildTable applies before any
		// probing: value-only placeholders are never speculatively looked up.
		return nil
	}
	schema := string(tn.SchemaName)
	if schema == "" {
		// The EFFECTIVE namespace, never the session-global default: inside a
		// published view's sub-bind this carries the routed default database
		// (the same context field buildTable's sub-context installs), so the
		// lookup rides the same subscription routing the real FROM's bind uses
		// instead of resolving the subscriber's own catalog.
		schema = ctx.defaultDatabase
	}
	// Resolve exactly as the terminal's real FROM bind resolves: the
	// EFFECTIVE BindContext snapshot (never a session-global one), the
	// table's own AT-timestamp hint through the same ResolveTsHint, and
	// the named-snapshot scope gate the bind enforces. Any hint or scope
	// failure contributes NOTHING - this proof never bypasses a visibility
	// error, the real binder stays the sole place that surfaces it.
	snapshot := ctx.snapshot
	explicitNamedSnapshot := false
	if tn.AtTsExpr != nil {
		if tn.IcebergRef != nil {
			return nil
		}
		hintSnapshot, err := builder.ResolveTsHint(tn.AtTsExpr)
		if err != nil {
			return nil
		}
		snapshot = hintSnapshot
		explicitNamedSnapshot = tn.AtTsExpr.Type == tree.ATTIMESTAMPSNAPSHOT
	}
	table := string(tn.ObjectName)
	_, tableDef, err := builder.compCtx.Resolve(schema, table, snapshot, nil)
	if err != nil {
		return nil
	}
	if tableDef == nil {
		if snapshot != nil || tn.AtTsExpr != nil || tn.IcebergRef != nil ||
			ctx.publishedViewSource != nil || builder.queryPublication != nil || builder.isForUpdate {
			return nil
		}
		if schema == "" {
			if builder.GetContext().Value(viewSchemaContextKey{}) != nil {
				return nil
			}
			schema = builder.compCtx.DefaultDatabase()
		}
		sub, err := builder.compCtx.GetSubscriptionMeta(schema, nil)
		if err != nil || sub == nil || sub.QueryDefinition == "" {
			return nil
		}
		// Only the frozen public headings are relevant here. The real FROM
		// bind still validates the definition and records authorization.
		columns, err := queryPublicationColumns(builder.compCtx, sub, table, ctx.lower)
		if err != nil {
			return nil
		}
		names := make([]string, len(columns))
		for i, column := range columns {
			names[i] = column.Name
		}
		return names
	}
	if explicitNamedSnapshot {
		if err := ValidateSnapshotScope(snapshot, schema, table, tableDef.DbId, SnapshotTableID(tableDef)); err != nil {
			return nil
		}
	}
	tenantClusterTable := false
	if tableDef.TableType == catalog.SystemClusterRel {
		accountID, err := builder.compCtx.GetAccountId()
		if err != nil {
			return nil
		}
		tenantClusterTable = accountID != catalog.System_Account
	}
	cols := make([]string, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col == nil || col.Hidden || col.Name == "" ||
			catalog.ContainExternalHidenCol(col.Name) ||
			catalog.IsForeignQueryCol(col.Name, col.ColId) ||
			catalog.IsKafkaHiddenCol(col.Name, col.ColId) ||
			catalog.IsExternalErrorCol(col.Name, col.ColId) ||
			(tenantClusterTable && util.IsClusterTableAttribute(col.Name)) {
			continue
		}
		cols = append(cols, string(col.Name))
	}
	return cols
}

func ordinaryPaginationWrap(builder *QueryBuilder, s *tree.Select, captureOrigins bool, exportOwner *tree.Select, root *tree.Select, catalogOutputs func(tn *tree.TableName) []string, enclosing ...*tree.Select) (*tree.Select, []*tree.Select, map[*tree.SelectClause]*tree.SelectClause, bool) {
	if s == nil {
		return nil, nil, nil, false
	}
	// The CTE body AST is owned by the declaration (cteRef.ast.Stmt) and can
	// be bound repeatedly - by rebinds, prepared replans or persisted-view
	// regeneration capture - so this traversal reads the authored root and
	// never clears clauses in place. A WITH on the consuming root stays the
	// root's own scope (the cur != s guard below), a declined rewrite never
	// copies anything, and the only copy is a bounded select-level clone of
	// an inner WITH-bearing level made after the rewrite is confirmed.
	type pageStage struct {
		limit   *tree.Limit
		orderBy tree.OrderBy
		with    *tree.With
	}
	var pages []*tree.Select
	var stages []pageStage
	withStopped := false
	var withLevel *tree.Select
	var stageWith *tree.With
	var clauseMemo map[*tree.SelectClause]*tree.SelectClause
	// An inner wrapper's WITH owns that level's lexical region: its own trailing
	// clauses are captured as the page wrapping that whole level and cleared
	// from the node, so the WITH keeps owning its scope while the enclosing
	// stages still apply inside out instead of leaking into bindSelect's
	// flattening (which rejects the combined clause sets).
	collectInnerWithStage := func(cur *tree.Select) {
		stages = append(stages, pageStage{limit: cur.Limit, orderBy: cur.OrderBy, with: cur.With})
		withLevel = cur
		withStopped = true
	}
	// The enclosing wrappers the caller peeled before the WITH-bearing
	// region are the outermost authored pages. They are recorded outermost
	// first, so the reverse synthesis pass applies the nearest enclosing
	// page before the outermost one; the WITH itself is hosted lower down,
	// inside the composition, at the boundary this function computes. A
	// wrapper reaching this helper with
	// any non-page clause set - a window, a rank, a lock, a different export action
	// or a perform marker - was never recorded and still declines here.
	for _, node := range enclosing {
		if node == nil || node.DeprecatedInto || node.IsPerform ||
			node.RankOption != nil || node.TimeWindow != nil || node.SelectLockInfo != nil {
			return nil, nil, nil, false
		}
		// The routed root is the one authored position an assignment or an
		// export may own while still peeling to the WITH-bearing region:
		// the executor performs them from the original routed statement.
		// Any other wrapper owning them, or a foreign export owner, keeps
		// the plain binder's complete rejection.
		rootAuthored := node == root
		if node.Ep != nil &&
			!((exportOwner != nil && exportOwner.Ep == node.Ep) || (rootAuthored && exportOwner == nil)) {
			return nil, nil, nil, false
		}
		if !rootAuthored && node.IntoVars != nil {
			return nil, nil, nil, false
		}
		stages = append(stages, pageStage{limit: node.Limit, orderBy: node.OrderBy, with: node.With})
	}
	cur := s
	for {
		paren, ok := cur.Select.(*tree.ParenSelect)
		if !ok || paren.Select == nil {
			// The terminal select binds as the composed body: its ordinary
			// window/rank/lock clauses stay with it on the plain binder.
			// Its authored INTO family, though, is exactly the nested-owner
			// case - a clause authored inside the parenthesized body itself
			// - and must decline instead of being silently absorbed into
			// the composition: the routed-root exemption above never
			// reaches a terminal child, so the nested INTO/OUTFILE keeps
			// the plain binder's duplicate-owner rejection.
			if cur != root && (cur.IntoVars != nil || cur.Ep != nil) {
				return nil, nil, nil, false
			}
			break
		}
		rootAuthored := cur == root
		epUnauthorized := cur.Ep != nil && ((!rootAuthored && (exportOwner == nil || exportOwner.Ep == nil || cur.Ep != exportOwner.Ep)) ||
			(rootAuthored && exportOwner != nil && exportOwner.Ep != nil && cur.Ep != exportOwner.Ep))
		if cur.RankOption != nil || cur.TimeWindow != nil ||
			cur.SelectLockInfo != nil || epUnauthorized || (!rootAuthored && cur.IntoVars != nil) {
			// A wrapper carrying BY RANK or an interval window keeps the whole
			// expression on the normal binder: its single-clause semantics and
			// typed error behavior are already correct there. A wrapper whose
			// authored state the reconstruction would discard - a lock, an
			// export (INTO) or variable targets - stays whole for the same
			// reason: nothing may silently strip an authored clause there.
			// The composed ROOT is the one authored position those clauses
			// may ride: the frontend executor performs the authored
			// assignment and export from the original routed statement, so
			// only the page reconstruction happens here while non-root and
			// owner-mismatched INTO/OUTFILE clauses stay rejected above.
			return nil, nil, nil, false
		}
		if cur.With != nil && cur != s {
			collectInnerWithStage(cur)
			break
		}
		stages = append(stages, pageStage{limit: cur.Limit, orderBy: cur.OrderBy, with: cur.With})
		cur = paren.Select
	}
	nonEmpty := 0
	for _, st := range stages {
		if st.limit != nil || len(st.orderBy) > 0 {
			nonEmpty++
		}
	}
	if nonEmpty == 0 {
		return nil, nil, nil, false
	}
	singlePage := nonEmpty == 1 && !withStopped && cur.Limit == nil && len(cur.OrderBy) == 0
	if singlePage {
		// One enclosing page over a plain, clause-free innermost select keeps
		// the native flattened binding: the inner projection never passes
		// through a synthetic star, so an explicit CTE column list still
		// renames duplicate inner headings by position, and a single stage
		// applied on one flattened select stays one legal clause set.
		// An ORDER subquery may cross a WITH on the path to the terminal
		// select. Check capture before choosing the flattened binding.
		hasOrderSubquery := slices.ContainsFunc(stages, func(stage pageStage) bool {
			return slices.ContainsFunc(stage.orderBy, func(order *tree.Order) bool {
				return order != nil && valueExprContainsSubquery(order.Expr)
			})
		})
		if !hasOrderSubquery {
			return nil, nil, nil, false
		}
	}
	if withLevel != nil {
		content, withClauseMemo := cloneTreeSelectCorrespondence(withLevel, captureOrigins)
		if content == nil {
			return nil, nil, nil, false
		}
		clauseMemo = withClauseMemo
		// The inner WITH-bearing level's own page moves out of the content:
		// clear it on the copy alone so the authored declaration keeps its
		// clauses for every later reader (rebinds, prepared replans and
		// persisted-view regeneration). Its WITH owns exactly that page's
		// lexical region: the generated node which receives this level's
		// clauses binds the WITH through the normal preprocessCte and the
		// ordinary binder, so the moved ORDER BY and its expressions resolve
		// in the scope that authored them, while the copied content below
		// only binds as that page's input.
		if withLevel.Limit != nil || len(withLevel.OrderBy) > 0 {
			// This level owns a local page that carries its clauses, so its
			// WITH moves with them. An unpaged WITH-bearing level keeps the
			// declaration on its unchanged authored owner: nothing skips it.
			stageWith = content.With
			content.Limit, content.OrderBy, content.With = nil, nil, nil
		}
		cur = content
	}
	inner := cur
	// A terminal select owns its authored WITH directly. Keep that declaration
	// on the subject instead of creating a second synthetic owner around it.
	withHosted := inner == s && s.With != nil
	// adoptAuthoredPageClauses applies one pagination stage's ORDER BY (and
	// its LIMIT) directly onto a clone of a pure, clause-free paren subject
	// chain. A stage's ORDER BY is authored beside the subject, so its bare
	// column references lexically belong to the subject's own FROM/WITH
	// scope: wrapping the subject in a synthetic star page derives that
	// scope away, and an unprojected sort name then falls through to an
	// enclosing query - silently choosing by the outer column - or fails to
	// resolve outright. Adopting the clauses onto the cloned chain's
	// terminal select keeps the authored binding exactly like the inner
	// spelling. A WITH declaration carried anywhere on the subject chain
	// stays attached to its authored position in the clone - an
	// inner-WITH subject keeps composing with its own scope while any
	// clause-bearing subject still takes the ordinary derived-page wrap
	// below - and truly correlated references, aliases, qualified names and
	// ordinals keep their existing resolution. No hidden output columns are
	// introduced: the subject's projection stays precisely what it authored.
	// trimPages marks the projection-trim pages this wrap composes so a
	// later stage's adoption never re-exposes the stage-local carried sort
	// names through a trim clone's FROM.
	trimPages := map[*tree.Select]struct{}{}
	adoptAuthoredPageClauses := func(subject *tree.Select, limit *tree.Limit, orderBy tree.OrderBy, capture bool, crossedWith *tree.With) (*tree.Select, map[*tree.SelectClause]*tree.SelectClause, bool, bool) {
		if subject == nil {
			return nil, nil, false, false
		}
		if _, isTrim := trimPages[subject]; isTrim {
			// A trim page carries only the authored output columns; a later
			// stage adopting into it would resolve its ORDER against the
			// trim's FROM - which still exposes every carried name through
			// the composing page below - and re-home the stage-local
			// plumbing into a foreign scope. Decline so the stage takes the
			// ordinary fallback whose derived input exposes exactly the
			// authored outputs.
			return nil, nil, false, false
		}
		// A composed page re-homes an enclosing ORDER BY: bare sort names gain
		// the subject's authored FROM/WITH scope, while a subquery's
		// own lookup chain changes where that
		// subquery resolves names. Composing is an equivalence unless one of
		// the subqueries references a name the subject's own WITH declares -
		// such a reference would silently move from its authored outer or
		// physical owner to the same-name CTE (the CI regression where the
		// physical k147x(v) lost v to the k147x(a) CTE). The check walks the
		// stage's ORDER BY with the established expression traversal and
		// declines only on that concrete name collision: innocuous scalars
		// such as (select 0), and subqueries reading unrelated physical
		// tables, keep composing beside unprojected local sort names.
		ordersSubqueryShadowCTE := func(crossParenChain bool) bool {
			names := make(map[string]struct{})
			add := func(w *tree.With) {
				if w == nil {
					return
				}
				for _, cte := range w.CTEs {
					if cte == nil || cte.Name == nil || cte.Name.Alias == "" {
						continue
					}
					names[string(cte.Name.Alias)] = struct{}{}
				}
			}
			add(subject.With)
			add(crossedWith)
			// The terminal-adoption destination
			// moves the stage's clauses through EVERY ParenSelect child to
			// the innermost select, mirroring the destination loop below,
			// so each crossed level's own WITH is a newly reached holder
			// exactly like the top one - a two-depth chain can hide the
			// colliding declaration below an unrelated intermediate WITH,
			// where the authored subquery keeps its physical owner only if
			// the adoption declines. The own-limit route keeps its
			// distinct destination at the subject's own page level and
			// crosses none of these deeper holders, so it passes false and
			// keeps exactly its established candidate set; a declaration
			// the stage's authored scope already owns stays outside this
			// chain walk and keeps its existing resolution either way.
			if crossParenChain && subject != nil {
				dest := subject
				for {
					paren, okD := dest.Select.(*tree.ParenSelect)
					if !okD || paren.Select == nil {
						break
					}
					dest = paren.Select
					add(dest.With)
				}
			}
			if len(names) == 0 {
				return false
			}
			// cteReferences keys the binder's CTE map by the exact parsed
			// identifier, so capture admission compares the parser-owned
			// forms directly - never case-folded away.
			hit := func(nm string) bool {
				if nm == "" {
					return false
				}
				_, ok := names[nm]
				return ok
			}
			// The binder resolves an unqualified FROM relation through
			// buildTable -> findCTE - and consults the CTE scope ONLY for an
			// unqualified reference (correlation binding: table.Schema() ==
			// "" && findCTE(table.ObjectName)). So a reference can be
			// re-homed by composition exactly when it is an unqualified
			// TableName whose name a composition scope declares, and no
			// lexically closer WITH declaration shields it. The traversal
			// mirrors collectNumericProjectionSources: both JOIN operands,
			// typed alias/paren wrappers, and derived bodies, so a match
			// anywhere in the FROM tree short-circuits - never the first
			// arbitrary name.
			nonCaptureable := func(e *tree.TableName, locallyOwned map[string]struct{}) bool {
				if e.SchemaName != "" {
					return true
				}
				nm := string(e.ObjectName)
				if isPlaceholderTableName(string(e.SchemaName), nm) {
					return true
				}
				if _, local := locallyOwned[nm]; local {
					return true
				}
				return false
			}
			var shadowRef func(te tree.TableExpr, locallyOwned map[string]struct{}) bool
			var scanSelect func(stmt any, inherited map[string]struct{}) bool
			scopedExprScan := func(x tree.Expr, shields map[string]struct{}) bool {
				if x == nil {
					return false
				}
				found := false
				walkGroupingSetOrderByExpr(x, func(e tree.Expr) bool {
					sqN, okN := e.(*tree.Subquery)
					if !okN {
						return true
					}
					if scanSelect(sqN.Select, shields) {
						found = true
					}
					// Every visited query owns its lexical child traversal
					// exactly once: the callback stops at the owned
					// subquery boundary whether the scan found a capture
					// or not, so the walker never re-enters a scanned
					// block with the enclosing scope.
					return false
				})
				return found
			}
			// selectClauseScan is the ONE common traversal for every Select-
			// Clause shape - wrapped selects and bare set-union operands
			// alike: FROM relations, SELECT-expression subqueries and the
			// WHERE/HAVING predicates, all scoped with the shields the
			// clause is bound in. A nested expression callback stops at a
			// subquery boundary whether its owned scan found a capture or
			// not - each visited query owns its lexical child traversal
			// exactly once, so reflection never re-enters a scanned block
			// with an enclosing scope and drops its own declarations.
			selectClauseScan := func(sc *tree.SelectClause, shields map[string]struct{}) bool {
				if sc.From != nil {
					for _, te := range sc.From.Tables {
						if shadowRef(te, shields) {
							return true
						}
					}
				}
				for i := range sc.Exprs {
					if sc.Exprs[i].Expr == nil {
						continue
					}
					if scopedExprScan(sc.Exprs[i].Expr, shields) {
						return true
					}
				}
				for _, predW := range []*tree.Where{sc.Where, sc.Having} {
					if predW == nil || predW.Expr == nil {
						continue
					}
					if scopedExprScan(predW.Expr, shields) {
						return true
					}
				}
				if sc.GroupBy != nil {
					for _, groupList := range sc.GroupBy.GroupByExprsList {
						for gi := range groupList {
							if scopedExprScan(groupList[gi], shields) {
								return true
							}
						}
					}
					for gi := range sc.GroupBy.GroupingSet {
						if scopedExprScan(sc.GroupBy.GroupingSet[gi], shields) {
							return true
						}
					}
				}
				for _, wd := range sc.Windows {
					if wd == nil || wd.Spec == nil {
						continue
					}
					// mergeWindowValidationDependencies binds even unused
					// named declarations, and the PARTITION BY / ORDER BY
					// spaces bind through the ordinary expression binder in
					// this clause's scope.
					for pi := range wd.Spec.PartitionBy {
						if scopedExprScan(wd.Spec.PartitionBy[pi], shields) {
							return true
						}
					}
					for oiw := range wd.Spec.OrderBy {
						if wd.Spec.OrderBy[oiw] == nil || wd.Spec.OrderBy[oiw].Expr == nil {
							continue
						}
						if scopedExprScan(wd.Spec.OrderBy[oiw].Expr, shields) {
							return true
						}
					}
				}
				// Typed exclusions with native reasons: natural/using joins
				// carry no scalar expression; table-function argument
				// subqueries and APPLY-side scalars are rejected by the
				// frontend before the planner binds them (20102/20101), so
				// they never reach a capture decision; window frame bounds
				// bind as literal offsets, not authored references; and the
				// DIRECT set-wrapped ORDER BY spelling binds but is then
				// rejected by the native executor (20102 at the standalone
				// and qualified levels alike) - its derived-table neighbor
				// is the supported spelling and already walks the wrapper
				// ORDER BY through the common traversal.
				return false
			}
			shadowRef = func(te tree.TableExpr, locallyOwned map[string]struct{}) bool {
				switch e := te.(type) {
				case *tree.JoinTableExpr:
					if shadowRef(e.Left, locallyOwned) ||
						(e.Right != nil && shadowRef(e.Right, locallyOwned)) {
						return true
					}
					// bindJoin binds and flattens scalar subqueries in an
					// INNER JOIN ON condition, so a same-name FROM hidden
					// there is captured by composition exactly like one in
					// the projection; the ON expression is scoped with the
					// join's own binding frame.
					if onCond, okC := e.Cond.(*tree.OnJoinCond); okC {
						return scopedExprScan(onCond.Expr, locallyOwned)
					}
					return false
				case *tree.AliasedTableExpr:
					return shadowRef(e.Expr, locallyOwned)
				case *tree.ParenTableExpr:
					return scanSelect(e.Expr, locallyOwned)
				case *tree.TableName:
					if nonCaptureable(e, locallyOwned) {
						return false
					}
					return hit(string(e.ObjectName))
				}
				return false
			}
			scanRows := func(rows []tree.Exprs, shields map[string]struct{}) bool {
				for _, row := range rows {
					for _, expr := range row {
						if scopedExprScan(expr, shields) {
							return true
						}
					}
				}
				return false
			}
			scanPage := func(orders tree.OrderBy, limit *tree.Limit, shields map[string]struct{}) bool {
				for _, order := range orders {
					if order != nil && scopedExprScan(order.Expr, shields) {
						return true
					}
				}
				return limit != nil && (scopedExprScan(limit.Count, shields) || scopedExprScan(limit.Offset, shields))
			}
			scanSelect = func(stmt any, inherited map[string]struct{}) bool {
				switch sel := stmt.(type) {
				case *tree.ParenSelect:
					return sel.Select != nil && scanSelect(sel.Select, inherited)
				case *tree.SelectClause:
					return selectClauseScan(sel, inherited)
				case *tree.UnionClause:
					return scanSelect(sel.Left, inherited) || scanSelect(sel.Right, inherited)
				case *tree.ValuesStatement:
					return scanRows(sel.Rows, inherited) || scanPage(sel.OrderBy, sel.Limit, inherited)
				case *tree.ValuesClause:
					return scanRows(sel.Rows, inherited)
				case *tree.Select:
					inner, shields, pages := peelPageSuffixes(sel, inherited, func(w *tree.With, shields map[string]struct{}) (map[string]struct{}, bool) {
						// Definitions see earlier siblings and their own
						// recursive declaration. The main body sees all.
						local := make(map[string]struct{}, len(shields)+len(w.CTEs))
						maps.Copy(local, shields)
						shields = local
						for _, cte := range w.CTEs {
							if cte == nil || cte.Name == nil {
								continue
							}
							name := string(cte.Name.Alias)
							if w.IsRecursive && hit(name) {
								shields[name] = struct{}{}
							}
							if scanSelect(cte.Stmt, shields) {
								return nil, false
							}
							if hit(name) {
								shields[name] = struct{}{}
							}
						}
						return shields, true
					})
					if inner == nil {
						return true
					}
					if values, ok := inner.Select.(*tree.ValuesStatement); ok {
						// Its suffix is already in pages.
						if scanRows(values.Rows, shields) {
							return true
						}
					} else if scanSelect(inner.Select, shields) {
						return true
					}
					for _, page := range pages {
						if scanPage(page.orders, page.limit, page.scope) {
							return true
						}
					}
				}
				return false
			}
			for _, order := range orderBy {
				if order != nil && scopedExprScan(order.Expr, nil) {
					return true
				}
			}
			return false
		}
		// An ORDER-BY-only stage enclosing a
		// subject whose top level carries its own LIMIT composes exactly the
		// base's single flattened clause set - order first, then the
		// subject's own LIMIT - at the subject's own page level, WITH its
		// declaration attached, instead of deriving the sort's scope away
		// through a synthetic page that hides the authored FROM. That
		// equivalence holds only while every sort expression binds in the
		// authored FROM's own scope: a subquery's internal name resolution
		// is owned by the lexical scope the author placed it in, and
		// composing it across the subject's WITH declarations would silently
		// re-home it - letting a same-name CTE capture references meant for
		// outer or physical relations (the CI regression: the physical
		// k147x(v) lost its v to the k147x(a) CTE). Such stages keep their
		// authored outer page, so their subqueries retain the outer scope.
		ownLimitCompose := !slices.Contains(pages, subject) &&
			limit == nil && len(orderBy) > 0 &&
			subject.Limit != nil && len(subject.OrderBy) == 0 &&
			!ordersSubqueryShadowCTE(false)
		chk := subject
		for {
			if (chk.Limit != nil || len(chk.OrderBy) > 0) &&
				!(ownLimitCompose && chk == subject) {
				if chk == subject && subject.Limit != nil && len(subject.OrderBy) == 0 && len(orderBy) > 0 {
					// An ORDER-only page can use the proven scalar-capture
					// carry when native composition would change WITH scope.
					if limit == nil {
						return nil, nil, false, true
					}
					// With two independent LIMITs DISTINCT can still
					// forward a bound, already visible key. The pages stay
					// separate and neither LIMIT moves into the other scope.
					if sc, ok := subject.Select.(*tree.SelectClause); ok && sc.Distinct &&
						ordersSubqueryShadowCTE(false) {
						return nil, nil, false, true
					}
				}
				return nil, nil, false, false
			}
			if chk.IntoVars != nil || chk.Ep != nil || chk.RankOption != nil ||
				chk.TimeWindow != nil || chk.SelectLockInfo != nil {
				return nil, nil, false, false
			}
			paren, ok := chk.Select.(*tree.ParenSelect)
			if !ok || paren.Select == nil {
				break
			}
			chk = paren.Select
		}
		if !ownLimitCompose && ordersSubqueryShadowCTE(true) {
			// The clause-free terminal adoption shares
			// the exact capture invariant ownLimitCompose already enforces
			// above. Adopting the stage's clauses at the chain's terminal
			// moves them inside every parenthesized layer the subject
			// carries - inside any paren's own WITH scope - so a sort
			// subquery whose authored owner is an outer or physical relation
			// would silently re-home onto a same-name CTE declared by the
			// nested chain (the wrong-row shape: the ORDER BY scalar reading
			// an inner CTE's 1 instead of the physical table's -1). Decline
			// the adoption, keep the ordinary enclosing page composition,
			// and let the subquery keep its authored lexical scope. Only
			// capturing shapes decline here; a clause-free subject without
			// such declarations still adopts its clauses exactly as before.
			return nil, nil, false, true
		}
		content, memo := cloneTreeSelectCorrespondence(subject, capture)
		if content == nil {
			return nil, nil, false, false
		}
		if ownLimitCompose {
			content.OrderBy = orderBy
			return content, memo, true, false
		}
		terminal := content
		for {
			paren, ok := terminal.Select.(*tree.ParenSelect)
			if !ok || paren.Select == nil {
				break
			}
			terminal = paren.Select
		}
		terminal.Limit = limit
		terminal.OrderBy = orderBy
		return content, memo, true, false
	}
	enclosingBoundary := len(enclosing)
	// Rename a carried qualified sort reference on this stage's
	// synthetic ORDER alone; the authored ORDER is
	// never rewritten, so stored-view capture keeps the authored tree.
	var stageQualRenames map[string]string
	var stageVisibleArity int
	var stageCorrelatedRefs map[*tree.UnresolvedName]struct{}
	var stageCarryProbes []tree.PaginationCarryProbe
	// carryUnprojectedSortNames clones a PROVEN-SCALAR-CAPTURE declined
	// stage's subject with the authored terminal projection extended by
	// the sort inputs (including proved free scalar references) this stage needs
	// that the subject's own lexical scope PROVABLY provides - the text of
	// every WITH declaration body on the region, the pre-pass stage WITH
	// and the subject chain itself, plus the terminal FROM's derived
	// bodies - yet never projects. A name an enclosing query alone owns is
	// never moved: it keeps its authored outer resolution exactly. Scalar
	// local names retain their own scope; a distinct terminal cannot widen,
	// and grouped terminals can carry only group keys. Unprovable output
	// contracts decline rather than changing query semantics. The clone preserves capture correspondence (the
	// stored-view star-freeze identities) and the returned trim exprs
	// restore the authored headings - original aliases and original
	// column spellings.
	carryUnprojectedSortNames := func(subject *tree.Select, orders tree.OrderBy, capture bool, region *tree.Select, regionWith *tree.With, orderScopes []*tree.With) (*tree.Select, map[*tree.SelectClause]*tree.SelectClause, []tree.SelectExpr, map[string]string, bool) {
		terminal := subject
		for {
			paren, ok := terminal.Select.(*tree.ParenSelect)
			if !ok || paren.Select == nil {
				break
			}
			terminal = paren.Select
		}
		sc, ok := terminal.Select.(*tree.SelectClause)
		if !ok || sc.From == nil {
			return nil, nil, nil, nil, false
		}

		needed := map[string]struct{}{}
		var needOrder []string
		// A qualified sort name (x.b) is carried only
		// when its QUALIFIER resolves against the same subject-owned scope
		// the bare names use AND that relation's own outputs contain the
		// column; a genuinely enclosing x (correlation) keeps its authored
		// outer resolution and typed errors exactly.
		var needQualified [][2]string
		type carryQualifiedCol struct{ qual, col, alias string }
		var carryQualified []carryQualifiedCol
		// The allocator is a monotonic cursor over a RESERVED set: every prior
		// allocation, every authored projection heading, every name the ORDER
		// directly references - and any spelling that shows up inside the
		// rendered order items (a nested scalar correlating a bare
		// generated-looking name keeps its legitimate outer owner) - is
		// skipped forever within this stage.
		cqCursor := 0
		cqAllocated := map[string]struct{}{}
		// Every UnresolvedName spelling reachable
		// in the ORDER items - including inside scalar subquery bodies -
		// is reserved for the allocator. The reflect-based walk descends
		// into all pointer fields when the callback returns true: no text
		// rendering is used (BinaryExpr renders EMPTY via exprImpl.String),
		// and the case-folding matches the binder identity on both sides.
		orderReserved := map[string]struct{}{}
		for _, item := range orders {
			if item == nil || item.Expr == nil {
				continue
			}
			walkGroupingSetOrderByExpr(item.Expr, func(e tree.Expr) bool {
				if un, isUn := e.(*tree.UnresolvedName); isUn && !un.Star && un.NumParts >= 1 && un.CStrParts[0] != nil {
					orderReserved[strings.ToLower(un.CStrParts[0].Compare())] = struct{}{}
				}
				return true
			})
		}
		// The ORDER items whose root (after paren
		// unwrapping) IS the bare 1-part name follow the ALIAS rule; all
		// other (in-expression) names take input-column precedence.
		exprShadowNames := map[string]struct{}{}
		for _, item := range orders {
			if item == nil || item.Expr == nil {
				continue
			}
			root := unwrapParenExpr(item.Expr)
			rootName := ""
			if bun, bok := root.(*tree.UnresolvedName); bok && !bun.Star && bun.NumParts == 1 && bun.CStrParts[0] != nil {
				rootName = strings.ToLower(bun.ColName())
			}
			// Per-item distinction: a name that
			// appears as a NON-ROOT reference in any expression context
			// follows the input-column rule even when another ORDER item is
			// the bare alias key — the per-item rewrite handles the bare
			// items' alias binding at rewrite time.
			walkGroupingSetOrderByExpr(item.Expr, func(e tree.Expr) bool {
				if _, ok := e.(*tree.Subquery); ok {
					return false
				}
				if un, isUn := e.(*tree.UnresolvedName); isUn && !un.Star && un.NumParts == 1 && un.CStrParts[0] != nil {
					nmE := strings.ToLower(un.CStrParts[0].Compare())
					if nmE != rootName {
						exprShadowNames[nmE] = struct{}{}
					}
				}
				return true
			})
		}
		// Fully qualified references must preserve the database as well as
		// the relation and column. Defer their ownership proof to the real
		// subject bind, on both the direct ORDER and nested scalar paths.
		var deferredKeys []paginationCarryName
		deferredSeen := make(map[paginationCarryName]bool)
		recordDeferred := func(un *tree.UnresolvedName) {
			key := paginationCarryName{database: un.DbName(), table: un.TblName(), column: un.ColName()}
			if !deferredSeen[key] {
				deferredSeen[key] = true
				deferredKeys = append(deferredKeys, key)
			}
		}
		qualifiedKeys := map[string]struct{}{}
		recordName := func(un *tree.UnresolvedName) {
			if un.Star || un.NumParts < 1 || un.CStrParts[0] == nil {
				return
			}
			if un.NumParts == 3 && un.CStrParts[2] != nil && un.CStrParts[1] != nil {
				recordDeferred(un)
			} else if un.NumParts == 2 && un.CStrParts[1] != nil {
				qual, col := un.CStrParts[1].Compare(), un.ColName()
				qkey := qual + "\x00" + col
				if _, seen := qualifiedKeys[qkey]; !seen {
					qualifiedKeys[qkey] = struct{}{}
					needQualified = append(needQualified, [2]string{qual, col})
				}
			} else if un.NumParts == 1 {
				if _, seen := needed[un.ColName()]; !seen {
					needed[un.ColName()] = struct{}{}
					needOrder = append(needOrder, un.ColName())
				}
			}
		}
		for _, item := range orders {
			if item == nil || item.Expr == nil {
				continue
			}
			walkGroupingSetOrderByExpr(item.Expr, func(e tree.Expr) bool {
				if _, isSub := e.(*tree.Subquery); isSub {
					return false
				}
				if un, ok := e.(*tree.UnresolvedName); ok {
					recordName(un)
				}
				return true
			})
		}
		// Proven local ownership resolves the terminal's ACTUAL bound FROM
		// relations through the binder's own scoping - never against every
		// visible WITH declaration. Every relation the terminal FROM names
		// resolves against the scoped declarations (the subject's own WITH
		// chain, innermost level first, then the pre-pass stage WITH, then
		// the region's), nearest declaration wins so a shadowing local
		// declaration keeps its identity; a resolved declaration contributes
		// EXACTLY its declared output columns - the explicit column list
		// when present, else the FIRST set-arm's projected names, so a
		// differently named right arm never widens anything. A derived
		// body contributes its own visible projection the same way, and a
		// star inside it falls through to the relations the derived body
		// names. Unreferenced declarations contribute nothing, so an
		// outer-only name keeps its authored outer resolution exactly.
		provided := map[string]struct{}{}
		// While resolving a starred source for
		// the synthetic page's authored slot expansion, an ORDERED capture of
		// every column the existing resolution machinery provides records the
		// relation's authored column order (nested stars, joins and derived
		// bodies resolve through the SAME closures below).
		var starOrdered []string
		starCapturing := false
		starNote := func(nm string) {
			if starCapturing && nm != "" {
				starOrdered = append(starOrdered, nm)
			}
		}

		addOutputNames := func(scOut *tree.SelectClause) {
			for i := range scOut.Exprs {
				if scOut.Exprs[i].Expr == nil {
					continue
				}
				var nm string
				if scOut.Exprs[i].As != nil && scOut.Exprs[i].As.Compare() != "" {
					nm = scOut.Exprs[i].As.Compare()
				} else if u, okUn := scOut.Exprs[i].Expr.(*tree.UnresolvedName); okUn && !u.Star {
					nm = u.ColName()
				} else {
					continue
				}
				provided[nm] = struct{}{}
				starNote(nm)
			}
		}
		// A declaration body's own stars stay real outputs.
		// declaredOutputs routes the CTE body through the SAME derived
		// machinery the terminal FROM uses: the explicit sibling names plus
		// every star's fall-through to the relations the body names (a bare
		// star unfolds all of them, a qualified star just its qualifier), so
		// a star-defined CTE contributes the columns its actual source
		// exports - the first set arm for unions - exactly like an explicit
		// a,b projection. The resolving guard keeps recursive CTE witnesses
		// terminating when their star arm falls through their own name.
		var resolveDerived func(sel *tree.Select)
		resolvingCTEs := map[*tree.CTE]bool{}
		declaredOutputs := func(cte *tree.CTE) {
			if cte == nil {
				return
			}
			if resolvingCTEs[cte] {
				return
			}
			if cte.Name != nil {
				if names, values := directValuesOutputNames(cte.Stmt, cte.Name.Cols); values {
					for _, name := range names {
						provided[name] = struct{}{}
						starNote(name)
					}
					return
				}
			}
			if cte.Name != nil && len(cte.Name.Cols) > 0 {
				for _, col := range cte.Name.Cols {
					if col != "" {
						provided[string(col)] = struct{}{}
						starNote(string(col))
					}
				}
				return
			}
			if body, okBody := cte.Stmt.(*tree.Select); okBody {
				resolvingCTEs[cte] = true
				defer delete(resolvingCTEs, cte)
				resolveDerived(body)
			}
		}
		var scopes []*tree.With
		appendScope := func(with *tree.With) {
			if with == nil {
				return
			}
			for _, existing := range scopes {
				if existing == with {
					return
				}
			}
			scopes = append(scopes, with)
		}
		var chainScopes []*tree.With
		chainWalk := subject
		for {
			if chainWalk.With != nil {
				chainScopes = append(chainScopes, chainWalk.With)
			}
			ptScopes, okScopes := chainWalk.Select.(*tree.ParenSelect)
			if !okScopes || ptScopes.Select == nil {
				break
			}
			chainWalk = ptScopes.Select
		}
		for i := len(chainScopes) - 1; i >= 0; i-- {
			appendScope(chainScopes[i])
		}
		appendScope(regionWith)
		if region != nil {
			appendScope(region.With)
		}
		// A declaration body's own nested WITH
		// is its innermost scope - findCTE binds it before any enclosing
		// holder or the physical catalog - and within any one WITH a body
		// sees only its EARLIER siblings: a later same-name declaration is
		// pending and must never capture (the binder's own masking). The
		// nested stack below is threaded by resolveDerived while it descends
		// each body, and every scope presentation is prefix-masked at the
		// matched declaration, so x AS (WITH y ... SELECT y.* FROM y)
		// contributes y's authored outputs - never an outer same-name
		// physical or enclosing capture.
		declarationFrame := func(w *tree.With, ci int) *tree.With {
			// A nonrecursive member can read an enclosing namesake.
			// Only WITH RECURSIVE exposes self to the resolvingCTEs guard.
			if w.IsRecursive {
				ci++
			}
			frame := *w
			frame.CTEs = w.CTEs[:ci]
			return &frame
		}
		var nestedScopeStack []*tree.With
		resolveRelation := func(name string) bool {
			for j := len(nestedScopeStack) - 1; j >= 0; j-- {
				w := nestedScopeStack[j]
				if w == nil {
					continue
				}
				for ci, cte := range w.CTEs {
					if cte == nil || cte.Name == nil || string(cte.Name.Alias) != name {
						continue
					}
					// Cap the slice too: a WITH inside the definition must
					// not overwrite a consumer frame when it pushes a scope.
					savedNested := nestedScopeStack
					nestedScopeStack = savedNested[: j+1 : j+1]
					nestedScopeStack[j] = declarationFrame(w, ci)
					declaredOutputs(cte)
					savedNested[j] = w
					nestedScopeStack = savedNested
					return true
				}
			}
			for si, scWith := range scopes {
				if scWith == nil {
					continue
				}
				for ci, cte := range scWith.CTEs {
					if cte == nil || cte.Name == nil || string(cte.Name.Alias) != name {
						continue
					}
					// The declaration body binds in its DEFINITION scope: the
					// matched frame masked to its earlier siblings plus every
					// frame OUTWARD of it. The scopes nesting CLOSER in the
					// subject chain belong to consumers that lexically sit
					// inside the terminal - a same-name inner consumer
					// declaration must never hide the enclosing owner's
					// exports when this body resolves its own stars.
					savedScopes, savedNested := scopes, nestedScopeStack
					definitionScopes := slices.Clone(scopes[si:])
					definitionScopes[0] = declarationFrame(scWith, ci)
					scopes, nestedScopeStack = definitionScopes, nil
					declaredOutputs(cte)
					scopes, nestedScopeStack = savedScopes, savedNested
					return true
				}
			}
			return false
		}
		// enclosingDeclares reports whether an ENCLOSING page's WITH
		// declares the name: the real binder then binds that reference to the
		// declaration (whose columns this proof has not walked), so the
		// physical catalog must not be consulted for it.
		enclosingDeclares := func(name string) bool {
			for eIdx := len(enclosing) - 1; eIdx >= 0; eIdx-- {
				enc := enclosing[eIdx]
				if enc == nil || enc.With == nil {
					continue
				}
				for _, cte := range enc.With.CTEs {
					if cte == nil || cte.Name == nil {
						continue
					}
					if string(cte.Name.Alias) == name {
						return true
					}
				}
			}
			return false
		}
		var resolveFromTables func(tables tree.TableExprs)
		var resolveTableExpr func(te tree.TableExpr)
		// resolveQualifiedStarSource resolves ONLY the FROM entry a qualified
		// star unfolds from: the binder matches the star's qualifier against
		// each entry's effective name (the alias once aliased, else the origin
		// table name), never against the other join members.
		resolveQualifiedStarSource := func(tables tree.TableExprs, qualifier string) bool {
			source := findQualifiedPageStarSource(tables, qualifier)
			if source == nil {
				return false
			}
			resolveTableExpr(source)
			return true
		}
		resolveDerived = func(sel *tree.Select) {
			stmtD := tree.SelectStatement(sel)
			for {
				switch sNow := stmtD.(type) {
				case *tree.ParenSelect:
					if sNow.Select == nil {
						return
					}
					stmtD = sNow.Select
				case *tree.Select:
					if sNow.Select == nil {
						return
					}
					if sNow.With != nil {
						nestedScopeStack = append(nestedScopeStack, sNow.With)
						defer func() {
							nestedScopeStack = nestedScopeStack[:len(nestedScopeStack)-1]
						}()
					}
					stmtD = sNow.Select
				case *tree.UnionClause:
					stmtD = sNow.Left
				case *tree.SelectClause:
					// Names-only ownership is a set; ordered proof needs one
					// complete, independent result for every authored slot.
					// In particular two different qualified stars must never
					// share a pooled count or pick the wrong input.
					if !starCapturing {
						addOutputNames(sNow)
						if sNow.From != nil {
							for _, slot := range sNow.Exprs {
								switch ex := slot.Expr.(type) {
								case tree.UnqualifiedStar:
									resolveFromTables(sNow.From.Tables)
								case *tree.UnresolvedName:
									if ex.Star && ex.NumParts >= 1 && ex.CStrParts[0] != nil {
										resolveQualifiedStarSource(sNow.From.Tables, ex.ColName())
									}
								}
							}
						}
						return
					}
					base := len(starOrdered)
					addOutputNames(sNow)
					starOrdered = starOrdered[:base]
					provable := true
					for _, slot := range sNow.Exprs {
						before := len(starOrdered)
						switch ex := slot.Expr.(type) {
						case tree.UnqualifiedStar:
							if sNow.From == nil {
								provable = false
								break
							}
							for _, table := range sNow.From.Tables {
								if !walkUnmergedStarSources(table, func(leaf tree.TableExpr) bool {
									leafBase := len(starOrdered)
									resolveTableExpr(leaf)
									return len(starOrdered) > leafBase
								}) {
									provable = false
									break
								}
							}
						case *tree.UnresolvedName:
							if ex.Star {
								if sNow.From == nil || ex.NumParts < 1 || ex.CStrParts[0] == nil ||
									!resolveQualifiedStarSource(sNow.From.Tables, ex.ColName()) {
									provable = false
								}
							} else if slot.As != nil && !slot.As.Empty() {
								starNote(slot.As.Compare())
							} else if ex.NumParts >= 1 && ex.CStrParts[0] != nil {
								starNote(ex.ColName())
							}
						default:
							if slot.As != nil && !slot.As.Empty() {
								starNote(slot.As.Compare())
							}
						}
						if !provable || len(starOrdered) == before {
							starOrdered = starOrdered[:base]
							return
						}
					}
					return
				default:
					return
				}
			}
		}
		resolveTableExpr = func(te tree.TableExpr) {
			if te == nil {
				return
			}
			switch tbl := te.(type) {
			case *tree.TableName:
				if tbl.SchemaName == "" && resolveRelation(string(tbl.ObjectName)) {
					return
				}
				// A schema-qualified reference never binds to a scope
				// declaration - buildTable routes only UNQUALIFIED names
				// through findCTE - so it never inherits a same-named
				// declaration's columns. Both it and an UNQUALIFIED name no
				// visible declaration (region scopes or an enclosing page's)
				// supplies bind a catalog relation: its cataloged columns are
				// exactly the local outputs the terminal's real FROM bind
				// exposes, so a bare sort name they contain is locally
				// supplied.
				if catalogOutputs != nil && (tbl.SchemaName != "" || !enclosingDeclares(string(tbl.ObjectName))) {
					for _, col := range catalogOutputs(tbl) {
						if col != "" {
							provided[strings.ToLower(col)] = struct{}{}
							starNote(col)
						}
					}
				}
			case *tree.TableFunction:
				for _, col := range builder.tableFunctionOutputNames(tbl) {
					provided[col] = struct{}{}
					starNote(col)
				}
			case *tree.AliasedTableExpr:
				if tf := pageTableFunctionSource(tbl.Expr); tf != nil {
					for _, col := range builder.pageTableFunctionAliasNames(tf, tbl.As.Cols) {
						provided[col] = struct{}{}
						starNote(col)
					}
					return
				}
				switch inner := tbl.Expr.(type) {
				case *tree.TableName:
					if inner.SchemaName == "" && resolveRelation(string(inner.ObjectName)) {
						return
					}
					if catalogOutputs != nil && (inner.SchemaName != "" || !enclosingDeclares(string(inner.ObjectName))) {
						for _, col := range catalogOutputs(inner) {
							if col != "" {
								provided[strings.ToLower(col)] = struct{}{}
								starNote(col)
							}
						}
					}
				case *tree.ParenTableExpr:
					if dsel, okD := inner.Expr.(*tree.Select); okD {
						if len(tbl.As.Cols) > 0 {
							// An explicit alias column list renames the
							// derived's outputs wholesale: the list IS the
							// declared output contract, exactly like a CTE
							// column declaration.
							for _, col := range tbl.As.Cols {
								if col != "" {
									provided[string(col)] = struct{}{}
									starNote(string(col))
								}
							}
						} else {
							resolveDerived(dsel)
						}
					} else {
						resolveTableExpr(inner.Expr)
					}
				case *tree.JoinTableExpr:
					resolveFromTables(tree.TableExprs{inner.Left, inner.Right})
				}
			case *tree.JoinTableExpr:
				resolveFromTables(tree.TableExprs{tbl.Left, tbl.Right})
			case *tree.ParenTableExpr:
				resolveTableExpr(tbl.Expr)
			}
		}
		resolveFromTables = func(tables tree.TableExprs) {
			for _, te := range tables {
				if te == nil {
					continue
				}
				resolveTableExpr(te)
			}
		}
		// A nested scalar has its own FROM and WITH scope. Only references
		// proved absent from every intervening local scope may become
		// subject-owned carries. Resolve local schemas in the ORDER's
		// authored scope, NOT the deeper subject's same-name CTEs.
		correlatedRefs := make(map[*tree.UnresolvedName]struct{})
		localColumns := func(te tree.TableExpr, localScopes []*tree.With) []string {
			savedProvided, savedOrdered, savedCapturing := provided, starOrdered, starCapturing
			savedScopes, savedNested := scopes, nestedScopeStack
			provided, starOrdered, starCapturing = map[string]struct{}{}, nil, true
			scopes, nestedScopeStack = localScopes, nil
			resolveTableExpr(te)
			cols := starOrdered
			provided, starOrdered, starCapturing = savedProvided, savedOrdered, savedCapturing
			scopes, nestedScopeStack = savedScopes, savedNested
			return cols
		}
		for _, item := range orders {
			if item == nil || item.Expr == nil {
				continue
			}
			walkGroupingSetOrderByExpr(item.Expr, func(e tree.Expr) bool {
				sub, ok := e.(*tree.Subquery)
				if !ok {
					return true
				}
				visitPageScalarFreeNames(sub.Select, orderScopes, localColumns, orderReserved, func(un *tree.UnresolvedName) {
					recordName(un)
					correlatedRefs[un] = struct{}{}
					if un.NumParts == 1 {
						if sc.Distinct {
							recordDeferred(un)
						}
						exprShadowNames[strings.ToLower(un.ColName())] = struct{}{}
					}
				}, recordDeferred)
				return false
			})
		}
		if len(needed) == 0 && len(needQualified) == 0 && len(deferredKeys) == 0 {
			return nil, nil, nil, nil, false
		}

		// Resolve the terminal's actual FROM schema for ordinary carries.
		resolveFromTables(sc.From.Tables)
		if sc.Distinct {
			// Generated grouping-set and SAMPLE outputs have their own
			// projection contracts; do not infer an ordinary slot there.
			if selectClauseHasSampleExpr(sc) || len(sc.OrderByOriginalExprs) > 0 ||
				sc.GroupBy != nil && (sc.GroupBy.Apart || sc.GroupBy.Cube || sc.GroupBy.GroupingSets || sc.GroupBy.Rollup) {
				return nil, nil, nil, nil, false
			}
			// Bare references are deferred only for ORDER scalars. The
			// scalar's own FROM wins before the page can use a source slot.
			probes := make([]tree.PaginationCarryProbe, 0, len(deferredKeys)+len(needQualified))
			for _, key := range deferredKeys {
				probes = append(probes, tree.PaginationCarryProbe{Database: key.database, Qualifier: key.table, Column: key.column, ProjectedOnly: true})
			}
			for _, ref := range needQualified {
				key := paginationCarryName{table: ref[0], column: ref[1]}
				if !deferredSeen[key] {
					probes = append(probes, tree.PaginationCarryProbe{Qualifier: key.table, Column: key.column, ProjectedOnly: true})
				}
			}
			if len(probes) == 0 {
				return nil, nil, nil, nil, false
			}
			clone, memo := cloneTreeSelectCorrespondence(subject, capture)
			if clone == nil {
				return nil, nil, nil, nil, false
			}
			term := clone
			for {
				paren, ok := term.Select.(*tree.ParenSelect)
				if !ok || paren.Select == nil {
					break
				}
				term = paren.Select
			}
			clause, ok := term.Select.(*tree.SelectClause)
			if !ok {
				return nil, nil, nil, nil, false
			}
			clause.PaginationCarryProbes = probes
			stageCarryProbes = probes
			return clone, memo, nil, nil, true
		}
		// Probes may add values to an ordinary row projection. For a
		// grouped terminal, restrict them to the same legal group-key
		// contract used by existing carries; an implicit aggregate
		// must not be widened by a reference which might be local.
		if len(sc.OrderByOriginalExprs) > 0 || selectClauseHasSampleExpr(sc) || sc.GroupBy == nil && queryBlockHasPendingAggregate(builder.isAggregateName, sc.Exprs, sc.Having, terminal.OrderBy) {
			deferredKeys = nil
		}

		// A grouped terminal still owns one well-
		// defined value for each GROUP BY expression per output row, so a
		// needed sort name that IS a genuine group-by key (a bare name
		// resolved as one of the group-by expressions) may carry through
		// the aggregate boundary. A genuinely invalid non-grouped reference
		// stays behind the typed error the engine already reports.
		if sc.GroupBy != nil && len(sc.GroupBy.GroupByExprsList) > 0 {
			// A grouped terminal still owns one well-defined
			// value per GROUP BY expression and per projected output per row.
			// A needed sort name is carried through the aggregate boundary when
			// it is (a) a BARE grouping key, (b) the column of a QUALIFIED
			// grouping key whose qualifier actually names a terminal FROM member
			// AND whose column is in this terminal's resolved provision (the
			// bound relation identity - never a suffix match), or (c) a
			// projected output alias that does not shadow any input column (the
			// binder's input precedence keeps a shadowing spelling an input
			// reference, which must then still be a grouping key). A genuinely
			// invalid non-grouped reference stays behind the typed error.
			groupKeyNames := map[string]struct{}{}
			qualifiedGroupCols := map[string]struct{}{}
			fromMembers := map[string]struct{}{}
			var collectFromMembers func(fe []tree.TableExpr)
			collectFromMembers = func(fe []tree.TableExpr) {
				for _, tbl := range fe {
					switch tv := tbl.(type) {
					case *tree.AliasedTableExpr:
						if nm := string(tv.As.Alias); nm != "" {
							fromMembers[strings.ToLower(nm)] = struct{}{}
						} else if tn, isTn := tv.Expr.(*tree.TableName); isTn {
							fromMembers[strings.ToLower(string(tn.ObjectName))] = struct{}{}
						}
					case *tree.JoinTableExpr:
						if tv.Right == nil {
							collectFromMembers([]tree.TableExpr{tv.Left})
						} else {
							collectFromMembers([]tree.TableExpr{tv.Left, tv.Right})
						}
					case *tree.ParenTableExpr:
						collectFromMembers([]tree.TableExpr{tv.Expr})
					}
				}
			}
			collectFromMembers(sc.From.Tables)
			for _, glist := range sc.GroupBy.GroupByExprsList {
				for gi := range glist {
					gun, gok := glist[gi].(*tree.UnresolvedName)
					if !gok || gun.Star || gun.CStrParts[0] == nil {
						continue
					}
					if gun.NumParts == 1 {
						groupKeyNames[strings.ToLower(gun.ColName())] = struct{}{}
					} else if (gun.NumParts == 2 || gun.NumParts == 3) && gun.CStrParts[1] != nil {
						col := strings.ToLower(gun.ColName())
						qual := strings.ToLower(gun.CStrParts[1].Compare())
						if _, isMember := fromMembers[qual]; isMember {
							if _, isVisible := provided[col]; isVisible {
								qualifiedGroupCols[col] = struct{}{}
							}
						}
					}
				}
			}
			projectedAliases := map[string]struct{}{}
			visibleOutputs := map[string]int{}
			hasStarProjection := false
			for i := range sc.Exprs {
				if col, ok := sc.Exprs[i].Expr.(*tree.UnresolvedName); ok && col.Star {
					hasStarProjection = true // its headings are not enumerated here
				}
				if sc.Exprs[i].As != nil && sc.Exprs[i].As.Compare() != "" {
					low := strings.ToLower(sc.Exprs[i].As.Compare())
					visibleOutputs[low]++
					if _, isInput := provided[low]; !isInput {
						projectedAliases[low] = struct{}{}
					}
				} else if col, ok := sc.Exprs[i].Expr.(*tree.UnresolvedName); ok && !col.Star && col.CStrParts[0] != nil {
					visibleOutputs[strings.ToLower(col.ColName())]++
				}
			}
			isGroupedName := func(low string) bool {
				if _, isKey := groupKeyNames[low]; isKey {
					return true
				}
				if _, isQG := qualifiedGroupCols[low]; isQG {
					return true
				}
				if _, isAlias := projectedAliases[low]; isAlias {
					return true
				}
				return false
			}
			for nm := range needed {
				low := strings.ToLower(nm)
				// A bare ORDER name that denotes a unique authored
				// output needs no input carry. Its actual projection
				// will be checked by the group binder, including when
				// GROUP BY names it by ordinal rather than spelling.
				_, usedAsInput := exprShadowNames[low]
				if !usedAsInput && !hasStarProjection && visibleOutputs[low] == 1 {
					continue
				}
				if !isGroupedName(low) {
					return nil, nil, nil, nil, false
				}
			}
			for _, qc := range needQualified {
				if !isGroupedName(strings.ToLower(qc[1])) {
					return nil, nil, nil, nil, false
				}
			}
			// The deferred names are not group-key conclusions. Keep
			// them for the subject's actual GROUP BY bind, which can
			// resolve qualified and unqualified spellings (and aliases
			// or ordinals) to the same input column.
			if sc.GroupBy.Apart || sc.GroupBy.Cube || sc.GroupBy.GroupingSets || sc.GroupBy.Rollup {
				deferredKeys = nil
			}
		} else if sc.GroupBy != nil {
			return nil, nil, nil, nil, false
		}
		// The synthetic positional slot
		// identities come from ONE shared, deterministic, collision-free
		// allocation over the complete relevant name space BEFORE either the
		// CLONE or the TRIM references any: every authored alias across all
		// sibling outputs, the implicit bound visible headings (including
		// qualified leaf names), and the ORDER-reserved/referenced sort names
		// (the carried project names derive from that reserved set). CLONE and
		// TRIM read the SAME per-index identity, so an authored alias of a
		// generated spelling can never collide ambiguously; the original
		// heading duplication and anonymous-output decisions use those identities
		// consistently in both projections.
		trimReserve := map[string]struct{}{}
		for i := range sc.Exprs {
			if sc.Exprs[i].As != nil && sc.Exprs[i].As.Compare() != "" {
				trimReserve[strings.ToLower(sc.Exprs[i].As.Compare())] = struct{}{}
			} else if un, isUn := sc.Exprs[i].Expr.(*tree.UnresolvedName); isUn && !un.Star && un.CStrParts[0] != nil {
				trimReserve[strings.ToLower(un.ColName())] = struct{}{}
			}
		}
		for nm := range orderReserved {
			trimReserve[strings.ToLower(nm)] = struct{}{}
		}
		for nm := range needed {
			trimReserve[strings.ToLower(nm)] = struct{}{}
		}
		trimSlotAlias := make([]string, len(sc.Exprs))
		trimCursor := 0
		for i := range sc.Exprs {
			for {
				cand := fmt.Sprintf("ordinary_trim_%d", trimCursor)
				trimCursor++
				if _, busy := trimReserve[cand]; !busy {
					trimReserve[cand] = struct{}{}
					trimSlotAlias[i] = cand
					break
				}
			}
		}
		type starColumn struct {
			qual, name string
		}
		type starExpansion struct {
			slot    int
			cols    []starColumn
			aliases []string
		}
		var starCloneExpansions []starExpansion
		// A bare star is an ordered concatenation of the visible FROM
		// bindings, except for USING/NATURAL (which merge/reorder slots).
		// Prove every source's complete output first; a partial proof must
		// never shorten a projection or change a merged-column expression.
		resolveBareStar := func(tables tree.TableExprs) ([]starColumn, bool) {
			var cols []starColumn
			seenQualifiers := map[string]struct{}{}
			collect := func(te tree.TableExpr) bool {
				var qualifier string
				switch tbl := te.(type) {
				case *tree.AliasedTableExpr:
					qualifier = string(tbl.As.Alias)
					if qualifier == "" {
						if source, ok := tbl.Expr.(*tree.TableName); ok {
							qualifier = string(source.ObjectName)
						}
					}
				case *tree.TableName:
					qualifier = string(tbl.ObjectName)
				default:
					return false
				}
				if qualifier == "" {
					return false
				}
				if _, duplicate := seenQualifiers[qualifier]; duplicate {
					return false
				}
				seenQualifiers[qualifier] = struct{}{}
				starOrdered = nil
				starCapturing = true
				resolveTableExpr(te)
				names := starOrdered
				starCapturing = false
				starOrdered = nil
				if len(names) == 0 {
					return false
				}
				// Qualifying an ambiguous heading within a single binding
				// cannot identify an individual original slot.
				seenNames := map[string]struct{}{}
				for _, name := range visibleStarColumns(names) {
					if name == "" {
						return false
					}
					if _, duplicate := seenNames[name]; duplicate {
						return false
					}
					seenNames[name] = struct{}{}
					cols = append(cols, starColumn{qual: qualifier, name: name})
				}
				return true
			}
			for _, table := range tables {
				if !walkUnmergedStarSources(table, collect) {
					return nil, false
				}
			}
			return cols, true
		}

		trimExprs := make([]tree.SelectExpr, 0, len(sc.Exprs))
		projected := map[string]struct{}{}
		seenHeadings := map[string]struct{}{}
		cloneSlotNames := make([]string, len(sc.Exprs))
		for i := range sc.Exprs {
			if sc.Exprs[i].Expr == nil {
				return nil, nil, nil, nil, false
			}
			var nm string
			var starCols []starColumn
			isStar := false
			switch expr := sc.Exprs[i].Expr.(type) {
			case tree.UnqualifiedStar:
				isStar = true
				var ok bool
				starCols, ok = resolveBareStar(sc.From.Tables)
				if !ok {
					return nil, nil, nil, nil, false
				}
			case *tree.UnresolvedName:
				if expr.Star {
					isStar = true
					// The qualified star already has one authored FROM
					// owner. Use the same complete ordered schema proof.
					if expr.NumParts < 1 || expr.CStrParts[0] == nil {
						return nil, nil, nil, nil, false
					}
					qual := expr.CStrParts[0].Compare()
					starOrdered = nil
					starCapturing = true
					matched := resolveQualifiedStarSource(sc.From.Tables, qual)
					starCapturing = false
					names := starOrdered
					starOrdered = nil
					if !matched || len(names) == 0 {
						return nil, nil, nil, nil, false
					}
					starCols = make([]starColumn, 0, len(names))
					for _, name := range visibleStarColumns(names) {
						if name == "" {
							return nil, nil, nil, nil, false
						}
						starCols = append(starCols, starColumn{qual: qual, name: name})
					}
				} else {
					nm = expr.ColName()
				}
			}
			if isStar {
				// A proved star with only hidden columns disappears from
				// the clone and contributes no slots to the trim.
				if len(starCols) == 0 {
					starCloneExpansions = append(starCloneExpansions, starExpansion{slot: i})
					continue
				}
				// Keep one shared name per visible slot, even where two
				// FROM bindings expose the same heading. The trim restores
				// the original sequence and names after sorting.
				aliases := make([]string, 0, len(starCols))
				for _, col := range starCols {
					var alias string
					for {
						alias = fmt.Sprintf("ordinary_trim_%d", trimCursor)
						trimCursor++
						if _, busy := trimReserve[alias]; !busy {
							break
						}
					}
					trimReserve[alias] = struct{}{}
					aliases = append(aliases, alias)
					trimExprs = append(trimExprs, tree.SelectExpr{
						Expr: tree.NewUnresolvedColName(alias), As: tree.NewCStr(col.name, 1),
					})
				}
				starCloneExpansions = append(starCloneExpansions, starExpansion{slot: i, cols: starCols, aliases: aliases})
				continue
			}

			// Every authored slot has one stable internal identity. Keep the
			// first named output for ordinary ORDER alias resolution; use a
			// private name for subsequent occurrences and anonymous outputs.
			heading := sc.Exprs[i].As
			if heading != nil && !heading.Empty() {
				nm = heading.Compare()
			} else if un, ok := sc.Exprs[i].Expr.(*tree.UnresolvedName); ok {
				heading = un.CStrParts[0]
			} else {
				heading = tree.NewCStr(tree.String(sc.Exprs[i].Expr, dialect.MYSQL), 1)
			}
			if heading == nil || heading.Empty() {
				return nil, nil, nil, nil, false
			}
			cloneName := nm
			_, duplicate := seenHeadings[strings.ToLower(nm)]
			if nm == "" || duplicate {
				cloneName = trimSlotAlias[i]
				cloneSlotNames[i] = cloneName
			}
			if nm != "" {
				seenHeadings[strings.ToLower(nm)] = struct{}{}
			}
			projected[cloneName] = struct{}{}
			trimExprs = append(trimExprs, tree.SelectExpr{Expr: tree.NewUnresolvedColName(cloneName), As: heading})
		}
		if len(trimExprs) == 0 {
			// Let the binder reject the empty projection before adding sort keys.
			return nil, nil, nil, nil, false
		}

		var missing []string
		var shadowNames []string
		for _, nm := range needOrder {
			if _, has := projected[nm]; has {
				// A name matching a projected ALIAS
				// heading while also provided by the FROM has TWO identities:
				// inside ORDER expressions the input column takes precedence
				// (order_binder.go:412) but the composed page hides it behind
				// the alias. The input carries through its own hidden alias;
				// a BARE top-level order key naming the alias stays on the
				// alias (the resolveOrderOutputName rule).
				_, inExpr := exprShadowNames[strings.ToLower(nm)]
				_, provShadow := provided[nm]
				if inExpr && provShadow {
					shadowNames = append(shadowNames, nm)
				}
				continue
			}
			if _, prov := provided[nm]; prov {
				missing = append(missing, nm)
			}
		}
		qualRenames := map[string]string{}
		for _, qc := range needQualified {
			qual, col := qc[0], qc[1]
			// A projected bare name that
			// SPELLS like col must not skip the qualified carry - the
			// aliased projection and the qualified reference keep disjoint
			// identities (SELECT a AS b never substitutes for x.b), and
			// the hidden projection alias makes the carry collision-safe
			// by construction.
			saved := provided
			provided = map[string]struct{}{}
			// The qualifier must be proved on the subject's VISIBLE TERMINAL
			// FROM entry (its effective name - the alias once aliased, else the
			// origin table name); the entry's own resolution then supplies the
			// declaration's schema, so a declared-but-unreferenced ghost CTE
			// never proves anything and a genuinely outer alias stays outer.
			qualLocal := sc != nil && sc.From != nil && resolveQualifiedStarSource(sc.From.Tables, qual)
			_, qualHasCol := provided[col]
			provided = saved
			if qualLocal && qualHasCol {
				// The proven qualified reference rides through its OWN hidden
				// projection alias, and the alias selection is collision-aware:
				// no authored projection heading, no bare name the synthetic
				// ORDER actually references (an authored order reference of
				// the same spelling keeps its enclosing correlation), and no
				// earlier carried slot can ever own the generated spelling -
				// the prefix alone is not reserved SQL syntax, so the choice
				// must be proved for the reachable names of this scope.
				cqAlias := ""
				for {
					cqAlias = fmt.Sprintf("ordinary_carry_q%d", cqCursor)
					cqCursor++
					_, projectedTaken := projected[cqAlias]
					_, referencedTaken := needed[cqAlias]
					_, allocatedTaken := cqAllocated[cqAlias]
					_, textTaken := orderReserved[strings.ToLower(cqAlias)]
					if !projectedTaken && !referencedTaken && !allocatedTaken && !textTaken {
						break
					}
				}
				cqAllocated[cqAlias] = struct{}{}
				carryQualified = append(carryQualified, carryQualifiedCol{qual: qual, col: col, alias: cqAlias})
				qualRenames[qual+"\x00"+col] = cqAlias
			}
		}
		for _, nm := range shadowNames {
			// P2-1: the alias-shadowed input column carries under its own
			// hidden alias through the same reserved allocator.
			cqSh := ""
			for {
				cqSh = fmt.Sprintf("ordinary_carry_q%d", cqCursor)
				cqCursor++
				_, qTaken := cqAllocated[cqSh]
				_, qReserved := orderReserved[strings.ToLower(cqSh)]
				_, qProjected := projected[cqSh]
				if !qTaken && !qReserved && !qProjected {
					break
				}
			}
			cqAllocated[cqSh] = struct{}{}
			qualRenames["\x00"+strings.ToLower(nm)] = cqSh
			carryQualified = append(carryQualified, carryQualifiedCol{qual: "", col: nm, alias: cqSh})
		}
		probes := make([]tree.PaginationCarryProbe, 0, len(deferredKeys))
		for i, key := range deferredKeys {
			for attempt := 0; ; attempt++ {
				prefix := fmt.Sprintf("ordinary_carry_probe_%d_%d", i, attempt)
				aliases := [4]string{prefix + "_v", prefix + "_m", prefix + "_a", prefix + "_t"}
				free := true
				for _, alias := range aliases {
					_, p := projected[alias]
					_, n := needed[alias]
					_, r := orderReserved[alias]
					_, c := cqAllocated[alias]
					_, t := trimReserve[alias]
					if p || n || r || c || t {
						free = false
						break
					}
				}
				if !free {
					continue
				}
				for _, alias := range aliases {
					cqAllocated[alias] = struct{}{}
				}
				probes = append(probes, tree.PaginationCarryProbe{
					Database: key.database, Qualifier: key.table, Column: key.column,
					ValueAlias: aliases[0], MissingAlias: aliases[1], AmbiguousAlias: aliases[2], AmbiguousTableAlias: aliases[3],
				})
				break
			}
		}
		if len(missing) == 0 && len(carryQualified) == 0 && len(probes) == 0 {

			return nil, nil, nil, nil, false
		}
		clone, memo := cloneTreeSelectCorrespondence(subject, capture)
		if clone == nil {
			return nil, nil, nil, nil, false
		}
		termClone := clone
		for {
			parenClone, okClone := termClone.Select.(*tree.ParenSelect)
			if !okClone || parenClone.Select == nil {
				break
			}
			termClone = parenClone.Select
		}
		scClone, okClone := termClone.Select.(*tree.SelectClause)
		if !okClone {
			return nil, nil, nil, nil, false
		}
		for i, name := range cloneSlotNames {
			if name != "" {
				scClone.Exprs[i].As = tree.NewCStr(name, 1)
			}
		}

		// Expand the clone's authored star slot into qualified
		// origin refs (the qualifier is in scope HERE) carrying the stable
		// aliases the final trim restores positionally; reverse splicing keeps
		// every earlier authored-slot index exact.
		for k := len(starCloneExpansions) - 1; k >= 0; k-- {
			e := starCloneExpansions[k]
			if e.slot >= len(scClone.Exprs) {
				return nil, nil, nil, nil, false
			}
			expanded := make([]tree.SelectExpr, 0, len(e.cols))
			for j, col := range e.cols {
				ref := &tree.UnresolvedName{NumParts: 2}
				ref.CStrParts[1] = tree.NewCStr(col.qual, 1)
				ref.CStrParts[0] = tree.NewCStr(col.name, 1)
				expanded = append(expanded, tree.SelectExpr{Expr: ref, As: tree.NewCStr(e.aliases[j], 1)})
			}
			scClone.Exprs = append(scClone.Exprs[:e.slot], append(expanded, scClone.Exprs[e.slot+1:]...)...)
		}
		for _, nm := range missing {
			scClone.Exprs = append(scClone.Exprs, tree.SelectExpr{Expr: tree.NewUnresolvedColName(nm)})
		}
		for _, cq := range carryQualified {
			ref := tree.NewUnresolvedColName(cq.col)
			if cq.qual != "" {
				ref.NumParts = 2
				ref.CStrParts[1] = tree.NewCStr(cq.qual, 1)
			}
			scClone.Exprs = append(scClone.Exprs, tree.SelectExpr{Expr: ref, As: tree.NewCStr(cq.alias, 1)})
		}
		// The visible arity follows the real projected
		// width (authored slots + any star expansion), not the slot count.
		stageVisibleArity = len(trimExprs)
		stageCorrelatedRefs = correlatedRefs
		scClone.PaginationCarryProbes = probes
		stageCarryProbes = probes
		if capture {
			scClone.PaginationVisibleHeadings = make([]string, len(trimExprs))
			for i, expr := range trimExprs {
				scClone.PaginationVisibleHeadings[i] = expr.As.Origin()
			}
		}
		return clone, memo, trimExprs, qualRenames, true
	}
	for i := len(stages) - 1; i >= 0; i-- {
		limit, orderBy := stages[i].limit, stages[i].orderBy
		hostEnclosingWith := func(forwardProjectedCarry bool) {
			// The WITH stays on its terminal region: a clause-free carrier
			// hosted here, where the WITH-bearing composition ends and just
			// before the first enclosing page applies, keeps the CTE scope
			// inside. The enclosing pages wrap around the carrier in their
			// authored order, so their ORDER BY and LIMIT expressions keep
			// resolving in the outer scope and never acquire inner CTE
			// visibility. Hosting is a no-op once composed, and reviews
			// 6096924595/6096934987 keep it AFTER the ORDER-STAGE adoption
			// attempt: a successfully adopted subject already composes with
			// its own declaration attached and needs no distinct owner.
			if len(enclosing) > 0 && i < enclosingBoundary && s.With != nil && !withHosted {
				carrier := &tree.Select{
					Select: &tree.SelectClause{
						PaginationForwardProjectedCarry: forwardProjectedCarry,
						Exprs:                           tree.SelectExprs{tree.SelectExpr{Expr: tree.UnqualifiedStar{}}},
						From: &tree.From{
							Tables: tree.TableExprs{
								&tree.AliasedTableExpr{
									Expr: &tree.ParenTableExpr{Expr: inner},
									As:   tree.AliasClause{Alias: tree.Identifier("ordinary_cte_page_withregion")},
								},
							},
						},
					},
					With: s.With,
				}
				inner = carrier
				pages = append(pages, carrier)
				withHosted = true
			}
		}
		if limit == nil && len(orderBy) == 0 {
			// A pure grouping wrapper without its own clauses is already the
			// inner select's semantic: keep the body as bound, but the first
			// boundary stage still hosts the region's WITH.
			hostEnclosingWith(false)
			continue
		}
		capDeclined := false
		if len(orderBy) > 0 {
			var crossedWith *tree.With
			if i < enclosingBoundary {
				crossedWith = s.With
			}
			adopted, memo, ok, capDecl := adoptAuthoredPageClauses(inner, limit, orderBy, captureOrigins, crossedWith)
			if singlePage && !capDecl {
				return nil, nil, nil, false
			}
			if ok {
				if len(memo) > 0 {
					if clauseMemo == nil {
						clauseMemo = make(map[*tree.SelectClause]*tree.SelectClause, len(memo))
					}
					for k, v := range memo {
						clauseMemo[k] = v
					}
					// Normalize where the clone layers meet. An adoption
					// clone of the already-cloned WITH region records its
					// counterparts against that intermediate copy (clone ->
					// intermediate), while the region's own memo already
					// binds the intermediate to the authored clause. The
					// callers only canonicalize composed maps when a prior
					// enclosing map exists, so a first-entered wrap would
					// otherwise install the chain unresolved and capture
					// under the discarded intermediate - leaving the
					// authored freeze walk unable to reach the expansion.
					// Resolve every entry to its final authored target here,
					// bounded by the map size with a seen set, mirroring the
					// callers' canonical composition.
					for k, v := range clauseMemo {
						final := v
						seen := map[*tree.SelectClause]struct{}{final: {}}
						for {
							next, ok := clauseMemo[final]
							if !ok || final == next {
								break
							}
							if _, circular := seen[next]; circular {
								break
							}
							seen[next] = struct{}{}
							final = next
						}
						clauseMemo[k] = final
					}
				}
				if stageWith != nil && i == len(stages)-1 {
					// The withLevel-owning page moved its WITH out of the
					// cloned content into stageWith before this loop; a
					// successful native adoption must reattach that
					// declaration to its authored region - the top of the
					// adopted chain - or the subject would silently lose
					// its CTE and bind a same-name enclosing relation
					// instead (or fail on the missing relation outright).
					// Clearing stageWith also preserves the single-attach
					// invariant the wrap fallback below relies on.
					adopted.With = stageWith
					stageWith = nil
				}
				inner = adopted
				continue
			}
			capDeclined = capDecl
		}
		// The adoption declined for this stage - or the stage carries only a
		// LIMIT - so the synthetic page below will compose over the authored
		// region. Hosting stays before that wrap, but AFTER the carry: the
		// proven-local carry must extend the authored subject itself while
		// its terminal FROM owner is still reachable, and the hosted WITH
		// carrier then wraps the carried clone - keeping the region's
		// declaration inside its own scope for rebinds and captures, never
		// outside on an enclosing page (the own-limit
		// subject reached the carry as a composed star page and lost its
		// terminal outright; hosting after the carry restores the authored
		// terminal while the ORDER scalar keeps its actual outer authored
		// side of the WITH).
		// A declined ORDER can still reference
		// names the authored subject's own scope owns but never projects -
		// the unprojected local sort names this composition binds to the
		// subject's FROM. The derived boundary below would otherwise
		// re-home them onto an enclosing relation (silently choosing by
		// the wrong owner) or fail outright. The carry now runs ONLY on
		// the PROVEN scalar-capture decline (the same capture verdict the
		// terminal guard computes), moves ONLY names the subject's own
		// lexical scope textually provides, keeps the clone's capture
		// correspondence visible to the stored-view consumers exactly
		// like the adoption path's, and restores the authored headings
		// with a stage-local trim so no later authored stage ever sees the
		// carried columns.
		stageQualRenames = nil
		stageCorrelatedRefs = nil
		stageCarryProbes = nil
		stageVisibleArity = 0
		carried := false
		var stageTrimExprs []tree.SelectExpr
		if capDeclined {
			orderScopes := make([]*tree.With, 0, i+1)
			for j := i; j >= 0; j-- {
				if stages[j].with != nil {
					orderScopes = append(orderScopes, stages[j].with)
				}
			}
			carryRegion := s
			if withHosted {
				// inner already carries s.With. Adding the region again would
				// expose the later sibling during carry-name proof.
				carryRegion = nil
			}
			if clone, memo, trimForStage, qualRenames, ok := carryUnprojectedSortNames(inner, orderBy, captureOrigins, carryRegion, stageWith, orderScopes); ok {
				inner = clone
				if captureOrigins && len(memo) > 0 {
					if clauseMemo == nil {
						clauseMemo = make(map[*tree.SelectClause]*tree.SelectClause, len(memo))
					}
					for k, v := range memo {
						clauseMemo[k] = v
					}
				}
				stageTrimExprs = trimForStage
				stageQualRenames = qualRenames
				// Projected-only DISTINCT carries need neither an
				// added column nor a trimming projection.
				carried = len(trimForStage) > 0
			}
		}
		hostEnclosingWith(len(stageCarryProbes) > 0 && stageCarryProbes[0].ProjectedOnly)
		alias := tree.AliasClause{Alias: tree.Identifier(fmt.Sprintf("ordinary_cte_page_%d", i))}
		// The synthetic page must own its own ORDER
		// expressions. The binder qualifies references in place - already
		// resolved names pick up this page's derived alias - and the shared
		// authored ORDER pointer would leak that dangling ordinary_cte_page
		// qualification into the stored ViewData, which has no such FROM
		// alias. Clone every order item so the synthetic bind stays inside
		// the synthetic page and the persisted tree keeps the authored
		// ORDER exactly as written. (The adoption sites compose within the
		// authored FROM chain, so binder qualification there only ever
		// references authored-visible aliases and persists validly.)
		//
		// The freezer recognizes ORIGINAL clause pointers, so the synthetic
		// clone must not orphan them. The ESTABLISHED cloneTreeValueCapture
		// machinery tracks EVERY select clause a cloned expression contains -
		// WITH declaration bodies, set operands, FROM-derived tables,
		// WHERE/condition subqueries, projections and nested ORDERs alike -
		// into a clone-to-authored map, exactly the capability the wrap copy
		// itself composes with. Registering those pairs through the wrap's
		// correspondence memo keeps every nested subquery clause - including
		// a star inside an ORDER-subquery's condition or projection - keyed
		// where the persistence freezer looks, and the collection runs ONLY
		// under the capture-enabled bind the wrap is already carrying.
		wrappedOrderBy := make(tree.OrderBy, len(orderBy))
		for i, order := range orderBy {
			orderClone := *order
			visited := make(map[treeClonePointer]reflect.Value)
			if captureOrigins {
				orderOrigins := make(map[*tree.SelectClause]*tree.SelectClause)
				clonedValue := cloneTreeValueCapture(reflect.ValueOf(order.Expr), visited, &orderOrigins)
				if captured, okE := clonedValue.Interface().(tree.Expr); okE {
					orderClone.Expr = captured
					for cloneClause, authoredClause := range orderOrigins {
						if clauseMemo == nil {
							clauseMemo = make(map[*tree.SelectClause]*tree.SelectClause)
						}
						clauseMemo[cloneClause] = authoredClause
					}
				} else {
					orderClone.Expr = cloneTreeExprs(tree.Exprs{order.Expr})[0]
				}
			} else {
				orderClone.Expr = cloneTreeValue(reflect.ValueOf(order.Expr), visited).Interface().(tree.Expr)
			}
			// Rewrite only the cloned references with proven free ownership.
			// A same-spelling reference local to the scalar remains untouched.
			for ref := range stageCorrelatedRefs {
				key := treeClonePointer{typ: reflect.TypeOf(ref), ptr: reflect.ValueOf(ref).Pointer()}
				value, ok := visited[key]
				if !ok {
					continue
				}
				un := value.Interface().(*tree.UnresolvedName)
				name := "\x00" + strings.ToLower(ref.ColName())
				if ref.NumParts == 2 {
					name = ref.CStrParts[1].Compare() + "\x00" + ref.ColName()
				}
				if alias, ok := stageQualRenames[name]; ok {
					un.NumParts = 1
					un.CStrParts[1] = nil
					un.CStrParts[0] = tree.NewCStr(alias, 1)
				}
			}
			if len(stageQualRenames) > 0 {
				walkGroupingSetOrderByExpr(orderClone.Expr, func(e tree.Expr) bool {
					if _, isSub := e.(*tree.Subquery); isSub {
						return false
					}
					un, okU := e.(*tree.UnresolvedName)
					if !okU || un.NumParts < 1 || un.CStrParts[0] == nil {
						return true
					}
					// P2-1: a 1-part shadow rename resolves the alias-shadowed
					// INPUT column reference; bare alias keys (the whole item is
					// the name) are never rewritten.
					if un.NumParts == 1 {
						if alias, rw := stageQualRenames["\x00"+strings.ToLower(un.ColName())]; rw {
							root := unwrapParenExpr(orderClone.Expr)
							if bun, bkok := root.(*tree.UnresolvedName); !bkok || bun.Star || bun.NumParts != 1 || !strings.EqualFold(bun.ColName(), un.ColName()) {
								un.CStrParts[0] = tree.NewCStr(alias, 1)
							}
						}
						return true
					}
					if un.NumParts != 2 || un.CStrParts[1] == nil {
						return true
					}
					if alias, rewrite := stageQualRenames[un.CStrParts[1].Compare()+"\x00"+un.ColName()]; rewrite {
						un.NumParts = 1
						un.CStrParts[1] = nil
						un.CStrParts[0] = tree.NewCStr(alias, 1)
					}
					return true
				})
			}
			wrappedOrderBy[i] = &orderClone
		}

		wrapped := &tree.Select{
			Select: &tree.SelectClause{
				PaginationCarryLookup: stageCarryProbes,
				Exprs:                 tree.SelectExprs{tree.SelectExpr{Expr: tree.UnqualifiedStar{}}},
				From: &tree.From{
					Tables: tree.TableExprs{
						// The parser's table_factor rule for a FROM subquery
						// wraps the select in a ParenTableExpr (mysql_sql.y
						// table_subquery), which is the shape buildTable
						// accepts; a bare tree.Subquery is only the scalar-
						// expression form.
						&tree.AliasedTableExpr{
							Expr: &tree.ParenTableExpr{Expr: inner},
							As:   alias,
						},
					},
				},
			},
			Limit:   limit,
			OrderBy: wrappedOrderBy,
		}
		if stageWith != nil && i == len(stages)-1 {
			wrapped.With = stageWith
		}
		if carried && stageVisibleArity > 0 {
			if builder.syntheticPageVisibleArity == nil {
				builder.syntheticPageVisibleArity = map[*tree.SelectClause]int{}
			}
			if wsc, okW := wrapped.Select.(*tree.SelectClause); okW {
				builder.syntheticPageVisibleArity[wsc] = stageVisibleArity
			}
		}
		inner = wrapped
		pages = append(pages, wrapped)
		// The carried names are THIS stage's plumbing only: the trim
		// restores the authored headings and hides the carried columns
		// before any later authored stage composes, so no helper leaks
		// across stage boundaries.
		if carried {
			trim := &tree.Select{
				Select: &tree.SelectClause{
					Exprs: stageTrimExprs,
					From: &tree.From{
						Tables: tree.TableExprs{
							&tree.AliasedTableExpr{
								Expr: &tree.ParenTableExpr{Expr: inner},
								As:   tree.AliasClause{Alias: tree.Identifier("ordinary_cte_page_trim")},
							},
						},
					},
				},
			}
			inner = trim
			pages = append(pages, trim)
			trimPages[trim] = struct{}{}
		}
	}
	// Without enclosing pages the body's own WITH declares the fragments
	// the whole expression reads and lands on the outermost wrapped
	// select, keeping the lexical scope identical. When the inner page
	// that now owns its level's WITH is itself the outermost node, a
	// distinct clause-free outer owner carries the consuming root's WITH:
	// it introduces no pagination stage of its own and passes the child's
	// projection through by ordinal. With enclosing pages applied, the
	// carrier in the loop above already hosted the WITH inside them, so
	// this tail leaves it where the authored region put it.
	if s.With != nil && !withHosted {
		if inner.With != nil {
			outer := &tree.Select{
				Select: &tree.SelectClause{
					Exprs: tree.SelectExprs{tree.SelectExpr{Expr: tree.UnqualifiedStar{}}},
					From: &tree.From{
						Tables: tree.TableExprs{
							&tree.AliasedTableExpr{
								Expr: &tree.ParenTableExpr{Expr: inner},
								As:   tree.AliasClause{Alias: tree.Identifier("ordinary_cte_page_outer")},
							},
						},
					},
				},
				With: s.With,
			}
			inner = outer
			pages = append(pages, outer)
		} else {
			inner.With = s.With
		}
	}
	return inner, pages, clauseMemo, true
}

func cloneOrderByAndLimit(
	orderBy tree.OrderBy,
	limit *tree.Limit,
	captureOrigins bool,
	clauseMemo *map[*tree.SelectClause]*tree.SelectClause,
) (tree.OrderBy, *tree.Limit) {
	var originsPtr *map[*tree.SelectClause]*tree.SelectClause
	if captureOrigins {
		if *clauseMemo == nil {
			*clauseMemo = make(map[*tree.SelectClause]*tree.SelectClause)
		}
		originsPtr = clauseMemo
	}
	var clonedOrderBy tree.OrderBy
	if len(orderBy) > 0 {
		visited := make(map[treeClonePointer]reflect.Value)
		clonedOrderBy = cloneTreeValueCapture(reflect.ValueOf(orderBy), visited, originsPtr).Interface().(tree.OrderBy)
	}
	var clonedLimit *tree.Limit
	if limit != nil {
		visited := make(map[treeClonePointer]reflect.Value)
		clonedLimit = cloneTreeValueCapture(reflect.ValueOf(limit), visited, originsPtr).Interface().(*tree.Limit)
	}
	return clonedOrderBy, clonedLimit
}

// wrapParenthesizedPagination rewrites a WITH-free parenthesized SELECT chain
// that carries multiple ORDER BY or LIMIT clauses across distinct parenthesized
// scopes into an inside-out chain of derived pages (__mo_paren_page_<i>),
// aligning with MySQL 8.0.31+ (WL#11350) while leaving single-stage queries
// and invalid nested clauses on the existing binder path.
func wrapParenthesizedPagination(
	stmt *tree.Select,
	captureOrigins bool,
	exportOwner *tree.Select,
	root *tree.Select,
	activeRemap *tree.RewriteOption,
) (*tree.Select, []*tree.Select, map[*tree.SelectClause]*tree.SelectClause, bool) {
	if stmt == nil {
		return nil, nil, nil, false
	}

	type parenPageStage struct {
		limit   *tree.Limit
		orderBy tree.OrderBy
	}

	var stages []parenPageStage
	var terminal *tree.Select
	orderByCount := 0
	limitCount := 0

	cur := stmt
	for {
		if cur.With != nil ||
			cur.DeprecatedInto || cur.IsPerform ||
			cur.RankOption != nil || cur.TimeWindow != nil || cur.SelectLockInfo != nil {
			return nil, nil, nil, false
		}
		if cur != stmt && cur.RewriteOption != nil && cur.RewriteOption != activeRemap {
			return nil, nil, nil, false
		}
		if len(cur.OrderBy) > 0 {
			orderByCount++
		}
		if cur.Limit != nil {
			limitCount++
		}

		paren, isParen := cur.Select.(*tree.ParenSelect)
		if isParen {
			if paren.Select == nil {
				return nil, nil, nil, false
			}
			rootAuthored := cur == root
			if cur.Ep != nil {
				ownerMatches := exportOwner != nil && exportOwner.Ep == cur.Ep
				if rootAuthored {
					if exportOwner != nil && !ownerMatches {
						return nil, nil, nil, false
					}
				} else if !ownerMatches {
					return nil, nil, nil, false
				}
			}
			if !rootAuthored && len(cur.IntoVars) > 0 {
				return nil, nil, nil, false
			}
			stages = append(stages, parenPageStage{
				limit:   cur.Limit,
				orderBy: cur.OrderBy,
			})
			cur = paren.Select
			continue
		}

		// Terminal node: never exempt nested INTO OUTFILE / INTO @var even when
		// the parser propagated Ep onto the enclosing root statement.
		if cur != root && (cur.Ep != nil || len(cur.IntoVars) > 0) {
			return nil, nil, nil, false
		}
		if sc, ok := cur.Select.(*tree.SelectClause); ok && cur != root && (sc.IntoExport != nil || len(sc.IntoVars) > 0) {
			return nil, nil, nil, false
		}
		terminal = cur
		break
	}

	if terminal == nil || (orderByCount <= 1 && limitCount <= 1) {
		return nil, nil, nil, false
	}

	inner, clauseMemo := cloneTreeSelectCorrespondence(terminal, captureOrigins)
	if inner == nil {
		return nil, nil, nil, false
	}

	startIdx := len(stages) - 1
	// Transparently attach the innermost non-empty stage directly onto the
	// cloned terminal when the terminal has no ORDER BY / LIMIT of its own,
	// preserving unprojected-column ORDER BY visibility (e.g.
	// ((SELECT a FROM s) ORDER BY b LIMIT 2) ORDER BY a DESC).
	if len(inner.OrderBy) == 0 && inner.Limit == nil {
		for i := len(stages) - 1; i >= 0; i-- {
			if len(stages[i].orderBy) == 0 && stages[i].limit == nil {
				continue
			}
			inner.OrderBy, inner.Limit = cloneOrderByAndLimit(
				stages[i].orderBy, stages[i].limit, captureOrigins, &clauseMemo,
			)
			startIdx = i - 1
			break
		}
	}

	var pages []*tree.Select
	pageIdx := 0
	for i := startIdx; i >= 0; i-- {
		st := stages[i]
		if len(st.orderBy) == 0 && st.limit == nil {
			continue
		}
		clonedOrderBy, clonedLimit := cloneOrderByAndLimit(
			st.orderBy, st.limit, captureOrigins, &clauseMemo,
		)
		page := &tree.Select{
			Select: &tree.SelectClause{
				Exprs: tree.SelectExprs{tree.SelectExpr{Expr: tree.UnqualifiedStar{}}},
				From: &tree.From{
					Tables: tree.TableExprs{
						&tree.AliasedTableExpr{
							Expr: &tree.ParenTableExpr{Expr: inner},
							As:   tree.AliasClause{Alias: tree.Identifier(fmt.Sprintf("__mo_paren_page_%d", pageIdx))},
						},
					},
				},
			},
			Limit:   clonedLimit,
			OrderBy: clonedOrderBy,
		}
		pages = append(pages, page)
		inner = page
		pageIdx++
	}

	return inner, pages, clauseMemo, true
}

func (builder *QueryBuilder) bindCte(
	ctx *BindContext,
	stmt tree.NodeFormatter,
	cteRef *CTERef,
	table string,
) (nodeID int32, err error) {
	publications := builder.boundCTEs[cteRef]
	bound := publications[nil]
	if bound == nil {
		bound = publications[ctx.queryBlockOwner]
	}
	if bound != nil {
		return builder.bindCTEReader(ctx, cteRef, bound)
	}
	viewCount := len(cteRef.declarationCtx.views)
	var s *tree.Select
	fullBody := cteBodySelect(cteRef)
	if values, ok := cteRef.ast.Stmt.(*tree.ValuesStatement); ok {
		fullBody = DeepCopySelect(&tree.Select{
			Select: &tree.ValuesClause{
				Rows:    values.Rows,
				RowWord: true,
			},
			OrderBy: values.OrderBy,
			Limit:   values.Limit,
		})
	}
	if fullBody == nil {
		err = moerr.NewParseErrorf(builder.GetContext(), "unexpected statement: '%v'", tree.String(cteRef.ast.Stmt, dialect.MYSQL))
		return
	}

	// A marker-free stored definition replays the released interpretation:
	// the historical pure parenthesis peel selects the terminal select with
	// the clauses owned by it, before recursive/ordinary classification or
	// any stage collection below. Enclosing wrapper stages - and a
	// wrapper-local WITH - are dropped exactly as the released binder did;
	// marker-present definitions keep the full composed chain.
	var outerClauses []*tree.Limit
	var outerOrderBy tree.OrderBy
	if !ctx.legacyCTEScope {
		// Wrappers outside the first WITH-bearing select still own pagination of
		// the same query expression; their clauses must survive the
		// scope-preserving peel above and join the enclosing chain as the
		// outermost stages so no owner is silently discarded. The marker-free
		// path never collects them: see the released peel above.
		s = selectTreePreservingWith(fullBody)
		for outer := fullBody; outer != nil && outer != s; {
			if outer.Limit != nil {
				outerClauses = append(outerClauses, outer.Limit)
			}
			if len(outerOrderBy) == 0 && len(outer.OrderBy) > 0 {
				outerOrderBy = outer.OrderBy
			}
			inner := outer
			switch sel := inner.Select.(type) {
			case *tree.ParenSelect:
				inner = sel.Select
			case *tree.Select:
				inner = sel
			}
			if inner == outer {
				break
			}
			outer = inner
		}
	} else {
		s = getSelectTree(fullBody)
	}

	var outputCtx *BindContext
	var left *tree.SelectStatement
	var stmts []tree.SelectStatement
	var distinct bool
	var memberLimit *tree.Limit
	if cteRef.declaredRecursive && !bodyWithDeclaresName(s, table) {
		limit := &memberLimit
		if ctx.legacyCTEScope {
			// Keep the replay path's original duplicate-LIMIT check and
			// hoisting behavior without modifying the stored AST.
			localSelect := *s
			s = &localSelect
			limit = &s.Limit
		}
		// Recursive-union inspection must look through parenthesized wrappers
		// around a WITH-bearing body, while the binder keeps the full select for
		// its lexical scope.
		inspection := s.Select
		for {
			paren, ok := inspection.(*tree.ParenSelect)
			if !ok || paren.Select == nil {
				break
			}
			inspection = paren.Select.Select
		}
		left, distinct, err = builder.splitRecursiveMember(&inspection, table, &stmts)
		if err != nil {
			return 0, err
		}
		for i, stmt := range stmts {
			stmts[i], err = builder.hoistRecursiveMemberLimit(stmt, limit)
			if err != nil {
				return 0, err
			}
		}
	}
	isR := len(stmts) > 0
	if !isR && len(cteRef.ast.DedupKeys) > 0 {
		return 0, moerr.NewInternalError(builder.GetContext(), "recursive CTE dedup keys on a CTE that does not recurse")
	}

	if !isR {
		bodyForBinding := fullBody
		// A release-authored (marker-free) definition rebinds with the
		// released page interpretation: the enclosing wrapper stages of the
		// stored body are discarded and only the innermost select with its
		// own clauses binds, exactly as the release that persisted the SQL
		// did - a supported upgrade must keep the rows the release authored
		// without any definition rewrite. A definition recorded with the
		// current generation composes each enclosing page inside out as the
		// equivalent derived-table nest.
		if ctx.legacyCTEScope {
			bodyForBinding = s
		} else if wrapped, pages, clauseMemo, rewritten := ordinaryPaginationWrap(builder, fullBody, ctx.captureViewStarExpansion, nil, nil, func(tn *tree.TableName) []string {
			// The terminal FROM's unqualified relation may be
			// an EARLIER-SIBLING CTE declaration at the outer definition level -
			// invisible to the carry's own AST scope walk but exactly what the
			// binder's mask-aware declaration registry resolves. Consult
			// ctx.findCTE before the physical catalog and supply the
			// declaration's AUTHORED OUTPUT NAMES derived from the CTE's own AST
			// (explicit Name.Cols when present, else the first-set-arm headings
			// through the bare star). A ctx-visible CTE never falls through to a
			// same-name physical; qualified names bypass per the binder's rule.
			if tn.SchemaName == "" {
				// The binder lazily binds CTEs at use
				// (bindNoRecursiveCte), so a first-use declaration has no
				// occurrence yet; the declaration's OWN AUTHORED OUTPUT
				// names derive from the AST (explicit Name.Cols, else the
				// first-set-arm headings through ordered derived FROM stars). A ctx-visible CTE returns its own proven
				// output here - no same-name physical fallback, because the
				// binder binds the CTE for an unqualified reference.
				// ctx here is bindCte's use-site entry, so a local redeclaration
				// in the CONSUMER's scope wins the walk. The body being composed
				// was authored in the CTE's own declaration scope - the same
				// construction the lazy bindNoRecursiveCte binds it in. Resolve
				// the proven output through THAT scope so the pre-bind proof
				// matches the consumer's actual binding (D3 use-site redeclare).
				declScope := numericCteBindingContext(ctx, cteRef)
				if declScope != nil {
					if declScope != ctx {
						declScope.legacyCTEScope = ctx.legacyCTEScope
					}
					if ref := declScope.findCTE(string(tn.ObjectName)); ref != nil {
						return builder.cteDeclarationOutputNames(ref, declScope)
					}
				}
			}
			return builder.catalogRelationColumns(ctx, tn)
		}); rewritten {
			unregisterSyntheticPages := builder.registerSyntheticPages(pages)
			defer unregisterSyntheticPages()
			if len(clauseMemo) > 0 {
				previous := builder.clauseCorrespondence
				composed := clauseMemo
				if previous != nil {
					composed = make(map[*tree.SelectClause]*tree.SelectClause, len(previous)+len(clauseMemo))
					for k, v := range previous {
						composed[k] = v
					}
					for k, v := range clauseMemo {
						composed[k] = v
					}
					// Canonicalize per-entered origin: an inner wrap can clone
					// an intermediate clause whose recorded counterpart is
					// itself a clone of an enclosing wrap's authored clause.
					// The capture boundary records one key, so resolve every
					// entry to its final authored pointer here, bounded by the
					// map size with a seen set.
					for k, v := range composed {
						final := v
						seen := map[*tree.SelectClause]struct{}{final: {}}
						for {
							next, ok := composed[final]
							if !ok || final == next {
								break
							}
							if _, circular := seen[next]; circular {
								break
							}
							seen[next] = struct{}{}
							final = next
						}
						composed[k] = final
					}
				}
				builder.clauseCorrespondence = composed
				defer func() { builder.clauseCorrespondence = previous }()
			}
			// An ordinary CTE body can be a whole parenthesized query
			// expression whose enclosing wrappers each carry their own
			// OFFSET/LIMIT/ORDER BY stage (MySQL parenthesized query
			// expressions). bindSelect deliberately rejects multiple pagination
			// clauses on one flattened select, so bind the expression as the
			// equivalent derived-table nest instead: every stage keeps its own
			// clauses in its own scope, applied inside out, and the innermost
			// select (including a body-local WITH and its own clauses) stays
			// untouched.
			bodyForBinding = wrapped
		}
		nodeID, err = builder.bindNoRecursiveCte(ctx, bodyForBinding, cteRef, table)
		if err != nil {
			return 0, err
		}
		outputCtx = builder.ctxByNode[nodeID]
	} else {
		// Keep the recursive body's internal binding out of the consumer context.
		recursiveCtx := NewBindContext(builder, ctx)
		recursiveCtx.numericTableProjectionTypes = ctx.numericTableProjectionTypes
		recursiveCtx.numericTableProjectionAmbiguous = ctx.numericTableProjectionAmbiguous
		// A recursive CTE body may declare its own WITH; its names merge onto
		// an exclusive per-body scope only: the shared per-WITH declaration
		// frame is never reassigned, so siblings cannot see body-local names,
		// and the scope starts from a value snapshot of the shared map so
		// displaced-outers keep recording.
		newBodyScope := func() *BindContext {
			scope := NewBindContext(builder, cteRef.declarationCtx)
			scope.cteByName = make(map[string]*CTERef, len(cteRef.declarationCtx.cteByName))
			for n, r := range cteRef.declarationCtx.cteByName {
				scope.cteByName[n] = r
			}
			// The copied declaration map records what the enclosing WITH
			// declared, but it does not carry this recursion's own
			// declaration-order restrictions: record the recursive owner on
			// the exclusive body scope so a displaced enclosing candidate is
			// still checked against the sibling order that makes it pending
			// here (a declaration following this CTE is not in scope inside
			// its body).
			scope.cteOwnerChain = &cteOwnerNode{cte: cteRef, next: scope.cteOwnerChain}
			return scope
		}
		var bodyScope *BindContext
		if s.With != nil {
			bodyScope = newBodyScope()
			if err = builder.preprocessCte(s, bodyScope); err != nil {
				return 0, err
			}
		}
		// Keep the wrapped recursive body's whole query expression: along the
		// same paren peel the recursive inspection uses, every intermediate
		// WITH declares its own frame on the exclusive body scope, the
		// innermost LIMIT / ORDER BY clause owns the recursive emission, and
		// every enclosing clause paginates the result inside out.
		effectiveLimit, effectiveOrderBy := s.Limit, s.OrderBy
		var wrapperClauses []*tree.Limit
		if s.Limit != nil {
			wrapperClauses = append(wrapperClauses, s.Limit)
		}
		wrapper := s.Select
		for {
			paren, ok := wrapper.(*tree.ParenSelect)
			if !ok || paren.Select == nil {
				break
			}
			inner := paren.Select
			if inner.With != nil {
				if bodyScope == nil {
					bodyScope = newBodyScope()
				}
				if err = builder.preprocessCte(inner, bodyScope); err != nil {
					return 0, err
				}
			}
			if inner.Limit != nil {
				wrapperClauses = append(wrapperClauses, inner.Limit)
			}
			if len(effectiveOrderBy) == 0 && len(inner.OrderBy) > 0 {
				effectiveOrderBy = inner.OrderBy
			}
			wrapper = inner.Select
		}
		// A hoisted member limit owns the recursive emission cover. Otherwise
		// the innermost authored page owns it. Apply the remaining pages to
		// the result from innermost to outermost.
		if memberLimit != nil {
			effectiveLimit = memberLimit
		} else if n := len(wrapperClauses); n > 0 {
			effectiveLimit = wrapperClauses[n-1]
			wrapperClauses = wrapperClauses[:n-1]
		}
		enclosingClauses := make([]*tree.Limit, 0, len(wrapperClauses)+len(outerClauses))
		for i := len(wrapperClauses) - 1; i >= 0; i-- {
			enclosingClauses = append(enclosingClauses, wrapperClauses[i])
		}
		// Wrappers outside the first WITH-bearing select are the outermost
		// pagination owners of the same body: append them after the inside
		// wrappers so the pages still compose inside out.
		for i := len(outerClauses) - 1; i >= 0; i-- {
			enclosingClauses = append(enclosingClauses, outerClauses[i])
		}
		// An outer wrapper may carry the consumer ordering that no inner
		// clause owns; capture it with the same first-owner rule.
		if len(effectiveOrderBy) == 0 && len(outerOrderBy) > 0 {
			effectiveOrderBy = outerOrderBy
		}
		nodeID, outputCtx, err = builder.bindRecursiveCte(recursiveCtx, s, cteRef, table, left, stmts, distinct, bodyScope, effectiveLimit, enclosingClauses, effectiveOrderBy)
		if err != nil {
			return 0, err
		}
	}
	evaluation := builder.classifyCTEEvaluation(nodeID, make(map[int32]bool))
	if isR || evaluation.needsPublication {
		if !isR {
			nodeID, err = builder.appendMySQLSpecialTypeBoundary(nodeID, outputCtx, outputCtx.outputColumnProvenanceForBoundary())
			if err != nil {
				return 0, err
			}
		}
		bound := builder.publishBoundCTE(ctx, cteRef, nodeID, outputCtx, isR, evaluation)
		bound.views = append([]string(nil), cteRef.declarationCtx.views[viewCount:]...)
		return builder.bindCTEReader(ctx, cteRef, bound)
	}
	// Only completed ordinary CTE roots are memoized; recursive and dependent
	// graphs may still acquire new feedback or substituted expressions.
	if !evaluation.mutableDependency && builder.cteRecursiveBindingDepth == 0 && !outputCtx.isCorrelated && builder.qry.Correlation == nil {
		if builder.stableCTERoots == nil {
			builder.stableCTERoots = make(map[int32]bool)
		}
		builder.stableCTERoots[nodeID] = true
	}
	if builder.localCTERoots == nil {
		builder.localCTERoots = make(map[int32]bool)
	}
	builder.localCTERoots[nodeID] = true
	// The declaration context is detached from the use-site context for name
	// resolution, so forward root-owned view dependencies explicitly.
	ctx.recordViews(cteRef.declarationCtx.views[viewCount:])
	return
}

// cteReferences owns declaration order and exact AST-name matching for both
// normal binding and optional numeric probes. The parser owns case normalization.
func cteReferences(with *tree.With) (map[string]*CTERef, string) {
	refs := make(map[string]*CTERef, len(with.CTEs))
	for i := len(with.CTEs) - 1; i >= 0; i-- {
		cte := with.CTEs[i]
		name := string(cte.Name.Alias)
		if refs[name] != nil {
			return nil, name
		}
		refs[name] = &CTERef{
			declaredRecursive: with.IsRecursive,
			isRecursive:       with.IsRecursive,
			ast:               cte,
			blockByName:       refs,
			withClause:        with,
			position:          i,
		}
	}
	return refs, ""
}

func (builder *QueryBuilder) preprocessCte(stmt *tree.Select, ctx *BindContext) error {
	if stmt.With != nil {
		refs, duplicate := cteReferences(stmt.With)
		if duplicate != "" {
			return moerr.NewSyntaxErrorf(builder.GetContext(), "WITH query name %q specified more than once", duplicate)
		}
		// Copy-merge instead of replacing: enclosing CTEs stay lexically
		// visible when an inner (possibly parenthesized) WITH is preprocessed
		// into the same BindContext, inner names legally shadow the outer
		// ones with declaration order preserved, and a parent-shared map
		// inherited through BindContext is never mutated. A marker-free
		// persisted definition keeps the released preprocessing instead:
		// its binder replaced the visible map, so the enclosing declarations
		// this stored WITH shadowed at authoring time do not resurface while
		// replaying the released rows.
		if ctx.legacyCTEScope {
			ctx.cteByName = refs
		} else {
			merged := make(map[string]*CTERef, len(ctx.cteByName)+len(refs))
			for name, ref := range ctx.cteByName {
				merged[name] = ref
			}
			for name, ref := range refs {
				if outer, ok := ctx.cteByName[name]; ok && outer != ref && (outer.withClause == nil || outer.withClause != ref.withClause) {
					// Same-name inner declaration: keep the displaced enclosing
					// definition reachable for lookups that happen before the
					// inner name enters scope.
					ref.shadowedOuter = outer
				} else if ref.shadowedOuter == nil {
					// The per-body declaration scope starts empty (body
					// isolation), so the enclosing definition this inner name
					// displaces may live only in an ancestor frame: walk outward
					// and record the first visible same-name definition so the
					// displaced chain keeps the real declaration ancestry across
					// multiple pending scopes.
					for p := ctx.parent; p != nil; p = p.parent {
						if outer, ok := p.cteByName[name]; ok && outer != ref && (outer.withClause == nil || outer.withClause != ref.withClause) {
							ref.shadowedOuter = outer
							break
						}
					}
				}
				merged[name] = ref
			}
			ctx.cteByName = merged
		}
		// Numeric target inference uses these same declarations, including WITH
		// clauses encountered while unwrapping a parenthesized source.
		numericDefs := make(map[string]*CTERef, len(ctx.numericCteByName)+len(refs))
		maps.Copy(numericDefs, ctx.numericCteByName)
		maps.Copy(numericDefs, refs)
		ctx.numericCteByName = numericDefs
		// One declaration scope per WITH clause: every ref in the same WITH
		// shares a single declaration context, which is also the identifier
		// the masked-lookup walk uses to distinguish a pending same-WITH
		// sibling from an enclosing definition.
		declaration := newCTEDeclarationContext(builder, ctx)
		for _, ref := range refs {
			ref.declarationCtx = declaration
		}
	}
	return nil
}

func (builder *QueryBuilder) bindSelect(stmt *tree.Select, ctx *BindContext, isRoot bool, execOwner ...*tree.Select) (nodeID int32, err error) {
	// The executable export owner enters ONLY at this initial bind of the
	// statement the frontend actually routed; every recursive or nested
	// call below omits the optional argument and stays ownership-neutral.
	owner := (*tree.Select)(nil)
	if len(execOwner) > 0 {
		owner = execOwner[0]
	}
	// The routed statement root is the first select this builder binds:
	// CTE bodies, view sources, set-operation members and prepared replans
	// (fresh builders) enter later and never overwrite it, so the root-based
	// pagination exemptions below distinguish the authored routed root from
	// any WITH-bearing entry the composition helper receives.
	if builder.routedRootSelect == nil {
		builder.routedRootSelect = stmt
	}
	rootSelect := builder.routedRootSelect
	// Apply the policy before a pagination rewrite can re-enter bindSelect
	// on a synthetic root. Its derived tables and CTEs inherit this context.
	if stmt != nil && stmt.RewriteOption != nil {
		ctx.remapOption = stmt.RewriteOption
	}
	withStmt := stmt
	if stmt != nil && !ctx.legacyCTEScope {
		// The consuming WITH-bearing query expression owns the composed
		// pages. A transparent enclosing parenthesis group - one that owns
		// no clause of its own - is read through without rewriting, so the
		// pages of the WITH select it encloses still compose. The
		// executable statement's INTO OUTFILE Ep is a planner-level
		// exemption only: the frontend executor keeps the unique authored
		// Ep, path authorization and deferred cleanup on the original
		// statement. An ordinary no-WITH parenthesized chain with multiple
		// ORDER BY/LIMIT scopes composes inside out via
		// wrapParenthesizedPagination, while single-scope queries peel
		// natively and unparenthesized same-level duplicates stay rejected
		// by the parser. A marker-free persisted
		// definition keeps the released bindSelect unwrap instead: its
		// legacy route never reaches the generated pagination tree.
		var enclosing []*tree.Select
		for withStmt.With == nil {
			paren, ok := withStmt.Select.(*tree.ParenSelect)
			// A wrapper owning only pagination (ORDER BY / LIMIT) keeps the
			// WITH descent alive. Every enclosing wrapper this peel passes
			// through is recorded here, outermost first, together with its
			// authored clause set, so the composition below replays those
			// pages instead of silently dropping them. The routed root is
			// the one authored position an assignment (INTO variables) or an
			// export (INTO OUTFILE) rides through: the executor performs
			// them from the original routed statement, so only the pagination
			// replay happens here, while a non-root wrapper owning them, or
			// a foreign export owner, still declines the rewrite.
			rootOwned := withStmt == rootSelect
			epRejected := false
			if withStmt.Ep != nil {
				ownerMatches := owner != nil && owner.Ep == withStmt.Ep
				if rootOwned {
					epRejected = owner != nil && !ownerMatches
				} else {
					epRejected = !ownerMatches
				}
			}
			if !ok || paren.Select == nil ||
				epRejected || (!rootOwned && withStmt.IntoVars != nil) ||
				withStmt.TimeWindow != nil || withStmt.RankOption != nil || withStmt.SelectLockInfo != nil || withStmt.DeprecatedInto || withStmt.IsPerform {
				withStmt = nil
				break
			}
			// Each parenthesis inherits the active rewrite policy unless its
			// child explicitly introduces a different one.
			if policy := paren.Select.RewriteOption; policy != nil && policy != ctx.remapOption {
				withStmt = nil
				break
			}
			enclosing = append(enclosing, withStmt)
			withStmt = paren.Select
		}
		applyPaginationWrap := func(wrapped *tree.Select, pages []*tree.Select, clauseMemo map[*tree.SelectClause]*tree.SelectClause) (int32, error) {
			unregisterSyntheticPages := builder.registerSyntheticPages(pages)
			defer unregisterSyntheticPages()
			if len(clauseMemo) > 0 {
				previous := builder.clauseCorrespondence
				composed := clauseMemo
				if previous != nil {
					composed = make(map[*tree.SelectClause]*tree.SelectClause, len(previous)+len(clauseMemo))
					for k, v := range previous {
						composed[k] = v
					}
					for k, v := range clauseMemo {
						composed[k] = v
					}
					// Canonicalize per-entered origin: an inner wrap can clone
					// an intermediate clause whose recorded counterpart is
					// itself a clone of an enclosing wrap's authored clause.
					// The capture boundary records one key, so resolve every
					// entry to its final authored pointer here, bounded by the
					// map size with a seen set.
					for k, v := range composed {
						final := v
						seen := map[*tree.SelectClause]struct{}{final: {}}
						for {
							next, ok := composed[final]
							if !ok || final == next {
								break
							}
							if _, circular := seen[next]; circular {
								break
							}
							seen[next] = struct{}{}
							final = next
						}
						composed[k] = final
					}
				}
				builder.clauseCorrespondence = composed
				defer func() { builder.clauseCorrespondence = previous }()
			}
			return builder.bindSelect(wrapped, ctx, isRoot)
		}
		if withStmt != nil {
			if wrapped, pages, clauseMemo, rewritten := ordinaryPaginationWrap(builder, withStmt, ctx.captureViewStarExpansion, owner, rootSelect, func(tn *tree.TableName) []string {
				// The syntactic walk covers this expression's own WITH
				// clauses. An inherited CTE is still visible in ctx and must
				// not be confused with a same-name physical relation.
				if tn.SchemaName == "" {
					if ref := ctx.findCTE(string(tn.ObjectName)); ref != nil {
						return builder.cteDeclarationOutputNames(ref, ctx)
					}
				}
				return builder.catalogRelationColumns(ctx, tn)
			}, enclosing...); rewritten {
				return applyPaginationWrap(wrapped, pages, clauseMemo)
			}
		} else if wrapped, pages, clauseMemo, rewritten := wrapParenthesizedPagination(stmt, ctx.captureViewStarExpansion, owner, rootSelect, ctx.remapOption); rewritten {
			return applyPaginationWrap(wrapped, pages, clauseMemo)
		}
	}

	// This source was introduced solely to evaluate windows after grouping.
	// Its AST identity, not its SQL alias, owns metadata transparency.
	if ctx.parent != nil && ctx.parent.integerPrecisionGeneratedSource == stmt {
		ctx.integerPrecisionTransparentBoundary = true
	}
	defer func() {
		if err != nil {
			return
		}
		if len(builder.qry.QueryPublicationReferences) != 0 &&
			(ctx.isDistinct || len(ctx.groups) > 0 || len(ctx.aggregates) > 0 || len(ctx.times) > 0 || len(ctx.windows) > 0) {
			ctx.clearQueryPublicationProvenance()
		}
		if isRoot {
			builder.captureEnumSetResultTypes(ctx)
			builder.captureQueryPublicationResultColumns(ctx)
			if builder.integerPrecision != nil {
				builder.captureIntegerPrecisionOutputs(ctx)
			}
		}
	}()

	if isRoot {
		defer func() { builder.stableCTERoots = nil }()
	}
	leaveBinding, bindErr := enterViewSchemaBinding(builder.GetContext())
	if bindErr != nil {
		return 0, bindErr
	}
	defer leaveBinding()
	ctx.queryBlockOwner = ctx
	if ctx.bindingRecurStmt() && ctx.cteState.recursiveRefQueryBlock == nil {
		ctx.cteState.recursiveRefQueryBlock = ctx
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
	var astHaving *tree.Where
	var expandedSelectClause *tree.SelectClause

	astOrderBy := stmt.OrderBy
	astLimit := stmt.Limit
	astRankOption := stmt.RankOption
	astTimeWindow := stmt.TimeWindow

	ctx.groupTag = builder.genNewBindTag()
	ctx.aggregateTag = builder.genNewBindTag()
	ctx.projectTag = builder.genNewBindTag()
	ctx.windowTag = builder.genNewBindTag()
	ctx.sampleTag = builder.genNewBindTag()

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
			if !ctx.releasedTimeWindowPlacement {
				// A legacy-generation persisted relation expansion keeps the released
				// TimeWindow ownership: the incoming root clause remains authoritative
				// and this peeled wrapper's TimeWindow is neither adopted nor
				// duplicate-checked, matching the released ordinary binder.
				if selectClause.Select.TimeWindow != nil {
					if astTimeWindow != nil {
						return 0, moerr.NewSyntaxError(builder.GetContext(), "multiple time window clauses not allowed")
					}
					astTimeWindow = selectClause.Select.TimeWindow
				}
			}
			stmt = selectClause.Select
			if stmt.SelectLockInfo != nil {
				effectiveSelectLockInfo = stmt.SelectLockInfo
			}

			// Parentheses share the query block, but each WITH introduces
			// a lexical declaration layer. Preserve the enclosing map before
			// preprocessCte replaces it, including its declaration identities.
			if stmt.With != nil && len(ctx.cteByName) != 0 {
				ctx.parent = newCTEDeclarationContext(builder, ctx)
			}
			err = builder.preprocessCte(stmt, ctx)
			if err != nil {
				return 0, err
			}
		} else {
			break
		}
	}

	// Resolve numeric assignment targets against the projection's lexical
	// scope, after every enclosing WITH has been registered.
	seedPreparedNumericAggregateTableProjectionTypes(builder, stmt, astOrderBy, ctx)
	seedNumericTableProjectionTypes(builder, stmt, ctx)
	seedNumericCteProjectionTypes(builder, ctx)

	// The effective time window is only known after the parenthesized body is
	// unwrapped: the clause can live on the inner select while bindSelect's
	// stmt parameter is the outer wrapper. Adopt
	// it above like ORDER BY/LIMIT/BY RANK, then initialize time-window
	// binding state from the effective clause.
	if astTimeWindow != nil {
		if err = validateTimeWindowIntervalUnits(builder.GetContext(), astTimeWindow); err != nil {
			return
		}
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

	selectLockMode := lockpb.LockMode_Exclusive
	selectLockNoWait := false
	selectLockSkipLocked := false
	if effectiveSelectLockInfo != nil {
		switch effectiveSelectLockInfo.LockType {
		case tree.SelectLockForUpdate:
			builder.isForUpdate = true
		case tree.SelectLockForUpdateNoWait:
			builder.isForUpdate = true
			selectLockNoWait = true
		case tree.SelectLockForShare:
			builder.isForUpdate = true
			selectLockMode = lockpb.LockMode_Shared
		case tree.SelectLockForShareNoWait:
			builder.isForUpdate = true
			selectLockMode = lockpb.LockMode_Shared
			selectLockNoWait = true
		case tree.SelectLockForShareSkipLocked:
			builder.isForUpdate = true
			selectLockMode = lockpb.LockMode_Shared
			selectLockSkipLocked = true
		}
	}

	switch selectClause := stmt.Select.(type) {
	case *tree.SelectClause:
		expandedSelectClause = selectClause
		if err = validateQueryBlockWindowCount(builder.GetContext(), selectClause, astOrderBy); err != nil {
			return 0, err
		}
		selectClause, astOrderBy, err = expandNamedWindowReferences(builder.GetContext(), selectClause, astOrderBy)
		if err != nil {
			return 0, err
		}
		// Keep the query-block aggregate state active while HAVING, SELECT
		// projection, and ORDER BY are bound. bindSelectClause initializes the
		// state after the pre-aggregation WHERE has been bound, so correlated
		// columns in WHERE remain tied to the raw input rather than being
		// classified as aggregate outputs. The aggregate-input correlation flag
		// remains use-site-specific and prevents this state from classifying
		// per-row aggregate arguments as bare output columns.
		previousPendingAggregateQuery := ctx.pendingAggregateQuery
		defer func() {
			ctx.pendingAggregateQuery = previousPendingAggregateQuery
		}()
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
		sortRollupCandidate := isRoot &&
			selectClause.GroupBy != nil &&
			selectClause.GroupBy.Rollup &&
			// DISTINCT must stay on the legacy grouping-set path until its
			// pre-dedup normalization converts grouping sentinels to SQL NULL.
			// Sort rollup preserves the grouping bitmap for GROUPING(), so
			// sending it directly to DISTINCT would keep source NULL and
			// rollup NULL as different hash keys.
			!selectClause.Distinct &&
			// SAMPLE owns a separate node, so it cannot produce the additional
			// prefixes after sort rollup suppresses grouping-set expansion.
			!selectClauseHasSampleExpr(selectClause) &&
			builder.sortRollupMode() != 2 &&
			len(selectClause.GroupBy.GroupByExprsList) == 1 &&
			sortRollupSourceEligible(selectClause.From.Tables) &&
			sortRollupGroupingListEligible(
				selectClause.GroupBy.GroupByExprsList[0], selectClause.Exprs) &&
			sortRollupAggregateOrderEligible(
				selectClause.Exprs,
				sortRollupAdditionalExprs(selectClause.Having, astOrderBy)...) &&
			len(selectClause.Windows) == 0 &&
			!sortRollupSelectHasWindow(selectClause, astOrderBy)
		useSortRollup := false
		if sortRollupCandidate {
			if builder.sortRollupMode() == 1 {
				// Forced sort still has to pass the semantic/type probe, but
				// does not pay for a statistics read or WHERE probe.
				useSortRollup = builder.sortRollupGroupingTypesEligible(
					ctx,
					selectClause.From.Tables,
					selectClause.GroupBy.GroupByExprsList[0],
					isRoot)
			} else {
				// The automatic path performs the type and statistics probe once;
				// an unsupported type or unknown statistics falls back to hash.
				useSortRollup = builder.chooseSortRollup(
					ctx,
					selectClause.From.Tables,
					selectClause.Where,
					selectClause.GroupBy.GroupByExprsList[0],
					selectClause.Exprs,
					selectClause.Having,
					astOrderBy,
					isRoot)
			}
		}
		if useSortRollup {
			ctx.sortRollup = true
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
			if len(groupByExprsList) > 1 && !selectClause.GroupBy.Apart && !useSortRollup {
				recordSelectHeadings(selectClause.Exprs)
				if rewrittenSelect, hasWindow, rewriteErr := rewriteRollupWindowSelectWithHeadingProvenance(ctx, selectClause, astOrderBy, astLimit, astRankOption); hasWindow {
					if rewriteErr != nil {
						return 0, rewriteErr
					}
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
				// SAMPLE already emits no rows on empty input and cannot mix with
				// the ordinary aggregate used by the ROLLUP guard.
				guardEmptyInput := selectClause.GroupBy.Rollup && !selectClauseHasSampleExpr(selectClause)
				selectStmts := make([]*tree.SelectClause, groupingCount)
				if groupingCount > 1 {
					for i, list := range groupByExprsList {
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
							Having:  groupingSetBranchHaving(selectClause.Having, guardEmptyInput),
							Windows: selectClause.Windows,
							Option:  selectClause.Option,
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
				leftClause.GeneratedByGroupingSet = true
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
					true,
				); err != nil {
					return
				}
				if isRoot {
					builder.qry.Headings = append(builder.qry.Headings, ctx.headings...)
				}
				groupingCapturedClause := expandedSelectClause
				if authoredClause, ok := builder.clauseCorrespondence[expandedSelectClause]; ok {
					groupingCapturedClause = authoredClause
				}
				for i, branch := range selectStmts {
					if authoredBranch, ok := builder.clauseCorrespondence[branch]; ok {
						selectStmts[i] = authoredBranch
					}
				}
				captureGroupingSetViewStarExpansion(ctx, groupingCapturedClause, selectStmts, hiddenResultLen)
				return
			}
		}

		if nodeID, selectList, lockNode, notCacheable, boundTimeWindowGroupBy, havingBinder, boundHavingList, err = builder.bindSelectClause(
			ctx,
			selectClause,
			astOrderBy,
			astLimit,
			astTimeWindow,
			helpFunc,
			selectLockMode,
			selectLockNoWait,
			selectLockSkipLocked,
			isRoot,
		); err != nil {
			return
		}
		if len(selectClause.OrderBySourceProbes) > 0 {
			if err = resolveRollupWindowOrderSourceProbes(builder.GetContext(), astOrderBy, selectClause.OrderBySourceProbes); err != nil {
				return
			}
		}
		if selectClause.Having != nil {
			astHaving = selectClause.Having
			rollupFilter = astHaving.RollupHaving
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
	// Capture the visible projection for view definitions. SAMPLE(*) expands to
	// sampled columns while binding, so the persisted AST must keep SAMPLE but
	// replace its wildcard with the columns visible at CREATE VIEW time.
	if ctx.captureViewStarExpansion && expandedSelectClause != nil {
		if ctx.expandedSelectLists == nil {
			ctx.expandedSelectLists = make(map[*tree.SelectClause]tree.SelectExprs)
		}
		sampleStarColumns, captureErr := sampleStarColumnsForView(builder, ctx, expandedSelectClause)
		if captureErr != nil {
			err = captureErr
			return
		}
		headings := ctx.headings
		if len(headings) > len(selectList) {
			headings = headings[len(headings)-len(selectList):]
		}
		captureClause := expandedSelectClause
		capturedExprs := selectList
		capturedHeadings := headings
		if authoredClause, ok := builder.clauseCorrespondence[expandedSelectClause]; ok {
			// A paginated view binds its authored star through the wrap copy:
			// the freeze walk looks the expansion up on the authored clause,
			// so the capture records the authored identity.
			captureClause = authoredClause
			// An authored clause whose own projection
			// outputs no star and no SAMPLE wildcard must never persist a
			// WIDER capture than its authored slots. A pagination-fallback
			// clone carries unprojected sort names as trailing plumbing for
			// its own derived boundary, and the stable walk treats a length
			// mismatch as an expansion, replacing the authored projection
			// with the widened list - changing the stored view's output
			// arity (20301 at reopen). The live execution projection and
			// its headings stay COMPLETE (bindProjection and bindOrderBy
			// consume the full carried projection); only the capture
			// derives a separate visible slice, taking exactly the FIRST
			// authored slots - the carry appends at the tail, so first-slot
			// slicing preserves every carried slot's provenance - while
			// genuine star and SAMPLE wildcards keep their full expansion.
			if visibleHeadings := expandedSelectClause.PaginationVisibleHeadings; len(visibleHeadings) > 0 && !selectClauseHasSampleExpr(authoredClause) {
				// The clone has already expanded its authored stars into
				// positional aliases. Freeze exactly those visible slots with
				// the original headings, never the generated carry plumbing.
				visible := len(visibleHeadings)
				if visible > len(selectList) {
					err = moerr.NewInternalError(builder.GetContext(), "pagination capture lost visible projection slots")
					return
				}
				capturedExprs = cloneTreeSelectExprs(selectList[:visible])
				capturedHeadings = visibleHeadings
				for i := range capturedExprs {
					capturedExprs[i].As = tree.NewCStr(visibleHeadings[i], 1)
				}
			} else if !selectClauseOutputHasStar(authoredClause) &&
				!selectClauseHasSampleExpr(authoredClause) &&
				len(selectList) > len(authoredClause.Exprs) {
				visible := len(authoredClause.Exprs)
				capturedExprs = capturedExprs[:visible]
				if len(capturedHeadings) > visible {
					capturedHeadings = capturedHeadings[:visible]
				}
			}
		}
		ctx.expandedSelectLists[captureClause] = cloneViewSelectExprsForView(
			ctx,
			expandedSelectClause,
			capturedExprs,
			capturedHeadings,
			sampleStarColumns,
		)
	}

	if astTimeWindow != nil && boundTimeWindowGroupBy != nil {
		setTimeWindowBoundaryType(ctx, boundTimeWindowGroupBy.Typ, astTimeWindow)
	}

	// bind SELECT clause (Projection List)
	projectionBinder = NewProjectionBinder(builder, ctx, havingBinder)
	if resultLen, notCacheable, err = builder.bindProjection(ctx, projectionBinder, selectList, notCacheable); err != nil {
		return
	}
	if expandedSelectClause != nil {
		ctx.recordPaginationProjectedCarries(expandedSelectClause.PaginationCarryProbes, selectList)
	}
	var viewRawProjects []*plan.Expr
	if ctx.restoreViewMySQLSpecialTypes && astOrderBy != nil && !ctx.isDistinct &&
		len(ctx.groups) == 0 && len(ctx.aggregates) == 0 {
		for i := 0; i < resultLen; i++ {
			rawExpr, ok := transparentOutputSourceExpr(ctx.projects[i])
			if !ok {
				continue
			}
			if viewRawProjects == nil {
				viewRawProjects = make([]*plan.Expr, resultLen)
			}
			viewRawProjects[i] = DeepCopyExpr(rawExpr)
		}
	}

	// bind TIME WINDOW
	var fillType plan.Node_FillType
	var fillVals, fillCols []*Expr
	var interval, sliding, ts, wEnd, gapFillStart, gapFillEnd *Expr
	var boundTimeWindowOrderBy *plan.OrderBySpec
	if astTimeWindow != nil {
		if fillType, fillVals, fillCols, interval, sliding, ts, wEnd, gapFillStart, gapFillEnd, boundTimeWindowOrderBy, err = builder.bindTimeWindow(
			ctx,
			projectionBinder,
			astTimeWindow,
			boundTimeWindowGroupBy,
			helpFunc,
		); err != nil {
			return
		}
	}

	// bind ORDER BY clause
	var boundOrderBys []*plan.OrderBySpec
	if astOrderBy != nil {
		if boundOrderBys, err = builder.bindOrderBy(ctx, astOrderBy, projectionBinder, selectList); err != nil {
			return
		}
		if len(ctx.times) == 0 {
			var notNull []*plan.Expr
			if notNull, err = builder.vectorNotNullFilters(ctx, boundOrderBys, astRankOption != nil,
				astLimit != nil && astLimit.Count != nil); err != nil {
				return
			}
			if len(notNull) > 0 {
				nodeID = builder.appendWhereNode(ctx, nodeID, notNull, false)
			}
		}
	}
	if astTimeWindow != nil && astTimeWindow.Fill != nil {
		fillMode := astTimeWindow.Fill.Mode
		if fillMode != tree.FillNone && fillMode != tree.FillNull {
			finalFillCols := collectTimeWindowFillCols(ctx)
			if fillMode == tree.FillLinear {
				if err = builder.validateLinearFillTypes(finalFillCols); err != nil {
					return
				}
			}
			if len(finalFillCols) != len(fillCols) {
				fillType, fillVals, fillCols, err = builder.bindTimeWindowFill(ctx, projectionBinder, astTimeWindow)
				if err != nil {
					return
				}
			}
		}
	}
	if len(boundOrderBys) > 0 && len(viewRawProjects) > 0 {
		ctx.mysqlSpecialRawProjectPositions = make(map[int32]int32, len(viewRawProjects))
		for visiblePos, rawExpr := range viewRawProjects {
			if rawExpr == nil {
				continue
			}
			rawPos, appendErr := appendOrderByProjectExpr(ctx, rawExpr)
			if appendErr != nil {
				err = appendErr
				return
			}
			ctx.mysqlSpecialRawProjectPositions[int32(visiblePos)] = rawPos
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
	}
	// SELECT projection subqueries are flattened before this pagination is
	// attached to their plan. The cloned CTE domain may otherwise evaluate a
	// row that the final Top never consumes. Keep the demand scoped to this
	// bind rather than relying on the not-yet-present node.Limit/Offset.
	previousPagination := ctx.outerPaginationPending
	ctx.outerPaginationPending = previousPagination || boundCountExpr != nil || boundOffsetExpr != nil || rankOption != nil
	defer func() { ctx.outerPaginationPending = previousPagination }()

	// Keep the lock target collection in bindSelectClause, but attach the
	// LOCK_OP only after any row-level HAVING rewrite has been applied.  A
	// correlated HAVING is flattened into a MARK JOIN and FILTER; placing the
	// lock before that rewrite would make the lock consume rows that the final
	// predicate excludes.  Aggregate/sample plans keep their existing source
	// row locking placement below.
	appendLockNode := func() {
		if lockNode == nil {
			return
		}
		lockNode.Children[0] = nodeID
		nodeID = builder.appendNode(lockNode, ctx)
		lockNode = nil
	}

	if err = builder.finalizeGroupedBitCountRow(ctx, boundHavingList, boundOrderBys, fillVals, fillCols, boundTimeWindowOrderBy); err != nil {
		return
	}

	var preWindowHavingList []*plan.Expr
	var postTimeWindowHavingList []*plan.Expr
	if len(boundHavingList) > 0 && len(ctx.windows) > 0 && len(ctx.times) == 0 {
		preWindowHavingList, _ = splitWindowDependentHavingFilters(boundHavingList, ctx.windowTag)
	}
	deferLockForHaving := lockNode != nil &&
		!ctx.sampleFunc.hasSampleFunc &&
		len(ctx.groups) == 0 && len(ctx.aggregates) == 0 && len(ctx.times) == 0 &&
		len(boundHavingList) > 0 && (len(ctx.windows) == 0 || len(preWindowHavingList) > 0)
	if !deferLockForHaving {
		appendLockNode()
	}

	if ctx.sampleFunc.hasSampleFunc {
		for i, expr := range ctx.sampleFunc.columns {
			ctx.sampleFunc.columns[i], err = builder.bindDependentJoinCondition(expr)
			if err != nil {
				return 0, err
			}
		}
		for _, group := range ctx.groups {
			if hasSubquery(group) {
				return 0, moerr.NewNYI(builder.GetContext(), "subquery in GROUP BY with SAMPLE")
			}
		}
		// return err if it's not a legal SAMPLE function.
		if err = validSample(ctx, builder); err != nil {
			return 0, err
		}
	} else {
		// sample can ignore these check because it supports the sql like 'select a, b, sample(c) from t group by a' whose b is not in group by clause.
		if (len(ctx.groups) > 0 || len(ctx.aggregates) > 0 || len(ctx.times) > 0) && len(projectionBinder.boundCols) > 0 {
			if !builder.mysqlCompatible {
				if builder.mysqlFullGroupByCompat {
					if rejectedColumn, rejected := builder.mysqlFullGroupByRejectedColumn(ctx, projectionBinder.boundCols); rejected {
						return 0, moerr.NewSyntaxErrorf(builder.GetContext(), "column %q must appear in the GROUP BY clause or be used in an aggregate function", rejectedColumn)
					}
				} else {
					return 0, moerr.NewSyntaxErrorf(builder.GetContext(), "column %q must appear in the GROUP BY clause or be used in an aggregate function", projectionBinder.boundCols[0].name)
				}
			}

			// For MySQL compatibility, wrap bare ColRefs in any_value()
			for i, proj := range ctx.projects {
				field := enumSetResultTypeFromProvenance(ctx.outputColumnProvenanceForProject(int32(i)))
				ctx.projects[i] = builder.wrapBareColRefsInAnyValue(proj, ctx)
				if field != nil {
					provenance := ctx.outputColumnProvenanceForProject(int32(i))
					provenance.EnumSetResultType = field
					ctx.setOutputColumnProvenance(int32(i), provenance)
				}
			}
			// Window functions run above AGG, so their raw argument, partition,
			// and ordering expressions must be materialized by the aggregate
			// stage as well. The final projection retains windowTag references.
			for i, window := range ctx.windows {
				ctx.windows[i] = builder.wrapBareColRefsInAnyValue(window, ctx)
			}
		}
	}

	// FIXME: delete this when SINGLE join is ready
	if len(ctx.groups) == 0 && len(ctx.aggregates) > 0 {
		ctx.hasSingleRow = true
	}

	// All aggregate consumers in this query block are bound now. Compact exact
	// affine SUM families before aggregate arguments are flattened and the AGG
	// node fixes their physical slot layout.
	aggregateOrderBys := slices.Clone(boundOrderBys)
	if boundTimeWindowOrderBy != nil {
		aggregateOrderBys = append(aggregateOrderBys, boundTimeWindowOrderBy)
	}
	aggregateConsumers := [][]*plan.Expr{
		ctx.projects, ctx.windows, ctx.times, boundHavingList, fillVals, fillCols,
	}
	builder.rewriteAffineSumFamilies(ctx, aggregateConsumers, aggregateOrderBys)
	if astTimeWindow == nil {
		builder.pruneDerivedGroupBy(ctx, aggregateConsumers, aggregateOrderBys)
	}

	// GROUP BY expressions are evaluated by the AGG over its input, so
	// materialize scalar subqueries into that input before fixing the group-key
	// layout. Projection, alias, and ordinal references already point at the
	// corresponding group position and do not need to be rebound.
	if !ctx.sampleFunc.hasSampleFunc && !ctx.bindingRecurQueryBlock() {
		for i, group := range ctx.groups {
			if nodeID, ctx.groups[i], err = builder.flattenSubqueries(nodeID, group, ctx); err != nil {
				return
			}
		}

		// Flatten aggregate argument subqueries before building the AGG node.
		for i, agg := range ctx.aggregates {
			if nodeID, ctx.aggregates[i], err = builder.flattenSubqueries(nodeID, agg, ctx); err != nil {
				return
			}
		}
	}

	// append AGG node or SAMPLE node
	if ctx.sampleFunc.hasSampleFunc {
		if nodeID, err = builder.appendSampleNode(ctx, nodeID, boundHavingList); err != nil {
			return
		}
	} else if len(ctx.groups) > 0 || len(ctx.aggregates) > 0 {
		// The frontend passes the executable SELECT owner only to the initial
		// bind. Nested SELECTs, write sources and persisted definitions remain
		// on the existing HAVING path.
		scalarHaving := isRoot && owner != nil && owner == stmt &&
			!stmt.IsPerform && stmt.Ep == nil && len(stmt.IntoVars) == 0 && !stmt.DeprecatedInto &&
			effectiveSelectLockInfo == nil && astTimeWindow == nil && astRankOption == nil &&
			len(ctx.windows) == 0 && !rollupFilter &&
			!builder.matrixOneNativeMode && builder.zeroScalarPolicy == zeroScalarExecutable &&
			builder.queryPublication == nil && isBareScalarHavingWithSimpleGroup(expandedSelectClause) &&
			!defines.IsNoEvaluationViewBinding(builder.GetContext()) &&
			builder.GetContext().Value(viewSchemaContextKey{}) == nil
		if nodeID, postTimeWindowHavingList, err = builder.appendAggNodeWithScalarHaving(ctx, nodeID, boundHavingList, rollupFilter, scalarHaving); err != nil {
			return
		}
		if expandedSelectClause != nil && astLimit == nil && astRankOption == nil {
			ctx.recordGroupedAnyValueHaving(expandedSelectClause.GroupBy, astHaving)
		}
		if astOrderBy == nil && astLimit == nil && astRankOption == nil {
			builder.recordGroupedExtremumHaving(ctx, nodeID, astHaving)
		}
	} else if len(boundHavingList) > 0 && len(ctx.windows) == 0 && len(ctx.times) == 0 {
		if nodeID, err = builder.appendNonAggregateHavingNode(ctx, nodeID, boundHavingList); err != nil {
			return
		}
		if deferLockForHaving {
			// Keep the cardinality-changing HAVING above the lock.  The filter
			// optimizer must not push it through LOCK_OP and widen the lock scope.
			builder.qry.Nodes[nodeID].FilterIsBarrier = true
		}
		appendLockNode()
	} else if len(boundHavingList) > 0 && len(ctx.windows) > 0 && len(ctx.times) == 0 {
		if len(preWindowHavingList) > 0 {
			if nodeID, err = builder.appendNonAggregateHavingNode(ctx, nodeID, preWindowHavingList); err != nil {
				return
			}
			if deferLockForHaving {
				builder.qry.Nodes[nodeID].FilterIsBarrier = true
			}
			appendLockNode()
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
			interval, sliding, ts, wEnd, gapFillStart, gapFillEnd,
			astTimeWindow,
		); err != nil {
			return
		}
		if len(postTimeWindowHavingList) > 0 {
			if nodeID, err = builder.appendNonAggregateHavingNode(ctx, nodeID, postTimeWindowHavingList); err != nil {
				return
			}
			// Keep HAVING-only time-window aggregates through FILL. The filter
			// references the aggregate after the FILL node; allowing pushdown to
			// the TIME_WINDOW node makes FILL prune the matching positional slot.
			builder.qry.Nodes[nodeID].FilterIsBarrier = true
		}
	}

	// append WINDOW node
	if len(ctx.windows) > 0 {
		if nodeID, err = builder.appendWindowNode(ctx, nodeID, boundHavingList); err != nil {
			return
		}
	}

	// A DISTINCT query keeps one representative row per equality key. Carry
	// the ENUM storage value of that row to an enclosing query, since its
	// displayed label cannot distinguish ordinal zero from an empty member.
	if ctx.isDistinct && !isRoot && len(ctx.groups) == 0 && len(ctx.aggregates) == 0 && !ctx.normalizeGroupingSetDistinct {
		for i := 0; i < resultLen; i++ {
			raw, ok := storedMySQLSpecialTypeExpr(ctx.projects[i])
			if !ok || !isEnumPlanType(&raw.Typ) {
				continue
			}
			var pos int32
			pos, err = appendOrderByProjectExpr(ctx, DeepCopyExpr(raw))
			if err != nil {
				return
			}
			if ctx.mysqlSpecialRawProjectPositions == nil {
				ctx.mysqlSpecialRawProjectPositions = make(map[int32]int32)
			}
			ctx.mysqlSpecialRawProjectPositions[int32(i)] = pos
		}
	}

	// append PROJECT node
	if ctx.normalizeGroupingSetDistinct {
		nodeID, err = builder.appendGroupingSetDistinctProjectionNode(ctx, nodeID, resultLen, notCacheable)
	} else {
		nodeID, err = builder.appendProjectionNode(ctx, nodeID, notCacheable)
	}
	if err != nil {
		return
	}

	// append DISTINCT node
	resultSourceTag := ctx.projectTag
	if ctx.isDistinct {
		nodeID, err = builder.appendDistinctNode(ctx, nodeID)
		if err != nil {
			return
		}
		if len(boundOrderBys) > 0 {
			if nodeID, resultSourceTag, err = builder.appendDistinctOrderProjectionNode(ctx, nodeID, boundOrderBys); err != nil {
				return
			}
		}
	}
	if len(ctx.groups) > 0 || ctx.isDistinct || boundCountExpr != nil || boundOffsetExpr != nil {
		for i := 0; i < resultLen; i++ {
			// Ordered selectors retain the winning row's exact storage value.
			if _, retained := ctx.mysqlSpecialRawProjectPositions[int32(i)]; retained && ctx.sampleFunc.direction != tree.DefaultDirection {
				continue
			}
			if typ := mysqlSpecialTypeFromProvenance(ctx.outputColumnProvenanceForProject(int32(i))); typ != nil {
				ctx.setMySQLSpecialCanonicalType(int32(i), typ)
			}
		}
	}

	// append SORT node (include limit, offset)
	if len(boundOrderBys) > 0 {
		nodeID = builder.appendSortNode(ctx, nodeID, boundOrderBys)
	}

	// attach limit/offset to last node
	if boundCountExpr != nil || boundOffsetExpr != nil || rankOption != nil {
		ctx.hasLimitOrOffset = true
		node := builder.qry.Nodes[nodeID]

		node.Limit = boundCountExpr
		node.Offset = boundOffsetExpr
		if rankOption != nil {
			node.RankOption = rankOption
		}
	}

	// append result PROJECT node
	if builder.qry.Nodes[nodeID].NodeType != plan.Node_PROJECT || ((isRoot || ctx.sampleFunc.direction != tree.DefaultDirection) && len(ctx.projects) > resultLen) {
		nodeID = builder.appendResultProjectionNode(ctx, nodeID, resultLen, resultSourceTag)
	} else {
		ctx.results = ctx.projects
	}

	if isRoot {
		builder.qry.Headings = append(builder.qry.Headings, ctx.headings...)
	}

	return
}

func sortRollupSelectHasWindow(selectClause *tree.SelectClause, orderBy tree.OrderBy) bool {
	if selectClause == nil {
		return false
	}
	for _, expr := range selectClause.Exprs {
		if rollupWindowExprContainsWindow(expr.Expr) {
			return true
		}
	}
	for _, order := range orderBy {
		if order != nil && rollupWindowExprContainsWindow(order.Expr) {
			return true
		}
	}
	return selectClause.Having != nil &&
		rollupWindowExprContainsWindow(selectClause.Having.Expr)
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
	if isNumericProjectionPageStar(builder, clause, sources) {
		sources[0].targets = ctx.numericProjectionTypes
		return storeNumericProjectionSourceTargets(ctx, sources, false)
	}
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
		switch expr := unwrapParenExpr(selectExpr.Expr).(type) {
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
			ctx.numericTableProjectionTypes = make(map[*tree.Select][]Type)
		}
		if ctx.numericTableProjectionAmbiguous == nil {
			ctx.numericTableProjectionAmbiguous = make(map[*tree.Select][]bool)
		}
		// Multiple references to a declaration share targets. A same-name
		// declaration in another WITH has its own projection.
		if storeNumericTableProjectionTargetsWithMerge(
			ctx.numericTableProjectionTypes, ctx.numericTableProjectionAmbiguous,
			sources[i].source, sources[i].targets, mergeCompatibleNumericTargets,
		) && sources[i].sourceName != "" {
			changed = append(changed, sources[i].sourceName)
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
	orderBy tree.OrderBy,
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
	for _, order := range orderBy {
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
	if !isNumericAssignmentTarget(outer) {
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
		// Match doUnfoldStar even when the only USING key is hidden.
		_, explicitUsing := expr.Cond.(*tree.UsingJoinCond)
		if expr.JoinType == tree.JOIN_TYPE_NATURAL_RIGHT || expr.JoinType == tree.JOIN_TYPE_RIGHT && explicitUsing {
			left, right = right, left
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
			if expr.JoinType == tree.JOIN_TYPE_FULL || expr.JoinType == tree.JOIN_TYPE_NATURAL_FULL {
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
		outputs := make([]numericProjectionStarOutput, 0, len(sources[source].outputNames))
		for pos, name := range visibleStarColumns(sources[source].outputNames) {
			outputs = append(outputs, numericProjectionStarOutput{
				name: name,
				refs: []numericProjectionStarRef{{source: source, pos: pos}},
			})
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
		columns := make([]string, 0, len(cond.Cols))
		for _, col := range cond.Cols {
			name := strings.ToLower(string(col))
			if !catalog.ContainExternalHidenCol(name) {
				columns = append(columns, name)
			}
		}
		if len(columns) <= 1 {
			return columns, true
		}
		switch join.JoinType {
		case "", tree.JOIN_TYPE_INNER, tree.JOIN_TYPE_LEFT, tree.JOIN_TYPE_RIGHT, tree.JOIN_TYPE_CROSS, tree.JOIN_TYPE_STRAIGHT:
			// RIGHT has already swapped the operands in numericProjectionStarOutputs.
			pending := make(map[string]bool, len(columns))
			for _, name := range columns {
				pending[name] = true
			}
			columns = columns[:0]
			for _, output := range left {
				if pending[output.name] {
					columns = append(columns, output.name)
					delete(pending, output.name)
				}
			}
			if len(pending) != 0 {
				return nil, false
			}
		}
		return columns, true
	}
	if join.JoinType != tree.JOIN_TYPE_NATURAL && join.JoinType != tree.JOIN_TYPE_NATURAL_LEFT &&
		join.JoinType != tree.JOIN_TYPE_NATURAL_RIGHT && join.JoinType != tree.JOIN_TYPE_NATURAL_FULL {
		return nil, true
	}
	columns := make([]string, 0)
	seen := make(map[string]bool)
	for _, output := range left {
		if output.name == "" || seen[output.name] {
			continue
		}
		if _, ok := uniqueNumericStarOutput(right, output.name); ok {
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
	return left.Id == right.Id && left.Width == right.Width && left.Scale == right.Scale && left.Enumvalues == right.Enumvalues
}

func mergeNumericProjectionTargets(left, right Type) (Type, bool) {
	if !isNumericAssignmentTarget(left) || !isNumericAssignmentTarget(right) {
		return Type{}, false
	}
	resolved, ok := function.InferNumericParameterType(
		[]types.Type{makeTypeByPlan2Type(left), makeTypeByPlan2Type(right)}, nil,
	)
	if !ok {
		return Type{}, false
	}
	return makePlan2Type(&resolved), true
}

func storeNumericTableProjectionTargetsWithMerge(
	targetsByTable map[*tree.Select][]Type,
	ambiguousByTable map[*tree.Select][]bool,
	key *tree.Select,
	targets []Type,
	mergeCompatibleNumericTargets bool,
) bool {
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

// Only a generated page's bare star forwards every derived slot by
// ordinal, including aliases like __mo_filepath. Registered trim pages
// have explicit projections and use the ordinary column mapping.
func isNumericProjectionPageStar(builder *QueryBuilder, clause *tree.SelectClause, sources []numericProjectionSourceInfo) bool {
	if builder == nil || !builder.syntheticPageClauses[clause] || len(clause.Exprs) != 1 ||
		len(sources) != 1 || sources[0].source == nil {
		return false
	}
	_, star := clause.Exprs[0].Expr.(tree.UnqualifiedStar)
	input, ok := clause.From.Tables[0].(*tree.AliasedTableExpr)
	return star && ok && numericProjectionTableSelect(input.Expr) == sources[0].source
}

type numericProjectionSourceInfo struct {
	source                        *tree.Select
	tableFunc                     *tree.TableFunction
	sourceName                    string
	sourceSchema                  string
	deferMetadata                 bool
	alias                         string
	aliasCols                     tree.IdentifierList
	outputNames                   []string
	outputKnown                   bool
	targets                       []Type
	targetAmbiguous               []bool
	mergeCompatibleNumericTargets bool
}

func numericPhysicalTableVisibleCols(builder *QueryBuilder, source numericProjectionSourceInfo, ctx *BindContext) []*plan.ColDef {
	if builder == nil || ctx == nil || source.deferMetadata {
		return nil
	}
	schema := source.sourceSchema
	if schema == "" {
		schema = ctx.defaultDatabase
	}
	if schema == "" {
		schema = builder.compCtx.DefaultDatabase()
	}
	if state, _ := builder.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state != nil && state.planning && state.depth == 0 {
		// This optional name/type probe can run before buildTable, including
		// for a plain prepared SELECT. It is still a user-root catalog read.
		if err := state.authorizeRoot(schema, source.sourceName, ctx.snapshot); err != nil {
			return nil
		}
	}
	_, tableDef, err := builder.compCtx.Resolve(schema, source.sourceName, ctx.snapshot, nil)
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

func numericPhysicalTableOutputNames(builder *QueryBuilder, source numericProjectionSourceInfo, ctx *BindContext) []string {
	cols := numericPhysicalTableVisibleCols(builder, source, ctx)
	if cols == nil {
		return nil
	}
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = strings.ToLower(col.Name)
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
	case *tree.TableFunction:
		if alias == "" && expr.Func != nil && expr.Id() == moChangedTablesName {
			alias = moChangedTablesName
		}
		return []numericProjectionSourceInfo{{tableFunc: expr, alias: alias, aliasCols: aliasCols}}
	case *tree.TableName:
		sourceName := string(expr.ObjectName)
		if isPlaceholderTableName(string(expr.SchemaName), sourceName) {
			return nil
		}
		if alias == "" {
			alias = sourceName
		}
		return []numericProjectionSourceInfo{{
			sourceName: sourceName, sourceSchema: string(expr.SchemaName), alias: alias, aliasCols: aliasCols,
			deferMetadata: expr.AtTsExpr != nil,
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
		source := &sources[i]
		// Time hints are resolved by the real binder before probing metadata.
		if source.deferMetadata {
			continue
		}
		var names []string
		var ref *CTERef
		if source.source == nil && source.sourceName != "" && source.sourceSchema == "" && ctx != nil {
			ref = ctx.findCTE(source.sourceName)
		}
		switch {
		case ref != nil:
			source.source = cteBodySelect(ref)
			names = numericProjectionCteSource(builder, owner, ctx, ref, visiting)
		case source.source != nil:
			names = numericProjectionOutputNames(builder, source.source, ctx, visiting)
		case source.tableFunc != nil && builder != nil:
			names = builder.tableFunctionOutputNames(source.tableFunc)
		case source.sourceName != "":
			names = numericPhysicalTableOutputNames(builder, *source, ctx)
		}
		if names == nil && source.source != nil && source.sourceName == "" && len(source.aliasCols) > 0 {
			// buildTable requires exact alias arity for a derived SELECT.
			// Its aliases give the complete headings even before a snapshot binds.
			source.outputNames = make([]string, len(source.aliasCols))
			for i, col := range source.aliasCols {
				source.outputNames[i] = strings.ToLower(string(col))
			}
		} else {
			source.outputNames = applyDerivedAliasColumns(names, source.aliasCols, true)
		}
		source.outputKnown = source.outputNames != nil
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
	if source.With != nil && ctx != nil {
		ctx = numericCteBindingContext(ctx, nil)
		if !registerNumericCteDefinitions(source, ctx) {
			return nil
		}
	}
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
	case *tree.ValuesStatement:
		return valuesOutputNames(selectStmt.Rows)
	case *tree.ValuesClause:
		return valuesOutputNames(selectStmt.Rows)
	case *tree.Select:
		return numericProjectionOutputNames(builder, selectStmt, ctx, visiting)
	case *tree.ParenSelect:
		if selectStmt.Select != nil {
			return numericProjectionOutputNames(builder, selectStmt.Select, ctx, visiting)
		}
		return nil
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
			if isNumericProjectionPageStar(builder, clause, sources) {
				return sources[0].outputNames
			}
		}
		names := make([]string, 0, len(clause.Exprs))
		for _, expr := range clause.Exprs {
			if expr.As != nil && !expr.As.Empty() {
				names = append(names, strings.ToLower(expr.As.Origin()))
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
					for _, name := range visibleStarColumns(sources[sourceIdx].outputNames) {
						names = append(names, name)
					}
				} else {
					names = append(names, strings.ToLower(item.ColName()))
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
	builder *QueryBuilder,
	owner *tree.Select,
	ctx *BindContext,
	ref *CTERef,
	visiting map[*tree.Select]bool,
) []string {
	cte := ref.ast
	scope := numericCteBindingContext(ctx, ref)
	names := numericProjectionStatementOutputNames(builder, owner, cte.Stmt, scope, visiting)
	return applyCTEColumnList(names, cte.Name.Cols, true)
}

func cteBodySelect(ref *CTERef) *tree.Select {
	switch source := ref.ast.Stmt.(type) {
	case *tree.Select:
		return source
	case *tree.ParenSelect:
		return source.Select
	default:
		return nil
	}
}

// Numeric probes need lexical names, not the mutable bindings of a use site.
// Like bindNoRecursiveCte, inherit the use-site snapshot unless the CTE overrides it.
func numericCteBindingContext(ctx *BindContext, ref *CTERef) *BindContext {
	if ctx == nil {
		return nil
	}
	scope, snapshot, state := ctx, ctx.snapshot, ctx.cteState
	if ref != nil {
		state = CteBindState{cte: ref, cteBindType: CteBindTypeNonRecur}
		if ref.declarationCtx != nil {
			scope = ref.declarationCtx
		}
		if ref.snapshot != nil {
			snapshot = ref.snapshot
		}
	}
	return &BindContext{
		parent:           scope,
		defaultDatabase:  scope.defaultDatabase,
		lower:            scope.lower,
		snapshot:         snapshot,
		numericCteByName: scope.numericCteByName,
		cteState:         state,
		cteOwnerChain:    scope.cteOwnerChain,
	}
}

func registerNumericCteDefinitions(stmt *tree.Select, ctx *BindContext) bool {
	if stmt.With == nil {
		return true
	}
	refs, duplicate := cteReferences(stmt.With)
	if duplicate != "" {
		return false
	}
	definitions := make(map[string]*CTERef, len(ctx.numericCteByName)+len(stmt.With.CTEs))
	for name, ref := range ctx.numericCteByName {
		definitions[name] = ref
	}
	// Publish a new immutable lexical frame; inherited definitions keep their
	// original declaration frame when an inner WITH shadows one of its names.
	ctx.numericCteByName = definitions
	ctx.cteByName = refs
	declaration := numericCteBindingContext(ctx, nil)
	for name, ref := range refs {
		ref.declarationCtx = declaration
		definitions[name] = ref
	}
	return true
}

func seedNumericCteProjectionTypes(builder *QueryBuilder, ctx *BindContext) {
	if len(ctx.numericCteByName) == 0 || len(ctx.numericTableProjectionTypes) == 0 {
		return
	}
	type workItem struct {
		ref   *CTERef
		scope *BindContext
	}
	queue := make([]workItem, 0, len(ctx.numericCteByName))
	pending := make(map[*CTERef]bool, len(ctx.numericCteByName))
	for name := range ctx.numericCteByName {
		ref := ctx.findCTE(name)
		if ref != nil && len(ctx.numericTableProjectionTypes[cteBodySelect(ref)]) > 0 {
			queue = append(queue, workItem{ref, ctx})
			pending[ref] = true
		}
	}
	for len(queue) > 0 {
		item := queue[0]
		queue = queue[1:]
		ref, scope := item.ref, item.scope
		pending[ref] = false
		source := cteBodySelect(ref)
		targets := scope.numericTableProjectionTypes[source]
		if len(targets) == 0 {
			continue
		}
		subCtx := numericCteBindingContext(scope, ref)
		subCtx.numericProjectionTypes = targets
		subCtx.numericTableProjectionTypes = scope.numericTableProjectionTypes
		subCtx.numericTableProjectionAmbiguous = scope.numericTableProjectionAmbiguous
		if !registerNumericCteDefinitions(source, subCtx) {
			continue
		}
		for _, changed := range seedNumericTableProjectionTypes(builder, source, subCtx) {
			if next := subCtx.findCTE(changed); next != nil && !pending[next] {
				queue = append(queue, workItem{next, subCtx})
				pending[next] = true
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
		if qualifier != "" && !strings.EqualFold(qualifier, sources[i].alias) {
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
	for pos := range visibleStarColumns(source.outputNames) {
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
		if qualifier := name.TblName(); qualifier != "" && !strings.EqualFold(qualifier, sources[i].alias) {
			continue
		}
		for pos, outputName := range sources[i].outputNames {
			if !strings.EqualFold(outputName, name.ColName()) {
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
	rewritten, hasWindow, _ := rewriteRollupWindowSelectWithHeadingProvenance(
		nil, selectClause, astOrderBy, astLimit, astRankOption)
	return rewritten, hasWindow
}

// ROLLUP follows MySQL's empty-input contract. Apply the same row-count guard
// to every branch so aggregate binding stays identical for shared input plans.
// Keep fresh wrappers because a CTE declaration can be bound more than once.
func groupingSetBranchHaving(having *tree.Where, guardEmptyInput bool) *tree.Where {
	if having == nil && !guardEmptyInput {
		return nil
	}
	result := &tree.Where{Type: tree.AstHaving, RollupHaving: true}
	if having != nil {
		result.Expr = having.Expr
	}
	if guardEmptyInput {
		count := &tree.FuncExpr{
			Func:  tree.ResolvableFunctionReference{FunctionReference: tree.NewUnresolvedName(tree.NewCStr("count", 1))},
			Exprs: tree.Exprs{tree.NewNumVal("*", "*", false, tree.P_star)},
		}
		positive := tree.NewComparisonExpr(tree.GREAT_THAN, count, tree.NewNumVal(int64(0), "0", false, tree.P_int64))
		if result.Expr == nil {
			result.Expr = positive
		} else {
			result.Expr = tree.NewAndExpr(tree.NewParentExpr(result.Expr), positive)
		}
	}
	return result
}

func rewriteRollupWindowSelectWithHeadingProvenance(
	ctx *BindContext,
	selectClause *tree.SelectClause,
	astOrderBy tree.OrderBy,
	astLimit *tree.Limit,
	astRankOption *tree.RankOption,
) (*tree.Select, bool, error) {
	if selectClause == nil {
		return nil, false, nil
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
		return nil, false, nil
	}
	if selectClause.GroupBy == nil || selectClause.GroupBy.Apart ||
		len(selectClause.GroupBy.GroupByExprsList) <= 1 ||
		selectClause.Distinct ||
		(selectClause.Having != nil && rollupWindowExprContainsWindow(selectClause.Having.Expr)) {
		return nil, true, nil
	}

	rewriteState := newRollupWindowRewriteState(selectClause.Exprs)
	rewriteState.addGroupingSourceNames(selectClause.GroupBy.GroupByExprsList)
	outerExprs, ok := buildRollupWindowSelectExprs(selectClause.Exprs, rewriteState)
	if !ok {
		return nil, true, nil
	}
	groupingAliases := rollupWindowGroupingAliases(selectClause.Exprs, selectClause.GroupBy.GroupByExprsList)
	branchAliases := groupingAliases
	if selectClause.Having != nil {
		// Keep HAVING in the original FROM scope so AliasAfterColumn can resolve
		// source columns (including ambiguity) before SELECT aliases. Hidden
		// projections retain the original non-window aliases for the fallback.
		branchAliases = selectClause.Exprs
	}
	rewriteState.addBranchAliasExprs(branchAliases)
	rewrittenOrderBy, ok := rewriteRollupWindowOrderByWithNameAliases(astOrderBy, rewriteState, rewriteState.outputAliases)
	if !ok {
		return nil, true, nil
	}
	if len(rewriteState.innerExprs)+len(rewriteState.orderExprs) == 0 {
		_, ok = rewriteState.ensureInnerExpr(tree.NewNumVal(int64(1), "1", false, tree.P_int64))
		if !ok {
			return nil, true, nil
		}
	}

	groupingSets := selectClause.GroupBy.GroupByExprsList
	if len(groupingAliases) > 0 {
		var err error
		groupingSets, err = rewriteState.remapGroupingOrdinals(selectClause.Exprs, groupingSets)
		if err != nil {
			return nil, true, err
		}
	}
	groupingCount := len(groupingSets)
	guardEmptyInput := selectClause.GroupBy.Rollup && !selectClauseHasSampleExpr(selectClause)
	selectStmts := make([]*tree.SelectClause, groupingCount)
	originalOutputExprs := make([]tree.Expr, len(selectClause.Exprs))
	for i := range selectClause.Exprs {
		originalOutputExprs[i] = selectClause.Exprs[i].Expr
	}
	for i, list := range groupingSets {
		innerExprs := make(tree.SelectExprs, 0, len(rewriteState.innerExprs)+len(rewriteState.orderExprs))
		innerExprs = append(innerExprs, rewriteState.innerExprs...)
		innerExprs = append(innerExprs, rewriteState.orderExprs...)
		selectStmts[i] = &tree.SelectClause{
			Exprs:   innerExprs,
			From:    selectClause.From,
			Where:   selectClause.Where,
			Windows: selectClause.Windows,
			GroupBy: &tree.GroupByClause{
				GroupByExprsList:             groupingSets,
				GroupingSet:                  list,
				Apart:                        true,
				GroupingSetOrderHiddenCount:  len(rewriteState.orderExprs),
				GroupingSetOrderAliases:      rewriteState.orderAliases,
				GroupingSetOrderSourceProbes: rewriteState.sourceProbes,
				PreserveOrderSemanticKeys:    true,
				Cube:                         false,
				Rollup:                       false,
			},
			Having: groupingSetBranchHaving(selectClause.Having, guardEmptyInput),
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
	leftClause.GeneratedByGroupingSet = true

	derived := &tree.Select{Select: leftClause}
	rewritten := &tree.Select{
		Select: &tree.SelectClause{
			Distinct:             selectClause.Distinct,
			Exprs:                outerExprs,
			OrderByOriginalExprs: originalOutputExprs,
			OrderBySourceProbes:  rewriteState.sourceProbes,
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
	}
	if ctx != nil {
		ctx.integerPrecisionGeneratedSource = derived
		// The rewritten projection is bound immediately below this call. Reset
		// any metadata left by a previous bind of the same context so an ordinal
		// cannot accidentally describe a later, unrelated select list.
		ctx.generatedHeadingProvenance = nil
		if len(rewriteState.outputHeadingProvenance) > 0 {
			ctx.generatedHeadingProvenance = make(headingProvenanceMap, len(rewriteState.outputHeadingProvenance))
			for ordinal, provenance := range rewriteState.outputHeadingProvenance {
				ctx.generatedHeadingProvenance[ordinal] = cloneHeadingProvenance(provenance)
			}
		}
	}
	return rewritten, true, nil
}

const rollupWindowInternalAliasPrefix = "__mo_rollup_window_col_"

type rollupWindowRewriteState struct {
	innerExprs              tree.SelectExprs
	orderExprs              tree.SelectExprs
	exprAliases             map[tree.Expr]string
	outputAliases           map[string]string
	orderAliases            map[string][]tree.Expr
	sourceProbeAliases      map[string]string
	sourceProbes            map[string]*tree.GroupingSetOrderSourceProbe
	sourceNameAliases       map[string]string
	branchSourceNames       map[string]struct{}
	ambiguousSources        map[string]struct{}
	activeNameAliases       map[string]string
	activeOrderBy           bool
	usedAliases             map[string]struct{}
	outputHeadingProvenance headingProvenanceMap
	nextAlias               int
}

func newRollupWindowRewriteState(selectExprs tree.SelectExprs) *rollupWindowRewriteState {
	state := &rollupWindowRewriteState{
		innerExprs:         make(tree.SelectExprs, 0, len(selectExprs)),
		exprAliases:        make(map[tree.Expr]string),
		outputAliases:      make(map[string]string),
		orderAliases:       make(map[string][]tree.Expr),
		sourceProbeAliases: make(map[string]string),
		sourceProbes:       make(map[string]*tree.GroupingSetOrderSourceProbe),
		sourceNameAliases:  make(map[string]string),
		branchSourceNames:  make(map[string]struct{}),
		ambiguousSources:   make(map[string]struct{}),
		usedAliases:        make(map[string]struct{}),
	}
	for _, selectExpr := range selectExprs {
		if selectExpr.As != nil && !selectExpr.As.Empty() {
			alias := selectExpr.As.Origin()
			key := strings.ToLower(alias)
			state.usedAliases[key] = struct{}{}
			if _, exists := state.outputAliases[key]; !exists {
				state.outputAliases[key] = alias
			}
			state.orderAliases[key] = append(state.orderAliases[key], selectExpr.Expr)
		}
		if colName, ok := rollupWindowBareColumnName(selectExpr.Expr); ok {
			state.usedAliases[strings.ToLower(colName)] = struct{}{}
		}
	}
	return state
}

func (state *rollupWindowRewriteState) addGroupingSourceNames(groupingSets []tree.Exprs) {
	// ROLLUP and CUBE retain the original full grouping tuple among their
	// generated sets. Scan that tuple once instead of revisiting the same AST
	// nodes across every (exponentially many for CUBE) subset.
	var fullGroupingSet tree.Exprs
	for _, groupingSet := range groupingSets {
		if len(groupingSet) > len(fullGroupingSet) {
			fullGroupingSet = groupingSet
		}
	}
	for _, groupExpr := range fullGroupingSet {
		walkASTExpressions(groupExpr, func(expr tree.Expr) bool {
			if _, subquery := expr.(*tree.Subquery); subquery {
				return false
			}
			name, ok := expr.(*tree.UnresolvedName)
			if ok && !name.Star {
				state.branchSourceNames[strings.ToLower(name.ColNameOrigin())] = struct{}{}
			}
			return true
		})
	}
}

// Collect candidates before FROM binding; the branch binder still owns source
// precedence and ambiguity. Function names and subquery scopes are excluded.
func rollupWindowGroupingAliases(selectExprs tree.SelectExprs, groupingSets []tree.Exprs) tree.SelectExprs {
	names := make(map[string]struct{})
	for _, list := range groupingSets {
		for _, group := range list {
			walkASTExpressions(group, func(expr tree.Expr) bool {
				if _, subquery := expr.(*tree.Subquery); subquery {
					return false
				}
				if name, ok := expr.(*tree.UnresolvedName); ok && !name.Star && name.NumParts == 1 {
					names[name.ColName()] = struct{}{}
				}
				return true
			})
		}
	}
	var aliases tree.SelectExprs
	for _, expr := range selectExprs {
		if expr.As == nil || expr.As.Empty() || rollupWindowExprContainsWindow(expr.Expr) {
			continue
		}
		if _, referenced := names[expr.As.Compare()]; referenced {
			aliases = append(aliases, expr)
		}
	}
	return aliases
}

// Alias copies must not make an original ordinal select a different internal
// projection. Resolve it against the original output, then keep its identity
// through the existing materialized projection (including numeric literals).
func (state *rollupWindowRewriteState) remapGroupingOrdinals(selectExprs tree.SelectExprs, groupingSets []tree.Exprs) ([]tree.Exprs, error) {
	positions := make(map[string]int64, len(state.innerExprs))
	for i, expr := range state.innerExprs {
		positions[expr.As.Compare()] = int64(i + 1)
	}
	remapped := make([]tree.Exprs, len(groupingSets))
	for i, list := range groupingSets {
		remapped[i] = append(tree.Exprs(nil), list...)
		for j, group := range list {
			ordinal, ok := groupByOrdinalNumVal(group)
			if !ok {
				continue
			}
			pos, _ := ordinal.Int64()
			if ordinal.Negative() {
				pos = -pos
			}
			if pos < 1 || pos > int64(len(selectExprs)) {
				return nil, moerr.NewSyntaxErrorNoCtxf("GROUP BY position %v is not in select list", pos)
			}
			original := selectExprs[pos-1].Expr
			if rollupWindowExprContainsWindow(original) {
				return nil, moerr.NewInvalidInputNoCtx("GROUP BY clause cannot contain window functions")
			}
			alias, found := state.lookupExprAlias(original)
			mapped, exists := positions[alias]
			if !found || !exists {
				return nil, moerr.NewInternalErrorNoCtx("GROUP BY projection not found in ROLLUP window input")
			}
			remapped[i][j] = tree.NewNumVal(mapped, strconv.FormatInt(mapped, 10), false, tree.P_int64)
		}
	}
	return remapped, nil
}

func (state *rollupWindowRewriteState) addBranchAliasExprs(selectExprs tree.SelectExprs) {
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
		key := strings.ToLower(alias)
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

func (state *rollupWindowRewriteState) ensureInnerOrderExpr(expr tree.Expr) (string, bool) {
	if rollupWindowExprIsStar(expr) {
		return "", false
	}

	alias := state.newInternalAlias()
	state.orderExprs = append(state.orderExprs, tree.SelectExpr{
		Expr: expr,
		As:   tree.NewCStr(alias, 1),
	})
	state.addExprAlias(expr, alias)
	return alias, true
}

func (state *rollupWindowRewriteState) ensureInnerOrderSourceProbe(
	expr *tree.UnresolvedName,
	fallbackName string,
) (string, bool) {
	name := strings.ToLower(expr.ColNameOrigin())
	if alias, ok := state.sourceProbeAliases[name]; ok {
		return alias, true
	}

	alias, ok := state.ensureInnerOrderExpr(expr)
	if !ok {
		return "", false
	}
	state.sourceProbeAliases[name] = alias
	state.sourceProbes[strings.ToLower(alias)] = &tree.GroupingSetOrderSourceProbe{
		FallbackName: fallbackName,
	}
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
			if alias, exists := state.activeNameAliases[strings.ToLower(unresolvedName.ColNameOrigin())]; exists {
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
		if sourceName, sourceColumn := rollupWindowBareColumnName(selectExpr.Expr); sourceColumn {
			state.addSourceNameAlias(sourceName, alias)
		}
	}

	for i, selectExpr := range selectExprs {
		if rollupWindowExprContainsWindow(selectExpr.Expr) {
			rewrittenExpr, ok := rewriteRollupWindowExpr(selectExpr.Expr, state)
			if !ok {
				return nil, false
			}
			outputAlias, provenance := rollupWindowOutputAliasWithProvenance(selectExpr)
			if len(provenance.parts) > 0 {
				if state.outputHeadingProvenance == nil {
					state.outputHeadingProvenance = make(headingProvenanceMap)
				}
				state.outputHeadingProvenance[int32(i)] = provenance
			}
			outerExprs = append(outerExprs, tree.SelectExpr{
				Expr: rewrittenExpr,
				As:   outputAlias,
			})
			continue
		}

		outputAlias, provenance := rollupWindowOutputAliasWithProvenance(selectExpr)
		if len(provenance.parts) > 0 {
			if state.outputHeadingProvenance == nil {
				state.outputHeadingProvenance = make(headingProvenanceMap)
			}
			state.outputHeadingProvenance[int32(i)] = provenance
		}
		outerExprs = append(outerExprs, tree.SelectExpr{
			Expr: tree.NewUnresolvedColName(aliasesByIndex[i]),
			As:   outputAlias,
		})
	}

	return outerExprs, true
}

func (state *rollupWindowRewriteState) addSourceNameAlias(name, alias string) {
	key := strings.ToLower(name)
	state.branchSourceNames[key] = struct{}{}
	if _, ambiguous := state.ambiguousSources[key]; ambiguous {
		return
	}
	if _, exists := state.sourceNameAliases[key]; exists {
		delete(state.sourceNameAliases, key)
		state.ambiguousSources[key] = struct{}{}
		return
	}
	state.sourceNameAliases[key] = alias
}

func rollupWindowOutputAlias(selectExpr tree.SelectExpr) *tree.CStr {
	alias, _ := rollupWindowOutputAliasWithProvenance(selectExpr)
	return alias
}

func rollupWindowOutputAliasWithProvenance(selectExpr tree.SelectExpr) (*tree.CStr, headingProvenance) {
	if selectExpr.As != nil && !selectExpr.As.Empty() {
		return selectExpr.As, headingProvenance{}
	}
	if output, ok := graphSelectOutputOf(&selectExpr); ok {
		return tree.NewCStr(output.heading, 1), output.provenance
	}
	if colName, ok := rollupWindowBareColumnName(selectExpr.Expr); ok {
		return tree.NewCStr(colName, 1), headingProvenance{}
	}
	if output, ok := selectExpr.ImplicitOutput.(*selectOutputHeading); ok {
		return tree.NewCStr(output.heading, 1), output.provenance
	}
	expr := selectExpr.Expr
	for {
		parenExpr, ok := expr.(*tree.ParenExpr)
		if !ok {
			break
		}
		expr = parenExpr.Expr
	}
	if heading, ok := tree.NameConstHeading(expr); ok {
		return tree.NewCStr(legalUTF8GeneratedHeading(heading), 1), headingProvenance{}
	}
	heading, provenance := formatSelectExpressionHeading(expr)
	// This alias is the rewrite-GENERATED output heading: the rewritten outer
	// SELECT consumes it through the genuine-alias branch, which copies
	// As.Origin verbatim and bypasses the general generated-heading sanitizer.
	// Enforce the wire contract here, at the real producer of the generated
	// name; explicit user aliases and catalog column names above stay intact.
	return tree.NewCStr(legalUTF8GeneratedHeading(heading), 1), provenance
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
	if funcExpr, ok := expr.(*tree.FuncExpr); ok && funcExpr.WindowSpec != nil && state.activeOrderBy {
		previousOrderBy := state.activeOrderBy
		previousAliases := state.activeNameAliases
		state.activeOrderBy = false
		state.activeNameAliases = nil
		rewritten, ok := rewriteRollupWindowExpr(expr, state)
		state.activeNameAliases = previousAliases
		state.activeOrderBy = previousOrderBy
		return rewritten, ok
	}
	if state.activeOrderBy && !rollupWindowExprContainsWindow(expr) {
		switch expr.(type) {
		case *tree.NumVal, *tree.StrVal, *tree.TimeUnitExpr, *tree.ParamExpr, *tree.VarExpr:
			return expr, true
		}
		if unresolvedName, ok := expr.(*tree.UnresolvedName); ok && !unresolvedName.Star && unresolvedName.NumParts == 1 {
			name := strings.ToLower(unresolvedName.ColNameOrigin())
			if alias, exists := state.sourceNameAliases[name]; exists {
				return tree.NewUnresolvedColName(alias), true
			}
			if _, exists := state.branchSourceNames[name]; exists {
				alias, ok := state.ensureInnerOrderExpr(expr)
				if !ok {
					return nil, false
				}
				return tree.NewUnresolvedColName(alias), true
			}
			if fallbackName, exists := state.outputAliases[name]; exists {
				alias, ok := state.ensureInnerOrderSourceProbe(unresolvedName, fallbackName)
				if !ok {
					return nil, false
				}
				return tree.NewUnresolvedColName(alias), true
			}
		}
		if !state.orderExprNeedsOuterAlias(expr) {
			alias, ok := state.ensureInnerOrderExpr(expr)
			if !ok {
				return nil, false
			}
			return tree.NewUnresolvedColName(alias), true
		}
	}
	if funcExpr, ok := expr.(*tree.FuncExpr); ok && funcExpr.WindowSpec != nil && state.activeNameAliases != nil {
		return rewriteRollupWindowExprWithNameAliases(expr, state, nil)
	}
	if alias, ok := state.lookupExprAlias(expr); ok {
		return tree.NewUnresolvedColName(alias), true
	}

	switch e := expr.(type) {
	case *tree.FuncExpr:
		if rollupWindowFuncMustBeMaterialized(e) {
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
	case *tree.IsNullExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.IsNotNullExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.IsUnknownExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.IsNotUnknownExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.IsTrueExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.IsNotTrueExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.IsFalseExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.IsNotFalseExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.ExprList:
		exprs, ok := rewriteRollupWindowExprs(e.Exprs, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Exprs = exprs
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
	case *tree.BitCastExpr:
		child, ok := rewriteRollupWindowExpr(e.Expr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Expr = child
		return &next, true
	case *tree.SerialExtractExpr:
		serialExpr, ok := rewriteRollupWindowExpr(e.SerialExpr, state)
		if !ok {
			return nil, false
		}
		indexExpr, ok := rewriteRollupWindowExpr(e.IndexExpr, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.SerialExpr = serialExpr
		next.IndexExpr = indexExpr
		return &next, true
	case *tree.Tuple:
		exprs, ok := rewriteRollupWindowExprs(e.Exprs, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Exprs = exprs
		return &next, true
	case *tree.RangeCond:
		left, ok := rewriteRollupWindowExpr(e.Left, state)
		if !ok {
			return nil, false
		}
		from, ok := rewriteRollupWindowExpr(e.From, state)
		if !ok {
			return nil, false
		}
		to, ok := rewriteRollupWindowExpr(e.To, state)
		if !ok {
			return nil, false
		}
		next := *e
		next.Left = left
		next.From = from
		next.To = to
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
	case *tree.IntervalExpr:
		next := *e
		if e.Expr != nil {
			child, ok := rewriteRollupWindowExpr(e.Expr, state)
			if !ok {
				return nil, false
			}
			next.Expr = child
		}
		return &next, true
	case *tree.DefaultVal:
		if e.Expr != nil {
			alias, ok := state.ensureInnerExpr(expr)
			if !ok {
				return nil, false
			}
			return tree.NewUnresolvedColName(alias), true
		}
		return e, true
	case *tree.VarExpr:
		next := *e
		if e.Expr != nil {
			child, ok := rewriteRollupWindowExpr(e.Expr, state)
			if !ok {
				return nil, false
			}
			next.Expr = child
		}
		return &next, true
	case *tree.NumVal, *tree.StrVal, *tree.TimeUnitExpr, *tree.ParamExpr:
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

func (state *rollupWindowRewriteState) orderExprNeedsOuterAlias(expr tree.Expr) bool {
	needsOuter := false
	walkASTExpressions(expr, func(candidate tree.Expr) bool {
		if _, subquery := candidate.(*tree.Subquery); subquery {
			return false
		}
		if function, ok := candidate.(*tree.FuncExpr); ok && function.WindowSpec != nil {
			return false
		}
		name, ok := candidate.(*tree.UnresolvedName)
		if !ok || name.Star || name.NumParts != 1 {
			return !needsOuter
		}
		key := strings.ToLower(name.ColNameOrigin())
		_, outputAlias := state.outputAliases[key]
		_, branchSource := state.branchSourceNames[key]
		needsOuter = outputAlias && !branchSource
		return !needsOuter
	})
	return needsOuter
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

func rollupWindowFuncMustBeMaterialized(expr *tree.FuncExpr) bool {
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

func queryBlockHasPendingAggregate(isAggregate func(string) bool, selectList tree.SelectExprs, having *tree.Where, orderBy tree.OrderBy) bool {
	for _, item := range selectList {
		if exprHasPendingAggregate(isAggregate, item.Expr) {
			return true
		}
	}
	if having != nil && exprHasPendingAggregate(isAggregate, having.Expr) {
		return true
	}
	for _, order := range orderBy {
		if order != nil && exprHasPendingAggregate(isAggregate, order.Expr) {
			return true
		}
	}
	return false
}

// exprHasPendingAggregate reports whether astExpr calls an aggregate, by
// isAggregate of a function name, outside a subquery.
func exprHasPendingAggregate(isAggregate func(string) bool, astExpr tree.Expr) bool {
	found := false
	walkASTExpressions(astExpr, func(expr tree.Expr) bool {
		switch e := expr.(type) {
		case *tree.Subquery:
			return false
		case *tree.FuncExpr:
			funcRef, ok := e.Func.FunctionReference.(*tree.UnresolvedName)
			if ok && e.WindowSpec == nil && isAggregate(funcRef.ColName()) {
				found = true
				return false
			}
		}
		return !found
	})
	return found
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
	if len(orderBy) == 0 {
		return nil, true
	}

	rewrittenOrderBy := make(tree.OrderBy, len(orderBy))
	for i, order := range orderBy {
		rootExpr := unwrapParenExpr(order.Expr)
		name, topLevelName := rootExpr.(*tree.UnresolvedName)
		topLevelName = topLevelName && !name.Star && name.NumParts == 1

		var expr tree.Expr
		var ok bool
		if topLevelName {
			expr, ok = rewriteRollupWindowExprWithNameAliases(order.Expr, state, aliases)
		} else {
			previousOrderBy := state.activeOrderBy
			state.activeOrderBy = true
			expr, ok = rewriteRollupWindowExpr(order.Expr, state)
			state.activeOrderBy = previousOrderBy
		}
		if !ok {
			return nil, false
		}
		next := *order
		next.Expr = expr
		rewrittenOrderBy[i] = &next
	}
	return rewrittenOrderBy, true
}

func resolveRollupWindowOrderSourceProbes(
	sysCtx context.Context,
	orderBy tree.OrderBy,
	probes map[string]*tree.GroupingSetOrderSourceProbe,
) error {
	for _, probe := range probes {
		if !probe.Resolved {
			return moerr.NewInternalError(sysCtx, "generated ORDER BY source probe was not bound")
		}
	}

	for _, order := range orderBy {
		walkASTExpressions(order.Expr, func(expr tree.Expr) bool {
			name, ok := expr.(*tree.UnresolvedName)
			if !ok || name.Star || name.NumParts != 1 {
				return true
			}
			probe := probes[strings.ToLower(name.ColNameOrigin())]
			if probe == nil || probe.SourceFound {
				return true
			}
			name.CStrParts[0] = tree.NewCStr(probe.FallbackName, 1)
			return true
		})
	}
	return nil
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
	astOrderBy tree.OrderBy,
	astLimit *tree.Limit,
	astTimeWindow *tree.TimeWindow,
	helpFunc *helpFunc,
	selectLockMode lockpb.LockMode,
	selectLockNoWait bool,
	selectLockSkipLocked bool,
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
	if ctx.bindingRecurStmt() && clause.Distinct {
		err = moerr.NewParseError(builder.GetContext(), "not support DISTINCT in recursive cte")
		return
	}

	if len(clause.Exprs) == 1 {
		if _, ok := clause.Exprs[0].Expr.(tree.UnqualifiedStar); ok && astLimit != nil && astLimit.Count != nil {
			limitBinder := NewLimitBinder(builder, ctx, false)
			if _, err = limitBinder.BindExpr(astLimit.Count, 0, true); err != nil {
				return
			}
		}
	}

	// A generated page is transparent both when binding its derived
	// input (column provenance) and when expanding its star (ordinals).
	if builder.syntheticPageClauses[clause] {
		previous := ctx.syntheticPageStar
		ctx.syntheticPageStar = true
		defer func() { ctx.syntheticPageStar = previous }()
		if n, ok := builder.syntheticPageVisibleArity[clause]; ok {
			ctx.ordinaryVisibleArity = n
		}
	}

	// build FROM clause
	ctx.hasHaving = clause.Having != nil
	ctx.fullGroupByInputReady = false
	ctx.fullGroupByProof = nil
	if nodeID, err = builder.buildFrom(clause.From.Tables, ctx, isRoot); err != nil {
		return
	}
	if clause.PaginationForwardProjectedCarry && len(ctx.bindings) == 1 {
		// The synthetic carrier is SELECT * over one derived input.
		// Share its immutable slot metadata without publishing bindings in
		// the carrier's lexical scope.
		if input := builder.ctxByNode[ctx.bindings[0].nodeId]; input != nil {
			ctx.paginationProjectedCarry = input.paginationProjectedCarry
		}
	}
	if len(clause.PaginationCarryLookup) > 0 {
		if err = ctx.installPaginationCarryLookup(builder.GetContext(), clause.PaginationCarryLookup); err != nil {
			return
		}
	}

	if clause.GroupBy != nil && clause.GroupBy.Apart {
		if clause.GroupBy.GroupingSetOrderHiddenCount > 0 {
			ctx.groupingSetOrderHiddenCount = clause.GroupBy.GroupingSetOrderHiddenCount
			ctx.groupingSetOrderAliases = clause.GroupBy.GroupingSetOrderAliases
			ctx.groupingSetOrderSourceProbes = clause.GroupBy.GroupingSetOrderSourceProbes
		}
		if clause.GroupBy.PreserveOrderSemanticKeys {
			ctx.preserveOrderSemanticKeys = true
		}
	}

	ctx.binder = NewWhereBinder(builder, ctx)
	// unfold stars and generate headings
	if selectList, err = appendSelectList(builder, ctx, selectList, clause.Exprs...); err != nil {
		return
	}
	if capture, metadataBinding := builder.compCtx.(viewDependencyScope); metadataBinding {
		if err = capture.chargeViewColumns(len(selectList)); err != nil {
			return
		}
	}
	if len(selectList) == 0 {
		err = moerr.NewParseError(builder.GetContext(), "No tables used")
		return
	}
	if len(clause.OrderByOriginalExprs) > 0 && len(clause.OrderByOriginalExprs) != len(selectList) {
		err = moerr.NewInternalError(builder.GetContext(), "ORDER BY output metadata does not match select list")
		return
	}
	if len(clause.OrderByOriginalExprs) > 0 {
		ctx.preserveOrderSemanticKeys = true
		if ctx.orderResolution == nil {
			ctx.orderResolution = &orderResolutionMetadata{}
		}
		ctx.orderResolution.bindAsts = make([]tree.Expr, len(selectList))
	}

	// rewrite right join to left join
	builder.rewriteRightJoinToLeftJoin(nodeID)
	if clause.Where != nil {
		var boundFilterList []*plan.Expr
		if nodeID, boundFilterList, notCacheable, err = builder.bindWhere(
			ctx, clause.Where, nodeID, astTimeWindow != nil && astTimeWindow.GapFill,
		); err != nil {
			return
		}

		nodeID = builder.appendWhereNode(ctx, nodeID, boundFilterList, notCacheable)
	}

	// Lock_OP must sit above WHERE/subquery rewrites so that EXISTS/IN/scalar
	// subqueries (which get flattened into SEMI/ANTI joins on top of the FROM
	// tree) restrict the row set the lock observes -- otherwise rows that the
	// final result set filters out would still get locked.
	if builder.isForUpdate {
		lockTargets, lockErr := builder.collectLockTargets(nodeID, ctx, selectLockMode)
		if lockErr != nil {
			err = lockErr
			return
		}
		for _, target := range lockTargets {
			target.Mode = selectLockMode
			target.NoWait = selectLockNoWait
			target.SkipLocked = selectLockSkipLocked
		}
		if len(lockTargets) > 0 {
			lockNode = &Node{
				NodeType:    plan.Node_LOCK_OP,
				Children:    []int32{nodeID},
				TableDef:    builder.qry.Nodes[nodeID].GetTableDef(),
				LockTargets: lockTargets,
				BindingTags: []int32{builder.genNewBindTag()},
			}
		}
	}

	// Preprocess aliases
	registerAliases := func(start int) error {
		for i := start; i < len(selectList); i++ {
			_, columnLike := unwrapParenExpr(selectList[i].Expr).(*tree.UnresolvedName)
			qualified, qualErr := ctx.qualifyColumnNames(selectList[i].Expr, NoAlias)
			if qualErr != nil {
				return qualErr
			}
			selectList[i].Expr = qualified

			builder.nameByColRef[[2]int32{ctx.projectTag, int32(i)}] = tree.String(selectList[i].Expr, dialect.MYSQL)

			if selectList[i].As != nil && !selectList[i].As.Empty() {
				ctx.aliasMap[selectList[i].As.Compare()] = &aliasItem{
					idx:     int32(i),
					astExpr: selectList[i].Expr,
				}
				ctx.aliasFrequency[selectList[i].As.Compare()]++
			}

			orderAst := selectList[i].Expr
			if i < len(clause.OrderByOriginalExprs) {
				orderAst = clause.OrderByOriginalExprs[i]
				ctx.orderResolution.bindAsts[i] = selectList[i].Expr
			}
			field := SelectField{ast: orderAst, pos: int32(i)}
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
		return nil
	}
	if err = registerAliases(0); err != nil {
		return
	}

	// bind GROUP BY clause
	if clause.GroupBy != nil || astTimeWindow != nil {
		if boundTimeWindowGroupBy, err = builder.bindGroupBy(ctx, clause.GroupBy, selectList, astTimeWindow, helpFunc); err != nil {
			return
		}
	}

	// The ordinary page's deferred carries are planner plumbing, not
	// authored select slots. Bind GROUP BY (including ordinal/alias
	// resolution) first, then append only actual group-key values or
	// inert markers for non-key or unresolved names.
	if len(clause.PaginationCarryProbes) > 0 {
		start := len(selectList)
		probes := make(tree.SelectExprs, 0, len(clause.PaginationCarryProbes))
		for _, probe := range clause.PaginationCarryProbes {
			if !probe.ProjectedOnly {
				probes = append(probes, ctx.paginationCarryProjection(probe, clause.GroupBy != nil || astTimeWindow != nil))
			}
		}
		if len(probes) > 0 {
			if selectList, err = appendSelectList(builder, ctx, selectList, probes...); err != nil {
				return
			}
			if capture, metadataBinding := builder.compCtx.(viewDependencyScope); metadataBinding {
				if err = capture.chargeViewColumns(len(selectList) - start); err != nil {
					return
				}
			}
			if err = registerAliases(start); err != nil {
				return
			}
		}
	}

	// The WHERE clause is evaluated on the raw input before this query block's
	// aggregate stage. Delay the pending-aggregate marker until WHERE and GROUP
	// BY binding are complete, while keeping it active for HAVING, projection,
	// and ORDER BY. This preserves legal per-row correlations in pre-aggregate
	// filters without making aggregate-query validation order-dependent.
	ctx.pendingAggregateQuery = ctx.pendingAggregateQuery ||
		queryBlockHasPendingAggregate(builder.isAggregateName, selectList, clause.Having, astOrderBy)

	// bind HAVING clause
	ctx.fullGroupByInputNode = nodeID
	ctx.fullGroupByInputReady = true
	havingBinder = NewHavingBinder(builder, ctx)
	if clause.Having != nil {
		boundHavingList, err = builder.bindHaving(ctx, clause.Having, havingBinder)
		if err != nil {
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
	preserveGapFillFilters bool,
) (newNodeID int32, boundFilterList []*plan.Expr, notCacheable bool, err error) {
	convertedExpr := builder.convertAccountToAccountIdIfNeeded(ctx, clause.Expr)
	whereList, err := splitAndBindCondition(convertedExpr, NoAlias, ctx)
	if err != nil {
		return
	}
	var matchedSqlAutoIsNull bool
	whereList, matchedSqlAutoIsNull, err = builder.rewriteSqlAutoIsNull(convertedExpr, whereList, nodeID)
	if err != nil {
		return
	}
	if matchedSqlAutoIsNull {
		// The rewrite decision depends on a session variable, so a plan built
		// under either flag value must never enter the session plan cache.
		notCacheable = true
	}
	if preserveGapFillFilters {
		ctx.gapFillWhereFilters = DeepCopyExprList(whereList)
	}
	// Scalar-subquery decorrelation may need a safe outer-key domain while it
	// is flattening one conjunct. Publish the complete bound WHERE list before
	// walking it so the optimization is independent of SQL predicate order.
	// The list is replaced with the flattened predicates below.
	ctx.whereFilters = whereList
	// Apply total, subquery-independent conjuncts before building the domain
	// of a dependent subquery. Otherwise replay can start recursive partitions
	// for rows that these conjuncts remove. Keep unsafe predicates in place:
	// determinism alone does not make early evaluation harmless.
	var domainFilters, remaining []*plan.Expr
	hasDependent := false
	for _, cond := range whereList {
		hasDependent = hasDependent || builder.hasParameterizedLocalCTEConsumer(cond)
	}
	if hasDependent {
		for _, cond := range whereList {
			if !hasSubquery(cond) && !hasCorrCol(cond) && localCTEGuardedPredicateSafe(cond) {
				domainFilters = append(domainFilters, cond)
			} else {
				remaining = append(remaining, cond)
			}
		}
		if len(domainFilters) > 0 {
			nodeID = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER,
				Children: []int32{nodeID}, FilterList: DeepCopyExprList(domainFilters), FilterIsBarrier: true}, ctx)
			boundFilterList = append(boundFilterList, domainFilters...)
			whereList = remaining
		}
	}
	var expr *plan.Expr
	for _, cond := range whereList {
		if len(whereList) == 1 {
			if witness, ok := builder.boundedScalarCountTruth(nodeID, cond); ok {
				nodeID, expr, err = builder.insertMarkJoin(nodeID, witness, []*plan.Expr{newSubqueryBoolConst(true)}, nil, false, ctx)
				if err != nil {
					return
				}
				boundFilterList = append(boundFilterList, expr)
				continue
			}
		}
		// Each split conjunct can run before its siblings have filtered the
		// outer rows. A replayed local CTE must not depend on that filtering.
		if nodeID, expr, err = builder.flattenFilterSubqueriesGuarded(nodeID, cond, ctx, len(whereList) > 1); err != nil {
			return
		}
		boundFilterList = append(boundFilterList, expr)
	}

	for _, filter := range boundFilterList {
		if detectedExprWhetherTimeRelated(filter) {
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
	if builder.queryPublication != nil {
		return boundFilters, false, nil
	}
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
// default of sql_auto_is_null is 1, so nil enables the rewrite.
func sqlAutoIsNullEnabled(value interface{}) bool {
	switch v := value.(type) {
	case nil:
		return true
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
// binding, so the right children of LEFT (and ASOF LEFT) joins are the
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
	case plan.Node_LEFT, plan.Node_ASOF_LEFT:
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

// isAccountConvertibleTable checks whether a binding refers to statement_info or metric table.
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
	if ctx.bindingRecurQueryBlock() {
		err = moerr.NewParseErrorf(builder.GetContext(), "not support group by in recursive cte: '%v'", tree.String(clause, dialect.MYSQL))
		return
	}

	allowScalarSubquery := clause != nil && astTimeWindow == nil &&
		!clause.Apart && !clause.Cube && !clause.GroupingSets && !clause.Rollup
	groupBinder := NewGroupBinder(builder, ctx, selectList, allowScalarSubquery)
	bindGroup := func(group tree.Expr) error {
		// Parentheses around a group identifier do not change alias selection.
		// Keep the original expression for the non-identifier fallback below.
		if name, ok := unwrapParenExpr(group).(*tree.UnresolvedName); ok && name.TblName() == "" {
			col := name.ColName()
			_, sourceColumn := ctx.bindingByCol[col]
			alias, aliasExists := ctx.aliasMap[col]
			if !sourceColumn && aliasExists && alias.astExpr != nil {
				if ctx.aliasFrequency[col] == 1 {
					_, bindErr := groupBinder.BindProjectionExpr(alias.idx)
					return bindErr
				}
				// GROUP BY resolves expression-only duplicate aliases to the first
				// expression, without changing alias behavior in other clauses.
				// Mixed/direct duplicate lists retain the preexisting last-alias
				// selection, bound through its projection to preserve provenance.
				firstExpression := int32(-1)
				expressionOnly := true
				for i := range selectList {
					if selectList[i].As == nil || selectList[i].As.Empty() ||
						selectList[i].As.Compare() != col {
						continue
					}
					if isDirectOrderColumn(selectList[i].Expr) {
						expressionOnly = false
						break
					}
					if firstExpression < 0 {
						firstExpression = int32(i)
					}
				}
				if expressionOnly && firstExpression >= 0 {
					_, bindErr := groupBinder.BindProjectionExpr(firstExpression)
					return bindErr
				}
				_, bindErr := groupBinder.BindProjectionExpr(alias.idx)
				return bindErr
			}
		}
		// ROLLUP prefixes and repeated CTE references share grouping AST nodes.
		// Resolve registration and active-set marking without changing that template.
		qualified, bindErr := ctx.qualifyColumnNames(cloneTreeExpr(group), AliasAfterColumn)
		if bindErr != nil {
			return bindErr
		}
		_, bindErr = groupBinder.BindExpr(qualified, 0, true)
		return bindErr
	}

	if clause != nil {
		for _, list := range clause.GroupByExprsList {
			for _, group := range list {
				if err = bindGroup(group); err != nil {
					return
				}
			}
		}

		ctx.groupingFlag = make([]bool, len(ctx.groups))
		if clause.Apart {
			ctx.isGroupingSet = true
			for _, group := range clause.GroupingSet {
				if err = bindGroup(group); err != nil {
					return
				}
			}
		} else {
			for i := range ctx.groupingFlag {
				ctx.groupingFlag[i] = true
			}
		}

		// GROUPING() is meaningful only for grouping extensions. Apart marks an
		// internally expanded ROLLUP/CUBE/GROUPING SETS branch; GroupingSets also
		// covers the single-set form, which does not need branch expansion.
		ctx.groupingFuncAllowed = clause.Apart || clause.Cube || clause.GroupingSets || clause.Rollup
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
		boundTimeWindowGroupBy = GetColExpr(groupBinder.ctx.groups[colPos].Typ, groupBinder.ctx.groupTag, colPos)
	}
	if clause != nil && astTimeWindow == nil && !clause.Apart &&
		!clause.Cube && !clause.GroupingSets && !clause.Rollup {
		var logicalGroupByAst map[string]int32
		if ctx.sampleFunc.hasSampleFunc {
			logicalGroupByAst = make(map[string]int32, len(ctx.groupByAst))
			for key, pos := range ctx.groupByAst {
				logicalGroupByAst[key] = pos
			}
		}
		elideStableLiteralGroupBy(ctx)
		preserveElidedGroupByForSample(ctx, logicalGroupByAst)
	}
	return
}

func (builder *QueryBuilder) bindHaving(
	ctx *BindContext,
	clause *tree.Where,
	havingBinder *HavingBinder,
) (boundHavingList []*plan.Expr, err error) {
	if ctx.bindingRecurQueryBlock() {
		err = moerr.NewParseErrorf(builder.GetContext(), "not support having in recursive cte: '%v'", tree.String(clause, dialect.MYSQL))
		return
	}
	havingBinder.rollupHaving = clause.RollupHaving
	havingBinder.bindingHaving = true
	defer func() {
		havingBinder.bindingHaving = false
	}()
	ctx.binder = havingBinder
	expandAlias := AliasAfterColumn
	if builder.mysqlFullGroupByCompat && !ctx.aggregateQueryForFullGroupBy() {
		// Defer unqualified-name resolution to HavingBinder. It must distinguish
		// a visible output name from an anonymous expression that merely happens
		// to be equal to a SELECT expression.
		expandAlias = NoAlias
	}
	return splitAndBindCondition(clause.Expr, expandAlias, ctx)
}

func (builder *QueryBuilder) bindProjection(
	ctx *BindContext,
	projectionBinder *ProjectionBinder,
	selectList tree.SelectExprs,
	notCacheable bool,
) (resultLen int, newNotCacheable bool, err error) {
	if err = bindProjectionList(ctx, projectionBinder, selectList); err != nil {
		return
	}

	resultLen = len(ctx.projects)
	ctx.projectSemanticKeys = ctx.projectSemanticKeys[:0]
	for i, proj := range ctx.projects {
		if err = rejectStandaloneIntervalExpr(builder.GetContext(), proj, "SELECT list"); err != nil {
			return
		}
		exprKey, keyErr := projectExprKey(proj)
		if keyErr != nil {
			err = keyErr
			return
		}
		if _, ok := ctx.projectByExpr[exprKey]; !ok {
			ctx.projectByExpr[exprKey] = int32(i)
		}
		if ctx.preserveOrderSemanticKeys {
			semanticKey := exprKey
			if col := proj.GetCol(); col != nil {
				if metadata := ctx.orderResolution; metadata != nil {
					keys := metadata.semanticKeysByTag[col.RelPos]
					if col.ColPos >= 0 && int(col.ColPos) < len(keys) && keys[col.ColPos] != "" {
						semanticKey = keys[col.ColPos]
					}
				}
			}
			ctx.projectSemanticKeys = append(ctx.projectSemanticKeys, semanticKey)
		}

		if col := resultColumnDirectColRef(proj); col != nil {
			if binding, ok := ctx.bindingByTag[col.RelPos]; ok {
				col.DbName = binding.db
				col.TblName = binding.table
			}
		}

		if !notCacheable {
			if detectedExprWhetherTimeRelated(proj) {
				notCacheable = true
			}
		}
	}

	newNotCacheable = notCacheable
	return
}

func setTimeWindowBoundaryType(ctx *BindContext, typ plan.Type, astTimeWindow *tree.TimeWindow) {
	if ctx == nil || astTimeWindow == nil {
		return
	}
	typ = normalizeTimeWindowBoundaryType(typ, astTimeWindow)
	ctx.timeBoundaryType = &typ
}

func normalizeTimeWindowBoundaryType(typ plan.Type, astTimeWindow *tree.TimeWindow) plan.Type {
	if typ.Id == 0 {
		typ.Id = int32(types.T_timestamp)
	}
	if types.T(typ.Id) == types.T_date {
		typ.Id = int32(types.T_datetime)
	}
	if timeWindowUsesMicrosecond(astTimeWindow) && typ.Scale < 6 {
		typ.Scale = 6
	}
	if timeWindowBoundaryTypeHasFsp(types.T(typ.Id)) && typ.Scale > 0 {
		typ.Width = typ.Scale
	}
	typ.NotNullable = true
	return typ
}

func timeWindowBoundaryTypeHasFsp(typ types.T) bool {
	return typ == types.T_time || typ == types.T_datetime || typ == types.T_timestamp
}

func timeWindowBoundaryTypeForTimestamp(tsType plan.Type, astTimeWindow *tree.TimeWindow, fallback *plan.Type) plan.Type {
	boundaryType := tsType
	if boundaryType.Id == 0 && fallback != nil {
		boundaryType = *DeepCopyType(fallback)
	}
	return normalizeTimeWindowBoundaryType(boundaryType, astTimeWindow)
}

func timeWindowUsesMicrosecond(astTimeWindow *tree.TimeWindow) bool {
	if astTimeWindow == nil {
		return false
	}
	if timeWindowUnitIsMicrosecond(astTimeWindow.Interval.Unit) {
		return true
	}
	return astTimeWindow.Sliding != nil && timeWindowUnitIsMicrosecond(astTimeWindow.Sliding.Unit)
}

func timeWindowUnitIsMicrosecond(unit string) bool {
	typ, err := types.IntervalTypeOf(unit)
	return err == nil && typ == types.MicroSecond
}

func updateTimeWindowBoundaryTypes(ctx *BindContext, boundaryType plan.Type) {
	if ctx == nil {
		return
	}
	ctx.timeBoundaryType = &boundaryType
	for _, expr := range ctx.times {
		if isTimeWindowBoundaryExpr(ctx, expr) {
			expr.Typ = boundaryType
		}
	}
	for _, expr := range ctx.projects {
		updateTimeWindowBoundaryType(ctx, expr, boundaryType)
	}
	for _, expr := range ctx.results {
		updateTimeWindowBoundaryType(ctx, expr, boundaryType)
	}
}

func updateTimeWindowBoundaryType(ctx *BindContext, expr *plan.Expr, boundaryType plan.Type) {
	if isTimeWindowBoundaryExpr(ctx, expr) {
		expr.Typ = boundaryType
	}
}

func isTimeWindowBoundaryExpr(ctx *BindContext, expr *plan.Expr) bool {
	if ctx == nil || expr == nil {
		return false
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	if col.Name == TimeWindowStart || col.Name == TimeWindowEnd {
		return true
	}
	if col.RelPos != ctx.timeTag {
		return false
	}

	// Repeated references to a time-window boundary are resolved through
	// timeByAst and makeTimeWindowProjectionExpr. That projection carries only
	// the time-tag/column position, not the boundary name. Resolve the carrier
	// back through ctx.times so duplicate `_wstart`/`_wend` expressions receive
	// the same type as their first occurrence. Other time-window aggregates are
	// function expressions in ctx.times and therefore remain unaffected.
	if col.ColPos < 0 || int(col.ColPos) >= len(ctx.times) {
		return false
	}
	carrier := ctx.times[col.ColPos]
	carrierCol := carrier.GetCol()
	return carrierCol != nil &&
		(carrierCol.Name == TimeWindowStart || carrierCol.Name == TimeWindowEnd)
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
	interval, sliding, ts, wEnd, gapFillStart, gapFillEnd *Expr,
	boundTimeWindowOrderBy *plan.OrderBySpec,
	err error,
) {
	if err = validateTimeWindowIntervalUnits(builder.GetContext(), astTimeWindow); err != nil {
		return
	}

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
	boundaryType := timeWindowBoundaryTypeForTimestamp(ts.Typ, astTimeWindow, ctx.timeBoundaryType)
	ts.Typ = boundaryType
	updateTimeWindowBoundaryTypes(ctx, boundaryType)

	if astTimeWindow.GapFill {
		gapFillStart, gapFillEnd, err = inferGapFillBounds(builder.GetContext(), ctx.gapFillWhereFilters, ts)
		if err != nil {
			return
		}
	}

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
	timeAstCount := len(ctx.timeAsts)
	defer func() {
		ctx.timeAsts = ctx.timeAsts[:timeAstCount]
	}()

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

		// Binders record every AST occurrence in timeAsts, while
		// timeByAst/times keep one entry per unique time-window aggregate. ORDER BY
		// may mention an aggregate already selected, so align the linear expression
		// inputs by the unique time column position rather than by occurrence count.
		astsByTimeCol := make(map[int32]tree.Expr, len(ctx.timeAsts))
		for _, timeAst := range ctx.timeAsts {
			colPos, ok := ctx.timeByAst[windowExprAstKey(timeAst)]
			if ok {
				if _, exists := astsByTimeCol[colPos]; !exists {
					astsByTimeCol[colPos] = timeAst
				}
			}
		}
		linearTimeAsts := make([]tree.Expr, 0, len(fillCols))
		if len(astsByTimeCol) == 0 {
			// Keep the direct bindTimeWindow unit-test context, which supplies
			// fill columns without the projection metadata used by full queries.
			linearTimeAsts = append(linearTimeAsts, ctx.timeAsts...)
		} else {
			for colPos, time := range ctx.times {
				if isTimeWindowFillBoundary(time) {
					continue
				}
				timeAst, ok := astsByTimeCol[int32(colPos)]
				if !ok {
					err = moerr.NewInternalErrorf(builder.GetContext(), "linear fill AST missing for time column %d", colPos)
					return
				}
				linearTimeAsts = append(linearTimeAsts, timeAst)
			}
		}

		for i, timeAst := range linearTimeAsts {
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

func collectTimeWindowFillCols(ctx *BindContext) []*Expr {
	fillCols := make([]*Expr, 0, len(ctx.times))
	for _, expr := range ctx.times {
		if isTimeWindowFillBoundary(expr) {
			continue
		}
		fillCols = append(fillCols, expr)
	}
	return fillCols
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

// inferGapFillBounds recognizes only the exact half-open predicate shape used
// by the executor: timestamp >= start AND timestamp < finish. Keeping the
// inference deliberately narrow means complex predicates retain the legacy
// observed-range GAPFILL semantics instead of silently widening their domain.
func inferGapFillBounds(
	ctx context.Context,
	filters []*Expr,
	timestamp *Expr,
) (start, finish *Expr, err error) {
	tsCol := timestamp.GetCol()
	if tsCol == nil {
		return nil, nil, nil
	}

	// Every predicate that references the window column must participate in the
	// inferred domain. Skipping an unsupported edge and using only the remaining
	// half-open subset can widen a contradictory WHERE range into a non-empty
	// synthetic grid. Retain legacy observed-range behavior unless all such
	// predicates are direct, constant half-open edges.
	var starts, finishes []*Expr
	for _, filter := range filters {
		// Correlated references inside a subquery live in that subquery's plan,
		// outside this expression tree. Conservatively decline inference for any
		// pre-flatten subquery predicate so none of those hidden timestamp
		// constraints can be omitted from the fixed domain.
		if hasSubquery(filter) {
			return nil, nil, nil
		}
		if !gapFillBoundContainsColumn(filter, tsCol) {
			continue
		}
		fn := filter.GetF()
		if fn == nil || len(fn.Args) != 2 {
			return nil, nil, nil
		}
		left, right := fn.Args[0], fn.Args[1]
		leftMatches := gapFillBoundColumnMatches(left, tsCol)
		rightMatches := gapFillBoundColumnMatches(right, tsCol)
		if leftMatches == rightMatches {
			// Either the timestamp is nested in a more complex expression or it
			// appears on both sides. Neither shape defines a safe fixed edge.
			return nil, nil, nil
		}
		name := strings.ToLower(fn.Func.ObjName)
		switch {
		case leftMatches:
			switch name {
			case ">=":
				if !gapFillBoundIsConstant(right) {
					return nil, nil, nil
				}
				starts = append(starts, right)
			case "<":
				if !gapFillBoundIsConstant(right) {
					return nil, nil, nil
				}
				finishes = append(finishes, right)
			default:
				return nil, nil, nil
			}
		case rightMatches:
			// constant <= timestamp and constant > timestamp are the reversed
			// spellings of the same canonical half-open predicates.
			switch name {
			case "<=":
				if !gapFillBoundIsConstant(left) {
					return nil, nil, nil
				}
				starts = append(starts, left)
			case ">":
				if !gapFillBoundIsConstant(left) {
					return nil, nil, nil
				}
				finishes = append(finishes, left)
			default:
				return nil, nil, nil
			}
		}
	}
	if len(starts) == 0 || len(finishes) == 0 {
		return nil, nil, nil
	}

	start, err = combineGapFillBounds(ctx, "greatest", starts, timestamp.Typ)
	if err != nil {
		return nil, nil, err
	}
	finish, err = combineGapFillBounds(ctx, "least", finishes, timestamp.Typ)
	if err != nil {
		return nil, nil, err
	}

	// mo_win_truncate represents TIMESTAMP windows as DATETIME values whose raw
	// microseconds are the source instants. Keep inferred TIMESTAMP bounds in
	// their source type so the executor can reinterpret them in that same instant
	// coordinate without applying the session timezone a second time.
	if types.T(timestamp.Typ.Id) == types.T_timestamp {
		return start, finish, nil
	}

	// The time-window key is evaluated as DATETIME by mo_win_truncate. Convert
	// the already-combined bounds through the same cast path so every temporal
	// input accepted by the binder (notably TIME and YEAR) reaches the executor
	// in one representation.
	datetimeType := plan.Type{Id: int32(types.T_datetime), Scale: timestamp.Typ.Scale}
	start, err = appendCastBeforeExpr(ctx, start, datetimeType)
	if err != nil {
		return nil, nil, err
	}
	finish, err = appendCastBeforeExpr(ctx, finish, datetimeType)
	if err != nil {
		return nil, nil, err
	}
	return start, finish, nil
}

func gapFillBoundColumnMatches(expr *Expr, timestamp *plan.ColRef) bool {
	col := expr.GetCol()
	return col != nil && col.RelPos == timestamp.RelPos && col.ColPos == timestamp.ColPos
}

func gapFillBoundContainsColumn(expr *Expr, timestamp *plan.ColRef) bool {
	if expr == nil {
		return false
	}
	if gapFillBoundColumnMatches(expr, timestamp) {
		return true
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			if gapFillBoundContainsColumn(arg, timestamp) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, arg := range item.List.List {
			if gapFillBoundContainsColumn(arg, timestamp) {
				return true
			}
		}
	}
	return false
}

func gapFillBoundIsConstant(expr *Expr) bool {
	// Inferred bounds are evaluated at EXECUTE, including parameterless
	// prepared plans. Diagnostic relocation policy must not reject a value
	// that is constant within that execution.
	return expr != nil && !exprHasColRef(expr) && !hasCorrCol(expr) &&
		!hasSubquery(expr) && function.IsRuntimeConstant(expr)
}

func combineGapFillBounds(ctx context.Context, name string, candidates []*Expr, targetType plan.Type) (*Expr, error) {
	casted := make([]*Expr, len(candidates))
	for i, candidate := range candidates {
		var err error
		casted[i], err = appendCastBeforeExpr(ctx, DeepCopyExpr(candidate), targetType)
		if err != nil {
			return nil, err
		}
	}
	if len(casted) == 1 {
		return casted[0], nil
	}
	return BindFuncExprImplByPlanExpr(ctx, name, casted)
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
	// source-column-first semantics; textual pre-binding comparison cannot safely
	// distinguish same-named columns from different self-join inputs.
	bindDistinct []bool
}

func normalizeGroupingSetProjects(
	ctx context.Context,
	projects []*plan.Expr,
	originalProjects []*plan.Expr,
	preserveOutputType bool,
) ([]*plan.Expr, error) {
	normalized := make([]*plan.Expr, len(projects))
	for i, project := range projects {
		// Inactive grouping keys are nullable even for NOT NULL source columns.
		// Proven non-null outputs (COUNT, constants, always-active keys) cannot
		// carry a sentinel and need neither a copy nor a nullable result type.
		if preserveOutputType && project.Typ.NotNullable {
			normalized[i] = DeepCopyExpr(project)
			continue
		}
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
		nullExpr := plan.NewLiteralExpr(nullType, &plan.Literal{Isnull: true})
		normalized[i], err = BindFuncExprImplByPlanExpr(
			ctx,
			"if",
			[]*plan.Expr{groupingExpr, nullExpr, DeepCopyExpr(project)},
		)
		if err != nil {
			return nil, err
		}
		if preserveOutputType {
			// Binding IF may infer new collation provenance; the completed
			// grouping query still exports the original column value domain.
			normalized[i].Typ = project.Typ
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
	if col := expr.GetCol(); col != nil && col.RelPos == branchCtx.projectTag &&
		col.ColPos >= 0 && int(col.ColPos) < resultLen {
		return GetColExpr(unionCtx.projects[col.ColPos].Typ, unionCtx.projectTag, col.ColPos), nil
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
	// DISTINCT OrderBinder. Top-level unqualified names remain output-name
	// references; every other expression is rebound in the real branch scope so
	// source columns win over aliases exactly as they do without ROLLUP/CUBE.

	for i, order := range astOrderBy {
		orderCopy := *order
		orderCopy.Expr = cloneTreeExpr(order.Expr)
		unionOrderBy[i] = &orderCopy

		if _, isOrdinal := order.Expr.(*tree.NumVal); isOrdinal {
			continue
		}

		rootExpr := unwrapParenExpr(order.Expr)
		_, topLevelOutputName := rootExpr.(*tree.UnresolvedName)
		if topLevelOutputName {
			name := rootExpr.(*tree.UnresolvedName)
			topLevelOutputName = !name.Star && name.NumParts == 1 &&
				groupingSetSelectListMayExposeName(selectList, name.ColName())
		}

		if distinct {
			if !topLevelOutputName {
				resolve.bindDistinct[i] = true
			}
			continue
		}

		// A single unqualified name is an output-name lookup and must be left
		// for the UNION projection binder. In a compound expression the same
		// name is source-column-first, so it must be resolved inside each branch.
		if topLevelOutputName {
			continue
		}

		if !containsGroupingFunction(order.Expr) {
			if matchedSelectExpr, matchesSelect := groupingSetOrderMatchesSelectExpr(selectList, order.Expr); matchesSelect {
				resolve.bindVisible[i] = true
				resolve.visibleExpr[i] = cloneTreeExpr(matchedSelectExpr)
				continue
			}
			if groupingSetOrderCanBindAboveUnion(builder, selectList, order.Expr) {
				continue
			}
		}

		// Record which appended hidden column this entry maps to (0-based). Its
		// absolute ordinal is resolved later against the star-expanded width. The
		// raw expression is intentionally preserved here; appendSelectList binds
		// it after FROM is known, using source-column-first alias fallback.
		resolve.hiddenIdx[i] = len(branchSelectList) - len(selectList)
		branchSelectList = append(branchSelectList, tree.SelectExpr{Expr: cloneTreeExpr(order.Expr)})
	}
	return branchSelectList, unionOrderBy, resolve, nil
}

func groupingSetOrderMatchesSelectExpr(
	selectList tree.SelectExprs,
	astExpr tree.Expr,
) (tree.Expr, bool) {
	for _, selectExpr := range selectList {
		if groupingSetOrderExprEqual(astExpr, selectExpr.Expr) {
			return selectExpr.Expr, true
		}
	}
	return nil, false
}

func groupingSetSelectListMayExposeName(selectList tree.SelectExprs, name string) bool {
	for i := range selectList {
		selectExpr := &selectList[i]
		if selectExpr.As != nil && !selectExpr.As.Empty() {
			if selectExpr.As.Compare() == name {
				return true
			}
			continue
		}
		switch expr := unwrapParenExpr(selectExpr.Expr).(type) {
		case tree.UnqualifiedStar:
			return true
		case *tree.UnresolvedName:
			if expr.Star {
				return true
			}
			if natural, ok := naturalSelectColumn(selectExpr); ok && natural == name {
				return true
			}
		}
	}
	return false
}

// groupingSetOrderCanBindAboveUnion recognizes the cheap, provably equivalent
// case: every name in a compound expression is exposed exactly once as an
// unaliased source column and no explicit alias shadows it. Such expressions
// can stay above the UNION; all uncertain cases are resolved in real branches.
func groupingSetOrderCanBindAboveUnion(builder *QueryBuilder, selectList tree.SelectExprs, astExpr tree.Expr) bool {
	// ORDER BY aggregates must read the rows of each grouping set. A column
	// with the same name above the UNION only holds the grouped output value.
	if exprHasPendingAggregate(builder.isAggregateName, astExpr) {
		return false
	}
	naturalOutputs := make(map[string]int)
	explicitAliases := make(map[string]struct{})
	for i := range selectList {
		selectExpr := &selectList[i]
		if selectExpr.As != nil && !selectExpr.As.Empty() {
			explicitAliases[selectExpr.As.Compare()] = struct{}{}
			continue
		}
		if name, ok := naturalSelectColumn(selectExpr); ok {
			naturalOutputs[name]++
		}
	}

	canBind := true
	walkASTExpressions(astExpr, func(expr tree.Expr) bool {
		if _, subquery := expr.(*tree.Subquery); subquery {
			canBind = false
			return false
		}
		name, ok := expr.(*tree.UnresolvedName)
		if !ok || name.Star {
			return true
		}
		if name.NumParts != 1 || naturalOutputs[name.ColName()] != 1 {
			canBind = false
			return false
		}
		if _, shadowed := explicitAliases[name.ColName()]; shadowed {
			canBind = false
			return false
		}
		return true
	})
	return canBind
}

func groupingSetOrderExprEqual(left, right tree.Expr) bool {
	normalizeIdentifiers := func(expr tree.Expr) tree.Expr {
		normalized := cloneTreeExpr(expr)
		walkASTExpressions(normalized, func(node tree.Expr) bool {
			name, ok := node.(*tree.UnresolvedName)
			if !ok {
				return true
			}
			for i := 0; i < name.NumParts; i++ {
				if name.CStrParts[i] != nil {
					name.CStrParts[i] = tree.NewCStr(name.CStrParts[i].Compare(), 0)
				}
			}
			return true
		})
		return unwrapParenExpr(normalized)
	}

	return reflect.DeepEqual(normalizeIdentifiers(left), normalizeIdentifiers(right))
}

// qualifyBoundGroupingOrderExpr applies the real branch binding semantics used
// by grouping-set ORDER BY expressions. GROUPING() arguments are source
// expressions, so they bind with NoAlias and retain concrete relation identity;
// the surrounding ORDER BY expression uses source-column-first alias fallback.
func qualifyBoundGroupingOrderExpr(sysCtx context.Context, ctx *BindContext, astExpr tree.Expr) (tree.Expr, error) {
	qualified, _, err := qualifyOrderExpression(sysCtx, ctx, astExpr, true, true)
	return qualified, err
}

func cloneTreeExpr(astExpr tree.Expr) tree.Expr {
	if astExpr == nil {
		return nil
	}
	cloned := cloneTreeValue(reflect.ValueOf(astExpr), make(map[treeClonePointer]reflect.Value))
	return cloned.Interface().(tree.Expr)
}

func cloneTreeSelect(stmt *tree.Select) *tree.Select {
	if stmt == nil {
		return nil
	}
	cloned := cloneTreeValue(reflect.ValueOf(stmt), make(map[treeClonePointer]reflect.Value))
	return cloned.Interface().(*tree.Select)
}

// cloneTreeSelectCorrespondence returns the pure clone together with the
// bounded clone-to-authored SelectClause mapping for one pagination wrap. The
// correspondence is scoped to the active bind: the wrapped tree, the star
// expansion capture inside it and the cleanup happen in the same bind.
func cloneTreeSelectCorrespondence(stmt *tree.Select, captureOrigins bool) (*tree.Select, map[*tree.SelectClause]*tree.SelectClause) {
	if stmt == nil {
		return nil, nil
	}
	if !captureOrigins {
		// The ordinary path never builds an origin map: no view capture is
		// pending, so the clone stays the plain deep copy with no extra walk.
		return cloneTreeSelect(stmt), nil
	}
	visited := make(map[treeClonePointer]reflect.Value)
	origins := make(map[*tree.SelectClause]*tree.SelectClause)
	cloned := cloneTreeValueCapture(reflect.ValueOf(stmt), visited, &origins)
	if !cloned.IsValid() || cloned.IsNil() {
		return nil, nil
	}
	if len(origins) == 0 {
		return cloned.Interface().(*tree.Select), nil
	}
	return cloned.Interface().(*tree.Select), origins
}

func cloneTreeSelectExprs(exprs tree.SelectExprs) tree.SelectExprs {
	if len(exprs) == 0 {
		return nil
	}
	cloned := make(tree.SelectExprs, len(exprs))
	for i := range exprs {
		cloned[i].Expr = cloneTreeExpr(exprs[i].Expr)
		cloned[i].ImplicitOutput = exprs[i].ImplicitOutput
		if exprs[i].As != nil {
			cloned[i].As = tree.NewCStr(exprs[i].As.Origin(), 1)
		}
	}
	return cloned
}

func cloneTreeSelectExprsWithStableHeadings(exprs tree.SelectExprs, headings []string) tree.SelectExprs {
	cloned := cloneTreeSelectExprs(exprs)
	for i := range cloned {
		if cloned[i].As != nil && !cloned[i].As.Empty() {
			continue
		}
		if i < len(headings) && headings[i] != "" {
			cloned[i].As = tree.NewCStr(headings[i], 1)
		}
	}
	return cloned
}

func cloneTreeExprs(exprs tree.Exprs) tree.Exprs {
	if len(exprs) == 0 {
		return nil
	}
	cloned := make(tree.Exprs, len(exprs))
	for i, expr := range exprs {
		cloned[i] = cloneTreeExpr(expr)
	}
	return cloned
}

func sampleStarColumnsForView(
	builder *QueryBuilder,
	ctx *BindContext,
	selectClause *tree.SelectClause,
) (tree.Exprs, error) {
	if builder == nil || ctx == nil || selectClause == nil {
		return nil, nil
	}
	for _, selectExpr := range selectClause.Exprs {
		sample, ok := selectExpr.Expr.(*tree.SampleExpr)
		if !ok {
			continue
		}
		_, isStar := sample.GetColumns()
		if !isStar {
			continue
		}
		accountID, err := builder.compCtx.GetAccountId()
		if err != nil {
			return nil, err
		}
		columns, _, _, err := ctx.unfoldStar(builder.GetContext(), "", accountID == catalog.System_Account)
		if err != nil {
			return nil, err
		}
		result := make(tree.Exprs, 0, len(columns))
		for _, column := range columns {
			result = append(result, cloneTreeExpr(column.Expr))
		}
		return result, nil
	}
	return nil, nil
}

func cloneViewSelectExprsForView(
	ctx *BindContext,
	selectClause *tree.SelectClause,
	exprs tree.SelectExprs,
	headings []string,
	sampleStarColumns tree.Exprs,
) tree.SelectExprs {
	cloned := cloneTreeSelectExprsWithStableHeadings(exprs, headings)
	if ctx == nil || selectClause == nil ||
		!selectClauseHasSampleExpr(selectClause) {
		return cloned
	}

	sampleStart := ctx.sampleFunc.start
	sampleEnd := sampleStart + ctx.sampleFunc.offset
	if sampleStart < 0 || sampleEnd > len(cloned) || sampleStart >= sampleEnd {
		return cloned
	}

	var sampleExpr tree.SelectExpr
	foundSample := false
	for _, expr := range selectClause.Exprs {
		if _, ok := expr.Expr.(*tree.SampleExpr); ok {
			sampleExpr = expr
			foundSample = true
			break
		}
	}
	if !foundSample {
		return cloned
	}
	stableSample := cloneTreeSelectExprs(tree.SelectExprs{sampleExpr})[0]
	if len(sampleStarColumns) > 0 {
		if sample, ok := stableSample.Expr.(*tree.SampleExpr); ok {
			sample.SetColumns(cloneTreeExprs(sampleStarColumns), false)
		}
	}

	stable := make(tree.SelectExprs, 0, len(cloned)-ctx.sampleFunc.offset+1)
	stable = append(stable, cloned[:sampleStart]...)
	stable = append(stable, stableSample)
	stable = append(stable, cloned[sampleEnd:]...)
	return stable
}

func captureGroupingSetViewStarExpansion(
	ctx *BindContext,
	original *tree.SelectClause,
	branches []*tree.SelectClause,
	hiddenResultLen int,
) {
	if ctx == nil || !ctx.captureViewStarExpansion || original == nil || len(branches) == 0 {
		return
	}
	if ctx.expandedSelectLists == nil {
		ctx.expandedSelectLists = make(map[*tree.SelectClause]tree.SelectExprs)
	}
	for _, branch := range branches {
		expanded, ok := ctx.expandedSelectLists[branch]
		if !ok {
			continue
		}
		if hiddenResultLen > 0 && hiddenResultLen < len(expanded) {
			expanded = expanded[:len(expanded)-hiddenResultLen]
		}
		ctx.expandedSelectLists[original] = cloneTreeSelectExprs(expanded)
		return
	}
}

type treeClonePointer struct {
	typ reflect.Type
	ptr uintptr
}

// DeepCopySelect gives binding a private AST, including mutable nested sources.
// The copy is GC-owned; it must not be returned to the parser's pools with Free.
func DeepCopySelect(source *tree.Select) *tree.Select {
	if source == nil {
		return nil
	}
	return cloneTreeValue(reflect.ValueOf(source), make(map[treeClonePointer]reflect.Value)).Interface().(*tree.Select)
}

func cloneTreeValue(value reflect.Value, visited map[treeClonePointer]reflect.Value) reflect.Value {
	return cloneTreeValueCapture(value, visited, nil)
}

func cloneTreeValueCapture(value reflect.Value, visited map[treeClonePointer]reflect.Value, selectOrigins *map[*tree.SelectClause]*tree.SelectClause) reflect.Value {
	if !value.IsValid() {
		return value
	}

	switch value.Kind() {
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
			cloneTreeStructFields(result.Elem(), value.Elem(), visited, selectOrigins)
			if sample, ok := value.Interface().(*tree.SampleExpr); ok {
				columns, star := sample.GetColumns()
				result.Interface().(*tree.SampleExpr).SetColumns(
					cloneTreeValueCapture(reflect.ValueOf(columns), visited, selectOrigins).Interface().(tree.Exprs), star)
			}
			if selectOrigins != nil && value.Type() == reflect.TypeOf((*tree.SelectClause)(nil)) {
				// Typed origin recorded at creation: this same traversal copies
				// every branch the clone supports - a WITH's CTE bodies, derived
				// FROM subqueries, scalar subqueries and the accessor-copied
				// SAMPLE branches included - so the capture receives a complete
				// clone-to-authored SelectClause map with no second walk.
				authoredClause, authoredOK := value.Interface().(*tree.SelectClause)
				clonedClause, clonedOK := result.Interface().(*tree.SelectClause)
				if authoredOK && clonedOK && authoredClause != nil && clonedClause != nil {
					(*selectOrigins)[clonedClause] = authoredClause
				}
			}
		} else {
			cloneTreeValueInto(result.Elem(), value.Elem(), visited, selectOrigins)
		}
		return result
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for i := 0; i < value.Len(); i++ {
			cloneTreeValueInto(result.Index(i), value.Index(i), visited, selectOrigins)
		}
		return result
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		key := treeClonePointer{typ: value.Type(), ptr: uintptr(value.UnsafePointer())}
		if cloned, ok := visited[key]; ok {
			return cloned
		}
		result := reflect.MakeMapWithSize(value.Type(), value.Len())
		visited[key] = result
		for iter := value.MapRange(); iter.Next(); {
			result.SetMapIndex(cloneTreeValueCapture(iter.Key(), visited, selectOrigins), cloneTreeValueCapture(iter.Value(), visited, selectOrigins))
		}
		return result
	case reflect.Interface, reflect.Struct, reflect.Array:
		result := reflect.New(value.Type()).Elem()
		cloneTreeValueInto(result, value, visited, selectOrigins)
		return result
	default:
		return value
	}
}

func cloneTreeStructFields(dst, src reflect.Value, visited map[treeClonePointer]reflect.Value, selectOrigins *map[*tree.SelectClause]*tree.SelectClause) {
	for i := 0; i < src.NumField(); i++ {
		if src.Type().Field(i).PkgPath != "" {
			continue
		}
		cloneTreeValueInto(dst.Field(i), src.Field(i), visited, selectOrigins)
	}
}

// cloneTreeValueInto sets dst, which is settable and of the type of src, to a clone
// of src. It needs no intermediate value for structs, arrays, and interfaces.
func cloneTreeValueInto(dst, src reflect.Value, visited map[treeClonePointer]reflect.Value, selectOrigins *map[*tree.SelectClause]*tree.SelectClause) {
	switch src.Kind() {
	case reflect.Interface:
		if src.IsNil() {
			dst.SetZero()
			return
		}
		dst.Set(cloneTreeValueCapture(src.Elem(), visited, selectOrigins))
	case reflect.Struct:
		dst.Set(src)
		cloneTreeStructFields(dst, src, visited, selectOrigins)
	case reflect.Array:
		for i := 0; i < src.Len(); i++ {
			cloneTreeValueInto(dst.Index(i), src.Index(i), visited, selectOrigins)
		}
	default:
		dst.Set(cloneTreeValueCapture(src, visited, selectOrigins))
	}
}

func containsGroupingFunction(astExpr tree.Expr) bool {
	found := false
	walkASTExpressions(unwrapParenExpr(astExpr), func(expr tree.Expr) bool {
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

var groupingOrderFuncExprType = reflect.TypeOf(tree.FuncExpr{})

// walkASTExpressions visits expression-bearing AST fields, including clauses
// outside a projection. Func naming metadata is not an executable expression.
func walkASTExpressions(root tree.NodeFormatter, visit func(tree.Expr) bool) {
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
					// SampleExpr keeps its operand list private so the generic
					// reflection walk cannot see it. Those operands may contain
					// subqueries or session-dependent expressions and must be
					// subject to the same MV admission checks as every other AST
					// expression.
					if sample, ok := expr.(*tree.SampleExpr); ok {
						columns, _ := sample.GetColumns()
						for _, column := range columns {
							walk(reflect.ValueOf(column))
						}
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
				// Func is parser metadata naming the called function, not a
				// column-bearing child expression. Walking it would mistake
				// identifiers such as abs for ORDER BY column references.
				if valueType == groupingOrderFuncExprType && valueType.Field(i).Name == "Func" {
					continue
				}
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
	walk(reflect.ValueOf(root))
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
		if err = rejectStandaloneIntervalOrderExpr(builder.GetContext(), expr); err != nil {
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

// rewriteMySQLSpecialOrderByExpr materializes a numeric ENUM/SET ordering key
// as a hidden projection. In the originating query block the raw storage value
// is still available. Across a CTE/derived/set-operation boundary only a pure
// display ColRef carries provenance, so the visible value is safely converted
// back to its storage index.
func (builder *QueryBuilder) rewriteMySQLSpecialOrderByExpr(ctx *BindContext, expr *plan.Expr) (*plan.Expr, error) {
	col := expr.GetCol()
	if col == nil || col.RelPos != ctx.projectTag || col.ColPos < 0 || int(col.ColPos) >= len(ctx.projects) {
		return expr, nil
	}

	projectExpr := ctx.projects[col.ColPos]
	if storageType := ctx.mysqlSpecialOrderTypeForProject(col.ColPos); ctx.isDistinct && isSetPlanType(storageType) {
		// Sort the surviving visible value after DISTINCT; adding raw identity
		// to its input projection would change the equality tuple.
		return makeCanonicalSetValue(builder.GetContext(), expr, storageType)
	}
	var orderKeyExpr *plan.Expr
	if isEnumOrSetDisplayValueExpr(projectExpr) {
		fn := projectExpr.GetF()
		if !validMySQLSpecialDisplayCall(fn) {
			return expr, nil
		}
		if ctx.isDistinct && isEnumPlanType(&fn.Args[1].Typ) {
			var err error
			orderKeyExpr, _, err = enumEqualityKey(builder.GetContext(), projectExpr)
			if err != nil {
				return nil, err
			}
		} else if ctx.isDistinct && !mysqlSpecialOrderTypeReversible(&fn.Args[1].Typ) {
			return nil, newNonReversibleMySQLSpecialOrderError(builder.GetContext())
		} else {
			orderKeyExpr = DeepCopyExpr(fn.Args[1])
		}
	} else if storageType := ctx.mysqlSpecialOrderTypeForProject(col.ColPos); storageType != nil {
		var err error
		// Before ordered-row remapping the selector slot has no input binding.
		// Use its source while the native key is still available.
		if c := projectExpr.GetCol(); c != nil && c.RelPos == ctx.sampleTag &&
			ctx.sampleFunc.direction != tree.DefaultDirection && c.ColPos >= 0 && int(c.ColPos) < len(ctx.sampleFunc.columns) {
			projectExpr = DeepCopyExpr(ctx.sampleFunc.columns[c.ColPos])
		}
		orderKeyExpr, err = builder.mysqlSpecialOrderKey(ctx, projectExpr, storageType)
		if err != nil {
			return nil, err
		}
	} else {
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
		Cols:     make([]*plan.ColData, colCnt),
		RowCount: int32(rowCount),
	}
	tableDef := &plan.TableDef{
		TblId: 0,
		Name:  "",
		Cols:  make([]*plan.ColDef, colCnt),
	}
	valuesBinder := NewWhereBinder(builder, ctx)
	ctx.binder = valuesBinder
	for i := 0; i < colCnt; i++ {
		rowSetData.Cols[i] = &plan.ColData{}

		colName := fmt.Sprintf("column_%d", i) // like MySQL
		selectList = append(selectList, tree.SelectExpr{
			Expr: tree.NewUnresolvedColName(colName),
			As:   tree.NewCStr(colName, ctx.lower),
		})
		ctx.appendHeading(colName, headingProvenance{})
		tableDef.Cols[i] = &plan.ColDef{
			ColId: 0,
			Name:  colName,
		}

		columnExprs := make([]*plan.Expr, rowCount)
		pureNulls := make([]bool, rowCount)
		for j := 0; j < rowCount; j++ {
			var planExpr *plan.Expr
			if i < len(ctx.numericProjectionTypes) &&
				isNumericAssignmentTarget(ctx.numericProjectionTypes[i]) &&
				!(types.T(ctx.numericProjectionTypes[i].Id) == types.T_bit &&
					isPreparedAssignmentParam(builder, valuesClause.Rows[j][i])) {
				target := ctx.numericProjectionTypes[i]
				planExpr, err = valuesBinder.bindNumericExprWithContext(valuesClause.Rows[j][i], 0, &target)
			} else {
				planExpr, err = valuesBinder.BindExpr(valuesClause.Rows[j][i], 0, true)
			}
			if err != nil {
				return
			}

			columnExprs[j] = planExpr
			pureNulls[j] = isNullAstExpr(unwrapParenExpr(valuesClause.Rows[j][i]))
		}

		tableDef.Cols[i].Typ, err = builder.coerceValuesColumnToCommonType(columnExprs, pureNulls, i)
		if err != nil {
			return
		}
		for _, planExpr := range columnExprs {
			rowSetData.Cols[i].Data = append(rowSetData.Cols[i].Data, &plan.RowsetExpr{
				Expr: planExpr,
			})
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

	err = builder.addBinding(nodeID, tree.AliasClause{Alias: "_valuescan"}, ctx, "")
	return
}

// coerceValuesColumnToCommonType makes one VALUES column independent of row
// order. VALUE_SCAN materializes one vector per column, so every row expression
// must use the same complete type, including DECIMAL width and scale.
func (builder *QueryBuilder) coerceValuesColumnToCommonType(
	exprs []*plan.Expr,
	pureNulls []bool,
	columnIdx int,
) (plan.Type, error) {
	hasDecimal := false
	hasPadSpace := false
	allPureNull := len(exprs) > 0
	for i, expr := range exprs {
		pureNull := i < len(pureNulls) && pureNulls[i]
		allPureNull = allPureNull && pureNull
		if pureNull || expr == nil {
			continue
		}
		hasDecimal = hasDecimal || types.T(expr.Typ.Id).IsDecimal()
		hasPadSpace = hasPadSpace || makeTypeByPlan2Expr(expr).DeclaredType().Oid == types.T_char ||
			hasPadSpaceStringProvenance(expr)
	}

	commonInputs := make([]types.Type, 0, len(exprs))
	for i, expr := range exprs {
		if expr == nil || i < len(pureNulls) && pureNulls[i] {
			continue
		}
		typ := makeTypeByPlan2Expr(expr)
		if typ.Oid == types.T_any {
			continue
		}
		if hasDecimal {
			if exact, ok := setOperationIntegerLiteralDecimalType(expr); ok {
				typ = exact
			}
		}
		commonInputs = append(commonInputs, typ)
	}

	mixedTextBinaryType, mixedTextBinary := function.MixedTextBinaryCommonType(commonInputs)
	var commonType types.Type
	switch {
	case len(commonInputs) > 0:
		if pureCharType, ok := setOperationPureCharCommonType(commonInputs); ok {
			commonType = pureCharType
		} else if mixedTextBinary {
			commonType = mixedTextBinaryType
		} else {
			resolved, err := function.GetFunctionByName(builder.GetContext(), "coalesce", commonInputs)
			if err != nil {
				return plan.Type{}, moerr.NewParseErrorf(
					builder.GetContext(), "the %d column cann't cast to a same type", columnIdx)
			}
			castTypes, _ := resolved.ShouldDoImplicitTypeCast()
			if len(castTypes) > 0 {
				commonType = castTypes[0]
			} else {
				commonType = commonInputs[0]
				if commonType.Oid == types.T_varchar || commonType.Oid == types.T_char {
					for _, typ := range commonInputs[1:] {
						if typ.Width > commonType.Width {
							commonType.Width = typ.Width
						}
					}
				}
			}
		}
	case allPureNull:
		commonType = types.T_text.ToType()
	default:
		// Keep unresolved parameter-only columns in their existing domain. The
		// prepared-plan specialization pass will assign their runtime type.
		for i, expr := range exprs {
			if expr != nil && !(i < len(pureNulls) && pureNulls[i]) {
				commonType = makeTypeByPlan2Expr(expr)
				break
			}
		}
	}

	commonPlanType := makePlan2Type(&commonType)
	if err := setExpressionCollation(builder.GetContext(), "values", exprs, &commonPlanType); err != nil {
		return plan.Type{}, err
	}
	if mixedTextBinary {
		applyMixedTextBinaryCollationType(&commonPlanType)
	}
	commonType = makeTypeByPlan2Type(commonPlanType)
	// Physical types do not carry CHAR-derived comparison provenance. Retain
	// it on the column so comparisons and DISTINCT use the PAD SPACE domain.
	if commonType.Oid == types.T_varchar || commonType.Oid == types.T_text {
		commonPlanType.PadSpace = hasPadSpace
	}
	commonPlanType.NotNullable = len(exprs) > 0
	for i, expr := range exprs {
		pureNull := i < len(pureNulls) && pureNulls[i]
		if expr == nil || pureNull || !expr.Typ.NotNullable {
			commonPlanType.NotNullable = false
		}
	}

	for i, expr := range exprs {
		if expr == nil {
			continue
		}
		pureNull := i < len(pureNulls) && pureNulls[i]
		sourceType := makeTypeByPlan2Expr(expr)
		if pureNull || sourceType.Oid == types.T_any {
			expr.Typ = commonPlanType
			expr.Typ.NotNullable = false
			continue
		}
		if sourceType.Eq(commonType) && expr.Typ.SameCollation(commonPlanType) {
			continue
		}

		var err error
		if commonType.Oid == types.T_char {
			exprs[i], err = appendSetOperationCastBeforeExpr(builder.GetContext(), expr, commonPlanType)
		} else {
			exprs[i], err = appendCastBeforeExpr(builder.GetContext(), expr, commonPlanType)
		}
		if err != nil {
			return plan.Type{}, err
		}
	}

	return commonPlanType, nil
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
	if len(boundHavingList) == 0 {
		return nodeID, nil
	}

	newFilterList := make([]*plan.Expr, 0, len(boundHavingList))
	for _, cond := range boundHavingList {
		var expr *plan.Expr
		if nodeID, expr, err = builder.flattenFilterSubqueriesGuarded(nodeID, cond, ctx, len(boundHavingList) > 1); err != nil {
			return
		}
		newFilterList = append(newFilterList, expr)
	}

	nodeID = builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{nodeID},
		FilterList: newFilterList,
	}, ctx)
	return nodeID, nil
}

func (builder *QueryBuilder) appendSampleNode(
	ctx *BindContext,
	nodeID int32,
	boundHavingList []*plan.Expr,
) (newNodeID int32, err error) {
	if ctx.sampleFunc.direction != tree.DefaultDirection {
		if ctx.isGroupingSet {
			return 0, moerr.NewNYI(builder.GetContext(), "ordered row selection with grouping sets")
		}
		nodeID, err = builder.appendOrderedRows(ctx, nodeID, boundHavingList)
		if err != nil {
			return 0, err
		}
	} else {
		nodeID = builder.appendNode(generateSamplePlanNode(ctx, nodeID), ctx)
	}

	if len(boundHavingList) > 0 {
		var newFilterList []*plan.Expr
		var expr *plan.Expr

		for _, cond := range boundHavingList {
			if nodeID, expr, err = builder.flattenFilterSubqueriesGuarded(nodeID, cond, ctx, len(boundHavingList) > 1); err != nil {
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

func isBareScalarHavingWithSimpleGroup(clause *tree.SelectClause) bool {
	if clause == nil || clause.GroupBy == nil || clause.Having == nil || len(clause.Windows) != 0 {
		return false
	}
	group := clause.GroupBy
	if group.Apart || group.Cube || group.GroupingSets || group.Rollup ||
		len(group.GroupByExprsList) != 1 || len(group.GroupByExprsList[0]) == 0 {
		return false
	}
	sub, ok := unwrapParenExpr(clause.Having.Expr).(*tree.Subquery)
	return ok && !sub.Exists
}

func groupedScalarHavingZero(ctx context.Context, typ plan.Type) (*plan.Expr, error) {
	// SET shares the uint64 storage OID. Its enum metadata distinguishes it
	// from ordinary numerics; never reinterpret a special type's storage.
	if isEnumOrSetPlanType(&typ) || typ.Enumvalues != "" || typ.EnumCollation != 0 {
		return nil, nil
	}
	zeroType := plan.Type{
		Id:                typ.Id,
		Width:             typ.Width,
		Scale:             typ.Scale,
		NumericAttributes: typ.NumericAttributes,
		NotNullable:       true,
	}
	lit := &plan.Literal{}
	// typeswitch:partial only ordinary MySQL integer, floating and decimal domains
	switch types.T(typ.Id) {
	case types.T_int8:
		lit.Value = &plan.Literal_I8Val{}
	case types.T_int16:
		lit.Value = &plan.Literal_I16Val{}
	case types.T_int32:
		lit.Value = &plan.Literal_I32Val{}
	case types.T_int64:
		lit.Value = &plan.Literal_I64Val{}
	case types.T_uint8:
		lit.Value = &plan.Literal_U8Val{}
	case types.T_uint16:
		lit.Value = &plan.Literal_U16Val{}
	case types.T_uint32:
		lit.Value = &plan.Literal_U32Val{}
	case types.T_uint64:
		lit.Value = &plan.Literal_U64Val{}
	case types.T_float32:
		lit.Value = &plan.Literal_Fval{}
	case types.T_float64:
		lit.Value = &plan.Literal_Dval{}
	case types.T_decimal64:
		lit.Value = &plan.Literal_Decimal64Val{Decimal64Val: &plan.Decimal64{}}
	case types.T_decimal128:
		lit.Value = &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{}}
	case types.T_decimal256:
		// The plan literal has no Decimal256 carrier. Bind an exact constant
		// through the decimal text cast, just as for wide decimal literals.
		return appendCastBeforeExpr(ctx, makePlan2DecimalSourceExpr("0", false), zeroType)
	default:
		return nil, nil
	}
	return plan.NewLiteralExpr(zeroType, lit), nil
}

func (builder *QueryBuilder) appendAggNode(
	ctx *BindContext,
	nodeID int32,
	boundHavingList []*plan.Expr,
	rollupFilter bool,
) (int32, []*plan.Expr, error) {
	return builder.appendAggNodeWithScalarHaving(ctx, nodeID, boundHavingList, rollupFilter, false)
}

func (builder *QueryBuilder) appendAggNodeWithScalarHaving(
	ctx *BindContext,
	nodeID int32,
	boundHavingList []*plan.Expr,
	rollupFilter bool,
	scalarHaving bool,
) (newNodeID int32, postTimeWindowHavingList []*plan.Expr, err error) {
	if ctx.bindingRecurQueryBlock() {
		err = moerr.NewInternalError(builder.GetContext(), "not support aggregate function recursive cte")
		return
	}

	// Check the original aggregate argument before COUNT(non_null_column)
	// can be lowered to STARCOUNT. The proof applies to the whole HAVING.
	if !rollupFilter && isAlwaysTrueGroupedCountHaving(ctx, boundHavingList) {
		boundHavingList = nil
	}

	groupBy := ctx.groups
	groupingFlag := ctx.groupingFlag
	var groupByHashKey []int32
	if !hasInactiveGroupingColumn(groupingFlag) {
		required := make([]bool, len(groupBy))
		for i, expr := range groupBy {
			required[i] = hasPadSpaceStringProvenance(expr)
		}
		for displayPos, storagePos := range ctx.mysqlSpecialGroupStorageSlots {
			if isEnumPlanType(&groupBy[storagePos].Typ) {
				required[displayPos] = true
			}
		}
		var physicalKeys []*plan.Expr
		physicalKeys, err = builder.buildPhysicalEqualityKeyList(groupBy, required)
		if err != nil {
			return
		}
		for displayPos, storagePos := range ctx.mysqlSpecialGroupStorageSlots {
			if isEnumPlanType(&groupBy[storagePos].Typ) {
				physicalKeys[storagePos] = DeepCopyExpr(physicalKeys[displayPos])
			}
		}
		groupBy, groupByHashKey, err = CompactPhysicalGroupKeys(groupBy, physicalKeys)
		if err != nil {
			return
		}
		if len(groupBy) > len(ctx.groups) && len(groupingFlag) > 0 {
			groupingFlag = slices.Clone(groupingFlag)
			for range len(groupBy) - len(ctx.groups) {
				groupingFlag = append(groupingFlag, true)
			}
		}
	}

	var sortRollupOrder []*plan.OrderBySpec
	orderedRollupInput := false
	if ctx.sortRollup {
		// Sort by the physical equality keys when padding-aware grouping added
		// hidden keys; otherwise the visible grouping expressions are enough.
		sortExprs := groupBy
		if len(groupByHashKey) > 0 {
			sortExprs = make([]*plan.Expr, 0, len(groupByHashKey))
			for _, idx := range groupByHashKey {
				sortExprs = append(sortExprs, groupBy[idx])
			}
		}
		// Reuse order only after the child plan proves a complete global SORT
		// through direct projections and filters. The isolated cost probe's
		// proof cannot replace checking this actual input's bound lineage.
		// Never reuse the property when hidden pad-space equality keys were added:
		// the visible AST order does not prove that physical key order.
		orderedRollupInput = len(groupByHashKey) == 0 &&
			builder.sortRollupNodeInputOrdered(nodeID, sortExprs)
		if !orderedRollupInput {
			sortRollupOrder = make([]*plan.OrderBySpec, len(sortExprs))
			for i, expr := range sortExprs {
				sortRollupOrder[i] = &plan.OrderBySpec{
					Expr: DeepCopyExpr(expr),
					Flag: plan.OrderBySpec_INTERNAL | plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_FIRST,
				}
			}
			nodeID = builder.appendNode(&plan.Node{
				NodeType: plan.Node_SORT,
				Children: []int32{nodeID},
				OrderBy:  sortRollupOrder,
				SpillMem: builder.sortSpillMem,
			}, ctx)
		}
	}

	extraOptions := ""
	if ctx.sortRollup {
		extraOptions = EncodeSortRollupOption()
	}
	builder.recordGroupingFlags(ctx.groupTag, len(groupBy), groupingFlag, ctx.sortRollup)
	nodeID = builder.appendNode(&plan.Node{
		NodeType:       plan.Node_AGG,
		Children:       []int32{nodeID},
		GroupBy:        groupBy,
		GroupingFlag:   groupingFlag,
		GroupByHashKey: groupByHashKey,
		AggList:        ctx.aggregates,
		BindingTags:    []int32{ctx.groupTag, ctx.aggregateTag},
		SpillMem:       builder.aggSpillMem,
		ExtraOptions:   extraOptions,
	}, ctx)

	// Plan-level rewrite: count(not_null_col) -> starcount (ObjName + Obj) so compile uses countStarExec.
	if aggNode := builder.qry.Nodes[nodeID]; len(aggNode.Children) > 0 {
		if childNode := builder.qry.Nodes[aggNode.Children[0]]; childNode.NodeType == plan.Node_TABLE_SCAN && childNode.TableDef != nil {
			RewriteCountNotNullColToStarcount(aggNode, childNode.TableDef)
		}
	}

	preWindowHavingList, _ := splitWindowDependentHavingFilters(boundHavingList, ctx.windowTag)
	if ctx.timeTag > 0 {
		preWindowHavingList, postTimeWindowHavingList = splitTimeWindowDependentHavingFilters(preWindowHavingList, ctx.timeTag)
	}
	if len(preWindowHavingList) > 0 {
		var newFilterList []*plan.Expr
		var expr *plan.Expr

		for _, cond := range preWindowHavingList {
			sub := cond.GetSub()
			bareScalar := scalarHaving && len(boundHavingList) == 1 &&
				sub != nil && sub.Typ == plan.SubqueryRef_SCALAR && sub.Child == nil && sub.RowSize == 1
			if bareScalar {
				var zero *plan.Expr
				zero, err = groupedScalarHavingZero(builder.GetContext(), cond.Typ)
				if err != nil {
					return
				}
				bareScalar = zero != nil
			}
			if nodeID, expr, err = builder.flattenFilterSubqueriesGuarded(nodeID, cond, ctx, len(boundHavingList) > 1); err != nil {
				return
			}
			if bareScalar && expr != nil {
				// Consume the flattened scalar exactly once. Its existing NULL
				// result (including no row) and cardinality checks stay intact.
				var zero *plan.Expr
				zero, err = groupedScalarHavingZero(builder.GetContext(), expr.Typ)
				if err != nil {
					return
				}
				if zero != nil {
					expr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "<>", []*plan.Expr{expr, zero})
					if err != nil {
						return
					}
				}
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
	interval, sliding, ts, wEnd, gapFillStart, gapFillEnd *Expr,
	astTimeWindow *tree.TimeWindow,
) (newNodeID int32, err error) {
	if ctx.bindingRecurStmt() {
		err = moerr.NewInternalError(builder.GetContext(), "not support time window in recursive cte")
		return
	}
	if fillType == plan.Node_LINEAR {
		realAggCount := len(collectTimeWindowFillCols(ctx))
		if len(fillCols) != realAggCount || len(fillVals) != realAggCount {
			err = moerr.NewInternalErrorf(
				builder.GetContext(),
				"linear fill layout mismatch: aggregates=%d fill columns=%d fill values=%d",
				realAggCount,
				len(fillCols),
				len(fillVals),
			)
			return
		}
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
			partitionCol := GetColExpr(ctx.groups[i].Typ, ctx.groupTag, int32(i))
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
		GapFillStart:          gapFillStart,
		GapFillEnd:            gapFillEnd,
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
		for i, expr := range fillVals {
			fillVals[i], err = builder.bindDependentJoinCondition(expr)
			if err != nil {
				return
			}
		}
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

	// Materialize every window's scalar producers over the post-aggregation
	// input before adding any window operator. Later windows must not introduce
	// joins that change an earlier window's input or column layout.
	for i, w := range ctx.windows {
		if nodeID, ctx.windows[i], err = builder.flattenSubqueries(nodeID, w, ctx); err != nil {
			return
		}
	}

	for i, w := range ctx.windows {
		nodeID = builder.appendWindowSpec(ctx, nodeID, ctx.windowTag, int32(i), w)
		builder.userWindowNodes[nodeID] = struct{}{}
	}

	for name, id := range ctx.windowByAst {
		builder.nameByColRef[[2]int32{ctx.windowTag, id}] = semanticAstDisplayName(name)
	}

	_, postWindowHavingList := splitWindowDependentHavingFilters(boundHavingList, ctx.windowTag)
	if len(postWindowHavingList) > 0 {
		var newFilterList []*plan.Expr
		var expr *plan.Expr

		for _, cond := range postWindowHavingList {
			if nodeID, expr, err = builder.flattenFilterSubqueriesGuarded(nodeID, cond, ctx, len(boundHavingList) > 1); err != nil {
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

// Partitioned windows consume one group at a time. Keep the partition
// operator and its window spec together for both SQL and DML windows.
func (builder *QueryBuilder) appendWindowSpec(ctx *BindContext, nodeID, tag, index int32, w *Expr) int32 {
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
			BindingTags: []int32{tag},
		}, ctx)
	}
	return builder.appendNode(&plan.Node{
		NodeType:    plan.Node_WINDOW,
		Children:    []int32{nodeID},
		WinSpecList: []*Expr{w},
		WindowIdx:   index,
		BindingTags: []int32{tag},
		SpillMem:    builder.sortSpillMem,
	}, ctx)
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

func splitTimeWindowDependentHavingFilters(boundHavingList []*plan.Expr, timeTag int32) (preWindow []*plan.Expr, postTimeWindow []*plan.Expr) {
	if len(boundHavingList) == 0 {
		return nil, nil
	}
	if timeTag <= 0 {
		return boundHavingList, nil
	}

	preWindow = make([]*plan.Expr, 0, len(boundHavingList))
	postTimeWindow = make([]*plan.Expr, 0, len(boundHavingList))
	for _, cond := range boundHavingList {
		if containsTag(cond, timeTag) {
			postTimeWindow = append(postTimeWindow, cond)
			continue
		}
		preWindow = append(preWindow, cond)
	}

	return preWindow, postTimeWindow
}

func (builder *QueryBuilder) appendProjectionNode(
	ctx *BindContext,
	nodeID int32,
	notCacheable bool,
) (newNodeID int32, err error) {
	update := ctx.joinedUpdate
	if update != nil {
		// FROM and WHERE define candidates. A SET subquery can itself add joins.
		nodeID, err = builder.selectJoinedUpdateRows(ctx, nodeID)
		if err != nil {
			return
		}
		defer func() { update.current = nil }()
	}
	for i, proj := range ctx.projects {
		if update != nil {
			update.current = update.assignments[i]
		}
		// Restrict Iceberg MERGE clause demand to this projection slot.
		savedActive := ctx.icebergMergeClauseActive
		ctx.icebergMergeClauseActive = ctx.icebergMergeClauseSlots != nil && ctx.icebergMergeClauseSlots[i]
		if ctx.bitCountScalarForward && len(ctx.projects) == 1 {
			nodeID, proj, _, err = builder.flattenSubqueriesWithConsumerAndChange(
				nodeID, proj, ctx, false, existentialIneligible, ctx.outerPaginationPending, true)
		} else {
			nodeID, proj, err = builder.flattenSubqueries(nodeID, proj, ctx)
		}
		ctx.icebergMergeClauseActive = savedActive
		if err != nil {
			return
		}
		ctx.projects[i] = proj
	}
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

func (builder *QueryBuilder) appendGroupingSetDistinctProjectionNode(
	ctx *BindContext,
	nodeID int32,
	resultLen int,
	notCacheable bool,
) (newNodeID int32, err error) {
	for i, proj := range ctx.projects {
		if nodeID, proj, err = builder.flattenSubqueries(nodeID, proj, ctx); err != nil {
			return
		}
		ctx.projects[i] = proj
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
	normalized, normalizeErr := normalizeGroupingSetProjects(
		builder.GetContext(),
		materializedProjects[:resultLen],
		originalProjects[:resultLen],
		false,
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

func (builder *QueryBuilder) buildPhysicalEqualityKeyList(
	exprs []*plan.Expr,
	required []bool,
) ([]*plan.Expr, error) {
	requiresKeyList := false
	for _, needKey := range required {
		requiresKeyList = requiresKeyList || needKey
	}
	if !requiresKeyList {
		return nil, nil
	}
	if len(exprs) != len(required) {
		return nil, moerr.NewInternalErrorNoCtx("physical equality key shape does not match projected row")
	}

	keyList := make([]*plan.Expr, len(exprs))
	for i, expr := range exprs {
		keyList[i] = DeepCopyExpr(expr)
		if required[i] {
			var err error
			var enumKey bool
			keyList[i], enumKey, err = enumEqualityKey(builder.GetContext(), expr)
			if err != nil {
				return nil, err
			}
			if enumKey {
				continue
			}
			keyList[i], err = appendSetOperationCastBeforeExpr(
				builder.GetContext(), DeepCopyExpr(expr), expr.Typ,
			)
			if err != nil {
				return nil, err
			}
		}
	}
	return keyList, nil
}

func (builder *QueryBuilder) appendDistinctNode(ctx *BindContext, nodeID int32) (int32, error) {
	projects := builder.qry.Nodes[nodeID].ProjectList
	required := make([]bool, len(projects))
	for i, project := range projects {
		required[i] = hasPadSpaceStringProvenance(project) || storedEnumDisplayType(project) != nil
	}

	physicalKeys, err := builder.buildPhysicalEqualityKeyList(projects, required)
	if err != nil {
		return 0, err
	}
	for visible, raw := range ctx.mysqlSpecialRawProjectPositions {
		// The raw slot is payload, not another equality key. Use the visible
		// ENUM's key so collated duplicate labels still form one group.
		if len(physicalKeys) > 0 && visible >= 0 && raw >= 0 && int(visible) < len(physicalKeys) && int(raw) < len(physicalKeys) {
			physicalKeys[raw] = DeepCopyExpr(physicalKeys[visible])
		}
	}

	return builder.appendNode(&plan.Node{
		NodeType:                plan.Node_DISTINCT,
		Children:                []int32{nodeID},
		PhysicalEqualityKeyList: physicalKeys,
	}, ctx), nil
}

func (builder *QueryBuilder) appendSortNode(ctx *BindContext, nodeID int32, boundOrderBys []*plan.OrderBySpec) int32 {
	return builder.appendNode(&plan.Node{
		NodeType: plan.Node_SORT,
		Children: []int32{nodeID},
		OrderBy:  boundOrderBys,
		SpillMem: builder.sortSpillMem,
	}, ctx)
}

// appendDistinctOrderProjectionNode materializes derived DISTINCT ordering
// expressions after duplicate elimination. This keeps the DISTINCT tuple
// unchanged and preserves the column-only sort-key shape used by optimizer and
// spill paths.
func (builder *QueryBuilder) appendDistinctOrderProjectionNode(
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
	projectTags := map[int32]bool{ctx.projectTag: true}
	notCacheable := false
	for _, orderBy := range boundOrderBys {
		orderExpr := orderBy.Expr
		if col := orderExpr.GetCol(); col != nil && col.RelPos == ctx.projectTag {
			orderBy.Expr = GetColExpr(orderExpr.Typ, outputTag, col.ColPos)
			continue
		}

		if !containsOnlyTags(orderExpr, projectTags) {
			return 0, 0, moerr.NewInternalError(builder.GetContext(), "DISTINCT ORDER BY expression escaped projection scope")
		}
		key, keyErr := projectExprKey(orderExpr)
		if keyErr != nil {
			return 0, 0, keyErr
		}
		pos, exists := derivedByExpr[key]
		if !exists {
			pos = int32(len(projects))
			derivedByExpr[key] = pos
			projects = append(projects, orderExpr)
			if detectedExprWhetherTimeRelated(orderExpr) {
				notCacheable = true
			}
		}
		orderBy.Expr = GetColExpr(orderExpr.Typ, outputTag, pos)
	}

	newNodeID = builder.appendNode(&plan.Node{
		NodeType:     plan.Node_PROJECT,
		ProjectList:  projects,
		Children:     []int32{nodeID},
		BindingTags:  []int32{outputTag},
		NotCacheable: notCacheable,
	}, ctx)
	return newNodeID, outputTag, nil
}

func (builder *QueryBuilder) appendResultProjectionNode(ctx *BindContext, nodeID int32, resultLen int, sourceTag int32) int32 {
	for i := 0; i < resultLen; i++ {
		pos := int32(i)
		if raw, ok := ctx.mysqlSpecialRawProjectPositions[pos]; ok && ctx.isDistinct {
			pos = raw
		}
		ctx.results = append(ctx.results, GetColExpr(ctx.projects[pos].Typ, sourceTag, pos))
	}

	ctx.resultTag = builder.genNewBindTag()
	return builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: ctx.results,
		Children:    []int32{nodeID},
		BindingTags: []int32{ctx.resultTag},
	}, ctx)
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
		arg2 = tree.NewTimeUnitExpr("microsecond")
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

const (
	unsupportedTimeWindowIntervalUnit = "Time Window aggregate only support MICROSECOND, SECOND, MINUTE, HOUR, DAY as the time unit"
	timeWindowIntervalMustBePositive  = "time window interval must be greater than zero"
	timeWindowSlidingMustBePositive   = "time window sliding value must be greater than zero"
)

func validateTimeWindowIntervalUnits(ctx context.Context, astTimeWindow *tree.TimeWindow) error {
	if astTimeWindow == nil {
		return nil
	}
	if err := validateTimeWindowIntervalUnit(ctx, astTimeWindow.Interval.Unit); err != nil {
		return err
	}
	if err := validateTimeWindowIntervalValue(ctx, astTimeWindow.Interval.Val, timeWindowIntervalMustBePositive); err != nil {
		return err
	}
	if astTimeWindow.Sliding != nil {
		if err := validateTimeWindowIntervalUnit(ctx, astTimeWindow.Sliding.Unit); err != nil {
			return err
		}
		if err := validateTimeWindowIntervalValue(ctx, astTimeWindow.Sliding.Val, timeWindowSlidingMustBePositive); err != nil {
			return err
		}
	}
	return nil
}

func validateTimeWindowIntervalValue(ctx context.Context, expr tree.Expr, message string) error {
	val, ok := expr.(*tree.NumVal)
	if !ok {
		return nil
	}
	n, ok := val.Int64()
	if !ok {
		return nil
	}
	if n <= 0 {
		return moerr.NewInvalidInput(ctx, message)
	}
	return nil
}

func validateTimeWindowIntervalUnit(ctx context.Context, unit string) error {
	typ, err := types.IntervalTypeOf(unit)
	if err != nil {
		return err
	}
	switch typ {
	case types.MicroSecond, types.Second, types.Minute, types.Hour, types.Day:
		return nil
	default:
		return moerr.NewNotSupported(ctx, unsupportedTimeWindowIntervalUnit)
	}
}

func appendSelectList(
	builder *QueryBuilder,
	ctx *BindContext,
	selectList tree.SelectExprs, exprs ...tree.SelectExpr) (tree.SelectExprs, error) {
	return appendSelectListWithGroupingOrder(
		builder,
		ctx,
		selectList,
		ctx.groupingSetOrderHiddenCount,
		exprs...,
	)
}

func appendSelectListWithGroupingOrder(
	builder *QueryBuilder,
	ctx *BindContext,
	selectList tree.SelectExprs,
	groupingOrderHiddenCount int,
	exprs ...tree.SelectExpr,
) (tree.SelectExprs, error) {
	accountId, err := builder.compCtx.GetAccountId()
	if err != nil {
		return nil, err
	}
	hiddenStart := len(exprs) - groupingOrderHiddenCount
	if hiddenStart < 0 {
		return nil, moerr.NewInternalError(builder.GetContext(), "grouping ORDER BY projection count exceeds select list")
	}
	orderAliases := make(map[string][]tree.Expr, len(ctx.groupingSetOrderAliases))
	for alias, candidates := range ctx.groupingSetOrderAliases {
		orderAliases[alias] = append([]tree.Expr(nil), candidates...)
	}
	for exprIdx, selectExpr := range exprs {
		generatedOrderExpr := exprIdx >= hiddenStart
		selectStart := len(selectList)
		qualifyExpr := func(expr tree.Expr) (tree.Expr, error) {
			if generatedOrderExpr {
				var sourceProbe *tree.GroupingSetOrderSourceProbe
				if selectExpr.As != nil && !selectExpr.As.Empty() {
					sourceProbe = ctx.groupingSetOrderSourceProbes[selectExpr.As.Compare()]
				}
				return qualifyGroupingSetHiddenOrderExpr(ctx, expr, orderAliases, sourceProbe)
			}
			return ctx.qualifyColumnNames(expr, NoAlias)
		}
		if all, ok := selectExpr.Expr.(*tree.ValueOf); ok && all.All {
			if selectList, err = spreadSelectValues(builder, ctx, selectList, all, selectExpr.As, qualifyExpr); err != nil {
				return nil, err
			}
			continue
		}
		switch expr := selectExpr.Expr.(type) {
		case tree.UnqualifiedStar:
			var cols []tree.SelectExpr
			var names []string
			var provenances headingProvenanceMap
			if ctx.syntheticPageStar && len(ctx.bindingByTable) == 1 {
				// A generated page's own star carries its sole derived
				// binding's visible columns by relation tag and ordinal:
				// the authored display names and heading provenance still
				// travel, but the reference never resolves through a name
				// so duplicate authored headings stay positional here.
				for _, binding := range ctx.bindingByTable {
					displayCols := binding.originCols
					if len(displayCols) != len(binding.cols) {
						displayCols = binding.cols
					}
					for i, col := range binding.cols {
						// The page's inventory is the sole derived relation's
						// logical, already-projected slots, so visibility is decided
						// per ordinal only: a genuinely hidden slot skips by its bit,
						// while an authored alias keeps its slot even when its chosen
						// spelling collides with a reserved internal name. Table-star
						// hidden/external/privilege filtering stays upstream where the
						// user authored the projection.
						if binding.colIsHidden[i] {
							continue
						}
						if accountId != catalog.System_Account && binding.isClusterTable && util.IsClusterTableAttribute(col) {
							continue
						}
						expr := tree.NewUnresolvedName(tree.NewCStr(binding.table, ctx.lower), tree.NewCStr(col, 1))
						if builder.syntheticStarOrdinals == nil {
							builder.syntheticStarOrdinals = make(map[*tree.UnresolvedName]syntheticStarOrdinal)
						}
						builder.syntheticStarOrdinals[expr] = syntheticStarOrdinal{binding: binding, colPos: int32(i)}
						cols = append(cols, tree.SelectExpr{Expr: expr})
						names = append(names, displayCols[i])
						if provenance, ok := binding.headingProvenance[int32(i)]; ok {
							if provenances == nil {
								provenances = make(headingProvenanceMap)
							}
							provenances[int32(len(cols)-1)] = cloneHeadingProvenance(provenance)
						}
					}
				}
			} else {
				cols, names, provenances, err = ctx.unfoldStar(builder.GetContext(), "", accountId == catalog.System_Account)
				if err != nil {
					return nil, err
				}
			}
			for i, name := range names {
				selectList = append(selectList, cols[i])
				ctx.appendHeading(name, provenances[int32(i)])
			}

		case *tree.SampleExpr:
			var err error
			if err = ctx.sampleFunc.GenerateSampleFunc(expr); err != nil {
				return nil, err
			}

			oldLen := len(selectList)
			columns, isStar := expr.GetColumns()
			if isStar {
				if selectList, err = appendSelectListWithGroupingOrder(builder, ctx, selectList, 0, tree.SelectExpr{Expr: tree.UnqualifiedStar{}}); err != nil {
					return nil, err
				}
			} else {
				recorded := recordedSampleHeadings(&exprs[exprIdx], len(columns))
				for i, column := range columns {
					item := []tree.SelectExpr{{Expr: column, ImplicitOutput: recorded[i]}}
					if selectList, err = appendSelectListWithGroupingOrder(builder, ctx, selectList, 0, item...); err != nil {
						return nil, err
					}
					recorded[i] = item[0].ImplicitOutput
				}
			}

			// deal with alias.
			sampleCount := len(selectList) - oldLen
			if selectExpr.As != nil && !selectExpr.As.Empty() {
				if sampleCount != 1 {
					return nil, moerr.NewSyntaxError(builder.GetContext(), "sample multi columns cannot have alias")
				}
				ctx.setHeading(len(ctx.headings)-1, selectExpr.As.Origin(), headingProvenance{})
				selectList[len(selectList)-1].As = selectExpr.As
			}

			ctx.sampleFunc.SetStartOffset(oldLen, sampleCount)

		case *tree.UnresolvedName:
			if expr.Star {
				cols, names, provenances, err := ctx.unfoldStar(builder.GetContext(), expr.ColName(), accountId == catalog.System_Account)
				if err != nil {
					return nil, err
				}
				selectList = append(selectList, cols...)
				for i, name := range names {
					ctx.appendHeading(name, provenances[int32(i)])
				}
			} else {
				if selectExpr.As != nil && !selectExpr.As.Empty() {
					provenance := ctx.generatedHeadingProvenance[int32(exprIdx)]
					ctx.appendHeading(selectExpr.As.Origin(), provenance)
				} else {
					heading, provenance := implicitSelectHeading(expr)
					ctx.appendHeading(heading, provenance)
				}

				newExpr, err := qualifyExpr(expr)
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
				// Result transport uses TEXT, but the reusable source AST still
				// denotes untyped NULL (including SET's synthetic SELECT).
				copy := *expr
				copy.ValType = tree.P_nulltext
				expr = &copy
			}

			if selectExpr.As != nil && !selectExpr.As.Empty() {
				ctx.appendHeading(selectExpr.As.Origin(), headingProvenance{})
			} else {
				heading, provenance := implicitSelectHeading(expr)
				ctx.appendHeading(heading, provenance)
			}

			selectList = append(selectList, tree.SelectExpr{
				Expr: expr,
				As:   selectExpr.As,
			})
		default:
			if selectExpr.As != nil && !selectExpr.As.Empty() {
				provenance := ctx.generatedHeadingProvenance[int32(exprIdx)]
				ctx.appendHeading(selectExpr.As.Origin(), provenance)
			} else {
				heading, provenance := stableSelectHeading(&exprs[exprIdx], expr)
				ctx.appendHeading(heading, provenance)
				for {
					paren, ok := expr.(*tree.ParenExpr)
					if !ok {
						break
					}
					expr = paren.Expr
				}
			}

			newExpr, err := qualifyExpr(expr)
			if err != nil {
				return nil, err
			}

			selectList = append(selectList, tree.SelectExpr{
				Expr: newExpr,
				As:   selectExpr.As,
			})
		}

		// Export the heading separately from the natural column name used by
		// ORDER BY and HAVING. Neither belongs in the explicit alias map.
		if output, ok := graphSelectOutputOf(&selectExpr); ok {
			ctx.setHeading(selectStart, output.heading, output.provenance)
			if ctx.graphOutputColumns == nil {
				ctx.graphOutputColumns = make(map[int32]string)
			}
			ctx.graphOutputColumns[int32(selectStart)] = output.columnName
		}
		if groupingOrderHiddenCount > 0 && !generatedOrderExpr && selectExpr.As != nil && !selectExpr.As.Empty() {
			if len(selectList)-selectStart != 1 {
				return nil, moerr.NewInternalError(builder.GetContext(), "aliased select expression did not produce exactly one column")
			}
			alias := selectExpr.As.Compare()
			orderAliases[alias] = append(orderAliases[alias], cloneTreeExpr(selectList[selectStart].Expr))
		}
	}
	return selectList, nil
}

// qualifyGroupingSetHiddenOrderExpr resolves a generated grouping-set sort key
// only after the branch FROM scope exists. Source columns therefore win inside
// compound ORDER BY expressions; a missing source name falls back to the first
// select alias. GROUPING() arguments always stay in the source namespace.
func qualifyGroupingSetHiddenOrderExpr(
	ctx *BindContext,
	astExpr tree.Expr,
	aliases map[string][]tree.Expr,
	sourceProbe *tree.GroupingSetOrderSourceProbe,
) (tree.Expr, error) {
	if sourceProbe != nil {
		name, ok := unwrapParenExpr(astExpr).(*tree.UnresolvedName)
		if !ok || name.Star || name.NumParts != 1 {
			return nil, moerr.NewInternalError(ctx.binder.GetContext(), "generated ORDER BY source probe is not a column name")
		}
		_, sourceFound := ctx.bindingByCol[name.ColName()]
		if sourceProbe.Resolved && sourceProbe.SourceFound != sourceFound {
			return nil, moerr.NewInternalError(ctx.binder.GetContext(), "generated grouping-set branches disagree on ORDER BY source resolution")
		}
		sourceProbe.Resolved = true
		sourceProbe.SourceFound = sourceFound
		if sourceFound {
			return ctx.qualifyColumnNames(astExpr, NoAlias)
		}
		// The outer ORDER BY will use the already-materialized output alias.
		// Keep this otherwise-unused UNION slot cheap and side-effect free.
		return tree.NewNumVal(int64(0), "0", false, tree.P_int64), nil
	}

	qualified := cloneTreeExpr(astExpr)
	var bindErr error
	walkASTExpressions(qualified, func(expr tree.Expr) bool {
		function, ok := expr.(*tree.FuncExpr)
		if !ok || function.FuncName == nil || function.FuncName.Compare() != "grouping" {
			return true
		}
		for i := range function.Exprs {
			function.Exprs[i], bindErr = ctx.qualifyColumnNames(function.Exprs[i], NoAlias)
			if bindErr != nil {
				return false
			}
		}
		return false
	})
	if bindErr != nil {
		return nil, bindErr
	}

	fallbackNames := make(map[string]struct{})
	walkASTExpressions(qualified, func(expr tree.Expr) bool {
		if _, subquery := expr.(*tree.Subquery); subquery {
			return false
		}
		if function, ok := expr.(*tree.FuncExpr); ok && function.FuncName != nil && function.FuncName.Compare() == "grouping" {
			return false
		}
		name, ok := expr.(*tree.UnresolvedName)
		if !ok || name.Star || name.NumParts != 1 {
			return true
		}
		if _, sourceExists := ctx.bindingByCol[name.ColName()]; !sourceExists {
			fallbackNames[name.ColName()] = struct{}{}
		}
		return true
	})

	aliasMap := make(map[string]*aliasItem, len(fallbackNames))
	for name := range fallbackNames {
		candidates := aliases[name]
		if len(candidates) == 0 {
			continue
		}
		selected := candidates[0]
		ambiguous := false
		for _, candidate := range candidates[1:] {
			if !isDirectOrderColumn(selected) {
				break
			}
			if !isDirectOrderColumn(candidate) {
				selected = candidate
				continue
			}
			if canonicalGroupByAstKey(ctx, selected) != canonicalGroupByAstKey(ctx, candidate) {
				ambiguous = true
				break
			}
		}
		if ambiguous {
			return nil, ambiguousOrderColumn(ctx.binder.GetContext(), name)
		}
		aliasMap[name] = &aliasItem{astExpr: cloneTreeExpr(selected)}
	}

	orderCtx := *ctx
	orderCtx.aliasMap = aliasMap
	return orderCtx.qualifyColumnNames(qualified, AliasAfterColumn)
}

// legalUTF8GeneratedHeading enforces the wire contract for GENERATED select
// headings only: a driver-facing column name must be legal UTF-8. The source
// text of an unaliased expression can carry raw literal bytes (e.g. a _binary
// literal), so the derived name gets invalid sequences replaced. Aliases and
// catalog names are appended by other sites and are intentionally untouched.
// SelectOutputColumnName returns the derived-table binding name for one
// select expression. Star expansion requires the source schema.
func SelectOutputColumnName(expr tree.SelectExpr) string {
	if expr.As != nil && !expr.As.Empty() {
		return strings.ToLower(expr.As.Origin())
	}
	heading, _ := implicitSelectHeading(expr.Expr)
	return strings.ToLower(heading)
}

type selectOutputHeading struct {
	heading    string
	provenance headingProvenance
}

func (o *selectOutputHeading) ImplicitHeading() string { return o.heading }

type sampleOutputHeadings struct {
	columns []tree.ImplicitSelectOutput
}

func (o *sampleOutputHeadings) ImplicitHeading() string { return "" }

func recordedSampleHeadings(item *tree.SelectExpr, count int) []tree.ImplicitSelectOutput {
	if recorded, ok := item.ImplicitOutput.(*sampleOutputHeadings); ok && len(recorded.columns) == count {
		return recorded.columns
	}
	recorded := &sampleOutputHeadings{columns: make([]tree.ImplicitSelectOutput, count)}
	item.ImplicitOutput = recorded
	return recorded.columns
}

func stableSelectHeading(item *tree.SelectExpr, expr tree.Expr) (string, headingProvenance) {
	if recorded, ok := item.ImplicitOutput.(*selectOutputHeading); ok {
		return recorded.heading, recorded.provenance
	}
	heading, provenance := implicitSelectHeading(expr)
	if item.ImplicitOutput == nil {
		item.ImplicitOutput = &selectOutputHeading{heading: heading, provenance: provenance}
	}
	return heading, provenance
}

func recordSelectHeadings(exprs tree.SelectExprs) {
	for i := range exprs {
		if exprs[i].As != nil && !exprs[i].As.Empty() {
			continue
		}
		switch expr := exprs[i].Expr.(type) {
		case tree.UnqualifiedStar, *tree.UnresolvedName, *tree.NumVal:
			continue
		case *tree.SampleExpr:
			columns, isStar := expr.GetColumns()
			if isStar {
				continue
			}
			recorded := recordedSampleHeadings(&exprs[i], len(columns))
			for j, column := range columns {
				item := []tree.SelectExpr{{Expr: column, ImplicitOutput: recorded[j]}}
				recordSelectHeadings(item)
				recorded[j] = item[0].ImplicitOutput
			}
			continue
		}
		stableSelectHeading(&exprs[i], exprs[i].Expr)
	}
}

func implicitSelectHeading(expr tree.Expr) (string, headingProvenance) {
	switch value := expr.(type) {
	case *tree.UnresolvedName:
		return value.ColNameOrigin(), headingProvenance{}
	case *tree.NumVal:
		return legalUTF8GeneratedHeading(tree.String(value, dialect.MYSQL)), headingProvenance{}
	default:
		if heading, ok := tree.NameConstHeading(expr); ok {
			return legalUTF8GeneratedHeading(heading), headingProvenance{}
		}
		heading, provenance := formatSelectExpressionHeading(expr)
		return legalUTF8GeneratedHeading(heading), provenance
	}
}

func legalUTF8GeneratedHeading(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "�")
}

// DATE_FORMAT and TIME_FORMAT patterns are case-sensitive SQL string literals.
// Preserve their spelling in the default result heading; otherwise a pattern
// such as %M would be displayed as the semantically different %m after CTAS
// identifier normalization. The first formatter pass is the cheap common path
// and detects the relevant function while rendering. Only expressions that
// actually contain one are rendered again with literal positions enabled.
func formatSelectExpressionHeading(expr tree.Expr) (string, headingProvenance) {
	for {
		paren, ok := expr.(*tree.ParenExpr)
		if !ok {
			break
		}
		expr = paren.Expr
	}

	detectCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithDateTimeFormatDetection())
	expr.Format(detectCtx)
	heading := detectCtx.String()
	if !detectCtx.HasDateTimeFormatFunction() {
		return heading, headingProvenance{}
	}

	var positions []tree.StringLiteralPosition
	formattedCtx := tree.NewFmtCtx(
		dialect.MYSQL,
		tree.WithSingleQuoteString(),
		tree.WithStringLiteralPositions(&positions),
	)
	expr.Format(formattedCtx)
	if len(positions) == 0 {
		// A dynamic format expression has no SQL string literal to preserve.
		// Returning the first-pass heading keeps the established identifier
		// normalization for the complete rendered heading.
		return heading, headingProvenance{}
	}
	formatted := formattedCtx.String()
	provenance := headingProvenanceFromLiteralPositions(formatted, positions)
	if len(provenance.parts) == 0 {
		return heading, headingProvenance{}
	}
	return formatted, provenance
}

func headingProvenanceFromLiteralPositions(
	formatted string,
	positions []tree.StringLiteralPosition,
) headingProvenance {
	parts := make([]headingPart, 0, len(positions)*2+1)
	previous := 0
	for _, position := range positions {
		if position.Start < previous || position.Start < 0 || position.End < position.Start || position.End > len(formatted) {
			return headingProvenance{}
		}
		if position.Start > previous {
			parts = append(parts, headingPart{text: formatted[previous:position.Start]})
		}
		parts = append(parts, headingPart{
			text:    formatted[position.Start:position.End],
			literal: true,
		})
		previous = position.End
	}
	if previous < len(formatted) {
		parts = append(parts, headingPart{text: formatted[previous:]})
	}
	if len(parts) == 0 {
		return headingProvenance{}
	}
	return headingProvenance{parts: parts}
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
	selectList tree.SelectExprs) error {
	ctx.binder = projectionBinder

	sampleRangeLeft, sampleRangeRight := ctx.sampleFunc.start, ctx.sampleFunc.start+ctx.sampleFunc.offset
	if ctx.sampleFunc.hasSampleFunc {
		// IF sample function exists, we should bind the sample column first.
		sampleList, err := ctx.sampleFunc.BindSampleColumn(ctx, projectionBinder, selectList[sampleRangeLeft:sampleRangeRight])
		if err != nil {
			return err
		}

		for i := range selectList[:sampleRangeLeft] {
			expr, err := bindProjectionExprWithNumericTarget(ctx, projectionBinder, selectList[i].Expr, i)
			if err != nil {
				return err
			}
			ctx.projects = append(ctx.projects, expr)
		}
		ctx.projects = append(ctx.projects, sampleList...)
	}

	for i := range selectList[sampleRangeRight:] {
		projectIdx := sampleRangeRight + i
		expr, err := bindProjectionExprWithNumericTarget(
			ctx,
			projectionBinder,
			selectList[projectIdx].Expr,
			projectIdx,
		)
		if err != nil {
			return err
		}

		ctx.projects = append(ctx.projects, expr)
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
	expr, err := projectionBinder.BindExpr(astExpr, 0, true)
	if err != nil {
		return nil, err
	}
	if !ctx.isDistinct && projectIdx < len(ctx.assignmentTargets) && ctx.assignmentTargets[projectIdx] != nil {
		target := ctx.assignmentTargets[projectIdx]
		expr = mysqlSpecialAssignmentValue(astExpr, expr, *target)
		if isEnumOrSetPlanType(target) {
			if raw, ok := projectionBinder.builder.projectedAssignmentStorage(expr, ctx.mysqlSpecialOrderTypeForExpr(expr), target); ok {
				expr = raw
			}
		}
	}
	return expr, nil
}

func (builder *QueryBuilder) appendStep(nodeID int32) int32 {
	stepPos := len(builder.qry.Steps)
	builder.qry.Steps = append(builder.qry.Steps, nodeID)
	return int32(stepPos)
}

func (builder *QueryBuilder) appendNode(node *plan.Node, ctx *BindContext) int32 {
	nodeID := int32(len(builder.qry.Nodes))
	switch node.NodeType {
	case plan.Node_UNION, plan.Node_INTERSECT, plan.Node_MINUS:
		// Their global deduplication phase is an aggregate, including set
		// nodes synthesized outside the SELECT binder.
		node.SpillMem = builder.aggSpillMem
	}
	if ctx != nil && len(node.ViewPath) == 0 {
		node.ViewPath = append([]*plan.ViewStep(nil), ctx.viewPath...)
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
	for factor, name := range graphTableImplicitNames(stmt) {
		if builder.graphNames == nil {
			builder.graphNames = make(map[*tree.AliasedTableExpr]string)
		}
		builder.graphNames[factor] = name
	}
	if len(stmt) == 1 {
		nodeID, _, err := builder.buildTable(stmt[0], ctx, nil)
		return nodeID, err
	}
	return 0, moerr.NewInternalError(ctx.binder.GetContext(), "FROM must contain one table expression")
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

// hoistRecursiveMemberLimit moves a parenthesized recursive member's
// LIMIT/OFFSET to the CTE result window instead of applying it per iteration.
// Copy the wrappers so their other query-block clauses still reach bindSelect
// and the original member remains reusable by a later CTE binding.
func (builder *QueryBuilder) hoistRecursiveMemberLimit(
	stmt tree.SelectStatement,
	cteLimit **tree.Limit,
) (tree.SelectStatement, error) {
	paren, ok := stmt.(*tree.ParenSelect)
	if !ok {
		return stmt, nil
	}
	if paren.Select.Limit != nil {
		if *cteLimit != nil {
			return nil, moerr.NewSyntaxError(builder.GetContext(), "multiple LIMIT clauses not allowed")
		}
		*cteLimit = paren.Select.Limit
	}
	member, err := builder.hoistRecursiveMemberLimit(paren.Select.Select, cteLimit)
	if err != nil {
		return nil, err
	}
	localSelect := *paren.Select
	localSelect.Select = member
	localSelect.Limit = nil
	localParen := *paren
	localParen.Select = &localSelect
	return &localParen, nil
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

		right := u.Right
		shadowed := false
		for {
			paren, ok := right.(*tree.ParenSelect)
			if !ok {
				break
			}
			// bindSelect establishes a scope at every Select wrapper.
			// WITH may wrap another parenthesized SELECT with LIMIT or
			// ORDER BY, so inspecting only the innermost Select loses it.
			shadowed = shadowed || withDeclares(paren.Select.With, name)
			right = paren.Select.Select
		}
		rt, ok := right.(*tree.SelectClause)
		if !ok {
			return false, left, false, nil
		}

		count, err := builder.checkRecursiveTable(rt.From.Tables[0], name, shadowed)
		if err != nil && count > 0 {
			return false, left, false, err
		}
		if count == 0 {
			return false, left, false, nil
		}
		if count > 1 {
			return false, left, false, moerr.NewParseErrorf(builder.GetContext(), "unsupport multiple recursive table expr in recursive CTE: %T", left)
		}
		// Preserve the wrapper so bindCte can hoist a parenthesized
		// LIMIT/OFFSET to the recursive CTE result window.
		*stmts = append(*stmts, u.Right)
		return true, &u.Left, !u.All, nil
	}
	return false, left, false, nil
}

// withDeclares reports whether a member-local WITH clause declares a CTE with
// the given name. Such a declaration shadows an identically named outer CTE
// for every unqualified reference inside the member, so those references
// resolve to the local declaration instead of recursing.
func withDeclares(with *tree.With, name string) bool {
	if with == nil {
		return false
	}
	for _, cte := range with.CTEs {
		if string(cte.Name.Alias) == name {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) checkRecursiveTable(stmt tree.TableExpr, name string, shadowed bool) (int, error) {
	switch tbl := stmt.(type) {
	case *tree.Select:
		return 0, moerr.NewParseErrorf(builder.GetContext(), "unsupport SUBQUERY in recursive CTE: %T", stmt)

	case *tree.TableName:
		// Binding resolves a CTE only for schema-less names, and a
		// member-local WITH declaring the same name shadows the outer
		// declaration for the whole member. A qualified or shadowed
		// reference therefore resolves to a physical table or to the
		// local CTE - it is not a recursive self-reference.
		if shadowed || len(tbl.SchemaName) != 0 {
			return 0, nil
		}
		table := string(tbl.ObjectName)
		// Follow buildTable's CTE resolution: only an unqualified reference can be
		// this CTE's recursive self-reference; a qualified reference resolves
		// against the physical catalog and must not count as recursion.
		if tbl.SchemaName == "" && table == name {
			return 1, nil
		}
		return 0, nil

	case *tree.JoinTableExpr:
		var err, err0 error
		if tbl.JoinType == tree.JOIN_TYPE_LEFT || tbl.JoinType == tree.JOIN_TYPE_RIGHT || tbl.JoinType == tree.JOIN_TYPE_FULL || tbl.JoinType == tree.JOIN_TYPE_NATURAL_LEFT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_RIGHT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_FULL {
			err0 = moerr.NewParseErrorf(builder.GetContext(), "unsupport outer join (LEFT/RIGHT/FULL) in recursive CTE: %T", stmt)
		}
		c1, err1 := builder.checkRecursiveTable(tbl.Left, name, shadowed)
		c2, err2 := builder.checkRecursiveTable(tbl.Right, name, shadowed)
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
		return builder.checkRecursiveTable(tbl.Expr, name, shadowed)

	case *tree.UnpivotTableExpr:
		count, err := builder.checkRecursiveTable(tbl.Source, name, shadowed)
		if err != nil || count == 0 {
			return count, err
		}
		return count, moerr.NewNotSupported(builder.GetContext(), "UNPIVOT over a recursive CTE self-reference")

	case *tree.AliasedTableExpr:
		return builder.checkRecursiveTable(tbl.Expr, name, shadowed)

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
	metadataSubscription *SubscriptionMetadata,
) (nodeID int32, err error) {
	if state, _ := builder.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state != nil {
		leave, enterErr := state.enter(obj, tableDef, snapshot)
		if enterErr != nil {
			return 0, enterErr
		}
		defer leave()
	}

	var memoFrame *viewSchemaMemoFrame

	viewDefString := tableDef.ViewSql.View
	if viewDefString == "" {
		return 0, nil
	}
	viewCtx := NewBindContext(builder, nil)
	// Preserve execution admission while keeping view name resolution isolated.
	viewCtx.ctasExecutionProtocolRequirement = ctx.ctasExecutionProtocolRequirement
	viewCtx.cteDatabase = schema
	// View expansion has its own name-resolution scope, but it must retain the
	// outer query's row-rewrite policy so base-table access rules still apply
	// when the table is reached through an ordinary view.
	viewCtx.remapOption = ctx.remapOption
	viewCtx.publishedViewInPublisherCatalog = ctx.publishedViewInPublisherCatalog
	viewCtx.restoreViewMySQLSpecialTypes = true
	viewCtx.snapshot = snapshot

	viewData := ViewData{}
	err = json.Unmarshal([]byte(viewDefString), &viewData)
	if err != nil {
		return 0, err
	}
	if viewData.RequiredProtocolVersion != nil {
		if *viewData.RequiredProtocolVersion < 0 {
			return 0, moerr.NewInvalidInput(
				builder.GetContext(), "invalid persisted view protocol version")
		}
		if err = RequirePersistedProtocolVersion(
			builder.GetContext(), builder.compCtx.GetProcess(),
			*viewData.RequiredProtocolVersion); err != nil {
			return 0, err
		}
	}

	// This definition's own persisted marker selects its binding generation in
	// BOTH directions: a release-authored (marker-free) definition rebinds
	// under the released legacy masking so an upgraded deployment keeps the
	// result the release authored, while a definition recorded with the
	// current generation keeps the corrected lexicals even when an enclosing
	// legacy definition surrounds it - the enclosing inference's ambient
	// marker must never leak through this fresh view binding context, so the
	// explicit assignment below clears it instead of only setting it.
	viewCtx.legacyCTEScope = viewData.CTEScopeProtocol == nil
	// The same per-definition marker also selects the released TimeWindow
	// ownership for this ordinary relation expansion: a release-authored view
	// keeps its authored root clause while peeled-wrapper TimeWindow clauses
	// stay inert, exactly as the released ordinary binder behaved.
	viewCtx.releasedTimeWindowPlacement = viewData.CTEScopeProtocol == nil

	viewData.Stmt, err = builder.metadataViewColumnsSQL(schema, table, viewData.Stmt, snapshot)
	if err != nil {
		return 0, err
	}

	parserSQLMode := legacyViewParserSQLMode
	if viewData.SQLMode != nil {
		parserSQLMode = *viewData.SQLMode
	}
	viewLowerCaseTableNames := ctx.lower
	if viewData.LowerCaseTableNames != nil {
		viewLowerCaseTableNames = *viewData.LowerCaseTableNames
	}
	viewCtx.lower = viewLowerCaseTableNames
	originStmts, err := mysql.ParseWithSQLMode(
		builder.GetContext(), viewData.Stmt, viewLowerCaseTableNames, parserSQLMode)
	defer func() {
		for _, s := range originStmts {
			s.Free()
		}
	}()
	if err != nil {
		return 0, err
	}
	if builder.GetContext().Value(viewSchemaContextKey{}) != nil && len(originStmts) != 1 {
		return 0, moerr.NewParseError(builder.GetContext(), "persisted View must contain one statement")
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
	if err = protectHistoricalTableListing(builder.GetContext(), schema, table, viewData.Stmt, snapshot, viewStmt.AsSource); err != nil {
		return 0, err
	}

	if state, _ := builder.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state != nil {
		if err = rejectViewSchemaUnstableStar(state.request, viewStmt.AsSource); err != nil {
			return 0, err
		}
		previousLower := state.lower
		state.lower = viewLowerCaseTableNames
		defer func() { state.lower = previousLower }()
		if viewData.RequiredProtocolVersion != nil {
			state.observeProtocol(*viewData.RequiredProtocolVersion)
		}
		// Description memo entries contain synthetic metadata-only scans.
		// Executable consumers must always bind their own real source subtree;
		// a warm Describe request cannot substitute a View scan for that tree.
		if !state.planning {
			memoFrame = state.beginMemo(obj, tableDef, snapshot, viewLowerCaseTableNames)
			if viewData.RequiredProtocolVersion != nil {
				memoFrame.requiredProtocol = *viewData.RequiredProtocolVersion
			}
			state.memoEligible = state.memoEligible && transparentViewProjection(viewStmt.AsSource) && obj.PubInfo == nil && builder.compCtx.GetQueryingSubscription() == nil && metadataSubscription == nil
			if cached, hit, loadErr := memoFrame.load(builder, viewCtx, obj, tableDef, snapshot, table); loadErr != nil {
				return 0, loadErr
			} else if hit {
				return cached, nil
			}
			state.memoFrames = append(state.memoFrames, memoFrame)
			defer func() { memoFrame.finish(viewCtx, err) }()
		}
		state.request.benchmark.bind()
	}

	isSubscriptionStatistics := isSubscriptionStatisticsView(schema, table, metadataSubscription)
	if isSubscriptionStatistics {
		meta := metadataSubscription.Meta
		if !rewriteSubscriptionStatisticsAccount(
			viewStmt.AsSource, uint32(meta.AccountId),
		) {
			return 0, moerr.NewInternalError(
				builder.GetContext(), "unsupported STATISTICS metadata visibility CTE",
			)
		}
		previousMetadata := builder.queryingSubscriptionMetadata
		builder.queryingSubscriptionMetadata = metadataSubscription
		defer func() { builder.queryingSubscriptionMetadata = previousMetadata }()
	}

	defaultDatabase := viewData.DefaultDatabase
	if obj.PubInfo != nil {
		var subscription *SubscriptionMeta
		subscription, viewCtx.publishedViewSource, err = BindPublishedView(builder.compCtx, obj, tableDef, snapshot, viewLowerCaseTableNames, ctx.publishedViewSubscription)
		if err != nil {
			return 0, err
		}
		viewCtx.publishedViewSubscription = subscription
		if viewCtx.publishedViewSource != nil {
			if defaultDatabase == "" {
				defaultDatabase = subscription.DbName
			}
		}
		previousSubscription := builder.compCtx.GetQueryingSubscription()
		builder.compCtx.SetQueryingSubscription(subscription)
		defer builder.compCtx.SetQueryingSubscription(previousSubscription)
	}
	viewCtx.defaultDatabase = defaultDatabase
	viewDependencyKey, err := FormatViewDependencyKey(schema, table, snapshot)
	if err != nil {
		return 0, err
	}
	accountID, err := builder.compCtx.GetAccountId()
	if err != nil {
		return 0, err
	}
	if resolver, ok := builder.compCtx.(ViewDependencyIdentityResolver); ok {
		accountID, err = resolver.ResolveViewDependencyAccount(obj, tableDef, snapshot)
		if err != nil {
			return 0, err
		}
	} else if snapshot != nil && snapshot.Tenant != nil {
		accountID = snapshot.Tenant.TenantID
	}
	viewSnapshot := DeepCopySnapshot(snapshot)
	if viewSnapshot == nil {
		viewSnapshot = &plan.Snapshot{}
	}
	if viewSnapshot.Tenant == nil {
		viewSnapshot.Tenant = &plan.SnapshotTenant{}
	}
	viewSnapshot.Tenant.TenantID = accountID
	step := &plan.ViewStep{
		DatabaseName: schema, ViewName: table, Snapshot: viewSnapshot,
		SubscriptionName: obj.SubscriptionName,
	}
	if obj.SchemaName != "" {
		step.DatabaseName = obj.SchemaName
	}
	if obj.ObjName != "" {
		step.ViewName = obj.ObjName
	}
	reuseKey := builder.viewReuseKey(ctx, obj, metadataSubscription, viewDependencyKey, viewLowerCaseTableNames)
	viewCtx.viewPath = append(append([]*plan.ViewStep(nil), ctx.viewPath...), step)

	if viewCtx.viewInBinding(schema, table, viewStmt) {
		return 0, moerr.NewParseErrorf(builder.GetContext(), "view %s reference itself", table)
	}
	viewCtx.cteName = table

	// A view body is a nested SELECT and must not inherit the outer FOR UPDATE
	// state. Otherwise the view body could emit its own LOCK_OP (e.g. above an
	// ORDER BY/LIMIT inside the view) on top of the outer LOCK_OP, locking
	// rows that fall outside the final result set.
	savedIsForUpdate := builder.isForUpdate
	builder.isForUpdate = false
	defer func() {
		builder.isForUpdate = savedIsForUpdate
	}()
	previousWarningContext := builder.compCtx.GetContext()
	storedViewContext := function.WithPersistedPowerBinding(previousWarningContext, !viewData.PowerNullOnNonFinite)
	storedViewContext = function.WithPersistedRadixBinding(storedViewContext, !viewData.RadixMagnitude)
	storedViewContext = context.WithValue(storedViewContext, dateCastBindingKey{}, dateCastBinding{legacy: !viewData.CompactDateCast})
	builder.compCtx.SetContext(WithJSONMergeWarningOrigin(
		defines.WithPersistentViewBinding(storedViewContext), JSONMergeWarningStoredView))
	defer builder.compCtx.SetContext(previousWarningContext)

	if capture, ok := builder.compCtx.(viewDependencyScope); ok {
		if err := capture.enterNestedView(); err != nil {
			return 0, err
		}
		defer capture.leaveNestedView()
	}
	if isSubscriptionStatistics {
		previousSubscription := builder.compCtx.GetQueryingSubscription()
		builder.compCtx.SetQueryingSubscription(metadataSubscription.Meta)
		defer builder.compCtx.SetQueryingSubscription(previousSubscription)
	}
	viewNodeStart := len(builder.qry.Nodes)
	nodeID, err = builder.bindSelect(viewStmt.AsSource, viewCtx, false)
	if err != nil {
		return
	}
	// Views written before the protocol marker was introduced are still
	// rebound from SQL. Recheck the finalized plan before exposing it to the
	// outer query; the cluster admission floor protects older CN binaries, and
	// this local check protects a capable reader with a stale catalog marker.
	if err = RequirePersistedIPFunctionProtocol(
		builder.GetContext(), builder.compCtx.GetProcess(),
		builder.qry.Nodes[viewNodeStart:]); err != nil {
		return
	}
	nodeID, err = builder.appendMySQLSpecialTypeBoundary(
		nodeID, viewCtx, viewCtx.outputColumnProvenanceForBoundary())
	if err != nil {
		return
	}
	if isSubscriptionStatistics {
		rewriteSubscriptionStatisticsOutput(builder, nodeID, viewCtx, metadataSubscription.Meta.SubName)
	}
	nodeID, err = builder.appendDecimalDivViewBoundary(nodeID, viewCtx)
	if err != nil {
		return
	}
	viewCtx.markViewCTASDefaultBoundary()
	if len(viewStmt.ColNames) > 0 {
		if len(viewStmt.ColNames) != len(viewCtx.headings) {
			return 0, moerr.NewViewWrongList(builder.GetContext())
		}
		for i, colName := range viewStmt.ColNames {
			viewCtx.setHeading(i, string(colName), headingProvenance{})
		}
	}
	nodeID, err = builder.applyRewriteMetadataVisibility(nodeID, viewCtx, schema, table)
	if err != nil {
		return
	}
	// Expanding a view removes the view catalog object from the executable
	// scan nodes. Preserve that object's identity so every plan consumer,
	// including the ordinary COM_QUERY cache, can validate the complete
	// catalog dependency closure before reusing the expanded plan.
	if state, _ := builder.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state == nil || !state.planning {
		// Scoped planning already captured the effective catalog account. A
		// View's executable input identifies subscription entry semantics only.
		builder.qry.CatalogDependencies = appendPrepareSchemas(
			builder.qry.CatalogDependencies,
			prepareSchemaRefWithSnapshot(obj, tableDef, snapshot),
		)
	}
	// Authorization belongs to the bound query, including views whose entire
	// executable subtree is removed by optimization.
	builder.qry.ViewReferences = append(builder.qry.ViewReferences, &plan.ViewReference{
		ViewPath: append([]*plan.ViewStep(nil), viewCtx.viewPath...),
	})
	ctx.recordViews([]string{viewDependencyKey})
	ctx.recordViews(viewCtx.views)
	if reuseKey != "" {
		builder.recordViewOccurrence(reuseKey, table, nodeID, viewCtx)
	}
	return
}

// appendDecimalDivViewBoundary materializes the completed view's narrow DIV
// schema without changing the 64-bit arithmetic inside its query body. Derived
// tables and CTEs remain transparent and do not apply this conversion.
func (builder *QueryBuilder) appendDecimalDivViewBoundary(nodeID int32, ctx *BindContext) (int32, error) {
	visibleProjects := min(len(ctx.headings), len(ctx.projects), len(ctx.results))
	provenance := ctx.outputColumnProvenanceForBoundary()
	var projects []*plan.Expr
	for i := 0; i < visibleProjects; i++ {
		target := decimalDivSchemaType(ctx.results[i].Typ, provenance[i])
		if target.Id == ctx.results[i].Typ.Id {
			continue
		}
		if projects == nil {
			// Retain hidden output slots (for example, ORDER BY expressions),
			// and reference the child's tag before publishing a new projection.
			projects = make([]*plan.Expr, len(ctx.results))
			for j, result := range ctx.results {
				projects[j] = GetColExpr(result.Typ, ctx.rootTag(), int32(j))
			}
		}
		var err error
		projects[i], err = appendCastBeforeExpr(builder.GetContext(), projects[i], target)
		if err != nil {
			return 0, err
		}
	}
	if projects == nil {
		return nodeID, nil
	}
	for i := 0; i < visibleProjects; i++ {
		ctx.setOutputColumnProvenance(int32(i), provenance[i])
	}
	ctx.projectTag = builder.genNewBindTag()
	ctx.resultTag = 0
	ctx.projects, ctx.results = projects, projects
	return builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		ProjectList: projects,
		Children:    []int32{nodeID},
		BindingTags: []int32{ctx.projectTag},
	}, ctx), nil
}

// appendMySQLSpecialTypeBoundary restores transparent ENUM/SET outputs only
// after a complete query boundary. Semantic operators inside the query must
// continue to consume the SQL-visible value because index-to-value conversion
// is not always injective.
func (builder *QueryBuilder) appendMySQLSpecialTypeBoundary(
	nodeID int32, ctx *BindContext, provenance []OutputColumnProvenance,
) (int32, error) {
	visibleProjects := min(len(ctx.headings), len(ctx.projects), len(ctx.results))
	rootNode := builder.qry.Nodes[nodeID]
	if rootNode.NodeType == plan.Node_PROJECT && len(ctx.mysqlSpecialRawProjectPositions) > 0 {
		allSpecialTypesRestored := true
		for i := 0; i < visibleProjects; i++ {
			if ctx.mysqlSpecialCanonicalTypeForProject(int32(i)) != nil {
				allSpecialTypesRestored = false
				continue
			}
			targetType := mysqlSpecialTypeFromProvenance(provenance[i])
			if targetType == nil {
				continue
			}
			rawPos, ok := ctx.mysqlSpecialRawProjectPositions[int32(i)]
			if !ok {
				allSpecialTypesRestored = false
				continue
			}
			rawExpr := GetColExpr(*targetType, ctx.projectTag, rawPos)
			rootNode.ProjectList[i] = rawExpr
			ctx.results[i] = rawExpr
		}
		if allSpecialTypesRestored {
			return nodeID, nil
		}
	}
	canExposeRaw := rootNode.NodeType == plan.Node_PROJECT &&
		len(rootNode.BindingTags) == 1 && rootNode.BindingTags[0] == ctx.projectTag && ctx.resultTag == 0
	if canExposeRaw {
		rootVisibleProjects := min(len(ctx.headings), len(rootNode.ProjectList))
		allSpecialTypesRestored := true
		for i := 0; i < rootVisibleProjects; i++ {
			if ctx.mysqlSpecialCanonicalTypeForProject(int32(i)) != nil {
				allSpecialTypesRestored = false
				continue
			}
			sourceExpr, ok := transparentOutputSourceExpr(rootNode.ProjectList[i])
			if !ok {
				if i < len(provenance) && mysqlSpecialTypeFromProvenance(provenance[i]) != nil {
					allSpecialTypesRestored = false
				}
				continue
			}
			restored := DeepCopyExpr(sourceExpr)
			rootNode.ProjectList[i] = restored
			if i < len(ctx.projects) {
				ctx.projects[i] = restored
			}
			if i < len(ctx.results) {
				ctx.results[i] = restored
			}
		}
		if allSpecialTypesRestored {
			return nodeID, nil
		}
	}

	sourceTag := ctx.rootTag()
	projects := make([]*plan.Expr, len(ctx.results))
	for i := range ctx.results {
		projects[i] = GetColExpr(ctx.results[i].Typ, sourceTag, int32(i))
	}
	needsBoundary := false
	for i := 0; i < visibleProjects; i++ {
		targetType := ctx.mysqlSpecialCanonicalTypeForProject(int32(i))
		if targetType == nil {
			continue
		}
		needsBoundary = true
		var castErr error
		if isEnumPlanType(targetType) {
			projects[i], castErr = funcCastForEnumType(builder.GetContext(), projects[i], *targetType)
		} else {
			projects[i], castErr = funcCastForSetType(builder.GetContext(), projects[i], *targetType)
		}
		if castErr != nil {
			return 0, castErr
		}
	}
	if needsBoundary {
		for i := 0; i < visibleProjects && i < len(provenance); i++ {
			ctx.setOutputColumnProvenance(int32(i), provenance[i])
		}
		ctx.projectTag = builder.genNewBindTag()
		ctx.resultTag = 0
		ctx.projects = projects
		ctx.results = projects
		return builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			ProjectList: projects,
			Children:    []int32{nodeID},
			BindingTags: []int32{ctx.projectTag},
		}, ctx), nil
	}

	// Catalog lineage alone cannot prove that a visible string can be reversed
	// to its original ENUM ordinal or SET bitmap. Without a raw sidecar or an
	// exact display wrapper, preserve the visible value unchanged.
	return nodeID, nil
}

// ViewData persisted before parser SQL mode was recorded used MatrixOne's
// legacy grammar where || meant concat.
const legacyViewParserSQLMode = "PIPES_AS_CONCAT"

type tableFunctionInput struct {
	nodeID int32
	argCtx *BindContext
}

// normalizeTransparentCorrelatedDerivedTable lets a correlation pass through
// one derived-table query block when that block is only a transparent unary
// PROJECT/FILTER chain over one TABLE_SCAN.  It deliberately does not make a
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
	if !builder.analyzeTransparentCorrelatedDerivedTable(nodeID, ctx, corrRefs) || len(corrRefs) == 0 {
		return builder.normalizeDependentDerivedTable(nodeID, ctx)
	}

	for corr := range corrRefs {
		if corr.Depth > 1 {
			corr.Depth--
		}
	}
	ctx.isCorrelated = true
	return nil
}

func (builder *QueryBuilder) analyzeTransparentCorrelatedDerivedTable(
	nodeID int32,
	ctx *BindContext,
	corrRefs map[*plan.CorrColRef]struct{},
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
	case plan.Node_PROJECT:
		if len(node.Children) != 1 || len(node.FilterList) > 0 || len(node.BlockFilterList) > 0 {
			return false
		}
		for _, expr := range node.ProjectList {
			if !transparentDerivedLocalExpr(expr) {
				return false
			}
		}
		return builder.analyzeTransparentCorrelatedDerivedTable(node.Children[0], ctx, corrRefs)

	case plan.Node_FILTER:
		if len(node.Children) != 1 || len(node.ProjectList) > 0 || len(node.BlockFilterList) > 0 {
			return false
		}
		for _, expr := range node.FilterList {
			if !analyzeTransparentDerivedFilter(expr, ctx, corrRefs) {
				return false
			}
		}
		return builder.analyzeTransparentCorrelatedDerivedTable(node.Children[0], ctx, corrRefs)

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

// isPlaceholderTableName classifies value-only sources before either catalog
// probing or CTE lookup. Qualified DUAL remains a physical table name.
func isPlaceholderTableName(schema, table string) bool {
	return len(table) == 0 || len(schema) == 0 && table == "dual"
}

func (builder *QueryBuilder) buildTable(stmt tree.TableExpr, ctx *BindContext, tableInput *tableFunctionInput) (nodeID int32, sqlDatabase string, err error) {
	leaveBinding, bindErr := enterViewSchemaBinding(builder.GetContext())
	if bindErr != nil {
		return 0, "", bindErr
	}
	defer leaveBinding()
	switch tbl := stmt.(type) {
	case *tree.GraphTable:
		nodeID, err = builder.bindGraphTable(tbl, ctx)
		return
	case *tree.Select:
		subCtx := NewBindContext(builder, ctx)
		// Nested SELECT must not inherit FOR UPDATE: the outer collectLockTargets
		// recurses into all TABLE_SCAN nodes (including ones inside derived tables),
		// so the derived subplan itself should be built without lock injection.
		savedIsForUpdate := builder.isForUpdate
		builder.isForUpdate = false
		nodeID, err = builder.bindSelect(tbl, subCtx, false)
		builder.isForUpdate = savedIsForUpdate
		if err != nil {
			return 0, "", err
		}
		if subCtx.restoreViewMySQLSpecialTypes {
			nodeID, err = builder.appendMySQLSpecialTypeBoundary(
				nodeID, subCtx, subCtx.outputColumnProvenanceForBoundary())
			if err != nil {
				return 0, "", err
			}
		}
		if subCtx.isCorrelated {
			if err = builder.normalizeTransparentCorrelatedDerivedTable(nodeID, ctx); err != nil {
				return 0, "", err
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
			nodeID, err = builder.bindQueryPublicationSource(ctx, schema, table)
			return nodeID, schema, err
		}
		if isPlaceholderTableName(schema, table) { //special table name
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

		if len(schema) == 0 {
			cteRef := ctx.findCTE(table)
			if cteRef != nil {
				// The reference resolved to the very declaration that is being
				// bound as the initial statement of a recursive CTE. Re-entering
				// bindCte would rebind the same anchor before the declaration is
				// published and recurse without bound, so reject the reference:
				// an anchor that references its own recursion has no
				// non-recursive seed member.
				if ctx.initStmtInBinding(cteRef) {
					return 0, "", moerr.NewParseErrorf(builder.GetContext(),
						"In the initial statement of Recursive Common Table Expression %s, the recursive table must not be referenced", table)
				}
				if cteRef.declaredRecursive && ctx.bindingNonRecurCte() && ctx.cteInBinding(table, cteRef) {
					if ctx.cteState.cte == cteRef {
						return 0, "", moerr.NewParseErrorf(builder.GetContext(), "In recursive query block of Recursive Common Table Expression %s, the recursive table must be referenced only once, and not in any subquery", table)
					}
					return 0, "", moerr.NewParseErrorf(builder.GetContext(), "cte %s reference itself", table)
				}
				// An outer recursive CTE can remain active while a nested recursive
				// CTE replaces the current state. Find the state that owns this
				// exact CTE before deciding whether to reuse its recursive scan.
				if recursiveState, active := ctx.activeRecursiveCteState(cteRef); active {
					if ctx.queryBlockOwner != recursiveState.recursiveRefQueryBlock {
						return 0, "", moerr.NewParseErrorf(builder.GetContext(), "In recursive query block of Recursive Common Table Expression %s, the recursive table must be referenced only once, and not in any subquery", table)
					}
					nodeID = recursiveState.recScanNodeId
					return
				}

				nodeID, err = builder.bindCte(ctx, stmt, cteRef, table)
				if err != nil {
					return 0, "", err
				}

				break
			}
			schema = ctx.defaultDatabase
		}

		sqlDatabase = schema

		// A persisted no-USE View has a known empty default database. Do not
		// resolve its unqualified sources in the enclosing View/caller's
		// database. Qualified sources and CTEs have already selected a scope.
		if schema == "" && builder.GetContext().Value(viewSchemaContextKey{}) != nil {
			return 0, "", moerr.NewNoDB(builder.GetContext())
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
				sqlDatabase = schema
			}
			lower := builder.compCtx.GetLowerCaseTableNames()
			key := rewriteTableKey(schema, table, lower)
			if chain := ctx.remapOption.Rewrites[key]; len(chain) > 0 {
				source, sub := ctx.publishedViewSource, ctx.publishedViewSubscription
				if source != nil && (sub == nil || schema != sub.DbName || !pubsub.InSubMetaTables(sub, table)) {
					// Only a source admitted and opened in the subscriber's
					// own catalog can use an ordinary subscriber rewrite here.
					ref, def, _, resolveErr := source(schema, table, ctx.snapshot)
					if resolveErr != nil {
						return 0, "", resolveErr
					}
					if ref == nil || def == nil || ref.SubscriptionName != "" {
						return 0, "", moerr.NewNotSupported(builder.GetContext(), "table rewrite inside a table-level published view")
					}
					previousSubscription := builder.compCtx.GetQueryingSubscription()
					previousDatabase := ctx.defaultDatabase
					builder.compCtx.SetQueryingSubscription(nil)
					ctx.defaultDatabase = builder.compCtx.DefaultDatabase()
					defer func() {
						ctx.defaultDatabase = previousDatabase
						builder.compCtx.SetQueryingSubscription(previousSubscription)
					}()
				}
				if sub != nil {
					// Rewrite SQL is not part of the persisted definition. Keep
					// ordinary subscription routing and ViewPath, but require
					// each referenced View to enter through its own subscription.
					ctx.publishedViewSource, ctx.publishedViewSubscription = nil, nil
					defer func() { ctx.publishedViewSource, ctx.publishedViewSubscription = source, sub }()
				}
				builder.qry.HasTableRewrite = true
				// Apply the rewrite chain as stacked views: build the outermost
				// (last) layer now. A reference to this same table inside that
				// layer's body resolves to the next inner layer (the chain minus
				// its last element); when the chain is exhausted it resolves to
				// the base table. Peeling one layer per nested reference also
				// guarantees termination.
				//
				// Inside a layer's body, only this table's remaining chain stays
				// active; every other table's rewrite is disabled (matching the
				// long-standing behavior where rewrites do not apply within a
				// rewrite body). Sibling tables in the original query still get
				// rewritten because ctx.remapOption is restored below before the
				// caller builds them.
				top := chain[len(chain)-1]
				m := ctx.remapOption
				defer func() { ctx.remapOption = m }()
				if len(chain) == 1 {
					ctx.remapOption = nil
				} else {
					ctx.remapOption = &tree.RewriteOption{
						Rewrites: map[string][]*tree.Rewrite{key: chain[:len(chain)-1]},
					}
				}
				nodeID, _, err = builder.buildTable(top.Stmt, ctx, tableInput)
				if err != nil {
					return
				}
				// Do not bind here to avoid double-binding. Instead, set the
				// subquery context name so the outer AliasedTableExpr binds once.
				if int(nodeID) < len(builder.ctxByNode) && builder.ctxByNode[nodeID] != nil {
					// A persisted view keeps the name-resolution mode from when it
					// was created. The caller's mode is still used above for rewrite
					// policy lookup, but must not change the qualifier used by the
					// view's stored SQL.
					lower := ctx.lower
					replacementName := tree.NewCStr(schema, lower).Compare() + "." + tree.NewCStr(table, lower).Compare()
					if len(ctx.viewPath) > 0 {
						// Persisted view stars are expanded with the base table name
						// (for example, `sales`.`id`). Keep that qualifier resolvable
						// after the table is replaced by this derived rewrite.
						replacementName = tree.NewCStr(table, lower).Compare()
					}
					builder.ctxByNode[nodeID].cteName = replacementName
					builder.ctxByNode[nodeID].cteDatabase = schema
				}
				return
			}
		}

		explicitNamedSnapshot := false
		if tbl.AtTsExpr != nil {
			if tbl.IcebergRef != nil {
				return 0, "", moerr.NewInvalidInput(builder.GetContext(), "cannot combine MO snapshot hint with FOR ICEBERG time travel")
			}
			old := ctx.snapshot
			defer func() {
				ctx.snapshot = old
			}()

			ctx.snapshot, err = builder.ResolveTsHint(tbl.AtTsExpr)
			if err != nil {
				return 0, "", err
			}
			explicitNamedSnapshot = tbl.AtTsExpr.Type == tree.ATTIMESTAMPSNAPSHOT
		}

		var snapshot *Snapshot
		if ctx.snapshot != nil {
			snapshot = ctx.snapshot
		}

		if state, _ := builder.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state != nil && state.planning && state.depth == 0 {
			// Root visibility precedes database/publication metadata probes too.
			// Nested source execution privileges remain in ViewReferences.
			// Authorization can run catalog SQL. As in Describe, give it the
			// request context, not the private derivation marker: its own binder
			// must not recursively authorize metadata probes as new user roots.
			if err = state.authorizeRoot(schema, table, snapshot); err != nil {
				return 0, "", err
			}
		}

		// Published View SQL keeps its creation namespace. Both qualified and
		// implicit references to that source use the subscriber alias for the
		// database probe; resolving a publisher spelling in the subscriber's
		// catalog would incorrectly require a same-named local database.
		catalogDatabase := schema
		if len(ctx.viewPath) > 0 && !ctx.publishedViewInPublisherCatalog && builder.GetContext().Value(viewSchemaContextKey{}) == nil {
			view := ctx.viewPath[len(ctx.viewPath)-1]
			if view.SubscriptionName != "" {
				if sub := builder.compCtx.GetQueryingSubscription(); sub != nil &&
					view.SubscriptionName == sub.SubName && view.DatabaseName == sub.DbName &&
					tree.NewCStr(schema, ctx.lower).Compare() == tree.NewCStr(sub.DbName, ctx.lower).Compare() {
					catalogDatabase = sub.SubName
				}
			}
		}
		if ctx.publishedViewSource == nil {
			catalogDatabase, err = databaseIsValid(catalogDatabase, builder.compCtx, snapshot)
			if err != nil {
				return 0, "", err
			}
		}

		if schema == "" {
			schema = catalogDatabase
			sqlDatabase = schema
		}

		if slices.Contains(mysql.CaseInsensitiveDbs, catalogDatabase) {
			sqlDatabase = catalogDatabase
		}

		// A persisted table-level View resolves through its admitted source,
		// not through a same-named subscriber database.
		if ctx.publishedViewSource == nil {
			sub, subErr := builder.compCtx.GetSubscriptionMeta(catalogDatabase, snapshot)
			if subErr == nil && sub != nil && sub.QueryDefinition != "" {
				if tree.NewCStr(sub.Name, ctx.lower).Compare() != tree.NewCStr(table, ctx.lower).Compare() {
					return 0, "", moerr.NewNoSuchTable(builder.GetContext(), catalogDatabase, table)
				}
				if tbl.IcebergRef != nil {
					return 0, "", moerr.NewInvalidInput(builder.GetContext(), "FOR ICEBERG requires an Iceberg external table")
				}
				nodeID, err = builder.bindQueryPublication(sub, ctx, snapshot, table)
				return nodeID, catalogDatabase, err
			}
		}

		// SHOW sources retain their exact AST-bound authorization route.
		parent := showIndexGeneratedSource(builder.GetContext(), tbl)
		var obj *ObjectRef
		var tableDef *TableDef
		var borrow *BorrowedTable
		_, generated := builder.graphScans[tbl]
		persistent, viewBinding := builder.compCtx.(persistentRelationResolver)
		if ctx.publishedViewSource != nil {
			if tbl.AtTsExpr != nil {
				return 0, "", moerr.NewNotSupported(builder.GetContext(), "time travel in a table-level published View")
			}
			// The source admits external tables only as explicit members.
			// Let the normal Iceberg binder validate and apply FOR ICEBERG.
			obj, tableDef, _, err = ctx.publishedViewSource(schema, table, snapshot)
			if err == nil && tbl.IcebergRef != nil && tableDef != nil && tableDef.TableType != catalog.SystemExternalRel {
				return 0, "", moerr.NewInvalidInput(builder.GetContext(), "FOR ICEBERG requires an Iceberg external table")
			}
		} else if generated && viewBinding {
			// A View's metadata context records every relation it resolves.
			// Ask it for the persistent table the graph was bound to, so a
			// temporary table of the session with that name is not recorded.
			obj, tableDef, err = persistent.ResolvePersistentRelation(catalogDatabase, table, snapshot)
		} else if parent != nil {
			obj, tableDef, err = builder.compCtx.ResolveIndexTableByRef(parent, table, snapshot, nil)
		} else if resolver := builder.borrowingCompiler(); resolver != nil {
			var resolved TableResolution
			obj, tableDef, err = resolveIndexMaintenanceSource(resolver, tbl, catalogDatabase, table, snapshot, &resolved)
			borrow = resolved.Borrow
		} else {
			obj, tableDef, err = resolveIndexMaintenanceSource(builder.compCtx, tbl, catalogDatabase, table, snapshot, nil)
		}
		if generated && !viewBinding && err == nil && tableDef != nil && tableDef.IsTemporary {
			// The graph was bound to the persistent table of this name.
			borrow = nil
			obj, tableDef, err = resolveWithoutTemporaryTable(builder.compCtx, catalogDatabase, table, snapshot)
		}
		if err != nil {
			return 0, "", err
		}
		if tableDef == nil {
			return 0, "", moerr.NewNoSuchTablef(builder.GetContext(), "SQL parser error: table %q does not exist", table)
		}
		if explicitNamedSnapshot {
			err = ValidateSnapshotScope(snapshot, catalogDatabase, table, tableDef.DbId, SnapshotTableID(tableDef))
		}
		if err != nil {
			return 0, "", err
		}
		if err = ValidateMaterializedViewSources(builder.compCtx, tableDef); err != nil {
			return 0, "", err
		}
		// Admit the complete catalog schema before pruning unused columns or
		// replacing scans, after preserving the existing snapshot-scope error.
		// The final plan fence cannot see metadata erased by those rewrites,
		// even when the query only projects a constant.
		if err = plan.RequireLegacyCollations(tableDef); err != nil {
			return 0, "", err
		}

		// Empty-result rewrites can remove scans, not semantic dependencies.
		// Capture evidence before optimization, including intermediate Views,
		// snapshots, and ordinary tables that may later be replaced by Views.
		if state, _ := builder.GetContext().Value(viewSchemaContextKey{}).(*viewSchemaDerivation); state == nil || !state.planning || tableDef.TableType != catalog.SystemViewRel {
			builder.qry.CatalogDependencies = appendPrepareSchemas(
				builder.qry.CatalogDependencies, prepareSchemaRefWithSnapshot(obj, tableDef, snapshot))
		}

		// Compiler contexts return immutable catalog metadata. Own the planner
		// shell and column slice, which are replaced locally, without copying the
		// immutable column definitions, indexes, constraints, or expressions.
		fullTableDef := tableDef
		tableDef = CloneTableDefForPlan(tableDef, true)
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
			if tableDef.FeatureFlag&(features.HiveExternal|features.HiveStageExternal) != 0 && ((obj != nil && obj.PubInfo != nil) || ctx.publishedViewSource != nil || builder.compCtx.GetQueryingSubscription() != nil) {
				return 0, "", moerr.NewNotSupported(builder.GetContext(), "Hive catalog aliases through a subscription")
			}
			nodeType = plan.Node_EXTERNAL_SCAN
			externType := plan.ExternType_EXTERNAL_TB
			var icebergEnv sqliceberg.CreateSQLEnvelope
			var mongoEnv sqlmongodb.CreateSQLEnvelope
			var datastreamCfg sqldatastream.Config
			var foreignCfg foreignext.Config
			var kafkaCfg sqlkafka.Config
			if env, found, err := sqliceberg.ParseCreateSQLEnvelope(builder.GetContext(), tableDef.Createsql); err != nil {
				return 0, "", err
			} else if found {
				icebergEnv = env
				externType = plan.ExternType_ICEBERG_TB
			} else {
				isMongoDB, err := IsMongoDBTableDef(builder.GetContext(), tableDef)
				if err != nil {
					return 0, "", err
				}
				if isMongoDB {
					mongoEnv, _, err = sqlmongodb.ParseCreateSQLEnvelope(builder.GetContext(), tableDef.Createsql)
					if err != nil {
						return 0, "", err
					}
					externType = plan.ExternType_MONGODB_TB
				} else {
					cfg, isDataStream, err := IsDataStreamTableDef(builder.GetContext(), tableDef)
					if err != nil {
						return 0, "", err
					}
					if isDataStream {
						datastreamCfg = cfg
						externType = plan.ExternType_DATASTREAM_TB
					} else {
						fcfg, isForeign, err := IsForeignTableDef(builder.GetContext(), tableDef)
						if err != nil {
							return 0, "", err
						}
						if isForeign {
							foreignCfg = fcfg
							externType = plan.ExternType_FOREIGN_TB
						} else {
							kcfg, isKafka, err := IsKafkaTableDef(builder.GetContext(), tableDef)
							if err != nil {
								return 0, "", err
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
					return 0, "", err
				}
				externScan.IcebergScan = icebergScan
			} else if externType == plan.ExternType_MONGODB_TB {
				externScan.MongodbScan = &plan.MongoScan{
					TableId:        uint64(obj.Obj),
					Database:       mongoEnv.Database,
					Collection:     mongoEnv.Collection,
					Columns:        sqlmongodb.ColumnsToPlan(mongoEnv.Columns),
					ProjectedPaths: sqlmongodb.ProjectedPaths(mongoEnv.Columns),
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
				return 0, "", moerr.NewInvalidInput(builder.GetContext(), "FOR ICEBERG requires an Iceberg external table")
			}
			// Error-mode columns for the text-format scans (issue #27517). They
			// are appended for every engine whose records go through the shared
			// CSV/JSONL parsing, so a bad record can be reported instead of
			// failing the query. Parquet/Iceberg/Mongo have their own typed
			// readers and are excluded. For FOREIGN_TB they must come BEFORE
			// __mo_query, which has to stay the last column.
			var isMCAP bool
			if externType == plan.ExternType_EXTERNAL_TB {
				var param tree.ExternParam
				if json.Unmarshal([]byte(tableDef.Createsql), &param) == nil && param.HasMCAPOptions() {
					if err := ValidateExternalMCAPOptions(builder.GetContext(), &param); err != nil {
						return 0, "", err
					}
					isMCAP = true
					externScan.Format = tree.MCAP
				}
			}
			if (externType == plan.ExternType_EXTERNAL_TB && !isMCAP) ||
				externType == plan.ExternType_KAFKA_TB ||
				externType == plan.ExternType_DATASTREAM_TB ||
				externType == plan.ExternType_FOREIGN_TB {
				varcharT := plan.Type{
					Id:      int32(types.T_varchar),
					Width:   types.MaxVarcharLen,
					Table:   table,
					Charset: uint32(types.CharsetUTF8),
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
						Id:      int32(types.T_varchar),
						Width:   types.MaxVarcharLen,
						Table:   table,
						Charset: uint32(types.CharsetUTF8),
					},
				}
				tableDef.Cols = append(tableDef.Cols, col)
			} else if externType == plan.ExternType_FOREIGN_TB || externType == plan.ExternType_MONGODB_TB {
				// The hidden query-text column: `__mo_query = '<text>'`
				// predicates select what is sent to the foreign/MongoDB source, and
				// each returned row carries the text that produced it. Must
				// stay the LAST column (the query-level filter classifier
				// requires it). An older external table may already have a
				// mapped, real column of the same name. Keep that legacy column
				// addressable instead of making the binding ambiguous; the explicit
				// query carrier is unavailable for that colliding schema.
				hasLegacyQueryColumn := false
				for _, existing := range tableDef.Cols {
					if existing != nil && strings.EqualFold(existing.Name, catalog.ExternalQuery) {
						hasLegacyQueryColumn = true
						break
					}
				}
				if !hasLegacyQueryColumn {
					col := &ColDef{
						ColId: catalog.ExternalQueryColId,
						Name:  catalog.ExternalQuery,
						Typ: plan.Type{
							Id:      int32(types.T_varchar),
							Width:   types.MaxVarcharLen,
							Table:   table,
							Charset: uint32(types.CharsetUTF8),
						},
					}
					tableDef.Cols = append(tableDef.Cols, col)
				}
			} else if externType == plan.ExternType_KAFKA_TB {
				// Synthetic Kafka columns: four per-message metadata columns
				// and three WHERE-only read controls (their conjuncts are
				// consumed by compileKafkaScan; selecting one returns the
				// effective value the scan used). All are hidden from
				// SELECT * via catalog.IsKafkaHiddenCol.
				varcharT := plan.Type{
					Id:      int32(types.T_varchar),
					Width:   types.MaxVarcharLen,
					Table:   table,
					Charset: uint32(types.CharsetUTF8),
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
			return 0, "", moerr.NewNotSupportedf(builder.GetContext(), "source table %s.%s", schema, table)
		} else if IsPropertyGraph(tableDef) {
			return 0, "", propertyGraphNotTable(builder.GetContext(), schema, table)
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
						return 0, "", moerr.NewInternalErrorf(builder.GetContext(), "there is a recursive reference to the view %s", nameOfView)
					}
				}
			}

			if ctx.publishedViewSource != nil && obj.SubscriptionName == "" {
				// This system View was opened for the subscriber. Its ordinary
				// body binder must not inherit the publisher's catalog routing.
				previousSubscription := builder.compCtx.GetQueryingSubscription()
				builder.compCtx.SetQueryingSubscription(nil)
				defer builder.compCtx.SetQueryingSubscription(previousSubscription)
			}
			if strings.EqualFold(schema, INFORMATION_SCHEMA) &&
				strings.EqualFold(table, informationSchemaStatistics) {
				nodeID, err = builder.bindSubscriptionStatisticsView(
					ctx, tableDef, snapshot, obj, schema, table,
				)
			} else {
				nodeID, err = builder.bindView(
					ctx, tableDef, snapshot, obj, schema, table, nil,
				)
			}
			if err != nil {
				return 0, "", err
			}
			if nodeID != 0 {
				return nodeID, sqlDatabase, nil
			}
		} else if tbl.IcebergRef != nil {
			return 0, "", moerr.NewInvalidInput(builder.GetContext(), "FOR ICEBERG requires an Iceberg external table")
		}

		nodeID = builder.appendNode(&plan.Node{
			NodeType:     nodeType,
			Stats:        nil,
			ObjRef:       obj,
			ParentObjRef: DeepCopyObjectRef(parent),
			TableDef:     tableDef,
			ExternScan:   externScan,
			BindingTags:  []int32{builder.genNewBindTag()},
			ScanSnapshot: snapshot,
		}, ctx)
		builder.rememberScanBorrow(nodeID, obj, fullTableDef, borrow)

		node := builder.qry.Nodes[nodeID]
		if node.TableDef != nil {
			node.TableDef.OriginalName = originTableName
		}

	case *tree.JoinTableExpr:
		if tbl.Right == nil {
			return builder.buildTable(tbl.Left, ctx, tableInput)
		}
		nodeID, err = builder.buildJoinTable(tbl, ctx)
		return

	case *tree.ApplyTableExpr:
		_, ok := tbl.Right.(*tree.TableFunction)
		if !ok {
			if _, ok = tbl.Right.(*tree.AliasedTableExpr); ok {
				_, ok = tbl.Right.(*tree.AliasedTableExpr).Expr.(*tree.TableFunction)
			}
		}
		if ok {
			nodeID, err = builder.buildApplyTable(tbl, ctx)
			return
		} else {
			return 0, "", moerr.NewInternalError(builder.GetContext(), "must apply a table function")
		}

	case *tree.TableFunction:
		if tbl.Id() == "result_scan" {
			nodeID, err = builder.buildResultScan(tbl, ctx)
			return
		}
		nodeID, err = builder.buildTableFunction(tbl, ctx, tableInput)
		if err != nil {
			return
		}
		// Without an alias, a user-defined table function is named after
		// itself. Builtins other than mo_changed_tables have no name.
		if _, isUdf := builder.tableUdfNodes[nodeID]; isUdf || tbl.Id() == moChangedTablesName {
			err = builder.addBinding(nodeID, tree.AliasClause{Alias: tree.Identifier(tbl.Id())}, ctx, sqlDatabase)
		}
		return

	case *tree.ParenTableExpr:
		return builder.buildTable(tbl.Expr, ctx, tableInput)

	case *tree.UnpivotTableExpr:
		nodeID, err = builder.buildUnpivot(tbl, ctx)
		return

	case *tree.AliasedTableExpr: //allways AliasedTableExpr first
		derivedSelect := numericProjectionTableSelect(tbl.Expr)
		if derivedSelect != nil && tbl.As.Alias == "" {
			return 0, "", moerr.NewDerivedMustHaveAlias(builder.GetContext())
		}
		targets := ctx.numericTableProjectionTypes[derivedSelect]
		writePolicy := builder.dmlRewriteTarget(tbl.Expr)
		if writePolicy != nil {
			// Resolve the physical write target once. Its policy is applied to
			// that scan below, after ordinary source admission and binding.
			rewrite := ctx.remapOption
			ctx.remapOption = nil
			nodeID, sqlDatabase, err = builder.buildTable(tbl.Expr, ctx, tableInput)
			ctx.remapOption = rewrite
		} else if tf, ok := tbl.Expr.(*tree.TableFunction); ok && tf.Id() != "result_scan" {
			// Build the function directly so only the explicit alias is bound.
			nodeID, err = builder.buildTableFunction(tf, ctx, tableInput)
		} else if derivedSelect != nil && len(targets) > 0 {
			subCtx := NewBindContext(builder, ctx)
			subCtx.numericProjectionTypes = targets
			savedIsForUpdate := builder.isForUpdate
			builder.isForUpdate = false
			nodeID, err = builder.bindSelect(derivedSelect, subCtx, false)
			builder.isForUpdate = savedIsForUpdate
			if err != nil {
				return 0, "", err
			}
			if subCtx.isCorrelated {
				if err = builder.normalizeTransparentCorrelatedDerivedTable(nodeID, ctx); err != nil {
					return 0, "", err
				}
			}
			if subCtx.hasSingleRow {
				ctx.hasSingleRow = true
			}
		} else {
			nodeID, sqlDatabase, err = builder.buildTable(tbl.Expr, ctx, tableInput)
		}
		if err != nil {
			return
		}

		if derivedSelect != nil && len(tbl.As.Cols) > 0 {
			derivedCtx := builder.ctxByNode[nodeID]
			if len(tbl.As.Cols) != len(derivedCtx.headings) {
				return 0, "", moerr.NewViewWrongList(builder.GetContext())
			}
		}

		bindingAlias := tbl.As
		if _, isGraph := tbl.Expr.(*tree.GraphTable); isGraph && bindingAlias.Alias == "" {
			name, named := builder.graphNames[tbl]
			if !named {
				return 0, "", moerr.NewInternalError(builder.GetContext(), "GRAPH_TABLE outside a FROM clause")
			}
			bindingAlias.Alias = tree.Identifier(name)
		}
		// A scan that a GRAPH_TABLE generated is read through its alias only:
		// every name the planner writes for it is qualified, and a name of a
		// user's subquery must not find its columns.
		generated := false
		if builder.graphScans != nil {
			if name, ok := tbl.Expr.(*tree.TableName); ok {
				_, generated = builder.graphScans[name]
			}
		}
		err = builder.addBindingWithColumns(nodeID, bindingAlias, ctx, sqlDatabase, !generated)
		if err != nil {
			return
		}

		//tableDef := builder.qry.Nodes[nodeID].GetTableDef()
		midNode := builder.qry.Nodes[nodeID]
		if midNode.NodeType == plan.Node_TABLE_SCAN {
			if err = builder.recordIndexHints(nodeID, midNode.TableDef, tbl.IndexHints); err != nil {
				return 0, "", err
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
				return 0, "", err
			}
			// Scoped sources without a subscription alias were opened in the
			// subscriber catalog. Account and publication filters must not mix
			// predicates from different catalogs.
			subscriberSystemSource := ctx.publishedViewSource != nil && midNode.ObjRef.SubscriptionName == ""
			if sub := builder.compCtx.GetQueryingSubscription(); sub != nil {
				midNode.NotCacheable = true
				if !subscriberSystemSource {
					currentAccountID = uint32(sub.AccountId)
					if dbName == catalog.MO_CATALOG {
						objRef := *midNode.ObjRef
						midNode.ObjRef = &objRef
						midNode.ObjRef.PubInfo = &plan.PubInfo{TenantId: sub.AccountId}
						midNode.ObjRef.SubscriptionName = sub.SubName
					}
				}
			}
			accountFilter := util.BuildTableScanAccountFilter(
				currentAccountID, dbName, tableName, midNode.GetTableDef().GetTableType(),
			)
			if dbName == catalog.MO_CATALOG && tableName == catalog.MO_TABLES {
				proc := builder.compCtx.GetProcess()
				if proc != nil && proc.GetSessionInfo() != nil &&
					!defines.HasTemporaryTableAccess(builder.GetContext()) {
					tempFilter := util.BuildTableScanTemporaryFilter(proc.GetSessionInfo().SessionId.String())
					if tempFilter != nil {
						if accountFilter == nil {
							accountFilter = tempFilter
						} else {
							accountFilter = tree.NewAndExpr(accountFilter, tempFilter)
						}
					}
				}
				if !subscriberSystemSource {
					subFilter, filterErr := builder.currentSubscriptionMoTablesFilter()
					if filterErr != nil {
						return 0, "", filterErr
					}
					if subFilter != nil {
						if accountFilter == nil {
							accountFilter = subFilter
						} else {
							accountFilter = tree.NewAndExpr(accountFilter, subFilter)
						}
					}
				}
			}
			if accountFilter != nil {
				ctx.binder = NewWhereBinder(builder, ctx)
				accountFilterExprs, err := splitAndBindCondition(accountFilter, NoAlias, ctx)
				if err != nil {
					return 0, "", err
				}
				builder.qry.Nodes[nodeID].FilterList = accountFilterExprs
			}
			if mayHaveVirtualTimestampRead(midNode.TableDef) &&
				len(VirtualTimestampExpansionFindings(midNode.TableDef)) != 0 {
				nodeID, err = builder.stageLegacyVirtualTimestampColumns(nodeID, ctx)
				if err != nil {
					return 0, "", err
				}
			}
		}
		if writePolicy != nil {
			nodeID, err = builder.applyDMLTargetRewrite(nodeID, midNode, ctx, writePolicy)
		}
		return
	case *tree.StatementSource:
		return 0, "", moerr.NewParseErrorf(builder.GetContext(), "unsupport table expr: %T", stmt)

	default:
		// Values table not support
		return 0, "", moerr.NewParseErrorf(builder.GetContext(), "unsupport table expr: %T", stmt)
	}

	return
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
	names := sqlmongodb.RetainedColumnNames(node.TableDef.Cols)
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

func (builder *QueryBuilder) addBinding(nodeID int32, alias tree.AliasClause, ctx *BindContext, sqlDatabase string) error {
	return builder.addBindingWithColumns(nodeID, alias, ctx, sqlDatabase, true)
}

// addBindingWithColumns adds the binding of a node; byColumn also makes its
// columns readable without a qualifier.
func (builder *QueryBuilder) addBindingWithColumns(nodeID int32, alias tree.AliasClause, ctx *BindContext, sqlDatabase string, byColumn bool) error {
	node := builder.qry.Nodes[nodeID]

	var cols []string
	var colIsHidden []bool
	var types []*plan.Type
	var mysqlSpecialOrderTypes []*plan.Type
	var mysqlSpecialCanonicalTypes []*plan.Type
	var outputColumnProvenance []OutputColumnProvenance
	var headingMetadata headingProvenanceMap
	var defaultVals []string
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
		if node.TableDef != nil {
			// Defaults, generated columns, CHECK and ON UPDATE expressions are
			// evaluated locally when a persisted TableDef is rebound. Keep this
			// final read boundary in addition to the writer-side DDL checks.
			if err := RequirePersistedIPFunctionProtocol(
				builder.GetContext(), builder.compCtx.GetProcess(), node.TableDef); err != nil {
				return err
			}
			// Same-version cross-mode boundary: a definition that needs the
			// conditional boolean contracts evaluates with those kernels only on
			// a MySQL-mode statement. A native-mode session fails closed here
			// instead of mis-executing the persisted JSON conditions or the
			// ENUM storage-truth casts.
			if err := RequireMySQLConditionalBooleanConsumption(
				builder.GetContext(), builder.compCtx.GetProcess(), node.TableDef); err != nil {
				return err
			}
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
			if node.NodeType == plan.Node_RECURSIVE_SCAN {
				ctx.bindRecursiveRef(node.BindingTags[0])
				return nil
			}
			if node.NodeType == plan.Node_SINK_SCAN {
				return nil
			}
			table = tree.NewCStr(table, lower).Compare()
		}

		if existing, ok := ctx.bindingByTable[table]; ok && existing != bindingToReplace {
			return moerr.NewSyntaxErrorf(builder.GetContext(), "table name %q specified more than once", table)
		}

		colLength := len(node.TableDef.Cols)
		cols = make([]string, colLength)
		originCols := make([]string, colLength)
		colIsHidden = make([]bool, colLength)
		types = make([]*plan.Type, colLength)
		defaultVals = make([]string, colLength)
		if shared := builder.headingProvenanceByNode[nodeID]; len(shared) > 0 {
			headingMetadata = cloneHeadingProvenances(shared)
			delete(builder.headingProvenanceByNode, nodeID)
		}

		tag := node.BindingTags[0]

		for i, col := range node.TableDef.Cols {
			if i < len(alias.Cols) {
				cols[i] = string(alias.Cols[i])
				if headingMetadata != nil {
					delete(headingMetadata, int32(i))
				}
			} else {
				cols[i] = col.Name
			}
			originCols[i] = cols[i]
			cols[i] = strings.ToLower(cols[i])
			// The synthetic __mo_query column of a foreign scan is hidden from
			// star expansion (identified by its reserved ColId, so a real
			// __mo_query column in a pre-existing schema stays visible).
			colIsHidden[i] = col.Hidden || catalog.IsForeignQueryCol(col.Name, col.ColId) ||
				catalog.IsKafkaHiddenCol(col.Name, col.ColId) ||
				catalog.IsExternalErrorCol(col.Name, col.ColId)
			types[i] = &col.Typ
			if col.Default != nil {
				defaultVals[i] = col.Default.OriginString
			}
			name := table + "." + cols[i]
			builder.nameByColRef[[2]int32{tag, int32(i)}] = name
		}

		binding = NewBinding(tag, nodeID, sqlDatabase, table, node.TableDef.TblId, cols, colIsHidden, types,
			util.TableIsClusterTable(node.TableDef.TableType), defaultVals)
		if alias.Alias != "" && (node.NodeType == plan.Node_TABLE_SCAN || node.NodeType == plan.Node_MATERIAL_SCAN ||
			node.NodeType == plan.Node_EXTERNAL_SCAN) {
			builder.scanTableAliasByTag[tag] = binding.table
		}
		binding.originCols = originCols
		binding.headingProvenance = headingMetadata
		binding.outputColumnProvenance = make([]OutputColumnProvenance, colLength)
		for i, col := range node.TableDef.Cols {
			meta := snapshotSourceColumnMetadata(col)
			meta.OwnerDb = node.TableDef.DbName
			binding.outputColumnProvenance[i] = OutputColumnProvenance{
				State:             ProvenanceSingleSource,
				CTASDefaultPolicy: CTASDefaultInheritSource,
				Source: &SourceColumn{
					RelPos:   tag,
					ColPos:   int32(i),
					TableID:  node.TableDef.TblId,
					Metadata: meta,
				},
			}
			// A single source need not be a catalog field. Record eligibility
			// here so aliases retain it without changing schema or CTAS lineage.
			catalogColumn := node.NodeType == plan.Node_TABLE_SCAN
			if node.NodeType == plan.Node_EXTERNAL_SCAN && node.TableDef.TableType == catalog.SystemExternalRel {
				// The catalog index predates scan-only fields such as __mo_filepath.
				pos, declared := node.TableDef.Name2ColIndex[col.Name]
				catalogColumn = declared && pos == int32(i)
			}
			if !catalogColumn {
				binding.outputColumnProvenance[i].DefaultFuncField = defaultFuncMissingDefault
			}
		}
	} else {
		// Subquery
		subCtx := builder.ctxByNode[nodeID]
		if err := builder.preserveMaterializedStringOutputs(node, subCtx); err != nil {
			return err
		}
		tag := subCtx.rootTag()
		headings := subCtx.headings
		projects := subCtx.projects
		if (subCtx.isDistinct && len(subCtx.mysqlSpecialRawProjectPositions) > 0 ||
			subCtx.restoreViewMySQLSpecialTypes && (len(subCtx.mysqlSpecialRawProjectPositions) > 0 || len(subCtx.mysqlSpecialCanonicalTypes) > 0)) &&
			len(subCtx.results) >= len(headings) {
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
		headingMetadata := cloneHeadingProvenances(subCtx.headingProvenance)
		colIsHidden = make([]bool, colLength)
		types = make([]*plan.Type, colLength)
		defaultVals = make([]string, colLength)
		materialized := !isMergeableDerivedSubquery(node, subCtx)
		for i, col := range headings {
			if i < len(alias.Cols) {
				cols[i] = string(alias.Cols[i])
				if headingMetadata != nil {
					delete(headingMetadata, int32(i))
				}
			} else {
				cols[i] = col
			}
			originCols[i] = cols[i]
			cols[i] = strings.ToLower(cols[i])
			types[i] = &projects[i].Typ
			colIsHidden[i] = false
			defaultVals[i] = ""
			if orderType := subCtx.mysqlSpecialOrderTypeForProject(int32(i)); orderType != nil {
				if mysqlSpecialOrderTypes == nil {
					mysqlSpecialOrderTypes = make([]*plan.Type, colLength)
				}
				mysqlSpecialOrderTypes[i] = orderType
			}
			if canonicalType := subCtx.mysqlSpecialCanonicalTypeForProject(int32(i)); canonicalType != nil {
				if mysqlSpecialCanonicalTypes == nil {
					mysqlSpecialCanonicalTypes = make([]*plan.Type, colLength)
				}
				mysqlSpecialCanonicalTypes[i] = canonicalType
			}
			if outputColumnProvenance == nil {
				outputColumnProvenance = make([]OutputColumnProvenance, colLength)
			}
			outputColumnProvenance[i] = subCtx.outputColumnProvenanceForProject(int32(i))
			if materialized && outputColumnProvenance[i].DefaultFuncField == defaultFuncNoField {
				outputColumnProvenance[i].DefaultFuncField = materializedDefaultFuncField(projects[i])
			}
			if id := outputColumnProvenance[i].IntegerPrecisionID; id != 0 && builder.integerPrecision != nil {
				if subCtx.integerPrecision != nil && subCtx.integerPrecision != builder.integerPrecision {
					id = builder.integerPrecision.importID(subCtx.integerPrecision.graph, id)
				}
				if !subCtx.integerPrecisionTransparentBoundary {
					id = builder.integerPrecision.reference(id)
				}
				outputColumnProvenance[i].IntegerPrecisionID = id
			}

			// A generated page only restricts rows. Keep the child's default
			// policy, including any earlier user-derived table boundary.
			if !ctx.syntheticPageStar && outputColumnProvenance[i].CTASDefaultPolicy == CTASDefaultInheritSource {
				outputColumnProvenance[i].CTASDefaultPolicy = CTASDefaultNone
			}
			name := table + "." + cols[i]
			builder.nameByColRef[[2]int32{tag, int32(i)}] = name
		}

		binding = NewBinding(tag, nodeID, subCtx.cteDatabase, table, 0, cols, colIsHidden, types, false, defaultVals)
		binding.originCols = originCols
		binding.headingProvenance = headingMetadata
		binding.mysqlSpecialOrderTypes = mysqlSpecialOrderTypes
		binding.mysqlSpecialCanonicalTypes = mysqlSpecialCanonicalTypes
		binding.outputColumnProvenance = outputColumnProvenance
		if colLength > 0 && len(subCtx.projectSemanticKeys) >= colLength {
			if ctx.orderResolution == nil {
				ctx.orderResolution = &orderResolutionMetadata{}
			}
			if ctx.orderResolution.semanticKeysByTag == nil {
				ctx.orderResolution.semanticKeysByTag = make(map[int32][]string)
			}
			ctx.orderResolution.semanticKeysByTag[binding.tag] = append([]string(nil), subCtx.projectSemanticKeys[:colLength]...)
		}
	}

	binding.caseInsensitiveTable = alias.Alias == "" && slices.Contains(mysql.CaseInsensitiveDbs, sqlDatabase)

	if bindingToReplace != nil {
		ctx.replaceBinding(bindingToReplace, binding)
	} else {
		ctx.bindings = append(ctx.bindings, binding)
		ctx.bindingByTag[binding.tag] = binding
		ctx.bindingByTable[binding.table] = binding
	}

	if byColumn && bindingToReplace == nil && node.NodeType != plan.Node_RECURSIVE_SCAN && node.NodeType != plan.Node_SINK_SCAN {
		for _, col := range binding.cols {
			if _, ok := ctx.bindingByCol[col]; ok {
				ctx.bindingByCol[col] = nil
			} else {
				ctx.bindingByCol[col] = binding
			}
		}
	}

	if node.NodeType == plan.Node_RECURSIVE_SCAN {
		ctx.setRecursiveRef(binding)
	}

	ctx.bindingTree = &BindingTreeNode{binding: binding}

	return nil
}

// bindUsing keeps equality predicates and errors in SQL order. Only the
// merged columns of an unqualified star follow the chosen operand's order.
func (builder *QueryBuilder) bindUsing(
	ctx, left, right *BindContext, cond *tree.UsingJoinCond, joinType plan.Node_JoinType, predicates []*plan.Expr,
) ([]*plan.Expr, error) {
	for _, col := range cond.Cols {
		expr, err := ctx.addUsingCol(string(col), joinType, left, right)
		if err != nil {
			return nil, err
		}
		predicates = append(predicates, expr)
	}

	using := ctx.bindingTree.using
	if len(using) < 2 || (joinType != plan.Node_INNER && joinType != plan.Node_LEFT && joinType != plan.Node_RIGHT) {
		return predicates, nil
	}
	// Stored views with unexpanded stars assigned column aliases in USING
	// list order. Fresh CREATE expands stars before persisting the SQL.
	binding := builder.compCtx.GetContext()
	if defines.IsPersistentViewBinding(binding) || binding.Value(restoredUsingOrderKey{}) == true {
		return predicates, nil
	}
	first := left
	if joinType == plan.Node_RIGHT {
		first = right
	}
	accountID, err := builder.compCtx.GetAccountId()
	if err != nil {
		return nil, err
	}
	_, names, _, err := first.unfoldStar(builder.GetContext(), "", accountID == catalog.System_Account)
	if err != nil {
		return nil, err
	}
	pending := make(map[string]NameTuple, len(using))
	for _, key := range using {
		pending[key.col] = key
	}
	ordered := make([]NameTuple, 0, len(using))
	for _, name := range names {
		name = strings.ToLower(name)
		if key, ok := pending[name]; ok {
			ordered = append(ordered, key)
			delete(pending, name)
		}
	}
	// A bound key can be hidden from the operand's star.
	for _, key := range using {
		if _, ok := pending[key.col]; ok {
			ordered = append(ordered, key)
		}
	}
	ctx.bindingTree.using = ordered
	return predicates, nil
}

// naturalJoinUsingColumns follows the operands' visible schemas, not their
// underlying bindings: a nested USING/NATURAL join has already merged and
// reordered its common columns. RIGHT JOIN treats its preserved operand first.
func (builder *QueryBuilder) naturalJoinUsingColumns(left, right *BindContext, joinType plan.Node_JoinType) ([]string, error) {
	accountID, err := builder.compCtx.GetAccountId()
	if err != nil {
		return nil, err
	}
	first, second := left, right
	if joinType == plan.Node_RIGHT {
		first, second = right, left
	}
	_, firstCols, _, err := first.unfoldStar(builder.GetContext(), "", accountID == catalog.System_Account)
	if err != nil {
		return nil, err
	}
	_, secondCols, _, err := second.unfoldStar(builder.GetContext(), "", accountID == catalog.System_Account)
	if err != nil {
		return nil, err
	}
	common := make(map[string]struct{}, len(secondCols))
	for _, col := range secondCols {
		common[strings.ToLower(col)] = struct{}{}
	}
	usingCols := make([]string, 0, min(len(firstCols), len(secondCols)))
	for _, col := range firstCols {
		col = strings.ToLower(col)
		if _, ok := common[col]; ok {
			usingCols = append(usingCols, col)
			delete(common, col)
		}
	}
	return usingCols, nil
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
		// the index the option names is written by the operator, which only internal SQL may ask
		if opt, err := tree.ParseCentroidxOption(tbl.Option); err != nil || opt.Config != "" {
			if !defines.IsInternalExecutor(builder.GetContext()) {
				return 0, moerr.NewNotSupported(builder.GetContext(), "CENTROIDX with index parameters")
			}
		}
	case tree.JOIN_TYPE_LEFT, tree.JOIN_TYPE_NATURAL_LEFT:
		joinType = plan.Node_LEFT
	case tree.JOIN_TYPE_RIGHT, tree.JOIN_TYPE_NATURAL_RIGHT:
		joinType = plan.Node_RIGHT
	case tree.JOIN_TYPE_FULL, tree.JOIN_TYPE_NATURAL_FULL:
		joinType = plan.Node_OUTER
	case tree.JOIN_TYPE_DEDUP:
		joinType = plan.Node_DEDUP
	case tree.JOIN_TYPE_ASOF:
		joinType = plan.Node_ASOF
	case tree.JOIN_TYPE_ASOF_LEFT:
		joinType = plan.Node_ASOF_LEFT
	}

	leftCtx := NewBindContext(builder, ctx)
	rightCtx := NewBindContext(builder, ctx)
	leftCtx.numericTableProjectionTypes = ctx.numericTableProjectionTypes
	rightCtx.numericTableProjectionTypes = ctx.numericTableProjectionTypes
	leftCtx.numericTableProjectionAmbiguous = ctx.numericTableProjectionAmbiguous
	rightCtx.numericTableProjectionAmbiguous = ctx.numericTableProjectionAmbiguous

	leftChildID, _, err := builder.buildTable(tbl.Left, leftCtx, nil)
	if err != nil {
		return 0, err
	}
	if scope := builder.updateTargetScope; scope != nil && scope.join == tbl {
		scope.context = leftCtx
	}

	if tf, ok := tbl.Right.(*tree.TableFunction); ok && tf.Id() != moChangedTablesName {
		return 0, moerr.NewSyntaxError(builder.GetContext(), "Every table function must have an alias")
	}
	rightChildID, _, err := builder.buildTable(tbl.Right, rightCtx, &tableFunctionInput{
		nodeID: leftChildID,
		argCtx: leftCtx,
	})
	if err != nil {
		return 0, err
	}

	if builder.qry.Nodes[rightChildID].NodeType == plan.Node_FUNCTION_SCAN {
		right := builder.qry.Nodes[rightChildID]
		isJSONTable := right.TableDef.TblFunc.Name == "json_table"
		// A table function whose arguments read the left side is lateral: it
		// runs once for each left row, which only APPLY expresses. A JOIN
		// would pair every left row with the function's rows for every left
		// row.
		if builder.tableFunctionDependsOnInput(right.TblFuncExprList, leftChildID) {
			if right.TableDef.TblFunc.Name == moChangedTablesName {
				return 0, moerr.NewNotSupported(builder.GetContext(), "mo_changed_tables must run as an independent table function")
			}
			if joinType != plan.Node_INNER && joinType != plan.Node_LEFT {
				return 0, moerr.NewNotSupported(builder.GetContext(), "correlated table function requires INNER or CROSS JOIN")
			}
			if err = ctx.mergeContexts(builder.GetContext(), leftCtx, rightCtx); err != nil {
				return 0, err
			}
			ctx.binder = NewJoinOnBinder(builder, ctx)
			applyType := plan.Node_CROSSAPPLY
			if joinType == plan.Node_LEFT {
				for _, binding := range rightCtx.bindings {
					ctx.nullExtendedTags[binding.tag] = true
				}
				applyType = plan.Node_OUTERAPPLY
			}
			nodeID := builder.appendNode(&plan.Node{NodeType: plan.Node_APPLY, Children: []int32{leftChildID, rightChildID}, ApplyType: applyType}, ctx)
			var filters []*plan.Expr
			switch cond := tbl.Cond.(type) {
			case *tree.OnJoinCond:
				filters, err = splitAndBindCondition(cond.Expr, NoAlias, ctx)
				if err != nil {
					return 0, err
				}
				for i, filter := range filters {
					if hasSubquery(filter) {
						if applyType == plan.Node_OUTERAPPLY {
							return 0, moerr.NewNotSupported(builder.GetContext(), "subquery in correlated table function LEFT JOIN condition")
						}
						nodeID, filters[i], err = builder.flattenFilterSubqueries(nodeID, filter, ctx)
						if err != nil {
							return 0, err
						}
					}
				}
			case *tree.UsingJoinCond:
				filters, err = builder.bindUsing(ctx, leftCtx, rightCtx, cond, joinType, filters)
				if err != nil {
					return 0, err
				}
			default:
				if tbl.JoinType == tree.JOIN_TYPE_NATURAL || tbl.JoinType == tree.JOIN_TYPE_NATURAL_LEFT {
					usingCols, err := builder.naturalJoinUsingColumns(leftCtx, rightCtx, joinType)
					if err != nil {
						return 0, err
					}
					for _, col := range usingCols {
						filter, err := ctx.addUsingCol(col, joinType, leftCtx, rightCtx)
						if err != nil {
							return 0, err
						}
						filters = append(filters, filter)
					}
				}
			}
			if applyType == plan.Node_OUTERAPPLY {
				builder.qry.Nodes[nodeID].OnList = filters
				return nodeID, nil
			}
			if len(filters) > 0 {
				nodeID = builder.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{nodeID}, FilterList: filters}, ctx)
			}
			return nodeID, nil
		}
		if joinType != plan.Node_INNER && !(isJSONTable && joinType == plan.Node_LEFT) {
			return 0, moerr.NewSyntaxError(builder.GetContext(), "table function can only be used in a inner join")
		}
	}

	err = ctx.mergeContexts(builder.GetContext(), leftCtx, rightCtx)
	if err != nil {
		return 0, err
	}
	// Expressions bound above this join must distinguish a missing child row
	// from a real row whose generated expression happens to return a value.
	if joinType == plan.Node_RIGHT || joinType == plan.Node_OUTER {
		for _, binding := range leftCtx.bindings {
			ctx.nullExtendedTags[binding.tag] = true
		}
	}
	if joinType == plan.Node_LEFT || joinType == plan.Node_ASOF_LEFT || joinType == plan.Node_OUTER {
		for _, binding := range rightCtx.bindings {
			ctx.nullExtendedTags[binding.tag] = true
		}
	}
	if ctx.bindingTree != nil {
		_, hasUsingClause := tbl.Cond.(*tree.UsingJoinCond)
		ctx.bindingTree.rightJoinUsingStar = joinType == plan.Node_RIGHT &&
			(hasUsingClause || tbl.JoinType == tree.JOIN_TYPE_NATURAL_RIGHT)
	}

	node := &plan.Node{
		NodeType:     plan.Node_JOIN,
		Children:     []int32{leftChildID, rightChildID},
		JoinType:     joinType,
		ExtraOptions: tbl.Option,
		SpillMem:     builder.joinSpillMem,
	}
	// INNER JOIN subqueries are flattened above the join, so that node must
	// already exist. LEFT/RIGHT JOIN subqueries decorate one child first; delay
	// appending those nodes to keep the plan in child-before-parent order.
	nodeID := int32(-1)
	if joinType != plan.Node_LEFT && joinType != plan.Node_RIGHT {
		nodeID = builder.appendNode(node, ctx)
	}

	if joinType == plan.Node_INNER || joinType == plan.Node_LEFT || joinType == plan.Node_RIGHT || joinType == plan.Node_OUTER ||
		joinType == plan.Node_ASOF || joinType == plan.Node_ASOF_LEFT {
		ctx.binder = NewJoinOnBinder(builder, ctx)
	} else {
		ctx.binder = NewTableBinder(builder, ctx)
	}

	switch cond := tbl.Cond.(type) {
	case *tree.OnJoinCond:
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
					nodeID, cond, err = builder.flattenFilterSubqueriesGuarded(nodeID, cond, ctx, len(joinConds) > 1)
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
		} else if joinType == plan.Node_OUTER {
			for i, cond := range joinConds {
				joinConds[i], err = builder.bindDependentJoinCondition(cond)
				if err != nil {
					return 0, err
				}
			}
		} else if joinType == plan.Node_LEFT || joinType == plan.Node_RIGHT {
			leftTags := builder.collectBindingTags(builder.qry.Nodes[leftChildID])
			rightTags := builder.collectBindingTags(builder.qry.Nodes[rightChildID])
			defaultSide := int8(JoinSideLeft)
			if joinType == plan.Node_RIGHT {
				defaultSide = JoinSideRight
			}
			for i, cond := range joinConds {
				leftChildID, rightChildID, joinConds[i], err = builder.flattenOuterJoinConditionSubqueries(
					leftChildID, rightChildID, cond,
					leftCtx, rightCtx, leftTags, rightTags, defaultSide, true, len(joinConds) > 1,
				)
				if err != nil {
					return 0, err
				}
			}
			node.Children[0] = leftChildID
			node.Children[1] = rightChildID
		}
		node.OnList = joinConds
		if joinType == plan.Node_ASOF || joinType == plan.Node_ASOF_LEFT {
			if err = builder.configureAsofJoin(node, tbl, ctx, leftChildID, rightChildID); err != nil {
				return 0, err
			}
		}

	case *tree.UsingJoinCond:
		if joinType == plan.Node_ASOF || joinType == plan.Node_ASOF_LEFT {
			return 0, moerr.NewSyntaxError(builder.GetContext(), "ASOF JOIN requires an ON clause")
		}
		if tbl.JoinType == tree.JOIN_TYPE_CENTROIDX {
			for _, col := range cond.Cols {
				expr, err := ctx.addUsingColForCrossL2(string(col), joinType, leftCtx, rightCtx)
				if err != nil {
					return 0, err
				}
				node.OnList = append(node.OnList, expr)
			}
		} else {
			node.OnList, err = builder.bindUsing(ctx, leftCtx, rightCtx, cond, joinType, node.OnList)
			if err != nil {
				return 0, err
			}
		}
	default:
		if joinType == plan.Node_ASOF || joinType == plan.Node_ASOF_LEFT {
			return 0, moerr.NewSyntaxError(builder.GetContext(), "ASOF JOIN requires an ON clause")
		}
		if tbl.JoinType == tree.JOIN_TYPE_NATURAL || tbl.JoinType == tree.JOIN_TYPE_NATURAL_LEFT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_RIGHT || tbl.JoinType == tree.JOIN_TYPE_NATURAL_FULL {
			usingCols, err := builder.naturalJoinUsingColumns(leftCtx, rightCtx, joinType)
			if err != nil {
				return 0, err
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

	if nodeID < 0 {
		nodeID = builder.appendNode(node, ctx)
	}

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

	leftChildID, _, err := builder.buildTable(tbl.Left, leftCtx, nil)
	if err != nil {
		return 0, err
	}

	// APPLY owns the left input at execution time.  The right-hand builder still
	// needs the input node for planning metadata and its bindings for argument
	// resolution, but must not attach a copy to the FUNCTION_SCAN tree.  The
	// apply operator evaluates the arguments and invokes the function once for
	// each left row itself.
	rightChildID, _, err := builder.buildTable(tbl.Right, rightCtx, &tableFunctionInput{
		nodeID: leftChildID,
		argCtx: leftCtx,
	})
	if err != nil {
		return 0, err
	}
	if builder.qry.Nodes[rightChildID].GetTableDef().GetTblFunc().GetName() == moChangedTablesName {
		return 0, moerr.NewNotSupported(builder.GetContext(), "mo_changed_tables must run as an independent table function")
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

// tableFunctionHasStableIntrinsicValues describes the scan itself, excluding
// argument and child evaluations. Optional CTE reuse has a separate, narrower
// admission contract. Unknown and externally backed scans remain conservative.
func tableFunctionHasStableIntrinsicValues(node *plan.Node) bool {
	if statementStableFunctionScan(node) {
		return true
	}
	if node == nil || node.NodeType != plan.Node_FUNCTION_SCAN || node.TableDef == nil || node.TableDef.TblFunc == nil {
		return false
	}
	args := node.TblFuncExprList
	switch node.TableDef.TblFunc.Name {
	case "generate_series":
		return len(args) >= 1 && len(args) <= 3
	case "unnest":
		return len(args) >= 1 && len(args) <= 3 && args[0] != nil &&
			(types.T(args[0].Typ.Id) == types.T_json || types.T(args[0].Typ.Id) == types.T_varchar)
	case "json_table":
		if len(args) != 1 || args[0] == nil {
			return false
		}
		// JSON/text is parsed locally. DATALINK opens an external reader;
		// unresolved domains must not inherit the local-input proof.
		switch types.T(args[0].Typ.Id) {
		case types.T_json, types.T_char, types.T_varchar, types.T_text:
			return true
		case types.T_any:
			// The executor handles NULL before dispatching on the source type.
			return isNullLiteralExpr(args[0])
		}
	}
	return false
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
	if tbl.Database() != "" {
		// Only a user-defined table function is named with its database.
		return builder.buildTableUdf(tbl, ctx, exprs)
	}

	id := tbl.Id()

	// Index plugins register their table functions (hnsw_create, ivf_create,
	// cagra_create, ivfpq_create, fulltext2_create, fulltext2_compact,
	// fulltext_index_tokenize) in <algo>/plugin/plan/tablefunc.go via
	// planplugin.RegisterTableFunc at init time; this lookup routes the
	// parser-side dispatch through that registry before the hardcoded switch
	// below. The input relation's node is planning metadata for the builder.
	if b, ok := planplugin.TableFunc(id); ok {
		var inputNode *plan.Node
		if input != nil && input.nodeID >= 0 && int(input.nodeID) < len(builder.qry.Nodes) {
			inputNode = builder.qry.Nodes[input.nodeID]
		}
		nodeId, err = b(builder, tbl, ctx, exprs, nil, inputNode)
	} else {
		// No built-in table function takes RuneX: its arguments are the
		// CHAR / VARCHAR they stand for. (Index plugins get the column types
		// their index tables store.)
		if exprs, err = promoteRuneArguments(builder.GetContext(), id, exprs); err != nil {
			return 0, err
		}
		switch id {
		case "json_table":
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
		case moChangedTablesName:
			nodeId, err = builder.buildMoChangedTables(ctx, exprs)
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
		case "mo_current_roles":
			nodeId, err = builder.buildCurrentRoles(tbl, ctx, exprs, nil)
		case PropertyGraphMetadataFunctionName:
			nodeId, err = builder.buildPropertyGraphMetadata(ctx, exprs, nil)
		case subscriptionTablesFunctionName:
			nodeId, err = builder.buildSubscriptionTables(tbl, ctx, exprs, nil)
		case ViewColumnsFunctionName, SubscriptionViewColumnsFunctionName:
			nodeId, err = builder.buildViewColumns(tbl, ctx, exprs, nil)
		case subscriptionColumnsFunctionName:
			nodeId, err = builder.buildSubscriptionColumns(tbl, ctx, exprs, nil)
		case "stage_list":
			nodeId, err = builder.buildStageList(tbl, ctx, exprs, nil)
		case "desc_file":
			nodeId, err = builder.buildDescFile(tbl, ctx, exprs, nil)
		case "moplugin_table":
			nodeId, err = builder.buildPluginExec(tbl, ctx, exprs, nil)
		case "parse_jsonl_data":
			nodeId, err = builder.buildParseJsonlData(tbl, ctx, exprs, nil)
		case "parse_jsonl_file":
			nodeId, err = builder.buildParseJsonlFile(tbl, ctx, exprs, nil)
		case "esql_tvf":
			nodeId, err = builder.buildEsqlTvf(tbl, ctx, exprs, nil)
		case "sql_tvf":
			nodeId, err = builder.buildSqlTvf(tbl, ctx, exprs, nil)
		case "table_stats":
			nodeId = builder.buildTableStats(tbl, ctx, exprs, nil)
		case "mo_index_stats":
			nodeId, err = builder.buildIndexStats(tbl, ctx, exprs)
		case "load_file_chunks":
			nodeId = builder.buildLoadFileChunks(tbl, ctx, exprs, nil)
		case indexFileChunksFuncName:
			nodeId, err = builder.buildIndexFileChunks(tbl, ctx, exprs, nil)
		default:
			nodeId, err = builder.buildTableUdf(tbl, ctx, exprs)
		}
	}
	return nodeId, err
}

// tableFunctionDependsOnInput reports whether any table-function argument
// reads a binding produced by inputNodeID: such a function on the right of a
// JOIN is lateral and is planned as APPLY.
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
	ctx := function.WithNoUnsignedSubtraction(builder.compCtx.GetContext(), builder.noUnsignedSubtraction)
	ctx = function.WithDivPrecisionIncrement(ctx, builder.divPrecisionIncrement)
	// D11 carrier completion: the builder-scoped DML assignment casts and
	// projected rewrites resolve through this context, so the statement's
	// boolean-contracts scalar rides it exactly like the BindContext and DDL
	// carriers. Without it a native-mode UPDATE / ODKU statement saw the
	// MySQL default and folded BOOL-target BIT-literal assignments that base
	// keeps rejecting on the raw payload.
	return function.WithMySQLConditionalBooleanContracts(ctx, !builder.matrixOneNativeMode)
}

func (builder *QueryBuilder) checkPlanningCanceled() error {
	ctx := builder.GetContext()
	select {
	case <-ctx.Done():
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		return ctx.Err()
	default:
		return nil
	}
}

// maxRankOptionNprobe is the upper bound of the probe_limit session variable.
const maxRankOptionNprobe = 80000

// parseRankOption parses rank options from a map of option key-value pairs.
// Keys are mode, itopk, max_itopk, nprobe and max_nprobe, case-insensitive.
// An unsupported key or an invalid value returns an error.
// Returns nil when no option is set.
func parseRankOption(options map[string]string, ctx context.Context) (*plan.RankOption, error) {
	if len(options) == 0 {
		return nil, nil
	}

	for key := range options {
		switch strings.ToLower(key) {
		case "mode", "itopk", "max_itopk", "nprobe", "max_nprobe":
		default:
			return nil, moerr.NewInvalidInputf(ctx, "unsupported rank option '%s'", key)
		}
	}

	rankOption := &plan.RankOption{}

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
		// - "auto": Adaptive mode that automatically selects the best strategy
		// - "iterative": "pre" that widens the search until LIMIT rows qualify or a cap is reached
		// - "include": ivfflat's earlier name for "iterative", an alias of it
		// - "iterative_filter": ivfflat rounds that apply INCLUDE filters to the probed lists only
		if modeLower == "include" {
			modeLower = "iterative"
		}
		if modeLower != "pre" && modeLower != "post" && modeLower != "force" && modeLower != "auto" && modeLower != "iterative" &&
			modeLower != "iterative_filter" {
			return nil, moerr.NewInvalidInputf(ctx, "mode must be 'pre', 'post', 'force', 'auto', 'iterative' or 'iterative_filter', got '%s'", mode)
		}
		rankOption.Mode = modeLower
	}

	for _, knob := range []struct {
		name string
		dst  *uint64
	}{
		{"itopk", &rankOption.Itopk},
		{"max_itopk", &rankOption.MaxItopk},
		{"nprobe", &rankOption.Nprobe},
		{"max_nprobe", &rankOption.MaxNprobe},
	} {
		value, ok := getOptionValue(knob.name)
		if !ok {
			continue
		}
		v, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if knob.dst == &rankOption.Nprobe && (err != nil || v == 0 || v > maxRankOptionNprobe) {
			return nil, moerr.NewInvalidInputf(ctx, "nprobe must be an integer between 1 and %d, got '%s'", maxRankOptionNprobe, value)
		}
		if err != nil || v == 0 {
			return nil, moerr.NewInvalidInputf(ctx, "%s must be a positive integer, got '%s'", knob.name, value)
		}
		*knob.dst = v
	}
	if rankOption.MaxItopk != 0 && rankOption.Itopk > rankOption.MaxItopk {
		return nil, moerr.NewInvalidInputf(ctx, "itopk %d exceeds max_itopk %d", rankOption.Itopk, rankOption.MaxItopk)
	}
	if rankOption.MaxNprobe != 0 && rankOption.Nprobe > rankOption.MaxNprobe {
		return nil, moerr.NewInvalidInputf(ctx, "nprobe %d exceeds max_nprobe %d", rankOption.Nprobe, rankOption.MaxNprobe)
	}

	if rankOption.Mode == "" && rankOption.Itopk == 0 && rankOption.MaxItopk == 0 &&
		rankOption.Nprobe == 0 && rankOption.MaxNprobe == 0 {
		return nil, nil
	}

	return rankOption, nil
}

func (builder *QueryBuilder) checkExprCanPushdown(expr *Expr, node *Node) bool {
	switch node.NodeType {
	case plan.Node_FUNCTION_SCAN, plan.Node_INDEX_SEARCH_SCAN:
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
	if bgSnapshot := builder.compCtx.GetSnapshot(); IsSnapshotValid(bgSnapshot) && bgSnapshot.Tenant != nil {
		tenant = &SnapshotTenant{
			TenantName: bgSnapshot.Tenant.TenantName,
			TenantID:   bgSnapshot.Tenant.TenantID,
		}
	}

	switch lit := exprLit.Lit.Value.(type) {
	case *plan.Literal_Sval:
		if tsExpr.Type == tree.ATTIMESTAMPTIME {
			tsNano, parseErr := ParseTimeTravelTimestamp(lit.Sval, time.UTC)
			if parseErr != nil {
				return nil, moerr.NewInvalidArg(builder.GetContext(), "TIMESTAMP (default UTC, optional Z or ±HH:MM): "+parseErr.Error(), lit.Sval)
			}
			if err = builder.validateTimestampHint(tsNano, lit.Sval, true); err != nil {
				return
			}
			snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: tsNano}, Tenant: tenant}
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
				if err = builder.validateTimestampHint(tsNano, lit.Sval, false); err != nil {
					return
				}
				snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: tsNano}, Tenant: tenant}
			} else {
				var ts timestamp.Timestamp
				if ts, err = timestamp.ParseTimestamp(lit.Sval); err != nil {
					return
				}
				if err = builder.validateTimestampHint(ts.PhysicalTime, lit.Sval, false); err != nil {
					return
				}
				snapshot = &Snapshot{TS: &ts, Tenant: tenant}
			}
		} else if tsExpr.Type == tree.ASOFTIMESTAMP {
			var ts int64
			loc := time.Local
			if proc := builder.compCtx.GetProcess(); proc != nil && proc.GetSessionInfo() != nil && proc.GetSessionInfo().TimeZone != nil {
				loc = proc.GetSessionInfo().TimeZone
			}
			if ts, err = doResolveTimeStampInLocation(lit.Sval, loc); err != nil {
				return
			}
			if err = builder.validateTimestampHint(ts, lit.Sval, false); err != nil {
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
			if err = builder.validateTimestampHint(lit.I64Val, lit.I64Val, true); err != nil {
				return
			}
			snapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: lit.I64Val}, Tenant: tenant}
		} else if tsExpr.Type == tree.ATMOTIMESTAMP {
			if err = builder.validateTimestampHint(lit.I64Val, lit.I64Val, false); err != nil {
				return
			}
			if bgSnapshot := builder.compCtx.GetSnapshot(); builder.isRestoreByTs {
				if bgSnapshot == nil || bgSnapshot.Tenant == nil {
					err = moerr.NewInvalidInput(builder.GetContext(), "restore timestamp requires a tenant snapshot")
					return
				}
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

// validateTimestampHint rejects timestamps that cannot identify historical state.
// Raw MO_TS and AS OF TIMESTAMP are also used by internal PITR and restore paths,
// while only the TIMESTAMP hint has an existing catalog-snapshot requirement.
func (builder *QueryBuilder) validateTimestampHint(ts int64, value any, requireCatalogSnapshot bool) error {
	invalidTimestamp := func(message string) error {
		if _, literal := value.(string); literal && requireCatalogSnapshot {
			message = fmt.Sprintf("%s (interpreted as %s, default UTC, valid window [now - %s, now] or a matching snapshot)",
				strings.TrimSpace(message), time.Unix(0, ts).UTC().Format(time.RFC3339Nano), options.DefaultGCTTL)
		}
		return moerr.NewInvalidArg(builder.GetContext(), message, value)
	}
	if ts <= 0 {
		return invalidTimestamp("invalid timestamp value")
	}

	if !requireCatalogSnapshot {
		return nil
	}

	age := time.Now().UTC().UnixNano() - ts
	if age >= 0 && age <= options.DefaultGCTTL.Nanoseconds() {
		return nil
	}

	valid, err := builder.compCtx.CheckTimeStampValid(ts)
	if err != nil {
		return err
	}
	if !valid {
		return invalidTimestamp("invalid timestamp value, no corresponding snapshot ")
	}
	return nil
}

func (builder *QueryBuilder) applyIcebergRefToScan(scan *plan.IcebergScan, ref *tree.IcebergRefSpec) error {
	if scan == nil || ref == nil || ref.Type == tree.IcebergRefNone {
		return nil
	}

	switch ref.Type {
	case tree.IcebergRefSnapshot:
		snapshotID, err := ParseIcebergSnapshotID(builder.GetContext(), ref.Snapshot)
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

// ParseIcebergSnapshotID converts an Iceberg snapshot literal to its catalog ID.
func ParseIcebergSnapshotID(ctx context.Context, expr tree.Expr) (int64, error) {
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
	ctx := builder.GetContext()
	datetime, raw, err := parseIcebergTimestampDatetime(ctx, expr)
	if err != nil {
		return 0, err
	}
	loc := time.UTC
	if proc := builder.compCtx.GetProcess(); proc != nil && proc.GetSessionInfo() != nil && proc.GetSessionInfo().TimeZone != nil {
		loc = proc.GetSessionInfo().TimeZone
	}
	epochMicros := int64(datetime.ToTimestamp(loc)) - int64(types.UnixToTimestamp(0))
	if epochMicros < 0 {
		return 0, moerr.NewInvalidInputf(ctx, "FOR ICEBERG TIMESTAMP AS OF must be at or after Unix epoch: %s", raw)
	}
	return epochMicros / 1000, nil
}

// SameIcebergTimestampMillis compares selectors that produce the same instant
// at scan precision in any session time zone. Zone offsets and DST gap
// adjustments are in whole seconds and preserve the fractional second.
func SameIcebergTimestampMillis(ctx context.Context, left, right tree.Expr) bool {
	a, _, err := parseIcebergTimestampDatetime(ctx, left)
	if err != nil {
		return false
	}
	b, _, err := parseIcebergTimestampDatetime(ctx, right)
	return err == nil && a != types.ZeroDatetime && b != types.ZeroDatetime && int64(a)/1000 == int64(b)/1000
}

func parseIcebergTimestampDatetime(ctx context.Context, expr tree.Expr) (types.Datetime, string, error) {
	raw, err := icebergRefLiteralText(ctx, expr, "timestamp")
	if err != nil {
		return 0, "", err
	}
	datetime, err := types.ParseDatetime(raw, 6)
	if err != nil {
		return 0, "", moerr.NewInvalidInputf(ctx, "invalid FOR ICEBERG TIMESTAMP AS OF value: %s", raw)
	}
	return datetime, raw, nil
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

// getPartitionColNameFromExpr tries to extract the first column name from a partition expression
// like "hash(col)". It recursively searches function arguments until it finds a column reference.
func getPartitionColNameFromExpr(expr *plan.Expr) string {
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		for i := range e.F.Args {
			switch col := e.F.Args[i].Expr.(type) {
			case *plan.Expr_Col:
				return col.Col.Name
			case *plan.Expr_F:
				if name := getPartitionColNameFromExpr(e.F.Args[i]); name != "" {
					return name
				}
			}
		}
	}
	return ""
}

// collectLockTargets traverses the plan tree rooted at nodeID and collects
// LockTarget entries for all TABLE_SCAN nodes found. This supports SELECT ... FOR UPDATE
// with JOIN tables by locking rows from every table involved in the query.
//
// For SEMI / ANTI / SINGLE joins we only walk the left child: the right side
// (typically the flattened body of an EXISTS / IN / scalar subquery) does not
// contribute to the outer result rows and must not be locked, matching MySQL's
// rule that an outer FOR UPDATE does not lock subquery tables.
func (builder *QueryBuilder) collectLockTargets(nodeID int32, callerCtx *BindContext, mode lockpb.LockMode) ([]*plan.LockTarget, error) {
	node := builder.qry.Nodes[nodeID]
	var targets []*plan.LockTarget

	nodeCtx := builder.ctxByNode[nodeID]
	if callerCtx != nil && !callerCtx.bindingCte() && nodeCtx != nil && nodeCtx.bindingCte() {
		return targets, nil
	}

	if node.QueryPublicationRef != 0 || nodeCtx != nil && nodeCtx.queryPublicationOutput {
		return nil, moerr.NewNotSupported(builder.GetContext(), "locking reads of a query publication")
	}

	if node.NodeType == plan.Node_JOIN {
		switch node.JoinType {
		case plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK:
			if len(node.Children) > 0 {
				var err error
				targets, err = builder.collectLockTargets(node.Children[0], callerCtx, mode)
				if err != nil {
					return nil, err
				}
			}
			return targets, nil
		}
	}

	if node.NodeType == plan.Node_TABLE_SCAN {
		if nodeCtx != nil && nodeCtx.publishedViewSubscription != nil && node.ObjRef.GetPubInfo() != nil &&
			node.ObjRef.SchemaName == nodeCtx.publishedViewSubscription.DbName &&
			!pubsub.InSubMetaTables(nodeCtx.publishedViewSubscription, node.ObjRef.ObjName) {
			return nil, moerr.NewNotSupported(builder.GetContext(), "locking a private published View dependency")
		}
		tableDef := node.GetTableDef()
		if tableDef != nil && tableDef.Pkey != nil {
			pkPos, pkTyp := getPkPos(tableDef, false)
			if pkPos >= 0 {
				lockTarget := &plan.LockTarget{
					TableId:            tableDef.TblId,
					PrimaryColIdxInBat: int32(pkPos),
					PrimaryColRelPos:   node.BindingTags[0],
					PrimaryColTyp:      pkTyp,
					Block:              true,
					RefreshTsIdxInBat:  -1,
				}

				if tableDef.Partition != nil && len(tableDef.Partition.PartitionDefs) > 0 {
					if colName := getPartitionColNameFromExpr(tableDef.Partition.PartitionDefs[0].Def); colName != "" {
						if pos, ok := tableDef.Name2ColIndex[colName]; ok {
							lockTarget.HasPartitionCol = true
							lockTarget.PartitionColIdxInBat = pos
						}
					}
				}

				if mode == lockpb.LockMode_Exclusive {
					obj := node.ObjRef
					if node.ParentObjRef != nil {
						obj = node.ParentObjRef
					}
					if obj == nil || obj.SchemaName == "" || obj.ObjName == "" {
						return nil, moerr.NewInternalError(builder.GetContext(), "missing SELECT lock authorization target")
					}
					identity := DeepCopyObjectRef(obj)
					if node.ScanSnapshot != nil {
						identity.Snapshot = DeepCopySnapshot(node.ScanSnapshot)
					}
					builder.qry.SelectLockReferences = append(builder.qry.SelectLockReferences, &plan.SelectLockReference{
						IsClusterTable: tableDef.TableType == catalog.SystemClusterRel,
						ObjectRef:      identity,
						ViewPath:       DeepCopyViewPath(node.ViewPath),
					})
				}
				targets = append(targets, lockTarget)
			}
		}
	}

	for _, childID := range node.Children {
		childTargets, err := builder.collectLockTargets(childID, callerCtx, mode)
		if err != nil {
			return nil, err
		}
		targets = append(targets, childTargets...)
	}

	return targets, nil
}

func isMergeableDerivedSubquery(node *plan.Node, subCtx *BindContext) bool {
	if node == nil || subCtx == nil || len(subCtx.bindings) == 0 {
		return false
	}
	if len(subCtx.groups) > 0 || subCtx.isGroupingSet {
		return false
	}
	if len(subCtx.aggregates) > 0 || subCtx.pendingAggregateQuery {
		return false
	}
	if len(subCtx.windows) > 0 {
		return false
	}
	if subCtx.isDistinct || subCtx.hasLimitOrOffset || subCtx.hasHaving {
		return false
	}
	if node.Limit != nil || node.Offset != nil || node.RankOption != nil {
		return false
	}
	if subCtx.sinkTag > 0 || subCtx.cteState.recScanNodeId > 0 || subCtx.cteState.recursiveRefQueryBlock != nil {
		return false
	}
	switch node.NodeType {
	case plan.Node_UNION, plan.Node_UNION_ALL,
		plan.Node_INTERSECT, plan.Node_INTERSECT_ALL,
		plan.Node_MINUS, plan.Node_MINUS_ALL,
		plan.Node_RECURSIVE_SCAN, plan.Node_SINK_SCAN, plan.Node_VALUE_SCAN:
		return false
	}
	return true
}
