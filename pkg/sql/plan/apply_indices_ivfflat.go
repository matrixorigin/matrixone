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

package plan

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bytedance/sonic"
	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
)

type ivfIndexContext struct {
	vecCtx          *vectorSortContext
	metaDef         *plan.IndexDef
	idxDef          *plan.IndexDef
	entriesDef      *plan.IndexDef
	vecLitArg       *plan.Expr
	origFuncName    string
	partPos         int32
	partType        plan.Type
	pkPos           int32
	pkType          plan.Type
	params          string
	nThread         int64
	nProbe          int64
	totalLists      int64
	pushdownEnabled bool

	// Auto mode support.
	isAutoMode      bool   // Whether in auto mode
	initialStrategy string // Initial strategy selected in auto mode ("pre" or "post")
}

func (ivf *ivfIndexContext) probesAllLists() bool {
	return ivf.totalLists > 0 && ivf.nProbe >= ivf.totalLists
}

// shouldUseForceMode determines if force mode (full table scan) should be used
// based on table size and LIMIT value.
//
// Rule: Use force mode when table_rows < LIMIT × 2
//
// Rationale:
//   - For very small datasets, index overhead (metadata reading, distance calculation)
//     exceeds the benefit of using an index
//   - Full table scan is faster and guarantees 100% recall
//   - Does not rely on filter selectivity estimation (which may be inaccurate)
//
// Returns true if force mode should be used, false otherwise.
func (builder *QueryBuilder) shouldUseForceMode(vecCtx *vectorSortContext) bool {
	scanNode := vecCtx.scanNode
	stats := scanNode.Stats

	// Get table row count and selectivity from statistics
	var tableCnt float64
	var selectivity float64 = 1.0

	if stats != nil {
		tableCnt = stats.TableCnt
		if stats.Selectivity > 0 && stats.Selectivity < 1 {
			selectivity = stats.Selectivity
		}
	}

	// If no statistics available, conservatively use post mode
	if tableCnt <= 0 {
		return false
	}

	// Get LIMIT value
	limitExpr := vecCtx.limit
	if limitExpr == nil {
		return false
	}

	limitConst := limitExpr.GetLit()
	if limitConst == nil {
		return false
	}

	limitVal := float64(limitConst.GetU64Val())
	if limitVal <= 0 {
		return false
	}

	// Rule: Estimated rows after filtering < LIMIT × 2
	// For small result sets, brute force (force mode) is more reliable and often faster
	estimatedRows := tableCnt * selectivity
	threshold := limitVal * 2.0

	if tableCnt < threshold || estimatedRows < threshold {
		logutil.Debugf(
			"Auto mode: small dataset or high selectivity detected, table_rows=%.0f, selectivity=%.4f, estimated_rows=%.0f, limit=%.0f, threshold=%.0f",
			tableCnt, selectivity, estimatedRows, limitVal, threshold,
		)
		return true
	}

	return false
}

// resolveVectorSearchMode resolves the vector search mode based on user input and configuration.
// Returns:
//   - mode: The actual mode to use ("pre", "post", or "force")
//   - isAutoMode: Whether auto mode is enabled
//   - shouldDisableIndex: Whether vector index should be disabled
func (builder *QueryBuilder) resolveVectorSearchMode(
	vecCtx *vectorSortContext,
	enableVectorPrefilterByDefault bool,
	enableVectorAutoModeByDefault bool,
) (mode string, isAutoMode bool, shouldDisableIndex bool) {

	// 1. Parse user-specified mode
	var userMode string
	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode != "" {
		userMode = vecCtx.rankOption.Mode
	}

	// 2. Handle force mode: disable vector index
	if userMode == "force" {
		return "force", false, true
	}

	// 3. Handle auto mode
	if userMode == "auto" || (userMode == "" && enableVectorAutoModeByDefault) {
		isAutoMode = true

		// Check if this is a very small dataset.
		if builder.shouldUseForceMode(vecCtx) {
			logutil.Debugf("Auto mode: small dataset, selected 'force'")
			return "force", isAutoMode, true
		}

		// Default to post mode for normal cases
		logutil.Debugf("Auto mode: normal case, selected 'post'")
		mode = "post"
		return mode, isAutoMode, false
	}

	// 4. Handle explicitly specified pre/post mode
	if userMode == "pre" || userMode == "post" {
		return userMode, false, false
	}

	// 5. No mode specified: use default behavior
	if enableVectorPrefilterByDefault {
		mode = "pre"
	} else {
		mode = "post"
	}

	return mode, false, false
}

func (builder *QueryBuilder) calculateAdaptiveNprobe(baseNprobe int64, stats *plan.Stats, totalLists int64) int64 {
	// 1. If no statistics or invalid selectivity, keep as is
	if stats == nil || stats.Selectivity <= 0 || stats.Selectivity >= 1 {
		return baseNprobe
	}

	// 2. Calculate compensation factor (square root smoothing)
	// Square root is used to prevent nprobe from growing too fast and causing excessive overhead
	compensation := math.Sqrt(1.0 / stats.Selectivity)

	// 3. Calculate adaptive nprobe
	adaptiveNprobe := int64(math.Ceil(float64(baseNprobe) * compensation))

	// 4. Boundary handling: not less than base value, not more than total lists
	adaptiveNprobe = max(adaptiveNprobe, baseNprobe)
	adaptiveNprobe = min(adaptiveNprobe, totalLists)

	return adaptiveNprobe
}

var ivfTreeEmptyLocale = ""

func buildIvfSearchColDefs(includeColumns []string, originalTableDef *plan.TableDef) []*plan.ColDef {
	colDefs := DeepCopyColDefList(ivfflatplan.IVFFLATSearchColDefs)
	if len(includeColumns) == 0 || originalTableDef == nil {
		return colDefs
	}

	for _, colName := range includeColumns {
		colIdx, ok := originalTableDef.Name2ColIndex[colName]
		if !ok {
			continue
		}
		srcCol := originalTableDef.Cols[colIdx]
		colDefs = append(colDefs, &plan.ColDef{
			Name: catalog.SystemSI_IVFFLAT_IncludeColPrefix + colName,
			Typ:  srcCol.Typ,
		})
	}

	return colDefs
}

func buildIvfTableFuncArgs(tblCfgStr string, vecLitArg *plan.Expr, pushdownFilterSQL string, searchRoundLimit uint64, bucketExpandStep uint64) []*plan.Expr {
	args := []*plan.Expr{
		{
			Typ: plan.Type{
				Id: int32(types.T_varchar),
			},
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_Sval{
						Sval: tblCfgStr,
					},
				},
			},
		},
		DeepCopyExpr(vecLitArg),
	}

	if pushdownFilterSQL == "" && searchRoundLimit == 0 && bucketExpandStep == 0 {
		return args
	}

	args = append(args,
		makePlan2StringConstExprWithType(pushdownFilterSQL),
		makePlan2Uint64ConstExprWithType(searchRoundLimit),
		makePlan2Uint64ConstExprWithType(bucketExpandStep),
	)
	return args
}

func buildIvfChildProjectionMap(childNode *plan.Node) map[[2]int32]*plan.Expr {
	if childNode == nil || len(childNode.BindingTags) == 0 {
		return nil
	}

	childMap := make(map[[2]int32]*plan.Expr, len(childNode.ProjectList))
	for i, expr := range childNode.ProjectList {
		childMap[[2]int32{childNode.BindingTags[0], int32(i)}] = DeepCopyExpr(expr)
	}
	return childMap
}

func collectIvfColumns(
	projNode, childNode, scanNode *plan.Node,
	orderExpr *plan.Expr,
	partPos int32,
) (projected, required map[string]struct{}) {
	projected = make(map[string]struct{})
	if scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return projected, projected
	}

	scanTag := scanNode.BindingTags[0]
	childMap := buildIvfChildProjectionMap(childNode)
	// Only the ORDER BY slot is replaced by the IVF score. Other child
	// expressions, even distances on the same column, still need their inputs.
	if col := orderExpr.GetCol(); col != nil {
		delete(childMap, [2]int32{col.RelPos, col.ColPos})
	}
	if projNode != nil {
		for _, expr := range projNode.ProjectList {
			resolved := replaceColumnsForExpr(DeepCopyExpr(expr), childMap)
			collectScanColumnsFromExpr(resolved, scanTag, -1, scanNode.TableDef, projected)
		}
	}
	if len(scanNode.FilterList) == 0 {
		return projected, projected
	}
	required = maps.Clone(projected)
	for _, expr := range scanNode.FilterList {
		collectScanColumnsFromExpr(expr, scanTag, partPos, scanNode.TableDef, required)
	}
	return projected, required
}

// removeIvfCandidateImpliedNotNullFilter removes only a direct IS NOT NULL
// predicate on the indexed vector column. ivf_search never emits an entry with
// a NULL distance, so every candidate produced by a synchronously maintained
// IVF index already satisfies this predicate. More complex expressions stay as
// residual filters because candidate membership does not imply them.
func removeIvfCandidateImpliedNotNullFilter(
	filters []*plan.Expr,
	scanTag, partPos int32,
) (remaining, removed []*plan.Expr) {
	remaining = make([]*plan.Expr, 0, len(filters))
	for _, filter := range filters {
		if filter == nil {
			remaining = append(remaining, filter)
			continue
		}
		fn := filter.GetF()
		if fn != nil && fn.Func != nil && len(fn.Args) == 1 &&
			(fn.Func.ObjName == "isnotnull" || fn.Func.ObjName == "is_not_null") &&
			exprIsCol(fn.Args[0], scanTag, partPos) {
			removed = append(removed, filter)
			continue
		}
		remaining = append(remaining, filter)
	}
	return remaining, removed
}

func collectScanColumnsFromExpr(expr *plan.Expr, scanTag, partPos int32, tableDef *plan.TableDef, out map[string]struct{}) {
	if expr == nil || tableDef == nil {
		return
	}

	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if colName, ok := vectorIndexColumnNameFromTableDef(impl.Col, tableDef, scanTag); ok {
			out[colName] = struct{}{}
		}
	case *plan.Expr_F:
		if partPos >= 0 && isVectorDistanceExpr(expr, scanTag, partPos) {
			return
		}
		for _, arg := range impl.F.Args {
			collectScanColumnsFromExpr(arg, scanTag, partPos, tableDef, out)
		}
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			collectScanColumnsFromExpr(sub, scanTag, partPos, tableDef, out)
		}
	}
}

func canDoIndexOnlyScan(requiredCols map[string]struct{}, tableDef *plan.TableDef, includeColumns []string) bool {
	if tableDef == nil || tableDef.Pkey == nil {
		return false
	}

	covered := buildVectorIndexCoveredColumns(tableDef, includeColumns)
	for col := range requiredCols {
		if _, ok := covered[col]; !ok {
			return false
		}
	}
	return true
}

func serializeFiltersToSQL(filters []*plan.Expr, scanNode *plan.Node, includeColumns []string, partPos int32, timeZone *time.Location) (string, []*plan.Expr, []*plan.Expr, error) {
	if scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return "", nil, filters, nil
	}

	covered := buildVectorIndexCoveredColumns(scanNode.TableDef, includeColumns)
	scanTag := scanNode.BindingTags[0]
	sqlParts := make([]string, 0, len(filters))
	pushdownFilters := make([]*plan.Expr, 0, len(filters))
	remainingFilters := make([]*plan.Expr, 0, len(filters))
	for _, expr := range filters {
		// Entries can be revisited across search rounds. Evaluate volatile
		// predicates on the base relation in the user statement.
		if scalarResultMayChangeWhenRepeated(expr) {
			remainingFilters = append(remainingFilters, expr)
			continue
		}
		astExpr, ok, err := serializeFilterExprToAST(expr, scanNode, scanTag, partPos, covered, timeZone)
		if err != nil {
			return "", nil, nil, err
		}
		if !ok {
			remainingFilters = append(remainingFilters, expr)
			continue
		}
		sql := tree.StringWithOpts(astExpr, dialect.MYSQL, tree.WithQuoteString(true))
		sqlParts = append(sqlParts, "("+sql+")")
		pushdownFilters = append(pushdownFilters, expr)
	}

	return strings.Join(sqlParts, " AND "), pushdownFilters, remainingFilters, nil
}

func serializeFilterExprToAST(expr *plan.Expr, scanNode *plan.Node, scanTag, partPos int32, covered map[string]struct{}, timeZone *time.Location) (tree.Expr, bool, error) {
	if !vectorIndexExprRefsOnlyCoveredColumns(expr, scanTag, partPos, scanNode.TableDef, covered) {
		return nil, false, nil
	}

	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		colExpr, err := ivfFilterColumnToAST(impl.Col, scanNode)
		if err != nil {
			return nil, false, err
		}
		return colExpr, true, nil
	case *plan.Expr_Lit:
		litExpr, err := ivfLiteralToAST(impl.Lit, expr.Typ, timeZone)
		if err != nil {
			return nil, false, err
		}
		return litExpr, true, nil
	case *plan.Expr_List:
		items, ok, err := serializeFilterExprListToAST(impl.List.List, scanNode, scanTag, partPos, covered, timeZone)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, nil
		}
		return tree.NewTuple(items), true, nil
	case *plan.Expr_F:
		return serializeFilterFuncToAST(expr, impl.F, scanNode, scanTag, partPos, covered, timeZone)
	default:
		return nil, false, nil
	}
}

func serializeFilterExprListToAST(exprs []*plan.Expr, scanNode *plan.Node, scanTag, partPos int32, covered map[string]struct{}, timeZone *time.Location) (tree.Exprs, bool, error) {
	items := make(tree.Exprs, 0, len(exprs))
	for _, expr := range exprs {
		item, ok, err := serializeFilterExprToAST(expr, scanNode, scanTag, partPos, covered, timeZone)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, nil
		}
		items = append(items, item)
	}
	return items, true, nil
}

func serializeFilterFuncToAST(parentExpr *plan.Expr, fn *plan.Function, scanNode *plan.Node, scanTag, partPos int32, covered map[string]struct{}, timeZone *time.Location) (tree.Expr, bool, error) {
	if fn == nil || fn.Func == nil || fn.Func.ObjName == "" {
		return nil, false, nil
	}

	fnName := strings.ToLower(fn.Func.ObjName)
	args := fn.Args

	switch fnName {
	case "and", "or", "xor":
		if len(args) != 2 {
			return nil, false, nil
		}
		left, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		right, ok, err := serializeFilterExprToAST(args[1], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		switch fnName {
		case "and":
			return tree.NewAndExpr(left, right), true, nil
		case "or":
			return tree.NewOrExpr(left, right), true, nil
		default:
			return tree.NewXorExpr(left, right), true, nil
		}
	case "not":
		if len(args) != 1 {
			return nil, false, nil
		}
		subExpr, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		return tree.NewNotExpr(subExpr), true, nil
	case "=", "!=", "<>", "<", "<=", ">", ">=", "like", "not_like", "ilike", "not_ilike", "reg_match", "not_reg_match", "<=>":
		if len(args) != 2 {
			return nil, false, nil
		}
		left, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		right, ok, err := serializeFilterExprToAST(args[1], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		op, ok := ivfComparisonOpForFunc(fnName)
		if !ok {
			return nil, false, nil
		}
		return tree.NewComparisonExpr(op, left, right), true, nil
	case "between":
		if len(args) != 3 {
			return nil, false, nil
		}
		target, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		fromExpr, ok, err := serializeFilterExprToAST(args[1], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		toExpr, ok, err := serializeFilterExprToAST(args[2], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		return tree.NewRangeCond(false, target, fromExpr, toExpr), true, nil
	case "in", "not_in", "partition_in":
		if len(args) < 2 {
			return nil, false, nil
		}
		target, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		listExpr, ok, err := serializeInListToAST(args[1:], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		op := tree.IN
		if fnName == "not_in" {
			op = tree.NOT_IN
		}
		return tree.NewComparisonExpr(op, target, listExpr), true, nil
	case "isnull", "is_null":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsNullExpr(expr)
		})
	case "isnotnull", "is_not_null":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsNotNullExpr(expr)
		})
	case "isunknown", "is_unknown":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsUnknownExpr(expr)
		})
	case "isnotunknown", "is_not_unknown":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsNotUnknownExpr(expr)
		})
	case "istrue", "is_true":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsTrueExpr(expr)
		})
	case "isnottrue", "is_not_true":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsNotTrueExpr(expr)
		})
	case "isfalse", "is_false":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsFalseExpr(expr)
		})
	case "isnotfalse", "is_not_false":
		return serializeFilterIsExprToAST(args, scanNode, scanTag, partPos, covered, timeZone, func(expr tree.Expr) tree.Expr {
			return tree.NewIsNotFalseExpr(expr)
		})
	case "+", "-", "*", "/", "div", "%", "&", "|", "^", "<<", ">>":
		if len(args) != 2 {
			return nil, false, nil
		}
		left, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		right, ok, err := serializeFilterExprToAST(args[1], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		op, ok := ivfBinaryOpForFunc(fnName)
		if !ok {
			return nil, false, nil
		}
		return tree.NewBinaryExpr(op, left, right), true, nil
	case "unary_minus", "unary_plus", "unary_tilde", "unary_mark":
		if len(args) != 1 {
			return nil, false, nil
		}
		child, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		op, ok := ivfUnaryOpForFunc(fnName)
		if !ok {
			return nil, false, nil
		}
		return tree.NewUnaryExpr(op, child), true, nil
	case "cast":
		if len(args) < 1 {
			return nil, false, nil
		}
		child, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		targetType := parentExpr.Typ
		if len(args) > 1 && !args[1].Typ.IsEmpty() {
			targetType = args[1].Typ
		}
		treeType, err := ivfPlanTypeToTreeType(targetType)
		if err != nil {
			return nil, false, nil
		}
		return tree.NewCastExpr(child, treeType), true, nil
	case "case":
		return serializeFilterCaseExprToAST(args, scanNode, scanTag, partPos, covered, timeZone)
	default:
		if !ivfCanFormatAsFunctionName(fn.Func.ObjName) {
			return nil, false, nil
		}
		astArgs, ok, err := serializeFilterExprListToAST(args, scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		return &tree.FuncExpr{
			Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName(fn.Func.ObjName)),
			Type:  tree.FUNC_TYPE_DEFAULT,
			Exprs: astArgs,
		}, true, nil
	}
}

func serializeFilterIsExprToAST(args []*plan.Expr, scanNode *plan.Node, scanTag, partPos int32, covered map[string]struct{}, timeZone *time.Location, build func(tree.Expr) tree.Expr) (tree.Expr, bool, error) {
	if len(args) != 1 {
		return nil, false, nil
	}
	target, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
	if err != nil || !ok {
		return nil, ok, err
	}
	return build(target), true, nil
}

func serializeInListToAST(args []*plan.Expr, scanNode *plan.Node, scanTag, partPos int32, covered map[string]struct{}, timeZone *time.Location) (tree.Expr, bool, error) {
	if len(args) == 1 {
		listExpr, ok, err := serializeFilterExprToAST(args[0], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		if _, ok := listExpr.(*tree.Tuple); !ok {
			return nil, false, nil
		}
		return listExpr, true, nil
	}

	items, ok, err := serializeFilterExprListToAST(args, scanNode, scanTag, partPos, covered, timeZone)
	if err != nil || !ok {
		return nil, ok, err
	}
	return tree.NewTuple(items), true, nil
}

func serializeFilterCaseExprToAST(args []*plan.Expr, scanNode *plan.Node, scanTag, partPos int32, covered map[string]struct{}, timeZone *time.Location) (tree.Expr, bool, error) {
	if len(args) == 0 || len(args)%2 == 0 {
		return nil, false, nil
	}

	whens := make([]*tree.When, 0, len(args)/2)
	for i := 0; i < len(args)-1; i += 2 {
		cond, ok, err := serializeFilterExprToAST(args[i], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		val, ok, err := serializeFilterExprToAST(args[i+1], scanNode, scanTag, partPos, covered, timeZone)
		if err != nil || !ok {
			return nil, ok, err
		}
		whens = append(whens, tree.NewWhen(cond, val))
	}

	elseExpr, ok, err := serializeFilterExprToAST(args[len(args)-1], scanNode, scanTag, partPos, covered, timeZone)
	if err != nil || !ok {
		return nil, ok, err
	}
	return tree.NewCaseExpr(nil, whens, elseExpr), true, nil
}

func ivfComparisonOpForFunc(fnName string) (tree.ComparisonOp, bool) {
	switch fnName {
	case "=":
		return tree.EQUAL, true
	case "!=", "<>":
		return tree.NOT_EQUAL, true
	case "<":
		return tree.LESS_THAN, true
	case "<=":
		return tree.LESS_THAN_EQUAL, true
	case ">":
		return tree.GREAT_THAN, true
	case ">=":
		return tree.GREAT_THAN_EQUAL, true
	case "like":
		return tree.LIKE, true
	case "not_like":
		return tree.NOT_LIKE, true
	case "ilike":
		return tree.ILIKE, true
	case "not_ilike":
		return tree.NOT_ILIKE, true
	case "reg_match":
		return tree.REG_MATCH, true
	case "not_reg_match":
		return tree.NOT_REG_MATCH, true
	case "<=>":
		return tree.NULL_SAFE_EQUAL, true
	default:
		return tree.ComparisonOp(0), false
	}
}

func ivfBinaryOpForFunc(fnName string) (tree.BinaryOp, bool) {
	switch fnName {
	case "+":
		return tree.PLUS, true
	case "-":
		return tree.MINUS, true
	case "*":
		return tree.MULTI, true
	case "/":
		return tree.DIV, true
	case "div":
		return tree.INTEGER_DIV, true
	case "%":
		return tree.MOD, true
	case "&":
		return tree.BIT_AND, true
	case "|":
		return tree.BIT_OR, true
	case "^":
		return tree.BIT_XOR, true
	case "<<":
		return tree.LEFT_SHIFT, true
	case ">>":
		return tree.RIGHT_SHIFT, true
	default:
		return tree.BinaryOp(0), false
	}
}

func ivfUnaryOpForFunc(fnName string) (tree.UnaryOp, bool) {
	switch fnName {
	case "unary_minus":
		return tree.UNARY_MINUS, true
	case "unary_plus":
		return tree.UNARY_PLUS, true
	case "unary_tilde":
		return tree.UNARY_TILDE, true
	case "unary_mark":
		return tree.UNARY_MARK, true
	default:
		return tree.UnaryOp(0), false
	}
}

func ivfCanFormatAsFunctionName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if r == '_' || (r >= '0' && r <= '9' && i > 0) || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
			continue
		}
		return false
	}
	return true
}

// ivfFilterColumnToAST is the IVF lowering boundary. It converts the planner's
// bound ColRef coordinates to a logical column name before building the SQL
// string payload, so the payload never depends on outer scan binding positions.
func ivfFilterColumnToAST(col *plan.ColRef, scanNode *plan.Node) (tree.Expr, error) {
	if scanNode == nil || scanNode.TableDef == nil || scanNode.TableDef.Pkey == nil || len(scanNode.BindingTags) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("invalid ivf filter scan node")
	}
	colName, ok := vectorIndexColumnNameFromColRef(col, scanNode, scanNode.BindingTags[0])
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("invalid ivf filter column position")
	}

	mappedName := catalog.SystemSI_IVFFLAT_IncludeColPrefix + colName
	if len(scanNode.TableDef.Pkey.Names) == 1 && colName == scanNode.TableDef.Pkey.PkeyColName {
		mappedName = catalog.SystemSI_IVFFLAT_TblCol_Entries_pk
	}

	colExpr := tree.NewUnresolvedColName(mappedName)
	colExpr.CStrParts[0] = tree.NewCStr(ivfQuotedIdentifierOrigin(mappedName), 0)
	return colExpr, nil
}

func ivfQuotedIdentifierOrigin(name string) string {
	// The IVF filter payload deparses with quoteString, not quoteIdentifier,
	// so the CStr origin must already be a complete, escaped identifier.
	return sqlquote.Ident(name)
}

func ivfLiteralToAST(lit *plan.Literal, typ plan.Type, timeZone *time.Location) (tree.Expr, error) {
	if lit == nil || lit.Isnull {
		return tree.NewNumVal("", "", false, tree.P_null), nil
	}
	if timeZone == nil {
		timeZone = time.UTC
	}

	switch v := lit.Value.(type) {
	case *plan.Literal_I8Val:
		val := int64(int8(v.I8Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_int64), nil
	case *plan.Literal_I16Val:
		val := int64(int16(v.I16Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_int64), nil
	case *plan.Literal_I32Val:
		val := int64(v.I32Val)
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_int64), nil
	case *plan.Literal_I64Val:
		return tree.NewNumVal(v.I64Val, fmt.Sprintf("%d", v.I64Val), false, tree.P_int64), nil
	case *plan.Literal_U8Val:
		val := uint64(uint8(v.U8Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64), nil
	case *plan.Literal_U16Val:
		val := uint64(uint16(v.U16Val))
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64), nil
	case *plan.Literal_U32Val:
		val := uint64(v.U32Val)
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64), nil
	case *plan.Literal_U64Val:
		return tree.NewNumVal(v.U64Val, fmt.Sprintf("%d", v.U64Val), false, tree.P_uint64), nil
	case *plan.Literal_Fval:
		val := float64(v.Fval)
		return tree.NewNumVal(val, fmt.Sprintf("%g", val), false, tree.P_float64), nil
	case *plan.Literal_Dval:
		return tree.NewNumVal(v.Dval, fmt.Sprintf("%g", v.Dval), false, tree.P_float64), nil
	case *plan.Literal_Sval:
		return tree.NewNumVal(v.Sval, v.Sval, false, tree.P_char), nil
	case *plan.Literal_Bval:
		return tree.NewNumVal(v.Bval, "", false, tree.P_bool), nil
	case *plan.Literal_Dateval:
		str := types.Date(v.Dateval).String()
		return tree.NewNumVal(str, str, false, tree.P_char), nil
	case *plan.Literal_Timeval:
		str := types.Time(v.Timeval).String2(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_char), nil
	case *plan.Literal_Datetimeval:
		str := types.Datetime(v.Datetimeval).String2(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_char), nil
	case *plan.Literal_Timestampval:
		str := types.Timestamp(v.Timestampval).String2(timeZone, typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_char), nil
	case *plan.Literal_Decimal64Val:
		str := types.Decimal64(v.Decimal64Val.A).Format(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_decimal), nil
	case *plan.Literal_Decimal128Val:
		str := types.Decimal128{
			B0_63:   uint64(v.Decimal128Val.A),
			B64_127: uint64(v.Decimal128Val.B),
		}.Format(typ.Scale)
		return tree.NewNumVal(str, str, false, tree.P_decimal), nil
	case *plan.Literal_Jsonval:
		str := string(v.Jsonval)
		return tree.NewNumVal(str, str, false, tree.P_char), nil
	case *plan.Literal_EnumVal:
		val := uint64(v.EnumVal)
		return tree.NewNumVal(val, fmt.Sprintf("%d", val), false, tree.P_uint64), nil
	case *plan.Literal_VecVal:
		return tree.NewNumVal(v.VecVal, v.VecVal, false, tree.P_char), nil
	default:
		return nil, moerr.NewNotSupportedNoCtx("unsupported ivf filter literal")
	}
}

func ivfPlanTypeToTreeType(typ plan.Type) (*tree.T, error) {
	treeType := &tree.T{
		InternalType: tree.InternalType{
			Locale: &ivfTreeEmptyLocale,
		},
	}

	switch types.T(typ.Id) {
	case types.T_bool:
		treeType.InternalType.Family = tree.BoolFamily
		treeType.InternalType.FamilyString = "bool"
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_BOOL)
	case types.T_bit:
		treeType.InternalType.Family = tree.BitFamily
		treeType.InternalType.FamilyString = "bit"
		treeType.InternalType.DisplayWith = max(typ.Width, int32(1))
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_BIT)
	case types.T_int8:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "tinyint"
		treeType.InternalType.Width = 8
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_TINY)
	case types.T_uint8:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "tinyint"
		treeType.InternalType.Width = 8
		treeType.InternalType.Unsigned = true
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_TINY)
	case types.T_int16:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "smallint"
		treeType.InternalType.Width = 16
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_SHORT)
	case types.T_uint16:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "smallint"
		treeType.InternalType.Width = 16
		treeType.InternalType.Unsigned = true
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_SHORT)
	case types.T_int32:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "int"
		treeType.InternalType.Width = 32
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_LONG)
	case types.T_uint32:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "int"
		treeType.InternalType.Width = 32
		treeType.InternalType.Unsigned = true
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_LONG)
	case types.T_int64:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "bigint"
		treeType.InternalType.Width = 64
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_LONGLONG)
	case types.T_uint64:
		treeType.InternalType.Family = tree.IntFamily
		treeType.InternalType.FamilyString = "bigint"
		treeType.InternalType.Width = 64
		treeType.InternalType.Unsigned = true
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_LONGLONG)
	case types.T_float32:
		treeType.InternalType.Family = tree.FloatFamily
		treeType.InternalType.FamilyString = "float"
		treeType.InternalType.Width = 32
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_FLOAT)
	case types.T_float64:
		treeType.InternalType.Family = tree.FloatFamily
		treeType.InternalType.FamilyString = "double"
		treeType.InternalType.Width = 64
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_DOUBLE)
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		treeType.InternalType.Family = tree.FloatFamily
		treeType.InternalType.FamilyString = "decimal"
		treeType.InternalType.DisplayWith = max(typ.Width, int32(0))
		treeType.InternalType.Scale = max(typ.Scale, int32(0))
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_NEWDECIMAL)
	case types.T_date:
		treeType.InternalType.Family = tree.DateFamily
		treeType.InternalType.FamilyString = "date"
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_DATE)
	case types.T_time:
		treeType.InternalType.Family = tree.TimeFamily
		treeType.InternalType.FamilyString = "time"
		treeType.InternalType.DisplayWith = max(typ.Scale, int32(0))
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_TIME)
	case types.T_datetime:
		treeType.InternalType.Family = tree.TimestampFamily
		treeType.InternalType.FamilyString = "datetime"
		treeType.InternalType.DisplayWith = max(typ.Scale, int32(0))
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_DATETIME)
	case types.T_timestamp:
		treeType.InternalType.Family = tree.TimestampFamily
		treeType.InternalType.FamilyString = "timestamp"
		treeType.InternalType.DisplayWith = max(typ.Scale, int32(0))
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_TIMESTAMP)
	case types.T_char:
		treeType.InternalType.Family = tree.StringFamily
		treeType.InternalType.FamilyString = "char"
		treeType.InternalType.DisplayWith = ivfStringTypeDisplayWidth(typ.Width)
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_STRING)
	case types.T_varchar:
		treeType.InternalType.Family = tree.StringFamily
		treeType.InternalType.FamilyString = "varchar"
		treeType.InternalType.DisplayWith = ivfStringTypeDisplayWidth(typ.Width)
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_VARCHAR)
	case types.T_binary:
		treeType.InternalType.Family = tree.StringFamily
		treeType.InternalType.FamilyString = "binary"
		treeType.InternalType.Binary = true
		treeType.InternalType.DisplayWith = ivfStringTypeDisplayWidth(typ.Width)
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_VARCHAR)
	case types.T_varbinary:
		treeType.InternalType.Family = tree.StringFamily
		treeType.InternalType.FamilyString = "varbinary"
		treeType.InternalType.Binary = true
		treeType.InternalType.DisplayWith = ivfStringTypeDisplayWidth(typ.Width)
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_VARCHAR)
	case types.T_text:
		treeType.InternalType.Family = tree.BlobFamily
		treeType.InternalType.FamilyString = "text"
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_TEXT)
	case types.T_blob:
		treeType.InternalType.Family = tree.BlobFamily
		treeType.InternalType.FamilyString = "blob"
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_BLOB)
	case types.T_json:
		treeType.InternalType.Family = tree.JsonFamily
		treeType.InternalType.FamilyString = "json"
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_JSON)
	case types.T_uuid:
		treeType.InternalType.Family = tree.UuidFamily
		treeType.InternalType.FamilyString = "uuid"
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_UUID)
	case types.T_enum:
		treeType.InternalType.Family = tree.EnumFamily
		treeType.InternalType.FamilyString = "enum"
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_ENUM)
		members, err := types.DecodeEnumMembers(typ.Enumvalues, typ.EnumEncoding)
		if err != nil {
			return nil, err
		}
		treeType.InternalType.EnumValues = members
	case types.T_array_float32:
		treeType.InternalType.Family = tree.ArrayFamily
		treeType.InternalType.FamilyString = "vecf32"
		treeType.InternalType.DisplayWith = ivfStringTypeDisplayWidth(typ.Width)
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_VARCHAR)
	case types.T_array_float64:
		treeType.InternalType.Family = tree.ArrayFamily
		treeType.InternalType.FamilyString = "vecf64"
		treeType.InternalType.DisplayWith = ivfStringTypeDisplayWidth(typ.Width)
		treeType.InternalType.Oid = uint32(defines.MYSQL_TYPE_VARCHAR)
	default:
		return nil, moerr.NewNotSupportedNoCtxf("unsupported ivf filter cast target type %s", types.T(typ.Id).String())
	}

	return treeType, nil
}

func ivfStringTypeDisplayWidth(width int32) int32 {
	if width > 0 {
		return width
	}
	return -1
}

func buildIvfScanToTableFuncMap(tableFuncTag int32, tableFuncIncludeColumns []string, scanNode *plan.Node) map[[2]int32]*plan.Expr {
	if scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) == 0 {
		return nil
	}

	scanTag := scanNode.BindingTags[0]
	projMap := make(map[[2]int32]*plan.Expr, len(tableFuncIncludeColumns)+1)
	if scanNode.TableDef.Pkey != nil && len(scanNode.TableDef.Pkey.Names) == 1 {
		pkPos := scanNode.TableDef.Name2ColIndex[scanNode.TableDef.Pkey.PkeyColName]
		projMap[[2]int32{scanTag, pkPos}] = &plan.Expr{
			Typ: scanNode.TableDef.Cols[pkPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tableFuncTag,
					ColPos: 0,
					Name:   "pkid",
				},
			},
		}
	}

	for i, colName := range tableFuncIncludeColumns {
		colPos, ok := scanNode.TableDef.Name2ColIndex[colName]
		if !ok {
			continue
		}
		projMap[[2]int32{scanTag, colPos}] = &plan.Expr{
			Typ: scanNode.TableDef.Cols[colPos].Typ,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tableFuncTag,
					ColPos: int32(2 + i),
					Name:   catalog.SystemSI_IVFFLAT_IncludeColPrefix + colName,
				},
			},
		}
	}
	return projMap
}

func firstIvfSearchRoundLimit(limit *plan.Expr, hasFilterPressure bool) uint64 {
	if limit == nil || limit.GetLit() == nil {
		return 0
	}

	originalLimit := limit.GetLit().GetU64Val()
	if !hasFilterPressure {
		return originalLimit
	}

	overFetchFactor := calculateFilteredPostModeOverFetchFactor(originalLimit)
	return max(uint64(float64(originalLimit)*overFetchFactor), originalLimit+10)
}

func ensureIvfIncludeSearchRoundLimitAtLeastK(searchRoundLimit uint64, outerResultNeed *plan.Expr) uint64 {
	if outerResultNeed == nil || outerResultNeed.GetLit() == nil {
		return searchRoundLimit
	}
	if k := outerResultNeed.GetLit().GetU64Val(); searchRoundLimit < k {
		return k
	}
	return searchRoundLimit
}

func (builder *QueryBuilder) prepareIvfIndexContext(vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex) (*ivfIndexContext, error) {
	if vecCtx == nil || multiTableIndex == nil {
		return nil, nil
	}
	if vecCtx.distFnExpr == nil {
		return nil, nil
	}
	if builder.ivfInputIsPaged(vecCtx) {
		return nil, nil
	}
	// ivf_search reads index metadata, centroids and entries in the statement
	// transaction. A historical table scan must rank the vectors at its own timestamp.
	if vecCtx.rankOption == nil && IsSnapshotValid(vecCtx.scanNode.GetScanSnapshot()) {
		return nil, nil
	}

	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode == "force" {
		return nil, nil
	}

	rewriteAllowed, err := builder.validateVectorIndexSortRewrite(vecCtx)
	if err != nil || !rewriteAllowed {
		return nil, err
	}

	// Check if vector pre-filter pushdown should be enabled by default
	// This session variable changes the default vector search behavior
	var enableVectorPrefilterByDefault bool
	if val, err := builder.compCtx.ResolveVariable("enable_vector_prefilter_by_default", true, false); err == nil && val != nil {
		if v, ok := val.(int8); ok && v == 1 {
			enableVectorPrefilterByDefault = true
		}
	}

	var enableVectorAutoModeByDefault bool
	if val, err := builder.compCtx.ResolveVariable("enable_vector_auto_mode_by_default", true, false); err == nil && val != nil {
		if v, ok := val.(int8); ok && v == 1 {
			enableVectorAutoModeByDefault = true
		}
	}

	// Resolve vector search mode
	mode, isAutoMode, shouldDisableIndex := builder.resolveVectorSearchMode(
		vecCtx,
		enableVectorPrefilterByDefault,
		enableVectorAutoModeByDefault,
	)

	// If index should be disabled (force mode), return nil
	if shouldDisableIndex {
		return nil, nil
	}

	// Log auto mode activation
	if isAutoMode {
		logutil.Debugf("Vector search auto mode enabled, initial strategy: %s", mode)
	}

	metaDef := multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Metadata]
	idxDef := multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Centroids]
	entriesDef := multiTableIndex.IndexDefs[catalog.SystemSI_IVFFLAT_TblType_Entries]
	if metaDef == nil || idxDef == nil || entriesDef == nil {
		return nil, nil
	}

	opTypeAst, err := sonic.Get([]byte(metaDef.IndexAlgoParams), catalog.IndexAlgoParamOpType)
	if err != nil {
		return nil, nil
	}
	opType, err := opTypeAst.StrictString()
	if err != nil {
		return nil, nil
	}

	// Get total lists for nprobe boundary handling
	var totalLists int64 = -1
	if listsAst, err2 := sonic.Get([]byte(metaDef.IndexAlgoParams), catalog.IndexAlgoParamLists); err2 == nil {
		if lists, err3 := listsAst.Int64(); err3 == nil {
			totalLists = lists
		}
	}

	origFuncName := vecCtx.distFnExpr.Func.ObjName
	if opType != metric.DistFuncOpTypes[origFuncName] {
		return nil, nil
	}

	if len(idxDef.Parts) == 0 {
		return nil, nil
	}
	scanNode := vecCtx.scanNode
	if scanNode == nil || scanNode.TableDef == nil || len(scanNode.BindingTags) != 1 || len(vecCtx.distFnExpr.Args) != 2 {
		return nil, nil
	}
	partPos, ok := scanNode.TableDef.Name2ColIndex[idxDef.Parts[0]]
	if !ok || partPos < 0 || int(partPos) >= len(scanNode.TableDef.Cols) || scanNode.TableDef.Cols[partPos] == nil {
		return nil, nil
	}
	scanTag := scanNode.BindingTags[0]
	partType := scanNode.TableDef.Cols[partPos].Typ
	ordinarySort := vecCtx.rankOption == nil
	// Stored NULL vectors are not ANN candidates. Only relax the old
	// restriction for a literal probe against the current source snapshot.
	nullableSource := ordinarySort && !partType.NotNullable && !filterListHasIsNotNullOnCol(scanNode.FilterList, scanTag, partPos)
	if nullableSource && (isAutoMode || vecCtx.vecArgExpr != nil || IsSnapshotValid(scanNode.ScanSnapshot) || !ivfCanReadSourceByName(scanNode)) {
		return nil, nil
	}
	if ordinarySort && vecCtx.vecArgExpr == nil && slices.ContainsFunc(vecCtx.distFnExpr.Args, vectorProbeHasRuntimeLiteral) {
		return nil, nil
	}

	// Matching folds and retypes the probe. The relational expression is still
	// needed if this index is declined, including during the applicability check.
	distFn := &plan.Function{Func: vecCtx.distFnExpr.Func, Args: DeepCopyExprList(vecCtx.distFnExpr.Args)}
	var keyArg, vecLitArg *plan.Expr
	var found bool
	if vecCtx.vecArgExpr != nil {
		keyArg, vecLitArg, found = builder.getArgsFromDistFnForJoin(distFn, partPos, scanTag)
	} else {
		keyArg, vecLitArg, found = builder.getArgsFromDistFn(distFn, partPos)
	}
	if !found || !exprIsCol(keyArg, scanTag, partPos) {
		return nil, nil
	}
	if ordinarySort && vecCtx.vecArgExpr == nil {
		// A NULL probe gives every row a NULL SQL distance. Parameters and
		// runtime-sourced literals can change between executions of a cached plan.
		lit := vecLitArg.GetLit()
		if lit == nil || lit.Isnull || lit.Src != nil {
			return nil, nil
		}
		// The reader checks width even on an empty or all-NULL source, where
		// the relational expression need not evaluate a distance at all.
		if nullableSource {
			t := types.T(partType.Id)
			if !t.IsArrayRelate() || partType.Width <= 0 || len(lit.GetVecVal()) != int(partType.Width)*t.ToType().GetArrayElementSize() {
				return nil, nil
			}
		}
	}

	nThread, err := builder.compCtx.ResolveVariable("ivf_threads_search", true, false)
	if err != nil {
		return nil, err
	}

	nProbe, err := builder.resolveVectorNprobe(vecCtx.rankOption, 5)
	if err != nil {
		return nil, err
	}

	// Dynamically amplify nprobe for auto mode.
	// Only applied if mode is "post" (pushdown disabled) and totalLists is available
	if isAutoMode && mode == "post" && totalLists > 0 {
		oldNProbe := nProbe
		nProbe = builder.calculateAdaptiveNprobe(
			nProbe,
			vecCtx.scanNode.Stats,
			totalLists,
		)
		if nProbe != oldNProbe {
			logutil.Debugf("Auto mode: adjusted nprobe from %d to %d (selectivity: %.4f)",
				oldNProbe, nProbe, vecCtx.scanNode.Stats.Selectivity)
		}
	}

	pkPos := vecCtx.scanNode.TableDef.Name2ColIndex[vecCtx.scanNode.TableDef.Pkey.PkeyColName]
	pkType := vecCtx.scanNode.TableDef.Cols[pkPos].Typ

	ivf := &ivfIndexContext{
		vecCtx:          vecCtx,
		metaDef:         metaDef,
		idxDef:          idxDef,
		entriesDef:      entriesDef,
		vecLitArg:       vecLitArg,
		origFuncName:    origFuncName,
		partPos:         partPos,
		partType:        partType,
		pkPos:           pkPos,
		pkType:          pkType,
		params:          idxDef.IndexAlgoParams,
		nThread:         nThread.(int64),
		nProbe:          nProbe,
		totalLists:      totalLists,
		pushdownEnabled: (mode == "pre"),

		// Auto mode fields.
		isAutoMode:      isAutoMode,
		initialStrategy: mode,
	}
	if nullableSource {
		// Fetching an IVF candidate by SQL equality cannot distinguish signed zeros.
		if types.T(pkType.Id).IsFloat() {
			return nil, nil
		}
		// A lossy index score is a ranking key, not the SQL distance on the
		// business row. Only expose a score we can convert to the source value.
		if projectsIvfOrderScore(vecCtx.projNode, vecCtx.childNode, vecCtx.orderExpr) {
			async, err := catalog.IndexParamAsync(metaDef.IndexAlgoParams)
			if err != nil || !ivfUsesSourceF32L2(ivf, async) {
				return nil, err
			}
		}
	}
	if types.T(partType.Id) == types.T_array_float64 && projectsIvfOrderScore(vecCtx.projNode, vecCtx.childNode, vecCtx.orderExpr) &&
		!localProtocolAtLeast(builder.compCtx.GetProcess().GetService(), defines.MORPCVersion13) {
		// Older workers cannot evaluate the checked projection overload.
		return nil, nil
	}
	if ordinarySort && types.T(partType.Id) == types.T_array_float64 && len(scanNode.FilterList) > 0 {
		if _, bounds := builder.getDistRangeFromFilters(scanNode.FilterList, partPos, origFuncName, vecLitArg); bounds != nil {
			// The entries SQL evaluates the original distance predicate before
			// LIMIT. Lossy or stale entries need the source comparison; decline
			// here so that any selective scalar index is still available.
			async, err := catalog.IndexParamAsync(metaDef.IndexAlgoParams)
			if err != nil || !ivfUsesSourcePrecision(ivf, async, types.T_array_float64) {
				return nil, err
			}
		}
	}
	return ivf, nil
}

// Replacing a paged input with an index over the entire table changes which
// rows the outer sort can see. Pagination on the sort itself is fine.
func (builder *QueryBuilder) ivfInputIsPaged(vec *vectorSortContext) bool {
	// The explicit outer rank window can be carried by the scan itself.
	// When the sort owns a LIMIT, any page below it is a separate input.
	scanOwnsRank := vec.sortNode.GetLimit() == nil && vec.rankOption != nil && vec.scanNode.GetRankOption() == vec.rankOption
	if !scanOwnsRank && (vec.scanNode.GetLimit() != nil || vec.scanNode.GetOffset() != nil) {
		return true
	}
	for n := vec.sortNode; len(n.GetChildren()) == 1; {
		n = builder.qry.Nodes[n.Children[0]]
		if n == vec.scanNode {
			break // checked above, including for a scan below a join
		}
		if n.Limit != nil || n.Offset != nil {
			return true
		}
		// A scalar probe provider has its own, independent pagination.
		if n.NodeType != plan.Node_PROJECT {
			break
		}
	}
	return false
}

// coveredIvfL2Domain recognizes a secondary-index equality that can supply
// the entire scalar PK domain without fetching the vector column. The entries
// search will apply the same L2 bound before ranking. The outer fetch still
// retains the original predicates.
func coveredIvfL2Domain(ivf *ivfIndexContext, scalar []*plan.Expr, bounds *plan.DistRange, async bool) bool {
	ctx := ivf.vecCtx
	scan := ctx.scanNode
	// Entries SQL uses the statement transaction. A source scan with its own
	// snapshot must qualify the PKs at that snapshot before ranking.
	if IsSnapshotValid(scan.ScanSnapshot) {
		return false
	}
	// A GPU build can change the distance reduction based on the batch size.
	if bounds == nil || bounds.UpperBoundType == plan.BoundType_UNBOUNDED ||
		bounds.LowerBoundType != plan.BoundType_UNBOUNDED || async || gpumode.GpuMode ||
		ctx.rankOption.GetMode() != "pre" || ctx.hasMembership || ctx.vecArgExpr != nil ||
		ivf.origFuncName != metric.DistFn_L2Distance || !types.T(ivf.pkType.Id).IsInteger() ||
		types.T(ivf.partType.Id) != types.T_array_float32 || len(ctx.sortNode.OrderBy) != 1 ||
		len(scan.FilterList) != 2 || len(scalar) != 1 {
		return false
	}
	// Scalar bounds and both probes must be fixed for the lifetime of the plan.
	upper, ok := plan.GetLiteralFloat64(bounds.UpperBound)
	if !ok || math.IsNaN(upper) || math.IsInf(upper, 0) ||
		slices.ContainsFunc(ctx.distFnExpr.Args, vectorProbeHasRuntimeLiteral) ||
		bounds.UpperBound.GetLit().GetSrc() != nil || ivf.vecLitArg.GetLit().GetSrc() != nil {
		return false
	}
	for _, pred := range scan.FilterList {
		if pred == scalar[0] {
			continue
		}
		// getDistRangeFromFilters already matched the function, vector literal
		// and column position. Also require the same scan binding and a fixed RHS.
		distance := pred.GetF().Args[0].GetF()
		if !exprIsCol(distance.Args[0], scan.BindingTags[0], ivf.partPos) || distance.Args[1].GetLit().GetSrc() != nil {
			return false
		}
	}
	if name, explicit := ivfEntryQuantization(ivf.params); explicit && !strings.EqualFold(name, metric.Quantization_F32_Str) {
		return false
	}
	eq := scalar[0].GetF()
	if eq.GetFunc().GetObjName() != "=" || len(eq.Args) != 2 {
		return false
	}
	col, lit := eq.Args[0].GetCol(), eq.Args[1].GetLit()
	if col == nil || col.RelPos != scan.BindingTags[0] || lit == nil || lit.Isnull ||
		col.ColPos < 0 || int(col.ColPos) >= len(scan.TableDef.Cols) {
		return false
	}
	name := scan.TableDef.Cols[col.ColPos].Name
	return slices.ContainsFunc(scan.TableDef.Indexes, func(idx *plan.IndexDef) bool {
		return idx.GetTableExist() && catalog.IsRegularIndexAlgo(idx.IndexAlgo) && !catalog.IsRTreeIndexAlgo(idx.IndexAlgo) &&
			len(idx.Parts) > 0 && idx.Parts[0] == name
	})
}

// IVF opens its internal tables by name in the current account.
func ivfCanReadSourceByName(scan *plan.Node) bool {
	ref := scan.ObjRef
	return ref != nil && ref.SchemaName != "" && ref.SubscriptionName == "" && ref.PubInfo == nil &&
		!IsSnapshotValid(ref.Snapshot) && !scan.TableDef.IsTemporary
}

// coveredIvfScalar describes a source equality that the entries query can
// repeat in the statement transaction without changing its comparison.
func coveredIvfScalar(scan *plan.Node, equality *plan.Expr) *vectorindex.CoveredScalar {
	if !ivfCanReadSourceByName(scan) {
		return nil
	}
	args := equality.GetF().Args // coveredIvfL2Domain validated column = literal.
	column := scan.TableDef.Cols[args[0].GetCol().ColPos]
	lit := args[1].GetLit()
	if lit.Src != nil || lit.IsBin {
		return nil
	}
	colType, rhsType := types.T(column.Typ.Id), types.T(args[1].Typ.Id)
	value, ok := filterLiteralToJSONValue(lit, true)
	if !ok {
		return nil
	}
	switch value := value.(type) {
	case int64, uint64:
		if !colType.IsInteger() || colType != rhsType {
			return nil
		}
	case string:
		if (colType != types.T_char && colType != types.T_varchar) ||
			(rhsType != types.T_char && rhsType != types.T_varchar) || len(value) > types.MaxStringSize || !utf8.ValidString(value) {
			return nil
		}
	default:
		return nil
	}
	return &vectorindex.CoveredScalar{Column: column.Name, Type: column.Typ.Id, Value: fmt.Sprint(value)}
}

// coveredIvfL2Producer can eliminate a vector backfill from a regular-index
// access selected for the complete source predicate. A single source scan
// already qualifies its rows without constructing a separate scalar PK set.
func (builder *QueryBuilder) coveredIvfL2Producer(accessID int32, source *plan.Node, scalar *plan.Expr, ivf *ivfIndexContext) int32 {
	join := builder.qry.Nodes[accessID]
	if join.NodeType != plan.Node_JOIN || join.JoinType != plan.Node_INDEX ||
		len(join.Children) != 2 || join.Children[0] != source.NodeId {
		return -1
	}
	index := builder.qry.Nodes[join.Children[1]]
	if index.NodeType != plan.Node_TABLE_SCAN || !index.IndexScanInfo.IsIndexScan ||
		!worthIvfL2Backfill(index.Stats, ivf.partType.Width, types.T(ivf.pkType.Id)) {
		return -1
	}
	column := source.TableDef.Cols[scalar.GetF().Args[0].GetCol().ColPos].Name
	for _, def := range source.TableDef.Indexes {
		if def.IndexTableName != index.IndexScanInfo.IndexTableName || len(def.Parts) == 0 ||
			catalog.ResolveAlias(def.Parts[0]) != column || (def.Unique && len(def.Parts) == 1) {
			continue
		}
		// The index access may return a superset (e.g. encoded prefix
		// comparisons). Only a complete mapped scalar can qualify its PK.
		predicate := DeepCopyExpr(scalar)
		replaceColRefTag(predicate, ivf.vecCtx.scanNode.BindingTags[0], source.BindingTags[0])
		columns, err := builder.regularIndexColumnMap(def, source, index.BindingTags[0], index.TableDef)
		if err != nil || !exprUsesOnlyMappedCols(predicate, columns) {
			return -1
		}
		if needsIndexOnlyResidualLeadingFilters(def, []*plan.Expr{predicate}, []int32{0}) {
			residual := replaceColumnsForExpr(predicate, columns)
			residual.Selectivity = 1
			index.FilterList = append(index.FilterList, residual)
		}
		return index.NodeId
	}
	return -1
}

func worthIvfL2Backfill(index *plan.Stats, dimensions int32, pk types.T) bool {
	if !hasKnownScanCardinality(index) || index.TableCnt <= keycodec.SmallMembershipKeyRows ||
		dimensions <= 0 || !(index.Outcnt > 0 && index.Outcnt <= index.TableCnt) {
		return false
	}
	// Average equality estimates miss hot keys. A selected backfill can
	// decode a whole vector block even for a point estimate. Prefer covering
	// if that block alone can exceed the existing PRE frame budget.
	vectorBytes := float64(dimensions) * float64(types.T_float32.FixedLength())
	if min(index.TableCnt, objectio.BlockMaxRows)*vectorBytes > keycodec.MembershipKeyChunkBytes {
		return true
	}
	// At narrower widths, compare a conservative full pass over the entries'
	// fixed key and vector slots before replacing the estimated backfill.
	backfillBytes := index.Outcnt * vectorBytes
	entrySlots := index.TableCnt * float64(pk.FixedLength()+types.VarlenaSize)
	return backfillBytes > entrySlots
}

// Use the native PK equality for hash lookup and runtime block pruning. SQL
// equality treats +0 and -0 alike, but they can identify distinct stored rows.
// Compare the packed keys on those matches before applying the result window.
func (builder *QueryBuilder) ivfPkJoinConditions(left, right *Expr, buildMembership bool) ([]*Expr, error) {
	ctx := builder.GetContext()
	match, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{left, right})
	if err != nil {
		return nil, err
	}
	if !types.T(left.Typ.Id).IsFloat() {
		return []*Expr{match}, nil
	}
	lkey, err := BindFuncExprImplByPlanExpr(ctx, function.SerialFunctionName, []*Expr{DeepCopyExpr(left)})
	if err != nil {
		return nil, err
	}
	rkey, err := BindFuncExprImplByPlanExpr(ctx, function.SerialFunctionName, []*Expr{DeepCopyExpr(right)})
	if err != nil {
		return nil, err
	}
	// A fetch needs one typed hash key for runtime pruning, followed by a
	// residual identity check. A membership producer must also group by the
	// packed key so that it publishes both signs in its typed slot zero.
	op := "<=>"
	if buildMembership {
		op = "="
	}
	sameKey, err := BindFuncExprImplByPlanExpr(ctx, op, []*Expr{lkey, rkey})
	if err != nil {
		return nil, err
	}
	return []*Expr{match, sameKey}, nil
}

// isIvfLiteralPKRange identifies a VARCHAR PK BETWEEN that can qualify the
// source keys as well as the entries. Its endpoints must be fixed literals.
func isIvfLiteralPKRange(expr *plan.Expr, tag, pkPos int32) bool {
	fn := expr.GetF()
	if fn.GetFunc().GetObjName() != "between" || len(fn.GetArgs()) != 3 {
		return false
	}
	if !exprIsCol(fn.Args[0], tag, pkPos) {
		return false
	}
	for _, bound := range fn.Args[1:] {
		// Binding BETWEEN can cast a string literal to the PK's width.
		if cast := bound.GetF(); cast != nil {
			if cast.GetFunc().GetObjName() != "cast" || len(cast.Args) != 2 ||
				types.T(bound.Typ.Id) != types.T_varchar || cast.Args[1].GetT() == nil {
				return false
			}
			bound = cast.Args[0]
		}
		lit := bound.GetLit()
		if _, ok := lit.GetValue().(*plan.Literal_Sval); !ok || lit.Isnull || lit.Src != nil {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) applyIndicesForSortUsingIvfflat(nodeID int32, vecCtx *vectorSortContext, multiTableIndex *MultiTableIndex, colRefCnt map[[2]int32]int, idxColMap map[[2]int32]*plan.Expr) (int32, error) {

	if !hasCompleteVectorPagination(vecCtx) || vecCtx.sortNode == nil || vecCtx.scanNode == nil {
		return nodeID, nil
	}

	ctx := builder.ctxByNode[nodeID]
	projNode := vecCtx.projNode
	sortNode := vecCtx.sortNode
	scanNode := vecCtx.scanNode
	childNode := vecCtx.childNode
	orderExpr := vecCtx.orderExpr
	limit := vecCtx.limit

	ivfCtx, err := builder.prepareIvfIndexContext(vecCtx, multiTableIndex)
	if err != nil || ivfCtx == nil {
		return nodeID, err
	}

	ordinaryOrder := vecCtx.rankOption == nil
	keepRangePredicate := vecCtx.hasMembership || ivfCtx.pushdownEnabled ||
		(vecCtx.rankOption != nil && vecCtx.rankOption.Mode == "include")
	filtersWithoutRange, distRange := builder.getDistRangeFromFilters(scanNode.FilterList, ivfCtx.partPos, ivfCtx.origFuncName, ivfCtx.vecLitArg)
	asyncIndex, err := catalog.IndexParamAsync(ivfCtx.metaDef.IndexAlgoParams)
	if err != nil {
		return nodeID, err
	}
	includeColumns, err := getVectorIndexIncludedColumns(multiTableIndex)
	if err != nil {
		return 0, err
	}
	newFilterList := filtersWithoutRange
	if keepRangePredicate && distRange != nil {
		newFilterList = scanNode.FilterList
	}
	includeAwareColumns := includeColumns
	if vecCtx.rankOption != nil {
		switch vecCtx.rankOption.Mode {
		case "", "include", "auto":
		default:
			includeAwareColumns = nil
		}
	}
	projectedCols, requiredCols := collectIvfColumns(projNode, childNode, scanNode, orderExpr, ivfCtx.partPos)
	timeZone := time.UTC
	if proc := builder.compCtx.GetProcess(); proc != nil && proc.GetSessionInfo() != nil && proc.GetSessionInfo().TimeZone != nil {
		timeZone = proc.GetSessionInfo().TimeZone
	}
	pushdownFilterSQL, serializedPushdownFilters, remainingFilters, err := serializeFiltersToSQL(newFilterList, scanNode, includeAwareColumns, ivfCtx.partPos, timeZone)
	if err != nil {
		return nodeID, err
	}
	// Covered L2 takes scalar keys from the producer. A filter already
	// serialized for entries (e.g. a PK equality) uses the regular PRE path.
	var coveredBounds *plan.DistRange
	var coveredScalar *vectorindex.CoveredScalar
	// Explicit PRE uses scalar membership even when the index stores INCLUDE
	// columns. Only an actual INCLUDE projection would need a payload from
	// the entries search, which covered L2 does not return.
	if pushdownFilterSQL == "" && len(includeAwareColumns) == 0 && coveredIvfL2Domain(ivfCtx, filtersWithoutRange, distRange, asyncIndex) {
		coveredBounds = distRange
		coveredScalar = coveredIvfScalar(scanNode, filtersWithoutRange[0])
	}
	// The explicit PRE producer below copies remainingFilters before ranking.
	// If it enforces the complete source range, the reader must not round it again.
	requireCoveredL2 := false
	var scorePredicate *plan.Expr
	if builder.ivfPreSourceOwnsL2Range(ivfCtx, remainingFilters, distRange, asyncIndex) {
		// PRE matches floating keys by numeric equality and reads current IVF
		// entries. Keep the source sort when either can change row identity.
		if types.T(ivfCtx.pkType.Id).IsFloat() || IsSnapshotValid(scanNode.ScanSnapshot) {
			return nodeID, nil
		}
		// A projected ORDER BY slot is rewritten to the IVF score below. For
		// VECF32 its square root can differ from the SQL L2 used by WHERE.
		requireCoveredL2 = childNode != nil
		window := fixedIvfL2Window(vecCtx)
		if requireCoveredL2 && window > 0 && len(includeColumns) == 0 && pushdownFilterSQL == "" {
			if scalars := ivfPreL2ScalarDomain(ivfCtx, filtersWithoutRange); len(scalars) != 0 {
				scorePredicate = ivfL2UpperPredicate(ivfCtx, filtersWithoutRange, distRange, asyncIndex)
				if scorePredicate != nil {
					remainingFilters = scalars
					requireCoveredL2 = false
				}
			}
		}
		// Keep the same scalar membership and probe set across pages. For
		// larger windows the entries reader also checks the SQL L2 upper
		// bound before its per-chunk LIMIT. Never repeat a source-side bound.
		if scorePredicate == nil || window <= maxIvfL2UnfilteredCandidates {
			distRange = nil
		}
	} else if distRange != nil {
		// An exact WHERE bound needs the current source vector in its original precision.
		// A quantized or asynchronously maintained entry can straddle that bound.
		_, explicitQuantization := ivfEntryQuantization(ivfCtx.params)
		requireCoveredL2 = asyncIndex || explicitQuantization
		// Ordinary filtered searches already using IVF can keep the entries
		// reader's Top-K when their only distance predicate is an upper bound.
		// Keep the original plan choice for ordinary queries on explicit encodings.
		ordinaryPost := ordinaryOrder && !ivfCtx.pushdownEnabled && !ivfCtx.isAutoMode &&
			!requireCoveredL2 && len(remainingFilters) > 0
		explicitPost := vecCtx.rankOption.GetMode() == "post" ||
			(vecCtx.rankOption != nil && vecCtx.rankOption.GetMode() == "" &&
				!ivfCtx.pushdownEnabled && !ivfCtx.isAutoMode)
		if len(includeAwareColumns) == 0 && (ordinaryPost || explicitPost) && smallIvfL2Budget(ivfCtx, remainingFilters) {
			scorePredicate = ivfL2UpperPredicate(ivfCtx, filtersWithoutRange, distRange, asyncIndex)
			if scorePredicate != nil {
				distRange = nil
				requireCoveredL2 = false
			}
		}
	}
	// An explicit PRE with matching source-precision entries can apply the
	// bound in the selected lists and project the SQL F32 distance. Decline
	// unless the scalar-only index producer below is actually selected.
	if requireCoveredL2 && (coveredScalar == nil || !ivfUsesSourceF32L2(ivfCtx, asyncIndex)) {
		return nodeID, nil
	}
	if coveredBounds != nil {
		// Covered entries search applies the original L2 range before ranking.
		distRange = nil
	}
	// Multi-round search may stop on a candidate count only when ivf_search has
	// observed every filter. Keep residual predicates on the exact membership
	// pre-filter path and use the legacy single-round IVF search.
	includeModeFallbackToPre := vecCtx.rankOption != nil && vecCtx.rankOption.Mode == "include" && len(remainingFilters) > 0
	usePreFilter := ivfCtx.pushdownEnabled || includeModeFallbackToPre
	// Bound parameters and folded IN lists need not have a lossless SQL
	// representation in the entries scan. For ordinary INCLUDE searches use
	// the typed PK domain before Top-K, not a fixed over-fetch followed by WHERE.
	if ordinaryOrder && !ivfCtx.isAutoMode && len(includeColumns) != 0 && len(remainingFilters) != 0 {
		businessFilters, _ := removeIvfCandidateImpliedNotNullFilter(remainingFilters, scanNode.BindingTags[0], ivfCtx.partPos)
		if !usePreFilter && len(businessFilters) != 0 && types.T(ivfCtx.pkType.Id).IsFloat() {
			// A SQL-equality PK join can equate distinct stored +0/-0 keys.
			return nodeID, nil
		}
		usePreFilter = usePreFilter || len(businessFilters) != 0
	}
	pushdownEnabled := vecCtx.hasMembership || (usePreFilter && len(remainingFilters) > 0)
	if pushdownEnabled &&
		types.T(ivfCtx.pkType.Id).IsInteger() &&
		!localProtocolEnablesSortedMembershipFilter(
			builder.compCtx.GetProcess().GetService()) {
		// The exact pre-filter payload can use TagSorted64. During a rolling
		// upgrade an older remote reader cannot decode that tag, so retain the
		// original relational plan until the deployment-wide protocol gate rises.
		return nodeID, nil
	}
	preL2 := pushdownEnabled && vecCtx.rankOption.GetMode() == "pre" && ivfUsesSourceF32L2(ivfCtx, asyncIndex)
	// Rank on the source for snapshots and conditional probes. Keep the probe
	// inside its guard and omit NULL distances before pagination, regardless
	// of whether the SELECT list includes the score.
	if IsSnapshotValid(scanNode.ScanSnapshot) || (preL2 && slices.ContainsFunc(remainingFilters, func(filter *plan.Expr) bool {
		return guardedIvfL2(filter, false)
	})) {
		nonNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*plan.Expr{DeepCopyExpr(orderExpr)})
		if err != nil {
			return nodeID, err
		}
		// The source snapshot gives the complete result. An empty AUTO search
		// would otherwise replay the same exact ranking in PRE mode.
		if vecCtx.rankOption.GetMode() == "auto" {
			vecCtx.rankOption.Mode = "force"
		}
		builder.stabilizeExactVectorSort(vecCtx)
		exactSort := DeepCopyNode(sortNode)
		exactSort.Children[0] = builder.appendNode(&plan.Node{
			NodeType: plan.Node_FILTER, Children: []int32{sortNode.Children[0]}, FilterList: []*plan.Expr{nonNull},
		}, ctx)
		if sortNode.Limit == nil {
			// The pagination owner may be the scan or the projection. Move its
			// window above the NULL check and apply OFFSET exactly once.
			if scanNode.Limit != nil {
				scanNode.Limit, scanNode.Offset = nil, nil
			} else {
				projNode.Limit, projNode.Offset = nil, nil
			}
			exactSort.Limit, exactSort.Offset = vectorResultPagination(vecCtx)
		}
		projNode.Children[0] = builder.appendNode(exactSort, ctx)
		return nodeID, nil
	}
	canIndexOnly := !vecCtx.hasMembership &&
		canDoIndexOnlyScan(requiredCols, scanNode.TableDef, includeAwareColumns) && len(remainingFilters) == 0
	var preScoreMatch *plan.Expr
	projectsScore := scorePredicate == nil && projectsIvfOrderScore(projNode, childNode, orderExpr)
	if preL2 && projectsScore {
		preScoreMatch, err = builder.ivfPreScoreMatch(ivfCtx, remainingFilters)
		if err != nil {
			return nodeID, err
		}
	}
	// Persist the inferred auto mode back to the plan nodes so downstream
	// adaptive-vector-search checks see the same mode consistently.
	if ivfCtx.isAutoMode && (vecCtx.rankOption == nil || vecCtx.rankOption.Mode == "") {
		if vecCtx.rankOption == nil {
			vecCtx.rankOption = &plan.RankOption{}
		}
		vecCtx.rankOption.Mode = "auto"

		// Sync back to nodes
		if sortNode.RankOption == nil {
			sortNode.RankOption = vecCtx.rankOption
		}
		if scanNode.RankOption == nil {
			scanNode.RankOption = vecCtx.rankOption
		}
		if projNode.RankOption == nil {
			projNode.RankOption = vecCtx.rankOption
		}
	}

	tableFuncIncludeColumns := make([]string, 0, len(includeAwareColumns))
	if canIndexOnly {
		for _, col := range includeAwareColumns {
			if _, ok := projectedCols[col]; ok {
				tableFuncIncludeColumns = append(tableFuncIncludeColumns, col)
			}
		}
	}

	includeColumnTypes := make([]int32, 0, len(includeColumns))
	for _, colName := range includeColumns {
		colIdx, ok := scanNode.TableDef.Name2ColIndex[colName]
		if !ok {
			continue
		}
		includeColumnTypes = append(includeColumnTypes, scanNode.TableDef.Cols[colIdx].Typ.Id)
	}

	tblCfg := vectorindex.IndexTableConfig{
		DbName:             scanNode.ObjRef.SchemaName,
		SrcTable:           scanNode.TableDef.Name,
		MetadataTable:      ivfCtx.metaDef.IndexTableName,
		IndexTable:         ivfCtx.idxDef.IndexTableName,
		ThreadsSearch:      ivfCtx.nThread,
		EntriesTable:       ivfCtx.entriesDef.IndexTableName,
		Nprobe:             uint(ivfCtx.nProbe),
		PKeyType:           ivfCtx.pkType.Id,
		PKey:               scanNode.TableDef.Pkey.PkeyColName,
		KeyPart:            ivfCtx.idxDef.Parts[0],
		KeyPartType:        ivfCtx.partType.Id,
		OrigFuncName:       ivfCtx.origFuncName,
		IncludeColumns:     includeColumns,
		IncludeColumnTypes: includeColumnTypes,
	}
	// vectorSortContext.limit already contains the outer LIMIT+OFFSET window.
	// Filter pressure adds over-fetch on top of that candidate budget below.
	outerResultNeedExpr := DeepCopyExpr(limit)

	firstRoundLimit := uint64(0)
	bucketExpandStep := uint64(0)
	if vecCtx.rankOption != nil && vecCtx.rankOption.Mode == "include" && !includeModeFallbackToPre {
		firstRoundLimit = firstIvfSearchRoundLimit(outerResultNeedExpr, len(serializedPushdownFilters) > 0)
		firstRoundLimit = ensureIvfIncludeSearchRoundLimitAtLeastK(firstRoundLimit, outerResultNeedExpr)
		if firstRoundLimit == 0 && outerResultNeedExpr != nil {
			firstRoundLimit = 1
		}
		bucketExpandStep = uint64(ivfCtx.nProbe)
		if bucketExpandStep == 0 {
			bucketExpandStep = 1
		}
	}
	if !asyncIndex && !usePreFilter {
		// Async entries may lag the base row, so they still require this
		// base-table recheck. Synchronous IVF maintenance shares the base
		// transaction and ivf_search excludes NULL-distance candidates.
		var removedFilters []*plan.Expr
		remainingFilters, removedFilters = removeIvfCandidateImpliedNotNullFilter(
			remainingFilters, scanNode.BindingTags[0], ivfCtx.partPos)
		// colRefCnt was computed before index rewrites. Keep it consistent with
		// FilterList so the remapper can prune the wide vector column.
		if colRefCnt != nil && len(removedFilters) > 0 {
			key := [2]int32{scanNode.BindingTags[0], ivfCtx.partPos}
			if count := colRefCnt[key]; count > len(removedFilters) {
				colRefCnt[key] = count - len(removedFilters)
			} else {
				colRefCnt[key] = 0
			}
		}
	}

	// build ivf_search table function node
	tableFuncTag := builder.genNewBindTag()
	tableFuncNode := &plan.Node{
		NodeType: plan.Node_FUNCTION_SCAN,
		// Async index payload may be committed locally before every CN has
		// replayed the corresponding object metadata. Keep search on one CN
		// until the async path provides a global visibility watermark.
		Stats: &plan.Stats{ForceOneCN: asyncIndex},
		TableDef: &plan.TableDef{
			TableType: "func_table", //test if ok
			//Name:               tbl.String(),
			TblFunc: &plan.TableFunction{
				Name:  ivfflatplan.IVFFLATSearchFuncName,
				Param: []byte(ivfCtx.params),
			},
			Cols: buildIvfSearchColDefs(tableFuncIncludeColumns, scanNode.TableDef),
		},
		BindingTags: []int32{tableFuncTag},
		Children:    vectorSearchProviderChildren(vecCtx),
	}
	tableFuncNodeID := builder.appendNode(tableFuncNode, ctx)

	// change doc_id type to the primary type here
	tableFuncNode.TableDef.Cols[0].Typ = ivfCtx.pkType

	// push down the candidate limit to the table function.
	limitExpr := DeepCopyExpr(outerResultNeedExpr)

	if len(remainingFilters) > 0 && !usePreFilter {
		// When there are filters, over-fetch to get more candidates.
		// This ensures we have enough candidates after filtering.
		// Over-fetch strategy: dynamically adjust factor based on limit size
		// Smaller limits need more over-fetching due to higher variance
		if limitConst := limitExpr.GetLit(); limitConst != nil {
			originalLimit := limitConst.GetU64Val()

			// Filtered post mode needs a larger candidate budget than the historical
			// default, but we keep it as fixed buckets so the plan is predictable.
			overFetchFactor := calculateFilteredPostModeOverFetchFactor(originalLimit)

			newLimit := calculateOverFetchLimit(originalLimit, overFetchFactor)

			if ivfCtx.isAutoMode {
				logutil.Debugf(
					"Auto mode over-fetch: original_limit=%d, factor=%.2f, filter_count=%d",
					originalLimit, overFetchFactor, len(remainingFilters),
				)
				logutil.Debugf(
					"Auto mode over-fetch result: original_limit=%d, new_limit=%d",
					originalLimit, newLimit,
				)
			} else {
				logutil.Debugf(
					"Vector mode over-fetch: mode=post, original_limit=%d, factor=%.2f, filter_count=%d, new_limit=%d",
					originalLimit, overFetchFactor, len(remainingFilters), newLimit,
				)
			}

			limitExpr = &Expr{
				Typ: limit.Typ,
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Isnull: false,
						Value: &plan.Literal_U64Val{
							U64Val: newLimit,
						},
					},
				},
			}
		}
	}

	tableFuncNode.IndexReaderParam = &plan.IndexReaderParam{
		Limit:        limitExpr,
		OrigFuncName: ivfCtx.origFuncName,
		DistRange:    distRange,
	}
	tableFuncNode.Limit = DeepCopyExpr(limitExpr)

	// Determine join structure based on the effective filtering strategy:
	//   no pre-filter: JOIN(scanNode, ivf_search)
	//   pre-filter:    JOIN(scanNode, JOIN(ivf_search, secondScan))
	var joinRootID int32
	if !pushdownEnabled {
		scanNode.FilterList = remainingFilters
	}

	if canIndexOnly {
		joinRootID = tableFuncNodeID
	} else if pushdownEnabled {
		producerFilters := remainingFilters
		if len(serializedPushdownFilters) != 0 && vecCtx.rankOption.GetMode() == "pre" && !vecCtx.hasMembership && !asyncIndex &&
			types.T(ivfCtx.pkType.Id) == types.T_varchar && len(scanNode.TableDef.Pkey.Names) == 1 &&
			!slices.ContainsFunc(remainingFilters, scalarResultMayChangeWhenRepeated) {
			// Keep a serialized PK range on the copied producer too, so the
			// category index can discard out-of-range keys before membership
			// without changing which rows reach a volatile predicate.
			producerFilters = slices.Clip(remainingFilters)
			for _, filter := range serializedPushdownFilters {
				if isIvfLiteralPKRange(filter, scanNode.BindingTags[0], ivfCtx.pkPos) {
					producerFilters = append(producerFilters, filter)
				}
			}
		}
		secondScanNodeID := builder.copyScanForIndexPrefilter(ctx, scanNode, producerFilters)
		secondScanNode := builder.qry.Nodes[secondScanNodeID]
		oldTag := scanNode.BindingTags[0]
		newTag := secondScanNode.BindingTags[0]

		// The copied scan is an internal producer. Keep its regular-index remaps local so
		// they cannot affect the original row-fetch side, while preserving any mappings
		// already published for the original scan tag.
		secondIdxColMap := make(map[[2]int32]*plan.Expr)
		if oldTag != newTag {
			for key, value := range idxColMap {
				if key[0] == oldTag {
					secondIdxColMap[[2]int32{newTag, key[1]}] = DeepCopyExpr(value)
				}
			}
		}

		var originalMembershipNode *plan.Node
		if vecCtx.hasMembership {
			originalMembershipNode = builder.qry.Nodes[vecCtx.membershipNodeID]
			if originalMembershipNode.NodeType != plan.Node_JOIN || originalMembershipNode.JoinType != plan.Node_SEMI ||
				len(originalMembershipNode.Children) != 2 || originalMembershipNode.Children[0] != scanNode.NodeId {
				return nodeID, nil
			}
		}

		if builder.canApplyRegularIndex(secondScanNode) {
			// Only a synchronous index candidate already implies v IS NOT NULL.
			// Other vector predicates must constrain the PK domain before Top-K.
			if !vecCtx.hasMembership && !asyncIndex {
				secondScanNode.FilterList, _ = removeIvfCandidateImpliedNotNullFilter(
					secondScanNode.FilterList, newTag, ivfCtx.partPos)
			}

			// Build a minimal colRefCnt for the copied scan so index-only planning is still
			// possible after removing vector-column-only filters.
			secondColRefCnt := make(map[[2]int32]int)
			secondColRefCnt[[2]int32{newTag, ivfCtx.pkPos}] = 1
			for _, expr := range secondScanNode.FilterList {
				extractColRefs(expr, newTag, secondColRefCnt)
			}
			// A covering-index decision must account for every left-side column that
			// the copied membership JOIN will consume after this scan is optimized.
			if originalMembershipNode != nil {
				for _, expr := range originalMembershipNode.OnList {
					rebound := DeepCopyExpr(expr)
					replaceColRefTag(rebound, oldTag, newTag)
					extractColRefs(rebound, newTag, secondColRefCnt)
				}
			}
			optimizedSecondScanID := builder.applyIndicesForFilters(
				secondScanNodeID, secondScanNode, secondColRefCnt, secondIdxColMap)
			secondScanNodeID = optimizedSecondScanID
			if coveredScalar != nil {
				if id := builder.coveredIvfL2Producer(optimizedSecondScanID, secondScanNode, filtersWithoutRange[0], ivfCtx); id >= 0 {
					secondScanNodeID = id
					tblCfg.CoveredScalar = coveredScalar
					tblCfg.UpperBoundType = int8(coveredBounds.UpperBoundType)
					tblCfg.UpperBound, _ = plan.GetLiteralFloat64(coveredBounds.UpperBound)
				}
			}
		}

		if requireCoveredL2 && tblCfg.CoveredScalar == nil {
			return nodeID, nil
		}

		// Otherwise the runtime filter will only see the truncated primary key set, causing data loss.
		// Clear candidate limits only from the copied indexed-table side. A membership subquery may
		// have its own semantic LIMIT/OFFSET, which must remain intact.
		clearLimitOffsetInSubtree(builder.qry, secondScanNodeID)

		membershipProducerID := secondScanNodeID
		if originalMembershipNode != nil {
			membershipNode := DeepCopyNode(originalMembershipNode)
			membershipNode.Children[0] = secondScanNodeID
			membershipNode.Limit = nil
			membershipNode.Offset = nil
			for _, expr := range membershipNode.OnList {
				replaceColRefTag(expr, oldTag, newTag)
			}
			// An index-only rewrite replaces the copied scan tag with hidden-index
			// output expressions. Rebind every membership expression to that output.
			replaceColumnsForNode(membershipNode, secondIdxColMap)
			membershipProducerID = builder.appendNode(membershipNode, ctx)
		}

		// Add a PROJECT above the filtered relation to output only the primary key column.
		secondProjectTag := builder.genNewBindTag()
		secondPkExpr := builder.buildPkExprFromNode(membershipProducerID, ivfCtx.pkType, scanNode.TableDef.Pkey.PkeyColName)
		if secondPkExpr == nil {
			// If an optimized second-scan subtree can't provide a stable PK expression,
			// skip IVF rewrite to avoid wiring stale bindings into join/runtime-filter paths.
			return nodeID, nil
		}
		secondProjectNodeID := builder.appendNode(&plan.Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{membershipProducerID},
			ProjectList: []*plan.Expr{secondPkExpr},
			BindingTags: []int32{secondProjectTag},
		}, ctx)

		// inner join: (ivf_search table function JOIN second table project)
		candidatePk := GetColExpr(ivfCtx.pkType, tableFuncTag, 0)
		innerJoinOn, err := builder.ivfPkJoinConditions(candidatePk, GetColExpr(ivfCtx.pkType, secondProjectTag, 0), true)
		if err != nil {
			return nodeID, err
		}

		joinType := plan.Node_INNER
		if tblCfg.CoveredScalar != nil {
			// The first extra PK disables the native hint. Strict entries SQL
			// then qualifies against the complete scalar relation. Its answers
			// may lie outside this prefix, so preserve every search row. The
			// equality producer contains at most one row per source PK.
			builder.qry.Nodes[secondProjectNodeID].Limit = MakePlan2Uint64ConstExprWithType(vectorindex.MaxCoveredL2CandidateKeys + 1)
			joinType = plan.Node_LEFT
		}
		innerJoinNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{tableFuncNodeID, secondProjectNodeID},
			JoinType: joinType,
			OnList:   innerJoinOn,
			// Don't set Limit/Offset on JOIN - they should be applied after SORT
		}, ctx)

		// PRE needs the full qualifying domain before ranking. Covered search
		// can also receive the overflow sentinel and qualify in strict SQL.
		rfTag := builder.genNewMsgTag()

		// build side: primary key from secondScanNode (consistent with BloomFilter build column)
		buildExpr := &plan.Expr{
			Typ: ivfCtx.pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: secondProjectTag,
					ColPos: 0,
				},
			},
		}
		buildSpec := MakeRuntimeFilter(rfTag, false, 0, buildExpr, false)
		buildSpec.UseMembershipFilter = true
		buildSpec.MustApply = true
		innerJoinNode := builder.qry.Nodes[innerJoinNodeID]
		innerJoinNode.RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{buildSpec}

		// probe side: pkid column from table function
		probeExpr := &plan.Expr{
			Typ: ivfCtx.pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: tableFuncTag,
					ColPos: 0,
				},
			},
		}
		probeSpec := MakeRuntimeFilter(rfTag, false, 0, probeExpr, false)
		probeSpec.UseMembershipFilter = true
		probeSpec.MustApply = true
		tableFuncNode.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{probeSpec}
		// Only explicit PRE constrains the exact-key search to a fixed set
		// of lists. AUTO and the implicit prefilter retain their own policy.
		tblCfg.FixedPreProbe = vecCtx.rankOption.GetMode() == "pre" && !ivfCtx.probesAllLists() &&
			!docfilter.SupportsBitset(types.T(ivfCtx.pkType.Id).ToType())
		// Keep both ends of the runtime filter on the same CN message board.
		// Background entries scans can still use distributed execution.
		tableFuncNode.Stats.ForceOneCN = true

		outerScanNodeID := scanNode.NodeId
		pkName := scanNode.TableDef.Pkey.PkeyColName
		outerPkExpr := builder.buildPkExprFromNode(outerScanNodeID, ivfCtx.pkType, pkName)
		if outerPkExpr == nil {
			return nodeID, nil
		}

		// The producer already qualified these PKs. Only repeatable predicates
		// may also serve as access conditions on the row fetch after Top-K.
		if tblCfg.CoveredScalar != nil {
			// The synchronous entries already qualified the exact source L2.
			// A row fetch can use the scalar index without rereading the vector.
			remainingFilters = filtersWithoutRange
		}
		scanNode.FilterList = slices.DeleteFunc(remainingFilters, scalarResultMayChangeWhenRepeated)
		if builder.canApplyRegularIndex(scanNode) {
			builder.withSuspendedScanProtection(scanNode.NodeId, func() {
				indexedID := builder.applyIndicesForFilters(scanNode.NodeId, scanNode, colRefCnt, idxColMap)
				if indexedID != scanNode.NodeId {
					if pk := builder.buildPkExprFromNode(indexedID, ivfCtx.pkType, pkName); pk != nil {
						outerScanNodeID, outerPkExpr = indexedID, pk
					}
				}
			})
		}

		// outer join: optimized outer subtree JOIN (inner ivf join)
		outerOn, err := builder.ivfPkJoinConditions(DeepCopyExpr(outerPkExpr), DeepCopyExpr(candidatePk), false)
		if err != nil {
			return nodeID, err
		}

		outerJoinNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{outerScanNodeID, innerJoinNodeID},
			JoinType: plan.Node_INNER,
			OnList:   outerOn,
			// Don't set Limit/Offset on JOIN - they should be applied after SORT
		}, ctx)

		// Manually construct a runtime filter for outer join:
		//   - build side: right child inner join (smaller set, contains actual pkid)
		//   - probe side: left child table scan (original table), performs block/row pruning at scan stage.
		// Note:
		//   1) We don't use BloomFilter here, but use the existing IN-list runtime filter pipeline;
		//   2) UpperLimit is set to avoid all filters being degraded to PASS due to 0.
		rfTag2 := builder.genNewMsgTag()

		outerProbeNodeID := builder.findScanNodeByTag(outerScanNodeID, outerPkExpr.GetCol().RelPos)

		// build: placeholder column, HashBuild will generate IN-list based on build side join key's UniqueJoinKeys[0]
		buildExpr2 := &plan.Expr{
			Typ: ivfCtx.pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: -1,
					ColPos: 0,
				},
			},
		}

		// Set inLimit to "unlimited" to ensure this runtime filter won't be disabled due to upper limit.
		// Use int32 max value directly here.
		const unlimitedInFilterCard = int32(1<<31 - 1)
		if outerProbeNodeID >= 0 {
			probeSpec2, buildSpec2, hasRuntimeFilter := builder.makeExactRuntimeFilterPair(
				rfTag2,
				false,
				unlimitedInFilterCard,
				outerPkExpr,
				buildExpr2,
				false,
			)
			if hasRuntimeFilter {
				probeNode := builder.qry.Nodes[outerProbeNodeID]
				probeNode.RuntimeFilterProbeList = append(
					probeNode.RuntimeFilterProbeList, probeSpec2)
				outerJoinNode := builder.qry.Nodes[outerJoinNodeID]
				outerJoinNode.RuntimeFilterBuildList = append(
					outerJoinNode.RuntimeFilterBuildList, buildSpec2)
			}
		}

		// Outer join doesn't add extra project, let global column pruning optimizer handle it
		joinRootID = outerJoinNodeID
	} else {
		// JOIN( table, ivf )
		joinOn, err := builder.ivfPkJoinConditions(GetColExpr(ivfCtx.pkType, scanNode.BindingTags[0], ivfCtx.pkPos),
			GetColExpr(ivfCtx.pkType, tableFuncTag, 0), false)
		if err != nil {
			return nodeID, err
		}

		joinNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_JOIN,
			Children: []int32{scanNode.NodeId, tableFuncNodeID},
			JoinType: plan.Node_INNER,
			OnList:   joinOn,
			// Don't set Limit/Offset on JOIN - they should be applied after SORT
		}, ctx)

		// In non-nested mode, outer join also doesn't add extra project, let optimizer handle column pruning
		joinRootID = joinNodeID
	}

	// Ordinary bounded POST uses the same tuple at the nested SQL, CN merge,
	// and final result limits. Membership and multi-round plans have other caps.
	mode := vecCtx.rankOption.GetMode()
	if !pushdownEnabled && !usePreFilter && tblCfg.CoveredScalar == nil &&
		(mode == "" || mode == "post") && outerResultNeedExpr != nil {
		cols := tableFuncNode.TableDef.Cols
		scorePos := int32(1)
		if ivfPostNeedsRawScore(ivfCtx) {
			scorePos = int32(len(cols))
			const rawScore = "__mo_ivf_raw_score"
			tableFuncNode.TableDef.Cols = append(cols, &plan.ColDef{
				Name: rawScore, OriginName: rawScore, Typ: cols[1].Typ,
			})
		}
		tableFuncNode.IndexReaderParam.OrderBy = []*plan.OrderBySpec{
			{Expr: GetColExpr(cols[1].Typ, tableFuncTag, scorePos), Flag: plan.OrderBySpec_ASC},
			{Expr: GetColExpr(cols[0].Typ, tableFuncTag, 0), Flag: plan.OrderBySpec_ASC,
				Collation: types.PhysicalKeyCollation(types.T(cols[0].Typ.Id))},
		}
	}

	// Register the search only after accepting the plan. The business query
	// can already use the default alias for its own table.
	alias := "mo_ivf_alias_0"
	for i := 1; ctx.bindingByTable[alias] != nil; i++ {
		alias = fmt.Sprintf("mo_ivf_alias_%d", i)
	}
	err = builder.addBinding(tableFuncNodeID, tree.AliasClause{Alias: tree.Identifier(alias)}, ctx)
	if err != nil {
		return 0, err
	}

	tblCfgBytes, err := json.Marshal(tblCfg)
	if err != nil {
		return nodeID, err
	}
	tableFuncNode.TblFuncExprList = buildIvfTableFuncArgs(string(tblCfgBytes), ivfCtx.vecLitArg, pushdownFilterSQL, firstRoundLimit, bucketExpandStep)

	if !canIndexOnly {
		scanNode.Limit = nil
		scanNode.Offset = nil
	}

	projectedScore := GetColExpr(tableFuncNode.TableDef.Cols[1].Typ, tableFuncTag, 1)
	orderByScore := DeepCopyOrderBySpecList(tableFuncNode.IndexReaderParam.OrderBy)
	if len(orderByScore) == 0 {
		orderByScore = []*OrderBySpec{{Expr: DeepCopyExpr(projectedScore), Flag: vecCtx.sortDirection}}
	}
	resultLimit, resultOffset := vectorResultPagination(vecCtx)

	sortByID := builder.appendNode(&plan.Node{
		NodeType:   plan.Node_SORT,
		Children:   []int32{joinRootID},
		OrderBy:    orderByScore,
		Limit:      resultLimit,
		Offset:     resultOffset,
		RankOption: DeepCopyRankOption(vecCtx.rankOption),
		SpillMem:   builder.sortSpillMem,
	}, ctx)

	projNode.Children[0] = sortByID

	f64 := types.T(ivfCtx.partType.Id) == types.T_array_float64
	needsSQLScore := scorePredicate != nil
	if projectsScore {
		// Keep the raw rank key, but expose the same F32 distance as the
		// source WHERE regardless of where the bound was evaluated.
		needsSQLScore = f64 || preScoreMatch != nil ||
			((ordinaryOrder || tblCfg.CoveredScalar != nil || distRange != nil) && ivfUsesSourceF32L2(ivfCtx, asyncIndex))
	}
	if needsSQLScore {
		// The F64 conversion stays in the final projection: POST filters
		// and OFFSET may discard an overflowing candidate.
		ref := &plan.ObjectRef{Obj: function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 0), ObjName: "_ivf_f32_l2_score"}
		args := []*plan.Expr{projectedScore}
		if f64 {
			ref.Obj = function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 1)
			ref.ObjName = "_ivf_f64_sql_score"
			args = append(args, makePlan2StringConstExprWithType(ivfCtx.origFuncName))
		}
		projectedScore = &plan.Expr{
			Typ:  makeSimplePlan2Type(types.T_float64),
			Expr: &plan.Expr_F{F: &plan.Function{Func: ref, Args: args}},
		}
	}

	if preScoreMatch != nil && preScoreMatch.GetLit() == nil {
		rawScore := GetColExpr(tableFuncNode.TableDef.Cols[1].Typ, tableFuncTag, 1)
		projectedScore, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "if", []*plan.Expr{preScoreMatch, projectedScore, rawScore})
		if err != nil {
			return nodeID, err
		}
	}

	if scorePredicate != nil {
		scorePredicate.GetF().Args[0] = DeepCopyExpr(projectedScore)
		tableFuncNode.FilterList = append(tableFuncNode.FilterList, scorePredicate)
	}

	if canIndexOnly {
		scanToTFMap := buildIvfScanToTableFuncMap(tableFuncTag, tableFuncIncludeColumns, scanNode)
		if childNode != nil {
			sortIdx := orderExpr.GetCol().ColPos
			projMap := make(map[[2]int32]*plan.Expr)
			for i, proj := range childNode.ProjectList {
				if i == int(sortIdx) {
					projMap[[2]int32{childNode.BindingTags[0], int32(i)}] = projectedScore
					continue
				}
				projMap[[2]int32{childNode.BindingTags[0], int32(i)}] = replaceColumnsForExpr(DeepCopyExpr(proj), scanToTFMap)
			}
			replaceColumnsForNode(projNode, projMap)
		} else {
			replaceColumnsForNode(projNode, scanToTFMap)
		}
	} else if childNode != nil {
		sortIdx := orderExpr.GetCol().ColPos
		projMap := make(map[[2]int32]*plan.Expr)
		for i, proj := range childNode.ProjectList {
			if i == int(sortIdx) {
				projMap[[2]int32{childNode.BindingTags[0], int32(i)}] = projectedScore
			} else {
				projMap[[2]int32{childNode.BindingTags[0], int32(i)}] = proj
			}
		}

		replaceColumnsForNode(projNode, projMap)
	}

	return nodeID, nil
}

// Bound the number of candidates fetched without an entries range, including
// OFFSET and any filtered POST over-fetch.
const maxIvfL2UnfilteredCandidates = 150

func fixedIvfL2Window(ctx *vectorSortContext) uint64 {
	window, ok := getLiteralUint64(ctx.limit)
	if !ok || vectorProbeHasRuntimeLiteral(ctx.resultLimit) || vectorProbeHasRuntimeLiteral(ctx.resultOffset) {
		return 0
	}
	return window
}

func smallIvfL2Budget(ivf *ivfIndexContext, residual []*plan.Expr) bool {
	ctx := ivf.vecCtx
	window := fixedIvfL2Window(ctx)
	if window == 0 || window > maxIvfL2UnfilteredCandidates {
		return false
	}
	// Synchronous POST drops this implied predicate before sizing the reader.
	residual, _ = removeIvfCandidateImpliedNotNullFilter(residual, ctx.scanNode.BindingTags[0], ivf.partPos)
	if len(residual) == 0 {
		return true
	}
	return calculateOverFetchLimit(window, calculateFilteredPostModeOverFetchFactor(window)) <= maxIvfL2UnfilteredCandidates
}

// The VARCHAR PRE reader checks exact keys in the selected lists. Avoid
// building that domain for small scans or near-exhaustive probes: even a
// full block should save more vector bytes than one PRE membership frame.
func ivfPreL2ScalarDomain(ivf *ivfIndexContext, filters []*plan.Expr) []*plan.Expr {
	ctx := ivf.vecCtx
	scan := ctx.scanNode
	if types.T(ivf.pkType.Id) != types.T_varchar || len(scan.TableDef.Pkey.Names) != 1 ||
		!ivfCanReadSourceByName(scan) || len(ctx.sortNode.OrderBy) != 1 ||
		ivf.nProbe <= 0 || ivf.totalLists <= ivf.nProbe ||
		!hasKnownScanCardinality(scan.Stats) {
		return nil
	}
	blockBytes := min(scan.Stats.TableCnt, objectio.BlockMaxRows) * float64(ivf.partType.Width) * float64(types.T_float32.FixedLength())
	if blockBytes*float64(ivf.totalLists-ivf.nProbe)/float64(ivf.totalLists) <= keycodec.MembershipKeyChunkBytes {
		return nil
	}
	// The rewrite moves sibling projections across LIMIT/OFFSET. Only move
	// passthrough columns and constants: even a nested nextval() must still
	// run for rows discarded by pagination.
	for i, expr := range ctx.childNode.ProjectList {
		if i == int(ctx.orderExpr.GetCol().ColPos) || expr.GetCol() != nil {
			continue
		}
		if lit := expr.GetLit(); lit == nil || lit.Src != nil {
			return nil
		}
	}
	// Only synchronous entries reach here. A NULL vector is never an IVF
	// candidate. All remaining scalar filters must qualify keys before Top-K.
	scalars, _ := removeIvfCandidateImpliedNotNullFilter(filters, scan.BindingTags[0], ivf.partPos)
	for _, filter := range scalars {
		if !safeSearchFilter(filter) {
			return nil
		}
	}
	return scalars
}

// An upper bound on ascending L2 can only remove a suffix, including
// after exact scalar qualification in PRE. Compare the SQL F32 score
// before outer pagination, retaining the original comparison and bound.
func ivfL2UpperPredicate(ivf *ivfIndexContext, remaining []*plan.Expr, bounds *plan.DistRange, async bool) *plan.Expr {
	ctx := ivf.vecCtx
	scan := ctx.scanNode
	if ctx.hasMembership || ctx.vecArgExpr != nil ||
		IsSnapshotValid(scan.ScanSnapshot) || types.T(ivf.pkType.Id).IsFloat() ||
		bounds.LowerBoundType != plan.BoundType_UNBOUNDED || len(scan.FilterList) != len(remaining)+1 ||
		!ivfUsesSourceF32L2(ivf, async) || slices.ContainsFunc(ctx.distFnExpr.Args, vectorProbeHasRuntimeLiteral) {
		return nil
	}
	// Extraction retains the order of the other predicates.
	for i, pred := range scan.FilterList {
		if i < len(remaining) && pred == remaining[i] {
			continue
		}
		// Range extraction already matched the distance function, column position
		// and literal vector. Its inputs must refer to this scan and stay fixed.
		dist := pred.GetF().Args[0].GetF()
		if exprIsCol(dist.Args[0], scan.BindingTags[0], ivf.partPos) && !vectorProbeHasRuntimeLiteral(pred) {
			return DeepCopyExpr(pred)
		}
		break
	}
	return nil
}

func ivfEntryQuantization(params string) (name string, explicit bool) {
	q, _ := sonic.GetFromString(params, catalog.Quantization)
	if !q.Exists() {
		return "", false
	}
	name, _ = q.String()
	return name, true
}

func ivfPostNeedsRawScore(ivf *ivfIndexContext) bool {
	entryType := types.T(ivf.partType.Id)
	name, _ := ivfEntryQuantization(ivf.params)
	if quantized, ok := quantizer.ToVectorType(name); ok {
		entryType = quantized
	}
	// Every distinct nonnegative F32 value has a distinct F64 square root.
	// F64 input and affine rescaling can collapse distinct scores.
	return entryType == types.T_array_int8 || entryType == types.T_array_uint8 ||
		ivf.origFuncName == metric.DistFn_L2Distance && entryType != types.T_array_float32
}

func guardedIvfL2(expr *plan.Expr, guarded bool) bool {
	switch expr.GetF().GetFunc().GetObjName() {
	case metric.DistFn_L2Distance:
		return guarded
	case "case", "if", "iff", "coalesce", "ifnull", "and", "or":
		guarded = true
	}
	for _, child := range scalarExprChildren(expr) {
		if guardedIvfL2(child, guarded) {
			return true
		}
	}
	return false
}

// Match the ranked L2 call in the source predicate, independent of the
// enclosing comparison. This does not make a predicate a reader range.
// Fixed probes decide at planning time. For bound probes, the expression
// executor folds the typed equalities on each execution, before projection.
// A nil match leaves the original score alone.
func (builder *QueryBuilder) ivfPreScoreMatch(ivf *ivfIndexContext, filters []*plan.Expr) (*plan.Expr, error) {
	query := ivf.vecLitArg
	if !isRuntimeConstExpr(query) {
		return nil, nil
	}
	tag := ivf.vecCtx.scanNode.BindingTags[0]
	var probes []*plan.Expr
	var match func(*plan.Expr) bool
	match = func(expr *plan.Expr) bool {
		f := expr.GetF()
		if len(f.GetArgs()) != 2 || f.GetFunc().GetObjName() != ivf.origFuncName {
			return slices.ContainsFunc(scalarExprChildren(expr), match)
		}
		col, probe := f.Args[0], f.Args[1]
		if col.GetCol() == nil {
			col, probe = probe, col
		}
		if !exprIsCol(col, tag, ivf.partPos) || probe.Typ.Id != ivf.partType.Id || !isRuntimeConstExpr(probe) {
			return false
		}
		a, b := query.GetLit(), probe.GetLit()
		if a != nil && b != nil && a.Src == nil && b.Src == nil {
			x, y := a.GetVecVal(), b.GetVecVal()
			if len(x) == 0 || len(x) != len(y) || len(x)%types.T_array_float32.ToType().GetArrayElementSize() != 0 {
				return false
			}
			return types.CompareArrayFromBytes[float32]([]byte(x), []byte(y), false) == 0
		}
		probes = append(probes, probe)
		return false
	}
	if slices.ContainsFunc(filters, match) {
		return MakePlan2BoolConstExprWithType(true), nil
	}
	if len(probes) == 0 {
		return nil, nil
	}
	// Unlike =, <=> compares coordinates even for inline vectors. Both
	// paths must treat signed zeros alike, independent of storage size.
	for i, probe := range probes {
		eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=>", []*plan.Expr{DeepCopyExpr(query), DeepCopyExpr(probe)})
		if err != nil {
			return nil, err
		}
		probes[i] = eq
	}
	return combinePlanDisjunction(builder.GetContext(), probes)
}

func ivfUsesSourceF32L2(ivf *ivfIndexContext, async bool) bool {
	return ivf.origFuncName == metric.DistFn_L2Distance && ivfUsesSourcePrecision(ivf, async, types.T_array_float32)
}

func ivfUsesSourcePrecision(ivf *ivfIndexContext, async bool, elemType types.T) bool {
	if async || gpumode.GpuMode || types.T(ivf.partType.Id) != elemType {
		return false
	}
	for _, arg := range ivf.vecCtx.distFnExpr.Args {
		if types.T(arg.Typ.Id) != elemType {
			return false
		}
	}
	name, explicit := ivfEntryQuantization(ivf.params)
	if !explicit {
		return true
	}
	if elemType == types.T_array_float64 {
		return strings.EqualFold(name, metric.Quantization_F64_Str)
	}
	return strings.EqualFold(name, metric.Quantization_F32_Str)
}

func projectsIvfOrderScore(proj, child *plan.Node, order *plan.Expr) bool {
	orderCol := order.GetCol()
	if child == nil || orderCol == nil || orderCol.RelPos != child.BindingTags[0] {
		return false
	}
	refs := make(map[[2]int32]int)
	increaseRefCntForExprList(proj.ProjectList, 1, refs)
	return refs[[2]int32{orderCol.RelPos, orderCol.ColPos}] != 0
}

func (builder *QueryBuilder) buildPkExprFromNode(nodeID int32, pkType plan.Type, pkName string) *plan.Expr {
	if builder == nil || nodeID < 0 {
		return nil
	}
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if node.TableDef == nil || len(node.BindingTags) == 0 {
			return nil
		}
		colIdx, ok := node.TableDef.Name2ColIndex[pkName]
		if !ok {
			if node.IndexScanInfo.IsIndexScan {
				colIdx, ok = node.TableDef.Name2ColIndex[catalog.IndexTablePrimaryColName]
				if !ok {
					logutil.Debugf("IVF buildPkExprFromNode: index primary column %q missing in table %q for node %d", catalog.IndexTablePrimaryColName, node.TableDef.Name, nodeID)
					return nil
				}
			} else {
				if node.TableDef.Pkey == nil {
					return nil
				}
				colIdx = node.TableDef.Name2ColIndex[node.TableDef.Pkey.PkeyColName]
			}
		}
		return &plan.Expr{
			Typ: pkType,
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: node.BindingTags[0],
					ColPos: colIdx,
					Name:   pkName,
				},
			},
		}
	case plan.Node_PROJECT:
		for _, expr := range node.ProjectList {
			if col := expr.GetCol(); col != nil {
				if builder.getColName(col) == pkName {
					return DeepCopyExpr(expr)
				}
			}
		}
		// If PROJECT doesn't expose PK, don't recurse to child: using child's binding tag here
		// would produce stale ColRef(RelPos) for joins/runtime filters above this PROJECT.
		return nil
	case plan.Node_JOIN:
		if len(node.Children) > 0 {
			return builder.buildPkExprFromNode(node.Children[0], pkType, pkName)
		}
	default:
		if len(node.Children) > 0 {
			return builder.buildPkExprFromNode(node.Children[0], pkType, pkName)
		}
	}
	return nil
}

func (builder *QueryBuilder) findScanNodeByTag(nodeID, tag int32) int32 {
	return builder.findScanNodeByTagWithVisited(nodeID, tag, make(map[int32]struct{}))
}

func (builder *QueryBuilder) findScanNodeByTagWithVisited(nodeID, tag int32, visited map[int32]struct{}) int32 {
	if builder == nil || nodeID < 0 {
		return -1
	}
	if _, seen := visited[nodeID]; seen {
		return -1
	}
	visited[nodeID] = struct{}{}
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_TABLE_SCAN && len(node.BindingTags) > 0 && node.BindingTags[0] == tag {
		return nodeID
	}
	for _, childID := range node.Children {
		if found := builder.findScanNodeByTagWithVisited(childID, tag, visited); found >= 0 {
			return found
		}
	}
	return -1
}

func (builder *QueryBuilder) getColName(col *plan.ColRef) string {
	if col == nil {
		return ""
	}
	if builder == nil || builder.nameByColRef == nil {
		return col.Name
	}
	if name := builder.nameByColRef[[2]int32{col.RelPos, col.ColPos}]; name != "" {
		return name
	}
	return col.Name
}

func (builder *QueryBuilder) rebindScanNode(scanNode *plan.Node) {
	if scanNode == nil || len(scanNode.BindingTags) == 0 {
		return
	}
	oldTag := scanNode.BindingTags[0]
	newTag := builder.genNewBindTag()
	scanNode.BindingTags[0] = newTag
	builder.addNameByColRef(newTag, scanNode.TableDef)
	for _, expr := range scanNode.FilterList {
		replaceColRefTag(expr, oldTag, newTag)
	}
	// Also update BlockFilterList, which was copied from the original scanNode
	// and still contains references to the old binding tag
	for _, expr := range scanNode.BlockFilterList {
		replaceColRefTag(expr, oldTag, newTag)
	}
}

func (builder *QueryBuilder) canApplyRegularIndex(node *plan.Node) bool {
	if node == nil || node.TableDef == nil {
		return false
	}
	colCnt := len(node.TableDef.Cols)
	if colCnt == 0 {
		return false
	}
	for _, expr := range node.FilterList {
		if !colRefsWithin(expr, colCnt) {
			return false
		}
	}
	return len(node.FilterList) > 0
}

func clearLimitOffsetInSubtree(qry *plan.Query, nodeID int32) {
	if qry == nil || nodeID < 0 {
		return
	}
	node := qry.Nodes[nodeID]
	node.Limit = nil
	node.Offset = nil
	for _, childID := range node.Children {
		clearLimitOffsetInSubtree(qry, childID)
	}
}

func colRefsWithin(expr *plan.Expr, colCnt int) bool {
	if expr == nil {
		return true
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		return int(impl.Col.ColPos) < colCnt
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			if !colRefsWithin(arg, colCnt) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			if !colRefsWithin(sub, colCnt) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

func extractColRefs(expr *plan.Expr, tag int32, colRefCnt map[[2]int32]int) {
	if expr == nil {
		return
	}
	switch impl := expr.Expr.(type) {
	case *plan.Expr_Col:
		if impl.Col.RelPos == tag {
			colRefCnt[[2]int32{tag, impl.Col.ColPos}]++
		}
	case *plan.Expr_F:
		for _, arg := range impl.F.Args {
			extractColRefs(arg, tag, colRefCnt)
		}
	case *plan.Expr_Sub:
		return
	case *plan.Expr_List:
		for _, sub := range impl.List.List {
			extractColRefs(sub, tag, colRefCnt)
		}
	}
}

// A PRE key producer can evaluate the original L2 predicate before LIMIT.
// Reapplying it in a reader that ranks by squared L2 can lose keys at a
// float32 rounding boundary. Keep the reader range when the producer only
// enforces a scalar domain or the entries have different distance semantics.
func (builder *QueryBuilder) ivfPreSourceOwnsL2Range(ivf *ivfIndexContext, filters []*plan.Expr, bounds *plan.DistRange, async bool) bool {
	if bounds == nil || len(filters) == 0 || !ivf.pushdownEnabled || async || gpumode.GpuMode ||
		ivf.vecCtx.rankOption.GetMode() != "pre" || ivf.vecCtx.hasMembership ||
		ivf.origFuncName != metric.DistFn_L2Distance || types.T(ivf.partType.Id) != types.T_array_float32 {
		return false
	}
	if q, _ := sonic.Get([]byte(ivf.params), catalog.Quantization); q.Exists() {
		name, err := q.String()
		// Explicit quantization previously kept a source sort. A partial
		// probe can miss every qualifying key in an unprobed list.
		if err != nil || !strings.EqualFold(name, "float32") || !ivf.probesAllLists() {
			return false
		}
	}
	_, sourceRange := builder.getDistRangeFromFilters(filters, ivf.partPos, ivf.origFuncName, ivf.vecLitArg)
	return proto.Equal(sourceRange, bounds)
}
