// Copyright 2026 Matrix Origin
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
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Keep the description typed until the entire definition has been admitted.
// A UNION uses one physical state layout for all branches.
func buildMaterializedViewIncrementalPlan(stmt *tree.Select, outputCols []*ColDef, stateTable string) (*materializedViewIncrementalDescription, []*ColDef, string) {
	if stmt == nil || stmt.With != nil || stmt.TimeWindow != nil || stmt.Limit != nil || stmt.RankOption != nil {
		return nil, nil, ""
	}
	if _, ok := stmt.Select.(*tree.SelectClause); ok {
		return buildMaterializedViewIncrementalBranchPlan(stmt, outputCols, 0, stateTable)
	}
	clauses, ok := materializedViewUnionAllClauses(stmt.Select)
	if !ok || len(clauses) < 2 || len(clauses) > materializedViewMaxDirectInputs {
		return nil, nil, ""
	}
	var commonCols []*ColDef
	var common *materializedViewIncrementalDescription
	refreshBranches := make([]string, 0, len(clauses))
	branches := make([]materializedViewIncrementalBranch, 0, len(clauses))
	for i, clause := range clauses {
		branch, stateCols, refreshSQL := buildMaterializedViewIncrementalBranchPlan(
			&tree.Select{Select: clause}, outputCols, i+1, stateTable)
		if branch == nil {
			return nil, nil, ""
		}
		if i == 0 {
			commonCols, common = stateCols, branch
		} else if !materializedViewStateColumnsCompatible(commonCols, stateCols) ||
			!materializedViewIncrementalBranchesCompatible(common, branch) {
			return nil, nil, ""
		}
		branches = append(branches, materializedViewIncrementalBranch{Description: branch})
		refreshBranches = append(refreshBranches, refreshSQL)
	}
	union := materializedViewIncrementalDescription{
		Version: 3, Strategy: "union-all", SourceAlias: "__mo_union_all__",
		GroupKeyColumn: common.GroupKeyColumn, RowCountColumn: common.RowCountColumn,
		StateColumns: common.StateColumns, StateTable: common.StateTable,
		Branches: branches,
	}
	return &union, commonCols, strings.Join(refreshBranches, " UNION ALL ")
}

func buildMaterializedViewIncrementalBranchPlan(
	stmt *tree.Select,
	outputCols []*ColDef,
	branchID int,
	stateTable string,
) (*materializedViewIncrementalDescription, []*ColDef, string) {
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok ||
		clause.From == nil || len(clause.From.Tables) != 1 || len(clause.Exprs) != len(outputCols) {
		return nil, nil, ""
	}
	selectDistinct := clause.Distinct
	if selectDistinct {
		if clause.GroupBy != nil {
			return nil, nil, ""
		}
	} else if clause.GroupBy == nil || clause.GroupBy.Cube || clause.GroupBy.Rollup ||
		clause.GroupBy.GroupingSets || clause.GroupBy.Apart {
		return nil, nil, ""
	}
	source := materializedViewSourceTable(clause.From.Tables[0])
	if source == nil {
		return nil, nil, ""
	}
	sourceAlias := materializedViewSourceAlias(clause.From.Tables[0])
	if sourceAlias == "" {
		return nil, nil, ""
	}

	collector := &materializedViewIncrementalColumnCollector{}
	groups := make([]materializedViewIncrementalGroup, 0)
	// Equivalent group expressions can format identically, for example two
	// spellings of one binary literal. Keep every position so each projection
	// consumes a distinct group.
	groupBySQL := make(map[string][]int)
	groupExprLists := []tree.Exprs(nil)
	if selectDistinct {
		distinctExprs := make(tree.Exprs, len(clause.Exprs))
		for i := range clause.Exprs {
			distinctExprs[i] = clause.Exprs[i].Expr
		}
		groupExprLists = []tree.Exprs{distinctExprs}
	} else {
		groupExprLists = clause.GroupBy.GroupByExprsList
	}
	for _, exprs := range groupExprLists {
		for _, expr := range exprs {
			// GROUP BY integer ordinals (or DISTINCT projections that become
			// positional references) select a projection. The generated
			// delta SELECT has a different projection.
			if _, ok := groupByOrdinalNumVal(expr); ok {
				return nil, nil, ""
			}
			if !materializedViewIncrementalScalarSupported(expr) || !collector.collect(expr) {
				return nil, nil, ""
			}
			sql := materializedViewIncrementalExprSQL(expr)
			// Keep literal bytes intact. Lowercasing the formatted SQL makes
			// distinct binary literals appear to be the same group expression.
			groupBySQL[sql] = append(groupBySQL[sql], len(groups))
			groups = append(groups, materializedViewIncrementalGroup{Expression: sql})
		}
	}
	if len(groups) == 0 {
		return nil, nil, ""
	}

	spec := materializedViewIncrementalDescription{
		Version:        2,
		Strategy:       "direct-delta",
		SourceAlias:    sourceAlias,
		SourceDatabase: string(source.SchemaName),
		SourceTable:    string(source.ObjectName),
		BranchID:       branchID,
		Groups:         groups,
		RowCountColumn: materializedViewUniqueStateColumn(outputCols, "__mo_mv_row_count"),
	}
	if branchID > 0 {
		spec.Version = 3
	}
	if clause.Where != nil {
		if !materializedViewIncrementalScalarSupported(clause.Where.Expr) || !collector.collect(clause.Where.Expr) {
			return nil, nil, ""
		}
		spec.Filter = materializedViewIncrementalExprSQL(clause.Where.Expr)
	}
	if clause.Having != nil {
		// HAVING is part of the maintained result predicate.  Its row-local
		// inputs must be subscribed just like WHERE and aggregate inputs;
		// otherwise a change to a column referenced only by HAVING can be
		// omitted from the ISCP batch and leave group visibility stale.
		havingAliases := materializedViewIncrementalHavingAliases(clause.Exprs)
		if !materializedViewIncrementalHavingSupported(clause.Having.Expr) || !collector.collectWithAliases(clause.Having.Expr, havingAliases) {
			return nil, nil, ""
		}
	}

	// A floating sum is not associative. Even an insert-only batch can lose
	// the contribution of a small value before it meets the previous sum.
	// HAVING can also change visibility in either direction.
	rebuild := clause.Having != nil
	for i, projection := range clause.Exprs {
		if fn, ok := projection.Expr.(*tree.FuncExpr); ok && types.T(outputCols[i].Typ.Id).IsFloat() {
			name := materializedViewIncrementalFunctionName(fn)
			if name == "sum" || name == "avg" {
				rebuild = true
				break
			}
		}
	}
	if rebuild {
		spec.Strategy = "hybrid-affected-group"
	}

	stateCols := []*ColDef{materializedViewStateColumn(spec.RowCountColumn, Type{Id: int32(types.T_int64)}, false)}
	stateExprs := []string{"count(*)"}
	for i, selectExpr := range clause.Exprs {
		// UNION result column names are defined by the first branch. Always bind
		// branch state to the already-bound target columns rather than a later
		// branch's incidental alias.
		outputName := outputCols[i].Name
		if selectDistinct {
			// SELECT DISTINCT creates one group per projection, in projection
			// order. Bind by position: equivalent expressions, such as two
			// spellings of one binary literal after canonical formatting, are
			// still separate outputs.
			spec.Groups[i].OutputColumn = outputName
			continue
		}
		exprSQL := materializedViewIncrementalExprSQL(selectExpr.Expr)
		if positions, found := groupBySQL[exprSQL]; found {
			// Consume matching groups in GROUP BY order. A projection that
			// repeats an already bound group expression is not a group output.
			if len(positions) == 0 {
				return nil, nil, ""
			}
			spec.Groups[positions[0]].OutputColumn = outputName
			groupBySQL[exprSQL] = positions[1:]
			continue
		}
		if selectDistinct {
			return nil, nil, ""
		}
		fn, ok := selectExpr.Expr.(*tree.FuncExpr)
		if !ok || fn.WindowSpec != nil || len(fn.OrderBy) != 0 {
			return nil, nil, ""
		}
		name := materializedViewIncrementalFunctionName(fn)
		if name != "count" && name != "sum" && name != "avg" && name != "min" && name != "max" {
			return nil, nil, ""
		}
		agg := materializedViewIncrementalAggregate{Kind: name, OutputColumn: outputName}
		if fn.Type == tree.FUNC_TYPE_DISTINCT {
			// DISTINCT state serializes the original column value as its key.
			if (name != "count" && name != "sum" && name != "avg") || len(fn.Exprs) != 1 {
				return nil, nil, ""
			}
			if _, directColumn := fn.Exprs[0].(*tree.UnresolvedName); !directColumn || !materializedViewIncrementalScalarSupported(fn.Exprs[0]) || !collector.collect(fn.Exprs[0]) {
				return nil, nil, ""
			}
			agg.Kind = name + "_distinct"
			agg.StateIndex = len(spec.Aggregates) + 1
			agg.InputExpression = materializedViewIncrementalExprSQL(fn.Exprs[0])
		} else if name == "count" && (len(fn.Exprs) == 0 || len(fn.Exprs) == 1 && isMaterializedViewStar(fn.Exprs[0])) {
			agg.Kind = "count_star"
		} else {
			if len(fn.Exprs) != 1 || !materializedViewIncrementalScalarSupported(fn.Exprs[0]) || !collector.collect(fn.Exprs[0]) {
				return nil, nil, ""
			}
			agg.InputExpression = materializedViewIncrementalExprSQL(fn.Exprs[0])
			if name == "count" {
				agg.Kind = "count_column"
			}
		}
		if rebuild {
			// The boundary query computes the whole group. Only group keys
			// need markers, with no per-value DISTINCT or SUM state.
			continue
		}
		if name == "min" || name == "max" || agg.StateIndex > 0 {
			spec.Strategy = "hybrid-state"
		}
		if name == "sum" || name == "avg" {
			if name == "avg" && materializedViewAvgSumScaleAmbiguous(outputCols[i].Typ) {
				return nil, nil, ""
			}
			input := agg.InputExpression
			if fn.Type == tree.FUNC_TYPE_DISTINCT {
				input = "DISTINCT " + input
			}
			agg.StateSumColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_sum_%d", i))
			agg.StateCountColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_count_%d", i))
			stateCols = append(stateCols,
				materializedViewStateColumn(agg.StateSumColumn, materializedViewSumStateType(outputCols[i].Typ, name == "avg"), true),
				materializedViewStateColumn(agg.StateCountColumn, Type{Id: int32(types.T_int64)}, false))
			stateExprs = append(stateExprs, "sum("+input+")", "count("+input+")")
		}
		spec.Aggregates = append(spec.Aggregates, agg)
	}
	for _, group := range spec.Groups {
		if group.OutputColumn == "" {
			return nil, nil, ""
		}
		for _, output := range outputCols {
			if strings.EqualFold(output.Name, group.OutputColumn) && !materializedViewIncrementalGroupTypeSupported(output.Typ) {
				// The delta transport currently preserves string bytes, while
				// serial_full uses binary equality. Do not admit a FAST group
				// whose SQL equality is collation-aware until the transport and
				// state key use the same collation key.
				return nil, nil, ""
			}
		}
	}
	if !selectDistinct && len(spec.Groups) == len(clause.Exprs) {
		return nil, nil, ""
	}
	// GROUP BY order is not part of the result. Store groups in target
	// projection order so the state layout and group key do not depend on how
	// equivalent group expressions happened to match. UNION ALL branches
	// share this layout, and a replayed public DDL must produce it again.
	outputPosition := make(map[string]int, len(outputCols))
	for i, output := range outputCols {
		outputPosition[output.Name] = i
	}
	sort.SliceStable(spec.Groups, func(i, j int) bool {
		return outputPosition[spec.Groups[i].OutputColumn] < outputPosition[spec.Groups[j].OutputColumn]
	})
	if spec.Strategy != "direct-delta" {
		spec.StateTable = stateTable
	}
	spec.GroupKeyColumn = materializedViewUniqueStateColumn(outputCols, "__mo_mv_group_key")
	stateCols = append(stateCols, materializedViewStateColumn(spec.GroupKeyColumn, Type{
		Id: int32(types.T_varchar), Width: types.MaxVarcharLen, Charset: uint32(types.CharsetBinary),
	}, false))
	groupKeyArgs := make([]string, len(spec.Groups))
	for i := range spec.Groups {
		groupKeyArgs[i] = spec.Groups[i].Expression
	}
	if branchID > 0 {
		groupKeyArgs = append([]string{fmt.Sprint(branchID)}, groupKeyArgs...)
	}
	stateExprs = append(stateExprs, "serial_full("+strings.Join(groupKeyArgs, ",")+")")

	spec.SourceColumns = collector.columns()
	// The delta transport requires at least one source column. A constant
	// group with count(*) has no source values to encode or decode.
	if len(spec.SourceColumns) == 0 {
		return nil, nil, ""
	}
	spec.StateColumns = make([]string, len(stateCols))
	for i := range stateCols {
		spec.StateColumns[i] = stateCols[i].Name
	}
	stateRefreshSQL, ok := materializedViewRefreshSQLWithStateForMode(stmt, stateExprs, spec.StateColumns, selectDistinct, groupExprLists)
	if !ok {
		return nil, nil, ""
	}
	return &spec, stateCols, stateRefreshSQL
}

func materializedViewUnionAllClauses(stmt tree.SelectStatement) ([]*tree.SelectClause, bool) {
	switch node := stmt.(type) {
	case *tree.SelectClause:
		return []*tree.SelectClause{node}, true
	case *tree.Select:
		if node.With != nil || node.TimeWindow != nil || node.Limit != nil || node.RankOption != nil || len(node.OrderBy) != 0 {
			return nil, false
		}
		return materializedViewUnionAllClauses(node.Select)
	case *tree.ParenSelect:
		if node.Select == nil {
			return nil, false
		}
		return materializedViewUnionAllClauses(node.Select)
	case *tree.UnionClause:
		if node.Type != tree.UNION || !node.All || node.Distinct {
			return nil, false
		}
		left, ok := materializedViewUnionAllClauses(node.Left)
		if !ok {
			return nil, false
		}
		right, ok := materializedViewUnionAllClauses(node.Right)
		if !ok {
			return nil, false
		}
		return append(left, right...), true
	default:
		return nil, false
	}
}

// materializedViewIncrementalUnsupportedReason provides a stable diagnostic
// for FAST admission failures.  The planner still owns the final eligibility
// decision; this helper only explains the first construct that makes the
// definition ineligible.
func materializedViewIncrementalUnsupportedReason(stmt *tree.Select) string {
	if stmt == nil {
		return "MV_FAST_INVALID_DEFINITION"
	}
	if stmt.With != nil {
		return "MV_FAST_UNSUPPORTED_CTE"
	}
	if stmt.Limit != nil {
		return "MV_FAST_UNSUPPORTED_LIMIT"
	}
	if stmt.RankOption != nil {
		return "MV_FAST_UNSUPPORTED_TOP_K"
	}
	if _, ok := materializedViewUnionAllClauses(stmt.Select); !ok {
		if _, union := stmt.Select.(*tree.UnionClause); union {
			return "MV_FAST_UNSUPPORTED_SET_OPERATION"
		}
		return "MV_FAST_UNSUPPORTED_QUERY_SHAPE"
	}
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok {
		return "MV_FAST_UNSUPPORTED_QUERY_SHAPE"
	}
	if clause.From == nil {
		return "MV_FAST_UNSUPPORTED_QUERY_SHAPE"
	}
	for _, table := range clause.From.Tables {
		if materializedViewTableExprHasJoin(table) {
			return "MV_FAST_UNSUPPORTED_JOIN_OR_MULTIPLE_SOURCES"
		}
	}
	if len(clause.From.Tables) != 1 {
		return "MV_FAST_UNSUPPORTED_JOIN_OR_MULTIPLE_SOURCES"
	}
	if clause.GroupBy != nil && (clause.GroupBy.Cube || clause.GroupBy.Rollup || clause.GroupBy.GroupingSets || clause.GroupBy.Apart) {
		return "MV_FAST_UNSUPPORTED_GROUPING_SET"
	}
	if clause.GroupBy != nil {
		for _, exprs := range clause.GroupBy.GroupByExprsList {
			for _, expr := range exprs {
				if _, ok := groupByOrdinalNumVal(expr); ok {
					return "MV_FAST_UNSUPPORTED_POSITIONAL_GROUP"
				}
			}
		}
	}
	if clause.Where != nil && !materializedViewIncrementalScalarSupported(clause.Where.Expr) {
		return "MV_FAST_UNSUPPORTED_FILTER_EXPRESSION"
	}
	for _, expr := range clause.Exprs {
		fn, isFunc := expr.Expr.(*tree.FuncExpr)
		if !isFunc {
			continue
		}
		name := materializedViewIncrementalFunctionName(fn)
		if fn.Type == tree.FUNC_TYPE_DISTINCT && name != "count" && name != "sum" && name != "avg" {
			return "MV_FAST_UNSUPPORTED_DISTINCT_AGGREGATE"
		}
		if name != "count" && name != "sum" && name != "avg" && name != "min" && name != "max" {
			return "MV_FAST_UNSUPPORTED_AGGREGATE"
		}
	}
	return "MV_FAST_UNSUPPORTED_EXPRESSION_OR_GROUPING"
}

func materializedViewTableExprHasJoin(expr tree.TableExpr) bool {
	switch table := expr.(type) {
	case *tree.JoinTableExpr:
		return table.Right != nil || table.Cond != nil || materializedViewTableExprHasJoin(table.Left)
	case *tree.AliasedTableExpr:
		return materializedViewTableExprHasJoin(table.Expr)
	case *tree.ParenTableExpr:
		return materializedViewTableExprHasJoin(table.Expr)
	default:
		return false
	}
}

func materializedViewStateColumnsCompatible(left, right []*ColDef) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].Name != right[i].Name || left[i].NotNull != right[i].NotNull ||
			left[i].Typ.Id != right[i].Typ.Id || left[i].Typ.Width != right[i].Typ.Width ||
			left[i].Typ.Scale != right[i].Typ.Scale || left[i].Typ.NotNullable != right[i].Typ.NotNullable {
			return false
		}
	}
	return true
}

func materializedViewIncrementalBranchesCompatible(left, right *materializedViewIncrementalDescription) bool {
	if left == nil || right == nil || left.Strategy != right.Strategy || len(left.Groups) != len(right.Groups) ||
		len(left.Aggregates) != len(right.Aggregates) || left.StateTable != right.StateTable {
		return false
	}
	for i := range left.Groups {
		if left.Groups[i].OutputColumn != right.Groups[i].OutputColumn {
			return false
		}
	}
	for i := range left.Aggregates {
		a, b := left.Aggregates[i], right.Aggregates[i]
		if a.Kind != b.Kind || a.OutputColumn != b.OutputColumn ||
			a.StateSumColumn != b.StateSumColumn || a.StateCountColumn != b.StateCountColumn ||
			a.StateIndex != b.StateIndex {
			return false
		}
	}
	return true
}

func materializedViewRefreshSQLWithStateForMode(
	stmt *tree.Select,
	expressions, aliases []string,
	selectDistinct bool,
	groupExprLists []tree.Exprs,
) (string, bool) {
	if !selectDistinct {
		return materializedViewRefreshSQLWithState(stmt, expressions, aliases)
	}
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok {
		return "", false
	}
	originalDistinct, originalGroupBy := clause.Distinct, clause.GroupBy
	clause.Distinct = false
	clause.GroupBy = &tree.GroupByClause{GroupByExprsList: groupExprLists}
	defer func() {
		clause.Distinct = originalDistinct
		clause.GroupBy = originalGroupBy
	}()
	return materializedViewRefreshSQLWithState(stmt, expressions, aliases)
}

func materializedViewIncrementalExprSQL(expr tree.Expr) string {
	return tree.StringWithOpts(expr, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier(), tree.WithPreserveBinaryHexLiterals())
}

func materializedViewIncrementalFunctionName(fn *tree.FuncExpr) string {
	if fn == nil {
		return ""
	}
	if fn.FuncName != nil {
		return strings.ToLower(fn.FuncName.Origin())
	}
	if fn.Func.FunctionReference != nil {
		if name, ok := fn.Func.FunctionReference.(*tree.UnresolvedName); ok {
			return strings.ToLower(name.ColName())
		}
	}
	return ""
}

func materializedViewIncrementalScalarSupported(expr tree.Expr) bool {
	switch node := expr.(type) {
	case *tree.UnresolvedName:
		return !node.Star && node.NumParts > 0 && node.NumParts <= 2
	case *tree.NumVal:
		return true
	case *tree.BinaryExpr:
		return materializedViewIncrementalScalarSupported(node.Left) && materializedViewIncrementalScalarSupported(node.Right)
	case *tree.UnaryExpr:
		return materializedViewIncrementalScalarSupported(node.Expr)
	case *tree.ComparisonExpr:
		return node.SubOp == 0 && node.Escape == nil && materializedViewIncrementalScalarSupported(node.Left) && materializedViewIncrementalScalarSupported(node.Right)
	case *tree.AndExpr:
		return materializedViewIncrementalScalarSupported(node.Left) && materializedViewIncrementalScalarSupported(node.Right)
	case *tree.OrExpr:
		return materializedViewIncrementalScalarSupported(node.Left) && materializedViewIncrementalScalarSupported(node.Right)
	case *tree.XorExpr:
		return materializedViewIncrementalScalarSupported(node.Left) && materializedViewIncrementalScalarSupported(node.Right)
	case *tree.NotExpr:
		return materializedViewIncrementalScalarSupported(node.Expr)
	case *tree.IsNullExpr:
		return materializedViewIncrementalScalarSupported(node.Expr)
	case *tree.IsNotNullExpr:
		return materializedViewIncrementalScalarSupported(node.Expr)
	case *tree.RangeCond:
		return materializedViewIncrementalScalarSupported(node.Left) && materializedViewIncrementalScalarSupported(node.From) && materializedViewIncrementalScalarSupported(node.To)
	case *tree.CastExpr:
		return materializedViewIncrementalScalarSupported(node.Expr)
	case *tree.CaseExpr:
		if node.Expr != nil && !materializedViewIncrementalScalarSupported(node.Expr) {
			return false
		}
		for _, when := range node.Whens {
			if when == nil || !materializedViewIncrementalScalarSupported(when.Cond) || !materializedViewIncrementalScalarSupported(when.Val) {
				return false
			}
		}
		return node.Else == nil || materializedViewIncrementalScalarSupported(node.Else)
	case *tree.FuncExpr:
		name := materializedViewIncrementalFunctionName(node)
		// DATE_TRUNC on timestamp is session-time-zone dependent. Incremental
		// refresh runs in a background context without the defining session.
		if name == "date_trunc" {
			return false
		}
		if name != "coalesce" && name != "ifnull" && name != "abs" && name != "floor" && name != "ceil" {
			return false
		}
		if node.WindowSpec != nil || len(node.OrderBy) != 0 || node.Type == tree.FUNC_TYPE_DISTINCT {
			return false
		}
		for _, arg := range node.Exprs {
			if !materializedViewIncrementalScalarSupported(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// materializedViewIncrementalHavingSupported is the HAVING counterpart of
// materializedViewIncrementalScalarSupported.  HAVING is evaluated per group,
// so it may contain one of the aggregates maintained by the incremental
// description, while all non-aggregate portions must remain row-local and
// deterministic.  Keeping this separate prevents COUNT(*) and SUM(col) from
// being accidentally rejected as ordinary scalar expressions.
func materializedViewIncrementalHavingSupported(expr tree.Expr) bool {
	switch node := expr.(type) {
	case *tree.FuncExpr:
		if node.WindowSpec != nil || len(node.OrderBy) != 0 || node.Type == tree.FUNC_TYPE_DISTINCT {
			return false
		}
		name := materializedViewIncrementalFunctionName(node)
		switch name {
		case "count":
			return len(node.Exprs) == 0 || len(node.Exprs) == 1 && isMaterializedViewStar(node.Exprs[0]) ||
				len(node.Exprs) == 1 && materializedViewIncrementalScalarSupported(node.Exprs[0])
		case "sum", "avg", "min", "max":
			return len(node.Exprs) == 1 && materializedViewIncrementalScalarSupported(node.Exprs[0])
		case "coalesce", "ifnull", "abs", "floor", "ceil":
			for _, arg := range node.Exprs {
				if !materializedViewIncrementalHavingSupported(arg) {
					return false
				}
			}
			return true
		default:
			return false
		}
	case *tree.BinaryExpr:
		return materializedViewIncrementalHavingSupported(node.Left) && materializedViewIncrementalHavingSupported(node.Right)
	case *tree.UnaryExpr:
		return materializedViewIncrementalHavingSupported(node.Expr)
	case *tree.ComparisonExpr:
		return node.SubOp == 0 && node.Escape == nil && materializedViewIncrementalHavingSupported(node.Left) && materializedViewIncrementalHavingSupported(node.Right)
	case *tree.AndExpr:
		return materializedViewIncrementalHavingSupported(node.Left) && materializedViewIncrementalHavingSupported(node.Right)
	case *tree.OrExpr:
		return materializedViewIncrementalHavingSupported(node.Left) && materializedViewIncrementalHavingSupported(node.Right)
	case *tree.XorExpr:
		return materializedViewIncrementalHavingSupported(node.Left) && materializedViewIncrementalHavingSupported(node.Right)
	case *tree.NotExpr:
		return materializedViewIncrementalHavingSupported(node.Expr)
	case *tree.IsNullExpr:
		return materializedViewIncrementalHavingSupported(node.Expr)
	case *tree.IsNotNullExpr:
		return materializedViewIncrementalHavingSupported(node.Expr)
	case *tree.RangeCond:
		return materializedViewIncrementalHavingSupported(node.Left) && materializedViewIncrementalHavingSupported(node.From) && materializedViewIncrementalHavingSupported(node.To)
	case *tree.CastExpr:
		return materializedViewIncrementalHavingSupported(node.Expr)
	case *tree.CaseExpr:
		if node.Expr != nil && !materializedViewIncrementalHavingSupported(node.Expr) {
			return false
		}
		for _, when := range node.Whens {
			if when == nil || !materializedViewIncrementalHavingSupported(when.Cond) || !materializedViewIncrementalHavingSupported(when.Val) {
				return false
			}
		}
		return node.Else == nil || materializedViewIncrementalHavingSupported(node.Else)
	default:
		return materializedViewIncrementalScalarSupported(expr)
	}
}

func materializedViewIncrementalHavingAliases(exprs tree.SelectExprs) map[string]tree.Expr {
	aliases := make(map[string]tree.Expr)
	for _, expr := range exprs {
		if expr.As != nil && !expr.As.Empty() {
			aliases[expr.As.Compare()] = expr.Expr
		}
	}
	return aliases
}

func materializedViewIncrementalGroupTypeSupported(typ Type) bool {
	if types.T(typ.Id).IsFloat() {
		// SQL equates +0 and -0, while serial_full preserves their sign bit.
		return false
	}
	switch types.T(typ.Id) {
	case types.T_char:
		// CHAR comparisons pad trailing spaces even under a binary charset.
		return false
	case types.T_varchar, types.T_text:
		return typ.Charset == uint32(types.CharsetLegacy) ||
			typ.Charset == uint32(types.CharsetBinary)
	default:
		return true
	}
}

type materializedViewIncrementalColumnCollector struct {
	set         map[string]struct{}
	aliases     map[string]tree.Expr
	aliasActive map[string]bool
	failed      bool
}

func (c *materializedViewIncrementalColumnCollector) collect(expr tree.Expr) bool {
	if c.failed {
		return false
	}
	if c.set == nil {
		c.set = make(map[string]struct{})
	}
	_, ok := expr.Accept(c)
	return ok && !c.failed
}

func (c *materializedViewIncrementalColumnCollector) collectWithAliases(expr tree.Expr, aliases map[string]tree.Expr) bool {
	previousAliases, previousActive := c.aliases, c.aliasActive
	c.aliases = aliases
	c.aliasActive = make(map[string]bool)
	ok := c.collect(expr)
	c.aliases, c.aliasActive = previousAliases, previousActive
	return ok
}

func (c *materializedViewIncrementalColumnCollector) Enter(expr tree.Expr) (tree.Expr, bool) {
	if name, ok := expr.(*tree.UnresolvedName); ok && !name.Star {
		key := strings.ToLower(name.ColName())
		if name.NumParts == 1 {
			if alias, exists := c.aliases[key]; exists && !c.aliasActive[key] {
				c.aliasActive[key] = true
				if !c.collect(alias) {
					c.failed = true
				}
				delete(c.aliasActive, key)
				return expr, true
			}
		}
		c.set[key] = struct{}{}
	}
	return expr, false
}

func (c *materializedViewIncrementalColumnCollector) Exit(expr tree.Expr) (tree.Expr, bool) {
	return expr, true
}

func (c *materializedViewIncrementalColumnCollector) columns() []string {
	columns := make([]string, 0, len(c.set))
	for name := range c.set {
		columns = append(columns, name)
	}
	sort.Strings(columns)
	return columns
}

func materializedViewUniqueStateColumn(outputCols []*ColDef, base string) string {
	used := make(map[string]struct{}, len(outputCols))
	for _, col := range outputCols {
		used[strings.ToLower(col.Name)] = struct{}{}
	}
	name := base
	for suffix := 1; ; suffix++ {
		if _, exists := used[strings.ToLower(name)]; !exists {
			return name
		}
		name = fmt.Sprintf("%s_%d", base, suffix)
	}
}

func materializedViewStateColumn(name string, typ Type, nullable bool) *ColDef {
	typ.NotNullable = !nullable
	return &ColDef{
		Name: name, Hidden: true, Typ: typ,
		Default: &planpb.Default{NullAbility: nullable}, NotNull: !nullable,
	}
}

// AVG exposes a quotient type, whose precision cannot hold its SUM state.
// Decimal AVG adds four fractional digits to the input while SUM reserves 22
// aggregate digits. Use the quotient metadata to conservatively reconstruct
// the SUM domain, including the capped DECIMAL256 scale case.
func materializedViewSumStateType(output Type, avg bool) Type {
	if !avg {
		return output
	}
	// typeswitch:partial AVG returns decimal64 inputs as decimal128; its result is never decimal64.
	switch types.T(output.Id) {
	case types.T_decimal128, types.T_decimal256:
		precision := output.Width + 18 // SUM +22 versus AVG +4.
		if precision > 65 {
			precision = 65
		}
		scale := output.Scale
		if scale < 38 {
			scale -= min(scale, int32(4))
		}
		output.Width, output.Scale = precision, scale
		if precision > 38 {
			output.Id = int32(types.T_decimal256)
		}
	}
	return output
}

// AVG scale 38 may come from input scales 34 through 38. The visible type
// cannot recover the SUM scale, so use complete refresh for this case.
func materializedViewAvgSumScaleAmbiguous(output Type) bool {
	// typeswitch:partial AVG returns decimal64 inputs as decimal128; only wider results can reach scale 38.
	return (types.T(output.Id) == types.T_decimal128 || types.T(output.Id) == types.T_decimal256) && output.Scale == 38
}

func materializedViewRefreshSQLWithState(stmt *tree.Select, expressions, aliases []string) (string, bool) {
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok || len(expressions) != len(aliases) {
		return "", false
	}
	originalLen := len(clause.Exprs)
	parsed := make([]tree.Statement, 0, len(expressions))
	defer func() {
		clause.Exprs = clause.Exprs[:originalLen]
		for _, statement := range parsed {
			statement.Free()
		}
	}()
	for i, expression := range expressions {
		statement, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
			"select "+expression+" as `"+strings.ReplaceAll(aliases[i], "`", "``")+"`", 1)
		if err != nil {
			return "", false
		}
		parsed = append(parsed, statement)
		selectStmt, ok := statement.(*tree.Select)
		if !ok {
			return "", false
		}
		selectClause, ok := selectStmt.Select.(*tree.SelectClause)
		if !ok || len(selectClause.Exprs) != 1 {
			return "", false
		}
		clause.Exprs = append(clause.Exprs, selectClause.Exprs[0])
	}
	return materializedViewRefreshSQL(stmt), true
}
