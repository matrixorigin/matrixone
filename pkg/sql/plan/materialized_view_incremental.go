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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// buildMaterializedViewIncrementalPlan recognizes the row-local subset that can
// be evaluated over a bounded VALUES batch by the normal SQL engine. Expressions
// outside this subset deliberately leave IncrementalSpec empty so the consumer
// performs a snapshot-consistent full refresh instead.
func buildMaterializedViewIncrementalPlan(stmt *tree.Select, outputCols []*ColDef, stateTable ...string) (string, []*ColDef, string) {
	return buildMaterializedViewIncrementalPlanForDatabase(stmt, outputCols, "", stateTable...)
}

func buildMaterializedViewIncrementalPlanForDatabase(stmt *tree.Select, outputCols []*ColDef, defaultDB string, stateTable ...string) (string, []*ColDef, string) {
	if stmt == nil || stmt.With != nil || stmt.TimeWindow != nil || stmt.Limit != nil || stmt.RankOption != nil {
		return "", nil, ""
	}
	if _, ok := stmt.Select.(*tree.SelectClause); ok {
		return buildMaterializedViewIncrementalBranchPlan(stmt, outputCols, defaultDB, 0, stateTable...)
	}
	clauses, ok := materializedViewUnionAllClauses(stmt.Select)
	if !ok || len(clauses) < 2 || len(clauses) > materializedViewMaxDirectInputs {
		return "", nil, ""
	}
	var commonCols []*ColDef
	var common materializedViewIncrementalDescription
	refreshBranches := make([]string, 0, len(clauses))
	branches := make([]materializedViewIncrementalBranch, 0, len(clauses))
	for i, clause := range clauses {
		branchStmt := &tree.Select{Select: clause}
		encoded, stateCols, refreshSQL := buildMaterializedViewIncrementalBranchPlan(
			branchStmt, outputCols, defaultDB, i+1, stateTable...,
		)
		if encoded == "" || (i > 0 && !materializedViewStateColumnsCompatible(commonCols, stateCols)) {
			return "", nil, ""
		}
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return "", nil, ""
		}
		var branch materializedViewIncrementalDescription
		if json.Unmarshal(decoded, &branch) != nil {
			return "", nil, ""
		}
		if i == 0 {
			commonCols = stateCols
			common = branch
		} else if !materializedViewIncrementalBranchesCompatible(&common, &branch) {
			return "", nil, ""
		}
		branches = append(branches, materializedViewIncrementalBranch{Description: &branch})
		refreshBranches = append(refreshBranches, refreshSQL)
	}
	union := materializedViewIncrementalDescription{
		Version: 3, Strategy: "union-all", SourceAlias: "__mo_union_all__",
		GroupKeyColumn: common.GroupKeyColumn, RowCountColumn: common.RowCountColumn,
		StateColumns: append([]string(nil), common.StateColumns...), StateTable: common.StateTable,
		Branches: branches,
	}
	b, err := json.Marshal(union)
	if err != nil {
		return "", nil, ""
	}
	return base64.StdEncoding.EncodeToString(b), commonCols, strings.Join(refreshBranches, " UNION ALL ")
}

func buildMaterializedViewIncrementalBranchPlan(
	stmt *tree.Select,
	outputCols []*ColDef,
	defaultDB string,
	branchID int,
	stateTable ...string,
) (string, []*ColDef, string) {
	clause, ok := stmt.Select.(*tree.SelectClause)
	if !ok ||
		clause.From == nil || len(clause.From.Tables) != 1 || len(clause.Exprs) != len(outputCols) {
		return "", nil, ""
	}
	selectDistinct := clause.Distinct
	if selectDistinct {
		if clause.GroupBy != nil {
			return "", nil, ""
		}
	} else if clause.GroupBy == nil || clause.GroupBy.Cube || clause.GroupBy.Rollup ||
		clause.GroupBy.GroupingSets || clause.GroupBy.Apart {
		return "", nil, ""
	}
	source := materializedViewSourceTable(clause.From.Tables[0])
	if source == nil {
		return "", nil, ""
	}
	sourceAlias := materializedViewSourceAlias(clause.From.Tables[0])
	if sourceAlias == "" {
		return "", nil, ""
	}

	collector := &materializedViewIncrementalColumnCollector{}
	groups := make([]materializedViewIncrementalGroup, 0)
	groupBySQL := make(map[string]int)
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
			if !materializedViewIncrementalScalarSupported(expr) || !collector.collect(expr) {
				return "", nil, ""
			}
			sql := materializedViewIncrementalExprSQL(expr)
			groupBySQL[strings.ToLower(sql)] = len(groups)
			groups = append(groups, materializedViewIncrementalGroup{Expression: sql})
		}
	}
	if len(groups) == 0 {
		return "", nil, ""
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
	if spec.SourceDatabase == "" {
		spec.SourceDatabase = defaultDB
	}
	if branchID > 0 {
		spec.Version = 3
	}
	needsAuxiliaryState := false
	if clause.Where != nil {
		if !materializedViewIncrementalScalarSupported(clause.Where.Expr) || !collector.collect(clause.Where.Expr) {
			return "", nil, ""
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
			return "", nil, ""
		}
		// HAVING is maintained by rebuilding only the affected groups at the
		// iteration boundary. Keep the original expression in the spec so the
		// refresh SQL evaluates it with the normal planner semantics.
		spec.Having = materializedViewIncrementalExprSQL(clause.Having.Expr)
		spec.Strategy = "hybrid-affected-group"
		needsAuxiliaryState = true
	}

	stateCols := []*ColDef{materializedViewStateColumn(spec.RowCountColumn, Type{Id: int32(types.T_int64)}, false)}
	stateExprs := []string{"count(*)"}
	for i, selectExpr := range clause.Exprs {
		// UNION result column names are defined by the first branch. Always bind
		// branch state to the already-bound target columns rather than a later
		// branch's incidental alias.
		outputName := outputCols[i].Name
		if groupIdx, found := groupBySQL[strings.ToLower(materializedViewIncrementalExprSQL(selectExpr.Expr))]; found {
			if spec.Groups[groupIdx].OutputColumn != "" {
				return "", nil, ""
			}
			spec.Groups[groupIdx].OutputColumn = outputName
			spec.Groups[groupIdx].NotNullable = outputCols[i].Typ.NotNullable
			continue
		}
		if selectDistinct {
			return "", nil, ""
		}
		fn, ok := selectExpr.Expr.(*tree.FuncExpr)
		if !ok || fn.WindowSpec != nil || len(fn.OrderBy) != 0 {
			return "", nil, ""
		}
		name := materializedViewIncrementalFunctionName(fn)
		if name != "count" && name != "sum" && name != "avg" && name != "min" && name != "max" {
			return "", nil, ""
		}
		agg := materializedViewIncrementalAggregate{Kind: name, OutputColumn: outputName}
		if fn.Type == tree.FUNC_TYPE_DISTINCT {
			// DISTINCT state uses a byte-serialized value key. Until expression
			// result types are available here, admit only a source column; an
			// arithmetic expression can produce floating signed zero even when
			// all of its source columns are integral.
			if (name != "count" && name != "sum" && name != "avg") || len(fn.Exprs) != 1 {
				return "", nil, ""
			}
			if _, directColumn := fn.Exprs[0].(*tree.UnresolvedName); !directColumn || !materializedViewIncrementalScalarSupported(fn.Exprs[0]) || !collector.collect(fn.Exprs[0]) {
				return "", nil, ""
			}
			agg.Kind = name + "_distinct"
			if name == "count" {
				agg.Kind = "count_distinct"
			}
			agg.StateIndex = len(spec.Aggregates) + 1
			agg.InputExpression = materializedViewIncrementalExprSQL(fn.Exprs[0])
			spec.Strategy = "hybrid-state"
			needsAuxiliaryState = true
		} else if name == "count" && (len(fn.Exprs) == 0 || len(fn.Exprs) == 1 && isMaterializedViewStar(fn.Exprs[0])) {
			agg.Kind = "count_star"
		} else {
			if len(fn.Exprs) != 1 || !materializedViewIncrementalScalarSupported(fn.Exprs[0]) || !collector.collect(fn.Exprs[0]) {
				return "", nil, ""
			}
			agg.InputExpression = materializedViewIncrementalExprSQL(fn.Exprs[0])
			if name == "count" {
				agg.Kind = "count_column"
			}
		}
		if agg.Kind == "count_distinct" {
			// The visible value is initialized by the normal snapshot query. Tail
			// maintenance stores exact value multiplicities in the auxiliary state
			// table and updates this column only on 0<->1 transitions.
		} else if agg.Kind == "sum_distinct" || agg.Kind == "avg_distinct" {
			if name == "avg" && materializedViewAvgSumScaleAmbiguous(outputCols[i].Typ) {
				return "", nil, ""
			}
			agg.StateSumColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_distinct_sum_%d", i))
			agg.StateCountColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_distinct_count_%d", i))
			stateCols = append(stateCols,
				materializedViewStateColumn(agg.StateSumColumn, materializedViewSumStateType(outputCols[i].Typ, name == "avg"), true),
				materializedViewStateColumn(agg.StateCountColumn, Type{Id: int32(types.T_int64)}, false))
			stateExprs = append(stateExprs,
				"sum(DISTINCT "+agg.InputExpression+")", "count(DISTINCT "+agg.InputExpression+")")
		} else if name == "avg" {
			if materializedViewAvgSumScaleAmbiguous(outputCols[i].Typ) {
				return "", nil, ""
			}
			agg.StateSumColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_avg_sum_%d", i))
			agg.StateCountColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_avg_count_%d", i))
			stateCols = append(stateCols,
				materializedViewStateColumn(agg.StateSumColumn, materializedViewSumStateType(outputCols[i].Typ, true), true),
				materializedViewStateColumn(agg.StateCountColumn, Type{Id: int32(types.T_int64)}, false))
			stateExprs = append(stateExprs, "sum("+agg.InputExpression+")", "count("+agg.InputExpression+")")
		} else if name == "sum" {
			agg.StateSumColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_sum_sum_%d", i))
			agg.StateCountColumn = materializedViewUniqueStateColumn(outputCols, fmt.Sprintf("__mo_mv_sum_count_%d", i))
			stateCols = append(stateCols,
				materializedViewStateColumn(agg.StateSumColumn, outputCols[i].Typ, true),
				materializedViewStateColumn(agg.StateCountColumn, Type{Id: int32(types.T_int64)}, false))
			stateExprs = append(stateExprs, "sum("+agg.InputExpression+")", "count("+agg.InputExpression+")")
		}
		if name == "min" || name == "max" {
			spec.Strategy = "hybrid-affected-group"
			needsAuxiliaryState = true
		}
		spec.Aggregates = append(spec.Aggregates, agg)
	}
	for _, group := range spec.Groups {
		if group.OutputColumn == "" {
			return "", nil, ""
		}
		for _, output := range outputCols {
			if strings.EqualFold(output.Name, group.OutputColumn) && !materializedViewIncrementalGroupTypeSupported(output.Typ) {
				// The delta transport currently preserves string bytes, while
				// serial_full uses binary equality. Do not admit a FAST group
				// whose SQL equality is collation-aware until the transport and
				// state key use the same collation key.
				return "", nil, ""
			}
		}
	}
	if len(spec.Aggregates) == 0 && !selectDistinct {
		return "", nil, ""
	}
	if needsAuxiliaryState && len(stateTable) > 0 {
		spec.StateTable = stateTable[0]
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
	spec.StateColumns = make([]string, len(stateCols))
	for i := range stateCols {
		spec.StateColumns[i] = stateCols[i].Name
	}
	stateRefreshSQL, ok := materializedViewRefreshSQLWithStateForMode(stmt, stateExprs, spec.StateColumns, selectDistinct, groupExprLists)
	if !ok {
		return "", nil, ""
	}
	b, err := json.Marshal(spec)
	if err != nil {
		return "", nil, ""
	}
	return base64.StdEncoding.EncodeToString(b), stateCols, stateRefreshSQL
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
	if left == nil || right == nil || len(left.Groups) != len(right.Groups) ||
		len(left.Aggregates) != len(right.Aggregates) || left.StateTable != right.StateTable {
		return false
	}
	for i := range left.Groups {
		if left.Groups[i].OutputColumn != right.Groups[i].OutputColumn ||
			left.Groups[i].NotNullable != right.Groups[i].NotNullable {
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
	return tree.StringWithOpts(expr, dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier())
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
