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
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// insertRowAliasBinding is the planner-local mapping from the names exposed by
// INSERT ... VALUES/SET AS row_alias to target table column positions. It is
// deliberately separate from catalog bindings so the alias cannot leak into
// the INSERT input or another statement.
type insertRowAliasBinding struct {
	name string
	cols map[string]insertRowAliasColumn
}

type insertRowAliasColumn struct {
	targetIdx   int
	incomingPos int
}

func lookupInsertTableColumn(tableDef *plan.TableDef, name string, lowerCaseTableNames int64) (int32, bool) {
	if tableDef == nil {
		return 0, false
	}
	// Column identifiers use the parser's column-name normalization regardless
	// of lower_case_table_names. The latter controls table/row-alias matching;
	// using it for columns makes an alias declared as `X` invisible to the
	// parser's normalized lookup key `x` when the setting is 0.
	key := normalizeInsertColumnName(name)
	if tableDef.Name2ColIndex != nil {
		if idx, ok := tableDef.Name2ColIndex[name]; ok {
			if idx >= 0 && int(idx) < len(tableDef.Cols) && tableDef.Cols[idx] != nil {
				return idx, true
			}
		}
		for candidate, idx := range tableDef.Name2ColIndex {
			if normalizeInsertColumnName(candidate) == key &&
				idx >= 0 && int(idx) < len(tableDef.Cols) && tableDef.Cols[idx] != nil {
				return idx, true
			}
		}
	}
	for i, col := range tableDef.Cols {
		if col != nil && normalizeInsertColumnName(col.Name) == key {
			return int32(i), true
		}
	}
	return 0, false
}

func normalizeInsertColumnName(name string) string {
	return tree.NewCStr(name, 1).Compare()
}

// validateInsertRowAlias checks the row alias after the target table and the
// effective INSERT column order are known. The effective order is the explicit
// INSERT list or SET list, or the visible implicit source sequence returned by
// getInsertColsForRowAlias (which retains represented generated columns).
func validateInsertRowAlias(
	ctx context.Context,
	rowAlias *tree.AliasClause,
	insertColumns []string,
	tableDef *plan.TableDef,
	targetDBName, targetTableName string,
	lowerCaseTableNames int64,
) (*insertRowAliasBinding, error) {
	if rowAlias == nil {
		return nil, nil
	}
	aliasName := tree.NewCStr(string(rowAlias.Alias), lowerCaseTableNames).Compare()
	if aliasName == "" {
		return nil, moerr.NewInvalidInput(ctx, "INSERT row alias cannot be empty")
	}
	targetName := tree.NewCStr(targetTableName, lowerCaseTableNames).Compare()
	if aliasName == targetName {
		return nil, moerr.NewInvalidInputf(ctx,
			"row alias '%s' conflicts with target table '%s'", rowAlias.Alias, targetTableName)
	}
	if tableDef == nil {
		return nil, moerr.NewInvalidInput(ctx, "INSERT row alias has no target table")
	}
	if len(rowAlias.Cols) > 0 && len(rowAlias.Cols) != len(insertColumns) {
		return nil, moerr.NewInvalidInputf(ctx,
			"INSERT row alias column list has %d entries, but the INSERT has %d columns",
			len(rowAlias.Cols), len(insertColumns))
	}

	binding := &insertRowAliasBinding{
		name: aliasName,
		cols: make(map[string]insertRowAliasColumn, len(insertColumns)),
	}
	for i, targetColumn := range insertColumns {
		if targetColumn == "" {
			return nil, moerr.NewInvalidInput(ctx, "INSERT row alias contains an empty target column")
		}
		targetKey := normalizeInsertColumnName(targetColumn)
		key := targetKey
		if len(rowAlias.Cols) > 0 {
			key = normalizeInsertColumnName(string(rowAlias.Cols[i]))
		}
		if key == "" {
			return nil, moerr.NewInvalidInput(ctx, "INSERT row alias column cannot be empty")
		}
		if _, duplicate := binding.cols[key]; duplicate {
			return nil, moerr.NewErrDupFieldName(ctx, key)
		}
		idx, ok := lookupInsertTableColumn(tableDef, targetColumn, lowerCaseTableNames)
		if !ok || tableDef.Cols[idx].Hidden {
			return nil, moerr.NewBadFieldErrorf(ctx,
				"invalid input: column '%s' does not exist", targetColumn)
		}
		binding.cols[key] = insertRowAliasColumn{
			targetIdx:   int(idx),
			incomingPos: int(idx),
		}
	}

	// A row alias is never database-qualified. Database qualification is
	// validated while each RHS reference is bound; keep this argument here so
	// syntax validation has one shared call site for modern and fallback plans.
	_ = targetDBName
	return binding, nil
}

func validateOndupUpdateTargets(
	ctx context.Context,
	updates tree.UpdateExprs,
	tableDef *plan.TableDef,
	targetDBName, targetTableName string,
	lowerCaseTableNames int64,
) error {
	if tableDef == nil {
		return moerr.NewInvalidInput(ctx, "ON DUPLICATE KEY UPDATE has no target table")
	}
	for _, update := range updates {
		if update == nil {
			continue
		}
		if len(update.Names) == 0 || update.Names[0] == nil {
			return moerr.NewInvalidInput(ctx, "ON DUPLICATE KEY UPDATE has no target column")
		}
		if err := validateInsertColumnQualifiers(
			ctx, update.Names, targetDBName, targetTableName, lowerCaseTableNames,
		); err != nil {
			return err
		}
		colIdx, ok := lookupInsertTableColumn(tableDef, update.Names[0].ColName(), lowerCaseTableNames)
		if !ok || tableDef.Cols[colIdx].Hidden {
			return moerr.NewBadFieldErrorf(ctx,
				"invalid input: column '%s' does not exist", update.Names[0].ColNameOrigin())
		}
		if tableDef.Cols[colIdx].GeneratedCol != nil {
			if _, isDefault := update.Expr.(*tree.DefaultVal); !isDefault {
				return moerr.NewInvalidInputf(ctx,
					"the value specified for generated column '%s' in table '%s' is not allowed",
					tableDef.Cols[colIdx].Name, tableDef.Name)
			}
		}
	}
	return nil
}

const odkuRowAliasSubqueryCause = "row-alias subqueries in on duplicate key update cannot be evaluated before duplicate-key action"

// This is an AST-only gate. Invalid names/types in a rejected RHS subquery
// must not replace the deterministic error, and unreachable CASE branches and
// no-key UPDATE arms must be checked without binding or executing them.
func validateRowAliasUpdateSubqueries(ctx context.Context, updates tree.UpdateExprs) error {
	for _, update := range updates {
		if update != nil && valueExprContainsSubquery(update.Expr) {
			return moerr.NewUnsupportedDML(ctx, odkuRowAliasSubqueryCause)
		}
	}
	return nil
}

func (binding *insertRowAliasBinding) remapIncomingPositions(ctx context.Context, tableDef *plan.TableDef, colName2Idx map[string]int32) error {
	if binding == nil {
		return nil
	}
	for name, column := range binding.cols {
		if column.targetIdx < 0 || column.targetIdx >= len(tableDef.Cols) {
			return moerr.NewInvalidInputf(ctx, "row alias column '%s' has no target position", name)
		}
		targetName := tableDef.Cols[column.targetIdx].Name
		position, ok := colName2Idx[tableDef.Name+"."+targetName]
		if !ok {
			return moerr.NewBadFieldErrorf(ctx,
				"invalid input: column '%s' does not exist", targetName)
		}
		column.incomingPos = int(position)
		binding.cols[name] = column
	}
	return nil
}

// use for on duplicate key update clause:  eg: insert into t1 values(1,1),(2,2) on duplicate key update a = a + abs(b), b = values(b)-2
func NewOndupUpdateBinder(
	sysCtx context.Context,
	builder *QueryBuilder,
	ctx *BindContext,
	scanTag, selectTag int32,
	tableDef *plan.TableDef,
	targetDBName, targetTableName string,
	lowerCaseTableNames int64,
	rowAliases ...*insertRowAliasBinding,
) *OndupUpdateBinder {
	b := &OndupUpdateBinder{
		scanTag:             scanTag,
		selectTag:           selectTag,
		tableDef:            tableDef,
		targetDBName:        targetDBName,
		targetTableName:     targetTableName,
		lowerCaseTableNames: lowerCaseTableNames,
	}
	if len(rowAliases) > 0 {
		b.rowAlias = rowAliases[0]
	}
	b.hasEnumOrSet = slices.ContainsFunc(tableDef.Cols, func(col *plan.ColDef) bool {
		return col != nil && isEnumOrSetPlanType(&col.Typ)
	})
	b.sysCtx = sysCtx
	b.builder = builder
	// The conflict row is a lexical owner. Nested subqueries capture this
	// assignment image, rather than the incoming INSERT projection.
	b.ctx = NewBindContext(builder, ctx)
	b.ctx.binder = b
	b.ctx.bindingByTag[scanTag] = &Binding{tag: scanTag}
	b.ctx.bindingByTag[selectTag] = &Binding{tag: selectTag}
	b.impl = b

	return b
}

func (b *OndupUpdateBinder) BindExpr(astExpr tree.Expr, depth int32, isRoot bool) (*plan.Expr, error) {
	if funcExpr, ok := astExpr.(*tree.FuncExpr); ok {
		funcRef, ok := funcExpr.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok {
			return nil, moerr.NewNYIf(b.GetContext(), "function expr '%v'", astExpr)
		}

		if funcRef.ColName() == "values" {

			if len(funcExpr.Exprs) != 1 {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "column '%s' does not exist", funcExpr.Exprs)
			}

			col, ok := funcExpr.Exprs[0].(*tree.UnresolvedName)
			if !ok {
				return nil, moerr.NewInvalidInputf(b.GetContext(), "column '%s' does not exist", funcExpr.Exprs[0])
			}
			if err := validateInsertColumnQualifiers(
				b.GetContext(), []*tree.UnresolvedName{col}, b.targetDBName, b.targetTableName, b.lowerCaseTableNames,
			); err != nil {
				return nil, err
			}

			colName := col.ColName()
			idx, ok := lookupInsertTableColumn(b.tableDef, colName, b.lowerCaseTableNames)
			if !ok || (b.rowAlias != nil && b.tableDef.Cols[idx].Hidden) {
				return nil, moerr.NewBadFieldErrorf(b.GetContext(), "invalid input: column '%s' does not exist", col.ColNameOrigin())
			}
			return b.makeColRef(int(idx), int(idx), depth, col, colName, b.selectTag)
		}
	}

	if b.hasEnumOrSet {
		b.readOperandLabels(astExpr)
	}
	return b.baseBindExpr(astExpr, depth, isRoot)
}

func (b *OndupUpdateBinder) BindAssignmentExpr(astExpr tree.Expr, target Type) (*plan.Expr, error) {
	if b.hasEnumOrSet {
		b.assignsEnumOrSet = isEnumOrSetPlanType(&target)
		b.inspectColumns(astExpr)
		if isTextPlanType(&target) {
			b.readLabels(readsText, astExpr)
		}
	}
	if !useNumericAssignmentContext(target, b.builder.isInsertIgnore) {
		return b.BindExpr(astExpr, 0, true)
	}
	if isPreparedAssignmentParam(b.builder, astExpr) {
		return b.BindExpr(astExpr, 0, true)
	}
	if subquery, ok := scalarSubqueryExpr(astExpr); ok && !subquery.Exists {
		previousSubqueryTarget := b.numericSubqueryTarget
		b.numericSubqueryTarget = &target
		defer func() { b.numericSubqueryTarget = previousSubqueryTarget }()
		return b.baseBindExpr(astExpr, 0, true)
	}
	return b.bindNumericExprWithContext(astExpr, 0, &target)
}

func scalarSubqueryExpr(astExpr tree.Expr) (*tree.Subquery, bool) {
	for {
		switch expr := astExpr.(type) {
		case *tree.ParenExpr:
			astExpr = expr.Expr
		case *tree.Subquery:
			return expr, true
		default:
			return nil, false
		}
	}
}

func (b *OndupUpdateBinder) BindColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	if b.rowAlias == nil {
		// Preserve main's legacy ODKU name resolution and error precedence.
		if err := validateInsertColumnQualifiers(b.GetContext(), []*tree.UnresolvedName{astExpr},
			b.targetDBName, b.targetTableName, b.lowerCaseTableNames); err != nil {
			return nil, err
		}
		colName := astExpr.ColName()
		idx, ok := b.tableDef.Name2ColIndex[colName]
		if !ok {
			return nil, moerr.NewBadFieldErrorf(b.GetContext(), "invalid input: column '%s' does not exist", astExpr.ColNameOrigin())
		}
		return b.makeColRef(int(idx), int(idx), depth, astExpr, colName, b.scanTag)
	}
	colName := astExpr.ColName()
	tableName := astExpr.TblName()
	dbName := astExpr.DbName()
	targetTableName := tree.NewCStr(b.targetTableName, b.lowerCaseTableNames).Compare()
	targetDBName := tree.NewCStr(b.targetDBName, b.lowerCaseTableNames).Compare()
	normalizedTableName := tree.NewCStr(tableName, b.lowerCaseTableNames).Compare()
	normalizedDBName := tree.NewCStr(dbName, b.lowerCaseTableNames).Compare()

	if b.rowAlias != nil && normalizedTableName == b.rowAlias.name {
		if dbName != "" {
			return nil, moerr.NewInvalidInputf(b.GetContext(),
				"row alias '%s' cannot be database-qualified", astExpr.TblNameOrigin())
		}
		column, ok := b.rowAlias.cols[normalizeInsertColumnName(colName)]
		if !ok {
			return nil, moerr.NewBadFieldErrorf(b.GetContext(),
				"invalid input: column '%s' does not exist", astExpr.ColNameOrigin())
		}
		return b.makeColRef(column.targetIdx, column.incomingPos, depth, astExpr, colName, b.selectTag)
	}
	if depth == 0 {
		if err := validateInsertColumnQualifiers(b.GetContext(), []*tree.UnresolvedName{astExpr},
			b.targetDBName, b.targetTableName, b.lowerCaseTableNames); err != nil {
			return nil, err
		}
	}
	if tableName != "" {
		if normalizedTableName != targetTableName || (dbName != "" && normalizedDBName != targetDBName) {
			// At a correlated depth, let the ordinary parent chain resolve a
			// local/outer subquery table before reporting this ODKU scope as
			// missing. At depth zero no other table is legal in this scope.
			if depth > 0 {
				return b.bindOuterColRef(astExpr, depth, isRoot)
			}
			return nil, moerr.NewInvalidInputf(b.GetContext(),
				"missing FROM-clause entry for table '%s'", astExpr.TblNameOrigin())
		}
		idx, ok := lookupInsertTableColumn(b.tableDef, colName, b.lowerCaseTableNames)
		if !ok || (b.rowAlias != nil && b.tableDef.Cols[idx].Hidden) {
			return nil, moerr.NewBadFieldErrorf(b.GetContext(),
				"invalid input: column '%s' does not exist", astExpr.ColNameOrigin())
		}
		return b.makeColRef(int(idx), int(idx), depth, astExpr, colName, b.scanTag)
	}

	if b.rowAlias != nil {
		aliasKey := normalizeInsertColumnName(colName)
		_, incoming := b.rowAlias.cols[aliasKey]
		targetIdx, target := lookupInsertTableColumn(b.tableDef, colName, b.lowerCaseTableNames)
		if incoming && target && !b.tableDef.Cols[targetIdx].Hidden {
			return nil, moerr.NewInvalidInputf(b.GetContext(),
				"ambiguous column reference '%s'", astExpr.ColNameOrigin())
		}
		if incoming {
			column := b.rowAlias.cols[aliasKey]
			return b.makeColRef(column.targetIdx, column.incomingPos, depth, astExpr, colName, b.selectTag)
		}
	}

	if idx, ok := lookupInsertTableColumn(b.tableDef, colName, b.lowerCaseTableNames); ok && (b.rowAlias == nil || !b.tableDef.Cols[idx].Hidden) {
		return b.makeColRef(int(idx), int(idx), depth, astExpr, colName, b.scanTag)
	}
	if depth > 0 {
		return b.bindOuterColRef(astExpr, depth, isRoot)
	}

	return nil, moerr.NewBadFieldErrorf(b.GetContext(),
		"invalid input: column '%s' does not exist", astExpr.ColNameOrigin())
}

// bindOuterColRef skips a parent context that points back to this same binder.
// The conflict-row scope owns a nested context, while its caller may also
// temporarily install this binder on the parent during RHS binding.
func (b *OndupUpdateBinder) bindOuterColRef(astExpr *tree.UnresolvedName, depth int32, isRoot bool) (*plan.Expr, error) {
	if b.ctx == nil {
		return b.baseBindColRef(astExpr, depth, isRoot)
	}
	scope := *b.ctx
	for scope.parent != nil && (scope.parent.binder == nil || scope.parent.binder == b) {
		scope.parent = scope.parent.parent
	}
	outer := b.baseBinder
	outer.ctx = &scope
	expr, err := outer.baseBindColRef(astExpr, depth, isRoot)
	if scope.isCorrelated {
		b.ctx.isCorrelated = true
	}
	return expr, err
}

func (b *OndupUpdateBinder) makeColRef(targetIdx, colPos int, depth int32, ref *tree.UnresolvedName, name string, relPos int32) (*plan.Expr, error) {
	expr := &plan.Expr{Typ: b.tableDef.Cols[targetIdx].Typ}
	if depth == 0 {
		expr.Expr = &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: relPos,
			ColPos: int32(colPos),
			Name:   name,
		}}
	} else {
		expr.Expr = &plan.Expr_Corr{Corr: &plan.CorrColRef{
			RelPos: relPos,
			ColPos: int32(colPos),
			Depth:  depth,
		}}
	}
	read := b.columnReads[ref]
	if read == readsNumber {
		return expr, nil
	}
	label, err := makeEnumOrSetDisplayValue(b.GetContext(), expr)
	if err == nil && read == readsText && label.Typ.CollationCoercibilitySet {
		// The number has no collation. The label keeps its own one against string
		// literals, but gives way to the collation of any text column, so that it
		// can take the place of the number without an illegal mix of collations.
		label.Typ.CollationCoercibility = 3
	}
	return label, err
}

// odkuColumnRead tells how an ENUM or SET column is read.
type odkuColumnRead uint8

const (
	readsNumber odkuColumnRead = iota
	readsText
	// readsComparedLabel keeps the collation of the column, as SELECT does.
	readsComparedLabel
)

// labelFunction is a function that takes text in its first arguments.
type labelFunction struct {
	arguments     int
	returnsNumber bool
}

var labelFunctions = map[string]labelFunction{
	"concat":           {arguments: math.MaxInt},
	"concat_ws":        {arguments: math.MaxInt},
	"replace":          {arguments: math.MaxInt},
	"trim":             {arguments: math.MaxInt},
	"ltrim":            {arguments: 1},
	"rtrim":            {arguments: 1},
	"upper":            {arguments: 1},
	"ucase":            {arguments: 1},
	"lower":            {arguments: 1},
	"lcase":            {arguments: 1},
	"left":             {arguments: 1},
	"right":            {arguments: 1},
	"substring":        {arguments: 1},
	"substr":           {arguments: 1},
	"substring_index":  {arguments: 2},
	"length":           {arguments: 1, returnsNumber: true},
	"octet_length":     {arguments: 1, returnsNumber: true},
	"char_length":      {arguments: 1, returnsNumber: true},
	"character_length": {arguments: 1, returnsNumber: true},
	"find_in_set":      {arguments: 2, returnsNumber: true},
}

func findLabelFunction(expr *tree.FuncExpr) (labelFunction, bool) {
	name := numericAstFunctionName(expr)
	if expr.IsGeneric && mysqlparser.IsSQLModeSensitiveFunctionName(name) {
		// SUBSTR (e) with a space calls a user-defined function.
		return labelFunction{}, false
	}
	function, ok := labelFunctions[name]
	return function, ok
}

func isTextPlanType(typ *Type) bool {
	return types.T(typ.Id).IsMySQLString() || types.T(typ.Id).IsRune()
}

// readOperandLabels marks the operands of expr whose labels are read: text
// arguments, and a column that is compared with string literals. An ENUM or SET
// target stores a number without a check of its range, so the functions in its
// assignment are left alone.
func (b *OndupUpdateBinder) readOperandLabels(expr tree.Expr) {
	switch e := expr.(type) {
	case *tree.FuncExpr:
		if function, ok := findLabelFunction(e); ok && !b.assignsEnumOrSet {
			b.readLabels(readsText, e.Exprs[:min(function.arguments, len(e.Exprs))]...)
		}
	case *tree.ComparisonExpr:
		switch e.Op {
		case tree.EQUAL, tree.NOT_EQUAL:
			if column, _ := bareColumn(e.Left); column != nil && isStringLiteral(e.Right) {
				b.readLabels(readsComparedLabel, e.Left)
			} else if column, _ := bareColumn(e.Right); column != nil && isStringLiteral(e.Left) {
				b.readLabels(readsComparedLabel, e.Right)
			}
		case tree.IN:
			list, ok := unwrapParenExpr(e.Right).(*tree.Tuple)
			column, _ := bareColumn(e.Left)
			if ok && column != nil && !slices.ContainsFunc(list.Exprs, func(item tree.Expr) bool { return !isStringLiteral(item) }) {
				b.readLabels(readsComparedLabel, e.Left)
			}
		}
	}
}

func isStringLiteral(expr tree.Expr) bool {
	literal, ok := unwrapParenExpr(expr).(*tree.NumVal)
	return ok && literal.ValType == tree.P_char
}

// bareColumn returns the column of an operand that is only a column or VALUES().
func bareColumn(expr tree.Expr) (column *tree.UnresolvedName, isValues bool) {
	expr = unwrapParenExpr(expr)
	if fn, ok := expr.(*tree.FuncExpr); ok && len(fn.Exprs) == 1 && numericAstFunctionName(fn) == "values" {
		expr, isValues = fn.Exprs[0], true
	}
	column, _ = expr.(*tree.UnresolvedName)
	return column, isValues
}

// inspectColumns looks for ENUM columns with different collations, and keeps
// the numbers of the columns that NULLIF and CASE e WHEN compare. The base
// binder turns both into comparisons that share the column with other
// comparisons or with the result.
func (b *OndupUpdateBinder) inspectColumns(astExpr tree.Expr) {
	b.mixesCollations = false
	var enum *Type
	walkGroupingSetOrderByExpr(astExpr, func(expr tree.Expr) bool {
		if column, isValues := bareColumn(expr); column != nil {
			if typ := b.columnType(column, isValues); typ != nil && isEnumPlanType(typ) {
				b.mixesCollations = b.mixesCollations || enum != nil && enum.EnumCollation != typ.EnumCollation
				enum = typ
			}
			return false
		}
		var operands []tree.Expr
		switch e := expr.(type) {
		case *tree.FuncExpr:
			if numericAstFunctionName(e) == "nullif" {
				operands = e.Exprs
			}
		case *tree.CaseExpr:
			if e.Expr != nil {
				operands = append(operands, e.Expr)
				for _, when := range e.Whens {
					operands = append(operands, when.Cond)
				}
			}
		}
		for _, operand := range operands {
			if column, _ := bareColumn(operand); column != nil {
				b.setColumnRead(column, readsNumber)
			}
		}
		return true
	})
}

// setColumnRead decides how a column is read. The first decision stays.
func (b *OndupUpdateBinder) setColumnRead(column *tree.UnresolvedName, read odkuColumnRead) {
	if b.columnReads == nil {
		b.columnReads = make(map[*tree.UnresolvedName]odkuColumnRead)
	}
	if _, decided := b.columnReads[column]; !decided {
		b.columnReads[column] = read
	}
}

// readLabels makes each operand that is surely text read the labels of its ENUM
// and SET columns. Every other operand keeps the stored number.
func (b *OndupUpdateBinder) readLabels(read odkuColumnRead, operands ...tree.Expr) {
	if read == readsText && b.mixesCollations {
		return
	}
	for _, operand := range operands {
		if columns, ok := b.labelColumns(operand, nil); ok {
			for _, column := range columns {
				b.setColumnRead(column, read)
			}
		}
	}
}

// labelColumns appends the ENUM and SET columns that can become the result of
// expr. It reports false unless every possible result is such a column, a text
// column, a string literal, NULL, or the result of a text function.
func (b *OndupUpdateBinder) labelColumns(expr tree.Expr, columns []*tree.UnresolvedName) ([]*tree.UnresolvedName, bool) {
	if column, isValues := bareColumn(expr); column != nil {
		typ := b.columnType(column, isValues)
		if typ != nil && isEnumOrSetPlanType(typ) {
			return append(columns, column), true
		}
		return columns, typ != nil && isTextPlanType(typ)
	}
	var results []tree.Expr
	switch e := unwrapParenExpr(expr).(type) {
	case *tree.NumVal:
		return columns, e.ValType == tree.P_char || e.ValType == tree.P_null
	case *tree.CaseExpr:
		for _, when := range e.Whens {
			results = append(results, when.Val)
		}
		if e.Else != nil {
			results = append(results, e.Else)
		}
	case *tree.FuncExpr:
		switch numericAstFunctionName(e) {
		case "ifnull", "coalesce":
			results = e.Exprs
		case "if", "iff":
			results = e.Exprs[min(1, len(e.Exprs)):]
		default:
			function, ok := findLabelFunction(e)
			return columns, ok && !function.returnsNumber
		}
	default:
		return columns, false
	}
	for _, result := range results {
		var ok bool
		if columns, ok = b.labelColumns(result, columns); !ok {
			return columns, false
		}
	}
	return columns, len(results) > 0
}

// columnType returns the type of a column of the target table, or nil.
func (b *OndupUpdateBinder) columnType(name *tree.UnresolvedName, isValues bool) *Type {
	idx, ok := int32(0), false
	// The row alias can give the name of one column to another one, but VALUES()
	// always names a column of the target table.
	if b.rowAlias != nil && !isValues {
		table := tree.NewCStr(name.TblName(), b.lowerCaseTableNames).Compare()
		if table == "" || table == b.rowAlias.name {
			var column insertRowAliasColumn
			column, ok = b.rowAlias.cols[normalizeInsertColumnName(name.ColName())]
			idx = int32(column.targetIdx)
		}
	}
	if !ok {
		if idx, ok = lookupInsertTableColumn(b.tableDef, name.ColName(), b.lowerCaseTableNames); !ok {
			return nil
		}
	}
	return &b.tableDef.Cols[idx].Typ
}

func (b *OndupUpdateBinder) BindAggFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind agregate functions '%s'", funcName)
}

func (b *OndupUpdateBinder) BindWinFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind window functions '%s'", funcName)
}

func (b *OndupUpdateBinder) BindSubquery(astExpr *tree.Subquery, isRoot bool) (*plan.Expr, error) {
	// SQL UDF expansion can introduce subqueries after the whole-RHS AST gate.
	if b.rowAlias != nil {
		return nil, moerr.NewUnsupportedDML(b.GetContext(), odkuRowAliasSubqueryCause)
	}
	return b.baseBindSubquery(astExpr, isRoot)
}

func (b *OndupUpdateBinder) BindTimeWindowFunc(funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	return nil, moerr.NewInvalidInputf(b.GetContext(), "cannot bind time window functions '%s'", funcName)
}
