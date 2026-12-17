// Copyright 2026 Matrix Origin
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
	"strings"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// finalizeAlterCopyGenerated binds user-supplied expressions in the final
// schema. Untouched definitions use their original catalog coordinates.
func finalizeAlterCopyGenerated(
	cctx CompilerContext, old, target *TableDef, ids map[uint64]*ColDef,
	fresh map[string]*tree.ColumnTableDef,
) error {
	ctx := cctx.GetContext()
	positions := alterCopyGeneratedPositions(old, target, ids)
	sources := make(map[int]*ColDef, len(positions))
	for i, dst := range positions {
		if dst >= 0 {
			sources[int(dst)] = old.Cols[i]
		}
	}
	for i, col := range target.Cols {
		if col.GeneratedCol == nil {
			continue
		}
		if spec := fresh[col.Name]; spec != nil {
			bound, err := buildGeneratedExpr(spec, col.Typ, target.Cols, ctx)
			if err != nil {
				return err
			}
			col.GeneratedCol = bound
			continue
		}
		if col.GeneratedCol.Expr == nil {
			return moerr.NewInternalErrorf(ctx, "missing fresh generated column specification for %s", col.Name)
		}
		src := sources[i]
		if src.GetGeneratedCol().GetExpr() == nil {
			return moerr.NewInternalErrorf(ctx, "missing original generated column %s", col.Name)
		}
		gen := DeepCopyGeneratedCol(src.GeneratedCol)
		var err error
		gen.OriginString, err = generatedColumnOrigin(ctx, src, old.Cols)
		if err != nil {
			return err
		}
		retyped := false
		if err := visitGeneratedColumnRefs(gen.Expr, func(ref *plan.ColRef, _ *Expr) error {
			pos := ref.ColPos
			if ref.RelPos != 0 || pos < 0 || int(pos) >= len(positions) || positions[pos] < 0 {
				return moerr.NewInvalidInputf(ctx, "missing dependency of generated column '%s'", col.Name)
			}
			ref.ColPos = positions[pos]
			retyped = retyped || !alterCopyTypeValueUnchanged(old.Cols[pos], target.Cols[ref.ColPos], true)
			return nil
		}); err != nil {
			return err
		}
		if retyped {
			gen.Expr, _, err = rebindAlterCopyGeneratedExpr(ctx, gen.Expr, target.Cols)
			if err != nil {
				return err
			}
			gen.Expr, err = makePlan2AssignmentCastExpr(ctx, gen.Expr, col.Typ)
			if err != nil {
				return err
			}
		}
		col.GeneratedCol = gen
	}
	// Inspect the completed graph, including chains of freshly bound columns.
	generated := make([]bool, len(target.Cols))
	for i, col := range target.Cols {
		generated[i] = col.GeneratedCol != nil
	}
	for i, col := range target.Cols {
		if gen := col.GeneratedCol; gen != nil {
			if exprReferencesColumn(gen.Expr, col.Name, target.Cols) {
				return moerr.NewInvalidInputf(ctx, "generated column '%s' has a circular dependency", col.Name)
			}
			if err := validateNoForwardGenRef(ctx, gen.Expr, i, target.Cols, generated); err != nil {
				if cycle := checkGeneratedColCycle(ctx, target, col.Name, gen.Expr); cycle != nil {
					return cycle
				}
				return err
			}
			if err := checkGeneratedExprReferences(ctx, gen.Expr, col.Name, target.Cols, make(map[int32]bool)); err != nil {
				return err
			}
		}
	}
	return nil
}

func alterCopyGeneratedPositions(old, target *TableDef, ids map[uint64]*ColDef) []int32 {
	byName := make(map[string]int32, len(target.Cols))
	for i, col := range target.Cols {
		byName[col.Name] = int32(i)
	}
	positions := make([]int32, len(old.Cols))
	for i, col := range old.Cols {
		positions[i] = -1
		if mapped := ids[col.ColId]; mapped != nil {
			if pos, ok := byName[mapped.Name]; ok && target.Cols[pos].ColId == col.ColId {
				positions[i] = pos
			}
		}
	}
	return positions
}

// Rebind a changed tree using the original argument types to identify the
// DECIMAL coercions. A widened operand can make its old exact cast lossy.
func rebindAlterCopyGeneratedExpr(ctx context.Context, expr *Expr, cols []*ColDef) (*Expr, bool, error) {
	return rebindAlterCopyGeneratedNode(ctx, expr, cols, false)
}

func rebindAlterCopyGeneratedNode(ctx context.Context, expr *Expr, cols []*ColDef, operand bool) (*Expr, bool, error) {
	if operand {
		if source := catalogExactCastSource(expr); source != nil {
			rebound, changed, err := rebindAlterCopyGeneratedNode(ctx, source, cols, false)
			if changed || err != nil {
				return rebound, changed, err
			}
			return expr, false, nil
		}
	}
	if ref := expr.GetCol(); ref != nil {
		typ := cols[ref.ColPos].Typ
		if isSetPlanType(&typ) && expr.Typ.Id == typ.Id && !isSetPlanType(&expr.Typ) {
			// The numeric binder deliberately exposes SET as a raw bitmap.
			typ.Enumvalues, typ.EnumEncoding, typ.EnumCollation = "", 0, 0
		}
		if proto.Equal(&expr.Typ, &typ) {
			return expr, false, nil
		}
		updated := *expr
		updated.Typ = typ
		return &updated, true, nil
	}
	list, fn := expr.GetList(), expr.GetF()
	if list == nil && fn == nil {
		return expr, false, nil
	}
	args := fn.GetArgs()
	if list != nil {
		args = list.List
	}
	cast := fn != nil && catalogCastFunction(fn.Func.ObjName)
	rebound := make([]*Expr, len(args))
	changed := false
	for i, arg := range args {
		item, updated, err := rebindAlterCopyGeneratedNode(ctx, arg, cols, !cast && (fn != nil || operand))
		if err != nil {
			return nil, false, err
		}
		rebound[i], changed = item, changed || updated
	}
	if !changed {
		return expr, false, nil
	}
	if list != nil {
		if operand {
			for i, arg := range rebound {
				if arg == args[i] {
					rebound[i] = catalogBinderOperand(DeepCopyExpr(arg))
				}
			}
		}
		updated, newList := *expr, *list
		newList.List = rebound
		updated.Expr = &plan.Expr_List{List: &newList}
		return &updated, true, nil
	}
	var updated *Expr
	var err error
	switch fn.Func.ObjName {
	case moEnumCastIndexToValueFun, moSetCastIndexToValueFun:
		if !validMySQLSpecialDisplayCall(fn) || !isEnumOrSetPlanType(&rebound[1].Typ) {
			return nil, false, moerr.NewNotSupported(ctx, "changing a generated column's ENUM or SET display operand")
		}
		updated, err = makeEnumOrSetDisplayValue(ctx, rebound[1])
	case moEnumCastValueToIndexFun, moEnumCastIndexValueToIndexFun,
		moSetCastValueToIndexFun, moSetCastIndexValueToIndexFun:
		// These wrappers encode an assignment domain. Rebuild any embedded
		// source-domain arguments while keeping the assignment domain.
		if !isEnumOrSetPlanType(&expr.Typ) || len(rebound) < 2 ||
			fn.Args[0].GetLit().GetSval() != expr.Typ.Enumvalues {
			return nil, false, moerr.NewNotSupported(ctx, "changing a generated column's ENUM or SET conversion operand")
		}
		updated, err = makePlan2AssignmentCastExpr(ctx, DeepCopyExpr(rebound[1]), expr.Typ)
	default:
		if cast {
			updated, err = rebindCatalogCast(ctx, expr, fn, rebound)
		} else {
			for i, arg := range rebound {
				if arg == args[i] {
					rebound[i] = catalogBinderOperand(DeepCopyExpr(arg))
				} else {
					rebound[i] = DeepCopyExpr(arg)
				}
			}
			updated, err = bindCatalogFunction(ctx, expr, fn, rebound)
		}
	}
	return updated, true, err
}

func alterCopyGeneratedExprEqual(src, dst *Expr, positions []int32) bool {
	ctx := context.Background()
	src, dst = DeepCopyExpr(src), DeepCopyExpr(dst)
	if err := visitGeneratedColumnRefs(src, func(ref *plan.ColRef, _ *Expr) error {
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(positions) || positions[ref.ColPos] < 0 {
			return moerr.NewInternalError(ctx, "invalid original generated column reference")
		}
		ref.ColPos, ref.Name = positions[ref.ColPos], ""
		return nil
	}); err != nil {
		return false
	}
	_ = visitGeneratedColumnRefs(dst, func(ref *plan.ColRef, _ *Expr) error {
		ref.Name = ""
		return nil
	})
	return proto.Equal(src, dst)
}

// AlterCopyPreservedGeneratedColumns identifies destination columns whose
// values survive the COPY under the supplied recomputation set.
func AlterCopyPreservedGeneratedColumns(qry *plan.AlterTable, recompute map[string]bool) map[string]bool {
	old, target := qry.TableDef, qry.CopyTableDef
	ctx := initAlterTableContext(old, target, qry.Database)
	for _, col := range old.Cols {
		if mapped := qry.ChangeTblColIdMap[col.ColId]; mapped != nil {
			ctx.alterColMap[mapped.Name] = selectExpr{sexprType: exprColumnName, sexprStr: col.Name}
		}
	}
	ctx.changColDefMap = qry.ChangeTblColIdMap
	ctx.recomputeGenerated = recompute
	return alterCopyPreservedGeneratedColumns(old, target, ctx)
}

// alterCopyPreservedGeneratedColumns identifies materialized values that can be
// copied without recomputing their expression. Both STORED and VIRTUAL columns
// are materialized on write. Use original dependency positions because ALTER
// may have reordered columns in the intermediate copy definition.
func alterCopyPreservedGeneratedColumns(old, target *TableDef, alterCtx *AlterTableContext) map[string]bool {
	result := make(map[string]bool)
	positions := alterCopyGeneratedPositions(old, target, alterCtx.changColDefMap)
	// 0 unknown, 1 visiting, 2 unchanged, 3 changed or unprovable.
	state := make([]uint8, len(old.Cols))
	var unchanged func(int32) bool
	var expressionUnchanged func(*plan.Expr) bool
	expressionUnchanged = func(expr *plan.Expr) bool {
		if expr == nil {
			return false
		}
		switch e := expr.Expr.(type) {
		case *plan.Expr_Col:
			return e.Col != nil && e.Col.RelPos == 0 && unchanged(e.Col.ColPos)
		case *plan.Expr_F:
			if e.F == nil {
				return false
			}
			for _, arg := range e.F.Args {
				if !expressionUnchanged(arg) {
					return false
				}
			}
			return true
		case *plan.Expr_List:
			if e.List == nil {
				return false
			}
			for _, arg := range e.List.List {
				if !expressionUnchanged(arg) {
					return false
				}
			}
			return true
		case *plan.Expr_Lit, *plan.Expr_Vec, *plan.Expr_Max, *plan.Expr_T:
			return true
		default:
			return false
		}
	}
	unchanged = func(pos int32) bool {
		if pos < 0 || int(pos) >= len(old.Cols) {
			return false
		}
		if state[pos] != 0 {
			return state[pos] == 2
		}
		state[pos] = 1
		defer func() {
			if state[pos] == 1 {
				state[pos] = 3
			}
		}()
		src := old.Cols[pos]
		if src == nil || src.Hidden || src.ColId == UnKnownColId {
			return false
		}
		mapped := alterCtx.changColDefMap[src.ColId]
		if mapped == nil {
			return false
		}
		dst := FindColumn(target.Cols, mapped.Name)
		if dst == nil || dst.Hidden || dst.ColId != src.ColId || dst.Seqnum != src.Seqnum {
			return false
		}
		source, ok := alterCtx.alterColMap[dst.Name]
		if !ok || source.sexprType != exprColumnName || !sqlcompat.EqualFold(source.sexprStr, src.Name) {
			return false
		}
		if !alterCopyTypeValueUnchanged(src, dst, true) {
			return false
		}
		// An ordinary destination reads the materialized source value. Only a
		// generated destination depends on the expression and its inputs.
		if gen := dst.GeneratedCol; gen != nil && (src.GeneratedCol == nil ||
			src.GeneratedCol.IsStored != gen.IsStored || src.GeneratedCol.OriginString != gen.OriginString ||
			alterCtx.recomputeGenerated[src.Name] ||
			!expressionUnchanged(src.GeneratedCol.Expr) ||
			!alterCopyGeneratedExprEqual(src.GeneratedCol.Expr, gen.Expr, positions)) {
			return false
		}
		state[pos] = 2
		return true
	}
	for i, col := range old.Cols {
		if col != nil && col.GeneratedCol != nil && unchanged(int32(i)) {
			result[alterCtx.changColDefMap[col.ColId].Name] = true
		}
	}
	return result
}

// A contextual keyword that already parses as a column never needed
// recovery. Checking this independently of the whole expression avoids
// comparing released decimal coercions against today's binder.
func generatedKeywordIsBareColumn(ctx context.Context, word string) bool {
	stmt, err := mysql.ParseOne(ctx, "SELECT "+word, 1)
	if err != nil {
		return false
	}
	defer stmt.Free()
	selectStmt, ok := stmt.(*tree.Select)
	if !ok {
		return false
	}
	clause, ok := selectStmt.Select.(*tree.SelectClause)
	if !ok || len(clause.Exprs) != 1 {
		return false
	}
	ref, ok := clause.Exprs[0].Expr.(*tree.UnresolvedName)
	return ok && ref.NumParts == 1 && sqlcompat.EqualFold(ref.ColName(), word)
}

// generatedColumnOrigin repairs older formatter output only when the bound
// tree references a keyword. Verify the recovered spelling against the bound
// expression so a literal NULL (even next to a column named NULL) stays literal.
func generatedColumnOrigin(ctx context.Context, col *ColDef, cols []*ColDef) (string, error) {
	gen := col.GeneratedCol
	origin := gen.OriginString
	names := make(map[string]string)
	if err := visitGeneratedColumnRefs(gen.Expr, func(ref *plan.ColRef, _ *Expr) error {
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(cols) {
			return moerr.NewInternalError(ctx, "invalid generated column reference")
		}
		name := cols[ref.ColPos].GetOriginCaseName()
		if mysql.IsKeyword(name) {
			names[sqlcompat.ToLower(name)] = name
		}
		return nil
	}); err != nil {
		return "", err
	}
	if len(names) == 0 {
		return origin, nil
	}
	type keywordToken struct {
		start, end int
		quoted     string
	}
	var tokens []keywordToken
	bareColumns := make(map[string]bool)
	scanner := mysql.NewScanner(dialect.MYSQL, origin)
	defer mysql.PutScanner(scanner)
	for {
		kind, word := scanner.ScanWithComments()
		if kind <= 0 || kind == mysql.LEX_ERROR {
			break
		}
		key := sqlcompat.ToLower(word)
		if name, ok := names[key]; ok {
			start := scanner.Pos - len(word)
			if start < scanner.PrePos || origin[start:scanner.Pos] != word {
				// Quoted identifiers and strings end at their closing delimiter.
				continue
			}
			bare, known := bareColumns[key]
			if !known {
				bare = generatedKeywordIsBareColumn(ctx, word)
				bareColumns[key] = bare
			}
			if !bare {
				tokens = append(tokens, keywordToken{start, scanner.Pos, sqlquote.Ident(name)})
			}
		}
	}
	if len(tokens) == 0 {
		return origin, nil
	}
	positions := make([]int32, len(cols))
	for i := range positions {
		positions[i] = int32(i)
	}
	expected, _, normalizeErr := normalizeCatalogColumnExpr(ctx, gen.Expr)
	matches := func(candidate string) bool {
		stmt, err := mysql.ParseOne(ctx, "CREATE TABLE g (g INT AS ("+candidate+"))", 1)
		if err != nil {
			return false
		}
		defer stmt.Free()
		create, ok := stmt.(*tree.CreateTable)
		if !ok || len(create.Defs) != 1 {
			return false
		}
		spec, ok := create.Defs[0].(*tree.ColumnTableDef)
		if !ok {
			return false
		}
		spec.Name = tree.NewUnresolvedColName(col.Name)
		bound, err := buildGeneratedExpr(spec, col.Typ, cols, ctx)
		if err != nil || bound == nil {
			return false
		}
		if alterCopyGeneratedExprEqual(gen.Expr, bound.Expr, positions) {
			return true
		}
		if normalizeErr != nil {
			return false
		}
		normalized, _, err := normalizeCatalogColumnExpr(ctx, bound.Expr)
		return err == nil && alterCopyGeneratedExprEqual(expected, normalized, positions)
	}
	if matches(origin) {
		return origin, nil
	}
	render := func(quoted func(int) bool) string {
		var sql strings.Builder
		start := 0
		for i, tok := range tokens {
			if quoted(i) {
				sql.WriteString(origin[start:tok.start])
				sql.WriteString(tok.quoted)
				start = tok.end
			}
		}
		sql.WriteString(origin[start:])
		return sql.String()
	}
	candidate := render(func(int) bool { return true })
	if matches(candidate) {
		return candidate, nil
	}
	// Ambiguous keyword occurrences can include both syntax and identifiers.
	// Bound recovery work for legacy text; fresh origins need no search.
	if len(tokens) <= 8 {
		for mask := 1; mask < (1<<len(tokens))-1; mask++ {
			candidate := render(func(i int) bool { return mask&(1<<i) != 0 })
			if matches(candidate) {
				return candidate, nil
			}
		}
	}
	return "", moerr.NewNotSupportedf(ctx, "cannot reconstruct the generated expression for column %s", col.Name)
}

// inheritGeneratedColumn remaps catalog positions to the CREATE skeleton's
// column order. The display string stays available for SHOW CREATE.
func inheritGeneratedColumn(ctx context.Context, source, target []*ColDef, name string) (*plan.GeneratedCol, error) {
	col := FindColumn(source, name)
	if col.GetGeneratedCol() == nil {
		return nil, nil
	}
	gen := DeepCopyGeneratedCol(col.GeneratedCol)
	var err error
	gen.OriginString, err = generatedColumnOrigin(ctx, col, source)
	if err != nil {
		return nil, err
	}
	positions := make(map[string]int32, len(target))
	for pos, col := range target {
		positions[col.Name] = int32(pos)
	}
	if err := visitGeneratedColumnRefs(gen.Expr, func(ref *plan.ColRef, _ *Expr) error {
		if ref.RelPos != 0 || ref.ColPos < 0 || int(ref.ColPos) >= len(source) {
			return moerr.NewInternalError(ctx, "invalid generated column reference")
		}
		pos, ok := positions[source[ref.ColPos].Name]
		if !ok {
			return moerr.NewInternalErrorf(ctx, "missing inherited generated column dependency %s", source[ref.ColPos].Name)
		}
		ref.ColPos = pos
		return nil
	}); err != nil {
		return nil, err
	}
	return gen, nil
}

func visitGeneratedColumnRefs(expr *Expr, visit func(*plan.ColRef, *Expr) error) error {
	if ref := expr.GetCol(); ref != nil {
		return visit(ref, expr)
	}
	for _, arg := range expr.GetF().GetArgs() {
		if err := visitGeneratedColumnRefs(arg, visit); err != nil {
			return err
		}
	}
	for _, arg := range expr.GetList().GetList() {
		if err := visitGeneratedColumnRefs(arg, visit); err != nil {
			return err
		}
	}
	return nil
}

// GeneratedDecimalCandidates reads the unnormalized table definition. Extra
// names come from a historical clone source whose destination is normalized.
func GeneratedDecimalCandidates(ctx context.Context, table *TableDef, extra []string) ([]string, error) {
	selected := make(map[string]bool, len(extra))
	for _, name := range extra {
		selected[name] = true
	}
	var names []string
	for _, col := range table.GetCols() {
		if col.GetGeneratedCol() == nil || col.Hidden {
			continue
		}
		changed, err := LegacyCatalogGeneratedExprChanged(ctx, col.GeneratedCol)
		if err != nil {
			return nil, err
		}
		if changed || selected[col.Name] {
			names = append(names, col.Name)
		}
	}
	return names, nil
}

// GeneratedDecimalChecks returns position-bound predicates. The scanner
// supplies the ordinary query tags, without interpreting display SQL.
func GeneratedDecimalChecks(ctx context.Context, table *TableDef, names []string, allowHistoricalRange bool, storedOnly map[string]bool) ([]*Expr, error) {
	result := make([]*Expr, 0, len(names))
	for _, name := range names {
		var col *ColDef
		var pos int
		for i, candidate := range table.Cols {
			if candidate.Name == name {
				col, pos = candidate, i
				break
			}
		}
		if col.GetGeneratedCol().GetExpr() == nil {
			return nil, moerr.NewInternalErrorf(ctx, "missing generated column %s", name)
		}
		stored := GetColExpr(col.Typ, 0, int32(pos))
		assigned := DeepCopyExpr(col.GeneratedCol.Expr)
		if storedOnly[name] {
			assigned = DeepCopyExpr(stored)
		}
		raw := assigned
		isDecimal := types.T(col.Typ.Id).IsDecimal()
		if wrap := catalogImplicitCast(assigned); isDecimal && wrap != nil && isSameColumnType(assigned.Typ, col.Typ) {
			raw = wrap.Args[0]
		}
		var err error
		if isDecimal {
			assigned, err = makePlan2AssignmentCastExpr(ctx, assigned, col.Typ)
			if err != nil {
				return nil, err
			}
			// A same-type DECIMAL cast can trust its input declaration. A
			// released coefficient can violate that declaration. Validate it
			// through the lossless base-10 representation even in that case.
			text, err := forceCastExpr(ctx, assigned, Type{Id: int32(types.T_varchar), Width: 128})
			if err != nil {
				return nil, err
			}
			assigned, err = forceAssignmentCastExpr(ctx, text, col.Typ)
			if err != nil {
				return nil, err
			}
		}
		equal, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{DeepCopyExpr(stored), assigned})
		if err != nil {
			return nil, err
		}
		diff, err := BindFuncExprImplByPlanExpr(ctx, "not", []*Expr{equal})
		if err != nil {
			return nil, err
		}
		rawType := types.T(raw.Typ.Id)
		if allowHistoricalRange && isDecimal && (rawType.IsDecimal() || rawType.IsInteger() || rawType == types.T_bit) {
			same, err := BindFuncExprImplByPlanExpr(ctx, "<=>", []*Expr{stored, DeepCopyExpr(raw)})
			if err != nil {
				return nil, err
			}
			diff, err = BindFuncExprImplByPlanExpr(ctx, "case", []*Expr{same, MakePlan2BoolConstExprWithType(false), diff})
			if err != nil {
				return nil, err
			}
		}
		result = append(result, diff)
	}
	return result, nil
}
