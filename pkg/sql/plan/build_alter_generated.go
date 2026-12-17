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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// alterCopyPreservedGeneratedColumns identifies materialized values that can be
// copied without recomputing their expression. Both STORED and VIRTUAL columns
// are materialized on write. Use original dependency positions because ALTER
// may have reordered columns in the intermediate copy definition.
func alterCopyPreservedGeneratedColumns(old, target *TableDef, alterCtx *AlterTableContext) map[string]bool {
	result := make(map[string]bool)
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
			!expressionUnchanged(src.GeneratedCol.Expr)) {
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

// inheritGeneratedColumn remaps catalog positions to the CREATE skeleton's
// column order. The display string stays available for SHOW CREATE.
func inheritGeneratedColumn(ctx context.Context, source, target []*ColDef, name string) (*plan.GeneratedCol, error) {
	col := FindColumn(source, name)
	if col.GetGeneratedCol() == nil {
		return nil, nil
	}
	gen := DeepCopyGeneratedCol(col.GeneratedCol)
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
func GeneratedDecimalChecks(ctx context.Context, table *TableDef, names []string, allowHistoricalRange bool) ([]*Expr, error) {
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
