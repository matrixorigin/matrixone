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
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// Catalog expressions refer to source column positions. The reconstructed
// CREATE has no catalog column IDs yet, so use the final source schema's names
// to locate those columns in its visible projection.
type rebuiltSchemaExpressions struct {
	source        *TableDef
	positions     map[string]int32
	columnsByName map[string]*ColDef
	checksByName  map[string]*plan.CheckDef
}

func newRebuiltSchemaExpressions(source *TableDef, cols []*ColDef) rebuiltSchemaExpressions {
	if source == nil {
		return rebuiltSchemaExpressions{}
	}
	r := rebuiltSchemaExpressions{
		source: source, positions: make(map[string]int32, len(cols)),
		columnsByName: make(map[string]*ColDef, len(source.Cols)),
		checksByName:  make(map[string]*plan.CheckDef, len(source.Checks)),
	}
	for i, col := range cols {
		r.positions[sqlcompat.ToLower(col.Name)] = int32(i)
	}
	for _, col := range source.Cols {
		if !col.Hidden {
			r.columnsByName[sqlcompat.ToLower(col.Name)] = col
		}
	}
	for _, check := range source.Checks {
		if check != nil {
			r.checksByName[check.Name] = check
		}
	}
	return r
}

func (r rebuiltSchemaExpressions) remap(pos int32) (int32, bool) {
	if pos < 0 || int(pos) >= len(r.source.Cols) || r.source.Cols[pos].Hidden {
		return 0, false
	}
	target, ok := r.positions[sqlcompat.ToLower(r.source.Cols[pos].Name)]
	return target, ok
}

func (r rebuiltSchemaExpressions) generated(ctx context.Context, name string) (*plan.GeneratedCol, error) {
	source := r.columnsByName[sqlcompat.ToLower(name)]
	if source == nil || source.GeneratedCol.GetExpr() == nil {
		return nil, nil
	}
	gen := DeepCopyGeneratedCol(source.GeneratedCol)
	if !hasLegacyGeneratedComparison(gen.OriginString) {
		gen.OriginString, _ = generatedColumnOrigin(ctx, source, r.source.Cols)
	}
	if !remapSchemaExprColumns(gen.Expr, r.remap) {
		return nil, moerr.NewInvalidInputf(ctx, "generated column %q references a missing column", name)
	}
	return gen, nil
}

func (r rebuiltSchemaExpressions) appendCheck(ctx context.Context, dst *TableDef, check *plan.CheckDef, columnPos int) error {
	expr := DeepCopyExpr(check.Check)
	if !remapSchemaExprColumns(expr, r.remap) {
		return moerr.NewInvalidInputf(ctx, "CHECK constraint %q references a missing column", check.Name)
	}
	if err := validateCheckExpr(ctx, dst, expr, columnPos); err != nil {
		return err
	}
	dst.Checks = append(dst.Checks, &plan.CheckDef{Name: check.Name, Check: expr, OriginSql: check.OriginSql})
	delete(r.checksByName, check.Name)
	return nil
}

// The catalog forms with children are bound function arguments and expression lists.
func remapSchemaExprColumns(expr *Expr, position func(int32) (int32, bool)) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		if e.Col == nil || e.Col.RelPos != 0 {
			return false
		}
		pos, ok := position(e.Col.ColPos)
		if !ok {
			return false
		}
		e.Col.ColPos = pos
	case *plan.Expr_F:
		if e.F == nil {
			return false
		}
		for _, arg := range e.F.Args {
			if !remapSchemaExprColumns(arg, position) {
				return false
			}
		}
	case *plan.Expr_List:
		if e.List == nil {
			return false
		}
		for _, item := range e.List.List {
			if !remapSchemaExprColumns(item, position) {
				return false
			}
		}
	}
	return true
}
