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

package plan

import (
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const lowerIndexPrefix = "__mo_lower_idx_"

// Lower single-part LOWER(varchar) keys to stored generated columns so
// ordinary secondary-index maintenance also handles updates and deletes.
// Leave unsupported expressions to the existing key-part validator.
// Clone changed nodes to preserve the submitted DDL for replay and logging.
func lowerIndexColumns(stmt *tree.CreateTable) (*tree.CreateTable, map[string]bool) {
	var hidden map[string]bool
	for i, item := range stmt.Defs {
		idx, ok := item.(*tree.Index)
		if !ok || len(idx.KeyParts) != 1 || idx.KeyParts[0].Expr == nil || (idx.KeyType != tree.INDEX_TYPE_INVALID && idx.KeyType != tree.INDEX_TYPE_BTREE) {
			continue
		}
		key := idx.KeyParts[0]
		fn, ok := unwrapParenExpr(key.Expr).(*tree.FuncExpr)
		if !ok || len(fn.Exprs) != 1 || fn.WindowSpec != nil {
			continue
		}
		name, ok := fn.Func.FunctionReference.(*tree.UnresolvedName)
		if !ok || name.NumParts != 1 || !strings.EqualFold(name.ColName(), "lower") {
			continue
		}
		input, ok := unwrapParenExpr(fn.Exprs[0]).(*tree.UnresolvedName)
		if !ok || input.NumParts != 1 {
			continue
		}
		var source *tree.ColumnTableDef
		for _, d := range stmt.Defs {
			if c, ok := d.(*tree.ColumnTableDef); ok && c.Name.ColName() == input.ColName() {
				source = c
				break
			}
		}
		if source == nil || extractGeneratedAttr(source) != nil {
			continue
		}
		typ, ok := source.Type.(*tree.T)
		if !ok || typ.InternalType.Oid != uint32(defines.MYSQL_TYPE_VARCHAR) {
			continue
		}
		if hidden == nil {
			clone := *stmt
			clone.Defs = append(tree.TableDefs(nil), stmt.Defs...)
			stmt = &clone
			hidden = make(map[string]bool)
		}
		part := fmt.Sprintf("%s%d", lowerIndexPrefix, i)
		hidden[part] = true
		column := &tree.ColumnTableDef{Name: tree.NewUnresolvedColName(part), Type: source.Type, Attributes: []tree.ColumnAttribute{&tree.AttributeGeneratedAlways{Expr: fn, Stored: true}}}
		newKey := *key
		newKey.Expr = nil
		newKey.ColName = tree.NewUnresolvedColName(part)
		newIndex := *idx
		newIndex.KeyParts = []*tree.KeyPart{&newKey}
		if newIndex.Name == "" {
			newIndex.Name = "functional_index"
		}
		stmt.Defs[i] = &newIndex
		stmt.Defs = append(stmt.Defs, column)
	}
	return stmt, hidden
}

func isLowerIndexColumn(col *plan.ColDef) bool {
	return col.Hidden && col.GeneratedCol != nil && col.GeneratedCol.IsStored && strings.HasPrefix(col.Name, lowerIndexPrefix)
}

// Only rewrite direct equality on the bound source column. A similarly
// named column from another relation, or a cast on the input, is not a match.
func useLowerIndexKeys(node *plan.Node, refs map[[2]int32]int) {
	if len(node.BindingTags) != 1 || refs == nil {
		return
	}
	tag := node.BindingTags[0]
	for pos, col := range node.TableDef.Cols {
		if !isLowerIndexColumn(col) || types.T(col.Typ.Id) != types.T_varchar {
			continue
		}
		gen := col.GeneratedCol.Expr.GetF()
		if gen != nil && gen.Func.ObjName == "cast" && len(gen.Args) > 0 {
			gen = gen.Args[0].GetF()
		}
		if gen == nil || gen.Func.ObjName != "lower" || len(gen.Args) != 1 || gen.Args[0].GetCol() == nil {
			continue
		}
		base := gen.Args[0].GetCol().ColPos
		for _, pred := range node.FilterList {
			eq := pred.GetF()
			if eq == nil || eq.Func.ObjName != "=" || len(eq.Args) != 2 {
				continue
			}
			for j, arg := range eq.Args {
				fn := arg.GetF()
				if fn == nil || fn.Func.Obj != gen.Func.Obj || fn.Func.ObjName != "lower" || len(fn.Args) != 1 {
					continue
				}
				src := fn.Args[0].GetCol()
				if src == nil || src.RelPos != tag || src.ColPos != base {
					continue
				}
				old := [2]int32{tag, base}
				if refs[old] > 0 {
					refs[old]--
				}
				refs[[2]int32{tag, int32(pos)}]++
				eq.Args[j] = &plan.Expr{Typ: col.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: int32(pos), Name: col.Name}}}
			}
		}
	}
}
