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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const lowerIndexPrefix = "__mo_lower_idx_"

const lowerFunctionalIndexName = "functional_index"

// Lower single-part LOWER(varchar) keys to stored generated columns so
// ordinary secondary-index maintenance also handles updates and deletes.
// Leave unsupported expressions to the existing key-part validator.
// Clone changed nodes to preserve the submitted DDL for replay and logging.
func lowerIndexColumns(stmt *tree.CreateTable) (*tree.CreateTable, map[string]bool) {
	var hidden map[string]bool
	var columnNames, indexNames map[string]bool
	var nextColumn, nextIndex int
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
			columnNames, indexNames = lowerIndexNames(stmt)
			clone := *stmt
			clone.Defs = append(tree.TableDefs(nil), stmt.Defs...)
			stmt = &clone
			hidden = make(map[string]bool)
		}
		part := fmt.Sprintf("%s%d", lowerIndexPrefix, nextColumn)
		for columnNames[part] {
			nextColumn++
			part = fmt.Sprintf("%s%d", lowerIndexPrefix, nextColumn)
		}
		nextColumn++
		hidden[part] = true
		column := &tree.ColumnTableDef{Name: tree.NewUnresolvedColName(part), Type: source.Type, Attributes: []tree.ColumnAttribute{&tree.AttributeGeneratedAlways{Expr: fn, Stored: true}}}
		newKey := *key
		newKey.Expr = nil
		newKey.ColName = tree.NewUnresolvedColName(part)
		newIndex := *idx
		newIndex.KeyParts = []*tree.KeyPart{&newKey}
		if newIndex.Name == "" {
			for newIndex.Name == "" {
				nextIndex++
				name := lowerFunctionalIndexName
				if nextIndex > 1 {
					name = fmt.Sprintf("%s_%d", name, nextIndex)
				}
				if !indexNames[name] {
					newIndex.Name = name
				}
			}
		}
		stmt.Defs[i] = &newIndex
		stmt.Defs = append(stmt.Defs, column)
	}
	return stmt, hidden
}

// Scan names only when the first supported expression is encountered.
// Explicit names later in the CREATE must also be reserved.
func lowerIndexNames(stmt *tree.CreateTable) (map[string]bool, map[string]bool) {
	columns, indexes := make(map[string]bool), make(map[string]bool)
	for _, item := range stmt.Defs {
		switch def := item.(type) {
		case *tree.ColumnTableDef:
			columns[strings.ToLower(def.Name.ColName())] = true
		case *tree.Index:
			indexes[sqlcompat.ToLower(def.Name)] = true
		case *tree.UniqueIndex:
			indexes[sqlcompat.ToLower(def.Name)] = true
		case *tree.FullTextIndex:
			indexes[sqlcompat.ToLower(def.Name)] = true
		}
	}
	return columns, indexes
}

// A non-unique physical index includes an implicit primary-key locator.
// Only user key parts count when matching a single-part expression index.
func findLowerIndex(table *TableDef, name string) (int, *ColDef) {
	if table == nil {
		return -1, nil
	}
	resolved, ok := resolveIndexName(table.Indexes, name)
	if !ok {
		return -1, nil
	}
	for i, index := range table.Indexes {
		if index.IndexName != resolved {
			continue
		}
		var owned *ColDef
		for _, part := range index.Parts {
			if catalog.IsAlias(part) {
				continue
			}
			col := FindColumn(table.Cols, part)
			if owned != nil || col == nil || !isLowerIndexColumn(col) {
				return -1, nil
			}
			owned = col
		}
		return i, owned
	}
	return -1, nil
}

func hasLowerIndex(table *TableDef, name string) bool {
	_, owned := findLowerIndex(table, name)
	return owned != nil
}

// Algorithm selection and COPY validation run before the statement is
// applied. Trace the DROP name back through earlier clauses to its owner.
// A released name can be reused for an ordinary index later in the ALTER.
func dropsLowerIndex(table *TableDef, prior []tree.AlterTableOption, name string) bool {
	for i := len(prior) - 1; i >= 0; i-- {
		switch opt := prior[i].(type) {
		case *tree.AlterOptionRenameIndex:
			if sameIndexName(name, opt.NewName) {
				name = opt.OldName
			} else if sameIndexName(name, opt.OldName) {
				return false
			}
		case *tree.AlterOptionDrop:
			if (opt.Typ == tree.AlterTableDropIndex || opt.Typ == tree.AlterTableDropKey) && sameIndexName(name, string(opt.Name)) {
				return false
			}
		}
	}
	return hasLowerIndex(table, name)
}

// The caller owns a deep copy. Preserve shared columns until the last
// dependent index is removed.
func dropLowerIndexFromTableDef(table *TableDef, name string) bool {
	i, owned := findLowerIndex(table, name)
	if owned == nil {
		return false
	}
	table.Indexes = slices.Delete(table.Indexes, i, i+1)
	for _, index := range table.Indexes {
		if slices.Contains(index.Parts, owned.Name) {
			return true
		}
	}
	table.Cols = slices.DeleteFunc(table.Cols, func(col *ColDef) bool { return col == owned })
	return true
}

func isLowerIndexColumn(col *plan.ColDef) bool {
	return col.Hidden && col.GeneratedCol != nil && col.GeneratedCol.IsStored && strings.HasPrefix(col.Name, lowerIndexPrefix)
}

// A LOWER key has exactly one bound input, optionally under the
// assignment cast to the stored column's type.
func lowerIndexFunction(col *ColDef) *plan.Function {
	if !isLowerIndexColumn(col) || types.T(col.Typ.Id) != types.T_varchar {
		return nil
	}
	gen := col.GeneratedCol.Expr.GetF()
	if gen != nil && gen.GetFunc().GetObjName() == "cast" && len(gen.Args) > 0 {
		gen = gen.Args[0].GetF()
	}
	if gen == nil || gen.GetFunc().GetObjName() != "lower" || len(gen.Args) != 1 || gen.Args[0].GetCol() == nil {
		return nil
	}
	return gen
}

// Only rewrite direct equality on the bound source column. A similarly
// named column from another relation, or a cast on the input, is not a match.
func (builder *QueryBuilder) useLowerIndexKeys(node *plan.Node, refs map[[2]int32]int) {
	if len(node.BindingTags) != 1 || refs == nil {
		return
	}
	tag := node.BindingTags[0]
	for pos, col := range node.TableDef.Cols {
		gen := lowerIndexFunction(col)
		if gen == nil {
			continue
		}
		// Two keys can have identical expressions but distinct hidden columns.
		// Bind the predicate only to an index allowed by the scan hints.
		if hint := builder.indexHintsByScan[node.NodeId]; hint != nil && !slices.ContainsFunc(node.TableDef.Indexes, func(idx *IndexDef) bool {
			return len(idx.Parts) > 0 && idx.Parts[0] == col.Name && indexAllowedByHintScope(idx.IndexName, hint.scan)
		}) {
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
