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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A regular B-tree index can be eliminated by the COPY's final table definition.
// Keep other algorithms on their existing operation paths.
func ordinaryCopyDropIndex(index *IndexDef) bool {
	return catalog.IsRegularIndexAlgo(index.IndexAlgo) && !catalog.IsRTreeIndexAlgo(index.IndexAlgo)
}

func copyIndexDependsOnColumn(ctx context.Context, table *TableDef, index *IndexDef, name string) bool {
	for _, part := range index.Parts {
		if catalog.ResolveAlias(part) == name {
			return true
		}
	}
	for _, col := range functionalIndexColumns(table, index) {
		if col.GeneratedCol != nil && ((col.GeneratedCol.Expr != nil && exprReferencesColumn(col.GeneratedCol.Expr, name, table.Cols)) ||
			generatedColReferencesDefaultOf(ctx, col.GeneratedCol.OriginString, name)) {
			return true
		}
	}
	return false
}

// Restrict newly supported ordinary COPY DROP INDEX to a source index paired
// with a column removal in this statement. Ordered column bindings let a later
// renamed spelling refer to the same source identity.
func copyIndexDropsPairedWithColumns(ctx context.Context, source *TableDef, options tree.AlterTableOptions, bindings alterColumnBindings) map[string]struct{} {
	// Most COPY alterations have no explicit index removal. Avoid inspecting
	// dependency expressions in unrelated indexes on that common path.
	requested := make(map[string]struct{})
	for _, spec := range options {
		if drop, ok := spec.(*tree.AlterOptionDrop); ok && (drop.Typ == tree.AlterTableDropIndex || drop.Typ == tree.AlterTableDropKey) {
			requested[indexNameKey(string(drop.Name))] = struct{}{}
		}
	}
	if len(requested) == 0 {
		return nil
	}
	paired := make(map[string]struct{})
	for ordinal, spec := range options {
		drop, ok := spec.(*tree.AlterOptionDrop)
		if !ok || drop.Typ != tree.AlterTableDropColumn || ordinal >= len(bindings.clauses) {
			continue
		}
		origin := bindings.clauses[ordinal].origin
		if origin == "" {
			continue
		}
		for _, col := range source.Cols {
			bound := col.Name
			if canonical, ok := bindings.sourceOrigins[col.Name]; ok {
				bound = canonical
			}
			if bound != origin {
				continue
			}
			for _, index := range source.Indexes {
				if _, ok := requested[indexNameKey(index.IndexName)]; ok && copyIndexDependsOnColumn(ctx, source, index, col.Name) {
					paired[indexNameKey(index.IndexName)] = struct{}{}
				}
			}
		}
	}
	return paired
}

func dropAlterCopyIndex(cctx CompilerContext, table *TableDef, alterCtx *AlterTableContext, name string, allowOrdinary bool, rebuild map[string]struct{}) error {
	ctx := cctx.GetContext()
	for i, index := range table.Indexes {
		if !IndexNamesEqual(index.IndexName, name) {
			continue
		}
		cols := functionalIndexColumns(table, index)
		if len(cols) == 0 && !(allowOrdinary && ordinaryCopyDropIndex(index)) {
			return moerr.NewNotSupported(ctx, "combined COPY DROP INDEX requires a functional index")
		}
		// DROP/ADD may reuse the index name with a different expression or
		// key. Never reuse the retired index table's contents by name.
		if rebuild != nil {
			rebuild[indexNameKey(index.IndexName)] = struct{}{}
		}
		table.Indexes = append(table.Indexes[:i], table.Indexes[i+1:]...)
		for _, col := range cols {
			if err := handleDropColumnPosition(ctx, table, col); err != nil {
				return err
			}
			if alterCtx != nil {
				delete(alterCtx.alterColMap, col.Name)
				delete(alterCtx.changColDefMap, col.ColId)
			}
		}
		return nil
	}
	return moerr.NewErrCantDropFieldOrKey(ctx, name)
}

// Consume a later explicit DROP of a currently live index only when the
// current DROP COLUMN would remove a key part or functional source. Unrelated
// index clauses retain their order; a second explicit DROP is still invalid.
func dropCopyIndexDependencies(cctx CompilerContext, table *TableDef, alterCtx *AlterTableContext, options tree.AlterTableOptions, ordinal int, colName string, paired map[string]struct{}, explicitDrops map[int]struct{}, consumed map[int]struct{}, rebuild map[string]struct{}) error {
	ctx := cctx.GetContext()
	for i := ordinal + 1; i < len(options); i++ {
		if _, explicit := explicitDrops[i]; !explicit {
			continue
		}
		if _, ok := consumed[i]; ok {
			continue
		}
		drop, ok := options[i].(*tree.AlterOptionDrop)
		if !ok || (drop.Typ != tree.AlterTableDropIndex && drop.Typ != tree.AlterTableDropKey) {
			continue
		}
		name := string(drop.Name)
		for _, index := range table.Indexes {
			if !IndexNamesEqual(index.IndexName, name) || !copyIndexDependsOnColumn(ctx, table, index, colName) {
				continue
			}
			_, allowOrdinary := paired[indexNameKey(index.IndexName)]
			if len(functionalIndexColumns(table, index)) == 0 && !(allowOrdinary && ordinaryCopyDropIndex(index)) {
				break
			}
			if err := dropAlterCopyIndex(cctx, table, alterCtx, name, allowOrdinary, rebuild); err != nil {
				return err
			}
			consumed[i] = struct{}{}
			break
		}
	}
	return nil
}
