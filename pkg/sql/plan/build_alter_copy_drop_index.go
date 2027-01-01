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
	"slices"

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

// COPY admission uses the origin of each index name. DROP vacates the name
// for an inline replacement in the same paired operation. RENAME moves the
// origin, so a different source key taking that name keeps its own eligibility.
// Actual removal always resolves the live definition at the clause.
func indexDropOrigins(source *TableDef, options tree.AlterTableOptions) map[int]*IndexDef {
	if !slices.ContainsFunc(options, func(spec tree.AlterTableOption) bool {
		d, ok := spec.(*tree.AlterOptionDrop)
		return ok && (d.Typ == tree.AlterTableDropIndex || d.Typ == tree.AlterTableDropKey)
	}) {
		return nil
	}
	origins := make(map[string]*IndexDef, len(source.Indexes))
	for _, idx := range source.Indexes {
		origins[indexNameKey(idx.IndexName)] = idx
	}
	drops := make(map[int]*IndexDef)
	for i, spec := range options {
		switch op := spec.(type) {
		case *tree.AlterOptionRenameIndex:
			old := indexNameKey(op.OldName)
			idx := origins[old]
			delete(origins, old)
			origins[indexNameKey(op.NewName)] = idx
		case *tree.AlterOptionDrop:
			if op.Typ == tree.AlterTableDropIndex || op.Typ == tree.AlterTableDropKey {
				name := indexNameKey(string(op.Name))
				if idx := origins[name]; idx != nil {
					drops[i] = idx
				}
			}
		}
	}
	return drops
}

// Ordinary COPY drops require a paired column removal from the source key.
func copyIndexDropsPairedWithColumns(ctx context.Context, source *TableDef, options tree.AlterTableOptions, bindings alterColumnBindings) map[int]bool {
	if len(bindings.clauses) == 0 {
		return nil
	}
	requested := indexDropOrigins(source, options)
	if len(requested) == 0 {
		return nil
	}
	paired := make(map[int]bool)
	for ordinal, spec := range options {
		drop, ok := spec.(*tree.AlterOptionDrop)
		if !ok || drop.Typ != tree.AlterTableDropColumn {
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
			for i, index := range requested {
				if copyIndexDependsOnColumn(ctx, source, index, col.Name) {
					paired[i] = true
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
		if err := rememberAlterCopyIndexDrop(cctx.GetContext(), table, alterCtx, index); err != nil {
			return err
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
func dropCopyIndexDependencies(cctx CompilerContext, table *TableDef, alterCtx *AlterTableContext, options tree.AlterTableOptions, ordinal int, colName string, paired map[int]bool, explicitDrops map[int]struct{}, consumed map[int]struct{}, rebuild map[string]struct{}) error {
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
			allowOrdinary := paired[i]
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

// pendingCopyIndexRebind describes a retired UNIQUE key at the ordinal where
// it was still live. Keep actual column identities rather than names: a later
// CHANGE may rename a surviving key part, while a dropped part's spelling can
// be reused by an unrelated new column.
type pendingCopyIndexRebind struct {
	name  string
	parts []pendingCopyIndexPart
}

type pendingCopyIndexPart struct {
	name       string
	columnID   uint64
	column     bool
	copySource string
}

func rememberAlterCopyIndexDrop(ctx context.Context, table *TableDef, alterCtx *AlterTableContext, index *IndexDef) error {
	if alterCtx == nil || !index.Unique || len(table.RefChildTbls) == 0 {
		return nil
	}
	key := pendingCopyIndexRebind{name: index.IndexName, parts: make([]pendingCopyIndexPart, 0, len(index.Parts))}
	for _, part := range index.Parts {
		bound := pendingCopyIndexPart{name: part}
		// An implicit primary-key suffix is not a declared referenced part.
		if !catalog.IsAlias(part) {
			col := FindColumn(table.Cols, part)
			if col == nil {
				return moerr.NewInternalErrorf(ctx, "retired foreign key index %s references missing column %s", index.IndexName, part)
			}
			bound.columnID, bound.column = col.ColId, true
			if source, ok := alterCtx.alterColMap[col.Name]; ok && source.sexprType == exprColumnName {
				bound.copySource = source.sexprStr
			}
		}
		key.parts = append(key.parts, bound)
	}
	alterCtx.pendingIndexRebinds = append(alterCtx.pendingIndexRebinds, key)
	return nil
}

func applyAlterCopyIndexRebinds(cctx CompilerContext, copyTableDef *TableDef, alterCtx *AlterTableContext) error {
	if alterCtx == nil || len(copyTableDef.RefChildTbls) == 0 {
		return nil
	}
	for _, key := range alterCtx.pendingIndexRebinds {
		columns := key.finalColumns(copyTableDef, alterCtx)
		if err := applyAlterCopyKeyRebind(cctx, copyTableDef, alterCtx, key.name, columns); err != nil {
			return err
		}
	}
	return nil
}

func (key pendingCopyIndexRebind) finalColumns(copyTableDef *TableDef, alterCtx *AlterTableContext) []string {
	columns := make([]string, len(key.parts))
	for i, part := range key.parts {
		if !part.column {
			columns[i] = part.name
		} else if col := FindColumnByColId(copyTableDef.Cols, part.columnID); col != nil {
			// A COPY may reuse a removed column's ID and spelling. Match the
			// original SELECT source as well when the part had one.
			if part.copySource != "" {
				source, ok := alterCtx.alterColMap[col.Name]
				if !ok || source.sexprType != exprColumnName || source.sexprStr != part.copySource {
					continue
				}
			}
			columns[i] = col.Name
		}
		// A removed part deliberately keeps an empty (non-identifier)
		// slot. Do not shorten the old leading prefix or match a recycled
		// spelling. A surviving FK cannot itself reference a dropped part.
	}
	return columns
}
