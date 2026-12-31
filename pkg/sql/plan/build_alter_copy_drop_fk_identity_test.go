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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/stretchr/testify/require"
)

// A retired UNIQUE part must follow its original COPY source through rename,
// and must not accidentally bind a new column with its old name or ID.
func TestAlterCopyRetiredUniqueColumnIdentity(t *testing.T) {
	states := []string{"same", "rename", "removed", "reused-name", "reused-id", "reused-both"}
	for _, left := range states {
		for _, right := range states {
			for _, alias := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/alias=%t", left, right, alias), func(t *testing.T) {
					src := &TableDef{RefChildTbls: []uint64{1}, Cols: []*ColDef{{Name: "a", ColId: 11}, {Name: "b", ColId: 12}}}
					ctx := &AlterTableContext{alterColMap: map[string]selectExpr{
						"a": {sexprType: exprColumnName, sexprStr: "a"},
						"b": {sexprType: exprColumnName, sexprStr: "b"},
					}}
					idx := &IndexDef{IndexName: "retired", Unique: true, Parts: []string{"a", "b"}}
					if alias {
						idx.Parts = append(idx.Parts, catalog.CreateAlias("id"))
					}
					require.NoError(t, rememberAlterCopyIndexDrop(t.Context(), src, ctx, idx))
					require.Len(t, ctx.pendingIndexRebinds, 1)
					require.Equal(t, "retired", ctx.pendingIndexRebinds[0].name)
					final := &TableDef{}
					clear(ctx.alterColMap)
					var want []string
					for i, state := range []string{left, right} {
						old := src.Cols[i]
						col := &ColDef{Name: old.Name, ColId: old.ColId}
						source := selectExpr{sexprType: exprColumnName, sexprStr: old.Name}
						expected := old.Name
						switch state {
						case "rename":
							col.Name = old.Name + "_renamed"
							expected = col.Name
						case "removed":
							want = append(want, "")
							continue
						case "reused-name":
							col.ColId += 100
							source = selectExpr{sexprType: exprConstValue, sexprStr: "1"}
							expected = ""
						case "reused-id":
							col.Name = old.Name + "_new"
							source = selectExpr{sexprType: exprConstValue, sexprStr: "1"}
							expected = ""
						case "reused-both":
							source = selectExpr{sexprType: exprConstValue, sexprStr: "1"}
							expected = ""
						}
						final.Cols = append(final.Cols, col)
						ctx.alterColMap[col.Name] = source
						want = append(want, expected)
					}
					if alias {
						want = append(want, idx.Parts[2])
					}
					require.Equal(t, want, ctx.pendingIndexRebinds[0].finalColumns(final, ctx))
				})
			}
		}
	}
}

func TestAlterCopyRetiredUniqueCaptureScope(t *testing.T) {
	src := &TableDef{Cols: []*ColDef{{Name: "a", ColId: 11}}}
	ctx := &AlterTableContext{}
	idx := &IndexDef{IndexName: "retired", Unique: true, Parts: []string{"a"}}
	require.NoError(t, rememberAlterCopyIndexDrop(t.Context(), src, ctx, idx))
	require.Empty(t, ctx.pendingIndexRebinds)
	src.RefChildTbls = []uint64{1}
	idx.Unique = false
	require.NoError(t, rememberAlterCopyIndexDrop(t.Context(), src, ctx, idx))
	require.Empty(t, ctx.pendingIndexRebinds)
	idx.Unique = true
	idx.Parts = []string{"missing"}
	require.Error(t, rememberAlterCopyIndexDrop(t.Context(), src, ctx, idx))
	require.Empty(t, ctx.pendingIndexRebinds)
}
