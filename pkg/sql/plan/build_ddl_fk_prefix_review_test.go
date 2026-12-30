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
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// Expression replay used by LIKE must not transfer permission to select a
// historical prefix key. Retained replacement schema is a different contract.
func TestFKPrefixReviewDeclarationAndRecordedBinding(t *testing.T) {
	typ := pbplan.Type{Id: int32(types.T_varchar), Width: 20}
	for _, mode := range []string{"fresh", "like", "replacement", "replacement_without_constraint"} {
		for _, full := range []bool{false, true} {
			for _, name := range []string{"", "a_prefix", "z_full"} {
				for _, v2 := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/full=%t/name=%s/v2=%t", mode, full, name, v2), func(t *testing.T) {
						ctx := newTestCompiler(t, true)
						ctx.tables[catalog.MOForeignKeys] = &TableDef{Name: catalog.MOForeignKeys, Cols: []*ColDef{{Name: "referenced_index_name"}, {Name: "on_delete_origin"}, {Name: "on_update_origin"}}}
						parent := &TableDef{Name: "parent", DbName: "db", TblId: 77, Cols: []*ColDef{{Name: "x", ColId: 1, Typ: typ}}, Indexes: []*IndexDef{{IndexName: "a_prefix", Unique: true, Parts: []string{"x"}, IndexAlgoParams: fkPrefixParams(t, []string{"x"}, 1, v2)}}}
						if full {
							parent.Indexes = append(parent.Indexes, &IndexDef{IndexName: "z_full", Unique: true, Parts: []string{"x"}})
						}
						ctx.tables["parent"] = parent
						child := &TableDef{Name: "child", DbName: "db", TblId: 78, Cols: []*ColDef{{Name: "c", ColId: 2, Typ: typ}}}
						if mode != "replacement_without_constraint" {
							child.Fkeys = []*pbplan.ForeignKeyDef{{Name: "fk", Cols: []uint64{2}, ForeignTbl: 77, ForeignCols: []uint64{1}, ReferencedIndexName: name}}
						}
						gctx := context.Background()
						switch mode {
						case "like":
							gctx = WithPersistedDDLReplay(gctx, child, child)
							ddlReplayForTable(gctx, child.Name).declaresAnew = true
						case "replacement", "replacement_without_constraint":
							gctx = withReplacementDDLReplay(gctx, child, child)
						}
						ctx.SetContext(gctx)
						stmt := mustParseStmt(t, gctx, "create table child(c varchar(20), constraint fk foreign key(c) references parent(x))")
						defer stmt.Free()
						var fk *tree.ForeignKey
						for _, d := range stmt.(*tree.CreateTable).Defs {
							if f, ok := d.(*tree.ForeignKey); ok {
								fk = f
								break
							}
						}
						require.NotNil(t, fk)
						data, err := getForeignKeyData(ctx, "db", child, fk)
						want := ""
						if mode == "replacement" && (name == "a_prefix" || name == "") {
							want = "a_prefix"
						} else if full {
							want = "z_full"
						}
						if want == "" {
							require.Error(t, err)
							return
						}
						require.NoError(t, err)
						require.Equal(t, want, data.Def.ReferencedIndexName)
						require.Contains(t, data.UpdateSql, want)
					})
				}
			}
		}
	}
}

// A recorded binding is not a newly selected candidate. Dropping an unrelated
// index may neither heal nor reject a still-present historical prefix binding.
func TestFKPrefixReviewUnrelatedIndexDropRetainsLegacyIdentity(t *testing.T) {
	ctx := newTestCompiler(t, true)
	ctx.SetContext(context.Background())
	for width := 1; width <= 5; width++ {
		names := make([]string, width+1)
		cols := make([]*ColDef, width+1)
		ids := make([]uint64, width)
		for i := range names {
			names[i] = fmt.Sprintf("c%d", i)
			cols[i] = &ColDef{Name: names[i], ColId: uint64(i + 1)}
			if i < width {
				ids[i] = uint64(i + 1)
			}
		}
		for pos := 0; pos < width; pos++ {
			for _, v2 := range []bool{false, true} {
				for _, alternate := range []bool{false, true} {
					t.Run(fmt.Sprintf("width=%d/pos=%d/v2=%t/alternate=%t", width, pos, v2, alternate), func(t *testing.T) {
						prefix := &IndexDef{IndexName: "recorded", Unique: true, Parts: names, IndexAlgoParams: fkPrefixParams(t, names, 1<<pos, v2)}
						survivor := &TableDef{Name: "p", TblId: 77, Cols: cols, Indexes: []*IndexDef{prefix}}
						if alternate {
							survivor.Indexes = append(survivor.Indexes, &IndexDef{IndexName: "alternative", Unique: true, Parts: names})
						}
						parent := &TableDef{Name: "p", TblId: 77, Cols: cols, RefChildTbls: []uint64{0}, Fkeys: []*pbplan.ForeignKeyDef{{Name: "fk", ForeignTbl: 0, ForeignCols: ids, ReferencedIndexName: "recorded"}}, Indexes: append([]*IndexDef{{IndexName: "unrelated", Unique: true, Parts: []string{names[width]}}}, survivor.Indexes...)}
						got, err := resolveForeignKeyBoundIndexDrops(ctx, parent, "unrelated", []string{names[width]}, true, survivor, nil)
						require.NoError(t, err)
						require.Empty(t, got)
						// Dropping the actual recorded prefix does need a newly eligible replacement.
						removed := &TableDef{Name: "p", TblId: 77, Cols: cols}
						if alternate {
							removed.Indexes = []*IndexDef{survivor.Indexes[1]}
						}
						got, err = resolveForeignKeyBoundIndexDrops(ctx, parent, "recorded", names, true, removed, nil)
						if alternate {
							require.NoError(t, err)
							require.Len(t, got, 1)
							require.Equal(t, "alternative", got[0].newIndexName)
						} else {
							require.Error(t, err)
							require.Empty(t, got)
						}
					})
				}
			}
		}
	}
}

func TestFKPrefixReviewRetainedConstraintIdentity(t *testing.T) {
	fk := &pbplan.ForeignKeyDef{Name: "Fk", Cols: []uint64{2, 3}, ReferencedIndexName: "recorded"}
	target := &TableDef{Cols: []*ColDef{{Name: "a", ColId: 2}, {Name: "b", ColId: 3}}, Fkeys: []*pbplan.ForeignKeyDef{nil, {Name: "other", Cols: []uint64{2, 3}}, fk}}
	for _, name := range []string{"", "fk", "FK", "different"} {
		for _, cols := range [][]string{nil, {"a"}, {"a", "b"}, {"A", "B"}, {"b", "a"}, {"a", "c"}, {"a", "b", "c"}} {
			got := retainedReplayForeignKey(target, name, cols)
			if (name == "fk" || name == "FK") && (len(cols) == 2 && (cols[0] == "a" && cols[1] == "b" || cols[0] == "A" && cols[1] == "B")) {
				require.Same(t, fk, got)
			} else {
				require.Nil(t, got)
			}
		}
	}
	require.Nil(t, retainedReplayForeignKey(nil, "Fk", []string{"a", "b"}))
	stale := &TableDef{Cols: target.Cols, Fkeys: []*pbplan.ForeignKeyDef{{Name: "Fk", Cols: []uint64{2, 99}}}}
	require.Nil(t, retainedReplayForeignKey(stale, "Fk", []string{"a", "b"}))
}
