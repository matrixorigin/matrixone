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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Issue #31737: without a column list, LOAD maps file fields to the writable
// columns in order. The external reader emits one vector per non-hidden scan
// column, so the scan table must not keep a stored generated column between
// writable ones: it took an output slot and shifted every later field.
func TestImplicitLoadScanSkipsGeneratedColumns(t *testing.T) {
	for _, tc := range []struct {
		name, create string
		writable     []string
	}{
		{"middle", "create table gen_gap(id bigint primary key, base int not null, g int as (base+1) stored, qty int not null)", []string{"id", "base", "qty"}},
		{"first after pk", "create table gen_gap(id bigint primary key, g int as (id*10) stored, base int, qty int)", []string{"id", "base", "qty"}},
		{"no primary key", "create table gen_gap(a int, g int as (a*2) stored, b varchar(5), c int)", []string{"a", "b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, true)
			ddl := mustPlanWithContext(t, t.Context(), ctx, tc.create)
			table := ddl.GetDdl().GetCreateTable().TableDef
			table.TblId = 990137
			table.Name2ColIndex = make(map[string]int32, len(table.Cols))
			for i, col := range table.Cols {
				table.Name2ColIndex[col.Name] = int32(i)
			}
			ctx.tables["gen_gap"] = table
			ctx.objects["gen_gap"] = &planpb.ObjectRef{Obj: int64(table.TblId), SchemaName: "tpch", ObjName: "gen_gap"}

			load := mustParseStmt(t, t.Context(),
				"load data inline format='csv', data='1,11,21' into table gen_gap fields terminated by ','")
			defer load.Free()
			// Inspect the binder output: with the mock catalog the full BuildPlan
			// falls back to the legacy LOAD planner, which has its own mapping.
			builder := NewQueryBuilder(planpb.Query_INSERT, ctx, false, true)
			bindCtx := NewBindContext(builder, nil)
			_, err := builder.bindLoad(load.(*tree.Load), bindCtx)
			if err != nil {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML), err.Error())
			}

			var scan *planpb.Node
			for _, node := range builder.qry.Nodes {
				if node.NodeType == planpb.Node_EXTERNAL_SCAN {
					scan = node
				}
			}
			require.NotNil(t, scan)
			// Output slot of every non-hidden scan column == its file field.
			var slots []string
			for _, col := range scan.TableDef.Cols {
				if col.Hidden {
					continue
				}
				require.Nil(t, col.GeneratedCol, "generated column %s must not be read from the file", col.Name)
				field, ok := scan.ExternScan.TbColToDataCol[col.Name]
				require.True(t, ok, col.Name)
				require.Equal(t, int32(len(slots)), field, col.Name)
				slots = append(slots, col.Name)
			}
			require.Equal(t, tc.writable, slots)
		})
	}
}

// Issue #33035: Instant ADD appends new visible columns after hidden key or
// cluster columns (__mo_fake_pk_col, __mo_cpkey_col, __mo_cluster_by). Without
// a column list, LOAD DATA must exclude hidden columns from the scan table copy
// so scan column indices, TbColToDataCol field slots, and downstream ColExpr
// positions all stay aligned across both bindLoad and legacy buildLoad.
func TestImplicitLoadScanSkipsHiddenColumnsBeforeInstantAdded(t *testing.T) {
	for _, tc := range []struct {
		name     string
		create   string
		added    []string
		writable []string
	}{
		{
			name:     "fake_pk_one_and_two_added",
			create:   "create table load_evol(a int)",
			added:    []string{"b", "c"},
			writable: []string{"a", "b", "c"},
		},
		{
			name:     "composite_pk_two_added",
			create:   "create table load_evol(a int, b int, primary key (a, b))",
			added:    []string{"c", "d"},
			writable: []string{"a", "b", "c", "d"},
		},
		{
			name:     "composite_cluster_by_two_added",
			create:   "create table load_evol(a int, b int) cluster by (a, b)",
			added:    []string{"c", "d"},
			writable: []string{"a", "b", "c", "d"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, true)
			ddl := mustPlanWithContext(t, t.Context(), ctx, tc.create)
			table := ddl.GetDdl().GetCreateTable().TableDef
			table.TblId = 990335
			// Simulate Instant ADD inserting new visible columns right before __mo_rowid
			// (i.e. after __mo_fake_pk_col / __mo_cpkey_col / __mo_cluster_by).
			insertPos := len(table.Cols)
			for i, col := range table.Cols {
				if col.Name == "__mo_rowid" {
					insertPos = i
					break
				}
			}
			for _, name := range tc.added {
				newCol := &planpb.ColDef{
					Name:       name,
					OriginName: name,
					Typ:        planpb.Type{Id: int32(types.T_int32), Width: 32},
					Default:    &planpb.Default{NullAbility: true},
				}
				table.Cols = append(table.Cols[:insertPos], append([]*planpb.ColDef{newCol}, table.Cols[insertPos:]...)...)
				insertPos++
			}
			table.Name2ColIndex = make(map[string]int32, len(table.Cols))
			for i, col := range table.Cols {
				table.Name2ColIndex[col.Name] = int32(i)
			}
			ctx.tables["load_evol"] = table
			ctx.objects["load_evol"] = &planpb.ObjectRef{Obj: int64(table.TblId), SchemaName: "tpch", ObjName: "load_evol"}

			// Verify bindLoad (modern path)
			load := mustParseStmt(t, t.Context(),
				"load data inline format='csv', data='1,2,3,4\n' into table load_evol fields terminated by ','")
			defer load.Free()
			builder := NewQueryBuilder(planpb.Query_INSERT, ctx, false, true)
			bindCtx := NewBindContext(builder, nil)
			_, insertColToExpr, err := builder.bindExternalScan(load.(*tree.Load), bindCtx, NewDMLContext(), false)
			require.NoError(t, err)

			var scan *planpb.Node
			for _, node := range builder.qry.Nodes {
				if node.NodeType == planpb.Node_EXTERNAL_SCAN {
					scan = node
				}
			}
			require.NotNil(t, scan)
			require.Len(t, scan.TableDef.Cols, len(tc.writable))
			for i, wantName := range tc.writable {
				col := scan.TableDef.Cols[i]
				require.False(t, col.Hidden, "hidden column %s must be excluded from LOAD scan", col.Name)
				require.Equal(t, wantName, col.Name)
				require.Equal(t, int32(types.T_int32), col.Typ.Id)
				require.Equal(t, int32(i), scan.ExternScan.TbColToDataCol[wantName])
				expr := insertColToExpr[wantName]
				require.NotNil(t, expr)
				require.NotNil(t, expr.GetCol())
				require.Equal(t, int32(i), expr.GetCol().ColPos, "column %s ColPos must match scan table index", wantName)
				require.Equal(t, int32(types.T_int32), expr.Typ.Id)
			}

			// Verify legacy getNormalExternalProject matches the same contract.
			load2 := mustParseStmt(t, t.Context(),
				"load data inline format='csv', data='1,2,3,4\n' into table load_evol fields terminated by ','")
			defer load2.Free()
			extProj, colToIdx, tbColToDataCol, scanDef, err := getNormalExternalProject(load2.(*tree.Load), ctx, table, "load_evol")
			require.NoError(t, err)
			require.Len(t, scanDef.Cols, len(tc.writable))
			require.Len(t, extProj, len(tc.writable))
			for i, wantName := range tc.writable {
				require.Equal(t, wantName, scanDef.Cols[i].Name)
				require.Equal(t, int32(i), colToIdx[wantName])
				require.Equal(t, int32(i), tbColToDataCol[wantName])
				require.Equal(t, int32(i), extProj[i].GetCol().ColPos)
				require.Equal(t, int32(types.T_int32), extProj[i].Typ.Id)
			}
		})
	}
}

func TestLegacyBuildLoadRejectsGeneratedColumnsOnSelfFKFallback(t *testing.T) {
	t.Run("visible_stored_generated", func(t *testing.T) {
		ctx := newTestCompiler(t, true)
		ddl := mustPlanWithContext(t, t.Context(), ctx,
			"create table self_fk_gen (id int unique, parent_id int, g int as (id + 1) stored)")
		table := ddl.GetDdl().GetCreateTable().TableDef
		table.TblId = 990336
		table.Fkeys = []*planpb.ForeignKeyDef{{
			Name:        "fk_self",
			Cols:        []uint64{table.Cols[1].ColId},
			ForeignTbl:  0, // self-referencing FK forces legacy buildLoad fallback
			ForeignCols: []uint64{table.Cols[0].ColId},
		}}
		// Simulate Instant ADD appending a visible column after hidden __mo_fake_pk_col.
		insertPos := len(table.Cols)
		for i, col := range table.Cols {
			if col.Name == "__mo_rowid" {
				insertPos = i
				break
			}
		}
		added := &planpb.ColDef{
			Name:       "extra",
			OriginName: "extra",
			Typ:        planpb.Type{Id: int32(types.T_int32), Width: 32},
			Default:    &planpb.Default{NullAbility: true},
		}
		table.Cols = append(table.Cols[:insertPos], append([]*planpb.ColDef{added}, table.Cols[insertPos:]...)...)
		table.Name2ColIndex = make(map[string]int32, len(table.Cols))
		for i, col := range table.Cols {
			table.Name2ColIndex[col.Name] = int32(i)
		}
		ctx.tables["self_fk_gen"] = table
		ctx.objects["self_fk_gen"] = &planpb.ObjectRef{Obj: int64(table.TblId), SchemaName: "tpch", ObjName: "self_fk_gen"}

		load := mustParseStmt(t, t.Context(),
			"load data inline format='csv', data='1,1,999,2\n' into table self_fk_gen fields terminated by ','")
		defer load.Free()
		_, err := bindAndOptimizeLoadQuery(ctx, load.(*tree.Load), false, true)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err.Error())
		require.ErrorContains(t, err, "legacy LOAD planner does not support generated columns")
	})

	t.Run("hidden_functional_index_generated", func(t *testing.T) {
		ctx := issue32437Context(t)
		ddl, err := issue32437Build(t, ctx,
			"create table self_fk_fi (id int unique, parent_id int, name varchar(32), index idx_lower ((lower(name))))")
		require.NoError(t, err)
		table := ddl.GetDdl().GetCreateTable().TableDef
		table.TblId = 990337
		table.Fkeys = []*planpb.ForeignKeyDef{{
			Name:        "fk_self",
			Cols:        []uint64{table.Cols[1].ColId},
			ForeignTbl:  0, // self-referencing FK forces legacy buildLoad fallback
			ForeignCols: []uint64{table.Cols[0].ColId},
		}}
		// Confirm the table carries a hidden functional-index generated column
		// (stripped by getDmlTableInfo before buildLoad sees tableDefs[0].Cols).
		hasHiddenGenerated := false
		for _, col := range table.Cols {
			if col.Hidden && col.GeneratedCol != nil {
				hasHiddenGenerated = true
				break
			}
		}
		require.True(t, hasHiddenGenerated, "expected hidden functional-index generated column")

		// Simulate Instant ADD appending a visible column after hidden columns.
		insertPos := len(table.Cols)
		for i, col := range table.Cols {
			if col.Name == "__mo_rowid" {
				insertPos = i
				break
			}
		}
		added := &planpb.ColDef{
			Name:       "extra",
			OriginName: "extra",
			Typ:        planpb.Type{Id: int32(types.T_int32), Width: 32},
			Default:    &planpb.Default{NullAbility: true},
		}
		table.Cols = append(table.Cols[:insertPos], append([]*planpb.ColDef{added}, table.Cols[insertPos:]...)...)
		table.Name2ColIndex = make(map[string]int32, len(table.Cols))
		for i, col := range table.Cols {
			table.Name2ColIndex[col.Name] = int32(i)
		}
		ctx.tables["self_fk_fi"] = table
		ctx.objects["self_fk_fi"] = &planpb.ObjectRef{Obj: int64(table.TblId), SchemaName: "tpch", ObjName: "self_fk_fi"}

		load := mustParseStmt(t, t.Context(),
			"load data inline format='csv', data='1,1,Alice,2\n' into table self_fk_fi fields terminated by ','")
		defer load.Free()
		_, err = bindAndOptimizeLoadQuery(ctx, load.(*tree.Load), false, true)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err.Error())
		require.ErrorContains(t, err, "legacy LOAD planner does not support generated columns")
	})
}
