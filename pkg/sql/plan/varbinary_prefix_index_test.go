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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func prefixExprContainsFunc(expr *plan.Expr, name string) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if strings.EqualFold(e.F.Func.ObjName, name) {
			return true
		}
		for _, arg := range e.F.Args {
			if prefixExprContainsFunc(arg, name) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, item := range e.List.List {
			if prefixExprContainsFunc(item, name) {
				return true
			}
		}
	}
	return false
}

func planContainsFuncName(p *plan.Plan, name string) bool {
	q := p.GetQuery()
	if q == nil {
		return false
	}
	for _, node := range q.Nodes {
		for _, e := range node.ProjectList {
			if prefixExprContainsFunc(e, name) {
				return true
			}
		}
		for _, e := range node.FilterList {
			if prefixExprContainsFunc(e, name) {
				return true
			}
		}
		for _, e := range node.OnList {
			if prefixExprContainsFunc(e, name) {
				return true
			}
		}
	}
	return false
}

func registerCreateTableWithIndexesForTest(t *testing.T, mock *MockOptimizer, ddl string, baseTblID uint64) *plan.CreateTable {
	t.Helper()
	p, err := runOneStmt(mock, t, ddl)
	require.NoError(t, err)
	ct := p.GetDdl().GetCreateTable()
	require.NotNil(t, ct)

	tbl := ct.GetTableDef()
	tbl.TblId = baseTblID
	tbl.DbName = "tpch"
	tbl.TableType = catalog.SystemOrdinaryRel
	tbl.Name2ColIndex = make(map[string]int32, len(tbl.Cols)+1)
	for i, c := range tbl.Cols {
		c.ColId = uint64(i + 1)
		c.Seqnum = uint32(i + 1)
		tbl.Name2ColIndex[c.Name] = int32(i)
	}
	tbl.Cols = append(tbl.Cols, &plan.ColDef{
		Name:   catalog.Row_ID,
		ColId:  uint64(len(tbl.Cols) + 1),
		Seqnum: uint32(len(tbl.Cols) + 1),
		Typ:    plan.Type{Id: int32(types.T_Rowid), Width: 16},
		Hidden: true,
	})
	tbl.Name2ColIndex[catalog.Row_ID] = int32(len(tbl.Cols) - 1)
	lowerTbl := strings.ToLower(tbl.Name)
	mock.ctxt.tables[lowerTbl] = tbl
	mock.ctxt.objects[lowerTbl] = &plan.ObjectRef{SchemaName: "tpch", ObjName: tbl.Name}
	mock.ctxt.id2name[tbl.TblId] = lowerTbl
	mock.ctxt.pks[lowerTbl] = []int{0}

	for idxOff, idxTbl := range ct.GetIndexTables() {
		idxTbl.TblId = baseTblID + uint64(idxOff) + 1
		idxTbl.DbName = "tpch"
		idxTbl.TableType = catalog.SystemIndexRel
		idxTbl.Name2ColIndex = make(map[string]int32, len(idxTbl.Cols)+1)
		for i, c := range idxTbl.Cols {
			c.ColId = uint64(i + 1)
			c.Seqnum = uint32(i + 1)
			idxTbl.Name2ColIndex[c.Name] = int32(i)
		}
		idxTbl.Cols = append(idxTbl.Cols, &plan.ColDef{
			Name:   catalog.Row_ID,
			ColId:  uint64(len(idxTbl.Cols) + 1),
			Seqnum: uint32(len(idxTbl.Cols) + 1),
			Typ:    plan.Type{Id: int32(types.T_Rowid), Width: 16},
			Hidden: true,
		})
		idxTbl.Name2ColIndex[catalog.Row_ID] = int32(len(idxTbl.Cols) - 1)
		lowerIdx := strings.ToLower(idxTbl.Name)
		mock.ctxt.tables[lowerIdx] = idxTbl
		mock.ctxt.objects[lowerIdx] = &plan.ObjectRef{SchemaName: "tpch", ObjName: idxTbl.Name}
		mock.ctxt.id2name[idxTbl.TblId] = lowerIdx
		mock.ctxt.pks[lowerIdx] = []int{0}
	}
	return ct
}

func TestVarbinaryPrefixIndex_KeyTypes(t *testing.T) {
	t.Run("control_text_and_varchar", func(t *testing.T) {
		got, ok := indexTableKeyTypeForPrefix(Type{Id: int32(types.T_text)})
		require.True(t, ok)
		require.Equal(t, int32(types.T_varchar), got.Id)
		require.Equal(t, int32(types.MaxVarcharLen), got.Width)

		_, ok = indexTableKeyTypeForPrefix(Type{Id: int32(types.T_varchar), Width: 40})
		require.False(t, ok)
	})

	t.Run("binary_varbinary_and_blob", func(t *testing.T) {
		gotBin, ok := indexTableKeyTypeForPrefix(Type{Id: int32(types.T_binary), Width: 10})
		require.True(t, ok)
		require.Equal(t, int32(types.T_varbinary), gotBin.Id)
		require.Equal(t, int32(types.MaxVarBinaryLen), gotBin.Width)

		gotBlob, ok := indexTableKeyTypeForPrefix(Type{Id: int32(types.T_blob)})
		require.True(t, ok)
		require.Equal(t, int32(types.T_varbinary), gotBlob.Id)
		require.Equal(t, int32(types.MaxVarBinaryLen), gotBlob.Width)

		colVB := &ColDef{Typ: Type{Id: int32(types.T_varbinary), Width: 40}}
		gotVB := indexTableKeyTypeForSinglePart(colVB, keyPartWithLength("b", 4))
		require.Equal(t, int32(types.T_varbinary), gotVB.Id)
		require.Equal(t, int32(40), gotVB.Width)

		colBin := &ColDef{Typ: Type{Id: int32(types.T_binary), Width: 10}}
		gotBinSingle := indexTableKeyTypeForSinglePart(colBin, keyPartWithLength("b", 4))
		require.Equal(t, int32(types.T_varbinary), gotBinSingle.Id)
		require.Equal(t, int32(types.MaxVarBinaryLen), gotBinSingle.Width)
	})
}

func TestVarbinaryPrefixIndex_ExpressionsAndProjection(t *testing.T) {
	t.Run("control_varchar_and_text_use_substring", func(t *testing.T) {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		prefixes := map[string]int{"s": 4, "t": 8}

		sExpr, err := builder.makeIndexPartExpr(0, 1, "s", plan.Type{Id: int32(types.T_varchar), Width: 40}, prefixes)
		require.NoError(t, err)
		require.Equal(t, int32(types.T_varchar), sExpr.Typ.Id)
		require.Equal(t, "substring", sExpr.GetF().Func.ObjName)

		tExpr, err := builder.makeIndexPartExpr(0, 2, "t", plan.Type{Id: int32(types.T_text), Width: types.MaxVarcharLen}, prefixes)
		require.NoError(t, err)
		require.Equal(t, int32(types.T_varchar), tExpr.Typ.Id)
		require.Equal(t, "cast", tExpr.GetF().Func.ObjName)
		require.Equal(t, "substring", tExpr.GetF().Args[0].GetF().Func.ObjName)

		_, err = builder.makeIndexPartExpr(0, 3, "bad", plan.Type{Id: int32(types.T_Rowid)}, map[string]int{"bad": 4})
		require.Error(t, err)
	})

	t.Run("binary_varbinary_blob_bytes_v1_use_index_binary_prefix", func(t *testing.T) {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		transforms, err := indexPartTransforms(&IndexDef{
			Parts:           []string{"b", "s"},
			IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"b:4,s:4"}`,
		})
		require.NoError(t, err)

		// Non-binary column alongside binary prefix in bytes_v1 index still uses substring.
		vcExpr, err := builder.makeIndexPartExpr(0, 2, "s", plan.Type{Id: int32(types.T_varchar), Width: 40}, transforms)
		require.NoError(t, err)
		require.Equal(t, "substring", vcExpr.GetF().Func.ObjName)

		cases := []struct {
			name      string
			typ       plan.Type
			wantWidth int32
		}{
			{"varbinary", plan.Type{Id: int32(types.T_varbinary), Width: 40}, 40},
			{"binary", plan.Type{Id: int32(types.T_binary), Width: 10}, types.MaxVarBinaryLen},
			{"blob", plan.Type{Id: int32(types.T_blob), Width: types.MaxBlobLen}, types.MaxVarBinaryLen},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				expr, err := builder.makeIndexPartExpr(0, 1, "b", tc.typ, transforms)
				require.NoError(t, err)
				require.Equal(t, int32(types.T_varbinary), expr.Typ.Id)
				require.Equal(t, tc.wantWidth, expr.Typ.Width)
				require.Equal(t, "_index_binary_prefix", expr.GetF().Func.ObjName)
				require.Len(t, expr.GetF().Args, 2)
				require.Equal(t, int64(4), expr.GetF().Args[1].GetLit().GetI64Val())

				fromInput, err := builder.makeIndexPartExprFromInputExpr(&plan.Expr{
					Typ:  tc.typ,
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1, Name: "b"}},
				}, "b", transforms)
				require.NoError(t, err)
				require.Equal(t, int32(types.T_varbinary), fromInput.Typ.Id)
				require.Equal(t, tc.wantWidth, fromInput.Typ.Width)
				require.Equal(t, "_index_binary_prefix", fromInput.GetF().Func.ObjName)
			})
		}
	})

	t.Run("reject_unconverted_binary_prefix", func(t *testing.T) {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		legacyTransforms, err := indexPartTransforms(&IndexDef{
			Parts:           []string{"k", "b"},
			Unique:          true,
			IndexAlgoParams: `{"prefix_lengths":"b:4"}`,
		})
		require.NoError(t, err)

		for _, typ := range []types.T{types.T_varbinary, types.T_binary, types.T_blob} {
			_, err := builder.makeIndexPartExpr(0, 1, "b", plan.Type{Id: int32(typ)}, legacyTransforms)
			require.ErrorContains(t, err, "offline rebuild", "%v", typ)
		}

		// Unknown encoding fails closed.
		_, err = indexPartTransforms(&IndexDef{
			Parts:           []string{"b"},
			IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v99","prefix_lengths":"b:4"}`,
		})
		require.Error(t, err)
		_, err = indexPartTransforms(&IndexDef{
			Parts:           []string{"b"},
			IndexAlgoParams: `{bad json`,
		})
		require.Error(t, err)
	})

	t.Run("appendIndexPrefixProjection_bytes_v1_and_legacy", func(t *testing.T) {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		bindCtx := NewBindContext(builder, nil)
		lastNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT,
			Stats:    &plan.Stats{Selectivity: 1, Outcnt: 1, Cost: 1, TableCnt: 1},
			ProjectList: []*plan.Expr{
				{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "id", ColPos: 0}}},
				{Typ: plan.Type{Id: int32(types.T_varbinary), Width: 40}, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "vb", ColPos: 1}}},
				{Typ: plan.Type{Id: int32(types.T_binary), Width: 10}, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "bb", ColPos: 2}}},
				{Typ: plan.Type{Id: int32(types.T_blob), Width: types.MaxBlobLen}, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "bl", ColPos: 3}}},
			},
		}, bindCtx)

		v1Transforms, err := indexPartTransforms(&IndexDef{
			Parts:           []string{"vb", "bb", "bl"},
			IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"bb:4,bl:4,vb:4"}`,
		})
		require.NoError(t, err)

		gotID, gotCols, err := appendIndexPrefixProjection(
			builder,
			bindCtx,
			&plan.TableDef{Name: "t"},
			lastNodeID,
			[]string{"vb", "bb", "bl"},
			map[string]int{"id": 0, "vb": 1, "bb": 2, "bl": 3},
			[]int32{1, 2, 3},
			v1Transforms,
			false,
		)
		require.NoError(t, err)
		require.Equal(t, []int32{4, 5, 6}, gotCols)
		proj := builder.qry.Nodes[gotID].ProjectList
		for _, idx := range []int{4, 5, 6} {
			require.Equal(t, int32(types.T_varbinary), proj[idx].Typ.Id)
			require.Equal(t, "_index_binary_prefix", proj[idx].GetF().Func.ObjName)
		}

		_, _, err = appendIndexPrefixProjection(
			builder,
			bindCtx,
			&plan.TableDef{Name: "t"},
			lastNodeID,
			[]string{"vb", "bl"},
			map[string]int{"id": 0, "vb": 1, "bb": 2, "bl": 3},
			[]int32{1, 3},
			map[string]int{"vb": 4, "bl": 4},
			false,
		)
		require.ErrorContains(t, err, "offline rebuild")
	})
}

func TestVarbinaryPrefixIndex_DDLAndDMLPlans(t *testing.T) {
	t.Run("control_varchar_and_text_unique_prefix_insert", func(t *testing.T) {
		mock := NewMockOptimizer(true)
		registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_ctrl_vc (id INT PRIMARY KEY, s VARCHAR(40), UNIQUE KEY uq_s (s(4)))", 91000)
		_, err := runOneStmt(mock, t, "INSERT INTO t_ctrl_vc VALUES (1, 'abcdef')")
		require.NoError(t, err)

		registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_ctrl_txt (id INT PRIMARY KEY, body TEXT, UNIQUE KEY uq_body (body(6)))", 91010)
		_, err = runOneStmt(mock, t, "INSERT INTO t_ctrl_txt VALUES (1, 'prefix_value')")
		require.NoError(t, err)
	})

	t.Run("varbinary_binary_blob_unique_prefix_dml", func(t *testing.T) {
		cases := []struct {
			name      string
			tableName string
			ddl       string
			wantWidth int32
			baseID    uint64
		}{
			{
				name:      "varbinary",
				tableName: "t_vb_plan",
				ddl:       "CREATE TABLE t_vb_plan (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(4)))",
				wantWidth: 40,
				baseID:    91100,
			},
			{
				name:      "binary",
				tableName: "t_bin_plan",
				ddl:       "CREATE TABLE t_bin_plan (id INT PRIMARY KEY, b BINARY(10), UNIQUE KEY uq_b (b(4)))",
				wantWidth: types.MaxVarBinaryLen,
				baseID:    91200,
			},
			{
				name:      "blob",
				tableName: "t_blob_plan",
				ddl:       "CREATE TABLE t_blob_plan (id INT PRIMARY KEY, b BLOB, UNIQUE KEY uq_b (b(4)))",
				wantWidth: types.MaxVarBinaryLen,
				baseID:    91300,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mock := NewMockOptimizer(true)
				ct := registerCreateTableWithIndexesForTest(t, mock, tc.ddl, tc.baseID)
				require.Len(t, ct.IndexTables, 1)
				require.Equal(t, int32(types.T_varbinary), ct.IndexTables[0].Cols[0].Typ.Id)
				require.Equal(t, tc.wantWidth, ct.IndexTables[0].Cols[0].Typ.Width)

				_, err := runOneStmt(mock, t, "INSERT INTO "+tc.tableName+" VALUES (1, 0x0102030405)")
				require.NoError(t, err)
				_, err = runOneStmt(mock, t, "UPDATE "+tc.tableName+" SET b = 0x01020304FF WHERE id = 1")
				require.NoError(t, err)
				_, err = runOneStmt(mock, t, "DELETE FROM "+tc.tableName+" WHERE id = 1")
				require.NoError(t, err)
				_, err = runOneStmt(mock, t, "REPLACE INTO "+tc.tableName+" VALUES (1, 0xFFFE8001AA)")
				require.NoError(t, err)
				_, err = runOneStmt(mock, t, "INSERT INTO "+tc.tableName+" VALUES (2, 0xFFFE8001BB) ON DUPLICATE KEY UPDATE b = 0xFFFE8001CC")
				require.NoError(t, err)
			})
		}
	})

	t.Run("binary_pk_only_secondary_prefix_index_table_type", func(t *testing.T) {
		mock := NewMockOptimizer(true)
		ct := registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_bin_pk_sk (b BINARY(10) PRIMARY KEY, v INT, KEY idx_b (b(4)))", 91400)
		require.Len(t, ct.IndexTables, 1)
		require.Equal(t, int32(types.T_varbinary), ct.IndexTables[0].Cols[0].Typ.Id)
		require.Equal(t, int32(types.MaxVarBinaryLen), ct.IndexTables[0].Cols[0].Typ.Width)
		require.Contains(t, ct.TableDef.Indexes[0].IndexAlgoParams, `"binary_prefix_encoding":"bytes_v1"`)

		transforms, err := indexPartTransforms(ct.TableDef.Indexes[0])
		require.NoError(t, err)
		require.True(t, indexNeedsOwnerMatch(ct.TableDef, ct.TableDef.Indexes[0], transforms))

		_, err = runOneStmt(mock, t, "INSERT INTO t_bin_pk_sk VALUES (0x01020304AA, 1)")
		require.NoError(t, err)
		_, err = runOneStmt(mock, t, "DELETE FROM t_bin_pk_sk WHERE b = 0x01020304AA0000000000")
		require.NoError(t, err)
	})

	t.Run("fresh_ddl_stamps_bytes_v1_only_for_binary_prefixes", func(t *testing.T) {
		mock := NewMockOptimizer(true)
		ctVC := registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_stamp_vc (id INT PRIMARY KEY, s VARCHAR(40), UNIQUE KEY uq_s (s(4)))", 91410)
		require.NotContains(t, ctVC.TableDef.Indexes[0].IndexAlgoParams, "binary_prefix_encoding")

		ctVB := registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_stamp_vb (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(4)), KEY idx_b (b(4)))", 91420)
		require.Contains(t, ctVB.TableDef.Indexes[0].IndexAlgoParams, `"binary_prefix_encoding":"bytes_v1"`)
		require.Contains(t, ctVB.TableDef.Indexes[1].IndexAlgoParams, `"binary_prefix_encoding":"bytes_v1"`)
	})
}

func TestVarbinaryPrefixIndex_LegacyUpgradeAndAlterCopy(t *testing.T) {
	t.Run("reject_legacy_key_maintenance_allow_copy_rebuild", func(t *testing.T) {
		mock := NewMockOptimizer(true)

		// 1. Legacy composite VARBINARY unique + secondary prefix index (unmarked IndexAlgoParams).
		ctComp := registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_leg_comp (id INT PRIMARY KEY, k INT, b VARBINARY(40), UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4)))", 92000)
		ctComp.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4"}`
		ctComp.TableDef.Indexes[1].IndexAlgoParams = `{"prefix_lengths":"b:4"}`

		for _, sqlStr := range []string{
			"INSERT INTO t_leg_comp VALUES (1, 10, 0x0102030405)",
			"UPDATE t_leg_comp SET b = 0x0102030406 WHERE id = 1",
			"DELETE FROM t_leg_comp WHERE id = 1",
			"REPLACE INTO t_leg_comp VALUES (1, 10, 0x0102030407)",
			"INSERT INTO t_leg_comp VALUES (2, 10, 0x0102030408) ON DUPLICATE KEY UPDATE k = 11",
		} {
			_, err := runOneStmt(mock, t, sqlStr)
			require.ErrorContains(t, err, "offline rebuild", "%s", sqlStr)
		}

		// ALTER TABLE ... ALGORITHM=COPY MUST NOT clone or skip unique dedup for legacy binary-prefix indexes.
		altPlan, err := runOneStmt(mock, t, "ALTER TABLE t_leg_comp ADD COLUMN extra INT, ALGORITHM=COPY")
		require.NoError(t, err)
		alt := altPlan.GetDdl().GetAlterTable()
		require.NotNil(t, alt)
		require.False(t, alt.Options.SkipIndexesCopy["uq_kb"])
		require.False(t, alt.Options.SkipIndexesCopy["idx_b"])
		require.False(t, alt.Options.SkipUniqueIdxDedup["uq_kb"])

		// 2. Legacy single-part BLOB unique prefix index (unmarked, hidden col T_varbinary).
		ctBlob := registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_leg_blob (id INT PRIMARY KEY, b BLOB, UNIQUE KEY uq_b (b(4)))", 92010)
		ctBlob.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4"}`

		_, err = runOneStmt(mock, t, "INSERT INTO t_leg_blob VALUES (1, 0x0102030405)")
		require.ErrorContains(t, err, "offline rebuild")

		altBlob, err := runOneStmt(mock, t, "ALTER TABLE t_leg_blob ADD COLUMN extra INT, ALGORITHM=COPY")
		require.NoError(t, err)
		require.False(t, altBlob.GetDdl().GetAlterTable().Options.SkipIndexesCopy["uq_b"])
		require.False(t, altBlob.GetDdl().GetAlterTable().Options.SkipUniqueIdxDedup["uq_b"])

		// 3. Legacy single-part BINARY unique & PK-only secondary (unmarked, hidden col T_binary) fail closed on INSERT,
		//    and ALTER COPY refuses cloning so rebuild upgrades to bytes_v1 + T_varbinary.
		ctBinUQ := registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_leg_bin_uq (id INT PRIMARY KEY, b BINARY(10), UNIQUE KEY uq_b (b(4)))", 92020)
		ctBinUQ.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4"}`
		ctBinUQ.IndexTables[0].Cols[0].Typ = Type{Id: int32(types.T_binary), Width: 10}
		_, err = runOneStmt(mock, t, "INSERT INTO t_leg_bin_uq VALUES (1, 0x0102030405)")
		require.ErrorContains(t, err, "offline rebuild")

		altBinUQ, err := runOneStmt(mock, t, "ALTER TABLE t_leg_bin_uq ADD COLUMN extra INT, ALGORITHM=COPY")
		require.NoError(t, err)
		require.False(t, altBinUQ.GetDdl().GetAlterTable().Options.SkipIndexesCopy["uq_b"])
		require.False(t, altBinUQ.GetDdl().GetAlterTable().Options.SkipUniqueIdxDedup["uq_b"])

		ctBinSK := registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_leg_bin_sk (b BINARY(10) PRIMARY KEY, v INT, KEY idx_b (b(4)))", 92030)
		ctBinSK.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4"}`
		ctBinSK.IndexTables[0].Cols[0].Typ = Type{Id: int32(types.T_binary), Width: 10}
		_, err = runOneStmt(mock, t, "INSERT INTO t_leg_bin_sk VALUES (0x0102030405, 1)")
		require.ErrorContains(t, err, "offline rebuild")

		// 4. Control: fresh bytes_v1 table CAN still clone and skip dedup across ALTER COPY!
		registerCreateTableWithIndexesForTest(t, mock,
			"CREATE TABLE t_v1_copy (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(4)), KEY idx_b (b(4)))", 92040)
		altV1, err := runOneStmt(mock, t, "ALTER TABLE t_v1_copy ADD COLUMN extra INT, ALGORITHM=COPY")
		require.NoError(t, err)
		require.True(t, altV1.GetDdl().GetAlterTable().Options.SkipIndexesCopy["uq_b"])
		require.True(t, altV1.GetDdl().GetAlterTable().Options.SkipIndexesCopy["idx_b"])
		require.True(t, altV1.GetDdl().GetAlterTable().Options.SkipUniqueIdxDedup["uq_b"])
	})

	t.Run("alter_copy_and_repeated_key_handle_corrupt_and_non_binary_params", func(t *testing.T) {
		old := &TableDef{
			Name: "src",
			Cols: []*ColDef{
				{Name: "id", ColId: 0, Seqnum: 1, Typ: Type{Id: int32(types.T_int32), NotNullable: true}},
				{Name: "b", ColId: 1, Seqnum: 2, Typ: Type{Id: int32(types.T_varbinary), Width: 40}},
				{Name: "s", ColId: 2, Seqnum: 3, Typ: Type{Id: int32(types.T_varchar), Width: 40}},
			},
			Name2ColIndex: map[string]int32{"id": 0, "b": 1, "s": 2},
			Pkey:          &PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Indexes: []*plan.IndexDef{
				{
					IndexName:       "uq_s",
					IndexTableName:  "hidden_s",
					Unique:          true,
					Parts:           []string{"s"},
					IndexAlgoParams: `{"prefix_lengths":"s:4"}`,
				},
			},
		}
		target := DeepCopyTableDef(old, true)
		target.Name = "copy"
		ctx := initAlterTableContext(old, target, "db")
		locator := alterCopyPrimaryKeyUnchanged(old, target, ctx, nil)
		clone, err := alterCopyCloneIndexes(old, target, ctx, nil, locator)
		require.NoError(t, err)
		require.True(t, clone["uq_s"], "non-binary VARCHAR prefix index remains cloneable")
		skipDedup := skipUniqueIdxDedup(old, target, ctx.alterColMap, nil)
		require.True(t, skipDedup["uq_s"])

		// Corrupt binary_prefix_encoding fails closed in alterCopyCloneIndexes and disables skipUniqueIdxDedup.
		old.Indexes[0] = &plan.IndexDef{
			IndexName:       "uq_bad",
			IndexTableName:  "hidden_bad",
			Unique:          true,
			Parts:           []string{"b"},
			IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v99","prefix_lengths":"b:4"}`,
		}
		target = DeepCopyTableDef(old, true)
		target.Name = "copy"
		ctx = initAlterTableContext(old, target, "db")
		_, err = alterCopyCloneIndexes(old, target, ctx, nil, locator)
		require.Error(t, err)
		require.False(t, skipUniqueIdxDedup(old, target, ctx.alterColMap, nil)["uq_bad"])

		// Repeated updates must follow the same key contract as direct writes.
		builder := NewQueryBuilder(plan.Query_UPDATE, NewMockCompilerContext(true), false, true)
		input := []*plan.Expr{
			{Typ: old.Cols[0].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: "id"}}},
			{Typ: old.Cols[1].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1, Name: "b"}}},
			{Typ: old.Cols[2].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2, Name: "s"}}},
		}
		v1Key, err := repeatedIndexKey(builder, old, &plan.IndexDef{
			Unique:          true,
			Parts:           []string{"b"},
			IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"b:4"}`,
		}, input, []int{0, 1, 2})
		require.NoError(t, err)
		require.True(t, prefixExprContainsFunc(v1Key, "_index_binary_prefix"))

		_, err = repeatedIndexKey(builder, old, &plan.IndexDef{
			Unique:          true,
			Parts:           []string{"b"},
			IndexAlgoParams: `{"prefix_lengths":"b:4"}`,
		}, input, []int{0, 1, 2})
		require.ErrorContains(t, err, "offline rebuild")

		textKey, err := repeatedIndexKey(builder, old, &plan.IndexDef{
			Unique:          true,
			Parts:           []string{"s"},
			IndexAlgoParams: `{"prefix_lengths":"s:4"}`,
		}, input, []int{0, 1, 2})
		require.NoError(t, err)
		require.True(t, prefixExprContainsFunc(textKey, "substring"))
	})
}

func TestVarbinaryPrefixIndex_InternalFunctionAdmission(t *testing.T) {
	mock := NewMockOptimizer(true)
	ct := registerCreateTableWithIndexesForTest(t, mock,
		"CREATE TABLE t_adm (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(4)))", 92100)

	blockedSQLs := []struct {
		name string
		sql  string
	}{
		{"plain_select_literal", "SELECT _index_binary_prefix(0x0102030405, 4)"},
		{"select_from_table", "SELECT _index_binary_prefix(b, 4) FROM t_adm"},
		{"select_where", "SELECT id FROM t_adm WHERE _index_binary_prefix(b, 4) = 0x01020304"},
		{"create_view", "CREATE VIEW v_adm_bad AS SELECT _index_binary_prefix(b, 4) AS p FROM t_adm"},
		{"generated_stored", "CREATE TABLE t_gen_bad (id INT PRIMARY KEY, b VARBINARY(40), g VARBINARY(40) GENERATED ALWAYS AS (_index_binary_prefix(b, 4)) STORED)"},
		{"generated_virtual", "CREATE TABLE t_gen_vbad (id INT PRIMARY KEY, b VARBINARY(40), g VARBINARY(40) GENERATED ALWAYS AS (_index_binary_prefix(b, 4)) VIRTUAL)"},
		{"check_constraint", "CREATE TABLE t_chk_bad (id INT PRIMARY KEY, b VARBINARY(40), CHECK (_index_binary_prefix(b, 4) = 0x01))"},
		{"default_expr", "CREATE TABLE t_def_bad (id INT PRIMARY KEY, b VARBINARY(40) DEFAULT (_index_binary_prefix(0x010203, 2)))"},
		{"prepare_stmt", "PREPARE ps_bad FROM 'SELECT _index_binary_prefix(0x010203, 2)'"},
	}
	for _, tc := range blockedSQLs {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			_, err := runOneStmt(mock, t, tc.sql)
			require.Error(t, err, "expected internal function rejection for %s", tc.sql)
		})
	}

	t.Run("reject_direct_checkSchemaExprFunctions", func(t *testing.T) {
		fnExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "_index_binary_prefix", []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_varbinary), Width: 40}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1, Name: "b"}}},
			makePlan2Int64ConstExprWithType(4),
		})
		require.NoError(t, err)
		require.Error(t, checkSchemaExprFunctions(context.Background(), fnExpr))
	})

	t.Run("allow_authorized_internal_index_backfill_select", func(t *testing.T) {
		stmts, err := mysql.Parse(context.Background(),
			"SELECT _index_binary_prefix(`b`, 4) FROM `t_adm` WHERE _index_binary_prefix(`b`, 4) IS NOT NULL GROUP BY _index_binary_prefix(`b`, 4) HAVING count(*) > 1 LIMIT 1",
			1)
		require.NoError(t, err)
		defer stmts[0].Free()
		sel, ok := stmts[0].(*tree.Select)
		require.True(t, ok)
		clause, ok := sel.Select.(*tree.SelectClause)
		require.True(t, ok)
		clause.InternalIndexBackfillSourceID = ct.TableDef.TblId

		p, err := BuildPlan(mock.CurrentContext(), stmts[0], false)
		require.NoError(t, err)
		require.True(t, planContainsFuncName(p, "_index_binary_prefix"))
	})
}

func TestVarbinaryPrefixIndex_WidthBoundaryDDL(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		oid  types.T
	}{
		{"blob", types.T_blob},
		{"varbinary", types.T_varbinary},
		{"binary", types.T_binary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := &ColDef{Name: "b", Typ: Type{Id: int32(tc.oid), Width: types.MaxVarBinaryLen}}
			require.NoError(t, checkIndexColumnSupportability(ctx, col, keyPartWithLength("b", types.MaxVarBinaryLen), "unique"))
			require.NoError(t, checkIndexColumnSupportability(ctx, col, keyPartWithLength("b", types.MaxVarBinaryLen), "secondary"))

			err := checkIndexColumnSupportability(ctx, col, keyPartWithLength("b", types.MaxVarBinaryLen+1), "unique")
			require.Error(t, err)
			require.Contains(t, err.Error(), "exceeds maximum key width")

			err = checkIndexColumnSupportability(ctx, col, keyPartWithLength("b", types.MaxVarBinaryLen+1), "secondary")
			require.Error(t, err)
			require.Contains(t, err.Error(), "exceeds maximum key width")
		})
	}

	// BLOB primary key keeps its existing BLOB-not-supported error.
	err := checkIndexColumnSupportability(ctx, &ColDef{Name: "b", Typ: Type{Id: int32(types.T_blob)}}, keyPartWithLength("b", types.MaxVarBinaryLen+1), "primary")
	require.Error(t, err)
	require.Contains(t, err.Error(), "BLOB column 'b' cannot be in index")

	mock := NewMockOptimizer(true)
	_, err = runOneStmt(mock, t, "CREATE TABLE t_blob_ok_max (id INT PRIMARY KEY, b BLOB, UNIQUE KEY uq_b (b(65535)))")
	require.NoError(t, err)
	_, err = runOneStmt(mock, t, "CREATE TABLE t_blob_over_max (id INT PRIMARY KEY, b BLOB, UNIQUE KEY uq_b (b(65536)))")
	require.Error(t, err)
	_, err = runOneStmt(mock, t, "CREATE TABLE t_vb_over_max (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(65536)))")
	require.Error(t, err)
}

func TestVarbinaryPrefixIndex_CloneVsLikeRepresentation(t *testing.T) {
	mock := NewMockOptimizer(true)

	// 1. Mixed legacy unmarked (uq_kb, idx_b) + bytes_v1 (idx_v1) on VARBINARY.
	ctMix := registerCreateTableWithIndexesForTest(
		t, mock,
		"CREATE TABLE t_clone_mix (id INT PRIMARY KEY, k INT, b VARBINARY(40), UNIQUE KEY uq_kb (k, b(4)), KEY idx_b (b(4)), KEY idx_v1 (b(4)))",
		99810,
	)
	for _, idx := range ctMix.TableDef.Indexes {
		if idx.IndexName == "uq_kb" || idx.IndexName == "idx_b" {
			idx.IndexAlgoParams = `{"prefix_lengths":"b:4"}`
		}
	}

	clonePlan, err := runOneStmt(mock, t, "CREATE TABLE dst_clone_mix CLONE t_clone_mix")
	require.NoError(t, err)
	cloneCT := clonePlan.GetDdl().GetCloneTable().GetCreateTable().GetDdl().GetCreateTable()
	require.NotNil(t, cloneCT)
	for _, idx := range cloneCT.TableDef.Indexes {
		v1, err := catalog.HasBinaryPrefixBytesV1Encoding(idx.IndexAlgoParams)
		require.NoError(t, err)
		if idx.IndexName == "idx_v1" {
			require.True(t, v1, "bytes_v1 index must stay bytes_v1 on CLONE")
		} else {
			require.False(t, v1, "legacy index %s must remain legacy unmarked on CLONE", idx.IndexName)
		}
	}

	likePlan, err := runOneStmt(mock, t, "CREATE TABLE dst_like_mix LIKE t_clone_mix")
	require.NoError(t, err)
	likeCT := likePlan.GetDdl().GetCreateTable()
	for _, idx := range likeCT.TableDef.Indexes {
		v1, err := catalog.HasBinaryPrefixBytesV1Encoding(idx.IndexAlgoParams)
		require.NoError(t, err)
		require.True(t, v1, "empty CREATE TABLE ... LIKE must stamp bytes_v1 on %s", idx.IndexName)
	}

	// 2. Legacy single-part BINARY(10) unique prefix index keeps hidden T_binary on CLONE,
	// while empty CREATE TABLE ... LIKE upgrades to T_varbinary + bytes_v1.
	ctBin := registerCreateTableWithIndexesForTest(
		t, mock,
		"CREATE TABLE t_clone_leg_bin (id INT PRIMARY KEY, b BINARY(10), UNIQUE KEY uq_b (b(4)))",
		99820,
	)
	ctBin.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4"}`
	ctBin.IndexTables[0].Cols[0].Typ = Type{Id: int32(types.T_binary), Width: 10}

	binClonePlan, err := runOneStmt(mock, t, "CREATE TABLE dst_clone_bin CLONE t_clone_leg_bin")
	require.NoError(t, err)
	binCloneCT := binClonePlan.GetDdl().GetCloneTable().GetCreateTable().GetDdl().GetCreateTable()
	v1, err := catalog.HasBinaryPrefixBytesV1Encoding(binCloneCT.TableDef.Indexes[0].IndexAlgoParams)
	require.NoError(t, err)
	require.False(t, v1)
	require.Equal(t, int32(types.T_binary), binCloneCT.IndexTables[0].Cols[0].Typ.Id)

	binLikePlan, err := runOneStmt(mock, t, "CREATE TABLE dst_like_bin LIKE t_clone_leg_bin")
	require.NoError(t, err)
	binLikeCT := binLikePlan.GetDdl().GetCreateTable()
	v1, err = catalog.HasBinaryPrefixBytesV1Encoding(binLikeCT.TableDef.Indexes[0].IndexAlgoParams)
	require.NoError(t, err)
	require.True(t, v1)
	require.Equal(t, int32(types.T_varbinary), binLikeCT.IndexTables[0].Cols[0].Typ.Id)

	// 3. Unknown binary_prefix_encoding fails closed on CLONE.
	ctBad := registerCreateTableWithIndexesForTest(
		t, mock,
		"CREATE TABLE t_clone_bad_enc (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(4)))",
		99830,
	)
	ctBad.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4","binary_prefix_encoding":"bytes_v99"}`
	_, err = runOneStmt(mock, t, "CREATE TABLE dst_clone_bad CLONE t_clone_bad_enc")
	require.ErrorContains(t, err, "unsupported binary prefix encoding")

	// 4. Fresh bytes_v1 control keeps bytes_v1 + T_varbinary on CLONE.
	registerCreateTableWithIndexesForTest(
		t, mock,
		"CREATE TABLE t_clone_v1_ctrl (id INT PRIMARY KEY, b BINARY(10), UNIQUE KEY uq_b (b(4)))",
		99840,
	)
	v1ClonePlan, err := runOneStmt(mock, t, "CREATE TABLE dst_clone_v1_ctrl CLONE t_clone_v1_ctrl")
	require.NoError(t, err)
	v1CloneCT := v1ClonePlan.GetDdl().GetCloneTable().GetCreateTable().GetDdl().GetCreateTable()
	v1, err = catalog.HasBinaryPrefixBytesV1Encoding(v1CloneCT.TableDef.Indexes[0].IndexAlgoParams)
	require.NoError(t, err)
	require.True(t, v1)
	require.Equal(t, int32(types.T_varbinary), v1CloneCT.IndexTables[0].Cols[0].Typ.Id)
}

func TestVarbinaryPrefixIndex_ParentUpdateWithForeignKey(t *testing.T) {
	mock := NewMockOptimizer(true)
	ctParent := registerCreateTableWithIndexesForTest(
		t, mock,
		"CREATE TABLE t_fk_parent (id INT PRIMARY KEY, b VARBINARY(40), UNIQUE KEY uq_b (b(4)))",
		99850,
	)
	ctChild := registerCreateTableWithIndexesForTest(
		t, mock,
		"CREATE TABLE t_fk_child (cid INT PRIMARY KEY, pb VARBINARY(40))",
		99860,
	)
	ctChild.TableDef.Fkeys = []*ForeignKeyDef{{
		Name:        "fk_pb",
		Cols:        []uint64{ctChild.TableDef.Cols[1].ColId},
		ForeignTbl:  ctParent.TableDef.TblId,
		ForeignCols: []uint64{ctParent.TableDef.Cols[1].ColId},
	}}
	ctParent.TableDef.RefChildTbls = []uint64{ctChild.TableDef.TblId}

	updPlan, err := runOneStmt(mock, t, "UPDATE t_fk_parent SET b = 0x0102030405 WHERE id = 1")
	require.NoError(t, err)
	require.True(t, planContainsFuncName(updPlan, "_index_binary_prefix"))

	// Unknown binary_prefix_encoding on the referenced parent unique index fails closed during FK lock projection.
	ctParent.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:4","binary_prefix_encoding":"bytes_v99"}`
	_, err = runOneStmt(mock, t, "UPDATE t_fk_parent SET b = 0x0102030406 WHERE id = 1")
	require.ErrorContains(t, err, "unsupported binary prefix encoding")
}

func TestCheckConstraintAssertAdmission(t *testing.T) {
	mock := NewMockOptimizer(true)
	registerCreateTableWithIndexesForTest(t, mock, "CREATE TABLE src(x INT PRIMARY KEY)", 92200)
	registerCreateTableWithIndexesForTest(t, mock, "CREATE TABLE dst(b BOOL)", 92210)
	for _, tc := range []struct{ name, sql string }{
		{"insert_select", "INSERT IGNORE INTO dst SELECT _check_constraint_assert(x > 0, 'synthetic', TRUE) FROM src"},
		{"select", "SELECT _check_constraint_assert(FALSE, 'synthetic', TRUE)"},
		{"prepare", "PREPARE ps_bad FROM 'SELECT _check_constraint_assert(FALSE, ''synthetic'', TRUE)'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(mock, t, tc.sql)
			require.ErrorContains(t, err, "_check_constraint_assert")
		})
	}
	t.Run("schema_policy", func(t *testing.T) {
		ctx := context.Background()
		args := []*plan.Expr{makePlan2BoolConstExprWithType(true), makePlan2StringConstExprWithType("legacy")}
		strict, err := BindFuncExprImplByPlanExpr(ctx, "_check_constraint_assert", args)
		require.NoError(t, err)
		require.NoError(t, checkSchemaExprFunctions(ctx, strict))
		ignore, err := BindFuncExprImplByPlanExpr(ctx, "_check_constraint_assert", append(args, makePlan2BoolConstExprWithType(true)))
		require.NoError(t, err)
		require.Error(t, checkSchemaExprFunctions(ctx, ignore))
	})
	t.Run("check_ddl", func(t *testing.T) {
		registerCreateTableWithIndexesForTest(t, mock, "CREATE TABLE compat(x INT, CONSTRAINT ck CHECK(_check_constraint_assert(x > 0,'legacy')))", 92220)
		_, err := runOneStmt(mock, t, "ALTER TABLE compat MODIFY COLUMN x BIGINT")
		require.NoError(t, err)
	})
	t.Run("generated_ddl", func(t *testing.T) {
		registerCreateTableWithIndexesForTest(t, mock, "CREATE TABLE compat_g(x INT, b BOOL GENERATED ALWAYS AS (_check_constraint_assert(x > 0,'legacy')) STORED)", 92230)
	})
}
