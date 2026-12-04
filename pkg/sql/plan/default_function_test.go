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
	"encoding/json"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func mustParseDefaultColRef(t *testing.T, name string) *tree.UnresolvedName {
	t.Helper()
	parts := strings.Split(name, ".")
	cstrs := make([]*tree.CStr, len(parts))
	for i, p := range parts {
		cstrs[i] = tree.NewCStr(p, 1)
	}
	return tree.NewUnresolvedName(cstrs...)
}

func registerDefaultFuncTestTable(t *testing.T, mock *MockOptimizer, createSQL string) {
	t.Helper()
	p, err := buildSingleStmt(mock, t, createSQL)
	require.NoError(t, err)
	td := p.GetDdl().GetCreateTable().GetTableDef()
	require.NotNil(t, td)
	if td.DbName == "" {
		td.DbName = "tpch"
	}
	hasRowID := false
	for _, c := range td.Cols {
		if c.Name == catalog.Row_ID {
			hasRowID = true
			break
		}
	}
	if !hasRowID {
		td.Cols = append(td.Cols, &planpb.ColDef{
			Name:   catalog.Row_ID,
			Hidden: true,
			Typ:    planpb.Type{Id: int32(types.T_Rowid)},
		})
	}
	td.Name2ColIndex = make(map[string]int32, len(td.Cols))
	for i, c := range td.Cols {
		td.Name2ColIndex[c.Name] = int32(i)
	}
	mock.ctxt.tables[td.Name] = td
	mock.ctxt.objects[td.Name] = &planpb.ObjectRef{
		SchemaName: td.DbName,
		ObjName:    td.Name,
	}
	t.Cleanup(func() {
		delete(mock.ctxt.tables, td.Name)
		delete(mock.ctxt.objects, td.Name)
	})
}

func TestDefaultFunctionBindAndPlan(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, `
		CREATE TABLE def_t (
			id INT PRIMARY KEY AUTO_INCREMENT,
			a INT DEFAULT 42,
			b VARCHAR(20) DEFAULT 'hello',
			c INT NULL,
			nn INT NOT NULL,
			du DECIMAL(10, 2) UNSIGNED DEFAULT 3.14,
			e ENUM('x', 'y') DEFAULT 'y',
			s SET('r', 'w') DEFAULT 'r',
			expr_def INT DEFAULT (1 + 2),
			ts_def DATETIME DEFAULT CURRENT_TIMESTAMP,
			gen INT GENERATED ALWAYS AS (a + 1) STORED
		)
	`)

	// View over def_t
	viewData, err := json.Marshal(ViewData{
		Stmt:            "CREATE VIEW v_def_t AS SELECT a, nn, a + 1 AS expr_col FROM def_t",
		DefaultDatabase: "tpch",
		SecurityType:    "DEFINER",
	})
	require.NoError(t, err)
	mock.ctxt.tables["v_def_t"] = &planpb.TableDef{
		Name:      "v_def_t",
		DbName:    "tpch",
		TableType: catalog.SystemViewRel,
		ViewSql: &planpb.ViewDef{
			View: string(viewData),
		},
		Cols: []*planpb.ColDef{
			{Name: "a", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[1].Typ.Id}},
			{Name: "nn", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[4].Typ.Id, NotNullable: true}},
			{Name: "expr_col", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[1].Typ.Id}},
		},
	}
	mock.ctxt.objects["v_def_t"] = &planpb.ObjectRef{
		SchemaName: "tpch",
		ObjName:    "v_def_t",
	}
	t.Cleanup(func() {
		delete(mock.ctxt.tables, "v_def_t")
		delete(mock.ctxt.objects, "v_def_t")
	})

	t.Run("select literal, unsigned decimal, enum, set, auto_increment and nullable defaults", func(t *testing.T) {
		p, err := runOneStmt(mock, t, "SELECT DEFAULT(id), DEFAULT(a), DEFAULT(def_t.b), DEFAULT(tpch.def_t.c), DEFAULT(du), DEFAULT(e), DEFAULT(e) + 0, DEFAULT(s) FROM def_t")
		require.NoError(t, err)
		require.NotNil(t, p)

		ctx := mock.ctxt.GetContext()
		proc := mock.ctxt.GetProcess()
		for _, typID := range []types.T{
			types.T_int8, types.T_int16, types.T_int32, types.T_int64,
			types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
			types.T_float32, types.T_float64,
		} {
			col := &planpb.ColDef{
				Name: "c",
				Typ:  planpb.Type{Id: int32(typID), NotNullable: true, AutoIncr: true},
			}
			expr, err := resolveColumnDefaultFuncExpr(ctx, col, "c", "tpch", proc, false, "", "")
			require.NoError(t, err, typID.String())
			require.False(t, expr.Typ.AutoIncr)
			require.NotNil(t, expr.GetLit(), typID.String())
			require.False(t, expr.GetLit().Isnull, typID.String())
		}
		badCol := &planpb.ColDef{
			Name: "c",
			Typ:  planpb.Type{Id: int32(types.T_varchar), NotNullable: true, AutoIncr: true},
		}
		_, err = resolveColumnDefaultFuncExpr(ctx, badCol, "c", "tpch", proc, false, "", "")
		require.Error(t, err)
	})

	t.Run("with rollup and window function preserves DEFAULT(col)", func(t *testing.T) {
		p, err := runOneStmt(mock, t, "SELECT a, DEFAULT(b), ROW_NUMBER() OVER () FROM def_t GROUP BY a WITH ROLLUP")
		require.NoError(t, err)
		require.NotNil(t, p)
	})

	t.Run("only_full_group_by allows DEFAULT(col) with aggregate", func(t *testing.T) {
		p, err := runOneStmt(mock, t, "SELECT DEFAULT(a), COUNT(*) FROM def_t")
		require.NoError(t, err)
		require.NotNil(t, p)
	})

	t.Run("rejects select alias", func(t *testing.T) {
		_, err := runOneStmt(mock, t, "SELECT 1 AS alias_x, DEFAULT(alias_x) FROM def_t")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadFieldError))
	})

	t.Run("no default errors (1364)", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT DEFAULT(nn) FROM def_t",
			"SELECT DEFAULT(gen) FROM def_t",
			"SELECT DEFAULT(a) FROM (SELECT a FROM def_t) dt",
			"WITH cte AS (SELECT a FROM def_t) SELECT DEFAULT(a) FROM cte",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "sql=%s err=%v", sql, err)
		}
	})

	t.Run("expression default errors (3773)", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT DEFAULT(expr_def) FROM def_t",
			"SELECT DEFAULT(ts_def) FROM def_t",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDefaultAsValGenerated), "sql=%s err=%v", sql, err)
		}
	})

	t.Run("view passthrough, nested view, and view-internal error boundaries", func(t *testing.T) {
		p, err := runOneStmt(mock, t, "SELECT DEFAULT(a) FROM v_def_t")
		require.NoError(t, err)
		require.NotNil(t, p)

		for _, sql := range []string{
			"SELECT DEFAULT(nn) FROM v_def_t",
			"SELECT DEFAULT(expr_col) FROM v_def_t",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForViewField), "sql=%s err=%v", sql, err)
		}

		// Nested view: v2_def_t -> v_def_t -> def_t
		v2Data, err := json.Marshal(ViewData{
			Stmt:            "CREATE VIEW v2_def_t AS SELECT a, nn FROM v_def_t",
			DefaultDatabase: "tpch",
			SecurityType:    "DEFINER",
		})
		require.NoError(t, err)
		mock.ctxt.tables["v2_def_t"] = &planpb.TableDef{
			Name:      "v2_def_t",
			DbName:    "tpch",
			TableType: catalog.SystemViewRel,
			ViewSql:   &planpb.ViewDef{View: string(v2Data)},
			Cols: []*planpb.ColDef{
				{Name: "a", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[1].Typ.Id}},
				{Name: "nn", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[4].Typ.Id, NotNullable: true}},
			},
		}
		mock.ctxt.objects["v2_def_t"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "v2_def_t"}
		t.Cleanup(func() {
			delete(mock.ctxt.tables, "v2_def_t")
			delete(mock.ctxt.objects, "v2_def_t")
		})
		_, err = runOneStmt(mock, t, "SELECT DEFAULT(a) FROM v2_def_t")
		require.NoError(t, err)
		_, err = runOneStmt(mock, t, "SELECT DEFAULT(nn) FROM v2_def_t")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForViewField))

		// View-internal queries against base table or derived table must report 1364, not 1423.
		vInnerDerivedData, err := json.Marshal(ViewData{
			Stmt:            "CREATE VIEW v_inner_dt AS SELECT DEFAULT(a) AS x FROM (SELECT a FROM def_t) dt",
			DefaultDatabase: "tpch",
			SecurityType:    "DEFINER",
		})
		require.NoError(t, err)
		mock.ctxt.tables["v_inner_dt"] = &planpb.TableDef{
			Name:      "v_inner_dt",
			DbName:    "tpch",
			TableType: catalog.SystemViewRel,
			ViewSql:   &planpb.ViewDef{View: string(vInnerDerivedData)},
			Cols:      []*planpb.ColDef{{Name: "x", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[1].Typ.Id}}},
		}
		mock.ctxt.objects["v_inner_dt"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "v_inner_dt"}
		t.Cleanup(func() {
			delete(mock.ctxt.tables, "v_inner_dt")
			delete(mock.ctxt.objects, "v_inner_dt")
		})
		_, err = runOneStmt(mock, t, "SELECT x FROM v_inner_dt")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField))

		vInnerBaseData, err := json.Marshal(ViewData{
			Stmt:            "CREATE VIEW v_inner_nn AS SELECT DEFAULT(nn) AS x FROM def_t",
			DefaultDatabase: "tpch",
			SecurityType:    "DEFINER",
		})
		require.NoError(t, err)
		mock.ctxt.tables["v_inner_nn"] = &planpb.TableDef{
			Name:      "v_inner_nn",
			DbName:    "tpch",
			TableType: catalog.SystemViewRel,
			ViewSql:   &planpb.ViewDef{View: string(vInnerBaseData)},
			Cols:      []*planpb.ColDef{{Name: "x", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[4].Typ.Id}}},
		}
		mock.ctxt.objects["v_inner_nn"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "v_inner_nn"}
		t.Cleanup(func() {
			delete(mock.ctxt.tables, "v_inner_nn")
			delete(mock.ctxt.objects, "v_inner_nn")
		})
		_, err = runOneStmt(mock, t, "SELECT x FROM v_inner_nn")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField))
	})

	t.Run("hidden column and UpdateBinder qualifier rejection", func(t *testing.T) {
		_, err := runOneStmt(mock, t, "SELECT DEFAULT(__mo_rowid) FROM def_t")
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadFieldError))

		ub := NewUpdateBinder(mock.ctxt.GetContext(), nil, nil, mock.ctxt.tables["def_t"].Cols)
		_, err = ub.BindDefaultFunc(mustParseDefaultColRef(t, "wrong_tbl.a"), 0)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadFieldError))
	})

	t.Run("DML contexts: INSERT, ODKU, UPDATE, REPLACE", func(t *testing.T) {
		for _, sql := range []string{
			"INSERT INTO def_t(id, a, b, nn) VALUES (1, DEFAULT(a), DEFAULT(a), 0)",
			"INSERT INTO def_t(id, a, b, nn) VALUES (1, 10, 'x', 0) ON DUPLICATE KEY UPDATE a = DEFAULT(a)",
			"UPDATE def_t SET a = DEFAULT(a) + 1",
			"UPDATE def_t SET a = DEFAULT(a) + 5, e = DEFAULT(e), s = DEFAULT(s)",
			"REPLACE INTO def_t SET id = 1, a = DEFAULT(a), nn = 0",
		} {
			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err, sql)
			require.NotNil(t, p)
		}
	})

	t.Run("DDL default/generated/partition reject DEFAULT(col)", func(t *testing.T) {
		for _, sql := range []string{
			"CREATE TABLE bad_def (a INT DEFAULT 1, b INT DEFAULT (DEFAULT(a)))",
			"CREATE TABLE bad_gen (a INT DEFAULT 1, b INT GENERATED ALWAYS AS (DEFAULT(a)) STORED)",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.Error(t, err, sql)
		}
	})
}
