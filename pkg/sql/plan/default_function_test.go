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
	"slices"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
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

func TestDefaultFunctionSignedLiterals(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, `CREATE TABLE signed_t (
		a INT DEFAULT -1, b INT DEFAULT (-1), c INT DEFAULT ((-1)),
		d INT DEFAULT +7, e INT DEFAULT (+7),
		f DECIMAL(8,2) DEFAULT -1.25, g DOUBLE DEFAULT +1e2,
		h BIGINT DEFAULT -9223372036854775808, i INT DEFAULT (0 - 1)
	)`)
	for _, tc := range []struct{ column, origin string }{
		{"a", "-1"}, {"d", "+7"}, {"f", "-1.25"}, {"g", "+1e2"}, {"h", "-9223372036854775808"},
	} {
		t.Run(tc.column, func(t *testing.T) {
			col := FindColumn(mock.ctxt.tables["signed_t"].Cols, tc.column)
			require.Equal(t, tc.origin, col.Default.OriginString)
			p, err := buildSingleStmt(mock, t, "SELECT DEFAULT("+tc.column+") FROM signed_t")
			require.NoError(t, err)
			q := resolveQueryPlan(p).GetQuery()
			got := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList[0]
			require.Equal(t, col.Default.Expr.Typ.Id, got.Typ.Id)
			require.NotNil(t, got.GetLit())
			require.Equal(t, col.Default.Expr.GetLit().Value, got.GetLit().Value)
		})
	}
	for _, column := range []string{"b", "c", "e", "i"} {
		_, err := buildSingleStmt(mock, t, "SELECT DEFAULT("+column+") FROM signed_t")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDefaultAsValGenerated), "%s: %v", column, err)
	}
}

func TestDefaultFunctionLegacySignedLiterals(t *testing.T) {
	// Old writers persisted identical defaults for a and b. Only the
	// original CREATE distinguishes their syntax after constant folding.
	def := &planpb.Default{Expr: makePlan2Int32ConstExprWithType(-1), OriginString: "(-1)"}
	catalogTable := &planpb.TableDef{
		Name: "legacy", TblId: 42, LogicalId: 42, TableType: catalog.SystemOrdinaryRel,
		Createsql: "CREATE TABLE legacy (id INT, PRIMARY KEY(id), a INT DEFAULT - 1, b INT DEFAULT (-1))",
		Cols: []*planpb.ColDef{
			{Name: "id", Seqnum: 0},
			{Name: "a", Seqnum: 1, Typ: def.Expr.Typ, Default: def},
			{Name: "b", Seqnum: 2, Typ: def.Expr.Typ, Default: def},
		},
	}
	td := *catalogTable
	require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), nil, &td))
	require.Equal(t, "-1", td.Cols[1].Default.OriginString)
	require.Same(t, catalogTable.Cols[2], td.Cols[2])
	require.Equal(t, "(-1)", catalogTable.Cols[1].Default.OriginString)
	got, err := resolveColumnDefaultFuncExpr(t.Context(), td.Cols[1], "a", "tpch", nil)
	require.NoError(t, err)
	require.Equal(t, int32(-1), got.GetLit().GetI32Val())
	_, err = resolveColumnDefaultFuncExpr(t.Context(), td.Cols[2], "b", "tpch", nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDefaultAsValGenerated))

	probe := *catalogTable
	probe.Createsql = `CREATE TABLE legacy (id INT, "a" INT DEFAULT -1, b INT DEFAULT (-1))`
	require.NoError(t, MigrateLegacyCatalogTableDef(defines.WithAuthorizationViewBinding(t.Context()), nil, &probe))
	require.Equal(t, "-1", probe.Cols[1].Default.OriginString)
	require.Equal(t, "(-1)", probe.Cols[2].Default.OriginString)

	for _, tc := range []struct {
		name string
		edit func(*planpb.TableDef)
	}{
		{"missing SQL", func(t *planpb.TableDef) { t.Createsql = "" }},
		{"invalid SQL", func(t *planpb.TableDef) { t.Createsql = "CREATE TABLE (" }},
		{"CREATE LIKE", func(t *planpb.TableDef) { t.Createsql = "CREATE TABLE legacy LIKE source_t" }},
		{"copy replaced original", func(t *planpb.TableDef) { t.TblId++ }},
		{"in-place default change", func(t *planpb.TableDef) { t.Version++ }},
		{"column replaced", func(t *planpb.TableDef) { t.Cols[1].Seqnum = 3 }},
		{"mismatched name", func(t *planpb.TableDef) { t.Cols[1].Name = "other" }},
		{"different literal", func(t *planpb.TableDef) { t.Cols[1].Default.OriginString = "(+1)" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := DeepCopyTableDef(catalogTable, true)
			tc.edit(current)
			before := current.Cols[1].Default.OriginString
			require.NoError(t, MigrateLegacyCatalogTableDef(t.Context(), nil, current))
			require.Equal(t, before, current.Cols[1].Default.OriginString)
		})
	}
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
			ts_nn_def DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			ts_now_nn DATETIME NOT NULL DEFAULT NOW(),
			ts_expr_def DATETIME DEFAULT (CURRENT_TIMESTAMP),
			gen INT GENERATED ALWAYS AS (a + 1) STORED
		)
	`)

	// The catalog restores NOT NULL from the persisted default descriptor.
	mock.ctxt.tables["def_t"] = tableDumpDDLCatalog(mock.ctxt.tables["def_t"])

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
			expr, err := resolveColumnDefaultFuncExpr(ctx, col, "c", "tpch", proc)
			require.NoError(t, err, typID.String())
			require.False(t, expr.Typ.AutoIncr)
			require.NotNil(t, expr.GetLit(), typID.String())
			require.False(t, expr.GetLit().Isnull, typID.String())
		}
		badCol := &planpb.ColDef{
			Name: "c",
			Typ:  planpb.Type{Id: int32(types.T_varchar), NotNullable: true, AutoIncr: true},
		}
		_, err = resolveColumnDefaultFuncExpr(ctx, badCol, "c", "tpch", proc)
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

	t.Run("derived fields inherit source defaults or use the materialized result type", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT DEFAULT(a) FROM (SELECT a FROM def_t) dt",
			"SELECT DEFAULT(a) FROM (SELECT a FROM (SELECT a FROM def_t) d1) d2",
			"WITH cte AS (SELECT a FROM def_t) SELECT DEFAULT(a) FROM cte",
			"SELECT DEFAULT(x) FROM (SELECT a AS x FROM def_t LIMIT 1) dt",
			"SELECT DEFAULT(a) FROM (SELECT a FROM (SELECT a FROM def_t LIMIT 1) d1) d2",
			"SELECT DEFAULT(a) FROM (SELECT DISTINCT a FROM def_t) dt",
			"SELECT DEFAULT(a) FROM (SELECT a FROM def_t GROUP BY a) dt",
			"SELECT DEFAULT(a) FROM (SELECT a FROM def_t HAVING a > 0) dt",
			"SELECT DEFAULT(a) FROM (SELECT a FROM def_t HAVING 1 = 1) dt",
			"SELECT DEFAULT(a) FROM (SELECT a, ROW_NUMBER() OVER () AS rn FROM def_t) dt",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			q := resolveQueryPlan(p).GetQuery()
			expr := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList[0]
			require.Equal(t, int32(types.T_int32), expr.Typ.Id, sql)
			require.Equal(t, int32(42), expr.GetLit().GetI32Val(), sql)
		}

		for _, tc := range []struct {
			sql  string
			null bool
		}{
			{"SELECT DEFAULT(col) FROM (SELECT 1 AS col) dt", false},
			{"SELECT DEFAULT(x) FROM (SELECT x FROM (SELECT 1 AS x) d1) dt", false},
			{"SELECT DEFAULT(x) FROM (SELECT COUNT(*) AS x FROM def_t) dt", false},
			{"SELECT DEFAULT(x) FROM (SELECT nn AS x FROM def_t UNION ALL SELECT nn FROM def_t) dt", false},
			{"SELECT DEFAULT(a) FROM (SELECT MAX(a) AS a FROM def_t) dt", true},
			{"SELECT DEFAULT(x) FROM (SELECT SUM(nn) AS x FROM def_t) dt", true},
			{"SELECT DEFAULT(x) FROM (SELECT MAX(1) AS x FROM def_t) dt", true},
			{"SELECT DEFAULT(x) FROM (SELECT nn AS x FROM def_t UNION ALL SELECT a FROM def_t) dt", true},
			{"SELECT DEFAULT(a) FROM (SELECT a + 1 AS a FROM def_t LIMIT 1) dt", true},
			{"SELECT DEFAULT(a) FROM (SELECT a FROM def_t UNION ALL SELECT a FROM def_t) dt", true},
			{"SELECT DEFAULT(gen) FROM (SELECT gen FROM def_t LIMIT 1) dt", true},
			{"SELECT DEFAULT(expr_def) FROM (SELECT expr_def FROM def_t LIMIT 1) dt", true},
			{"WITH RECURSIVE cte AS (SELECT a FROM def_t UNION ALL SELECT a + 1 FROM cte WHERE a < 10) SELECT DEFAULT(a) FROM cte", true},
			{"WITH RECURSIVE cte AS (SELECT 1 AS x UNION ALL SELECT x + 1 FROM cte WHERE x < 2) SELECT DEFAULT(x) FROM cte", true},
		} {
			t.Run(tc.sql, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err)
				q := resolveQueryPlan(p).GetQuery()
				expr := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList[0]
				require.NotNil(t, expr.GetLit(), expr.String())
				require.Equal(t, tc.null, expr.GetLit().Isnull, expr.String())
				if !tc.null {
					require.True(t, proto.Equal(expr.GetLit(), makePlan2Int64ConstExprWithType(0).GetLit()) ||
						proto.Equal(expr.GetLit(), makePlan2Int32ConstExprWithType(0).GetLit()), expr.String())
				}
			})
		}
		for _, sql := range []string{
			"SELECT DEFAULT(nn) FROM def_t",
			"SELECT DEFAULT(gen) FROM def_t",
			"SELECT DEFAULT(nn) FROM (SELECT nn FROM def_t LIMIT 1) dt",
			"SELECT DEFAULT(x) FROM (SELECT MIN(nn) AS x FROM def_t) dt",
			"SELECT DEFAULT(a) FROM (SELECT a + 1 AS a FROM def_t) dt",
			"SELECT DEFAULT(x) FROM (SELECT 1 AS x FROM def_t) dt",
			"SELECT DEFAULT(x) FROM (SELECT a + 1 AS x FROM (SELECT a FROM def_t LIMIT 1) t) dt",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "sql=%s err=%v", sql, err)
		}
	})

	t.Run("materialized string functions follow strict mode", func(t *testing.T) {
		proc := newPlanTestProcess(t)
		opt := NewMockOptimizer(false, proc)
		for _, mode := range []string{"STRICT_TRANS_TABLES", ""} {
			proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
				if name == "sql_mode" {
					return mode, nil
				}
				return nil, nil
			})
			p, err := buildSingleStmt(opt, t, "SELECT DEFAULT(x), DEFAULT(y), DEFAULT(z), DEFAULT(k) "+
				"FROM (SELECT CONCAT('a','b') x, CAST('a' AS CHAR) y, 'a' z, IFNULL(NULL,'b') k) dt")
			require.NoError(t, err)
			q := resolveQueryPlan(p).GetQuery()
			fields := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList
			require.Len(t, fields, 4)
			for i, field := range fields {
				require.NotNil(t, field.GetLit())
				require.Equal(t, i < 2 && mode != "", field.GetLit().Isnull, "mode=%s column=%d", mode, i)
			}
		}
	})

	t.Run("expression default errors (3773) and bare CURRENT_TIMESTAMP defaults", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT DEFAULT(expr_def) FROM def_t",
			"SELECT DEFAULT(ts_expr_def) FROM def_t",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDefaultAsValGenerated), "sql=%s err=%v", sql, err)
		}

		for _, sql := range []string{
			"SELECT DEFAULT(ts_def), DEFAULT(ts_nn_def), DEFAULT(ts_now_nn) FROM def_t",
		} {
			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err, sql)
			require.NotNil(t, p)
		}

		ctx := mock.ctxt.GetContext()
		proc := mock.ctxt.GetProcess()
		tsNullCol := mock.ctxt.tables["def_t"].Cols[9]
		require.Equal(t, "ts_def", tsNullCol.Name)
		tsNullExpr, err := resolveColumnDefaultFuncExpr(ctx, tsNullCol, "ts_def", "tpch", proc)
		require.NoError(t, err)
		require.NotNil(t, tsNullExpr.GetLit())
		require.True(t, tsNullExpr.GetLit().Isnull)

		tsNNCol := mock.ctxt.tables["def_t"].Cols[10]
		require.Equal(t, "ts_nn_def", tsNNCol.Name)
		tsNNExpr, err := resolveColumnDefaultFuncExpr(ctx, tsNNCol, "ts_nn_def", "tpch", proc)
		require.NoError(t, err)
		require.NotNil(t, tsNNExpr.GetLit())
		require.False(t, tsNNExpr.GetLit().Isnull)
		require.Equal(t, int64(types.ZeroDatetime), tsNNExpr.GetLit().GetDatetimeval())

		dtZero, err := temporalZeroDefaultExpr(ctx, planpb.Type{Id: int32(types.T_datetime), NotNullable: true})
		require.NoError(t, err)
		require.Equal(t, int64(types.ZeroDatetime), dtZero.GetLit().GetDatetimeval())
		tsZero, err := temporalZeroDefaultExpr(ctx, planpb.Type{Id: int32(types.T_timestamp), NotNullable: true})
		require.NoError(t, err)
		require.Equal(t, int64(types.ZeroTimestamp), tsZero.GetLit().GetTimestampval())
		dZero, err := temporalZeroDefaultExpr(ctx, planpb.Type{Id: int32(types.T_date), NotNullable: true})
		require.NoError(t, err)
		require.Equal(t, int32(types.ZeroDate), dZero.GetLit().GetDateval())
		tmZero, err := temporalZeroDefaultExpr(ctx, planpb.Type{Id: int32(types.T_time), NotNullable: true})
		require.NoError(t, err)
		require.Equal(t, int64(0), tmZero.GetLit().GetTimeval())

		_, err = temporalZeroDefaultExpr(ctx, planpb.Type{Id: int32(types.T_int64)})
		require.Error(t, err)
		require.False(t, isTemporalNowDefault(&planpb.Default{Expr: makePlan2Int64ConstExprWithType(1)}, planpb.Type{Id: int32(types.T_int64)}))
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
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "sql=%s err=%v", sql, err)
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
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField))

		// A view definition reports the missing default of its input field.
		vInnerDerivedData, err := json.Marshal(ViewData{
			Stmt:            "CREATE VIEW v_inner_dt AS SELECT DEFAULT(nn) AS x FROM (SELECT nn FROM def_t LIMIT 1) dt",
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

		// A view preserves the source default across either LIMIT boundary.
		for _, vDef := range []struct {
			name string
			stmt string
		}{
			{"v_dt_limit", "CREATE VIEW v_dt_limit AS SELECT a FROM (SELECT a FROM def_t LIMIT 1) dt"},
			{"v_limit", "CREATE VIEW v_limit AS SELECT a FROM def_t LIMIT 1"},
		} {
			vd, err := json.Marshal(ViewData{
				Stmt:            vDef.stmt,
				DefaultDatabase: "tpch",
				SecurityType:    "DEFINER",
			})
			require.NoError(t, err)
			mock.ctxt.tables[vDef.name] = &planpb.TableDef{
				Name:      vDef.name,
				DbName:    "tpch",
				TableType: catalog.SystemViewRel,
				ViewSql:   &planpb.ViewDef{View: string(vd)},
				Cols:      []*planpb.ColDef{{Name: "a", Typ: planpb.Type{Id: mock.ctxt.tables["def_t"].Cols[1].Typ.Id}}},
			}
			mock.ctxt.objects[vDef.name] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: vDef.name}
			name := vDef.name
			t.Cleanup(func() {
				delete(mock.ctxt.tables, name)
				delete(mock.ctxt.objects, name)
			})
			_, err = runOneStmt(mock, t, "SELECT DEFAULT(a) FROM "+name)
			require.NoError(t, err, name)
		}
		_, err = runOneStmt(mock, t, "SELECT DEFAULT(a) FROM (SELECT a FROM v_limit) dt")
		require.NoError(t, err)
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

	t.Run("DDL default/partition reject DEFAULT(col), generated column allows valid DEFAULT(col) and rebinds on ALTER", func(t *testing.T) {
		for _, sql := range []string{
			"CREATE TABLE bad_def (a INT DEFAULT 1, b INT DEFAULT (DEFAULT(a)))",
			"CREATE TABLE bad_gen_self (a INT DEFAULT 1, b INT GENERATED ALWAYS AS (DEFAULT(b)) STORED)",
			"CREATE TABLE bad_gen_ref (a INT DEFAULT 1, b INT GENERATED ALWAYS AS (a + 1) STORED, c INT GENERATED ALWAYS AS (DEFAULT(b)) STORED)",
			"CREATE TABLE bad_gen_fwd_ref (g1 INT GENERATED ALWAYS AS (DEFAULT(g2)) STORED, g2 INT GENERATED ALWAYS AS (1) STORED)",
			"CREATE TABLE bad_gen_missing (a INT DEFAULT 1, b INT GENERATED ALWAYS AS (DEFAULT(no_such)) STORED)",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.Error(t, err, sql)
		}

		// Forward reference to DEFAULT(col) defined later in CREATE TABLE.
		fwdPlan, err := buildSingleStmt(mock, t, "CREATE TABLE fwd_gen_t (g INT GENERATED ALWAYS AS (a + DEFAULT(a)) STORED, a INT NOT NULL DEFAULT 5)")
		require.NoError(t, err)
		fwdTd := fwdPlan.GetDdl().GetCreateTable().GetTableDef()
		require.NotNil(t, fwdTd)
		require.Contains(t, fwdTd.Cols[0].GeneratedCol.Expr.String(), "i32val:5")

		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_def_t (a INT DEFAULT 5, g INT GENERATED ALWAYS AS (a + DEFAULT(a)) STORED)")
		alterPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_def_t ALTER a SET DEFAULT 6")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_COPY, alterPlan.GetDdl().GetAlterTable().GetAlgorithmType())
		copyTd := alterPlan.GetDdl().GetAlterTable().GetCopyTableDef()
		require.NotNil(t, copyTd)
		require.Equal(t, "g", copyTd.Cols[1].Name)
		require.NotNil(t, copyTd.Cols[1].GeneratedCol)
		// Rebound generated column expr should contain literal 6 (not 5).
		gExprJSON := copyTd.Cols[1].GeneratedCol.Expr.String()
		require.Contains(t, gExprJSON, "6")
		require.NotContains(t, gExprJSON, "i64val:5")

		// MODIFY COLUMN also uses COPY and rebinds generated columns using DEFAULT(col).
		modPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_def_t MODIFY COLUMN a INT DEFAULT 7")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_COPY, modPlan.GetDdl().GetAlterTable().GetAlgorithmType())
		modCopyTd := modPlan.GetDdl().GetAlterTable().GetCopyTableDef()
		require.NotNil(t, modCopyTd)
		require.Contains(t, modCopyTd.Cols[1].GeneratedCol.Expr.String(), "7")

		// COLLATE over DEFAULT(col) must be tracked for rebind and RENAME COLUMN guard.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_collate_t (a VARCHAR(8) DEFAULT 'x', g VARCHAR(8) GENERATED ALWAYS AS (DEFAULT(a) COLLATE utf8mb4_bin) STORED)")
		collateAlterPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_collate_t ALTER a SET DEFAULT 'y'")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_COPY, collateAlterPlan.GetDdl().GetAlterTable().GetAlgorithmType())
		collateCopyTd := collateAlterPlan.GetDdl().GetAlterTable().GetCopyTableDef()
		require.NotNil(t, collateCopyTd)
		require.Contains(t, collateCopyTd.Cols[1].GeneratedCol.Expr.String(), "y")
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_collate_t RENAME COLUMN a TO b")
		require.Error(t, err)

		// A folded DEFAULT has no ColRef, but still depends on the old name.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_def_only_t (a INT DEFAULT 5, g INT GENERATED ALWAYS AS (DEFAULT(a) + 1) STORED, c INT)")
		for _, clause := range []string{
			"RENAME COLUMN a TO b",
			"CHANGE COLUMN a b INT DEFAULT 9",
			"CHANGE COLUMN a b INT DEFAULT 5, ALGORITHM=COPY",
		} {
			_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_def_only_t "+clause)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDependentByGeneratedColumn), "%s: %v", clause, err)
		}
		change, err := buildSingleStmt(mock, t, "ALTER TABLE gen_def_only_t CHANGE COLUMN a a INT DEFAULT 9")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_COPY, change.GetDdl().GetAlterTable().GetAlgorithmType())
		changed := change.GetDdl().GetAlterTable().GetCopyTableDef()
		require.Contains(t, changed.Cols[1].GeneratedCol.Expr.String(), "i32val:9")
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_def_only_t CHANGE COLUMN c d INT")
		require.NoError(t, err)
		require.False(t, generatedColReferencesDefaultOf(mock.ctxt.GetContext(), "a + 1", "a"))
		require.False(t, generatedColReferencesDefaultOf(mock.ctxt.GetContext(), "", "a"))

		// Cover astContainsDefaultFunc and parseGeneratedColExprWithDefaultFunc branches.
		for _, exprStr := range []string{
			"DEFAULT(a)",
			"(DEFAULT(a))",
			"a + DEFAULT(a)",
			"-DEFAULT(a)",
			"a = DEFAULT(a)",
			"a > 0 AND DEFAULT(a) > 0",
			"a > 0 OR DEFAULT(a) > 0",
			"a > 0 XOR DEFAULT(a) > 0",
			"NOT (DEFAULT(a) IS NULL)",
			"DEFAULT(a) IS NOT NULL",
			"DEFAULT(a) IS UNKNOWN",
			"DEFAULT(a) IS NOT UNKNOWN",
			"DEFAULT(a) IS TRUE",
			"DEFAULT(a) IS NOT TRUE",
			"DEFAULT(a) IS FALSE",
			"DEFAULT(a) IS NOT FALSE",
			"a BETWEEN DEFAULT(a) AND 10",
			"CAST(DEFAULT(a) AS SIGNED)",
			"BIT_CAST(DEFAULT(a) AS INT)",
			"IF(a > 0, DEFAULT(a), 0)",
			"CASE WHEN a = 1 THEN DEFAULT(a) ELSE 0 END",
		} {
			stmt, expr, ok := parseGeneratedColExprWithDefaultFunc(mock.ctxt.GetContext(), exprStr)
			require.True(t, ok, exprStr)
			require.NotNil(t, expr, exprStr)
			stmt.Free()
		}
		for _, badExprStr := range []string{"a + 1", "1, 2", "SELECT FROM"} {
			_, _, ok := parseGeneratedColExprWithDefaultFunc(mock.ctxt.GetContext(), badExprStr)
			require.False(t, ok, badExprStr)
		}

		// BIT_CAST(DEFAULT(a) AS INT) must be tracked for rebind and RENAME COLUMN guard.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_bitcast_t (a BINARY(4) DEFAULT 0x05000000, g INT GENERATED ALWAYS AS (BIT_CAST(DEFAULT(a) AS INT)) STORED)")
		bitcastAlterPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_bitcast_t ALTER a SET DEFAULT 0x08000000")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_COPY, bitcastAlterPlan.GetDdl().GetAlterTable().GetAlgorithmType())
		bitcastCopyTd := bitcastAlterPlan.GetDdl().GetAlterTable().GetCopyTableDef()
		require.NotNil(t, bitcastCopyTd)
		require.Contains(t, bitcastCopyTd.Cols[1].GeneratedCol.Expr.String(), `\010`)
		require.NotContains(t, bitcastCopyTd.Cols[1].GeneratedCol.Expr.String(), `\005`)
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_bitcast_t RENAME COLUMN a TO b")
		require.Error(t, err)

		// Unrelated metadata-only MODIFY/CHANGE COLUMN must remain eligible for INPLACE
		// even when the table has a generated column referencing DEFAULT(other_col).
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_inplace_t (a INT DEFAULT 5, b INT, g INT GENERATED ALWAYS AS (DEFAULT(a) + 1) STORED)")
		modUnrelatedPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t MODIFY COLUMN b INT COMMENT 'updated', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, modUnrelatedPlan.GetDdl().GetAlterTable().GetAlgorithmType())

		chgUnrelatedPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t CHANGE COLUMN b b INT COMMENT 'updated2', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, chgUnrelatedPlan.GetDdl().GetAlterTable().GetAlgorithmType())

		// Modifying the referenced column or the DEFAULT()-bearing generated column must require COPY.
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t MODIFY COLUMN a INT DEFAULT 9, ALGORITHM=INPLACE")
		require.Error(t, err)
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t CHANGE COLUMN a a INT DEFAULT 9, ALGORITHM=INPLACE")
		require.Error(t, err)
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t MODIFY COLUMN g INT GENERATED ALWAYS AS (DEFAULT(a) + 2) STORED, ALGORITHM=INPLACE")
		require.Error(t, err)
		require.False(t, columnChangeAffectsGeneratedDefaultFunc(mock.ctxt.GetContext(), nil, "a"))

		// Metadata-only ALTER on a column referenced by DEFAULT(col) must allow INPLACE
		// when type/width/nullability/DEFAULT semantics are strictly preserved, and require COPY otherwise.
		modRefMetadataPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t MODIFY COLUMN a INT DEFAULT 5 COMMENT 'note', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, modRefMetadataPlan.GetDdl().GetAlterTable().GetAlgorithmType())

		chgRefMetadataPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t CHANGE COLUMN a a INT DEFAULT 5 COMMENT 'note2', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, chgRefMetadataPlan.GetDdl().GetAlterTable().GetAlgorithmType())

		// Omitting explicit DEFAULT or changing nullability must require COPY.
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t MODIFY COLUMN a INT COMMENT 'dropped default', ALGORITHM=INPLACE")
		require.Error(t, err)
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t MODIFY COLUMN a INT NOT NULL DEFAULT 5, ALGORITHM=INPLACE")
		require.Error(t, err)

		// Widening VARCHAR on a DEFAULT(col)-referenced column must require COPY, while pure COMMENT allows INPLACE.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_varchar_t (a VARCHAR(10) DEFAULT 'hi', g VARCHAR(20) GENERATED ALWAYS AS (CONCAT(DEFAULT(a), '!')) STORED)")
		modVarcharMetaPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_varchar_t MODIFY COLUMN a VARCHAR(10) DEFAULT 'hi' COMMENT 'c', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, modVarcharMetaPlan.GetDdl().GetAlterTable().GetAlgorithmType())
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_varchar_t MODIFY COLUMN a VARCHAR(20) DEFAULT 'hi', ALGORITHM=INPLACE")
		require.Error(t, err)

		// Column without explicit DEFAULT: pure COMMENT allows INPLACE, adding DEFAULT requires COPY.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_nodef_t (a INT, g INT GENERATED ALWAYS AS (COALESCE(DEFAULT(a), 0)) STORED)")
		modNoDefMetaPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_nodef_t MODIFY COLUMN a INT COMMENT 'c', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, modNoDefMetaPlan.GetDdl().GetAlterTable().GetAlgorithmType())
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_nodef_t MODIFY COLUMN a INT DEFAULT 1, ALGORITHM=INPLACE")
		require.Error(t, err)

		// Normalized equivalent DEFAULT expression (e.g. CURRENT_TIMESTAMP vs CURRENT_TIMESTAMP())
		// allows INPLACE, while changing ON UPDATE requires COPY.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE gen_exprdef_t (ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, g TIMESTAMP GENERATED ALWAYS AS (DEFAULT(ts)) STORED)")
		modNormDefPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_exprdef_t MODIFY COLUMN ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP() ON UPDATE CURRENT_TIMESTAMP COMMENT 'ok', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, modNormDefPlan.GetDdl().GetAlterTable().GetAlgorithmType())
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_exprdef_t MODIFY COLUMN ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT 'drop on update', ALGORITHM=INPLACE")
		require.Error(t, err)

		// Duplicate ON UPDATE / DEFAULT attributes must fail closed to COPY.
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_exprdef_t MODIFY COLUMN ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, ALGORITHM=INPLACE")
		require.Error(t, err)
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_inplace_t MODIFY COLUMN a INT DEFAULT 9 DEFAULT 5, ALGORITHM=INPLACE")
		require.Error(t, err)

		// Same-statement DEFAULT CHARSET / COLLATE change + MODIFY COLUMN must fail closed to COPY.
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_varchar_t DEFAULT CHARSET=latin1, MODIFY COLUMN a VARCHAR(10) DEFAULT 'hi' COMMENT 'c', ALGORITHM=INPLACE")
		require.Error(t, err)

		// Empty-member SET('', 'a') DEFAULT 1 must preserve its stored bitmap (1, not empty display string 0)
		// across UPDATE ... SET s = DEFAULT(s) and INSERT ... ON DUPLICATE KEY UPDATE s = DEFAULT(s).
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE set_empty_member_t (id INT PRIMARY KEY, s SET('', 'a') DEFAULT 1)")
		updSetDefaultFunc, err := buildSingleStmt(mock, t, "UPDATE set_empty_member_t SET s = DEFAULT(s)")
		require.NoError(t, err)
		updNodes := resolveQueryPlan(updSetDefaultFunc).GetQuery().GetNodes()
		var hasSetBitmapOne func(*planpb.Expr) bool
		hasSetBitmapOne = func(e *planpb.Expr) bool {
			if e == nil {
				return false
			}
			if lit := e.GetLit(); lit != nil && lit.GetU64Val() == 1 && isSetPlanType(&e.Typ) {
				return true
			}
			if fn := e.GetF(); fn != nil {
				if fn.GetFunc().GetObjName() == "cast_index_to_set_value" {
					return false
				}
				if fn.GetFunc().GetObjName() == "cast_set_index_value_to_index" &&
					len(fn.Args) == 2 && fn.Args[1].GetLit() != nil && fn.Args[1].GetLit().GetI64Val() == 1 {
					return true
				}
				for _, arg := range fn.Args {
					if hasSetBitmapOne(arg) {
						return true
					}
				}
			}
			return false
		}
		var foundBitmap bool
		for _, n := range updNodes {
			for _, expr := range n.GetProjectList() {
				if hasSetBitmapOne(expr) {
					foundBitmap = true
				}
			}
		}
		require.True(t, foundBitmap, "UPDATE SET s = DEFAULT(s) must preserve SET bitmap 1")

		odkuSetDefaultFunc, err := buildSingleStmt(mock, t, "INSERT INTO set_empty_member_t VALUES (1, 'a') ON DUPLICATE KEY UPDATE s = DEFAULT(s)")
		require.NoError(t, err)
		require.NotNil(t, odkuSetDefaultFunc)

		// DEFAULT(ENUM/SET) assigned to integer or evaluated in arithmetic/comparison
		// contexts must preserve ordinal/bitmap rather than display text.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE enum_int_t (id INT PRIMARY KEY, e ENUM('a','17') DEFAULT '17', s SET('a','17') DEFAULT '17', n INT, n2 INT, str VARCHAR(20))")
		var containsDisplayCall func(*planpb.Expr, string) bool
		containsDisplayCall = func(e *planpb.Expr, fnName string) bool {
			if e == nil {
				return false
			}
			if fn := e.GetF(); fn != nil {
				if fn.GetFunc().GetObjName() == fnName {
					return true
				}
				for _, arg := range fn.Args {
					if containsDisplayCall(arg, fnName) {
						return true
					}
				}
			}
			return false
		}
		var containsEnumValTwo func(*planpb.Expr) bool
		containsEnumValTwo = func(e *planpb.Expr) bool {
			if e == nil {
				return false
			}
			if lit := e.GetLit(); lit != nil && isEnumPlanType(&e.Typ) && lit.GetEnumVal() == 2 {
				return true
			}
			if fn := e.GetF(); fn != nil {
				if fn.GetFunc().GetObjName() == moEnumCastValueToIndexFun && isEnumPlanType(&e.Typ) {
					return true
				}
				for _, arg := range fn.Args {
					if containsEnumValTwo(arg) {
						return true
					}
				}
			}
			return false
		}

		insEnumInt, err := buildSingleStmt(mock, t, "INSERT INTO enum_int_t (id, n, n2, str) VALUES (1, DEFAULT(e), DEFAULT(s), DEFAULT(e))")
		require.NoError(t, err)
		insNodes := resolveQueryPlan(insEnumInt).GetQuery().GetNodes()
		var insValueScan *planpb.Node
		for _, n := range insNodes {
			if n.GetNodeType() == planpb.Node_VALUE_SCAN {
				insValueScan = n
				break
			}
		}
		require.NotNil(t, insValueScan)
		require.Len(t, insValueScan.GetRowsetData().GetCols(), 4)
		colNExpr := insValueScan.GetRowsetData().GetCols()[1].GetData()[0].GetExpr()
		colN2Expr := insValueScan.GetRowsetData().GetCols()[2].GetData()[0].GetExpr()
		colStrExpr := insValueScan.GetRowsetData().GetCols()[3].GetData()[0].GetExpr()
		require.False(t, containsDisplayCall(colNExpr, moEnumCastIndexToValueFun), "INSERT INTO n DEFAULT(e) must not wrap display string")
		require.True(t, containsEnumValTwo(colNExpr), "INSERT INTO n DEFAULT(e) must preserve ordinal 2")
		require.False(t, containsDisplayCall(colN2Expr, moSetCastIndexToValueFun), "INSERT INTO n2 DEFAULT(s) must not wrap display string")
		require.True(t, containsDisplayCall(colStrExpr, moEnumCastIndexToValueFun), "INSERT INTO str DEFAULT(e) must keep display string")

		insEnumArith, err := buildSingleStmt(mock, t, "INSERT INTO enum_int_t (id, n) VALUES (2, DEFAULT(e) + 0)")
		require.NoError(t, err)
		require.NotNil(t, insEnumArith)
		for _, n := range resolveQueryPlan(insEnumArith).GetQuery().GetNodes() {
			if n.GetNodeType() == planpb.Node_VALUE_SCAN {
				arithExpr := n.GetRowsetData().GetCols()[1].GetData()[0].GetExpr()
				require.False(t, containsDisplayCall(arithExpr, moEnumCastIndexToValueFun))
				var containsValTwo func(*planpb.Expr) bool
				containsValTwo = func(e *planpb.Expr) bool {
					if e == nil {
						return false
					}
					if lit := e.GetLit(); lit != nil && !lit.Isnull {
						switch v := lit.Value.(type) {
						case *planpb.Literal_EnumVal:
							return v.EnumVal == 2
						case *planpb.Literal_I32Val:
							return v.I32Val == 2
						case *planpb.Literal_I64Val:
							return v.I64Val == 2
						case *planpb.Literal_U64Val:
							return v.U64Val == 2
						case *planpb.Literal_Fval:
							return v.Fval == 2
						case *planpb.Literal_Dval:
							return v.Dval == 2
						}
					}
					if fn := e.GetF(); fn != nil {
						for _, arg := range fn.Args {
							if containsValTwo(arg) {
								return true
							}
						}
					}
					return false
				}
				require.True(t, containsEnumValTwo(arithExpr) || containsValTwo(arithExpr), arithExpr.String())
			}
		}

		updEnumInt, err := buildSingleStmt(mock, t, "UPDATE enum_int_t SET n = DEFAULT(e), n2 = DEFAULT(s), str = DEFAULT(e)")
		require.NoError(t, err)
		var foundStrDisplay, foundRawTwo bool
		for _, n := range resolveQueryPlan(updEnumInt).GetQuery().GetNodes() {
			if n.GetNodeType() == planpb.Node_PROJECT {
				for _, e := range n.GetProjectList() {
					if containsDisplayCall(e, moEnumCastIndexToValueFun) {
						foundStrDisplay = true
					}
					if containsEnumValTwo(e) && !containsDisplayCall(e, moEnumCastIndexToValueFun) {
						foundRawTwo = true
					}
				}
			}
		}
		require.True(t, foundStrDisplay, "UPDATE SET str = DEFAULT(e) must keep display string")
		require.True(t, foundRawTwo, "UPDATE SET n = DEFAULT(e) must preserve raw ordinal 2")

		odkuEnumInt, err := buildSingleStmt(mock, t, "INSERT INTO enum_int_t (id, n, n2) VALUES (1, 9, 9) ON DUPLICATE KEY UPDATE n = DEFAULT(e), n2 = DEFAULT(s)")
		require.NoError(t, err)
		require.NotNil(t, odkuEnumInt)
		var odkuFoundRawTwo bool
		for _, n := range resolveQueryPlan(odkuEnumInt).GetQuery().GetNodes() {
			for _, e := range n.GetProjectList() {
				if containsEnumValTwo(e) && !containsDisplayCall(e, moEnumCastIndexToValueFun) {
					odkuFoundRawTwo = true
				}
			}
		}
		require.True(t, odkuFoundRawTwo, "ODKU n = DEFAULT(e) must preserve raw ordinal 2")

		selEnumArith, err := buildSingleStmt(mock, t, "SELECT DEFAULT(e) + 0, DEFAULT(e) = 2, -DEFAULT(e), DEFAULT(e) BETWEEN 1 AND 3, DEFAULT(e) FROM enum_int_t")
		require.NoError(t, err)
		selNodes := resolveQueryPlan(selEnumArith).GetQuery().GetNodes()
		var selProj *planpb.Node
		for _, n := range selNodes {
			if n.GetNodeType() == planpb.Node_PROJECT {
				selProj = n
			}
		}
		require.NotNil(t, selProj)
		require.Len(t, selProj.GetProjectList(), 5)
		for idx := 0; idx < 4; idx++ {
			require.False(t, containsDisplayCall(selProj.GetProjectList()[idx], moEnumCastIndexToValueFun), "expr %d must use ordinal", idx)
		}
		require.True(t, containsDisplayCall(selProj.GetProjectList()[4], moEnumCastIndexToValueFun), "SELECT DEFAULT(e) must keep display string")

		// REPLACE INTO VALUES and REPLACE INTO SET must preserve ordinal/bitmap for numeric targets
		// and keep display string for string targets.
		for _, sql := range []string{
			"REPLACE INTO enum_int_t (id, n, n2, str) VALUES (3, DEFAULT(e), DEFAULT(s), DEFAULT(e))",
			"REPLACE INTO enum_int_t SET id = 4, n = DEFAULT(e), n2 = DEFAULT(s), str = DEFAULT(e)",
		} {
			repPlan, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			var repValScan *planpb.Node
			for _, n := range resolveQueryPlan(repPlan).GetQuery().GetNodes() {
				if n.GetNodeType() == planpb.Node_VALUE_SCAN && n.GetRowsetData() != nil {
					repValScan = n
					break
				}
			}
			require.NotNil(t, repValScan, sql)
			require.Len(t, repValScan.GetRowsetData().GetCols(), 4, sql)
			repN := repValScan.GetRowsetData().GetCols()[1].GetData()[0].GetExpr()
			repN2 := repValScan.GetRowsetData().GetCols()[2].GetData()[0].GetExpr()
			repStr := repValScan.GetRowsetData().GetCols()[3].GetData()[0].GetExpr()
			require.False(t, containsDisplayCall(repN, moEnumCastIndexToValueFun), sql)
			require.True(t, containsEnumValTwo(repN), sql)
			require.False(t, containsDisplayCall(repN2, moSetCastIndexToValueFun), sql)
			require.True(t, containsDisplayCall(repStr, moEnumCastIndexToValueFun), sql)
		}

		// Raw DEFAULT(SET) assigned to BIGINT UNSIGNED (T_uint64) must clear Typ.Enumvalues.
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE enum_u64_t (id INT PRIMARY KEY, s SET('a','17') DEFAULT '17', u BIGINT UNSIGNED)")
		insU64, err := buildSingleStmt(mock, t, "INSERT INTO enum_u64_t (id, u) VALUES (1, DEFAULT(s))")
		require.NoError(t, err)
		var u64Expr *planpb.Expr
		for _, n := range resolveQueryPlan(insU64).GetQuery().GetNodes() {
			if n.GetNodeType() == planpb.Node_VALUE_SCAN && n.GetRowsetData() != nil {
				u64Expr = n.GetRowsetData().GetCols()[1].GetData()[0].GetExpr()
				break
			}
		}
		require.NotNil(t, u64Expr)
		require.Empty(t, u64Expr.Typ.Enumvalues, "BIGINT UNSIGNED target must not leak SET Enumvalues")
		require.False(t, containsDisplayCall(u64Expr, moSetCastIndexToValueFun))

		// INSERT INTO SET('', 'a') DEFAULT 1 with DEFAULT(s) must preserve bitmap 1 (no display wrapper).
		insSetEmpty, err := buildSingleStmt(mock, t, "INSERT INTO set_empty_member_t (id, s) VALUES (4, DEFAULT(s))")
		require.NoError(t, err)
		var insSetExpr *planpb.Expr
		for _, n := range resolveQueryPlan(insSetEmpty).GetQuery().GetNodes() {
			if n.GetNodeType() == planpb.Node_VALUE_SCAN && n.GetRowsetData() != nil {
				insSetExpr = n.GetRowsetData().GetCols()[1].GetData()[0].GetExpr()
				break
			}
		}
		require.NotNil(t, insSetExpr)
		require.True(t, hasSetBitmapOne(insSetExpr), "INSERT INTO SET('', 'a') DEFAULT(s) must preserve bitmap 1")

		// Wrong table qualifier in DEFAULT(wrong_tbl.e) + 0 must fail cleanly rather than matching target table.
		_, err = buildSingleStmt(mock, t, "INSERT INTO enum_int_t (id, n) VALUES (5, DEFAULT(wrong_tbl.e) + 0)")
		require.Error(t, err)
	})
}

func TestDefaultFunctionExternalTable(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, `CREATE EXTERNAL TABLE ext_defaults (
		id INT NOT NULL, label VARCHAR(255) DEFAULT 'style', n INT
	) INFILE {'filepath'='ignored.csv'}`)

	t.Run("declared and implicit defaults", func(t *testing.T) {
		p, err := buildSingleStmt(mock, t, "SELECT DEFAULT(label), DEFAULT(e.n) FROM ext_defaults e LIMIT 1")
		require.NoError(t, err)
		q := resolveQueryPlan(p).GetQuery()
		require.True(t, slices.ContainsFunc(q.Nodes, func(n *planpb.Node) bool {
			return n.NodeType == planpb.Node_EXTERNAL_SCAN
		}))
		fields := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList
		require.Len(t, fields, 2)
		require.Equal(t, int32(types.T_varchar), fields[0].Typ.Id)
		require.Equal(t, "style", fields[0].GetLit().GetSval())
		require.Equal(t, int32(types.T_int32), fields[1].Typ.Id)
		require.True(t, fields[1].GetLit().GetIsnull())
	})

	t.Run("scan columns keep default eligibility across projections", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT DEFAULT(p) FROM (SELECT __mo_filepath AS p FROM ext_defaults) d",
			"SELECT DEFAULT(d.label) FROM (SELECT p AS label FROM (SELECT __mo_filepath AS p FROM ext_defaults) i) d",
			"WITH c AS (SELECT __mo_filepath AS p FROM ext_defaults) SELECT DEFAULT(p) FROM c",
			"SELECT DEFAULT(p) FROM (SELECT __mo_filepath AS p FROM ext_defaults LIMIT 1) d",
			"SELECT DEFAULT(p) FROM (SELECT result AS p FROM generate_series(1,2) g) d",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "%s: %v", sql, err)
		}
	})

	t.Run("declared fields and new expressions keep their own defaults", func(t *testing.T) {
		p, err := buildSingleStmt(mock, t, `SELECT DEFAULT(p), DEFAULT(n), DEFAULT(x)
			FROM (SELECT label AS p, n, CONCAT(__mo_filepath, 'x') AS x FROM ext_defaults LIMIT 1) d`)
		require.NoError(t, err)
		q := resolveQueryPlan(p).GetQuery()
		fields := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList
		require.Len(t, fields, 3)
		require.Equal(t, "style", fields[0].GetLit().GetSval())
		require.True(t, fields[1].GetLit().GetIsnull())
		require.True(t, fields[2].GetLit().GetIsnull())
	})

	for _, col := range []string{"id", catalog.ExternalFilePath} {
		_, err := buildSingleStmt(mock, t, "SELECT DEFAULT("+col+") FROM ext_defaults")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "%s: %v", col, err)
	}
	_, err := buildSingleStmt(mock, t, "SELECT DEFAULT(__mo_file_line) FROM ext_defaults")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadFieldError), "%v", err)
}

func TestDefaultFunctionQuotedColumnOriginAndAlterDefault(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, tc := range []struct {
		name       string
		tableName  string
		colDDL     string
		alterCol   string
		wantOrigin string
	}{
		{
			name:       "space_column",
			tableName:  "t_def_space_col",
			colDDL:     "`with space`",
			alterCol:   "`with space`",
			wantOrigin: "default(`with space`)",
		},
		{
			name:       "keyword_column",
			tableName:  "t_def_kw_col",
			colDDL:     "`select`",
			alterCol:   "`select`",
			wantOrigin: "default(`select`)",
		},
		{
			name:       "backtick_column",
			tableName:  "t_def_bt_col",
			colDDL:     "`a``b`",
			alterCol:   "`a``b`",
			wantOrigin: "default(`a``b`)",
		},
		{
			name:       "dollar_quoted_column",
			tableName:  "t_def_dollar_col",
			colDDL:     "`$a$`",
			alterCol:   "`$a$`",
			wantOrigin: "default(`$a$`)",
		},
		{
			name:       "ignore_space_func_column",
			tableName:  "t_def_count_col",
			colDDL:     "`count`",
			alterCol:   "`count`",
			wantOrigin: "default(`count`)",
		},
		{
			name:       "matrixone keyword minus",
			tableName:  "t_def_minus_col",
			colDDL:     "`minus`",
			alterCol:   "`minus`",
			wantOrigin: "default(`minus`)",
		},
		{
			name:       "matrixone keyword ilike",
			tableName:  "t_def_ilike_col",
			colDDL:     "`ilike`",
			alterCol:   "`ilike`",
			wantOrigin: "default(`ilike`)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			createSQL := "CREATE TABLE " + tc.tableName + " (id INT PRIMARY KEY, " + tc.colDDL + " INT DEFAULT 5, g INT GENERATED ALWAYS AS (DEFAULT(" + tc.colDDL + ")) STORED)"
			registerDefaultFuncTestTable(t, mock, createSQL)
			td := mock.ctxt.tables[tc.tableName]
			require.NotNil(t, td)
			gCol := FindColumn(td.Cols, "g")
			require.NotNil(t, gCol)
			require.NotNil(t, gCol.GeneratedCol)
			require.Equal(t, tc.wantOrigin, gCol.GeneratedCol.OriginString)

			stmt, expr, ok := parseGeneratedColExprWithDefaultFunc(mock.ctxt.GetContext(), gCol.GeneratedCol.OriginString)
			require.True(t, ok)
			require.NotNil(t, expr)
			stmt.Free()

			ignoreSpaceStmt, err := parsers.ParseOneWithSQLMode(mock.ctxt.GetContext(), dialect.MYSQL, "SELECT "+gCol.GeneratedCol.OriginString, 1, "IGNORE_SPACE")
			require.NoError(t, err)
			ignoreSpaceStmt.Free()

			alterSQL := "ALTER TABLE " + tc.tableName + " ALTER COLUMN " + tc.alterCol + " SET DEFAULT 6"
			alterPlan, err := buildSingleStmt(mock, t, alterSQL)
			require.NoError(t, err, alterSQL)
			require.NotNil(t, alterPlan)
			require.Equal(t, planpb.AlterTable_COPY, alterPlan.GetDdl().GetAlterTable().GetAlgorithmType())
			copyTD := alterPlan.GetDdl().GetAlterTable().GetCopyTableDef()
			require.NotNil(t, copyTD)
			copyG := FindColumn(copyTD.Cols, "g")
			require.NotNil(t, copyG)
			require.NotNil(t, copyG.GeneratedCol)
			require.Equal(t, tc.wantOrigin, copyG.GeneratedCol.OriginString)
			require.Equal(t, int32(6), copyG.GeneratedCol.Expr.GetLit().GetI32Val())
		})
	}

	// Mixed expressions combining ordinary column references (including hyphenated/spaced
	// identifiers) with DEFAULT(...) must preserve identifier quoting across the whole
	// persisted OriginString so ALTER COPY reparses and rebinds reliably.
	for _, tc := range []struct {
		name       string
		tableName  string
		createSQL  string
		alterSQL   string
		wantOrigin string
	}{
		{
			name:       "mixed hyphenated column and DEFAULT",
			tableName:  "t_def_mixed_hyphen",
			createSQL:  "CREATE TABLE t_def_mixed_hyphen (id INT PRIMARY KEY, `a-b` INT DEFAULT 5, g INT GENERATED ALWAYS AS (`a-b` + DEFAULT(`a-b`)) STORED)",
			alterSQL:   "ALTER TABLE t_def_mixed_hyphen ALTER COLUMN `a-b` SET DEFAULT 6",
			wantOrigin: "(`a-b` + default(`a-b`))",
		},
		{
			name:       "mixed spaced column and keyword DEFAULT",
			tableName:  "t_def_mixed_space_kw",
			createSQL:  "CREATE TABLE t_def_mixed_space_kw (id INT PRIMARY KEY, `with space` INT DEFAULT 1, `minus` INT DEFAULT 5, g INT GENERATED ALWAYS AS (`with space` + DEFAULT(`minus`)) STORED)",
			alterSQL:   "ALTER TABLE t_def_mixed_space_kw ALTER COLUMN `minus` SET DEFAULT 6",
			wantOrigin: "(`with space` + default(`minus`))",
		},
		{
			name:       "mixed ordinary column and DEFAULT",
			tableName:  "t_def_mixed_ordinary",
			createSQL:  "CREATE TABLE t_def_mixed_ordinary (id INT PRIMARY KEY, a INT DEFAULT 5, g INT GENERATED ALWAYS AS (a + DEFAULT(a)) STORED)",
			alterSQL:   "ALTER TABLE t_def_mixed_ordinary ALTER COLUMN a SET DEFAULT 6",
			wantOrigin: "(`a` + default(`a`))",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registerDefaultFuncTestTable(t, mock, tc.createSQL)
			td := mock.ctxt.tables[tc.tableName]
			require.NotNil(t, td)
			gCol := FindColumn(td.Cols, "g")
			require.NotNil(t, gCol)
			require.NotNil(t, gCol.GeneratedCol)
			require.Equal(t, tc.wantOrigin, gCol.GeneratedCol.OriginString)

			stmt, expr, ok := parseGeneratedColExprWithDefaultFunc(mock.ctxt.GetContext(), gCol.GeneratedCol.OriginString)
			require.True(t, ok)
			require.NotNil(t, expr)
			stmt.Free()

			alterPlan, err := buildSingleStmt(mock, t, tc.alterSQL)
			require.NoError(t, err, tc.alterSQL)
			require.Equal(t, planpb.AlterTable_COPY, alterPlan.GetDdl().GetAlterTable().GetAlgorithmType())
			copyTD := alterPlan.GetDdl().GetAlterTable().GetCopyTableDef()
			require.NotNil(t, copyTD)
			copyG := FindColumn(copyTD.Cols, "g")
			require.NotNil(t, copyG)
			require.NotNil(t, copyG.GeneratedCol)
			require.Equal(t, tc.wantOrigin, copyG.GeneratedCol.OriginString)
			var hasIntLitSix func(*planpb.Expr) bool
			hasIntLitSix = func(e *planpb.Expr) bool {
				if e == nil {
					return false
				}
				if lit := e.GetLit(); lit != nil && !lit.Isnull {
					if v, ok := lit.Value.(*planpb.Literal_I32Val); ok && v.I32Val == 6 {
						return true
					}
					if v, ok := lit.Value.(*planpb.Literal_I64Val); ok && v.I64Val == 6 {
						return true
					}
				}
				if fn := e.GetF(); fn != nil {
					for _, arg := range fn.Args {
						if hasIntLitSix(arg) {
							return true
						}
					}
				}
				return false
			}
			require.True(t, hasIntLitSix(copyG.GeneratedCol.Expr), copyG.GeneratedCol.Expr.String())
		})
	}
}

func TestGeneratedDefaultPrimaryKeyNullability(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, tc := range []struct{ name, sql string }{
		{"table key", "CREATE TABLE t (a INT, g INT AS (DEFAULT(a)) STORED, PRIMARY KEY(a))"},
		{"inline key", "CREATE TABLE t (a INT PRIMARY KEY, g INT AS (DEFAULT(a)) STORED)"},
		{"composite key", "CREATE TABLE t (a INT, b INT, g INT AS (DEFAULT(a)) STORED, PRIMARY KEY(a,b))"},
		{"forward reference", "CREATE TABLE t (g INT AS (DEFAULT(b)) VIRTUAL, a INT, b INT, PRIMARY KEY(a,b))"},
		{"CTAS replacement", "CREATE TABLE t (a INT, g INT AS (DEFAULT(a)) STORED, PRIMARY KEY(a)) AS SELECT 1 AS a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildSingleStmt(mock, t, tc.sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "%s: %v", tc.sql, err)
		})
	}

	t.Run("adding a composite key rechecks generated defaults", func(t *testing.T) {
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE pk_src (a INT, b INT, g INT AS (DEFAULT(b)) STORED)")
		_, err := buildSingleStmt(mock, t, "ALTER TABLE pk_src ADD PRIMARY KEY(a,b)")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "%v", err)
	})

	t.Run("adding the key and generated column together", func(t *testing.T) {
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE pk_new (x INT)")
		for _, clauses := range []string{
			"ADD a INT PRIMARY KEY, ADD g INT AS (DEFAULT(a)) STORED",
			"ADD a INT, ADD PRIMARY KEY(x,a), ADD g INT AS (DEFAULT(a)) STORED",
			"ADD a INT, ADD g INT AS (DEFAULT(a)) STORED, ADD PRIMARY KEY(x,a)",
		} {
			_, err := buildSingleStmt(mock, t, "ALTER TABLE pk_new "+clauses)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDefaultForField), "%s: %v", clauses, err)
		}
	})

	t.Run("literal, auto increment and nullable non-key", func(t *testing.T) {
		p, err := buildSingleStmt(mock, t, `CREATE TABLE t (
			a INT AUTO_INCREMENT, b INT DEFAULT 7, c INT,
			ga INT AS (DEFAULT(a)) STORED,
			gb INT AS (DEFAULT(b)) STORED,
			gc INT AS (DEFAULT(c)) STORED,
			PRIMARY KEY(a,b))`)
		require.NoError(t, err)
		cols := p.GetDdl().GetCreateTable().GetTableDef().Cols
		for _, name := range []string{"a", "b"} {
			col := FindColumn(cols, name)
			require.True(t, col.NotNull)
			require.False(t, col.Default.NullAbility)
		}
		for name, want := range map[string]int32{"ga": 0, "gb": 7} {
			lit := FindColumn(cols, name).GeneratedCol.Expr.GetLit()
			require.NotNil(t, lit)
			require.False(t, lit.Isnull)
			require.Equal(t, want, lit.GetI32Val())
		}
		require.True(t, FindColumn(cols, "gc").GeneratedCol.Expr.GetLit().GetIsnull())
	})
}

func TestDefaultFuncEnumSetGeneratedColumnAndAlterCopy(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	var containsFuncName func(*planpb.Expr, string) bool
	containsFuncName = func(e *planpb.Expr, name string) bool {
		if e == nil {
			return false
		}
		if fn := e.GetF(); fn != nil {
			if fn.GetFunc().GetObjName() == name {
				return true
			}
			for _, arg := range fn.Args {
				if containsFuncName(arg, name) {
					return true
				}
			}
		}
		if list := e.GetList(); list != nil {
			for _, item := range list.List {
				if containsFuncName(item, name) {
					return true
				}
			}
		}
		return false
	}

	var findFirstSval func(*planpb.Expr) (string, bool)
	findFirstSval = func(e *planpb.Expr) (string, bool) {
		if e == nil {
			return "", false
		}
		if lit := e.GetLit(); lit != nil && !lit.Isnull {
			if sv, ok := lit.Value.(*planpb.Literal_Sval); ok {
				return sv.Sval, true
			}
		}
		if fn := e.GetF(); fn != nil {
			for _, arg := range fn.Args {
				if s, ok := findFirstSval(arg); ok {
					return s, true
				}
			}
		}
		return "", false
	}

	// ENUM and SET constant defaults (plus nullable ENUM default) in generated VARCHAR columns.
	registerDefaultFuncTestTable(t, mock, `
		CREATE TABLE gen_enum_def_t (
			id INT PRIMARY KEY,
			e ENUM('a', 'b', 'c') DEFAULT 'b',
			e_null ENUM('x', 'y') NULL,
			s SET('a', 'b') DEFAULT 'a,b',
			g VARCHAR(10) GENERATED ALWAYS AS (DEFAULT(e)) STORED,
			g_concat VARCHAR(20) GENERATED ALWAYS AS (CONCAT(DEFAULT(e), '!')) STORED,
			g_null VARCHAR(10) GENERATED ALWAYS AS (DEFAULT(e_null)) STORED,
			g_set VARCHAR(10) GENERATED ALWAYS AS (DEFAULT(s)) STORED,
			g_num INT GENERATED ALWAYS AS (DEFAULT(e) + 0) STORED
		)
	`)
	td := mock.ctxt.tables["gen_enum_def_t"]
	require.NotNil(t, td)

	gCol := FindColumn(td.Cols, "g")
	require.NotNil(t, gCol)
	require.NotNil(t, gCol.GeneratedCol)
	require.False(t, containsFuncName(gCol.GeneratedCol.Expr, moEnumCastIndexToValueFun))
	sval, ok := findFirstSval(gCol.GeneratedCol.Expr)
	require.True(t, ok)
	require.Equal(t, "b", sval)

	gConcat := FindColumn(td.Cols, "g_concat")
	require.NotNil(t, gConcat)
	require.False(t, containsFuncName(gConcat.GeneratedCol.Expr, moEnumCastIndexToValueFun))

	gNull := FindColumn(td.Cols, "g_null")
	require.NotNil(t, gNull)
	require.False(t, containsFuncName(gNull.GeneratedCol.Expr, moEnumCastIndexToValueFun))

	gSet := FindColumn(td.Cols, "g_set")
	require.NotNil(t, gSet)
	require.False(t, containsFuncName(gSet.GeneratedCol.Expr, moSetCastIndexToValueFun))
	setSval, ok := findFirstSval(gSet.GeneratedCol.Expr)
	require.True(t, ok)
	require.Equal(t, "a,b", setSval)

	// Changing the ENUM default triggers ALTER COPY and rebinds generated columns to the new label.
	alterPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_enum_def_t ALTER COLUMN e SET DEFAULT 'c'")
	require.NoError(t, err)
	require.Equal(t, planpb.AlterTable_COPY, alterPlan.GetDdl().GetAlterTable().GetAlgorithmType())
	copyTD := alterPlan.GetDdl().GetAlterTable().GetCopyTableDef()
	require.NotNil(t, copyTD)
	copyG := FindColumn(copyTD.Cols, "g")
	require.NotNil(t, copyG)
	require.False(t, containsFuncName(copyG.GeneratedCol.Expr, moEnumCastIndexToValueFun))
	newSval, ok := findFirstSval(copyG.GeneratedCol.Expr)
	require.True(t, ok)
	require.Equal(t, "c", newSval)

	// User-authored cast_index_to_value in a generated column must remain rejected.
	_, err = buildSingleStmt(mock, t, `
		CREATE TABLE gen_enum_authored_bad_t (
			id INT PRIMARY KEY,
			e ENUM('a', 'b') DEFAULT 'b',
			g VARCHAR(10) GENERATED ALWAYS AS (cast_index_to_value('a,b', e)) STORED
		)
	`)
	require.Error(t, err)
	require.ErrorContains(t, err, "cast_index_to_value")

	// Bare DEFAULT(enum_col) assigned to a generated INT column must preserve the ENUM
	// ordinal (2 for '17', not label 17), while a generated VARCHAR keeps the label ('17'),
	// and ALTER COPY default updates rebind both.
	registerDefaultFuncTestTable(t, mock, `
		CREATE TABLE gen_enum_num_def_t (
			id INT PRIMARY KEY,
			e ENUM('a', '17') DEFAULT '17',
			g_str VARCHAR(20) GENERATED ALWAYS AS (DEFAULT(e)) STORED,
			g_int INT GENERATED ALWAYS AS (DEFAULT(e)) STORED
		)
	`)
	numTD := mock.ctxt.tables["gen_enum_num_def_t"]
	require.NotNil(t, numTD)

	gStrCol := FindColumn(numTD.Cols, "g_str")
	require.NotNil(t, gStrCol)
	require.False(t, containsFuncName(gStrCol.GeneratedCol.Expr, moEnumCastIndexToValueFun))
	strVal, ok := findFirstSval(gStrCol.GeneratedCol.Expr)
	require.True(t, ok)
	require.Equal(t, "17", strVal)

	gIntCol := FindColumn(numTD.Cols, "g_int")
	require.NotNil(t, gIntCol)
	require.False(t, containsFuncName(gIntCol.GeneratedCol.Expr, moEnumCastIndexToValueFun))
	var findEnumOrdinal func(*planpb.Expr) (uint32, bool)
	findEnumOrdinal = func(e *planpb.Expr) (uint32, bool) {
		if e == nil {
			return 0, false
		}
		if lit := e.GetLit(); lit != nil && !lit.Isnull {
			if ev, ok := lit.Value.(*planpb.Literal_EnumVal); ok {
				return ev.EnumVal, true
			}
		}
		if fn := e.GetF(); fn != nil {
			for _, arg := range fn.Args {
				if v, ok := findEnumOrdinal(arg); ok {
					return v, true
				}
			}
		}
		return 0, false
	}
	ord, ok := findEnumOrdinal(gIntCol.GeneratedCol.Expr)
	require.True(t, ok)
	require.Equal(t, uint32(2), ord)

	// ALTER COPY updating the ENUM default rebinds both VARCHAR and INT generated columns.
	alterNumPlan, err := buildSingleStmt(mock, t, "ALTER TABLE gen_enum_num_def_t ALTER COLUMN e SET DEFAULT 'a'")
	require.NoError(t, err)
	require.Equal(t, planpb.AlterTable_COPY, alterNumPlan.GetDdl().GetAlterTable().GetAlgorithmType())
	copyNumTD := alterNumPlan.GetDdl().GetAlterTable().GetCopyTableDef()
	require.NotNil(t, copyNumTD)
	copyGStr := FindColumn(copyNumTD.Cols, "g_str")
	require.NotNil(t, copyGStr)
	newStrVal, ok := findFirstSval(copyGStr.GeneratedCol.Expr)
	require.True(t, ok)
	require.Equal(t, "a", newStrVal)
	copyGInt := FindColumn(copyNumTD.Cols, "g_int")
	require.NotNil(t, copyGInt)
	newOrd, ok := findEnumOrdinal(copyGInt.GeneratedCol.Expr)
	require.True(t, ok)
	require.Equal(t, uint32(1), newOrd)

	// ON DUPLICATE KEY UPDATE must reject DEFAULT(col) assigned to a generated column.
	_, err = buildSingleStmt(mock, t, "INSERT INTO gen_enum_num_def_t (id) VALUES (1) ON DUPLICATE KEY UPDATE g_int = DEFAULT(e)")
	require.Error(t, err)
	require.ErrorContains(t, err, "generated column")
}

func TestDefaultFuncReviewP1Regressions(t *testing.T) {
	t.Run("string literal null vs SQL NULL default forces COPY both directions", func(t *testing.T) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))

		registerDefaultFuncTestTable(t, mock, `
			CREATE TABLE gen_str_null_t (
				id INT PRIMARY KEY,
				a VARCHAR(20) DEFAULT 'null',
				g VARCHAR(20) GENERATED ALWAYS AS (COALESCE(DEFAULT(a), 'is_null')) STORED
			)
		`)
		// Changing 'null' -> NULL must reject INPLACE and force COPY.
		_, err := buildSingleStmt(mock, t, "ALTER TABLE gen_str_null_t MODIFY COLUMN a VARCHAR(20) DEFAULT NULL, ALGORITHM=INPLACE")
		require.Error(t, err)
		copyPlan1, err := buildSingleStmt(mock, t, "ALTER TABLE gen_str_null_t MODIFY COLUMN a VARCHAR(20) DEFAULT NULL")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_COPY, copyPlan1.GetDdl().GetAlterTable().GetAlgorithmType())

		// Unchanged default with COMMENT-only MODIFY stays INPLACE.
		inplacePlan1, err := buildSingleStmt(mock, t, "ALTER TABLE gen_str_null_t MODIFY COLUMN a VARCHAR(20) DEFAULT 'null' COMMENT 'keep', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, inplacePlan1.GetDdl().GetAlterTable().GetAlgorithmType())

		// Reverse direction: SQL NULL -> 'null' must reject INPLACE and force COPY.
		registerDefaultFuncTestTable(t, mock, `
			CREATE TABLE gen_null_str_t (
				id INT PRIMARY KEY,
				a VARCHAR(20) DEFAULT NULL,
				g VARCHAR(20) GENERATED ALWAYS AS (COALESCE(DEFAULT(a), 'is_null')) STORED
			)
		`)
		_, err = buildSingleStmt(mock, t, "ALTER TABLE gen_null_str_t MODIFY COLUMN a VARCHAR(20) DEFAULT 'null', ALGORITHM=INPLACE")
		require.Error(t, err)
		copyPlan2, err := buildSingleStmt(mock, t, "ALTER TABLE gen_null_str_t MODIFY COLUMN a VARCHAR(20) DEFAULT 'null'")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_COPY, copyPlan2.GetDdl().GetAlterTable().GetAlgorithmType())

		// Unchanged NULL default with COMMENT-only MODIFY stays INPLACE.
		inplacePlan2, err := buildSingleStmt(mock, t, "ALTER TABLE gen_null_str_t MODIFY COLUMN a VARCHAR(20) DEFAULT NULL COMMENT 'keep', ALGORITHM=INPLACE")
		require.NoError(t, err)
		require.Equal(t, planpb.AlterTable_INPLACE, inplacePlan2.GetDdl().GetAlterTable().GetAlgorithmType())
	})

	t.Run("unrelated ALTER preserves existing bound generated expression", func(t *testing.T) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		divInc := int64(10)
		mock.ctxt.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
			if system && name == "div_precision_increment" {
				return divInc, nil
			}
			if system && name == "sql_mode" {
				return "", nil
			}
			return nil, moerr.NewInternalErrorNoCtx("var not found")
		}

		registerDefaultFuncTestTable(t, mock, `
			CREATE TABLE gen_div_inplace_t (
				id INT PRIMARY KEY,
				a DECIMAL(10, 2) DEFAULT 1,
				b DECIMAL(10, 2),
				note INT,
				g VARCHAR(64) GENERATED ALWAYS AS (DEFAULT(a) / b) STORED
			)
		`)
		origTD := mock.ctxt.tables["gen_div_inplace_t"]
		require.NotNil(t, origTD)
		// Resolved catalog columns carry table lineage that a fresh MODIFY
		// declaration omits and SET DEFAULT can copy into the new literal.
		FindColumn(origTD.Cols, "a").Typ.Table = origTD.Name
		origG := FindColumn(origTD.Cols, "g")
		require.NotNil(t, origG)
		require.NotNil(t, origG.GeneratedCol)
		origExpr := DeepCopyExpr(origG.GeneratedCol.Expr)

		divInc = 0
		for _, tc := range []struct {
			clause    string
			algorithm planpb.AlterTable_AlgorithmType
		}{
			{"MODIFY COLUMN note INT COMMENT 'note', ALGORITHM=INPLACE", planpb.AlterTable_INPLACE},
			{"MODIFY COLUMN note INT COMMENT 'note', ALGORITHM=COPY", planpb.AlterTable_COPY},
			{"MODIFY COLUMN a DECIMAL(10,2) DEFAULT 1 COMMENT 'same', ALGORITHM=COPY", planpb.AlterTable_COPY},
			{"MODIFY COLUMN g VARCHAR(64) AS (DEFAULT(a)/b) STORED COMMENT 'same', ALGORITHM=COPY", planpb.AlterTable_COPY},
			{"ALTER COLUMN note SET DEFAULT 7, ALGORITHM=COPY", planpb.AlterTable_COPY},
			{"ALTER COLUMN a SET DEFAULT 1.00, ALGORITHM=COPY", planpb.AlterTable_COPY},
		} {
			t.Run(tc.clause, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, "ALTER TABLE gen_div_inplace_t "+tc.clause)
				require.NoError(t, err)
				alter := p.GetDdl().GetAlterTable()
				require.Equal(t, tc.algorithm, alter.GetAlgorithmType())
				g := FindColumn(alter.GetCopyTableDef().GetCols(), "g")
				require.True(t, proto.Equal(origExpr, g.GetGeneratedCol().GetExpr()), "preserve the bound division scale")
			})
		}
	})

	t.Run("INSERT UNION ALL resolves SET domains per column", func(t *testing.T) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE set_union_t (id INT PRIMARY KEY, s SET('a','1') DEFAULT 'a', e SET('', 'a') DEFAULT 1)")
		mock.ctxt.tables["set_union_t"].TableType = catalog.SystemOrdinaryRel
		for _, tc := range []struct {
			name, insert, left, right string
		}{
			{"unsigned", "INSERT IGNORE", "s", "CAST(1 AS UNSIGNED)"},
			{"reversed default", "INSERT IGNORE", "CAST(1 AS UNSIGNED)", "DEFAULT(s)"},
			{"other declaration", "INSERT IGNORE", "s", "e"},
			{"typed null", "INSERT IGNORE", "DEFAULT(s)", "CAST(NULL AS CHAR)"},
			{"strict default", "INSERT", "DEFAULT(s)", "CAST(1 AS UNSIGNED)"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.insert+" INTO set_union_t (id, s, e) "+
					"SELECT 2, "+tc.left+", NULL FROM set_union_t WHERE id = 1 UNION ALL "+
					"SELECT 3, "+tc.right+", DEFAULT(e) FROM set_union_t WHERE id = 1")
				require.NoError(t, err)
				q := resolveQueryPlan(p).GetQuery()
				u := findFirstUnionAll(q)
				require.NotNil(t, u)
				require.Len(t, u.ProjectList, 3)
				require.True(t, types.T(u.ProjectList[1].Typ.Id).IsMySQLString(), "mixed SET input needs a character common type")
				require.True(t, isSetPlanType(&u.ProjectList[2].Typ), "pure NULL is neutral for the matching SET column")
				require.False(t, u.ProjectList[2].Typ.NotNullable)
			})
		}
	})

	t.Run("INSERT IGNORE SELECT preserves empty-member SET bitmap 1 for DEFAULT(s)", func(t *testing.T) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE set_ign_sel_t (id INT PRIMARY KEY, s SET('', 'a') DEFAULT 1)")
		mock.ctxt.tables["set_ign_sel_t"].TableType = catalog.SystemOrdinaryRel

		p, err := buildSingleStmt(mock, t, "INSERT IGNORE INTO set_ign_sel_t (id, s) SELECT 2, DEFAULT(s) FROM set_ign_sel_t WHERE id = 1")
		require.NoError(t, err)
		var containsDisplaySet, containsBitmapOne bool
		var walk func(*planpb.Expr)
		walk = func(e *planpb.Expr) {
			if e == nil {
				return
			}
			if lit := e.GetLit(); lit != nil && !lit.Isnull && isSetPlanType(&e.Typ) && lit.GetU64Val() == 1 {
				containsBitmapOne = true
			}
			if fn := e.GetF(); fn != nil {
				if fn.GetFunc().GetObjName() == moSetCastIndexToValueFun {
					containsDisplaySet = true
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
		}
		for _, n := range resolveQueryPlan(p).GetQuery().GetNodes() {
			for _, expr := range n.GetProjectList() {
				walk(expr)
			}
		}
		require.True(t, containsBitmapOne, "INSERT IGNORE SELECT DEFAULT(s) must preserve SET bitmap 1")
		require.False(t, containsDisplaySet, "INSERT IGNORE SELECT DEFAULT(s) must not convert to display string")

		// UNION ALL keeps same-domain SET bitmap 1 under INSERT IGNORE; distinct UNION converts to display text.
		pUnionAll, err := buildSingleStmt(mock, t,
			"INSERT IGNORE INTO set_ign_sel_t (id, s) SELECT 3, DEFAULT(s) FROM set_ign_sel_t WHERE id = 1 UNION ALL SELECT 4, DEFAULT(s) FROM set_ign_sel_t WHERE id = 1")
		require.NoError(t, err)
		containsDisplaySet, containsBitmapOne = false, false
		for _, n := range resolveQueryPlan(pUnionAll).GetQuery().GetNodes() {
			for _, expr := range n.GetProjectList() {
				walk(expr)
			}
		}
		require.True(t, containsBitmapOne, "INSERT IGNORE SELECT ... UNION ALL must preserve SET bitmap 1")
		require.False(t, containsDisplaySet, "INSERT IGNORE SELECT ... UNION ALL must not convert SET to display string")

		pUnionDistinct, err := buildSingleStmt(mock, t,
			"INSERT IGNORE INTO set_ign_sel_t (id, s) SELECT 5, DEFAULT(s) FROM set_ign_sel_t WHERE id = 1 UNION SELECT 5, DEFAULT(s) FROM set_ign_sel_t WHERE id = 1")
		require.NoError(t, err)
		containsDisplaySet = false
		for _, n := range resolveQueryPlan(pUnionDistinct).GetQuery().GetNodes() {
			for _, expr := range n.GetProjectList() {
				walk(expr)
			}
		}
		require.True(t, containsDisplaySet, "INSERT IGNORE SELECT ... UNION must deduplicate SET via display semantics")
	})

	t.Run("INSERT SELECT UNION deduplicates ENUM via display semantics", func(t *testing.T) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE enum_union_src (id INT PRIMARY KEY, e ENUM('') DEFAULT '')")
		registerDefaultFuncTestTable(t, mock, "CREATE TABLE enum_union_dst (id INT PRIMARY KEY, e ENUM('') DEFAULT '')")
		mock.ctxt.tables["enum_union_src"].TableType = catalog.SystemOrdinaryRel
		mock.ctxt.tables["enum_union_dst"].TableType = catalog.SystemOrdinaryRel

		p, err := buildSingleStmt(mock, t,
			"INSERT INTO enum_union_dst (id, e) SELECT 13, e FROM enum_union_src WHERE id = 1 UNION SELECT 13, e FROM enum_union_src WHERE id = 4")
		require.NoError(t, err)
		var displayCount int
		var walk func(*planpb.Expr)
		walk = func(e *planpb.Expr) {
			if e == nil {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.GetFunc().GetObjName() == moEnumCastIndexToValueFun {
					displayCount++
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
		}
		for _, n := range resolveQueryPlan(p).GetQuery().GetNodes() {
			if n.GetNodeType() == planpb.Node_PROJECT {
				for _, expr := range n.GetProjectList() {
					walk(expr)
				}
			}
		}
		require.GreaterOrEqual(t, displayCount, 2, "both UNION branches must project display ENUM values before deduplication")
	})
}

func TestDefaultFuncAssignmentBoundaries(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE special_src (id INT PRIMARY KEY, e ENUM('a','17') DEFAULT '17', s SET('a','17') DEFAULT '17')")
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE int_dest (a INT, b INT)")
	for _, name := range []string{"special_src", "int_dest"} {
		mock.ctxt.tables[name].TableType = catalog.SystemOrdinaryRel
	}
	for _, tc := range []struct {
		name, query string
		numeric     bool
	}{
		{"column", "SELECT e,s FROM special_src UNION ALL SELECT 1,1", false},
		{"default", "SELECT DEFAULT(e),DEFAULT(s) FROM special_src UNION ALL SELECT 1,1", false},
		{"reversed", "SELECT 1,1 UNION ALL SELECT (DEFAULT(e)),(DEFAULT(s)) FROM special_src", false},
		{"derived", "SELECT x,y FROM (SELECT DEFAULT(e) AS x,DEFAULT(s) AS y FROM special_src UNION ALL SELECT 1,1) d", false},
		{"numeric", "SELECT DEFAULT(e)+0,DEFAULT(s)+0 FROM special_src UNION ALL SELECT 1,1", true},
	} {
		for _, insert := range []string{"INSERT", "INSERT IGNORE"} {
			t.Run(insert+"/"+tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, insert+" INTO int_dest "+tc.query)
				require.NoError(t, err)
				u := findFirstUnionAll(resolveQueryPlan(p).GetQuery())
				require.NotNil(t, u)
				require.GreaterOrEqual(t, len(u.ProjectList), 2)
				for _, field := range u.ProjectList[:2] {
					require.Equal(t, !tc.numeric, types.T(field.Typ.Id).IsMySQLString(), field.String())
				}
			})
		}
	}
	for _, tc := range []struct{ name, expr, display string }{
		{"enum", "e", moEnumCastIndexToValueFun},
		{"enum default", "DEFAULT(e)", moEnumCastIndexToValueFun},
		{"set", "s", moSetCastIndexToValueFun},
		{"set default", "DEFAULT(s)", moSetCastIndexToValueFun},
	} {
		t.Run("scalar/"+tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, "INSERT INTO int_dest SELECT (SELECT "+tc.expr+" FROM special_src LIMIT 1),1")
			require.NoError(t, err)
			found := false
			for _, n := range resolveQueryPlan(p).GetQuery().Nodes {
				for _, expr := range n.ProjectList {
					found = found || exprContainsFuncName(expr, tc.display)
				}
			}
			require.True(t, found, "a scalar subquery exposes the display value")
			update, err := buildSingleStmt(mock, t, "UPDATE int_dest SET b=(SELECT "+tc.expr+" FROM special_src LIMIT 1)")
			require.NoError(t, err)
			require.True(t, planHasVarcharToIntegerCast(update), "flattening UPDATE must keep the scalar label")
		})
	}
	for _, tc := range []struct {
		name, query string
		fromText    bool
	}{
		{"field with null", "SELECT e,s FROM special_src UNION ALL SELECT NULL,NULL", false},
		{"expression with null", "SELECT DEFAULT(e),DEFAULT(s) FROM special_src UNION ALL SELECT NULL,NULL", true},
		{"grouped defaults", "SELECT DEFAULT(e),DEFAULT(s) FROM special_src GROUP BY DEFAULT(e),DEFAULT(s)", false},
		{"two fields", "SELECT e,s FROM special_src UNION ALL SELECT e,s FROM special_src", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, "INSERT INTO int_dest "+tc.query)
			require.NoError(t, err)
			require.Equal(t, tc.fromText, planHasVarcharToIntegerCast(p))
		})
	}
}

func TestDefaultFuncEnumSetStringArithmetic(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE arithmetic_src (id INT, s SET('1','9') DEFAULT '9', e ENUM('1','9') DEFAULT '9', v VARCHAR(20))")
	for _, expr := range []string{
		"DEFAULT(s) + v", "v - DEFAULT(s)", "IF(id = 1, DEFAULT(s), s) * v",
		"DEFAULT(e) + v", "v - DEFAULT(e)", "IF(id = 1, DEFAULT(e), e) * v",
	} {
		t.Run(expr, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, "SELECT "+expr+" FROM arithmetic_src")
			require.NoError(t, err)
			q := resolveQueryPlan(p).GetQuery()
			result := q.Nodes[q.Steps[len(q.Steps)-1]].ProjectList[0]
			require.Equal(t, types.T_float64, types.T(result.Typ.Id))
			require.False(t, containsEnumOrSetDisplayValue(result))
		})
	}
}

func TestDefaultFuncEnumSetFieldIdentity(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE special_src (id INT PRIMARY KEY, e ENUM('a','17') DEFAULT '17', s SET('a','17') DEFAULT '17')")
	mock.ctxt.tables["special_src"].TableType = catalog.SystemOrdinaryRel
	const fields = "SELECT e, s, DEFAULT(e), DEFAULT(s) FROM special_src"
	for _, tc := range []struct {
		name, sql string
		declared  int
	}{
		{"direct", fields, 4},
		{"group", fields + " GROUP BY e, s, DEFAULT(e), DEFAULT(s)", 4},
		{"single field", fields + " UNION ALL SELECT NULL,NULL,NULL,NULL", 2},
		{"reversed", "SELECT NULL,NULL,NULL,NULL UNION " + fields, 2},
		{"two fields", fields + " UNION ALL " + fields, 0},
		{"typed null", fields + " UNION ALL SELECT CAST(NULL AS SIGNED),NULL+1,1,1", 0},
		{"scalar", "SELECT (SELECT e FROM special_src), (SELECT s FROM special_src), (SELECT DEFAULT(e) FROM special_src), (SELECT DEFAULT(s) FROM special_src)", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, err)
			cols := GetResultColumnsFromPlan(resolveQueryPlan(p))
			require.Len(t, cols, 4)
			for i, col := range cols {
				if i >= tc.declared {
					require.Nil(t, col.EnumSetResultType, "column %d", i)
				} else {
					require.True(t, mysqlSpecialOrderTypesCompatible(col.EnumSetResultType, &mock.ctxt.tables["special_src"].Cols[1+i%2].Typ), "column %d", i)
				}
			}
		})
	}
}

func TestDefaultFuncProjectedSetStorage(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE bitmap_src (id INT PRIMARY KEY, s SET('','17') DEFAULT 1)")
	mock.ctxt.tables["bitmap_src"].TableType = catalog.SystemOrdinaryRel
	for _, tc := range []struct {
		name, query string
		raw         bool
	}{
		{"derived", "SELECT 2,x FROM (SELECT DEFAULT(s) AS x FROM bitmap_src) d UNION ALL SELECT 3,NULL", true},
		{"nested", "SELECT 4,s FROM bitmap_src UNION ALL (SELECT 5,s FROM bitmap_src UNION ALL SELECT 6,DEFAULT(s) FROM bitmap_src LIMIT 2)", true},
		{"mixed", "SELECT 7,s FROM bitmap_src UNION ALL (SELECT 8,s FROM bitmap_src UNION ALL SELECT 9,'17' LIMIT 2)", false},
		{"deduplicated", "SELECT 10,s FROM bitmap_src UNION ALL (SELECT 11,s FROM bitmap_src UNION SELECT 12,DEFAULT(s) FROM bitmap_src LIMIT 2)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, "INSERT INTO bitmap_src "+tc.query)
			require.NoError(t, err)
			u := findFirstUnionAll(resolveQueryPlan(p).GetQuery())
			require.NotNil(t, u)
			require.Len(t, u.ProjectList, 2)
			require.Equal(t, tc.raw, isSetPlanType(&u.ProjectList[1].Typ))
		})
	}
}

func TestEnumAssignmentStorage(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE enum_src (id INT PRIMARY KEY, e ENUM('','sentinel'))")
	registerDefaultFuncTestTable(t, mock, "CREATE TABLE enum_dst (id INT PRIMARY KEY, e ENUM('sentinel','red'))")
	for _, name := range []string{"enum_src", "enum_dst"} {
		mock.ctxt.tables[name].TableType = catalog.SystemOrdinaryRel
	}
	source := &mock.ctxt.tables["enum_src"].Cols[1].Typ
	target := &mock.ctxt.tables["enum_dst"].Cols[1].Typ
	const first = "SELECT id,e FROM enum_src WHERE id=1"
	const second = " UNION ALL SELECT id,e FROM enum_src WHERE id>1"
	const derived = "SELECT id,e FROM ("
	for _, tc := range []struct {
		name, query string
		typed       bool
	}{
		{"direct", first + " ON DUPLICATE KEY UPDATE e=VALUES(e)", true},
		{"projected", derived + first + " LIMIT 1) d", true},
		{"union", first + second, true},
		{"union null", "SELECT 0,NULL UNION ALL " + first, true},
		{"derived union", derived + first + second + ") d", true},
		{"paginated union", derived + first + second + " ORDER BY id LIMIT 2 OFFSET 1) d", true},
		{"derived null", derived + first + " UNION ALL SELECT 2,NULL) d", true},
		{"distinct union", derived + first + " UNION SELECT id,e FROM enum_src) d", false},
		{"different declarations", first + " UNION ALL SELECT id,e FROM enum_dst", false},
		{"mixed", derived + first + " UNION ALL SELECT 2,'sentinel') d", false},
		{"explicit string", "SELECT id,CAST(e AS CHAR) FROM enum_src", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, "INSERT INTO enum_dst "+tc.query)
			require.NoError(t, err)
			// The typed conversion preserves ordinal zero and maps nonzero
			// members by their source labels, even if the order differs.
			require.Equal(t, tc.typed, planHasExpr(p, func(expr *Expr) bool {
				fn := expr.GetF()
				return fn != nil && fn.Func.ObjName == moEnumCastValueToIndexFun && len(fn.Args) == 6 &&
					mysqlSpecialOrderTypesCompatible(&fn.Args[1].Typ, source) &&
					fn.Args[0].GetLit().GetSval() == target.Enumvalues && fn.Args[4].GetLit().GetSval() == source.Enumvalues
			}))
		})
	}
	for _, tail := range []string{"", " ORDER BY id LIMIT 2 OFFSET 1"} {
		p, err := buildSingleStmt(mock, t, "INSERT INTO enum_src "+derived+first+second+tail+") d")
		require.NoError(t, err)
		u := findFirstUnionAll(resolveQueryPlan(p).GetQuery())
		require.NotNil(t, u)
		// The display column and hidden ordinal can coexist until pruning.
		require.True(t, slices.ContainsFunc(u.ProjectList, func(field *Expr) bool {
			return mysqlSpecialOrderTypesCompatible(&field.Typ, source)
		}), "%s: %v", tail, u.ProjectList)
		require.False(t, planHasExpr(p, func(expr *Expr) bool {
			return expr.GetF().GetFunc().GetObjName() == moEnumCastValueToIndexFun
		}))
	}
}
