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
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	sqlutil "github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func newCollationU0000Mock(t *testing.T) *MockOptimizer {
	t.Helper()
	mock := newMySQLSpecialOrderMock()
	const ddl = "CREATE TABLE u0000_t (" +
		"id INT PRIMARY KEY, " +
		"c0900 VARCHAR(32) COLLATE utf8mb4_0900_ai_ci, " +
		"cuni VARCHAR(32) COLLATE utf8mb4_unicode_ci, " +
		"cgen VARCHAR(32) COLLATE utf8mb4_general_ci, " +
		"cbin VARCHAR(32) COLLATE utf8mb4_bin, " +
		"cdef VARCHAR(32)" +
		")"
	p, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	td := p.GetDdl().GetCreateTable().TableDef
	td.Createsql = ddl
	td.TblId = 9101
	mock.ctxt.objects["u0000_t"] = &planpb.ObjectRef{Obj: 9101, SchemaName: "tpch", ObjName: "u0000_t"}
	mock.ctxt.tables["u0000_t"] = td

	td2 := DeepCopyTableDef(td, true)
	td2.Name = "u0000_t2"
	td2.TblId = 9102
	mock.ctxt.objects["u0000_t2"] = &planpb.ObjectRef{Obj: 9102, SchemaName: "tpch", ObjName: "u0000_t2"}
	mock.ctxt.tables["u0000_t2"] = td2
	return mock
}

func exprHasFuncName(root *planpb.Expr, name string) bool {
	found := false
	_ = visitPlanExprTree(root, func(e *planpb.Expr) error {
		if fn := e.GetF(); fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, name) {
			found = true
		}
		return nil
	})
	return found
}

func planHasFunc(p *planpb.Plan, name string) bool {
	return len(groupedNumericFunctions(p, name)) > 0
}

func TestCollationU0000PlannerControls(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	for _, tc := range []struct {
		sql      string
		wantFunc string
	}{
		{"SELECT 'a' COLLATE utf8mb4_general_ci = 'A'", "_enum_general_ci_key"},
		{"SELECT 'a' COLLATE utf8mb4_bin = 'A'", "_collation_utf8_bin_key"},
		{"SELECT 'straße' COLLATE utf8mb4_unicode_ci = 'STRASSE'", "_unicode_ci_key"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			require.True(t, planHasFunc(p, tc.wantFunc), tc.sql)
		})
	}
}

func TestCollationU0000PlannerRewrites(t *testing.T) {
	mock := newCollationU0000Mock(t)

	for _, tc := range []struct {
		name     string
		sql      string
		wantFunc string
	}{
		{
			name:     "convert 0900_ai_ci eq",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ''",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "convert unicode_ci eq",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_unicode_ci) = ''",
			wantFunc: "_unicode_ci_key",
		},
		{
			name:     "convert general_ci eq",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_general_ci) = ''",
			wantFunc: "_enum_general_ci_key",
		},
		{
			name:     "convert bin eq",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_bin) = ''",
			wantFunc: "_collation_utf8_bin_key",
		},
		{
			name:     "char using 0900_ai_ci eq",
			sql:      "SELECT (CHAR(0 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ''",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "0900_ai_ci lt",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) < ' '",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "0900_ai_ci between",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) BETWEEN '' AND 'a'",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "0900_ai_ci not between",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) NOT BETWEEN '' AND 'a'",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "0900_ai_ci in",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) IN ('', 'a')",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "0900_ai_ci case when",
			sql:      "SELECT CASE (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) WHEN '' THEN 1 ELSE 0 END",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "0900_ai_ci like",
			sql:      "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) LIKE ''",
			wantFunc: "_uca0900_ai_ci_like",
		},
		{
			name:     "0900_ai_ci regexp",
			sql:      "SELECT (CONVERT(0x61 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) REGEXP '^A$'",
			wantFunc: "reg_match",
		},
		{
			name:     "0900_ai_ci literal eq",
			sql:      "SELECT 'a' COLLATE utf8mb4_0900_ai_ci = 'A'",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "non-string collate",
			sql:      "SELECT (123 COLLATE utf8mb4_0900_ai_ci) = '123'",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "enum collate",
			sql:      "SELECT (e COLLATE utf8mb4_0900_ai_ci) = 'low' FROM enum_order_t",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "null collate",
			sql:      "SELECT (NULL COLLATE utf8mb4_0900_ai_ci) <=> ''",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "column 0900_ai_ci where eq",
			sql:      "SELECT id FROM u0000_t WHERE c0900 = ''",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "column unicode_ci where eq",
			sql:      "SELECT id FROM u0000_t WHERE cuni = ''",
			wantFunc: "_unicode_ci_key",
		},
		{
			name:     "column 0900_ai_ci between",
			sql:      "SELECT id FROM u0000_t WHERE c0900 BETWEEN '' AND 'a'",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "column 0900_ai_ci not between",
			sql:      "SELECT id FROM u0000_t WHERE c0900 NOT BETWEEN '' AND 'a'",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "column 0900_ai_ci order by",
			sql:      "SELECT id, c0900 FROM u0000_t ORDER BY c0900",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "column unicode_ci order by",
			sql:      "SELECT id, cuni FROM u0000_t ORDER BY cuni",
			wantFunc: "_unicode_ci_order_key",
		},
		{
			name:     "distinct 0900_ai_ci order by",
			sql:      "SELECT DISTINCT c0900 FROM u0000_t ORDER BY c0900",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "distinct explicit collate order by",
			sql:      "SELECT DISTINCT cdef FROM u0000_t ORDER BY cdef COLLATE utf8mb4_0900_ai_ci",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "distinct derived collate order by",
			sql:      "SELECT DISTINCT cdef FROM u0000_t ORDER BY CONCAT(cdef, '') COLLATE utf8mb4_0900_ai_ci",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "distinct unicode_ci order by",
			sql:      "SELECT DISTINCT cuni FROM u0000_t ORDER BY cuni",
			wantFunc: "_unicode_ci_order_key",
		},
		{
			name:     "group by 0900_ai_ci",
			sql:      "SELECT c0900, COUNT(*) FROM u0000_t GROUP BY c0900",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "group by unicode_ci",
			sql:      "SELECT cuni, COUNT(*) FROM u0000_t GROUP BY cuni",
			wantFunc: "_unicode_ci_key",
		},
		{
			name:     "count distinct 0900_ai_ci",
			sql:      "SELECT COUNT(DISTINCT c0900) FROM u0000_t",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "join on 0900_ai_ci",
			sql:      "SELECT a.id, b.id FROM u0000_t a JOIN u0000_t2 b ON a.c0900 = b.c0900",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "join using 0900_ai_ci",
			sql:      "SELECT u0000_t.id, u0000_t2.id FROM u0000_t JOIN u0000_t2 USING (c0900)",
			wantFunc: "_uca0900_ai_ci_key",
		},
		{
			name:     "join using unicode_ci",
			sql:      "SELECT u0000_t.id, u0000_t2.id FROM u0000_t JOIN u0000_t2 USING (cuni)",
			wantFunc: "_unicode_ci_key",
		},
		{
			name:     "union order by 0900_ai_ci",
			sql:      "SELECT c0900 FROM u0000_t UNION ALL SELECT c0900 FROM u0000_t2 ORDER BY c0900",
			wantFunc: "_uca0900_ai_ci_key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err, tc.sql)
			require.True(t, planHasFunc(p, tc.wantFunc), "expected %s in plan for %s", tc.wantFunc, tc.sql)
		})
	}

	// Explicit collation conflicts raise MySQL 1267.
	for _, sql := range []string{
		"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ('' COLLATE utf8mb4_unicode_ci)",
		"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ('' COLLATE utf8mb4_general_ci)",
		"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = ('' COLLATE utf8mb4_bin)",
		"SELECT c0900 COLLATE utf8mb4_0900_ai_ci = c0900 COLLATE utf8mb4_bin FROM u0000_t",
	} {
		t.Run("conflict/"+sql, func(t *testing.T) {
			_, err := runOneStmt(mock, t, sql)
			require.ErrorContains(t, err, "Illegal mix of collations")
			var mix *moerr.Error
			require.ErrorAs(t, err, &mix)
			require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
		})
	}

	// Unsupported collation preserves 4.2-dev fallback behavior (no crash/error),
	// explicit binary collation stays on binary comparison, and unresolved inner
	// expressions propagate binding errors cleanly.
	t.Run("unsupported binary and error paths", func(t *testing.T) {
		p, err := runOneStmt(mock, t, "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE latin1_swedish_ci) = ''")
		require.NoError(t, err)
		require.False(t, planHasFunc(p, "_uca0900_ai_ci_key"))

		pBin, err := runOneStmt(mock, t, "SELECT (CONVERT(0x00 USING utf8mb4) COLLATE binary) = ''")
		require.NoError(t, err)
		require.False(t, planHasFunc(pBin, "_uca0900_ai_ci_key"))

		_, err = runOneStmt(mock, t, "SELECT (no_such_col COLLATE utf8mb4_0900_ai_ci) FROM u0000_t")
		require.Error(t, err)
	})

	// Window, ROLLUP, NAME_CONST, prepared param, generated column, and INSERT AST traversal.
	t.Run("ast traversal sites", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT c0900, SUM(id) OVER (PARTITION BY c0900 COLLATE utf8mb4_0900_ai_ci ORDER BY id) FROM u0000_t",
			"SELECT c0900, COUNT(*) FROM u0000_t GROUP BY c0900 WITH ROLLUP ORDER BY c0900 COLLATE utf8mb4_0900_ai_ci",
			"SELECT NAME_CONST('k', 'v' COLLATE utf8mb4_0900_ai_ci)",
			"INSERT INTO u0000_t (id, c0900) VALUES (1, CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)",
			"SELECT id FROM u0000_t WHERE c0900 IN (SELECT c0900 FROM u0000_t2)",
		} {
			_, err := runOneStmt(mock, t, sql)
			require.NoError(t, err, sql)
		}

		// Prepared statement with ? COLLATE utf8mb4_0900_ai_ci and window frame param traversal.
		for _, sql := range []string{
			"SELECT (? COLLATE utf8mb4_0900_ai_ci) = ?",
			"SELECT SUM(id) OVER (ORDER BY cdef COLLATE utf8mb4_0900_ai_ci ROWS BETWEEN ? PRECEDING AND CURRENT ROW) FROM u0000_t",
			"SELECT SUM(CAST(cdef COLLATE utf8mb4_0900_ai_ci AS INT)) FROM (SELECT ? AS cdef) s",
		} {
			stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err, sql)
			p, err := BuildPlan(mock.CurrentContext(), stmts[0], true)
			require.NoError(t, err, sql)
			require.NotNil(t, p)
		}

		// User variable with COLLATE.
		_, err := runOneStmt(mock, t, "SELECT (@x COLLATE utf8mb4_0900_ai_ci) = ''")
		require.NoError(t, err)
	})

	// Generated column ALTER rewrite and keyword-literal recovery with CollateExpr.
	t.Run("alter generated column collate", func(t *testing.T) {
		ddl := "CREATE TABLE g_t (id INT PRIMARY KEY, `null` VARCHAR(16), g VARCHAR(16) AS (CONCAT(`null`, '') COLLATE utf8mb4_0900_ai_ci) STORED)"
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = 9103
		mock.ctxt.objects["g_t"] = &planpb.ObjectRef{Obj: 9103, SchemaName: "tpch", ObjName: "g_t"}
		mock.ctxt.tables["g_t"] = td

		_, err = buildSingleStmt(mock, t, "ALTER TABLE g_t ADD COLUMN x INT")
		require.NoError(t, err)

		// Exercise recoverGeneratedKeywordLiterals traversal through CollateExpr.
		stmt, spec, err := parseGeneratedColumnOrigin(t.Context(), "CONCAT(null, '') COLLATE utf8mb4_0900_ai_ci", true)
		require.NoError(t, err)
		defer stmt.Free()
		attr := extractGeneratedAttr(spec)
		genCol := td.Cols[2]
		recovered := recoverGeneratedKeywordLiterals(attr.Expr, genCol.GeneratedCol.Expr, td.Cols)
		require.Contains(t, formatReplayableGeneratedColumnExpr(recovered), "`null`")
	})

	// Correlated set safety check recognizes _uca0900_ai_ci_key and _unicode_ci_key.
	t.Run("correlated set key safety", func(t *testing.T) {
		col := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 32},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 1}},
		}
		for _, fnName := range []string{"_uca0900_ai_ci_key", "_unicode_ci_key"} {
			keyExpr, err := BindFuncExprImplByPlanExpr(t.Context(), fnName, []*planpb.Expr{col})
			require.NoError(t, err)
			require.True(t, correlatedSetExpressionSafeWithColumns(keyExpr, nil), fnName)
		}
	})
}

// assertNoPlannerOnlyCollationInPlan recursively walks the entire protobuf
// graph via reflection so NO field (RowsetData, TableDef.Checks, DCL
// SetVariables, Prepare.Plan, IndexReaderParam, OdkuActions, etc.) AND NO
// serialized Expr_Vec / LiteralVec.Data payload can leak planner-only UCA
// markers (224/255) outside the planner.
func assertNoPlannerOnlyCollationInPlan(t *testing.T, root any) {
	t.Helper()
	planTypeTyp := reflect.TypeOf(planpb.Type{})
	planExprTyp := reflect.TypeOf(planpb.Expr{})
	litVecTyp := reflect.TypeOf(planpb.LiteralVec{})
	visited := make(map[uintptr]struct{})
	var walk func(v reflect.Value, path string)
	walk = func(v reflect.Value, path string) {
		if !v.IsValid() {
			return
		}
		switch v.Kind() {
		case reflect.Pointer:
			if v.IsNil() {
				return
			}
			ptr := v.Pointer()
			if _, seen := visited[ptr]; seen {
				return
			}
			visited[ptr] = struct{}{}
			walk(v.Elem(), path)
		case reflect.Interface:
			if v.IsNil() {
				return
			}
			walk(v.Elem(), path)
		case reflect.Struct:
			if v.Type() == planExprTyp {
				expr := v.Interface().(planpb.Expr)
				if types.T(expr.Typ.Id).IsMySQLString() {
					if fn := expr.GetF(); fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "cast") {
						require.False(t, fn.SyntaxExplicitCast,
							"planner-only string SyntaxExplicitCast leaked at %s", path)
					}
				}
			}
			if v.Type() == planTypeTyp {
				typ := v.Interface().(planpb.Type)
				oid := types.T(typ.Id)
				if oid.IsMySQLString() {
					require.LessOrEqual(t, typ.EnumEncoding, uint32(types.CharsetUTF8),
						"planner-only charset %d escaped into %s", typ.EnumEncoding, path)
				} else if oid != types.T_enum && !types.IsSetType(oid, typ.Enumvalues, typ.EnumCollation) {
					require.Zero(t, typ.EnumEncoding,
						"unexpected non-string EnumEncoding %d (oid=%v) escaped into %s", typ.EnumEncoding, oid, path)
				}
				return
			}
			if v.Type() == litVecTyp {
				lv := v.Interface().(planpb.LiteralVec)
				if len(lv.Data) > 0 {
					var vec vector.Vector
					require.NoError(t, vec.UnmarshalBinary(lv.Data), "decode LiteralVec at %s", path)
					vt := vec.GetType()
					if vt.Oid.IsMySQLString() {
						require.LessOrEqual(t, vt.Charset, uint8(types.CharsetUTF8),
							"planner-only charset %d escaped inside LiteralVec.Data at %s", vt.Charset, path)
					}
					pbVec, err := vector.VectorToProtoVector(&vec)
					require.NoError(t, err, "VectorToProtoVector at %s", path)
					_, err = vector.ProtoVectorToVector(pbVec)
					require.NoError(t, err, "ProtoVectorToVector at %s", path)
				}
				return
			}
			vt := v.Type()
			for i := 0; i < v.NumField(); i++ {
				f := vt.Field(i)
				if !f.IsExported() {
					continue
				}
				walk(v.Field(i), path+"."+f.Name)
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i), fmt.Sprintf("%s[%d]", path, i))
			}
		case reflect.Map:
			iter := v.MapRange()
			for iter.Next() {
				walk(iter.Value(), fmt.Sprintf("%s[%v]", path, iter.Key().Interface()))
			}
		}
	}
	walk(reflect.ValueOf(root), "root")
}

func assertVectorProtoRoundTrip(t *testing.T, typ planpb.Type) {
	t.Helper()
	proc := testutil.NewProcess(t)
	native := vector.ProtoTypeToType(typ)
	vec := vector.NewVec(native)
	defer vec.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(vec, []byte{0x00}, false, proc.Mp()))
	pbVec, err := vector.VectorToProtoVector(vec)
	require.NoError(t, err)
	restored, err := vector.ProtoVectorToVector(pbVec)
	require.NoError(t, err)
	require.Equal(t, []byte{0x00}, restored.GetBytesAt(0))
}

func TestCollationU0000R2Boundaries(t *testing.T) {
	mock := newCollationU0000Mock(t)

	// H1: planner-only UCA markers (224/255) MUST NOT escape into CTAS, views,
	// query outputs, or vector wire codecs.
	t.Run("H1_no_planner_charset_escape", func(t *testing.T) {
		ctasPlan, err := buildSingleStmt(mock, t, "CREATE TABLE copied AS SELECT c0900, cuni FROM u0000_t")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, ctasPlan)
		ctasCols := ctasPlan.GetDdl().GetCreateTable().TableDef.Cols
		require.GreaterOrEqual(t, len(ctasCols), 2)
		require.Equal(t, "c0900", ctasCols[0].Name)
		require.Equal(t, "cuni", ctasCols[1].Name)
		require.Equal(t, uint32(types.EnumCollationLegacy), ctasCols[0].Typ.EnumEncoding)
		require.Equal(t, uint32(types.CharsetUTF8), ctasCols[1].Typ.EnumEncoding)
		assertVectorProtoRoundTrip(t, ctasCols[0].Typ)
		assertVectorProtoRoundTrip(t, ctasCols[1].Typ)

		viewPlan, err := buildSingleStmt(mock, t, "CREATE VIEW v_u0000 AS SELECT c0900, cuni FROM u0000_t")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, viewPlan)
		viewCols := viewPlan.GetDdl().GetCreateView().TableDef.Cols
		require.Len(t, viewCols, 2)
		require.Equal(t, uint32(types.EnumCollationLegacy), viewCols[0].Typ.EnumEncoding)
		require.Equal(t, uint32(types.CharsetUTF8), viewCols[1].Typ.EnumEncoding)
		assertVectorProtoRoundTrip(t, viewCols[0].Typ)
		assertVectorProtoRoundTrip(t, viewCols[1].Typ)

		for _, sql := range []string{
			"SELECT c0900, cuni FROM u0000_t WHERE c0900 = '' ORDER BY c0900",
			"SELECT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)",
			"SELECT 0x00 = ('' COLLATE utf8mb4_0900_ai_ci)",
			"CREATE TABLE t_gen_chk (id INT PRIMARY KEY, a VARCHAR(16), g BOOL AS ((a COLLATE utf8mb4_0900_ai_ci) = '') STORED, CHECK ((a COLLATE utf8mb4_0900_ai_ci) != 'x'))",
			"CREATE TABLE t_def_col (id INT PRIMARY KEY, a VARCHAR(16) DEFAULT (CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci))",
		} {
			p, bErr := buildSingleStmt(mock, t, sql)
			require.NoError(t, bErr, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
		}
	})

	// H2: commutative mixed-collation conflict rejection across operators,
	// JOIN ON/USING, CONCAT, CASE, and UNION.
	t.Run("H2_commutative_mixed_collation_conflicts", func(t *testing.T) {
		// Create a table with mismatched column collation for JOIN USING test.
		const ddlMix = "CREATE TABLE u0000_mix (id INT PRIMARY KEY, c0900 VARCHAR(32) COLLATE utf8mb4_unicode_ci)"
		pMix, err := buildSingleStmt(mock, t, ddlMix)
		require.NoError(t, err)
		tdMix := pMix.GetDdl().GetCreateTable().TableDef
		tdMix.Createsql = ddlMix
		tdMix.TblId = 9104
		mock.ctxt.objects["u0000_mix"] = &planpb.ObjectRef{Obj: 9104, SchemaName: "tpch", ObjName: "u0000_mix"}
		mock.ctxt.tables["u0000_mix"] = tdMix

		for _, sql := range []string{
			"SELECT c0900 = cuni FROM u0000_t",
			"SELECT cuni = c0900 FROM u0000_t",
			"SELECT c0900 = cgen FROM u0000_t",
			"SELECT cgen = c0900 FROM u0000_t",
			"SELECT c0900 BETWEEN cuni AND 'z' FROM u0000_t",
			"SELECT c0900 IN (cuni, 'z') FROM u0000_t",
			"SELECT c0900 LIKE cuni FROM u0000_t",
			"SELECT c0900 REGEXP cuni FROM u0000_t",
			"SELECT a.id FROM u0000_t a JOIN u0000_t2 b ON a.c0900 = b.cuni",
			"SELECT a.id FROM u0000_t a JOIN u0000_t2 b ON b.cuni = a.c0900",
			"SELECT u0000_t.id FROM u0000_t JOIN u0000_mix USING (c0900)",
			"SELECT CONCAT('a' COLLATE utf8mb4_0900_ai_ci, 'b' COLLATE utf8mb4_unicode_ci)",
			"SELECT CONCAT(c0900, cuni) = ' ' FROM u0000_t",
			"SELECT CASE WHEN id = 1 THEN 'a' COLLATE utf8mb4_0900_ai_ci ELSE 'b' COLLATE utf8mb4_unicode_ci END FROM u0000_t",
			"SELECT CASE WHEN id = 1 THEN c0900 ELSE cuni END = ' ' FROM u0000_t",
			"SELECT c0900 FROM u0000_t UNION SELECT cuni FROM u0000_t2",
			"SELECT 'a' COLLATE utf8mb4_0900_ai_ci UNION ALL SELECT 'b' COLLATE utf8mb4_unicode_ci",
		} {
			t.Run(sql, func(t *testing.T) {
				_, qErr := runOneStmt(mock, t, sql)
				require.ErrorContains(t, qErr, "Illegal mix of collations", sql)
				var mix *moerr.Error
				require.ErrorAs(t, qErr, &mix)
				require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
			})
		}

		// Explicit COLLATE resolves implicit rank-1/rank-2 conflict; CONCAT(c0900, cuni) projection succeeds.
		for _, sql := range []string{
			"SELECT c0900 = (cuni COLLATE utf8mb4_0900_ai_ci) FROM u0000_t",
			"SELECT (cuni COLLATE utf8mb4_0900_ai_ci) = c0900 FROM u0000_t",
			"SELECT CONCAT(c0900, cuni) FROM u0000_t",
			"SELECT (CONCAT(c0900, cuni) COLLATE utf8mb4_0900_ai_ci) = ' ' FROM u0000_t",
		} {
			_, qErr := runOneStmt(mock, t, sql)
			require.NoError(t, qErr, sql)
		}
	})

	// H3: ROLLUP/CUBE window detection & rewrite, window frame param discovery,
	// and explicit query-publication classification for *tree.CollateExpr.
	t.Run("H3_rollup_window_frame_and_publication_ast", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT c0900, CAST(ROW_NUMBER() OVER (ORDER BY c0900) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS rn FROM u0000_t GROUP BY c0900 WITH ROLLUP",
			"SELECT c0900, ROW_NUMBER() OVER (ORDER BY c0900) AS rn1, CAST(ROW_NUMBER() OVER (ORDER BY c0900) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS rn2 FROM u0000_t GROUP BY c0900 WITH ROLLUP",
		} {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err, sql)
			sel := stmt.(*tree.Select)
			sc := sel.Select.(*tree.SelectClause)
			// Verify rollupWindowExprContainsWindow detects window through CollateExpr.
			foundWin := false
			for _, se := range sc.Exprs {
				if rollupWindowExprContainsWindow(se.Expr) {
					foundWin = true
				}
			}
			require.True(t, foundWin, sql)
			// Verify rewriteRollupWindowSelect rewrites cleanly preserving CollateExpr.
			sc.GroupBy.GroupByExprsList = []tree.Exprs{sc.GroupBy.GroupByExprsList[0], {}}
			rewritten, hasWin := rewriteRollupWindowSelect(sc, sel.OrderBy, sel.Limit, sel.RankOption)
			require.True(t, hasWin, sql)
			require.NotNil(t, rewritten, sql)
			require.Contains(t, strings.ToLower(tree.String(rewritten, dialect.MYSQL)), "collate utf8mb4_0900_ai_ci")
			stmt.Free()

			// Full plan build succeeds with WINDOW nodes placed above UNION ALL (never per-branch).
			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err, sql)
			nodes := p.GetQuery().GetNodes()
			var hasUnionDescendant func(int32) bool
			hasUnionDescendant = func(id int32) bool {
				n := nodes[id]
				if n.NodeType == planpb.Node_UNION_ALL {
					return true
				}
				for _, ch := range n.Children {
					if hasUnionDescendant(ch) {
						return true
					}
				}
				return false
			}
			winNodes := 0
			for _, n := range nodes {
				if n.NodeType == planpb.Node_WINDOW {
					winNodes++
					require.True(t, hasUnionDescendant(n.NodeId), "window node must sit above ROLLUP UNION_ALL: %s", sql)
				}
			}
			require.GreaterOrEqual(t, winNodes, 1, sql)
		}

		// Window frame param discovery through CollateExpr.
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT (? COLLATE utf8mb4_0900_ai_ci)", 1)
		require.NoError(t, err)
		expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
		require.True(t, hasWindowFrameParam(expr))
		stmt.Free()

		// Query publication explicitly classifies CollateExpr (fail-closed, not generic fallback).
		pubStmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT c0900 COLLATE utf8mb4_0900_ai_ci FROM u0000_t", 1)
		require.NoError(t, err)
		pubExpr := pubStmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
		require.Equal(t, "COLLATE expression", firstQueryPublicationExprIssue(pubExpr, false))
		pubStmt.Free()
	})

	// H4: internal collation functions are rejected from direct AST-origin SQL & schema DDL.
	t.Run("H4_reject_direct_sql_internal_collation_funcs", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT _uca0900_ai_ci_key('a')",
			"SELECT _UCA0900_AI_CI_KEY('a')",
			"SELECT _unicode_ci_order_key('a')",
			"SELECT _uca0900_ai_ci_like('a', 'a', '!')",
			"CREATE VIEW v_bad AS SELECT _uca0900_ai_ci_key('a')",
			"CREATE TABLE t_bad_gen (a VARCHAR(10), g VARBINARY(64) AS (_uca0900_ai_ci_key(a)) STORED)",
			"CREATE TABLE t_bad_chk (a VARCHAR(10), CHECK (_uca0900_ai_ci_key(a) = _uca0900_ai_ci_key('a')))",
			"CREATE TABLE t_bad_def (a VARBINARY(64) DEFAULT (_uca0900_ai_ci_key('a')))",
			"CREATE TABLE t_bad_ord (a VARCHAR(10), g VARBINARY(64) AS (_unicode_ci_order_key(a)) STORED)",
			"CREATE TABLE t_bad_like (a VARCHAR(10), g BOOL AS (_uca0900_ai_ci_like(a, 'a', '!')) STORED)",
		} {
			t.Run(sql, func(t *testing.T) {
				_, err := buildSingleStmt(mock, t, sql)
				require.Error(t, err, "direct SQL call must be rejected: %s", sql)
			})
		}

		// PREPARE direct call also rejected.
		stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, "SELECT _uca0900_ai_ci_key(?)", 1)
		require.NoError(t, err)
		_, err = BuildPlan(mock.CurrentContext(), stmts[0], true)
		require.Error(t, err)
	})
}

type mockUserVarCompilerCtx struct {
	CompilerContext
	vars map[string]struct {
		kind     vector.PrepareParamKind
		identity uint8
	}
}

func (m *mockUserVarCompilerCtx) ResolveUserVariableType(name string) (vector.PrepareParamKind, uint8, bool, error) {
	v, ok := m.vars[strings.ToLower(name)]
	if !ok {
		return vector.PrepareParamNone, 0, true, moerr.NewInvalidInputNoCtx("missing var")
	}
	return v.kind, v.identity, true, nil
}

func TestCollationU0000R3Residuals(t *testing.T) {
	mock := newCollationU0000Mock(t)

	// R2-H1a: Full-graph planner-exit sanitization across RowsetData, prepared
	// VALUES ROW / SET, BindSetVariableResultType, TableDef.Checks, ALTER TABLE,
	// ODKU actions, and every remaining Query/Node protobuf carrier.
	t.Run("R2_H1a_complete_graph_rowset_dcl_and_scalar_exit", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT v FROM (VALUES ROW('a' COLLATE utf8mb4_0900_ai_ci)) AS d(v)",
			"SELECT v FROM (VALUES ROW('a' COLLATE utf8mb4_unicode_ci)) AS d(v)",
			"PREPARE pv FROM 'SELECT v FROM (VALUES ROW(? COLLATE utf8mb4_0900_ai_ci)) AS d(v)'",
			"PREPARE pvu FROM 'SELECT v FROM (VALUES ROW(? COLLATE utf8mb4_unicode_ci)) AS d(v)'",
			"PREPARE ps FROM 'SET @v = (''a'' COLLATE utf8mb4_0900_ai_ci)'",
			"PREPARE psu FROM 'SET @v = (''a'' COLLATE utf8mb4_unicode_ci)'",
			"SET @v = ('a' COLLATE utf8mb4_0900_ai_ci)",
			"SET @v = ('a' COLLATE utf8mb4_unicode_ci)",
			"SET @v = ((CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci) = '')",
			"CREATE TABLE t_chk_r3 (id INT PRIMARY KEY, a VARCHAR(16), CHECK ((a COLLATE utf8mb4_0900_ai_ci) != 'x'))",
			"CREATE TABLE t_idx_r3 (id INT PRIMARY KEY, c VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, KEY idx_c (c))",
			"ALTER TABLE u0000_t ADD COLUMN c_add VARCHAR(16) COLLATE utf8mb4_0900_ai_ci",
			"ALTER TABLE u0000_t MODIFY COLUMN c0900 VARCHAR(64) COLLATE utf8mb4_0900_ai_ci",
			"INSERT INTO u0000_t (id, c0900, cuni, cgen, cbin, cdef) VALUES (9, 'a' COLLATE utf8mb4_0900_ai_ci, 'b' COLLATE utf8mb4_unicode_ci, 'c', 'd', 'e')",
		} {
			t.Run(sql, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, sql)
				require.NoError(t, err, sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
			})
		}

		// Direct scalar exit BindSetVariableResultType (both literal and NULL).
		for _, sql := range []string{
			"SELECT ('a' COLLATE utf8mb4_0900_ai_ci)",
			"SELECT ('a' COLLATE utf8mb4_unicode_ci)",
			"SELECT (NULL COLLATE utf8mb4_0900_ai_ci)",
		} {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err, sql)
			expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			bound, err := BindSetVariableResultType(expr, mock.CurrentContext(), false)
			stmt.Free()
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, bound)
			if types.T(bound.Typ.Id).IsMySQLString() {
				assertVectorProtoRoundTrip(t, bound.Typ)
			}
		}

		// Exhaustive synthetic query graph covering every carrier in sanitizeQueryPlanCollations.
		taggedType := func(enc uint32) planpb.Type {
			return planpb.Type{Id: int32(types.T_varchar), Width: 16, EnumEncoding: enc}
		}
		taggedExpr := func(enc uint32) *planpb.Expr {
			return &planpb.Expr{
				Typ:  taggedType(enc),
				Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "x"}}},
			}
		}
		synthTD := &planpb.TableDef{
			Cols: []*planpb.ColDef{{
				Name:         "c",
				Typ:          taggedType(uca0900AICollation),
				Default:      &planpb.Default{Expr: taggedExpr(uca0900AICollation)},
				OnUpdate:     &planpb.OnUpdate{Expr: taggedExpr(unicodeCILiteralCollation)},
				GeneratedCol: &planpb.GeneratedCol{Expr: taggedExpr(uca0900AICollation)},
				QueryPublicationMetadata: &planpb.QueryPublicationColumnMetadata{
					DeclaredType: func() *planpb.Type { t := taggedType(uca0900AICollation); return &t }(),
				},
			}},
			Checks:    []*planpb.CheckDef{{Check: taggedExpr(uca0900AICollation)}},
			Pkey:      &planpb.PrimaryKeyDef{CompPkeyCol: &planpb.ColDef{Typ: taggedType(unicodeCILiteralCollation)}},
			ClusterBy: &planpb.ClusterByDef{CompCbkeyCol: &planpb.ColDef{Typ: taggedType(uca0900AICollation)}},
			Partition: &planpb.Partition{PartitionDefs: []*planpb.PartitionDef{{Def: taggedExpr(unicodeCILiteralCollation)}}},
		}
		rfType := taggedType(uca0900AICollation)
		synthQry := &planpb.Query{
			Params: []*planpb.Expr{taggedExpr(uca0900AICollation)},
			BackgroundQueries: []*planpb.Query{{
				Params: []*planpb.Expr{taggedExpr(unicodeCILiteralCollation)},
			}},
			QueryPublicationResultColumns: []*planpb.QueryPublicationResultColumn{{
				Metadata: &planpb.QueryPublicationColumnMetadata{
					DeclaredType: func() *planpb.Type { t := taggedType(uca0900AICollation); return &t }(),
				},
			}},
			Nodes: []*planpb.Node{{
				TableDef:              synthTD,
				Limit:                 taggedExpr(uca0900AICollation),
				Offset:                taggedExpr(unicodeCILiteralCollation),
				Interval:              taggedExpr(uca0900AICollation),
				Sliding:               taggedExpr(unicodeCILiteralCollation),
				Timestamp:             taggedExpr(uca0900AICollation),
				WEnd:                  taggedExpr(unicodeCILiteralCollation),
				SingleJoinDistinctKey: taggedExpr(uca0900AICollation),
				TimeWindowPartitionBy: []*planpb.Expr{taggedExpr(unicodeCILiteralCollation)},
				RowsetData: &planpb.RowsetData{
					Cols: []*planpb.ColData{{Data: []*planpb.RowsetExpr{{Expr: taggedExpr(uca0900AICollation)}}}},
				},
				IndexReaderParam: &planpb.IndexReaderParam{
					Limit:   taggedExpr(uca0900AICollation),
					OrderBy: []*planpb.OrderBySpec{{Expr: taggedExpr(unicodeCILiteralCollation)}},
					DistRange: &planpb.DistRange{
						LowerBound: taggedExpr(uca0900AICollation),
						UpperBound: taggedExpr(unicodeCILiteralCollation),
					},
				},
				PreInsertCtx: &planpb.PreInsertCtx{
					CompPkeyExpr:  taggedExpr(uca0900AICollation),
					ClusterByExpr: taggedExpr(unicodeCILiteralCollation),
				},
				PreInsertSkCtx: &planpb.PreInsertUkCtx{
					PkType: taggedType(uca0900AICollation),
				},
				PreInsertUkCtx: &planpb.PreInsertUkCtx{
					PkType: taggedType(uca0900AICollation),
					UkType: taggedType(unicodeCILiteralCollation),
					OdkuActions: &planpb.OdkuActionCtx{
						SourceColumns:    []*planpb.Expr{taggedExpr(uca0900AICollation)},
						OldColumns:       []*planpb.Expr{taggedExpr(unicodeCILiteralCollation)},
						UpdateExprs:      []*planpb.Expr{taggedExpr(uca0900AICollation)},
						InsertChecks:     []*planpb.Expr{taggedExpr(unicodeCILiteralCollation)},
						UpdateChecks:     []*planpb.Expr{taggedExpr(uca0900AICollation)},
						SourceOrdinal:    taggedExpr(unicodeCILiteralCollation),
						ForeignKeyChecks: []*planpb.OdkuForeignKeyCheck{{Eligibility: taggedExpr(uca0900AICollation)}},
						Constraints: []*planpb.OdkuConstraint{
							nil,
							{
								Types:       []planpb.Type{taggedType(uca0900AICollation)},
								InputKey:    taggedExpr(uca0900AICollation),
								PriorTarget: taggedExpr(unicodeCILiteralCollation),
								CurrentKey:  taggedExpr(uca0900AICollation),
							},
						},
						PriorData: &planpb.OdkuPriorData{
							TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{{Typ: taggedType(unicodeCILiteralCollation)}}},
						},
					},
				},
				Fuzzymessage: &planpb.OriginTableMessageForFuzzy{
					ParentUniqueCols: []*planpb.ColDef{{Typ: taggedType(uca0900AICollation)}},
				},
				LockTargets:   []*planpb.LockTarget{{PrimaryColTyp: taggedType(uca0900AICollation), LockRows: taggedExpr(unicodeCILiteralCollation)}},
				DedupColTypes: []planpb.Type{taggedType(uca0900AICollation)},
				RuntimeFilterProbeList: []*planpb.RuntimeFilterSpec{{
					Expr:                   taggedExpr(uca0900AICollation),
					BuildExpr:              taggedExpr(unicodeCILiteralCollation),
					ProbeType:              &rfType,
					KeyComponentProbeTypes: []planpb.Type{taggedType(uca0900AICollation)},
				}},
			}},
		}
		sanitizeQueryPlanCollations(synthQry)
		assertNoPlannerOnlyCollationInPlan(t, &planpb.Plan{Plan: &planpb.Plan_Query{Query: synthQry}})
	})

	// R2-H1b: Set operations (UNION, INTERSECT, EXCEPT, INTERSECT ALL, EXCEPT ALL)
	// and DISTINCT over VALUES ROW materialize physical UCA equality keys BEFORE
	// planner-only collation markers are dropped; UNION ALL keeps multiplicity.
	t.Run("R2_H1b_set_operation_uca_equality_keys", func(t *testing.T) {
		for _, tc := range []struct {
			sql      string
			nodeType planpb.Node_NodeType
			keyFn    string
		}{
			{"SELECT c0900 FROM u0000_t UNION SELECT c0900 FROM u0000_t2", planpb.Node_UNION, "_uca0900_ai_ci_key"},
			{"SELECT c0900 FROM u0000_t INTERSECT SELECT c0900 FROM u0000_t2", planpb.Node_INTERSECT, "_uca0900_ai_ci_key"},
			{"SELECT c0900 FROM u0000_t EXCEPT SELECT c0900 FROM u0000_t2", planpb.Node_MINUS, "_uca0900_ai_ci_key"},
			{"SELECT c0900 FROM u0000_t INTERSECT ALL SELECT c0900 FROM u0000_t2", planpb.Node_INTERSECT_ALL, "_uca0900_ai_ci_key"},
			{"SELECT c0900 FROM u0000_t EXCEPT ALL SELECT c0900 FROM u0000_t2", planpb.Node_MINUS_ALL, "_uca0900_ai_ci_key"},
			{"SELECT cuni FROM u0000_t UNION SELECT cuni FROM u0000_t2", planpb.Node_UNION, "_unicode_ci_key"},
			{"SELECT cuni FROM u0000_t INTERSECT SELECT cuni FROM u0000_t2", planpb.Node_INTERSECT, "_unicode_ci_key"},
			{"SELECT cuni FROM u0000_t EXCEPT SELECT cuni FROM u0000_t2", planpb.Node_MINUS, "_unicode_ci_key"},
		} {
			t.Run(tc.sql, func(t *testing.T) {
				p, err := runOneStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				foundSet := false
				for _, n := range p.GetQuery().GetNodes() {
					if n.NodeType != tc.nodeType {
						continue
					}
					foundSet = true
					require.Empty(t, n.GroupByHashKey, tc.sql)
					require.Len(t, n.GroupBy, len(n.ProjectList), tc.sql)
					require.True(t, exprHasFuncName(n.GroupBy[0], tc.keyFn), "expected %s in set node GroupBy: %s", tc.keyFn, tc.sql)
				}
				require.True(t, foundSet, "missing expected set node %v for %s", tc.nodeType, tc.sql)
			})
		}

		// UNION ALL must NOT deduplicate or attach GroupBy keys.
		pAll, err := runOneStmt(mock, t, "SELECT c0900 FROM u0000_t UNION ALL SELECT c0900 FROM u0000_t2")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pAll)
		for _, n := range pAll.GetQuery().GetNodes() {
			if n.NodeType == planpb.Node_UNION_ALL {
				require.Empty(t, n.GroupBy)
				require.Empty(t, n.GroupByHashKey)
			}
		}

		// DISTINCT over VALUES ROW also materializes _uca0900_ai_ci_key.
		pValDist, err := runOneStmt(mock, t,
			"SELECT DISTINCT v FROM (VALUES ROW(CONVERT(0x00 USING utf8mb4) COLLATE utf8mb4_0900_ai_ci), ROW('' COLLATE utf8mb4_0900_ai_ci)) AS d(v)")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pValDist)
		foundAggKey := false
		for _, n := range pValDist.GetQuery().GetNodes() {
			if n.NodeType == planpb.Node_AGG && len(n.GroupByHashKey) > 0 && len(n.GroupBy) > 1 {
				if exprHasFuncName(n.GroupBy[n.GroupByHashKey[0]], "_uca0900_ai_ci_key") {
					foundAggKey = true
				}
			}
		}
		require.True(t, foundAggKey, "DISTINCT over VALUES ROW must materialize _uca0900_ai_ci_key")

		// UNION combining an ENUM column (pre-populated GroupByHashKey) and a UCA column.
		const ddlEU = "CREATE TABLE u0000_eu1 (id INT PRIMARY KEY, e ENUM('a','b'), c VARCHAR(16) COLLATE utf8mb4_0900_ai_ci)"
		pEU, err := buildSingleStmt(mock, t, ddlEU)
		require.NoError(t, err)
		tdEU1 := pEU.GetDdl().GetCreateTable().TableDef
		tdEU1.Createsql = ddlEU
		tdEU1.TblId = 9106
		mock.ctxt.objects["u0000_eu1"] = &planpb.ObjectRef{Obj: 9106, SchemaName: "tpch", ObjName: "u0000_eu1"}
		mock.ctxt.tables["u0000_eu1"] = tdEU1
		tdEU2 := DeepCopyTableDef(tdEU1, true)
		tdEU2.Name = "u0000_eu2"
		tdEU2.TblId = 9107
		mock.ctxt.objects["u0000_eu2"] = &planpb.ObjectRef{Obj: 9107, SchemaName: "tpch", ObjName: "u0000_eu2"}
		mock.ctxt.tables["u0000_eu2"] = tdEU2
		pEUUnion, err := runOneStmt(mock, t, "SELECT e, c FROM u0000_eu1 UNION SELECT NULL, c FROM u0000_eu2")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pEUUnion)
		foundEUUnion := false
		for _, n := range pEUUnion.GetQuery().GetNodes() {
			if n.NodeType == planpb.Node_UNION {
				foundEUUnion = true
				require.Len(t, n.GroupBy, len(n.ProjectList))
				require.NotEmpty(t, n.GroupByHashKey)
				hasUCA := false
				for _, g := range n.GroupBy {
					if exprHasFuncName(g, "_uca0900_ai_ci_key") {
						hasUCA = true
					}
				}
				require.True(t, hasUCA)
			}
		}
		require.True(t, foundEUUnion)

		// unionRawEqualityType must exclude UCA collations.
		require.False(t, unionRawEqualityType(planpb.Type{Id: int32(types.T_varchar), EnumEncoding: uca0900AICollation}))
		require.False(t, unionRawEqualityType(planpb.Type{Id: int32(types.T_varchar), EnumEncoding: unicodeCILiteralCollation}))
	})

	// R2-H2: Order-independent multi-operand collation accumulation across IN,
	// BETWEEN, CONCAT, CASE, 3-way UNION, plus REGEXP/REGEXP_LIKE unicode_ci vs general_ci.
	t.Run("R2_H2_associative_multi_operand_and_regexp_unicode_vs_general", func(t *testing.T) {
		const ddlPerm = "CREATE TABLE u0000_m (" +
			"id INT PRIMARY KEY, " +
			"a VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, " +
			"b VARCHAR(10) COLLATE utf8mb4_unicode_ci, " +
			"g VARCHAR(10) COLLATE utf8mb4_general_ci, " +
			"ubin VARCHAR(10) COLLATE utf8mb4_bin, " +
			"k VARBINARY(10))"
		pPerm, err := buildSingleStmt(mock, t, ddlPerm)
		require.NoError(t, err)
		tdPerm := pPerm.GetDdl().GetCreateTable().TableDef
		tdPerm.Createsql = ddlPerm
		tdPerm.TblId = 9105
		mock.ctxt.objects["u0000_m"] = &planpb.ObjectRef{Obj: 9105, SchemaName: "tpch", ObjName: "u0000_m"}
		mock.ctxt.tables["u0000_m"] = tdPerm

		// All permutations with VARBINARY (rank 2 binary beats rank 2 CI) succeed cleanly.
		for _, sql := range []string{
			"SELECT a IN (b, k) FROM u0000_m",
			"SELECT a IN (k, b) FROM u0000_m",
			"SELECT k IN (a, b) FROM u0000_m",
			"SELECT a IN (b, ubin) FROM u0000_m",
			"SELECT a IN (ubin, b) FROM u0000_m",
			"SELECT a BETWEEN b AND k FROM u0000_m",
			"SELECT a BETWEEN k AND b FROM u0000_m",
			"SELECT CONCAT(a, b, k) = '' FROM u0000_m",
			"SELECT CONCAT(a, k, b) = '' FROM u0000_m",
			"SELECT CONCAT(k, a, b) = '' FROM u0000_m",
			"SELECT CASE WHEN id = 1 THEN a WHEN id = 2 THEN b ELSE k END = '' FROM u0000_m",
			"SELECT CASE WHEN id = 1 THEN a WHEN id = 2 THEN k ELSE b END = '' FROM u0000_m",
			"SELECT a FROM u0000_m UNION SELECT b FROM u0000_m UNION SELECT k FROM u0000_m",
			"SELECT a FROM u0000_m UNION SELECT k FROM u0000_m UNION SELECT b FROM u0000_m",
			"SELECT b REGEXP '^A$' FROM u0000_m",
		} {
			t.Run("ok/"+sql, func(t *testing.T) {
				p, qErr := runOneStmt(mock, t, sql)
				require.NoError(t, qErr, sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
			})
		}

		// Three-way CI conflicts and 0900_ai_ci vs general_ci/unicode_ci REGEXP/REGEXP_LIKE reject in ALL orders.
		for _, sql := range []string{
			"SELECT a IN (b, g) FROM u0000_m",
			"SELECT a IN (g, b) FROM u0000_m",
			"SELECT b IN (a, g) FROM u0000_m",
			"SELECT a REGEXP g FROM u0000_m",
			"SELECT g REGEXP a FROM u0000_m",
			"SELECT a NOT REGEXP g FROM u0000_m",
			"SELECT g NOT REGEXP a FROM u0000_m",
			"SELECT REGEXP_LIKE(a, g) FROM u0000_m",
			"SELECT REGEXP_LIKE(g, a) FROM u0000_m",
			"SELECT b REGEXP a FROM u0000_m",
			"SELECT a REGEXP b FROM u0000_m",
			"SELECT CONCAT('a' COLLATE utf8mb4_0900_ai_ci, 'b' COLLATE utf8mb4_unicode_ci, 'c' COLLATE utf8mb4_general_ci)",
			"SELECT CONCAT('c' COLLATE utf8mb4_general_ci, 'a' COLLATE utf8mb4_0900_ai_ci, 'b' COLLATE utf8mb4_unicode_ci)",
			"SELECT 'a' COLLATE utf8mb4_unicode_ci REGEXP 'a' COLLATE utf8mb4_general_ci",
		} {
			t.Run("conflict/"+sql, func(t *testing.T) {
				_, qErr := runOneStmt(mock, t, sql)
				require.ErrorContains(t, qErr, "Illegal mix of collations", sql)
				var mix *moerr.Error
				require.ErrorAs(t, qErr, &mix)
				require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
			})
		}

		// exactHashJoinEquality rejects conflicting rank-2 CI collations.
		col0900 := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: uca0900AICollation, CollationCoercibility: 2, CollationCoercibilitySet: true},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 1}},
		}
		colUni := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 10, EnumEncoding: unicodeCILiteralCollation, CollationCoercibility: 2, CollationCoercibilitySet: true},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 2}},
		}
		colBin := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varbinary), Width: 10, EnumEncoding: uint32(types.CharsetBinary), CollationCoercibility: 2, CollationCoercibilitySet: true},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 3}},
		}
		require.False(t, exactHashJoinEquality(col0900, colUni))

		// expressionStringCollationForComparison is also order-independent on 3-arg CONCAT.
		concatABK := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 30},
			Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "concat"}, Args: []*planpb.Expr{col0900, colUni, colBin}}},
		}
		concatAKB := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 30},
			Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "concat"}, Args: []*planpb.Expr{col0900, colBin, colUni}}},
		}
		c1, ok1 := expressionStringCollationForComparison(concatABK, nil, uint32(types.CharsetUTF8))
		c2, ok2 := expressionStringCollationForComparison(concatAKB, nil, uint32(types.CharsetUTF8))
		require.True(t, ok1 && ok2)
		require.Equal(t, uint32(types.CharsetBinary), c1.identity)
		require.Equal(t, c1, c2)

		// bindEnumVariableTypes propagates re-derived collation errors rather than ignoring them.
		uvCtx := &mockUserVarCompilerCtx{
			CompilerContext: mock.CurrentContext(),
			vars: map[string]struct {
				kind     vector.PrepareParamKind
				identity uint8
			}{
				"u": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
			},
		}
		stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, "SELECT CONCAT(@u, c0900) = c0900 FROM u0000_t", 1)
		require.NoError(t, err)
		defer stmts[0].Free()
		_, err = BuildPlan(uvCtx, stmts[0], false)
		require.ErrorContains(t, err, "Illegal mix of collations")

		inStmts, err := parsers.Parse(t.Context(), dialect.MYSQL, "SELECT (c0900 COLLATE utf8mb4_0900_ai_ci) IN (@u, '') FROM u0000_t", 1)
		require.NoError(t, err)
		defer inStmts[0].Free()
		pInUV, err := BuildPlan(uvCtx, inStmts[0], false)
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pInUV)
	})
}

type sharedCatalogCompilerCtx struct {
	CompilerContext
	sharedName string
	sharedObj  *planpb.ObjectRef
	sharedTD   *planpb.TableDef
}

func (c *sharedCatalogCompilerCtx) Resolve(schemaName, tableName string, snapshot *Snapshot) (*planpb.ObjectRef, *planpb.TableDef, error) {
	if strings.EqualFold(tableName, c.sharedName) {
		// Mirror pkg/frontend/compiler_context.go:724-737: CloneTableDefForPlan
		// copies only the TableDef shell + Cols slice, leaving ColDef, Checks,
		// Default, GeneratedCol, and nested Expr objects shared & immutable.
		return c.sharedObj, CloneTableDefForPlan(c.sharedTD, true), nil
	}
	return c.CompilerContext.Resolve(schemaName, tableName, snapshot)
}

func TestCollationU0000R4Residuals(t *testing.T) {
	mock := newCollationU0000Mock(t)

	// R3-H1a.1: Lowering planner-only UCA markers in borrowed catalog TableDef
	// metadata MUST be strictly copy-on-write and race-free under concurrent
	// planning and schema reads.
	t.Run("R3_H1a1_cow_immutable_shared_catalog_tabledef", func(t *testing.T) {
		// Build a release-era TableDef whose CHECK expression and column
		// Default/GeneratedCol descendants carry catalog-owned 224/255 markers
		// (e.g., created on pinned base 74f7babcaa via CHECK (a <> 'x' COLLATE utf8mb4_unicode_ci)).
		checkLit := &planpb.Expr{
			Typ: planpb.Type{
				Id:                       int32(types.T_varchar),
				Width:                    1,
				EnumEncoding:             unicodeCILiteralCollation,
				CollationCoercibility:    0,
				CollationCoercibilitySet: true,
			},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "x"}}},
		}
		defLit := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 1, EnumEncoding: uca0900AICollation},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "d"}}},
		}
		genLit := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 1, EnumEncoding: unicodeCILiteralCollation},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "g"}}},
		}
		sharedTD := &planpb.TableDef{
			TblId:     9201,
			Name:      "legacy_uca_check",
			TableType: "r",
			Createsql: "CREATE TABLE legacy_uca_check (id INT PRIMARY KEY, a VARCHAR(16), CHECK (a <> 'x' COLLATE utf8mb4_unicode_ci))",
			Cols: []*planpb.ColDef{
				{Name: "id", Typ: planpb.Type{Id: int32(types.T_int32), NotNullable: true}, Primary: true},
				{
					Name:         "a",
					Typ:          planpb.Type{Id: int32(types.T_varchar), Width: 16},
					Default:      &planpb.Default{Expr: defLit},
					GeneratedCol: &planpb.GeneratedCol{Expr: genLit},
				},
			},
			Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Checks: []*planpb.CheckDef{{
				Name:      "chk_legacy_uca",
				Check:     checkLit,
				OriginSql: "a <> 'x' COLLATE utf8mb4_unicode_ci",
			}},
			Name2ColIndex: map[string]int32{"id": 0, "a": 1},
		}
		sharedObj := &planpb.ObjectRef{Obj: 9201, SchemaName: "tpch", ObjName: "legacy_uca_check"}

		// Sequential check: plan is sanitized, shared catalog original is untouched.
		ctx := &sharedCatalogCompilerCtx{
			CompilerContext: mock.CurrentContext(),
			sharedName:      "legacy_uca_check",
			sharedObj:       sharedObj,
			sharedTD:        sharedTD,
		}
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT id FROM legacy_uca_check", 1)
		require.NoError(t, err)
		p, err := BuildPlan(ctx, stmt, false)
		stmt.Free()
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, p)
		require.Equal(t, unicodeCILiteralCollation, sharedTD.Checks[0].Check.Typ.EnumEncoding,
			"shared catalog CHECK expr must NOT be mutated in-place")
		require.Equal(t, uca0900AICollation, sharedTD.Cols[1].Default.Expr.Typ.EnumEncoding,
			"shared catalog Default expr must NOT be mutated in-place")
		require.Equal(t, unicodeCILiteralCollation, sharedTD.Cols[1].GeneratedCol.Expr.Typ.EnumEncoding,
			"shared catalog GeneratedCol expr must NOT be mutated in-place")

		// Concurrent check under -race: parallel BuildPlan workers + concurrent catalog readers.
		var wg sync.WaitGroup
		for w := 0; w < 6; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				workerMock := newMySQLSpecialOrderMock()
				workerCtx := &sharedCatalogCompilerCtx{
					CompilerContext: workerMock.CurrentContext(),
					sharedName:      "legacy_uca_check",
					sharedObj:       sharedObj,
					sharedTD:        sharedTD,
				}
				for iter := 0; iter < 10; iter++ {
					s, pErr := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT id FROM legacy_uca_check", 1)
					require.NoError(t, pErr)
					pl, bErr := BuildPlan(workerCtx, s, false)
					s.Free()
					require.NoError(t, bErr)
					assertNoPlannerOnlyCollationInPlan(t, pl)
				}
			}()
		}
		for r := 0; r < 2; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for iter := 0; iter < 200; iter++ {
					require.Equal(t, unicodeCILiteralCollation, sharedTD.Checks[0].Check.Typ.EnumEncoding)
					require.Equal(t, uca0900AICollation, sharedTD.Cols[1].Default.Expr.Typ.EnumEncoding)
					require.Equal(t, unicodeCILiteralCollation, sharedTD.Cols[1].GeneratedCol.Expr.Typ.EnumEncoding)
				}
			}()
		}
		wg.Wait()

		// Clean TableDef (no planner markers) keeps exact same pointer (zero copy).
		cleanTD := &planpb.TableDef{
			Name: "clean_t",
			Cols: []*planpb.ColDef{{Name: "c", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 16}}},
		}
		cleanQry := &planpb.Query{Nodes: []*planpb.Node{{TableDef: cleanTD}}}
		sanitizeQueryPlanCollations(cleanQry)
		require.Same(t, cleanTD, cleanQry.Nodes[0].TableDef)

		// DDL carriers (CreateTable IndexTables, AlterTable, CreateView, AlterView, CreateIndex,
		// DropTable, CloneTable, ShowVariables) all sanitize COW without mutating shared originals.
		for _, tc := range []struct {
			name string
			ddl  *planpb.DataDefinition
		}{
			{"create_table", &planpb.DataDefinition{Definition: &planpb.DataDefinition_CreateTable{CreateTable: &planpb.CreateTable{TableDef: sharedTD, IndexTables: []*planpb.TableDef{sharedTD}}}}},
			{"alter_table", &planpb.DataDefinition{Definition: &planpb.DataDefinition_AlterTable{AlterTable: &planpb.AlterTable{
				TableDef: sharedTD, CopyTableDef: sharedTD,
				ChangeTblColIdMap: map[uint64]*planpb.ColDef{1: sharedTD.Cols[1]},
				Actions:           []*planpb.AlterTable_Action{{Action: &planpb.AlterTable_Action_AddColumn{AddColumn: &planpb.AlterAddColumn{Type: planpb.Type{Id: int32(types.T_varchar), EnumEncoding: uca0900AICollation}}}}},
			}}}},
			{"create_view", &planpb.DataDefinition{Definition: &planpb.DataDefinition_CreateView{CreateView: &planpb.CreateView{TableDef: sharedTD}}}},
			{"alter_view", &planpb.DataDefinition{Definition: &planpb.DataDefinition_AlterView{AlterView: &planpb.AlterView{TableDef: sharedTD}}}},
			{"create_index", &planpb.DataDefinition{Definition: &planpb.DataDefinition_CreateIndex{CreateIndex: &planpb.CreateIndex{TableDef: sharedTD}}}},
			{"create_seq", &planpb.DataDefinition{Definition: &planpb.DataDefinition_CreateSequence{CreateSequence: &planpb.CreateSequence{TableDef: sharedTD}}}},
			{"alter_seq", &planpb.DataDefinition{Definition: &planpb.DataDefinition_AlterSequence{AlterSequence: &planpb.AlterSequence{TableDef: sharedTD}}}},
			{"drop_table", &planpb.DataDefinition{Definition: &planpb.DataDefinition_DropTable{DropTable: &planpb.DropTable{TableDef: sharedTD}}}},
			{"clone_table", &planpb.DataDefinition{Definition: &planpb.DataDefinition_CloneTable{CloneTable: &planpb.CloneTable{SrcTableDef: sharedTD}}}},
			{"show_vars", &planpb.DataDefinition{Definition: &planpb.DataDefinition_ShowVariables{ShowVariables: &planpb.ShowVariables{Where: []*planpb.Expr{DeepCopyExpr(defLit)}}}}},
		} {
			pl := &planpb.Plan{Plan: &planpb.Plan_Ddl{Ddl: tc.ddl}}
			sanitizePlanCollations(pl)
			assertNoPlannerOnlyCollationInPlan(t, pl)
			require.Equal(t, unicodeCILiteralCollation, sharedTD.Checks[0].Check.Typ.EnumEncoding, tc.name)
			require.Equal(t, uca0900AICollation, sharedTD.Cols[1].Default.Expr.Typ.EnumEncoding, tc.name)
		}

		// Secondary TableDef descendants (Pkey/ClusterBy/Partition + embedded Expr_Vec)
		// also trigger COW without mutating shared originals.
		proc := testutil.NewProcess(t)
		dirtyVecTyp := types.T_varchar.ToType()
		dirtyVecTyp.Charset = uint8(uca0900AICollation)
		dirtyVec := vector.NewVec(dirtyVecTyp)
		require.NoError(t, vector.AppendBytes(dirtyVec, []byte("v"), false, proc.Mp()))
		dirtyVecBytes, mErr := dirtyVec.MarshalBinary()
		dirtyVec.Free(proc.Mp())
		require.NoError(t, mErr)

		pkeySharedTD := &planpb.TableDef{
			Name: "shared_pkey",
			Pkey: &planpb.PrimaryKeyDef{CompPkeyCol: &planpb.ColDef{Name: "__mo_cpkey", Typ: planpb.Type{Id: int32(types.T_varchar), EnumEncoding: uca0900AICollation}}},
		}
		partSharedTD := &planpb.TableDef{
			Name: "shared_part",
			Partition: &planpb.Partition{PartitionDefs: []*planpb.PartitionDef{{
				Def: &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_Vec{Vec: &planpb.LiteralVec{Len: 1, Data: dirtyVecBytes}}},
			}}},
		}
		secQry := &planpb.Query{Nodes: []*planpb.Node{{TableDef: pkeySharedTD}, {TableDef: partSharedTD}}}
		sanitizeQueryPlanCollations(secQry)
		assertNoPlannerOnlyCollationInPlan(t, &planpb.Plan{Plan: &planpb.Plan_Query{Query: secQry}})
		require.Equal(t, uca0900AICollation, pkeySharedTD.Pkey.CompPkeyCol.Typ.EnumEncoding)
		var origPartVec vector.Vector
		require.NoError(t, origPartVec.UnmarshalBinary(partSharedTD.Partition.PartitionDefs[0].Def.GetVec().Data))
		require.Equal(t, uint8(uca0900AICollation), origPartVec.GetType().Charset)

		// Query node InsertCtx/PreInsertCtx/DeleteCtx/UpdateCtxList also COW-protect sharedTD.
		dmlQry := &planpb.Query{
			Nodes: []*planpb.Node{{
				InsertCtx:     &planpb.InsertCtx{TableDef: sharedTD},
				PreInsertCtx:  &planpb.PreInsertCtx{TableDef: sharedTD},
				DeleteCtx:     &planpb.DeleteCtx{TableDef: sharedTD},
				UpdateCtxList: []*planpb.UpdateCtx{{TableDef: sharedTD}},
			}},
		}
		sanitizeQueryPlanCollations(dmlQry)
		assertNoPlannerOnlyCollationInPlan(t, &planpb.Plan{Plan: &planpb.Plan_Query{Query: dmlQry}})
		require.Equal(t, unicodeCILiteralCollation, sharedTD.Checks[0].Check.Typ.EnumEncoding)
	})

	// R3-H1a.2: Constant-list folding into Expr_Vec / LiteralVec.Data MUST NOT
	// serialize planner-only charset 224/255 into binary vector payloads.
	t.Run("R3_H1a2_constant_list_vector_folding_no_marker_escape", func(t *testing.T) {
		const ddlFold = "CREATE TABLE uca_fold (" +
			"id INT PRIMARY KEY, " +
			"a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, " +
			"u VARCHAR(16) COLLATE utf8mb4_unicode_ci, " +
			"k VARBINARY(16))"
		pDDL, err := buildSingleStmt(mock, t, ddlFold)
		require.NoError(t, err)
		tdFold := pDDL.GetDdl().GetCreateTable().TableDef
		tdFold.Createsql = ddlFold
		tdFold.TblId = 9202
		mock.ctxt.objects["uca_fold"] = &planpb.ObjectRef{Obj: 9202, SchemaName: "tpch", ObjName: "uca_fold"}
		mock.ctxt.tables["uca_fold"] = tdFold

		for _, sql := range []string{
			"SELECT id FROM uca_fold WHERE a IN ('x', 'y', k)",
			"SELECT id FROM uca_fold WHERE a NOT IN ('x', 'y', k)",
			"SELECT id FROM uca_fold WHERE a IN (k, 'x', 'y')",
			"SELECT id FROM uca_fold WHERE u IN ('x', 'y', k)",
			"SELECT id FROM uca_fold WHERE u NOT IN ('x', 'y', k)",
		} {
			t.Run(sql, func(t *testing.T) {
				p, qErr := runOneStmt(mock, t, sql)
				require.NoError(t, qErr, sql)
				// Verify constant-list folding actually materialized an Expr_Vec.
				foundVec := false
				for _, n := range p.GetQuery().GetNodes() {
					for _, list := range [][]*planpb.Expr{n.FilterList, n.BlockFilterList, n.ProjectList} {
						for _, e := range list {
							_ = visitPlanExprTree(e, func(cur *planpb.Expr) error {
								if cur.GetVec() != nil && len(cur.GetVec().Data) > 0 {
									foundVec = true
								}
								return nil
							})
						}
					}
				}
				require.True(t, foundVec, "expected folded Expr_Vec in plan for %s", sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
			})
		}

		// Defensive Expr_Vec re-encoding in SanitizePlanExprCollations.
		proc := testutil.NewProcess(t)
		for _, enc := range []uint8{uint8(uca0900AICollation), uint8(unicodeCILiteralCollation)} {
			typ := types.T_varchar.ToType()
			typ.Charset = enc
			vec := vector.NewVec(typ)
			require.NoError(t, vector.AppendBytes(vec, []byte("x"), false, proc.Mp()))
			rawData, mErr := vec.MarshalBinary()
			vec.Free(proc.Mp())
			require.NoError(t, mErr)
			vecExpr := &planpb.Expr{
				Typ:  planpb.Type{Id: int32(types.T_varchar), EnumEncoding: uint32(enc)},
				Expr: &planpb.Expr_Vec{Vec: &planpb.LiteralVec{Len: 1, Data: rawData}},
			}
			SanitizePlanExprCollations(vecExpr)
			assertNoPlannerOnlyCollationInPlan(t, vecExpr)
		}

		// Plan-side ConstantFold isVec path and EvalFoldExpr list path also sanitize
		// native vectors before marshaling opaque binary payloads.
		upperFn, fErr := function.GetFunctionByName(proc.Ctx, "upper", []types.Type{types.T_varchar.ToType()})
		require.NoError(t, fErr)
		lit255 := planpb.Type{Id: int32(types.T_varchar), Width: 16, EnumEncoding: uca0900AICollation}
		vecListExpr := &planpb.Expr{
			Typ: lit255,
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{
				{Typ: lit255, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "a"}}}},
				{Typ: lit255, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "b"}}}},
			}}},
		}
		upperOverList := &planpb.Expr{
			Typ: lit255,
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{Obj: upperFn.GetEncodedOverloadID(), ObjName: "upper"},
				Args: []*planpb.Expr{DeepCopyExpr(vecListExpr)},
			}},
		}
		foldedVecFn, cfErr := ConstantFold(batch.EmptyForConstFoldBatch, upperOverList, proc, false, true)
		require.NoError(t, cfErr)
		require.NotNil(t, foldedVecFn.GetVec())
		assertNoPlannerOnlyCollationInPlan(t, foldedVecFn)

		listExec, leErr := colexec.NewExpressionExecutor(proc, vecListExpr)
		require.NoError(t, leErr)
		defer listExec.Free()
		execs := []colexec.ExpressionExecutor{listExec}
		foldExpr := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 16},
			Expr: &planpb.Expr_Fold{Fold: &planpb.FoldVal{Id: 0}},
		}
		require.NoError(t, EvalFoldExpr(proc, foldExpr, &execs))
		var foldDecoded vector.Vector
		require.NoError(t, foldDecoded.UnmarshalBinary(foldExpr.GetFold().Data))
		require.LessOrEqual(t, foldDecoded.GetType().Charset, uint8(types.CharsetUTF8))
		pbFoldVec, pErr := vector.VectorToProtoVector(&foldDecoded)
		require.NoError(t, pErr)
		_, pErr = vector.ProtoVectorToVector(pbFoldVec)
		require.NoError(t, pErr)
	})

	// R3-H2: IN / NOT IN with runtime ? or @var MUST preserve known mixed-UCA
	// conflicts rather than conflating rank-1 conflict (identity 0) with valid
	// raw legacy identity 0, while keeping legal binary & explicit winners intact.
	t.Run("R3_H2_in_not_in_runtime_param_preserves_mixed_uca_conflict", func(t *testing.T) {
		const ddlParam = "CREATE TABLE uca_param (" +
			"id INT PRIMARY KEY, " +
			"a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, " +
			"b VARCHAR(16) COLLATE utf8mb4_unicode_ci, " +
			"g VARCHAR(16) COLLATE utf8mb4_general_ci, " +
			"ubin VARCHAR(16) COLLATE utf8mb4_bin, " +
			"k VARBINARY(16))"
		pDDL, err := buildSingleStmt(mock, t, ddlParam)
		require.NoError(t, err)
		tdParam := pDDL.GetDdl().GetCreateTable().TableDef
		tdParam.Createsql = ddlParam
		tdParam.TblId = 9203
		mock.ctxt.objects["uca_param"] = &planpb.ObjectRef{Obj: 9203, SchemaName: "tpch", ObjName: "uca_param"}
		mock.ctxt.tables["uca_param"] = tdParam

		for _, sql := range []string{
			"PREPARE s1 FROM 'SELECT a IN (b, ?) FROM uca_param'",
			"PREPARE s2 FROM 'SELECT a IN (?, b) FROM uca_param'",
			"PREPARE s3 FROM 'SELECT b IN (a, ?) FROM uca_param'",
			"PREPARE s4 FROM 'SELECT a NOT IN (b, ?) FROM uca_param'",
			"PREPARE s5 FROM 'SELECT a NOT IN (?, b) FROM uca_param'",
			"PREPARE s6 FROM 'SELECT a IN (g, ?) FROM uca_param'",
			"SELECT a IN (b, @v) FROM uca_param",
			"SELECT a IN (@v, b) FROM uca_param",
			"SELECT a NOT IN (b, @v) FROM uca_param",
		} {
			t.Run("conflict/"+sql, func(t *testing.T) {
				_, qErr := buildSingleStmt(mock, t, sql)
				require.ErrorContains(t, qErr, "Illegal mix of collations", sql)
				var mix *moerr.Error
				require.ErrorAs(t, qErr, &mix)
				require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
			})
		}

		for _, sql := range []string{
			"PREPARE ok1 FROM 'SELECT a IN (b, k, ?) FROM uca_param'",
			"PREPARE ok2 FROM 'SELECT a IN (k, b, ?) FROM uca_param'",
			"PREPARE ok3 FROM 'SELECT a IN (b COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_param'",
			"PREPARE ok4 FROM 'SELECT a IN (b, ''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_param'",
			"PREPARE ok5 FROM 'SELECT a IN (b, ubin, ?) FROM uca_param'",
			"SELECT a IN (b, k, @v) FROM uca_param",
			"SELECT a IN (' ' COLLATE utf8mb4_unicode_ci, 'z') FROM uca_param",
			"SELECT a IN (' ', 'z', b COLLATE utf8mb4_unicode_ci) FROM uca_param",
			"SELECT a IN ('X', 'Y', ubin) FROM uca_param",
		} {
			t.Run("ok/"+sql, func(t *testing.T) {
				p, qErr := buildSingleStmt(mock, t, sql)
				require.NoError(t, qErr, sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
			})
		}

		// Direct bindFuncExprImplByPlanExpr conflict defense-in-depth on IN with mixed UCA columns.
		col0900 := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 16, EnumEncoding: uca0900AICollation},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 1}},
		}
		colUni := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 16, EnumEncoding: unicodeCILiteralCollation},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 2}},
		}
		paramExpr := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar)},
			Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
		}
		_, directErr := bindFuncExprImplByPlanExpr(t.Context(), "in", []*planpb.Expr{
			col0900,
			{Typ: planpb.Type{Id: int32(types.T_tuple)}, Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{colUni, paramExpr}}}},
		}, nil)
		require.ErrorContains(t, directErr, "Illegal mix of collations")
	})
}

func TestCollationU0000R5Residuals(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	if proc := mock.CurrentContext().GetProcess(); proc != nil {
		rt := moruntime.ServiceRuntime(proc.GetService())
		origVer, hadOrig := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		t.Cleanup(func() {
			if hadOrig {
				rt.SetGlobalVariables(moruntime.MOProtocolVersion, origVer)
			} else {
				rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		})
	}

	// R4-H1a.1: Real DML BuildPlan (INSERT, INSERT IGNORE, ODKU, UPDATE, REPLACE)
	// and SELECT on a release-era 224-tagged shared catalog CHECK TableDef MUST NOT
	// mutate catalog-owned expression leaves (belt: DeepCopyExpr + substituteColRefsInExpr;
	// suspenders: structural COW across all Plan/Query/Node/DCL/DDL/LockTables carriers
	// with full TableDef/ColDef field fidelity).
	t.Run("R4_H1a1_dml_check_and_cow_ownership_and_lock_tables", func(t *testing.T) {
		const ddlLegacy = "CREATE TABLE legacy_uca_dml (" +
			"id INT PRIMARY KEY, " +
			"a VARCHAR(16), " +
			"CHECK (a <> 'x' COLLATE utf8mb4_unicode_ci))"
		pDDL, err := buildSingleStmt(mock, t, ddlLegacy)
		require.NoError(t, err)
		sharedTD := pDDL.GetDdl().GetCreateTable().TableDef
		sharedTD.TblId = 9301
		sharedTD.TableType = catalog.SystemOrdinaryRel
		sharedTD.Createsql = ddlLegacy
		sharedTD.OriginalName = "legacy_uca_dml"
		sharedTD.IsDynamic = true
		sharedTD.Cols[0].Header = "hdr_id"
		sharedTD.Cols[1].Header = "hdr_a"
		sharedTD.Cols[1].LowCard = true
		if sharedTD.Name2ColIndex == nil {
			sharedTD.Name2ColIndex = make(map[string]int32, len(sharedTD.Cols)+1)
			for i, col := range sharedTD.Cols {
				sharedTD.Name2ColIndex[col.Name] = int32(i)
			}
		}
		if _, hasRowID := sharedTD.Name2ColIndex[catalog.Row_ID]; !hasRowID {
			sharedTD.Cols = append(sharedTD.Cols, MakeRowIdColDef())
			sharedTD.Name2ColIndex[catalog.Row_ID] = int32(len(sharedTD.Cols) - 1)
		}
		require.Len(t, sharedTD.Checks, 1)

		// Re-inject the exact base-74f7babcaa catalog state: literal 'x' inside
		// _unicode_ci_key('x') retains planner marker 224 on the shared CHECK expr.
		var origLitPtr *planpb.Expr
		_ = visitPlanExprTree(sharedTD.Checks[0].Check, func(cur *planpb.Expr) error {
			if lit := cur.GetLit(); lit != nil && lit.GetSval() == "x" {
				cur.Typ.EnumEncoding = unicodeCILiteralCollation
				cur.Typ.CollationCoercibility = 0
				cur.Typ.CollationCoercibilitySet = true
				origLitPtr = cur
			}
			return nil
		})
		require.NotNil(t, origLitPtr, "expected 'x' literal inside compiled CHECK expression")

		origCheckBytes, mErr := proto.Marshal(sharedTD.Checks[0].Check)
		require.NoError(t, mErr)
		sharedObj := &planpb.ObjectRef{Obj: 9301, SchemaName: "tpch", ObjName: "legacy_uca_dml"}

		assertCatalogUnchanged := func(ctxMsg string) {
			t.Helper()
			require.Equal(t, unicodeCILiteralCollation, origLitPtr.Typ.EnumEncoding, ctxMsg)
			curBytes, bErr := proto.Marshal(sharedTD.Checks[0].Check)
			require.NoError(t, bErr, ctxMsg)
			require.Equal(t, origCheckBytes, curBytes, ctxMsg)
		}

		dmlStmts := []string{
			"SELECT id FROM legacy_uca_dml",
			"INSERT INTO legacy_uca_dml VALUES (1, 'y')",
			"INSERT IGNORE INTO legacy_uca_dml VALUES (2, 'y')",
			"INSERT INTO legacy_uca_dml VALUES (1, 'z') ON DUPLICATE KEY UPDATE a = 'w'",
			"UPDATE legacy_uca_dml SET a = 'z' WHERE id = 1",
			"REPLACE INTO legacy_uca_dml VALUES (1, 'z')",
		}

		sharedCtx := &sharedCatalogCompilerCtx{
			CompilerContext: mock.CurrentContext(),
			sharedName:      "legacy_uca_dml",
			sharedObj:       sharedObj,
			sharedTD:        sharedTD,
		}
		for _, sql := range dmlStmts {
			t.Run("seq/"+sql, func(t *testing.T) {
				stmt, pErr := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
				require.NoError(t, pErr, sql)
				pl, bErr := BuildPlan(sharedCtx, stmt, false)
				stmt.Free()
				require.NoError(t, bErr, sql)
				assertNoPlannerOnlyCollationInPlan(t, pl)
				assertCatalogUnchanged(sql)

				// Copy-fidelity: COW-cloned TableDef preserves OriginalName/IsDynamic/Header/LowCard.
				foundTD := false
				for _, n := range pl.GetQuery().GetNodes() {
					for _, td := range []*planpb.TableDef{n.TableDef, n.InsertCtx.GetTableDef(), n.PreInsertCtx.GetTableDef()} {
						if td != nil && td.Name == "legacy_uca_dml" {
							foundTD = true
							require.Equal(t, "legacy_uca_dml", td.OriginalName, sql)
							require.True(t, td.IsDynamic, sql)
							for _, col := range td.Cols {
								switch col.Name {
								case "id":
									require.Equal(t, "hdr_id", col.Header, sql)
								case "a":
									require.Equal(t, "hdr_a", col.Header, sql)
									require.True(t, col.LowCard, sql)
								}
							}
						}
					}
				}
				require.True(t, foundTD, "expected target TableDef in plan for %s", sql)
			})
		}

		// Concurrent -race BuildPlan across SELECT + all DML variants + catalog readers.
		var wg sync.WaitGroup
		for w := 0; w < 6; w++ {
			workerIdx := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				workerMock := newMySQLSpecialOrderMock()
				workerCtx := &sharedCatalogCompilerCtx{
					CompilerContext: workerMock.CurrentContext(),
					sharedName:      "legacy_uca_dml",
					sharedObj:       sharedObj,
					sharedTD:        sharedTD,
				}
				for iter := 0; iter < 6; iter++ {
					sql := dmlStmts[(workerIdx+iter)%len(dmlStmts)]
					s, pErr := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
					require.NoError(t, pErr, sql)
					pl, bErr := BuildPlan(workerCtx, s, false)
					s.Free()
					require.NoError(t, bErr, sql)
					assertNoPlannerOnlyCollationInPlan(t, pl)
				}
			}()
		}
		for r := 0; r < 2; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for iter := 0; iter < 100; iter++ {
					require.Equal(t, unicodeCILiteralCollation, origLitPtr.Typ.EnumEncoding)
					curBytes, bErr := proto.Marshal(sharedTD.Checks[0].Check)
					require.NoError(t, bErr)
					require.Equal(t, origCheckBytes, curBytes)
				}
			}()
		}
		wg.Wait()

		// Belt check: substituteColRefsInExpr must not alias borrowed non-column leaves.
		borrowedLit := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 1, EnumEncoding: unicodeCILiteralCollation},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "k"}}},
		}
		borrowedCol := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 16},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1, ColPos: 0}},
		}
		subbed := substituteColRefsInExpr(&planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_bool)},
			Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "="}, Args: []*planpb.Expr{borrowedCol, borrowedLit}}},
		}, nil, 0)
		require.NotSame(t, borrowedCol, subbed.GetF().Args[0])
		require.NotSame(t, borrowedLit, subbed.GetF().Args[1])

		// DDL LockTables carrier COW + copy-fidelity.
		lockPlan := &planpb.Plan{Plan: &planpb.Plan_Ddl{Ddl: &planpb.DataDefinition{
			Definition: &planpb.DataDefinition_LockTables{LockTables: &planpb.LockTables{
				TableLocks: []*planpb.TableLockInfo{{TableDef: sharedTD}},
			}},
		}}}
		sanitizePlanCollations(lockPlan)
		assertNoPlannerOnlyCollationInPlan(t, lockPlan)
		assertCatalogUnchanged("LockTables")
		lockedTD := lockPlan.GetDdl().GetLockTables().TableLocks[0].TableDef
		require.NotSame(t, sharedTD, lockedTD)
		require.Equal(t, "legacy_uca_dml", lockedTD.OriginalName)
		require.True(t, lockedTD.IsDynamic)

		// Suspenders check: COW sanitization across EVERY Expr variant (Expr_F, Expr_List,
		// Expr_Lit.Src, Expr_Sub.Child, Expr_W with WindowFunc/PartitionBy/OrderBy/Frame,
		// Expr_Vec) MUST leave shared borrowed leaves untouched even when embedded directly
		// into query/node/ODKU/DCL expression lists.
		proc := testutil.NewProcess(t)
		dirtyLeaf := func(enc uint32) *planpb.Expr {
			return &planpb.Expr{
				Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 8, EnumEncoding: enc},
				Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "s"}}},
			}
		}
		fLeaf := dirtyLeaf(uca0900AICollation)
		listLeaf := dirtyLeaf(unicodeCILiteralCollation)
		litSrcLeaf := dirtyLeaf(uca0900AICollation)
		subChildLeaf := dirtyLeaf(unicodeCILiteralCollation)
		winFuncLeaf := dirtyLeaf(uca0900AICollation)
		winPartLeaf := dirtyLeaf(unicodeCILiteralCollation)
		winOrdLeaf := dirtyLeaf(uca0900AICollation)
		winStartLeaf := dirtyLeaf(unicodeCILiteralCollation)
		winEndLeaf := dirtyLeaf(uca0900AICollation)
		dirtyVecTyp := types.T_varchar.ToType()
		dirtyVecTyp.Charset = uint8(uca0900AICollation)
		dirtyVec := vector.NewVec(dirtyVecTyp)
		require.NoError(t, vector.AppendBytes(dirtyVec, []byte("v"), false, proc.Mp()))
		dirtyVecBytes, vmErr := dirtyVec.MarshalBinary()
		dirtyVec.Free(proc.Mp())
		require.NoError(t, vmErr)
		vecLeaf := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar)},
			Expr: &planpb.Expr_Vec{Vec: &planpb.LiteralVec{Len: 1, Data: dirtyVecBytes}},
		}
		origVecBytes := append([]byte(nil), dirtyVecBytes...)

		sharedExprs := []*planpb.Expr{
			{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "f"}, Args: []*planpb.Expr{fLeaf}}}},
			{Typ: planpb.Type{Id: int32(types.T_tuple)}, Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{listLeaf}}}},
			{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Src: litSrcLeaf, Value: &planpb.Literal_Sval{Sval: "x"}}}},
			{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_Sub{Sub: &planpb.SubqueryRef{Child: subChildLeaf}}},
			{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_W{W: &planpb.WindowSpec{
				WindowFunc:  winFuncLeaf,
				PartitionBy: []*planpb.Expr{winPartLeaf},
				OrderBy:     []*planpb.OrderBySpec{{Expr: winOrdLeaf}},
				Frame: &planpb.FrameClause{
					Start: &planpb.FrameBound{Val: winStartLeaf},
					End:   &planpb.FrameBound{Val: winEndLeaf},
				},
			}}},
			vecLeaf,
		}
		qryCOW := &planpb.Query{
			Nodes: []*planpb.Node{{
				FilterList: sharedExprs,
			}},
		}
		sanitizeQueryPlanCollations(qryCOW)
		assertNoPlannerOnlyCollationInPlan(t, &planpb.Plan{Plan: &planpb.Plan_Query{Query: qryCOW}})
		for name, leaf := range map[string]*planpb.Expr{
			"fLeaf": fLeaf, "listLeaf": listLeaf, "litSrcLeaf": litSrcLeaf,
			"subChildLeaf": subChildLeaf, "winFuncLeaf": winFuncLeaf,
			"winPartLeaf": winPartLeaf, "winOrdLeaf": winOrdLeaf,
			"winStartLeaf": winStartLeaf, "winEndLeaf": winEndLeaf,
		} {
			require.True(t, leaf.Typ.EnumEncoding == uca0900AICollation || leaf.Typ.EnumEncoding == unicodeCILiteralCollation,
				"borrowed leaf %s must remain untouched", name)
		}
		require.Equal(t, origVecBytes, vecLeaf.GetVec().Data)

		// Clean wide expression tree (32 args > 16-slot stack) incurs 0 allocations.
		wideArgs := make([]*planpb.Expr, 32)
		for i := range wideArgs {
			wideArgs[i] = &planpb.Expr{
				Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 4},
				Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "ok"}}},
			}
		}
		cleanWideExpr := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar)},
			Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "concat"}, Args: wideArgs}},
		}
		cleanWideQry := &planpb.Query{Nodes: []*planpb.Node{{ProjectList: []*planpb.Expr{cleanWideExpr}}}}
		allocs := testing.AllocsPerRun(50, func() {
			sanitizeQueryPlanCollations(cleanWideQry)
		})
		require.Zero(t, allocs, "clean wide expression tree must incur 0 allocations")
		require.Same(t, cleanWideExpr, cleanWideQry.Nodes[0].ProjectList[0])
	})

	// R4-H2: Explicit textual UCA winner in IN / NOT IN with binary LHS or binary
	// RHS elements MUST emit a validating CharsetUTF8 (3) cast BEFORE whole-list
	// collation retagging, across direct, no-param, PREPARE ?, and @var forms.
	t.Run("R4_H2_binary_left_explicit_uca_in_preserves_utf8_cast", func(t *testing.T) {
		const ddlBin = "CREATE TABLE uca_binary_left (" +
			"id INT PRIMARY KEY, " +
			"k VARBINARY(16), " +
			"a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci)"
		pDDL, err := buildSingleStmt(mock, t, ddlBin)
		require.NoError(t, err)
		tdBin := pDDL.GetDdl().GetCreateTable().TableDef
		tdBin.Createsql = ddlBin
		tdBin.TblId = 9302
		mock.ctxt.objects["uca_binary_left"] = &planpb.ObjectRef{Obj: 9302, SchemaName: "tpch", ObjName: "uca_binary_left"}
		mock.ctxt.tables["uca_binary_left"] = tdBin

		hasValidatingUTF8Cast := func(pl *planpb.Plan) bool {
			found := false
			var walkPlan func(*planpb.Plan)
			walkPlan = func(cur *planpb.Plan) {
				if cur == nil || found {
					return
				}
				if prep := cur.GetDcl().GetPrepare().GetPlan(); prep != nil {
					walkPlan(prep)
				}
				for _, n := range cur.GetQuery().GetNodes() {
					for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.BlockFilterList} {
						for _, e := range list {
							_ = visitPlanExprTree(e, func(node *planpb.Expr) error {
								fn := node.GetF()
								if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 {
									return nil
								}
								src := fn.Args[0]
								tgt := fn.Args[1]
								srcOid := types.T(src.Typ.Id)
								isBinSrc := srcOid == types.T_binary || srcOid == types.T_varbinary || srcOid == types.T_blob ||
									(src.GetLit() != nil && src.GetLit().IsBin)
								if isBinSrc && types.T(tgt.Typ.Id).IsMySQLString() && tgt.Typ.EnumEncoding == uint32(types.CharsetUTF8) {
									found = true
								}
								return nil
							})
						}
					}
				}
			}
			walkPlan(pl)
			return found
		}

		for _, sql := range []string{
			"SELECT k = 'x' COLLATE utf8mb4_0900_ai_ci FROM uca_binary_left",
			"SELECT k = 'x' COLLATE utf8mb4_unicode_ci FROM uca_binary_left",
			"SELECT k IN ('x' COLLATE utf8mb4_0900_ai_ci, 'z') FROM uca_binary_left",
			"SELECT k IN ('x' COLLATE utf8mb4_unicode_ci, 'z') FROM uca_binary_left",
			"PREPARE p1 FROM 'SELECT k IN (''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_binary_left'",
			"PREPARE p2 FROM 'SELECT k IN (?, ''x'' COLLATE utf8mb4_0900_ai_ci) FROM uca_binary_left'",
			"PREPARE p3 FROM 'SELECT k NOT IN (''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_binary_left'",
			"PREPARE p4 FROM 'SELECT k IN (''x'' COLLATE utf8mb4_unicode_ci, ?) FROM uca_binary_left'",
			"PREPARE p5 FROM 'SELECT k NOT IN (?, ''x'' COLLATE utf8mb4_unicode_ci) FROM uca_binary_left'",
			"PREPARE p6 FROM 'SELECT k IN (''x'' COLLATE utf8mb4_0900_ai_ci, ''z'', ?) FROM uca_binary_left'",
			"SELECT k IN ('x' COLLATE utf8mb4_0900_ai_ci, @v) FROM uca_binary_left",
			"SELECT k NOT IN (@v, 'x' COLLATE utf8mb4_unicode_ci) FROM uca_binary_left",
			"PREPARE p7 FROM 'SELECT a IN (0xff, ''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_binary_left'",
			"PREPARE p8 FROM 'SELECT k IN (0xff, ''x'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_binary_left'",
		} {
			t.Run("must_validate/"+sql, func(t *testing.T) {
				p, qErr := buildSingleStmt(mock, t, sql)
				require.NoError(t, qErr, sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				require.True(t, hasValidatingUTF8Cast(p), "expected validating CharsetUTF8 cast on binary operand for %s", sql)
			})
		}

		// Binary-winner controls MUST NOT coerce VARBINARY to UTF-8 text.
		for _, sql := range []string{
			"PREPARE pb1 FROM 'SELECT k IN (''x'', ?) FROM uca_binary_left'",
			"PREPARE pb2 FROM 'SELECT k IN (''x'' COLLATE binary, ?) FROM uca_binary_left'",
			"PREPARE pb3 FROM 'SELECT k IN (a, ?) FROM uca_binary_left'",
		} {
			t.Run("binary_winner/"+sql, func(t *testing.T) {
				p, qErr := buildSingleStmt(mock, t, sql)
				require.NoError(t, qErr, sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				require.False(t, hasValidatingUTF8Cast(p), "binary winner must not emit UTF-8 cast for %s", sql)
			})
		}
	})
}

func TestCollationU0000R6NumericDomainIn(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	const ddlNum = "CREATE TABLE uca_num_in (" +
		"id INT PRIMARY KEY, " +
		"dec_col DECIMAL(10, 2), " +
		"dt DATE, " +
		"k VARBINARY(16), " +
		"a VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, " +
		"b VARCHAR(16) COLLATE utf8mb4_unicode_ci)"
	pDDL, err := buildSingleStmt(mock, t, ddlNum)
	require.NoError(t, err)
	tdNum := pDDL.GetDdl().GetCreateTable().TableDef
	tdNum.Createsql = ddlNum
	tdNum.TblId = 9303
	mock.ctxt.objects["uca_num_in"] = &planpb.ObjectRef{Obj: 9303, SchemaName: "tpch", ObjName: "uca_num_in"}
	mock.ctxt.tables["uca_num_in"] = tdNum

	hasValidatingUTF8Cast := func(pl *planpb.Plan) bool {
		found := false
		var walkPlan func(*planpb.Plan)
		walkPlan = func(cur *planpb.Plan) {
			if cur == nil || found {
				return
			}
			if prep := cur.GetDcl().GetPrepare().GetPlan(); prep != nil {
				walkPlan(prep)
			}
			for _, n := range cur.GetQuery().GetNodes() {
				for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.BlockFilterList} {
					for _, e := range list {
						_ = visitPlanExprTree(e, func(node *planpb.Expr) error {
							fn := node.GetF()
							if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 {
								return nil
							}
							src := fn.Args[0]
							tgt := fn.Args[1]
							srcOid := types.T(src.Typ.Id)
							isBinSrc := srcOid == types.T_binary || srcOid == types.T_varbinary || srcOid == types.T_blob ||
								(src.GetLit() != nil && src.GetLit().IsBin)
							if isBinSrc && types.T(tgt.Typ.Id).IsMySQLString() && tgt.Typ.EnumEncoding == uint32(types.CharsetUTF8) {
								found = true
							}
							return nil
						})
					}
				}
			}
		}
		walkPlan(pl)
		return found
	}

	// R5-H2: Numeric, decimal, and temporal IN / NOT IN MUST stay in the non-text
	// domain — never emit binary-to-UTF8 casts or textual collation conflicts.
	for _, sql := range []string{
		"SELECT id, id IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in",
		"SELECT id, id NOT IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in",
		"SELECT id, id IN ('256' COLLATE utf8mb4_0900_ai_ci, 0xff) FROM uca_num_in",
		"SELECT id, id IN (0xff, '256' COLLATE utf8mb4_unicode_ci) FROM uca_num_in",
		"SELECT id, id NOT IN (0xff, '256' COLLATE utf8mb4_unicode_ci) FROM uca_num_in",
		"PREPARE pn1 FROM 'SELECT id IN (0xff, ''256'' COLLATE utf8mb4_0900_ai_ci, ?) FROM uca_num_in'",
		"PREPARE pn2 FROM 'SELECT id NOT IN (?, 0xff, ''256'' COLLATE utf8mb4_unicode_ci) FROM uca_num_in'",
		"SELECT id IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci, @v) FROM uca_num_in",
		"SELECT dec_col IN (0xff, '256' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in",
		"SELECT dec_col NOT IN (0xff, '256' COLLATE utf8mb4_unicode_ci) FROM uca_num_in",
		"SELECT dt IN (0xff, '2026-01-01' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in",
		"SELECT id IN (k, '256' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in",
		"SELECT id IN (a, b) FROM uca_num_in",
		"PREPARE pn3 FROM 'SELECT id IN (a, b, ?) FROM uca_num_in'",
	} {
		t.Run("non_text_lhs/"+sql, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, sql)
			require.NoError(t, qErr, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.False(t, hasValidatingUTF8Cast(p), "non-text LHS must not coerce binary RHS to UTF-8 for %s", sql)
		})
	}

	// Heterogeneous right list under a textual LHS STILL validates losing binary elements.
	for _, sql := range []string{
		"SELECT a IN (0xff, 1, 'x' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in",
		"SELECT k IN (0xff, 1, 'x' COLLATE utf8mb4_0900_ai_ci) FROM uca_num_in",
		"PREPARE pt1 FROM 'SELECT k IN (0xff, 1, ''x'' COLLATE utf8mb4_unicode_ci, ?) FROM uca_num_in'",
	} {
		t.Run("text_lhs_hetero/"+sql, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, sql)
			require.NoError(t, qErr, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.True(t, hasValidatingUTF8Cast(p), "textual LHS must still validate losing binary operand for %s", sql)
		})
	}
}

func TestCollationU0000R7RegexpMatchType(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	const ddlReg = "CREATE TABLE r6_regexp_pattern (" +
		"id INT PRIMARY KEY, " +
		"p VARCHAR(16) COLLATE utf8mb4_unicode_ci, " +
		"p0900 VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, " +
		"g VARCHAR(16) COLLATE utf8mb4_general_ci, " +
		"ubin VARCHAR(16) COLLATE utf8mb4_bin, " +
		"vplain VARCHAR(16), " +
		"k VARBINARY(16), " +
		"c0900 CHAR(16) COLLATE utf8mb4_0900_ai_ci, " +
		"tuni TEXT COLLATE utf8mb4_unicode_ci)"
	pDDL, err := buildSingleStmt(mock, t, ddlReg)
	require.NoError(t, err)
	tdReg := pDDL.GetDdl().GetCreateTable().TableDef
	tdReg.Createsql = ddlReg
	tdReg.TblId = 9304
	mock.ctxt.objects["r6_regexp_pattern"] = &planpb.ObjectRef{Obj: 9304, SchemaName: "tpch", ObjName: "r6_regexp_pattern"}
	mock.ctxt.tables["r6_regexp_pattern"] = tdReg

	findRegexpSubjectEncoding := func(pl *planpb.Plan, fnName string) (uint32, bool) {
		var enc uint32
		found := false
		var walkPlan func(*planpb.Plan)
		walkPlan = func(cur *planpb.Plan) {
			if cur == nil || found {
				return
			}
			if prep := cur.GetDcl().GetPrepare().GetPlan(); prep != nil {
				walkPlan(prep)
			}
			for _, n := range cur.GetQuery().GetNodes() {
				for _, e := range n.ProjectList {
					_ = visitPlanExprTree(e, func(node *planpb.Expr) error {
						fn := node.GetF()
						if fn != nil && fn.Func != nil && fn.Func.ObjName == fnName && len(fn.Args) >= 2 && !found {
							enc = fn.Args[0].Typ.EnumEncoding
							found = true
						}
						return nil
					})
				}
			}
		}
		walkPlan(pl)
		return enc, found
	}

	planHasFunc := func(pl *planpb.Plan, fnName string) bool {
		found := false
		for _, n := range pl.GetQuery().GetNodes() {
			for _, e := range n.ProjectList {
				_ = visitPlanExprTree(e, func(node *planpb.Expr) error {
					if fn := node.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == fnName {
						found = true
					}
					return nil
				})
			}
		}
		return found
	}

	// 1. Implicit & explicit UCA (unicode_ci 224 and 0900_ai_ci 255) as subject or
	// pattern across REGEXP_INSTR/6, REGEXP_SUBSTR/5, REGEXP_REPLACE/6 MUST deliver
	// CharsetUTF8 (3) on args[0] so runtime regexpMatchTypeDefaultCI stays true.
	for _, tc := range []struct {
		fn      string
		sql     string
		wantEnc uint32
	}{
		{"regexp_instr", "SELECT REGEXP_INSTR('Abc abc', p, 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_substr", "SELECT REGEXP_SUBSTR('Abc abc', p, 1, 1, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_replace", "SELECT REGEXP_REPLACE('Abc abc', p, 'X', 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR('Abc abc', p0900, 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_substr", "SELECT REGEXP_SUBSTR('Abc abc', p0900, 1, 1, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_replace", "SELECT REGEXP_REPLACE('Abc abc', p0900, 'X', 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR(p0900, 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR(p0900, vplain, 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR(vplain, p0900, 1, 1, 0, 'u') FROM r6_regexp_pattern", types.EnumCollationLegacy},
		{"regexp_instr", "SELECT REGEXP_INSTR(vplain COLLATE utf8mb4_0900_ai_ci, 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR(vplain, 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR(vplain COLLATE utf8mb4_0900_ai_ci, ubin, 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR(c0900, 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "SELECT REGEXP_INSTR(tuni, 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
		{"regexp_instr", "PREPARE pr1 FROM 'SELECT REGEXP_INSTR(?, p0900, 1, 1, 0, ''u'') FROM r6_regexp_pattern'", uint32(types.CharsetUTF8)},
		{"regexp_instr", "PREPARE pr2 FROM 'SELECT REGEXP_INSTR(p0900, ?, 1, 1, 0, ''u'') FROM r6_regexp_pattern'", uint32(types.CharsetUTF8)},
		// Binary / utf8mb4_bin precedence controls (must NOT be CharsetUTF8).
		{"regexp_instr", "SELECT REGEXP_INSTR(p, k, 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetBinary)},
		{"regexp_instr", "SELECT REGEXP_INSTR(p0900, k, 1, 1, 0, 'u') FROM r6_regexp_pattern", uint32(types.CharsetBinary)},
		{"regexp_instr", "SELECT REGEXP_INSTR(p, ubin, 1, 1, 0, 'u') FROM r6_regexp_pattern", types.EnumCollationUTF8Bin},
		{"regexp_instr", "SELECT REGEXP_INSTR(p0900, ubin, 1, 1, 0, 'u') FROM r6_regexp_pattern", types.EnumCollationUTF8Bin},
		{"regexp_instr", "SELECT REGEXP_INSTR(ubin, p0900, 1, 1, 0, 'u') FROM r6_regexp_pattern", types.EnumCollationUTF8Bin},
		{"regexp_substr", "SELECT REGEXP_SUBSTR(k, 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 'u') FROM r6_regexp_pattern", uint32(types.CharsetUTF8)},
	} {
		t.Run("subject_charset/"+tc.sql, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			enc, ok := findRegexpSubjectEncoding(p, tc.fn)
			require.True(t, ok, "expected %s in plan for %s", tc.fn, tc.sql)
			require.Equal(t, tc.wantEnc, enc, tc.sql)
		})
	}

	// 2. Constant-folded explicit utf8mb4_0900_ai_ci literals MUST evaluate CI (pos 1, not 5).
	for _, sql := range []string{
		"SELECT REGEXP_INSTR('Abc abc' COLLATE utf8mb4_0900_ai_ci, 'abc', 1, 1, 0, 'u')",
		"SELECT REGEXP_INSTR('Abc abc', 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 0, 'u')",
	} {
		t.Run("const_fold/"+sql, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, sql)
			require.NoError(t, qErr, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			proj := p.GetQuery().GetNodes()[len(p.GetQuery().GetNodes())-1].ProjectList[0]
			if lit := proj.GetLit(); lit != nil {
				require.Equal(t, int64(1), lit.GetI64Val(), sql)
			} else {
				enc, ok := findRegexpSubjectEncoding(p, "regexp_instr")
				require.True(t, ok, sql)
				require.Equal(t, uint32(types.CharsetUTF8), enc, sql)
			}
		})
	}

	// 3. Incompatible implicit/explicit UCA ties & rank-1 NONE MUST raise ER_CANT_AGGREGATE_2COLLATIONS.
	// Implicit unicode_ci vs general_ci preserves 4.2 general_ci compatibility per #36258.
	for _, sql := range []string{
		"SELECT REGEXP_INSTR(p0900, g, 1, 1, 0, 'u') FROM r6_regexp_pattern",
		"SELECT REGEXP_INSTR(g, p0900, 1, 1, 0, 'u') FROM r6_regexp_pattern",
		"SELECT REGEXP_SUBSTR(p, p0900, 1, 1, 'u') FROM r6_regexp_pattern",
		"SELECT REGEXP_SUBSTR(p0900, p, 1, 1, 'u') FROM r6_regexp_pattern",
		"SELECT REGEXP_REPLACE(p0900, g, 'X', 1, 0, 'u') FROM r6_regexp_pattern",
		"SELECT REGEXP_REPLACE(g, p0900, 'X', 1, 0, 'u') FROM r6_regexp_pattern",
		"SELECT REGEXP_INSTR('Abc abc' COLLATE utf8mb4_0900_ai_ci, 'abc' COLLATE utf8mb4_unicode_ci, 1, 1, 0, 'u')",
		"SELECT REGEXP_INSTR('Abc abc' COLLATE utf8mb4_unicode_ci, 'abc' COLLATE utf8mb4_general_ci, 1, 1, 0, 'u')",
		"SELECT REGEXP_INSTR(CONCAT(p0900, g), 'abc', 1, 1, 0, 'u') FROM r6_regexp_pattern",
	} {
		t.Run("conflict/"+sql, func(t *testing.T) {
			_, qErr := buildSingleStmt(mock, t, sql)
			require.ErrorContains(t, qErr, "Illegal mix of collations", sql)
			var mix *moerr.Error
			require.ErrorAs(t, qErr, &mix)
			require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
		})
	}

	// 4. Value-returning REGEXP_SUBSTR/5 & REGEXP_REPLACE/6 preserve logical UCA
	// identity (without phantom 3-vs-224/255 conflicts) for downstream consumers.
	for _, tc := range []struct {
		sql     string
		wantKey string
	}{
		{"SELECT REGEXP_SUBSTR(vplain COLLATE utf8mb4_0900_ai_ci, '^a.*$', 1, 1, 'u') = 'ab' FROM r6_regexp_pattern", "_uca0900_ai_ci_key"},
		{"SELECT REGEXP_SUBSTR(vplain COLLATE utf8mb4_0900_ai_ci, 'A' COLLATE utf8mb4_0900_ai_ci, 1, 1, 'u') = 'a' FROM r6_regexp_pattern", "_uca0900_ai_ci_key"},
		{"SELECT REGEXP_SUBSTR('Abc abc', p, 1, 1, 'u') = 'Abc' FROM r6_regexp_pattern", "_unicode_ci_key"},
		{"SELECT REGEXP_REPLACE('Abc abc', p0900, 'X', 1, 0, 'u') = 'x x' FROM r6_regexp_pattern", "_uca0900_ai_ci_key"},
		{"SELECT REGEXP_SUBSTR(k, 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 'u') = 'abc' FROM r6_regexp_pattern", "_uca0900_ai_ci_key"},
	} {
		t.Run("downstream_uca/"+tc.sql, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.True(t, planHasFunc(p, tc.wantKey), "expected %s in plan for %s", tc.wantKey, tc.sql)
		})
	}
}

func TestCollationU0000R8RegexpUserVarResultDomain(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	const ddlReg = "CREATE TABLE r8_regexp_uv (" +
		"id INT PRIMARY KEY, " +
		"p VARCHAR(16) COLLATE utf8mb4_unicode_ci, " +
		"p0900 VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, " +
		"g VARCHAR(16) COLLATE utf8mb4_general_ci)"
	pDDL, err := buildSingleStmt(mock, t, ddlReg)
	require.NoError(t, err)
	tdReg := pDDL.GetDdl().GetCreateTable().TableDef
	tdReg.Createsql = ddlReg
	tdReg.TblId = 9305
	mock.ctxt.objects["r8_regexp_uv"] = &planpb.ObjectRef{Obj: 9305, SchemaName: "tpch", ObjName: "r8_regexp_uv"}
	mock.ctxt.tables["r8_regexp_uv"] = tdReg

	uvCtx := &mockUserVarCompilerCtx{
		CompilerContext: mock.CurrentContext(),
		vars: map[string]struct {
			kind     vector.PrepareParamKind
			identity uint8
		}{
			"r7_flag": {kind: vector.PrepareParamNone, identity: 0},
			"r7_repl": {kind: vector.PrepareParamNone, identity: 0},
			"r7_pat":  {kind: vector.PrepareParamNone, identity: 0},
			"r7_subj": {kind: vector.PrepareParamNone, identity: 0},
			"r7_gen":  {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
			"r7_bin":  {kind: vector.PrepareParamBinaryString, identity: uint8(types.CharsetBinary)},
			"r7_pos":  {kind: vector.PrepareParamInteger, identity: 0},
		},
	}

	buildUV := func(t *testing.T, sql string) (*planpb.Plan, error) {
		t.Helper()
		stmts, pErr := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, pErr, sql)
		defer stmts[0].Free()
		return BuildPlan(uvCtx, stmts[0], false)
	}

	planHasFunc := func(pl *planpb.Plan, fnName string) bool {
		found := false
		for _, n := range pl.GetQuery().GetNodes() {
			for _, e := range n.ProjectList {
				_ = visitPlanExprTree(e, func(node *planpb.Expr) error {
					if fn := node.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == fnName {
						found = true
					}
					return nil
				})
			}
		}
		return found
	}

	findRegexpSubjectEncoding := func(pl *planpb.Plan, fnName string) (uint32, bool) {
		var enc uint32
		found := false
		for _, n := range pl.GetQuery().GetNodes() {
			for _, e := range n.ProjectList {
				_ = visitPlanExprTree(e, func(node *planpb.Expr) error {
					fn := node.GetF()
					if fn != nil && fn.Func != nil && fn.Func.ObjName == fnName && len(fn.Args) >= 2 && !found {
						enc = fn.Args[0].Typ.EnumEncoding
						found = true
					}
					return nil
				})
			}
		}
		return enc, found
	}

	// Enclosing expressions with user variables in match_type, replacement, pos,
	// pattern, or subject MUST preserve both the logical UCA result domain
	// (_uca0900_ai_ci_key / _unicode_ci_key) AND runtime CharsetUTF8 matching.
	for _, tc := range []struct {
		fn          string
		sql         string
		wantKey     string
		wantSubjEnc uint32
	}{
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) = 'Abc' COLLATE utf8mb4_0900_ai_ci",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) = 'Abc '",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_replace",
			"SELECT REGEXP_REPLACE('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', @r7_repl, @r7_pos, 0, @r7_flag) = 'X' COLLATE utf8mb4_0900_ai_ci",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_replace",
			"SELECT REGEXP_REPLACE('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', @r7_repl, 1, 0, @r7_flag) = 'X '",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, @r7_pat, 1, 1, 'u') = 'Abc' COLLATE utf8mb4_0900_ai_ci",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, @r7_gen, 1, 1, 'u') = 'Abc' COLLATE utf8mb4_0900_ai_ci",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, @r7_bin, 1, 1, 'u') = 'Abc '",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR(@r7_subj, 'abc' COLLATE utf8mb4_0900_ai_ci, 1, 1, 'u') = 'Abc' COLLATE utf8mb4_0900_ai_ci",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR(@r7_subj, p0900, 1, 1, @r7_flag) = 'Abc ' FROM r8_regexp_uv",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT REGEXP_SUBSTR('Abc abc', p, 1, 1, @r7_flag) = 'abc ' FROM r8_regexp_uv",
			"_unicode_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT CONCAT(REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag), '!') = 'Abc! '",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
		{
			"regexp_substr",
			"SELECT CASE WHEN id = 1 THEN REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, @r7_flag) ELSE 'z' END = 'Abc ' FROM r8_regexp_uv",
			"_uca0900_ai_ci_key",
			uint32(types.CharsetUTF8),
		},
	} {
		t.Run("preserve_domain/"+tc.sql, func(t *testing.T) {
			p, qErr := buildUV(t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.True(t, planHasFunc(p, tc.wantKey), "expected %s in plan for %s", tc.wantKey, tc.sql)
			enc, ok := findRegexpSubjectEncoding(p, tc.fn)
			require.True(t, ok, "expected %s in plan for %s", tc.fn, tc.sql)
			require.Equal(t, tc.wantSubjEnc, enc, tc.sql)
		})
	}

	// Genuine implicit conflict: p0900 vs @r7_gen (general_ci) MUST still reject.
	t.Run("conflict/implicit_0900_vs_gen_var", func(t *testing.T) {
		_, qErr := buildUV(t, "SELECT REGEXP_SUBSTR(p0900, @r7_gen, 1, 1, 'u') = 'abc' FROM r8_regexp_uv")
		require.ErrorContains(t, qErr, "Illegal mix of collations")
		var mix *moerr.Error
		require.ErrorAs(t, qErr, &mix)
		require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
	})
}

func TestCollationU0000R9OnlyFullGroupByCollationDomain(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	mock.ctxt.SetSqlModeOverride("ONLY_FULL_GROUP_BY")

	registerDDL := func(name, ddl string, tblID uint64) {
		t.Helper()
		pDDL, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		ct := pDDL.GetDdl().GetCreateTable()
		td := ct.TableDef
		td.Createsql = ddl
		td.TblId = tblID
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
		for idx, idxTbl := range ct.IndexTables {
			idxID := tblID*10 + uint64(idx+1)
			idxTbl.TblId = idxID
			mock.ctxt.objects[idxTbl.Name] = &planpb.ObjectRef{Obj: int64(idxID), SchemaName: "tpch", ObjName: idxTbl.Name}
			mock.ctxt.tables[idxTbl.Name] = idxTbl
		}
	}

	registerDDL("r8_fd", "CREATE TABLE r8_fd (k VARCHAR(16) COLLATE utf8mb4_bin NOT NULL, payload VARCHAR(20), UNIQUE KEY uk_bin(k))", 9310)
	registerDDL("r8_fd_pk", "CREATE TABLE r8_fd_pk (k VARCHAR(16) COLLATE utf8mb4_bin PRIMARY KEY, v INT)", 9311)
	registerDDL("r8_fd_cpk", "CREATE TABLE r8_fd_cpk (id INT, k VARCHAR(16) COLLATE utf8mb4_bin, v INT, PRIMARY KEY (id, k))", 9312)

	// Valid exact raw-key controls and COUNT(*)/exact-grouped-expression folded groupings MUST bind cleanly.
	for _, sql := range []string{
		"SELECT COUNT(*) FROM r8_fd GROUP BY k",
		"SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci",
		"SELECT k COLLATE utf8mb4_unicode_ci, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci",
		"SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_bin",
		"SELECT payload, COUNT(*) FROM r8_fd GROUP BY k",
		"SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci, k",
		"SELECT payload, COUNT(*) FROM r8_fd WHERE k = 'a'",
		"SELECT COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci",
		"SELECT k COLLATE utf8mb4_0900_ai_ci, COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci",
		"SELECT v, COUNT(*) FROM r8_fd_pk GROUP BY k",
		"SELECT v, COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci, k",
		"SELECT COUNT(*) FROM r8_fd_cpk GROUP BY id, k COLLATE utf8mb4_0900_ai_ci",
		"SELECT v, COUNT(*) FROM r8_fd_cpk GROUP BY id, k",
	} {
		t.Run("allowed/"+sql, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, sql)
			require.NoError(t, qErr, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
		})
	}

	// Collated WHERE equality without GROUP BY MUST reject ungrouped columns with
	// ER_MIX_OF_GROUP_FUNC_AND_FIELDS (MySQL 1140) rather than proving single-value constancy.
	for _, sql := range []string{
		"SELECT payload, COUNT(*) FROM r8_fd WHERE k COLLATE utf8mb4_unicode_ci = 'a'",
		"SELECT payload, COUNT(*) FROM r8_fd WHERE k COLLATE utf8mb4_0900_ai_ci = 'a'",
		"SELECT k, COUNT(*) FROM r8_fd WHERE k COLLATE utf8mb4_unicode_ci = 'a'",
	} {
		t.Run("rejected_1140/"+sql, func(t *testing.T) {
			_, qErr := buildSingleStmt(mock, t, sql)
			require.Error(t, qErr, sql)
			var mErr *moerr.Error
			require.ErrorAs(t, qErr, &mErr, sql)
			require.Equal(t, moerr.ER_MIX_OF_GROUP_FUNC_AND_FIELDS, mErr.MySQLCode(), sql)
		})
	}

	// Explicit COLLATE changing grouping/equality equivalence MUST reject ungrouped
	// columns with ER_WRONG_FIELD_WITH_GROUP (MySQL 1055) across UNIQUE KEY, PK,
	// composite PK, alias/ordinal, ROLLUP, HAVING, ORDER BY, WHERE+GROUP BY, JOIN, and CTEs.
	for _, sql := range []string{
		"SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci",
		"SELECT k, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci",
		"SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_0900_ai_ci",
		"SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_general_ci",
		"SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_bin",
		"SELECT payload, COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci, k WITH ROLLUP",
		"SELECT k COLLATE utf8mb4_unicode_ci AS gk, payload, COUNT(*) FROM r8_fd GROUP BY gk",
		"SELECT k COLLATE utf8mb4_unicode_ci AS gk, payload, COUNT(*) FROM r8_fd GROUP BY 1",
		"SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci HAVING payload = 'p1'",
		"SELECT COUNT(*) FROM r8_fd GROUP BY k COLLATE utf8mb4_unicode_ci ORDER BY payload",
		"SELECT payload, COUNT(*) FROM r8_fd WHERE k COLLATE utf8mb4_unicode_ci = 'a' GROUP BY k COLLATE utf8mb4_unicode_ci",
		"SELECT a.payload, b.payload, COUNT(*) FROM r8_fd a JOIN r8_fd b ON a.k COLLATE utf8mb4_unicode_ci = b.k COLLATE utf8mb4_unicode_ci GROUP BY a.k",
		"WITH d AS (SELECT k COLLATE utf8mb4_unicode_ci AS gk, payload FROM r8_fd) SELECT payload, COUNT(*) FROM d GROUP BY gk",
		"SELECT v, COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci",
		"SELECT v, COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_unicode_ci",
		"SELECT v, COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_bin",
		"SELECT COUNT(*) FROM r8_fd_pk GROUP BY k COLLATE utf8mb4_0900_ai_ci HAVING v > 0",
		"SELECT v, COUNT(*) FROM r8_fd_cpk GROUP BY id, k COLLATE utf8mb4_0900_ai_ci",
		"SELECT v, COUNT(*) FROM r8_fd_cpk GROUP BY id, k COLLATE utf8mb4_unicode_ci",
	} {
		t.Run("rejected_1055/"+sql, func(t *testing.T) {
			_, qErr := buildSingleStmt(mock, t, sql)
			require.Error(t, qErr, sql)
			var mErr *moerr.Error
			require.ErrorAs(t, qErr, &mErr, sql)
			require.Equal(t, moerr.ER_WRONG_FIELD_WITH_GROUP, mErr.MySQLCode(), sql)
		})
	}
}

func countPlanFuncOccurrences(p *planpb.Plan, name string) int {
	count := 0
	walkExpr := func(expr *planpb.Expr) {
		if expr == nil {
			return
		}
		_ = visitPlanExprTree(expr, func(e *planpb.Expr) error {
			if fn := e.GetF(); fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, name) {
				count++
			}
			return nil
		})
	}
	q := p.GetQuery()
	if q == nil {
		return 0
	}
	for _, n := range q.Nodes {
		if n == nil {
			continue
		}
		for _, e := range n.ProjectList {
			walkExpr(e)
		}
		for _, e := range n.FilterList {
			walkExpr(e)
		}
		for _, e := range n.OnList {
			walkExpr(e)
		}
		for _, e := range n.GroupBy {
			walkExpr(e)
		}
		for _, e := range n.AggList {
			walkExpr(e)
		}
		for _, ob := range n.OrderBy {
			if ob != nil {
				walkExpr(ob.Expr)
			}
		}
		for _, w := range n.WinSpecList {
			walkExpr(w)
		}
		walkExpr(n.Limit)
		walkExpr(n.Offset)
	}
	return count
}

func TestCollationU0000R10VolatileOrderAndGroupSingleEval(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	ddl := "CREATE TABLE r10_t (id INT, s VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, u VARCHAR(16) COLLATE utf8mb4_unicode_ci)"
	pDDL, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	td := pDDL.GetDdl().GetCreateTable().TableDef
	td.Createsql = ddl
	td.TblId = 9410
	mock.ctxt.objects["r10_t"] = &planpb.ObjectRef{Obj: 9410, SchemaName: "tpch", ObjName: "r10_t"}
	mock.ctxt.tables["r10_t"] = td

	for _, tc := range []struct {
		name        string
		sql         string
		wantNextval int
		wantFuncs   []string
	}{
		{
			name:        "non_distinct_0900_asc",
			sql:         "SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t ORDER BY k",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "non_distinct_0900_desc",
			sql:         "SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t ORDER BY k DESC",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "non_distinct_unicode_ci",
			sql:         "SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_unicode_ci AS k FROM r10_t ORDER BY k",
			wantNextval: 1,
			wantFuncs:   []string{"_unicode_ci_order_key"},
		},
		{
			name:        "ordinal_order_by_1",
			sql:         "SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t ORDER BY 1",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "limit_1",
			sql:         "SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t ORDER BY k LIMIT 1",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "distinct_0900_order_by",
			sql:         "SELECT DISTINCT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t ORDER BY k",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "distinct_unicode_ci_order_by",
			sql:         "SELECT DISTINCT NEXTVAL('r10_seq') COLLATE utf8mb4_unicode_ci AS k FROM r10_t ORDER BY k",
			wantNextval: 1,
			wantFuncs:   []string{"_unicode_ci_key", "_unicode_ci_order_key"},
		},
		{
			name:        "group_by_volatile_0900_order_by",
			sql:         "SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t GROUP BY k ORDER BY k",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "group_by_volatile_with_agg_and_col",
			sql:         "SELECT id, NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k, SUM(id) FROM r10_t GROUP BY id, k ORDER BY k",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "order_by_only_volatile",
			sql:         "SELECT id FROM r10_t ORDER BY NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "multi_volatile_columns",
			sql:         "SELECT NEXTVAL('r10_s1') COLLATE utf8mb4_0900_ai_ci AS k1, NEXTVAL('r10_s2') COLLATE utf8mb4_unicode_ci AS k2 FROM r10_t ORDER BY k1, k2",
			wantNextval: 2,
			wantFuncs:   []string{"_uca0900_ai_ci_key", "_unicode_ci_order_key"},
		},
		{
			name:        "union_all_order_by_volatile",
			sql:         "SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t UNION ALL SELECT NEXTVAL('r10_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_t ORDER BY k",
			wantNextval: 2,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "non_volatile_column_control",
			sql:         "SELECT s FROM r10_t ORDER BY s",
			wantNextval: 0,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "non_volatile_upper_control",
			sql:         "SELECT UPPER(s) AS k FROM r10_t ORDER BY k",
			wantNextval: 0,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
		{
			name:        "non_volatile_concat_unicode_control",
			sql:         "SELECT CONCAT(u, '!') AS k FROM r10_t ORDER BY k",
			wantNextval: 0,
			wantFuncs:   []string{"_unicode_ci_order_key"},
		},
		{
			name:        "non_volatile_union_distinct_order_control",
			sql:         "SELECT s FROM r10_t UNION SELECT s FROM r10_t ORDER BY s",
			wantNextval: 0,
			wantFuncs:   []string{"_uca0900_ai_ci_key"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, tc.wantNextval, countPlanFuncOccurrences(p, "nextval"),
				"unexpected nextval evaluation count in plan for %s", tc.sql)
			for _, fn := range tc.wantFuncs {
				require.True(t, planHasFunc(p, fn), "expected %s in plan for %s", fn, tc.sql)
			}
		})
	}
}

func TestCollationU0000R11DistinctTupleRetentionAndEnumProvenance(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	register := func(name, ddl string, tblID uint64) {
		t.Helper()
		pDDL, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := pDDL.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}
	register("r10_prune", "CREATE TABLE r10_prune (id INT)", 9420)
	register("r10_enum", "CREATE TABLE r10_enum (e ENUM('x',''))", 9421)
	register("r10_str", "CREATE TABLE r10_str (c VARCHAR(16))", 9422)

	findDistinctAgg := func(t *testing.T, p *planpb.Plan, sql string) *planpb.Node {
		t.Helper()
		var aggs []*planpb.Node
		for _, n := range p.GetQuery().GetNodes() {
			if n != nil && n.NodeType == planpb.Node_AGG && len(n.AggList) == 0 && len(n.GroupByHashKey) > 0 {
				aggs = append(aggs, n)
			}
		}
		require.Len(t, aggs, 1, "expected 1 physical-key DISTINCT AGG node for %s", sql)
		return aggs[0]
	}

	// H1a: derived/CTE/COUNT(*) DISTINCT omitting the volatile key MUST keep
	// the complete logical tuple in the DISTINCT AGG before column pruning and
	// evaluate the volatile generator once in its materialized child PROJECT.
	for _, tc := range []struct {
		name     string
		sql      string
		volFunc  string
		wantKey  string
		wantKeys int
	}{
		{
			name:     "H1a_derived_omitted_volatile_0900",
			sql:      "SELECT id FROM (SELECT DISTINCT id, NEXTVAL('r10_prune_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_prune) AS d",
			volFunc:  "nextval",
			wantKey:  "_uca0900_ai_ci_key",
			wantKeys: 2,
		},
		{
			name:     "H1a_derived_omitted_volatile_unicode_ci",
			sql:      "SELECT id FROM (SELECT DISTINCT id, NEXTVAL('r10_prune_seq') COLLATE utf8mb4_unicode_ci AS k FROM r10_prune) AS d",
			volFunc:  "nextval",
			wantKey:  "_unicode_ci_key",
			wantKeys: 2,
		},
		{
			name:     "H1a_cte_omitted_volatile_0900",
			sql:      "WITH d AS (SELECT DISTINCT id, NEXTVAL('r10_prune_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_prune) SELECT id FROM d",
			volFunc:  "nextval",
			wantKey:  "_uca0900_ai_ci_key",
			wantKeys: 2,
		},
		{
			name:     "H1a_count_star_omitted_volatile_0900",
			sql:      "SELECT COUNT(*) FROM (SELECT DISTINCT id, NEXTVAL('r10_prune_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r10_prune) AS d",
			volFunc:  "nextval",
			wantKey:  "_uca0900_ai_ci_key",
			wantKeys: 2,
		},
		{
			name:     "H1a_hidden_deterministic_col_with_visible_volatile",
			sql:      "SELECT k FROM (SELECT DISTINCT id, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k FROM r10_prune) AS d",
			volFunc:  "sleep",
			wantKey:  "_uca0900_ai_ci_key",
			wantKeys: 2,
		},
		{
			name:     "direct_canonical_dup_volatile_0900",
			sql:      "SELECT DISTINCT CONCAT(c, CAST(SLEEP(0) AS CHAR)) COLLATE utf8mb4_0900_ai_ci AS k FROM r10_str",
			volFunc:  "sleep",
			wantKey:  "_uca0900_ai_ci_key",
			wantKeys: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, 1, countPlanFuncOccurrences(p, tc.volFunc), tc.sql)
			agg := findDistinctAgg(t, p, tc.sql)
			require.Len(t, agg.GroupByHashKey, tc.wantKeys, tc.sql)
			hasKeyOnColRef := false
			for _, pos := range agg.GroupByHashKey {
				fn := agg.GroupBy[pos].GetF()
				if fn != nil && fn.Func != nil && fn.Func.ObjName == tc.wantKey && len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
					hasKeyOnColRef = true
				}
			}
			require.True(t, hasKeyOnColRef, "expected %s(ColRef) in DISTINCT AGG GroupByHashKey for %s", tc.wantKey, tc.sql)
		})
	}

	// H1b: mixed ENUM + volatile UCA DISTINCT (root & derived, both UCA domains)
	// MUST preserve stored T_enum ordinal equality alongside single volatile eval.
	for _, tc := range []struct {
		name    string
		sql     string
		wantKey string
	}{
		{
			name:    "H1b_root_enum_plus_volatile_0900",
			sql:     "SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k FROM r10_enum",
			wantKey: "_uca0900_ai_ci_key",
		},
		{
			name:    "H1b_root_enum_plus_volatile_unicode_ci",
			sql:     "SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_unicode_ci AS k FROM r10_enum",
			wantKey: "_unicode_ci_key",
		},
		{
			name:    "H1b_derived_enum_omitted_volatile_0900",
			sql:     "SELECT e FROM (SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k FROM r10_enum) AS d",
			wantKey: "_uca0900_ai_ci_key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, 1, countPlanFuncOccurrences(p, "sleep"), tc.sql)
			agg := findDistinctAgg(t, p, tc.sql)
			require.Len(t, agg.GroupByHashKey, 2, tc.sql)
			hasEnumOrdinal := false
			hasUCAKeyOnColRef := false
			for _, pos := range agg.GroupByHashKey {
				keyExpr := agg.GroupBy[pos]
				if keyExpr.Typ.Id == int32(types.T_enum) {
					hasEnumOrdinal = true
				}
				if fn := keyExpr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == tc.wantKey && len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
					hasUCAKeyOnColRef = true
				}
			}
			require.True(t, hasEnumOrdinal, "DISTINCT must preserve raw T_enum ordinal equality key for %s", tc.sql)
			require.True(t, hasUCAKeyOnColRef, "DISTINCT must hash %s(ColRef) over materialized volatile slot for %s", tc.wantKey, tc.sql)
		})
	}
}

func TestCollationU0000R12DistinctWithHavingAlias(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	register := func(name, ddl string, tblID uint64) {
		t.Helper()
		pDDL, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := pDDL.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}
	register("r12_having_prune", "CREATE TABLE r12_having_prune (id INT)", 9430)
	register("r12_having_enum", "CREATE TABLE r12_having_enum (e ENUM('x',''), id INT)", 9431)
	register("r12_having_str", "CREATE TABLE r12_having_str (id INT, c VARCHAR(16))", 9432)

	findDistinctAgg := func(t *testing.T, p *planpb.Plan, sql string, needHashKey bool) *planpb.Node {
		t.Helper()
		var aggs []*planpb.Node
		for _, n := range p.GetQuery().GetNodes() {
			if n == nil || n.NodeType != planpb.Node_AGG || len(n.AggList) != 0 {
				continue
			}
			if needHashKey && len(n.GroupByHashKey) == 0 {
				continue
			}
			aggs = append(aggs, n)
		}
		require.Len(t, aggs, 1, "expected 1 DISTINCT AGG node for %s", sql)
		return aggs[0]
	}

	// R11-H1a: DISTINCT with HAVING <bare_select_alias> inserts a Node_FILTER
	// between Node_PROJECT and Node_DISTINCT; rewriteDistinctToAGG must still
	// lower DISTINCT early while keeping FILTER between materialized PROJECT
	// and AGG so volatile evaluation happens once and no DISTINCT tuple key is pruned.
	for _, tc := range []struct {
		name    string
		sql     string
		wantKey string
	}{
		{
			name:    "having_alias_derived_0900",
			sql:     "SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id) AS d",
			wantKey: "_uca0900_ai_ci_key",
		},
		{
			name:    "having_alias_derived_unicode_ci",
			sql:     "SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq') COLLATE utf8mb4_unicode_ci AS k FROM r12_having_prune HAVING visible_id) AS d",
			wantKey: "_unicode_ci_key",
		},
		{
			name:    "having_alias_cte_0900",
			sql:     "WITH d AS (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id) SELECT visible_id FROM d",
			wantKey: "_uca0900_ai_ci_key",
		},
		{
			name:    "having_alias_count_star_0900",
			sql:     "SELECT COUNT(*) FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id) AS d",
			wantKey: "_uca0900_ai_ci_key",
		},
		{
			name:    "having_alias_order_by_uca_0900",
			sql:     "SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING visible_id ORDER BY k) AS d",
			wantKey: "_uca0900_ai_ci_key",
		},
		{
			name:    "having_volatile_alias_itself_0900",
			sql:     "SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, NEXTVAL('r12_having_seq') COLLATE utf8mb4_0900_ai_ci AS k FROM r12_having_prune HAVING k) AS d",
			wantKey: "_uca0900_ai_ci_key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, 1, countPlanFuncOccurrences(p, "nextval"), tc.sql)
			agg := findDistinctAgg(t, p, tc.sql, true)
			require.Len(t, agg.GroupByHashKey, 2, tc.sql)

			// Verify FILTER stays between materialized PROJECT and AGG.
			nodes := p.GetQuery().GetNodes()
			require.Len(t, agg.Children, 1, tc.sql)
			filterNode := nodes[agg.Children[0]]
			require.Equal(t, planpb.Node_FILTER, filterNode.NodeType,
				"HAVING alias filter must remain between materialized PROJECT and DISTINCT AGG for %s", tc.sql)
			require.Len(t, filterNode.Children, 1, tc.sql)
			require.Equal(t, planpb.Node_PROJECT, nodes[filterNode.Children[0]].NodeType,
				"materialized PROJECT must feed HAVING alias FILTER for %s", tc.sql)

			hasKeyOnColRef := false
			for _, pos := range agg.GroupByHashKey {
				fn := agg.GroupBy[pos].GetF()
				if fn != nil && fn.Func != nil && fn.Func.ObjName == tc.wantKey && len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
					hasKeyOnColRef = true
				}
			}
			require.True(t, hasKeyOnColRef, "expected %s(ColRef) in DISTINCT AGG GroupByHashKey for %s", tc.wantKey, tc.sql)
		})
	}

	// R11-H1b: mixed ENUM + volatile UCA + HAVING bare alias (and non-volatile
	// ENUM + HAVING bare alias) must preserve stored T_enum ordinal equality.
	for _, tc := range []struct {
		name      string
		sql       string
		wantSleep int
		wantKey   string
		wantKeys  int
	}{
		{
			name:      "having_alias_root_enum_volatile_0900",
			sql:       "SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k, id AS keep_row FROM r12_having_enum HAVING keep_row",
			wantSleep: 1,
			wantKey:   "_uca0900_ai_ci_key",
			wantKeys:  3,
		},
		{
			name:      "having_alias_root_enum_volatile_unicode_ci",
			sql:       "SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_unicode_ci AS k, id AS keep_row FROM r12_having_enum HAVING keep_row",
			wantSleep: 1,
			wantKey:   "_unicode_ci_key",
			wantKeys:  3,
		},
		{
			name:      "having_alias_derived_enum_omitted_volatile_0900",
			sql:       "SELECT e FROM (SELECT DISTINCT e, CAST(SLEEP(0) AS CHAR) COLLATE utf8mb4_0900_ai_ci AS k, id AS keep_row FROM r12_having_enum HAVING keep_row) AS d",
			wantSleep: 1,
			wantKey:   "_uca0900_ai_ci_key",
			wantKeys:  3,
		},
		{
			name:      "having_alias_non_volatile_enum_control",
			sql:       "SELECT DISTINCT e, id AS keep_row FROM r12_having_enum HAVING keep_row",
			wantSleep: 0,
			wantKey:   "",
			wantKeys:  2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, qErr := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, qErr, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, tc.wantSleep, countPlanFuncOccurrences(p, "sleep"), tc.sql)
			agg := findDistinctAgg(t, p, tc.sql, true)
			require.Len(t, agg.GroupByHashKey, tc.wantKeys, tc.sql)
			hasEnumOrdinal := false
			hasUCAKeyOnColRef := tc.wantKey == ""
			for _, pos := range agg.GroupByHashKey {
				keyExpr := agg.GroupBy[pos]
				if keyExpr.Typ.Id == int32(types.T_enum) {
					hasEnumOrdinal = true
				}
				if tc.wantKey != "" {
					if fn := keyExpr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == tc.wantKey && len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
						hasUCAKeyOnColRef = true
					}
				}
			}
			require.True(t, hasEnumOrdinal, "DISTINCT with HAVING alias must preserve raw T_enum ordinal key for %s", tc.sql)
			require.True(t, hasUCAKeyOnColRef, "DISTINCT with HAVING alias must hash %s(ColRef) for %s", tc.wantKey, tc.sql)
		})
	}

	// Non-physical-key HAVING alias control: DISTINCT lowers to tagged AGG cleanly.
	t.Run("having_alias_plain_distinct_control", func(t *testing.T) {
		sql := "SELECT visible_id FROM (SELECT DISTINCT id AS visible_id, c FROM r12_having_str HAVING visible_id) AS d"
		p, qErr := buildSingleStmt(mock, t, sql)
		require.NoError(t, qErr, sql)
		assertNoPlannerOnlyCollationInPlan(t, p)
		agg := findDistinctAgg(t, p, sql, false)
		require.Len(t, agg.GroupBy, 2, sql)
		require.Empty(t, agg.GroupByHashKey, sql)
	})
}

func countReachablePlanFuncOccurrences(p *planpb.Plan, name string) int {
	q := p.GetQuery()
	if q == nil {
		return 0
	}
	visited := make(map[int32]bool)
	var walkNode func(id int32)
	count := 0
	walkExpr := func(expr *planpb.Expr) {
		if expr == nil {
			return
		}
		_ = visitPlanExprTree(expr, func(e *planpb.Expr) error {
			if fn := e.GetF(); fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, name) {
				count++
			}
			return nil
		})
	}
	walkNode = func(id int32) {
		if visited[id] || id < 0 || int(id) >= len(q.Nodes) {
			return
		}
		visited[id] = true
		n := q.Nodes[id]
		if n == nil {
			return
		}
		for _, e := range n.ProjectList {
			walkExpr(e)
		}
		for _, e := range n.FilterList {
			walkExpr(e)
		}
		for _, e := range n.OnList {
			walkExpr(e)
		}
		for _, e := range n.GroupBy {
			walkExpr(e)
		}
		for _, e := range n.AggList {
			walkExpr(e)
		}
		for _, ob := range n.OrderBy {
			if ob != nil {
				walkExpr(ob.Expr)
			}
		}
		for _, ch := range n.Children {
			walkNode(ch)
		}
	}
	for _, step := range q.Steps {
		walkNode(step)
	}
	return count
}

func TestCollationU0000CR6511061640ConsumerCollateAlias(t *testing.T) {
	mock := NewMockOptimizer(false)
	register := func(name, ddl string, tblID uint64) {
		t.Helper()
		pDDL, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := pDDL.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}
	register("r16_t", "CREATE TABLE r16_t (id INT, c VARCHAR(16))", 9440)
	register("r16_enum", "CREATE TABLE r16_enum (e ENUM('z','a'))", 9441)
	register("r16_bin", "CREATE TABLE r16_bin (b VARBINARY(16))", 9442)

	// Single-evaluation consumer-side COLLATE on SELECT aliases.
	for _, tc := range []struct {
		name        string
		sql         string
		wantNextval int
		wantKey     string
	}{
		{
			name:        "exact_cr6511061640_order_by_0900",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "order_by_0900_desc_limit",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci DESC LIMIT 1",
			wantNextval: 1,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "order_by_unicode_ci",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_unicode_ci",
			wantNextval: 1,
			wantKey:     "_unicode_ci_order_key",
		},
		{
			name:        "order_by_general_ci",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_general_ci",
			wantNextval: 1,
		},
		{
			name:        "order_by_utf8mb4_bin",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_bin",
			wantNextval: 1,
		},
		{
			name:        "order_by_paren_chained_collate",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY ((k) COLLATE utf8mb4_unicode_ci) COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "order_by_already_collated_producer_override",
			sql:         "SELECT NEXTVAL('r16_s') COLLATE utf8mb4_unicode_ci AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "distinct_order_by_0900",
			sql:         "SELECT DISTINCT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "union_all_order_by_0900",
			sql:         "(SELECT NEXTVAL('r16_s') AS k FROM r16_t) UNION ALL (SELECT NEXTVAL('r16_s') AS k FROM r16_t) ORDER BY k COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 2,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "unknown_collation_fallback_single_eval",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE unknown_coll",
			wantNextval: 1,
		},
		{
			name:        "bare_having_alias_collate_0900",
			sql:         "SELECT CASE WHEN NEXTVAL('r16_s') > 9 THEN '1' ELSE '0' END AS k FROM r16_t HAVING k COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
		},
		{
			name:        "bare_having_alias_chained_collate",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t HAVING (k COLLATE utf8mb4_unicode_ci) COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
		},
		{
			name:        "independent_order_by_nextval_not_merged",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY NEXTVAL('r16_s') COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 2,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "mixed_alias_and_independent_nextval",
			sql:         "SELECT NEXTVAL('r16_s') AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci, NEXTVAL('r16_s') COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 2,
			wantKey:     "_uca0900_ai_ci_key",
		},
		{
			name:        "qualified_base_column_not_aliased",
			sql:         "SELECT NEXTVAL('r16_s') AS id FROM r16_t ORDER BY r16_t.id COLLATE utf8mb4_0900_ai_ci",
			wantNextval: 1,
			wantKey:     "_uca0900_ai_ci_key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, err, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			gotNextval := countReachablePlanFuncOccurrences(p, "nextval")
			require.Equal(t, tc.wantNextval, gotNextval, "got nextval=%d, want %d for %s", gotNextval, tc.wantNextval, tc.sql)
			if tc.wantKey != "" {
				require.GreaterOrEqual(t, countReachablePlanFuncOccurrences(p, tc.wantKey), 1, "expected %s in plan for %s", tc.wantKey, tc.sql)
			}
		})
	}

	// Non-sequence alias types, GROUP_CONCAT reuse, ROLLUP/DISTINCT remapping, and NULL alias.
	t.Run("enum_varbinary_null_group_concat_and_rollup", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			sql     string
			wantKey string
		}{
			{
				name:    "enum_root_display_0900",
				sql:     "SELECT e AS k FROM r16_enum ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantKey: "_uca0900_ai_ci_key",
			},
			{
				name: "enum_root_display_bin",
				sql:  "SELECT e AS k FROM r16_enum ORDER BY k COLLATE utf8mb4_bin",
			},
			{
				name:    "enum_subquery_display_0900",
				sql:     "SELECT * FROM (SELECT e AS k FROM r16_enum ORDER BY k COLLATE utf8mb4_0900_ai_ci LIMIT 10) sub",
				wantKey: "_uca0900_ai_ci_key",
			},
			{
				name:    "varbinary_utf8_cast_0900",
				sql:     "SELECT b AS k FROM r16_bin ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantKey: "_uca0900_ai_ci_key",
			},
			{
				name: "null_alias_0900",
				sql:  "SELECT NULL AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci",
			},
			{
				name:    "distinct_rollup_alias_0900",
				sql:     "SELECT DISTINCT c AS k FROM r16_t GROUP BY c WITH ROLLUP ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantKey: "_uca0900_ai_ci_key",
			},
			{
				name:    "rollup_bind_visible_alias_0900",
				sql:     "SELECT id AS k, id COLLATE utf8mb4_0900_ai_ci FROM r16_t GROUP BY id WITH ROLLUP ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantKey: "_uca0900_ai_ci_key",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				if tc.wantKey != "" {
					require.GreaterOrEqual(t, countPlanFuncOccurrences(p, tc.wantKey), 1, tc.sql)
				}
			})
		}

		// GROUP_CONCAT alias reused once without duplicate aggregate.
		gcSQL := "SELECT GROUP_CONCAT(id ORDER BY id) AS gc FROM r16_t ORDER BY gc COLLATE utf8mb4_0900_ai_ci"
		p, err := buildSingleStmt(mock, t, gcSQL)
		require.NoError(t, err, gcSQL)
		assertNoPlannerOnlyCollationInPlan(t, p)
		require.Equal(t, 1, countPlanFuncOccurrences(p, "group_concat"), gcSQL)
		require.GreaterOrEqual(t, countPlanFuncOccurrences(p, "_uca0900_ai_ci_key"), 1, gcSQL)
	})

	// Ambiguity, DISTINCT visibility, and aggregate-HAVING negative controls.
	for _, tc := range []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "duplicate_alias_ambiguous",
			sql:     "SELECT 1 AS k, 2 AS k FROM r16_t ORDER BY k COLLATE utf8mb4_0900_ai_ci",
			wantErr: "ambiguous",
		},
		{
			name:    "base_column_and_alias_ambiguous",
			sql:     "SELECT id, NEXTVAL('r16_s') AS id FROM r16_t ORDER BY id COLLATE utf8mb4_0900_ai_ci",
			wantErr: "ambiguous",
		},
		{
			name:    "distinct_unselected_column_rejected",
			sql:     "SELECT DISTINCT id FROM r16_t ORDER BY c COLLATE utf8mb4_0900_ai_ci",
			wantErr: "select list",
		},
		{
			name:    "having_collate_alias_with_aggregate_rejected",
			sql:     "SELECT COUNT(*) AS cnt, id AS k FROM r16_t HAVING k COLLATE utf8mb4_0900_ai_ci",
			wantErr: "GROUP BY",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildSingleStmt(mock, t, tc.sql)
			require.Error(t, err, tc.sql)
			require.Contains(t, err.Error(), tc.wantErr, tc.sql)
		})
	}
}

func TestCollationU0000R17NativeOrderAndDistinctShadowing(t *testing.T) {
	mock := NewMockOptimizer(false)
	register := func(name, ddl string, tblID uint64) {
		t.Helper()
		pDDL, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := pDDL.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}
	register("r17_t", "CREATE TABLE r17_t (id INT, c VARCHAR(16))", 9450)
	register("r17_col_bin", "CREATE TABLE r17_col_bin (c VARCHAR(16) COLLATE utf8mb4_bin)", 9451)
	register("r17_enum", "CREATE TABLE r17_enum (e ENUM('Z','a'))", 9452)
	register("r17_shadow", "CREATE TABLE r17_shadow (k VARCHAR(16), v VARCHAR(16))", 9453)

	// findSortKeyProducer resolves the expression producing the first SORT key.
	// Depending on whether the optimizer folds the post-projection into SORT,
	// OrderBy[0].Expr is either the executable expression directly or a ColRef
	// into the child node's ProjectList.
	findSortKeyProducer := func(t *testing.T, p *planpb.Plan) (*planpb.Node, *planpb.Expr, *planpb.Expr) {
		t.Helper()
		q := p.GetQuery()
		require.NotNil(t, q)
		root := q.Nodes[q.Steps[len(q.Steps)-1]]
		for _, node := range q.Nodes {
			if node.NodeType != planpb.Node_SORT || len(node.OrderBy) == 0 || len(node.Children) == 0 {
				continue
			}
			orderExpr := node.OrderBy[0].Expr
			child := q.Nodes[node.Children[0]]
			if col := orderExpr.GetCol(); col != nil {
				if int(col.ColPos) < len(child.ProjectList) {
					return root, orderExpr, child.ProjectList[col.ColPos]
				}
				return root, orderExpr, orderExpr
			}
			return root, orderExpr, orderExpr
		}
		t.Fatalf("no SORT node found in plan")
		return nil, nil, nil
	}

	// R16-H1: explicit native consumer COLLATE on string projections must emit an
	// executable T_text cast with the consumer's target Charset in a post-PROJECT
	// node while preserving the visible output column's producer type and single
	// NEXTVAL evaluation.
	t.Run("R16_H1_native_consumer_cast_key", func(t *testing.T) {
		for _, tc := range []struct {
			name               string
			sql                string
			wantTargetCharset  uint32
			wantVisibleCharset uint32
			wantNextval        int
		}{
			{
				name:               "exact_bin_to_general_ci_with_nextval",
				sql:                "SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k, NEXTVAL('r17_s') AS n FROM r17_t ORDER BY k COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: uint32(types.CharsetUTF8MB4Bin),
				wantNextval:        1,
			},
			{
				name:               "reverse_general_ci_to_bin_with_limit",
				sql:                "SELECT CONCAT(c, '') COLLATE utf8mb4_general_ci AS k, NEXTVAL('r17_s') AS n FROM r17_t ORDER BY k COLLATE utf8mb4_bin LIMIT 1",
				wantTargetCharset:  uint32(types.CharsetUTF8MB4Bin),
				wantVisibleCharset: uint32(types.CharsetUTF8),
				wantNextval:        1,
			},
			{
				name:               "utf8mb4_bin_to_binary_no_pad",
				sql:                "SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r17_t ORDER BY k COLLATE binary",
				wantTargetCharset:  uint32(types.CharsetBinary),
				wantVisibleCharset: uint32(types.CharsetUTF8MB4Bin),
				wantNextval:        0,
			},
			{
				name:               "uca0900_to_general_ci",
				sql:                "SELECT CONCAT(c, '') COLLATE utf8mb4_0900_ai_ci AS k FROM r17_t ORDER BY k COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: 0,
				wantNextval:        0,
			},
			{
				name:               "unicode_ci_to_bin",
				sql:                "SELECT CONCAT(c, '') COLLATE utf8mb4_unicode_ci AS k FROM r17_t ORDER BY k COLLATE utf8mb4_bin",
				wantTargetCharset:  uint32(types.CharsetUTF8MB4Bin),
				wantVisibleCharset: uint32(types.CharsetUTF8),
				wantNextval:        0,
			},
			{
				name:               "chained_outer_general_ci",
				sql:                "SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r17_t ORDER BY ((k) COLLATE utf8mb4_bin) COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: uint32(types.CharsetUTF8MB4Bin),
				wantNextval:        0,
			},
			{
				name:               "volatile_string_producer_single_eval",
				sql:                "SELECT CONCAT(CASE WHEN NEXTVAL('r17_s') > 9 THEN 'a' ELSE 'Z' END, '') COLLATE utf8mb4_bin AS k FROM r17_t ORDER BY k COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: uint32(types.CharsetUTF8MB4Bin),
				wantNextval:        1,
			},
			{
				name:               "distinct_bin_to_general_ci",
				sql:                "SELECT DISTINCT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r17_t ORDER BY k COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: uint32(types.CharsetUTF8MB4Bin),
				wantNextval:        0,
			},
			{
				name:               "union_all_bin_to_general_ci",
				sql:                "(SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r17_t) UNION ALL (SELECT CONCAT(c, '') COLLATE utf8mb4_bin AS k FROM r17_t) ORDER BY k COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: uint32(types.CharsetUTF8MB4Bin),
				wantNextval:        0,
			},
			{
				name:               "base_bin_column_to_general_ci",
				sql:                "SELECT c AS k FROM r17_col_bin ORDER BY k COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: 0,
				wantNextval:        0,
			},
			{
				name:               "enum_display_to_general_ci",
				sql:                "SELECT e AS k FROM r17_enum ORDER BY k COLLATE utf8mb4_general_ci",
				wantTargetCharset:  uint32(types.CharsetUTF8),
				wantVisibleCharset: uint32(types.CharsetUTF8MB4Bin),
				wantNextval:        0,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				require.Equal(t, tc.wantNextval, countReachablePlanFuncOccurrences(p, "nextval"), tc.sql)

				child, orderExpr, keyProducer := findSortKeyProducer(t, p)
				require.Equal(t, tc.wantTargetCharset, orderExpr.Typ.EnumEncoding,
					"SORT key charset mismatch: got %d, want %d for %s", orderExpr.Typ.EnumEncoding, tc.wantTargetCharset, tc.sql)
				fn := keyProducer.GetF()
				require.NotNil(t, fn, "expected executable CAST producer for native sort key in %s, got %v", tc.sql, keyProducer)
				require.Equal(t, "cast", fn.Func.GetObjName(), tc.sql)
				require.Equal(t, int32(types.T_text), keyProducer.Typ.Id, tc.sql)
				require.Equal(t, tc.wantTargetCharset, keyProducer.Typ.EnumEncoding, tc.sql)
				require.Equal(t, tc.wantVisibleCharset, child.ProjectList[0].Typ.EnumEncoding,
					"visible output column charset must stay at producer charset %d, got %d for %s",
					tc.wantVisibleCharset, child.ProjectList[0].Typ.EnumEncoding, tc.sql)
			})
		}
	})

	// R16-H2: under SELECT DISTINCT, wrapped COLLATE expressions must resolve
	// nested identifiers source-first via distinctOrderBinder, while keeping
	// bare root aliases alias-first and non-shadowed DISTINCT aliases single-eval.
	t.Run("R16_H2_distinct_source_shadowing", func(t *testing.T) {
		sortSourceColPos := func(t *testing.T, p *planpb.Plan) int32 {
			t.Helper()
			_, orderExpr, keyProducer := findSortKeyProducer(t, p)
			if fn := keyProducer.GetF(); fn != nil {
				require.NotEmpty(t, fn.Args)
				arg := fn.Args[0]
				if innerFn := arg.GetF(); innerFn != nil && innerFn.Func.GetObjName() == "cast" && len(innerFn.Args) > 0 {
					arg = innerFn.Args[0]
				}
				col := arg.GetCol()
				require.NotNil(t, col, "expected ColRef inside sort key, got %v", arg)
				return col.ColPos
			}
			col := orderExpr.GetCol()
			require.NotNil(t, col, "expected ColRef or function sort key, got %v", orderExpr)
			return col.ColPos
		}

		for _, tc := range []struct {
			name        string
			sql         string
			wantSlot    int32
			wantKeyFunc string
		}{
			{
				name:        "exact_distinct_shadow_binds_source_k_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:        "paren_distinct_shadow_binds_source_k_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY (k COLLATE utf8mb4_0900_ai_ci)",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:        "chained_distinct_shadow_binds_source_k_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY ((k) COLLATE utf8mb4_general_ci) COLLATE utf8mb4_bin",
				wantSlot:    1,
				wantKeyFunc: "cast",
			},
			{
				name:        "qualified_distinct_shadow_control_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY r17_shadow.k COLLATE utf8mb4_0900_ai_ci",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:     "bare_uncollated_distinct_alias_stays_slot0",
				sql:      "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY k",
				wantSlot: 0,
			},
			{
				name:        "unaliased_source_and_alias_resolves_source_slot0",
				sql:         "SELECT DISTINCT k, v AS k FROM r17_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantSlot:    0,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:        "distinct_rollup_shadow_binds_source_k_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow GROUP BY v, r17_shadow.k WITH ROLLUP ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:        "exact_distinct_shadow_as_cs_binds_source_k_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY k COLLATE utf8mb4_0900_as_cs",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:        "paren_distinct_shadow_as_cs_binds_source_k_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY (k COLLATE utf8mb4_0900_as_cs)",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:        "qualified_distinct_shadow_as_cs_control_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow ORDER BY r17_shadow.k COLLATE utf8mb4_0900_as_cs",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
			{
				name:        "distinct_rollup_shadow_as_cs_binds_source_k_slot1",
				sql:         "SELECT DISTINCT v AS k, r17_shadow.k AS source_k FROM r17_shadow GROUP BY v, r17_shadow.k WITH ROLLUP ORDER BY k COLLATE utf8mb4_0900_as_cs",
				wantSlot:    1,
				wantKeyFunc: "_uca0900_ai_ci_key",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				gotSlot := sortSourceColPos(t, p)
				require.Equal(t, tc.wantSlot, gotSlot, "got sort source slot=%d, want %d for %s", gotSlot, tc.wantSlot, tc.sql)
				if tc.wantKeyFunc != "" {
					_, _, keyProducer := findSortKeyProducer(t, p)
					require.NotNil(t, keyProducer.GetF(), tc.sql)
					require.Equal(t, tc.wantKeyFunc, keyProducer.GetF().Func.GetObjName(), tc.sql)
				}
			})
		}

		// Non-shadowed DISTINCT volatile alias keeps single NEXTVAL evaluation.
		okSQL := "SELECT DISTINCT NEXTVAL('r17_s') AS k FROM r17_t ORDER BY k COLLATE utf8mb4_0900_ai_ci"
		p, err := buildSingleStmt(mock, t, okSQL)
		require.NoError(t, err, okSQL)
		assertNoPlannerOnlyCollationInPlan(t, p)
		require.Equal(t, 1, countReachablePlanFuncOccurrences(p, "nextval"), okSQL)

		// Negative controls: unprojected shadowed source column & duplicate non-source aliases.
		for _, tc := range []struct {
			name    string
			sql     string
			wantErr string
		}{
			{
				name:    "distinct_unprojected_shadow_nextval_rejected",
				sql:     "SELECT DISTINCT NEXTVAL('r17_s') AS k FROM r17_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantErr: "select list",
			},
			{
				name:    "distinct_unprojected_shadow_col_rejected",
				sql:     "SELECT DISTINCT v AS k FROM r17_shadow ORDER BY k COLLATE utf8mb4_0900_ai_ci",
				wantErr: "select list",
			},
			{
				name:    "distinct_duplicate_non_source_alias_ambiguous",
				sql:     "SELECT DISTINCT 1 AS x, 2 AS x FROM r17_t ORDER BY x COLLATE utf8mb4_0900_ai_ci",
				wantErr: "ambiguous",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := buildSingleStmt(mock, t, tc.sql)
				require.Error(t, err, tc.sql)
				require.Contains(t, err.Error(), tc.wantErr, tc.sql)
			})
		}
	})
}

func TestCollationU0000R18DeferredPaginationCollatedOrder(t *testing.T) {
	mock := NewMockOptimizer(false)
	register := func(name, ddl string, tblID uint64) {
		t.Helper()
		pDDL, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := pDDL.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}
	register("r18_page_outer", "CREATE TABLE r18_page_outer (id INT PRIMARY KEY, grp INT, c VARCHAR(16) COLLATE utf8mb4_bin, b VARBINARY(16))", 9460)
	register("r18_page_inner", "CREATE TABLE r18_page_inner (id INT PRIMARY KEY, v BIGINT, txt VARCHAR(16))", 9461)

	const fallibleScalar = "(SELECT i.v+i.v FROM r18_page_inner i WHERE i.id=o.id UNION SELECT i.v+i.v FROM r18_page_inner i WHERE i.id=o.id)"
	const totalScalar = "(SELECT i.v FROM r18_page_inner i WHERE i.id=o.id UNION SELECT i.v FROM r18_page_inner i WHERE i.id=o.id)"

	// Bare control must keep safe pre-projection pagination on both C4 and C5.
	t.Run("bare_control_pk_then_k", func(t *testing.T) {
		sql := "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k LIMIT 1"
		p, err := buildSingleStmt(mock, t, sql)
		require.NoError(t, err, sql)
		assertNoPlannerOnlyCollationInPlan(t, p)
	})

	// Positive cases: total collated sort keys over direct character columns must
	// keep safe pre-projection pagination instead of raising correlated-set NYI.
	for _, tc := range []struct {
		name        string
		sql         string
		wantKeyFunc string
	}{
		{
			name:        "exact_r17_m1_pk_then_bin",
			sql:         "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_bin LIMIT 1",
			wantKeyFunc: "cast",
		},
		{
			name:        "pk_then_general_ci",
			sql:         "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
			wantKeyFunc: "cast",
		},
		{
			name:        "pk_then_binary_from_binary_collated_col",
			sql:         "SELECT o.id AS pk, o.c COLLATE binary AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE binary LIMIT 1",
			wantKeyFunc: "cast",
		},
		{
			name:        "pk_then_uca0900",
			sql:         "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
			wantKeyFunc: "_uca0900_ai_ci_key",
		},
		{
			name:        "pk_then_unicode_ci",
			sql:         "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_unicode_ci LIMIT 1",
			wantKeyFunc: "_unicode_ci_order_key",
		},
		{
			name:        "pk_then_unselected_source_col_collate",
			sql:         "SELECT o.id AS pk, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, o.c COLLATE utf8mb4_general_ci LIMIT 1",
			wantKeyFunc: "cast",
		},
		{
			name:        "pk_then_bin_offset_1",
			sql:         "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_bin LIMIT 1 OFFSET 1",
			wantKeyFunc: "cast",
		},
		{
			name:        "leading_general_ci_with_total_scalar",
			sql:         "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM r18_page_outer o ORDER BY k COLLATE utf8mb4_general_ci LIMIT 1",
			wantKeyFunc: "cast",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, err, "R17-M1: %s", tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)

			// Verify pre-pagination SORT with LIMIT exists on the driving child
			// beneath the scalar JOIN and the collated sort key function is
			// materialized on that pre-pagination SORT.
			q := p.GetQuery()
			require.NotNil(t, q)
			drivingSort := findDrivingSortBelowScalarJoin(q)
			require.NotNil(t, drivingSort, "expected pre-pagination SORT+LIMIT on driving child of scalar JOIN for %s", tc.sql)
			require.True(t, orderByContainsPlanFunc(drivingSort, tc.wantKeyFunc),
				"expected %s sort key on driving pre-pagination SORT for %s", tc.wantKeyFunc, tc.sql)
		})
	}

	// Negative controls: unsafe or non-source derived sort keys MUST keep
	// canDeferCorrelatedSetProjection fail-closed (preserving #36155 NYI guard).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "order_by_deferred_scalar_blocks_sibling_deferral",
			sql:  "SELECT o.id AS pk, (SELECT i.txt FROM r18_page_inner i WHERE i.id=o.id UNION SELECT i.txt FROM r18_page_inner i WHERE i.id=o.id) AS s1, " + fallibleScalar + " AS s2 FROM r18_page_outer o ORDER BY s1 COLLATE utf8mb4_general_ci LIMIT 1",
		},
		{
			name: "order_by_computed_concat_alias",
			sql:  "SELECT o.id AS pk, CONCAT(o.c, '') AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
		},
		{
			name: "order_by_varbinary_utf8_validating_cast",
			sql:  "SELECT o.id AS pk, o.b AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
		},
		{
			name: "order_by_varbinary_uca0900_validating_cast",
			sql:  "SELECT o.id AS pk, o.b AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
		},
		{
			name: "order_by_binary_collated_col_to_general_ci",
			sql:  "SELECT o.id AS pk, o.c COLLATE binary AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
		},
		{
			name: "order_by_volatile_nextval_alias",
			sql:  "SELECT o.id AS pk, NEXTVAL('r18_s') AS k, " + fallibleScalar + " AS s FROM r18_page_outer o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildSingleStmt(mock, t, tc.sql)
			require.Error(t, err, tc.sql)
			require.Contains(t, err.Error(), "correlated set", tc.sql)
		})
	}
}

func findDrivingSortBelowScalarJoin(q *planpb.Query) *planpb.Node {
	if q == nil || len(q.Steps) == 0 {
		return nil
	}
	visited := make(map[int32]bool)
	var findDriving func(id int32, belowScalarJoin bool) *planpb.Node
	findDriving = func(id int32, belowScalarJoin bool) *planpb.Node {
		if id < 0 || int(id) >= len(q.Nodes) || visited[id] {
			return nil
		}
		visited[id] = true
		node := q.Nodes[id]
		if node == nil {
			return nil
		}
		if belowScalarJoin {
			if node.NodeType == planpb.Node_SORT && (node.Limit != nil || node.Offset != nil) {
				return node
			}
			for _, child := range node.Children {
				if found := findDriving(child, true); found != nil {
					return found
				}
			}
			return nil
		}
		if node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_SINGLE && len(node.Children) == 2 {
			drivingChild := node.Children[0]
			if node.IsRightJoin {
				drivingChild = node.Children[1]
			}
			return findDriving(drivingChild, true)
		}
		for _, child := range node.Children {
			if found := findDriving(child, false); found != nil {
				return found
			}
		}
		return nil
	}
	return findDriving(q.Steps[len(q.Steps)-1], false)
}

func exprContainsPlanFunc(expr *planpb.Expr, funcName string) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func != nil && fn.Func.ObjName == funcName {
		return true
	}
	for _, arg := range fn.Args {
		if exprContainsPlanFunc(arg, funcName) {
			return true
		}
	}
	return false
}

func orderByContainsPlanFunc(sortNode *planpb.Node, funcName string) bool {
	if sortNode == nil {
		return false
	}
	for _, ob := range sortNode.OrderBy {
		if exprContainsPlanFunc(ob.GetExpr(), funcName) {
			return true
		}
	}
	return false
}

func orderByHasUCAWrappedCharCast(sortNode *planpb.Node, ucaFuncName string) bool {
	if sortNode == nil {
		return false
	}
	for _, ob := range sortNode.OrderBy {
		fn := ob.GetExpr().GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != ucaFuncName || len(fn.Args) != 1 {
			continue
		}
		castFn := fn.Args[0].GetF()
		if castFn != nil && castFn.Func != nil && castFn.Func.ObjName == "cast" &&
			len(castFn.Args) == 2 && castFn.Args[0].GetCol() != nil &&
			types.T(castFn.Args[0].Typ.Id) == types.T_char &&
			castFn.Args[1].GetT() != nil && types.T(castFn.Args[1].Typ.Id) == types.T_varchar {
			return true
		}
	}
	return false
}

func TestCollationU0000R19CharUCAAndDerivedBinaryPagination(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	register := func(name, ddl string, tblID uint64) {
		pDDL, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err)
		td := pDDL.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}
	register("r19_page_char", "CREATE TABLE r19_page_char (id INT PRIMARY KEY, grp INT, c CHAR(16) COLLATE utf8mb4_bin, txt TEXT COLLATE utf8mb4_bin, v VARCHAR(16) COLLATE utf8mb4_bin, b VARBINARY(16))", 9470)
	register("r19_page_inner", "CREATE TABLE r19_page_inner (id INT PRIMARY KEY, v BIGINT)", 9471)

	const fallibleScalar = "(SELECT i.v+i.v FROM r19_page_inner i WHERE i.id=o.id UNION SELECT i.v+i.v FROM r19_page_inner i WHERE i.id=o.id)"
	const totalScalar = "(SELECT i.v FROM r19_page_inner i WHERE i.id=o.id UNION SELECT i.v FROM r19_page_inner i WHERE i.id=o.id)"

	// R18-M1: CHAR(16) under both unary UCA order keys wraps the source column in
	// a lossless implicit cast to VARCHAR(65535); preserve that wrapper and keep
	// safe pre-pagination on the driving side of the scalar JOIN.
	t.Run("R18_M1_char_uca_positive", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			sql            string
			wantKeyFunc    string
			expectCharCast bool
		}{
			{
				name:           "exact_r18_m1_char_uca0900",
				sql:            "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
				wantKeyFunc:    "_uca0900_ai_ci_key",
				expectCharCast: true,
			},
			{
				name:           "char_unicode_ci",
				sql:            "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_unicode_ci LIMIT 1",
				wantKeyFunc:    "_unicode_ci_order_key",
				expectCharCast: true,
			},
			{
				name:           "char_unselected_uca0900",
				sql:            "SELECT o.id AS pk, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, o.c COLLATE utf8mb4_0900_ai_ci LIMIT 1",
				wantKeyFunc:    "_uca0900_ai_ci_key",
				expectCharCast: true,
			},
			{
				name:           "char_unselected_unicode_ci",
				sql:            "SELECT o.id AS pk, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, o.c COLLATE utf8mb4_unicode_ci LIMIT 1",
				wantKeyFunc:    "_unicode_ci_order_key",
				expectCharCast: true,
			},
			{
				name:           "char_uca0900_offset_1",
				sql:            "SELECT o.id AS pk, o.c AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1 OFFSET 1",
				wantKeyFunc:    "_uca0900_ai_ci_key",
				expectCharCast: true,
			},
			{
				name:           "char_derived_forwarded_uca0900",
				sql:            "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, c FROM r19_page_char) AS o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
				wantKeyFunc:    "_uca0900_ai_ci_key",
				expectCharCast: true,
			},
			{
				name:        "text_native_general_ci",
				sql:         "SELECT o.id AS pk, o.txt AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_general_ci LIMIT 1",
				wantKeyFunc: "cast",
			},
			{
				name:        "text_native_bin",
				sql:         "SELECT o.id AS pk, o.txt AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_bin LIMIT 1",
				wantKeyFunc: "cast",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				drivingSort := findDrivingSortBelowScalarJoin(p.GetQuery())
				require.NotNil(t, drivingSort, "expected pre-pagination SORT+LIMIT below scalar JOIN for %s", tc.sql)
				require.True(t, orderByContainsPlanFunc(drivingSort, tc.wantKeyFunc),
					"expected %s on driving pre-pagination SORT for %s", tc.wantKeyFunc, tc.sql)
				if tc.expectCharCast {
					require.True(t, orderByHasUCAWrappedCharCast(drivingSort, tc.wantKeyFunc),
						"expected preserved CHAR->VARCHAR cast inside %s on driving SORT for %s", tc.wantKeyFunc, tc.sql)
				}
			})
		}
	})

	// Native TEXT UCA keys can be lifted for proven character sources.
	// A binary source still requires validation and must fail closed.
	t.Run("R18_M1_text_uca_native_and_binary_guarded", func(t *testing.T) {
		for _, tc := range []struct {
			name, sql, key string
		}{
			{
				name: "text_uca0900_native",
				sql:  "SELECT o.id AS pk, o.txt AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1",
				key:  "_uca0900_ai_ci_key",
			},
			{
				name: "text_unicode_ci_native",
				sql:  "SELECT o.id AS pk, o.txt AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_unicode_ci LIMIT 1",
				key:  "_unicode_ci_order_key",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				drivingSort := findDrivingSortBelowScalarJoin(p.GetQuery())
				require.NotNil(t, drivingSort, tc.sql)
				found := false
				for _, ob := range drivingSort.OrderBy {
					fn := ob.GetExpr().GetF()
					if fn != nil && fn.Func != nil && fn.Func.ObjName == tc.key {
						require.Len(t, fn.Args, 1)
						require.Equal(t, types.T_text, types.T(fn.Args[0].Typ.Id))
						require.NotNil(t, fn.Args[0].GetCol())
						found = true
					}
				}
				require.True(t, found, tc.sql)
			})
		}
		t.Run("varbinary_uca0900_fail_closed", func(t *testing.T) {
			q := "SELECT o.id AS pk, o.b AS k, " + fallibleScalar + " AS s FROM r19_page_char o ORDER BY pk, k COLLATE utf8mb4_0900_ai_ci LIMIT 1"
			_, err := buildSingleStmt(mock, t, q)
			require.ErrorContains(t, err, "correlated set", q)
		})
	})

	// R18-M2: A derived binary literal (0xff -> T_varchar with Literal.IsBin=true)
	// MUST NOT lift a UTF-8-validating native cast into the driving pre-page SORT
	// below the scalar JOIN; contrast against a forwarded real VARCHAR scan,
	// typed VARBINARY, and a non-validating COLLATE binary target.
	t.Run("R18_M2_derived_binary_provenance", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			sql         string
			wantLifted  bool
			wantKeyFunc string
		}{
			{
				name:       "exact_r18_m2_derived_0xff_general_ci_not_lifted",
				sql:        "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, 0xff AS c FROM r19_page_char) AS o ORDER BY k COLLATE utf8mb4_general_ci, pk LIMIT 1",
				wantLifted: false,
			},
			{
				name:       "derived_0xff_utf8mb4_bin_not_lifted",
				sql:        "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, 0xff AS c FROM r19_page_char) AS o ORDER BY k COLLATE utf8mb4_bin, pk LIMIT 1",
				wantLifted: false,
			},
			{
				name:       "nested_derived_0xff_general_ci_not_lifted",
				sql:        "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, c FROM (SELECT id, 0xff AS c FROM r19_page_char) AS inner_o) AS o ORDER BY k COLLATE utf8mb4_general_ci, pk LIMIT 1",
				wantLifted: false,
			},
			{
				name:       "derived_if_0xff_general_ci_not_lifted",
				sql:        "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, IF(id = 1, 'a', 0xff) AS c FROM r19_page_char) AS o ORDER BY k COLLATE utf8mb4_general_ci, pk LIMIT 1",
				wantLifted: false,
			},
			{
				name:       "derived_collate_binary_to_general_ci_not_lifted",
				sql:        "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, v COLLATE binary AS c FROM r19_page_char) AS o ORDER BY k COLLATE utf8mb4_general_ci, pk LIMIT 1",
				wantLifted: false,
			},
			{
				name:       "derived_varbinary_to_general_ci_not_lifted",
				sql:        "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, b AS c FROM r19_page_char) AS o ORDER BY k COLLATE utf8mb4_general_ci, pk LIMIT 1",
				wantLifted: false,
			},
			{
				name:       "derived_0xff_uca0900_not_lifted",
				sql:        "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, 0xff AS c FROM r19_page_char) AS o ORDER BY k COLLATE utf8mb4_0900_ai_ci, pk LIMIT 1",
				wantLifted: false,
			},
			{
				name:        "contrast_derived_real_varchar_scan_general_ci_lifted",
				sql:         "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, v AS c FROM r19_page_char) AS o ORDER BY k COLLATE utf8mb4_general_ci, pk LIMIT 1",
				wantLifted:  true,
				wantKeyFunc: "cast",
			},
			{
				name:        "contrast_derived_0xff_binary_target_lifted",
				sql:         "SELECT o.id AS pk, o.c AS k, " + totalScalar + " AS s FROM (SELECT id, 0xff AS c FROM r19_page_char) AS o ORDER BY k COLLATE binary, pk LIMIT 1",
				wantLifted:  true,
				wantKeyFunc: "cast",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				drivingSort := findDrivingSortBelowScalarJoin(p.GetQuery())
				if tc.wantLifted {
					require.NotNil(t, drivingSort, "expected pre-pagination SORT+LIMIT below scalar JOIN for %s", tc.sql)
					require.True(t, orderByContainsPlanFunc(drivingSort, tc.wantKeyFunc),
						"expected %s on driving pre-pagination SORT for %s", tc.wantKeyFunc, tc.sql)
				} else {
					require.Nil(t, drivingSort, "expected NO pre-pagination SORT below scalar JOIN for %s", tc.sql)
				}
			})
		}
	})

	// Local-vector IsBin=true oracle: runtime UTF-8 validation fires on a
	// T_varchar vector with IsBin=true for CharsetUTF8 and CharsetUTF8MB4Bin
	// targets, while CharsetBinary and IsBin=false text remain total.
	t.Run("R18_M2_local_vector_isbin_cast_validation", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		colExpr := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 16},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0}},
		}
		evalCast := func(input []byte, isBin bool, targetCharset uint32) ([]byte, error) {
			target := makeSimplePlan2Type(types.T_text)
			(stringCollation{identity: targetCharset, rank: 0}).apply(&target)
			castExpr, err := appendCastBeforeExpr(proc.Ctx, DeepCopyExpr(colExpr), target)
			require.NoError(t, err)
			exec, err := colexec.NewExpressionExecutor(proc, castExpr)
			require.NoError(t, err)
			defer exec.Free()

			vec := vector.NewVec(types.T_varchar.ToType())
			defer vec.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(vec, input, false, proc.Mp()))
			vec.SetIsBin(isBin)
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vec
			bat.SetRowCount(1)

			out, err := exec.Eval(proc, []*batch.Batch{bat}, nil)
			if err != nil {
				return nil, err
			}
			return append([]byte(nil), out.GetBytesAt(0)...), nil
		}

		_, err := evalCast([]byte{0xff}, true, uint32(types.CharsetUTF8))
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotConvertString), "expected ErrCannotConvertString (3854), got %v", err)

		_, err = evalCast([]byte{0xff}, true, uint32(types.CharsetUTF8MB4Bin))
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotConvertString), "expected ErrCannotConvertString (3854), got %v", err)

		gotBin, err := evalCast([]byte{0xff}, true, uint32(types.CharsetBinary))
		require.NoError(t, err)
		require.Equal(t, []byte{0xff}, gotBin)

		gotText, err := evalCast([]byte("abc"), false, uint32(types.CharsetUTF8))
		require.NoError(t, err)
		require.Equal(t, []byte("abc"), gotText)
	})
}

func TestR21Explicit0900ASCSAndLikeUTF8Aliases(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddlMix = "CREATE TABLE r21_mix (" +
		"id INT PRIMARY KEY, " +
		"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, " +
		"p VARCHAR(12) COLLATE utf8mb4_unicode_ci, " +
		"b VARCHAR(12) COLLATE utf8mb4_bin)"
	pMix, err := buildSingleStmt(mock, t, ddlMix)
	require.NoError(t, err)
	tdMix := pMix.GetDdl().GetCreateTable().TableDef
	tdMix.Createsql = ddlMix
	tdMix.TblId = 9211
	mock.ctxt.objects["r21_mix"] = &planpb.ObjectRef{Obj: 9211, SchemaName: "tpch", ObjName: "r21_mix"}
	mock.ctxt.tables["r21_mix"] = tdMix

	var planContainsFuncCall func(p *planpb.Plan, target string, minArgs int) bool
	planContainsFuncCall = func(p *planpb.Plan, target string, minArgs int) bool {
		found := false
		var walk func(*planpb.Expr)
		walk = func(e *planpb.Expr) {
			if e == nil || found {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func != nil && fn.Func.ObjName == target && len(fn.Args) >= minArgs {
					found = true
					return
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
			if list := e.GetList(); list != nil {
				for _, item := range list.List {
					walk(item)
				}
			}
		}
		if q := p.GetQuery(); q != nil {
			for _, node := range q.Nodes {
				for _, list := range [][]*planpb.Expr{node.ProjectList, node.FilterList, node.GroupBy, node.AggList, node.OnList} {
					for _, e := range list {
						walk(e)
					}
				}
				for _, ob := range node.OrderBy {
					walk(ob.GetExpr())
				}
			}
		}
		if dcl := p.GetDcl(); dcl != nil && dcl.GetPrepare() != nil && dcl.GetPrepare().GetPlan() != nil {
			if planContainsFuncCall(dcl.GetPrepare().GetPlan(), target, minArgs) {
				found = true
			}
		}
		return found
	}

	t.Run("R21_H1_explicit_0900_as_cs_comparison_like_group_distinct_order", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			sql      string
			wantFunc string
			minArgs  int
		}{
			{
				name:     "eq_explicit_as_cs_column",
				sql:      "SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) = 'a' ORDER BY id",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  2,
			},
			{
				name:     "lt_explicit_as_cs_column",
				sql:      "SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) < 'A' ORDER BY id",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  3,
			},
			{
				name:     "between_explicit_as_cs_column",
				sql:      "SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) BETWEEN 'a' AND 'A' ORDER BY id",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  4,
			},
			{
				name:     "like_subject_explicit_as_cs_over_224_255",
				sql:      "SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) LIKE p ORDER BY id",
				wantFunc: "_unicode_ci_like",
				minArgs:  4,
			},
			{
				name:     "like_pattern_explicit_as_cs_escape_over_224_255",
				sql:      "SELECT id FROM r21_mix WHERE v LIKE (p COLLATE utf8mb4_0900_as_cs) ESCAPE '!' ORDER BY id",
				wantFunc: "_unicode_ci_like",
				minArgs:  4,
			},
			{
				name:     "not_like_pattern_explicit_as_cs_escape",
				sql:      "SELECT id FROM r21_mix WHERE v NOT LIKE (p COLLATE utf8mb4_0900_as_cs) ESCAPE '!' ORDER BY id",
				wantFunc: "_unicode_ci_like",
				minArgs:  4,
			},
			{
				name:     "like_computed_subject_as_cs",
				sql:      "SELECT id FROM r21_mix WHERE (CONCAT(v, '') COLLATE utf8mb4_0900_as_cs) LIKE p ORDER BY id",
				wantFunc: "_unicode_ci_like",
				minArgs:  4,
			},
			{
				name:     "like_computed_pattern_as_cs",
				sql:      "SELECT id FROM r21_mix WHERE v LIKE (CONCAT(p, '') COLLATE utf8mb4_0900_as_cs) ORDER BY id",
				wantFunc: "_unicode_ci_like",
				minArgs:  4,
			},
			{
				name:     "prepare_like_param_as_cs",
				sql:      "PREPARE r21_ps FROM 'SELECT id FROM r21_mix WHERE v LIKE (? COLLATE utf8mb4_0900_as_cs) ORDER BY id'",
				wantFunc: "_unicode_ci_like",
				minArgs:  4,
			},
			{
				name:     "distinct_as_cs_key",
				sql:      "SELECT DISTINCT v COLLATE utf8mb4_0900_as_cs FROM r21_mix",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  2,
			},
			{
				name:     "group_by_as_cs_key",
				sql:      "SELECT COUNT(*) FROM r21_mix GROUP BY v COLLATE utf8mb4_0900_as_cs",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  2,
			},
			{
				name:     "group_by_alias_as_cs_key",
				sql:      "SELECT v COLLATE utf8mb4_0900_as_cs AS a, COUNT(*) FROM r21_mix GROUP BY a",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  2,
			},
			{
				name:     "group_by_derived_alias_as_cs_key",
				sql:      "SELECT COUNT(*) FROM (SELECT v AS a FROM r21_mix) t GROUP BY a COLLATE utf8mb4_0900_as_cs",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  2,
			},
			{
				name:     "order_by_as_cs_key",
				sql:      "SELECT id, v FROM r21_mix ORDER BY v COLLATE utf8mb4_0900_as_cs",
				wantFunc: "_uca0900_ai_ci_key",
				minArgs:  2,
			},
			{
				name:     "derived_as_cs_like",
				sql:      "SELECT id FROM (SELECT id, v COLLATE utf8mb4_0900_as_cs AS s FROM r21_mix) d WHERE s LIKE 'a'",
				wantFunc: "_unicode_ci_like",
				minArgs:  4,
			},
			{
				name:     "ctas_as_cs_sanitized",
				sql:      "CREATE TABLE r21_ctas AS SELECT v COLLATE utf8mb4_0900_as_cs AS c FROM r21_mix",
				wantFunc: "",
				minArgs:  0,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.sql)
				require.NoError(t, err, tc.sql)
				assertNoPlannerOnlyCollationInPlan(t, p)
				if tc.wantFunc != "" {
					require.True(t, planContainsFuncCall(p, tc.wantFunc, tc.minArgs),
						"expected %s (argc>=%d) in plan for %s", tc.wantFunc, tc.minArgs, tc.sql)
				}
			})
		}

		// Negative controls: implicit 255 vs 224 without override and genuine explicit conflicts still raise 1267.
		for _, badSQL := range []string{
			"SELECT id FROM r21_mix WHERE v LIKE p",
			"SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_ai_ci) LIKE (p COLLATE utf8mb4_0900_as_cs)",
			"SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_as_cs) LIKE (CONCAT(p, '') COLLATE utf8mb4_0900_ai_ci)",
			"SELECT id FROM r21_mix WHERE (v COLLATE utf8mb4_0900_ai_ci) = (p COLLATE utf8mb4_0900_as_cs)",
		} {
			_, err := buildSingleStmt(mock, t, badSQL)
			require.ErrorContains(t, err, "Illegal mix of collations", badSQL)
			var mix *moerr.Error
			require.ErrorAs(t, err, &mix, badSQL)
			require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode(), badSQL)
		}

		// Implicit 0900_ai_ci LIKE utf8mb4_bin preserves binary precedence (must NOT override to _uca0900_ai_ci_like).
		binLikePlan, err := buildSingleStmt(mock, t, "SELECT id FROM r21_mix WHERE v LIKE b")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, binLikePlan)
		require.False(t, planContainsFuncCall(binLikePlan, "_uca0900_ai_ci_like", 1),
			"implicit utf8mb4_0900_ai_ci LIKE utf8mb4_bin must keep binary like")

		// GROUP BY alias COLLATE utf8mb4_0900_as_cs must preserve the explicit
		// collation rather than binding the uncollated alias projection.
		_, groupErr := buildSingleStmt(mock, t, "SELECT v AS a, COUNT(*) FROM r21_mix GROUP BY a COLLATE utf8mb4_0900_as_cs")
		require.ErrorContains(t, groupErr, "must appear in the GROUP BY clause")
	})

	t.Run("R21_M1_like_utf8_utf8mb3_alias_equivalence", func(t *testing.T) {
		for _, okSQL := range []string{
			"SELECT (CONVERT('a' USING utf8) COLLATE utf8_unicode_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_unicode_ci)",
			"SELECT (CONVERT('a' USING utf8) COLLATE utf8mb3_unicode_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8_unicode_ci)",
			"SELECT (CONVERT('a' USING utf8) COLLATE utf8_general_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_general_ci)",
			"SELECT (CONVERT('a' USING utf8) COLLATE utf8mb3_general_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8_general_ci)",
			"SELECT (CONVERT('a' USING utf8) COLLATE utf8_bin) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_bin)",
			"SELECT (CONVERT('a' USING utf8) COLLATE utf8mb3_bin) LIKE (CONVERT('a' USING utf8) COLLATE utf8_bin)",
			"SELECT ('a' COLLATE utf8_unicode_ci) LIKE (('a') COLLATE utf8mb3_unicode_ci) ESCAPE '!'",
			"SELECT ('a' COLLATE utf8_bin) NOT LIKE ('A' COLLATE utf8mb3_bin)",
		} {
			p, err := buildSingleStmt(mock, t, okSQL)
			require.NoError(t, err, okSQL)
			assertNoPlannerOnlyCollationInPlan(t, p)
		}

		// Distinct charsets (utf8mb4 vs utf8mb3) and distinct collations (unicode_ci vs 0900_ai_ci) stay 1267.
		for _, badSQL := range []string{
			"SELECT (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_unicode_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8mb3_unicode_ci)",
			"SELECT (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_unicode_ci) LIKE (CONVERT('a' USING utf8) COLLATE utf8_unicode_ci)",
			"SELECT (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_unicode_ci) LIKE (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)",
			"SELECT (CONVERT('a' USING utf8) COLLATE utf8_unicode_ci) LIKE (CONVERT('a' USING utf8mb4) COLLATE utf8mb4_0900_ai_ci)",
		} {
			_, err := buildSingleStmt(mock, t, badSQL)
			require.ErrorContains(t, err, "Illegal mix of collations", badSQL)
			var mix *moerr.Error
			require.ErrorAs(t, err, &mix, badSQL)
			require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode(), badSQL)
		}
	})
}

func TestR22DualReviewClosures(t *testing.T) {
	registerDDL := func(t *testing.T, mock *MockOptimizer, tableName, ddl string, tblID uint64) *planpb.TableDef {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.DbId = 70
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[tableName] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: tableName}
		mock.ctxt.tables[tableName] = td
		return td
	}

	planContainsASCSKey := func(p *planpb.Plan) bool {
		found := false
		var walk func(*planpb.Expr)
		walk = func(e *planpb.Expr) {
			if e == nil || found {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func != nil && fn.Func.ObjName == "_uca0900_ai_ci_key" && len(fn.Args) == 2 {
					if lit := fn.Args[1].GetLit(); lit != nil && lit.GetBval() {
						found = true
						return
					}
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
			if list := e.GetList(); list != nil {
				for _, item := range list.List {
					walk(item)
				}
			}
		}
		if q := p.GetQuery(); q != nil {
			for _, node := range q.Nodes {
				for _, list := range [][]*planpb.Expr{node.ProjectList, node.FilterList, node.GroupBy, node.AggList, node.OnList} {
					for _, e := range list {
						walk(e)
					}
				}
				for _, ob := range node.OrderBy {
					walk(ob.GetExpr())
				}
			}
		}
		return found
	}

	planContainsNamedFunc := func(p *planpb.Plan, name string, exactArgs int) bool {
		found := false
		var walk func(*planpb.Expr)
		walk = func(e *planpb.Expr) {
			if e == nil || found {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func != nil && fn.Func.ObjName == name && (exactArgs <= 0 || len(fn.Args) == exactArgs) {
					found = true
					return
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
		}
		if q := p.GetQuery(); q != nil {
			for _, node := range q.Nodes {
				for _, list := range [][]*planpb.Expr{node.ProjectList, node.FilterList, node.GroupBy, node.AggList, node.OnList} {
					for _, e := range list {
						walk(e)
					}
				}
				for _, ob := range node.OrderBy {
					walk(ob.GetExpr())
				}
			}
		}
		return found
	}

	// Neon R22-H1: Query Publication rejects ExplicitCollation AST nodes and
	// never leaks planner-only UCA markers (224/255/278) into catalog definitions.
	t.Run("Neon_R22_H1_query_publication_collation_hygiene", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT v COLLATE utf8mb4_0900_as_cs FROM r22_pub",
			"SELECT 'a' COLLATE utf8mb4_0900_as_cs FROM r22_pub",
			"SELECT (v) COLLATE utf8mb4_0900_as_cs FROM r22_pub",
			"SELECT (CONCAT(v, '')) COLLATE utf8mb4_0900_as_cs FROM r22_pub",
			"SELECT v COLLATE utf8mb4_0900_ai_ci FROM r22_pub",
		} {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err, sql)
			sel := stmt.(*tree.Select).Select.(*tree.SelectClause)
			require.Equal(t, "COLLATE expression", firstQueryPublicationExprIssue(sel.Exprs[0].Expr, false), sql)
			stmt.Free()
		}

		mock := NewMockOptimizer(false)
		mock.ctxt.ctx = t.Context()
		mock.ctxt.dbs["tpch"] = true
		const ddlPub = "CREATE TABLE r22_pub (" +
			"id INT PRIMARY KEY, " +
			"c_ai VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, " +
			"c_as VARCHAR(16) COLLATE utf8mb4_0900_as_cs, " +
			"c_uni VARCHAR(16) COLLATE utf8mb4_unicode_ci)"
		td := registerDDL(t, mock, "r22_pub", ddlPub, 9221)
		qCtx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
		meta := &SubscriptionMeta{DbName: "tpch", SubName: "sub", Name: "r22_export", QueryDatabaseId: td.DbId}

		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT id, c_ai, c_as, c_uni FROM r22_pub", 1)
		require.NoError(t, err)
		defer stmt.Free()

		def, err := BuildQueryPublicationDefinition(qCtx, stmt.(*tree.Select), meta, 1, "", 4)
		require.NoError(t, err)
		raw, err := pubsub.EncodeNewQueryPublication(def)
		require.NoError(t, err)
		decoded, err := pubsub.DecodeQueryPublication(string(raw))
		require.NoError(t, err)

		require.Len(t, decoded.Columns, 4)
		for _, col := range decoded.Columns {
			require.LessOrEqual(t, col.Charset, uint32(types.CharsetUTF8), "output col %s leaked charset %d", col.Name, col.Charset)
			require.LessOrEqual(t, col.Type.EnumEncoding, uint32(types.CharsetUTF8), "output col %s leaked EnumEncoding %d", col.Name, col.Type.EnumEncoding)
		}
		require.Len(t, decoded.Sources, 1)
		colByName := make(map[string]*planpb.ColDef, len(td.Cols))
		for _, c := range td.Cols {
			colByName[c.Name] = c
		}
		for _, sc := range decoded.Sources[0].Columns {
			require.LessOrEqual(t, sc.Charset, uint32(types.CharsetUTF8), "source col %s leaked charset %d", sc.Name, sc.Charset)
			require.LessOrEqual(t, sc.Type.EnumEncoding, uint32(types.CharsetUTF8), "source col %s leaked EnumEncoding %d", sc.Name, sc.Type.EnumEncoding)
			require.True(t, sc.MatchesSourceColumn(colByName[sc.Name]), "source col %s failed MatchesSourceColumn", sc.Name)
		}
	})

	// Astra R22-H1: Unaliased computed SELECT projections preserve ParenExpr.ExplicitCollation.
	t.Run("Astra_R22_H1_unaliased_computed_as_cs_projection", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerDDL(t, mock, "r22_proj",
			"CREATE TABLE r22_proj (id INT PRIMARY KEY, v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, u VARCHAR(12) COLLATE utf8mb4_unicode_ci)",
			9222)
		for _, sql := range []string{
			"SELECT DISTINCT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj",
			"SELECT DISTINCT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs AS s FROM r22_proj",
			"SELECT DISTINCT ((CONCAT(v, '') COLLATE utf8mb4_0900_as_cs)) FROM r22_proj",
			"SELECT DISTINCT CONCAT(u, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj",
			"(SELECT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj) UNION (SELECT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj)",
			"SELECT s FROM (SELECT CONCAT(v, '') COLLATE utf8mb4_0900_as_cs FROM r22_proj) d(s) WHERE s = 'a'",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.True(t, planContainsASCSKey(p), "expected _uca0900_ai_ci_key(x, true) in %s", sql)
		}
	})

	// Neon R22-H2: Bare-name matching and ParenExpr preservation respect ExplicitCollation.
	t.Run("Neon_R22_H2_bare_name_and_paren_collation_preservation", func(t *testing.T) {
		mock := newMySQLSpecialOrderMock()
		registerDDL(t, mock, "r22_order",
			"CREATE TABLE r22_order (id INT PRIMARY KEY, k VARCHAR(12) COLLATE utf8mb4_bin, v VARCHAR(12) COLLATE utf8mb4_bin, s SET('a', 'A', 'b'))",
			9223)

		// SELECT k COLLATE utf8mb4_0900_as_cs, id ORDER BY k must sort by base bin column k, not slot 0's AS_CS key.
		pOrd, err := buildSingleStmt(mock, t, "SELECT k COLLATE utf8mb4_0900_as_cs, id FROM r22_order ORDER BY k")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pOrd)
		require.False(t, planContainsASCSKey(pOrd), "ORDER BY bare k must not inherit slot 0 AS_CS key")

		// No false ambiguity when unaliased projection has explicit COLLATE alongside an alias or bare column k.
		sortSourceColName := func(p *planpb.Plan) string {
			qry := p.GetQuery()
			require.NotNil(t, qry)
			for _, n := range qry.Nodes {
				if n.NodeType != planpb.Node_SORT || len(n.OrderBy) == 0 {
					continue
				}
				expr := n.OrderBy[0].Expr
				for range 8 {
					col := expr.GetCol()
					require.NotNil(t, col, "expected SORT key ColRef, got %v", expr)
					if col.Name != "" {
						return strings.ToLower(col.Name)
					}
					var next *planpb.Expr
					for _, src := range qry.Nodes {
						if len(src.BindingTags) > 0 && src.BindingTags[0] == col.RelPos {
							if src.NodeType == planpb.Node_TABLE_SCAN && src.TableDef != nil && int(col.ColPos) < len(src.TableDef.Cols) {
								return strings.ToLower(src.TableDef.Cols[col.ColPos].Name)
							}
							if int(col.ColPos) < len(src.ProjectList) {
								next = src.ProjectList[col.ColPos]
							}
							break
						}
					}
					require.NotNil(t, next, "unable to resolve SORT ColRef %v", col)
					expr = next
				}
			}
			t.Fatalf("no Node_SORT found in plan")
			return ""
		}

		pNoAmb1, err := buildSingleStmt(mock, t, "SELECT k COLLATE utf8mb4_0900_as_cs, v AS k FROM r22_order ORDER BY k")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pNoAmb1)
		require.True(t, strings.HasSuffix(sortSourceColName(pNoAmb1), "v"), "expected ORDER BY k to resolve alias v, got %s", sortSourceColName(pNoAmb1))

		pNoAmb2, err := buildSingleStmt(mock, t, "SELECT k, k COLLATE utf8mb4_0900_as_cs FROM r22_order ORDER BY k")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pNoAmb2)
		require.True(t, strings.HasSuffix(sortSourceColName(pNoAmb2), "k"), "expected ORDER BY k to resolve bare k, got %s", sortSourceColName(pNoAmb2))

		// GROUP BY s COLLATE utf8mb4_0900_as_cs on SET must keep AS_CS physical key rather than raw bitmap.
		pSetGrp, err := buildSingleStmt(mock, t, "SELECT COUNT(*) FROM r22_order GROUP BY s COLLATE utf8mb4_0900_as_cs")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pSetGrp)
		require.True(t, planContainsASCSKey(pSetGrp), "GROUP BY SET COLLATE utf8mb4_0900_as_cs must use AS_CS key")

		// ROLLUP with explicit AS_CS column projection + ORDER BY builds cleanly with AS_CS sort key.
		pRollup, err := buildSingleStmt(mock, t,
			"SELECT k COLLATE utf8mb4_0900_as_cs, id FROM r22_order GROUP BY k COLLATE utf8mb4_0900_as_cs, id WITH ROLLUP ORDER BY k COLLATE utf8mb4_0900_as_cs")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pRollup)
		require.True(t, planContainsASCSKey(pRollup))

		// pkg/sql/util ConvertAccountToAccountIdWithTableCheck preserves ParenExpr.ExplicitCollation.
		inner := &tree.ParenExpr{
			Expr:              tree.NewComparisonExpr(tree.EQUAL, tree.NewUnresolvedColName("account"), tree.NewNumVal("sys", "sys", false, tree.P_char)),
			ExplicitCollation: "utf8mb4_0900_as_cs",
		}
		rewritten, changed := sqlutil.ConvertAccountToAccountIdWithTableCheck(inner, true, "sys", 0, map[string]bool{"statement_info": true}, nil)
		require.True(t, changed)
		paren, ok := rewritten.(*tree.ParenExpr)
		require.True(t, ok)
		require.Equal(t, "utf8mb4_0900_as_cs", paren.ExplicitCollation)
	})

	// Astra R22-H2: Table-default inherited 0900 pattern column matches declared 0900 subject while true utf8mb4_bin stays binary.
	t.Run("Astra_R22_H2_inherited_table_default_like", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerDDL(t, mock, "r22_inherit",
			"CREATE TABLE r22_inherit ("+
				"id INT PRIMARY KEY, "+
				"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, "+
				"p VARCHAR(12), "+
				"b VARCHAR(12) COLLATE utf8mb4_bin"+
				") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
			9224)
		for _, sql := range []string{
			"SELECT id FROM r22_inherit WHERE v LIKE p ORDER BY id",
			"SELECT id FROM r22_inherit WHERE p LIKE v ORDER BY id",
			"SELECT id FROM r22_inherit WHERE v NOT LIKE p ESCAPE '!' ORDER BY id",
			"SELECT id FROM r22_inherit WHERE p LIKE 'a' ORDER BY id",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.True(t, planContainsNamedFunc(p, "_uca0900_ai_ci_like", 3), "expected _uca0900_ai_ci_like in %s", sql)
		}
		for _, sql := range []string{
			"SELECT id FROM r22_inherit WHERE v LIKE b ORDER BY id",
			"SELECT id FROM r22_inherit WHERE p LIKE b ORDER BY id",
			"SELECT id FROM r22_inherit WHERE b LIKE p ORDER BY id",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.False(t, planContainsNamedFunc(p, "_uca0900_ai_ci_like", 0), "binary column must override 0900 in %s", sql)
		}

		registerDDL(t, mock, "r22_inherit_as",
			"CREATE TABLE r22_inherit_as ("+
				"id INT PRIMARY KEY, "+
				"v VARCHAR(12) COLLATE utf8mb4_0900_as_cs, "+
				"p VARCHAR(12), "+
				"b VARCHAR(12) COLLATE utf8mb4_bin"+
				") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs",
			9225)
		for _, sql := range []string{
			"SELECT id FROM r22_inherit_as WHERE v LIKE p ORDER BY id",
			"SELECT id FROM r22_inherit_as WHERE p LIKE v ORDER BY id",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.True(t, planContainsNamedFunc(p, "_unicode_ci_like", 4), "expected 4-arg _unicode_ci_like in %s", sql)
		}
		for _, sql := range []string{
			"SELECT id FROM r22_inherit_as WHERE v LIKE b ORDER BY id",
			"SELECT id FROM r22_inherit_as WHERE p LIKE b ORDER BY id",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.False(t, planContainsNamedFunc(p, "_unicode_ci_like", 0), "binary column must override 0900_as_cs in %s", sql)
		}
	})

	// Astra R22-H3: Session-variable provenance preserves explicit rank-0 consumer collation.
	t.Run("Astra_R22_H3_session_var_preserves_explicit_collation", func(t *testing.T) {
		mock := newMySQLSpecialOrderMock()
		registerDDL(t, mock, "r22_uv",
			"CREATE TABLE r22_uv (id INT PRIMARY KEY, p VARCHAR(12) COLLATE utf8mb4_0900_as_cs)",
			9226)
		uvCtx := &mockUserVarCompilerCtx{
			CompilerContext: mock.CurrentContext(),
			vars: map[string]struct {
				kind     vector.PrepareParamKind
				identity uint8
			}{
				"r22_gen": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
				"r22_leg": {kind: vector.PrepareParamNone, identity: 0},
			},
		}
		buildUV := func(sql string) (*planpb.Plan, error) {
			stmts, pErr := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, pErr, sql)
			defer stmts[0].Free()
			return BuildPlan(uvCtx, stmts[0], false)
		}

		for _, varName := range []string{"@r22_gen", "@r22_leg"} {
			pLike, err := buildUV("SELECT t.id FROM r22_uv t CROSS JOIN (SELECT " + varName + " AS s) d WHERE (d.s COLLATE utf8mb4_0900_as_cs) LIKE t.p ORDER BY t.id")
			require.NoError(t, err, varName)
			assertNoPlannerOnlyCollationInPlan(t, pLike)
			require.True(t, planContainsNamedFunc(pLike, "_unicode_ci_like", 4), varName)

			pEq, err := buildUV("SELECT ((SELECT " + varName + ") COLLATE utf8mb4_0900_as_cs) = 'a'")
			require.NoError(t, err, varName)
			assertNoPlannerOnlyCollationInPlan(t, pEq)
			require.True(t, planContainsASCSKey(pEq), varName)
			require.False(t, planContainsNamedFunc(pEq, "_enum_general_ci_key", 0), varName)

			pFn, err := buildUV("SELECT (UPPER(d.s) COLLATE utf8mb4_0900_as_cs) = 'a' FROM (SELECT " + varName + " AS s) d")
			require.NoError(t, err, varName)
			assertNoPlannerOnlyCollationInPlan(t, pFn)
			require.True(t, planContainsASCSKey(pFn), varName)

			_, conflictErr := buildUV("SELECT ((SELECT " + varName + ") COLLATE utf8mb4_0900_as_cs) = ('a' COLLATE utf8mb4_0900_ai_ci)")
			require.ErrorContains(t, conflictErr, "Illegal mix of collations", varName)
			var mix *moerr.Error
			require.ErrorAs(t, conflictErr, &mix, varName)
			require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode(), varName)
		}

		// Genuine implicit conflict control: general_ci (3) variable vs declared as_cs (278) column without override.
		_, impErr := buildUV("SELECT t.id FROM r22_uv t CROSS JOIN (SELECT @r22_gen AS s) d WHERE d.s LIKE t.p")
		require.ErrorContains(t, impErr, "Illegal mix of collations")
		var mix *moerr.Error
		require.ErrorAs(t, impErr, &mix)
		require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
	})

	// Astra R22-M1: Non-text T_any NULL expressions never leave BuildPlan or protobuf carrying 224/255/278.
	t.Run("Astra_R22_M1_non_text_null_no_planner_collation_escape", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		for _, sql := range []string{
			"SET @r22_n = (SELECT (NULL) AS n) COLLATE utf8mb4_0900_as_cs",
			"SET @r22_n = (SELECT NULL AS n) COLLATE utf8mb4_0900_as_cs",
			"SET @r22_n = NULL COLLATE utf8mb4_0900_as_cs",
			"SET @r22_n = NULL COLLATE utf8mb4_unicode_ci",
			"SET @r22_s = 'a' COLLATE utf8mb4_0900_as_cs",
			"PREPARE r22_set_ps FROM 'SET @r22_n = (SELECT (NULL) AS n) COLLATE utf8mb4_0900_as_cs'",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)

			var checkDCL func(*planpb.Plan)
			checkDCL = func(pl *planpb.Plan) {
				dcl := pl.GetDcl()
				require.NotNil(t, dcl, sql)
				if sv := dcl.GetSetVariables(); sv != nil {
					require.Len(t, sv.Items, 1, sql)
					require.Equal(t, uint32(0), sv.Items[0].Value.Typ.EnumEncoding, sql)
				}
				if prep := dcl.GetPrepare(); prep != nil {
					checkDCL(prep.GetPlan())
				}
			}
			checkDCL(p)

			raw, err := proto.Marshal(p)
			require.NoError(t, err, sql)
			var roundTrip planpb.Plan
			require.NoError(t, proto.Unmarshal(raw, &roundTrip), sql)
			assertNoPlannerOnlyCollationInPlan(t, &roundTrip)
		}

		// Preserve BindSetVariableResultType NULL inference (T_any, EnumEncoding=0).
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SET @r22_n = (SELECT (NULL) AS n) COLLATE utf8mb4_0900_as_cs", 1)
		require.NoError(t, err)
		defer stmt.Free()
		sv := stmt.(*tree.SetVar)
		res, err := BindSetVariableResultType(sv.Assignments[0].Value, mock.CurrentContext(), false)
		require.NoError(t, err)
		require.Equal(t, int32(types.T_any), res.Typ.Id)
		require.Equal(t, uint32(0), res.Typ.EnumEncoding)
	})

	// C10 coverage gaps: declared AS_CS column, REGEXP family, HAVING/ORDER ParenExpr, UNION/INTERSECT/EXCEPT, correlated-set pagination.
	t.Run("C10_coverage_gaps_as_cs_declared_regexp_set_having_pagination", func(t *testing.T) {
		mock := newMySQLSpecialOrderMock()
		registerDDL(t, mock, "r22_ascs",
			"CREATE TABLE r22_ascs (id INT PRIMARY KEY, c VARCHAR(16) COLLATE utf8mb4_0900_as_cs, b VARBINARY(16))",
			9227)
		registerDDL(t, mock, "r22_ascs_i",
			"CREATE TABLE r22_ascs_i (id INT PRIMARY KEY, v BIGINT)",
			9228)

		for _, sql := range []string{
			"SELECT id FROM r22_ascs WHERE c = 'a'",
			"SELECT id FROM r22_ascs WHERE c = b",
			"SELECT id FROM r22_ascs WHERE c REGEXP 'a'",
			"SELECT id FROM r22_ascs WHERE REGEXP_LIKE(c, 'a')",
			"SELECT REGEXP_SUBSTR(c, 'a', 1, 1, 'u') FROM r22_ascs",
			"SELECT REGEXP_REPLACE(c, 'a', 'X', 1, 0, 'u') FROM r22_ascs",
			"SELECT REGEXP_INSTR(c, 'a', 1, 1, 0, 'u') FROM r22_ascs",
			"SELECT c FROM r22_ascs UNION SELECT c FROM r22_ascs",
			"SELECT c FROM r22_ascs INTERSECT SELECT c FROM r22_ascs",
			"SELECT c FROM r22_ascs EXCEPT SELECT c FROM r22_ascs",
			"SELECT CONCAT(c, '') AS k FROM r22_ascs HAVING (k COLLATE utf8mb4_0900_as_cs)",
			"SELECT id FROM r22_ascs ORDER BY (CONCAT(c, '') COLLATE utf8mb4_0900_as_cs)",
			"SELECT o.id AS pk, o.c AS k, (SELECT i.v+i.v FROM r22_ascs_i i WHERE i.id=o.id UNION SELECT i.v+i.v FROM r22_ascs_i i WHERE i.id=o.id) AS s FROM r22_ascs o ORDER BY pk, k COLLATE utf8mb4_0900_as_cs LIMIT 1",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
		}
	})
}

func TestR23InheritedLikeProvenance(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	registerDDL := func(tableName, ddl string, tblID uint64) *planpb.TableDef {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.DbId = 70
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[tableName] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: tableName}
		mock.ctxt.tables[tableName] = td
		return td
	}

	likeMatchersInPlan := func(p *planpb.Plan) []string {
		var found []string
		seen := make(map[string]bool)
		add := func(m string) {
			if !seen[m] {
				seen[m] = true
				found = append(found, m)
			}
		}
		var walk func(*planpb.Expr)
		walk = func(e *planpb.Expr) {
			if e == nil {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func != nil {
					switch fn.Func.ObjName {
					case "like", "_uca0900_ai_ci_like":
						add(fn.Func.ObjName)
					case "_unicode_ci_like":
						if len(fn.Args) == 4 && fn.Args[3].GetLit() != nil && fn.Args[3].GetLit().GetBval() {
							add("_unicode_ci_like:as_cs")
						} else {
							add("_unicode_ci_like:uni")
						}
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
			if list := e.GetList(); list != nil {
				for _, item := range list.List {
					walk(item)
				}
			}
		}
		for _, n := range p.GetQuery().GetNodes() {
			for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList} {
				for _, e := range list {
					walk(e)
				}
			}
		}
		return found
	}

	r23TD := registerDDL("r23_like",
		"CREATE TABLE r23_like ("+
			"id INT PRIMARY KEY, "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, "+
			"p VARCHAR(12), "+
			"b VARCHAR(12) COLLATE utf8mb4_bin, "+
			"u VARCHAR(12) COLLATE utf8mb4_unicode_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9231)

	registerDDL("r23_like_ascs",
		"CREATE TABLE r23_like_ascs ("+
			"id INT PRIMARY KEY, "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_as_cs, "+
			"p VARCHAR(12), "+
			"b VARCHAR(12) COLLATE utf8mb4_bin"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs",
		9232)

	registerDDL("r23_like_uni",
		"CREATE TABLE r23_like_uni ("+
			"pk VARCHAR(12) PRIMARY KEY, "+
			"v VARCHAR(12) COLLATE utf8mb4_unicode_ci, "+
			"p VARCHAR(12), "+
			"b VARCHAR(12) COLLATE utf8mb4_bin"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
		9233)

	t.Run("derived_cte_computed_0900_ai_ci", func(t *testing.T) {
		for _, sql := range []string{
			// Direct baseline controls
			"SELECT id FROM r23_like WHERE v LIKE p ORDER BY id",
			"SELECT id FROM r23_like WHERE p LIKE v ORDER BY id",
			"SELECT id FROM r23_like WHERE v NOT LIKE p ESCAPE '!' ORDER BY id",
			// Derived tables (both operand orders, nested, DISTINCT, AGG, WINDOW, UNION ALL)
			"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE d.p LIKE t.v ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v NOT LIKE d.p ESCAPE '!' ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM (SELECT id, p FROM r23_like) d1) d2 ON t.id = d2.id WHERE t.v LIKE d2.p ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT DISTINCT id, p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, MAX(p) AS p FROM r23_like GROUP BY id) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT p FROM r23_like GROUP BY p) d ON t.v LIKE d.p ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, FIRST_VALUE(p) OVER (ORDER BY id) AS p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN ((SELECT id, p FROM r23_like) UNION ALL (SELECT id, p FROM r23_like)) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id",
			// CTE (both operand orders + NOT LIKE ESCAPE)
			"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE t.v LIKE c.p ORDER BY t.id",
			"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE c.p LIKE t.v ORDER BY t.id",
			"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE t.v NOT LIKE c.p ESCAPE '!' ORDER BY t.id",
			// Scalar subquery
			"SELECT t.id FROM r23_like t WHERE t.v LIKE (SELECT p FROM r23_like r2 WHERE r2.id = t.id) ORDER BY t.id",
			// Computed string functions (both operand orders + NOT LIKE ESCAPE + over derived)
			"SELECT id FROM r23_like WHERE v LIKE CONCAT(p, '') ORDER BY id",
			"SELECT id FROM r23_like WHERE CONCAT(p, '') LIKE v ORDER BY id",
			"SELECT id FROM r23_like WHERE v NOT LIKE CONCAT(p, '') ESCAPE '!' ORDER BY id",
			"SELECT id FROM r23_like WHERE v LIKE LOWER(p) ORDER BY id",
			"SELECT id FROM r23_like WHERE v LIKE COALESCE(NULL, p) ORDER BY id",
			"SELECT id FROM r23_like WHERE v LIKE IFNULL(NULL, p) ORDER BY id",
			"SELECT id FROM r23_like WHERE v LIKE IF(1, p, NULL) ORDER BY id",
			"SELECT id FROM r23_like WHERE CONCAT(p, '') LIKE 'a' ORDER BY id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE CONCAT(d.p, '') ORDER BY t.id",
			// Derived plain literal (single & nested) does not fabricate binary precedence
			"SELECT t.id FROM r23_like t CROSS JOIN (SELECT 'a' AS s) d WHERE t.v LIKE d.s ORDER BY t.id",
			"SELECT t.id FROM r23_like t CROSS JOIN (SELECT s FROM (SELECT 'a' AS s) d1) d2 WHERE t.v LIKE d2.s ORDER BY t.id",
			// Explicit UCA override beats derived binary column
			"SELECT t.id FROM r23_like t JOIN (SELECT id, b FROM r23_like) d ON t.id = d.id WHERE t.v LIKE (d.b COLLATE utf8mb4_0900_ai_ci) ORDER BY t.id",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, likeMatchersInPlan(p), sql)
		}
	})

	t.Run("true_bin_and_conflict_controls", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT id FROM r23_like WHERE v LIKE b ORDER BY id",
			"SELECT id FROM r23_like WHERE p LIKE b ORDER BY id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, b FROM r23_like) d ON t.id = d.id WHERE t.v LIKE d.b ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, b FROM r23_like) d ON t.id = d.id WHERE d.b LIKE t.v ORDER BY t.id",
			"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE t.v LIKE c.b ORDER BY t.id",
			"WITH c AS (SELECT id, p, b FROM r23_like) SELECT t.id FROM r23_like t JOIN c ON t.id = c.id WHERE c.b LIKE t.v ORDER BY t.id",
			"SELECT id FROM r23_like WHERE v LIKE CONCAT(b, '') ORDER BY id",
			"SELECT id FROM r23_like WHERE CONCAT(b, '') LIKE v ORDER BY id",
			"SELECT id FROM r23_like WHERE v LIKE CONCAT(p, b) ORDER BY id",
			"SELECT id FROM r23_like WHERE v LIKE COALESCE(NULL, b) ORDER BY id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, 'a' COLLATE utf8mb4_bin AS b FROM r23_like) d ON t.id = d.id WHERE t.v LIKE d.b ORDER BY t.id",
			"SELECT t.id FROM r23_like t JOIN (SELECT id, p FROM r23_like) d ON t.id = d.id WHERE t.v LIKE (d.p COLLATE utf8mb4_bin) ORDER BY t.id",
			"SELECT id FROM r23_like WHERE v LIKE (CONCAT(p, '') COLLATE utf8mb4_bin) ORDER BY id",
			"SELECT t.id FROM r23_like t JOIN ((SELECT id, p FROM r23_like) UNION ALL (SELECT id, b FROM r23_like)) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"like"}, likeMatchersInPlan(p), sql)
		}

		// Incompatible implicit UCA mix inside CONCAT raises 1267.
		_, err := buildSingleStmt(mock, t, "SELECT id FROM r23_like WHERE v LIKE CONCAT(p, u)")
		require.Error(t, err)
		require.Contains(t, err.Error(), "Illegal mix of collations")
	})

	t.Run("as_cs_and_unicode_ci_table_defaults_and_raw_key", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT t.id FROM r23_like_ascs t JOIN (SELECT id, p FROM r23_like_ascs) d ON t.id = d.id WHERE t.v LIKE d.p ORDER BY t.id",
			"SELECT id FROM r23_like_ascs WHERE v LIKE CONCAT(p, '') ORDER BY id",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"_unicode_ci_like:as_cs"}, likeMatchersInPlan(p), sql)
		}

		for _, sql := range []string{
			"SELECT t.pk FROM r23_like_uni t JOIN (SELECT pk, p FROM r23_like_uni) d ON t.pk = d.pk WHERE t.v LIKE d.p",
			"SELECT pk FROM r23_like_uni WHERE v LIKE CONCAT(p, '')",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"_unicode_ci_like:uni"}, likeMatchersInPlan(p), sql)
		}

		// Raw-key PK on utf8mb4_unicode_ci table stays raw (hasRawTextKey protection).
		pRaw, err := buildSingleStmt(mock, t, "SELECT pk FROM r23_like_uni WHERE v LIKE pk")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pRaw)
		require.Equal(t, []string{"like"}, likeMatchersInPlan(pRaw))
	})

	t.Run("sink_scan_and_cycle_guard_unit", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, false)
		colTyp := planpb.Type{Id: int32(types.T_varchar), Width: 12}
		builder.qry.Nodes = []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, TableDef: r23TD, BindingTags: []int32{10}},
			{NodeId: 1, NodeType: planpb.Node_PROJECT, Children: []int32{0}, BindingTags: []int32{11}, ProjectList: []*planpb.Expr{
				{Typ: colTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10, ColPos: 2}}},
			}},
			{NodeId: 2, NodeType: planpb.Node_SINK, Children: []int32{1}},
			{NodeId: 3, NodeType: planpb.Node_SINK_SCAN, SourceStep: []int32{0}, BindingTags: []int32{12}},
			{NodeId: 4, NodeType: planpb.Node_PROJECT, BindingTags: []int32{13}, ProjectList: []*planpb.Expr{
				{Typ: colTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 13, ColPos: 0}}},
			}},
		}
		builder.qry.Steps = []int32{2}
		builder.tag2NodeID = map[int32]int32{10: 0, 11: 1, 12: 3, 13: 4}

		subjectV := &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: 12, EnumEncoding: uca0900AICollation},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10, ColPos: 1}},
		}

		// SINK_SCAN resolves inherited utf8mb4_0900_ai_ci through SINK -> PROJECT -> TABLE_SCAN.
		sinkRef := &planpb.Expr{Typ: colTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 12, ColPos: 0}}}
		outSink, err := rewriteEnumTextComparison(t.Context(), "like", []*planpb.Expr{subjectV, sinkRef}, nil, builder)
		require.NoError(t, err)
		require.Equal(t, uca0900AICollation, outSink[0].Typ.EnumEncoding)

		// Correlated ref resolves identically through tag2NodeID.
		corrRef := &planpb.Expr{Typ: colTyp, Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{RelPos: 10, ColPos: 2}}}
		outCorr, err := rewriteEnumTextComparison(t.Context(), "like", []*planpb.Expr{subjectV, corrRef}, nil, builder)
		require.NoError(t, err)
		require.Equal(t, uca0900AICollation, outCorr[0].Typ.EnumEncoding)

		// Self-referential cycle terminates cleanly without panicking or fabricating UCA.
		cycleRef := &planpb.Expr{Typ: colTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 13, ColPos: 0}}}
		outCycle, err := rewriteEnumTextComparison(t.Context(), "like", []*planpb.Expr{subjectV, cycleRef}, nil, builder)
		require.NoError(t, err)
		require.Equal(t, uint32(0), outCycle[0].Typ.EnumEncoding)
	})
}

func TestR24DualReviewLikeClosures(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	registerDDL := func(tableName, ddl string, tblID uint64) *planpb.TableDef {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.DbId = 70
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[tableName] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: tableName}
		mock.ctxt.tables[tableName] = td
		return td
	}

	likeMatcherInExpr := func(e *planpb.Expr) string {
		var found string
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found != "" {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil {
					switch fn.Func.ObjName {
					case "like", "_uca0900_ai_ci_like":
						found = fn.Func.ObjName
						return
					case "_unicode_ci_like":
						if len(fn.Args) == 4 && fn.Args[3].GetLit() != nil && fn.Args[3].GetLit().GetBval() {
							found = "_unicode_ci_like:as_cs"
						} else {
							found = "_unicode_ci_like:uni"
						}
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		walk(e)
		return found
	}

	rootProjectLikeMatchers := func(p *planpb.Plan) []string {
		qry := p.GetQuery()
		require.NotNil(t, qry)
		require.NotEmpty(t, qry.Steps)
		root := qry.Nodes[qry.Steps[len(qry.Steps)-1]]
		var out []string
		for _, proj := range root.ProjectList {
			out = append(out, likeMatcherInExpr(proj))
		}
		return out
	}

	allLikeMatchers := func(p *planpb.Plan) []string {
		var found []string
		seen := make(map[string]bool)
		add := func(m string) {
			if m != "" && !seen[m] {
				seen[m] = true
				found = append(found, m)
			}
		}
		for _, n := range p.GetQuery().GetNodes() {
			for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList} {
				for _, e := range list {
					add(likeMatcherInExpr(e))
				}
			}
			for _, ob := range n.OrderBy {
				add(likeMatcherInExpr(ob.GetExpr()))
			}
		}
		return found
	}

	registerDDL("r24_ai",
		"CREATE TABLE r24_ai ("+
			"id INT PRIMARY KEY, "+
			"p VARCHAR(12), "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, "+
			"b VARCHAR(12) COLLATE utf8mb4_bin, "+
			"u VARCHAR(12) COLLATE utf8mb4_unicode_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9241)

	registerDDL("r24_ai_wide",
		"CREATE TABLE r24_ai_wide ("+
			"id INT PRIMARY KEY, "+
			"v VARCHAR(24) COLLATE utf8mb4_0900_ai_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9242)

	registerDDL("r24_cs",
		"CREATE TABLE r24_cs ("+
			"id INT PRIMARY KEY, "+
			"p VARCHAR(12)"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs",
		9243)

	// 1. Neon R24-H1: No cross-scope default fallback (JSON_TABLE) + aliased RECURSIVE_CTE + malformed graph safety.
	t.Run("Neon_R24_H1_no_cross_scope_and_recursive_cte", func(t *testing.T) {
		pJT, err := buildSingleStmt(mock, t,
			`SELECT a.p, jt.val LIKE 'a' FROM r24_ai a, JSON_TABLE('["A"]', '$[*]' COLUMNS (val VARCHAR(12) PATH '$')) jt`)
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pJT)
		require.Equal(t, []string{"", "like"}, rootProjectLikeMatchers(pJT))

		// ORDER BY runs after ctx.projects[0] is populated with outer a.p / a.u;
		// JSON_TABLE must never read enclosing ctx.projects[0] as jt.val's collation.
		pJTOrder, err := buildSingleStmt(mock, t,
			`SELECT a.p, jt.val FROM r24_ai a, JSON_TABLE('["A"]', '$[*]' COLUMNS (val VARCHAR(12) PATH '$')) jt ORDER BY jt.val LIKE 'a'`)
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pJTOrder)
		require.Equal(t, []string{"like"}, allLikeMatchers(pJTOrder))

		// Outer u column must not bleed into jt.val LIKE a.v as a spurious 1267 conflict.
		pJT2, err := buildSingleStmt(mock, t,
			`SELECT a.u, jt.val LIKE a.v FROM r24_ai a, JSON_TABLE('["A"]', '$[*]' COLUMNS (val VARCHAR(12) PATH '$')) jt ORDER BY jt.val LIKE a.v`)
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pJT2)
		require.Equal(t, []string{"like"}, allLikeMatchers(pJT2))

		// Aliased recursive CTE resolves inherited 0900_ai_ci from its anchor (SourceStep[0]),
		// including inside the recursive arm itself (Node_RECURSIVE_SCAN).
		for _, sql := range []string{
			"WITH RECURSIVE c AS (SELECT id, p FROM r24_ai UNION ALL SELECT c.id + 10, c.p FROM c WHERE c.id < 2) SELECT t.id FROM r24_ai t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.p ORDER BY t.id",
			"WITH RECURSIVE c AS (SELECT id, p FROM r24_ai UNION ALL SELECT c.id + 10, LOWER(c.p) FROM c WHERE c.id < 2) SELECT t.id FROM r24_ai t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.p ORDER BY t.id",
			"WITH RECURSIVE c AS (SELECT id, p FROM r24_ai UNION ALL SELECT c.id + 10, r.b FROM c JOIN r24_ai r ON r.id = 1 WHERE c.id < 2) SELECT t.id FROM r24_ai t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.p ORDER BY t.id",
			"WITH RECURSIVE c AS (SELECT id, p FROM r24_ai UNION ALL SELECT c.id + 10, c.p FROM c WHERE c.id < 2 AND c.p LIKE 'a') SELECT t.id FROM r24_ai t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.p ORDER BY t.id",
		} {
			pRec, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pRec)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, allLikeMatchers(pRec), sql)
		}

		// Recursive CTE with binary anchor stays binary LIKE.
		pRecBin, err := buildSingleStmt(mock, t,
			"WITH RECURSIVE c AS (SELECT id, b FROM r24_ai UNION ALL SELECT c.id + 10, c.b FROM c WHERE c.id < 2) SELECT t.id FROM r24_ai t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.b ORDER BY t.id")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pRecBin)
		require.Equal(t, []string{"like"}, allLikeMatchers(pRecBin))

		// Recursive CTE with incompatible UCA anchor (utf8mb4_unicode_ci) raises 1267 against t.v.
		_, err = buildSingleStmt(mock, t,
			"WITH RECURSIVE c AS (SELECT id, u FROM r24_ai UNION ALL SELECT c.id + 10, c.u FROM c WHERE c.id < 2) SELECT t.id FROM r24_ai t JOIN c AS c2 ON t.id = c2.id WHERE t.v LIKE c2.u ORDER BY t.id")
		require.Error(t, err)
		require.Contains(t, err.Error(), "Illegal mix of collations")

		// Defensive malformed-graph safety (nil children, self-child UNION, nil ColDef, nil cast arg).
		b := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, false)
		colTyp := planpb.Type{Id: int32(types.T_varchar), Width: 12}
		b.qry.Nodes = []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_UNION_ALL, Children: []int32{0, 1}, BindingTags: []int32{10}},
			nil,
			{NodeId: 2, NodeType: planpb.Node_TABLE_SCAN, TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{nil}}, BindingTags: []int32{11}},
		}
		b.tag2NodeID = map[int32]int32{10: 0, 11: 2}
		subj := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar), Width: 12, EnumEncoding: uca0900AICollation}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 99, ColPos: 0}}}
		for _, rhs := range []*planpb.Expr{
			{Typ: colTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 10, ColPos: 0}}},
			{Typ: colTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 11, ColPos: 0}}},
			{Typ: colTyp, Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "cast"}, Args: []*planpb.Expr{nil, {Typ: colTyp}}}}},
		} {
			out, rwErr := rewriteEnumTextComparison(t.Context(), "like", []*planpb.Expr{subj, rhs}, nil, b)
			require.NoError(t, rwErr)
			require.Equal(t, uint32(0), out[0].Typ.EnumEncoding)
		}
	})

	// 2. Astra R24-H4 + Neon R24-H2: Set-op branch type unification must not lose existing UCA or 1267 conflicts.
	t.Run("Astra_R24_H4_Neon_R24_H2_set_branch_collation_preservation", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(v) FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT LOWER(v) AS s FROM r24_ai UNION ALL SELECT p FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT CONCAT(v, '') FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT d0.v FROM (SELECT v FROM r24_ai) d0) d WHERE a.v LIKE d.s",
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT v FROM r24_ai_wide) d WHERE a.v LIKE d.s",
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai INTERSECT SELECT LOWER(v) FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai EXCEPT SELECT LOWER(v) FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT DISTINCT p AS s FROM r24_ai UNION ALL SELECT LOWER(v) FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT a.v LIKE d.s FROM r24_ai a CROSS JOIN (SELECT 'a' AS s UNION ALL SELECT 'b') d",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, allLikeMatchers(p), sql)
		}

		// Incompatible UCA across set branches raises 1267.
		for _, sql := range []string{
			"SELECT a.id FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(u) FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT a.id FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT u FROM r24_ai) d WHERE a.v LIKE d.s",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.Contains(t, err.Error(), "Illegal mix of collations", sql)
		}

		// True-bin branch still wins as binary LIKE.
		pBin, err := buildSingleStmt(mock, t,
			"SELECT a.id, d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(b) FROM r24_ai) d WHERE a.v LIKE d.s")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pBin)
		require.Equal(t, []string{"like"}, allLikeMatchers(pBin))

		// Explicit COLLATE inside one UNION branch beats an implicit column in the other branch.
		pExpUnion, err := buildSingleStmt(mock, t,
			"SELECT 'a' LIKE d.s FROM (SELECT 'a' COLLATE utf8mb4_0900_as_cs AS s UNION ALL SELECT p FROM r24_ai) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pExpUnion)
		require.Equal(t, []string{"_unicode_ci_like:as_cs"}, rootProjectLikeMatchers(pExpUnion))
	})

	// 3. Astra R24-H1 + Neon R24-M1: Explicit CAST(... AS CHAR) not pierced; implicit non-string casts are rank 5.
	t.Run("Astra_R24_H1_Neon_R24_M1_explicit_cast_vs_implicit_nonstring_cast", func(t *testing.T) {
		pCast, err := buildSingleStmt(mock, t,
			"SELECT CAST(p AS CHAR) LIKE 'a', CAST(v AS CHAR) LIKE 'a', 'a' LIKE CAST(p AS CHAR), CAST(p AS CHAR(5)) LIKE 'a' FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCast)
		require.Equal(t, []string{"like", "like", "like", "like"}, rootProjectLikeMatchers(pCast))

		pCastDerived, err := buildSingleStmt(mock, t,
			"SELECT d.x LIKE 'a' FROM (SELECT CAST(p AS CHAR) AS x FROM r24_ai) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCastDerived)
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pCastDerived))

		// Outer explicit COLLATE on CAST overrides to 0900_ai_ci.
		pCastCollate, err := buildSingleStmt(mock, t,
			"SELECT (CAST(p AS CHAR) COLLATE utf8mb4_0900_ai_ci) LIKE 'a' FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCastCollate)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pCastCollate))

		// Compiler-inserted non-string implicit casts (DATE/BOOL) preserve inherited 0900_ai_ci.
		for _, sql := range []string{
			"SELECT CONCAT(p, DATE '2026-01-01') LIKE 'a%', CONCAT(v, DATE '2026-01-01') LIKE 'a%' FROM r24_ai",
			"SELECT CONCAT(p, TRUE) LIKE 'a%', CONCAT(v, TRUE) LIKE 'a%' FROM r24_ai",
		} {
			pImp, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pImp)
			require.Equal(t, []string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pImp), sql)
		}

		// Binary operand controls stay binary; weaker hex literal 0x61 (rank 4) matches CONCAT(v, 0x61).
		pImpBin, err := buildSingleStmt(mock, t,
			"SELECT CONCAT(b, DATE '2026-01-01') LIKE 'a%', CONCAT(p, CAST(0x61 AS BINARY)) LIKE 'a%', CONCAT(p, BINARY 'a') LIKE 'a%', CONCAT(p, 0x61) LIKE 'a%', CONCAT(v, 0x61) LIKE 'a%' FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pImpBin)
		require.Equal(t, []string{"like", "like", "like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pImpBin))
	})

	// 4. Astra R24-H2: Multi-window slot indexing across WindowIdx and Node_PARTITION + same-level agg/window.
	t.Run("Astra_R24_H2_multi_window_slot_indexing", func(t *testing.T) {
		pWin1, err := buildSingleStmt(mock, t,
			"SELECT d.x LIKE 'a', d.y LIKE 'a' FROM (SELECT FIRST_VALUE(c.p) OVER (ORDER BY c.id) AS x, FIRST_VALUE(a.p) OVER (ORDER BY a.id) AS y FROM r24_cs c CROSS JOIN r24_ai a) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWin1)
		require.Equal(t, []string{"_unicode_ci_like:as_cs", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pWin1))

		// Swapped window order.
		pWin2, err := buildSingleStmt(mock, t,
			"SELECT d.x LIKE 'a', d.y LIKE 'a' FROM (SELECT FIRST_VALUE(a.p) OVER (ORDER BY a.id) AS x, FIRST_VALUE(c.p) OVER (ORDER BY c.id) AS y FROM r24_cs c CROSS JOIN r24_ai a) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWin2)
		require.Equal(t, []string{"_uca0900_ai_ci_like", "_unicode_ci_like:as_cs"}, rootProjectLikeMatchers(pWin2))

		// With PARTITION BY + unrelated ROW_NUMBER() in slot 0.
		pWin3, err := buildSingleStmt(mock, t,
			"SELECT d.rn, d.x LIKE 'a', d.y LIKE 'a' FROM (SELECT ROW_NUMBER() OVER (ORDER BY a.id) AS rn, FIRST_VALUE(c.p) OVER (PARTITION BY c.id ORDER BY c.id) AS x, FIRST_VALUE(a.p) OVER (PARTITION BY a.id ORDER BY a.id) AS y FROM r24_cs c CROSS JOIN r24_ai a) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWin3)
		require.Equal(t, []string{"", "_unicode_ci_like:as_cs", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pWin3))

		// Same-level window and aggregate before Node_WINDOW / Node_AGG creation.
		pSameWin, err := buildSingleStmt(mock, t, "SELECT FIRST_VALUE(p) OVER (ORDER BY id) LIKE 'a' FROM r24_ai")
		require.NoError(t, err)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pSameWin))

		pSameAgg, err := buildSingleStmt(mock, t, "SELECT MAX(p) LIKE 'a', GROUP_CONCAT(b) LIKE 'a' FROM r24_ai")
		require.NoError(t, err)
		require.Equal(t, []string{"_uca0900_ai_ci_like", "like"}, rootProjectLikeMatchers(pSameAgg))

		pSameGroup, err := buildSingleStmt(mock, t, "SELECT p LIKE 'a' FROM r24_ai GROUP BY p")
		require.NoError(t, err)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pSameGroup))
	})

	// 5. Astra R24-H3 + Neon R24-M2: Scalar subqueries (incl. hidden ORDER BY) & GROUP_CONCAT value args.
	t.Run("Astra_R24_H3_Neon_R24_M2_scalar_subquery_and_group_concat", func(t *testing.T) {
		pSub, err := buildSingleStmt(mock, t,
			"SELECT CONCAT(a.p, '') LIKE a.b, CONCAT(a.p, '') LIKE (SELECT b FROM r24_ai WHERE id = 1), CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(b) AS g FROM r24_ai) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pSub)
		require.Equal(t, []string{"like", "like", "like"}, rootProjectLikeMatchers(pSub))

		pSubBin, err := buildSingleStmt(mock, t, "SELECT id FROM r24_ai WHERE v LIKE (SELECT b FROM r24_ai WHERE id = 1)")
		require.NoError(t, err)
		require.Equal(t, []string{"like"}, allLikeMatchers(pSubBin))

		// Scalar subquery returning incompatible UCA column u raises 1267.
		_, err = buildSingleStmt(mock, t, "SELECT id FROM r24_ai WHERE v LIKE (SELECT u FROM r24_ai WHERE id = 1)")
		require.Error(t, err)
		require.Contains(t, err.Error(), "Illegal mix of collations")

		// Scalar subquery with hidden ORDER BY column still resolves visible slot 0;
		// literal-only scalar subquery stays weak rank 4 so v's 0900_ai_ci wins.
		for _, sql := range []string{
			"SELECT 'a' LIKE (SELECT p FROM r24_ai ORDER BY id LIMIT 1)",
			"SELECT 'a' LIKE (SELECT CONCAT(p, '') FROM r24_ai WHERE id = 1)",
			"SELECT v LIKE (SELECT 'a') FROM r24_ai",
		} {
			pSubP, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pSubP)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pSubP), sql)
		}

		// GROUP_CONCAT positive, SEPARATOR, non-string, and ORDER BY exclusion controls.
		for _, tc := range []struct {
			sql  string
			want string
		}{
			{"SELECT CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(p) AS g FROM r24_ai) d", "_uca0900_ai_ci_like"},
			{"SELECT CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(p ORDER BY b) AS g FROM r24_ai) d", "_uca0900_ai_ci_like"},
			{"SELECT CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(b ORDER BY p) AS g FROM r24_ai) d", "like"},
			{"SELECT CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(b SEPARATOR ',') AS g FROM r24_ai) d", "like"},
			{"SELECT CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT(1) AS g FROM r24_ai) d", "like"},
			{"SELECT CONCAT(a.p, '') LIKE d.g FROM r24_ai a CROSS JOIN (SELECT GROUP_CONCAT('a') AS g FROM r24_ai) d", "_uca0900_ai_ci_like"},
		} {
			pGC, err := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, err, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, pGC)
			require.Equal(t, []string{tc.want}, rootProjectLikeMatchers(pGC), tc.sql)
		}
	})

	// 6. Astra R24-H5: Diamond projection DAG must plan in linear O(N) time (no exponential blowup).
	t.Run("Astra_R24_H5_diamond_dag_linear_time", func(t *testing.T) {
		buildDiamondSQL := func(levels int) string {
			inner := "(SELECT LEFT(CONCAT(p, p), 1) AS x FROM r24_ai) d1"
			for lvl := 2; lvl <= levels; lvl++ {
				inner = fmt.Sprintf("(SELECT LEFT(CONCAT(x, x), 1) AS x FROM %s) d%d", inner, lvl)
			}
			return "SELECT x LIKE 'a' FROM " + inner
		}

		// 19 levels (2^19 = 524,288 unmemoized paths): fails fast (>1s) without memoization, <100ms with memoization.
		sql19 := buildDiamondSQL(19)
		start19 := time.Now()
		p19, err := buildSingleStmt(mock, t, sql19)
		elapsed19 := time.Since(start19)
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, p19)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(p19))
		require.Less(t, elapsed19, time.Second, "19-level diamond DAG took %v (expected O(N) memoized planning)", elapsed19)

		// 25 levels (2^25 = 33,554,432 unmemoized paths): proves strict linear scaling once memoized.
		sql25 := buildDiamondSQL(25)
		start25 := time.Now()
		p25, err := buildSingleStmt(mock, t, sql25)
		elapsed25 := time.Since(start25)
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, p25)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(p25))
		require.Less(t, elapsed25, 2*time.Second, "25-level diamond DAG took %v", elapsed25)
	})
}

func TestR25DualReviewLikeClosures(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	registerDDL := func(tableName, ddl string, tblID uint64) *planpb.TableDef {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.DbId = 70
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[tableName] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: tableName}
		mock.ctxt.tables[tableName] = td
		return td
	}

	buildWithCtx := func(cc CompilerContext, sql string) (*planpb.Plan, error) {
		stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		require.Len(t, stmts, 1, sql)
		return BuildPlan(cc, stmts[0], false)
	}

	likeMatcherInExpr := func(e *planpb.Expr) string {
		var found string
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found != "" {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil {
					switch fn.Func.ObjName {
					case "like", "_uca0900_ai_ci_like":
						found = fn.Func.ObjName
						return
					case "_unicode_ci_like":
						if len(fn.Args) == 4 && fn.Args[3].GetLit() != nil && fn.Args[3].GetLit().GetBval() {
							found = "_unicode_ci_like:as_cs"
						} else {
							found = "_unicode_ci_like:uni"
						}
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		walk(e)
		return found
	}

	rootProjectLikeMatchers := func(p *planpb.Plan) []string {
		qry := p.GetQuery()
		require.NotNil(t, qry)
		require.NotEmpty(t, qry.Steps)
		root := qry.Nodes[qry.Steps[len(qry.Steps)-1]]
		var out []string
		for _, proj := range root.ProjectList {
			out = append(out, likeMatcherInExpr(proj))
		}
		return out
	}

	allLikeMatchers := func(p *planpb.Plan) []string {
		var found []string
		seen := make(map[string]bool)
		add := func(m string) {
			if m != "" && !seen[m] {
				seen[m] = true
				found = append(found, m)
			}
		}
		for _, n := range p.GetQuery().GetNodes() {
			for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList} {
				for _, e := range list {
					add(likeMatcherInExpr(e))
				}
			}
			for _, ob := range n.OrderBy {
				add(likeMatcherInExpr(ob.GetExpr()))
			}
		}
		return found
	}

	registerDDL("r24_ai",
		"CREATE TABLE r24_ai ("+
			"id INT PRIMARY KEY, "+
			"p VARCHAR(12), "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, "+
			"b VARCHAR(12) COLLATE utf8mb4_bin, "+
			"u VARCHAR(12) COLLATE utf8mb4_unicode_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9251)

	registerDDL("r25_plain",
		"CREATE TABLE r25_plain ("+
			"id INT PRIMARY KEY, "+
			"x VARCHAR(12), "+
			"vb VARBINARY(12)"+
			")",
		9252)

	// 1. R25-H1 (Both Neon & Astra): Explicit string CAST provenance survives DeepCopyExpr
	// across SQL UDF $1, correlated outer alias, volatile GROUP BY, and correlated scalar agg,
	// while clearing planner-only SyntaxExplicitCast before plan exit.
	t.Run("R25_H1_explicit_cast_preserved_across_deepcopy", func(t *testing.T) {
		udfCtx := &sqlUdfMockCompilerContext{MockCompilerContext: &mock.ctxt}

		pUDF, err := buildWithCtx(udfCtx,
			"SELECT CAST(p AS CHAR) LIKE 'a', f_identity(CAST(p AS CHAR)) LIKE 'a', 'a' LIKE f_identity(CAST(p AS CHAR)) FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pUDF)
		require.Equal(t, []string{"like", "like", "like"}, rootProjectLikeMatchers(pUDF))

		// Explicit COLLATE inside SQL UDF still overrides to 0900_ai_ci.
		pUDFCollate, err := buildWithCtx(udfCtx,
			"SELECT f_identity(CAST(p AS CHAR) COLLATE utf8mb4_0900_ai_ci) LIKE 'a' FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pUDFCollate)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pUDFCollate))

		// Correlated outer alias copy (base_binder.go:595-621).
		pCorrAlias, err := buildSingleStmt(mock, t,
			"SELECT CAST(p AS CHAR) AS x, (SELECT x LIKE 'a') FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCorrAlias)
		require.Equal(t, []string{"like"}, allLikeMatchers(pCorrAlias))

		// Volatile GROUP BY rewrite (query_builder.go:10094,10113).
		pVolGroup, err := buildSingleStmt(mock, t,
			"SELECT d.x LIKE 'a' FROM (SELECT CAST(p AS CHAR) AS x FROM r24_ai GROUP BY CAST(p AS CHAR), CONCAT(v, RAND())) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pVolGroup)
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pVolGroup))

		// Correlated scalar aggregate flattening (flatten_subquery.go:2304).
		for _, sql := range []string{
			"SELECT (SELECT CAST(MAX(r2.p) AS CHAR) FROM r24_ai r2 WHERE r2.id = r1.id) LIKE 'a' FROM r24_ai r1",
			"SELECT (SELECT MAX(CAST(r2.p AS CHAR)) FROM r24_ai r2 WHERE r2.id = r1.id) LIKE 'a' FROM r24_ai r1",
		} {
			pCorrAgg, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pCorrAgg)
			require.Equal(t, []string{"like"}, allLikeMatchers(pCorrAgg), sql)
		}

		// Explicit CAST inside PREPARE resets cleanly and leaks no SyntaxExplicitCast.
		pPrep, err := buildSingleStmt(mock, t,
			"PREPARE r25_ps FROM 'SELECT CAST(? AS CHAR) LIKE p FROM r24_ai'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pPrep)
	})

	// 2. Neon R25-H2: Pre-node c.projectTag resolution for SELECT DISTINCT ... ORDER BY.
	t.Run("Neon_R25_H2_distinct_order_by_project_tag", func(t *testing.T) {
		for _, tc := range []struct {
			sql  string
			want string
		}{
			{"SELECT DISTINCT p FROM r24_ai ORDER BY p LIKE 'a'", "_uca0900_ai_ci_like"},
			{"SELECT DISTINCT v, p FROM r24_ai ORDER BY v LIKE p", "_uca0900_ai_ci_like"},
			{"SELECT DISTINCT 'a' AS s, v FROM r24_ai ORDER BY v LIKE s", "_uca0900_ai_ci_like"},
			{"SELECT DISTINCT b, p FROM r24_ai ORDER BY b LIKE p", "like"},
			{"SELECT DISTINCT CAST(p AS CHAR) AS x FROM r24_ai ORDER BY x LIKE 'a'", "like"},
		} {
			p, err := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, err, tc.sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{tc.want}, allLikeMatchers(p), tc.sql)
		}

		// Incompatible UCA columns in DISTINCT ORDER BY raise 1267.
		_, err := buildSingleStmt(mock, t, "SELECT DISTINCT u, p FROM r24_ai ORDER BY u LIKE p")
		require.Error(t, err)
		require.Contains(t, err.Error(), "Illegal mix of collations")
	})

	// 3. Astra R25-H2: Order-independent multi-branch set-op collation reduction & equal-width constants.
	t.Run("Astra_R25_H2_order_independent_set_ops_and_equal_width_const", func(t *testing.T) {
		// All 6 permutations of {p, LOWER(u), b} must resolve identically to binary LIKE.
		perms := [][3]string{
			{"p", "LOWER(u)", "b"},
			{"p", "b", "LOWER(u)"},
			{"LOWER(u)", "p", "b"},
			{"LOWER(u)", "b", "p"},
			{"b", "p", "LOWER(u)"},
			{"b", "LOWER(u)", "p"},
		}
		for _, perm := range perms {
			sql := fmt.Sprintf(
				"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT %s AS s FROM r24_ai UNION ALL SELECT %s FROM r24_ai UNION ALL SELECT %s FROM r24_ai) d WHERE a.v LIKE d.s",
				perm[0], perm[1], perm[2],
			)
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"like"}, allLikeMatchers(p), sql)
		}

		// Dropping b must raise 1267 in both branch orders.
		for _, sql := range []string{
			"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(u) FROM r24_ai) d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT LOWER(u) AS s FROM r24_ai UNION ALL SELECT p FROM r24_ai) d WHERE a.v LIKE d.s",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.Contains(t, err.Error(), "Illegal mix of collations", sql)
		}

		// Nested derived set-op boundary preserves real inner conflict (does not let outer b erase inner 1267).
		_, err := buildSingleStmt(mock, t,
			"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT inner_d.s FROM (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(u) FROM r24_ai) inner_d UNION ALL SELECT b FROM r24_ai) d WHERE a.v LIKE d.s")
		require.Error(t, err)
		require.Contains(t, err.Error(), "Illegal mix of collations")

		// Equal-width 12-char constant AND shorter constant stay weak rank 4 (do not demote AI/AI to legacy rank 2).
		for _, sql := range []string{
			"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT v FROM r24_ai UNION ALL SELECT 'a%%%%%%%%%%%') d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT p AS s FROM r24_ai UNION ALL SELECT v FROM r24_ai UNION ALL SELECT 'a%') d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r24_ai a CROSS JOIN (SELECT 'a%%%%%%%%%%%' AS s UNION ALL SELECT p FROM r24_ai UNION ALL SELECT v FROM r24_ai) d WHERE a.v LIKE d.s",
		} {
			p, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, allLikeMatchers(p), sql)
		}

		// Explicit rank 0 in a 3-way set-op beats competing implicit UCA branches.
		pExp3, err := buildSingleStmt(mock, t,
			"SELECT 'a' LIKE d.s FROM (SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(u) FROM r24_ai UNION ALL SELECT 'a' COLLATE utf8mb4_0900_as_cs) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pExp3)
		require.Equal(t, []string{"_unicode_ci_like:as_cs"}, rootProjectLikeMatchers(pExp3))

		// Top-level UNION ALL ... ORDER BY s LIKE 'a'.
		pTopOrder, err := buildSingleStmt(mock, t,
			"(SELECT p AS s FROM r24_ai UNION ALL SELECT LOWER(u) FROM r24_ai UNION ALL SELECT b FROM r24_ai) ORDER BY s LIKE 'a'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pTopOrder)
		require.Equal(t, []string{"like"}, allLikeMatchers(pTopOrder))
	})

	// 4. Astra R25-H3: Inferred parent string functions must still resolve nested scalar subqueries.
	t.Run("Astra_R25_H3_inferred_parent_scalar_subquery", func(t *testing.T) {
		pConc, err := buildSingleStmt(mock, t,
			"SELECT CONCAT(v, b) LIKE 'aa', CONCAT(v, (SELECT b FROM r24_ai WHERE id = 1)) LIKE 'aa', 'aa' LIKE CONCAT(v, (SELECT b FROM r24_ai WHERE id = 1)) FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pConc)
		require.Equal(t, []string{"like", "like", "like"}, rootProjectLikeMatchers(pConc))

		// Legacy-0 scalar column inside CONCAT(v, ...) must also demote inferred 255 back to binary LIKE.
		pPlain, err := buildSingleStmt(mock, t,
			"SELECT CONCAT(v, (SELECT x FROM r25_plain WHERE id = 1)) LIKE 'aa' FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pPlain)
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pPlain))

		// Derived-table wrapper around inferred CONCAT(v, (SELECT b ...)).
		pDerived, err := buildSingleStmt(mock, t,
			"SELECT d.x LIKE 'aa' FROM (SELECT CONCAT(v, (SELECT b FROM r24_ai WHERE id = 1)) AS x FROM r24_ai) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pDerived)
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pDerived))

		// Incompatible UCA scalar subquery inside CONCAT / IF raises 1267.
		for _, sql := range []string{
			"SELECT CONCAT(v, (SELECT u FROM r24_ai WHERE id = 1)) LIKE 'aa' FROM r24_ai",
			"SELECT IF(id = 1, (SELECT u FROM r24_ai WHERE id = 1), v) LIKE 'A' FROM r24_ai",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.Contains(t, err.Error(), "Illegal mix of collations", sql)
		}

		// IF value branch with binary scalar vs literal scalar vs explicit COLLATE.
		pIF, err := buildSingleStmt(mock, t,
			"SELECT IF(id = 1, (SELECT b FROM r24_ai WHERE id = 1), v) LIKE 'A', IF(id = 1, (SELECT 'a'), v) LIKE 'a', (CONCAT(v, (SELECT b FROM r24_ai WHERE id = 1)) COLLATE utf8mb4_0900_ai_ci) LIKE 'aa' FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pIF)
		require.Equal(t, []string{"like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pIF))

		// REGEXP_SUBSTR logical 0900_ai_ci domain must be preserved (not overwritten from lowered runtime args).
		pReg, err := buildSingleStmt(mock, t,
			"SELECT REGEXP_SUBSTR('Abc' COLLATE utf8mb4_0900_ai_ci, 'Abc', 1, 1, 'u') LIKE 'abc'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pReg)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pReg))
	})

	// 5. Astra R25-H4: Weak binary literals (0x61, b'...') stay weak rank 4 across scalar boundaries,
	// while true binary columns and CAST(... AS BINARY) keep strong rank 2.
	t.Run("Astra_R25_H4_scalar_weak_binary_literal", func(t *testing.T) {
		pWeak, err := buildSingleStmt(mock, t,
			"SELECT v LIKE 0x61, v LIKE (SELECT 0x61), (SELECT 0x61) LIKE v, v LIKE (SELECT b'01100001'), v LIKE (SELECT 'a') FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWeak)
		require.Equal(t, []string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pWeak))

		pStrong, err := buildSingleStmt(mock, t,
			"SELECT v LIKE (SELECT b FROM r24_ai WHERE id = 1), v LIKE (SELECT CAST(0x61 AS BINARY)), v LIKE (SELECT BINARY 'a'), v LIKE (SELECT vb FROM r25_plain WHERE id = 1) FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pStrong)
		require.Equal(t, []string{"like", "like", "like", "like"}, rootProjectLikeMatchers(pStrong))

		// Weak binary scalar subquery (SELECT 0xff) must insert UTF-8 validating cast under 0900_ai_ci.
		pVal, err := buildSingleStmt(mock, t, "SELECT v LIKE (SELECT 0xff) FROM r24_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pVal)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pVal))
		require.GreaterOrEqual(t, countPlanFuncOccurrences(pVal, "cast"), 1, "expected UTF-8 validation cast on weaker binary scalar subquery")
	})
}

type mockUserVarValueCompilerCtx struct {
	*mockUserVarCompilerCtx
}

func (m *mockUserVarValueCompilerCtx) ResolveUserVariableValueType(name string) (types.Type, vector.PrepareParamKind, uint8, bool, bool, error) {
	kind, identity, tracked, err := m.ResolveUserVariableType(name)
	if err != nil {
		return types.T_any.ToType(), vector.PrepareParamNone, 0, tracked, false, err
	}
	return types.T_varchar.ToType(), kind, identity, tracked, false, nil
}

func TestR26DualReviewLikeClosures(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	registerDDL := func(tableName, ddl string, tblID uint64) *planpb.TableDef {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.DbId = 70
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[tableName] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: tableName}
		mock.ctxt.tables[tableName] = td
		return td
	}

	likeMatcherInExpr := func(e *planpb.Expr) string {
		var found string
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found != "" {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil {
					switch fn.Func.ObjName {
					case "like", "_uca0900_ai_ci_like":
						found = fn.Func.ObjName
						return
					case "_unicode_ci_like":
						if len(fn.Args) == 4 && fn.Args[3].GetLit() != nil && fn.Args[3].GetLit().GetBval() {
							found = "_unicode_ci_like:as_cs"
						} else {
							found = "_unicode_ci_like:uni"
						}
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		walk(e)
		return found
	}

	rootProjectLikeMatchers := func(p *planpb.Plan) []string {
		qry := p.GetQuery()
		if qry == nil {
			qry = p.GetDcl().GetPrepare().GetPlan().GetQuery()
		}
		require.NotNil(t, qry)
		require.NotEmpty(t, qry.Steps)
		root := qry.Nodes[qry.Steps[len(qry.Steps)-1]]
		var out []string
		for _, proj := range root.ProjectList {
			out = append(out, likeMatcherInExpr(proj))
		}
		return out
	}

	allLikeMatchers := func(p *planpb.Plan) []string {
		qry := p.GetQuery()
		if qry == nil {
			qry = p.GetDcl().GetPrepare().GetPlan().GetQuery()
		}
		var found []string
		seen := make(map[string]bool)
		add := func(m string) {
			if m != "" && !seen[m] {
				seen[m] = true
				found = append(found, m)
			}
		}
		for _, n := range qry.GetNodes() {
			for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList} {
				for _, e := range list {
					add(likeMatcherInExpr(e))
				}
			}
			for _, ob := range n.OrderBy {
				add(likeMatcherInExpr(ob.GetExpr()))
			}
		}
		return found
	}

	registerDDL("r25_ai",
		"CREATE TABLE r25_ai ("+
			"id INT PRIMARY KEY, "+
			"p VARCHAR(12), "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, "+
			"b VARCHAR(12) COLLATE utf8mb4_bin, "+
			"u VARCHAR(12) COLLATE utf8mb4_unicode_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9261)

	// 1. Astra R26-H1: Weak binary constant stays weak across multi-layer projections & derived tables.
	t.Run("Astra_R26_H1_weak_binary_across_projections", func(t *testing.T) {
		pWeak, err := buildSingleStmt(mock, t,
			"SELECT v LIKE CONCAT(0x61, ''), "+
				"v LIKE (SELECT CONCAT(0x61, '')), "+
				"v LIKE (SELECT x FROM (SELECT CONCAT(0x61, '') AS x) d), "+
				"(SELECT x FROM (SELECT CONCAT(0x61, '') AS x) d) LIKE v, "+
				"v LIKE (SELECT y FROM (SELECT x AS y FROM (SELECT CONCAT(0x61, '') AS x) d1) d2) "+
				"FROM r25_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWeak)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pWeak))

		// Invalid UTF-8 across multi-layer projection retains UTF-8 validation cast with a binary-OID input on pattern arg.
		for _, sql := range []string{
			"SELECT v LIKE (SELECT x FROM (SELECT CONCAT(0xff, '') AS x) d) FROM r25_ai",
			"SELECT v LIKE (SELECT x FROM (SELECT 0xff AS x) d) FROM r25_ai",
		} {
			pVal, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pVal)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pVal), sql)
			root := pVal.GetQuery().Nodes[pVal.GetQuery().Steps[len(pVal.GetQuery().Steps)-1]]
			likeFn := root.ProjectList[0].GetF()
			require.NotNil(t, likeFn, sql)
			require.Equal(t, "_uca0900_ai_ci_like", likeFn.Func.ObjName, sql)
			patCast := likeFn.Args[1].GetF()
			require.NotNil(t, patCast, "expected validating cast on LIKE pattern in %s", sql)
			require.Equal(t, "cast", patCast.Func.ObjName, sql)
			require.Equal(t, uint32(types.CharsetUTF8), patCast.Args[1].Typ.EnumEncoding, sql)
			innerOID := types.T(patCast.Args[0].Typ.Id)
			require.True(t, innerOID == types.T_blob || innerOID == types.T_varbinary || innerOID == types.T_binary,
				"expected binary-OID input to UTF-8 cast in %s, got %v", sql, innerOID)
		}

		// Strong binary controls stay binary across projections.
		pStrong, err := buildSingleStmt(mock, t,
			"SELECT v LIKE (SELECT x FROM (SELECT b AS x FROM r25_ai WHERE id = 1) d), "+
				"v LIKE (SELECT x FROM (SELECT CAST(0x61 AS BINARY) AS x) d) FROM r25_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pStrong)
		require.Equal(t, []string{"like", "like"}, rootProjectLikeMatchers(pStrong))
	})

	// 2. Neon R26-H1 + Astra R26-H2: User variable & unknown ? parameter coercibility in direct & PREPARE scalar queries.
	t.Run("Neon_R26_H1_Astra_R26_H2_user_var_and_param_coercibility", func(t *testing.T) {
		uvCtx := &mockUserVarValueCompilerCtx{
			mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
				CompilerContext: mock.CurrentContext(),
				vars: map[string]struct {
					kind     vector.PrepareParamKind
					identity uint8
				}{
					"r22_gen": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
					"r26_s":   {kind: vector.PrepareParamNone, identity: 0},
				},
			},
		}
		buildUV := func(sql string) (*planpb.Plan, error) {
			stmts, pErr := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, pErr, sql)
			defer stmts[0].Free()
			return BuildPlan(uvCtx, stmts[0], false)
		}

		// Plain string user variable @r26_s keeps coercibility 4 across scalar subquery & CONCAT.
		pPlainVar, err := buildUV(
			"SELECT v LIKE (SELECT @r26_s), (SELECT @r26_s) LIKE v, CONCAT(v, (SELECT @r26_s)) LIKE 'aa', p LIKE (SELECT @r26_s) FROM r25_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pPlainVar)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pPlainVar))

		// Both direct and PREPARE scalar consumption of @r22_gen (general_ci) against v (0900_ai_ci) raise 1267.
		for _, sql := range []string{
			"SELECT v LIKE (SELECT @r22_gen) FROM r25_ai",
			"PREPARE r26_uv FROM 'SELECT v LIKE (SELECT @r22_gen) FROM r25_ai'",
			"PREPARE r26_uv2 FROM 'SELECT v LIKE (SELECT x FROM (SELECT @r22_gen AS x) d) FROM r25_ai'",
			"PREPARE r26_uv_rev FROM 'SELECT (SELECT @r22_gen) LIKE v FROM r25_ai'",
		} {
			_, uvErr := buildUV(sql)
			require.Error(t, uvErr, sql)
			require.Contains(t, uvErr.Error(), "Illegal mix of collations", sql)
		}

		// Explicit COLLATE on PREPARE scalar variable still overrides cleanly.
		pPrepOv, err := buildUV("PREPARE r26_uv_ov FROM 'SELECT v LIKE ((SELECT @r22_gen) COLLATE utf8mb4_0900_ai_ci) FROM r25_ai'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pPrepOv)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pPrepOv))

		// Unknown ? parameters stay unknown across transparent scalar/derived projections.
		pParam, err := buildUV(
			"PREPARE r26_p FROM 'SELECT CONCAT(v, ?) LIKE ''aa'', CONCAT(v, (SELECT ?)) LIKE ''aa'', ''aa'' LIKE CONCAT(v, (SELECT ?)), CONCAT(v, (SELECT x FROM (SELECT ? AS x) d)) LIKE ''aa'' FROM r25_ai'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pParam)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pParam))
	})

	// 3. Astra R26-H3: Nested set-op conflict is preserved symmetrically even when b (Scale=1) is on the left.
	t.Run("Astra_R26_H3_nested_set_op_b_on_left_preserves_inner_1267", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT b AS s FROM r25_ai UNION ALL SELECT i.s FROM (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) i) d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT i.s FROM (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) i UNION ALL SELECT b FROM r25_ai) d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT b AS s FROM r25_ai UNION ALL (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai)) d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r25_ai a CROSS JOIN ((SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) UNION ALL SELECT b FROM r25_ai) d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT b AS s FROM r25_ai INTERSECT SELECT i.s FROM (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) i) d WHERE a.v LIKE d.s",
			"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT b AS s FROM r25_ai EXCEPT SELECT i.s FROM (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) i) d WHERE a.v LIKE d.s",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.Contains(t, err.Error(), "Illegal mix of collations", sql)
		}

		// Flat 3-branch set-op with b on the left still lets b break the same-level tie.
		pFlat, err := buildSingleStmt(mock, t,
			"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT b AS s FROM r25_ai UNION ALL SELECT p FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) d WHERE a.v LIKE d.s")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pFlat)
		require.Equal(t, []string{"like"}, allLikeMatchers(pFlat))

		// Explicit rank-0 COLLATE on outer d.s still overrides.
		pExp, err := buildSingleStmt(mock, t,
			"SELECT d.s FROM r25_ai a CROSS JOIN (SELECT b AS s FROM r25_ai UNION ALL SELECT i.s FROM (SELECT p AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) i) d WHERE a.v LIKE (d.s COLLATE utf8mb4_0900_ai_ci)")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pExp)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, allLikeMatchers(pExp))
	})

	// 4. Astra R26-H4: Single-level functions & flat set-ops resolve scalar binary tiebreakers before synthesizing 1267.
	t.Run("Astra_R26_H4_deferred_conflict_with_scalar_binary_tiebreaker", func(t *testing.T) {
		pConc, err := buildSingleStmt(mock, t,
			"SELECT CONCAT(v, u, b) LIKE 'aaa', "+
				"CONCAT(v, u, (SELECT b FROM r25_ai WHERE id = 1)) LIKE 'aaa', "+
				"'aaa' LIKE CONCAT(v, u, (SELECT b FROM r25_ai WHERE id = 1)), "+
				"CONCAT((SELECT b FROM r25_ai WHERE id = 1), v, u) LIKE 'aaa', "+
				"COALESCE(v, u, (SELECT b FROM r25_ai WHERE id = 1)) LIKE 'a', "+
				"CASE WHEN id = 1 THEN v WHEN id = 2 THEN u ELSE (SELECT b FROM r25_ai WHERE id = 1) END LIKE 'a' "+
				"FROM r25_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pConc)
		require.Equal(t, []string{"like", "like", "like", "like", "like", "like"}, rootProjectLikeMatchers(pConc))

		// Derived projection wrapping deferred CONCAT(v, u, (SELECT b ...)) and CONCAT((SELECT b ...), '') preserves strong binary rank 2.
		pDerH4, err := buildSingleStmt(mock, t,
			"SELECT d.x LIKE 'aaa' FROM (SELECT CONCAT(v, u, (SELECT b FROM r25_ai WHERE id = 1)) AS x FROM r25_ai) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pDerH4)
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pDerH4))

		pDerBin, err := buildSingleStmt(mock, t,
			"SELECT v LIKE d.x FROM r25_ai CROSS JOIN (SELECT CONCAT((SELECT b FROM r25_ai WHERE id = 1), '') AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pDerBin)
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pDerBin))

		// Flat 3-branch UNION ALL with scalar binary tiebreaker in every position.
		for _, sql := range []string{
			"SELECT d.s LIKE 'a' FROM (SELECT v AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai UNION ALL SELECT (SELECT b FROM r25_ai WHERE id = 1)) d",
			"SELECT d.s LIKE 'a' FROM (SELECT (SELECT b FROM r25_ai WHERE id = 1) AS s UNION ALL SELECT v FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) d",
			"SELECT d.s LIKE 'a' FROM (SELECT v AS s FROM r25_ai UNION ALL SELECT (SELECT b FROM r25_ai WHERE id = 1) UNION ALL SELECT LOWER(u) FROM r25_ai) d",
		} {
			pU, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pU)
			require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pU), sql)
		}

		// Real conflicts without a same-level binary tiebreaker (and real nested CONCAT conflicts) still raise 1267.
		for _, sql := range []string{
			"SELECT CONCAT(v, u) LIKE 'aa' FROM r25_ai",
			"SELECT CONCAT(CONCAT(v, u), (SELECT b FROM r25_ai WHERE id = 1)) LIKE 'aaa' FROM r25_ai",
			"SELECT d.s LIKE 'a' FROM (SELECT v AS s FROM r25_ai UNION ALL SELECT LOWER(u) FROM r25_ai) d",
		} {
			_, err := buildSingleStmt(mock, t, sql)
			require.Error(t, err, sql)
			require.Contains(t, err.Error(), "Illegal mix of collations", sql)
		}
	})

	// 5. Astra R26-M1: Wide set-op across two 256-column tables must cache parsed table DDL per table (O(tables), not O(W^2)).
	t.Run("Astra_R26_M1_wide_set_op_cached_ddl", func(t *testing.T) {
		buildWideDDL := func(name string, width int) string {
			var sb strings.Builder
			sb.WriteString("CREATE TABLE ")
			sb.WriteString(name)
			sb.WriteString(" (id INT PRIMARY KEY")
			for i := 1; i <= width; i++ {
				fmt.Fprintf(&sb, ", c%d VARCHAR(12)", i)
			}
			sb.WriteString(") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
			return sb.String()
		}
		registerDDL("r26_w1", buildWideDDL("r26_w1", 256), 9262)
		registerDDL("r26_w2", buildWideDDL("r26_w2", 256), 9263)

		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		pWide, err := buildSingleStmt(mock, t, "SELECT * FROM r26_w1 UNION ALL SELECT * FROM r26_w2")
		runtime.ReadMemStats(&after)
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWide)
		allocBytes := after.TotalAlloc - before.TotalAlloc
		require.Less(t, allocBytes, uint64(32<<20),
			"256-column 2-table UNION ALL allocated %d bytes (expected per-table DDL cache, not 512 reparses)", allocBytes)
	})

	// 6. Astra R26-L1: Defensive nil Args[1] and self-referential Node_PROJECT cycle guards on malformed plans.
	t.Run("Astra_R26_L1_malformed_plan_guards", func(t *testing.T) {
		b := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, false)
		colTyp := planpb.Type{Id: int32(types.T_varchar), Width: 12}
		ucaTyp := planpb.Type{Id: int32(types.T_varchar), Width: 12, EnumEncoding: uca0900AICollation}
		selfCol := &planpb.Expr{Typ: ucaTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 55, ColPos: 0}}}
		b.qry.Nodes = []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_PROJECT, BindingTags: []int32{55}, ProjectList: []*planpb.Expr{selfCol}},
		}
		b.tag2NodeID = map[int32]int32{55: 0}

		// Implicit cast with nil Args[1] must not panic.
		t.Run("nil_cast_arg1", func(t *testing.T) {
			nilArg1Cast := &planpb.Expr{
				Typ: colTyp,
				Expr: &planpb.Expr_F{F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "cast"},
					Args: []*planpb.Expr{{Typ: colTyp, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "a"}}}}, nil},
				}},
			}
			subj := &planpb.Expr{Typ: ucaTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 99, ColPos: 0}}}
			require.NotPanics(t, func() {
				_, rwErr := rewriteEnumTextComparison(t.Context(), "like", []*planpb.Expr{subj, nilArg1Cast}, nil, b)
				require.NoError(t, rwErr)
			})
		})

		// Self-referential Node_PROJECT cycle on non-legacy ColRef must terminate promptly without looping.
		t.Run("self_project_cycle", func(t *testing.T) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = rewriteEnumTextComparison(t.Context(), "like", []*planpb.Expr{selfCol, makePlan2StringConstExprWithType("a")}, nil, b)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("self-referential Node_PROJECT cycle in sourceUserVariable did not terminate")
			}
		})
	})
}

func TestR27AstraCompositionalClosures(t *testing.T) {
	mock := newCollationU0000Mock(t)

	registerDDL := func(tableName, ddl string, tblID uint64) *TableDef {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		td.DbId = 70
		td.TableType = catalog.SystemOrdinaryRel
		td.Name2ColIndex = make(map[string]int32, len(td.Cols))
		for i, col := range td.Cols {
			if col.Primary {
				col.Typ.NotNullable = true
			}
			td.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.objects[tableName] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: tableName}
		mock.ctxt.tables[tableName] = td
		return td
	}

	buildWithCtx := func(compCtx CompilerContext, sql string) (*planpb.Plan, error) {
		stmts, pErr := parsers.Parse(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, pErr, sql)
		defer stmts[0].Free()
		return BuildPlan(compCtx, stmts[0], false)
	}

	likeMatcherInExpr := func(e *planpb.Expr) string {
		var found string
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found != "" {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil {
					switch fn.Func.ObjName {
					case "like", "_uca0900_ai_ci_like":
						found = fn.Func.ObjName
						return
					case "_unicode_ci_like":
						if len(fn.Args) == 4 && fn.Args[3].GetLit() != nil && fn.Args[3].GetLit().GetBval() {
							found = "_unicode_ci_like:as_cs"
						} else {
							found = "_unicode_ci_like:uni"
						}
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		walk(e)
		return found
	}

	rootProjectLikeMatchers := func(p *planpb.Plan) []string {
		qry := p.GetQuery()
		if qry == nil {
			qry = p.GetDcl().GetPrepare().GetPlan().GetQuery()
		}
		require.NotNil(t, qry)
		require.NotEmpty(t, qry.Steps)
		root := qry.Nodes[qry.Steps[len(qry.Steps)-1]]
		var out []string
		for _, proj := range root.ProjectList {
			out = append(out, likeMatcherInExpr(proj))
		}
		return out
	}

	exprHasValidatingUTF8CastFromBinary := func(e *planpb.Expr) bool {
		found := false
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil && fn.Func.ObjName == "cast" && len(fn.Args) == 2 &&
					fn.Args[1] != nil && fn.Args[1].Typ.EnumEncoding == uint32(types.CharsetUTF8) && fn.Args[0] != nil {
					inOID := types.T(fn.Args[0].Typ.Id)
					if inOID == types.T_blob || inOID == types.T_varbinary || inOID == types.T_binary {
						found = true
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		walk(e)
		return found
	}

	planContainsFunc := func(p *planpb.Plan, name string) bool {
		qry := p.GetQuery()
		if qry == nil {
			qry = p.GetDcl().GetPrepare().GetPlan().GetQuery()
		}
		if qry == nil {
			return false
		}
		found := false
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil && fn.Func.ObjName == name {
					found = true
					return
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		for _, n := range qry.Nodes {
			for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList, n.GroupBy, n.AggList} {
				for _, e := range list {
					walk(e)
				}
			}
		}
		return found
	}

	registerDDL("r27_ai",
		"CREATE TABLE r27_ai ("+
			"id INT PRIMARY KEY, "+
			"p VARCHAR(12), "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, "+
			"b VARCHAR(12) COLLATE utf8mb4_bin, "+
			"u VARCHAR(12) COLLATE utf8mb4_unicode_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9271)
	registerDDL("r27_bytes",
		"CREATE TABLE r27_bytes (k VARBINARY(12))",
		9272)

	// 1. Astra R27-H1: Unknown ? params through all-unknown funcs, scalar/derived projections,
	// set-op branches, and SQL UDFs stay unknown instead of becoming legacy/2 tiebreakers.
	t.Run("Astra_R27_H1_unknown_param_stays_unknown_across_funcs_and_projections", func(t *testing.T) {
		pQ1, err := buildSingleStmt(mock, t,
			"PREPARE r27_q1 FROM 'SELECT v LIKE CONCAT(?, ?), v LIKE (SELECT CONCAT(?, ?)), (SELECT CONCAT(?, ?)) LIKE v, v LIKE (SELECT LOWER(?)) FROM r27_ai'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pQ1)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pQ1))

		pQ2, err := buildSingleStmt(mock, t,
			"PREPARE r27_q2 FROM 'SELECT v LIKE d.x, d.x LIKE v, p LIKE d.x FROM r27_ai CROSS JOIN (SELECT ? AS x) d'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pQ2)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pQ2))

		pSetP, err := buildSingleStmt(mock, t,
			"PREPARE r27_set_p FROM 'SELECT v LIKE d.s, d.s LIKE v FROM r27_ai CROSS JOIN (SELECT ? AS s UNION ALL SELECT CONCAT(?, ?)) d'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pSetP)
		require.Equal(t, []string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pSetP))

		udfCtx := &sqlUdfMockCompilerContext{MockCompilerContext: &mock.ctxt}
		pUdfP, err := buildWithCtx(udfCtx,
			"PREPARE r27_udf_p FROM 'SELECT v LIKE f_identity(?), f_identity(?) LIKE v FROM r27_ai'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pUdfP)
		require.Equal(t, []string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pUdfP))

		// Unknown param wrappers must NEVER break a real v vs u 1267 tie.
		for _, sql := range []string{
			"PREPARE r27_q3 FROM 'SELECT CONCAT(v, u, (SELECT CONCAT(?, ?))) LIKE ''aaa'' FROM r27_ai'",
			"PREPARE r27_q3_low FROM 'SELECT CONCAT(v, u, (SELECT LOWER(?))) LIKE ''aaa'' FROM r27_ai'",
			"PREPARE r27_q3_der FROM 'SELECT CONCAT(v, u, d.x) LIKE ''aaa'' FROM r27_ai CROSS JOIN (SELECT ? AS x) d'",
			"PREPARE r27_q3_set FROM 'SELECT CONCAT(v, u, d.s) LIKE ''aaa'' FROM r27_ai CROSS JOIN (SELECT ? AS s UNION ALL SELECT CONCAT(?, ?)) d'",
		} {
			_, qErr := buildSingleStmt(mock, t, sql)
			require.Error(t, qErr, sql)
			require.Contains(t, qErr.Error(), "Illegal mix of collations", sql)
		}
		_, udfConflictErr := buildWithCtx(udfCtx,
			"PREPARE r27_q3_udf FROM 'SELECT CONCAT(v, u, f_identity(?)) LIKE ''aaa'' FROM r27_ai'")
		require.Error(t, udfConflictErr)
		require.Contains(t, udfConflictErr.Error(), "Illegal mix of collations")

		// Explicit COLLATE on ? still wins at rank 0.
		pExpParam, err := buildSingleStmt(mock, t,
			"PREPARE r27_exp_p FROM 'SELECT v LIKE (d.x COLLATE utf8mb4_bin), v LIKE (? COLLATE utf8mb4_bin) FROM r27_ai CROSS JOIN (SELECT ? AS x) d'")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pExpParam)
		require.Equal(t, []string{"like", "like"}, rootProjectLikeMatchers(pExpParam))
	})

	// 2. Astra R27-H2: Table-default UCA columns (p) and scalar-function-wrapped user vars
	// resolve the real variable domain instead of trusting placeholder rank-4 metadata.
	t.Run("Astra_R27_H2_table_default_and_scalar_func_user_var_domain", func(t *testing.T) {
		uvCtx := &mockUserVarValueCompilerCtx{
			mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
				CompilerContext: mock.CurrentContext(),
				vars: map[string]struct {
					kind     vector.PrepareParamKind
					identity uint8
				}{
					"r27_bin":   {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationUTF8Bin)},
					"r27_gen":   {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
					"r27_plain": {kind: vector.PrepareParamNone, identity: 0},
					"r27_num":   {kind: vector.PrepareParamInteger, identity: 0},
				},
			},
		}

		// utf8mb4_bin variable wins symmetrically on both v and inherited table-default p.
		pBin, err := buildWithCtx(uvCtx,
			"SELECT v LIKE (SELECT @r27_bin), p LIKE (SELECT @r27_bin), (SELECT @r27_bin) LIKE p, p LIKE @r27_bin, p LIKE (SELECT CONCAT(@r27_bin, '')) FROM r27_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pBin)
		require.Equal(t, []string{"like", "like", "like", "like", "like"}, rootProjectLikeMatchers(pBin))

		// Plain coercible & non-string user variables remain weaker than both v and p.
		pWeakVar, err := buildWithCtx(uvCtx,
			"SELECT v LIKE (SELECT @r27_plain), p LIKE (SELECT @r27_plain), p LIKE (SELECT CONCAT(@r27_plain, '')), p LIKE (SELECT @r27_num) FROM r27_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWeakVar)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pWeakVar))

		// general_ci variable conflicts (1267) across v, p, PREPARE, scalar CONCAT, and derived UNION.
		for _, sql := range []string{
			"SELECT v LIKE (SELECT @r27_gen) FROM r27_ai",
			"SELECT p LIKE (SELECT @r27_gen) FROM r27_ai",
			"SELECT (SELECT @r27_gen) LIKE p FROM r27_ai",
			"SELECT p LIKE @r27_gen FROM r27_ai",
			"PREPARE r27_q4 FROM 'SELECT p LIKE (SELECT @r27_gen) FROM r27_ai'",
			"SELECT v LIKE CONCAT(@r27_gen, '') FROM r27_ai",
			"SELECT v LIKE (SELECT CONCAT(@r27_gen, '')) FROM r27_ai",
			"SELECT p LIKE (SELECT CONCAT(@r27_gen, '')) FROM r27_ai",
			"SELECT (SELECT CONCAT(@r27_gen, '')) LIKE p FROM r27_ai",
			"SELECT v LIKE d.s FROM r27_ai CROSS JOIN (SELECT @r27_gen AS s UNION ALL SELECT '') d",
			"SELECT p LIKE d.s FROM r27_ai CROSS JOIN (SELECT @r27_gen AS s UNION ALL SELECT '') d",
			"SELECT d.s LIKE 'a' FROM (SELECT p AS s FROM r27_ai UNION ALL SELECT @r27_gen) d",
		} {
			_, uvErr := buildWithCtx(uvCtx, sql)
			require.Error(t, uvErr, sql)
			require.Contains(t, uvErr.Error(), "Illegal mix of collations", sql)
		}

		// Set-op combining table-default UCA p with utf8mb4_bin variable resolves binary in Pass 2.
		pSetBin, err := buildWithCtx(uvCtx,
			"SELECT d.s LIKE 'a' FROM (SELECT p AS s FROM r27_ai UNION SELECT @r27_bin) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pSetBin)
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pSetBin))

		// Explicit COLLATE override on scalar variable still wins.
		pOv, err := buildWithCtx(uvCtx,
			"SELECT p LIKE ((SELECT @r27_gen) COLLATE utf8mb4_0900_ai_ci), v LIKE ((SELECT CONCAT(@r27_gen, '')) COLLATE utf8mb4_0900_ai_ci) FROM r27_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pOv)
		require.Equal(t, []string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pOv))
	})

	// 3. Astra R27-H3: Binary OIDs do not short-circuit before tracing ColRef/CorrColRef & Expr_F.
	t.Run("Astra_R27_H3_binary_oid_provenance_and_blob_parent_func", func(t *testing.T) {
		// _binary 0x61 stays weak across scalar & derived VARBINARY projections.
		pWeakBin, err := buildSingleStmt(mock, t,
			"SELECT v LIKE (SELECT _binary 0x61), "+
				"v LIKE (SELECT x FROM (SELECT _binary 0x61 AS x) d), "+
				"p LIKE (SELECT x FROM (SELECT _binary 0x61 AS x) d), "+
				"(SELECT x FROM (SELECT _binary 0x61 AS x) d) LIKE v "+
				"FROM r27_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pWeakBin)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pWeakBin))

		// _binary 0xff across derived projection keeps validating UTF-8 cast with binary-OID input.
		pBadBin, err := buildSingleStmt(mock, t,
			"SELECT v LIKE (SELECT x FROM (SELECT _binary 0xff AS x) d) FROM r27_ai")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pBadBin)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pBadBin))
		badRoot := pBadBin.GetQuery().Nodes[pBadBin.GetQuery().Steps[len(pBadBin.GetQuery().Steps)-1]]
		require.True(t, exprHasValidatingUTF8CastFromBinary(badRoot.ProjectList[0].GetF().Args[1]),
			"expected validating UTF-8 cast on derived _binary 0xff pattern")

		// Real VARBINARY column k and explicit CAST(0x61 AS BINARY) remain strong rank-2 binary.
		pStrong, err := buildSingleStmt(mock, t,
			"SELECT v LIKE (SELECT k FROM r27_bytes), "+
				"v LIKE (SELECT x FROM (SELECT k AS x FROM r27_bytes) d), "+
				"v LIKE (SELECT x FROM (SELECT CAST(0x61 AS BINARY) AS x) d), "+
				"CONCAT(v, u, k) LIKE 'aaa', "+
				"CONCAT(v, u, (SELECT k FROM r27_bytes)) LIKE 'aaa' "+
				"FROM r27_ai CROSS JOIN r27_bytes")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pStrong)
		require.Equal(t, []string{"like", "like", "like", "like", "like"}, rootProjectLikeMatchers(pStrong))

		// Nested CONCAT(CONCAT(v, u), ...) and weak _binary 0x61 MUST still raise 1267.
		for _, sql := range []string{
			"SELECT CONCAT(CONCAT(v, u), (SELECT k FROM r27_bytes)) LIKE 'aaa' FROM r27_ai",
			"SELECT CONCAT(v, u, (SELECT _binary 0x61)) LIKE 'aaa' FROM r27_ai",
			"SELECT CONCAT(v, u, (SELECT x FROM (SELECT _binary 0x61 AS x) d)) LIKE 'aaa' FROM r27_ai",
		} {
			_, cErr := buildSingleStmt(mock, t, sql)
			require.Error(t, cErr, sql)
			require.Contains(t, cErr.Error(), "Illegal mix of collations", sql)
		}
	})

	// 4. Astra R27-H4: Unified set-op physical dedup keys, weak binary branch coercion,
	// and mixed string-function weak-input validation (preserving conditional branch laziness).
	t.Run("Astra_R27_H4_set_op_physical_key_and_mixed_func_weak_binary", func(t *testing.T) {
		// UNION / INTERSECT / EXCEPT with derived weak binary literals materialize _uca0900_ai_ci_key.
		for _, sql := range []string{
			"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai UNION SELECT 0x61) d",
			"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai UNION SELECT x FROM (SELECT 0x61 AS x) z) d",
			"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai UNION SELECT x FROM (SELECT _binary 0x61 AS x) z) d",
			"SELECT d.s, d.s LIKE 'a' FROM (SELECT p AS s FROM r27_ai UNION SELECT x FROM (SELECT 0x61 AS x) z) d",
			"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai INTERSECT SELECT x FROM (SELECT 0x61 AS x) z) d",
			"SELECT d.s, d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai EXCEPT SELECT x FROM (SELECT 0x61 AS x) z) d",
		} {
			pSet, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pSet)
			require.True(t, planContainsFunc(pSet, "_uca0900_ai_ci_key"),
				"expected physical _uca0900_ai_ci_key for set op in %s", sql)
			require.Equal(t, []string{"", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pSet), sql)
		}

		// UNION ALL with derived 0xff / _binary 0xff inserts validating UTF-8 cast in the binary branch.
		for _, sql := range []string{
			"SELECT d.s LIKE '_' FROM (SELECT v AS s FROM r27_ai UNION ALL SELECT x FROM (SELECT 0xff AS x) z) d",
			"SELECT d.s LIKE '_' FROM (SELECT v AS s FROM r27_ai UNION ALL SELECT x FROM (SELECT _binary 0xff AS x) z) d",
			"SELECT d.s LIKE '_' FROM (SELECT p AS s FROM r27_ai UNION ALL SELECT x FROM (SELECT 0xff AS x) z) d",
		} {
			pUAll, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pUAll)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pUAll), sql)
			hasBranchCast := false
			for _, n := range pUAll.GetQuery().Nodes {
				if n.NodeType == planpb.Node_PROJECT {
					for _, pe := range n.ProjectList {
						if exprHasValidatingUTF8CastFromBinary(pe) {
							hasBranchCast = true
						}
					}
				}
			}
			require.True(t, hasBranchCast, "expected validating UTF-8 cast on derived 0xff UNION ALL branch in %s", sql)
		}

		// Mixed collated CONCAT & conditional IF/CASE/COALESCE validate weak binary inputs inside the branch.
		for _, sql := range []string{
			"SELECT v LIKE CONCAT(v, d.x) FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d",
			"SELECT v LIKE CONCAT(v, d.x) FROM r27_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
			"SELECT d.s LIKE '_' FROM (SELECT CONCAT(p, z.x) AS s FROM r27_ai CROSS JOIN (SELECT 0xff AS x) z) d",
		} {
			pConc, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, pConc)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pConc), sql)
			hasCast := false
			for _, n := range pConc.GetQuery().Nodes {
				for _, pe := range n.ProjectList {
					if exprHasValidatingUTF8CastFromBinary(pe) {
						hasCast = true
					}
				}
			}
			require.True(t, hasCast, "expected validating UTF-8 cast on CONCAT weak binary arg in %s", sql)
		}

		pIf, err := buildSingleStmt(mock, t,
			"SELECT v LIKE IF(id = 1, v, d.x) FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pIf)
		require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pIf))
		ifRoot := pIf.GetQuery().Nodes[pIf.GetQuery().Steps[len(pIf.GetQuery().Steps)-1]]
		ifFn := ifRoot.ProjectList[0].GetF().Args[1].GetF()
		require.NotNil(t, ifFn)
		require.Equal(t, "if", ifFn.Func.ObjName)
		require.False(t, exprHasValidatingUTF8CastFromBinary(ifFn.Args[1]), "true branch v must stay uncast")
		require.True(t, exprHasValidatingUTF8CastFromBinary(ifFn.Args[2]), "false branch d.x must carry lazy validating UTF-8 cast")

		// CASE / COALESCE with derived 0xff and list-based IN also receive lazy validating UTF-8 casts.
		pCase, err := buildSingleStmt(mock, t,
			"SELECT v LIKE CASE WHEN id = 1 THEN v ELSE d.x END, v LIKE COALESCE(v, d.x) FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCase)
		require.Equal(t, []string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pCase))
		caseRoot := pCase.GetQuery().Nodes[pCase.GetQuery().Steps[len(pCase.GetQuery().Steps)-1]]
		caseFn := caseRoot.ProjectList[0].GetF().Args[1].GetF()
		require.NotNil(t, caseFn)
		require.Equal(t, "case", caseFn.Func.ObjName)
		require.False(t, exprHasValidatingUTF8CastFromBinary(caseFn.Args[1]), "selected CASE arm v must stay uncast")
		require.True(t, exprHasValidatingUTF8CastFromBinary(caseFn.Args[2]), "else CASE arm d.x must carry lazy validating UTF-8 cast")

		pInList, err := buildSingleStmt(mock, t,
			"SELECT v IN (CONCAT(v, d.x), 'a') FROM r27_ai CROSS JOIN (SELECT 0xff AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pInList)
		inRoot := pInList.GetQuery().Nodes[pInList.GetQuery().Steps[len(pInList.GetQuery().Steps)-1]]
		require.True(t, exprHasValidatingUTF8CastFromBinary(inRoot.ProjectList[0]))

		// Explicit collated branch against derived _binary literal upgrades target type from BLOB to VARCHAR with UCA key.
		pBinUnionExp, err := buildSingleStmt(mock, t,
			"SELECT d.s, d.s LIKE 'a' FROM (SELECT x AS s FROM (SELECT _binary 0x61 AS x) z UNION SELECT 'A' COLLATE utf8mb4_0900_ai_ci) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pBinUnionExp)
		require.True(t, planContainsFunc(pBinUnionExp, "_uca0900_ai_ci_key"))
		require.Equal(t, []string{"", "_uca0900_ai_ci_like"}, rootProjectLikeMatchers(pBinUnionExp))

		// Strong binary VARBINARY column k inside UNION / CONCAT stays binary (no UCA key, no UTF-8 cast).
		pStrongSet, err := buildSingleStmt(mock, t,
			"SELECT d.s LIKE 'a' FROM (SELECT v AS s FROM r27_ai UNION SELECT k FROM r27_bytes) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pStrongSet)
		require.False(t, planContainsFunc(pStrongSet, "_uca0900_ai_ci_key"))
		require.Equal(t, []string{"like"}, rootProjectLikeMatchers(pStrongSet))
	})
}

type countingUserVarCompilerCtx struct {
	*mockUserVarValueCompilerCtx
	resolveCalls int
}

func (c *countingUserVarCompilerCtx) ResolveUserVariableType(name string) (vector.PrepareParamKind, uint8, bool, error) {
	c.resolveCalls++
	return c.mockUserVarValueCompilerCtx.ResolveUserVariableType(name)
}

func TestR28UnifiedCollationInvariants(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	registerDDL := func(name, ddl string, tblID uint64) {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}

	buildWithCtx := func(compCtx CompilerContext, sql string) (*planpb.Plan, error) {
		t.Helper()
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		return BuildPlan(compCtx, stmt, false)
	}

	rootProjectLikeMatchers := func(p *planpb.Plan) []string {
		qry := p.GetQuery()
		if qry == nil {
			qry = p.GetDcl().GetPrepare().GetPlan().GetQuery()
		}
		require.NotNil(t, qry)
		root := qry.Nodes[qry.Steps[len(qry.Steps)-1]]
		out := make([]string, 0, len(root.ProjectList))
		for _, proj := range root.ProjectList {
			matched := ""
			var walk func(*planpb.Expr)
			walk = func(cur *planpb.Expr) {
				if cur == nil || matched != "" {
					return
				}
				if fn := cur.GetF(); fn != nil && fn.Func != nil {
					switch fn.Func.ObjName {
					case "like", "_uca0900_ai_ci_like":
						matched = fn.Func.ObjName
						return
					case "_unicode_ci_like":
						if len(fn.Args) == 4 && fn.Args[3].GetLit() != nil && fn.Args[3].GetLit().GetBval() {
							matched = "_unicode_ci_like:as_cs"
						} else {
							matched = "_unicode_ci_like:uni"
						}
						return
					}
					for _, a := range fn.Args {
						walk(a)
					}
				}
			}
			walk(proj)
			out = append(out, matched)
		}
		return out
	}

	exprHasValidatingUTF8Cast := func(e *planpb.Expr) bool {
		found := false
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil && fn.Func.ObjName == "cast" && len(fn.Args) == 2 &&
					isCharacterPlanOID(types.T(cur.Typ.Id)) &&
					fn.Args[1].Typ.EnumEncoding == uint32(types.CharsetUTF8) {
					srcOID := types.T(fn.Args[0].Typ.Id)
					if srcOID == types.T_blob || srcOID == types.T_varbinary || srcOID == types.T_binary ||
						(fn.Args[0].GetLit() != nil && fn.Args[0].GetLit().IsBin) {
						found = true
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
			if list := cur.GetList(); list != nil {
				for _, item := range list.List {
					walk(item)
				}
			}
		}
		walk(e)
		return found
	}

	exprContainsFunc := func(e *planpb.Expr, name string) bool {
		found := false
		var walk func(*planpb.Expr)
		walk = func(cur *planpb.Expr) {
			if cur == nil || found {
				return
			}
			if fn := cur.GetF(); fn != nil {
				if fn.Func != nil && fn.Func.ObjName == name {
					found = true
					return
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
			if list := cur.GetList(); list != nil {
				for _, item := range list.List {
					walk(item)
				}
			}
		}
		walk(e)
		return found
	}

	planContainsFunc := func(p *planpb.Plan, name string) bool {
		qry := p.GetQuery()
		if qry == nil {
			qry = p.GetDcl().GetPrepare().GetPlan().GetQuery()
		}
		if qry == nil {
			return false
		}
		for _, n := range qry.Nodes {
			for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList, n.GroupBy, n.AggList} {
				for _, e := range list {
					if exprContainsFunc(e, name) {
						return true
					}
				}
			}
		}
		return false
	}

	planHasValidatingUTF8Cast := func(p *planpb.Plan) bool {
		qry := p.GetQuery()
		if qry == nil {
			qry = p.GetDcl().GetPrepare().GetPlan().GetQuery()
		}
		if qry == nil {
			return false
		}
		for _, n := range qry.Nodes {
			for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList} {
				for _, e := range list {
					if exprHasValidatingUTF8Cast(e) {
						return true
					}
				}
			}
		}
		return false
	}

	registerDDL("r28_ai",
		"CREATE TABLE r28_ai ("+
			"id INT PRIMARY KEY, "+
			"p VARCHAR(12), "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, "+
			"b VARCHAR(12) COLLATE utf8mb4_bin, "+
			"u VARCHAR(12) COLLATE utf8mb4_unicode_ci, "+
			"t_text TEXT COLLATE utf8mb4_0900_ai_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9281)
	registerDDL("r28_bytes",
		"CREATE TABLE r28_bytes (k VARBINARY(12))",
		9282)

	// Invariant 1 (Astra R28-H1 + Neon R28-M1): Single logical provenance resolver
	// across ALL text comparison operators (=, <=>, IN, BETWEEN, LIKE, REGEXP, USING).
	t.Run("Inv1_SingleProvenanceAcrossAllComparisons", func(t *testing.T) {
		pAll, err := buildSingleStmt(mock, t,
			"SELECT v LIKE d.x, v = d.x, d.x <=> v, v IN (d.x, 'z'), v BETWEEN d.x AND d.x "+
				"FROM r28_ai CROSS JOIN (SELECT 0x61 AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pAll)
		root := pAll.GetQuery().Nodes[pAll.GetQuery().Steps[len(pAll.GetQuery().Steps)-1]]
		require.Len(t, root.ProjectList, 5)
		require.Equal(t, "_uca0900_ai_ci_like", rootProjectLikeMatchers(pAll)[0])
		for idx := 1; idx < 5; idx++ {
			require.True(t, exprContainsFunc(root.ProjectList[idx], "_uca0900_ai_ci_key"), "col %d missing UCA key", idx)
			require.True(t, exprHasValidatingUTF8Cast(root.ProjectList[idx]), "col %d missing UTF-8 cast", idx)
		}

		// Derived _binary introducer and invalid 0xff across =, <=>, IN, BETWEEN, mixed IN, REGEXP, USING.
		for _, sql := range []string{
			"SELECT v = d.x FROM r28_ai CROSS JOIN (SELECT _binary 0x61 AS x) d",
			"SELECT v = d.x FROM r28_ai CROSS JOIN (SELECT 0xff AS x) d",
			"SELECT v = d.x FROM r28_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
			"SELECT v IN (d.x, 1, 'a' COLLATE utf8mb4_0900_ai_ci) FROM r28_ai CROSS JOIN (SELECT 0xff AS x) d",
			"SELECT v BETWEEN d.x AND d.x FROM r28_ai CROSS JOIN (SELECT _binary 0xff AS x) d",
			"SELECT a.id FROM r28_ai a JOIN (SELECT 0x61 AS v) d USING (v)",
		} {
			p, qErr := buildSingleStmt(mock, t, sql)
			require.NoError(t, qErr, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.True(t, planContainsFunc(p, "_uca0900_ai_ci_key"), sql)
			require.True(t, planHasValidatingUTF8Cast(p), sql)
		}

		// Explicit collated REGEXP against derived weak binary validates UTF-8.
		pReg, err := buildSingleStmt(mock, t,
			"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) REGEXP d.x FROM (SELECT 0xff AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pReg)
		require.True(t, planHasValidatingUTF8Cast(pReg))

		// Strong VARBINARY column k & explicit CAST AS BINARY keep strong rank-2 binary semantics.
		pStrong, err := buildSingleStmt(mock, t,
			"SELECT v = k, v IN (k, 'z'), v BETWEEN k AND k, v = d.x "+
				"FROM r28_ai CROSS JOIN r28_bytes CROSS JOIN (SELECT CAST(0x61 AS BINARY) AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pStrong)
		require.False(t, planContainsFunc(pStrong, "_uca0900_ai_ci_key"))
		require.False(t, planHasValidatingUTF8Cast(pStrong))
	})

	// Invariant 2 (Astra R28-H4, R28-H5 + Neon R28-H1, R28-H3): Resolve logical collation &
	// coerce weaker binary arms BEFORE common physical type casting (IF/CASE/IFNULL/COALESCE/CONCAT).
	t.Run("Inv2_PreCastWeakBinaryCoercionInStringFuncs", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT d.s LIKE '__' FROM (SELECT CONCAT(t.p, z.x) AS s FROM (SELECT p FROM r28_ai) t CROSS JOIN (SELECT 0xff AS x) z) d",
			"WITH c AS (SELECT p FROM r28_ai) SELECT d.s LIKE '__' FROM (SELECT CONCAT(c.p, z.x) AS s FROM c CROSS JOIN (SELECT 0xff AS x) z) d",
			"SELECT d.s LIKE '__' FROM (SELECT CONCAT(LOWER(p), z.x) AS s FROM r28_ai CROSS JOIN (SELECT 0xff AS x) z) d",
			"SELECT d.s LIKE '__' FROM (SELECT CONCAT(v COLLATE utf8mb4_0900_ai_ci, z.x) AS s FROM r28_ai CROSS JOIN (SELECT 0xff AS x) z) d",
			"SELECT d.s LIKE '___' FROM (SELECT CONCAT_WS(',', t.p, z.x) AS s FROM (SELECT p FROM r28_ai) t CROSS JOIN (SELECT 0xff AS x) z) d",
		} {
			p, qErr := buildSingleStmt(mock, t, sql)
			require.NoError(t, qErr, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"_uca0900_ai_ci_like"}, rootProjectLikeMatchers(p), sql)
			require.True(t, planHasValidatingUTF8Cast(p), "missing UTF-8 cast in %s", sql)
		}

		// _binary 0xff inside IF, CASE, IFNULL, COALESCE must NOT downgrade result to VARBINARY/BLOB
		// and must place the validating UTF-8 cast lazily inside the weak binary arm only.
		pCond, err := buildSingleStmt(mock, t,
			"SELECT v LIKE IF(id = 2, v, d.x), "+
				"v LIKE CASE WHEN id = 2 THEN v ELSE d.x END, "+
				"v LIKE IFNULL(NULLIF(v, v), d.x), "+
				"v LIKE COALESCE(t_text, d.x) "+
				"FROM r28_ai CROSS JOIN (SELECT _binary 0xff AS x) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCond)
		require.Equal(t,
			[]string{"_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like", "_uca0900_ai_ci_like"},
			rootProjectLikeMatchers(pCond))
		condRoot := pCond.GetQuery().Nodes[pCond.GetQuery().Steps[len(pCond.GetQuery().Steps)-1]]
		for idx, wantFn := range []string{"if", "case", "case", "coalesce"} {
			armExpr := condRoot.ProjectList[idx].GetF().Args[1]
			require.True(t, isCharacterPlanOID(types.T(armExpr.Typ.Id)), "col %d downgraded to binary OID %v", idx, types.T(armExpr.Typ.Id))
			// Unwrap a non-validating character-to-character CAST (e.g. T_text -> T_varchar
			// inserted by _uca0900_ai_ci_like) while verifying the inner expression itself
			// never downgraded to VARBINARY/BLOB.
			if cfn := armExpr.GetF(); cfn != nil && cfn.Func != nil && strings.EqualFold(cfn.Func.ObjName, "cast") &&
				len(cfn.Args) >= 1 && isCharacterPlanOID(types.T(cfn.Args[0].Typ.Id)) {
				armExpr = cfn.Args[0]
			}
			require.True(t, isCharacterPlanOID(types.T(armExpr.Typ.Id)), "col %d inner expr downgraded to binary OID %v", idx, types.T(armExpr.Typ.Id))
			fn := armExpr.GetF()
			require.NotNil(t, fn)
			require.Equal(t, wantFn, fn.Func.ObjName)
			if wantFn == "if" || wantFn == "case" {
				// Arm 2 is d.x for IF/CASE (and arm 1 is d.x for lowered IFNULL).
				if idx == 2 {
					require.True(t, exprHasValidatingUTF8Cast(fn.Args[1]), "IFNULL fallback arm must validate UTF-8")
					require.False(t, exprHasValidatingUTF8Cast(fn.Args[2]), "IFNULL primary arm must stay uncast")
				} else {
					require.False(t, exprHasValidatingUTF8Cast(fn.Args[1]), "selected arm v must stay uncast in col %d", idx)
					require.True(t, exprHasValidatingUTF8Cast(fn.Args[2]), "weak binary arm d.x must validate UTF-8 in col %d", idx)
				}
			} else {
				require.False(t, exprHasValidatingUTF8Cast(fn.Args[0]))
				require.True(t, exprHasValidatingUTF8Cast(fn.Args[1]))
			}
		}

		// Strong VARBINARY k and explicit CAST AS BINARY still produce binary IF/CASE without UCA LIKE.
		pStrongCond, err := buildSingleStmt(mock, t,
			"SELECT v LIKE IF(id = 2, v, k), v LIKE CASE WHEN id = 2 THEN v ELSE CAST(0x61 AS BINARY) END "+
				"FROM r28_ai CROSS JOIN r28_bytes")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pStrongCond)
		require.Equal(t, []string{"like", "like"}, rootProjectLikeMatchers(pStrongCond))
		require.False(t, planHasValidatingUTF8Cast(pStrongCond))
	})

	// Invariant 3 (Astra R28-H2): Distinguish hasUserVar vs varsResolved in setOpLikeCollations
	// so flat set-ops with user variables never degrade to order-dependent left-deep walking.
	t.Run("Inv3_FlatSetOpUserVarCacheOrderIndependence", func(t *testing.T) {
		uvCtx := &mockUserVarValueCompilerCtx{
			mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
				CompilerContext: mock.CurrentContext(),
				vars: map[string]struct {
					kind     vector.PrepareParamKind
					identity uint8
				}{
					"r28_e":   {kind: vector.PrepareParamNone, identity: 0},
					"r28_gen": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
				},
			},
		}
		for _, sql := range []string{
			"SELECT a.v LIKE d.s FROM r28_ai a CROSS JOIN (SELECT v AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai UNION ALL SELECT b FROM r28_ai UNION ALL SELECT @r28_e) d",
			"SELECT a.v LIKE d.s FROM r28_ai a CROSS JOIN (SELECT v AS s FROM r28_ai UNION ALL SELECT b FROM r28_ai UNION ALL SELECT u FROM r28_ai UNION ALL SELECT @r28_e) d",
			"SELECT a.v LIKE d.s FROM r28_ai a CROSS JOIN (SELECT p AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai UNION ALL SELECT b FROM r28_ai UNION ALL SELECT @r28_e) d",
			"SELECT a.v LIKE d.s FROM r28_ai a CROSS JOIN (SELECT @r28_e AS s UNION ALL SELECT v FROM r28_ai UNION ALL SELECT u FROM r28_ai UNION ALL SELECT b FROM r28_ai) d",
		} {
			p, err := buildWithCtx(uvCtx, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
			require.Equal(t, []string{"like"}, rootProjectLikeMatchers(p), sql)
		}

		// Genuine parenthesized/subquery nesting still preserves inner v/u conflict.
		_, err := buildWithCtx(uvCtx,
			"SELECT a.v LIKE d.s FROM r28_ai a CROSS JOIN ((SELECT v AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) UNION ALL SELECT b FROM r28_ai UNION ALL SELECT @r28_e) d")
		require.ErrorContains(t, err, "Illegal mix of collations")
	})

	// Invariant 4 (Astra R28-H3 + Neon R28-H2): Unified set-op conflict handling across
	// comparing set-ops (UNION/INTERSECT/EXCEPT) and rank-1 NONE propagation for UNION ALL.
	t.Run("Inv4_UnifiedSetOpConflictHandling", func(t *testing.T) {
		uvCtx := &mockUserVarValueCompilerCtx{
			mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
				CompilerContext: mock.CurrentContext(),
				vars: map[string]struct {
					kind     vector.PrepareParamKind
					identity uint8
				}{
					"r28_gen": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
				},
			},
		}
		for _, sql := range []string{
			"SELECT p FROM r28_ai UNION SELECT u FROM r28_ai",
			"SELECT p FROM r28_ai INTERSECT SELECT u FROM r28_ai",
			"SELECT p FROM r28_ai EXCEPT SELECT u FROM r28_ai",
			"SELECT p FROM r28_ai INTERSECT ALL SELECT u FROM r28_ai",
			"SELECT p FROM r28_ai EXCEPT ALL SELECT u FROM r28_ai",
			"SELECT p FROM r28_ai UNION SELECT @r28_gen",
			"SELECT v FROM r28_ai UNION SELECT @r28_gen",
			"SELECT u FROM r28_ai UNION SELECT s FROM (SELECT p AS s FROM r28_ai) d",
			"SELECT d.s = 'a' FROM (SELECT v AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d",
			"SELECT d.s LIKE 'a' FROM (SELECT p AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d",
			"SELECT d.s FROM (SELECT v AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d ORDER BY d.s",
			"SELECT d.s FROM (SELECT p AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d GROUP BY d.s",
			"SELECT DISTINCT d.s FROM (SELECT p AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d",
		} {
			_, err := buildWithCtx(uvCtx, sql)
			require.ErrorContains(t, err, "Illegal mix of collations", sql)
		}

		// Pure UNION ALL pass-through and explicit outer COLLATE override still succeed.
		for _, sql := range []string{
			"SELECT d.s FROM (SELECT p AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d",
			"SELECT d.s COLLATE utf8mb4_0900_ai_ci = 'a' FROM (SELECT p AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d",
			"SELECT d.s FROM (SELECT p AS s FROM r28_ai UNION ALL SELECT u FROM r28_ai) d ORDER BY d.s COLLATE utf8mb4_0900_ai_ci",
		} {
			p, err := buildWithCtx(uvCtx, sql)
			require.NoError(t, err, sql)
			assertNoPlannerOnlyCollationInPlan(t, p)
		}
	})

	// Invariant 5 (Astra R28-M1): O(k) linear memoization for deeply nested function chains.
	t.Run("Inv5_LinearMemoizedNestedFunctionChains", func(t *testing.T) {
		buildNestedLower := func(inner string, depth int) string {
			var sb strings.Builder
			for range depth {
				sb.WriteString("LOWER(")
			}
			sb.WriteString(inner)
			for range depth {
				sb.WriteByte(')')
			}
			return "SELECT " + sb.String() + " FROM r28_ai"
		}

		countUserVarResolves := func(depth int) int {
			cntCtx := &countingUserVarCompilerCtx{
				mockUserVarValueCompilerCtx: &mockUserVarValueCompilerCtx{
					mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
						CompilerContext: mock.CurrentContext(),
						vars: map[string]struct {
							kind     vector.PrepareParamKind
							identity uint8
						}{
							"r28_e": {kind: vector.PrepareParamNone, identity: 0},
						},
					},
				},
			}
			p, err := buildWithCtx(cntCtx, buildNestedLower("CONCAT(v, @r28_e)", depth))
			require.NoError(t, err)
			assertNoPlannerOnlyCollationInPlan(t, p)
			return cntCtx.resolveCalls
		}

		calls16 := countUserVarResolves(16)
		calls64 := countUserVarResolves(64)
		require.LessOrEqual(t, calls16, 16, "depth-16 nested LOWER re-walked @r28_e %d times", calls16)
		require.LessOrEqual(t, calls64, 16, "depth-64 nested LOWER re-walked @r28_e %d times (expected O(1) memo hit)", calls64)

		// Direct builder visit count on plain depth-64 LOWER(LOWER(...(v)...)) must be O(k).
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, buildNestedLower("v", 64), 1)
		require.NoError(t, err)
		defer stmt.Free()
		builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, true)
		_, err = builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
		require.NoError(t, err)
		visitsField := reflect.ValueOf(builder).Elem().FieldByName("likeResolveUncachedVisits")
		require.True(t, visitsField.IsValid(), "QueryBuilder must track memoized uncached resolveExpr visits")
		visits := visitsField.Int()
		require.Greater(t, visits, int64(0))
		require.LessOrEqual(t, visits, int64(4*64), "depth-64 LOWER chain performed %d uncached visits (expected O(k) <= %d)", visits, 4*64)
	})
}

func TestR30DualReviewClosureFixes(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	registerDDL := func(name, ddl string, tblID uint64) {
		t.Helper()
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err, ddl)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = tblID
		mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(tblID), SchemaName: "tpch", ObjName: name}
		mock.ctxt.tables[name] = td
	}

	buildWithCtx := func(compCtx CompilerContext, sql string) (*planpb.Plan, error) {
		t.Helper()
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		return BuildPlan(compCtx, stmt, false)
	}

	rootProjectLikeMatchers := func(p *planpb.Plan) []string {
		qry := p.GetQuery()
		root := qry.Nodes[qry.Steps[len(qry.Steps)-1]]
		var out []string
		for _, expr := range root.ProjectList {
			_ = visitPlanExprTree(expr, func(e *planpb.Expr) error {
				if fn := e.GetF(); fn != nil && fn.Func != nil {
					switch strings.ToLower(fn.Func.ObjName) {
					case "like":
						if len(fn.Args) >= 1 && fn.Args[0].Typ.EnumEncoding == types.EnumCollationGeneralCI {
							out = append(out, "like:general_ci")
						} else {
							out = append(out, "like:raw")
						}
					case "_uca0900_ai_ci_like":
						out = append(out, "_uca0900_ai_ci_like")
					case "_unicode_ci_like":
						if len(fn.Args) == 4 {
							out = append(out, "_unicode_ci_like:as_cs")
						} else {
							out = append(out, "_unicode_ci_like:uni")
						}
					}
				}
				return nil
			})
		}
		return out
	}

	exprHasGeneralCILike := func(root *planpb.Expr) bool {
		found := false
		_ = visitPlanExprTree(root, func(e *planpb.Expr) error {
			if fn := e.GetF(); fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "like") &&
				len(fn.Args) >= 1 && fn.Args[0].Typ.EnumEncoding == types.EnumCollationGeneralCI {
				found = true
			}
			return nil
		})
		return found
	}

	exprHasValidatingUTF8Cast := func(root *planpb.Expr) bool {
		found := false
		_ = visitPlanExprTree(root, func(e *planpb.Expr) error {
			fn := e.GetF()
			if fn == nil || fn.Func == nil || !strings.EqualFold(fn.Func.ObjName, "cast") || len(fn.Args) < 2 {
				return nil
			}
			srcOID := types.T(fn.Args[0].Typ.Id)
			dstOID := types.T(e.Typ.Id)
			if isCharacterPlanOID(dstOID) && fn.Args[1].Typ.EnumEncoding == uint32(types.CharsetUTF8) &&
				(srcOID == types.T_binary || srcOID == types.T_varbinary || srcOID == types.T_blob ||
					(fn.Args[0].GetLit() != nil && fn.Args[0].GetLit().IsBin)) {
				found = true
			}
			return nil
		})
		return found
	}

	planHasValidatingUTF8Cast := func(p *planpb.Plan) bool {
		for _, n := range p.GetQuery().GetNodes() {
			for _, e := range n.ProjectList {
				if exprHasValidatingUTF8Cast(e) {
					return true
				}
			}
			for _, e := range n.FilterList {
				if exprHasValidatingUTF8Cast(e) {
					return true
				}
			}
		}
		return false
	}

	registerDDL("r30_ai",
		"CREATE TABLE r30_ai ("+
			"id INT PRIMARY KEY, "+
			"v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		9301)
	registerDDL("r30_g",
		"CREATE TABLE r30_g ("+
			"id INT PRIMARY KEY, "+
			"g VARCHAR(12) COLLATE utf8mb4_general_ci"+
			") DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci",
		9302)
	registerDDL("r30_k",
		"CREATE TABLE r30_k ("+
			"id INT PRIMARY KEY, "+
			"k VARBINARY(12)"+
			")",
		9303)
	registerDDL("r30_plain",
		"CREATE TABLE r30_plain ("+
			"id INT PRIMARY KEY, "+
			"x VARCHAR(12)"+
			")",
		9304)

	// Fix 1: slotMemo, adoptWalkResult, and lookupSetOpCache preserve hasUserVar so
	// shared derived-column subtrees never poison query-level likeExprMemo.
	t.Run("Fix1_SlotMemoUserVarPropagation", func(t *testing.T) {
		genCtx := &mockUserVarValueCompilerCtx{
			mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
				CompilerContext: mock.CurrentContext(),
				vars: map[string]struct {
					kind     vector.PrepareParamKind
					identity uint8
				}{
					"r30_g": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
				},
			},
		}
		_, err := buildWithCtx(genCtx,
			"SELECT CONCAT(d2.c1, d2.c2), v LIKE d2.c2, v = d2.c2 "+
				"FROM r30_ai CROSS JOIN (SELECT d1.s AS c1, d1.s AS c2 FROM (SELECT @r30_g AS s UNION ALL SELECT '') d1) d2")
		require.ErrorContains(t, err, "Illegal mix of collations")

		binCtx := &mockUserVarValueCompilerCtx{
			mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
				CompilerContext: mock.CurrentContext(),
				vars: map[string]struct {
					kind     vector.PrepareParamKind
					identity uint8
				}{
					"r30_b": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationUTF8Bin)},
				},
			},
		}
		pBin, err := buildWithCtx(binCtx,
			"SELECT CONCAT(d2.c1, d2.c2), v LIKE d2.c2, v = d2.c2 "+
				"FROM r30_ai CROSS JOIN (SELECT d1.s AS c1, d1.s AS c2 FROM (SELECT CONCAT(@r30_b, '') AS s) d1) d2")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pBin)
		require.Equal(t, []string{"like:raw"}, rootProjectLikeMatchers(pBin))
		require.False(t, planHasFunc(pBin, "_uca0900_ai_ci_key"))
	})

	// Fix 2: Separate Pass-1 vs Pass-2 set-op caches so Pass-2 resolution never mutates
	// Pass-1 results or makes cold/warm resolveExpr(resolveVars=false) column-order dependent.
	t.Run("Fix2_SeparatePass1Pass2SetOpCache", func(t *testing.T) {
		genCtx := &mockUserVarValueCompilerCtx{
			mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
				CompilerContext: mock.CurrentContext(),
				vars: map[string]struct {
					kind     vector.PrepareParamKind
					identity uint8
				}{
					"r30_g": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
				},
			},
		}

		pA, err := buildWithCtx(genCtx,
			"SELECT d.s LIKE 'a', g LIKE d.s FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pA)
		require.Equal(t, []string{"like:raw", "like:general_ci"}, rootProjectLikeMatchers(pA))

		pB, err := buildWithCtx(genCtx,
			"SELECT g LIKE d.s, d.s LIKE 'a' FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pB)
		require.Equal(t, []string{"like:general_ci", "like:raw"}, rootProjectLikeMatchers(pB))

		// Verify equality, IN, and BETWEEN are equally column-order independent.
		for _, pair := range [][2]string{
			{
				"SELECT d.s = 'a', g = d.s FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d",
				"SELECT g = d.s, d.s = 'a' FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d",
			},
			{
				"SELECT d.s IN ('a', 'z'), g IN (d.s, 'z') FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d",
				"SELECT g IN (d.s, 'z'), d.s IN ('a', 'z') FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d",
			},
			{
				"SELECT d.s BETWEEN 'a' AND 'a', g BETWEEN d.s AND d.s FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d",
				"SELECT g BETWEEN d.s AND d.s, d.s BETWEEN 'a' AND 'a' FROM r30_g CROSS JOIN (SELECT @r30_g AS s UNION ALL SELECT '') d",
			},
		} {
			p1, e1 := buildWithCtx(genCtx, pair[0])
			require.NoError(t, e1, pair[0])
			assertNoPlannerOnlyCollationInPlan(t, p1)
			r1 := p1.GetQuery().Nodes[p1.GetQuery().Steps[len(p1.GetQuery().Steps)-1]]
			require.False(t, exprHasFuncName(r1.ProjectList[0], "_enum_general_ci_key") || exprHasFuncName(r1.ProjectList[0], "_enum_general_ci_compare"), pair[0])
			require.True(t, exprHasFuncName(r1.ProjectList[1], "_enum_general_ci_key") || exprHasFuncName(r1.ProjectList[1], "_enum_general_ci_compare"), pair[0])

			p2, e2 := buildWithCtx(genCtx, pair[1])
			require.NoError(t, e2, pair[1])
			assertNoPlannerOnlyCollationInPlan(t, p2)
			r2 := p2.GetQuery().Nodes[p2.GetQuery().Steps[len(p2.GetQuery().Steps)-1]]
			require.True(t, exprHasFuncName(r2.ProjectList[0], "_enum_general_ci_key") || exprHasFuncName(r2.ProjectList[0], "_enum_general_ci_compare"), pair[1])
			require.False(t, exprHasFuncName(r2.ProjectList[1], "_enum_general_ci_key") || exprHasFuncName(r2.ProjectList[1], "_enum_general_ci_compare"), pair[1])
		}

		// ORDER BY on UNION ALL evaluates two fresh ColRef pointers directly against
		// the Node_UNION_ALL slot: key-order must not leak Pass-2 general_ci into s = 'a'.
		for _, pair := range [][2]string{
			{
				"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
					"ORDER BY (s = ('a' COLLATE utf8mb4_general_ci)) DESC, (s = 'a') DESC, id ASC",
				"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
					"ORDER BY (s = 'a') DESC, (s = ('a' COLLATE utf8mb4_general_ci)) DESC, id ASC",
			},
			{
				"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
					"ORDER BY (s LIKE ('a' COLLATE utf8mb4_general_ci)) DESC, (s LIKE 'a') DESC, id ASC",
				"SELECT 1 AS id, @r30_g AS s UNION ALL SELECT 2 AS id, 'a' AS s " +
					"ORDER BY (s LIKE 'a') DESC, (s LIKE ('a' COLLATE utf8mb4_general_ci)) DESC, id ASC",
			},
		} {
			pFirst, eFirst := buildWithCtx(genCtx, pair[0])
			require.NoError(t, eFirst, pair[0])
			assertNoPlannerOnlyCollationInPlan(t, pFirst)
			var pFirstProj *planpb.Node
			for _, n := range pFirst.GetQuery().Nodes {
				if n != nil && n.NodeType == planpb.Node_PROJECT && len(n.ProjectList) >= 4 {
					pFirstProj = n
					break
				}
			}
			require.NotNil(t, pFirstProj, pair[0])
			// ProjectList[2] is the collated key; ProjectList[3] is the uncollated key (s = 'a' / s LIKE 'a').
			require.False(t,
				exprHasFuncName(pFirstProj.ProjectList[3], "_enum_general_ci_key") ||
					exprHasFuncName(pFirstProj.ProjectList[3], "_enum_general_ci_compare") ||
					exprHasGeneralCILike(pFirstProj.ProjectList[3]),
				pair[0])

			pSecond, eSecond := buildWithCtx(genCtx, pair[1])
			require.NoError(t, eSecond, pair[1])
			assertNoPlannerOnlyCollationInPlan(t, pSecond)
			var pSecondProj *planpb.Node
			for _, n := range pSecond.GetQuery().Nodes {
				if n != nil && n.NodeType == planpb.Node_PROJECT && len(n.ProjectList) >= 4 {
					pSecondProj = n
					break
				}
			}
			require.NotNil(t, pSecondProj, pair[1])
			// ProjectList[2] is the uncollated key; ProjectList[3] is the collated key.
			require.False(t,
				exprHasFuncName(pSecondProj.ProjectList[2], "_enum_general_ci_key") ||
					exprHasFuncName(pSecondProj.ProjectList[2], "_enum_general_ci_compare") ||
					exprHasGeneralCILike(pSecondProj.ProjectList[2]),
				pair[1])
		}

		// Direct cold/warm unit check against the Node_UNION_ALL slot itself:
		// E1 (Pass-1) -> E1 (Pass-2) -> E1 (Pass-1) & cold clone E2 (Pass-1) must
		// agree on provisional legacy/4 with hasUserVar=true, varsResolved=false.
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
			"SELECT @r30_g AS s UNION ALL SELECT ''", 1)
		require.NoError(t, err)
		defer stmt.Free()
		builder := NewQueryBuilder(planpb.Query_SELECT, genCtx, false, true)
		rootID, err := builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
		require.NoError(t, err)
		rootCtx := builder.ctxByNode[rootID]
		// ProjectList[0] of the UNION's top Node_PROJECT is a ColRef pointing directly at Node_UNION_ALL.
		e1 := builder.qry.Nodes[rootID].ProjectList[0]
		e2 := DeepCopyExpr(e1)
		wPass1Cold := &likeCollationWalk{ctx: t.Context(), builder: builder, resolveVars: false}
		res1Before := wPass1Cold.resolveExpr(e1, rootCtx)
		require.Equal(t, uint32(types.EnumCollationLegacy), res1Before.col.identity)
		require.True(t, res1Before.hasUserVar)
		require.False(t, res1Before.varsResolved)

		wPass2 := &likeCollationWalk{ctx: t.Context(), builder: builder, resolveVars: true}
		res1Resolved := wPass2.resolveExpr(e1, rootCtx)
		require.Equal(t, uint32(types.EnumCollationGeneralCI), res1Resolved.col.identity)
		require.Equal(t, uint32(2), res1Resolved.col.rank)
		require.True(t, res1Resolved.hasUserVar)
		require.True(t, res1Resolved.varsResolved)

		wPass1After := &likeCollationWalk{ctx: t.Context(), builder: builder, resolveVars: false}
		res1After := wPass1After.resolveExpr(e1, rootCtx)
		res2After := wPass1After.resolveExpr(e2, rootCtx)
		require.Equal(t, res1Before.col, res1After.col)
		require.Equal(t, res1After.col, res2After.col)
		require.Equal(t, uint32(types.EnumCollationLegacy), res2After.col.identity)
		require.True(t, res2After.hasUserVar)
		require.False(t, res2After.varsResolved)
	})

	// Fix 3: Complete hasBinary propagation across TABLE_SCAN, fallbacks, and rank-0 functions.
	t.Run("Fix3_CompleteHasBinaryPropagation", func(t *testing.T) {
		pConcat, err := buildSingleStmt(mock, t,
			"SELECT CONCAT('A' COLLATE utf8mb4_0900_ai_ci, k) = 'Aa' FROM r30_k")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pConcat)
		require.True(t, planHasFunc(pConcat, "_uca0900_ai_ci_key"))
		require.True(t, planHasValidatingUTF8Cast(pConcat))

		pCase1, err := buildSingleStmt(mock, t,
			"SELECT CASE WHEN id = 1 THEN k ELSE 'a' COLLATE utf8mb4_0900_ai_ci END FROM r30_k")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCase1)
		case1Root := pCase1.GetQuery().Nodes[pCase1.GetQuery().Steps[len(pCase1.GetQuery().Steps)-1]]
		require.True(t, isCharacterPlanOID(types.T(case1Root.ProjectList[0].Typ.Id)))
		require.True(t, exprHasValidatingUTF8Cast(case1Root.ProjectList[0]))

		pCase2, err := buildSingleStmt(mock, t,
			"SELECT CASE WHEN id = 2 THEN 'a' COLLATE utf8mb4_0900_ai_ci ELSE k END FROM r30_k")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pCase2)
		case2Root := pCase2.GetQuery().Nodes[pCase2.GetQuery().Steps[len(pCase2.GetQuery().Steps)-1]]
		require.True(t, isCharacterPlanOID(types.T(case2Root.ProjectList[0].Typ.Id)))
		case2Fn := case2Root.ProjectList[0].GetF()
		require.NotNil(t, case2Fn)
		require.False(t, exprHasValidatingUTF8Cast(case2Fn.Args[1]))
		require.True(t, exprHasValidatingUTF8Cast(case2Fn.Args[2]))

		// Rank-0 explicit COLLATE wrapping a character function with a binary child arm.
		pRank0Fn, err := buildSingleStmt(mock, t,
			"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) = (CONCAT(x, d.y) COLLATE utf8mb4_0900_ai_ci) "+
				"FROM r30_plain CROSS JOIN (SELECT 0xff AS y) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pRank0Fn)
		require.True(t, planHasValidatingUTF8Cast(pRank0Fn))

		// Equal-rank implicit 0900_ai_ci column + VARBINARY k keeps binary winning.
		pEqRank, err := buildSingleStmt(mock, t,
			"SELECT CASE WHEN r30_k.id = 2 THEN v ELSE k END, v = k FROM r30_ai CROSS JOIN r30_k")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pEqRank)
		eqRoot := pEqRank.GetQuery().Nodes[pEqRank.GetQuery().Steps[len(pEqRank.GetQuery().Steps)-1]]
		require.False(t, isCharacterPlanOID(types.T(eqRoot.ProjectList[0].Typ.Id)))
		require.False(t, planHasFunc(pEqRank, "_uca0900_ai_ci_key"))
		require.False(t, planHasValidatingUTF8Cast(pEqRank))
	})

	// Fix 4: coerceWeakerBinaryExpr drills into rank-2 EnumCollationLegacy functions
	// when an enclosing explicit rank-0 collation wins.
	t.Run("Fix4_DrillLegacyFuncUnderExplicitRank0", func(t *testing.T) {
		pConcat, err := buildSingleStmt(mock, t,
			"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) = CONCAT(x, d.y) "+
				"FROM r30_plain CROSS JOIN (SELECT 0xff AS y) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pConcat)
		require.True(t, planHasFunc(pConcat, "_uca0900_ai_ci_key"))
		require.True(t, planHasValidatingUTF8Cast(pConcat))

		pIf, err := buildSingleStmt(mock, t,
			"SELECT ('A' COLLATE utf8mb4_0900_ai_ci) = IF(id = 2, x, d.y) "+
				"FROM r30_plain CROSS JOIN (SELECT 0xff AS y) d")
		require.NoError(t, err)
		assertNoPlannerOnlyCollationInPlan(t, pIf)
		require.True(t, planHasFunc(pIf, "_uca0900_ai_ci_key"))
		// Validating cast must live lazily on arm 2 (d.y), NOT on arm 1 (x).
		ifRoot := pIf.GetQuery().Nodes[pIf.GetQuery().Steps[len(pIf.GetQuery().Steps)-1]]
		var ifFn *planpb.Function
		_ = visitPlanExprTree(ifRoot.ProjectList[0], func(e *planpb.Expr) error {
			if fn := e.GetF(); fn != nil && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "if") {
				ifFn = fn
			}
			return nil
		})
		require.NotNil(t, ifFn)
		require.False(t, exprHasValidatingUTF8Cast(ifFn.Args[1]))
		require.True(t, exprHasValidatingUTF8Cast(ifFn.Args[2]))
	})
}

// A winning text domain must consume pending weak-binary values even after
// a projection has erased their physical binary identity.
func TestR31PendingBinaryConsumption(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	ddl := "CREATE TABLE r31_t (id INT PRIMARY KEY, x VARCHAR(12), v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci, u VARCHAR(12) COLLATE utf8mb4_unicode_ci, k VARBINARY(12))"
	p, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	td := p.GetDdl().GetCreateTable().TableDef
	td.Createsql = ddl
	td.TblId = 9310
	mock.ctxt.objects["r31_t"] = &planpb.ObjectRef{Obj: 9310, SchemaName: "tpch", ObjName: "r31_t"}
	mock.ctxt.tables["r31_t"] = td

	hasValidation := func(e *planpb.Expr) bool {
		found := false
		_ = visitPlanExprTree(e, func(e *planpb.Expr) error {
			f := e.GetF()
			if f != nil && f.Func != nil && f.Func.ObjName == "cast" && len(f.Args) == 2 &&
				isCharacterPlanOID(types.T(e.Typ.Id)) && f.Args[1].Typ.EnumEncoding == uint32(types.CharsetUTF8) {
				src := types.T(f.Args[0].Typ.Id)
				found = found || src == types.T_blob || src == types.T_binary || src == types.T_varbinary ||
					(f.Args[0].GetLit() != nil && f.Args[0].GetLit().IsBin)
			}
			return nil
		})
		return found
	}
	const source = " FROM r31_t CROSS JOIN (SELECT 0xff AS y) d"
	const projected = " FROM (SELECT id, CONCAT(x,d.y) AS s" + source + ") z"
	for _, tc := range []struct {
		name, query string
		want        bool
	}{
		{"resolved_none", "SELECT CONCAT(v,u,d.y) LIKE ('___' COLLATE utf8mb4_0900_ai_ci)" + source, true},
		{"direct_control", "SELECT ('AA' COLLATE utf8mb4_0900_ai_ci) = CONCAT(x,d.y)" + source, true},
		{"derived_like", "SELECT z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci)" + projected, true},
		{"derived_equal", "SELECT ('AA' COLLATE utf8mb4_0900_ai_ci) = z.s" + projected, true},
		{"cte", "WITH z AS (SELECT CONCAT_WS('',x,d.y) AS s" + source + ") SELECT s LIKE ('__' COLLATE utf8mb4_0900_ai_ci) FROM z", true},
		{"scalar", "SELECT ('AA' COLLATE utf8mb4_0900_ai_ci) = (SELECT CONCAT(x,d.y)" + source + " WHERE id=1)", true},
		{"if_taken", "SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT IF(id=2,x,d.y) AS s" + source + ") z", true},
		{"if_untaken", "SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT IF(id=1,x,d.y) AS s" + source + ") z", true},
		{"case", "SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CASE WHEN id=2 THEN x ELSE d.y END AS s" + source + ") z", true},
		{"lower_consumer", "SELECT LOWER(z.s) LIKE ('__' COLLATE utf8mb4_0900_ai_ci)" + projected, true},
		{"lower_producer", "SELECT z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CONCAT(LOWER(x),d.y) AS s" + source + ") z", true},
		{"valid_bytes", "SELECT z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci)" + strings.ReplaceAll(projected, "0xff", "0x61"), true},
		{"null_arm", "SELECT z.s LIKE ('_' COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CASE WHEN id=1 THEN NULL ELSE CONCAT(x,d.y) END AS s" + source + ") z", true},
		{"physical_key", "SELECT DISTINCT z.s COLLATE utf8mb4_0900_ai_ci" + projected, true},
		{"shared_raw", "SELECT HEX(z.s), IF(z.id=2,z.s LIKE ('__' COLLATE utf8mb4_0900_ai_ci),1)" + projected, true},
		{"raw_only", "SELECT HEX(z.s)" + projected, false},
		{"strong_binary", "SELECT v = k FROM r31_t", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, tc.query)
			require.NoError(t, err, tc.query)
			assertNoPlannerOnlyCollationInPlan(t, p)
			found := false
			for _, n := range p.GetQuery().Nodes {
				for _, e := range append(append([]*Expr(nil), n.ProjectList...), n.GroupBy...) {
					found = found || hasValidation(e)
				}
				// The visible legacy CONCAT producer is shared with raw consumers.
				if tc.name == "shared_raw" {
					for _, e := range n.ProjectList {
						if f := e.GetF(); f != nil && f.Func != nil && f.Func.ObjName == "concat" {
							require.False(t, hasValidation(e), "mutated legacy producer")
						}
					}
				}
			}
			require.Equal(t, tc.want, found, tc.query)
		})
	}
	t.Run("explicit_conflict", func(t *testing.T) {
		_, err := buildSingleStmt(mock, t, "SELECT CONCAT(v COLLATE utf8mb4_0900_ai_ci,u COLLATE utf8mb4_unicode_ci,d.y) LIKE ('___' COLLATE utf8mb4_0900_ai_ci)"+source)
		require.ErrorContains(t, err, "Illegal mix of collations")
	})
}

func TestR32ExplicitCollationConsumption(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	const ddl = "CREATE TABLE r32_t (id INT PRIMARY KEY, x VARCHAR(12), v VARCHAR(12) COLLATE utf8mb4_0900_ai_ci)"
	p, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	td := p.GetDdl().GetCreateTable().TableDef
	td.Createsql = ddl
	td.TblId = 9320
	mock.ctxt.objects["r32_t"] = &planpb.ObjectRef{Obj: 9320, SchemaName: "tpch", ObjName: "r32_t"}
	mock.ctxt.tables["r32_t"] = td

	const source = " FROM r32_t CROSS JOIN (SELECT 0xff AS y) d"
	uvCtx := &mockUserVarValueCompilerCtx{
		mockUserVarCompilerCtx: &mockUserVarCompilerCtx{
			CompilerContext: mock.CurrentContext(),
			vars: map[string]struct {
				kind     vector.PrepareParamKind
				identity uint8
			}{
				"r32_text": {kind: vector.PrepareParamNone, identity: uint8(types.EnumCollationGeneralCI)},
			},
		},
	}
	const set = "SELECT CONCAT(x,d.y) AS s" + source + " UNION ALL SELECT x FROM r32_t"
	for _, tc := range []struct {
		name, query         string
		validate, unbounded bool
	}{
		{"width_ascii", "SELECT LENGTH(z.s COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CONCAT(REPEAT(x,65535),d.y) AS s FROM r32_t CROSS JOIN (SELECT 0x62 AS y) d) z", true, true},
		{"width_utf8", "SELECT LENGTH(z.s COLLATE utf8mb4_unicode_ci) FROM (SELECT CONCAT(REPEAT(x,32767),REPEAT(x,32767),d.y) AS s FROM r32_t CROSS JOIN (SELECT 0xc3a9 AS y) d) z", true, true},
		{"union_order", set + " ORDER BY s COLLATE utf8mb4_0900_ai_ci", true, false},
		{"union_order_like", set + " ORDER BY (s COLLATE utf8mb4_0900_ai_ci) LIKE '__'", true, false},
		{"derived_equal", "SELECT (d.y COLLATE utf8mb4_0900_ai_ci) = 'a'" + source, true, false},
		{"derived_like", "SELECT (d.y COLLATE utf8mb4_0900_ai_ci) LIKE '_'" + source, true, false},
		{"derived_concat", "SELECT CONCAT(v,d.y COLLATE utf8mb4_0900_ai_ci)" + source, true, false},
		{"scalar_equal", "SELECT ((SELECT 0xff) COLLATE utf8mb4_0900_ai_ci) = 'a'", true, false},
		{"user_var_pass2", "SELECT LENGTH(z.s COLLATE utf8mb4_0900_ai_ci) FROM (SELECT CONCAT(@r32_text,d.y) AS s" + source + ") z", true, false},
		{"raw_control", "SELECT HEX(d.y)" + source, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.query, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(uvCtx, stmt, false)
			require.NoError(t, err, tc.query)
			assertNoPlannerOnlyCollationInPlan(t, p)
			validated, unbounded := false, false
			for _, n := range p.GetQuery().Nodes {
				exprs := append([]*Expr(nil), n.ProjectList...)
				exprs = append(exprs, n.GroupBy...)
				for _, ob := range n.OrderBy {
					exprs = append(exprs, ob.Expr)
				}
				for _, expr := range exprs {
					require.NoError(t, visitPlanExprTree(expr, func(e *Expr) error {
						f := e.GetF()
						if f != nil && f.Func != nil && f.Func.ObjName == "cast" && len(f.Args) == 2 &&
							isCharacterPlanOID(types.T(e.Typ.Id)) && f.Args[1].Typ.EnumEncoding == uint32(types.CharsetUTF8) {
							src := types.T(f.Args[0].Typ.Id)
							if src == types.T_blob || src == types.T_binary || src == types.T_varbinary ||
								(f.Args[0].GetLit() != nil && f.Args[0].GetLit().IsBin) {
								validated = true
								// Slot 14 is the lossless collation-validation CAST.
								// The computed VARCHAR keeps its original unbounded-for-evaluation carrier.
								_, slot := function.DecodeOverloadID(f.Func.Obj)
								unbounded = unbounded || (slot == function.CollationValidationCastOverload && types.T(f.Args[1].Typ.Id) == types.T_varchar && f.Args[1].Typ.Width == types.MaxVarcharLen)
							}
						}
						return nil
					}))
				}
			}
			require.Equal(t, tc.validate, validated, tc.query)
			if tc.unbounded {
				require.True(t, unbounded, "validating cast must preserve unbounded computed text")
			}
		})
	}
}

func TestR33LosslessCollation(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	for i, coll := range []string{"utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci"} {
		table := fmt.Sprintf("r33_lob%d", i)
		ddl := fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, a LONGTEXT COLLATE %s, b MEDIUMTEXT COLLATE %s, t LONGTEXT, x VARCHAR(12), k LONGBLOB)", table, coll, coll)
		p, err := buildSingleStmt(mock, t, ddl)
		require.NoError(t, err)
		td := p.GetDdl().GetCreateTable().TableDef
		td.Createsql = ddl
		td.TblId = uint64(9330 + i)
		mock.ctxt.objects[table] = &planpb.ObjectRef{Obj: int64(td.TblId), SchemaName: "tpch", ObjName: table}
		mock.ctxt.tables[table] = td
		for _, tc := range []struct{ name, query string }{
			{"equal", "SELECT a = b FROM " + table},
			{"compare", "SELECT a < b FROM " + table},
			{"mixed", "SELECT a < x COLLATE " + coll + " FROM " + table},
			{"between", "SELECT a BETWEEN b AND x COLLATE " + coll + " FROM " + table},
			{"like", "SELECT a LIKE b FROM " + table},
			{"group", "SELECT COUNT(*) FROM " + table + " GROUP BY a"},
			{"distinct", "SELECT DISTINCT a FROM " + table},
			{"order", "SELECT id FROM " + table + " ORDER BY a"},
			{"in", "SELECT a IN (b, x COLLATE " + coll + ") FROM " + table},
		} {
			t.Run(coll+"/"+tc.name, func(t *testing.T) {
				p, err := buildSingleStmt(mock, t, tc.query)
				require.NoError(t, err)
				assertNoPlannerOnlyCollationInPlan(t, p)
				found := false
				for _, n := range p.GetQuery().Nodes {
					exprs := append([]*Expr(nil), n.ProjectList...)
					exprs = append(exprs, n.GroupBy...)
					exprs = append(exprs, n.FilterList...)
					for _, ob := range n.OrderBy {
						exprs = append(exprs, ob.Expr)
					}
					for _, e := range exprs {
						require.NoError(t, visitPlanExprTree(e, func(e *Expr) error {
							fn := e.GetF()
							if fn == nil || fn.Func == nil {
								return nil
							}
							if strings.HasPrefix(fn.Func.ObjName, "_uca0900_ai_ci_") || strings.HasPrefix(fn.Func.ObjName, "_unicode_ci_") {
								for _, arg := range fn.Args {
									found = found || types.T(arg.Typ.Id) == types.T_text
									cast := arg.GetF()
									if cast != nil && cast.Func.ObjName == "cast" {
										require.False(t, types.T(cast.Args[0].Typ.Id) == types.T_text && types.T(arg.Typ.Id) == types.T_varchar, tc.query)
									}
								}
							}
							return nil
						}))
					}
				}
				require.True(t, found, "collation consumer must receive TEXT directly")
			})
		}
		t.Run(coll+"/metadata", func(t *testing.T) {
			q := "SELECT z.s, z.s COLLATE " + coll + " FROM (SELECT COALESCE(t,CONCAT(x,d.y)) AS s FROM " + table + " CROSS JOIN (SELECT 0x62 AS y) d) z"
			p, err := buildSingleStmt(mock, t, q)
			require.NoError(t, err)
			root := p.GetQuery().Nodes[p.GetQuery().Steps[len(p.GetQuery().Steps)-1]]
			require.Len(t, root.ProjectList, 2)
			for _, e := range root.ProjectList {
				require.Equal(t, int32(types.T_text), e.Typ.Id)
				require.Zero(t, e.Typ.Width)
			}
		})
		t.Run(coll+"/blob", func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, "SELECT k COLLATE "+coll+" FROM "+table)
			require.NoError(t, err)
			root := p.GetQuery().Nodes[p.GetQuery().Steps[len(p.GetQuery().Steps)-1]]
			require.Equal(t, int32(types.T_text), root.ProjectList[0].Typ.Id)
			require.Zero(t, root.ProjectList[0].Typ.Width)
		})
	}
	for _, typ := range []types.Type{types.T_text.ToType(), types.New(types.T_char, 12, 0), types.New(types.T_varchar, 23, 0)} {
		t.Run(typ.Oid.String()+"/validation_target", func(t *testing.T) {
			expr := &Expr{Typ: makePlan2Type(&typ), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
			out, err := validateBinaryTextExpr(t.Context(), expr, stringCollation{identity: unicodeCILiteralCollation})
			require.NoError(t, err)
			require.Equal(t, expr.Typ.Id, out.Typ.Id)
			require.Equal(t, expr.Typ.Width, out.Typ.Width)
			_, slot := function.DecodeOverloadID(out.GetF().Func.Obj)
			require.EqualValues(t, function.CollationValidationCastOverload, slot)
			require.Equal(t, out.Typ.Id, out.GetF().Args[1].Typ.Id)
			require.Equal(t, out.Typ.Width, out.GetF().Args[1].Typ.Width)
		})
	}
}

func TestR33NativeCollationValidationConsumers(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	ddl := "CREATE TABLE r33_native (id INT PRIMARY KEY, t LONGTEXT, x VARCHAR(12))"
	p, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	td := p.GetDdl().GetCreateTable().TableDef
	td.Createsql = ddl
	td.TblId = 9339
	mock.ctxt.objects["r33_native"] = &planpb.ObjectRef{Obj: 9339, SchemaName: "tpch", ObjName: "r33_native"}
	mock.ctxt.tables["r33_native"] = td
	for _, tc := range []struct{ coll, key string }{
		{"utf8mb4_general_ci", "_enum_general_ci_key"},
		{"utf8mb4_bin", "_collation_utf8_bin_key"},
	} {
		t.Run(tc.coll, func(t *testing.T) {
			q := "SELECT DISTINCT z.s COLLATE " + tc.coll + " FROM (SELECT COALESCE(t,CONCAT(x,d.y)) AS s FROM r33_native CROSS JOIN (SELECT 0x62 AS y) d) z"
			p, err := buildSingleStmt(mock, t, q)
			require.NoError(t, err, q)
			found := false
			for _, n := range p.GetQuery().Nodes {
				exprs := append([]*Expr(nil), n.ProjectList...)
				exprs = append(exprs, n.GroupBy...)
				for _, e := range exprs {
					require.NoError(t, visitPlanExprTree(e, func(e *Expr) error {
						fn := e.GetF()
						if fn != nil && fn.Func != nil && fn.Func.ObjName == tc.key {
							require.Len(t, fn.Args, 1)
							require.Equal(t, types.T_text, types.T(fn.Args[0].Typ.Id), q)
							found = true
						}
						return nil
					}))
				}
			}
			require.True(t, found, q)
		})
	}
}
