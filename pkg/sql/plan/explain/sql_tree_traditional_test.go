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

package explain

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	planpkg "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func optimizeSQLForExplain(t *testing.T, sql string) *plan.Query {
	t.Helper()
	stmt, err := mysql.ParseOne(context.Background(), sql, 1)
	require.NoError(t, err, sql)
	defer stmt.Free()
	query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true)).Optimize(stmt, false)
	require.NoError(t, err, sql)
	return query
}

func TestBuildSQLTreePlanAcrossQueryShapes(t *testing.T) {
	queries := []struct {
		name     string
		sql      string
		contains []string
	}{
		{
			name:     "tableless select 1",
			sql:      "SELECT 1",
			contains: []string{"-> Project", "-> Values Scan"},
		},
		{
			name:     "single table filter",
			sql:      "SELECT n_name FROM nation WHERE n_nationkey = 1",
			contains: []string{"-> Project", "-> Table Scan on", "nation"},
		},
		{
			name:     "join with sort and group by",
			sql:      "SELECT r.r_name, COUNT(*) FROM nation n JOIN region r ON n.n_regionkey = r.r_regionkey GROUP BY r.r_name ORDER BY r.r_name",
			contains: []string{"-> Sort", "-> Aggregate", "-> Join"},
		},
		{
			name:     "subquery",
			sql:      "SELECT n_name FROM nation WHERE n_regionkey = (SELECT MAX(r_regionkey) FROM region)",
			contains: []string{"-> Project", "nation", "region"},
		},
		{
			name:     "cte",
			sql:      "WITH nr AS (SELECT n_nationkey, n_regionkey FROM nation WHERE n_nationkey > 0) SELECT * FROM nr",
			contains: []string{"-> Project", "nation"},
		},
		{
			name:     "union",
			sql:      "SELECT n_nationkey FROM nation UNION SELECT r_regionkey FROM region",
			contains: []string{"-> Union", "nation", "region"},
		},
		{
			name:     "insert values",
			sql:      "INSERT INTO nation (n_nationkey, n_name, n_regionkey, n_comment) VALUES (99, 'X', 1, 'c')",
			contains: []string{"-> Multi Update", "nation"},
		},
		{
			name:     "update",
			sql:      "UPDATE nation SET n_comment = 'ok' WHERE n_nationkey = 1",
			contains: []string{"-> Multi Update", "nation"},
		},
		{
			name:     "delete",
			sql:      "DELETE FROM nation WHERE n_nationkey = 1",
			contains: []string{"-> Multi Update", "nation"},
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			query := optimizeSQLForExplain(t, tc.sql)
			buf := NewExplainDataBuffer()
			err := NewExplainQueryImpl(query).ExplainPlan(context.Background(), buf, &ExplainOptions{
				Format: EXPLAIN_FORMAT_TREE,
			})
			require.NoError(t, err)
			require.Len(t, buf.Lines, 1, "FORMAT=TREE must emit one single-cell tree string")
			out := buf.Lines[0]
			require.NotEmpty(t, out)
			for _, sub := range tc.contains {
				require.Contains(t, out, sub)
			}
			// Deterministic across repeated calls.
			out2, err := BuildSQLTreePlan(context.Background(), query, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
			require.NoError(t, err)
			require.Equal(t, out, out2)
		})
	}
}

func TestBuildSQLTreePlanAnalyzeAndVerbose(t *testing.T) {
	query := optimizeSQLForExplain(t, "SELECT n_name FROM nation WHERE n_nationkey = 1")
	for _, node := range query.Nodes {
		if node != nil {
			node.AnalyzeInfo = &plan.AnalyzeInfo{
				TimeConsumed: 1234,
				InputRows:    5,
				OutputRows:   1,
			}
		}
	}

	buf := NewExplainDataBuffer()
	err := NewExplainQueryImpl(query).ExplainPlan(context.Background(), buf, &ExplainOptions{
		Format:  EXPLAIN_FORMAT_TREE,
		Analyze: true,
		Verbose: true,
	})
	require.NoError(t, err)
	require.Len(t, buf.Lines, 1)
	require.Contains(t, buf.Lines[0], "-> ")
	require.Contains(t, buf.Lines[0], "Analyze:")
	require.Contains(t, buf.Lines[0], "Output:")
}

func TestBuildSQLTreePlanErrorsAndEdgeCases(t *testing.T) {
	ctx := context.Background()

	// Empty steps plan returns non-empty placeholder without panicking.
	out, err := BuildSQLTreePlan(ctx, &plan.Query{}, nil)
	require.NoError(t, err)
	require.Equal(t, "-> Empty plan", out)

	// Nil query rejected.
	_, err = BuildSQLTreePlan(ctx, nil, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))

	// Canceled context rejected.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = BuildSQLTreePlan(canceled, &plan.Query{}, nil)
	require.ErrorIs(t, err, context.Canceled)

	// CHECK rejected for TREE.
	query := optimizeSQLForExplain(t, "SELECT 1")
	err = NewExplainQueryImpl(query).ExplainPlan(ctx, NewExplainDataBuffer(), &ExplainOptions{
		Format:    EXPLAIN_FORMAT_TREE,
		CheckExpr: []string{"Project"},
	})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

	// Invalid step / missing child / cycle / duplicate node rejected cleanly.
	badQueries := []*plan.Query{
		{Steps: []int32{5}},
		{Nodes: []*plan.Node{{NodeId: 0, Children: []int32{99}}}, Steps: []int32{0}},
		{Nodes: []*plan.Node{{NodeId: 0, Children: []int32{0}}}, Steps: []int32{0}},
		{Nodes: []*plan.Node{{NodeId: 0}, {NodeId: 0}}, Steps: []int32{0}},
	}
	for _, bad := range badQueries {
		_, err = BuildSQLTreePlan(ctx, bad, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
		_, err = BuildSQLTraditionalPlan(ctx, bad)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
	}
}

func TestBuildSQLTraditionalPlanPlannerShapes(t *testing.T) {
	t.Run("tableless SELECT 1", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT 1")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		r := rows[0]
		require.NotNil(t, r.ID)
		require.Equal(t, int64(1), *r.ID)
		require.Equal(t, "SIMPLE", r.SelectType)
		require.Nil(t, r.Table)
		require.Nil(t, r.Partitions)
		require.Nil(t, r.Type)
		require.Nil(t, r.PossibleKeys)
		require.Nil(t, r.Key)
		require.Nil(t, r.KeyLen)
		require.Nil(t, r.Ref)
		require.Nil(t, r.Rows)
		require.Nil(t, r.Filtered)
		require.NotNil(t, r.Extra)
		require.Equal(t, "No tables used", *r.Extra)

		vals := r.ToValues()
		require.Len(t, vals, 12)
		require.Equal(t, int64(1), vals[0])
		require.Equal(t, "SIMPLE", vals[1])
		for idx := 2; idx <= 10; idx++ {
			require.Nil(t, vals[idx], "col %d should be NULL", idx)
		}
		require.Equal(t, "No tables used", vals[11])
	})

	t.Run("primary key const lookup", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT n_name FROM nation WHERE n_nationkey = 1")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		r := rows[0]
		require.Equal(t, int64(1), *r.ID)
		require.Equal(t, "SIMPLE", r.SelectType)
		require.Equal(t, "nation", *r.Table)
		require.Equal(t, "const", *r.Type)
		require.NotNil(t, r.Key)
		require.Equal(t, "PRIMARY", *r.Key)
		require.NotNil(t, r.PossibleKeys)
		require.Contains(t, *r.PossibleKeys, "PRIMARY")
		require.NotNil(t, r.KeyLen)
		require.NotEmpty(t, *r.KeyLen)
		require.NotNil(t, r.Ref)
		require.Equal(t, "const", *r.Ref)
		require.NotNil(t, r.Rows)
		require.Equal(t, int64(1), *r.Rows)
		require.NotNil(t, r.Filtered)
		require.Equal(t, 100.0, *r.Filtered)
	})

	t.Run("primary key range lookup with order by", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT n_name FROM nation WHERE n_nationkey > 5 ORDER BY n_name")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		r := rows[0]
		require.Equal(t, "range", *r.Type)
		require.Equal(t, "PRIMARY", *r.Key)
		require.Nil(t, r.Ref)
		require.NotNil(t, r.Extra)
		require.Contains(t, *r.Extra, "Using where")
		require.Contains(t, *r.Extra, "Using filesort")
	})

	t.Run("composite primary key partial and full lookups", func(t *testing.T) {
		fullQ := optimizeSQLForExplain(t, "SELECT ps_availqty FROM partsupp WHERE ps_partkey = 1 AND ps_suppkey = 2")
		fullRows, err := BuildSQLTraditionalPlan(context.Background(), fullQ)
		require.NoError(t, err)
		require.Len(t, fullRows, 1)
		require.Equal(t, "const", *fullRows[0].Type)
		require.Equal(t, "PRIMARY", *fullRows[0].Key)
		require.Equal(t, "const,const", *fullRows[0].Ref)

		partialQ := optimizeSQLForExplain(t, "SELECT ps_availqty FROM partsupp WHERE ps_partkey = 1")
		partialRows, err := BuildSQLTraditionalPlan(context.Background(), partialQ)
		require.NoError(t, err)
		require.Len(t, partialRows, 1)
		require.Equal(t, "ref", *partialRows[0].Type)
		require.Equal(t, "PRIMARY", *partialRows[0].Key)
		require.Equal(t, "const", *partialRows[0].Ref)
	})

	t.Run("full table scan with group by and order by", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT n_regionkey, COUNT(*) FROM nation GROUP BY n_regionkey ORDER BY n_regionkey")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "ALL", *rows[0].Type)
		require.Nil(t, rows[0].Key)
		require.Nil(t, rows[0].KeyLen)
		require.Nil(t, rows[0].Ref)
		require.NotNil(t, rows[0].Extra)
		require.Contains(t, *rows[0].Extra, "Using temporary")
		require.Contains(t, *rows[0].Extra, "Using filesort")
	})

	t.Run("join with eq_ref and ref column", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT n.n_name, r.r_name FROM nation n JOIN region r ON n.n_regionkey = r.r_regionkey")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "SIMPLE", rows[0].SelectType)
		require.Equal(t, "SIMPLE", rows[1].SelectType)
		foundJoinRef := false
		for _, r := range rows {
			if r.Type != nil && (*r.Type == "eq_ref" || *r.Type == "ref") {
				require.NotNil(t, r.Ref)
				require.NotEmpty(t, *r.Ref)
				foundJoinRef = true
			}
		}
		require.True(t, foundJoinRef, "expected join lookup with ref metadata, got %+v", rows)
	})

	t.Run("union distinct emits PRIMARY, UNION, and UNION RESULT", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT n_nationkey FROM nation UNION SELECT r_regionkey FROM region")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.Len(t, rows, 3)
		require.Equal(t, int64(1), *rows[0].ID)
		require.Equal(t, "PRIMARY", rows[0].SelectType)
		require.Equal(t, int64(2), *rows[1].ID)
		require.Equal(t, "UNION", rows[1].SelectType)
		require.Nil(t, rows[2].ID)
		require.Equal(t, "UNION RESULT", rows[2].SelectType)
		require.Equal(t, "<union1,2>", *rows[2].Table)
		require.Equal(t, "Using temporary", *rows[2].Extra)
	})

	t.Run("union all omits UNION RESULT", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT n_nationkey FROM nation UNION ALL SELECT r_regionkey FROM region")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "PRIMARY", rows[0].SelectType)
		require.Equal(t, "UNION", rows[1].SelectType)
	})

	t.Run("derived table aggregated in join", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT d.n_regionkey, r.r_name FROM (SELECT n_regionkey, COUNT(*) AS cnt FROM nation GROUP BY n_regionkey) d JOIN region r ON d.n_regionkey = r.r_regionkey")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 3)
		hasPrimary := false
		hasDerived := false
		hasDerivedRef := false
		for _, r := range rows {
			if r.SelectType == "PRIMARY" {
				hasPrimary = true
			}
			if r.SelectType == "DERIVED" {
				hasDerived = true
			}
			if r.Table != nil && strings.HasPrefix(*r.Table, "<derived") {
				hasDerivedRef = true
			}
		}
		require.True(t, hasPrimary)
		require.True(t, hasDerived)
		require.True(t, hasDerivedRef)
	})

	t.Run("scalar subquery emits PRIMARY and SUBQUERY", func(t *testing.T) {
		query := optimizeSQLForExplain(t, "SELECT n_name FROM nation WHERE n_regionkey = (SELECT MAX(r_regionkey) FROM region)")
		rows, err := BuildSQLTraditionalPlan(context.Background(), query)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 2)
		hasPrimary := false
		hasSubquery := false
		for _, r := range rows {
			if r.SelectType == "PRIMARY" {
				hasPrimary = true
			}
			if r.SelectType == "SUBQUERY" || r.SelectType == "DEPENDENT SUBQUERY" {
				hasSubquery = true
			}
		}
		require.True(t, hasPrimary, "rows=%+v", rows)
		require.True(t, hasSubquery, "rows=%+v", rows)
	})

	t.Run("DML INSERT UPDATE DELETE", func(t *testing.T) {
		insVals := optimizeSQLForExplain(t, "INSERT INTO nation (n_nationkey, n_name, n_regionkey, n_comment) VALUES (99, 'X', 1, 'c')")
		rows, err := BuildSQLTraditionalPlan(context.Background(), insVals)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "INSERT", rows[0].SelectType)
		require.Equal(t, "nation", *rows[0].Table)

		insSel := optimizeSQLForExplain(t, "INSERT INTO nation (n_nationkey, n_name, n_regionkey, n_comment) SELECT r_regionkey, r_name, r_regionkey, r_comment FROM region")
		rows, err = BuildSQLTraditionalPlan(context.Background(), insSel)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 2)
		require.Equal(t, "INSERT", rows[0].SelectType)
		require.Equal(t, "nation", *rows[0].Table)

		upd := optimizeSQLForExplain(t, "UPDATE nation SET n_comment = 'ok' WHERE n_nationkey = 1")
		rows, err = BuildSQLTraditionalPlan(context.Background(), upd)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 1)
		require.Equal(t, "UPDATE", rows[0].SelectType)
		require.Equal(t, "nation", *rows[0].Table)

		del := optimizeSQLForExplain(t, "DELETE FROM nation WHERE n_nationkey = 1")
		rows, err = BuildSQLTraditionalPlan(context.Background(), del)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 1)
		require.Equal(t, "DELETE", rows[0].SelectType)
		require.Equal(t, "nation", *rows[0].Table)
	})
}

func TestBuildSQLTraditionalPlanSyntheticIndexCTEFunctionAndErrors(t *testing.T) {
	ctx := context.Background()

	// Covering index scan (indexScan only, no baseScan) -> Using index.
	idxScan := &plan.Node{
		NodeId:   0,
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: sqlJSONQBIndexTableDef(sqlJSONQBUniqueIdxTable),
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan:   true,
			IndexName:     "uk_email",
			BelongToTable: "users",
			IsUnique:      true,
			Parts:         []string{"email"},
		},
		FilterList: []*plan.Expr{
			sqlJSONQBFunc(t, "=",
				sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
				&plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "a@b.c"}}}},
			),
		},
		Stats: &plan.Stats{TableCnt: 100, Outcnt: 1},
	}
	rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{idxScan},
		Steps:    []int32{0},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "users", *rows[0].Table)
	require.Equal(t, "const", *rows[0].Type)
	require.Equal(t, "uk_email", *rows[0].Key)
	require.NotNil(t, rows[0].KeyLen)
	require.Equal(t, "203", *rows[0].KeyLen)
	require.Equal(t, "const", *rows[0].Ref)
	require.NotNil(t, rows[0].Extra)
	require.Contains(t, *rows[0].Extra, "Using index")

	// Multi-ref SINK (CTE) -> single DERIVED block, two <derived2> refs in PRIMARY.
	cteScan := sqlJSONQBScan(0, "items")
	cteSink := &plan.Node{NodeId: 1, NodeType: plan.Node_SINK, Children: []int32{0}}
	ss1 := &plan.Node{NodeId: 2, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}}
	ss2 := &plan.Node{NodeId: 3, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}}
	join := &plan.Node{NodeId: 4, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{2, 3}}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{cteScan, cteSink, ss1, ss2, join},
		Steps:    []int32{1, 4},
	})
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, "PRIMARY", rows[0].SelectType)
	require.Equal(t, "<derived2>", *rows[0].Table)
	require.Equal(t, "PRIMARY", rows[1].SelectType)
	require.Equal(t, "<derived2>", *rows[1].Table)
	require.NotNil(t, rows[1].Extra)
	require.Contains(t, *rows[1].Extra, "Using join buffer (hash join)")
	require.Equal(t, "DERIVED", rows[2].SelectType)
	require.Equal(t, "items", *rows[2].Table)

	// Function scan row.
	fnNode := &plan.Node{
		NodeId:   0,
		NodeType: plan.Node_FUNCTION_SCAN,
		TableDef: &plan.TableDef{TblFunc: &plan.TableFunction{Name: "generate_series"}},
	}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{fnNode},
		Steps:    []int32{0},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "generate_series", *rows[0].Table)
	require.Equal(t, "ALL", *rows[0].Type)

	// ExplainPlan wrapper sets buffer.TraditionalRows and buffer.Lines and rejects ANALYZE/CHECK.
	q := optimizeSQLForExplain(t, "SELECT 1")
	buf := NewExplainDataBuffer()
	require.NoError(t, NewExplainQueryImpl(q).ExplainPlan(ctx, buf, &ExplainOptions{Format: EXPLAIN_FORMAT_TRADITIONAL}))
	require.Len(t, buf.TraditionalRows, 1)
	require.Len(t, buf.Lines, 1)
	require.Contains(t, buf.Lines[0], "No tables used")

	err = NewExplainQueryImpl(q).ExplainPlan(ctx, NewExplainDataBuffer(), &ExplainOptions{
		Format:  EXPLAIN_FORMAT_TRADITIONAL,
		Analyze: true,
	})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.ErrorContains(t, err, "EXPLAIN ANALYZE FORMAT=TRADITIONAL")

	err = NewExplainQueryImpl(q).ExplainPlan(ctx, NewExplainDataBuffer(), &ExplainOptions{
		Format:    EXPLAIN_FORMAT_TRADITIONAL,
		CheckExpr: []string{"x"},
	})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

	// Empty steps plan returns 1 No tables used row.
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "No tables used", *rows[0].Extra)

	// Key byte estimates cover all types and nullability cleanly.
	for _, tc := range []struct {
		typ     plan.Type
		notNull bool
		want    int
	}{
		{plan.Type{Id: int32(types.T_int8)}, true, 1},
		{plan.Type{Id: int32(types.T_int8)}, false, 2},
		{plan.Type{Id: int32(types.T_int16)}, true, 2},
		{plan.Type{Id: int32(types.T_int32)}, true, 4},
		{plan.Type{Id: int32(types.T_int64)}, true, 8},
		{plan.Type{Id: int32(types.T_decimal128)}, true, 16},
		{plan.Type{Id: int32(types.T_char), Width: 10}, true, 40},
		{plan.Type{Id: int32(types.T_varchar), Width: 10}, true, 42},
		{plan.Type{Id: int32(types.T_binary), Width: 10}, true, 10},
		{plan.Type{Id: int32(types.T_varbinary), Width: 10}, true, 12},
		{plan.Type{Id: int32(types.T_json)}, true, 8},
	} {
		require.Equal(t, tc.want, estimateColKeyBytes(&plan.ColDef{Typ: tc.typ, NotNull: tc.notNull}))
	}

	// Non-finite stats fall back cleanly without NaN/Inf.
	estRows, estFilt := estimateRowsAndFiltered(&plan.Node{
		Stats: &plan.Stats{TableCnt: math.NaN(), Outcnt: math.Inf(1)},
	}, "ALL", true)
	require.Equal(t, int64(1), *estRows)
	require.Equal(t, 100.0, *estFilt)

	estRows, estFilt = estimateRowsAndFiltered(&plan.Node{
		Stats: &plan.Stats{TableCnt: 200, Outcnt: 25},
	}, "ALL", true)
	require.Equal(t, int64(200), *estRows)
	require.Equal(t, 12.5, *estFilt)

	// Index back-lookup join (Node_INDEX) merging base scan + secondary index scan.
	baseUsers := &plan.Node{
		NodeId:   10,
		NodeType: plan.Node_TABLE_SCAN,
		ObjRef:   &plan.ObjectRef{SchemaName: "appdb", ObjName: "users"},
		TableDef: &plan.TableDef{
			DbName: "appdb",
			Name:   "users",
			Cols: []*plan.ColDef{
				{Name: "id", NotNull: true, Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: "email", NotNull: true, Typ: plan.Type{Id: int32(types.T_varchar), Width: 32}},
			},
			Indexes: []*plan.IndexDef{{
				IndexName:      "uk_email",
				IndexTableName: sqlJSONQBUniqueIdxTable,
				TableExist:     true,
				Unique:         true,
				Parts:          []string{"email"},
			}},
		},
		Stats: &plan.Stats{TableCnt: 100, Outcnt: 1},
	}
	idxBack := &plan.Node{
		NodeId:       11,
		NodeType:     plan.Node_TABLE_SCAN,
		ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "users"},
		TableDef:     sqlJSONQBIndexTableDef(sqlJSONQBUniqueIdxTable),
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan:    true,
			IndexName:      "uk_email",
			IndexTableName: sqlJSONQBUniqueIdxTable,
			BelongToTable:  "users",
			IsUnique:       true,
			Parts:          []string{"email"},
		},
		FilterList: idxScan.FilterList,
	}
	idxJoin := &plan.Node{NodeId: 12, NodeType: plan.Node_JOIN, JoinType: plan.Node_INDEX, Children: []int32{10, 11}}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{baseUsers, idxBack, idxJoin},
		Steps:    []int32{2},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "users", *rows[0].Table)
	require.Equal(t, "uk_email", *rows[0].Key)
	require.Equal(t, "const", *rows[0].Type)
	require.Equal(t, "130", *rows[0].KeyLen)
	lines := formatTraditionalLines(rows)
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], "100.00")

	// MARK / SINGLE subquery joins + DEPENDENT SUBQUERY + unconsumed step + hidden internal step.
	outerScan := sqlJSONQBScan(0, "t_outer")
	subScan := sqlJSONQBScan(1, "t_sub")
	markJoin := &plan.Node{
		NodeId:   2,
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_MARK,
		OnList:   []*plan.Expr{sqlJSONQBFunc(t, "=", sqlJSONQBCol(0, 0, "id"), sqlJSONQBCol(1, 0, "id"))},
		Children: []int32{0, 1},
	}
	unconsumedSub := sqlJSONQBScan(3, "t_unconsumed")
	hiddenOnly := &plan.Node{
		NodeId:   4,
		NodeType: plan.Node_TABLE_SCAN,
		ObjRef:   &plan.ObjectRef{ObjName: catalog.IndexTableNamePrefix + "internal"},
	}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{outerScan, subScan, markJoin, unconsumedSub, hiddenOnly},
		Steps:    []int32{3, 4, 2},
	})
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, "PRIMARY", rows[0].SelectType)
	require.Equal(t, "DEPENDENT SUBQUERY", rows[1].SelectType)
	require.Equal(t, "SUBQUERY", rows[2].SelectType)

	// Recursive CTE + single-ref inlined SINK_SCAN + UNION with outer ORDER BY.
	baseStep := sqlJSONQBScan(0, "seed")
	sinkStep := &plan.Node{NodeId: 1, NodeType: plan.Node_SINK, Children: []int32{0}}
	inlineSinkScan := &plan.Node{NodeId: 2, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}}
	recCTE := &plan.Node{NodeId: 3, NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0}}
	unionNode := &plan.Node{NodeId: 4, NodeType: plan.Node_UNION, Children: []int32{2, 3}}
	outerSort := &plan.Node{NodeId: 5, NodeType: plan.Node_SORT, Children: []int32{4}}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{baseStep, sinkStep, inlineSinkScan, recCTE, unionNode, outerSort},
		Steps:    []int32{1, 5},
	})
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(rows), 4)
	lastRow := rows[len(rows)-1]
	require.Equal(t, "DERIVED", lastRow.SelectType)
	foundUnionRes := false
	for _, r := range rows {
		if r.SelectType == "UNION RESULT" {
			foundUnionRes = true
			require.NotNil(t, r.Extra)
			require.Contains(t, *r.Extra, "Using filesort")
		}
	}
	require.True(t, foundUnionRes)

	// Legacy Node_INSERT + PRE_INSERT_UK + Node_DELETE + DISTINCT + hash join ALL inner.
	valNode := &plan.Node{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}
	preUK := &plan.Node{NodeId: 1, NodeType: plan.Node_PRE_INSERT_UK, Children: []int32{0}}
	preIns := &plan.Node{
		NodeId:       2,
		NodeType:     plan.Node_PRE_INSERT,
		PreInsertCtx: &plan.PreInsertCtx{TableDef: &plan.TableDef{Name: "legacy_ins"}},
		Children:     []int32{1},
	}
	insNode := &plan.Node{
		NodeId:    3,
		NodeType:  plan.Node_INSERT,
		InsertCtx: &plan.InsertCtx{Ref: &plan.ObjectRef{ObjName: "legacy_ins"}},
		Children:  []int32{2},
	}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_INSERT,
		Nodes:    []*plan.Node{valNode, preUK, preIns, insNode},
		Steps:    []int32{3},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "INSERT", rows[0].SelectType)
	require.Equal(t, "legacy_ins", *rows[0].Table)

	delScan := sqlJSONQBScan(0, "legacy_del")
	delNode := &plan.Node{
		NodeId:    1,
		NodeType:  plan.Node_DELETE,
		DeleteCtx: &plan.DeleteCtx{Ref: &plan.ObjectRef{ObjName: "legacy_del"}},
		Children:  []int32{0},
	}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_DELETE,
		Nodes:    []*plan.Node{delScan, delNode},
		Steps:    []int32{1},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "DELETE", rows[0].SelectType)

	// Tableless with SORT + DISTINCT -> No tables used; Using temporary; Using filesort.
	tVal := &plan.Node{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}
	tDist := &plan.Node{NodeId: 1, NodeType: plan.Node_DISTINCT, Children: []int32{0}}
	tSort := &plan.Node{NodeId: 2, NodeType: plan.Node_SORT, Children: []int32{1}}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{tVal, tDist, tSort},
		Steps:    []int32{2},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "No tables used; Using temporary; Using filesort", *rows[0].Extra)

	// Shared DAG child node (visited twice without cycle) + inner ALL hash join.
	sA := sqlJSONQBScan(0, "ta")
	sB := sqlJSONQBScan(1, "tb")
	jAB := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{sA, sB, jAB},
		Steps:    []int32{2},
	})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.NotNil(t, rows[1].Extra)
	require.Contains(t, *rows[1].Extra, "Using join buffer (hash join)")
}

func TestBuildSQLTraditionalPlanCoveringIndexMetadata(t *testing.T) {
	ctx := context.Background()

	// Covering unique index with owning logical key metadata (attached by planner)
	// must report the exact same key/key_len/ref as a forced back-lookup join.
	ukProps := []*plan.PropertyDef{{
		Key:   "__mo_explain_index_key_cols",
		Value: fmt.Sprintf(`[{"n":"email","t":%d,"w":32,"nn":true}]`, int32(types.T_varchar)),
	}}
	coveringEmail := &plan.Node{
		NodeId:       0,
		NodeType:     plan.Node_TABLE_SCAN,
		ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "users"},
		TableDef: &plan.TableDef{
			DbName: "appdb",
			Name:   sqlJSONQBUniqueIdxTable,
			Cols: []*plan.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
				sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
			},
			Props: ukProps,
		},
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan:    true,
			IndexName:      "uk_email",
			IndexTableName: sqlJSONQBUniqueIdxTable,
			BelongToTable:  "users",
			IsUnique:       true,
			Parts:          []string{"email"},
		},
		FilterList: []*plan.Expr{
			sqlJSONQBFunc(t, "=",
				sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
				&plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "a@b.c"}}}},
			),
		},
		Stats: &plan.Stats{TableCnt: 100, Outcnt: 1},
	}
	covRows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{coveringEmail},
		Steps:    []int32{0},
	})
	require.NoError(t, err)
	require.Len(t, covRows, 1)
	require.Equal(t, "users", *covRows[0].Table)
	require.Equal(t, "const", *covRows[0].Type)
	require.Equal(t, "uk_email", *covRows[0].PossibleKeys)
	require.Equal(t, "uk_email", *covRows[0].Key)
	require.NotNil(t, covRows[0].KeyLen)
	require.Equal(t, "130", *covRows[0].KeyLen)
	require.Equal(t, "const", *covRows[0].Ref)
	require.Contains(t, *covRows[0].Extra, "Using index")

	// Composite non-unique covering index idx_ab(a INT NOT NULL, b VARCHAR(32) NOT NULL):
	// partial prefix (a = 1) vs full prefix (a = 1 AND b = 'x') vs full index scan.
	abProps := []*plan.PropertyDef{{
		Key:   "__mo_explain_index_key_cols",
		Value: fmt.Sprintf(`[{"n":"a","t":%d,"nn":true},{"n":"b","t":%d,"w":32,"nn":true}]`, int32(types.T_int32), int32(types.T_varchar)),
	}}
	makeCompositeCovering := func(filters []*plan.Expr) *plan.Query {
		scan := &plan.Node{
			NodeId:       0,
			NodeType:     plan.Node_TABLE_SCAN,
			ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "items"},
			TableDef: &plan.TableDef{
				DbName: "appdb",
				Name:   "__mo_index_secondary_ab",
				Cols: []*plan.ColDef{
					{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
					sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
				},
				Props: abProps,
			},
			IndexScanInfo: plan.IndexScanInfo{
				IsIndexScan:    true,
				IndexName:      "idx_ab",
				IndexTableName: "__mo_index_secondary_ab",
				BelongToTable:  "items",
				IsUnique:       false,
				Parts:          []string{"a", "b", catalog.CreateAlias("id")},
			},
			FilterList: filters,
			Stats:      &plan.Stats{TableCnt: 200, Outcnt: 10},
		}
		return &plan.Query{StmtType: plan.Query_SELECT, Nodes: []*plan.Node{scan}, Steps: []int32{0}}
	}

	// Partial prefix: prefix_eq(__mo_index_idx_col, serial_full(1)) -> key_len=4, ref=const.
	partialQ := makeCompositeCovering([]*plan.Expr{
		sqlJSONQBFunc(t, "prefix_eq",
			sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
			sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(1)),
		),
	})
	rows, err := BuildSQLTraditionalPlan(ctx, partialQ)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "ref", *rows[0].Type)
	require.Equal(t, "idx_ab", *rows[0].Key)
	require.NotNil(t, rows[0].KeyLen)
	require.Equal(t, "4", *rows[0].KeyLen)
	require.Equal(t, "const", *rows[0].Ref)
	require.Contains(t, *rows[0].Extra, "Using index")

	// Full 2-column prefix: prefix_eq(__mo_index_idx_col, serial_full(1, 'x')) -> key_len=134, ref=const,const.
	fullQ := makeCompositeCovering([]*plan.Expr{
		sqlJSONQBFunc(t, "prefix_eq",
			sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
			sqlJSONQBFunc(t, "serial_full",
				sqlJSONTestInt32(1),
				&plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar), Width: 32, NotNullable: true}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "x"}}}},
			),
		),
	})
	rows, err = BuildSQLTraditionalPlan(ctx, fullQ)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "ref", *rows[0].Type)
	require.Equal(t, "idx_ab", *rows[0].Key)
	require.NotNil(t, rows[0].KeyLen)
	require.Equal(t, "134", *rows[0].KeyLen)
	require.Equal(t, "const,const", *rows[0].Ref)

	// Range on leading part: prefix_between -> key_len=4, ref=NULL.
	rangeQ := makeCompositeCovering([]*plan.Expr{
		sqlJSONQBFunc(t, "prefix_between",
			sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
			sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(1)),
			sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(5)),
		),
	})
	rows, err = BuildSQLTraditionalPlan(ctx, rangeQ)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "range", *rows[0].Type)
	require.NotNil(t, rows[0].KeyLen)
	require.Equal(t, "4", *rows[0].KeyLen)
	require.Nil(t, rows[0].Ref)

	// Full covering index scan (no filter) -> type=index, key_len=134.
	fullScanQ := makeCompositeCovering(nil)
	rows, err = BuildSQLTraditionalPlan(ctx, fullScanQ)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "index", *rows[0].Type)
	require.NotNil(t, rows[0].KeyLen)
	require.Equal(t, "134", *rows[0].KeyLen)

	// Covering index without Props, resolved via serial_extract in parent PROJECT.
	seScan := &plan.Node{
		NodeId:       0,
		NodeType:     plan.Node_TABLE_SCAN,
		ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "items"},
		BindingTags:  []int32{5},
		TableDef: &plan.TableDef{
			DbName: "appdb",
			Name:   "__mo_index_secondary_ab",
			Cols: []*plan.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
				sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
			},
		},
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan:    true,
			IndexName:      "idx_ab",
			IndexTableName: "__mo_index_secondary_ab",
			BelongToTable:  "items",
			Parts:          []string{"a", "b", catalog.CreateAlias("id")},
		},
		FilterList: []*plan.Expr{
			sqlJSONQBFunc(t, "prefix_eq",
				sqlJSONQBCol(5, 0, catalog.IndexTableIndexColName),
				sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(1)),
			),
		},
	}
	seProj := &plan.Node{
		NodeId:   1,
		NodeType: plan.Node_PROJECT,
		Children: []int32{0},
		ProjectList: []*plan.Expr{{
			Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "serial_extract"},
				Args: []*plan.Expr{
					sqlJSONQBCol(5, 0, catalog.IndexTableIndexColName),
					{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}}},
				},
			}},
		}},
	}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{seScan, seProj},
		Steps:    []int32{1},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NotNil(t, rows[0].KeyLen)
	require.Equal(t, "4", *rows[0].KeyLen)

	// Extreme TableCnt clamps cleanly to math.MaxInt64 without signed overflow.
	hugeRows, _ := estimateRowsAndFiltered(&plan.Node{
		Stats: &plan.Stats{TableCnt: 1e25, Outcnt: 1e25},
	}, "ALL", false)
	require.Equal(t, int64(math.MaxInt64), *hugeRows)

	// Additional covering index predicate variants: AND, OR, commuted <,
	// serial_extract residual, and boundTypes fallback without Props.
	for _, tc := range []struct {
		name       string
		filter     *plan.Expr
		wantType   string
		wantKeyLen string
	}{
		{
			name: "AND prefix_eq + range",
			filter: sqlJSONQBFunc(t, "and",
				sqlJSONQBFunc(t, "prefix_eq",
					sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
					sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(1)),
				),
				sqlJSONQBFunc(t, "<",
					sqlJSONTestInt32(1),
					sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
				),
			),
			wantType:   "ref",
			wantKeyLen: "4",
		},
		{
			name: "OR of index predicates",
			filter: sqlJSONQBFunc(t, "or",
				sqlJSONQBFunc(t, "=",
					sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
					sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(1)),
				),
				sqlJSONQBFunc(t, "=",
					sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
					sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(2)),
				),
			),
			wantType:   "range",
			wantKeyLen: "4",
		},
		{
			name: "serial_extract equality and range residuals",
			filter: sqlJSONQBFunc(t, "and",
				sqlJSONQBFunc(t, "=",
					&plan.Expr{
						Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true},
						Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{ObjName: "serial_extract"},
							Args: []*plan.Expr{
								sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
								{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}}},
							},
						}},
					},
					sqlJSONTestInt32(7),
				),
				sqlJSONQBFunc(t, ">",
					&plan.Expr{
						Typ: plan.Type{Id: int32(types.T_varchar), Width: 32, NotNullable: true},
						Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{ObjName: "serial_extract"},
							Args: []*plan.Expr{
								sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
								{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}},
							},
						}},
					},
					&plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "a"}}}},
				),
			),
			wantType:   "index",
			wantKeyLen: "134",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := makeCompositeCovering([]*plan.Expr{tc.filter})
			got, err := BuildSQLTraditionalPlan(ctx, q)
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Equal(t, tc.wantType, *got[0].Type)
			require.NotNil(t, got[0].KeyLen)
			require.Equal(t, tc.wantKeyLen, *got[0].KeyLen)
		})
	}

	// Synthetic multi-part covering index without Props/serial_extract falls back to boundTypes.
	boundOnly := &plan.Node{
		NodeId:       0,
		NodeType:     plan.Node_TABLE_SCAN,
		ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "items"},
		TableDef: &plan.TableDef{
			DbName: "appdb",
			Name:   "__mo_index_secondary_ab",
			Cols: []*plan.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
				sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
			},
		},
		IndexScanInfo: plan.IndexScanInfo{
			IsIndexScan:    true,
			IndexName:      "idx_ab",
			IndexTableName: "__mo_index_secondary_ab",
			BelongToTable:  "items",
			Parts:          []string{"a", "b", catalog.CreateAlias("id")},
		},
		FilterList: []*plan.Expr{
			sqlJSONQBFunc(t, "prefix_eq",
				sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
				sqlJSONQBFunc(t, "serial_full", &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_int32), NotNullable: true},
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 1}}},
				}),
			),
		},
	}
	rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes:    []*plan.Node{boundOnly},
		Steps:    []int32{0},
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NotNil(t, rows[0].KeyLen)
	require.Equal(t, "4", *rows[0].KeyLen)
}

func sqlTraditionalAliasedScan(nodeID int32, tblID uint64, db, tbl, alias string) *plan.Node {
	return &plan.Node{
		NodeId:      nodeID,
		NodeType:    plan.Node_TABLE_SCAN,
		BindingTags: []int32{nodeID + 100},
		ObjRef:      &plan.ObjectRef{SchemaName: db, ObjName: tbl, Obj: int64(tblID)},
		TableDef: &plan.TableDef{
			TblId:  tblID,
			DbName: db,
			Name:   tbl,
			Cols: []*plan.ColDef{
				{Name: "id", NotNull: true, Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.Row_ID, NotNull: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
		},
		ProjectList: []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: alias + ".id"}}},
			{Typ: plan.Type{Id: int32(types.T_Rowid)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1, Name: alias + "." + catalog.Row_ID}}},
		},
	}
}

func TestBuildSQLTraditionalPlanDMLTargetIdentity(t *testing.T) {
	ctx := context.Background()
	makeAliasedScan := sqlTraditionalAliasedScan

	t.Run("aliased UPDATE join without DeleteCols uses physical table identity", func(t *testing.T) {
		uScan := makeAliasedScan(0, 10, "appdb", "users", "u")
		oScan := makeAliasedScan(1, 20, "appdb", "orders", "o")
		join := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
		upd := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{2},
			UpdateCtxList: []*plan.UpdateCtx{
				{ObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10}},
				// Hidden index maintenance target must be ignored.
				{ObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: catalog.IndexTableNamePrefix + "sk1"}},
			},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{uScan, oScan, join, upd},
			Steps:    []int32{3},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "UPDATE", rows[0].SelectType)
		require.Equal(t, "u", *rows[0].Table)
		require.Equal(t, "SIMPLE", rows[1].SelectType)
		require.Equal(t, "o", *rows[1].Table)
	})

	t.Run("read-side alias matching target physical name is not mislabeled", func(t *testing.T) {
		uScan := makeAliasedScan(0, 10, "appdb", "users", "u")
		oScan := makeAliasedScan(1, 20, "appdb", "orders", "users")
		join := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
		del := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{2},
			UpdateCtxList: []*plan.UpdateCtx{
				{ObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10}},
			},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_DELETE,
			Nodes:    []*plan.Node{uScan, oScan, join, del},
			Steps:    []int32{3},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "DELETE", rows[0].SelectType)
		require.Equal(t, "u", *rows[0].Table)
		require.Equal(t, "SIMPLE", rows[1].SelectType)
		require.Equal(t, "users", *rows[1].Table)
	})

	t.Run("self-join UPDATE distinguishes mutated target via DeleteCols provenance", func(t *testing.T) {
		u1Scan := makeAliasedScan(0, 10, "appdb", "users", "u1")
		u2Scan := makeAliasedScan(1, 10, "appdb", "users", "u2")
		join := &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_INNER,
			Children: []int32{0, 1},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}, // u1.rowid
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}, // u1.id
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}}}, // u2.id
			},
		}
		lockOp := &plan.Node{NodeId: 3, NodeType: plan.Node_LOCK_OP, Children: []int32{2}}
		upd := &plan.Node{
			NodeId:   4,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{3},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
				DeleteCols: []plan.ColRef{{RelPos: 0, ColPos: 0}}, // slot 0 -> u1.rowid
			}},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{u1Scan, u2Scan, join, lockOp, upd},
			Steps:    []int32{4},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "UPDATE", rows[0].SelectType)
		require.Equal(t, "u1", *rows[0].Table)
		require.Equal(t, "SIMPLE", rows[1].SelectType)
		require.Equal(t, "u2", *rows[1].Table)
	})

	t.Run("cross-schema same-named tables disambiguate target schema", func(t *testing.T) {
		aScan := makeAliasedScan(0, 0, "db1", "shared", "a")
		bScan := makeAliasedScan(1, 0, "db2", "shared", "b")
		join := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
		upd := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{2},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef: &plan.ObjectRef{SchemaName: "db1", ObjName: "shared"},
			}},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{aScan, bScan, join, upd},
			Steps:    []int32{3},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "UPDATE", rows[0].SelectType)
		require.Equal(t, "a", *rows[0].Table)
		require.Equal(t, "SIMPLE", rows[1].SelectType)
		require.Equal(t, "b", *rows[1].Table)
	})

	t.Run("legacy multi-step UPDATE with SINK, dedup AGG, sibling DELETE/INSERT, and hidden-index join", func(t *testing.T) {
		uScan := makeAliasedScan(0, 10, "appdb", "users", "u")
		oScan := makeAliasedScan(1, 20, "appdb", "orders", "o")
		join := &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_INNER,
			Children: []int32{0, 1},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}, // u.rowid
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}, // u.id
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}}}, // o.id
			},
		}
		agg := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_AGG,
			Children: []int32{2},
			GroupBy: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
			},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 0}}},
			},
		}
		sink := &plan.Node{NodeId: 4, NodeType: plan.Node_SINK, Children: []int32{3}}
		// Sibling step 1: DELETE reading SINK step 0 via SINK_SCAN.
		sinkScanDel := &plan.Node{NodeId: 5, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}}
		delNode := &plan.Node{
			NodeId:   6,
			NodeType: plan.Node_DELETE,
			Children: []int32{5},
			DeleteCtx: &plan.DeleteCtx{
				Ref:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
				RowIdIdx: 0,
			},
		}
		// Final step 2: INSERT with hidden-index maintenance join on left + SINK_SCAN on right.
		hiddenIdx := &plan.Node{
			NodeId:   7,
			NodeType: plan.Node_TABLE_SCAN,
			ObjRef:   &plan.ObjectRef{SchemaName: "appdb", ObjName: catalog.IndexTableNamePrefix + "sk1"},
		}
		sinkScanIns := &plan.Node{NodeId: 8, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}}
		maintJoin := &plan.Node{NodeId: 9, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{7, 8}}
		insNode := &plan.Node{
			NodeId:    10,
			NodeType:  plan.Node_INSERT,
			Children:  []int32{9},
			InsertCtx: &plan.InsertCtx{Ref: &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10}},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{uScan, oScan, join, agg, sink, sinkScanDel, delNode, hiddenIdx, sinkScanIns, maintJoin, insNode},
			Steps:    []int32{4, 6, 10},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "UPDATE", rows[0].SelectType)
		require.Equal(t, "u", *rows[0].Table)
		require.Equal(t, "SIMPLE", rows[1].SelectType)
		require.Equal(t, "o", *rows[1].Table)
	})

	t.Run("unremapped BindingTag join key refs and DML BindingTag provenance", func(t *testing.T) {
		lScan := &plan.Node{
			NodeId:      0,
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{11},
			ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "orders"},
			TableDef: &plan.TableDef{
				DbName: "appdb",
				Name:   "orders",
				Cols:   []*plan.ColDef{{Name: "uid", NotNull: true, Typ: plan.Type{Id: int32(types.T_int32)}}},
			},
		}
		rScan := &plan.Node{
			NodeId:      1,
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{22},
			ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "users"},
			TableDef: &plan.TableDef{
				DbName: "appdb",
				Name:   "users",
				Cols:   []*plan.ColDef{{Name: "id", NotNull: true, Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey:   &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			},
		}
		join := &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_INNER,
			Children: []int32{0, 1},
			OnList:   []*plan.Expr{sqlJSONQBFunc(t, "=", sqlJSONQBCol(11, 0, "uid"), sqlJSONQBCol(22, 0, "id"))},
		}
		upd := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{2},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "users"},
				DeleteCols: []plan.ColRef{{RelPos: 22, ColPos: 0}},
			}},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{lScan, rScan, join, upd},
			Steps:    []int32{3},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "SIMPLE", rows[0].SelectType)
		require.Equal(t, "UPDATE", rows[1].SelectType)
		require.Equal(t, "eq_ref", *rows[1].Type)
		require.Equal(t, "appdb.orders.uid", *rows[1].Ref)
	})
}

func TestBuildSQLTreeAndTraditionalGraphSafety(t *testing.T) {
	ctx := context.Background()

	t.Run("TREE handles nil node holes without panic", func(t *testing.T) {
		q := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes: []*plan.Node{
				nil,
				{NodeId: 10, NodeType: plan.Node_PROJECT, Children: []int32{20}},
				{NodeId: 20, NodeType: plan.Node_VALUE_SCAN},
			},
			Steps: []int32{1},
		}
		var out string
		var err error
		require.NotPanics(t, func() {
			out, err = BuildSQLTreePlan(ctx, q, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		})
		require.NoError(t, err)
		require.Contains(t, out, "-> Project")
		require.Contains(t, out, "-> Values Scan")
	})

	t.Run("TREE validates BackgroundQueries including nil, broken, and cyclic graphs", func(t *testing.T) {
		validChild := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:    []int32{0},
		}
		parentValid := &plan.Query{
			StmtType:          plan.Query_SELECT,
			Nodes:             []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:             []int32{0},
			BackgroundQueries: []*plan.Query{validChild},
		}
		out, err := BuildSQLTreePlan(ctx, parentValid, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.NoError(t, err)
		require.Contains(t, out, "-> Values Scan")

		parentNilBg := &plan.Query{
			StmtType:          plan.Query_SELECT,
			Nodes:             []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:             []int32{0},
			BackgroundQueries: []*plan.Query{nil},
		}
		_, err = BuildSQLTreePlan(ctx, parentNilBg, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.Error(t, err)

		brokenBg := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_PROJECT, Children: []int32{999}}},
			Steps:    []int32{0},
		}
		parentBrokenBg := &plan.Query{
			StmtType:          plan.Query_SELECT,
			Nodes:             []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:             []int32{0},
			BackgroundQueries: []*plan.Query{brokenBg},
		}
		_, err = BuildSQLTreePlan(ctx, parentBrokenBg, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.Error(t, err)

		cyclicBg := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:    []int32{0},
		}
		cyclicBg.BackgroundQueries = []*plan.Query{cyclicBg}
		_, err = BuildSQLTreePlan(ctx, cyclicBg, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.Error(t, err)
	})

	t.Run("TRADITIONAL rejects invalid SourceStep indexes", func(t *testing.T) {
		badStep := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{99}}},
			Steps:    []int32{0},
		}
		_, err := BuildSQLTraditionalPlan(ctx, badStep)
		require.Error(t, err)
		_, err = BuildSQLTreePlan(ctx, badStep, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.Error(t, err)
	})

	t.Run("TRADITIONAL bounds self-cyclic RECURSIVE_CTE without infinite pending loop", func(t *testing.T) {
		selfCyclic := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_RECURSIVE_CTE, SourceStep: []int32{0}}},
			Steps:    []int32{0},
		}
		type result struct {
			rows []ExplainTraditionalRow
			err  error
		}
		ch := make(chan result, 1)
		go func() {
			r, e := BuildSQLTraditionalPlan(ctx, selfCyclic)
			ch <- result{rows: r, err: e}
		}()
		select {
		case res := <-ch:
			require.NoError(t, res.err)
			require.Len(t, res.rows, 1)
			require.Equal(t, "<derived1>", *res.rows[0].Table)
		case <-time.After(1 * time.Second):
			t.Fatal("BuildSQLTraditionalPlan hung on self-cyclic RECURSIVE_CTE SourceStep")
		}
	})

	t.Run("healthy real WITH RECURSIVE CTE renders cleanly", func(t *testing.T) {
		q := optimizeSQLForExplain(t, "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 5) SELECT n FROM cte")
		rows, err := BuildSQLTraditionalPlan(ctx, q)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 2)
		require.Equal(t, "PRIMARY", rows[0].SelectType)

		treeOut, err := BuildSQLTreePlan(ctx, q, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.NoError(t, err)
		require.Contains(t, treeOut, "->")
	})

	t.Run("TREE rejects out-of-range step root, guards FUZZY_FILTER verbose nil stats, and respects canceled ctx", func(t *testing.T) {
		badRoot := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 10, NodeType: plan.Node_VALUE_SCAN}},
			Steps:    []int32{10},
		}
		_, err := BuildSQLTreePlan(ctx, badRoot, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.Error(t, err)
		require.Error(t, explainSinglePlan(badRoot, ctx, NewExplainDataBuffer(), NewExplainDefaultOptions()))

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		valQ := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:    []int32{0},
		}
		require.ErrorIs(t, explainSinglePlan(valQ, canceledCtx, NewExplainDataBuffer(), NewExplainDefaultOptions()), context.Canceled)
		require.ErrorIs(t, traversalPlan(canceledCtx, valQ.Nodes[0], valQ.Nodes, &FormatSettings{buffer: NewExplainDataBuffer()}, NewExplainDefaultOptions()), context.Canceled)

		fuzzyQ := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "t"}},
				{NodeId: 1, NodeType: plan.Node_SINK_SCAN},
				{NodeId: 2, NodeType: plan.Node_FUZZY_FILTER, Children: []int32{0, 1}},
			},
			Steps: []int32{2},
		}
		out, err := BuildSQLTreePlan(ctx, fuzzyQ, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE, Verbose: true})
		require.NoError(t, err)
		require.Contains(t, out, "Build on:")
	})

	t.Run("TRADITIONAL handles AGG AggList unwrap, PROJECT passthrough, right-side join DML, and covering-index DML", func(t *testing.T) {
		uScan := sqlTraditionalAliasedScan(0, 10, "appdb", "users", "u")
		oScan := sqlTraditionalAliasedScan(1, 20, "appdb", "orders", "o")
		join := &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_INNER,
			Children: []int32{0, 1},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}},
			},
		}
		agg := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_AGG,
			Children: []int32{2},
			GroupBy:  []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
			AggList: []*plan.Expr{{
				Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "any_value"},
					Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}},
				}},
			}},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -1, ColPos: 0}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 1}}},
			},
		}
		proj := &plan.Node{
			NodeId:   4,
			NodeType: plan.Node_PROJECT,
			Children: []int32{3},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
			},
		}
		upd := &plan.Node{
			NodeId:   5,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{4},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "orders", Obj: 20},
				DeleteCols: []plan.ColRef{{RelPos: 0, ColPos: 0}},
			}},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{uScan, oScan, join, agg, proj, upd},
			Steps:    []int32{5},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "SIMPLE", rows[0].SelectType)
		require.Equal(t, "UPDATE", rows[1].SelectType)
		require.Equal(t, "o", *rows[1].Table)

		// Covering index target rowMeta resolution (ParentObjRef + BelongToTable).
		covTarget := &plan.Node{
			NodeId:       0,
			NodeType:     plan.Node_TABLE_SCAN,
			ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
			TableDef: &plan.TableDef{
				DbName: "appdb",
				Name:   sqlJSONQBUniqueIdxTable,
				Cols:   []*plan.ColDef{sqlJSONTestVarcharColumn(catalog.IndexTableIndexColName), sqlJSONTestColumn(catalog.IndexTablePrimaryColName)},
			},
			IndexScanInfo: plan.IndexScanInfo{
				IsIndexScan:   true,
				IndexName:     "uk_email",
				BelongToTable: "users",
				IsUnique:      true,
				Parts:         []string{"email"},
			},
		}
		delCov := &plan.Node{
			NodeId:   1,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{0},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
			}},
		}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_DELETE,
			Nodes:    []*plan.Node{covTarget, delCov},
			Steps:    []int32{1},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "DELETE", rows[0].SelectType)
		require.Equal(t, "users", *rows[0].Table)

		// Commuted equality and serial_extract equality, I32Val index, hidden TableDef,
		// and right-side hidden-index maintenance join on DELETE.
		commutedCov := &plan.Node{
			NodeId:       0,
			NodeType:     plan.Node_TABLE_SCAN,
			ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "items"},
			TableDef: &plan.TableDef{
				DbName: "appdb",
				Name:   "__mo_index_secondary_ab",
				Cols: []*plan.ColDef{
					{Name: catalog.IndexTableIndexColName, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
					sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
				},
				Props: []*plan.PropertyDef{{
					Key:   "__mo_explain_index_key_cols",
					Value: fmt.Sprintf(`[{"n":"a","t":%d,"nn":true},{"n":"b","t":%d,"w":32,"nn":true}]`, int32(types.T_int32), int32(types.T_varchar)),
				}},
			},
			IndexScanInfo: plan.IndexScanInfo{
				IsIndexScan:    true,
				IndexName:      "idx_ab",
				IndexTableName: "__mo_index_secondary_ab",
				BelongToTable:  "items",
				Parts:          []string{"a", "b", catalog.CreateAlias("id")},
			},
			FilterList: []*plan.Expr{
				sqlJSONQBFunc(t, "=",
					sqlJSONQBFunc(t, "serial_full", sqlJSONTestInt32(1)),
					sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
				),
				sqlJSONQBFunc(t, "=",
					sqlJSONTestInt32(7),
					&plan.Expr{
						Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true},
						Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{ObjName: "serial_extract"},
							Args: []*plan.Expr{
								sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName),
								{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 0}}}},
							},
						}},
					},
				),
			},
		}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{commutedCov},
			Steps:    []int32{0},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "4", *rows[0].KeyLen)

		// Right-side hidden index maintenance join + hidden TableDef target filtering + InsertCols fallback.
		tgtScan := sqlTraditionalAliasedScan(0, 10, "appdb", "users", "u")
		hidScan := &plan.Node{
			NodeId:   1,
			NodeType: plan.Node_TABLE_SCAN,
			TableDef: &plan.TableDef{Name: catalog.IndexTableNamePrefix + "uk1", Hidden: true},
			ObjRef:   &plan.ObjectRef{SchemaName: "appdb", ObjName: catalog.IndexTableNamePrefix + "uk1"},
		}
		mJoin := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT, Children: []int32{0, 1}}
		mDel := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{2},
			UpdateCtxList: []*plan.UpdateCtx{
				{TableDef: &plan.TableDef{Name: "hidden_idx", Hidden: true}},
				{
					ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
					InsertCols: []plan.ColRef{{RelPos: 0, ColPos: 0}},
				},
			},
		}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_DELETE,
			Nodes:    []*plan.Node{tgtScan, hidScan, mJoin, mDel},
			Steps:    []int32{3},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "DELETE", rows[0].SelectType)
		require.Equal(t, "u", *rows[0].Table)

		// Unqualified name-only Tier 2 target match + empty UpdateCtxList single-row fallback + nil ctx TREE.
		noSchemaScan := sqlTraditionalAliasedScan(0, 0, "", "plain_tbl", "p")
		noSchemaUpd := &plan.Node{
			NodeId:        1,
			NodeType:      plan.Node_MULTI_UPDATE,
			Children:      []int32{0},
			UpdateCtxList: []*plan.UpdateCtx{{ObjRef: &plan.ObjectRef{ObjName: "plain_tbl"}}},
		}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{noSchemaScan, noSchemaUpd},
			Steps:    []int32{1},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "UPDATE", rows[0].SelectType)

		emptyCtxUpd := &plan.Node{NodeId: 1, NodeType: plan.Node_MULTI_UPDATE, Children: []int32{0}}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{noSchemaScan, emptyCtxUpd},
			Steps:    []int32{1},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "UPDATE", rows[0].SelectType)

		outNilCtx, err := BuildSQLTreePlan(context.TODO(), &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:    []int32{0},
		}, nil)
		require.NoError(t, err)
		require.Contains(t, outNilCtx, "-> Values Scan")
	})
}

func assertAllDerivedRefsClosed(t *testing.T, rows []ExplainTraditionalRow) {
	t.Helper()
	emittedIDs := make(map[int64]bool, len(rows))
	for _, r := range rows {
		if r.ID != nil {
			emittedIDs[*r.ID] = true
		}
	}
	for _, r := range rows {
		if r.Table == nil {
			continue
		}
		tbl := *r.Table
		if strings.HasPrefix(tbl, "<derived") && strings.HasSuffix(tbl, ">") {
			idStr := strings.TrimSuffix(strings.TrimPrefix(tbl, "<derived"), ">")
			var id int64
			_, err := fmt.Sscanf(idStr, "%d", &id)
			require.NoError(t, err, "malformed derived table ref %q", tbl)
			require.Truef(t, emittedIDs[id], "dangling derived reference %q with no emitted block id=%d", tbl, id)
		}
	}
}

func TestBuildSQLTraditionalPlanDMLAggSlotProvenance(t *testing.T) {
	ctx := context.Background()

	// Exact MatrixOne producer AGG convention (query_builder.go:1730-1780):
	// RelPos=-1 indexes GroupBy[ColPos], RelPos=-2 uses ColPos = aggIdx + len(GroupBy).
	t.Run("grouped multi-agg UPDATE resolves first aggregate (orders) instead of shifting to second (users)", func(t *testing.T) {
		uScan := sqlTraditionalAliasedScan(0, 10, "appdb", "users", "u")
		oScan := sqlTraditionalAliasedScan(1, 20, "appdb", "orders", "o")
		join := &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_INNER,
			Children: []int32{0, 1},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}, // 0: u.id
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}}, // 1: o.rowid
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}, // 2: u.rowid
			},
		}
		agg := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_AGG,
			Children: []int32{2},
			GroupBy:  []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
			AggList: []*plan.Expr{
				{Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "any_value"},
					Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}}, // o.rowid
				}}},
				{Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "any_value"},
					Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 2}}}}, // u.rowid
				}}},
			},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -1, ColPos: 0}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 1}}}, // aggIdx = 1-1 = 0 -> o.rowid
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 2}}}, // aggIdx = 2-1 = 1 -> u.rowid
			},
		}
		upd := &plan.Node{
			NodeId:   4,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{3},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "orders", Obj: 20},
				DeleteCols: []plan.ColRef{{RelPos: 0, ColPos: 1}},
			}},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{uScan, oScan, join, agg, upd},
			Steps:    []int32{4},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "SIMPLE", rows[0].SelectType)
		require.Equal(t, "u", *rows[0].Table)
		require.Equal(t, "UPDATE", rows[1].SelectType)
		require.Equal(t, "o", *rows[1].Table)
	})

	t.Run("self-join through multi-group AGG disambiguates u1 vs u2 with identical TblId", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			deleteSlot  int32
			wantU1Label string
			wantU2Label string
		}{
			{name: "target u1 via aggIdx 0 (ColPos=2 with groupSize=2)", deleteSlot: 2, wantU1Label: "UPDATE", wantU2Label: "SIMPLE"},
			{name: "target u2 via aggIdx 1 (ColPos=3 with groupSize=2)", deleteSlot: 3, wantU1Label: "SIMPLE", wantU2Label: "UPDATE"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				u1 := sqlTraditionalAliasedScan(0, 10, "appdb", "users", "u1")
				u2 := sqlTraditionalAliasedScan(1, 10, "appdb", "users", "u2")
				join := &plan.Node{
					NodeId:   2,
					NodeType: plan.Node_JOIN,
					JoinType: plan.Node_INNER,
					Children: []int32{0, 1},
					ProjectList: []*plan.Expr{
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}, // 0: u1.id
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}}}, // 1: u2.id
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}, // 2: u1.rowid
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}}, // 3: u2.rowid
					},
				}
				agg := &plan.Node{
					NodeId:   3,
					NodeType: plan.Node_AGG,
					Children: []int32{2},
					GroupBy: []*plan.Expr{
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
					},
					AggList: []*plan.Expr{
						{Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{ObjName: "any_value"},
							Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 2}}}}, // u1.rowid
						}}},
						{Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{ObjName: "any_value"},
							Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 3}}}}, // u2.rowid
						}}},
					},
					ProjectList: []*plan.Expr{
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -1, ColPos: 0}}},
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -1, ColPos: 1}}},
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 2}}}, // aggIdx 0 -> u1.rowid
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 3}}}, // aggIdx 1 -> u2.rowid
					},
				}
				upd := &plan.Node{
					NodeId:   4,
					NodeType: plan.Node_MULTI_UPDATE,
					Children: []int32{3},
					UpdateCtxList: []*plan.UpdateCtx{{
						ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
						DeleteCols: []plan.ColRef{{RelPos: 0, ColPos: tc.deleteSlot}},
					}},
				}
				rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
					StmtType: plan.Query_UPDATE,
					Nodes:    []*plan.Node{u1, u2, join, agg, upd},
					Steps:    []int32{4},
				})
				require.NoError(t, err)
				require.Len(t, rows, 2)
				require.Equal(t, tc.wantU1Label, rows[0].SelectType)
				require.Equal(t, "u1", *rows[0].Table)
				require.Equal(t, tc.wantU2Label, rows[1].SelectType)
				require.Equal(t, "u2", *rows[1].Table)
			})
		}
	})

	t.Run("ungrouped AGG (groupSize=0) and cross-schema AGG target provenance", func(t *testing.T) {
		aScan := sqlTraditionalAliasedScan(0, 0, "db1", "shared", "a")
		bScan := sqlTraditionalAliasedScan(1, 0, "db2", "shared", "b")
		join := &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_INNER,
			Children: []int32{0, 1},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}},
			},
		}
		agg := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_AGG,
			Children: []int32{2},
			AggList: []*plan.Expr{
				{Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "any_value"},
					Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
				}}},
				{Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "any_value"},
					Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}},
				}}},
			},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 0}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: -2, ColPos: 1}}},
			},
		}
		upd := &plan.Node{
			NodeId:   4,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{3},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef:     &plan.ObjectRef{SchemaName: "db2", ObjName: "shared"},
				DeleteCols: []plan.ColRef{{RelPos: 0, ColPos: 1}},
			}},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{aScan, bScan, join, agg, upd},
			Steps:    []int32{4},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "SIMPLE", rows[0].SelectType)
		require.Equal(t, "a", *rows[0].Table)
		require.Equal(t, "UPDATE", rows[1].SelectType)
		require.Equal(t, "b", *rows[1].Table)
	})

	t.Run("AGG RelPos=-1 and RelPos=0 combined slots, index-scan DML target, and unresolvable legacy DELETE fallback", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			col        plan.ColRef
			targetObj  int64
			targetName string
			wantULabel string
			wantOLabel string
		}{
			{name: "RelPos=-1 GroupBy slot 0 -> users", col: plan.ColRef{RelPos: -1, ColPos: 0}, targetObj: 10, targetName: "users", wantULabel: "UPDATE", wantOLabel: "SIMPLE"},
			{name: "RelPos=0 GroupBy slot 0 -> users", col: plan.ColRef{RelPos: 0, ColPos: 0}, targetObj: 10, targetName: "users", wantULabel: "UPDATE", wantOLabel: "SIMPLE"},
			{name: "RelPos=0 AggList slot 1 -> orders", col: plan.ColRef{RelPos: 0, ColPos: 1}, targetObj: 20, targetName: "orders", wantULabel: "SIMPLE", wantOLabel: "UPDATE"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				uScan := sqlTraditionalAliasedScan(0, 10, "appdb", "users", "u")
				oScan := sqlTraditionalAliasedScan(1, 20, "appdb", "orders", "o")
				join := &plan.Node{
					NodeId:   2,
					NodeType: plan.Node_JOIN,
					JoinType: plan.Node_INNER,
					Children: []int32{0, 1},
					ProjectList: []*plan.Expr{
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}},
						{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}},
					},
				}
				agg := &plan.Node{
					NodeId:   3,
					NodeType: plan.Node_AGG,
					Children: []int32{2},
					GroupBy:  []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}},
					AggList: []*plan.Expr{{
						Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{ObjName: "any_value"},
							Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}}},
						}},
					}},
				}
				upd := &plan.Node{
					NodeId:   4,
					NodeType: plan.Node_MULTI_UPDATE,
					Children: []int32{3},
					UpdateCtxList: []*plan.UpdateCtx{{
						ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: tc.targetName, Obj: tc.targetObj},
						DeleteCols: []plan.ColRef{tc.col},
					}},
				}
				rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
					StmtType: plan.Query_UPDATE,
					Nodes:    []*plan.Node{uScan, oScan, join, agg, upd},
					Steps:    []int32{4},
				})
				require.NoError(t, err)
				require.Len(t, rows, 2)
				require.Equal(t, tc.wantULabel, rows[0].SelectType)
				require.Equal(t, tc.wantOLabel, rows[1].SelectType)
			})
		}

		// Legacy Node_DELETE whose RowIdIdx traces to a literal falls back cleanly to Tier-2 physical target.
		uScan := sqlTraditionalAliasedScan(0, 10, "appdb", "users", "u")
		proj := &plan.Node{
			NodeId:   1,
			NodeType: plan.Node_PROJECT,
			Children: []int32{0},
			ProjectList: []*plan.Expr{
				{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}},
			},
		}
		del := &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_DELETE,
			Children: []int32{1},
			DeleteCtx: &plan.DeleteCtx{
				Ref:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
				RowIdIdx: 0,
			},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_DELETE,
			Nodes:    []*plan.Node{uScan, proj, del},
			Steps:    []int32{2},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "DELETE", rows[0].SelectType)
		require.Equal(t, "u", *rows[0].Table)

		// Covering-index DML target via Tier-1 DeleteCols (hits IsIndexScan=true validation).
		idxScan := &plan.Node{
			NodeId:        0,
			NodeType:      plan.Node_TABLE_SCAN,
			ParentObjRef:  &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
			IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true, IndexName: "idx_u", BelongToTable: "users"},
		}
		delIdx := &plan.Node{
			NodeId:   1,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{0},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
				DeleteCols: []plan.ColRef{{RelPos: 0, ColPos: 0}},
			}},
		}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_DELETE,
			Nodes:    []*plan.Node{idxScan, delIdx},
			Steps:    []int32{1},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "DELETE", rows[0].SelectType)

		// Legacy Node_DELETE with RowIdIdx but absent physical target metadata (hasPhys=false) still marks resolved scan.
		oScan := sqlTraditionalAliasedScan(1, 20, "appdb", "orders", "o")
		jNoMeta := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
		delNoMeta := &plan.Node{
			NodeId:    3,
			NodeType:  plan.Node_DELETE,
			Children:  []int32{2},
			DeleteCtx: &plan.DeleteCtx{RowIdIdx: 0},
		}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_DELETE,
			Nodes:    []*plan.Node{uScan, oScan, jNoMeta, delNoMeta},
			Steps:    []int32{3},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "DELETE", rows[0].SelectType)
		require.Equal(t, "SIMPLE", rows[1].SelectType)

		// Unnamed scan traced by DeleteCols does not false-match a named physical target.
		unnamedScan := &plan.Node{NodeId: 0, NodeType: plan.Node_TABLE_SCAN}
		uNamed := sqlTraditionalAliasedScan(1, 10, "appdb", "users", "u")
		jUnnamed := &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
		updUnnamed := &plan.Node{
			NodeId:   3,
			NodeType: plan.Node_MULTI_UPDATE,
			Children: []int32{2},
			UpdateCtxList: []*plan.UpdateCtx{{
				ObjRef:     &plan.ObjectRef{SchemaName: "appdb", ObjName: "users", Obj: 10},
				DeleteCols: []plan.ColRef{{RelPos: 0, ColPos: 0}},
			}},
		}
		rows, err = BuildSQLTraditionalPlan(ctx, &plan.Query{
			StmtType: plan.Query_UPDATE,
			Nodes:    []*plan.Node{unnamedScan, uNamed, jUnnamed, updUnnamed},
			Steps:    []int32{3},
		})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "SIMPLE", rows[0].SelectType)
		require.Equal(t, "UPDATE", rows[1].SelectType)
		require.Equal(t, "u", *rows[1].Table)
	})
}

func TestBuildSQLTreeAndTraditionalSharedDAGClosure(t *testing.T) {
	ctx := context.Background()

	t.Run("TRADITIONAL shared derived child DAG reuses canonical block ID with zero dangling refs", func(t *testing.T) {
		q := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes: []*plan.Node{
				sqlJSONQBScan(0, "t"),
				{NodeId: 1, NodeType: plan.Node_DISTINCT, Children: []int32{0}},
				{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{1, 1}},
			},
			Steps: []int32{2},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, q)
		require.NoError(t, err)
		require.Len(t, rows, 3)
		require.Equal(t, "PRIMARY", rows[0].SelectType)
		require.Equal(t, "<derived2>", *rows[0].Table)
		require.Equal(t, "PRIMARY", rows[1].SelectType)
		require.Equal(t, "<derived2>", *rows[1].Table)
		require.Equal(t, int64(2), *rows[2].ID)
		require.Equal(t, "DERIVED", rows[2].SelectType)
		require.Equal(t, "t", *rows[2].Table)
		assertAllDerivedRefsClosed(t, rows)
	})

	t.Run("TRADITIONAL distinct step indices pointing to same root share canonical derived ID", func(t *testing.T) {
		q := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes: []*plan.Node{
				sqlJSONQBScan(0, "t"),
				{NodeId: 1, NodeType: plan.Node_DISTINCT, Children: []int32{0}},
				{NodeId: 2, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
				{NodeId: 3, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{1}},
				{NodeId: 4, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{2, 3}},
			},
			Steps: []int32{1, 1, 4},
		}
		rows, err := BuildSQLTraditionalPlan(ctx, q)
		require.NoError(t, err)
		require.Len(t, rows, 3)
		require.Equal(t, "<derived2>", *rows[0].Table)
		require.Equal(t, "<derived2>", *rows[1].Table)
		require.Equal(t, int64(2), *rows[2].ID)
		require.Equal(t, "DERIVED", rows[2].SelectType)
		assertAllDerivedRefsClosed(t, rows)
	})

	t.Run("TRADITIONAL real WITH RECURSIVE CTE has complete derived reference closure", func(t *testing.T) {
		q := optimizeSQLForExplain(t, "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 5) SELECT n FROM cte")
		rows, err := BuildSQLTraditionalPlan(ctx, q)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 2)
		assertAllDerivedRefsClosed(t, rows)
	})

	t.Run("TREE permits acyclic shared BackgroundQueries DAG while still rejecting true cycles", func(t *testing.T) {
		sharedLeaf := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:    []int32{0},
		}
		dagParent := &plan.Query{
			StmtType:          plan.Query_SELECT,
			Nodes:             []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:             []int32{0},
			BackgroundQueries: []*plan.Query{sharedLeaf, sharedLeaf},
		}
		out, err := BuildSQLTreePlan(ctx, dagParent, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.NoError(t, err)
		require.Contains(t, out, "-> Values Scan")

		// True 2-node mutual background cycle must still be rejected.
		c1 := &plan.Query{
			StmtType: plan.Query_SELECT,
			Nodes:    []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:    []int32{0},
		}
		c2 := &plan.Query{
			StmtType:          plan.Query_SELECT,
			Nodes:             []*plan.Node{{NodeId: 0, NodeType: plan.Node_VALUE_SCAN}},
			Steps:             []int32{0},
			BackgroundQueries: []*plan.Query{c1},
		}
		c1.BackgroundQueries = []*plan.Query{c2}
		_, err = BuildSQLTreePlan(ctx, c1, &ExplainOptions{Format: EXPLAIN_FORMAT_TREE})
		require.Error(t, err)
		require.ErrorContains(t, err, "cycle in background query plans")
	})
}
