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
	"context"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestDefaultSequenceNames(t *testing.T) {
	call := func(id int32, args ...*planpb.Expr) *planpb.Expr {
		expr := sequenceExprForTest(id)
		expr.GetF().Args = args
		return expr
	}
	str := makePlan2StringConstExprWithType
	expr := call(function.COALESCE,
		call(function.CAST, call(function.NEXTVAL, str("S"))),
		call(function.CURRVAL, str("s2")),
		call(function.SETVAL, str("s3"), str("99")),
		call(function.LASTVAL), call(function.NEXTVAL, &planpb.Expr{}),
		str("nextval('not_a_call')"),
	)
	require.Equal(t, []string{"old", "S", "s2", "s3"}, DefaultSequenceNames(expr, []string{"old"}))
	require.Empty(t, DefaultSequenceNames(nil, nil))
}

func TestViewSequenceNames(t *testing.T) {
	for _, tc := range []struct {
		sql, mode string
		want      []string
	}{
		{"create view other.v as select coalesce(NextVal(('S')), currval('x')) as n, (select setval('s2', 3)) as n2", "", []string{"S", "x", "s2"}},
		{"alter view v as select nextval('a''b') as n union all select nextval('s')", "", []string{"a'b", "s"}},
		{"create view v as select nextval(name), lastval(), 'nextval(''s'')' from t /* nextval('s') */", "", nil},
		{`create view v as select nextval("s") from t`, "ANSI_QUOTES", nil},
		{`create view v as select nextval("s") from t`, "", []string{"s"}},
	} {
		t.Run(tc.sql+tc.mode, func(t *testing.T) {
			payload, err := json.Marshal(ViewData{Stmt: tc.sql, DefaultDatabase: "origin", SQLMode: &tc.mode})
			require.NoError(t, err)
			db, got, err := ViewSequenceNames(context.Background(), string(payload), 1)
			require.NoError(t, err)
			require.Equal(t, "origin", db)
			require.Equal(t, tc.want, got)
		})
	}
	_, _, err := ViewSequenceNames(context.Background(), `{"stmt":"create view v as select nextval("}`, 1)
	require.Error(t, err)
}

func TestRenameSequenceReferences(t *testing.T) {
	ctx := context.Background()
	matches := func(name string) bool { return name == "s" || name == "S" }
	expr := sequenceExprForTest(function.COALESCE)
	call := sequenceExprForTest(function.NEXTVAL)
	call.GetF().Args = []*planpb.Expr{makePlan2StringConstExprWithType("S")}
	expr.GetF().Args = []*planpb.Expr{call, makePlan2StringConstExprWithType("s")}
	d := &planpb.Default{Expr: expr, OriginString: "coalesce(nextval('S'), 's')"}
	def := &planpb.TableDef{Cols: []*planpb.ColDef{{Default: d}}}
	changed, err := RenameSequenceReferences(ctx, def, 1, matches, "longer")
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, []string{"longer"}, DefaultSequenceNames(d.Expr, nil))
	require.Equal(t, "coalesce(nextval('longer'), 's')", d.OriginString)
	require.Equal(t, "s", expr.GetF().Args[1].GetLit().GetSval())
	changed, err = RenameSequenceReferences(ctx, def, 1, matches, "other")
	require.NoError(t, err)
	require.False(t, changed)

	mode := "ANSI_QUOTES"
	payload, err := json.Marshal(ViewData{Stmt: "create view elsewhere.v as select nextval('s'), 's' as tag, currval('q') as q", DefaultDatabase: "here", SQLMode: &mode})
	require.NoError(t, err)
	def = &planpb.TableDef{ViewSql: &planpb.ViewDef{View: string(payload)}, Cols: []*planpb.ColDef{{Name: "original"}, {Name: "tag"}, {Name: "q"}}}
	changed, err = RenameSequenceReferences(ctx, def, 1, matches, "se'q")
	require.NoError(t, err)
	require.True(t, changed)
	db, names, err := ViewSequenceNames(ctx, def.ViewSql.View, 1)
	require.NoError(t, err)
	require.Equal(t, "here", db)
	require.Equal(t, []string{"se'q", "q"}, names)
	var data ViewData
	require.NoError(t, json.Unmarshal([]byte(def.ViewSql.View), &data))
	require.Equal(t, mode, *data.SQLMode)
	for _, s := range []string{data.Stmt, data.Definition} {
		require.Contains(t, s, "original")
		require.Contains(t, s, "'s'")
		require.Contains(t, s, "se''q")
	}
}

func TestRenameSequenceReferencesNestedHeadings(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, sql, alias string
	}{
		{"derived", "select d.`nextval(s)` as n from (select nextval('s')) as d", "nextval(s)"},
		{"cte", "with d as (select nextval('s')) select d.`nextval(s)` as n from d", "nextval(s)"},
		{"union", "select d.`nextval(s)` as n from (select nextval('s') union all select 'x') d", "nextval(s)"},
		{"explicit", "select d.x as n from (select nextval('s') as x) d", "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload, err := json.Marshal(ViewData{Stmt: "create view v as " + tc.sql, DefaultDatabase: "db"})
			require.NoError(t, err)
			def := &planpb.TableDef{
				ViewSql: &planpb.ViewDef{View: string(payload)},
				Cols:    []*planpb.ColDef{{Name: "n"}},
			}
			for _, name := range []string{"s2", "s3"} {
				changed, err := RenameSequenceReferences(ctx, def, 1, func(string) bool { return true }, name)
				require.NoError(t, err)
				require.True(t, changed)
				var data ViewData
				require.NoError(t, json.Unmarshal([]byte(def.ViewSql.View), &data))
				for _, sql := range []string{data.Stmt, data.Definition} {
					require.Contains(t, sql, "nextval('"+name+"') as `"+tc.alias+"`")
					require.Contains(t, sql, "`d`.`"+tc.alias+"` as `n`")
				}
			}
		})
	}
}

func TestRenameSequenceReferencesSampleHeadings(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, sql, want string
	}{
		{"view", "select sample(i, nextval('s'), 1 rows) from t", "view `v` (`i`, `nextval(s)`)"},
		{"derived", "select d.`nextval(s)` as n from (select sample(i, nextval('s'), 1 rows) from t) d", "as `d`(`i`, `nextval(s)`)"},
		{"cte", "with d as (select sample(i, nextval('s'), 1 rows) from t) select d.`nextval(s)` as n from d", "with `d`(`i`, `nextval(s)`)"},
		{"single", "select d.`nextval(s)` as n from (select sample(nextval('s'), 1 rows) from t) d", "1 rows) as `nextval(s)`"},
		{"named", "select d.x as n from (select sample(i, nextval('s'), 1 rows) from t) d(k,x)", "as `d`(`k`, `x`)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload, err := json.Marshal(ViewData{Stmt: "create view v as " + tc.sql, DefaultDatabase: "db"})
			require.NoError(t, err)
			def := &planpb.TableDef{ViewSql: &planpb.ViewDef{View: string(payload)}, Cols: []*planpb.ColDef{{Name: "n"}}}
			if tc.name == "view" {
				def.Cols = []*planpb.ColDef{{Name: "i"}, {Name: "nextval(s)"}}
			}
			for _, name := range []string{"s2", "s3"} {
				changed, err := RenameSequenceReferences(ctx, def, 1, func(string) bool { return true }, name)
				require.NoError(t, err)
				require.True(t, changed)
				var data ViewData
				require.NoError(t, json.Unmarshal([]byte(def.ViewSql.View), &data))
				require.Contains(t, data.Stmt, tc.want)
				for _, sql := range []string{data.Stmt, data.Definition} {
					require.Contains(t, sql, "nextval('"+name+"')")
					if tc.name != "named" {
						require.Contains(t, sql, "`nextval(s)`")
					}
				}
			}
		})
	}
}

func TestRenameSequenceReferencesPreservesSamplePercent(t *testing.T) {
	ctx := context.Background()
	payload, err := json.Marshal(ViewData{
		Stmt:            "create view v as select sample(i, nextval('s'), 0.04 percent) from t",
		DefaultDatabase: "db",
	})
	require.NoError(t, err)
	def := &planpb.TableDef{
		ViewSql: &planpb.ViewDef{View: string(payload)},
		Cols:    []*planpb.ColDef{{Name: "i"}, {Name: "nextval(s)"}},
	}
	changed, err := RenameSequenceReferences(ctx, def, 1, func(name string) bool { return name == "s" }, "renamed")
	require.NoError(t, err)
	require.True(t, changed)

	var data ViewData
	require.NoError(t, json.Unmarshal([]byte(def.ViewSql.View), &data))
	for _, sql := range []string{data.Stmt, data.Definition} {
		require.Contains(t, sql, "nextval('renamed')")
		require.Contains(t, sql, "0.04 percent")
		statements, err := parsers.ParseWithSQLMode(ctx, dialect.MYSQL, sql, 1, "")
		require.NoError(t, err)
		require.Len(t, statements, 1)
		var query tree.SelectStatement
		switch stmt := statements[0].(type) {
		case *tree.CreateView:
			query = stmt.AsSource.Select
			require.Equal(t, tree.IdentifierList{"i", "nextval(s)"}, stmt.ColNames)
		case *tree.Select:
			query = stmt.Select
			clause := viewTopLevelSelectClause(query)
			require.NotNil(t, clause)
			require.Equal(t, tree.IdentifierList{"i", "nextval(s)"}, sequenceProjectionHeadings(clause.Exprs))
		default:
			t.Fatalf("unexpected stored view definition statement %T", stmt)
		}
		percentages := make([]float64, 0, 1)
		collect := func(nested tree.SelectStatement) {
			clause := viewTopLevelSelectClause(nested)
			if clause == nil {
				return
			}
			for _, expr := range clause.Exprs {
				sample, ok := expr.Expr.(*tree.SampleExpr)
				if !ok {
					continue
				}
				isRows, _, _, percent := sample.GetSampleDetail()
				if !isRows {
					percentages = append(percentages, percent)
				}
			}
		}
		collect(query)
		tree.VisitQueryAliases(query, func(nested tree.SelectStatement, _ *tree.AliasClause) {
			collect(nested)
		})
		require.Equal(t, []float64{0.04}, percentages)
		for _, stmt := range statements {
			stmt.Free()
		}
	}
}
