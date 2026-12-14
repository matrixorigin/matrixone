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
	"strings"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func findAggregateByName(query *planpb.Query, name string) *planpb.Function {
	for _, node := range query.Nodes {
		for _, expr := range node.AggList {
			if fn := expr.GetF(); fn != nil && strings.EqualFold(fn.Func.GetObjName(), name) {
				return fn
			}
		}
	}
	return nil
}

func findWindowFunctionByName(query *planpb.Query, name string) *planpb.Function {
	for _, node := range query.Nodes {
		for _, expr := range node.WinSpecList {
			window := expr.GetW()
			if window == nil {
				continue
			}
			if fn := window.WindowFunc.GetF(); fn != nil && strings.EqualFold(fn.Func.GetObjName(), name) {
				return fn
			}
		}
	}
	return nil
}

func findWindowSpecByName(query *planpb.Query, name string) *planpb.WindowSpec {
	for _, node := range query.Nodes {
		for _, expr := range node.WinSpecList {
			window := expr.GetW()
			if window == nil {
				continue
			}
			if fn := window.WindowFunc.GetF(); fn != nil && strings.EqualFold(fn.Func.GetObjName(), name) {
				return window
			}
		}
	}
	return nil
}

func TestBuildOrderedSetAggregates(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name      string
		function  string
		sql       string
		desc      byte
		wantOrder bool
	}{
		{name: "continuous", function: NamePercentileCont, sql: "select percentile_cont(0.5) within group (order by a) from select_test.bind_select"},
		{name: "discrete descending", function: NamePercentileDisc, sql: "select percentile_disc(0.5) within group (order by a desc) from select_test.bind_select", desc: 1},
		{name: "approximate", function: NameApproxPercentile, sql: "select approx_percentile(0.5) within group (order by a) from select_test.bind_select"},
		{name: "approximate descending", function: NameApproxPercentile, sql: "select approx_percentile(0.5) within group (order by a desc) from select_test.bind_select", desc: 1},
		{name: "group concat within group", function: NameGroupConcat, sql: "select group_concat(a) within group (order by b desc) from select_test.bind_select", wantOrder: true},
		{name: "listagg compatibility", function: NameGroupConcat, sql: "select listagg(a, '|') within group (order by b desc) from select_test.bind_select", wantOrder: true},
		{name: "listagg null delimiter", function: NameGroupConcat, sql: "select listagg(a, NULL) within group (order by b desc) from select_test.bind_select", wantOrder: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			queryPlan, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)

			fn := findAggregateByName(queryPlan.GetQuery(), tc.function)
			require.NotNil(t, fn)
			if tc.wantOrder {
				require.True(t, isGroupConcatOrdered(fn))
				return
			}
			require.Len(t, fn.Args, 1)
			cfg := fn.GetAggConfig().GetPercentile()
			require.NotNil(t, cfg)
			require.True(t, cfg.WithinGroup)
			require.Equal(t, tc.desc == 1, cfg.Descending)
		})
	}
}

func TestBuildArrayAggCompatibility(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name       string
		sql        string
		wantWindow bool
	}{
		{name: "aggregate", sql: "select array_agg(a) from select_test.bind_select"},
		{name: "distinct aggregate", sql: "select array_agg(distinct a) from select_test.bind_select"},
		{name: "window", sql: "select array_agg(a) over (partition by b order by a) from select_test.bind_select", wantWindow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			queryPlan, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)

			var fn *planpb.Function
			if tc.wantWindow {
				fn = findWindowFunctionByName(queryPlan.GetQuery(), "json_arrayagg")
			} else {
				fn = findAggregateByName(queryPlan.GetQuery(), "json_arrayagg")
			}
			require.NotNil(t, fn)
		})
	}
}

func TestBuildApproxPercentileWithinGroupPreservesOrdinaryForm(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name          string
		sql           string
		wantDirection []byte
	}{
		{
			name: "ordinary",
			sql:  "select approx_percentile(a, 0.25) from select_test.bind_select",
		},
		{
			name:          "ordered ascending",
			sql:           "select approx_percentile(0.25) within group (order by a) from select_test.bind_select",
			wantDirection: []byte{0},
		},
		{
			name:          "ordered descending",
			sql:           "select approx_percentile(0.25) within group (order by a desc) from select_test.bind_select",
			wantDirection: []byte{1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			queryPlan, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			fn := findAggregateByName(queryPlan.GetQuery(), NameApproxPercentile)
			require.NotNil(t, fn)
			require.Len(t, fn.Args, 1)
			cfg := fn.GetAggConfig().GetPercentile()
			require.NotNil(t, cfg)
			require.Equal(t, tc.wantDirection != nil, cfg.WithinGroup)
			require.Equal(t, len(tc.wantDirection) == 1 && tc.wantDirection[0] == 1, cfg.Descending)
		})
	}
}

func TestBuildMedianWithinGroup(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, sql := range []string{
		"select median() within group (order by a) from select_test.bind_select",
		"select median() within group (order by a desc) from select_test.bind_select",
		"select median() within group (order by 1) from select_test.bind_select",
		"select median() within group (order by (select 1)) from select_test.bind_select",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)

			queryPlan, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			fn := findAggregateByName(queryPlan.GetQuery(), "median")
			require.NotNil(t, fn)
			require.Len(t, fn.Args, 1)
		})
	}
}

func TestBuildPreparedMedianWithinGroup(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"select median() within group (order by cast(? as signed)) from select_test.bind_select", 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)
	_, err = BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, true, nil)
	require.NoError(t, err)
}

func TestMedianWithinGroupDoesNotDuplicateScalarSubqueryPlan(t *testing.T) {
	build := func(sql string) *planpb.Query {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		queryPlan, err := BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, false, nil)
		require.NoError(t, err)
		return queryPlan.GetQuery()
	}

	ordinary := build("select median((select 1)) from select_test.bind_select")
	ordered := build("select median() within group (order by (select 1)) from select_test.bind_select")
	countNodeTypes := func(query *planpb.Query) map[int32]int {
		counts := make(map[int32]int)
		for _, node := range query.Nodes {
			counts[int32(node.NodeType)]++
		}
		return counts
	}
	require.Equal(t, countNodeTypes(ordinary), countNodeTypes(ordered))
}

func TestBuildMedianWithinGroupRejectsInvalidShape(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name       string
		sql        string
		parseErr   bool
		buildError string
	}{
		{
			name:     "direct argument is not part of ordered set form",
			sql:      "select median(a) within group (order by a) from select_test.bind_select",
			parseErr: true,
		},
		{
			name:     "missing within group",
			sql:      "select median() from select_test.bind_select",
			parseErr: true,
		},
		{
			name:     "explicit null ordering is not in mysql dialect",
			sql:      "select median() within group (order by a nulls first) from select_test.bind_select",
			parseErr: true,
		},
		{
			name:       "multiple order expressions",
			sql:        "select median() within group (order by a, b) from select_test.bind_select",
			buildError: "median requires exactly one WITHIN GROUP ORDER BY expression",
		},
		{
			name:       "invalid order expression",
			sql:        "select median() within group (order by missing_column) from select_test.bind_select",
			buildError: "missing_column",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			if tc.parseErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			_, err = BuildPlan(ctx, stmt, false, nil)
			require.ErrorContains(t, err, tc.buildError)
		})
	}
}

func BenchmarkBuildMedianForms(b *testing.B) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{name: "ordinary", sql: "select median(a) from select_test.bind_select"},
		{name: "within_group", sql: "select median() within group (order by a) from select_test.bind_select"},
		{name: "ordinary_scalar_subquery", sql: "select median((select 1)) from select_test.bind_select"},
		{name: "within_group_scalar_subquery", sql: "select median() within group (order by (select 1)) from select_test.bind_select"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := NewMockCompilerContext(true, newPlanTestProcess(b))
			b.ReportAllocs()
			for b.Loop() {
				stmt, err := parsers.ParseOne(b.Context(), dialect.MYSQL, tc.sql, 1)
				if err != nil {
					b.Fatal(err)
				}
				_, err = BuildPlan(ctx, stmt, false, nil)
				stmt.Free()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestBuildOrderedSetPercentileRejectsNonConstant(t *testing.T) {
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select percentile_cont(b) within group (order by a) from select_test.bind_select", 1)
	require.NoError(t, err)
	_, err = BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, false, nil)
	require.ErrorContains(t, err, "percentile argument of percentile_cont must be a non-null constant")
}

func TestBuildApproxPercentileWithinGroupRejectsInvalidShape(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "ordinary arguments combined with within group",
			sql:  "select approx_percentile(a, 0.5) within group (order by b) from select_test.bind_select",
			want: "approx_percentile requires exactly one percentile argument",
		},
		{
			name: "multiple order expressions",
			sql:  "select approx_percentile(0.5) within group (order by a, b) from select_test.bind_select",
			want: "approx_percentile requires exactly one WITHIN GROUP ORDER BY expression",
		},
		{
			name: "nonconstant percentile",
			sql:  "select approx_percentile(b) within group (order by a) from select_test.bind_select",
			want: "percentile argument of approx_percentile must be a non-null constant",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			_, err = BuildPlan(ctx, stmt, false, nil)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestBuildOrderedSetPercentileRejectsInvalidWithinGroupShape(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "missing within group",
			sql:  "select percentile_cont(0.5) from select_test.bind_select",
			want: "percentile_cont requires WITHIN GROUP",
		},
		{
			name: "multiple order expressions",
			sql:  "select percentile_cont(0.5) within group (order by a, b) from select_test.bind_select",
			want: "percentile_cont requires exactly one WITHIN GROUP ORDER BY expression",
		},
		{
			name: "null percentile",
			sql:  "select percentile_cont(null) within group (order by a) from select_test.bind_select",
			want: "percentile argument of percentile_cont must be a non-null constant",
		},
		{
			name: "non numeric order expression",
			sql:  "select percentile_cont(0.5) within group (order by n_name) from nation",
			want: "",
		},
		{
			name: "maximum width decimal continuous interpolation",
			sql:  "select percentile_cont(0.5) within group (order by cast(a as decimal(38,0))) from select_test.bind_select",
			want: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			_, err = BuildPlan(ctx, stmt, false, nil)
			if tc.want == "" {
				require.Error(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}

func TestBuildOrderedSetWindowFunctions(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name      string
		function  string
		sql       string
		wantArgs  int
		direction []byte
	}{
		{
			name:      "continuous partition",
			function:  NamePercentileCont,
			sql:       "select percentile_cont(0.5) within group (order by a) over (partition by b) from select_test.bind_select",
			wantArgs:  1,
			direction: []byte{0},
		},
		{
			name:      "discrete descending with window order",
			function:  NamePercentileDisc,
			sql:       "select percentile_disc(0.75) within group (order by a desc) over (partition by b order by a) from select_test.bind_select",
			wantArgs:  1,
			direction: []byte{1},
		},
		{
			name:      "approximate",
			function:  NameApproxPercentile,
			sql:       "select approx_percentile(0.25) within group (order by a) over () from select_test.bind_select",
			wantArgs:  1,
			direction: []byte{0},
		},
		{
			name:     "median",
			function: NameMedian,
			sql:      "select median() within group (order by a desc) over () from select_test.bind_select",
			wantArgs: 1,
		},
		{
			name:     "ordinary approximate remains supported",
			function: NameApproxPercentile,
			sql:      "select approx_percentile(a, 0.25) over () from select_test.bind_select",
			wantArgs: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			queryPlan, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)

			fn := findWindowFunctionByName(queryPlan.GetQuery(), tc.function)
			require.NotNil(t, fn)
			require.Len(t, fn.Args, tc.wantArgs)
			require.Equal(t, tc.direction, percentileDirection(fn))
			require.Nil(t, findAggregateByName(queryPlan.GetQuery(), tc.function))
		})
	}
}

func TestBuildOrderedSetWindowRejectsInvalidShape(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "missing within group",
			sql:  "select percentile_cont(0.5) over () from select_test.bind_select",
			want: "percentile_cont requires WITHIN GROUP",
		},
		{
			name: "multiple within group order expressions",
			sql:  "select percentile_disc(0.5) within group (order by a, b) over () from select_test.bind_select",
			want: "percentile_disc requires exactly one WITHIN GROUP ORDER BY expression",
		},
		{
			name: "ordinary arguments combined with within group",
			sql:  "select approx_percentile(a, 0.5) within group (order by b) over () from select_test.bind_select",
			want: "approx_percentile requires exactly one percentile argument",
		},
		{
			name: "nonconstant percentile",
			sql:  "select percentile_cont(b) within group (order by a) over () from select_test.bind_select",
			want: "percentile argument of percentile_cont must be a non-null constant",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			_, err = BuildPlan(ctx, stmt, false, nil)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestBuildPreparedOrderedSetWindow(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"select percentile_disc(?) within group (order by a desc) over (partition by b) from select_test.bind_select", 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, true, nil)
	require.NoError(t, err)
	fn := findWindowFunctionByName(queryPlan.GetQuery(), NamePercentileDisc)
	require.NotNil(t, fn)
	require.Len(t, fn.Args, 1)
	require.True(t, preparedExprContainsParam(fn.AggConfig.GetPercentile().GetFraction()))
	require.Equal(t, []byte{1}, percentileDirection(fn))
}

func TestPreparedOrderedSetWindowPlanRoundTrip(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"select percentile_disc(?) within group (order by a desc) "+
			"over (partition by b order by a rows between unbounded preceding and current row) "+
			"from select_test.bind_select", 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)

	queryPlan, err := BuildPlan(NewMockCompilerContext(true, newPlanTestProcess(t)), stmt, true, nil)
	require.NoError(t, err)
	original := queryPlan.GetQuery()
	wire, err := original.Marshal()
	require.NoError(t, err)
	var restored planpb.Query
	require.NoError(t, restored.Unmarshal(wire))

	originalWindow := findWindowSpecByName(original, NamePercentileDisc)
	restoredWindow := findWindowSpecByName(&restored, NamePercentileDisc)
	require.NotNil(t, originalWindow)
	require.NotNil(t, restoredWindow)
	require.Equal(t, originalWindow, restoredWindow,
		"persisted plan must retain the prepared marker, aggregate direction, partition, order, and frame")
	restoredFn := restoredWindow.WindowFunc.GetF()
	require.Len(t, restoredFn.Args, 1)
	require.True(t, preparedExprContainsParam(restoredFn.AggConfig.GetPercentile().GetFraction()))
	require.Equal(t, []byte{1}, percentileDirection(restoredFn))
}
