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
	"math"
	"math/big"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// One-sided range selectivity at the edges of the statistics (#34577): rounded literals,
// uninitialized and nonfinite bounds, fractional and discrete domains, NULLs and transient
// statistics.

func rangeSelPartContext(t *testing.T) (*fixedStatsCompilerContext, *statsinfo.StatsInfo) {
	t.Helper()
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)),
		statsCache:          NewStatsCache(),
	}}
	part := ctx.tables["part"]
	stats := &statsinfo.StatsInfo{
		TableName: "part", TableCnt: 1000000, BlockNumber: 200,
		NdvMap: make(map[string]float64), DataTypeMap: make(map[string]uint64),
		MinValMap: make(map[string]float64), MaxValMap: make(map[string]float64),
	}
	for _, col := range part.Cols {
		stats.NdvMap[col.Name] = stats.TableCnt
		stats.DataTypeMap[col.Name] = uint64(col.Typ.Id)
	}
	ctx.statsCache.Set(part.TblId, stats)
	return ctx, stats
}

func rangeSelBuiltPlan(t *testing.T, ctx CompilerContext, sql string, prepared bool) *Plan {
	t.Helper()
	stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)
	p, err := BuildPlan(ctx, stmt, prepared, nil)
	require.NoError(t, err)
	return p
}

func rangeSelScan(t *testing.T, p *Plan, table string) *planpb.Node {
	t.Helper()
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef != nil && node.TableDef.Name == table {
			return node
		}
	}
	t.Fatalf("table %s was not found", table)
	return nil
}

func rangeSelIndexContext(t *testing.T) (*fixedStatsCompilerContext, *statsinfo.StatsInfo) {
	t.Helper()
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	addIndexHintChoiceTableForTest(mock)
	table := mock.ctxt.tables["index_hint_t"]
	table.Indexes = table.Indexes[:1]
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{MockCompilerContext: &mock.ctxt, statsCache: NewStatsCache()}}
	stats := &statsinfo.StatsInfo{TableName: table.Name, TableCnt: 1000000, BlockNumber: 200,
		NdvMap:    map[string]float64{"id": 1000000, "a": 100, "b": 1000000},
		MinValMap: map[string]float64{"a": 1}, MaxValMap: map[string]float64{"a": 100},
		NullCntMap: map[string]uint64{"a": 0}, DataTypeMap: map[string]uint64{"a": uint64(types.T_int32)},
		SizeMap: map[string]uint64{"id": 4000000, "a": 4000000, "b": 4000000}}
	ctx.statsCache.Set(table.TblId, stats)
	indexTable := mock.ctxt.tables["idx_hint_a"]
	ctx.statsCache.Set(indexTable.TblId, &statsinfo.StatsInfo{TableName: indexTable.Name, TableCnt: 1000000, BlockNumber: 200,
		NdvMap:  map[string]float64{catalog.IndexTableIndexColName: 1000000, catalog.IndexTablePrimaryColName: 1000000},
		SizeMap: map[string]uint64{catalog.IndexTableIndexColName: 16000000, catalog.IndexTablePrimaryColName: 4000000}})
	return ctx, stats
}

func TestRangeSelectivityRoundedBounds(t *testing.T) {
	const base int64 = 1 << 53
	kinds := []struct {
		name string
		calc func(int64) float64
	}{
		{"int64", func(v int64) float64 {
			return calcSelectivityByMinMax("<", float64(base), float64(base), types.T_int64, []*planpb.Literal{{Value: &planpb.Literal_I64Val{I64Val: v}}})
		}},
		{"uint64", func(v int64) float64 {
			return calcSelectivityByMinMax("<", float64(base), float64(base), types.T_uint64, []*planpb.Literal{{Value: &planpb.Literal_U64Val{U64Val: uint64(v)}}})
		}},
		{"datetime", func(v int64) float64 {
			return calcSelectivityByMinMax("<", float64(base), float64(base), types.T_datetime, []*planpb.Literal{{Value: &planpb.Literal_Datetimeval{Datetimeval: v}}})
		}},
		{"decimal64", func(v int64) float64 {
			expr := makeDecimalComparisonExpr("<", 1, 0)
			expr.GetF().Args[1].GetLit().Value = &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: v}}
			return calcSelectivityByMinMaxForDecimal("<", float64(base), float64(base), expr)
		}},
		{"decimal128", func(v int64) float64 {
			expr := makeDecimalComparisonExpr("<", 1, 0)
			expr.GetF().Args[0].Typ.Id = int32(types.T_decimal128)
			expr.GetF().Args[0].Typ.Width = 38
			expr.GetF().Args[1].Typ.Id = int32(types.T_decimal128)
			expr.GetF().Args[1].Typ.Width = 38
			expr.GetF().Args[1].GetLit().Value = &planpb.Literal_Decimal128Val{Decimal128Val: &planpb.Decimal128{A: v}}
			return calcSelectivityByMinMaxForDecimal("<", float64(base), float64(base), expr)
		}},
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			t.Run("control", func(t *testing.T) {
				require.Equal(t, 1.0, kind.calc(base+2))
			})
			t.Run("rounded", func(t *testing.T) {
				require.Equal(t, 0.1, kind.calc(base+1), "an inexact bound should use the default estimate")
			})
		})
	}
}

func TestRangeSelectivityRoundedDecimalScale(t *testing.T) {
	kinds := []struct {
		name string
		base int64
		min  float64
		calc func(int64, float64) float64
	}{
		{"decimal64", 100_000_000_000_000_000, 0.1, func(value int64, min float64) float64 {
			expr := makeDecimalComparisonExpr("<", 0, 0)
			expr.GetF().Args[0].Typ.Scale = 18
			expr.GetF().Args[1].Typ.Scale = 18
			expr.GetF().Args[1].GetLit().Value = &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: value}}
			return calcSelectivityByMinMaxForDecimal("<", min, min, expr)
		}},
		{"decimal128", 1_000_000_000_000_000_000, 1, func(value int64, min float64) float64 {
			expr := makeDecimalComparisonExpr("<", 0, 0)
			expr.GetF().Args[0].Typ.Id = int32(types.T_decimal128)
			expr.GetF().Args[0].Typ.Width = 38
			expr.GetF().Args[0].Typ.Scale = 18
			expr.GetF().Args[1].Typ.Id = int32(types.T_decimal128)
			expr.GetF().Args[1].Typ.Width = 38
			expr.GetF().Args[1].Typ.Scale = 18
			expr.GetF().Args[1].GetLit().Value = &planpb.Literal_Decimal128Val{Decimal128Val: &planpb.Decimal128{A: value}}
			return calcSelectivityByMinMaxForDecimal("<", min, min, expr)
		}},
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			t.Run("control", func(t *testing.T) { require.Equal(t, 1.0, kind.calc(kind.base+1000, kind.min)) })
			t.Run("rounded", func(t *testing.T) { require.Equal(t, 0.1, kind.calc(kind.base+1, kind.min)) })
		})
	}
}

func TestRangeSelectivityZeroBounds(t *testing.T) {
	kinds := []struct {
		name string
		calc func(float64, int64) float64
	}{
		{"int64", func(hi float64, value int64) float64 {
			return calcSelectivityByMinMax("<", 0, hi, types.T_int64, []*planpb.Literal{{Value: &planpb.Literal_I64Val{I64Val: value}}})
		}},
		{"float64", func(hi float64, value int64) float64 {
			return calcSelectivityByMinMax("<", 0, hi, types.T_float64, []*planpb.Literal{{Value: &planpb.Literal_Dval{Dval: float64(value)}}})
		}},
		{"decimal64", func(hi float64, value int64) float64 {
			return calcSelectivityByMinMaxForDecimal("<", 0, hi, makeDecimalComparisonExpr("<", float64(value), 2))
		}},
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			t.Run("control", func(t *testing.T) { require.Equal(t, 1.0, kind.calc(1, 10)) })
			t.Run("empty_control", func(t *testing.T) { require.Equal(t, 1e-8, kind.calc(1, 0)) })
			if kind.name != "decimal64" {
				t.Run("zero", func(t *testing.T) {
					require.Equal(t, 0.1, kind.calc(0, 10), "uninitialized bounds should use the default estimate")
				})
			}
			t.Run("zero_at_bound", func(t *testing.T) {
				require.Equal(t, 0.1, kind.calc(0, 0), "uninitialized bounds should use the default estimate")
			})
		})
	}
}

func TestRangeSelectivityWideFloatBounds(t *testing.T) {
	calc := func(min, max, value float64) float64 {
		return calcSelectivityByMinMax("<=", min, max, types.T_float64, []*planpb.Literal{{Value: &planpb.Literal_Dval{Dval: value}}})
	}
	calc32 := func(max float64, value float32) float64 {
		return calcSelectivityByMinMax("<=", 0, max, types.T_float32, []*planpb.Literal{{Value: &planpb.Literal_Fval{Fval: value}}})
	}
	t.Run("control", func(t *testing.T) { require.Equal(t, 1.0, calc(-1e300, 1e300, 1e300)) })
	t.Run("wide", func(t *testing.T) { require.Equal(t, 1.0, calc(-1e308, 1e308, 1e308)) })
	t.Run("infinite", func(t *testing.T) { require.Equal(t, 1.0, calc(0, math.Inf(1), math.Inf(1))) })
	t.Run("float32_control", func(t *testing.T) { require.Equal(t, 1.0, calc32(100, 100)) })
	t.Run("float32_infinite", func(t *testing.T) { require.Equal(t, 1.0, calc32(math.Inf(1), float32(math.Inf(1)))) })
}

func TestRangeSelectivityFloatSpecialValues(t *testing.T) {
	calc := func(min, max, value float64, op string) float64 {
		return calcSelectivityByMinMax(op, min, max, types.T_float64, []*planpb.Literal{{Value: &planpb.Literal_Dval{Dval: value}}})
	}
	require.Equal(t, 0.1, calc(math.NaN(), math.NaN(), 5, "<"))
	require.Equal(t, 0.1, calc(math.NaN(), 10, 5, "<"))
	require.Equal(t, 0.1, calc(0, math.NaN(), 5, "<"))
	require.Equal(t, 1.0, calc(1, 10, math.Inf(1), "<"))
	require.Equal(t, 1.0, calc(1, 10, math.Inf(-1), ">"))
	require.Equal(t, 1e-8, calc(1, 10, math.Inf(-1), "<"))
	require.Equal(t, 1e-8, calc(1, 10, math.Inf(1), ">"))
	require.Equal(t, 1.0, calc(math.Inf(1), math.Inf(1), math.Inf(1), "<="))
	require.Equal(t, 1e-8, calc(math.Inf(1), math.Inf(1), math.Inf(1), "<"))
	value32 := &planpb.Literal{Value: &planpb.Literal_Fval{Fval: float32(math.NaN())}}
	require.Equal(t, 0.1, calcSelectivityByMinMax("<", 1, 10, types.T_float32, []*planpb.Literal{value32}))
}

func TestRangeSelectivityFractionalDomain(t *testing.T) {
	calc := func(value float64) float64 {
		return calcSelectivityByMinMax("<", 0, 1, types.T_float64, []*planpb.Literal{{Value: &planpb.Literal_Dval{Dval: value}}})
	}
	t.Run("control", func(t *testing.T) { require.Equal(t, 1.0, calc(2)) })
	t.Run("narrow", func(t *testing.T) {
		matched := 0
		for i := 0; i <= 10000; i++ {
			if float64(i)/10000 < 0.001 {
				matched++
			}
		}
		actual := float64(matched) / 10001
		require.InDelta(t, 10.0/10001, actual, 1e-12)
		require.Less(t, calc(0.001), 10*actual)
	})
}

func TestRangeSelectivityTwoDayDomain(t *testing.T) {
	first := types.DateFromCalendar(2024, 1, 1)
	last := types.DateFromCalendar(2024, 1, 2)
	calc := func(value types.Date) float64 {
		return calcSelectivityByMinMax("<", float64(first), float64(last), types.T_date, []*planpb.Literal{{Value: &planpb.Literal_Dateval{Dateval: int32(value)}}})
	}
	t.Run("control", func(t *testing.T) { require.Equal(t, 1.0, calc(last+1)) })
	t.Run("two_days", func(t *testing.T) { require.Equal(t, 0.5, calc(last)) })
}

func TestRangeSelectivityLargeIntegerSpan(t *testing.T) {
	calc := func(min, max int64) float64 {
		return calcSelectivityByMinMax("<", float64(min), float64(max), types.T_int64, []*planpb.Literal{{Value: &planpb.Literal_I64Val{I64Val: max}}})
	}
	t.Run("control", func(t *testing.T) { require.Equal(t, 0.5, calc(1<<52-2, 1<<52-1)) })
	t.Run("large", func(t *testing.T) { require.Equal(t, 0.5, calc(1<<52, 1<<52+1)) })
}

func TestRangeSelectivityPlanFractionFilterOrder(t *testing.T) {
	for _, tc := range []struct {
		name string
		max  float64
	}{
		{"control", 100},
		{"narrow", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stats := rangeSelPartContext(t)
			part := ctx.tables["part"]
			var price *planpb.ColDef
			for _, col := range part.Cols {
				if col.Name == "p_retailprice" {
					price = col
				}
			}
			require.NotNil(t, price)
			price.Typ.Id = int32(types.T_float64)
			stats.DataTypeMap["p_retailprice"] = uint64(types.T_float64)
			stats.MinValMap["p_retailprice"], stats.MaxValMap["p_retailprice"] = 0, tc.max
			p := rangeSelBuiltPlan(t, ctx, "select p_partkey from part where p_retailprice < 0.001 and regexp_like('a', p_name)", false)
			scan := rangeSelScan(t, p, "part")
			require.Len(t, scan.FilterList, 2)
			t.Logf("first filter %s, selectivity %g", scan.FilterList[0].GetF().Func.ObjName, scan.FilterList[0].Selectivity)
			require.Equal(t, "<", scan.FilterList[0].GetF().Func.ObjName)
		})
	}
}

func TestRangeSelectivityPlanDateRange(t *testing.T) {
	for _, tc := range []struct {
		name, date string
		want       float64
	}{{"control", "2024-01-03", 1}, {"two_days", "2024-01-02", 0.5}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, _ := rangeSelPartContext(t)
			table := ctx.tables["lineitem"]
			stats := &statsinfo.StatsInfo{TableName: table.Name, TableCnt: 1000000, BlockNumber: 200,
				DataTypeMap: map[string]uint64{"l_shipdate": uint64(types.T_date)},
				MinValMap:   map[string]float64{"l_shipdate": float64(types.DateFromCalendar(2024, 1, 1))},
				MaxValMap:   map[string]float64{"l_shipdate": float64(types.DateFromCalendar(2024, 1, 2))}}
			ctx.statsCache.Set(table.TblId, stats)
			p := rangeSelBuiltPlan(t, ctx, "select l_orderkey from lineitem where l_shipdate < date '"+tc.date+"'", false)
			scan := rangeSelScan(t, p, table.Name)
			t.Logf("selectivity %g", scan.Stats.Selectivity)
			require.InDelta(t, tc.want, scan.Stats.Selectivity, 1e-12)
		})
	}
}

func TestRangeSelectivityNullableIndexChoice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		max    float64
		nulls  uint64
		filter string
	}{
		{"control", 1000000, 0, "a < 11"},
		{"nullable", 100, 999990, "a < 101"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stats := rangeSelIndexContext(t)
			stats.MaxValMap["a"], stats.NullCntMap["a"] = tc.max, tc.nulls
			stats.NdvMap["a"] = stats.TableCnt - float64(tc.nulls)
			p := rangeSelBuiltPlan(t, ctx, "select b from index_hint_t where "+tc.filter, false)
			require.Equal(t, "idx_a", findFirstIndexScanName(p))
		})
	}
}

func TestRangeSelectivityPlanUninitialized(t *testing.T) {
	for _, tc := range []struct {
		name     string
		min, max float64
		want     float64
	}{
		{"control", 1, 100, 1},
		{"uninitialized", 0, 0, 0.1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stats := rangeSelPartContext(t)
			stats.MinValMap["p_size"], stats.MaxValMap["p_size"] = tc.min, tc.max
			delete(stats.NdvMap, "p_size")
			p := rangeSelBuiltPlan(t, ctx, "select p_partkey from part where p_size < 101", false)
			scan := rangeSelScan(t, p, "part")
			require.Equal(t, tc.want, scan.Stats.Selectivity)
		})
	}
}

func TestRangeSelectivityTransientRange(t *testing.T) {
	for _, tc := range []struct {
		name, tableName string
		missing         bool
		want            float64
	}{
		{"published", "part", false, 1},
		{"missing_control", "", true, 0.1},
		{"borrowed", "", false, 0.1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stats := rangeSelPartContext(t)
			stats.TableName = tc.tableName
			stats.MinValMap["p_size"], stats.MaxValMap["p_size"] = 1, 100
			stats.NdvMap["p_size"] = 100
			if tc.missing {
				delete(stats.MaxValMap, "p_size")
			}
			p := rangeSelBuiltPlan(t, ctx, "select p_size from part where p_size < 101", false)
			scan := rangeSelScan(t, p, "part")
			require.Equal(t, tc.want, scan.Stats.Selectivity)
		})
	}
}

func TestRangeSelectivityTransientMembership(t *testing.T) {
	for _, tc := range []struct {
		name    string
		missing bool
	}{{"missing_control", true}, {"borrowed", false}} {
		t.Run(tc.name, func(t *testing.T) {
			b, _ := aggregateMembershipTestBuilder(t)
			domain := b.qry.Nodes[1]
			key := GetColExpr(domain.TableDef.Cols[0].Typ, domain.BindingTags[0], 0)
			expr, err := BindFuncExprImplByPlanExpr(b.GetContext(), ">=", []*planpb.Expr{key, makePlan2Int32ConstExprWithType(1)})
			require.NoError(t, err)
			stats := &statsinfo.StatsInfo{TableCnt: 100000,
				MinValMap: map[string]float64{"part": 1}, MaxValMap: map[string]float64{"part": 20},
				DataTypeMap: map[string]uint64{"part": uint64(types.T_int32)}}
			if tc.missing {
				delete(stats.MaxValMap, "part")
			}
			b.compCtx.GetStatsCache().Set(domain.TableDef.TblId, stats)
			expr.Selectivity = estimateNonEqualitySelectivity(expr, ">=", b)
			domain.FilterList[0].GetF().Args[1] = makePlan2StringConstExprWithType("%")
			domain.FilterList = append(domain.FilterList, expr)
			domain.Stats = &planpb.Stats{TableCnt: 100000, Outcnt: 100000 * andSelectivity(0.2, expr.Selectivity)}
			rows, _, ok := b.aggregateMembershipDomainRows(domain)
			require.True(t, ok)
			require.Equal(t, 10000.0, rows)
		})
	}
}

// A discrete column's min/max past 2^53 are rounded float64s: the real bound may lie on
// either side of a literal within one float64 step, so neither an empty nor a full range is
// proven. BIGINT 2^53 and 2^53+1 both record as 2^53; k > 2^53 keeps one of the two rows.
func TestRangeSelectivityRoundedStatsBounds(t *testing.T) {
	const base = float64(1 << 53)
	for _, tc := range []struct {
		name          string
		op            string
		min, max, val float64
		discrete      bool
		want          float64
	}{
		{"rounded max, greater", ">", base, base, base, true, 0.1},
		{"rounded max, at most", "<=", base, base, base, true, 0.1},
		{"rounded min, less: every possible min is at least 2^53", "<", base, base, base, true, 0.00000001},
		{"provably full: only 2^53 and 2^53+1 round to 2^53", ">=", base, base, base - 1, true, 1},
		{"provably empty below a rounded max", "<=", base, base, base - 1, true, 0.00000001},
		{"provably full, negative", "<=", -base, -base, -base + 1, true, 1},
		{"provably empty, negative", ">=", -base, -base, -base + 1, true, 0.00000001},
		{"rounded min decides >=: every possible min is at least 2^53", ">=", base, base, base, true, 1},
		{"2^53+2 stands only for itself", ">", base + 2, base + 2, base + 2, true, 0.00000001},
		{"2^53+2 stands only for itself, inclusive", ">=", base + 2, base + 2, base + 2, true, 1},
		{"control: past the rounding, greater", ">", base, base, base + 2, true, 0.00000001},
		{"control: past the rounding, less", "<", base, base, base + 2, true, 1},
		{"control: exact pair below 2^53", ">", base - 2, base - 1, base - 2, true, 0.5},
		{"control: float column keeps its bounds", ">", base, base, base, false, 0.00000001},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ, lit := types.T_float64, &planpb.Literal{Value: &planpb.Literal_Dval{Dval: tc.val}}
			if tc.discrete {
				typ, lit = types.T_int64, &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: int64(tc.val)}}
			}
			require.Equal(t, tc.want, calcSelectivityByMinMax(tc.op, tc.min, tc.max, typ, []*planpb.Literal{lit}))
		})
	}
}

// The same-column range merge carries the literal's precision: a decimal literal whose
// float64 rounds onto the bound leaves the comparison undecided, as it does alone.
func TestEstimateConjunctiveRangeRoundedLiteral(t *testing.T) {
	statsCache := NewStatsCache()
	stats := NewStatsInfo()
	stats.TableName = "lineitem"
	stats.TableCnt = 1000
	stats.DataTypeMap["d"] = uint64(types.T_decimal64)
	stats.MinValMap["d"], stats.MaxValMap["d"] = 0.1, 0.1
	statsCache.Set(1, stats)
	ctx := &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: statsCache}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	typ := planpb.Type{Id: int32(types.T_decimal64), Width: 18, Scale: 18}
	builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{{Name: "d", Typ: typ}}}
	less := func(value int64) *planpb.Expr {
		col := &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"}}}
		lit := &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
			Value: &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: value}}}}}
		return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "<"}, Args: []*planpb.Expr{col, lit}}}}
	}
	const tenth int64 = 100_000_000_000_000_000 // 0.1 at scale 18
	for _, tc := range []struct {
		name  string
		value int64
		want  float64
	}{
		{"control: literal past the bound", tenth + 1000, 1},
		{"rounded literal", tenth + 1, 0.1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := estimateConjunctiveRangeSelectivity([]*planpb.Expr{less(tc.value), less(tc.value + 5_000_000)}, builder)
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
	// Two bounds with one float64 merge the same in either order. The statistic 0.1 at scale
	// 18 is the float64 of more than one decimal, so even the exact literal 0.1 cannot decide.
	for _, order := range [][2]int64{{tenth, tenth + 1}, {tenth + 1, tenth}} {
		got, ok := estimateConjunctiveRangeSelectivity([]*planpb.Expr{less(order[0]), less(order[1])}, builder)
		require.True(t, ok)
		require.Equal(t, 0.1, got, "bounds %v", order)
	}
}

// Three bounds with one float64 and literals of different scales, in every order: the
// strongest literal, 0.0999999999999999999, rounds onto the bound, so the merged estimate is
// undecided whatever the order of the predicates.
func TestEstimateConjunctiveRangeTiedDecimalScales(t *testing.T) {
	statsCache := NewStatsCache()
	stats := NewStatsInfo()
	stats.TableName = "lineitem"
	stats.TableCnt = 1000
	stats.DataTypeMap["d"] = uint64(types.T_decimal128)
	stats.MinValMap["d"], stats.MaxValMap["d"] = 0.1, 0.1
	statsCache.Set(1, stats)
	ctx := &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: statsCache}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	colType := planpb.Type{Id: int32(types.T_decimal128), Width: 38, Scale: 19}
	builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{{Name: "d", Typ: colType}}}
	atMost := func(value int64, scale int32) *planpb.Expr {
		col := &planpb.Expr{Typ: colType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"}}}
		lit := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_decimal128), Width: 38, Scale: scale},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal128Val{Decimal128Val: &planpb.Decimal128{A: value}}}}}
		return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "<="}, Args: []*planpb.Expr{col, lit}}}}
	}
	a := atMost(100_000_000_000_000_001, 18) // 0.100000000000000001
	b := atMost(999_999_999_999_999_999, 19) // 0.0999999999999999999
	c := atMost(100_000_000_000_000_000, 18) // 0.1
	for _, order := range [][]*planpb.Expr{{a, b, c}, {a, c, b}, {b, a, c}, {b, c, a}, {c, a, b}, {c, b, a}} {
		got, ok := estimateConjunctiveRangeSelectivity(order, builder)
		require.True(t, ok)
		require.Equal(t, 0.1, got)
	}
}

// Two same-direction bounds whose float64 values order opposite to their decimals: on a
// DECIMAL(20,2) column with min = max = 0.11, d > 0.11 AND d > 0.10999999999999999999
// (scale 20, whose float64 is the larger) is as d > 0.11 alone, in either order; so is the
// negative upper mirror.
func TestEstimateConjunctiveRangeMixedScaleKeepsStrongerDecimal(t *testing.T) {
	colType := planpb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 2}
	newBuilder := func(value float64) *QueryBuilder {
		statsCache := NewStatsCache()
		stats := NewStatsInfo()
		stats.TableName = "t"
		stats.TableCnt = 1000
		stats.DataTypeMap["d"] = uint64(types.T_decimal128)
		stats.MinValMap["d"], stats.MaxValMap["d"] = value, value
		statsCache.Set(1, stats)
		ctx := &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: statsCache}
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
		builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{{Name: "d", Typ: colType}}}
		return builder
	}
	cmpExpr := func(op string, value types.Decimal128, scale int32) *planpb.Expr {
		col := &planpb.Expr{Typ: colType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"}}}
		lit := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_decimal128), Width: 38, Scale: scale},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal128Val{
				Decimal128Val: &planpb.Decimal128{A: int64(value.B0_63), B: int64(value.B64_127)}}}}}
		return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: op}, Args: []*planpb.Expr{col, lit}}}}
	}
	strong := types.Decimal128{B0_63: 11}                       // 0.11 at scale 2
	weak := types.Decimal128{B0_63: 10_999_999_999_999_999_999} // 0.10999999999999999999 at scale 20
	for _, tc := range []struct {
		name         string
		op           string
		value        float64
		strong, weak types.Decimal128
	}{
		{"lower", ">", 0.11, strong, weak},
		{"negative upper", "<", -0.11, strong.Minus(), weak.Minus()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := newBuilder(tc.value)
			s, w := cmpExpr(tc.op, tc.strong, 2), cmpExpr(tc.op, tc.weak, 20)
			want, ok := estimateConjunctiveRangeSelectivity([]*planpb.Expr{s}, builder)
			require.True(t, ok)
			require.Less(t, want, 0.01)
			for _, order := range [][]*planpb.Expr{{s, w}, {w, s}} {
				got, ok := estimateConjunctiveRangeSelectivity(order, builder)
				require.True(t, ok)
				require.Equal(t, want, got)
			}
		})
	}
}

// TestEstimateConjunctiveRangeKeepsExactStrongerBound checks the merge of two same-direction
// decimal bounds against the exactly stronger one: at random column and literal scales, with
// values a few units apart at the finer scale, the merged estimate equals the estimate of the
// stronger bound alone (the stricter one when they are equal).
func TestEstimateConjunctiveRangeKeepsExactStrongerBound(t *testing.T) {
	r := rand.New(rand.NewSource(decimalOracleSeed()))
	ops := []string{">", ">=", "<", "<="}
	for iter := 0; iter < 2000; iter++ {
		colScale := int32(r.Intn(21))
		colType := planpb.Type{Id: int32(types.T_decimal128), Width: 38, Scale: colScale}
		statsCache := NewStatsCache()
		stats := NewStatsInfo()
		stats.TableName = "t"
		stats.TableCnt = 1000
		stats.DataTypeMap["d"] = uint64(types.T_decimal128)
		base := int64(r.Intn(2000) - 1000)
		v := float64(base) / 100
		stats.MinValMap["d"], stats.MaxValMap["d"] = v, v+float64(r.Intn(3))/100
		statsCache.Set(1, stats)
		ctx := &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: statsCache}
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
		builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{{Name: "d", Typ: colType}}}
		// literal: base/100 moved by delta units of 10^-scale
		lit := func(scale int32, delta int64) (*planpb.Expr, *big.Rat) {
			c := new(big.Int).Mul(big.NewInt(base), new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
			c.Quo(c, big.NewInt(100))
			c.Add(c, big.NewInt(delta))
			x, ok := bigIntDecimal128(c)
			require.True(t, ok)
			e := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_decimal128), Width: 38, Scale: scale},
				Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal128Val{
					Decimal128Val: &planpb.Decimal128{A: int64(x.B0_63), B: int64(x.B64_127)}}}}}
			return e, new(big.Rat).SetFrac(c, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
		}
		cmpExpr := func(op string, l *planpb.Expr) *planpb.Expr {
			col := &planpb.Expr{Typ: colType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"}}}
			return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: op}, Args: []*planpb.Expr{col, l}}}}
		}
		lower := r.Intn(2) == 0
		pick := func() string {
			if lower {
				return ops[r.Intn(2)]
			}
			return ops[2+r.Intn(2)]
		}
		s1, s2 := 2+int32(r.Intn(19)), 2+int32(r.Intn(19))
		l1, v1 := lit(s1, int64(r.Intn(7)-3))
		l2, v2 := lit(s2, int64(r.Intn(7)-3))
		op1, op2 := pick(), pick()
		e1, e2 := cmpExpr(op1, l1), cmpExpr(op2, l2)
		c := v1.Cmp(v2)
		if !lower {
			c = -c
		}
		stronger := e1
		if c < 0 || (c == 0 && len(op2) == 1) {
			stronger = e2
		}
		want, ok := estimateConjunctiveRangeSelectivity([]*planpb.Expr{stronger}, builder)
		require.True(t, ok)
		for _, order := range [][]*planpb.Expr{{e1, e2}, {e2, e1}} {
			got, ok := estimateConjunctiveRangeSelectivity(order, builder)
			require.True(t, ok)
			require.Equal(t, want, got, "seed %d iter %d: col scale %d, d %s %s (scale %d) AND d %s %s (scale %d)",
				decimalOracleSeed(), iter, colScale, op1, v1.FloatString(int(s1)), s1, op2, v2.FloatString(int(s2)), s2)
		}
	}
}
