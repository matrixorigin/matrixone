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

// Range estimates at the edges of float64 precision (#34577): integers that round to a
// statistic past 2^53, the integer type limits, merged bounds that round together, and
// decimal literals of large scales. Each case is checked against an exact enumeration or
// arithmetic, with a passing control beside it.

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRangeSelectivityEdgeRoundedIntegerBounds(t *testing.T) {
	centers := []float64{
		1 << 53, (1 << 53) + 2, (1 << 53) + 4,
		-(1 << 53), -((1 << 53) + 2), -((1 << 53) + 4),
		1 << 63, -(1 << 63), 1 << 64,
	}
	for _, center := range centers {
		t.Run(new(big.Float).SetFloat64(center).Text('f', 0), func(t *testing.T) {
			middle, _ := new(big.Float).SetFloat64(center).Int(nil)
			var first, last *big.Int
			for offset := int64(-4096); offset <= 4096; offset++ {
				n := new(big.Int).Add(middle, big.NewInt(offset))
				value, _ := new(big.Float).SetPrec(256).SetInt(n).Float64()
				if value == center {
					if first == nil {
						first = new(big.Int).Set(n)
					}
					last = new(big.Int).Set(n)
				}
			}
			lo, hi := roundedStatsBoundIntegers(center)
			loInt, _ := lo.Int(nil)
			hiInt, _ := hi.Int(nil)
			require.Equal(t, first.String(), loInt.String())
			require.Equal(t, last.String(), hiInt.String())
		})
	}
}

func TestRangeSelectivityEdgeRangeDecisions(t *testing.T) {
	const b int64 = 1 << 53
	for _, bounds := range [][2]int64{
		{b, b}, {b, b + 2}, {b + 2, b + 4}, {b - 4, b},
		{-b, -b}, {-b - 2, -b}, {-b - 4, -b - 2}, {-b, -b + 4},
	} {
		min, max := float64(bounds[0]), float64(bounds[1])
		for _, op := range []string{"<", "<=", ">", ">="} {
			for _, center := range []float64{min, max} {
				for step := -4; step <= 4; step++ {
					val := center
					for n := 0; n < int(math.Abs(float64(step))); n++ {
						direction := math.Inf(1)
						if step < 0 {
							direction = math.Inf(-1)
						}
						val = math.Nextafter(val, direction)
					}
					v := int64(val)
					var seen, emptyFirst, fullFirst, sameEmpty, sameFull bool
					for lo := bounds[0] - 8; lo <= bounds[0]+8; lo++ {
						if float64(lo) != min {
							continue
						}
						for hi := bounds[1] - 8; hi <= bounds[1]+8; hi++ {
							if float64(hi) != max || lo > hi {
								continue
							}
							var empty, full bool
							switch op {
							case "<":
								empty, full = lo >= v, hi < v
							case "<=":
								empty, full = lo > v, hi <= v
							case ">":
								empty, full = hi <= v, lo > v
							case ">=":
								empty, full = hi < v, lo >= v
							}
							if !seen {
								seen, emptyFirst, fullFirst, sameEmpty, sameFull = true, empty, full, true, true
							} else {
								sameEmpty = sameEmpty && empty == emptyFirst
								sameFull = sameFull && full == fullFirst
							}
						}
					}
					require.True(t, seen)
					got := calcSelectivityByMinMax(op, min, max, types.T_int64, []*planpb.Literal{{Value: &planpb.Literal_I64Val{I64Val: v}}})
					if !(sameEmpty && sameFull) {
						require.Equal(t, 0.1, got, "bounds %v %s %v", bounds, op, val)
					}
					if sameEmpty && emptyFirst {
						require.Equal(t, 0.00000001, got, "bounds %v %s %v", bounds, op, val)
					}
					if sameFull && fullFirst {
						require.Equal(t, 1.0, got, "bounds %v %s %v", bounds, op, val)
					}
				}
			}
		}
	}
}

func TestRangeSelectivityEdgeRangeEndpointEstimates(t *testing.T) {
	const base int64 = 1 << 53
	for _, tc := range []struct {
		name            string
		min, max, value int64
		op              string
		want            float64
	}{
		{"control inclusive", base - 7, base - 3, base - 7, "<=", 0.2},
		{"large inclusive", base + 2, base + 6, base + 2, "<=", 0.2},
		{"control strict", base - 7, base - 3, base - 7, ">", 0.8},
		{"large strict", base + 2, base + 6, base + 2, ">", 0.8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lit := &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: tc.value}}
			got := calcSelectivityByMinMax(tc.op, float64(tc.min), float64(tc.max), types.T_int64, []*planpb.Literal{lit})
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRangeSelectivityEdgeSignedMinimumRange(t *testing.T) {
	for _, tc := range []struct {
		name     string
		value    int64
		min, max float64
	}{
		{"control", 1 << 53, float64(1 << 53), float64(1 << 53)},
		{"minimum", math.MinInt64, float64(math.MinInt64), float64(math.MinInt64)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lit := &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: tc.value}}
			got := calcSelectivityByMinMax(">=", tc.min, tc.max, types.T_int64, []*planpb.Literal{lit})
			require.Equal(t, 1.0, got)
		})
	}
}

func TestRangeSelectivityEdgeSignedMinimumPrecision(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value int64
	}{
		{"control", -(1 << 53)},
		{"minimum", math.MinInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lit := &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: tc.value}}
			require.True(t, literalFloatExact(lit, float64(tc.value)))
		})
	}
}

func TestRangeSelectivityEdgeMergedRoundedBounds(t *testing.T) {
	const base int64 = 1 << 53
	for _, tc := range []struct {
		name  string
		bound int64
		want  float64
	}{
		{"control exact bound", base + 2, 1e-8},
		{"rounded bound", base, 0.1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewStatsCache()
			stats := NewStatsInfo()
			stats.TableName, stats.TableCnt = "lineitem", 1000
			stats.DataTypeMap["d"] = uint64(types.T_int64)
			stats.MinValMap["d"], stats.MaxValMap["d"] = float64(tc.bound), float64(tc.bound)
			cache.Set(1, stats)
			ctx := &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: cache}
			builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
			typ := planpb.Type{Id: int32(types.T_int64)}
			builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{{Name: "d", Typ: typ}}}
			compare := func(op string, value int64) *planpb.Expr {
				col := &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"}}}
				lit := &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: value}}}}
				return &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: op}, Args: []*planpb.Expr{col, lit}}}}
			}
			lower := compare(">", tc.bound)
			upper := compare("<=", tc.bound+2)
			require.Equal(t, tc.want, estimateNonEqualitySelectivity(lower, ">", builder))
			got, ok := estimateConjunctiveRangeSelectivity([]*planpb.Expr{lower, upper}, builder)
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRangeSelectivityEdgePlanMergedRoundedBounds(t *testing.T) {
	for _, tc := range []struct {
		name, lower, upper string
		bound              float64
		want               float64
	}{
		{"control exact bound", "9007199254740994", "9007199254740996", (1 << 53) + 2, 1e-8},
		{"rounded bound", "9007199254740992", "9007199254740994", 1 << 53, 0.1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stats := rangeSelPartContext(t)
			for _, col := range ctx.tables["part"].Cols {
				if col.Name == "p_size" {
					col.Typ.Id = int32(types.T_int64)
				}
			}
			stats.DataTypeMap["p_size"] = uint64(types.T_int64)
			stats.MinValMap["p_size"], stats.MaxValMap["p_size"] = tc.bound, tc.bound
			p := rangeSelBuiltPlan(t, ctx, "select p_size from part where p_size > "+tc.lower+" and p_size <= "+tc.upper, false)
			scan := rangeSelScan(t, p, "part")
			t.Logf("selectivity %g", scan.Stats.Selectivity)
			require.Equal(t, tc.want, scan.Stats.Selectivity)
		})
	}
}

// Bounds 0.5, 0.5+1e-38 and 0.5-1e-38 share the float64 of the recorded min and max 0.5. On
// a DECIMAL(38,38) column many values record as 0.5, so no merge decides; on a DECIMAL(38,1)
// column 0.5 is the only one, so the exact bound 0.5 keeps every row and 0.5-1e-38 none.
func TestRangeSelectivityEdgeLargeScaleBounds(t *testing.T) {
	for _, sc := range []struct {
		scale int32
		want  [4]float64
	}{
		{38, [4]float64{0.1, 0.1, 0.1, 0.1}},
		{1, [4]float64{1, 1, 0.00000001, 0.00000001}},
	} {
		cache := NewStatsCache()
		stats := NewStatsInfo()
		stats.TableName, stats.TableCnt = "lineitem", 1000
		stats.DataTypeMap["d"] = uint64(types.T_decimal128)
		stats.MinValMap["d"], stats.MaxValMap["d"] = 0.5, 0.5
		cache.Set(1, stats)
		ctx := &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: cache}
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
		colType := planpb.Type{Id: int32(types.T_decimal128), Width: 38, Scale: sc.scale}
		builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{{Name: "d", Typ: colType}}}
		makeBound := func(coefficient *big.Int, scale int32, narrow bool) *planpb.Expr {
			col := &planpb.Expr{Typ: colType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"}}}
			lit := &planpb.Literal{}
			typ := planpb.Type{Id: int32(types.T_decimal128), Width: 38, Scale: scale}
			if narrow {
				typ.Id, typ.Width = int32(types.T_decimal64), 18
				lit.Value = &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: coefficient.Int64()}}
			} else {
				lo := coefficient.Uint64()
				hi := new(big.Int).Rsh(new(big.Int).Set(coefficient), 64).Uint64()
				lit.Value = &planpb.Literal_Decimal128Val{Decimal128Val: &planpb.Decimal128{A: int64(lo), B: int64(hi)}}
			}
			return &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "<="}, Args: []*planpb.Expr{col, {Typ: typ, Expr: &planpb.Expr_Lit{Lit: lit}}}}}}
		}
		mid := new(big.Int).Mul(big.NewInt(5), new(big.Int).Exp(big.NewInt(10), big.NewInt(37), nil))
		a := makeBound(big.NewInt(5), 1, true)
		b := makeBound(new(big.Int).Add(mid, big.NewInt(1)), 38, false)
		c := makeBound(new(big.Int).Sub(mid, big.NewInt(1)), 38, false)
		for i, tc := range []struct {
			name  string
			exprs []*planpb.Expr
		}{
			{"exact first", []*planpb.Expr{a, b}},
			{"exact last", []*planpb.Expr{b, a}},
			{"rounded first", []*planpb.Expr{c, a, b}},
			{"rounded last", []*planpb.Expr{b, a, c}},
		} {
			t.Run(fmt.Sprintf("scale %d %s", sc.scale, tc.name), func(t *testing.T) {
				got, ok := estimateConjunctiveRangeSelectivity(tc.exprs, builder)
				require.True(t, ok)
				require.Equal(t, sc.want[i], got)
			})
		}
	}
}

func TestRangeSelectivityEdgeMergedDecimalBounds(t *testing.T) {
	const tenth int64 = 100_000_000_000_000_000
	for _, tc := range []struct {
		name  string
		stat  float64
		lower int64
		want  float64
	}{
		// 0.1 at scale 18 is the float64 of more than one decimal, so neither literal decides.
		{"exact literal at a rounded statistic", 0.1, tenth, 0.1},
		{"rounded literal", 0.1, tenth + 1, 0.1},
		{"control: statistic far below the bound", 0.05, tenth, 0.00000001},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewStatsCache()
			stats := NewStatsInfo()
			stats.TableName, stats.TableCnt = "lineitem", 1000
			stats.DataTypeMap["d"] = uint64(types.T_decimal64)
			stats.MinValMap["d"], stats.MaxValMap["d"] = tc.stat, tc.stat
			cache.Set(1, stats)
			ctx := &statsCacheCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: context.Background()}, statsCache: cache}
			builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
			typ := planpb.Type{Id: int32(types.T_decimal64), Width: 18, Scale: 18}
			builder.tag2Table[0] = &planpb.TableDef{TblId: 1, Cols: []*planpb.ColDef{{Name: "d", Typ: typ}}}
			bound := func(op string, n int64) *planpb.Expr {
				col := &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"}}}
				lit := &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: n}}}}}
				return &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: op}, Args: []*planpb.Expr{col, lit}}}}
			}
			lower := bound(">=", tc.lower)
			require.Equal(t, tc.want, estimateNonEqualitySelectivity(lower, ">=", builder))
			got, ok := estimateConjunctiveRangeSelectivity([]*planpb.Expr{lower, bound("<=", 2*tenth)}, builder)
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
}
