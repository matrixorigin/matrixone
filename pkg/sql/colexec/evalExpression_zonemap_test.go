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

package colexec_test

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestEvaluateFilterByZoneMapDatetimeTimestampComparison(t *testing.T) {
	parseDatetime := func(t *testing.T, value string) types.Datetime {
		t.Helper()
		datetime, err := types.ParseDatetime(value, 6)
		require.NoError(t, err)
		return datetime
	}
	makeExpr := func(t *testing.T, timestamp types.Timestamp, scale int32) *plan.Expr {
		t.Helper()
		column := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "request_at"},
			},
		}
		constant := plan2.MakePlan2TimestampConstExprWithType(int64(timestamp))
		constant.Typ.Scale = scale
		expr, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), ">", []*plan.Expr{column, constant})
		require.NoError(t, err)
		require.Equal(t, int32(types.T_datetime), expr.GetF().Args[0].Typ.Id)
		require.Equal(t, int32(types.T_timestamp), expr.GetF().Args[1].Typ.Id)
		return expr
	}

	t.Run("fixed offset prunes", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		zone := time.FixedZone("UTC+08", 8*3600)
		proc.GetSessionInfo().TimeZone = zone
		threshold := parseDatetime(t, "2026-08-10 12:00:00").ToTimestamp(zone)
		expr := makeExpr(t, threshold, 6)
		meta := makeDatetimeBlockMeta(
			parseDatetime(t, "2026-08-10 10:00:00"),
			parseDatetime(t, "2026-08-10 11:00:00"),
		)
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
		require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
	})

	t.Run("ordinary named-zone range prunes", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		zone, err := time.LoadLocation("America/New_York")
		require.NoError(t, err)
		proc.GetSessionInfo().TimeZone = zone
		threshold := parseDatetime(t, "2024-01-10 12:00:00").ToTimestamp(zone)
		expr := makeExpr(t, threshold, 6)
		meta := makeDatetimeBlockMeta(
			parseDatetime(t, "2024-01-10 10:00:00"),
			parseDatetime(t, "2024-01-10 11:00:00"),
		)
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
		require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
	})

	t.Run("DST fold is conservative", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		zone, err := time.LoadLocation("America/New_York")
		require.NoError(t, err)
		proc.GetSessionInfo().TimeZone = zone
		threshold, err := types.ParseTimestamp(time.UTC, "2024-11-03 06:15:00", 6)
		require.NoError(t, err)
		expr := makeExpr(t, threshold, 6)
		meta := makeDatetimeBlockMeta(
			parseDatetime(t, "2024-11-03 01:00:00"),
			parseDatetime(t, "2024-11-03 01:59:59"),
		)
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
		require.True(t, selected, "ambiguous local-time ranges must remain for residual evaluation")
	})

	t.Run("datetime fractions survive pruning with a lower scale bound", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.GetSessionInfo().TimeZone = time.UTC
		value := parseDatetime(t, "2026-08-10 12:00:00.123456")
		threshold := value.ToTimestamp(time.UTC).TruncateToScale(3)
		expr := makeExpr(t, threshold, 3)
		meta := makeDatetimeBlockMeta(value, value)
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
		require.True(t, selected, "the DATETIME value exceeds the TIMESTAMP(3) bound")
	})

	t.Run("between prunes", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		zone := time.FixedZone("UTC+08", 8*3600)
		proc.GetSessionInfo().TimeZone = zone
		column := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "request_at"},
			},
		}
		lower := plan2.MakePlan2TimestampConstExprWithType(int64(parseDatetime(t, "2026-08-10 12:00:00").ToTimestamp(zone)))
		upper := plan2.MakePlan2TimestampConstExprWithType(int64(parseDatetime(t, "2026-08-10 13:00:00").ToTimestamp(zone)))
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "between", []*plan.Expr{column, lower, upper})
		require.NoError(t, err)
		meta := makeDatetimeBlockMeta(
			parseDatetime(t, "2026-08-10 10:00:00"),
			parseDatetime(t, "2026-08-10 11:00:00"),
		)
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
		require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
	})

	t.Run("between follows bound precision", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.GetSessionInfo().TimeZone = time.UTC
		value := parseDatetime(t, "2026-08-10 12:00:00.123456")
		column := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "request_at"},
			},
		}
		lower := plan2.MakePlan2TimestampConstExprWithType(int64(value.ToTimestamp(time.UTC).TruncateToScale(3)))
		lower.Typ.Scale = 3
		upperValue, err := types.ParseTimestamp(time.UTC, "2026-08-10 12:00:00.123100", 6)
		require.NoError(t, err)
		upper := plan2.MakePlan2TimestampConstExprWithType(int64(upperValue))
		upper.Typ.Scale = 6
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "between", []*plan.Expr{column, lower, upper})
		require.NoError(t, err)
		for _, tc := range []struct {
			name string
			slot int32
			keep bool
		}{{"fresh", function.TemporalComparisonOverload, false}, {"released", 0, true}} {
			t.Run(tc.name, func(t *testing.T) {
				expr.GetF().Func.Obj = function.EncodeOverloadID(function.BETWEEN, tc.slot)
				zms, vecs := makeZoneMapEvalScratch(expr)
				defer freeZoneMapEvalVectors(proc, vecs)
				selected := colexec.EvaluateFilterByZoneMap(
					proc.Ctx, proc, expr, makeDatetimeBlockMeta(value), map[int]int{0: 0}, zms, vecs,
				)
				require.Equal(t, tc.keep, selected)
			})
		}
	})
}

func TestEvaluateFilterByZoneMapTimestampDifferentScales(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	column := plan2.GetColExpr(plan.Type{Id: int32(types.T_timestamp)}, 0, 0)
	whole, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05", 0)
	require.NoError(t, err)
	zm := index.NewZM(types.T_timestamp, 0)
	encoded := int64(whole)
	index.UpdateZM(zm, types.EncodeInt64(&encoded))
	meta := objectio.BuildMetaData(1, 1).GetBlockMeta(0)
	meta.MustGetColumn(0).SetZoneMap(zm)

	for _, tc := range []struct {
		name  string
		value string
		op    string
		keep  bool
	}{
		{"fractional equality prunes", "2024-01-02 03:04:05.123456", "=", false},
		{"equal instant remains", "2024-01-02 03:04:05.000000", "=", true},
		{"fractional upper bound remains", "2024-01-02 03:04:05.123456", "<", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stringLiteral := func(value string) *plan.Expr {
				return &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(value))},
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}},
				}
			}
			zone := stringLiteral("+00:00")
			bound, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*plan.Expr{stringLiteral(tc.value), zone, zone})
			require.NoError(t, err)
			expr, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), tc.op, []*plan.Expr{column, bound})
			require.NoError(t, err)
			require.Same(t, column, expr.GetF().Args[0])
			require.Equal(t, int32(6), expr.GetF().Args[1].Typ.Scale)
			zms, vecs := makeZoneMapEvalScratch(expr)
			defer freeZoneMapEvalVectors(proc, vecs)
			require.Equal(t, tc.keep, colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs))
		})
	}
}

func TestEvaluateFilterByZoneMapTimestampDifferentScalesWithStrToDate(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	column := plan2.GetColExpr(plan.Type{Id: int32(types.T_timestamp)}, 0, 0)
	whole, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05", 0)
	require.NoError(t, err)
	zm := index.NewZM(types.T_timestamp, 0)
	encoded := int64(whole)
	index.UpdateZM(zm, types.EncodeInt64(&encoded))
	meta := objectio.BuildMetaData(1, 1).GetBlockMeta(0)
	meta.MustGetColumn(0).SetZoneMap(zm)

	for _, tc := range []struct {
		name  string
		value string
		op    string
		keep  bool
	}{
		{"fractional equality prunes", "2024-01-02 03:04:05.123456", "=", false},
		{"equal instant remains", "2024-01-02 03:04:05.000000", "=", true},
		{"fractional upper bound remains", "2024-01-02 03:04:05.123456", "<", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stringLiteral := func(value string) *plan.Expr {
				return &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(value))},
					Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}},
				}
			}
			bound, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), "str_to_date", []*plan.Expr{stringLiteral(tc.value), stringLiteral("%Y-%m-%d %H:%i:%s.%f")})
			require.NoError(t, err)
			expr, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), tc.op, []*plan.Expr{column, bound})
			require.NoError(t, err)
			require.Same(t, column, expr.GetF().Args[0])
			require.Equal(t, int32(6), expr.GetF().Args[1].Typ.Scale)
			zms, vecs := makeZoneMapEvalScratch(expr)
			defer freeZoneMapEvalVectors(proc, vecs)
			require.Equal(t, tc.keep, colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs))
		})
	}
}

func TestEvaluateFilterByZoneMapNullableInListIsConservative(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharInExpr(t, ctx, "keep", true)
	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.True(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapNullableInVecIsConservative(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharInVecExpr(t, ctx, proc, "keep", true)
	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.True(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestFoldedNullableInExprKeepsMatchAndNullsMiss(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharInExpr(t, ctx, "keep", true)
	folded, err := plan2.ConstantFold(batch.EmptyForConstFoldBatch, plan2.DeepCopyExpr(expr), proc, true, true)
	require.NoError(t, err)

	result := evalVarcharPredicate(t, proc, folded, "keep", "key", "")
	requireBoolValue(t, result, 0, true, false)
	requireBoolValue(t, result, 1, false, true)
	requireBoolValue(t, result, 2, false, true)
}

func TestFoldedNullableNotInExprNullsMiss(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharNotInExpr(t, ctx, "keep", true)
	folded, err := plan2.ConstantFold(batch.EmptyForConstFoldBatch, plan2.DeepCopyExpr(expr), proc, true, true)
	require.NoError(t, err)

	result := evalVarcharPredicate(t, proc, folded, "keep", "key", "")
	requireBoolValue(t, result, 0, false, false)
	requireBoolValue(t, result, 1, false, true)
	requireBoolValue(t, result, 2, false, true)
}

func TestEvaluateFilterByZoneMapStillPrunesFalseEquality(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
		makeVarcharColExpr(),
		plan2.MakePlan2StringConstExprWithType("zzz"),
	})
	require.NoError(t, err)

	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapAndKeepsKnownFalsePruning(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	falseEq, err := plan2.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
		makeVarcharColExpr(),
		plan2.MakePlan2StringConstExprWithType("zzz"),
	})
	require.NoError(t, err)

	nullExpr := plan2.MakePlan2StringConstExprWithType("")
	nullExpr.Expr.(*plan.Expr_Lit).Lit.Isnull = true
	nullEq, err := plan2.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
		makeVarcharColExpr(),
		nullExpr,
	})
	require.NoError(t, err)

	expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{falseEq, nullEq})
	require.NoError(t, err)

	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapAndKeepsPossibleTrueBoolRange(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	eq, err := plan2.BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
		makeVarcharColExprAt(1),
		plan2.MakePlan2StringConstExprWithType("keep"),
	})
	require.NoError(t, err)
	expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{makeBoolColExpr(), eq})
	require.NoError(t, err)

	meta := makeBoolAndVarcharBlockMeta(false, true, "key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0, 1: 1}, zms, vecs)
	require.True(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapNullableInListWithoutMatchPrunes(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharInExpr(t, ctx, "zzz", true)
	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapNullableNotInListPrunes(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharNotInExpr(t, ctx, "zzz", true)
	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapNotInExpandedWithBareNullPrunes(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	neqValue, err := plan2.BindFuncExprImplByPlanExpr(ctx, "!=", []*plan.Expr{
		makeVarcharColExpr(),
		plan2.MakePlan2StringConstExprWithType("zzz"),
	})
	require.NoError(t, err)
	neqNull, err := plan2.BindFuncExprImplByPlanExpr(ctx, "!=", []*plan.Expr{
		makeVarcharColExpr(),
		makeBareNullExpr(),
	})
	require.NoError(t, err)
	expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, "and", []*plan.Expr{neqValue, neqNull})
	require.NoError(t, err)

	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapNotEqualBareNullPrunes(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	for _, op := range []string{"!=", "<>"} {
		t.Run(op, func(t *testing.T) {
			expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, op, []*plan.Expr{
				makeVarcharColExpr(),
				makeBareNullExpr(),
			})
			require.NoError(t, err)

			meta := makeVarcharBlockMeta("key", "keep")
			zms, vecs := makeZoneMapEvalScratch(expr)
			defer freeZoneMapEvalVectors(proc, vecs)

			selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
			require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
		})
	}
}

func TestEvaluateFilterByZoneMapUnknownResultIsConservative(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharColExpr()
	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.True(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapNullComparisonsPrune(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	for _, op := range []string{">", "<", ">=", "<=", "=", "!=", "<>"} {
		t.Run(op, func(t *testing.T) {
			expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, op, []*plan.Expr{
				makeVarcharColExpr(),
				makeBareNullExpr(),
			})
			require.NoError(t, err)

			meta := makeVarcharBlockMeta("key", "keep")
			zms, vecs := makeZoneMapEvalScratch(expr)
			defer freeZoneMapEvalVectors(proc, vecs)

			selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
			require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
		})
	}

	t.Run("between", func(t *testing.T) {
		expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, "between", []*plan.Expr{
			makeVarcharColExpr(),
			makeBareNullExpr(),
			plan2.MakePlan2StringConstExprWithType("zzz"),
		})
		require.NoError(t, err)

		meta := makeVarcharBlockMeta("key", "keep")
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
		require.False(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
	})
}

func TestEvaluateFilterByZoneMapInListWithUnknownMemberIsConservative(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	listExpr := &plan.Expr{
		Typ: makeVarcharColExpr().Typ,
		Expr: &plan.Expr_List{
			List: &plan.ExprList{List: []*plan.Expr{
				// Unknown no-column item covers the conservative native IN fallback.
				{Typ: makeVarcharColExpr().Typ},
				makeBareNullExpr(),
			}},
		},
	}
	expr := makeNativeVarcharInExpr(t, ctx, []*plan.Expr{
		makeVarcharColExprAt(0),
		listExpr,
	})

	meta := makeVarcharBlockMeta("key", "keep")
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.True(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func TestEvaluateFilterByZoneMapInListWithUninitializedLHSIsConservative(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := proc.Ctx

	expr := makeVarcharInExpr(t, ctx, "zzz", true)
	dataMeta := objectio.BuildMetaData(1, 1)
	meta := dataMeta.GetBlockMeta(0)
	zms, vecs := makeZoneMapEvalScratch(expr)
	defer freeZoneMapEvalVectors(proc, vecs)

	selected := colexec.EvaluateFilterByZoneMap(ctx, proc, expr, meta, map[int]int{0: 0}, zms, vecs)
	require.True(t, selected, plan2.FormatExpr(expr, plan2.FormatOption{}))
}

func makeVarcharInExpr(t *testing.T, ctx context.Context, value string, withNull bool) *plan.Expr {
	t.Helper()

	listValues := []*plan.Expr{plan2.MakePlan2StringConstExprWithType(value)}
	if withNull {
		nullExpr := plan2.MakePlan2StringConstExprWithType("")
		nullExpr.Expr.(*plan.Expr_Lit).Lit.Isnull = true
		listValues = append(listValues, nullExpr)
	}

	listExpr := &plan.Expr{
		Typ: makeVarcharColExpr().Typ,
		Expr: &plan.Expr_List{
			List: &plan.ExprList{List: listValues},
		},
	}
	expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, "in", []*plan.Expr{
		makeVarcharColExpr(),
		listExpr,
	})
	require.NoError(t, err)
	return expr
}

func makeVarcharInVecExpr(t *testing.T, ctx context.Context, proc *process.Process, value string, withNull bool) *plan.Expr {
	t.Helper()

	vec := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(vec, []byte(value), false, proc.Mp()))
	if withNull {
		require.NoError(t, vector.AppendBytes(vec, nil, true, proc.Mp()))
	}
	data, err := vec.MarshalBinary()
	require.NoError(t, err)
	vec.Free(proc.Mp())

	vecLen := int32(1)
	if withNull {
		vecLen = 2
	}
	vecExpr := &plan.Expr{
		Typ:  makeVarcharColExpr().Typ,
		Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: vecLen, Data: data}},
	}
	return makeNativeVarcharInExpr(t, ctx, []*plan.Expr{
		makeVarcharColExpr(),
		vecExpr,
	})
}

func makeNativeVarcharInExpr(t *testing.T, ctx context.Context, args []*plan.Expr) *plan.Expr {
	t.Helper()

	varcharType := types.T_varchar.ToType()
	fGet, err := function.GetFunctionByName(ctx, "in", []types.Type{varcharType, varcharType})
	require.NoError(t, err)
	returnType := fGet.GetReturnType()
	return &plan.Expr{
		Typ: plan.Type{
			Id:    int32(returnType.Oid),
			Width: returnType.Width,
			Scale: returnType.Scale,
		},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					Obj:     fGet.GetEncodedOverloadID(),
					ObjName: "in",
				},
				Args: args,
			},
		},
	}
}

func makeVarcharNotInExpr(t *testing.T, ctx context.Context, value string, withNull bool) *plan.Expr {
	t.Helper()

	listValues := []*plan.Expr{plan2.MakePlan2StringConstExprWithType(value)}
	if withNull {
		nullExpr := plan2.MakePlan2StringConstExprWithType("")
		nullExpr.Expr.(*plan.Expr_Lit).Lit.Isnull = true
		listValues = append(listValues, nullExpr)
	}

	listExpr := &plan.Expr{
		Typ: makeVarcharColExpr().Typ,
		Expr: &plan.Expr_List{
			List: &plan.ExprList{List: listValues},
		},
	}
	expr, err := plan2.BindFuncExprImplByPlanExpr(ctx, "not_in", []*plan.Expr{
		makeVarcharColExpr(),
		listExpr,
	})
	require.NoError(t, err)
	return expr
}

func evalVarcharPredicate(t *testing.T, proc *process.Process, expr *plan.Expr, values ...string) *vector.Vector {
	t.Helper()

	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	vec := vector.NewVec(types.T_varchar.ToType())
	input.Vecs[0] = vec
	for _, value := range values {
		require.NoError(t, vector.AppendBytes(vec, []byte(value), value == "", proc.Mp()))
	}
	input.SetRowCount(len(values))

	executor, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer executor.Free()

	result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	dup, err := result.Dup(proc.Mp())
	require.NoError(t, err)
	t.Cleanup(func() {
		dup.Free(proc.Mp())
	})
	return dup
}

func requireBoolValue(t *testing.T, vec *vector.Vector, row uint64, expected bool, expectedNull bool) {
	t.Helper()

	param := vector.GenerateFunctionFixedTypeParameter[bool](vec)
	actual, isNull := param.GetValue(row)
	require.Equal(t, expectedNull, isNull)
	if !expectedNull {
		require.Equal(t, expected, actual)
	}
}

func makeVarcharColExpr() *plan.Expr {
	return makeVarcharColExprAt(0)
}

func makeVarcharColExprAt(pos int32) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar), Width: 16},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: "k"},
		},
	}
}

func makeBoolColExpr() *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "flag"},
		},
	}
}

func makeBareNullExpr() *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_any)},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Isnull: true},
		},
	}
}

func makeVarcharBlockMeta(values ...string) objectio.BlockObject {
	dataMeta := objectio.BuildMetaData(1, 1)
	meta := dataMeta.GetBlockMeta(0)

	zm := index.NewZM(types.T_varchar, 0)
	for _, value := range values {
		index.UpdateZM(zm, []byte(value))
	}
	meta.MustGetColumn(0).SetZoneMap(zm)
	return meta
}

func makeDatetimeBlockMeta(values ...types.Datetime) objectio.BlockObject {
	dataMeta := objectio.BuildMetaData(1, 1)
	meta := dataMeta.GetBlockMeta(0)

	zm := index.NewZM(types.T_datetime, 6)
	for _, value := range values {
		encoded := int64(value)
		index.UpdateZM(zm, types.EncodeInt64(&encoded))
	}
	meta.MustGetColumn(0).SetZoneMap(zm)
	return meta
}

func makeBoolAndVarcharBlockMeta(minBool, maxBool bool, values ...string) objectio.BlockObject {
	dataMeta := objectio.BuildMetaData(1, 2)
	meta := dataMeta.GetBlockMeta(0)

	boolZM := index.NewZM(types.T_bool, 0)
	index.UpdateZM(boolZM, types.EncodeBool(&minBool))
	index.UpdateZM(boolZM, types.EncodeBool(&maxBool))
	meta.MustGetColumn(0).SetZoneMap(boolZM)

	varcharZM := index.NewZM(types.T_varchar, 0)
	for _, value := range values {
		index.UpdateZM(varcharZM, []byte(value))
	}
	meta.MustGetColumn(1).SetZoneMap(varcharZM)
	return meta
}

func makeZoneMapEvalScratch(expr *plan.Expr) ([]objectio.ZoneMap, []*vector.Vector) {
	need := plan2.AssignAuxIdForExpr(expr, 0)
	return make([]objectio.ZoneMap, need), make([]*vector.Vector, need)
}

func freeZoneMapEvalVectors(proc *process.Process, vecs []*vector.Vector) {
	for _, vec := range vecs {
		if vec != nil {
			vec.Free(proc.Mp())
		}
	}
}

func TestDatetimeFractionalTextZoneMap(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	const whole = "2024-01-02 03:04:05"
	dt, err := types.ParseDatetime(whole, 0)
	require.NoError(t, err)
	meta := makeDatetimeBlockMeta(dt)
	column := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_datetime)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "d"}},
	}
	text := func(value string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}},
		}
	}
	for _, tc := range []struct {
		name string
		op   string
		args []*plan.Expr
		want bool
	}{
		{"equality", "=", []*plan.Expr{column, text(whole + ".123456")}, false},
		{"strict upper bound", "<", []*plan.Expr{column, text(whole + ".123456")}, true},
		{"reversed inclusive bound", "<=", []*plan.Expr{text(whole + ".123456"), column}, false},
		{"range starts after stored value", "between", []*plan.Expr{column, text(whole + ".123456"), text("2024-01-02 03:04:06")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := plan2.BindFuncExprImplByPlanExpr(t.Context(), tc.op, tc.args)
			require.NoError(t, err)
			zms, vecs := makeZoneMapEvalScratch(expr)
			defer freeZoneMapEvalVectors(proc, vecs)
			require.Equal(t, tc.want, colexec.EvaluateFilterByZoneMap(t.Context(), proc, expr, meta, map[int]int{0: 0}, zms, vecs))
		})
	}
}

func TestEvaluateFilterByZoneMapIsolatesStrToDateDiagnostics(t *testing.T) {
	newWarningProc := func(t *testing.T) (*process.Process, func() uint64) {
		t.Helper()
		proc := testutil.NewProcess(t)
		t.Cleanup(func() { proc.Free() })
		proc.SetStmtProfile(&process.StmtProfile{})
		proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
		proc.SetBaseProcessRunningStatus(true)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)
		return proc, func() uint64 {
			total, _, owner, charge, _ := warnings.Take()
			if charge != 0 {
				owner.Release(charge)
			}
			require.Zero(t, budget.Used())
			return total
		}
	}

	sval := func(v string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: v}}},
		}
	}

	parseDate := func(t *testing.T, v string) types.Date {
		t.Helper()
		d, err := types.ParseDateCast(v)
		require.NoError(t, err)
		return d
	}

	parseDatetime := func(t *testing.T, v string) types.Datetime {
		t.Helper()
		dt, err := types.ParseDatetime(v, 0)
		require.NoError(t, err)
		return dt
	}

	makeDateBlockMeta := func(values ...types.Date) objectio.BlockObject {
		dataMeta := objectio.BuildMetaData(1, 1)
		meta := dataMeta.GetBlockMeta(0)
		zm := index.NewZM(types.T_date, 0)
		for _, value := range values {
			encoded := int32(value)
			index.UpdateZM(zm, types.EncodeInt32(&encoded))
		}
		meta.MustGetColumn(0).SetZoneMap(zm)
		return meta
	}

	dtMeta := makeDatetimeBlockMeta(
		parseDatetime(t, "2024-01-01 00:00:00"),
		parseDatetime(t, "2024-01-31 00:00:00"),
	)
	dateMeta := makeDateBlockMeta(
		parseDate(t, "2024-01-01"),
		parseDate(t, "2024-01-31"),
	)
	dtCol := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_datetime)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "d"}},
	}
	dateCol := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_date)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "d"}},
	}

	t.Run("zero_column_invalid_str_to_date_is_null", func(t *testing.T) {
		proc, takeWarnings := newWarningProc(t)
		std, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "str_to_date", []*plan.Expr{sval("2024-02-31"), sval("%Y-%m-%d")})
		require.NoError(t, err)
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "isnull", []*plan.Expr{std})
		require.NoError(t, err)
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, dtMeta, map[int]int{}, zms, vecs)
		require.True(t, selected, "diagnostic-bearing zero-column filter must stay conservative")
		require.Zero(t, takeWarnings(), "zonemap evaluation must not publish warnings to proc")
	})

	t.Run("zero_column_valid_str_to_date_is_null_prunes", func(t *testing.T) {
		proc, takeWarnings := newWarningProc(t)
		std, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "str_to_date", []*plan.Expr{sval("2024-01-02"), sval("%Y-%m-%d")})
		require.NoError(t, err)
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "isnull", []*plan.Expr{std})
		require.NoError(t, err)
		zms, vecs := makeZoneMapEvalScratch(expr)
		defer freeZoneMapEvalVectors(proc, vecs)

		selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, dtMeta, map[int]int{}, zms, vecs)
		require.False(t, selected, "warning-free false zero-column filter should still prune")
		require.Zero(t, takeWarnings())
	})

	for _, tc := range []struct {
		name     string
		raw      string
		wantKeep bool
	}{
		{"nested_cast_invalid_1411", "2024-02-31", true},
		{"nested_cast_truncated_1292_out_of_range", "2024-02-02xyz", true},
		{"nested_cast_valid_out_of_range_prunes", "2024-02-02", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, takeWarnings := newWarningProc(t)
			std, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "str_to_date", []*plan.Expr{sval(tc.raw), sval("%Y-%m-%d")})
			require.NoError(t, err)
			castTarget := &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
			casted, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "cast", []*plan.Expr{std, castTarget})
			require.NoError(t, err)
			expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "=", []*plan.Expr{dtCol, casted})
			require.NoError(t, err)
			zms, vecs := makeZoneMapEvalScratch(expr)
			defer freeZoneMapEvalVectors(proc, vecs)

			selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, dtMeta, map[int]int{0: 0}, zms, vecs)
			require.Equal(t, tc.wantKeep, selected)
			require.Zero(t, takeWarnings(), "nested zonemap evaluation must not publish warnings to proc")
		})
	}

	inFn, err := function.GetFunctionByName(t.Context(), "in", []types.Type{types.T_date.ToType(), types.T_date.ToType()})
	require.NoError(t, err)
	for _, tc := range []struct {
		name     string
		raw      string
		wantKeep bool
	}{
		{"native_in_invalid_1411", "2024-02-31", true},
		{"native_in_truncated_1292_out_of_range", "2024-02-02xyz", true},
		{"native_in_valid_out_of_range_prunes", "2024-02-02", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, takeWarnings := newWarningProc(t)
			std, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "str_to_date", []*plan.Expr{sval(tc.raw), sval("%Y-%m-%d")})
			require.NoError(t, err)
			listExpr := &plan.Expr{
				Typ:  dateCol.Typ,
				Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{std}}},
			}
			expr := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{Obj: inFn.GetEncodedOverloadID(), ObjName: "in"},
					Args: []*plan.Expr{plan2.DeepCopyExpr(dateCol), listExpr},
				}},
			}
			require.Equal(t, "in", expr.GetF().GetFunc().GetObjName())
			require.NotNil(t, expr.GetF().Args[1].GetList())
			zms, vecs := makeZoneMapEvalScratch(expr)
			defer freeZoneMapEvalVectors(proc, vecs)

			selected := colexec.EvaluateFilterByZoneMap(proc.Ctx, proc, expr, dateMeta, map[int]int{0: 0}, zms, vecs)
			require.Equal(t, tc.wantKeep, selected)
			require.Zero(t, takeWarnings(), "native IN zonemap evaluation must not publish warnings to proc")
		})
	}
}
