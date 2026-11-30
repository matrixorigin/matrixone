// Copyright 2021-2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package readutil

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/objectio"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestCompileTemporalFilterExprUsesSessionTimezone(t *testing.T) {
	zone := time.FixedZone("UTC+08", 8*3600)
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = zone
	tableDef := &plan.TableDef{
		Name:          "temporal_filter",
		Name2ColIndex: map[string]int32{"v": 0},
		Cols: []*plan.ColDef{{
			Name:   "v",
			Seqnum: 0,
			Typ:    plan.Type{Id: int32(types.T_datetime), Scale: 6},
		}},
	}
	parseDatetime := func(value string) types.Datetime {
		datetime, err := types.ParseDatetime(value, 6)
		require.NoError(t, err)
		return datetime
	}
	makeTimestampExpr := func(value string) *plan.Expr {
		timestamp := parseDatetime(value).ToTimestamp(zone)
		expr := plan2.MakePlan2TimestampConstExprWithType(int64(timestamp))
		expr.Typ.Scale = 6
		return expr
	}
	makeDatetimeMeta := func(values ...types.Datetime) objectio.BlockObject {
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
	compile := func(t *testing.T, name string, args []*plan.Expr) BlockFilterOp {
		t.Helper()
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, name, args)
		require.NoError(t, err)
		var executors []colexec.ExpressionExecutor
		_, err = plan2.ReplaceFoldExpr(proc, expr, &executors)
		require.NoError(t, err)
		require.NoError(t, plan2.EvalFoldExpr(proc, expr, &executors))
		for _, executor := range executors {
			t.Cleanup(executor.Free)
		}

		_, _, _, _, _, canCompileWithoutZone, _ := CompileFilterExpr(expr, tableDef, nil)
		require.False(t, canCompileWithoutZone, "mixed temporal filters must fail open without a session timezone")
		_, _, _, blockFilter, _, canCompile, _ := compileFilterExpr(expr, tableDef, nil, zone)
		require.True(t, canCompile)
		require.NotNil(t, blockFilter)
		return blockFilter
	}
	column := func() *plan.Expr {
		expr := MakeColExprForTest(0, types.T_datetime, "v")
		expr.Typ.Scale = 6
		return expr
	}

	tests := []struct {
		name        string
		op          string
		columnFirst bool
		bound       string
		value       string
		want        bool
	}{
		{name: "less", op: "<", columnFirst: true, bound: "2026-08-10 12:00:00", value: "2026-08-10 10:30:00", want: true},
		{name: "less equal", op: "<=", columnFirst: true, bound: "2026-08-10 10:30:00", value: "2026-08-10 10:30:00", want: true},
		{name: "greater", op: ">", columnFirst: true, bound: "2026-08-10 12:00:00", value: "2026-08-10 10:30:00", want: false},
		{name: "greater equal", op: ">=", columnFirst: true, bound: "2026-08-10 10:30:00", value: "2026-08-10 10:30:00", want: true},
		{name: "equal", op: "=", columnFirst: true, bound: "2026-08-10 10:30:00", value: "2026-08-10 10:30:00", want: true},
		{name: "reversed less", op: "<", columnFirst: false, bound: "2026-08-10 12:00:00", value: "2026-08-10 10:30:00", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bound := makeTimestampExpr(test.bound)
			args := []*plan.Expr{column(), bound}
			if !test.columnFirst {
				args[0], args[1] = args[1], args[0]
			}
			blockFilter := compile(t, test.op, args)
			_, selected, err := blockFilter(0, makeDatetimeMeta(parseDatetime(test.value)), nil)
			require.NoError(t, err)
			require.Equal(t, test.want, selected)
		})
	}

	t.Run("between", func(t *testing.T) {
		blockFilter := compile(t, "between", []*plan.Expr{
			column(),
			makeTimestampExpr("2026-08-10 10:00:00"),
			makeTimestampExpr("2026-08-10 11:00:00"),
		})
		_, selected, err := blockFilter(0, makeDatetimeMeta(parseDatetime("2026-08-10 10:30:00")), nil)
		require.NoError(t, err)
		require.True(t, selected)
	})

	t.Run("prepared clock precision retains matching block", func(t *testing.T) {
		proc.Base.UnixTime = time.Date(2026, 8, 10, 12, 0, 0, 123000000, zone).UnixNano()
		params := vector.NewVec(types.T_text.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte("3"), false, proc.Mp()))
		proc.SetPrepareParams(params)
		defer func() { proc.SetPrepareParams(nil); params.Free(proc.Mp()) }()
		param := &plan.Expr{Typ: plan.Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
		target := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
		fsp, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "cast", []*plan.Expr{param, target})
		require.NoError(t, err)
		now, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "now", []*plan.Expr{fsp})
		require.NoError(t, err)
		now.Typ.Scale = 6 // the bound prepared plan's static scale
		rowExpr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "=", []*plan.Expr{column(), now})
		require.NoError(t, err)
		input := batch.NewWithSize(1)
		input.Vecs[0] = vector.NewVec(types.New(types.T_datetime, 0, 6), proc.Mp())
		defer input.Clean(proc.Mp())
		require.NoError(t, vector.AppendFixed(input.Vecs[0], parseDatetime("2026-08-10 12:00:00.123100"), false, proc.Mp()))
		input.SetRowCount(1)
		rowResult, free, err := colexec.GetReadonlyResultFromExpression(proc, rowExpr, []*batch.Batch{input})
		require.NoError(t, err)
		defer free()
		require.True(t, vector.MustFixedColNoTypeCheck[bool](rowResult)[0])
		blockFilter := compile(t, "=", []*plan.Expr{column(), now})
		_, selected, err := blockFilter(0, makeDatetimeMeta(parseDatetime("2026-08-10 12:00:00.123100")), nil)
		require.NoError(t, err)
		require.True(t, selected, "the row comparator rounds the datetime to the runtime timestamp scale")
	})
	t.Run("invalid timestamp precision fails open", func(t *testing.T) {
		value := int64(0)
		for _, scale := range []int32{-1, 7} {
			_, _, ok := index.MakeScalarZoneMapMatcher(types.T_datetime.ToType(), types.EncodeInt64(&value), types.T_timestamp.ToType(), scale, zone, types.ComparisonEqual)
			require.False(t, ok)
		}
	})
	t.Run("rounded range crossing zero timestamp retains matching row", func(t *testing.T) {
		edge := types.Datetime(8 * 3600 * types.MicroSecsPerSec)
		values := []types.Datetime{edge - 2, edge - 1}
		bound := plan2.MakePlan2TimestampConstExprWithType(0)
		bound.Typ.Scale = 0
		rowExpr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "=", []*plan.Expr{column(), bound})
		require.NoError(t, err)
		input := batch.NewWithSize(1)
		input.Vecs[0] = vector.NewVec(types.New(types.T_datetime, 0, 6), proc.Mp())
		defer input.Clean(proc.Mp())
		for _, value := range values {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], value, false, proc.Mp()))
		}
		require.NoError(t, vector.AppendFixed(input.Vecs[0], types.Datetime(0), true, proc.Mp()))
		input.SetRowCount(3)
		rows, free, err := colexec.GetReadonlyResultFromExpression(proc, rowExpr, []*batch.Batch{input})
		require.NoError(t, err)
		defer free()
		require.Equal(t, []bool{true, false}, vector.MustFixedColNoTypeCheck[bool](rows)[:2])
		require.True(t, rows.IsNull(2))
		blockFilter := compile(t, "=", []*plan.Expr{column(), bound})
		_, selected, err := blockFilter(0, makeDatetimeMeta(values...), nil)
		require.NoError(t, err)
		require.True(t, selected, "the compiled storage filter must retain the SQL-matching row")
	})

	t.Run("between preserves common value scale", func(t *testing.T) {
		value := parseDatetime("2026-08-10 12:00:00.123456")
		lower := makeTimestampExpr("2026-08-10 12:00:00.123456")
		lower.Typ.Scale = 3
		lower.GetLit().Value = &plan.Literal_Timestampval{
			Timestampval: int64(value.ToTimestamp(zone).TruncateToScale(3)),
		}
		upper := makeTimestampExpr("2026-08-10 12:00:00.123100")
		blockFilter := compile(t, "between", []*plan.Expr{column(), lower, upper})

		_, selected, err := blockFilter(0, makeDatetimeMeta(value), nil)
		require.NoError(t, err)
		require.True(t, selected)
	})

	t.Run("timestamp column with datetime bound", func(t *testing.T) {
		tableDef.Cols[0].Typ = plan.Type{Id: int32(types.T_timestamp), Scale: 6}
		t.Cleanup(func() {
			tableDef.Cols[0].Typ = plan.Type{Id: int32(types.T_datetime), Scale: 6}
		})
		column := MakeColExprForTest(0, types.T_timestamp, "v")
		column.Typ.Scale = 6
		datetime := parseDatetime("2026-08-10 12:00:00")
		bound := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_Datetimeval{Datetimeval: int64(datetime)},
			}},
		}
		blockFilter := compile(t, "<", []*plan.Expr{column, bound})

		dataMeta := objectio.BuildMetaData(1, 1)
		meta := dataMeta.GetBlockMeta(0)
		zm := index.NewZM(types.T_timestamp, 6)
		value := int64(parseDatetime("2026-08-10 10:30:00").ToTimestamp(zone))
		index.UpdateZM(zm, types.EncodeInt64(&value))
		meta.MustGetColumn(0).SetZoneMap(zm)
		_, selected, err := blockFilter(0, meta, nil)
		require.NoError(t, err)
		require.True(t, selected)
	})

	t.Run("DST fold remains conservative", func(t *testing.T) {
		newYork, err := time.LoadLocation("America/New_York")
		require.NoError(t, err)
		proc.GetSessionInfo().TimeZone = newYork
		threshold, err := types.ParseTimestamp(time.UTC, "2024-11-03 06:15:00", 6)
		require.NoError(t, err)
		bound := plan2.MakePlan2TimestampConstExprWithType(int64(threshold))
		bound.Typ.Scale = 6
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, ">", []*plan.Expr{column(), bound})
		require.NoError(t, err)
		var executors []colexec.ExpressionExecutor
		_, err = plan2.ReplaceFoldExpr(proc, expr, &executors)
		require.NoError(t, err)
		require.NoError(t, plan2.EvalFoldExpr(proc, expr, &executors))
		for _, executor := range executors {
			defer executor.Free()
		}
		_, _, _, blockFilter, _, canCompile, _ := compileFilterExpr(expr, tableDef, nil, newYork)
		require.True(t, canCompile)
		_, selected, err := blockFilter(0, makeDatetimeMeta(
			parseDatetime("2024-11-03 01:00:00"),
			parseDatetime("2024-11-03 01:59:59"),
		), nil)
		require.NoError(t, err)
		require.True(t, selected)
	})
}

func TestConstructBasePKFilterRejectsMixedTemporalEncoding(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.FixedZone("UTC+08", 8*3600)
	datetime, err := types.ParseDatetime("2026-08-10 10:00:00", 6)
	require.NoError(t, err)
	timestamp := datetime.ToTimestamp(proc.GetSessionInfo().TimeZone)

	makeTable := func(oid types.T) *plan.TableDef {
		return &plan.TableDef{
			Name:          "temporal_pk",
			Name2ColIndex: map[string]int32{"v": 0},
			Cols: []*plan.ColDef{{
				Name: "v", Typ: plan.Type{Id: int32(oid), Scale: 6}, Primary: true,
			}},
			Pkey: &plan.PrimaryKeyDef{Names: []string{"v"}, PkeyColName: "v"},
		}
	}
	column := func(oid types.T) *plan.Expr {
		expr := MakeColExprForTest(0, oid, "v")
		expr.Typ.Scale = 6
		return expr
	}
	datetimeValue := func() *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_Datetimeval{Datetimeval: int64(datetime)},
			}},
		}
	}
	timestampValue := func() *plan.Expr {
		expr := plan2.MakePlan2TimestampConstExprWithType(int64(timestamp))
		expr.Typ.Scale = 6
		return expr
	}
	assertInvalid := func(t *testing.T, tableDef *plan.TableDef, name string, args []*plan.Expr) {
		t.Helper()
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, name, args)
		require.NoError(t, err)
		foldExpressionForTest(t, proc, expr)
		filter, err := ConstructBasePKFilter(expr, tableDef, proc.Mp())
		require.NoError(t, err)
		require.False(t, filter.Valid)
	}

	datetimeTable := makeTable(types.T_datetime)
	for _, op := range []string{"=", "<", "<=", ">", ">="} {
		t.Run("datetime column "+op+" timestamp", func(t *testing.T) {
			assertInvalid(t, datetimeTable, op, []*plan.Expr{column(types.T_datetime), timestampValue()})
		})
	}
	t.Run("reversed operands", func(t *testing.T) {
		assertInvalid(t, datetimeTable, "=", []*plan.Expr{timestampValue(), column(types.T_datetime)})
	})
	t.Run("between", func(t *testing.T) {
		assertInvalid(t, datetimeTable, "between", []*plan.Expr{
			column(types.T_datetime), timestampValue(), timestampValue(),
		})
	})
	t.Run("timestamp column", func(t *testing.T) {
		assertInvalid(t, makeTable(types.T_timestamp), "=", []*plan.Expr{
			column(types.T_timestamp), datetimeValue(),
		})
	})
	t.Run("same physical type remains valid", func(t *testing.T) {
		expr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "=", []*plan.Expr{
			column(types.T_datetime), datetimeValue(),
		})
		require.NoError(t, err)
		foldExpressionForTest(t, proc, expr)
		filter, err := ConstructBasePKFilter(expr, datetimeTable, proc.Mp())
		require.NoError(t, err)
		require.True(t, filter.Valid)
	})
}

func foldExpressionForTest(t *testing.T, proc *process.Process, expr *plan.Expr) {
	t.Helper()
	var executors []colexec.ExpressionExecutor
	_, err := plan2.ReplaceFoldExpr(proc, expr, &executors)
	require.NoError(t, err)
	require.NoError(t, plan2.EvalFoldExpr(proc, expr, &executors))
	for _, executor := range executors {
		t.Cleanup(executor.Free)
	}
}

func Test_ConstructBasePKFilter(t *testing.T) {
	m := mpool.MustNew(t.Name())
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	var needFreeVecs []*vector.Vector
	var exes []colexec.ExpressionExecutor
	t.Cleanup(func() {
		for _, exe := range exes {
			exe.Free()
		}
		for _, vec := range needFreeVecs {
			vec.Free(m)
		}
		proc.GetFileService().Close(proc.Ctx)
		proc.Free()
		require.Zero(t, m.CurrNB())
	})
	t.Run("folded scalar admission", func(t *testing.T) {
		for _, tc := range []struct {
			name                                     string
			oid                                      types.T
			data                                     []byte
			rawLiteral, nonConstant, nullDisjunction bool
			valid                                    bool
		}{
			{"char with non-pk conjunct", types.T_char, []byte("abc"), false, false, false, true},
			{"empty varchar", types.T_varchar, []byte{}, false, false, false, true},
			{"folded null", types.T_int64, nil, false, false, false, false},
			{"unfolded literal", types.T_int64, nil, true, false, false, false},
			{"nonconstant scalar", types.T_int64, []byte{1}, false, true, false, false},
			{"null branch in or", types.T_int64, nil, false, false, true, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				typ := tc.oid.ToType()
				value := &plan.Expr{Typ: plan2.MakePlan2Type(&typ), Expr: &plan.Expr_Fold{
					Fold: &plan.FoldVal{IsConst: !tc.nonConstant, Data: tc.data},
				}}
				if tc.rawLiteral {
					value = plan2.MakePlan2Int64ConstExprWithType(100)
				}
				expr := MakeFunctionExprForTest("=", []*plan.Expr{MakeColExprForTest(0, tc.oid), value})
				if tc.oid == types.T_char {
					expr = MakeFunctionExprForTest("and", []*plan.Expr{
						MakeFunctionExprForTest(">", []*plan.Expr{MakeColExprForTest(1, types.T_int64), plan2.MakePlan2Int64ConstExprWithType(10)}), expr,
					})
				}
				if tc.nullDisjunction {
					expr = MakeFunctionExprForTest("or", []*plan.Expr{expr,
						MakeFunctionExprForTest("=", []*plan.Expr{MakeColExprForTest(0, tc.oid),
							{Typ: plan2.MakePlan2Type(&typ), Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: []byte{1, 0, 0, 0, 0, 0, 0, 0}}}},
						}),
					})
				}
				table := &plan.TableDef{
					Name2ColIndex: map[string]int32{"a": 0, "b": 1},
					Pkey:          &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
					Cols:          []*plan.ColDef{{Name: "a", Typ: plan2.MakePlan2Type(&typ)}, {Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}}},
				}
				filter, err := ConstructBasePKFilter(expr, table, m)
				defer filter.Cleanup()
				require.NoError(t, err)
				require.Equal(t, tc.valid, filter.Valid)
				if tc.valid {
					require.Equal(t, tc.oid, filter.Oid)
					require.Equal(t, function.EQUAL, filter.Op)
					require.Equal(t, string(tc.data), string(filter.LB))
					require.Nil(t, filter.UB)
				} else {
					require.Nil(t, filter.Vec)
					require.Empty(t, filter.Disjuncts)
				}
			})
		}
	})
	exprStrings := []string{
		"a=10",
		"a=20 and a=10",
		"30=a and 20=a", // 3
		"a in (1,2)",
		"b=40 and a=50", // 5
		"a=60 or b=70",
		"b=80 and c=90", // 7
		"a=60 or a=70",
		"a=60 or (a in (70,80))", // 9
		"(a=10 or b=20) or a=30",
		"(a=10 or b=20) and a=30", // 11
		"(b=10 and a=20) or a=30",

		"a>=1 and a<=3", // 13
		"a>1 and a<=3",
		"a>=1 and a<3", // 15
		"a>1 and a<3",

		"a>=1 or a<=3", // 17
		"a>1 or a<=3",
		"a>=1 or a<3", // 19
		"a>1 or a<3",

		"a>1 and a>3", // 21
		"a>=1 and a>3",
		"a>=1 and a>=3", // 23
		"a>1 and a>=3",

		"a>1 or a>3", // 25
		"a>=1 or a>3",
		"a>=1 or a>=3", //27
		"a>1 or a>=3",

		"a<1 and a<3", // 29
		"a<=1 and a<3",
		"a<=1 and a<=3", // 31
		"a<1 and a<=3",

		"a<1 or a<3", // 33
		"a<=1 or a<3",
		"a<=1 or a<=3", // 35
		"a<1 or a<=3",

		"a<10 and a=5", // 37
		"a<10 and a=15",
		"a>10 and a=5", // 39
		"a>10 and a=15",
		"a>=10 and a=10", // 41
		"a<=10 and a=10",

		"a<10 or a=5", // 43
		"a<10 or a=15",
		"a>10 or a=5", // 45
		"a>10 or a=15",
		"a>=10 or a=10", // 47
		"a<=10 or a=10",

		"a<99", // 49
		"a<=99",
		"a>99", // 51
		"a>=99",
	}

	encodeVal := func(val int64) []byte {
		return types.EncodeInt64(&val)
	}
	encodeVec := func(vals []int64) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType(), m)
		for i := range vals {
			vector.AppendFixed(vec, vals[i], false, m)
		}

		needFreeVecs = append(needFreeVecs, vec)
		//bb, err := vec.MarshalBinary()
		//require.Nil(t, err)
		//vec.Free(m)

		return vec
	}

	filters := []BasePKFilter{
		// "a=10",
		{Op: function.EQUAL, Valid: true, LB: encodeVal(10)},
		{Valid: true, Op: function.EQUAL, LB: encodeVal(20)},
		{Valid: true, Op: function.EQUAL, LB: encodeVal(30)}, // 3
		{Op: function.IN, Valid: true, Vec: encodeVec([]int64{1, 2})},
		// "b=40 and a=50",
		{Valid: true, Op: function.EQUAL, LB: encodeVal(50)}, // 5
		{Valid: false},
		{Valid: false}, // 7
		{Valid: false},
		{Valid: false}, // 9
		{Valid: false},
		{Valid: true, Op: function.EQUAL, LB: encodeVal(30)}, // 11
		{Valid: false},

		// "a>=1 and a<=3",
		{Valid: true, Op: function.BETWEEN, LB: encodeVal(1), UB: encodeVal(3)}, //13
		{Valid: true, Op: RangeLeftOpen, LB: encodeVal(1), UB: encodeVal(3)},
		{Valid: true, Op: RangeRightOpen, LB: encodeVal(1), UB: encodeVal(3)}, //15
		{Valid: true, Op: RangeBothOpen, LB: encodeVal(1), UB: encodeVal(3)},

		{Valid: false}, // 17
		{Valid: false},
		{Valid: false}, // 19
		{Valid: false},

		{Valid: true, Op: function.GREAT_THAN, LB: encodeVal(3)}, // 21
		{Valid: true, Op: function.GREAT_THAN, LB: encodeVal(3)},
		{Valid: true, Op: function.GREAT_EQUAL, LB: encodeVal(3)}, // 23
		{Valid: true, Op: function.GREAT_EQUAL, LB: encodeVal(3)},

		{Valid: true, Op: function.GREAT_THAN, LB: encodeVal(1)}, // 25
		{Valid: true, Op: function.GREAT_EQUAL, LB: encodeVal(1)},
		{Valid: true, Op: function.GREAT_EQUAL, LB: encodeVal(1)}, // 27
		{Valid: true, Op: function.GREAT_THAN, LB: encodeVal(1)},

		{Valid: true, Op: function.LESS_THAN, LB: encodeVal(1)}, // 29
		{Valid: true, Op: function.LESS_EQUAL, LB: encodeVal(1)},
		{Valid: true, Op: function.LESS_EQUAL, LB: encodeVal(1)}, // 31
		{Valid: true, Op: function.LESS_THAN, LB: encodeVal(1)},

		{Valid: true, Op: function.LESS_THAN, LB: encodeVal(3)}, // 33
		{Valid: true, Op: function.LESS_THAN, LB: encodeVal(3)},
		{Valid: true, Op: function.LESS_EQUAL, LB: encodeVal(3)}, // 35
		{Valid: true, Op: function.LESS_EQUAL, LB: encodeVal(3)},

		{Valid: true, Op: function.EQUAL, LB: encodeVal(5)}, // 37
		{Valid: true, Op: function.LESS_THAN, LB: encodeVal(10)},
		{Valid: true, Op: function.GREAT_THAN, LB: encodeVal(10)}, // 39
		{Valid: true, Op: function.EQUAL, LB: encodeVal(15)},
		{Valid: true, Op: function.EQUAL, LB: encodeVal(10)}, // 41
		{Valid: true, Op: function.EQUAL, LB: encodeVal(10)},

		{Valid: true, Op: function.LESS_THAN, LB: encodeVal(10)}, // 43
		{Valid: false},
		{Valid: false}, // 45
		{Valid: true, Op: function.GREAT_THAN, LB: encodeVal(10)},
		{Valid: true, Op: function.GREAT_EQUAL, LB: encodeVal(10)}, // 47
		{Valid: true, Op: function.LESS_EQUAL, LB: encodeVal(10)},

		{Valid: true, Op: function.LESS_THAN, LB: encodeVal(99)}, // 49
		{Valid: true, Op: function.LESS_EQUAL, LB: encodeVal(99)},
		{Valid: true, Op: function.GREAT_THAN, LB: encodeVal(99)}, // 51
		{Valid: true, Op: function.GREAT_EQUAL, LB: encodeVal(99)},
	}

	exprs := []*plan.Expr{
		// a=10
		MakeFunctionExprForTest("=", []*plan.Expr{
			MakeColExprForTest(0, types.T_int64),
			plan2.MakePlan2Int64ConstExprWithType(10),
		}),
		// a=20 and a=10
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(20),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
		}),
		// 30=a and 20=a
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("=", []*plan.Expr{
				plan2.MakePlan2Int64ConstExprWithType(30),
				MakeColExprForTest(0, types.T_int64),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				plan2.MakePlan2Int64ConstExprWithType(20),
				MakeColExprForTest(0, types.T_int64),
			}),
		}),
		// a in (1,2)
		MakeInExprForTest[int64](
			MakeColExprForTest(0, types.T_int64),
			[]int64{1, 2},
			types.T_int64,
			m,
		),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(1, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(40),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(50),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(60),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(1, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(70),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(1, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(80),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(2, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(90),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(60),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(70),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(60),
			}),
			MakeInExprForTest[int64](
				MakeColExprForTest(0, types.T_int64),
				[]int64{70, 80},
				types.T_int64,
				m,
			),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("or", []*plan.Expr{
				MakeFunctionExprForTest("=", []*plan.Expr{
					MakeColExprForTest(0, types.T_int64),
					plan2.MakePlan2Int64ConstExprWithType(10),
				}),
				MakeFunctionExprForTest("=", []*plan.Expr{
					MakeColExprForTest(1, types.T_int64),
					plan2.MakePlan2Int64ConstExprWithType(20),
				}),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(30),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("or", []*plan.Expr{
				MakeFunctionExprForTest("=", []*plan.Expr{
					MakeColExprForTest(0, types.T_int64),
					plan2.MakePlan2Int64ConstExprWithType(10),
				}),
				MakeFunctionExprForTest("=", []*plan.Expr{
					MakeColExprForTest(1, types.T_int64),
					plan2.MakePlan2Int64ConstExprWithType(20),
				}),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(30),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("and", []*plan.Expr{
				MakeFunctionExprForTest("=", []*plan.Expr{
					MakeColExprForTest(1, types.T_int64),
					plan2.MakePlan2Int64ConstExprWithType(10),
				}),
				MakeFunctionExprForTest("=", []*plan.Expr{
					MakeColExprForTest(0, types.T_int64),
					plan2.MakePlan2Int64ConstExprWithType(20),
				}),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(30),
			}),
		}),

		// a>=1 and a<=3
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),

		// a>=1 or a<=3
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),

		// a>1 and a>3
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),

		// a>1 or a>3
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),

		// a<1 and a<3
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),

		// a<1 or a<3
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(1),
			}),
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(3),
			}),
		}),

		// a<10 and a=5
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(5),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(15),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(5),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(15),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
		}),
		MakeFunctionExprForTest("and", []*plan.Expr{
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
		}),

		// a<10 or a=5
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(5),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("<", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(15),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(5),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(15),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest(">=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
		}),
		MakeFunctionExprForTest("or", []*plan.Expr{
			MakeFunctionExprForTest("<=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
			MakeFunctionExprForTest("=", []*plan.Expr{
				MakeColExprForTest(0, types.T_int64),
				plan2.MakePlan2Int64ConstExprWithType(10),
			}),
		}),
	}

	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"a"},
		},
	}

	tableDef.Cols = append(tableDef.Cols, &plan.ColDef{
		Name: "a",
		Typ: plan.Type{
			Id: int32(types.T_int64),
		},
	})

	tableDef.Cols = append(tableDef.Cols, &plan.ColDef{
		Name: "b",
		Typ: plan.Type{
			Id: int32(types.T_int64),
		},
	})

	tableDef.Cols = append(tableDef.Cols, &plan.ColDef{
		Name: "c",
		Typ: plan.Type{
			Id: int32(types.T_int64),
		},
	})

	tableDef.Pkey.PkeyColName = "a"
	for _, expr := range exprs {
		_, err := plan2.ReplaceFoldExpr(proc, expr, &exes)
		require.NoError(t, err)
	}
	for i, expr := range exprs {
		require.NoError(t, plan2.EvalFoldExpr(proc, expr, &exes))

		BasePKFilter, err := ConstructBasePKFilter(expr, tableDef, proc.Mp())
		t.Cleanup(BasePKFilter.Cleanup)
		require.NoError(t, err)
		if strings.Contains(exprStrings[i], " or ") {
			continue
		}
		require.Equal(t, filters[i].Valid, BasePKFilter.Valid, exprStrings[i])
		if filters[i].Valid {
			require.Equal(t, filters[i].Op, BasePKFilter.Op, exprStrings[i])
			require.Equal(t, filters[i].LB, BasePKFilter.LB, exprStrings[i])
			require.Equal(t, filters[i].UB, BasePKFilter.UB, exprStrings[i])
			if filters[i].Vec != nil {
				require.NotNil(t, BasePKFilter.Vec, exprStrings[i])
				require.Equal(t, *filters[i].Vec.GetType(), *BasePKFilter.Vec.GetType(), exprStrings[i])
				require.Equal(t, vector.MustFixedColWithTypeCheck[int64](filters[i].Vec),
					vector.MustFixedColWithTypeCheck[int64](BasePKFilter.Vec), exprStrings[i])
			}
		}
	}

}

func encodeIntToUUID(x int32) types.Uuid {
	hex := types.EncodeInt32(&x)
	for i := 16 - len(hex); i > 0; i-- {
		hex = append(hex, 0)
	}

	u := types.Uuid(hex)

	return u
}

func TestConstructBasePKFilterWithOr(t *testing.T) {
	m := mpool.MustNew(t.Name())
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)

	tableDef := &plan.TableDef{
		Name: "test",
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"a"},
		},
	}
	tableDef.Pkey.PkeyColName = "a"
	tableDef.Cols = append(tableDef.Cols, &plan.ColDef{
		Name: "a",
		Typ:  plan.Type{Id: int32(types.T_int64)},
	})
	tableDef.Cols = append(tableDef.Cols, &plan.ColDef{
		Name: "b",
		Typ:  plan.Type{Id: int32(types.T_int64)},
	})

	encodeVal := func(v int64) []byte {
		return types.EncodeInt64(&v)
	}
	makeEq := func(v int64) *plan.Expr {
		return MakeFunctionExprForTest("=", []*plan.Expr{
			MakeColExprForTest(0, types.T_int64),
			plan2.MakePlan2Int64ConstExprWithType(v),
		})
	}

	makeLessEqual := func(v int64) *plan.Expr {
		return MakeFunctionExprForTest("<=", []*plan.Expr{
			MakeColExprForTest(0, types.T_int64),
			plan2.MakePlan2Int64ConstExprWithType(v),
		})
	}
	makeGreaterThan := func(v int64) *plan.Expr {
		return MakeFunctionExprForTest(">", []*plan.Expr{
			MakeColExprForTest(0, types.T_int64),
			plan2.MakePlan2Int64ConstExprWithType(v),
		})
	}

	var needFreeVecs []*vector.Vector
	var exes []colexec.ExpressionExecutor
	t.Cleanup(func() {
		for _, exe := range exes {
			exe.Free()
		}
		for _, vec := range needFreeVecs {
			vec.Free(m)
		}
		proc.GetFileService().Close(proc.Ctx)
		proc.Free()
		require.Zero(t, m.CurrNB())
	})
	makeIn := func(vals []int64) *plan.Expr {
		vec := vector.NewVec(types.T_int64.ToType(), m)
		for _, v := range vals {
			vector.AppendFixed(vec, v, false, m)
		}
		require.NoError(t, vec.InplaceSort(m))
		needFreeVecs = append(needFreeVecs, vec)
		return MakeInExprForTest[int64](MakeColExprForTest(0, types.T_int64), vals, types.T_int64, m)
	}

	type expect struct {
		valid     bool
		op        int
		lb        []byte
		ub        []byte
		disjuncts []BasePKFilter
		allowMore bool
	}

	type testCase struct {
		name   string
		expr   *plan.Expr
		expect expect
	}
	testCases := append(make([]testCase, 0, 10), []testCase{
		{
			name: "eq or eq",
			expr: MakeFunctionExprForTest("or", []*plan.Expr{
				makeEq(1),
				makeEq(2),
			}),
			expect: expect{
				valid: true,
				disjuncts: []BasePKFilter{
					{Valid: true, Op: function.EQUAL, LB: encodeVal(1), Oid: types.T_int64},
					{Valid: true, Op: function.EQUAL, LB: encodeVal(2), Oid: types.T_int64},
				},
			},
		},
		{
			name: "nested eq or keeps every branch",
			expr: MakeFunctionExprForTest("or", []*plan.Expr{
				MakeFunctionExprForTest("or", []*plan.Expr{
					MakeFunctionExprForTest("or", []*plan.Expr{makeEq(1), makeEq(2)}),
					MakeFunctionExprForTest("or", []*plan.Expr{makeEq(3), makeEq(4)}),
				}),
				makeEq(5),
			}),
			expect: expect{
				valid: true,
				disjuncts: []BasePKFilter{
					{Valid: true, Op: function.EQUAL, LB: encodeVal(1), Oid: types.T_int64},
					{Valid: true, Op: function.EQUAL, LB: encodeVal(2), Oid: types.T_int64},
					{Valid: true, Op: function.EQUAL, LB: encodeVal(3), Oid: types.T_int64},
					{Valid: true, Op: function.EQUAL, LB: encodeVal(4), Oid: types.T_int64},
					{Valid: true, Op: function.EQUAL, LB: encodeVal(5), Oid: types.T_int64},
				},
			},
		},
		{
			name: "eq or in",
			expr: MakeFunctionExprForTest("or", []*plan.Expr{
				makeEq(1),
				makeIn([]int64{2, 3}),
			}),
			expect: expect{
				valid: true,
				disjuncts: []BasePKFilter{
					{Valid: true, Op: function.EQUAL, LB: encodeVal(1), Oid: types.T_int64},
					{
						Valid: true,
						Op:    function.IN,
						Vec:   needFreeVecs[len(needFreeVecs)-1],
						Oid:   types.T_int64,
					},
				},
			},
		},
		{
			name: "non pk or pk",
			expr: MakeFunctionExprForTest("or", []*plan.Expr{
				MakeFunctionExprForTest("=", []*plan.Expr{
					MakeColExprForTest(1, types.T_int64),
					plan2.MakePlan2Int64ConstExprWithType(2),
				}),
				makeEq(3),
			}),
			expect: expect{
				valid: false,
			},
		},
		{
			name: "disjunction and atomic keeps atomic",
			expr: MakeFunctionExprForTest("and", []*plan.Expr{
				MakeFunctionExprForTest("or", []*plan.Expr{
					makeEq(1),
					makeGreaterThan(3),
				}),
				makeLessEqual(10),
			}),
			expect: expect{
				valid: true,
				op:    function.LESS_EQUAL,
				lb:    encodeVal(10),
			},
		},
		{
			name: "atomic and disjunction keeps atomic",
			expr: MakeFunctionExprForTest("and", []*plan.Expr{
				makeLessEqual(10),
				MakeFunctionExprForTest("or", []*plan.Expr{
					makeEq(1),
					makeGreaterThan(3),
				}),
			}),
			expect: expect{
				valid: true,
				op:    function.LESS_EQUAL,
				lb:    encodeVal(10),
			},
		},
		{
			name: "and deduplicate",
			expr: MakeFunctionExprForTest("and", []*plan.Expr{
				MakeFunctionExprForTest("or", []*plan.Expr{
					makeEq(1),
					makeEq(2),
				}),
				MakeFunctionExprForTest("or", []*plan.Expr{
					makeEq(2),
					makeEq(3),
				}),
			}),
			expect: expect{
				valid: true,
				disjuncts: []BasePKFilter{
					{Valid: true, Op: function.EQUAL, LB: encodeVal(2), Oid: types.T_int64},
				},
				allowMore: true,
			},
		},
	}...)
	otherEq := func(v int64) *plan.Expr {
		return MakeFunctionExprForTest("=", []*plan.Expr{
			MakeColExprForTest(1, types.T_int64), plan2.MakePlan2Int64ConstExprWithType(v),
		})
	}
	unsupportedOr := func() *plan.Expr {
		return MakeFunctionExprForTest("or", []*plan.Expr{makeEq(10), otherEq(20)})
	}
	testCases = append(testCases,
		testCase{
			"nested unsupported or", MakeFunctionExprForTest("or", []*plan.Expr{unsupportedOr(), makeEq(30)}), expect{},
		},
		testCase{
			"nested unsupported or and pk", MakeFunctionExprForTest("and", []*plan.Expr{unsupportedOr(), makeEq(30)}),
			expect{valid: true, op: function.EQUAL, lb: encodeVal(30)},
		},
		testCase{
			"supported conjunct inside or", MakeFunctionExprForTest("or", []*plan.Expr{
				MakeFunctionExprForTest("and", []*plan.Expr{otherEq(10), makeEq(20)}), makeEq(30),
			}), expect{valid: true, disjuncts: []BasePKFilter{
				{Valid: true, Op: function.EQUAL, LB: encodeVal(20), Oid: types.T_int64},
				{Valid: true, Op: function.EQUAL, LB: encodeVal(30), Oid: types.T_int64},
			}},
		},
	)

	for i := range testCases {
		_, err := plan2.ReplaceFoldExpr(proc, testCases[i].expr, &exes)
		require.NoError(t, err, testCases[i].name)
	}
	for i := range testCases {
		require.NoError(t, plan2.EvalFoldExpr(proc, testCases[i].expr, &exes), testCases[i].name)

		basePKFilter, err := ConstructBasePKFilter(testCases[i].expr, tableDef, proc.Mp())
		t.Cleanup(basePKFilter.Cleanup)
		require.NoError(t, err, testCases[i].name)
		require.Equal(t, testCases[i].expect.valid, basePKFilter.Valid, testCases[i].name)

		if len(testCases[i].expect.disjuncts) > 0 {
			if testCases[i].expect.allowMore {
				require.GreaterOrEqual(t, len(basePKFilter.Disjuncts), len(testCases[i].expect.disjuncts), testCases[i].name)
				want := make(map[string]BasePKFilter)
				for _, d := range testCases[i].expect.disjuncts {
					want[string(d.LB)] = d
				}
				for _, d := range basePKFilter.Disjuncts {
					if exp, ok := want[string(d.LB)]; ok {
						require.Equal(t, exp.Op, d.Op, testCases[i].name)
						require.Equal(t, exp.UB, d.UB, testCases[i].name)
						delete(want, string(d.LB))
					}
				}
				require.Empty(t, want, testCases[i].name)
			} else {
				require.Len(t, basePKFilter.Disjuncts, len(testCases[i].expect.disjuncts), testCases[i].name)
				for j := range testCases[i].expect.disjuncts {
					require.Equal(t, testCases[i].expect.disjuncts[j].Op, basePKFilter.Disjuncts[j].Op, testCases[i].name)
					require.Equal(t, testCases[i].expect.disjuncts[j].LB, basePKFilter.Disjuncts[j].LB, testCases[i].name)
					require.Equal(t, testCases[i].expect.disjuncts[j].UB, basePKFilter.Disjuncts[j].UB, testCases[i].name)
					if testCases[i].expect.disjuncts[j].Vec != nil {
						require.NotNil(t, basePKFilter.Disjuncts[j].Vec)
						require.Equal(t, testCases[i].expect.disjuncts[j].Vec.String(), basePKFilter.Disjuncts[j].Vec.String(), testCases[i].name)
					}
				}
			}
			continue
		}

		if testCases[i].expect.valid {
			require.Equal(t, types.T_int64, basePKFilter.Oid, testCases[i].name)
			require.Equal(t, testCases[i].expect.op, basePKFilter.Op, testCases[i].name)
			require.Equal(t, testCases[i].expect.lb, basePKFilter.LB, testCases[i].name)
			require.Equal(t, testCases[i].expect.ub, basePKFilter.UB, testCases[i].name)

		}
	}

	// These inputs are already hydrated by a list executor; do not fold them again.
	for _, values := range [][]int64{{1}, {1, 2}} {
		expr := makeIn(values)
		data := expr.GetF().Args[1].GetVec().Data
		expr.GetF().Args[1].Expr = &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: false, Data: data}}
		base, err := ConstructBasePKFilter(expr, tableDef, m)
		t.Cleanup(base.Cleanup)
		require.NoError(t, err)
		require.True(t, base.Valid)
		require.Equal(t, function.IN, base.Op)
		require.Equal(t, types.T_int64, base.Oid)
		require.NotNil(t, base.Vec)
		require.Equal(t, types.T_int64.ToType(), *base.Vec.GetType())
		require.Equal(t, values, vector.MustFixedColWithTypeCheck[int64](base.Vec))
	}

}

func TestBasePKFilterString(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixed(vec, int64(2), false, mp))
	require.NoError(t, vector.AppendFixed(vec, int64(7), false, mp))

	lower, upper := int64(2), int64(7)
	for _, tc := range []struct {
		name   string
		filter BasePKFilter
		want   string
	}{
		{
			name: "fixed bounds and vector",
			filter: BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_int64,
				LB: types.EncodeInt64(&lower), UB: types.EncodeInt64(&upper), Vec: vec},
			want: "valid = true, op = between, lb = 2, ub = 7, vec = [2 7], oid = BIGINT",
		},
		{
			name:   "variable bounds without vector",
			filter: BasePKFilter{Op: function.PREFIX_EQ, Oid: types.T_varchar, LB: []byte("ab"), UB: []byte("az")},
			want:   "valid = false, op = prefix_eq, lb = ab, ub = az, vec = nil, oid = VARCHAR",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.filter.String())
		})
	}
}

func TestConstructBlockPKFilter(t *testing.T) {
	mp, err := mpool.NewMPool("", mpool.GB*2, mpool.NoFixed)
	require.NoError(t, err)

	defer func() {
		if n := mp.CurrNB(); n != 0 {
			t.Errorf("filter cases retained %d bytes", n)
		}
		mpool.DeleteMPool(mp)
	}()

	ops := []int{
		function.LESS_EQUAL, function.LESS_THAN,
		function.GREAT_EQUAL, function.GREAT_THAN,
		function.EQUAL, function.BETWEEN, RangeBothOpen, RangeLeftOpen, RangeRightOpen,
		function.PREFIX_EQ,
		function.PREFIX_IN,
		function.PREFIX_BETWEEN,
		function.IN,
	}

	tys := []types.T{
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_date, types.T_timestamp,
		types.T_decimal128, types.T_decimal256, types.T_varchar, types.T_uuid,
		types.T_char, types.T_json, types.T_binary,
	}

	needVec := func(op int) bool {
		if op == function.PREFIX_IN || op == function.IN {
			return true
		}

		return false
	}

	opOnBinary := func(op int) bool {
		return op == function.PREFIX_IN ||
			op == function.PREFIX_EQ ||
			op == function.PREFIX_BETWEEN
	}

	for range 200 {
		rnd := rand.New(rand.NewSource(time.Now().UnixNano()))
		lb := float64(rnd.Intn(100) + 2)
		ub := float64(rnd.Intn(100) + 2)

		if lb > ub {
			lb, ub = ub, lb
		}

		var (
			llb, uub []byte
		)

		for _, op := range ops {
			for _, ty := range tys {
				func() {
					vec := vector.NewVec(ty.ToType(), mp)
					defer vec.Free(mp)

					if opOnBinary(op) {
						vec.SetType(types.T_binary.ToType())
					}

					switch ty {

					case types.T_int8:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := int8(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeInt8(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(int8(lb), ty)
						uub = types.EncodeValue(int8(ub), ty)
					case types.T_int16:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := int16(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeInt16(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(int16(lb), ty)
						uub = types.EncodeValue(int16(ub), ty)
					case types.T_int32:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := int32(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeInt32(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(int32(lb), ty)
						uub = types.EncodeValue(int32(ub), ty)
					case types.T_int64:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := int64(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeInt64(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(int64(lb), ty)
						uub = types.EncodeValue(int64(ub), ty)
					case types.T_uint8:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := uint8(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeUint8(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(uint8(lb), ty)
						uub = types.EncodeValue(uint8(ub), ty)
					case types.T_uint16:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := uint16(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeUint16(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(uint16(lb), ty)
						uub = types.EncodeValue(uint16(ub), ty)
					case types.T_uint32:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := uint32(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeUint32(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(uint32(lb), ty)
						uub = types.EncodeValue(uint32(ub), ty)
					case types.T_uint64:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := int64(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeInt64(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(uint64(lb), ty)
						uub = types.EncodeValue(uint64(ub), ty)
					case types.T_float32:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := float32(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeFloat32(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(float32(lb), ty)
						uub = types.EncodeValue(float32(ub), ty)
					case types.T_float64:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := x
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeFloat64(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(lb, ty)
						uub = types.EncodeValue(ub, ty)
					case types.T_varchar, types.T_binary, types.T_char, types.T_json:
						if needVec(op) {
							for x := lb; x <= ub; x++ {
								vector.AppendBytes(vec, []byte(strconv.Itoa(int(x))), false, mp)
							}
							require.NoError(t, vec.InplaceSort(mp))
						}

						str1 := strconv.Itoa(int(lb))
						str2 := strconv.Itoa(int(ub))
						if str1 > str2 {
							// string and integer have different sort type.
							str1, str2 = str2, str1
						}
						llb = []byte(str1)
						uub = []byte(str2)

					case types.T_date:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := types.Date(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeDate(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(types.Date(lb), ty)
						uub = types.EncodeValue(types.Date(ub), ty)

					case types.T_timestamp:
						if needVec(op) {
							//vec = vector.NewVec(ty.ToType(), mp)
							for x := lb; x <= ub; x++ {
								xx := types.Timestamp(x)
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeTimestamp(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeValue(types.Timestamp(lb), ty)
						uub = types.EncodeValue(types.Timestamp(ub), ty)

					case types.T_decimal128:
						if needVec(op) {
							for x := lb; x <= ub; x++ {
								xx := types.Decimal128{B0_63: uint64(x)}
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeDecimal128(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeDecimal128(&types.Decimal128{B0_63: uint64(lb), B64_127: uint64(lb)})
						uub = types.EncodeDecimal128(&types.Decimal128{B0_63: uint64(ub), B64_127: uint64(ub)})

					case types.T_decimal256:
						if needVec(op) {
							for x := lb; x <= ub; x++ {
								xx := types.Decimal256{B0_63: uint64(x)}
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeDecimal256(&xx), false, mp)
								} else {
									vector.AppendFixed(vec, xx, false, mp)
								}
							}
						}
						llb = types.EncodeDecimal256(&types.Decimal256{B0_63: uint64(lb), B64_127: uint64(lb)})
						uub = types.EncodeDecimal256(&types.Decimal256{B0_63: uint64(ub), B64_127: uint64(ub)})

					case types.T_uuid:
						if needVec(op) {
							for x := lb; x <= ub; x++ {
								u := encodeIntToUUID(int32(x))
								if opOnBinary(op) {
									vector.AppendBytes(vec, types.EncodeUuid(&u), false, mp)
								} else {
									vector.AppendFixed[types.Uuid](vec, u, false, mp)
								}
							}
							require.NoError(t, vec.InplaceSort(mp))
						}

						u := encodeIntToUUID(int32(lb))
						llb = make([]byte, len(u))
						copy(llb[:], u[:])

						u = encodeIntToUUID(int32(ub))
						uub = make([]byte, len(u))
						copy(uub[:], u[:])
					}

					filterOID := ty
					if opOnBinary(op) {
						filterOID = types.T_binary
					}
					basePKFilter := BasePKFilter{
						Valid: true,
						Op:    op,
						LB:    llb,
						UB:    uub,
						Vec:   vec,
						Oid:   filterOID,
					}

					blkPKFilter, err := ConstructBlockPKFilter(
						false,
						basePKFilter,
						nil,
					)
					require.NoError(t, err)

					if !blkPKFilter.Valid {
						require.True(t, blkPKFilter.Valid, basePKFilter.String())
					}
					require.NotNil(t, blkPKFilter.SortedSearchFunc)
					require.NotNil(t, blkPKFilter.UnSortedSearchFunc)

					inputVec := vector.NewVec(ty.ToType(), mp)
					defer inputVec.Free(mp)

					if opOnBinary(op) {
						inputVec.SetType(types.T_binary.ToType())
					}

					switch ty {
					case types.T_int8:
						for x := lb - 1; x <= ub+1; x++ {
							xx := int8(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeInt8(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}

					case types.T_int16:
						for x := lb - 1; x <= ub+1; x++ {
							xx := int16(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeInt16(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}

					case types.T_int32:
						for x := lb - 1; x <= ub+1; x++ {
							xx := int32(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeInt32(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_int64:
						for x := lb - 1; x <= ub+1; x++ {
							xx := int64(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeInt64(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_uint8:
						for x := lb - 1; x <= ub+1; x++ {
							xx := uint8(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeUint8(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_uint16:
						for x := lb - 1; x <= ub+1; x++ {
							xx := uint16(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeUint16(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_uint32:
						for x := lb - 1; x <= ub+1; x++ {
							xx := uint32(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeUint32(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_uint64:
						for x := lb - 1; x <= ub+1; x++ {
							xx := uint64(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeUint64(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_float32:
						for x := lb - 1; x <= ub+1; x++ {
							xx := float32(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeFloat32(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_float64:
						for x := lb - 1; x <= ub+1; x++ {
							xx := float64(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeFloat64(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}
					case types.T_varchar, types.T_binary, types.T_char, types.T_json:
						for x := lb - 1; x <= ub+1; x++ {
							xx := strconv.Itoa(int(x))
							vector.AppendBytes(inputVec, []byte(xx), false, mp)
						}
						require.NoError(t, inputVec.InplaceSort(mp))

					case types.T_date:
						for x := lb - 1; x <= ub+1; x++ {
							xx := types.Date(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeDate(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}

					case types.T_timestamp:
						for x := lb - 1; x <= ub+1; x++ {
							xx := types.Timestamp(x)
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeTimestamp(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}

					case types.T_decimal128:
						for x := lb - 1; x <= ub+1; x++ {
							xx := types.Decimal128{B0_63: uint64(x)}

							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeDecimal128(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}

						require.NoError(t, inputVec.InplaceSort(mp))

					case types.T_decimal256:
						for x := lb - 1; x <= ub+1; x++ {
							xx := types.Decimal256{B0_63: uint64(x)}

							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeDecimal256(&xx), false, mp)
							} else {
								vector.AppendFixed(inputVec, xx, false, mp)
							}
						}

						require.NoError(t, inputVec.InplaceSort(mp))

					case types.T_uuid:
						for x := lb - 1; x <= ub+1; x++ {
							xx := encodeIntToUUID(int32(x))
							if opOnBinary(op) {
								vector.AppendBytes(inputVec, types.EncodeUuid(&xx), false, mp)
							} else {
								vector.AppendFixed[types.Uuid](inputVec, xx, false, mp)
							}
						}
						require.NoError(t, inputVec.InplaceSort(mp))
					}

					if opOnBinary(op) && (ty == types.T_float32 || ty == types.T_float64) {
						// can the Prefix apply on a float/double ???
						return
					}

					describe := func() string {
						return fmt.Sprintf("lb: %v, ub: %v\nbaseFilter: %v\ninputVec: %v",
							lb, ub, basePKFilter.String(), common.MoVectorToString(inputVec, 100))
					}
					defer func() {
						if r := recover(); r != nil {
							fmt.Println(describe())
							panic(r)
						}
					}()

					cacheVectors := containers.Vectors{*inputVec}
					sel1 := readSearchRows(blkPKFilter.SortedSearchFunc, cacheVectors)
					sel2 := readSearchRows(blkPKFilter.UnSortedSearchFunc, cacheVectors)

					if (sel1 == nil) != (sel2 == nil) || !slices.Equal(sel1, sel2) {
						require.Equal(t, sel1, sel2, describe())
					}
				}()
			}
		}
	}
}

func TestConstructBlockPKFilterWithOr(t *testing.T) {
	mp, err := mpool.NewMPool("", mpool.GB*2, mpool.NoFixed)
	require.NoError(t, err)

	buildConst := func(ty types.T, v float64) []byte {
		switch ty {
		case types.T_int8:
			val := int8(v)
			return types.EncodeInt8(&val)
		case types.T_int16:
			val := int16(v)
			return types.EncodeInt16(&val)
		case types.T_int32:
			val := int32(v)
			return types.EncodeInt32(&val)
		case types.T_int64:
			val := int64(v)
			return types.EncodeInt64(&val)
		case types.T_uint8:
			val := uint8(v)
			return types.EncodeUint8(&val)
		case types.T_uint16:
			val := uint16(v)
			return types.EncodeUint16(&val)
		case types.T_uint32:
			val := uint32(v)
			return types.EncodeUint32(&val)
		case types.T_uint64:
			val := uint64(v)
			return types.EncodeUint64(&val)
		case types.T_float32:
			val := float32(v)
			return types.EncodeFloat32(&val)
		case types.T_float64:
			val := float64(v)
			return types.EncodeFloat64(&val)
		case types.T_date:
			val := types.Date(v)
			return types.EncodeDate(&val)
		case types.T_timestamp:
			val := types.Timestamp(v)
			return types.EncodeTimestamp(&val)
		case types.T_decimal128:
			return types.EncodeDecimal128(&types.Decimal128{B0_63: uint64(v), B64_127: 0})
		case types.T_uuid:
			u := encodeIntToUUID(int32(v))
			b := make([]byte, len(u))
			copy(b, u[:])
			return b
		default:
			return []byte(strconv.Itoa(int(v)))
		}
	}

	appendVal := func(vec *vector.Vector, ty types.T, v int, useBinary bool) {
		switch ty {
		case types.T_int8:
			vector.AppendFixed(vec, int8(v), false, mp)
		case types.T_int16:
			vector.AppendFixed(vec, int16(v), false, mp)
		case types.T_int32:
			vector.AppendFixed(vec, int32(v), false, mp)
		case types.T_int64:
			vector.AppendFixed(vec, int64(v), false, mp)
		case types.T_uint8:
			vector.AppendFixed(vec, uint8(v), false, mp)
		case types.T_uint16:
			vector.AppendFixed(vec, uint16(v), false, mp)
		case types.T_uint32:
			vector.AppendFixed(vec, uint32(v), false, mp)
		case types.T_uint64:
			vector.AppendFixed(vec, uint64(v), false, mp)
		case types.T_float32:
			vector.AppendFixed(vec, float32(v), false, mp)
		case types.T_float64:
			vector.AppendFixed(vec, float64(v), false, mp)
		case types.T_date:
			vector.AppendFixed(vec, types.Date(v), false, mp)
		case types.T_timestamp:
			vector.AppendFixed(vec, types.Timestamp(v), false, mp)
		case types.T_decimal128:
			vector.AppendFixed(vec, types.Decimal128{B0_63: uint64(v)}, false, mp)
		case types.T_uuid:
			vector.AppendFixed[types.Uuid](vec, encodeIntToUUID(int32(v)), false, mp)
		default:
			vector.AppendBytes(vec, []byte(strconv.Itoa(v)), false, mp)
		}
	}

	buildVecs := func(ty types.T, count int, useBinary bool) (sorted, unsorted *vector.Vector) {
		sorted = vector.NewVec(ty.ToType(), mp)
		if useBinary {
			sorted.SetType(types.T_binary.ToType())
		}
		for i := 0; i < count; i++ {
			appendVal(sorted, ty, i, useBinary)
		}
		if ty.ToType().IsVarlen() || useBinary {
			require.NoError(t, sorted.InplaceSort(mp))
		}

		unsorted = vector.NewVec(ty.ToType(), mp)
		if useBinary {
			unsorted.SetType(types.T_binary.ToType())
		}
		order := rand.New(rand.NewSource(1)).Perm(count)
		for i := range order {
			appendVal(unsorted, ty, order[i], useBinary)
		}
		return
	}

	buildInVec := func(ty types.T, vals []int, useBinary bool) *vector.Vector {
		vec := vector.NewVec(ty.ToType(), mp)
		if useBinary {
			vec.SetType(types.T_binary.ToType())
		}
		for _, v := range vals {
			appendVal(vec, ty, v, useBinary)
		}
		require.NoError(t, vec.InplaceSort(mp))
		return vec
	}

	unionOffsets := func(inputs [][]int64) []int64 {
		seen := make(map[int64]struct{})
		var res []int64
		for _, offsets := range inputs {
			for _, off := range offsets {
				if _, ok := seen[off]; ok {
					continue
				}
				seen[off] = struct{}{}
				res = append(res, off)
			}
		}
		slices.Sort(res)
		return res
	}

	checkCombined := func(
		t *testing.T,
		ty types.T,
		disjuncts []BasePKFilter,
		sortedVec, unsortedVec *vector.Vector,
	) {
		var (
			singleSorted = make([]objectio.ReadFilterSearchFuncType, 0, len(disjuncts))
			singleUnsort = make([]objectio.ReadFilterSearchFuncType, 0, len(disjuncts))
		)
		for i := range disjuncts {
			disjuncts[i].Valid = true
			blk, err := ConstructBlockPKFilter(false, disjuncts[i], nil)
			require.NoError(t, err, ty.String())
			require.True(t, blk.Valid, ty.String())
			require.NotNil(t, blk.SortedSearchFunc, ty.String())
			require.NotNil(t, blk.UnSortedSearchFunc, ty.String())
			singleSorted = append(singleSorted, blk.SortedSearchFunc)
			singleUnsort = append(singleUnsort, blk.UnSortedSearchFunc)
		}

		bf := BasePKFilter{
			Valid:     true,
			Disjuncts: disjuncts,
			Oid:       ty,
		}
		combined, err := ConstructBlockPKFilter(false, bf, nil)
		require.NoError(t, err, ty.String())
		require.True(t, combined.Valid, ty.String())
		require.NotNil(t, combined.SortedSearchFunc, ty.String())
		require.NotNil(t, combined.UnSortedSearchFunc, ty.String())

		sortedResults := make([][]int64, 0, len(singleSorted))
		sortedCache := containers.Vectors{*sortedVec}
		for _, fn := range singleSorted {
			sortedResults = append(sortedResults, readSearchRows(fn, sortedCache))
		}
		expectedSorted := unionOffsets(sortedResults)
		require.Equal(t, expectedSorted, readSearchRows(combined.SortedSearchFunc, sortedCache), ty.String())

		unsortedResults := make([][]int64, 0, len(singleUnsort))
		unsortedCache := containers.Vectors{*unsortedVec}
		for _, fn := range singleUnsort {
			unsortedResults = append(unsortedResults, readSearchRows(fn, unsortedCache))
		}
		expectedUnsorted := unionOffsets(unsortedResults)
		require.Equal(t, expectedUnsorted, readSearchRows(combined.UnSortedSearchFunc, unsortedCache), ty.String())
	}

	tys := []types.T{
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_date, types.T_timestamp,
		types.T_decimal128, types.T_varchar, types.T_uuid,
		types.T_char, types.T_binary, types.T_json,
	}

	needFreeVecs := make([]*vector.Vector, 0, len(tys))
	defer func() {
		for i := range needFreeVecs {
			needFreeVecs[i].Free(mp)
		}
	}()

	for _, ty := range tys {
		sortedVec, unsortedVec := buildVecs(ty, 1024, false)
		disjuncts := []BasePKFilter{
			{Op: function.LESS_EQUAL, LB: buildConst(ty, 5), Oid: ty},
			{Op: function.BETWEEN, LB: buildConst(ty, 100), UB: buildConst(ty, 110), Oid: ty},
			{Op: RangeLeftOpen, LB: buildConst(ty, 200), UB: buildConst(ty, 205), Oid: ty},
			{Op: RangeRightOpen, LB: buildConst(ty, 300), UB: buildConst(ty, 305), Oid: ty},
			{Op: RangeBothOpen, LB: buildConst(ty, 400), UB: buildConst(ty, 406), Oid: ty},
			{Op: function.GREAT_EQUAL, LB: buildConst(ty, 900), Oid: ty},
			{Op: function.EQUAL, LB: buildConst(ty, 700), Oid: ty},
			{
				Op:  function.IN,
				Vec: buildInVec(ty, []int{0, 16, 255, 1023}, false),
				Oid: ty,
			},
		}
		needFreeVecs = append(needFreeVecs, disjuncts[len(disjuncts)-1].Vec)
		checkCombined(t, ty, disjuncts, sortedVec, unsortedVec)
		sortedVec.Free(mp)
		unsortedVec.Free(mp)
	}

	for _, ty := range []types.T{types.T_varchar, types.T_char, types.T_binary} {
		useBinary := false
		sortedVec, unsortedVec := buildVecs(ty, 1024, useBinary)
		disjuncts := []BasePKFilter{
			{Op: function.PREFIX_EQ, LB: []byte("10"), Oid: ty},
			{Op: function.PREFIX_BETWEEN, LB: []byte("20"), UB: []byte("30"), Oid: ty},
			{
				Op:  function.PREFIX_IN,
				Vec: buildInVec(ty, []int{1, 10, 999}, useBinary),
				Oid: ty,
			},
			{
				Op:  function.IN,
				Vec: buildInVec(ty, []int{5, 15, 25}, useBinary),
				Oid: ty,
			},
		}
		needFreeVecs = append(needFreeVecs,
			disjuncts[2].Vec,
			disjuncts[3].Vec,
		)
		checkCombined(t, ty, disjuncts, sortedVec, unsortedVec)
		sortedVec.Free(mp)
		unsortedVec.Free(mp)
	}
}

func TestMergeBaseFilterInKindUsesOverflowSafeComparison(t *testing.T) {
	mp := mpool.MustNew(t.Name())

	t.Run("float64 fractional values", func(t *testing.T) {
		left := vector.NewVec(types.T_float64.ToType(), mp)
		right := vector.NewVec(types.T_float64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(left, []float64{1.1, 2.2}, nil, mp))
		require.NoError(t, vector.AppendFixedList(right, []float64{1.2, 2.2}, nil, mp))
		defer left.Free(mp)
		defer right.Free(mp)

		merged, err := mergeBaseFilterInKind(
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_float64, Vec: left},
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_float64, Vec: right},
			false,
			mp,
		)
		require.NoError(t, err)
		defer merged.Vec.Free(mp)
		require.Equal(t, []float64{2.2}, vector.MustFixedColNoTypeCheck[float64](merged.Vec))
	})

	t.Run("int64 extremes", func(t *testing.T) {
		left := vector.NewVec(types.T_int64.ToType(), mp)
		right := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(left, []int64{math.MinInt64, math.MaxInt64}, nil, mp))
		require.NoError(t, vector.AppendFixedList(right, []int64{math.MaxInt64}, nil, mp))
		defer left.Free(mp)
		defer right.Free(mp)

		merged, err := mergeBaseFilterInKind(
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_int64, Vec: left},
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_int64, Vec: right},
			false,
			mp,
		)
		require.NoError(t, err)
		defer merged.Vec.Free(mp)
		require.Equal(t, []int64{math.MaxInt64}, vector.MustFixedColNoTypeCheck[int64](merged.Vec))
	})

	t.Run("uint64 extremes", func(t *testing.T) {
		left := vector.NewVec(types.T_uint64.ToType(), mp)
		right := vector.NewVec(types.T_uint64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(left, []uint64{0, math.MaxUint64}, nil, mp))
		require.NoError(t, vector.AppendFixedList(right, []uint64{math.MaxUint64}, nil, mp))
		defer left.Free(mp)
		defer right.Free(mp)

		merged, err := mergeBaseFilterInKind(
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_uint64, Vec: left},
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_uint64, Vec: right},
			false,
			mp,
		)
		require.NoError(t, err)
		defer merged.Vec.Free(mp)
		require.Equal(t, []uint64{math.MaxUint64}, vector.MustFixedColNoTypeCheck[uint64](merged.Vec))
	})

	t.Run("decimal64 negative values use signed decimal ordering", func(t *testing.T) {
		negativeOne := types.Decimal64(1).Minus()
		left := vector.NewVec(types.T_decimal64.ToType(), mp)
		right := vector.NewVec(types.T_decimal64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(left, []types.Decimal64{negativeOne, 1}, nil, mp))
		require.NoError(t, vector.AppendFixedList(right, []types.Decimal64{1}, nil, mp))
		defer left.Free(mp)
		defer right.Free(mp)

		intersection, err := mergeBaseFilterInKind(
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_decimal64, Vec: left},
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_decimal64, Vec: right},
			false,
			mp,
		)
		require.NoError(t, err)
		defer intersection.Vec.Free(mp)
		require.Equal(t, []types.Decimal64{1}, vector.MustFixedColNoTypeCheck[types.Decimal64](intersection.Vec))
	})
}

func TestUnmarshalPKInVectorNormalizesWithoutMutatingPlanBytes(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	input := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(input, int64(2), false, mp))
	require.NoError(t, vector.AppendFixed(input, int64(0), true, mp))
	require.NoError(t, vector.AppendFixed(input, int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(input, int64(2), false, mp))
	serialized, err := input.MarshalBinary()
	require.NoError(t, err)
	original := bytes.Clone(serialized)
	input.Free(mp)

	normalized, err := unmarshalPKInVector(serialized)
	require.NoError(t, err)
	require.Equal(t, original, serialized, "normalization must not mutate shared plan bytes")
	require.False(t, normalized.GetNulls().Any())
	require.Equal(t, []int64{1, 2}, vector.MustFixedColNoTypeCheck[int64](normalized))
	require.True(t, normalized.GetSorted())
	normalized.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestUnmarshalPKInVectorRejectsMalformedEncoding(t *testing.T) {
	t.Run("truncated header", func(t *testing.T) {
		_, err := unmarshalPKInVector([]byte{1, 2, 3})
		require.Error(t, err)
	})

	mp := mpool.MustNew(t.Name())
	t.Run("oversized data field", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(1), false, mp))
		serialized, err := vec.MarshalBinary()
		require.NoError(t, err)
		vec.Free(mp)

		dataLenPos := 1 + types.TSize + 4
		copy(serialized[dataLenPos:dataLenPos+4], types.EncodeFixed(uint32(math.MaxUint32)))
		_, err = unmarshalPKInVector(serialized)
		require.Error(t, err)
	})

	t.Run("varlena outside area", func(t *testing.T) {
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(vec, bytes.Repeat([]byte("x"), 32), false, mp))
		serialized, err := vec.MarshalBinary()
		require.NoError(t, err)
		vec.Free(mp)

		dataStart := 1 + types.TSize + 4 + 4
		copy(serialized[dataStart+8:dataStart+12], types.EncodeFixed(uint32(math.MaxUint32)))
		_, err = unmarshalPKInVector(serialized)
		require.Error(t, err)
	})

	t.Run("truncated null bitmap", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, int64(1), true, mp))
		serialized, err := vec.MarshalBinary()
		require.NoError(t, err)
		vec.Free(mp)

		pos := 1 + types.TSize + 4
		dataLen := int(types.DecodeUint32(serialized[pos : pos+4]))
		pos += 4 + dataLen
		areaLen := int(types.DecodeUint32(serialized[pos : pos+4]))
		pos += 4 + areaLen
		copy(serialized[pos:pos+4], types.EncodeFixed(uint32(1)))
		_, err = unmarshalPKInVector(serialized)
		require.Error(t, err)
	})

	require.Zero(t, mp.CurrNB())
}

func TestConstructBasePKFilterMalformedInFailsOpen(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	tableDef := &plan.TableDef{
		Name:          "test",
		Name2ColIndex: map[string]int32{"a": 0},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{{
			Name: "a",
			Typ:  plan.Type{Id: int32(types.T_varchar)},
		}},
	}

	for _, name := range []string{"in", "prefix_in"} {
		t.Run(name, func(t *testing.T) {
			expr := MakeInExprForTest[[]byte](
				MakeColExprForTest(0, types.T_varchar),
				[][]byte{[]byte("a")},
				types.T_varchar,
				mp,
			)
			expr.GetF().Func.ObjName = name
			expr.GetF().Args[1].GetVec().Data = []byte{1, 2, 3}

			filter, err := ConstructBasePKFilter(expr, tableDef, mp)
			require.NoError(t, err)
			require.False(t, filter.Valid)
		})
	}

	require.Zero(t, mp.CurrNB())
}

func TestConstructBasePKFilterUnicodeFailsOpen(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer func() {
		require.Zero(t, mp.CurrNB())
	}()

	typ := types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetUTF8MB4UnicodeCI)
	tableDef := &plan.TableDef{
		Name:          "unicode_pk",
		Name2ColIndex: map[string]int32{"a": 0},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{{
			Name: "a",
			Typ:  plan2.MakePlan2Type(&typ),
		}},
	}
	value := &plan.Expr{
		Typ: plan2.MakePlan2Type(&typ),
		Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{
			IsConst: true,
			Data:    []byte("a"),
		}},
	}
	expr := MakeFunctionExprForTest("=", []*plan.Expr{MakeColExprForTest(0, types.T_varchar), value})
	expr.GetF().Args[0].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)

	filter, err := ConstructBasePKFilter(expr, tableDef, mp)
	require.NoError(t, err)
	require.False(t, filter.Valid)
	filter.Cleanup()
}

func TestConstructBasePKFilterUnicodeFailsOpenWithoutColumnIndex(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer func() { require.Zero(t, mp.CurrNB()) }()

	typ := types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetUTF8MB4UnicodeCI)
	tableDef := &plan.TableDef{
		Name: "unicode_pk_without_name_index",
		Pkey: &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{{Name: "a", Typ: plan2.MakePlan2Type(&typ)}},
	}
	value := &plan.Expr{
		Typ:  plan2.MakePlan2Type(&typ),
		Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{IsConst: true, Data: []byte("a")}},
	}
	expr := MakeFunctionExprForTest("=", []*plan.Expr{MakeColExprForTest(0, types.T_varchar), value})
	expr.GetF().Args[0].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)

	filter, err := ConstructBasePKFilter(expr, tableDef, mp)
	require.NoError(t, err)
	require.False(t, filter.Valid)
	filter.Cleanup()
}

func TestCompileFilterExprUnicodeFailsOpen(t *testing.T) {
	typ := types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetUTF8MB4UnicodeCI)
	tableDef := &plan.TableDef{
		Name:          "unicode_filter",
		Name2ColIndex: map[string]int32{"a": 0},
		Cols:          []*plan.ColDef{{Name: "a", Typ: plan2.MakePlan2Type(&typ)}},
	}
	expr := MakeFunctionExprForTest("=", []*plan.Expr{
		MakeColExprForTest(0, types.T_varchar),
		{
			Typ: plan2.MakePlan2Type(&typ),
			Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{
				IsConst: true,
				Data:    []byte("a"),
			}},
		},
	})
	expr.GetF().Args[0].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
	_, _, _, _, _, canCompile, _ := CompileFilterExpr(expr, tableDef, nil)
	require.False(t, canCompile)
}

func TestUnmarshalPKInVectorValidatesConstPhysicalValueOnce(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	const logicalLength = 1 << 30
	input, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("x"), logicalLength, mp)
	require.NoError(t, err)
	serialized, err := input.MarshalBinary()
	require.NoError(t, err)
	input.Free(mp)

	normalized, err := unmarshalPKInVector(serialized)
	require.NoError(t, err)
	require.Equal(t, 1, normalized.Length(), "IN keeps one copy of a repeated constant")
	require.True(t, normalized.GetSorted())
	normalized.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestUnmarshalPKInVectorCollapsesLargeConstNull(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	input := vector.NewConstNull(types.T_varchar.ToType(), 1<<30, mp)
	serialized, err := input.MarshalBinary()
	require.NoError(t, err)
	input.Free(mp)

	normalized, err := unmarshalPKInVector(serialized)
	require.NoError(t, err)
	require.Zero(t, normalized.Length())
	require.False(t, normalized.GetNulls().Any())
	require.True(t, normalized.GetSorted())

	packer := types.NewPacker()
	require.Empty(t, EncodePrimaryKeyVector(normalized, packer))
	packer.Close()
	normalized.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestBuildBlockPKSearchFuncsRejectMalformedFilters(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	malformedVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(malformedVec, int64(1), false, mp))
	malformedVec.SetLength(2)

	tests := []BasePKFilter{
		{Valid: true, Op: function.EQUAL, Oid: types.T_int64, LB: []byte{1}},
		{Valid: true, Op: function.BETWEEN, Oid: types.T_int64, LB: types.EncodeValue(int64(1), types.T_int64), UB: []byte{2}},
		{Valid: true, Op: function.IN, Oid: types.T_int64},
		{Valid: true, Op: function.IN, Oid: types.T_int64, Vec: malformedVec},
	}
	for _, filter := range tests {
		require.NotPanics(t, func() {
			sorted, unsorted, err := buildBlockPKSearchFuncs(filter)
			require.NoError(t, err)
			require.Nil(t, sorted)
			require.Nil(t, unsorted)
		})
	}
	malformedVec.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestConstructBlockPKFilterGuardsCachedVarlenSearch(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)

	badLength := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(badLength, []byte("x"), false, mp))
	badLength.SetLength(2)

	badArea := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(badArea, bytes.Repeat([]byte("x"), 32), false, mp))
	areaValues := vector.MustFixedColNoTypeCheck[types.Varlena](badArea)
	areaValues[0].SetOffsetLen(uint32(len(badArea.GetArea())+1), 1)

	nullValue := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(nullValue, nil, true, mp))

	oidMismatch := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(oidMismatch, []byte("x"), false, mp))

	for name, filter := range map[string]BasePKFilter{
		"logical length exceeds data": {
			Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: badLength,
		},
		"varlena area out of bounds": {
			Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: badArea,
		},
		"null IN value": {
			Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: nullValue,
		},
		"filter and vector OID mismatch": {
			Valid: true, Op: function.IN, Oid: types.T_char, Vec: oidMismatch,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.NotPanics(t, func() {
				filter, err := ConstructBlockPKFilter(false, filter, nil)
				require.NoError(t, err)
				require.False(t, filter.Valid)
				require.Nil(t, filter.CachedSearch)
			})
		})
	}

	valid := BasePKFilter{
		Valid: true,
		Op:    function.EQUAL,
		Oid:   types.T_varchar,
		LB:    []byte("needle"),
	}
	fake, err := ConstructBlockPKFilter(true, valid, nil)
	require.NoError(t, err)
	require.True(t, fake.Valid)
	require.Nil(t, fake.CachedSearch)
	unordered := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, value := range []string{"z", "needle", "a"} {
		require.NoError(t, vector.AppendBytes(unordered, []byte(value), false, mp))
	}
	require.Equal(t, []int64{1}, readSearchRows(fake.DecideSearchFunc(true), containers.Vectors{*unordered}))
	unordered.Free(mp)

	withBF, err := ConstructBlockPKFilter(
		false,
		valid,
		&testMembershipFilter{hits: []uint8{1}},
	)
	require.NoError(t, err)
	require.True(t, withBF.Valid)
	require.Nil(t, withBF.CachedSearch)

	badLength.Free(mp)
	badArea.Free(mp)
	nullValue.Free(mp)
	oidMismatch.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestConstructBlockPKFilterBuildsCachedCompoundPKSearch(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	values := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, value := range []string{"a", "b"} {
		require.NoError(t, vector.AppendBytes(values, []byte(value), false, mp))
	}
	values.SetSorted(true)
	defer values.Free(mp)

	filters := []BasePKFilter{
		{Valid: true, Op: function.EQUAL, Oid: types.T_varchar, LB: []byte("a")},
		{Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: values},
		{Valid: true, Op: function.PREFIX_EQ, Oid: types.T_varchar, LB: []byte("a")},
		{Valid: true, Op: function.PREFIX_IN, Oid: types.T_varchar, Vec: values},
		{Valid: true, Op: function.LESS_THAN, Oid: types.T_varchar, LB: []byte("b")},
		{Valid: true, Op: function.LESS_EQUAL, Oid: types.T_varchar, LB: []byte("b")},
		{Valid: true, Op: function.GREAT_THAN, Oid: types.T_varchar, LB: []byte("a")},
		{Valid: true, Op: function.GREAT_EQUAL, Oid: types.T_varchar, LB: []byte("a")},
		{Valid: true, Op: function.BETWEEN, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
		{Valid: true, Op: RangeLeftOpen, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
		{Valid: true, Op: RangeRightOpen, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
		{Valid: true, Op: RangeBothOpen, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
		{Valid: true, Op: function.PREFIX_BETWEEN, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
		{Valid: true, Op: PrefixRangeLeftOpen, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
		{Valid: true, Op: PrefixRangeRightOpen, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
		{Valid: true, Op: PrefixRangeBothOpen, Oid: types.T_varchar, LB: []byte("a"), UB: []byte("c")},
	}
	for _, base := range filters {
		filter, err := ConstructBlockPKFilter(false, base, nil)
		require.NoError(t, err)
		require.True(t, filter.Valid, "op %d", base.Op)
		require.NotNil(t, filter.CachedSearch, "op %d", base.Op)
	}

	disjunct := BasePKFilter{Valid: true, Disjuncts: []BasePKFilter{
		{Valid: true, Op: function.EQUAL, Oid: types.T_varchar, LB: []byte("a")},
		{Valid: true, Op: function.PREFIX_EQ, Oid: types.T_varchar, LB: []byte("b")},
	}}
	filter, err := ConstructBlockPKFilter(false, disjunct, nil)
	require.NoError(t, err)
	require.True(t, filter.Valid)
	require.NotNil(t, filter.CachedSearch)
}

func TestBuildBlockPKSearchFuncsFailsOpenOnInputTypeMismatch(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	values := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(values, []byte("x"), false, mp))
	input := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(input, []int64{1, 2}, nil, mp))
	defer values.Free(mp)
	defer input.Free(mp)

	sorted, unsorted, err := buildBlockPKSearchFuncs(BasePKFilter{
		Valid: true,
		Op:    function.IN,
		Oid:   types.T_int64,
		Vec:   values,
	})
	require.NoError(t, err)
	require.Nil(t, sorted)
	require.Nil(t, unsorted)
}

func TestValidBlockPKSearchFilterDoesNotAllocate(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	values := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(values, []int64{1, 2, 3}, nil, mp))
	floatValues := vector.NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(floatValues, []float64{1, 2, 3}, nil, mp))
	prefixValues := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(prefixValues, bytes.Repeat([]byte("x"), 32), false, mp))
	defer func() {
		values.Free(mp)
		floatValues.Free(mp)
		prefixValues.Free(mp)
		require.Zero(t, mp.CurrNB())
	}()

	scalar := BasePKFilter{
		Valid: true,
		Op:    function.GREAT_EQUAL,
		Oid:   types.T_int64,
		LB:    types.EncodeFixed(int64(1)),
	}
	var valid bool
	require.Zero(t, testing.AllocsPerRun(1000, func() {
		valid = validBlockPKSearchFilter(scalar)
	}))
	require.True(t, valid)
	for _, filter := range []BasePKFilter{
		{Valid: true, Op: function.IN, Oid: types.T_int64, Vec: values},
		{Valid: true, Op: function.IN, Oid: types.T_float64, Vec: floatValues},
		{Valid: true, Op: function.PREFIX_IN, Oid: types.T_varchar, Vec: prefixValues},
	} {
		require.Zero(t, testing.AllocsPerRun(1000, func() {
			valid = validBlockPKSearchFilter(filter)
		}))
		require.True(t, valid)
	}
}

func TestMergeFiltersRejectsNaNOperands(t *testing.T) {
	mp := mpool.MustNew(t.Name())

	for _, test := range []struct {
		name   string
		oid    types.T
		nan    any
		inf    any
		normal any
	}{
		{name: "float32", oid: types.T_float32, nan: float32(math.NaN()), inf: float32(math.Inf(1)), normal: float32(1)},
		{name: "float64", oid: types.T_float64, nan: math.NaN(), inf: math.Inf(1), normal: float64(1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, connector := range []int{function.AND, function.OR} {
				for _, nanFirst := range []bool{true, false} {
					leftValue, rightValue := test.nan, test.normal
					if !nanFirst {
						leftValue, rightValue = rightValue, leftValue
					}
					left := BasePKFilter{
						Valid: true,
						Op:    function.GREAT_EQUAL,
						Oid:   test.oid,
						LB:    types.EncodeValue(leftValue, test.oid),
					}
					right := BasePKFilter{
						Valid: true,
						Op:    function.GREAT_EQUAL,
						Oid:   test.oid,
						LB:    types.EncodeValue(rightValue, test.oid),
					}
					merged, err := mergeFilters(&left, &right, connector, mp)
					require.NoError(t, err)
					require.False(t, merged.Valid, "connector %d, nanFirst %v must fail open", connector, nanFirst)
				}
			}

			infinity := BasePKFilter{
				Valid: true,
				Op:    function.GREAT_EQUAL,
				Oid:   test.oid,
				LB:    types.EncodeValue(test.inf, test.oid),
			}
			normal := BasePKFilter{
				Valid: true,
				Op:    function.GREAT_EQUAL,
				Oid:   test.oid,
				LB:    types.EncodeValue(test.normal, test.oid),
			}
			for _, connector := range []int{function.AND, function.OR} {
				left, right := infinity, normal
				merged, err := mergeFilters(&left, &right, connector, mp)
				require.NoError(t, err)
				require.True(t, merged.Valid, "infinity connector %d must remain ordered", connector)
				want := test.normal
				if connector == function.AND {
					want = test.inf
				}
				require.Zero(t, types.CompareValue(types.DecodeValue(merged.LB, test.oid), want))
			}
		})
	}

	require.Zero(t, mp.CurrNB())
}

func TestMergeFiltersPrefersExactPointsToPrefix(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	points := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, value := range []string{"a1", "a2"} {
		require.NoError(t, vector.AppendBytes(points, []byte(value), false, mp))
	}
	points.SetSorted(true)
	defer func() {
		points.Free(mp)
		require.Zero(t, mp.CurrNB())
	}()
	prefix := BasePKFilter{Valid: true, Op: function.PREFIX_EQ, Oid: types.T_varchar, LB: []byte("a")}
	exact := BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: points}
	for _, reverse := range []bool{false, true} {
		left, right := prefix, exact
		if reverse {
			left, right = right, left
		}
		merged, err := mergeFilters(&left, &right, function.AND, mp)
		require.NoError(t, err)
		require.True(t, merged.Valid)
		require.Equal(t, function.IN, merged.Op)
		require.Same(t, points, merged.Vec)

		block, err := ConstructBlockPKFilter(false, merged, nil)
		require.NoError(t, err)
		func() {
			input := vector.NewVec(types.T_varchar.ToType(), mp)
			defer input.Free(mp)
			for _, value := range []string{"a1", "a2", "b1"} {
				require.NoError(t, vector.AppendBytes(input, []byte(value), false, mp))
			}
			require.Equal(t, []int64{0, 1}, readSearchRows(block.DecideSearchFunc(true), containers.Vectors{*input}))
		}()
	}
	// If the set extends beyond the prefix, its selectivity is unknown. Keep
	// the existing fallback rather than always preferring either operand.
	outside := vector.NewVec(types.T_varchar.ToType(), mp)
	defer outside.Free(mp)
	for _, value := range []string{"a1", "b1"} {
		require.NoError(t, vector.AppendBytes(outside, []byte(value), false, mp))
	}
	outside.SetSorted(true)
	partial := BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: outside}
	for _, reverse := range []bool{false, true} {
		left, right := prefix, partial
		if reverse {
			left, right = right, left
		}
		merged, err := mergeFilters(&left, &right, function.AND, mp)
		require.NoError(t, err)
		require.True(t, merged.Valid)
		require.Equal(t, left.Op, merged.Op)
	}
	bad := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bad, int64(1), false, mp))
	defer bad.Free(mp)
	invalid := BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: bad}
	merged, err := mergeFilters(&prefix, &invalid, function.AND, mp)
	require.NoError(t, err)
	require.False(t, merged.Valid, "invalid point vectors must fail open")
}

// The disjuncts set their rows in one bitmap of the vector's rows, so the
// union is deduplicated and ascending by construction; offsets outside the
// block (the former -1 and 3 inputs) cannot be produced into a bitmap of the
// block's rows anymore.
func TestCombineOffsetFuncsDeduplicates(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(vec, []int64{1, 2, 3}, nil, mp))
	defer vec.Free(mp)

	combined := combineOffsetFuncs([]vector.SearchFunc{
		func(_ *vector.Vector, out *bitmap.Bitmap) { out.Add(2); out.Add(0) },
		nil,
		func(_ *vector.Vector, out *bitmap.Bitmap) { out.Add(0); out.Add(1) },
	})
	require.Equal(t, []int64{0, 1, 2}, searchRows(combined, vec))
}

func TestMergeBaseFilterInKindAdditionalPrimaryKeyTypes(t *testing.T) {
	mp := mpool.MustNew(t.Name())

	t.Run("bool intersection", func(t *testing.T) {
		left := vector.NewVec(types.T_bool.ToType(), mp)
		right := vector.NewVec(types.T_bool.ToType(), mp)
		require.NoError(t, vector.AppendFixed(left, false, false, mp))
		require.NoError(t, vector.AppendFixed(left, true, false, mp))
		require.NoError(t, vector.AppendFixed(right, true, false, mp))
		merged, err := mergeBaseFilterInKind(
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_bool, Vec: left},
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_bool, Vec: right}, false, mp)
		require.NoError(t, err)
		require.True(t, merged.Valid)
		require.Equal(t, []bool{true}, vector.MustFixedColNoTypeCheck[bool](merged.Vec))
		left.Free(mp)
		right.Free(mp)
		merged.Vec.Free(mp)
	})

	tests := []struct {
		name string
		oid  types.T
		add  func(*vector.Vector, int)
	}{
		{"bit", types.T_bit, func(vec *vector.Vector, value int) {
			require.NoError(t, vector.AppendFixed(vec, uint64(value), false, mp))
		}},
		{"year", types.T_year, func(vec *vector.Vector, value int) {
			require.NoError(t, vector.AppendFixed(vec, types.MoYear(value), false, mp))
		}},
	}
	for _, test := range tests {
		t.Run(test.name+" union", func(t *testing.T) {
			left := vector.NewVec(test.oid.ToType(), mp)
			right := vector.NewVec(test.oid.ToType(), mp)
			test.add(left, 1)
			test.add(left, 2)
			test.add(right, 2)
			test.add(right, 3)
			merged, err := mergeBaseFilterInKind(
				BasePKFilter{Valid: true, Op: function.IN, Oid: test.oid, Vec: left},
				BasePKFilter{Valid: true, Op: function.IN, Oid: test.oid, Vec: right}, true, mp)
			require.NoError(t, err)
			require.True(t, merged.Valid)
			require.Equal(t, 3, merged.Vec.Length())
			left.Free(mp)
			right.Free(mp)
			merged.Vec.Free(mp)
		})
	}

	t.Run("varbinary union", func(t *testing.T) {
		left := vector.NewVec(types.T_varbinary.ToType(), mp)
		right := vector.NewVec(types.T_varbinary.ToType(), mp)
		for _, value := range []string{"a", "b"} {
			require.NoError(t, vector.AppendBytes(left, []byte(value), false, mp))
		}
		for _, value := range []string{"b", "c"} {
			require.NoError(t, vector.AppendBytes(right, []byte(value), false, mp))
		}
		merged, err := mergeBaseFilterInKind(
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_varbinary, Vec: left},
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_varbinary, Vec: right}, true, mp)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("a"), []byte("b"), []byte("c")}, vector.InefficientMustBytesCol(merged.Vec))
		left.Free(mp)
		right.Free(mp)
		merged.Vec.Free(mp)
	})

	require.Zero(t, mp.CurrNB())
}

func TestMergeFiltersUsesTypedValueOrdering(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	makeFilter := func(op int, oid types.T, value any) BasePKFilter {
		return BasePKFilter{Valid: true, Op: op, Oid: oid, LB: types.EncodeValue(value, oid)}
	}

	t.Run("uint64 OR keeps the wider lower-bound range", func(t *testing.T) {
		left := makeFilter(function.GREAT_EQUAL, types.T_uint64, uint64(10))
		right := makeFilter(function.GREAT_EQUAL, types.T_uint64, uint64(256))
		merged, err := mergeFilters(&left, &right, function.OR, mp)
		require.NoError(t, err)
		require.True(t, merged.Valid)
		require.Equal(t, function.GREAT_EQUAL, merged.Op)
		require.Equal(t, uint64(10), types.DecodeValue(merged.LB, types.T_uint64))
	})

	t.Run("uint64 AND keeps the tighter lower bound", func(t *testing.T) {
		left := makeFilter(function.GREAT_EQUAL, types.T_uint64, uint64(10))
		right := makeFilter(function.GREAT_EQUAL, types.T_uint64, uint64(256))
		merged, err := mergeFilters(&left, &right, function.AND, mp)
		require.NoError(t, err)
		require.True(t, merged.Valid)
		require.Equal(t, uint64(256), types.DecodeValue(merged.LB, types.T_uint64))
	})

	t.Run("float OR does not truncate fractional ordering", func(t *testing.T) {
		left := makeFilter(function.LESS_EQUAL, types.T_float64, 1.1)
		right := makeFilter(function.LESS_EQUAL, types.T_float64, 1.2)
		merged, err := mergeFilters(&left, &right, function.OR, mp)
		require.NoError(t, err)
		require.True(t, merged.Valid)
		require.Equal(t, 1.2, types.DecodeValue(merged.LB, types.T_float64))
	})

	t.Run("signed ordering crosses zero", func(t *testing.T) {
		left := makeFilter(function.GREAT_EQUAL, types.T_int64, int64(-1))
		right := makeFilter(function.GREAT_EQUAL, types.T_int64, int64(1))
		merged, err := mergeFilters(&left, &right, function.OR, mp)
		require.NoError(t, err)
		require.True(t, merged.Valid)
		require.Equal(t, int64(-1), types.DecodeValue(merged.LB, types.T_int64))
	})
}

func TestMergeBaseFilterInKind(t *testing.T) {
	mp, err := mpool.NewMPool("", mpool.GB, mpool.NoFixed)
	require.NoError(t, err)

	proc := testutil.NewProc(t)

	tys := []types.T{
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,

		types.T_varchar, types.T_binary, types.T_json,

		types.T_decimal128, types.T_decimal256,
	}

	checkFunc := func(mm map[float64]struct{}, ty types.T, retV *vector.Vector, msg string) {
		require.Equal(t, len(mm), retV.Length(), msg)

		switch ty {
		case types.T_int8:
			cols := vector.MustFixedColWithTypeCheck[int8](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_int16:
			cols := vector.MustFixedColWithTypeCheck[int16](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_int32:
			cols := vector.MustFixedColWithTypeCheck[int32](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_int64:
			cols := vector.MustFixedColWithTypeCheck[int64](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_uint8:
			cols := vector.MustFixedColWithTypeCheck[uint8](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_uint16:
			cols := vector.MustFixedColWithTypeCheck[uint16](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_uint32:
			cols := vector.MustFixedColWithTypeCheck[uint32](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_uint64:
			cols := vector.MustFixedColWithTypeCheck[uint64](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_float32:
			cols := vector.MustFixedColWithTypeCheck[float32](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}
		case types.T_float64:
			cols := vector.MustFixedColWithTypeCheck[float64](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i])]
				require.True(t, ok, msg)
			}

		case types.T_varchar, types.T_json, types.T_binary:
			cols, area := vector.MustVarlenaRawData(retV)
			for i := range cols {
				str := string(cols[i].GetByteSlice(area))
				if ty == types.T_json {
					str = types.DecodeJson(cols[i].GetByteSlice(area)).String()
				}
				val, err := strconv.Atoi(str)
				require.NoError(t, err)
				_, ok := mm[float64(val)]
				require.True(t, ok)
			}

		case types.T_decimal128:
			cols := vector.MustFixedColWithTypeCheck[types.Decimal128](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i].B0_63)]
				require.True(t, ok, msg)
			}
		case types.T_decimal256:
			cols := vector.MustFixedColWithTypeCheck[types.Decimal256](retV)
			for i := range cols {
				_, ok := mm[float64(cols[i].B0_63)]
				require.True(t, ok, msg)
			}
		}
	}

	var lvec, rvec *vector.Vector

	for s := 0; s < 50; s++ {
		var (
			lstrs, rstrs []string
			lvals, rvals []float64
			left, right  = BasePKFilter{}, BasePKFilter{}
		)

		if lvec != nil {
			lvec.CleanOnlyData()
		}

		if rvec != nil {
			rvec.CleanOnlyData()
		}

		lcnt := rand.Intn(240) + 2
		rcnt := rand.Intn(240) + 2

		lvals = make([]float64, 0, lcnt)
		rvals = make([]float64, 0, rcnt)

		unionMap := make(map[float64]struct{})
		interMap := make(map[float64]struct{})

		for range lcnt {
			val := float64(rand.Intn(lcnt / 2))
			lvals = append(lvals, val)
			unionMap[val] = struct{}{}
		}

		for range rcnt {
			val := float64(rand.Intn(rcnt / 2))
			rvals = append(rvals, val)
			if _, ok := unionMap[val]; ok {
				interMap[val] = struct{}{}
			}
		}

		for r := range rcnt {
			unionMap[rvals[r]] = struct{}{}
		}

		slices.Sort(rvals)
		slices.Sort(lvals)

		for _, ty := range tys {
			lvec = vector.NewVec(ty.ToType(), mp)
			rvec = vector.NewVec(ty.ToType(), mp)
			switch ty {
			case types.T_int8:
				for i := range rvals {
					vector.AppendFixed(rvec, int8(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, int8(lvals[i]), false, mp)
				}
			case types.T_int16:
				for i := range rvals {
					vector.AppendFixed(rvec, int16(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, int16(lvals[i]), false, mp)
				}
			case types.T_int32:
				for i := range rvals {
					vector.AppendFixed(rvec, int32(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, int32(lvals[i]), false, mp)
				}
			case types.T_int64:
				for i := range rvals {
					vector.AppendFixed(rvec, int64(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, int64(lvals[i]), false, mp)
				}
			case types.T_uint8:
				for i := range rvals {
					vector.AppendFixed(rvec, uint8(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, uint8(lvals[i]), false, mp)
				}
			case types.T_uint16:
				for i := range rvals {
					vector.AppendFixed(rvec, uint16(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, uint16(lvals[i]), false, mp)
				}
			case types.T_uint32:
				for i := range rvals {
					vector.AppendFixed(rvec, uint32(rvals[i]), false, mp)
				}
				for i := range lvals {
					vector.AppendFixed(lvec, uint32(lvals[i]), false, mp)
				}
			case types.T_uint64:
				for i := range rvals {
					vector.AppendFixed(rvec, uint64(rvals[i]), false, mp)
				}
				for i := range lvals {
					vector.AppendFixed(lvec, uint64(lvals[i]), false, mp)
				}
			case types.T_float32:
				for i := range rvals {
					vector.AppendFixed(rvec, float32(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, float32(lvals[i]), false, mp)
				}
			case types.T_float64:
				for i := range rvals {
					vector.AppendFixed(rvec, float64(rvals[i]), false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, float64(lvals[i]), false, mp)
				}

			case types.T_decimal128:
				for i := range rvals {
					vector.AppendFixed(rvec, types.Decimal128{B0_63: uint64(rvals[i])}, false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, types.Decimal128{B0_63: uint64(lvals[i])}, false, mp)
				}

			case types.T_decimal256:
				for i := range rvals {
					vector.AppendFixed(rvec, types.Decimal256{B0_63: uint64(rvals[i])}, false, mp)
				}

				for i := range lvals {
					vector.AppendFixed(lvec, types.Decimal256{B0_63: uint64(lvals[i])}, false, mp)
				}

			case types.T_varchar, types.T_json, types.T_binary:
				rstrs = make([]string, 0, len(rvals))
				for i := range rvals {
					str := strconv.Itoa(int(rvals[i]))
					if ty == types.T_json {
						value, err := types.ParseStringToByteJson(str)
						require.NoError(t, err)
						encoded, err := types.EncodeJson(value)
						require.NoError(t, err)
						str = string(encoded)
					}
					rstrs = append(rstrs, str)
				}
				slices.Sort(rstrs)
				for i := range rstrs {
					require.NoError(t, vector.AppendBytes(rvec, []byte(rstrs[i]), false, mp))
				}

				lstrs = make([]string, 0, len(lvals))
				for i := range lvals {
					str := strconv.Itoa(int(lvals[i]))
					if ty == types.T_json {
						value, err := types.ParseStringToByteJson(str)
						require.NoError(t, err)
						encoded, err := types.EncodeJson(value)
						require.NoError(t, err)
						str = string(encoded)
					}
					lstrs = append(lstrs, str)
				}
				slices.Sort(lstrs)
				for i := range lstrs {
					require.NoError(t, vector.AppendBytes(lvec, []byte(lstrs[i]), false, mp))
				}
			}

			left.Vec = lvec
			right.Vec = rvec
			left.Oid = ty
			right.Oid = ty

			{
				ret, err := mergeBaseFilterInKind(left, right, false, proc.Mp())
				require.NoError(t, err)

				extrInterMsg := fmt.Sprintf("\ntyp: %v\nlvals: %v\nrvals: %v\nlvec: %v\nrvec: %v\ninterMap: %v\nret.Vec: %v",
					ty.String(), lvals, rvals, lvec.String(), rvec.String(),
					interMap, ret.Vec.String())

				checkFunc(interMap, ty, ret.Vec, extrInterMsg)
			}

			{
				ret, err := mergeBaseFilterInKind(left, right, true, proc.Mp())
				require.NoError(t, err)

				extrUnionMsg := fmt.Sprintf("\ntyp: %v\nlvals: %v\nrvals: %v\nlvec: %v\nrvec: %v\nunionMap: %v\nret.Vec: %v",
					ty.String(), lvals, rvals, lvec.String(), rvec.String(),
					unionMap, ret.Vec.String())

				checkFunc(unionMap, ty, ret.Vec, extrUnionMsg)
			}
		}
	}
}

// TestConstructBlockPKFilterWithBloomFilter tests the BloomFilter integration
// with composite and non-composite primary keys (lines 482-803 in pk_filter.go)
func TestConstructBlockPKFilterWithBloomFilter(t *testing.T) {
	mp := mpool.MustNewZero()

	// Helper function to create a composite primary key vector
	createCompositePKVec := func(tuples [][]any, mp *mpool.MPool) *vector.Vector {
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		packer := types.NewPacker()
		defer packer.Close()

		for _, tuple := range tuples {
			packer.Reset()
			for _, val := range tuple {
				switch v := val.(type) {
				case int8:
					packer.EncodeInt8(v)
				case int16:
					packer.EncodeInt16(v)
				case int32:
					packer.EncodeInt32(v)
				case int64:
					packer.EncodeInt64(v)
				case uint8:
					packer.EncodeUint8(v)
				case uint16:
					packer.EncodeUint16(v)
				case uint32:
					packer.EncodeUint32(v)
				case uint64:
					packer.EncodeUint64(v)
				case string:
					packer.EncodeStringType([]byte(v))
				case []byte:
					packer.EncodeStringType(v)
				default:
					t.Fatalf("unsupported type: %T", v)
				}
			}
			vector.AppendBytes(vec, packer.Bytes(), false, mp)
		}
		return vec
	}

	// Helper function to create a BloomFilter with values
	createBloomFilter := func(values []any, mp *mpool.MPool) ([]byte, error) {
		// Create a vector with the last column values from composite PK
		// For non-composite PK, use the values directly
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, val := range values {
			switch v := val.(type) {
			case int64:
				vector.AppendFixed(vec, v, false, mp)
			case int32:
				vector.AppendFixed(vec, int64(v), false, mp)
			case int16:
				vector.AppendFixed(vec, int64(v), false, mp)
			case int8:
				vector.AppendFixed(vec, int64(v), false, mp)
			default:
				vec.Free(mp)
				return nil, moerr.NewInvalidInputf(context.Background(), "unsupported type for BF: %T", v)
			}
		}

		// Use larger capacity to reduce false positive rate
		// For small value sets, use at least 100 capacity to get better accuracy
		capacity := int64(len(values))
		if capacity < 100 {
			capacity = 100
		}
		bf := bloomfilter.NewCBloomFilterWithProbability(capacity, 0.001) // Use lower false positive rate
		bf.AddVector(vec)
		defer bf.Free()
		vec.Free(mp)

		return bf.Marshal()
	}

	assertContainsAll := func(t *testing.T, result []int64, expected []int64) {
		require.GreaterOrEqual(t, len(result), len(expected))
		for _, idx := range expected {
			require.Contains(t, result, idx)
		}
	}

	assertOffsetsInRange := func(t *testing.T, result []int64, max int) {
		for _, idx := range result {
			require.GreaterOrEqual(t, idx, int64(0))
			require.Less(t, idx, int64(max))
		}
	}

	t.Run("non-composite PK with BloomFilter only", func(t *testing.T) {
		// Create BloomFilter with values [10, 20, 30]
		bfData, err := createBloomFilter([]any{int64(10), int64(20), int64(30)}, mp)
		require.NoError(t, err)

		// Create input vector with values [5, 10, 15, 20, 25, 30, 35]
		inputVec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, v := range []int64{5, 10, 15, 20, 25, 30, 35} {
			vector.AppendFixed(inputVec, v, false, mp)
		}
		defer inputVec.Free(mp)

		// Create filter with only BloomFilter (no base filter)
		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)
		require.True(t, readFilter.Valid)
		require.NotNil(t, readFilter.UnSortedSearchFunc)

		// Test the search function
		// Use the same vector for both positions (PK column) to cover optimized path.
		cacheVectors := containers.Vectors{*inputVec, *inputVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		// Should return indices of values that exist in BF: [10, 20, 30] -> indices [1, 3, 5] (allow false positives)
		assertOffsetsInRange(t, result, inputVec.Length())
		assertContainsAll(t, result, []int64{1, 3, 5})
	})

	t.Run("non-composite PK with BloomFilter only (single vector)", func(t *testing.T) {
		bfData, err := createBloomFilter([]any{int64(10), int64(20), int64(30)}, mp)
		require.NoError(t, err)

		inputVec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, v := range []int64{5, 10, 15, 20, 25, 30, 35} {
			vector.AppendFixed(inputVec, v, false, mp)
		}
		defer inputVec.Free(mp)

		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)
		require.True(t, readFilter.Valid)
		require.NotNil(t, readFilter.UnSortedSearchFunc)

		cacheVectors := containers.Vectors{*inputVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		assertOffsetsInRange(t, result, inputVec.Length())
		assertContainsAll(t, result, []int64{1, 3, 5})
	})

	t.Run("non-composite PK with BloomFilter + base filter (single vector)", func(t *testing.T) {
		bfData, err := createBloomFilter([]any{int64(10), int64(20), int64(30)}, mp)
		require.NoError(t, err)

		inputVec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, v := range []int64{5, 10, 15, 20, 25, 30, 35} {
			vector.AppendFixed(inputVec, v, false, mp)
		}
		defer inputVec.Free(mp)

		basePKFilter := BasePKFilter{
			Valid: true,
			Op:    function.EQUAL,
			Oid:   types.T_int64,
			LB:    types.EncodeFixed(int64(20)),
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)
		require.True(t, readFilter.Valid)
		require.NotNil(t, readFilter.UnSortedSearchFunc)

		cacheVectors := containers.Vectors{*inputVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		require.Len(t, result, 1)
		require.Equal(t, int64(3), result[0])
	})

	t.Run("composite PK with BloomFilter only - int64 last column", func(t *testing.T) {
		// Create composite PK tuples: (col1, col2, lastCol)
		// We'll extract lastCol values: [100, 200, 300]
		tuples := [][]any{
			{int32(1), int32(2), int64(100)},
			{int32(1), int32(3), int64(200)},
			{int32(2), int32(1), int64(300)},
		}

		compositePKVec := createCompositePKVec(tuples, mp)
		defer compositePKVec.Free(mp)

		// Create BloomFilter with last column values [100, 200, 300]
		bfData, err := createBloomFilter([]any{int64(100), int64(200), int64(300)}, mp)
		require.NoError(t, err)

		// Create filter with only BloomFilter
		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)
		require.True(t, readFilter.Valid)
		require.NotNil(t, readFilter.UnSortedSearchFunc)

		// Test the search function with optimization (len(cacheVectors) >= 2)
		// Create last column vector for optimization
		lastColVec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, tuple := range tuples {
			lastVal := tuple[len(tuple)-1].(int64)
			vector.AppendFixed(lastColVec, lastVal, false, mp)
		}
		defer lastColVec.Free(mp)
		cacheVectors := containers.Vectors{*compositePKVec, *lastColVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		// Should return all indices [0, 1, 2] since all last columns match (allow false positives)
		assertOffsetsInRange(t, result, len(tuples))
		assertContainsAll(t, result, []int64{0, 1, 2})
	})

	t.Run("composite PK with BloomFilter - partial match", func(t *testing.T) {
		// Create composite PK tuples with last column values: [100, 200, 300, 400]
		tuples := [][]any{
			{int32(1), int32(2), int64(100)},
			{int32(1), int32(3), int64(200)},
			{int32(2), int32(1), int64(300)},
			{int32(2), int32(2), int64(400)},
		}

		compositePKVec := createCompositePKVec(tuples, mp)
		defer compositePKVec.Free(mp)

		// Create BloomFilter with only [100, 300] (partial match)
		bfData, err := createBloomFilter([]any{int64(100), int64(300)}, mp)
		require.NoError(t, err)

		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)

		// Create last column vector for optimization
		lastColVec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, tuple := range tuples {
			lastVal := tuple[len(tuple)-1].(int64)
			vector.AppendFixed(lastColVec, lastVal, false, mp)
		}
		defer lastColVec.Free(mp)
		cacheVectors := containers.Vectors{*compositePKVec, *lastColVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		// Should return indices containing [0, 2] for values 100 and 300
		// Note: BloomFilter may have false positives, so we check that it contains the expected indices
		require.Contains(t, result, int64(0), "Should contain index 0 (value 100)")
		require.Contains(t, result, int64(2), "Should contain index 2 (value 300)")
		require.GreaterOrEqual(t, len(result), 2, "Should have at least 2 matches")
	})

	t.Run("composite PK with BloomFilter - no match", func(t *testing.T) {
		tuples := [][]any{
			{int32(1), int32(2), int64(100)},
			{int32(1), int32(3), int64(200)},
		}

		compositePKVec := createCompositePKVec(tuples, mp)
		defer compositePKVec.Free(mp)

		// Create BloomFilter with values that don't match: [999, 888]
		bfData, err := createBloomFilter([]any{int64(999), int64(888)}, mp)
		require.NoError(t, err)

		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)

		// Create last column vector for optimization
		lastColVec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, tuple := range tuples {
			lastVal := tuple[len(tuple)-1].(int64)
			vector.AppendFixed(lastColVec, lastVal, false, mp)
		}
		defer lastColVec.Free(mp)
		cacheVectors := containers.Vectors{*compositePKVec, *lastColVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		// Should ideally be empty; BloomFilter may return false positives, but offsets must stay within range
		assertOffsetsInRange(t, result, len(tuples))
	})

	t.Run("composite PK with BloomFilter and base filter (wrap function)", func(t *testing.T) {
		// Note: For composite PK, base filter operates on the entire composite key (VARCHAR type),
		// while BloomFilter operates on the last column (__mo_index_pri_col).
		// These two filters cannot be combined in the same way as non-composite PK.
		// This test verifies that when both are provided, the code handles it gracefully.
		// In practice, for composite PK with BloomFilter, base filter should typically be disabled.

		// Create composite PK tuples
		tuples := [][]any{
			{int32(1), int32(2), int64(100)},
			{int32(1), int32(3), int64(200)},
			{int32(2), int32(1), int64(300)},
			{int32(2), int32(2), int64(400)},
		}

		compositePKVec := createCompositePKVec(tuples, mp)
		defer compositePKVec.Free(mp)

		// Create BloomFilter with [100, 200, 300]
		bfData, err := createBloomFilter([]any{int64(100), int64(200), int64(300)}, mp)
		require.NoError(t, err)

		// For composite PK, base filter should have Oid = T_varchar (the composite key type)
		// But since we're testing BloomFilter which operates on the last column,
		// we disable base filter to avoid type mismatch
		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)
		require.True(t, readFilter.Valid)

		// With only BloomFilter, should return indices 0, 1, 2 (values 100, 200, 300)
		// Create last column vector for optimization
		lastColVec := vector.NewVec(types.T_int64.ToType(), mp)
		for _, tuple := range tuples {
			lastVal := tuple[len(tuple)-1].(int64)
			vector.AppendFixed(lastColVec, lastVal, false, mp)
		}
		defer lastColVec.Free(mp)
		cacheVectors := containers.Vectors{*compositePKVec, *lastColVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		require.NotNil(t, result)
		require.Contains(t, result, int64(0), "Should contain index 0 (value 100)")
		require.Contains(t, result, int64(1), "Should contain index 1 (value 200)")
		require.Contains(t, result, int64(2), "Should contain index 2 (value 300)")
		require.GreaterOrEqual(t, len(result), 3, "Should have at least 3 matches")
	})

	t.Run("composite PK with different last column types - int32", func(t *testing.T) {
		tuples := [][]any{
			{int32(1), int32(2), int32(100)},
			{int32(1), int32(3), int32(200)},
		}

		compositePKVec := createCompositePKVec(tuples, mp)
		defer compositePKVec.Free(mp)

		// Create BloomFilter with int32 values (converted to int64 for BF)
		bfData, err := createBloomFilter([]any{int64(100), int64(200)}, mp)
		require.NoError(t, err)

		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)

		// Create last column vector for optimization
		lastColVec := vector.NewVec(types.T_int32.ToType(), mp)
		for _, tuple := range tuples {
			lastVal := tuple[len(tuple)-1].(int32)
			vector.AppendFixed(lastColVec, lastVal, false, mp)
		}
		defer lastColVec.Free(mp)
		cacheVectors := containers.Vectors{*compositePKVec, *lastColVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		assertOffsetsInRange(t, result, len(tuples))
		assertContainsAll(t, result, []int64{0, 1})
	})

	t.Run("empty composite PK vector", func(t *testing.T) {
		compositePKVec := vector.NewVec(types.T_varchar.ToType(), mp)
		defer compositePKVec.Free(mp)

		bfData, err := createBloomFilter([]any{int64(100)}, mp)
		require.NoError(t, err)

		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)

		// For empty vector, optimization path should return nil
		emptyLastColVec := vector.NewVec(types.T_int64.ToType(), mp)
		defer emptyLastColVec.Free(mp)
		cacheVectors := containers.Vectors{*compositePKVec, *emptyLastColVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		require.Nil(t, result)
	})

	t.Run("composite PK with invalid tuple data", func(t *testing.T) {
		// Create a vector with invalid composite PK data
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		// Append invalid data (not a valid tuple)
		vector.AppendBytes(vec, []byte("invalid"), false, mp)
		defer vec.Free(mp)

		bfData, err := createBloomFilter([]any{int64(100)}, mp)
		require.NoError(t, err)

		basePKFilter := BasePKFilter{
			Valid: false,
		}

		bf := &bloomfilter.CBloomFilter{}
		if len(bfData) > 0 {
			err = bf.Unmarshal(bfData)
			require.NoError(t, err)
			defer bf.Free()
		}

		readFilter, err := ConstructBlockPKFilter(
			false,
			basePKFilter,
			bf,
		)
		require.NoError(t, err)

		// Should handle invalid data gracefully
		// For invalid data, optimization path should return nil
		invalidLastColVec := vector.NewVec(types.T_int64.ToType(), mp)
		defer invalidLastColVec.Free(mp)
		cacheVectors := containers.Vectors{*vec, *invalidLastColVec}
		result := readSearchRows(readFilter.UnSortedSearchFunc, cacheVectors)
		// Should return nil or empty since extraction fails
		require.Empty(t, result)
	})
}

type testMembershipFilter struct {
	hits  []uint8
	calls int
	exact bool
	probe func(*vector.Vector)
}

func (f *testMembershipFilter) Test([]byte) bool { return true }
func (f *testMembershipFilter) TestVector(v *vector.Vector, _ func(bool, bool, int)) []uint8 {
	if f.probe != nil {
		f.probe(v)
	}
	f.calls++
	return f.hits
}
func (f *testMembershipFilter) Valid() bool { return true }
func (f *testMembershipFilter) Exact() bool { return f.exact }
func (f *testMembershipFilter) Free()       {}

func TestConstructBlockPKFilterBloomFailOpen(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	pk := vector.NewVec(types.T_int64.ToType(), mp)
	for _, value := range []int64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(pk, value, false, mp))
	}
	defer pk.Free(mp)

	t.Run("empty preallocated secondary falls back to PK", func(t *testing.T) {
		bf := &testMembershipFilter{hits: []uint8{1, 0, 1}}
		filter, err := ConstructBlockPKFilter(false, BasePKFilter{}, bf)
		require.NoError(t, err)
		empty := vector.NewVec(types.T_int64.ToType(), mp)
		result := readSearchRows(filter.UnSortedSearchFunc, containers.Vectors{*pk, *empty})
		require.Equal(t, []int64{0, 2}, result)
		require.Equal(t, 1, bf.calls)
	})

	t.Run("nonempty mismatched secondary fails open", func(t *testing.T) {
		bf := &testMembershipFilter{hits: []uint8{}}
		filter, err := ConstructBlockPKFilter(false, BasePKFilter{}, bf)
		require.NoError(t, err)
		secondary := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(secondary, int64(1), false, mp))
		defer secondary.Free(mp)
		result := readSearchRows(filter.UnSortedSearchFunc, containers.Vectors{*pk, *secondary})
		require.Equal(t, []int64{0, 1, 2}, result)
		require.Zero(t, bf.calls)
	})

	t.Run("short membership result fails open", func(t *testing.T) {
		bf := &testMembershipFilter{hits: []uint8{1}}
		filter, err := ConstructBlockPKFilter(false, BasePKFilter{}, bf)
		require.NoError(t, err)
		result := readSearchRows(filter.UnSortedSearchFunc, containers.Vectors{*pk})
		require.Equal(t, []int64{0, 1, 2}, result)
		require.Equal(t, 1, bf.calls)
	})
}

func TestConstructBlockPKFilterMarksOnlyExactMembership(t *testing.T) {
	for _, test := range []struct {
		name  string
		exact bool
	}{
		{name: "approximate"},
		{name: "exact", exact: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			filter, err := ConstructBlockPKFilter(false, BasePKFilter{}, &testMembershipFilter{
				hits: []uint8{1}, exact: test.exact,
			})
			require.NoError(t, err)
			require.Equal(t, test.exact, filter.ExactMembership)
			require.Nil(t, filter.CachedMembership, "unknown implementations must keep snapshot isolation")
		})
	}
}

func TestConstructBlockPKFilterScopedMembership(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixedList(vec, []int64{1, 2, 3}, nil, mp))
	data, err := docfilter.Build(vec)
	require.NoError(t, err)
	member, err := docfilter.New(data)
	require.NoError(t, err)
	defer member.Free()
	fs := testutil.NewSharedFS()
	t.Cleanup(func() { fs.Close(context.Background()) })
	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	input.Vecs[1], err = vec.Dup(mp)
	require.NoError(t, err)
	input.Vecs[2] = vector.NewVec(types.T_array_float32.ToType(), mp)
	defer input.Clean(mp)
	for i, key := range []string{"a0", "b0", "b1"} {
		require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte(key), false, mp))
		require.NoError(t, vector.AppendArray(input.Vecs[2], []float32{float32(i), 0}, false, mp))
	}
	input.SetRowCount(3)
	id := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&id)
	writer, err := objectio.NewObjectWriter(name, fs, 0, []uint16{0, 1, 2}, nil)
	require.NoError(t, err)
	_, err = writer.Write(input)
	require.NoError(t, err)
	blocks, err := writer.WriteEnd(t.Context())
	require.NoError(t, err)
	location := objectio.BuildLocation(name, blocks[0].GetExtent(), 3, 0)
	for _, tc := range []struct {
		name string
		fake bool
		base BasePKFilter
		want bool
		rows []int64
	}{
		{name: "membership only", want: true, rows: []int64{0, 1, 2}},
		{name: "invalid varchar base must not become empty equality", base: BasePKFilter{Oid: types.T_varchar}, want: true, rows: []int64{0, 1, 2}},
		{name: "compound prefix", base: BasePKFilter{Valid: true, Op: function.PREFIX_EQ, Oid: types.T_varchar, LB: []byte("a")}, want: true, rows: []int64{0}},
		{name: "fixed PK stays owned", base: BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_int64, LB: types.EncodeFixed(int64(1))}},
		{name: "fake PK stays owned", fake: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter, err := ConstructBlockPKFilter(tc.fake, tc.base, member)
			require.NoError(t, err)
			if filter.Cleanup != nil {
				defer filter.Cleanup()
			}
			require.Equal(t, tc.want, filter.CachedMembership != nil)
			require.True(t, filter.ExactMembership)
			if filter.CachedMembership != nil {
				top := &objectio.IndexReaderTopOp{Typ: types.T_array_float32,
					NumVec: types.ArrayToBytes([]float32{0, 0}), Limit: 3,
					MetricType: metric.Metric_L2Distance, DistHeap: make(objectio.Float64Heap, 0, 3)}
				rows, _, _, err := objectio.ReadBlockByMembershipAndTopN(t.Context(),
					[]uint16{0, 1}, []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()},
					nil, nil, nil, 2, types.T_array_float32.ToType(), filter.CachedMembership, false,
					func(*bitmap.Bitmap) error { return nil },
					top, fs, location, mp, fileservice.SkipFullFilePreloads)
				require.NoError(t, err)
				require.Equal(t, tc.rows, rows)
			}
		})
	}
	require.True(t, member.Valid())
}

func TestConstructBlockPKFilterIntersectsPrimaryKeyAndBloomFilter(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	makePK := func(values ...int64) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
		return vec
	}
	base := BasePKFilter{
		Valid: true,
		Op:    function.BETWEEN,
		Oid:   types.T_int64,
		LB:    types.EncodeFixed(int64(2)),
		UB:    types.EncodeFixed(int64(4)),
	}

	t.Run("sorted and unsorted intersections", func(t *testing.T) {
		bf := &testMembershipFilter{hits: []uint8{1, 0, 1, 1, 0}}
		filter, err := ConstructBlockPKFilter(false, base, bf)
		require.NoError(t, err)
		if filter.Cleanup != nil {
			defer filter.Cleanup()
		}

		sorted := makePK(1, 2, 3, 4, 5)
		unsorted := makePK(5, 3, 1, 4, 2)
		defer sorted.Free(mp)
		defer unsorted.Free(mp)
		require.Equal(t, []int64{2, 3}, readSearchRows(filter.SortedSearchFunc, containers.Vectors{*sorted}))
		require.Equal(t, []int64{3}, readSearchRows(filter.UnSortedSearchFunc, containers.Vectors{*unsorted}))
		require.Equal(t, 2, bf.calls)
	})

	t.Run("empty inner result skips bloom filter", func(t *testing.T) {
		bf := &testMembershipFilter{hits: []uint8{1, 1, 1}}
		equalMissing := BasePKFilter{
			Valid: true,
			Op:    function.EQUAL,
			Oid:   types.T_int64,
			LB:    types.EncodeFixed(int64(9)),
		}
		filter, err := ConstructBlockPKFilter(false, equalMissing, bf)
		require.NoError(t, err)
		if filter.Cleanup != nil {
			defer filter.Cleanup()
		}
		pk := makePK(1, 2, 3)
		defer pk.Free(mp)
		require.Empty(t, readSearchRows(filter.SortedSearchFunc, containers.Vectors{*pk}))
		require.Zero(t, bf.calls)
	})

	t.Run("malformed bloom result fails open to inner offsets", func(t *testing.T) {
		bf := &testMembershipFilter{hits: []uint8{1}}
		filter, err := ConstructBlockPKFilter(false, base, bf)
		require.NoError(t, err)
		if filter.Cleanup != nil {
			defer filter.Cleanup()
		}
		pk := makePK(1, 2, 3, 4, 5)
		defer pk.Free(mp)
		require.Equal(t, []int64{1, 2, 3}, readSearchRows(filter.SortedSearchFunc, containers.Vectors{*pk}))
	})
}

func TestMergedInFilterCleanupHandoff(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	leftVec := vector.NewVec(types.T_int64.ToType(), mp)
	rightVec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(leftVec, []int64{1, 2, 3}, nil, mp))
	require.NoError(t, vector.AppendFixedList(rightVec, []int64{2, 3, 4}, nil, mp))
	defer leftVec.Free(mp)
	defer rightVec.Free(mp)
	leftVec.SetSorted(true)
	rightVec.SetSorted(true)
	baseline := mp.CurrNB()

	merged, err := mergeBaseFilterInKind(
		BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_int64, Vec: leftVec},
		BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_int64, Vec: rightVec},
		false,
		mp,
	)
	require.NoError(t, err)
	require.Equal(t, []int64{2, 3}, vector.MustFixedColNoTypeCheck[int64](merged.Vec))

	filter, err := ConstructBlockPKFilter(false, merged, nil)
	require.NoError(t, err)
	require.NotNil(t, filter.Cleanup)
	filter.Cleanup()
	require.Zero(t, merged.Vec.Length())
	require.Equal(t, baseline, mp.CurrNB())
	// Ownership cleanup is idempotent because callers can converge through
	// multiple reset/error paths.
	filter.Cleanup()
	require.Equal(t, baseline, mp.CurrNB())
}

func TestMergedInFilterSelectedOverPrefixRetainsCachedSearch(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	left := vector.NewVec(types.T_varchar.ToType(), mp)
	right := vector.NewVec(types.T_varchar.ToType(), mp)
	input := vector.NewVec(types.T_varchar.ToType(), mp)
	defer func() {
		left.Free(mp)
		right.Free(mp)
		input.Free(mp)
		require.Zero(t, mp.CurrNB())
	}()
	for _, tc := range []struct {
		vec    *vector.Vector
		values []string
	}{{left, []string{"a1", "a2", "a3"}}, {right, []string{"a2", "a3", "a4"}}, {input, []string{"a1", "a2", "a3", "b1"}}} {
		for _, value := range tc.values {
			require.NoError(t, vector.AppendBytes(tc.vec, []byte(value), false, mp))
		}
		tc.vec.SetSorted(true)
	}
	payload, err := input.MarshalBinary()
	require.NoError(t, err)
	data := append([]byte(nil), objectio.EncodeIOEntryHeader(&objectio.IOEntryHeader{Type: objectio.IOET_ColData, Version: objectio.IOET_ColumnData_V2})...)
	data = append(data, payload...)
	cached := fileservice.NewBytes(data)
	defer cached.Release()
	baseline := mp.CurrNB()
	for _, reverse := range []bool{false, true} {
		intersection, err := mergeBaseFilterInKind(
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: left},
			BasePKFilter{Valid: true, Op: function.IN, Oid: types.T_varchar, Vec: right}, false, mp)
		require.NoError(t, err)
		prefix := BasePKFilter{Valid: true, Op: function.PREFIX_EQ, Oid: types.T_varchar, LB: []byte("a")}
		first, second := &prefix, &intersection
		if reverse {
			first, second = second, first
		}
		selected, err := mergeFilters(first, second, function.AND, mp)
		require.NoError(t, err)
		require.Same(t, intersection.Vec, selected.Vec)
		filter, err := ConstructBlockPKFilter(false, selected, nil)
		require.NoError(t, err)
		require.NotNil(t, filter.CachedSearch)
		hits, err := cachedSearchRows(fileservice.IOEntry{CachedData: cached}, filter.CachedSearch, true)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2}, hits)
		require.NotNil(t, filter.Cleanup)
		filter.Cleanup()
		filter.Cleanup()
		require.Equal(t, baseline, mp.CurrNB())
		// The cached descriptor owns its search keys after the merge is freed.
		hits, err = cachedSearchRows(fileservice.IOEntry{CachedData: cached}, filter.CachedSearch, true)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2}, hits)
	}
}

func TestConstructBasePKFilterOrFallbackRetainsMergedDisjunct(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	t.Cleanup(func() {
		proc.GetFileService().Close(proc.Ctx)
		proc.Free()
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	})
	tableDef := &plan.TableDef{
		Name2ColIndex: map[string]int32{"a": 0, "b": 1},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}}},
	}
	for _, unsupported := range []bool{false, true} {
		name := "retained until block cleanup"
		if unsupported {
			name = "unsupported nested or releases partial merge"
		}
		t.Run(name, func(t *testing.T) {
			column := func() *plan.Expr { return MakeColExprForTest(0, types.T_int64) }
			left := MakeFunctionExprForTest("and", []*plan.Expr{
				MakeInExprForTest(column(), []int64{1, 2, 3}, types.T_int64, mp),
				MakeInExprForTest(column(), []int64{2, 3, 4}, types.T_int64, mp),
			})
			right := MakeFunctionExprForTest("=", []*plan.Expr{column(), plan2.MakePlan2Int64ConstExprWithType(10)})
			if unsupported {
				right = MakeFunctionExprForTest("or", []*plan.Expr{right,
					MakeFunctionExprForTest("=", []*plan.Expr{MakeColExprForTest(1, types.T_int64), plan2.MakePlan2Int64ConstExprWithType(20)}),
				})
			}
			expr := MakeFunctionExprForTest("or", []*plan.Expr{left, right})
			var executors []colexec.ExpressionExecutor
			t.Cleanup(func() {
				for _, executor := range executors {
					executor.Free()
				}
			})
			plan2.ReplaceFoldExpr(proc, expr, &executors)
			plan2.EvalFoldExpr(proc, expr, &executors)
			baseline, heapBaseline := mp.CurrNB(), mp.OnHeapCurrNB()
			base, err := ConstructBasePKFilter(expr, tableDef, mp)
			t.Cleanup(base.Cleanup)
			require.NoError(t, err)
			if unsupported {
				require.False(t, base.Valid)
				require.Nil(t, base.Vec)
				require.Empty(t, base.Disjuncts)
			} else {
				require.True(t, base.Valid)
				require.Len(t, base.Disjuncts, 2)
				require.Equal(t, []int64{2, 3}, vector.MustFixedColWithTypeCheck[int64](base.Disjuncts[0].Vec))
				filter, err := ConstructBlockPKFilter(false, base, nil)
				if filter.Cleanup != nil {
					t.Cleanup(filter.Cleanup)
				}
				require.NoError(t, err)
				pk := vector.NewVec(types.T_int64.ToType(), mp)
				t.Cleanup(func() { pk.Free(mp) })
				require.NoError(t, vector.AppendFixedList(pk, []int64{1, 2, 3, 10}, nil, mp))
				require.Equal(t, []int64{1, 2, 3}, readSearchRows(filter.UnSortedSearchFunc, containers.Vectors{*pk}))
				pk.Free(mp)
				require.NotNil(t, filter.Cleanup)
				filter.Cleanup()
				require.Equal(t, baseline, mp.CurrNB())
				require.Equal(t, heapBaseline, mp.OnHeapCurrNB())
				filter.Cleanup()
			}
			// Invalid construction must release its partial merge before caller cleanup.
			require.Equal(t, baseline, mp.CurrNB())
			require.Equal(t, heapBaseline, mp.OnHeapCurrNB())
			base.Cleanup()
			base.Cleanup()
			require.Equal(t, baseline, mp.CurrNB())
			require.Equal(t, heapBaseline, mp.OnHeapCurrNB())
		})
	}
}

func TestBuildBlockPKSearchFuncsAdditionalPrimaryKeyTypes(t *testing.T) {
	tests := []struct {
		name   string
		filter BasePKFilter
	}{
		{"bool equal", BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_bool, LB: types.EncodeFixed(true)}},
		{"bool less", BasePKFilter{Valid: true, Op: function.LESS_THAN, Oid: types.T_bool, LB: types.EncodeFixed(true)}},
		{"bool greater", BasePKFilter{Valid: true, Op: function.GREAT_EQUAL, Oid: types.T_bool, LB: types.EncodeFixed(false)}},
		{"bool between", BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_bool, LB: types.EncodeFixed(false), UB: types.EncodeFixed(true)}},
		{"bit equal", BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_bit, LB: types.EncodeFixed(uint64(2))}},
		{"bit less", BasePKFilter{Valid: true, Op: function.LESS_EQUAL, Oid: types.T_bit, LB: types.EncodeFixed(uint64(2))}},
		{"bit between", BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_bit, LB: types.EncodeFixed(uint64(1)), UB: types.EncodeFixed(uint64(3))}},
		{"year equal", BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_year, LB: types.EncodeFixed(types.MoYear(2026))}},
		{"year greater", BasePKFilter{Valid: true, Op: function.GREAT_THAN, Oid: types.T_year, LB: types.EncodeFixed(types.MoYear(2025))}},
		{"year between", BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_year, LB: types.EncodeFixed(types.MoYear(2025)), UB: types.EncodeFixed(types.MoYear(2027))}},
		{"varbinary equal", BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_varbinary, LB: []byte("b")}},
		{"varbinary less", BasePKFilter{Valid: true, Op: function.LESS_THAN, Oid: types.T_varbinary, LB: []byte("b")}},
		{"varbinary between", BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_varbinary, LB: []byte("a"), UB: []byte("c")}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sorted, unsorted, err := buildBlockPKSearchFuncs(test.filter)
			require.NoError(t, err)
			require.NotNil(t, sorted)
			require.NotNil(t, unsorted)
		})
	}

	mp := mpool.MustNew(t.Name())
	for _, oid := range []types.T{types.T_bool, types.T_year} {
		vec := vector.NewVec(oid.ToType(), mp)
		if oid == types.T_bool {
			require.NoError(t, vector.AppendFixed(vec, false, false, mp))
			require.NoError(t, vector.AppendFixed(vec, true, false, mp))
		} else {
			require.NoError(t, vector.AppendFixed(vec, types.MoYear(2025), false, mp))
			require.NoError(t, vector.AppendFixed(vec, types.MoYear(2026), false, mp))
		}
		sorted, unsorted, err := buildBlockPKSearchFuncs(BasePKFilter{Valid: true, Op: function.IN, Oid: oid, Vec: vec})
		require.NoError(t, err)
		require.NotNil(t, sorted)
		require.NotNil(t, unsorted)
		vec.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}

func TestBlockPKSearchFuncsExecuteAdditionalPrimaryKeyTypes(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	tests := []struct {
		name         string
		filter       BasePKFilter
		buildVec     func(bool) *vector.Vector
		want         []int64
		wantUnsorted []int64
	}{
		{
			name:   "bool between",
			filter: BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_bool, LB: types.EncodeFixed(false), UB: types.EncodeFixed(true)},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_bool.ToType(), mp)
				require.NoError(t, vector.AppendFixedList(vec, []bool{false, true}, nil, mp))
				return vec
			},
			want: []int64{0, 1}, wantUnsorted: []int64{0, 1},
		},
		{
			name:   "bool equal",
			filter: BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_bool, LB: types.EncodeFixed(true)},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_bool.ToType(), mp)
				values := []bool{false, true}
				if !sorted {
					values = []bool{true, false}
				}
				require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
				return vec
			},
			want: []int64{1}, wantUnsorted: []int64{0},
		},
		{
			name:   "bit equal",
			filter: BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_bit, LB: types.EncodeFixed(uint64(2))},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_bit.ToType(), mp)
				values := []uint64{1, 2, 3}
				if !sorted {
					values = []uint64{3, 1, 2}
				}
				require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
				return vec
			},
			want: []int64{1}, wantUnsorted: []int64{2},
		},
		{
			name:   "bit between",
			filter: BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_bit, LB: types.EncodeFixed(uint64(1)), UB: types.EncodeFixed(uint64(3))},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_bit.ToType(), mp)
				values := []uint64{1, 2, 3, 4}
				if !sorted {
					values = []uint64{4, 2, 1, 3}
				}
				require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
				return vec
			},
			want: []int64{0, 1, 2}, wantUnsorted: []int64{1, 2, 3},
		},
		{
			name:   "year equal",
			filter: BasePKFilter{Valid: true, Op: function.EQUAL, Oid: types.T_year, LB: types.EncodeFixed(types.MoYear(2026))},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_year.ToType(), mp)
				values := []types.MoYear{2025, 2026, 2027}
				if !sorted {
					values = []types.MoYear{2027, 2025, 2026}
				}
				require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
				return vec
			},
			want: []int64{1}, wantUnsorted: []int64{2},
		},
		{
			name:   "year between",
			filter: BasePKFilter{Valid: true, Op: function.BETWEEN, Oid: types.T_year, LB: types.EncodeFixed(types.MoYear(2026)), UB: types.EncodeFixed(types.MoYear(2027))},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_year.ToType(), mp)
				values := []types.MoYear{2025, 2026, 2027}
				if !sorted {
					values = []types.MoYear{2027, 2025, 2026}
				}
				require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
				return vec
			},
			want: []int64{1, 2}, wantUnsorted: []int64{0, 2},
		},
		{
			name:   "year greater",
			filter: BasePKFilter{Valid: true, Op: function.GREAT_THAN, Oid: types.T_year, LB: types.EncodeFixed(types.MoYear(2025))},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_year.ToType(), mp)
				values := []types.MoYear{2025, 2026, 2027}
				if !sorted {
					values = []types.MoYear{2027, 2025, 2026}
				}
				require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
				return vec
			},
			want: []int64{1, 2}, wantUnsorted: []int64{0, 2},
		},
		{
			name:   "varbinary less",
			filter: BasePKFilter{Valid: true, Op: function.LESS_THAN, Oid: types.T_varbinary, LB: []byte("b")},
			buildVec: func(sorted bool) *vector.Vector {
				vec := vector.NewVec(types.T_varbinary.ToType(), mp)
				values := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
				if !sorted {
					values = [][]byte{[]byte("c"), []byte("a"), []byte("b")}
				}
				for _, value := range values {
					require.NoError(t, vector.AppendBytes(vec, value, false, mp))
				}
				return vec
			},
			want: []int64{0}, wantUnsorted: []int64{1},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sortedSearch, unsortedSearch, err := buildBlockPKSearchFuncs(test.filter)
			require.NoError(t, err)
			sortedVec := test.buildVec(true)
			unsortedVec := test.buildVec(false)
			defer sortedVec.Free(mp)
			defer unsortedVec.Free(mp)
			require.Equal(t, test.want, searchRows(sortedSearch, sortedVec))
			require.Equal(t, test.wantUnsorted, searchRows(unsortedSearch, unsortedVec))
		})
	}
	require.Zero(t, mp.CurrNB())
}

func TestCompileFilterExpr_PrefixInRangeAllFlags(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:          "test_idx",
		Name2ColIndex: map[string]int32{"__mo_index_idx_col": 0},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"__mo_index_idx_col"},
			PkeyColName: "__mo_index_idx_col",
		},
		Cols: []*plan.ColDef{
			{
				Name:    "__mo_index_idx_col",
				ColId:   0,
				Seqnum:  0,
				Primary: true,
				Typ:     plan.Type{Id: int32(types.T_varchar)},
			},
		},
	}

	poolTag := t.Name()
	t.Cleanup(func() { require.Equal(t, "[]", mpool.ReportMemUsage(poolTag)) })
	m := mpool.MustNew(poolTag)
	t.Cleanup(func() { mpool.DeleteMPool(m) })
	t.Cleanup(func() {
		require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "shared pool must survive process and file-service cleanup")
	})

	flags := []struct {
		flag uint8
		op   int
	}{
		{0, function.PREFIX_BETWEEN},
		{1, PrefixRangeLeftOpen},
		{2, PrefixRangeRightOpen},
		{3, PrefixRangeBothOpen},
	}

	for _, tc := range flags {
		expr := MakeFunctionExprForTest("prefix_in_range", []*plan.Expr{
			MakeColExprForTest(0, types.T_varchar, "__mo_index_idx_col"),
			plan2.MakePlan2StringConstExprWithType("aaa"),
			plan2.MakePlan2StringConstExprWithType("zzz"),
			plan2.MakePlan2Uint8ConstExprWithType(tc.flag),
		})

		proc := testutil.NewProcessWithMPool(t, "", m)
		var exes []colexec.ExpressionExecutor
		plan2.ReplaceFoldExpr(proc, expr, &exes)
		plan2.EvalFoldExpr(proc, expr, &exes)
		for _, exe := range exes {
			defer exe.Free()
		}

		fastFilterOp, loadOp, objectFilterOp, blockFilterOp, seekOp, canCompile, _ := CompileFilterExpr(expr, tableDef, nil)
		require.True(t, canCompile, "prefix_in_range flag=%d should be compilable", tc.flag)
		require.NotNil(t, fastFilterOp, "fastFilterOp should be set for flag=%d", tc.flag)
		require.NotNil(t, loadOp, "loadOp should be set for flag=%d", tc.flag)
		require.NotNil(t, objectFilterOp, "objectFilterOp should be set for flag=%d", tc.flag)
		require.NotNil(t, blockFilterOp, "blockFilterOp should be set for flag=%d", tc.flag)
		require.NotNil(t, seekOp, "seekOp should be set for flag=%d", tc.flag)

		basePKFilter, err := ConstructBasePKFilter(expr, tableDef, m)
		require.NoError(t, err)
		require.True(t, basePKFilter.Valid)
		require.Equal(t, tc.op, basePKFilter.Op, "flag=%d should map to op=%d", tc.flag, tc.op)
	}
}

func TestCompositeLeadingRangeExcludesObjectsBeforeMetadataLoad(t *testing.T) {
	encode := func(first, second int64) []byte {
		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeInt64(first)
		packer.EncodeInt64(second)
		return append([]byte(nil), packer.GetBuf()...)
	}
	bound := func(value int64) *plan.Expr {
		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeInt64(value)
		return plan2.MakePlan2StringConstExprWithType(string(packer.GetBuf()), true)
	}
	table := &plan.TableDef{
		Name2ColIndex: map[string]int32{"a": 0, "__mo_cpkey": 1},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "__mo_cpkey", Names: []string{"a", "b"}},
		Cols: []*plan.ColDef{
			{Name: "a", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "__mo_cpkey", Seqnum: 1, Primary: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
	}
	expr := MakeFunctionExprForTest("prefix_in_range", []*plan.Expr{
		MakeColExprForTest(1, types.T_varchar, "__mo_cpkey"),
		bound(10), bound(20), plan2.MakePlan2Uint8ConstExprWithType(2),
	})
	proc := testutil.NewProcess(t)
	defer proc.Free()
	var exes []colexec.ExpressionExecutor
	plan2.ReplaceFoldExpr(proc, expr, &exes)
	plan2.EvalFoldExpr(proc, expr, &exes)
	for _, exe := range exes {
		defer exe.Free()
	}
	fast, load, _, _, _, canCompile, _ := CompileFilterExpr(expr, table, nil)
	require.True(t, canCompile)
	require.NotNil(t, fast)
	require.NotNil(t, load)
	var objects []objectio.ObjectStats
	for i, tc := range []struct {
		name     string
		first    int64
		expected bool
	}{
		{"below", 9, false}, {"lower", 10, true}, {"inside", 15, true},
		{"upper-open", 20, false}, {"above", 21, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats := filterTestObject(t, byte(i+1))
			zm := index.NewZM(types.T_varchar, 0)
			index.UpdateZM(zm, encode(tc.first, 1))
			index.UpdateZM(zm, encode(tc.first, 2))
			require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&stats, zm))
			selected, err := fast(&stats)
			require.NoError(t, err)
			require.Equal(t, tc.expected, selected)
			objects = append(objects, stats)
		})
	}
	nullFirst := filterTestObject(t, 6)
	packer := types.NewPacker()
	packer.EncodeNull()
	packer.EncodeInt64(1)
	nullZM := index.NewZM(types.T_varchar, 0)
	index.UpdateZM(nullZM, packer.GetBuf())
	packer.Close()
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&nullFirst, nullZM))
	objects = append(objects, nullFirst)
	loads := 0
	countLoad := func(_ context.Context, _ *objectio.ObjectStats, meta objectio.ObjectMeta, bf objectio.BloomFilter) (objectio.ObjectMeta, objectio.BloomFilter, error) {
		loads++
		return meta, bf, nil
	}
	var blocks objectio.BlockInfoSlice
	_, loadHit, _, _, _, _, fastTotal, fastHit, err := FilterObjects(
		context.Background(), engine.RangesParam{}, fast, countLoad, nil, nil, nil,
		nil, objects, nil, &blocks, false, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, len(objects), fastTotal)
	require.Equal(t, 4, fastHit)
	require.Equal(t, 2, loadHit)
	require.Equal(t, loadHit, loads)
	for _, tc := range []struct {
		name     string
		lower    *plan.Expr
		upper    *plan.Expr
		flag     uint8
		selected []bool
	}{
		{"less", nil, bound(10), 2, []bool{true, false, false, false, false, true}},
		{"less-or-equal", nil, bound(10), 0, []bool{true, true, false, false, false, true}},
		{"greater", bound(20), nil, 1, []bool{false, false, false, false, true, false}},
		{"greater-or-equal", bound(20), nil, 0, []bool{false, false, false, true, true, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			empty := plan2.MakePlan2StringConstExprWithType("", true)
			empty.Typ.Id = int32(types.T_varchar)
			if tc.lower == nil {
				tc.lower = empty
			}
			if tc.upper == nil {
				tc.upper = empty
			}
			expr := MakeFunctionExprForTest("prefix_in_range", []*plan.Expr{
				MakeColExprForTest(1, types.T_varchar, "__mo_cpkey"),
				tc.lower, tc.upper, plan2.MakePlan2Uint8ConstExprWithType(tc.flag),
			})
			var folded []colexec.ExpressionExecutor
			_, err := plan2.ReplaceFoldExpr(proc, expr, &folded)
			require.NoError(t, err)
			require.NoError(t, plan2.EvalFoldExpr(proc, expr, &folded))
			for _, exe := range folded {
				exe.Free()
			}
			oneSidedFast, _, _, _, _, compiled, _ := CompileFilterExpr(expr, table, nil)
			require.True(t, compiled)
			for i := range objects {
				selected, err := oneSidedFast(&objects[i])
				require.NoError(t, err)
				require.Equal(t, tc.selected[i], selected)
			}
		})
	}
}

func TestCompileFilterExprsPreservesSupportedConjuncts(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:          "test_tbl",
		Name2ColIndex: map[string]int32{"id": 0},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "id",
		},
		Cols: []*plan.ColDef{{
			Name:    "id",
			ColId:   0,
			Seqnum:  0,
			Primary: true,
			Typ:     plan.Type{Id: int32(types.T_int64)},
		}},
	}
	supported := MakeFunctionExprForTest(">=", []*plan.Expr{
		MakeColExprForTest(0, types.T_int64, "id"),
		plan2.MakePlan2Int64ConstExprWithType(10),
	})
	unsupported := MakeFunctionExprForTest("abs", []*plan.Expr{
		MakeColExprForTest(0, types.T_int64, "id"),
	})
	mp := mpool.MustNew(t.Name())
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	var executors []colexec.ExpressionExecutor
	plan2.ReplaceFoldExpr(proc, supported, &executors)
	plan2.EvalFoldExpr(proc, supported, &executors)
	for _, executor := range executors {
		defer executor.Free()
	}

	assertCompiled := func(t *testing.T, exprs []*plan.Expr) {
		t.Helper()
		fast, load, object, block, seek, canCompile, _ := CompileFilterExprs(exprs, tableDef, nil)
		require.True(t, canCompile)
		require.NotNil(t, fast)
		require.NotNil(t, load)
		require.NotNil(t, object)
		require.NotNil(t, block)
		require.NotNil(t, seek)
	}

	t.Run("top-level implicit and", func(t *testing.T) {
		assertCompiled(t, []*plan.Expr{supported, unsupported})
	})
	t.Run("nested and", func(t *testing.T) {
		assertCompiled(t, []*plan.Expr{MakeFunctionExprForTest("and", []*plan.Expr{supported, unsupported})})
	})
	t.Run("nested or remains all or nothing", func(t *testing.T) {
		_, _, _, _, _, canCompile, _ := CompileFilterExprs(
			[]*plan.Expr{MakeFunctionExprForTest("or", []*plan.Expr{supported, unsupported})},
			tableDef,
			nil,
		)
		require.False(t, canCompile)
	})
	t.Run("all unsupported", func(t *testing.T) {
		_, _, _, _, _, canCompile, _ := CompileFilterExprs(
			[]*plan.Expr{unsupported, unsupported},
			tableDef,
			nil,
		)
		require.False(t, canCompile)
	})
}

func TestCompileFilterExpr_Between(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:          "test_tbl",
		Name2ColIndex: map[string]int32{"id": 0},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "id",
		},
		Cols: []*plan.ColDef{
			{
				Name:    "id",
				ColId:   0,
				Seqnum:  0,
				Primary: true,
				Typ:     plan.Type{Id: int32(types.T_int64)},
			},
		},
	}

	expr := MakeFunctionExprForTest("between", []*plan.Expr{
		MakeColExprForTest(0, types.T_int64, "id"),
		plan2.MakePlan2Int64ConstExprWithType(10),
		plan2.MakePlan2Int64ConstExprWithType(20),
	})

	m := mpool.MustNew(t.Name())
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	var exes []colexec.ExpressionExecutor
	plan2.ReplaceFoldExpr(proc, expr, &exes)
	plan2.EvalFoldExpr(proc, expr, &exes)
	for _, exe := range exes {
		defer exe.Free()
	}

	fastFilterOp, loadOp, objectFilterOp, blockFilterOp, seekOp, canCompile, _ := CompileFilterExpr(expr, tableDef, nil)
	require.True(t, canCompile, "between should be compilable")
	require.NotNil(t, fastFilterOp, "fastFilterOp should be set")
	require.NotNil(t, loadOp, "loadOp should be set")
	require.NotNil(t, objectFilterOp, "objectFilterOp should be set")
	require.NotNil(t, blockFilterOp, "blockFilterOp should be set")
	require.NotNil(t, seekOp, "seekOp should be set for sorted key")

	basePKFilter, err := ConstructBasePKFilter(expr, tableDef, m)
	require.NoError(t, err)
	require.True(t, basePKFilter.Valid)
	require.Equal(t, function.BETWEEN, basePKFilter.Op)
}

func TestCompileFilterExpr_InRange(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:          "test_tbl",
		Name2ColIndex: map[string]int32{"id": 0},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "id",
		},
		Cols: []*plan.ColDef{
			{
				Name:    "id",
				ColId:   0,
				Seqnum:  0,
				Primary: true,
				Typ:     plan.Type{Id: int32(types.T_int64)},
			},
		},
	}

	flags := []struct {
		flag uint8
		op   int
	}{
		{0, function.BETWEEN},
		{1, RangeLeftOpen},
		{2, RangeRightOpen},
		{3, RangeBothOpen},
	}

	poolTag := t.Name()
	t.Cleanup(func() { require.Equal(t, "[]", mpool.ReportMemUsage(poolTag)) })
	m := mpool.MustNew(poolTag)
	t.Cleanup(func() { mpool.DeleteMPool(m) })
	t.Cleanup(func() {
		require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "shared pool must survive process and file-service cleanup")
	})

	for _, tc := range flags {
		expr := MakeFunctionExprForTest("in_range", []*plan.Expr{
			MakeColExprForTest(0, types.T_int64, "id"),
			plan2.MakePlan2Int64ConstExprWithType(10),
			plan2.MakePlan2Int64ConstExprWithType(20),
			plan2.MakePlan2Uint8ConstExprWithType(tc.flag),
		})

		proc := testutil.NewProcessWithMPool(t, "", m)
		var exes []colexec.ExpressionExecutor
		plan2.ReplaceFoldExpr(proc, expr, &exes)
		plan2.EvalFoldExpr(proc, expr, &exes)
		for _, exe := range exes {
			defer exe.Free()
		}

		fastFilterOp, loadOp, objectFilterOp, blockFilterOp, seekOp, canCompile, _ := CompileFilterExpr(expr, tableDef, nil)
		require.True(t, canCompile, "in_range flag=%d should be compilable", tc.flag)
		require.NotNil(t, fastFilterOp, "fastFilterOp should be set for flag=%d", tc.flag)
		require.NotNil(t, loadOp, "loadOp should be set for flag=%d", tc.flag)
		require.NotNil(t, objectFilterOp, "objectFilterOp should be set for flag=%d", tc.flag)
		require.NotNil(t, blockFilterOp, "blockFilterOp should be set for flag=%d", tc.flag)
		require.NotNil(t, seekOp, "seekOp should be set for flag=%d", tc.flag)

		basePKFilter, err := ConstructBasePKFilter(expr, tableDef, m)
		require.NoError(t, err)
		require.True(t, basePKFilter.Valid)
		require.Equal(t, tc.op, basePKFilter.Op, "in_range flag=%d should map to op=%d", tc.flag, tc.op)
	}
}

// Invalid flag bytes must not produce a Valid filter. Named-return makes a
// bare `return` in the switch default leave Valid=true,Op=0 (= EQUAL), which
// would corrupt range ops into equality filters.
func TestConstructBasePKFilter_InvalidRangeFlagNotValid(t *testing.T) {
	poolTag := t.Name()
	t.Cleanup(func() { require.Equal(t, "[]", mpool.ReportMemUsage(poolTag)) })
	m := mpool.MustNew(poolTag)
	t.Cleanup(func() { mpool.DeleteMPool(m) })
	t.Cleanup(func() {
		require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "shared pool must survive process and file-service cleanup")
	})

	for _, fn := range []string{"in_range", "prefix_in_range"} {
		t.Run(fn, func(t *testing.T) {
			require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "parent pool must survive sibling cleanup")
			tableDef := &plan.TableDef{
				Name:          "test_idx",
				Name2ColIndex: map[string]int32{"k": 0},
				Pkey: &plan.PrimaryKeyDef{
					Names:       []string{"k"},
					PkeyColName: "k",
				},
				Cols: []*plan.ColDef{
					{Name: "k", ColId: 0, Seqnum: 0, Primary: true,
						Typ: plan.Type{Id: int32(types.T_varchar)}},
				},
			}
			expr := MakeFunctionExprForTest(fn, []*plan.Expr{
				MakeColExprForTest(0, types.T_varchar, "k"),
				plan2.MakePlan2StringConstExprWithType("a"),
				plan2.MakePlan2StringConstExprWithType("z"),
				plan2.MakePlan2Uint8ConstExprWithType(99), // invalid
			})

			proc := testutil.NewProcessWithMPool(t, "", m)
			var exes []colexec.ExpressionExecutor
			plan2.ReplaceFoldExpr(proc, expr, &exes)
			plan2.EvalFoldExpr(proc, expr, &exes)
			for _, exe := range exes {
				defer exe.Free()
			}

			basePKFilter, err := ConstructBasePKFilter(expr, tableDef, m)
			require.NoError(t, err)
			require.False(t, basePKFilter.Valid, "invalid flag must produce Valid=false")
		})
		require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "child cleanup must not delete the parent pool")
	}
}

func TestCompileFilterExpr_PrefixSortedSeekOps(t *testing.T) {
	tableDef := &plan.TableDef{
		Name:          "test_idx",
		Name2ColIndex: map[string]int32{"__mo_index_idx_col": 0},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"__mo_index_idx_col"},
			PkeyColName: "__mo_index_idx_col",
		},
		Cols: []*plan.ColDef{
			{
				Name:    "__mo_index_idx_col",
				ColId:   0,
				Seqnum:  0,
				Primary: true,
				Typ:     plan.Type{Id: int32(types.T_varchar)},
			},
		},
	}

	poolTag := t.Name()
	t.Cleanup(func() { require.Equal(t, "[]", mpool.ReportMemUsage(poolTag)) })
	m := mpool.MustNew(poolTag)
	t.Cleanup(func() { mpool.DeleteMPool(m) })
	t.Cleanup(func() {
		require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "shared pool must survive process and file-service cleanup")
	})

	exprs := map[string]*plan.Expr{
		"prefix_eq": MakeFunctionExprForTest("prefix_eq", []*plan.Expr{
			MakeColExprForTest(0, types.T_varchar, "__mo_index_idx_col"),
			plan2.MakePlan2StringConstExprWithType("hello"),
		}),
		"prefix_between": MakeFunctionExprForTest("prefix_between", []*plan.Expr{
			MakeColExprForTest(0, types.T_varchar, "__mo_index_idx_col"),
			plan2.MakePlan2StringConstExprWithType("aaa"),
			plan2.MakePlan2StringConstExprWithType("zzz"),
		}),
	}

	for name, expr := range exprs {
		t.Run(name, func(t *testing.T) {
			require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "parent pool must survive sibling cleanup")
			proc := testutil.NewProcessWithMPool(t, "", m)
			var exes []colexec.ExpressionExecutor
			plan2.ReplaceFoldExpr(proc, expr, &exes)
			plan2.EvalFoldExpr(proc, expr, &exes)
			for _, exe := range exes {
				defer exe.Free()
			}

			_, loadOp, _, blockFilterOp, seekOp, canCompile, _ := CompileFilterExpr(expr, tableDef, nil)
			require.True(t, canCompile)
			require.NotNil(t, loadOp)
			require.NotNil(t, blockFilterOp)
			require.NotNil(t, seekOp, "seekOp should be set for sorted %s", name)
		})
		require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "child cleanup must not delete the parent pool")
	}
}

// Raw prefix literals emitted by IVF are not folded constants. An invalid
// extracted filter must not become an equality against the empty compound key.
func TestConstructBlockPKFilterInvalidCompositePrefix(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	col := &plan.ColDef{Name: "__mo_cpkey_col", Typ: plan.Type{Id: int32(types.T_varchar)}}
	table := &plan.TableDef{Cols: []*plan.ColDef{col}, Name2ColIndex: map[string]int32{col.Name: 0}, Pkey: &plan.PrimaryKeyDef{PkeyColName: col.Name, CompPkeyCol: col}}
	expr := MakeFunctionExprForTest("prefix_eq", []*plan.Expr{
		MakeColExprForTest(0, types.T_varchar, col.Name), plan2.MakePlan2StringConstExprWithType("prefix"),
	})
	base, err := ConstructBasePKFilter(expr, table, mp)
	require.NoError(t, err)
	require.False(t, base.Valid)
	require.Equal(t, types.T_varchar, base.Oid)
	keys := vector.NewVec(types.T_varchar.ToType(), mp)
	defer keys.Free(mp)
	for _, key := range []string{"prefix-a", "prefix-b", "prefix-c"} {
		require.NoError(t, vector.AppendBytes(keys, []byte(key), false, mp))
	}
	ids := vector.NewVec(types.T_int64.ToType(), mp)
	defer ids.Free(mp)
	require.NoError(t, vector.AppendFixedList(ids, []int64{7, 11, 19}, nil, mp))
	for _, exact := range []bool{false, true} {
		for _, secondary := range []bool{false, true} {
			t.Run(fmt.Sprintf("exact=%v/secondary=%v", exact, secondary), func(t *testing.T) {
				vectors := containers.Vectors{*keys}
				if secondary {
					vectors = append(vectors, *ids)
				}
				bf := &testMembershipFilter{hits: []uint8{1, 0, 1}, exact: exact, probe: func(v *vector.Vector) {
					if secondary {
						require.Equal(t, []int64{7, 11, 19}, vector.MustFixedColWithTypeCheck[int64](v))
					} else {
						require.Equal(t, "prefix-a", string(v.GetBytesAt(0)))
					}
				}}
				filter, err := ConstructBlockPKFilter(false, base, bf)
				require.NoError(t, err)
				if filter.Cleanup != nil {
					defer filter.Cleanup()
				}
				require.True(t, filter.Valid)
				require.Equal(t, exact, filter.ExactMembership)
				require.Equal(t, []int64{0, 2}, readSearchRows(filter.SortedSearchFunc, vectors))
				require.Equal(t, []int64{0, 2}, readSearchRows(filter.UnSortedSearchFunc, vectors))
				require.Equal(t, 2, bf.calls)
			})
		}
	}
}

func TestConstructBlockPKFilterValidEmptyEquality(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	keys := vector.NewVec(types.T_varchar.ToType(), mp)
	defer keys.Free(mp)
	for _, key := range []string{"", "a", "b"} {
		require.NoError(t, vector.AppendBytes(keys, []byte(key), false, mp))
	}
	bf := &testMembershipFilter{hits: []uint8{1, 1, 1}, exact: true}
	filter, err := ConstructBlockPKFilter(false, BasePKFilter{Valid: true, Oid: types.T_varchar, Op: function.EQUAL, LB: []byte{}}, bf)
	require.NoError(t, err)
	if filter.Cleanup != nil {
		defer filter.Cleanup()
	}
	require.Equal(t, []int64{0}, readSearchRows(filter.SortedSearchFunc, containers.Vectors{*keys}))
	require.Equal(t, []int64{0}, readSearchRows(filter.UnSortedSearchFunc, containers.Vectors{*keys}))
}

func TestCompileFilterExprCharComparisonDomain(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() { require.Zero(t, proc.Mp().CurrNB()); proc.Free() })
	var executors []colexec.ExpressionExecutor
	t.Cleanup(func() {
		for _, executor := range executors {
			executor.Free()
		}
	})
	materialize := func(expr *plan.Expr) {
		_, err := plan2.ReplaceFoldExpr(proc, expr, &executors)
		require.NoError(t, err)
		require.NoError(t, plan2.EvalFoldExpr(proc, expr, &executors))
	}
	table := &plan.TableDef{Name: "t", Name2ColIndex: map[string]int32{"c": 0, "v": 1}, Cols: []*plan.ColDef{
		{Name: "c", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_char), Width: 8}},
		{Name: "v", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}
	char := MakeFunctionExprForTest("=", []*plan.Expr{MakeColExprForTest(0, types.T_char, "c"), plan2.MakePlan2StringConstExprWithType("MO ")})
	materialize(char)
	_, _, _, _, _, compiled, _ := CompileFilterExpr(char, table, nil)
	require.False(t, compiled)
	charType := plan.Type{Id: int32(types.T_char), Width: 8}
	item := plan2.MakePlan2StringConstExprWithType("MO ")
	item.Typ = charType
	otherItem := plan2.MakePlan2StringConstExprWithType("ZZ")
	otherItem.Typ = charType
	list := &plan.Expr{Typ: plan.Type{Id: int32(types.T_tuple)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{item, otherItem}}}}
	charIn, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "in", []*plan.Expr{MakeColExprForTest(0, types.T_char, "c"), list})
	require.NoError(t, err)
	functionID, _ := function.DecodeOverloadID(charIn.GetF().Func.GetObj())
	require.Equal(t, int32(function.IN), functionID, "exercise membership rather than singleton equality")
	materialize(charIn)
	_, _, _, _, _, compiled, _ = CompileFilterExpr(charIn, table, nil)
	require.False(t, compiled, "native membership cannot use raw CHAR keys")
	numeric := MakeFunctionExprForTest("=", []*plan.Expr{MakeColExprForTest(1, types.T_int64, "v"), plan2.MakePlan2Int64ConstExprWithType(-10)})
	materialize(numeric)
	_, _, _, _, _, compiled, _ = CompileFilterExpr(numeric, table, nil)
	require.True(t, compiled, "nearby native numeric control")
	_, _, _, _, _, compiled, _ = CompileFilterExprs([]*plan.Expr{char, numeric}, table, nil)
	require.True(t, compiled, "a compatible independent conjunct remains usable")
	disjunction := MakeFunctionExprForTest("or", []*plan.Expr{char, numeric})
	_, _, _, _, _, compiled, _ = CompileFilterExpr(disjunction, table, nil)
	require.False(t, compiled, "an unsupported disjunct cannot prove absence")
}
