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
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// testOrderedGroupConcatConfig is the configuration of
// GROUP_CONCAT(a ORDER BY b): one concatenated argument and one order key.
func testOrderedGroupConcatConfig() *planpb.AggregateConfig {
	return &planpb.AggregateConfig{Kind: &planpb.AggregateConfig_GroupConcat{
		GroupConcat: &planpb.GroupConcatConfig{
			Separator:      ",",
			ConcatArgCount: 1,
			Order:          []*planpb.GroupConcatOrderKey{{ArgIndex: 1, Flag: uint32(planpb.OrderBySpec_ASC)}},
		},
	}}
}

// percentileDirection is the WITHIN GROUP direction of a percentile, as the
// configuration once encoded it: nil without WITHIN GROUP, {1} descending.
func percentileDirection(fn *planpb.Function) []byte {
	cfg := fn.GetAggConfig().GetPercentile()
	if !cfg.GetWithinGroup() {
		return nil
	}
	if cfg.Descending {
		return []byte{1}
	}
	return []byte{0}
}

// findFunctionByName finds the aggregate or window function name in a plan.
func findFunctionByName(t *testing.T, sql, name string) *planpb.Function {
	t.Helper()
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
	require.NoError(t, err, sql)
	if fn := findAggregateByName(logicPlan.GetQuery(), name); fn != nil {
		return fn
	}
	fn := findWindowFunctionByName(logicPlan.GetQuery(), name)
	require.NotNil(t, fn, sql)
	return fn
}

// The binder takes each configured aggregate's configuration out of its
// arguments: its args are its data, the same for every configuration.
func TestBinderSplitsAggregateConfig(t *testing.T) {
	for _, tc := range []struct {
		sql      string
		name     string
		dataArgs int
		check    func(t *testing.T, cfg *planpb.AggregateConfig)
	}{
		{
			sql: "select group_concat(n_name) from nation", name: NameGroupConcat, dataArgs: 1,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				require.Equal(t, ",", cfg.GetGroupConcat().GetSeparator())
				require.Zero(t, cfg.GetGroupConcat().GetConcatArgCount())
			},
		},
		{
			sql: "select group_concat(n_name, n_comment separator '|') from nation", name: NameGroupConcat, dataArgs: 2,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				require.Equal(t, "|", cfg.GetGroupConcat().GetSeparator())
			},
		},
		{
			sql: "select group_concat(n_name order by n_regionkey desc separator ';') from nation", name: NameGroupConcat, dataArgs: 2,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				gc := cfg.GetGroupConcat()
				require.Equal(t, ";", gc.GetSeparator())
				require.Equal(t, uint32(1), gc.GetConcatArgCount())
				require.Len(t, gc.GetOrder(), 1)
				require.Equal(t, uint32(1), gc.Order[0].ArgIndex)
				require.NotZero(t, gc.Order[0].Flag&uint32(planpb.OrderBySpec_DESC))
			},
		},
		{
			sql: "select approx_percentile(n_nationkey, 0.3) from nation", name: NameApproxPercentile, dataArgs: 1,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				require.NotNil(t, cfg.GetPercentile().GetFraction())
				require.False(t, cfg.GetPercentile().GetWithinGroup())
			},
		},
		{
			sql: "select percentile_cont(0.3) within group (order by n_nationkey desc) from nation", name: NamePercentileCont, dataArgs: 1,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				require.True(t, cfg.GetPercentile().GetWithinGroup())
				require.True(t, cfg.GetPercentile().GetDescending())
			},
		},
		{
			sql: "select quantileExactWeighted(n_nationkey, n_regionkey, 0.5) from nation", name: NameQuantileExactWeighted, dataArgs: 2,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				require.NotNil(t, cfg.GetQuantileExactWeighted().GetLevel())
			},
		},
		{
			sql: "select ewmmean(n_nationkey, 0.5, true) over (order by n_nationkey) from nation", name: NameEwmMean, dataArgs: 1,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				require.Len(t, cfg.GetEwm().GetArgs(), 2)
			},
		},
		{
			sql: "select ewmcov(n_nationkey, n_regionkey, 0.5) over (order by n_nationkey) from nation", name: NameEwmCov, dataArgs: 2,
			check: func(t *testing.T, cfg *planpb.AggregateConfig) {
				require.Len(t, cfg.GetEwm().GetArgs(), 1)
			},
		},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			fn := findFunctionByName(t, tc.sql, tc.name)
			require.Len(t, fn.Args, tc.dataArgs)
			require.NotNil(t, fn.AggConfig)
			tc.check(t, fn.AggConfig)
		})
	}

	// An aggregate without a configuration has none.
	fn := findFunctionByName(t, "select sum(n_nationkey) from nation", "sum")
	require.Nil(t, fn.AggConfig)
}

// The split keys on the function id, not on the name a call is written
// with: a name that is not the configured aggregate's is left as it is.
func TestSplitAggregateConfigKeysOnID(t *testing.T) {
	ctx := context.Background()
	value := makePlan2Int64ConstExprWithType(1)
	fraction := makePlan2Float64ConstExprWithType(0.5)

	sum, err := BindFuncExprImplByPlanExpr(ctx, "sum", []*planpb.Expr{value})
	require.NoError(t, err)
	sum.GetF().Func.ObjName = NameApproxPercentile
	require.NoError(t, SplitAggregateConfig(ctx, sum.GetF()))
	require.Nil(t, sum.GetF().AggConfig)
	require.Len(t, sum.GetF().Args, 1)

	approx, err := BindFuncExprImplByPlanExpr(ctx, NameApproxPercentile, []*planpb.Expr{value, fraction})
	require.NoError(t, err)
	approx.GetF().Func.ObjName = "sum"
	require.NoError(t, SplitAggregateConfig(ctx, approx.GetF()))
	require.Len(t, approx.GetF().Args, 1)
	require.Same(t, fraction, approx.GetF().AggConfig.GetPercentile().GetFraction())

	// A split call is not split again.
	require.NoError(t, SplitAggregateConfig(ctx, approx.GetF()))
	require.Len(t, approx.GetF().Args, 1)
}

// A call without its configuration is rejected with the binder's message.
func TestSplitAggregateConfigRejectsMissingConfig(t *testing.T) {
	ctx := context.Background()
	value := makePlan2Int64ConstExprWithType(1)
	for _, tc := range []struct {
		name string
		args int
		want string
	}{
		{NameQuantileExactWeighted, 2, "requires a value, a weight, and a level argument"},
		{NameVectorMatmul, 2, "vector_matmul requires 4 or 5 arguments, got 2"},
		{NamePercentileCont, 1, "requires a value and percentile argument"},
		{NameEwmMean, 1, "ewm statistics require a declared decay"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fn := testConfiguredCall(t, tc.name)
			fn.Args = make([]*planpb.Expr, tc.args)
			for i := range fn.Args {
				fn.Args[i] = value
			}
			require.ErrorContains(t, SplitAggregateConfig(ctx, fn), tc.want)
			require.Nil(t, fn.AggConfig)
		})
	}
}

// testConfiguredCall is a call of the named configured aggregate, by id.
func testConfiguredCall(t *testing.T, name string) *planpb.Function {
	t.Helper()
	sqls := map[string]string{
		NameQuantileExactWeighted: "select quantileExactWeighted(n_nationkey, n_regionkey, 0.5) from nation",
		NameVectorMatmul:          "",
		NamePercentileCont:        "select percentile_cont(0.3) within group (order by n_nationkey) from nation",
		NameEwmMean:               "select ewmmean(n_nationkey, 0.5) over (order by n_nationkey) from nation",
	}
	if sqls[name] == "" {
		return &planpb.Function{Func: &planpb.ObjectRef{ObjName: name, Obj: vectorMatmulTestID(t)}}
	}
	fn := findFunctionByName(t, sqls[name], name)
	return &planpb.Function{Func: &planpb.ObjectRef{ObjName: name, Obj: fn.Func.Obj}}
}

// A call put back together from its data and configuration is the call it
// was bound from, and rebinding its data arguments, as the planner's
// rewrites do, resolves the overload and the type the call has.
func TestDataArgumentsRebindToTheSameOverload(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ sql, name string }{
		{"select group_concat(n_name, n_regionkey separator '|') from nation", NameGroupConcat},
		{"select approx_percentile(n_nationkey, 0.3) from nation", NameApproxPercentile},
		{"select approx_percentile(0.3) within group (order by n_nationkey) from nation", NameApproxPercentile},
		{"select percentile_cont(0.3) within group (order by n_nationkey) from nation", NamePercentileCont},
		{"select percentile_disc(0.3) within group (order by n_name) from nation", NamePercentileDisc},
		{"select quantileExactWeighted(n_nationkey, n_regionkey, 0.5) from nation", NameQuantileExactWeighted},
		{"select ewmmean(n_nationkey, 0.5) over (order by n_nationkey) from nation", NameEwmMean},
		{"select ewmcorr(n_nationkey, n_regionkey, 'halflife', 2) over (order by n_nationkey) from nation", NameEwmCorr},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			fn := findFunctionByName(t, tc.sql, tc.name)
			full := AggregateCallArgs(fn)
			require.Greater(t, len(full), len(fn.Args))

			byFull, err := BindFuncExprImplByPlanExpr(ctx, fn.Func.ObjName, DeepCopyExprList(full))
			require.NoError(t, err)
			byData, err := BindFuncExprImplByPlanExpr(ctx, fn.Func.ObjName, DeepCopyExprList(fn.Args))
			require.NoError(t, err)
			require.Equal(t, byFull.GetF().Func.Obj, byData.GetF().Func.Obj)
			require.Equal(t, fn.Func.Obj, byData.GetF().Func.Obj)
			require.Equal(t, byFull.Typ.Id, byData.Typ.Id)
			require.Equal(t, byFull.Typ.Width, byData.Typ.Width)
			require.Equal(t, byFull.Typ.Scale, byData.Typ.Scale)
			for i := range fn.Args {
				require.Equal(t, fn.Args[i].Typ.Id, byData.GetF().Args[i].Typ.Id)
			}
		})
	}
}

// Aggregates that differ only in their configuration are different
// expressions: hashing and structural equality see the configuration.
func TestStructuralIdentityIncludesAggregateConfig(t *testing.T) {
	half := findFunctionByName(t, "select percentile_cont(0.5) within group (order by n_nationkey) from nation", NamePercentileCont)
	ninety := findFunctionByName(t, "select percentile_cont(0.9) within group (order by n_nationkey) from nation", NamePercentileCont)
	desc := findFunctionByName(t, "select percentile_cont(0.5) within group (order by n_nationkey desc) from nation", NamePercentileCont)
	again := findFunctionByName(t, "select percentile_cont(0.5) within group (order by n_nationkey) from nation", NamePercentileCont)
	expr := func(fn *planpb.Function) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_F{F: fn}}
	}
	require.True(t, exprStructuralEqual(expr(half), expr(again)))
	require.Equal(t, exprStructuralHash(expr(half)), exprStructuralHash(expr(again)))
	for _, other := range []*planpb.Function{ninety, desc} {
		require.False(t, exprStructuralEqual(expr(half), expr(other)))
		require.NotEqual(t, exprStructuralHash(expr(half)), exprStructuralHash(expr(other)))
	}

	sep := findFunctionByName(t, "select group_concat(n_name separator '|') from nation", NameGroupConcat)
	comma := findFunctionByName(t, "select group_concat(n_name) from nation", NameGroupConcat)
	require.False(t, exprStructuralEqual(expr(sep), expr(comma)))
}

// The plan walkers reach the expressions of a configuration.
func TestVisitExprTreeVisitsAggregateConfig(t *testing.T) {
	param := &planpb.Expr{Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 3}}}
	fn := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{
		Func: &planpb.ObjectRef{ObjName: NameQuantileExactWeighted},
		Args: []*planpb.Expr{makePlan2Int64ConstExprWithType(1)},
		AggConfig: &planpb.AggregateConfig{Kind: &planpb.AggregateConfig_QuantileExactWeighted{
			QuantileExactWeighted: &planpb.QuantileExactWeightedConfig{Level: param},
		}},
	}}}
	found := false
	require.NoError(t, planpb.VisitExprTree(fn, func(e *planpb.Expr) error {
		found = found || e == param
		return nil
	}))
	require.True(t, found)
	require.True(t, preparedExprContainsParam(fn))
}

func vectorMatmulTestID(t *testing.T) int64 {
	t.Helper()
	return function.EncodeOverloadID(function.VECTOR_MATMUL, 0)
}
