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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// An aggregate call's arguments are its data arguments and its
// configuration: GROUP_CONCAT's separator, a percentile's fraction,
// quantileExactWeighted's level, vector_matmul's topk, queries and options,
// the ewm statistics' decay and policy. The binder resolves the call with all
// of them, then moves the configuration into the function's typed
// AggregateConfig (SplitAggregateConfig). From then on Args are the data
// arguments, so a rule that rebinds the function by name and Args resolves
// the same overload; the catalog accepts both shapes.

// DeepCopyAggregateConfig returns a copy of cfg that shares nothing with it.
func DeepCopyAggregateConfig(cfg *plan.AggregateConfig) *plan.AggregateConfig {
	if cfg == nil {
		return nil
	}
	return proto.Clone(cfg).(*plan.AggregateConfig)
}

// aggregateFunctionID is the function id of an aggregate call.
func aggregateFunctionID(fn *plan.Function) int32 {
	fid, _ := function.DecodeOverloadID(int64(uint64(fn.Func.Obj) & function.DistinctMask))
	return fid
}

// ewmValueArgCount is the number of value arguments of an ewm statistic; its
// configuration follows them.
func ewmValueArgCount(fid int32) int {
	if fid == function.EWM_COV || fid == function.EWM_CORR {
		return 2
	}
	return 1
}

// splitAggregateConfig moves the configuration arguments of a bound
// aggregate call into fn.AggConfig. A call without a configuration is left
// as it is. A user call that lacks its configuration is an error, with the
// message the binder gives for it.
func SplitAggregateConfig(ctx context.Context, fn *plan.Function) error {
	if fn == nil || fn.Func == nil || fn.AggConfig != nil {
		return nil
	}
	name := fn.Func.ObjName
	args := fn.Args
	switch fid := aggregateFunctionID(fn); fid {
	case function.GROUP_CONCAT:
		// The parser always gives the separator, last.
		if len(args) < 2 {
			return moerr.NewSyntaxError(ctx, "group_concat requires arguments")
		}
		separator, err := groupConcatSeparator(ctx, args[len(args)-1])
		if err != nil {
			return err
		}
		fn.Args = args[:len(args)-1]
		fn.AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_GroupConcat{
			GroupConcat: &plan.GroupConcatConfig{Separator: separator},
		}}

	case function.APPROX_PERCENTILE, function.PERCENTILE_CONT, function.PERCENTILE_DISC:
		if len(args) != 2 {
			return moerr.NewInvalidInputf(ctx, "%s requires a value and percentile argument", name)
		}
		fn.Args = args[:1]
		fn.AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_Percentile{
			Percentile: &plan.PercentileConfig{Fraction: args[1]},
		}}

	case function.QUANTILE_EXACT_WEIGHTED:
		if len(args) != 3 {
			return moerr.NewInvalidInputf(ctx,
				"%s requires a value, a weight, and a level argument", name)
		}
		fn.Args = args[:2]
		fn.AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_QuantileExactWeighted{
			QuantileExactWeighted: &plan.QuantileExactWeightedConfig{Level: args[2]},
		}}

	case function.VECTOR_MATMUL:
		if len(args) != 4 && len(args) != 5 {
			return moerr.NewInvalidInputf(ctx, "vector_matmul requires 4 or 5 arguments, got %d", len(args))
		}
		cfg := &plan.VectorMatmulConfig{Topk: args[0], Queries: args[3]}
		if len(args) == 5 {
			cfg.Options = args[4]
		}
		fn.Args = []*plan.Expr{args[1], args[2]}
		fn.AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_VectorMatmul{VectorMatmul: cfg}}

	case function.EWM_MEAN, function.EWM_VAR, function.EWM_STD, function.EWM_COV, function.EWM_CORR:
		values := ewmValueArgCount(fid)
		if len(args) <= values {
			return moerr.NewInvalidInput(ctx,
				"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
		}
		fn.Args = args[:values]
		fn.AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_Ewm{
			Ewm: &plan.EwmConfig{Args: args[values:]},
		}}
	}
	return nil
}

// groupConcatSeparator is the separator literal of a GROUP_CONCAT call; NULL
// is the empty separator.
func groupConcatSeparator(ctx context.Context, expr *plan.Expr) (string, error) {
	// LISTAGG's delimiter may come cast to the separator's type.
	for expr.GetF() != nil && expr.GetF().Func.GetObjName() == "cast" && len(expr.GetF().Args) > 0 {
		expr = expr.GetF().Args[0]
	}
	lit := expr.GetLit()
	if lit == nil {
		if isNullExpr(expr) {
			return "", nil
		}
		return "", moerr.NewInternalError(ctx, "invalid group_concat separator")
	}
	if lit.Isnull {
		return "", nil
	}
	return lit.GetSval(), nil
}

// AggregateCallArgs returns the arguments of the call an aggregate was bound
// from: its data arguments with its configuration back in place. An ordered
// GROUP_CONCAT has no such flat form; it returns its data arguments.
func AggregateCallArgs(fn *plan.Function) []*plan.Expr {
	cfg := fn.GetAggConfig()
	if cfg == nil {
		return fn.Args
	}
	args := make([]*plan.Expr, 0, len(fn.Args)+3)
	switch k := cfg.Kind.(type) {
	case *plan.AggregateConfig_GroupConcat:
		args = append(args, fn.Args...)
		if k.GroupConcat.ConcatArgCount == 0 {
			args = append(args, makePlan2StringConstExprWithType(k.GroupConcat.Separator))
		}
	case *plan.AggregateConfig_Percentile:
		args = append(append(args, fn.Args...), k.Percentile.Fraction)
	case *plan.AggregateConfig_QuantileExactWeighted:
		args = append(append(args, fn.Args...), k.QuantileExactWeighted.Level)
	case *plan.AggregateConfig_VectorMatmul:
		args = append(args, k.VectorMatmul.Topk)
		args = append(args, fn.Args...)
		args = append(args, k.VectorMatmul.Queries)
		if k.VectorMatmul.Options != nil {
			args = append(args, k.VectorMatmul.Options)
		}
	case *plan.AggregateConfig_Ewm:
		args = append(append(args, fn.Args...), k.Ewm.Args...)
	default:
		return fn.Args
	}
	return args
}

// aggregateConfigExprs returns the expressions of an aggregate's
// configuration.
func aggregateConfigExprs(cfg *plan.AggregateConfig) []*plan.Expr {
	switch k := cfg.GetKind().(type) {
	case *plan.AggregateConfig_Percentile:
		return []*plan.Expr{k.Percentile.Fraction}
	case *plan.AggregateConfig_QuantileExactWeighted:
		return []*plan.Expr{k.QuantileExactWeighted.Level}
	case *plan.AggregateConfig_VectorMatmul:
		exprs := []*plan.Expr{k.VectorMatmul.Topk, k.VectorMatmul.Queries}
		if k.VectorMatmul.Options != nil {
			exprs = append(exprs, k.VectorMatmul.Options)
		}
		return exprs
	case *plan.AggregateConfig_Ewm:
		return k.Ewm.Args
	}
	return nil
}

// aggregateConfigOrdersInput reports whether an aggregate's configuration
// orders its input: a GROUP_CONCAT ORDER BY, or a percentile's WITHIN GROUP.
func aggregateConfigOrdersInput(fn *plan.Function) bool {
	switch k := fn.GetAggConfig().GetKind().(type) {
	case *plan.AggregateConfig_GroupConcat:
		return k.GroupConcat.ConcatArgCount > 0
	case *plan.AggregateConfig_Percentile:
		return k.Percentile.WithinGroup
	}
	return false
}

// isGroupConcatOrdered reports whether a GROUP_CONCAT call has an ORDER BY.
func isGroupConcatOrdered(fn *plan.Function) bool {
	gc := fn.GetAggConfig().GetGroupConcat()
	return gc != nil && gc.ConcatArgCount > 0
}

// aggregateConfigEqual reports whether two aggregate configurations are the
// same.
func aggregateConfigEqual(a, b *plan.AggregateConfig) bool {
	if a == nil || b == nil {
		return a == b
	}
	return proto.Equal(a, b)
}
