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

package compile

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// testOrderedGroupConcatConfig is the configuration of
// GROUP_CONCAT(a ORDER BY b): one concatenated argument and one order key.
func testOrderedGroupConcatConfig() *plan.AggregateConfig {
	return &plan.AggregateConfig{Kind: &plan.AggregateConfig_GroupConcat{
		GroupConcat: &plan.GroupConcatConfig{
			Separator:      ",",
			ConcatArgCount: 1,
			Order:          []*plan.GroupConcatOrderKey{{ArgIndex: 1, Flag: uint32(plan.OrderBySpec_ASC)}},
		},
	}}
}

// percentileConfigOf moves the percentile argument of a percentile call
// bound with BindFuncExprImplByPlanExpr into its configuration, as the
// binder does for a user call, and returns the configuration.
func percentileConfigOf(fn *plan.Function) *plan.PercentileConfig {
	if cfg := fn.GetAggConfig().GetPercentile(); cfg != nil {
		return cfg
	}
	cfg := &plan.PercentileConfig{Fraction: fn.Args[len(fn.Args)-1]}
	fn.Args = fn.Args[:len(fn.Args)-1]
	fn.AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_Percentile{Percentile: cfg}}
	return cfg
}

var testWindowAggregateIDs = map[string]int32{
	plan2.NameEwmMean: function.EWM_MEAN,
	plan2.NameEwmVar:  function.EWM_VAR,
	plan2.NameEwmStd:  function.EWM_STD,
	plan2.NameEwmCov:  function.EWM_COV,
	plan2.NameEwmCorr: function.EWM_CORR,
}

// splitTestCall gives a call the tests write with all its arguments and only
// its name the form the binder gives it: its id, and its configuration out
// of its arguments. A GROUP_CONCAT without a separator gets the default one,
// which the parser always supplies.
func splitTestCall(fn *plan.Function) error {
	if fn == nil || fn.Func == nil || fn.AggConfig != nil {
		return nil
	}
	name := strings.ToLower(fn.Func.ObjName)
	if fn.Func.Obj == 0 {
		if id, ok := function.AggregateIDByName(name); ok {
			fn.Func.Obj = id
		} else if fid, ok := testWindowAggregateIDs[name]; ok {
			fn.Func.Obj = function.EncodeOverloadID(fid, 0)
		}
	}
	if name == plan2.NameGroupConcat && len(fn.Args) == 1 {
		fn.AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_GroupConcat{
			GroupConcat: &plan.GroupConcatConfig{Separator: ","},
		}}
		return nil
	}
	return plan2.SplitAggregateConfig(context.Background(), fn)
}

func splitTestNode(node *plan.Node) error {
	for _, expr := range node.AggList {
		if err := splitTestCall(expr.GetF()); err != nil {
			return err
		}
	}
	for _, expr := range node.WinSpecList {
		if err := splitTestCall(expr.GetW().GetWindowFunc().GetF()); err != nil {
			return err
		}
	}
	return nil
}

func constructTestAggregateConfigWithError(
	fn *plan.Function, proc *process.Process,
) ([]*plan.Expr, []byte, error) {
	if err := splitTestCall(fn); err != nil {
		return nil, nil, err
	}
	return constructAggregateConfigWithError(fn, proc)
}

func constructTestAggregateConfig(fn *plan.Function, proc *process.Process) ([]*plan.Expr, []byte) {
	if err := splitTestCall(fn); err != nil {
		panic(err)
	}
	return constructAggregateConfig(fn, proc)
}

func preflightTestPercentileConfigs(node *plan.Node, proc *process.Process) error {
	if err := splitTestNode(node); err != nil {
		return err
	}
	return preflightPercentileConfigs(node, proc)
}

func validateTestAggregateConfigs(node *plan.Node, proc *process.Process) error {
	if err := splitTestNode(node); err != nil {
		return err
	}
	return validateAggregateConfigs(node, proc)
}

// constructTestEwmConfig evaluates an ewm call written with all its
// arguments.
func constructTestEwmConfig(fn *plan.Function, proc *process.Process) ([]*plan.Expr, []byte, error) {
	return constructTestAggregateConfigWithError(fn, proc)
}

// testAggObjectRef names a builtin aggregate with its name and its id, as
// the binder does; the rules read the id.
func testAggObjectRef(name string) *plan.ObjectRef {
	fid, _ := function.GetAggregateFunctionIdByName(name)
	return &plan.ObjectRef{ObjName: name, Obj: function.EncodeOverloadID(fid, 0)}
}
