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

package filter

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestRejectAllInputPruningAdmission(t *testing.T) {
	literal := func() *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_I64Val{I64Val: 1},
		}}}
	}
	column := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	safeSeries := func() *table_function.TableFunction {
		return &table_function.TableFunction{
			FuncName: "generate_series",
			Args:     []*plan.Expr{literal(), literal()},
		}
	}
	newValues := func() *value_scan.ValueScan {
		return &value_scan.ValueScan{NodeType: plan.Node_VALUE_SCAN}
	}

	require.False(t, vm.CanPruneInputForRejectAll(nil))
	require.False(t, vm.CanPruneInputForRejectAll(colexec.NewMockOperator()))
	require.True(t, vm.CanPruneInputForRejectAll(newValues()))
	wrongNodeType := newValues()
	wrongNodeType.NodeType = plan.Node_VALUE_SCAN + 1
	require.False(t, vm.CanPruneInputForRejectAll(wrongNodeType))
	unsafeValues := newValues()
	unsafeValues.ProjectList = []*plan.Expr{{}}
	require.False(t, vm.CanPruneInputForRejectAll(unsafeValues))

	pureProjection := &projection.Projection{ProjectList: []*plan.Expr{literal(), column}}
	pureProjection.AppendChild(newValues())
	require.True(t, vm.CanPruneInputForRejectAll(pureProjection))
	unsafeProjection := &projection.Projection{ProjectList: []*plan.Expr{{}}}
	unsafeProjection.AppendChild(newValues())
	require.False(t, vm.CanPruneInputForRejectAll(unsafeProjection))
	warningProjection := &projection.Projection{ValuesWarningRow: 1}
	warningProjection.AppendChild(newValues())
	require.False(t, vm.CanPruneInputForRejectAll(warningProjection))
	unknownChild := &projection.Projection{ProjectList: []*plan.Expr{column}}
	unknownChild.AppendChild(colexec.NewMockOperator())
	require.False(t, vm.CanPruneInputForRejectAll(unknownChild))

	require.True(t, vm.CanPruneInputForRejectAll(safeSeries()))
	nonLiteralArg := safeSeries()
	nonLiteralArg.Args[0] = &plan.Expr{}
	require.False(t, vm.CanPruneInputForRejectAll(nonLiteralArg))
	nullArg := safeSeries()
	nullArg.Args[0].GetLit().Isnull = true
	require.False(t, vm.CanPruneInputForRejectAll(nullArg))
	zeroStep := safeSeries()
	zero := literal()
	zero.GetLit().Value = &plan.Literal_I64Val{I64Val: 0}
	zeroStep.Args = append(zeroStep.Args, zero)
	require.False(t, vm.CanPruneInputForRejectAll(zeroStep))
	numericStep := safeSeries()
	numericStep.Args = append(numericStep.Args, literal())
	require.True(t, vm.CanPruneInputForRejectAll(numericStep))
	literalLimit := safeSeries()
	literalLimit.Limit = literal()
	require.False(t, vm.CanPruneInputForRejectAll(literalLimit))
	otherFunction := safeSeries()
	otherFunction.FuncName = "unnest"
	require.False(t, vm.CanPruneInputForRejectAll(otherFunction))
	withChild := safeSeries()
	withChild.AppendChild(newValues())
	require.False(t, vm.CanPruneInputForRejectAll(withChild))
}
