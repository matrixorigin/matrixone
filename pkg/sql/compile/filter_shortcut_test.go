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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

type filterShortcutTestOperator struct {
	colexec.MockOperator
	opType vm.OpType
}

func (op *filterShortcutTestOperator) OpType() vm.OpType {
	return op.opType
}

func newFilterShortcutTestOperator(opType vm.OpType, children ...vm.Operator) *filterShortcutTestOperator {
	op := &filterShortcutTestOperator{MockOperator: *colexec.NewMockOperator(), opType: opType}
	for _, child := range children {
		op.AppendChild(child)
	}
	return op
}

func TestCanSkipFilterChildInput(t *testing.T) {
	literal := func() *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_I64Val{I64Val: 1},
		}}}
	}
	safeSource := func() *table_function.TableFunction {
		return &table_function.TableFunction{
			FuncName: "generate_series",
			Args:     []*plan.Expr{literal(), literal()},
		}
	}
	recursiveSource := func() vm.Operator {
		return newFilterShortcutTestOperator(vm.MergeRecursive)
	}

	require.False(t, canSkipFilterChildInput(nil))
	require.True(t, canSkipFilterChildInput(safeSource()))
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(vm.Projection, safeSource())))
	require.False(t, canSkipFilterChildInput(recursiveSource()))
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(vm.MergeCTE)))
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(vm.Merge)))
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(
		vm.Product, safeSource(), recursiveSource())))
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(
		vm.Product, safeSource(), safeSource())))

	nonLiteralArg := safeSource()
	nonLiteralArg.Args[0] = &plan.Expr{}
	require.False(t, canSkipFilterChildInput(nonLiteralArg))
	nullArg := safeSource()
	nullArg.Args[0].GetLit().Isnull = true
	require.False(t, canSkipFilterChildInput(nullArg))
	stringArg := safeSource()
	stringArg.Args[0] = &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
		Value: &plan.Literal_Sval{Sval: "2020-01-01"},
	}}}
	require.False(t, canSkipFilterChildInput(stringArg))
	zeroStep := safeSource()
	zero := literal()
	zero.GetLit().Value = &plan.Literal_I64Val{I64Val: 0}
	zeroStep.Args = append(zeroStep.Args, zero)
	require.False(t, canSkipFilterChildInput(zeroStep))
	numericStep := safeSource()
	numericStep.Args = append(numericStep.Args, literal())
	require.True(t, canSkipFilterChildInput(numericStep))
	noArgs := safeSource()
	noArgs.Args = nil
	require.False(t, canSkipFilterChildInput(noArgs))
	literalLimit := safeSource()
	literalLimit.Limit = literal()
	require.False(t, canSkipFilterChildInput(literalLimit))
	nonLiteralLimit := safeSource()
	nonLiteralLimit.Limit = &plan.Expr{}
	require.False(t, canSkipFilterChildInput(nonLiteralLimit))
	otherFunction := safeSource()
	otherFunction.FuncName = "unnest"
	require.False(t, canSkipFilterChildInput(otherFunction))
	withChild := safeSource()
	withChild.AppendChild(safeSource())
	require.False(t, canSkipFilterChildInput(withChild))
}
