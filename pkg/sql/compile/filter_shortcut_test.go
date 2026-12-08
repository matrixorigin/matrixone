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

	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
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
	safeSource := func() vm.Operator {
		return newFilterShortcutTestOperator(vm.TableFunction)
	}
	recursiveSource := func() vm.Operator {
		return newFilterShortcutTestOperator(vm.MergeRecursive)
	}

	require.False(t, canSkipFilterChildInput(nil))
	require.True(t, canSkipFilterChildInput(safeSource()))
	require.True(t, canSkipFilterChildInput(newFilterShortcutTestOperator(vm.Projection, safeSource())))
	require.False(t, canSkipFilterChildInput(recursiveSource()))
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(vm.MergeCTE)))
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(vm.Merge)))

	// Every leaf must be proven safe. In particular, a safe first child must
	// not hide a recursive sibling in a multi-input operator.
	require.False(t, canSkipFilterChildInput(newFilterShortcutTestOperator(
		vm.Product, safeSource(), recursiveSource())))
	require.True(t, canSkipFilterChildInput(newFilterShortcutTestOperator(
		vm.Product, safeSource(), safeSource())))
}
