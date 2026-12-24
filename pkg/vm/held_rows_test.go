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

package vm

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// heldRowsOp reads its whole input and hands the permission on to its child.
type heldRowsOp struct {
	unusedMethods
	OperatorBase
	typ     OpType
	allowed bool
}

type unusedMethods struct{ Operator }

func (op *heldRowsOp) GetOperatorBase() *OperatorBase { return &op.OperatorBase }
func (op *heldRowsOp) OpType() OpType                 { return op.typ }
func (op *heldRowsOp) ReadsWholeInput(int) bool       { return true }
func (op *heldRowsOp) SetMayHoldRows(allowed bool) {
	op.allowed = allowed
	if op.NumChildren() > 0 {
		SetChildMayHoldRows(op, 0, allowed)
	}
}

// Without a join, a copy of the rows costs more than fewer batches save.
func TestRowsAreHeldOnlyBelowAHashJoin(t *testing.T) {
	for _, tc := range []struct {
		types []OpType // from the top to the scan
		want  bool
	}{
		{[]OpType{Group, TableScan}, false},
		{[]OpType{Group, Projection, Filter, TableScan}, false},
		{[]OpType{Group, HashJoin, TableScan}, true},
		{[]OpType{Group, Projection, Filter, HashJoin, Filter, TableScan}, true},
	} {
		var top, last *heldRowsOp
		for _, typ := range tc.types {
			op := &heldRowsOp{typ: typ}
			if top == nil {
				top = op
			} else {
				last.AppendChild(op)
			}
			last = op
		}
		last.allowed = !tc.want // it is set on each prepare
		configureHeldRows(top)
		require.Equal(t, tc.want, last.allowed, tc.types)
	}
}
