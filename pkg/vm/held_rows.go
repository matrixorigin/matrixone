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

// WholeInputReader is implemented by operators that read a child to its end
// whatever its rows are, return nothing before that, and have the same result
// and memory use however the rows are split into batches.
type WholeInputReader interface {
	ReadsWholeInput(child int) bool
}

// RowHolder is implemented by operators that may return rows later than they
// have them and in other batches, and by operators that hand on or drop every
// input row, never stop early by themselves and treat a row the same in every
// batch: those pass the permission to their child.
// SetMayHoldRows is called each time the parent is prepared.
type RowHolder interface {
	SetMayHoldRows(allowed bool)
}

// configureHeldRows tells op's children whether they may hold rows back. An
// operator that implements neither interface forbids it for its children.
func configureHeldRows(op Operator) {
	reader, whole := op.(WholeInputReader)
	for i, child := range op.GetOperatorBase().Children {
		SetChildMayHoldRows(op, i, whole && hashJoinIn(child) && reader.ReadsWholeInput(i))
	}
}

// hashJoinIn reports whether op or an operator below it in its pipeline is a hash
// join. Only a join does so much for each batch that fewer of them are worth a copy
// of the rows; without one, a query that counts many columns gets slower.
func hashJoinIn(op Operator) bool {
	for op.OpType() != HashJoin {
		if op.GetOperatorBase().NumChildren() == 0 {
			return false
		}
		op = op.GetOperatorBase().GetChildren(0)
	}
	return true
}

// SetChildMayHoldRows passes the permission to one child of op.
func SetChildMayHoldRows(op Operator, child int, allowed bool) {
	if holder, ok := op.GetOperatorBase().GetChildren(child).(RowHolder); ok {
		holder.SetMayHoldRows(allowed)
	}
}
