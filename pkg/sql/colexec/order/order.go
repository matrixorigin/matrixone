// Copyright 2021 Matrix Origin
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

package order

import (
	"bytes"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/compare"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sort"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "order"

func (ctr *container) appendBatch(proc *process.Process, bat *batch.Batch) (enoughToSend bool, err error) {
	s1, s2 := 0, bat.Size()
	if ctr.batWaitForSort != nil {
		s1 = ctr.batWaitForSort.Size()
	}
	all := s1 + s2

	ctr.batWaitForSort, err = ctr.batWaitForSort.AppendWithCopy(proc.Ctx, proc.Mp(), bat)
	if err != nil {
		return false, err
	}
	return all >= maxBatchSizeToSort, nil
}

func (ctr *container) sortAndSend(proc *process.Process, result *vm.CallResult) (err error) {
	if ctr.batWaitForSort != nil {
		for i := range ctr.sortExprExecutor {
			ctr.sortVectors[i], err = ctr.sortExprExecutor[i].Eval(proc, []*batch.Batch{ctr.batWaitForSort}, nil)
			if err != nil {
				return err
			}
		}

		if cap(ctr.resultOrderList) >= ctr.batWaitForSort.RowCount() {
			ctr.resultOrderList = ctr.resultOrderList[:ctr.batWaitForSort.RowCount()]
		} else {
			ctr.resultOrderList = make([]int64, ctr.batWaitForSort.RowCount())
		}

		for i := range ctr.resultOrderList {
			ctr.resultOrderList[i] = int64(i)
		}

		for i, cmp := range ctr.compares {
			if cmp != nil {
				cmp.Set(0, ctr.sortVectors[i])
			}
		}
		sort.SortByVectorsWithComparators(ctr.resultOrderList, ctr.sortVectors, ctr.desc, ctr.nullsLast, ctr.compareRows)
		for _, cmp := range ctr.compares {
			if cmp != nil {
				cmp.Set(0, nil)
			}
		}

		// The selectors are a permutation of [0, rowCount). If they are still
		// increasing, the order did not change and there is nothing to copy.
		if !slices.IsSorted(ctr.resultOrderList) {
			if err = ctr.batWaitForSort.Shuffle(ctr.resultOrderList, proc.Mp()); err != nil {
				return err
			}
		}
	}
	ctr.rbat = ctr.batWaitForSort
	result.Batch = ctr.rbat
	ctr.batWaitForSort = nil
	return nil
}

// TakeOutput transfers the most recent sorted run to a consumer that retains it
// across calls. The caller frees the batch when this returns true.
func (order *Order) TakeOutput(bat *batch.Batch) bool {
	if bat == nil || bat != order.ctr.rbat {
		return false
	}
	order.ctr.rbat = nil
	return true
}

func (order *Order) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	ap := order
	buf.WriteString(": τ([")
	for i, f := range ap.OrderBySpec {
		if i > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString(f.String())
	}
	buf.WriteString("])")
}

func (order *Order) OpType() vm.OpType {
	return vm.Order
}

func (order *Order) Prepare(proc *process.Process) (err error) {
	if order.OpAnalyzer == nil {
		order.OpAnalyzer = process.NewAnalyzer(order.GetIdx(), order.IsFirst, order.IsLast, "order")
	} else {
		order.OpAnalyzer.Reset()
	}

	ctr := &order.ctr
	if len(ctr.desc) == 0 {
		ctr.desc = make([]bool, len(order.OrderBySpec))
		ctr.nullsLast = make([]bool, len(order.OrderBySpec))
		ctr.sortVectors = make([]*vector.Vector, len(order.OrderBySpec))
		for i, f := range order.OrderBySpec {
			ctr.desc[i] = f.Flag&pbplan.OrderBySpec_DESC != 0
			if f.Flag&pbplan.OrderBySpec_NULLS_FIRST != 0 {
				order.ctr.nullsLast[i] = false
			} else if f.Flag&pbplan.OrderBySpec_NULLS_LAST != 0 {
				order.ctr.nullsLast[i] = true
			} else {
				order.ctr.nullsLast[i] = order.ctr.desc[i]
			}
		}

		ctr.sortVectors = make([]*vector.Vector, len(order.OrderBySpec))
		ctr.sortExprExecutor = make([]colexec.ExpressionExecutor, len(order.OrderBySpec))
		for i := range ctr.sortVectors {
			ctr.sortExprExecutor[i], err = colexec.NewExpressionExecutor(proc, order.OrderBySpec[i].Expr)
			if err != nil {
				return err
			}
		}
		for i, spec := range order.OrderBySpec {
			if spec.Collation == "" {
				continue
			}
			if ctr.compares == nil {
				ctr.compares = make([]compare.Compare, len(order.OrderBySpec))
				ctr.compareRows = make([]func(int64, int64) int, len(order.OrderBySpec))
			}
			cmp := compare.NewOrderWithCollation(
				vector.ProtoTypeToType(spec.Expr.Typ), ctr.desc[i], ctr.nullsLast[i], spec.Collation)
			ctr.compares[i] = cmp
			ctr.compareRows[i] = func(a, b int64) int { return cmp.Compare(0, 0, a, b) }
		}
	}

	return nil
}

func (order *Order) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := order.OpAnalyzer

	ctr := &order.ctr
	if ctr.rbat != nil {
		ctr.rbat.Clean(proc.GetMPool())
		ctr.rbat = nil
	}

	if ctr.state == vm.Build {
		for {
			input, err := vm.ChildrenCall(order.GetChildren(0), proc, analyzer)
			if err != nil {
				return vm.CancelResult, err
			}
			if input.Batch == nil {
				ctr.state = vm.Eval
				break
			}
			if input.Batch.IsEmpty() {
				continue
			}

			enoughToSend, err := ctr.appendBatch(proc, input.Batch)
			if err != nil {
				return vm.CancelResult, err
			}

			if enoughToSend {
				err := ctr.sortAndSend(proc, &input)
				if err != nil {
					return vm.CancelResult, err
				}
				return input, nil
			}
		}
	}

	result := vm.NewCallResult()
	if ctr.state == vm.Eval {
		err := ctr.sortAndSend(proc, &result)
		if err != nil {
			return vm.CancelResult, err
		}
		ctr.state = vm.End
		return result, nil
	}

	if ctr.state == vm.End {
		return vm.CancelResult, nil
	}

	panic("bug")
}
