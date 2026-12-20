// Copyright 2024 Matrix Origin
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

package apply

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "apply"

func (apply *Apply) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	switch apply.ApplyType {
	case CROSS:
		buf.WriteString(": cross apply ")
	case OUTER:
		buf.WriteString(": outer apply ")
	}
}

func (apply *Apply) OpType() vm.OpType {
	return vm.Apply
}

func (apply *Apply) Prepare(proc *process.Process) (err error) {
	if apply.OpAnalyzer == nil {
		apply.OpAnalyzer = process.NewAnalyzer(apply.GetIdx(), apply.IsFirst, apply.IsLast, "apply")
	} else {
		apply.OpAnalyzer.Reset()
	}

	if apply.ctr.sels == nil {
		apply.ctr.sels = make([]int64, 0)
	}

	if apply.Source == nil {
		if apply.TableFunction != nil {
			apply.Source = apply.TableFunction
		} else if apply.IndexSearchScan != nil {
			source := NewVectorSource(apply.IndexSearchScan, apply.VectorAttrs, apply.Typs).(*vectorSource)
			apply.Source = source
		}
	}
	if source, ok := apply.Source.(*vectorSource); ok {
		source.txnOffset = apply.TxnOffset
		source.membershipSpec = apply.MembershipSpec
	}
	if apply.Source == nil {
		return moerr.NewInvalidState(proc.Ctx, "apply operator missing parameterized source")
	}
	if len(apply.Conditions) > 0 && len(apply.ctr.conditionExecutors) == 0 {
		seen := make(map[int32]struct{})
		var columns []conditionColumn
		for _, condition := range apply.Conditions {
			if err := plan.VisitExprTree(condition, func(expr *plan.Expr) error {
				col := expr.GetCol()
				if col == nil || col.RelPos != 0 {
					return nil
				}
				if _, ok := seen[col.ColPos]; !ok {
					seen[col.ColPos] = struct{}{}
					columns = append(columns, conditionColumn{pos: col.ColPos})
				}
				return nil
			}); err != nil {
				return err
			}
		}
		apply.ctr.conditionExecutors, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, apply.Conditions)
		if err != nil {
			return err
		}
		apply.ctr.conditionColumns = columns
	}

	apply.ctr.preserveSourceBatch = false
	if source, ok := apply.Source.(interface{ ApplyPreserveBatch() bool }); ok {
		apply.ctr.preserveSourceBatch = source.ApplyPreserveBatch()
	}
	err = apply.Source.ApplyPrepare(proc)
	if err != nil {
		return
	}
	apply.ctr.batchSource = nil
	if source, ok := apply.Source.(BatchAppliedSource); ok && source.ApplyBatch() {
		apply.ctr.batchSource = source
	}
	return
}

func (apply *Apply) Call(proc *process.Process) (vm.CallResult, error) {
	if apply.Source == nil {
		return vm.CancelResult, moerr.NewInvalidState(proc.Ctx, "apply operator missing parameterized source")
	}

	analyzer := apply.OpAnalyzer

	input := vm.NewCallResult()
	result := vm.NewCallResult()
	var err error
	ctr := &apply.ctr
	for {
		if ctr.inbat == nil {
			input, err = vm.ChildrenCall(apply.GetChildren(0), proc, analyzer)
			if err != nil {
				return result, err
			}
			if input.Status == vm.ExecYield {
				return input, nil
			}
			ctr.inbat = input.Batch
			if ctr.inbat == nil {
				result.Batch = nil
				result.Status = vm.ExecStop
				err := apply.Source.ApplyEnd(proc)
				if err != nil {
					return result, err
				}
				return result, nil
			}
			if ctr.inbat.Last() {
				// The end of a round of a recursive CTE. It has no rows to apply,
				// and the next round follows, so the source goes on.
				result.Batch = ctr.inbat
				ctr.inbat = nil
				return result, nil
			}
			if ctr.inbat.IsEmpty() {
				ctr.inbat = nil
				continue
			}
			ctr.batIdx = 0
			ctr.tfFinish = true
			if err = apply.Source.ApplyArgsEval(ctr.inbat, proc); err != nil {
				return result, err
			}
			if ctr.batchSource != nil {
				if err = ctr.startBatch(apply, proc); err != nil {
					return result, err
				}
			}
		}
		if ctr.rbat == nil {
			ctr.rbat = batch.NewWithSize(len(apply.Result))
			for i, rp := range apply.Result {
				if rp.Rel == 0 {
					ctr.rbat.Vecs[i] = vector.NewVec(*ctr.inbat.Vecs[rp.Pos].GetType(), proc.Mp())
				} else {
					ctr.rbat.Vecs[i] = vector.NewVec(apply.Typs[rp.Pos], proc.Mp())
				}
			}
		} else {
			ctr.rbat.CleanOnlyData()
		}

		if ctr.batchSource != nil {
			err = ctr.probeBatch(apply, proc, &result)
		} else {
			err = ctr.probe(apply, proc, &result, analyzer)
		}
		if err != nil {
			return result, err
		}

		return result, nil

	}
}

func (ctr *container) probe(ap *Apply, proc *process.Process, result *vm.CallResult, analyzer process.Analyzer) error {
	inbat := ctr.inbat
	count := inbat.RowCount()
	tfResult := vm.NewCallResult()
	var err error
	for i := ctr.batIdx; i < count; i++ {
		if ctr.tfFinish {
			ctr.conditionRowBound = false
			err = ap.Source.ApplyStart(i, proc, analyzer)
			ctr.tfNull = true
			if err != nil {
				return err
			}
			ctr.tfFinish = false
		}
		for {
			tfResult, err = ap.Source.ApplyCall(proc)
			if err != nil {
				return err
			}
			if tfResult.Batch.IsDone() {
				if ap.ApplyType == OUTER && ctr.tfNull {
					for j, rp := range ap.Result {
						if rp.Rel == 0 {
							err = ctr.rbat.Vecs[j].UnionOne(ctr.inbat.Vecs[rp.Pos], int64(i), proc.Mp())
						} else {
							err = vector.AppendAny(ctr.rbat.Vecs[j], nil, true, proc.Mp())
						}
						if err != nil {
							return err
						}
					}
					ctr.rbat.SetRowCount(ctr.rbat.RowCount() + 1)
				}
				ctr.tfFinish = true
				break
			}
			selected, err := ctr.selectRows(tfResult.Batch, i, proc)
			if err != nil {
				return err
			}
			rowCountIncrease := len(selected)
			if rowCountIncrease == 0 {
				continue
			}
			ctr.tfNull = false
			for j, rp := range ap.Result {
				if rp.Rel == 0 {
					err = ctr.rbat.Vecs[j].UnionMulti(ctr.inbat.Vecs[rp.Pos], int64(i), rowCountIncrease, proc.Mp())
				} else {
					err = ctr.rbat.Vecs[j].Union(tfResult.Batch.Vecs[rp.Pos], selected, proc.Mp())
				}
				if err != nil {
					return err
				}
			}
			ctr.rbat.SetRowCount(ctr.rbat.RowCount() + rowCountIncrease)
			if ctr.preserveSourceBatch || ctr.rbat.RowCount() >= colexec.DefaultBatchSize {
				ctr.batIdx = i
				break
			}
		}
		if !ctr.tfFinish {
			break
		}
	}
	if ctr.tfFinish {
		ctr.inbat = nil
	}
	result.Batch = ctr.rbat
	return nil
}

// startBatch starts the source's invocations for every row of inbat.
func (ctr *container) startBatch(ap *Apply, proc *process.Process) error {
	if err := ctr.batchSource.ApplyBatchStart(ctr.inbat, proc); err != nil {
		return err
	}
	ctr.batchLive, ctr.batIdx = true, 0
	if ap.ApplyType == OUTER {
		n := ctr.inbat.RowCount()
		if cap(ctr.matched) < n {
			ctr.matched = make([]bool, n)
		}
		ctr.matched = ctr.matched[:n]
		clear(ctr.matched)
	}
	return nil
}

// probeBatch is probe for a batch source: it joins each output batch of the
// source to the left rows that produced it. Once every invocation has
// ended, OUTER APPLY adds the left rows that produced no row, NULL
// extended; batIdx is the next left row to look at.
func (ctr *container) probeBatch(ap *Apply, proc *process.Process, result *vm.CallResult) error {
	mp := proc.Mp()
	for ctr.batchLive && ctr.rbat.RowCount() == 0 {
		right, src, err := ctr.batchSource.ApplyBatchCall(proc)
		if err != nil {
			return err
		}
		if right == nil {
			ctr.batchLive = false
			break
		}
		selected, err := ctr.selectBatchRows(right, src, proc)
		if err != nil {
			return err
		}
		ctr.leftRows = ctr.leftRows[:0]
		for _, r := range selected {
			ctr.leftRows = append(ctr.leftRows, src[r])
		}
		for j, rp := range ap.Result {
			if rp.Rel == 0 {
				err = ctr.rbat.Vecs[j].Union(ctr.inbat.Vecs[rp.Pos], ctr.leftRows, mp)
			} else {
				err = ctr.rbat.Vecs[j].Union(right.Vecs[rp.Pos], selected, mp)
			}
			if err != nil {
				return err
			}
		}
		ctr.rbat.SetRowCount(ctr.rbat.RowCount() + len(selected))
		if ap.ApplyType == OUTER {
			for _, r := range ctr.leftRows {
				ctr.matched[r] = true
			}
		}
	}
	if !ctr.batchLive {
		count := ctr.inbat.RowCount()
		if ap.ApplyType == OUTER {
			for ; ctr.batIdx < count && ctr.rbat.RowCount() < colexec.DefaultBatchSize; ctr.batIdx++ {
				if ctr.matched[ctr.batIdx] {
					continue
				}
				for j, rp := range ap.Result {
					var err error
					if rp.Rel == 0 {
						err = ctr.rbat.Vecs[j].UnionOne(ctr.inbat.Vecs[rp.Pos], int64(ctr.batIdx), mp)
					} else {
						err = vector.AppendAny(ctr.rbat.Vecs[j], nil, true, mp)
					}
					if err != nil {
						return err
					}
				}
				ctr.rbat.SetRowCount(ctr.rbat.RowCount() + 1)
			}
		} else {
			ctr.batIdx = count
		}
		if ctr.batIdx == count {
			ctr.inbat = nil
		}
	}
	result.Batch = ctr.rbat
	return nil
}

// selectBatchRows is selectRows for rows of many left rows: src[i] is the
// left row of right row i.
func (ctr *container) selectBatchRows(right *batch.Batch, src []int64, proc *process.Process) ([]int64, error) {
	rowCount := right.RowCount()
	if rowCount == 0 || len(ctr.conditionExecutors) == 0 {
		return ctr.identity(rowCount), nil
	}
	if ctr.conditionGather == nil {
		ctr.conditionGather = batch.NewWithSize(ctr.inbat.VectorCount())
		for _, col := range ctr.conditionColumns {
			ctr.conditionGather.Vecs[col.pos] = vector.NewVec(*ctr.inbat.Vecs[col.pos].GetType(), proc.Mp())
		}
	}
	for _, col := range ctr.conditionColumns {
		vec := ctr.conditionGather.Vecs[col.pos]
		vec.CleanOnlyData()
		if err := vec.Union(ctr.inbat.Vecs[col.pos], src, proc.Mp()); err != nil {
			return nil, err
		}
	}
	ctr.conditionGather.SetRowCount(rowCount)
	return ctr.filter(proc, []*batch.Batch{ctr.conditionGather, right}, rowCount)
}

func (ctr *container) identity(n int) []int64 {
	for len(ctr.sels) < n {
		ctr.sels = append(ctr.sels, int64(len(ctr.sels)))
	}
	return ctr.sels[:n]
}

// selectRows returns right rows whose ON predicates all evaluate to TRUE.
func (ctr *container) selectRows(right *batch.Batch, leftRow int, proc *process.Process) ([]int64, error) {
	rowCount := right.RowCount()
	if rowCount == 0 {
		return nil, nil
	}
	for len(ctr.sels) < rowCount {
		ctr.sels = append(ctr.sels, int64(len(ctr.sels)))
	}
	if len(ctr.conditionExecutors) == 0 {
		return ctr.sels[:rowCount], nil
	}

	if err := ctr.bindConditionLeft(proc, leftRow, rowCount); err != nil {
		return nil, err
	}
	return ctr.filter(proc, []*batch.Batch{ctr.conditionLeft, right}, rowCount)
}

// filter returns the rows of inputs on which every ON condition is TRUE.
func (ctr *container) filter(proc *process.Process, inputs []*batch.Batch, rowCount int) ([]int64, error) {
	selected := ctr.identity(rowCount)
	for i := range selected {
		selected[i] = int64(i)
	}
	for _, executor := range ctr.conditionExecutors {
		vec, err := executor.Eval(proc, inputs, nil)
		if err != nil {
			return nil, err
		}
		if vec == nil || !vec.GetType().IsBoolean() {
			return nil, moerr.NewInvalidInput(proc.Ctx, "APPLY condition is not boolean")
		}
		values := vector.GenerateFunctionFixedTypeParameter[bool](vec)
		kept := selected[:0]
		for _, row := range selected {
			value, isNull := values.GetValue(uint64(row))
			if !isNull && value {
				kept = append(kept, row)
			}
		}
		selected = kept
		if len(selected) == 0 {
			break
		}
	}

	return selected, nil
}

// bindConditionLeft keeps the compiled column positions, materializing only
// referenced vectors. On later chunks of the same left row, only their logical
// lengths change.
func (ctr *container) bindConditionLeft(proc *process.Process, leftRow, rowCount int) error {
	if ctr.conditionLeft == nil {
		ctr.conditionLeft = batch.NewWithSize(ctr.inbat.VectorCount())
		for i := range ctr.conditionColumns {
			col := &ctr.conditionColumns[i]
			typ := *ctr.inbat.Vecs[col.pos].GetType()
			ctr.conditionLeft.Vecs[col.pos] = vector.NewConstNull(typ, 0, proc.Mp())
			col.set = vector.GetConstSetFunction(typ, proc.Mp())
		}
	}
	for _, col := range ctr.conditionColumns {
		vec := ctr.conditionLeft.Vecs[col.pos]
		if ctr.conditionRowBound {
			vec.SetLength(rowCount)
		} else if err := col.set(vec, ctr.inbat.Vecs[col.pos], int64(leftRow), rowCount); err != nil {
			return err
		}
	}
	ctr.conditionRowBound = true
	ctr.conditionLeft.SetRowCount(rowCount)
	return nil
}
