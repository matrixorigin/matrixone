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
				// last batch
				result.Batch = ctr.inbat
				err := apply.Source.ApplyEnd(proc)
				if err != nil {
					return result, err
				}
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

		err = ctr.probe(apply, proc, &result, analyzer)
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
	selected := ctr.sels[:rowCount]
	for i := range selected {
		selected[i] = int64(i)
	}
	inputs := []*batch.Batch{ctr.conditionLeft, right}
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
