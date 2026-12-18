// Copyright 2022 Matrix Origin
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

package intersect

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "intersect"

func (intersect *Intersect) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": intersect ")
}

func (intersect *Intersect) OpType() vm.OpType {
	return vm.Intersect
}

func (intersect *Intersect) Prepare(proc *process.Process) error {
	var err error
	if intersect.OpAnalyzer == nil {
		intersect.OpAnalyzer = process.NewAnalyzer(intersect.GetIdx(), intersect.IsFirst, intersect.IsLast, "intersect")
	} else {
		intersect.OpAnalyzer.Reset()
	}

	intersect.ctr.hashTable, err = intersect.NewHashMap(proc)
	if err != nil {
		return err
	}
	intersect.ctr.iterator = intersect.ctr.hashTable.NewIterator()
	allocation, err := intersect.ExpressionAllocation(proc)
	if err != nil {
		return err
	}
	return intersect.ctr.keyEvaluator.Prepare(proc, intersect.KeyExprs, allocation)
}

func (intersect *Intersect) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := intersect.OpAnalyzer

	for {
		switch intersect.ctr.state {
		case build:
			done, err := intersect.buildHashTable(proc, analyzer, 1)
			if err != nil {
				return vm.CancelResult, err
			}
			if !done {
				return vm.CallResult{Status: vm.ExecYield}, nil
			}
			if intersect.ctr.hashTable != nil {
				analyzer.Alloc(intersect.ctr.hashTable.Size())
			}
			intersect.ctr.state = probe

		case probe:
			var err error
			isLast := false
			result := vm.NewCallResult()
			if isLast, err = intersect.probeHashTable(proc, analyzer, 0, &result); err != nil {
				result.Status = vm.ExecStop
				return result, err
			}
			if isLast {
				intersect.ctr.state = end
				if result.Batch != nil {
					return result, nil
				}
				continue
			}
			return result, nil

		case end:
			return vm.CancelResult, nil
		}
	}
}

// build hash table
func (intersect *Intersect) buildHashTable(proc *process.Process, analyzer process.Analyzer, idx int) (bool, error) {
	ctr := &intersect.ctr
	child, err := vm.GetChild(intersect, idx)
	if err != nil {
		return false, err
	}
	for {
		input, err := vm.ChildrenCall(child, proc, analyzer)
		if err != nil {
			return false, err
		}
		if input.Status == vm.ExecYield {
			return false, nil
		}

		// last batch of block
		if input.Batch == nil {
			break
		}

		// empty batch
		if input.Batch.IsEmpty() {
			continue
		}

		keyVecs, err := ctr.keyEvaluator.Eval(proc, input.Batch)
		if err != nil {
			return false, err
		}
		cnt := input.Batch.RowCount()
		for i := 0; i < cnt; i += hashmap.UnitLimit {
			rowcnt := ctr.hashTable.GroupCount()

			n := cnt - i
			if n > hashmap.UnitLimit {
				n = hashmap.UnitLimit
			}

			vs, zs, err := ctr.iterator.Insert(i, n, keyVecs)
			if err != nil {
				return false, err
			}

			ctr.unmatched, err = colexec.GrowSetOperationSlice(ctr.unmatched, int(ctr.hashTable.GroupCount()), proc.Mp(), &intersect.SetOperationAllocation)
			if err != nil {
				return false, err
			}
			for j, v := range vs {
				if zs[j] == 0 {
					continue
				}

				if v > rowcnt {
					ctr.unmatched[rowcnt] = true
					ctr.unmatchedCount++
					rowcnt++
				}
			}
		}
	}
	return true, nil
}

func (intersect *Intersect) probeHashTable(proc *process.Process, analyzer process.Analyzer, idx int, result *vm.CallResult) (bool, error) {
	ctr := &intersect.ctr
	if ctr.unmatchedCount == 0 && !intersect.SharedProbe {
		return true, nil
	}
	child, err := vm.GetChild(intersect, idx)
	if err != nil {
		return false, err
	}
	for {
		input, err := vm.ChildrenCall(child, proc, analyzer)
		if err != nil {
			return false, err
		}
		if input.Status == vm.ExecYield {
			*result = input
			return false, nil
		}

		// last batch of block
		if input.Batch == nil {
			return true, nil
		}

		// A shared producer serves other owners. Drain to EOF without any
		// further hashing, preserving yield, error and cancellation handling.
		if ctr.unmatchedCount == 0 || input.Batch.IsEmpty() {
			continue
		}

		if ctr.buf == nil {
			ctr.buf, err = intersect.NewBatch(proc, input.Batch)
			if err != nil {
				return false, err
			}
		}
		ctr.buf.CleanOnlyData()
		outMP, err := intersect.MP(proc)
		if err != nil {
			return false, err
		}
		keyVecs, err := ctr.keyEvaluator.Eval(proc, input.Batch)
		if err != nil {
			return false, err
		}
		needInsert, resetsNeedInsert := intersect.Scratch()
		cnt := input.Batch.RowCount()
		for i := 0; i < cnt; i += hashmap.UnitLimit {
			n := cnt - i
			if n > hashmap.UnitLimit {
				n = hashmap.UnitLimit
			}

			copy(needInsert, resetsNeedInsert)
			insertcnt := 0

			vs, zs, err := ctr.iterator.Find(i, n, keyVecs)
			if err != nil {
				return false, err
			}

			for j, v := range vs {

				// null value
				if zs[j] == 0 {
					continue
				}

				// not found
				if v == 0 {
					continue
				}

				// has been added into output batch
				if !ctr.unmatched[v-1] {
					continue
				}

				needInsert[j] = 1
				ctr.unmatched[v-1] = false
				ctr.unmatchedCount--
				insertcnt++
			}
			ctr.buf.AddRowCount(insertcnt)

			if insertcnt > 0 {
				for pos := range input.Batch.Vecs {
					if err := ctr.buf.Vecs[pos].UnionBatch(input.Batch.Vecs[pos], int64(i), insertcnt, needInsert, outMP); err != nil {
						return false, err
					}
				}
			}
			if ctr.unmatchedCount == 0 {
				break
			}
		}

		analyzer.Alloc(int64(ctr.buf.Size()))
		result.Batch = ctr.buf
		return ctr.unmatchedCount == 0 && !intersect.SharedProbe, nil
	}
}
