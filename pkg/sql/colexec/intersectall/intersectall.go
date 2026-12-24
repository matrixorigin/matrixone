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

package intersectall

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	Build = iota
	Probe
	End
)

const opName = "intersect_all"

func (intersectAll *IntersectAll) String(buf *bytes.Buffer) {
	if intersectAll.Except {
		buf.WriteString("except_all: except all ")
		return
	}
	buf.WriteString(opName)
	buf.WriteString(": intersect all ")
}

func (intersectAll *IntersectAll) OpType() vm.OpType {
	if intersectAll.Except {
		return vm.MinusAll
	}
	return vm.IntersectAll
}

func (intersectAll *IntersectAll) Prepare(proc *process.Process) error {
	var err error

	if intersectAll.OpAnalyzer == nil {
		intersectAll.OpAnalyzer = process.NewAnalyzer(intersectAll.GetIdx(), intersectAll.IsFirst, intersectAll.IsLast, intersectAll.OpType().String())
	} else {
		intersectAll.OpAnalyzer.Reset()
	}

	if intersectAll.ctr.hashTable, err = hashmap.NewStrHashMap(true, proc.Mp()); err != nil {
		return err
	}
	if len(intersectAll.ctr.inserted) == 0 {
		intersectAll.ctr.inserted = make([]uint8, hashmap.UnitLimit)
		intersectAll.ctr.resetInserted = make([]uint8, hashmap.UnitLimit)
	}
	return nil
}

// Call counts the right input once, then consumes at most one match per left row.
func (intersectAll *IntersectAll) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := intersectAll.OpAnalyzer
	var err error
	for {
		switch intersectAll.ctr.state {
		case Build:
			if err = intersectAll.build(proc, analyzer); err != nil {
				return vm.CancelResult, err
			}
			if intersectAll.ctr.hashTable != nil {
				analyzer.Alloc(intersectAll.ctr.hashTable.Size())
			}
			intersectAll.ctr.state = Probe

		case Probe:
			last := false
			result := vm.NewCallResult()
			last, err = intersectAll.probe(proc, analyzer, &result)
			if err != nil {
				return result, err
			}
			if last {
				intersectAll.ctr.state = End
				continue
			}
			return result, nil

		case End:
			return vm.CancelResult, nil
		}
	}
}

// build use all batches from proc.Reg.MergeReceiver[1](right relation) to build the hash map.
func (intersectAll *IntersectAll) build(proc *process.Process, analyzer process.Analyzer) error {
	ctr := &intersectAll.ctr
	for {
		input, err := vm.ChildrenCall(intersectAll.GetChildren(1), proc, analyzer)
		if err != nil {
			return err
		}

		if input.Batch == nil {
			break
		}
		if input.Batch.IsEmpty() {
			continue
		}

		hashVecs, err := colexec.SetOpHashVectors(input.Batch.Vecs, intersectAll.HashKey, &ctr.hashKeyVecs)
		if err != nil {
			return err
		}
		// build hashTable and a counter to record how many times each key appears
		{
			itr := ctr.hashTable.NewIterator()
			count := input.Batch.RowCount()
			for i := 0; i < count; i += hashmap.UnitLimit {

				n := count - i
				if n > hashmap.UnitLimit {
					n = hashmap.UnitLimit
				}
				vs, _, err := itr.Insert(i, n, hashVecs)
				if err != nil {
					return err
				}
				if groups := int(ctr.hashTable.GroupCount()); groups > len(ctr.counter) {
					ctr.counter = append(ctr.counter, make([]uint64, groups-len(ctr.counter))...)
				}
				for _, v := range vs {
					if v == 0 {
						continue
					}
					ctr.counter[v-1]++
				}
			}
		}

	}
	return nil
}

// probe keeps matched rows for INTERSECT ALL and unmatched rows for EXCEPT ALL.
func (intersectAll *IntersectAll) probe(proc *process.Process, analyzer process.Analyzer, result *vm.CallResult) (bool, error) {
	ctr := &intersectAll.ctr
	for {
		input, err := vm.ChildrenCall(intersectAll.GetChildren(0), proc, analyzer)
		if err != nil {
			return false, err
		}
		if input.Batch == nil {
			return true, nil
		}
		if input.Batch.Last() {
			result.Batch = input.Batch
			return false, nil
		}
		if input.Batch.IsEmpty() {
			continue
		}
		hashVecs, err := colexec.SetOpHashVectors(input.Batch.Vecs, intersectAll.HashKey, &ctr.hashKeyVecs)
		if err != nil {
			return false, err
		}
		//counter to record whether a row should add to output batch or not
		var cnt int

		//init output batch

		if ctr.buf == nil {
			ctr.buf = batch.NewWithSize(len(input.Batch.Vecs))
			for i := range input.Batch.Vecs {
				ctr.buf.Vecs[i] = vector.NewVec(*input.Batch.Vecs[i].GetType())
			}
		}
		ctr.buf.CleanOnlyData()

		// probe hashTable
		{
			itr := ctr.hashTable.NewIterator()
			count := input.Batch.RowCount()
			for i := 0; i < count; i += hashmap.UnitLimit {
				n := count - i
				if n > hashmap.UnitLimit {
					n = hashmap.UnitLimit
				}

				copy(ctr.inserted[:n], ctr.resetInserted[:n])
				cnt = 0

				vs, _, err := itr.Find(i, n, hashVecs)
				if err != nil {
					return false, err
				}

				for j, v := range vs {
					matched := v != 0 && ctr.counter[v-1] > 0
					if matched {
						ctr.counter[v-1]--
					}
					if matched != intersectAll.Except {
						ctr.inserted[j] = 1
						cnt++
					}
				}
				ctr.buf.AddRowCount(cnt)

				if cnt > 0 {
					for colNum := range input.Batch.Vecs {
						if err := ctr.buf.Vecs[colNum].UnionBatch(input.Batch.Vecs[colNum], int64(i), cnt, ctr.inserted[:n], proc.Mp()); err != nil {
							return false, err
						}
					}
				}
			}

		}
		analyzer.Alloc(int64(ctr.buf.Size()))
		result.Batch = ctr.buf
		return false, nil
	}
}
