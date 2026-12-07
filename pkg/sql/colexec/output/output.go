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

package output

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "output"

func (output *Output) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": sql output")
}

func (output *Output) OpType() vm.OpType {
	return vm.Output
}

func (output *Output) Prepare(_ *process.Process) error {
	if output.OpAnalyzer == nil {
		output.OpAnalyzer = process.NewAnalyzer(output.GetIdx(), output.IsFirst, output.IsLast, "output")
	} else {
		output.OpAnalyzer.Reset()
	}

	if output.ctr.block {
		output.ctr.blockStep = stepCollect
		output.ctr.cachedBatches = make([]*batch.Batch, 0)
	}

	return nil
}

func (output *Output) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := output.OpAnalyzer

	if !output.ctr.block {
		result, err := vm.ChildrenCall(output.GetChildren(0), proc, analyzer)
		if err != nil {
			return result, err
		}

		if result.Batch == nil {
			result.Status = vm.ExecStop
			return result, nil
		}

		if result.Batch.IsEmpty() {
			return result, nil
		}
		bat := result.Batch

		crs := analyzer.GetOpCounterSet()
		err = output.send(proc, bat, crs)
		if err != nil {
			result.Status = vm.ExecStop
			return result, err
		}

		// TODO: analyzer.Output(result.Batch)
		return result, nil
	} else {
		if output.ctr.blockStep == stepCollect {
			for {
				result, err := vm.ChildrenCall(output.GetChildren(0), proc, analyzer)
				if err != nil {
					return result, err
				}
				bat := result.Batch
				if bat == nil {
					output.ctr.blockStep = stepSend
					if len(output.ctr.cachedBatches) == 0 {
						output.ctr.blockStep = stepEnd
					}
					break
				}

				if bat.IsEmpty() {
					continue
				}
				appendBat, err := bat.Dup(proc.GetMPool())
				if err != nil {
					return result, err
				}
				output.ctr.cachedBatches = append(output.ctr.cachedBatches, appendBat)
			}
		}

		result := vm.NewCallResult()

		if output.ctr.blockStep == stepSend {
			if output.ctr.currentIdx == len(output.ctr.cachedBatches) {
				output.ctr.blockStep = stepEnd
				return result, nil
			} else {
				bat := output.ctr.cachedBatches[output.ctr.currentIdx]
				output.ctr.currentIdx = output.ctr.currentIdx + 1

				crs := analyzer.GetOpCounterSet()
				err := output.send(proc, bat, crs)
				if err != nil {
					result.Status = vm.ExecStop
					return result, err
				}

				result.Batch = bat
				// same as nonBlock
				// analyzer.Output(result.Batch)
				return result, nil
			}
		}

		if output.ctr.blockStep == stepEnd {
			result.Status = vm.ExecStop
			return result, nil
		}

		panic("BUG")
	}
}

// send hands bat to Func. Under PAD_CHAR_TO_FULL_LENGTH a RuneX CHAR column
// is sent as its text padded to the declared length, as a CHAR column reads
// in that mode; bat itself is left as it is.
func (output *Output) send(proc *process.Process, bat *batch.Batch, crs *perfcounter.CounterSet) error {
	output.freePadded(proc)
	if bat == nil || !hasRuneChar(bat) {
		return output.Func(bat, crs)
	}
	if !output.ctr.padResolved {
		padChar, err := process.ResolvePadCharToFullLength(proc)
		if err != nil {
			return err
		}
		output.ctr.padChar, output.ctr.padResolved = padChar, true
	}
	if !output.ctr.padChar {
		return output.Func(bat, crs)
	}
	if output.ctr.padded == nil {
		output.ctr.padded = batch.NewWithSize(0)
	}
	view := output.ctr.padded
	bat.ViewInto(view)
	for i, vec := range bat.Vecs {
		if vec == nil || !vec.GetType().Oid.IsRune() || vec.GetType().IsRuneVarchar() {
			continue
		}
		text, err := vector.RuneTextVector(vec, true, proc.Mp())
		if err != nil {
			return err
		}
		output.ctr.paddedVecs = append(output.ctr.paddedVecs, text)
		view.Vecs[i] = text
	}
	return output.Func(view, crs)
}

func hasRuneChar(bat *batch.Batch) bool {
	for _, vec := range bat.Vecs {
		if vec != nil && vec.GetType().Oid.IsRune() && !vec.GetType().IsRuneVarchar() {
			return true
		}
	}
	return false
}
