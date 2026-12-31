// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package window

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type rankingStreamMode uint8

const (
	streamDisabled rankingStreamMode = iota
	streamRowNumber
	streamRank
)

func (window *Window) rankingStreamMode() rankingStreamMode {
	if len(window.WinSpecList) != 1 || len(window.Aggs) != 1 || window.PartitionTopN {
		return streamDisabled
	}
	spec := window.WinSpecList[0].GetW()
	ag := window.Aggs[0]
	if spec == nil || len(spec.PartitionBy) != 0 || len(spec.OrderBy) != 0 ||
		ag.IsDistinct() || len(ag.GetArgExpressions()) != 0 {
		return streamDisabled
	}
	switch {
	case spec.Name == "row_number" && ag.GetAggID() == aggexec.WinIdOfRowNumber:
		return streamRowNumber
	case spec.Name == "rank" && ag.GetAggID() == aggexec.WinIdOfRank:
		return streamRank
	default:
		return streamDisabled
	}
}

func (ctr *container) resetStream() {
	ctr.streamMode = streamDisabled
	ctr.streamInput = nil
	ctr.rowNumberCounter = 0
	ctr.streamChildDone = false
	ctr.emitOffset = 0
}

// compileWin retains a single coordinator owner. Numbering needs no future
// input when neither partitioning nor ordering is requested. Borrowed child
// vectors stay valid until the next child Call. ODKU lookup joins still require
// the subsequent global SORT to restore this order before arbitration.
func (window *Window) callStreamingRank(proc *process.Process) (vm.CallResult, error) {
	ctr := &window.ctr
	for {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return vm.CancelResult, err
		}
		if ctr.streamInput != nil {
			start := ctr.emitOffset
			end := min(start+colexec.DefaultBatchSize, ctr.streamInput.RowCount())
			count := end - start
			// All rows are peers for unordered RANK. Only ROW_NUMBER advances.
			value, step := uint64(1), uint64(0)
			if ctr.streamMode == streamRowNumber {
				if uint64(count) > math.MaxUint64-ctr.rowNumberCounter {
					return vm.NewCallResult(), moerr.NewInternalErrorNoCtx("ROW_NUMBER overflow")
				}
				value, step = ctr.rowNumberCounter+1, 1
			}
			vec, err := ctr.allocation.NewVector(proc, types.T_uint64.ToType())
			if err != nil {
				return vm.NewCallResult(), err
			}
			vecMP, err := ctr.allocation.MP(proc)
			if err != nil {
				ctr.allocation.FreeVector(proc, vec)
				return vm.NewCallResult(), err
			}
			if err = vec.PreExtend(count, vecMP); err != nil {
				ctr.allocation.FreeVector(proc, vec)
				return vm.NewCallResult(), err
			}
			vec.SetLength(count)
			values := vector.MustFixedColNoTypeCheck[uint64](vec)
			for i := range values {
				if err = checkCanceled(proc, i); err != nil {
					ctr.allocation.FreeVector(proc, vec)
					return vm.CancelResult, err
				}
				values[i] = value
				value += step
			}
			output, err := ctr.streamInput.Window(start, end)
			if err != nil {
				ctr.allocation.FreeVector(proc, vec)
				return vm.NewCallResult(), err
			}
			ctr.rBatWindowCols = len(output.Vecs)
			output.Vecs = append(output.Vecs, vec)
			window.OpAnalyzer.Alloc(int64(vec.Size()))
			ctr.rBat = output
			if ctr.streamMode == streamRowNumber {
				ctr.rowNumberCounter += uint64(count)
			}
			ctr.emitOffset = end
			if end == ctr.streamInput.RowCount() {
				ctr.streamInput = nil
				ctr.emitOffset = 0
			}
			return vm.CallResult{Batch: output, Status: vm.ExecNext}, nil
		}
		if ctr.streamChildDone {
			return vm.CallResult{Status: vm.ExecStop}, nil
		}
		result, err := vm.ChildrenCall(window.GetChildren(0), proc, window.OpAnalyzer)
		if err != nil {
			return result, err
		}
		if result.Status == vm.ExecYield {
			return result, nil
		}
		ctr.streamChildDone = result.Status == vm.ExecStop || result.Batch == nil
		if result.Batch == nil || result.Batch.IsEmpty() {
			continue
		}
		ctr.streamInput = result.Batch
	}
}
