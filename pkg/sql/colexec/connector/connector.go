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

package connector

import (
	"bytes"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/pSpool"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "connector"

// A merged batch never holds more rows than the usual batch size: operators
// rely on that bound, and the runtime filter of a hash build gives up on a
// larger batch. It is sent when it is full or holds this many bytes.
const (
	mergeRows  = colexec.DefaultBatchSize
	mergeBytes = 8 << 20
)

func (connector *Connector) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": pipe connector")
}

func (connector *Connector) Prepare(proc *process.Process) error {
	if connector.ctr.sp == nil {
		spoolMP, err := connector.spoolMP(proc)
		if err != nil {
			return err
		}
		if connector.WaitForConsumer {
			connector.ctr.sp = pSpool.NewSingleSlotSpool(spoolMP)
		} else {
			connector.ctr.sp = pSpool.InitMyPipelineSpool(spoolMP, 1)
		}
	}

	if connector.OpAnalyzer == nil {
		connector.OpAnalyzer = process.NewAnalyzer(connector.GetIdx(), connector.IsFirst, connector.IsLast, "connector")
	} else {
		connector.OpAnalyzer.Reset()
	}
	return nil
}

func (connector *Connector) Call(proc *process.Process) (vm.CallResult, error) {
	started := time.Now()
	ready := process.WaitPipelineSignalCapacity(proc.Ctx, connector.Reg) &&
		(!connector.WaitForConsumer || connector.ctr.sp.WaitForCapacity(proc.Ctx))
	connector.ctr.capacityWaitTime += time.Since(started)
	if !ready {
		return vm.CancelResult, process.ResolvePipelineSendError(proc, connector.Reg)
	}

	if connector.ctr.ended {
		return vm.CallResult{Status: vm.ExecStop}, nil
	}
	result, err := vm.ChildrenCall(connector.GetChildren(0), proc, connector.OpAnalyzer)
	if err != nil {
		return result, err
	}

	if connector.MergeSmallBatches {
		return connector.mergeSmallBatch(proc, result)
	}

	// pipeline ends normally.
	if result.Batch == nil {
		result.Status = vm.ExecStop
		return result, nil
	}
	// batch with no data, no need to send.
	if result.Batch.IsEmpty() && !result.Batch.IsListHasRowMark() { // the mark has no rows and is passed on
		result.Batch = batch.EmptyBatch
		return result, nil
	}
	return result, connector.send(proc, result.Batch)
}

// send hands bat to the receiver. The spool copies it, so the caller keeps
// bat. The next capacity check handles an edge that ended normally.
func (connector *Connector) send(proc *process.Process, bat *batch.Batch) error {
	started := time.Now()
	defer func() { connector.ctr.enqueueTime += time.Since(started) }()
	done, err := connector.ctr.sp.SendBatch(proc.Ctx, 0, bat, nil)
	if err != nil {
		return err
	}
	if done || !connector.Reg.SendData(proc.Ctx, connector.ctr.sp, 0) {
		return process.ResolvePipelineSendError(proc, connector.Reg)
	}
	return nil
}

// mergeSmallBatch merges batches below the usual batch size before sending
// them. Every batch crossing a pipeline edge costs a handoff to the receiver's
// goroutine, and a selective filter or join can shrink every batch to a few
// rows: many pipelines feeding one receiver then wait on its handoffs, not on
// their own work. Rows keep their order. A batch that cannot be merged (with a
// selection, extra state or a control marker) is sent as it is, after the
// rows merged before it. So is one over half the usual size: no two of those
// fit in one batch, so merging them would only copy them.
func (connector *Connector) mergeSmallBatch(proc *process.Process, result vm.CallResult) (vm.CallResult, error) {
	ctr := &connector.ctr
	bat := result.Batch
	if bat == nil {
		// The input ended: send the last merged rows, then stop on the next Call.
		if ctr.pending == nil || ctr.pending.IsEmpty() {
			result.Status = vm.ExecStop
			return result, nil
		}
		ctr.ended = true
		result.Batch = batch.EmptyBatch
		return result, connector.sendPending(proc)
	}
	// A child may return its last rows with ExecStop: the pipeline then calls
	// no more, so the merged rows go out now.
	last := result.Status == vm.ExecStop
	if bat.IsEmpty() && !bat.IsListHasRowMark() { // the mark has no rows and is sent as it is below
		result.Batch = batch.EmptyBatch
		if last {
			return result, connector.sendPending(proc)
		}
		return result, nil
	}
	rows := bat.RowCount()
	if rows > mergeRows/2 || bat.HasSelection() || len(bat.ExtraBuf()) != 0 || bat.Recursive != 0 ||
		bat.ShuffleIDX != 0 || bat.Last() || (ctr.pending != nil && len(ctr.pending.Vecs) != len(bat.Vecs)) {
		if err := connector.sendPending(proc); err != nil {
			return result, err
		}
		return result, connector.send(proc, bat)
	}
	if ctr.pending != nil && ctr.pending.RowCount()+rows > mergeRows {
		if err := connector.sendPending(proc); err != nil {
			return result, err
		}
	}
	if ctr.pending == nil {
		ctr.pending = batch.NewWithTypes(bat.Types(), proc.Mp())
		ctr.pendingMP = proc.Mp()
	}
	if err := ctr.pending.UnionWindow(bat, 0, rows, ctr.pendingMP); err != nil {
		return result, err
	}
	result.Batch = batch.EmptyBatch
	if last || ctr.pending.RowCount() >= mergeRows || ctr.pending.Size() >= mergeBytes {
		return result, connector.sendPending(proc)
	}
	return result, nil
}

func (connector *Connector) sendPending(proc *process.Process) error {
	pending := connector.ctr.pending
	if pending == nil || pending.IsEmpty() {
		return nil
	}
	err := connector.send(proc, pending)
	pending.CleanOnlyData()
	return err
}
