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

package merge

import (
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/vm"

	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Merge)

type container struct {
	receiver             *process.PipelineSignalReceiver
	materializedReleased bool
	// Materialized readers return independent, caller-owned batches. Most
	// consumers release those batches themselves, but pass-through and join
	// pipelines may only release their derived output. Retain the latest batch
	// so the next Call or teardown can idempotently reclaim any remaining vector
	// storage without accumulating one handle per materialized input batch.
	materializedBatch *batch.Batch
	winners           *replaceWinners
	winnerAccount     *mpool.AllocationAccount
}

type Merge struct {
	ctr      container
	SinkScan bool
	Partial  bool  // false means listening on all merge receivers
	StartIDX int32 // if partial, listening on receivers[start:end]
	EndIDX   int32

	ReplaceWinners       bool
	MaterializedSource   *materialized.Source
	MaterializedReaderID int
	ConsumerRetire       func()
	vm.OperatorBase
}

func (merge *Merge) GetOperatorBase() *vm.OperatorBase {
	return &merge.OperatorBase
}

func init() {
	reuse.CreatePool[Merge](
		func() *Merge {
			return &Merge{}
		},
		func(a *Merge) {
			*a = Merge{}
		},
		reuse.DefaultOptions[Merge]().
			WithEnableChecker(),
	)
}

func (merge Merge) TypeName() string {
	return opName
}

func NewArgument() *Merge {
	return reuse.Alloc[Merge](nil)
}

func (merge *Merge) WithSinkScan(sinkScan bool) *Merge {
	merge.SinkScan = sinkScan
	return merge
}

func (merge *Merge) WithPartial(start, end int32) *Merge {
	merge.Partial = true
	merge.StartIDX = start
	merge.EndIDX = end
	return merge
}

// ActivateReceiverRange moves a partial merge to a new, not-yet-started input
// range after its current range has been exhausted. UNION ALL uses this to
// avoid listening for terminal signals from branches that have not started.
func (merge *Merge) ActivateReceiverRange(proc *process.Process, start, end int32) error {
	if merge.MaterializedSource != nil || !merge.Partial {
		return moerr.NewInternalErrorNoCtx("cannot activate a receiver range on a non-partial merge")
	}
	if start < 0 || end <= start || int(end) > len(proc.Reg.MergeReceivers) {
		return moerr.NewInternalErrorNoCtx("invalid merge receiver range")
	}
	if merge.ctr.receiver != nil && merge.ctr.receiver.State().Alive != 0 {
		return moerr.NewInternalErrorNoCtx("cannot replace an active merge receiver range")
	}
	merge.ctr.receiver = process.InitPipelineSignalReceiverFromProcess(
		proc, proc.Reg.MergeReceivers[start:end])
	return nil
}

// DisableReceiverWaitForStartFailure prevents cleanup from waiting on input
// scopes when a containing lazy scope fails validation before any producer is
// submitted. The containing pipeline still runs normal cleanup so its own
// downstream connector receives the startup error.
func (merge *Merge) DisableReceiverWaitForStartFailure(proc *process.Process) {
	merge.ctr.receiver = process.InitPipelineSignalReceiverFromProcess(proc, nil)
}

func (merge *Merge) Release() {
	if merge != nil {
		reuse.Free[Merge](merge, nil)
	}
}

func (merge *Merge) Reset(proc *process.Process, pipelineFailed bool, err error) {
	merge.freeWinners()
	if merge.MaterializedSource != nil {
		merge.cleanMaterializedBatch(proc)
		if !merge.ctr.materializedReleased {
			merge.MaterializedSource.ReleaseReader(merge.MaterializedReaderID)
			merge.ctr.materializedReleased = true
		}
		return
	}
	if merge.ctr.receiver == nil {
		_ = merge.Prepare(proc)
	}
	if merge.SinkScan && merge.ConsumerRetire != nil {
		merge.ConsumerRetire()
	}
	if !merge.waitEnd(proc, pipelineFailed) {
		state := merge.ctr.receiver.State()
		process.WarnPipelineCleanupf(
			proc,
			"merge_cleanup_wait_end_timeout",
			"merge cleanup timed out waiting for pipeline end signals: timeout=%s alive=%d nil_batch_count=%v channel_len=%v channel_cap=%v pipeline_failed=%t err=%v",
			process.PipelineCleanupWaitTimeout,
			state.Alive,
			state.NilBatches,
			state.ChannelLen,
			state.ChannelCap,
			pipelineFailed,
			err)
	}
}

// sinkEndCheckInterval is how often waitEnd checks whether the query failed.
// Short, so a failure is reported as soon as on main.
var sinkEndCheckInterval = 50 * time.Millisecond

// waitEnd receives until the inputs end, for at most the cleanup timeout. A
// CTE reader that stopped normally, such as below a LIMIT, gets that timeout
// from its last batch instead: the CTE's step runs on, would block for good
// once nobody receives, and the query waits for it anyway. Once another
// pipeline of the query fails or the query is killed, the step is cancelled
// only after the readers return, so the timeout counts from the stop again.
func (merge *Merge) waitEnd(proc *process.Process, pipelineFailed bool) bool {
	if !merge.SinkScan || pipelineFailed {
		return merge.ctr.receiver.WaitingEndWithTimeout(process.PipelineCleanupWaitTimeout)
	}
	return merge.ctr.receiver.WaitingEndWhileReceiving(
		process.PipelineCleanupWaitTimeout, sinkEndCheckInterval,
		func() bool {
			return proc.Base.GetContextBase().Failed() || proc.GetQueryContextError() != nil
		})
}

func (merge *Merge) Free(proc *process.Process, pipelineFailed bool, err error) {
	merge.freeWinners()
	if merge.MaterializedSource != nil {
		merge.cleanMaterializedBatch(proc)
		if !merge.ctr.materializedReleased {
			merge.MaterializedSource.ReleaseReader(merge.MaterializedReaderID)
			merge.ctr.materializedReleased = true
		}
	}
}

func (merge *Merge) cleanMaterializedBatch(proc *process.Process) {
	if merge.ctr.materializedBatch != nil {
		// Next returns batches in the source's reader pool. Free the batch
		// before telling the source, which may then read the next one.
		merge.ctr.materializedBatch.Clean(merge.MaterializedSource.ReaderMP())
		merge.MaterializedSource.ReleaseBatch(merge.ctr.materializedBatch)
		merge.ctr.materializedBatch = nil
	}
}
