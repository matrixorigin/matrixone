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
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/pSpool"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Connector)

// Connector pipe connector
type Connector struct {
	ctr container

	Reg *process.WaitRegister
	// MergeSmallBatches makes the connector merge small batches before it
	// sends them; see mergeSmallBatch. Compile sets it only where every batch
	// is plain rows: no selection, aggregate state or control marker is merged.
	MergeSmallBatches bool

	cleanupSpool      *pSpool.PipelineSpool
	finalizeSpool     *pSpool.PipelineSpool
	allocationAccount *mpool.AllocationAccount

	// PreserveQueuedPrefixOnError keeps queued FIFO batches in the spool on
	// producer cancellation/error when the query itself has not failed.
	PreserveQueuedPrefixOnError bool
	vm.OperatorBase
}

type container struct {
	sp *pSpool.PipelineSpool
	// pending holds merged rows not yet sent. It is allocated from pendingMP
	// once per execution, reused after every send, and freed by Reset and Free.
	pending   *batch.Batch
	pendingMP *mpool.MPool
	// ended records that the input ended and the last merged rows were sent.
	ended bool
}

func (ctr *container) freePending() {
	if ctr.pending != nil {
		ctr.pending.Clean(ctr.pendingMP)
		ctr.pending, ctr.pendingMP = nil, nil
	}
	ctr.ended = false
}

func (connector *Connector) GetOperatorBase() *vm.OperatorBase {
	return &connector.OperatorBase
}

func init() {
	reuse.CreatePool[Connector](
		func() *Connector {
			return &Connector{}
		},
		func(a *Connector) {
			*a = Connector{}
		},
		reuse.DefaultOptions[Connector]().
			WithEnableChecker(),
	)
}

func (connector Connector) TypeName() string {
	return opName
}

func (connector *Connector) OpType() vm.OpType {
	return vm.Connector
}

func NewArgument() *Connector {
	return reuse.Alloc[Connector](nil)
}

func (connector *Connector) WithReg(reg *process.WaitRegister) *Connector {
	connector.Reg = reg
	return connector
}

func (connector *Connector) SetAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if connector.allocationAccount != nil && connector.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	connector.allocationAccount = account
	return nil
}

// ActivatesAllocationAccountLifecycle reports that Connector only participates
// in an account already required by an allocation-producing operator.
func (connector *Connector) ActivatesAllocationAccountLifecycle() bool {
	return false
}

// connectorAllocationSiteSpool is the account site of the spool's copied batches.
const connectorAllocationSiteSpool mpool.AllocationSite = 64

// spoolMP returns the pool the pipeline spool copies batches through. The
// spool copy used to be charged to each source batch's allocation account;
// vectors no longer carry one, so the spool charges the statement account
// compile bound to this operator, or proc's pool when none is bound.
func (connector *Connector) spoolMP(proc *process.Process) (*mpool.MPool, error) {
	if connector.allocationAccount == nil {
		return proc.Mp(), nil
	}
	return proc.Mp().WithAccount(
		connector.allocationAccount,
		mpool.AllocationOwnerSelection,
		connectorAllocationSiteSpool,
		mpool.AllocationCapacityClassDefault,
	)
}

func (connector *Connector) ClearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if err := connector.DrainAllocationAccount(account); err != nil {
		return err
	}
	connector.allocationAccount = nil
	return nil
}

// DrainAllocationAccount releases transferred batches after every producer and
// consumer has quiesced, before their source operators retire capacity classes.
func (connector *Connector) DrainAllocationAccount(account *mpool.AllocationAccount) error {
	if connector.allocationAccount == nil {
		return nil
	}
	if connector.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if connector.ctr.sp != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if connector.cleanupSpool != nil {
		connector.cleanupSpool.FinalizeAfterConsumersQuiesced()
		if connector.finalizeSpool == connector.cleanupSpool {
			connector.finalizeSpool = nil
		}
		connector.cleanupSpool = nil
	}
	if connector.finalizeSpool != nil {
		connector.finalizeSpool.FinalizeAfterConsumersQuiesced()
		connector.finalizeSpool = nil
	}
	return nil
}

func (connector *Connector) Release() {
	if connector != nil {
		connector.ctr.freePending()
		reuse.Free[Connector](connector, nil)
	}
}

func (connector *Connector) Reset(proc *process.Process, pipelineFailed bool, err error) {
	// A successful end has sent the merged rows; after a failure they are
	// dropped with the rest of the pipeline's output.
	connector.ctr.freePending()
	terminalSignal := process.BuildCleanupSignal(pipelineFailed, err)
	terminalErr := terminalSignal.TerminalErr()
	effective, published := connector.publishTerminalWithLog(proc, terminalSignal)
	if published && effective.EventType != process.EventEnd {
		terminalErr = effective.TerminalErr()
	}

	if connector.ctr.sp != nil {
		sp := connector.ctr.sp

		if terminalSignal.EventType == process.EventEnd && published && effective.EventType == process.EventEnd {
			connector.cleanupSpool = sp
		} else if connector.PreserveQueuedPrefixOnError &&
			terminalSignal.EventType == process.EventError &&
			published &&
			(proc == nil || proc.GetQueryContextError() == nil) {
			connector.cleanupSpool = sp
			connector.finalizeSpool = sp
		} else {
			abortErr := terminalErr
			if !published && abortErr == nil {
				abortErr = process.ResolvePipelineSpoolAbortError(connector.Reg)
			}
			sp.Abort(abortErr)
			if connector.allocationAccount != nil {
				connector.cleanupSpool = sp
			} else {
				connector.cleanupSpool = nil
			}
		}
		connector.ctr.sp = nil
	}
}

func (connector *Connector) publishTerminalWithLog(proc *process.Process, signal process.PipelineSignal) (process.PipelineSignal, bool) {
	if connector.Reg == nil {
		process.WarnPipelineCleanupf(
			proc,
			"connector_cleanup_nil_reg",
			"connector cleanup skipped terminal %s signal because Reg is nil: pipeline_failed=%t err=%v",
			signal.EventType.String(),
			signal.EventType != process.EventEnd,
			signal.TerminalErr())
		return process.PipelineSignal{}, false
	}
	if effective, ok := connector.Reg.PublishTerminal(signal); ok {
		return effective, true
	}
	chLen, chCap := process.WaitRegisterChannelState(connector.Reg)
	process.WarnPipelineCleanupf(
		proc,
		"connector_cleanup_send_terminal_signal",
		"connector cleanup could not publish terminal %s signal: channel_len=%d channel_cap=%d err=%v",
		signal.EventType.String(),
		chLen,
		chCap,
		signal.TerminalErr())
	return process.PipelineSignal{}, false
}

// CleanupDeferredSpool frees the spool's cached batches after the paired Merge
// cleanup has returned on a normal End path. With an allocation account the
// spool is kept until the account is drained, so FinalizeAfterConsumersQuiesced
// can release slots whose GetFromSpool signals were bypassed by a typed
// terminal signal.
func (connector *Connector) CleanupDeferredSpool() {
	if connector.cleanupSpool == nil {
		return
	}
	connector.cleanupSpool.ReleaseCache()
	if connector.allocationAccount != nil {
		return
	}
	connector.cleanupSpool = nil
}

// FinalizeDeferredSpool releases any retained spool batches after all
// pipeline goroutines have quiesced.
func (connector *Connector) FinalizeDeferredSpool() {
	if connector == nil || connector.finalizeSpool == nil {
		return
	}
	connector.finalizeSpool.FinalizeAfterConsumersQuiesced()
	if connector.cleanupSpool == connector.finalizeSpool {
		connector.cleanupSpool = nil
	}
	connector.finalizeSpool = nil
}

func (connector *Connector) Free(proc *process.Process, pipelineFailed bool, err error) {
	connector.ctr.freePending()
}
