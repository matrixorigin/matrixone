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

package window

import (
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/udaexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Window)

const (
	receive = iota
	eval
	emit
	done
	receiveAll
	share
	emitTotal
)

type container struct {
	windowAggregateState
	// mergeGroup is the one-group target of a prefix BatchMerge.
	mergeGroup      [1]uint64
	aggregateStates []windowAggregateState
	localRank       *localRankIndex
	allocation      colexec.AnalyticAllocation
	sortMetadata    uint64
	status          int

	bat     *batch.Batch
	batAggs []aggexec.AggFuncExec
	// total replaces bat when Window.Total combines the workers' totals.
	total sharedInput
	// udas[i] is the program of Aggs[i] when it is a user-defined
	// aggregate: its executors' definition. Built in each Prepare.
	udas []*udaexec.Program
	// ewmAggs carries the EWM window-statistics dispatch state, one entry
	// per window slot: the decoded per-execution configuration, the
	// staged partition row view, the per-partition accounts and the
	// generation's absolute publication cursor. Freed at every ownership
	// boundary beside the running aggregate state (§9 lifecycle).
	ewmAggs []*ewmAggState

	desc      []bool
	nullsLast []bool
	orderVecs []colexec.ExprEvalVector
	sels      []int64

	ps      []int64 // index of partition by
	os      []int64 // Sorted partitions
	aggVecs []colexec.ExprEvalVector

	// indicatorEvals caches one technical-indicator evaluation state per
	// window expression (issue #29949). Each cached prefix belongs to
	// exactly one materialized generation and is freed at every eval
	// entry, at Window.Reset and at Window.Free - the three lifecycle
	// reset points of docs/design/technical_indicator_window_kernels.md
	// section 5.2.
	indicatorEvals []*indicatorEvaluator

	emitOffset int
	rBat       *batch.Batch
	// rBatWindowCols is the number of leading rBat vectors that are read-only
	// windows of the input; the vectors after them are owned results.
	rBatWindowCols int

	// Unordered, unpartitioned ROW_NUMBER and RANK borrow one child batch until all chunks
	// have been consumed. The window never owns or materializes that input.
	streamMode       rankingStreamMode
	streamInput      *batch.Batch
	rowNumberCounter uint64
	streamChildDone  bool

	runtimeFrames []*plan.FrameClause

	// timestampCivilOrder caches the monotonic civil-time spans of a sorted
	// TIMESTAMP partition. It is scoped to one materialized input generation
	// and is cleared before order vectors are reused for the next input batch.
	// A fold query can then binary-search each span instead of rescanning the
	// partition for every frame row.
	timestampCivilOrder map[timestampCivilOrderKey]*timestampCivilOrderIndex
	civilMetadata       uint64
	civilSelection      timestampRangeSelection
}

// Each fused expression owns its resumable aggregate state. Input batches,
// argument vectors and sorting remain owned once by container.
type windowAggregateState struct {
	// Running frames retain one aggregate and their publication/partition
	// cursor between output chunks; these cursors never cross expressions.
	runningAgg       aggexec.AggFuncExec
	runningNextRow   int
	runningPartition int
	runningLeft      int
	runningRight     int
	runningPeerEnd   int
	runningDistinct  *slidingDistinct

	// Whole-partition results are finalized once and borrowed by later chunks.
	fullPartitionResults     *vector.Vector
	fullPartitionNextRow     int
	fullPartition            int
	fullPartitionResultIndex int
}

type timestampCivilOrderKey struct {
	vec        *vector.Vector
	loc        *time.Location
	start, end int
	desc       bool
}

type timestampCivilOrderIndex struct {
	hasFold         bool
	nullPrefixEnd   int
	nullSuffixStart int
	spans           []timestampCivilOrderSpan
}

type timestampCivilOrderSpan struct {
	start, end int
}

// timestampRangeSelection preserves window order while allowing a civil-time
// frame to consist of several disjoint instant-sorted spans around a fold.
type timestampRangeSelection struct {
	spans []timestampCivilOrderSpan
}

type Window struct {
	ctr         container
	WinSpecList []*plan.Expr
	// sort and partition
	Fs []*plan.OrderBySpec
	// agg func
	Aggs []aggexec.AggFuncExecExpression
	// PartitionTopN allows the bounded ROW_NUMBER path to coalesce complete
	// candidate partitions and evaluate their explicit boundaries once.
	PartitionTopN bool
	// SpillThreshold is the session sort_spill_mem value captured in the plan.
	// Window uses it for the internal ordering pass when a partition exceeds
	// the configured resident sort budget.
	SpillThreshold int64
	// SharedTotal lets every parallel worker evaluate the OVER () aggregates on
	// its own rows. Total, created once per run, then combines them.
	SharedTotal bool
	Total       *TotalExchange

	vm.OperatorBase
}

func (window *Window) SetAllocationAccount(account *mpool.AllocationAccount) error {
	return window.ctr.allocation.Set(account)
}
func (window *Window) ClearAllocationAccount(account *mpool.AllocationAccount) error {
	return window.ctr.allocation.Clear(account)
}

func (window *Window) GetOperatorBase() *vm.OperatorBase {
	return &window.OperatorBase
}

func init() {
	reuse.CreatePool[Window](
		func() *Window {
			return &Window{}
		},
		func(a *Window) {
			*a = Window{}
		},
		reuse.DefaultOptions[Window]().
			WithEnableChecker(),
	)
}

func (window Window) TypeName() string {
	return opName
}

func NewArgument() *Window {
	return reuse.Alloc[Window](nil)
}

func (window *Window) Release() {
	if window != nil {
		reuse.Free[Window](window, nil)
	}
}

func (window *Window) Reset(proc *process.Process, pipelineFailed bool, err error) {
	defer func() {
		if window.ctr.allocation.Account != nil {
			window.Free(proc, pipelineFailed, err)
		}
	}()

	window.abortTotal(err)
	ctr := &window.ctr

	ctr.freeLocalRankIndex()
	ctr.cleanOutput(proc)
	ctr.freeTotal(proc)
	ctr.resetParam()
	ctr.resetVectors()
	// Release aggregators here too: on an error exit from Call the normal
	// freeAggFun() at the end of the eval loop is skipped, so batAggs would
	// otherwise keep their accumulated state (e.g. json payloads, distinct
	// hashes) in the mpool until the next reuse.
	ctr.freeAggFun()
	ctr.freeRunningAgg()
	ctr.freeSlidingDistinct(proc)
	ctr.freeFullPartitionResults(proc)
	ctr.freeAggregateStates(proc)
	ctr.freeIndicatorState(proc)
	ctr.freeEwmState()
	if ctr.allocation.Account != nil {
		// Buffered input and evaluated vectors are charged to Window's account
		// through its view. Release that backing at the prepared-statement
		// generation boundary; only unaccounted buffers may be reused.
		ctr.freeBatch(proc)
		ctr.freeVector(proc)
	} else if ctr.bat != nil {
		ctr.bat.CleanOnlyData()
	}
}

func (window *Window) Free(proc *process.Process, pipelineFailed bool, err error) {
	window.abortTotal(err)
	ctr := &window.ctr

	ctr.freeLocalRankIndex()
	ctr.cleanOutput(proc)
	ctr.freeTotal(proc)
	ctr.resetStream()
	ctr.runtimeFrames = nil
	ctr.clearCivilOrder()
	// Free aggregators before the batch so an error exit from Call (which skips
	// the normal freeAggFun()) does not leak their mpool-held state.
	ctr.freeAggFun()
	ctr.freeRunningAgg()
	ctr.freeSlidingDistinct(proc)
	ctr.freeFullPartitionResults(proc)
	ctr.freeAggregateStates(proc)
	ctr.freeIndicatorState(proc)
	ctr.freeEwmState()
	ctr.freeBatch(proc)
	ctr.freeExes()
	ctr.freeUdas()
	ctr.freeVector(proc)
	ctr.orderVecs, ctr.aggVecs = nil, nil
	ctr.clearSortState()
	ctr.allocation.FreeMetadata()
	ctr.allocation.FreePool()
}

func (ctr *container) resetParam() {
	ctr.status = receive
	ctr.emitOffset = 0
	ctr.resetStream()
	ctr.desc = nil
	ctr.nullsLast = nil
	ctr.clearSortState()
	ctr.runtimeFrames = nil
	ctr.clearCivilOrder()
}

func (ctr *container) clearCivilOrder() {
	ctr.timestampCivilOrder = nil
	ctr.civilSelection.spans = nil
	ctr.allocation.ReleaseMetadata(ctr.civilMetadata)
	ctr.civilMetadata = 0
}

// cleanOutput releases the batch returned by the previous Call. Its leading
// input-column vectors are read-only windows of the input, so they are only
// dropped; the appended window-result vectors are owned by the operator and
// freed through its allocation. The pipeline contract keeps a returned batch
// valid until the next Call or Reset, so this is the earliest safe release
// point.
func (ctr *container) cleanOutput(proc *process.Process) {
	if ctr.rBat == nil {
		return
	}
	for i, vec := range ctr.rBat.Vecs {
		if vec == nil {
			continue
		}
		if i < ctr.rBatWindowCols {
			vec.Free(nil)
		} else {
			ctr.allocation.FreeVector(proc, vec)
		}
	}
	ctr.rBat = nil
	ctr.rBatWindowCols = 0
	ctr.releaseEmittedTotals(proc)
}

func (ctr *container) resetVectors() {
	for i := range ctr.orderVecs {
		ctr.orderVecs[i].ResetForNextQuery()
	}

	for i := range ctr.aggVecs {
		ctr.aggVecs[i].ResetForNextQuery()
	}
}

func (ctr *container) freeBatch(proc *process.Process) {
	if ctr.bat != nil {
		ctr.allocation.CleanBatch(proc, ctr.bat)
		ctr.bat = nil
	}
}

func (ctr *container) freeAggFun() {
	for i, a := range ctr.batAggs {
		if a != nil {
			a.Free()
			ctr.batAggs[i] = nil
		}
	}
	ctr.batAggs = nil
}

func (ctr *container) freeRunningAgg() {
	if ctr.runningAgg != nil {
		ctr.runningAgg.Free()
		ctr.runningAgg = nil
	}
	ctr.runningNextRow = 0
	ctr.runningPartition = 0
	ctr.runningLeft = 0
	ctr.runningRight = 0
	ctr.runningPeerEnd = 0
}

func (ctr *container) freeFullPartitionResults(proc *process.Process) {
	if ctr.fullPartitionResults != nil {
		ctr.allocation.FreeVector(proc, ctr.fullPartitionResults)
		ctr.fullPartitionResults = nil
	}
	ctr.fullPartitionNextRow = 0
	ctr.fullPartition = 0
	ctr.fullPartitionResultIndex = 0
}

func (ctr *container) freeAggregateStates(proc *process.Process) {
	for i := range ctr.aggregateStates {
		state := &ctr.aggregateStates[i]
		if state.runningAgg != nil {
			state.runningAgg.Free()
		}
		if state.runningDistinct != nil {
			state.runningDistinct.free(proc, &ctr.allocation)
		}
		if state.fullPartitionResults != nil {
			ctr.allocation.FreeVector(proc, state.fullPartitionResults)
		}
		*state = windowAggregateState{}
	}
	ctr.aggregateStates = nil
}

func (ctr *container) freeEwmState() {
	// The staged row views borrow the vectors' own backing; the
	// statement-budget charges admitting them (rows, keys, span
	// directory and the worst-case per-group scratch) are released
	// here, mirroring the sort path's metadata teardown.
	for i, st := range ctr.ewmAggs {
		if st != nil {
			ctr.allocation.ReleaseMetadata(st.charge)
			st.eval = nil
			st.rows = nil
			st.spans = nil
			st.charge = 0
			ctr.ewmAggs[i] = nil
		}
	}
	ctr.ewmAggs = nil
}

func (ctr *container) freeUdas() {
	for _, p := range ctr.udas {
		if p != nil {
			p.Free()
		}
	}
	ctr.udas = nil
}

func (ctr *container) freeExes() {
	for i := range ctr.orderVecs {
		ctr.orderVecs[i].Free()
	}

	for i := range ctr.aggVecs {
		ctr.aggVecs[i].Free()
	}
}

func (ctr *container) freeVector(proc *process.Process) {
	for i := range ctr.orderVecs {
		for j, vec := range ctr.orderVecs[i].Vec {
			if vec != nil {
				ctr.allocation.FreeVector(proc, vec)
				ctr.orderVecs[i].Vec[j] = nil
			}
		}
	}

	for i := range ctr.aggVecs {
		for j, vec := range ctr.aggVecs[i].Vec {
			if vec != nil {
				ctr.allocation.FreeVector(proc, vec)
				ctr.aggVecs[i].Vec[j] = nil
			}
		}
	}

}

// expressionMP is the pool expression executors charge: Window's accounted
// view when an account is bound, otherwise nil (unaccounted).
func (ctr *container) expressionMP(proc *process.Process) (*mpool.MPool, error) {
	if ctr.allocation.Account == nil {
		return nil, nil
	}
	return ctr.allocation.MP(proc)
}

func (ctr *container) clearSortState() {
	ctr.sels, ctr.ps, ctr.os = nil, nil, nil
	ctr.allocation.ReleaseMetadata(ctr.sortMetadata)
	ctr.sortMetadata = 0
}
