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

package mergeorder

import (
	"io"
	"os"

	"github.com/matrixorigin/matrixone/pkg/common"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/ordersites"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const maxBatchSizeToSend = 64 * mpool.MB
const defaultCacheBatchSize = 16
const spillMergeFanIn = 32
const spillMagic = 0x12345678DEADBEEF
const spillAppendDisableThreshold = int64(16 * common.MiB)
const spillAppendTargetMin = int64(32 * common.MiB)
const spillAppendTargetMax = int64(128 * common.MiB)
const spillAppendHardCapMax = int64(256 * common.MiB)
const batchSizeCheckInterval = 64
const maxDrainChunkRows = 256
const maxVarlenDrainChunkRows = 32
const maxWinnerChunkRows = 64

// Bound resident batch/index metadata to two external-merge fan-in levels.
const maxResidentBatches = spillMergeFanIn * spillMergeFanIn

var _ vm.Operator = new(MergeOrder)

var _ interface {
	SetAllocationAccount(*mpool.AllocationAccount) error
	ClearAllocationAccount(*mpool.AllocationAccount) error
} = new(MergeOrder)

const (
	receiving = iota
	normalSending
	pickUpSending
	spillSending
	finish
)

type MergeOrder struct {
	ctr container

	OrderBySpecs   []*plan.OrderBySpec
	SpillThreshold int64

	vm.OperatorBase
}

func (mergeOrder *MergeOrder) GetOperatorBase() *vm.OperatorBase {
	return &mergeOrder.OperatorBase
}

func init() {
	reuse.CreatePool[MergeOrder](
		func() *MergeOrder {
			return &MergeOrder{}
		},
		func(a *MergeOrder) {
			*a = MergeOrder{}
		},
		reuse.DefaultOptions[MergeOrder]().
			WithEnableChecker(),
	)
}

func (mergeOrder MergeOrder) TypeName() string {
	return opName
}

func NewArgument() *MergeOrder {
	return reuse.Alloc[MergeOrder](nil)
}

func (mergeOrder *MergeOrder) Release() {
	if mergeOrder != nil {
		reuse.Free[MergeOrder](mergeOrder, nil)
	}
}

type container struct {
	// operator status
	status int

	// batchList is the data structure to store the all the received batches
	batchList  []*batch.Batch
	orderCols  [][]*vector.Vector
	orderKeys  [][]vector.SQLColumn // of orderCols, for the in-memory merge
	orderTypes []types.Type
	// forwardedRun marks batchList[0] as producer-owned. It is only set for a
	// final run whose producer guarantees its lifetime through consumer cleanup.
	forwardedRun bool
	// forwardedOrderColOwned records ownership while the producer batch is
	// intact. Cleanup must not infer aliases after the producer clears bat.Vecs.
	forwardedOrderColOwned []bool
	// indexList[i] = k means the number of rows before k in batchList[i] has been merged and send.
	indexList []int64

	// expression executors for order columns.
	executors []colexec.ExpressionExecutor
	compares  vector.SQLCompares

	buf *batch.Batch
	// bufMP is the pool buf was created with. It is nil for a producer-owned
	// borrowed output, which cleanBuf only drops.
	bufMP       *mpool.MPool
	bufBorrowed bool
	// sortMP is the pool a standalone SortBatch charges its resident sorted
	// copies and result to; nil means proc's pool.
	sortMP *mpool.MPool

	allocationAccount *mpool.AllocationAccount
	// Accounted views of allocationViewPool, built on first use because the
	// account is bound before the operator knows its process pool.
	allocationViewPool   *mpool.MPool
	retainedAllocation   *mpool.MPool
	expressionAllocation *mpool.MPool
	outputAllocation     *mpool.MPool
	spillAllocation      *spillutil.SpillAllocationAccount
	budget               *process.ExecutionResourceGeneration
	growthParticipant    *process.ExecutionMemoryGrowthParticipant

	merger *runMerger // of batchList, for the in-memory merge

	// spill support
	spilling           bool
	spillThreshold     int64
	spillMemUsage      int64
	spillFS            fileservice.MutableFileService
	spillKeyIndexes    []int
	spillKeyCols       []*vector.Vector
	spillColPos        []int32
	spillRuns          []*spillRun
	spillReaders       []*spillRunReader
	spillActiveRun     *spillRun
	spillActiveWriter  spillWriteFlusher
	spillActiveBytes   int64
	spillAppendEnabled bool
	spillAppendTarget  int64
	spillTailCols      []*vector.Vector
	// spillTailMP is the pool spillTailCols were created with.
	spillTailMP    *mpool.MPool
	spillTailReady bool
}

type spillRun struct {
	file       *os.File
	batchCount int
	fdToken    *process.ExecutionSpillFDReservation
	diskToken  *process.ExecutionSpillDiskReservation
}

type spillWriteFlusher interface {
	io.Writer
	Flush() error
	Free()
}

type spillReader interface {
	io.Reader
	Buffered() int
	Free()
}

type spillRunReader struct {
	file        *os.File
	reader      spillReader
	fdToken     *process.ExecutionSpillFDReservation
	diskToken   *process.ExecutionSpillDiskReservation
	batch       *batch.Batch
	keyBatch    *batch.Batch
	orderCols   []*vector.Vector
	orderKeys   []vector.SQLColumn // of orderCols
	rowIdx      int64
	fixedWidth  bool
	rowBytes    int
	avgRowBytes int
}

func (mergeOrder *MergeOrder) Reset(proc *process.Process, pipelineFailed bool, err error) {
	mergeOrder.cleanBatchAndCol(proc)
	ctr := &mergeOrder.ctr
	clear(ctr.batchList)
	clear(ctr.orderCols)
	ctr.batchList = ctr.batchList[:0]
	ctr.orderCols = ctr.orderCols[:0]
	ctr.orderKeys = nil
	ctr.indexList = nil
	ctr.merger = nil
	ctr.status = receiving
	ctr.cleanupSpill(proc)

	for i := range ctr.executors {
		if ctr.executors[i] != nil {
			if ctr.allocationAccount != nil {
				ctr.executors[i].Free()
				ctr.executors[i] = nil
			} else {
				ctr.executors[i].ResetForNextQuery()
			}
		}
	}
	if ctr.allocationAccount != nil {
		ctr.executors = nil
	}
	if ctr.buf != nil {
		if ctr.allocationAccount != nil || ctr.bufBorrowed {
			// Accounted output cannot survive its statement-attempt boundary;
			// borrowed output is dropped because its producer owns the data.
			ctr.cleanBuf()
		} else {
			ctr.buf.CleanOnlyData()
		}
	}
	ctr.releaseGrowthParticipant()
	ctr.budget = nil
}

func (mergeOrder *MergeOrder) Free(proc *process.Process, pipelineFailed bool, err error) {
	mergeOrder.cleanBatchAndCol(proc)
	ctr := &mergeOrder.ctr
	ctr.batchList = nil
	ctr.orderCols = nil
	ctr.orderKeys = nil
	ctr.indexList = nil
	ctr.merger = nil
	ctr.cleanupSpill(proc)
	for i := range ctr.executors {
		if ctr.executors[i] != nil {
			ctr.executors[i].Free()
		}
	}
	ctr.executors = nil

	ctr.cleanBuf()
	ctr.releaseGrowthParticipant()
	ctr.budget = nil
}

func (mergeOrder *MergeOrder) SetAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if mergeOrder == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	return mergeOrder.ctr.setAllocationAccount(account)
}

func (mergeOrder *MergeOrder) ClearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if mergeOrder == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	return mergeOrder.ctr.clearAllocationAccount(account)
}

func (ctr *container) setAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if ctr == nil || account == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if ctr.allocationAccount != nil {
		if ctr.allocationAccount == account {
			return nil
		}
		return mpool.ErrAllocationAccountMismatch
	}
	if len(ctr.batchList) != 0 || len(ctr.executors) != 0 || ctr.buf != nil ||
		ctr.spillActiveRun != nil || len(ctr.spillRuns) != 0 ||
		len(ctr.spillReaders) != 0 {
		return mpool.ErrAllocationAccountInvariant
	}
	spill, err := spillutil.NewSpillAllocationAccount(
		account,
		mpool.AllocationOwnerOrder,
	)
	if err != nil {
		return err
	}
	ctr.allocationAccount = account
	ctr.allocationViewPool = nil
	ctr.retainedAllocation = nil
	ctr.expressionAllocation = nil
	ctr.outputAllocation = nil
	ctr.spillAllocation = spill
	return nil
}

// allocationViews builds the accounted views of mp the bound account charges
// through. It is a no-op when no account is bound or the views already view mp.
func (ctr *container) allocationViews(mp *mpool.MPool) error {
	if ctr.allocationAccount == nil || mp == nil ||
		(ctr.allocationViewPool == mp && ctr.retainedAllocation != nil) {
		return nil
	}
	views := [3]*mpool.MPool{}
	for i, site := range []mpool.AllocationSite{
		ordersites.MergeOrderRetainedData,
		ordersites.MergeOrderExpressionData,
		ordersites.MergeOrderOutputData,
	} {
		view, err := mp.WithAccount(
			ctr.allocationAccount,
			mpool.AllocationOwnerOrder,
			site,
			mpool.AllocationCapacityClassDefault,
		)
		if err != nil {
			return err
		}
		views[i] = view
	}
	ctr.allocationViewPool = mp
	ctr.retainedAllocation = views[0]
	ctr.expressionAllocation = views[1]
	ctr.outputAllocation = views[2]
	return nil
}

// retainedView returns the view retained input copies allocate through, or
// nil when no account is bound.
func (ctr *container) retainedView(proc *process.Process) (*mpool.MPool, error) {
	if err := ctr.allocationViews(proc.Mp()); err != nil {
		return nil, err
	}
	return ctr.retainedAllocation, nil
}

// outputView returns the view output batches allocate through, or nil when
// no account is bound.
func (ctr *container) outputView(proc *process.Process) (*mpool.MPool, error) {
	if err := ctr.allocationViews(proc.Mp()); err != nil {
		return nil, err
	}
	return ctr.outputAllocation, nil
}

// outputMP returns the pool output batches allocate from.
func (ctr *container) outputMP(proc *process.Process) (*mpool.MPool, error) {
	view, err := ctr.outputView(proc)
	if err != nil || view != nil {
		return view, err
	}
	return proc.Mp(), nil
}

// decodedMP returns the pool spill reads decode into.
func (ctr *container) decodedMP(proc *process.Process) (*mpool.MPool, error) {
	if ctr.spillAllocation == nil {
		return proc.Mp(), nil
	}
	return ctr.spillAllocation.DecodedMP(proc.Mp())
}

func (ctr *container) clearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if ctr == nil || ctr.allocationAccount == nil {
		return nil
	}
	if ctr.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if len(ctr.batchList) != 0 || len(ctr.orderCols) != 0 ||
		len(ctr.executors) != 0 || ctr.buf != nil || ctr.spillActiveRun != nil ||
		len(ctr.spillRuns) != 0 || len(ctr.spillReaders) != 0 ||
		ctr.spillActiveWriter != nil || len(ctr.spillTailCols) != 0 {
		return mpool.ErrAllocationAccountInvariant
	}
	ctr.allocationAccount = nil
	ctr.allocationViewPool = nil
	ctr.retainedAllocation = nil
	ctr.expressionAllocation = nil
	ctr.outputAllocation = nil
	ctr.spillAllocation = nil
	ctr.budget = nil
	return nil
}

func (mergeOrder *MergeOrder) cleanBatchAndCol(proc *process.Process) {
	ctr := &mergeOrder.ctr
	// Owned resident batches use residentMP; a forwarded final run is only
	// dropped because its producer remains the cleanup owner.
	for i := range ctr.batchList {
		if ctr.batchList[i] != nil && i < len(ctr.orderCols) && ctr.orderCols[i] != nil {
			ctr.freeResidentOrderColumns(proc, i)
		}
		if ctr.batchList[i] != nil {
			ctr.releaseResidentBatch(proc, i)
		}
	}
}

func (ctr *container) cleanupSpill(proc *process.Process) {
	// An active run has not been committed to spillRuns yet. Cleanup discards
	// it, so flushing would only perform useless I/O after cancellation/error.
	if ctr.spillActiveWriter != nil {
		ctr.spillActiveWriter.Free()
		ctr.spillActiveWriter = nil
	}
	if ctr.spillActiveRun != nil {
		ctr.spillActiveRun.close()
	}
	ctr.spillActiveRun = nil
	ctr.spillActiveBytes = 0
	ctr.clearSpillTailColumns(proc.Mp())
	for i := range ctr.spillReaders {
		ctr.spillReaders[i].close(proc)
	}
	ctr.spillReaders = nil
	closeSpillRuns(ctr.spillRuns)
	ctr.spillRuns = nil
	ctr.spilling = false
	ctr.spillMemUsage = 0
	ctr.spillFS = nil
	clear(ctr.spillKeyCols)
	ctr.spillKeyCols = nil
}

func (ctr *container) releaseGrowthParticipant() {
	if ctr == nil || ctr.growthParticipant == nil {
		return
	}
	ctr.growthParticipant.Release()
	ctr.growthParticipant = nil
}

func closeSpillRuns(runs []*spillRun) {
	for i := range runs {
		if runs[i] != nil {
			runs[i].close()
		}
	}
}

func (r *spillRun) close() {
	if r == nil {
		return
	}
	if r.file != nil {
		_ = r.file.Close()
		r.file = nil
	}
	if r.diskToken != nil {
		r.diskToken.Release()
		r.diskToken = nil
	}
	if r.fdToken != nil {
		r.fdToken.Release()
		r.fdToken = nil
	}
}

func (ctr *container) setSpillThreshold(threshold int64) {
	if threshold == 0 {
		fileCacheMem := fileservice.GlobalMemoryCacheSizeHint.Load()
		mem := (int64(system.MemoryTotal()) - fileCacheMem) / int64(system.GoMaxProcs()) / 8
		if mem < common.MiB*128 {
			mem = common.MiB * 128
		}
		ctr.spillThreshold = mem
	} else {
		ctr.spillThreshold = threshold
	}
	ctr.setSpillAppendPolicy()
}

func (ctr *container) setSpillAppendPolicy() {
	ctr.spillAppendEnabled = false
	ctr.spillAppendTarget = 0
	if ctr.spillThreshold <= spillAppendDisableThreshold {
		return
	}

	hardCap := ctr.spillThreshold
	if hardCap > spillAppendHardCapMax {
		hardCap = spillAppendHardCapMax
	}
	target := ctr.spillThreshold / 4
	if target < spillAppendTargetMin {
		target = spillAppendTargetMin
	}
	if target > spillAppendTargetMax {
		target = spillAppendTargetMax
	}
	if target > hardCap {
		target = hardCap
	}
	ctr.spillAppendEnabled = true
	ctr.spillAppendTarget = target
}

// freeOrderColumns frees the evaluated order columns not shared with bat.
// They are expression results, owned by their executors' pools.
func freeOrderColumns(_ *mpool.MPool, bat *batch.Batch, cols []*vector.Vector) {
	if len(cols) == 0 {
		return
	}
	for _, vec := range cols {
		if vec == nil {
			continue
		}
		if batchContainsVector(bat, vec) {
			continue
		}
		vec.Free(vec.MPool())
	}
}

// residentMP is the pool resident (batchList) batches are created with: the
// standalone SortBatch caller's pool, the retained view when an account is
// bound, otherwise proc's pool.
func (ctr *container) residentMP(proc *process.Process) *mpool.MPool {
	if ctr.sortMP != nil {
		return ctr.sortMP
	}
	if ctr.retainedAllocation != nil {
		return ctr.retainedAllocation
	}
	return proc.Mp()
}

// freeResidentOrderColumns releases only keys owned by MergeOrder. For a
// forwarded run, use the ownership recorded at admission rather than bat.Vecs,
// which the producer may already have cleared during child-first teardown.
func (ctr *container) freeResidentOrderColumns(proc *process.Process, index int) {
	bat := ctr.batchList[index]
	cols := ctr.orderCols[index]
	if index == 0 && ctr.forwardedRun {
		for i, vec := range cols {
			if vec != nil && ctr.forwardedOrderColOwned[i] {
				vec.Free(vec.MPool())
			}
		}
		ctr.forwardedOrderColOwned = nil
		return
	}
	freeOrderColumns(ctr.residentMP(proc), bat, cols)
}

// releaseResidentBatch releases one resident batch with its actual owner.
// A forwarded final run remains owned by its producer and is only dropped.
func (ctr *container) releaseResidentBatch(proc *process.Process, index int) {
	if index == 0 && ctr.forwardedRun {
		ctr.forwardedRun = false
		ctr.forwardedOrderColOwned = nil
		return
	}
	ctr.batchList[index].Clean(ctr.residentMP(proc))
}

// cleanBuf frees an owned output buffer with the pool it was created with and
// only drops a producer-owned borrowed output.
func (ctr *container) cleanBuf() {
	if ctr.buf != nil && !ctr.bufBorrowed {
		ctr.buf.Clean(ctr.bufMP)
	}
	ctr.buf = nil
	ctr.bufMP = nil
	ctr.bufBorrowed = false
}

// cleanOwned frees a batch whose vectors may come from different pools (a
// received input or a decoded spill batch) with each vector's own pool.
func cleanOwned(bat *batch.Batch) {
	if bat == nil {
		return
	}
	for i, vec := range bat.Vecs {
		if vec != nil {
			vec.Free(vec.MPool())
			bat.Vecs[i] = nil
		}
	}
	bat.Clean(nil)
}

func batchContainsVector(bat *batch.Batch, vec *vector.Vector) bool {
	for _, batVec := range bat.Vecs {
		if batVec == vec {
			return true
		}
	}
	return false
}

func (r *spillRunReader) close(proc *process.Process) {
	if r == nil {
		return
	}
	if r.batch != nil {
		cleanOwned(r.batch)
		r.batch = nil
	}
	if r.keyBatch != nil {
		cleanOwned(r.keyBatch)
		r.keyBatch = nil
	}
	r.orderCols = nil
	r.orderKeys = nil
	if r.file != nil {
		r.file.Close()
		r.file = nil
	}
	if r.reader != nil {
		r.reader.Free()
	}
	if r.diskToken != nil {
		r.diskToken.Release()
		r.diskToken = nil
	}
	if r.fdToken != nil {
		r.fdToken.Release()
		r.fdToken = nil
	}
	r.reader = nil
	r.rowIdx = 0
	r.fixedWidth = false
	r.rowBytes = 0
	r.avgRowBytes = 0
}

func (r *spillRunReader) reset(
	proc *process.Process,
	ctr *container,
	file *os.File,
) error {
	if r.reader != nil {
		r.reader.Free()
	}
	r.file = file
	r.rowIdx = 0
	reader, err := spillutil.NewAccountedFileReader(
		proc.Mp(),
		ctr.spillAllocation,
		file,
	)
	if err != nil {
		return err
	}
	r.reader = reader
	return nil
}

func (r *spillRunReader) refreshDrainProfile() {
	r.fixedWidth = true
	r.rowBytes = 0
	for _, vec := range r.batch.Vecs {
		typ := vec.GetType()
		if typ.IsVarlen() {
			r.fixedWidth = false
			r.rowBytes = 0
			break
		}
		r.rowBytes += typ.TypeSize()
	}
	if r.fixedWidth {
		if r.rowBytes < 1 {
			r.rowBytes = 1
		}
		r.avgRowBytes = r.rowBytes
		return
	}

	avg := r.batch.Size() / max(1, r.batch.RowCount())
	if avg < 1 {
		avg = 1
	}
	r.avgRowBytes = avg
}

func (r *spillRunReader) readNextBatch(proc *process.Process, ctr *container) (bool, error) {
	// A serialized spill batch is the reader's bounded I/O work unit. Check
	// before releasing the current batch contents so a known cancellation does
	// not consume or publish the next unit.
	if err, canceled := vm.CancelCheck(proc); canceled {
		return false, err
	}

	if r.batch != nil {
		r.batch.CleanOnlyData()
	}
	if r.keyBatch != nil {
		r.keyBatch.CleanOnlyData()
	}
	if r.batch == nil {
		r.batch = batch.NewWithSize(0)
	}
	if r.keyBatch == nil {
		r.keyBatch = batch.NewWithSize(0)
	}

	decodedMP, err := ctr.decodedMP(proc)
	if err != nil {
		return false, err
	}
	bat, keyBatch, err := readSpillBatches(proc, r.reader, r.batch, r.keyBatch, decodedMP)
	if err != nil {
		if err == io.EOF {
			return false, nil
		}
		return false, err
	}
	r.batch = bat
	r.keyBatch = keyBatch
	r.orderCols, err = ctr.restoreSpillOrderColumns(proc, r.batch, r.keyBatch, r.orderCols)
	if err != nil {
		return false, err
	}
	r.orderKeys = vector.AppendSQLColumns(r.orderKeys[:0], r.orderCols...)
	r.refreshDrainProfile()
	r.rowIdx = 0
	// The synchronous read/unmarshal cannot be interrupted. Observe cancellation
	// once it completes, before the refilled batch becomes visible to heap/copy
	// work in the caller.
	if err, canceled := vm.CancelCheck(proc); canceled {
		return false, err
	}
	return true, nil
}
