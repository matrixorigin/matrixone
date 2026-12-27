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

package hashbuild

import (
	"context"

	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/membershipcollect"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillio"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

var _ vm.Operator = new(HashBuild)

var hashBuildSpillSequence atomic.Uint64

const (
	BuildHashMap = iota
	HandleRuntimeFilter
	SendJoinMap
	SendSucceed
)

const (
	HashBuildSpillAllocationSiteSelectedData mpool.AllocationSite = iota + 64
	HashBuildSpillAllocationSiteSelectedArea
	_ // reserved: was HashBuildSpillAllocationSiteSelectedNulls
	_ // reserved: was HashBuildSpillAllocationSiteSelectedGrouping
	HashBuildSpillAllocationSiteHashValues
	HashBuildSpillAllocationSiteRowIDs
	HashBuildSpillAllocationSiteMarshalBuffer
	HashBuildSpillAllocationSiteCoalesceBuffer
	HashBuildSpillAllocationSiteKeyFilter
)

const (
	HashBuildAllocationSiteHashCell mpool.AllocationSite = iota + 24
	HashBuildAllocationSiteHashDescriptor
	HashBuildAllocationSiteBatchData
	HashBuildAllocationSiteBatchArea
	_ // reserved: was HashBuildAllocationSiteBatchNulls
	_ // reserved: was HashBuildAllocationSiteBatchGrouping
	HashBuildAllocationSiteGroupSels
	HashBuildAllocationSiteHashIterator
)

// Runtime-filter keys and their published wire payload have lifetimes that
// differ from copied build batches: keys die after publication while the
// payload lives on the message board until every receiver destroys it. Keep
// their sites distinct from both the builder and SpillEngine ranges.
const (
	HashBuildAllocationSiteUniqueKeyData mpool.AllocationSite = iota + 44
	HashBuildAllocationSiteUniqueKeyArea
	_ // reserved: was HashBuildAllocationSiteUniqueKeyNulls
	_ // reserved: was HashBuildAllocationSiteUniqueKeyGrouping
	HashBuildAllocationSiteRuntimeFilterPayload
	HashBuildAllocationSiteRuntimeFilterScratch
	HashBuildAllocationSiteDedupIgnoreBitmap
	HashBuildAllocationSiteDedupDeleteBitmap
	HashBuildAllocationSiteDedupLastRows
	HashBuildAllocationSiteDedupSurvivorRows
	HashBuildAllocationSiteDedupSurvivorPriority
	HashBuildAllocationSiteDedupDiscardedRows
	HashBuildAllocationSiteDedupDeleteOnlyData
	HashBuildAllocationSiteDedupDeleteOnlyArea
	_ // reserved: was HashBuildAllocationSiteDedupDeleteOnlyNulls
	_ // reserved: was HashBuildAllocationSiteDedupDeleteOnlyGrouping
)

const HashBuildAllocationSiteBatchRowEnds mpool.AllocationSite = 61

// HashBuildAllocationSiteNullKeyRows is the bitmap of the build rows whose
// key is NULL (HashmapBuilder.RecordNullKeyRows).
const HashBuildAllocationSiteNullKeyRows mpool.AllocationSite = 62

type container struct {
	state           int
	runtimeFilterIn bool
	// terminalPublished is the per-execution generation gate for the JoinMap
	// dependency.  A successful JoinMap or a BuildError wins this gate exactly
	// once; Reset/Free/cancel paths cannot replace or duplicate it.
	terminalPublished uint32
	terminalMu        sync.Mutex
	runtimeFilterDone bool
	diagnosticsLogged bool
	hashmapBuilder    HashmapBuilder
	membership        membershipBuild
	// joinMembership is the membership share the join map takes instead of a hash map.
	joinMembership docfilter.MembershipFilter
	// Build owns the dormant named-file bundle until JoinMap publication wins;
	// after that JoinMap/SpillEngine owns it and invokes release exactly once.
	spillBundle *spillFileBundle

	// Failed unlinks outlive the execution, never an active writer bundle.
	pendingSpillDeletes []spillFileDelete

	spillFS        fileservice.MutableFileService
	spillUUID      string // unique prefix for named spill paths
	spillThreshold int64
	// A zero configured threshold uses the statement/CN budget which remains
	// after admitted allocations and exact recovery floors. The participant is
	// live only while build() can still choose to retain another input batch.
	autoSpill               bool
	memoryGrowthParticipant *process.ExecutionMemoryGrowthParticipant
	autoSpillTriggered      bool
	autoSpillLimitAtTrigger uint64
	// Monotone while ingress can retain batches; Prepare starts a new generation.
	// Only the spill projection uses this bit, not the final hashmap selection.

	// reusable buffers for spill operations
	spillHashValues []uint64
	// spillBucketRowIds stores one contiguous row-id array for the current
	// input batch.  spillBucketOffsets identifies each bucket's sub-slice;
	// keeping one array avoids the 32 independent append/growth paths used by
	// the old scatter implementation.
	spillBucketRowIds      []int64
	spillBucketOffsets     [spillNumBuckets + 1]int64
	spillBucketWriteRows   [spillNumBuckets]int64
	spillKeyVecs           []*vector.Vector
	spillBatchAllocation   *mpool.AccountBinding
	spillAllocationMP      *mpool.MPool
	spillAccountedWrite    *mpool.AccountedBuffer
	spillAccountedBuckets  [spillNumBuckets]*mpool.AccountedBuffer
	spillCoalesceDisabled  bool
	recoveryCapacity       *process.ExecutionRecoveryCapacity
	recoveryCapacityClass  mpool.AllocationCapacityClass
	expressionRecoveryPeak uint64
	expressionRecoveryRows int
	spillRecoveryPeak      uint64
	// cached expression executors for spill (reused across batches)
	spillExprExecs  []colexec.ExpressionExecutor
	spillConditions []*plan.Expr

	// domainSource is live from Prepare until this build completes it.
	domainSource *runtimefilter.LocalDomainSource
	// listHasRow: a batch.IsListHasRowMark arrived (another bucket's list has a row).
	listHasRow    bool
	domainRows    int64
	domainElapsed time.Duration
}

// spillFileBundle is deliberately owned by hashbuild. A bucket retains its
// durable name and disk reservation, but owns an FD only around one physical
// read/write. Build converts each dormant entry to message.SpillFile at
// handoff. Keeping all tokens together prevents a file from becoming an
// unaccounted orphan on partial failures.
type spillFileBundle struct {
	keyFilter   *message.SpillKeyFilter
	mu          sync.Mutex
	entries     map[int]*spillFileEntry
	released    bool
	writeWindow uint64
}

type spillFileEntry struct {
	file       *os.File
	fdToken    *process.ExecutionSpillFDReservation
	cacheToken *process.ExecutionTransientMemoryReservation
	diskToken  *process.ExecutionSpillDiskReservation
	fs         fileservice.MutableFileService
	name       string
	created    bool
	rows       int64
	bytes      uint64
	bucket     int
	writeCache spillio.SequentialWriteCache
}

func (b *spillFileBundle) dropKeyFilter() {
	if b != nil {
		b.keyFilter.Free()
		b.keyFilter = nil
	}
}

type spillFileDelete struct {
	// An unpublished handoff has already closed its opener and has only
	// the failed remove/refund callbacks left.
	handoff   *message.SpillFile
	fs        fileservice.MutableFileService
	name      string
	diskToken *process.ExecutionSpillDiskReservation
}

func (d spillFileDelete) release() bool {
	if d.handoff != nil {
		pending, _ := d.handoff.CloseAndReportPending()
		return !pending
	}
	if d.fs != nil && d.name != "" {
		err := message.RemoveSpillFile(func() error { return d.fs.RemoveFile(context.Background(), d.name) })
		if err != nil {
			logutil.Errorf("remove HashBuild spill file %q: %v; retaining disk charge", d.name, err)
			return false
		}
	}
	d.diskToken.Release()
	return true
}

func (b *spillFileBundle) release() (pending []spillFileDelete) {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	b.released = true
	b.dropKeyFilter()
	entries := b.entries
	b.entries = nil
	b.mu.Unlock()
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		if entry.file != nil {
			_ = entry.file.Close()
		}
		entry.fdToken.Release()
		entry.cacheToken.Release()
		deletion := spillFileDelete{fs: entry.fs, name: entry.name, diskToken: entry.diskToken}
		if !deletion.release() {
			pending = append(pending, deletion)
		}
	}
	return pending
}

func (b *spillFileBundle) openFile(
	ctx context.Context,
	budget *process.ExecutionResourceGeneration,
	bucket int,
	fs fileservice.MutableFileService,
	name string,
) (*os.File, error) {
	if b == nil || budget == nil || fs == nil || name == "" ||
		bucket < 0 || bucket >= spillNumBuckets {
		return nil, process.ErrExecutionResourceInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return nil, process.ErrExecutionSpillReservationInactive
	}
	if b.entries == nil {
		b.entries = make(map[int]*spillFileEntry)
	}
	entry := b.entries[bucket]
	if entry == nil {
		entry = &spillFileEntry{bucket: bucket, fs: fs, name: name}
		b.entries[bucket] = entry
	}
	if entry.file != nil || entry.fdToken != nil || entry.name != name {
		return nil, process.ErrExecutionResourceInvalid
	}
	token, err := budget.ReserveSpillFD(1)
	if err != nil {
		return nil, err
	}
	var file *os.File
	if entry.created {
		file, err = fs.OpenFile(ctx, name)
		if err == nil {
			_, err = file.Seek(0, io.SeekEnd)
		}
	} else {
		file, err = fs.CreateFile(ctx, name)
	}
	if err != nil {
		if file != nil {
			_ = file.Close()
		}
		token.Release()
		return nil, err
	}
	entry.file = file
	entry.fdToken = token
	entry.created = true
	return file, nil
}

func closeSpillEntry(entry *spillFileEntry) error {
	file := entry.file
	token := entry.fdToken
	entry.file = nil
	entry.fdToken = nil
	err := file.Close()
	token.Release()
	return err
}

func (b *spillFileBundle) closeFile(bucket int) error {
	if b == nil || bucket < 0 || bucket >= spillNumBuckets {
		return process.ErrExecutionResourceInvalid
	}
	b.mu.Lock()
	entry := b.entries[bucket]
	if entry == nil || entry.file == nil || entry.fdToken == nil {
		b.mu.Unlock()
		return process.ErrExecutionResourceInvalid
	}
	file := entry.file
	token := entry.fdToken
	entry.file = nil
	entry.fdToken = nil
	b.mu.Unlock()
	err := file.Close()
	token.Release()
	return err
}

func (b *spillFileBundle) admitWrite(bucket int, budget *process.ExecutionResourceGeneration, size uint64) error {
	if b == nil || budget == nil || bucket < 0 || bucket >= spillNumBuckets {
		return process.ErrExecutionResourceInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released {
		return process.ErrExecutionSpillReservationInactive
	}
	entry := b.entries[bucket]
	if entry == nil {
		return process.ErrExecutionResourceInvalid
	}
	var err error
	if entry.diskToken == nil {
		entry.diskToken, err = budget.ReserveSpillDisk(size)
	} else {
		err = entry.diskToken.Grow(size)
	}
	if err != nil {
		return err
	}

	// Only the append crossing the default window can benefit from a larger
	// grant. If admission fails, continue with the bounded default.
	const small = spillio.DefaultWriteCacheBytes
	if entry.bytes <= small && size > small-entry.bytes && b.writeWindow > small {
		entry.cacheToken, _ = budget.ReserveTransientMemory(b.writeWindow)
		if entry.cacheToken != nil {
			entry.writeCache.GrowWindow(int64(b.writeWindow))
		}
	}
	return nil
}

func (b *spillFileBundle) recordDiskWrite(
	bucket int,
	file *os.File,
	rows int64,
	bytes uint64,
) error {
	if b == nil || bucket < 0 || bucket >= spillNumBuckets {
		return process.ErrExecutionResourceInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.entries[bucket]
	if entry == nil || entry.file != file || bytes > uint64(^uint(0)>>1) {
		return process.ErrExecutionResourceInvalid
	}
	if err := entry.writeCache.RecordWrite(file, int(bytes)); err != nil {
		return err
	}
	entry.rows += rows
	if ^uint64(0)-entry.bytes >= bytes {
		entry.bytes += bytes
	} else {
		entry.bytes = ^uint64(0)
	}
	return nil
}

func (b *spillFileBundle) accountedFiles(
	ctx context.Context,
	budget *process.ExecutionResourceGeneration,
) ([]*message.SpillFile, error) {
	if b == nil {
		return nil, nil
	}
	if budget == nil {
		return nil, process.ErrExecutionResourceInvalid
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	files := make([]*message.SpillFile, spillNumBuckets)
	if b.released {
		return nil, process.ErrExecutionSpillReservationInactive
	}
	// Submit outstanding tails together before waiting on any one file.
	// A small file may still have dirty pages without a larger window.
	for _, entry := range b.entries {
		if entry == nil || !entry.writeCache.HasPendingTail() {
			continue
		}
		if entry.file != nil || entry.fdToken != nil {
			return nil, process.ErrExecutionResourceInvalid
		}
		token, err := budget.ReserveSpillFD(1)
		if err != nil {
			return nil, err
		}
		file, err := entry.fs.OpenFile(ctx, entry.name)
		if err != nil {
			token.Release()
			return nil, err
		}
		entry.file, entry.fdToken = file, token
		entry.writeCache.SubmitTail(file)
		if err := closeSpillEntry(entry); err != nil {
			return nil, err
		}
	}
	for bucket, entry := range b.entries {
		if entry == nil || entry.fs == nil || entry.name == "" ||
			entry.file != nil || entry.fdToken != nil || !entry.created ||
			entry.bucket != bucket {
			return nil, process.ErrExecutionResourceInvalid
		}
		fdToken, err := budget.ReserveSpillFD(1)
		if err != nil {
			return nil, err
		}
		file, err := entry.fs.OpenFile(ctx, entry.name)
		if err != nil {
			fdToken.Release()
			return nil, err
		}
		if err := validateSpillFileSize(file, entry.bytes); err != nil {
			_ = file.Close()
			fdToken.Release()
			return nil, err
		}
		entry.writeCache.Finish(file)
		// Return optional writer memory before the recovery reader is admitted.
		// Queued buckets retain neither FDs nor write-cache memory grants.
		entry.cacheToken.Release()
		entry.cacheToken = nil
		if err := file.Close(); err != nil {
			fdToken.Release()
			return nil, err
		}
		fdToken.Release()
		fs, name, disk := entry.fs, entry.name, entry.diskToken
		accounted := message.NewReopenableSpillFile(
			func(ctx context.Context) (*os.File, error) {
				return fs.OpenFile(ctx, name)
			},
			func() error {
				return fs.RemoveFile(context.Background(), name)
			},
			entry.rows,
			entry.bytes,
			func() { disk.Release() },
		)
		files[bucket] = accounted
	}
	for _, entry := range b.entries {
		entry.diskToken = nil
	}
	b.entries = nil
	b.released = true
	return files, nil
}

func validateSpillFileSize(file *os.File, expected uint64) error {
	if file == nil || expected == 0 {
		return process.ErrExecutionResourceInvalid
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() < 0 || uint64(info.Size()) != expected {
		return moerr.NewInternalErrorf(
			context.Background(),
			"corrupted spill file size: expected=%d actual=%d",
			expected,
			info.Size(),
		)
	}
	return nil
}

type HashBuild struct {
	// Local proof that the only consumer discards unmatched probe rows.
	LocalSpillKeyFilter bool
	// LocalDedupSpill is a coordinator-only proof. It does not change
	// JoinMap routing and is deliberately absent from remote pipelines.
	LocalDedupSpill bool
	// DirectInput consumes a same-lane batch-only build through ExecYield
	// checkpoints. Hash and spill builds keep their existing pipeline contract.
	DirectInput bool
	ctr         container
	NeedHashMap bool
	// MembershipProbe marks a build whose join probes only for key presence: an exact
	// integer membership replaces its hash map.
	MembershipProbe bool
	// MembershipGroup, when set, holds the membership keys its collectors gathered
	// from the build pipelines; the hash build then does not collect them.
	MembershipGroup  *membershipcollect.Group
	HashOnPK         bool
	NeedBatches      bool
	NeedAllocateSels bool
	TrackNullKeys    bool
	// NullAwareOuter: this build is the outer side of a null-aware RIGHT
	// ANTI join (x NOT IN (list)): it records its NULL-key rows and publishes no
	// join filter when one exists.
	NullAwareOuter                bool
	IsShuffle                     bool
	Conditions                    []*plan.Expr
	OwnsConstantFilterDiagnostics bool
	JoinDiagnostic                *colexec.DeferredJoinDiagnostic
	JoinMapTag                    int32
	JoinMapRefCnt                 int32
	ShuffleIdx                    int32
	RuntimeFilterSpec             *plan.RuntimeFilterSpec
	// OptionalRuntimeFilterMaxKeyBytes bounds each variable-length key component
	// before copying. When positive, the optional filter's UpperLimit also bounds
	// retained key count. Zero keeps ordinary runtime-filter collection unchanged.
	OptionalRuntimeFilterMaxKeyBytes int
	SpillThreshold                   int64
	// LocalDomain, bound by compile for one execution, receives the join key
	// (Conditions[0]) of every input batch: this build is source LocalDomainID
	// of the domain's LocalDomainSources, one per build of the join. Zero
	// sources means this is the join's only build, copied per worker of its
	// scope: each copy is source ParallelID of its MaxParallel.
	LocalDomain        *runtimefilter.LocalDomain
	LocalDomainID      int
	LocalDomainSources int

	IsDedup                   bool
	DedupBuildKeepLast        bool
	DelColIdx                 int32
	OnDuplicateAction         plan.Node_OnDuplicateAction
	DedupColName              string
	DedupColTypes             []plan.Type
	DedupKeyExprs             []*plan.Expr
	AuxiliaryRowIdColIdx      int32
	DedupDeleteMarkerColIdx   int32
	DedupDeleteKeepColIdxList []int32

	// MarkWitnessCond is an optional, probe-independent predicate. A TRUE
	// row fixes the MARK result, so later build batches are unnecessary.
	MarkWitnessCond *plan.Expr

	vm.OperatorBase
}

func (hashBuild *HashBuild) GetOperatorBase() *vm.OperatorBase {
	return &hashBuild.OperatorBase
}

// SetAllocationAccount selects immutable provenance for the hash-table owner
// before Prepare. Compile invokes it once for each execution attempt; Reset
// clears the selection only after producer or JoinMap ownership has moved on.
func (hashBuild *HashBuild) SetAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	selection, err := mpool.NewAccountBinding(
		account,
		mpool.AllocationOwnerHashBuild,
		HashBuildSpillAllocationSiteSelectedData,
	)
	if err != nil {
		return err
	}
	if err := hashBuild.ctr.hashmapBuilder.SetAllocationAccount(account); err != nil {
		return err
	}
	hashBuild.ctr.spillBatchAllocation = selection
	return nil
}

func (hashBuild *HashBuild) installRecoveryCapacity(
	budget *process.ExecutionResourceGeneration,
) error {
	ctr := &hashBuild.ctr
	account := ctr.hashmapBuilder.mapAllocationAccount
	if account == nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if ctr.recoveryCapacity != nil {
		if ctr.recoveryCapacityClass == mpool.AllocationCapacityClassDefault ||
			ctr.hashmapBuilder.recoveryCapacityClass != ctr.recoveryCapacityClass {
			return mpool.ErrAllocationAccountInvariant
		}
		return nil
	}
	if ctr.recoveryCapacityClass != mpool.AllocationCapacityClassDefault {
		return mpool.ErrAllocationAccountInvariant
	}
	capacity, err := process.NewExecutionRecoveryCapacity(budget)
	if err != nil {
		return err
	}
	class, err := account.RegisterCapacityController(capacity)
	if err != nil {
		_ = capacity.Close()
		return err
	}
	selection, err := mpool.NewAccountBindingWithCapacityClass(
		account,
		mpool.AllocationOwnerHashBuild,
		HashBuildSpillAllocationSiteSelectedData,
		class,
	)
	if err != nil {
		_ = account.UnregisterCapacityController(class, capacity)
		_ = capacity.Close()
		return err
	}
	ctr.recoveryCapacity = capacity
	ctr.recoveryCapacityClass = class
	ctr.spillBatchAllocation = selection
	ctr.hashmapBuilder.recoveryCapacityClass = class
	return nil
}

// releaseRecoveryCapacity returns recovery headroom at a terminal build result,
// after all scratch borrowers have been dropped. restoreDefault keeps later
// test/reuse allocations on the statement's ordinary controller;
// statement teardown passes false and drops the selection immediately afterward.
func (hashBuild *HashBuild) releaseRecoveryCapacity(
	account *mpool.AllocationAccount,
	restoreDefault bool,
) error {
	ctr := &hashBuild.ctr
	if ctr.recoveryCapacity == nil {
		return nil
	}
	if account == nil || ctr.recoveryCapacityClass ==
		mpool.AllocationCapacityClassDefault {
		return mpool.ErrAllocationAccountInvariant
	}
	capacity := ctr.recoveryCapacity
	class := ctr.recoveryCapacityClass
	if err := capacity.Close(); err != nil {
		return err
	}
	if err := account.UnregisterCapacityController(class, capacity); err != nil {
		return err
	}
	ctr.recoveryCapacity = nil
	ctr.recoveryCapacityClass = mpool.AllocationCapacityClassDefault
	ctr.expressionRecoveryPeak = 0
	ctr.expressionRecoveryRows = 0
	ctr.spillRecoveryPeak = 0
	ctr.hashmapBuilder.recoveryCapacityClass =
		mpool.AllocationCapacityClassDefault
	if !restoreDefault {
		ctr.spillBatchAllocation = nil
		return nil
	}
	selection, err := mpool.NewAccountBinding(
		account,
		mpool.AllocationOwnerHashBuild,
		HashBuildSpillAllocationSiteSelectedData,
	)
	if err != nil {
		ctr.spillBatchAllocation = nil
		return err
	}
	ctr.spillBatchAllocation = selection
	return nil
}

// SetAllocationAccount installs the physical allocation provenance shared by
// the producer HashBuild and SpillEngine rebuild builders. A builder is always
// single-generation and clears the selection only after all owned resources
// have either been freed or transferred to a JoinMap.
func (hb *HashmapBuilder) SetAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	builder := hb
	if builder.mapAllocationAccount != nil {
		if builder.mapAllocationAccount == account {
			return nil
		}
		return mpool.ErrAllocationAccountMismatch
	}
	selection, err := hashtable.NewAllocationAccountSelection(
		account,
		mpool.AllocationOwnerHashBuild,
		HashBuildAllocationSiteHashCell,
		HashBuildAllocationSiteHashDescriptor,
	)
	if err != nil {
		return err
	}
	iteratorAllocation, err := hashmap.NewIteratorAllocation(
		account,
		mpool.AllocationOwnerHashBuild,
		HashBuildAllocationSiteHashIterator,
	)
	if err != nil {
		return err
	}
	batchSelection, err := mpool.NewAccountBinding(
		account,
		mpool.AllocationOwnerHashBuild,
		HashBuildAllocationSiteBatchData,
	)
	if err != nil {
		return err
	}
	uniqueKeySelection, err := mpool.NewAccountBinding(
		account,
		mpool.AllocationOwnerHashBuild,
		HashBuildAllocationSiteUniqueKeyData,
	)
	if err != nil {
		return err
	}
	builder.mapAllocationAccount = account
	builder.mapAllocation = selection
	builder.iteratorAllocation = iteratorAllocation
	builder.batchAllocation = batchSelection
	builder.uniqueKeyAllocation = uniqueKeySelection
	return nil
}

func (hashBuild *HashBuild) ClearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	builder := &hashBuild.ctr.hashmapBuilder
	if len(hashBuild.ctr.spillExprExecs) != 0 {
		return mpool.ErrAllocationAccountInvariant
	}
	if hashBuild.ctr.spillAllocationMP != nil ||
		hashBuild.ctr.spillAccountedWrite != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	for _, buffer := range hashBuild.ctr.spillAccountedBuckets {
		if buffer != nil {
			return mpool.ErrAllocationAccountInvariant
		}
	}
	if hashBuild.ctr.recoveryCapacity != nil {
		if err := hashBuild.releaseRecoveryCapacity(account, false); err != nil {
			return err
		}
	}
	if err := builder.ClearAllocationAccount(account); err != nil {
		return err
	}
	hashBuild.ctr.spillBatchAllocation = nil
	return nil
}

// ClearAllocationAccount verifies that no builder-owned object can allocate
// through the generation before dropping its selections.
func (hb *HashmapBuilder) ClearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	builder := hb
	if builder.mapAllocationAccount == nil {
		return nil
	}
	if builder.mapAllocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if builder.IntHashMap != nil || builder.StrHashMap != nil ||
		len(builder.Batches.Buf) != 0 || builder.Sels.Size() != 0 ||
		builder.batchRowEnds != nil ||
		len(builder.executors) != 0 || len(builder.curVecs) != 0 ||
		len(builder.uniqueKeys.first.vecs) != 0 ||
		len(builder.uniqueKeys.rest) != 0 || builder.uniqueKeys.directory != nil ||
		builder.IgnoreRows != nil || builder.DelRows != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	builder.mapAllocationAccount = nil
	builder.mapAllocation = nil
	builder.iteratorAllocation = nil
	builder.batchAllocation = nil
	builder.uniqueKeyAllocation = nil
	builder.recoveryCapacityClass = mpool.AllocationCapacityClassDefault
	return nil
}

func init() {
	reuse.CreatePool[HashBuild](
		func() *HashBuild {
			return &HashBuild{}
		},
		func(a *HashBuild) {
			// Preserve cached iterators across pool resets to avoid reallocating
			// short-lived iterator buffers. Detach owners so old hashmaps can be GC'd.
			intItr, strItr := a.ctr.hashmapBuilder.ExtractCachedIteratorsForReuse()

			*a = HashBuild{}
			a.ctr.hashmapBuilder.RestoreCachedIterators(intItr, strItr)
		},
		reuse.DefaultOptions[HashBuild]().
			WithEnableChecker(),
	)
}

func (hashBuild *HashBuild) TypeName() string {
	return opName
}

func NewArgument() *HashBuild {
	return reuse.Alloc[HashBuild](nil)
}

func (hashBuild *HashBuild) Release() {
	if hashBuild != nil {
		reuse.Free[HashBuild](hashBuild, nil)
	}
}

func (hashBuild *HashBuild) Reset(proc *process.Process, pipelineFailed bool, err error) {
	hashBuild.ctr.terminalMu.Lock()
	defer hashBuild.ctr.terminalMu.Unlock()
	hashBuild.logDiagnostics(proc, pipelineFailed, err)
	hashBuild.ctr.releaseMemoryGrowthParticipant()
	runtimeSucceed := hashBuild.ctr.state > HandleRuntimeFilter
	mapSucceed := hashBuild.ctr.state == SendSucceed

	// Call publishes producer failures/retirement before consumers can block
	// cleanup. Reset is the fallback for paths that never reached Call;
	// publication is non-blocking and guarded once per execution generation.
	if !mapSucceed {
		if pipelineFailed || err != nil {
			if err == nil {
				err = moerr.NewQueryInterrupted(proc.Ctx)
			}
			hashBuild.publishBuildError(proc, err)
		} else {
			// Preserve the established nil JoinMap convention for a true empty
			// build and for cleanup paths that completed without a map.
			hashBuild.publishJoinMap(proc, nil)
		}
	}

	hashBuild.ctr.membership.release()
	hashBuild.ctr.releaseJoinMembership()
	if hashBuild.MembershipGroup != nil {
		hashBuild.MembershipGroup.Reset()
	}
	hashBuild.ctr.hashmapBuilder.Reset(proc, !mapSucceed)
	hashBuild.ctr.dropSpillScratchBuffers()
	// Only clean up build files when the join map was NOT successfully sent.
	// When mapSucceed=true, hashjoin owns the files and deletes them after reading.
	hashBuild.ctr.retryPendingSpillDeletes()
	if !mapSucceed {
		hashBuild.ctr.retireSpillBundle()
	}
	hashBuild.ctr.spillFS = nil
	hashBuild.ctr.listHasRow = false
	hashBuild.ctr.state = BuildHashMap
	hashBuild.ctr.runtimeFilterIn = false
	if !hashBuild.ctr.runtimeFilterDone {
		if pipelineFailed || err != nil {
			hashBuild.finalizeFailedRuntimeFilter(proc, err)
		} else {
			message.FinalizeRuntimeFilter(hashBuild.RuntimeFilterSpec, runtimeSucceed, proc.GetMessageBoard())
			hashBuild.ctr.runtimeFilterDone = hashBuild.RuntimeFilterSpec != nil
		}
	}
	// The domain belongs to this execution; compile binds a new one per run.
	hashBuild.completeLocalDomain(true)
	hashBuild.LocalDomain = nil
	// Keep the terminal gate closed for this execution generation. Prepare is
	// the only boundary that opens it for the next generation, which makes
	// repeated Reset calls idempotent.
}
func (hashBuild *HashBuild) Free(proc *process.Process, pipelineFailed bool, err error) {
	hashBuild.ctr.terminalMu.Lock()
	defer hashBuild.ctr.terminalMu.Unlock()
	hashBuild.logDiagnostics(proc, pipelineFailed, err)
	hashBuild.ctr.releaseMemoryGrowthParticipant()
	// Normally Reset runs before Free.  Keep Free as a safe fallback for
	// cancellation/error cleanup paths that bypass Reset, while preserving the
	// exactly-once generation gate.
	if atomic.LoadUint32(&hashBuild.ctr.terminalPublished) == 0 && (pipelineFailed || err != nil) {
		if err == nil {
			err = moerr.NewQueryInterrupted(proc.Ctx)
		}
		hashBuild.publishBuildError(proc, err)
	}
	hashBuild.completeLocalDomain(true)
	hashBuild.LocalDomain = nil
	hashBuild.ctr.retryPendingSpillDeletes()
	hashBuild.ctr.retireSpillBundle()
	hashBuild.ctr.spillFS = nil
	hashBuild.ctr.membership.release()
	hashBuild.ctr.releaseJoinMembership()
	if hashBuild.MembershipGroup != nil {
		hashBuild.MembershipGroup.Free()
	}
	hashBuild.ctr.hashmapBuilder.Free(proc)
	hashBuild.ctr.freeSpillExprExecs()
	hashBuild.ctr.dropSpillScratchBuffers()
}

func (hashBuild *HashBuild) logDiagnostics(proc *process.Process, pipelineFailed bool, err error) {
	if hashBuild.ctr.diagnosticsLogged {
		return
	}
	hashBuild.ctr.diagnosticsLogged = true
	if proc == nil || hashBuild.OpAnalyzer == nil {
		return
	}
	extra := hashBuild.OpAnalyzer.GetOpStats().ExtraStats
	if !hasHashBuildDiagnosticStats(extra) {
		return
	}
	logutil.Info("operator diagnostic summary",
		trace.ContextField(proc.Ctx),
		zap.String("query_id", proc.QueryId()),
		zap.String("operator", opName),
		zap.Int("node_idx", hashBuild.GetIdx()),
		zap.Int32("shuffle_idx", hashBuild.ShuffleIdx),
		zap.Bool("pipeline_failed", pipelineFailed),
		zap.Error(err),
		zap.Any("extra_stats", extra))
}

func hasHashBuildDiagnosticStats(extra map[string]int64) bool {
	return extra["HashBuildSpillStarts"] != 0 ||
		extra["HashBuildAdaptiveSpillStarts"] != 0 ||
		extra["QueryHashBudgetRejects"] != 0 ||
		extra["HashBuildRuntimeFilterCollectionFallbacks"] != 0 ||
		extra["HashBuildRuntimeFilterBudgetFallbacks"] != 0 ||
		extra["HashBuildRuntimeFilterAllocationFallbacks"] != 0 ||
		extra["HashBuildSpillRecoveryReserveRejects"] != 0
}

func (hashBuild *HashBuild) publishJoinMap(proc *process.Process, jm *message.JoinMap) bool {
	if !atomic.CompareAndSwapUint32(&hashBuild.ctr.terminalPublished, 0, 1) {
		return false
	}
	if !message.SendJoinMapResult(
		message.NewJoinMapResult(jm).WithListHasRow(hashBuild.ctr.listHasRow),
		hashBuild.JoinMapTag,
		hashBuild.IsShuffle,
		hashBuild.ShuffleIdx,
		proc.GetMessageBoard(),
	) {
		atomic.StoreUint32(&hashBuild.ctr.terminalPublished, 0)
		return false
	}
	return true
}

func (hashBuild *HashBuild) publishBuildError(proc *process.Process, err error) bool {
	if !atomic.CompareAndSwapUint32(&hashBuild.ctr.terminalPublished, 0, 1) {
		return false
	}
	if !message.FinalizeJoinMapBuildError(
		proc.GetMessageBoard(),
		hashBuild.JoinMapTag,
		hashBuild.IsShuffle,
		hashBuild.ShuffleIdx,
		err,
	) {
		atomic.StoreUint32(&hashBuild.ctr.terminalPublished, 0)
		return false
	}
	return true
}

// retireUnpublishedSpillPayload drops the producer budget and healthy files.
// A real publication moves ownership to the message board instead.
func (ctr *container) retireUnpublishedSpillPayload(payload message.SpillBuildPayload) {
	_ = payload.Close()
	for _, file := range payload.Files {
		if file != nil {
			ctr.pendingSpillDeletes = append(ctr.pendingSpillDeletes, spillFileDelete{handoff: file})
		}
	}
}

func (ctr *container) retryPendingSpillDeletes() {
	pending := ctr.pendingSpillDeletes
	remaining := pending[:0]
	for _, deletion := range pending {
		if !deletion.release() {
			remaining = append(remaining, deletion)
		}
	}
	clear(pending[len(remaining):])
	if len(remaining) == 0 {
		remaining = nil
	}
	ctr.pendingSpillDeletes = remaining
}

func (ctr *container) retireSpillBundle() {
	if ctr.spillBundle != nil {
		ctr.pendingSpillDeletes = append(ctr.pendingSpillDeletes, ctr.spillBundle.release()...)
		ctr.spillBundle = nil
	}
}

// CleanCopiedBatchAt releases one retained build batch after it has been
// durably transferred to spill storage.
func (hb *HashmapBuilder) CleanCopiedBatchAt(idx int, proc *process.Process) error {
	if idx < 0 || idx >= len(hb.Batches.Buf) {
		return process.ErrExecutionResourceInvalid
	}
	if bat := hb.Batches.Buf[idx]; bat != nil {
		bat.Clean(hb.batchesPool(proc))
	}
	copy(hb.Batches.Buf[idx:], hb.Batches.Buf[idx+1:])
	hb.Batches.Buf = hb.Batches.Buf[:len(hb.Batches.Buf)-1]
	hb.Batches.MemSize = 0
	for _, bat := range hb.Batches.Buf {
		if bat != nil {
			hb.Batches.MemSize += int64(bat.Size())
		}
	}
	return nil
}

// DrainCopiedBatches visits and then releases every retained physical build
// batch. A failed visit leaves the current and remaining batches owned by the
// builder so its normal cleanup path can release them.
func (hb *HashmapBuilder) DrainCopiedBatches(
	proc *process.Process,
	visit func(*batch.Batch) error,
) error {
	for idx, bat := range hb.Batches.Buf {
		if visit != nil {
			if err := visit(bat); err != nil {
				remaining := hb.Batches.Buf[idx:]
				copy(hb.Batches.Buf, remaining)
				clear(hb.Batches.Buf[len(remaining):])
				hb.Batches.Buf = hb.Batches.Buf[:len(remaining)]
				hb.Batches.MemSize = 0
				for _, retained := range hb.Batches.Buf {
					if retained != nil {
						hb.Batches.MemSize += int64(retained.Size())
					}
				}
				return err
			}
		}
		if bat != nil {
			bat.Clean(hb.batchesPool(proc))
			hb.Batches.Buf[idx] = nil
		}
	}
	hb.Batches.Buf = nil
	hb.Batches.MemSize = 0
	return nil
}

func (ctr *container) setSpillThreshold(threshold int64) {
	ctr.autoSpill = threshold == 0
	ctr.spillThreshold = colexec.ResolveSpillThreshold(threshold)
}

func (ctr *container) releaseMemoryGrowthParticipant() {
	if ctr == nil || ctr.memoryGrowthParticipant == nil {
		return
	}
	ctr.memoryGrowthParticipant.Release()
	ctr.memoryGrowthParticipant = nil
}

// batchesPool is the pool the retained build batches were created with.
func (hb *HashmapBuilder) batchesPool(proc *process.Process) *mpool.MPool {
	if mp := hb.Batches.Pool(); mp != nil {
		return mp
	}
	return proc.Mp()
}
