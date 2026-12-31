// Copyright 2024 Matrix Origin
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
	"math"
	"runtime"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type HashmapBuilder struct {
	fullLookup bool
	needDupVec bool
	// InputBatchRowCount is the physical retained row count published with the JoinMap.
	InputBatchRowCount int
	TrackNullKeys      bool
	HasNullKey         bool
	// RecordNullKeyRows marks the build rows whose key is NULL in NullKeyRows,
	// for the outer build of a null-aware RIGHT ANTI join. The bitmap is
	// allocated at the first NULL key; the join map takes it over.
	RecordNullKeyRows     bool
	NullKeyRows           *bitmap.Bitmap
	curVecs               []*vector.Vector // evaluated key vecs for the current batch
	IntHashMap            *hashmap.IntHashMap
	StrHashMap            *hashmap.StrHashMap
	Sels                  message.GroupSels
	keyWidth              int // keyWidth is the width of hash columns, it determines which hash map to use.
	Batches               colexec.Batches
	boundBatchAllocations bool
	batchRowEnds          []int64
	executors             []colexec.ExpressionExecutor
	uniqueKeys            uniqueKeyBatches
	uniqueKeySlots        []bool
	floatFilterSource     *plan.Expr // optional raw column; authoritative hash keys remain serialized
	uniqueSels            []int64
	cachedIntIterator     hashmap.Iterator
	cachedStrIterator     hashmap.Iterator

	IsDedup            bool
	DedupBuildKeepLast bool
	OnDuplicateAction  plan.Node_OnDuplicateAction
	DedupColName       string
	DedupColTypes      []plan.Type
	DedupKeyExprs      []*plan.Expr
	// AuxiliaryRowIdColIdx is one-based; zero disables auxiliary arbitration.
	// NULL identifies a reservation or release, rather than a real candidate.
	AuxiliaryRowIdColIdx int32

	IgnoreRows *bitmap.Bitmap

	delColIdx                 int32
	dedupDeleteMarkerColIdx   int32
	dedupDeleteKeepColIdxList []int32
	DelRows                   *bitmap.Bitmap
	budget                    *process.ExecutionResourceGeneration
	keyExprs                  []*plan.Expr
	joinDiagnostic            *colexec.DeferredJoinDiagnostic
	// Exact runtime-filter keys are an optional owner inside the mandatory
	// JoinMap build. The fallback bit is observed by HashBuild for diagnostics.
	//
	// retainedBatchRecoverySafe is an ownership contract for every caller that
	// may replay or repartition Batches after BuildHashmap returns an admission
	// error. It becomes false before a destructive Dedup rewrite starts. From
	// that point, Batches are no longer equivalent to the original ingress and
	// must not be retried or re-spilled.
	runtimeFilterCollectionFallback  bool
	runtimeFilterKeysRequired        bool
	optionalRuntimeFilterMaxKeyBytes int
	optionalRuntimeFilterMaxKeys     int
	uniqueKeyRowsHint                int
	retainedBatchRecoverySafe        bool
	mapAllocationAccount             *mpool.AllocationAccount
	mapAllocation                    *hashtable.AllocationAccountSelection
	iteratorAllocation               *hashmap.IteratorAllocation
	batchAllocation                  *mpool.AccountBinding
	// bufMP is the builder's own pool for the retained build batches; it is
	// handed to the JoinMap with them.
	bufMP                 *mpool.MPool
	uniqueKeyAllocation   *mpool.AccountBinding
	recoveryCapacityClass mpool.AllocationCapacityClass
}

func (hb *HashmapBuilder) GetSize() int64 {
	sz := int64(cap(hb.batchRowEnds)) * 8
	if hb.IntHashMap != nil {
		sz += hb.IntHashMap.Size()
	} else if hb.StrHashMap != nil {
		sz += hb.StrHashMap.Size()
	}
	sz += hb.Sels.Size()
	if len(hb.uniqueKeys.first.vecs) != 0 {
		_ = hb.uniqueKeys.visit(func(vecs []*vector.Vector) error {
			for _, v := range vecs {
				if v != nil {
					sz += int64(v.Allocated())
				}
			}
			return nil
		})
		sz += int64(hb.uniqueKeys.first.metadata.Capacity())
		for i := range hb.uniqueKeys.rest {
			sz += int64(hb.uniqueKeys.rest[i].metadata.Capacity())
		}
	}
	sz += int64(hb.uniqueKeys.directory.Capacity())
	if hb.IgnoreRows != nil {
		sz += int64(hb.IgnoreRows.Size())
	}
	if hb.DelRows != nil {
		sz += int64(hb.DelRows.Size())
	}
	return sz
}

func (hb *HashmapBuilder) GetJoinMap(mp *mpool.MPool) *message.JoinMap {
	if hb.InputBatchRowCount == 0 {
		return nil
	}
	sels := hb.Sels
	hb.Sels = message.GroupSels{}
	jmDelRows := hb.DelRows
	jm := message.NewJoinMap(sels, hb.IntHashMap, hb.StrHashMap, jmDelRows, hb.Batches.Buf, mp)
	jm.SetBatchesPool(hb.Batches.Pool())
	jm.TakeOwnedPool(hb.bufMP)
	hb.bufMP = nil
	jm.SetBatchRowEnds(hb.batchRowEnds)
	hb.batchRowEnds = nil
	jm.SetHasNullKey(hb.HasNullKey)
	jm.SetNullKeyRows(hb.NullKeyRows)
	hb.NullKeyRows = nil
	hb.IntHashMap = nil
	hb.StrHashMap = nil
	hb.DelRows = nil
	hb.Batches.Reset()
	// Iterators are producer scratch and are not part of JoinMap ownership.
	hb.detachAndPruneCachedIterators()
	hb.freeIgnoreRows(mp)
	hb.uniqueSels = nil
	hb.curVecs = nil
	return jm
}

func (hb *HashmapBuilder) prepareBatchRowEnds(proc *process.Process) error {
	batches := hb.Batches.Buf
	for i := 0; i+1 < len(batches); i++ {
		if batches[i].RowCount() == colexec.DefaultBatchSize {
			continue
		}
		ends, err := mpool.MakeSliceAccounted[int64](len(batches), proc.Mp(),
			hb.mapAllocationAccount, mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteBatchRowEnds)
		if err != nil {
			return err
		}
		var end int64
		for j, bat := range batches {
			end += int64(bat.RowCount())
			ends[j] = end
		}
		hb.batchRowEnds = ends
		break
	}
	return nil
}

func (hb *HashmapBuilder) GetGroupCount() uint64 {
	if hb.IntHashMap != nil {
		return hb.IntHashMap.GroupCount()
	} else if hb.StrHashMap != nil {
		return hb.StrHashMap.GroupCount()
	}
	return 0
}

// observeNullKeys records the global fact that at least one build key contains
// NULL. MARK joins need this fact even when the build rows are partitioned and
// the NULL row lives in a different spill bucket from the current probe row.
func (hb *HashmapBuilder) observeNullKeys(keyVecs []*vector.Vector) {
	if !hb.TrackNullKeys || hb.HasNullKey {
		return
	}
	for _, vec := range keyVecs {
		if vec == nil {
			continue
		}
		rows := uint64(vec.Length())
		if vec.IsConstNull() {
			if vec.Length() > 0 {
				hb.HasNullKey = true
				return
			}
			continue
		}
		if vec.GetNulls().GetBitmap().CountRange(0, rows) > 0 {
			hb.HasNullKey = true
			return
		}
	}
}

// recordNullKeyRows marks the rows of one build batch whose key is NULL. A
// batch without a NULL key costs one test per key column.
func (hb *HashmapBuilder) recordNullKeyRows(keyVecs []*vector.Vector, base int64, mp *mpool.MPool) error {
	for _, vec := range keyVecs {
		if vec == nil || vec.Length() == 0 || !vec.IsConstNull() &&
			(vec.IsConst() || vec.GetNulls().GetBitmap().CountRange(0, uint64(vec.Length())) == 0) {
			continue
		}
		if hb.NullKeyRows == nil {
			// As large as the build and alive during the probe: it counts
			// against the statement's memory like the build itself.
			if hb.mapAllocationAccount != nil {
				var err error
				if mp, err = mp.WithAccount(hb.mapAllocationAccount, mpool.AllocationOwnerHashBuild,
					HashBuildAllocationSiteNullKeyRows, mpool.AllocationCapacityClassDefault); err != nil {
					return err
				}
			}
			rows := &bitmap.Bitmap{}
			if err := rows.InitWithSize(int64(hb.Batches.RowCount()), mp); err != nil {
				return err
			}
			hb.NullKeyRows = rows
		}
		for row := 0; row < vec.Length(); row++ {
			if vec.IsConstNull() || vec.GetNulls().Contains(uint64(row)) {
				hb.NullKeyRows.Add(uint64(base + int64(row)))
			}
		}
	}
	return nil
}

// freeNullKeyRows frees NullKeyRows unless the join map took it.
func (hb *HashmapBuilder) freeNullKeyRows() {
	hb.NullKeyRows.Free()
	hb.NullKeyRows = nil
}

func (hb *HashmapBuilder) Prepare(
	keyCols []*plan.Expr,
	delColIdx int32,
	dedupDeleteMarkerColIdx int32,
	dedupDeleteKeepColIdxList []int32,
	proc *process.Process,
	foldOwnedConstantCasts ...bool,
) error {
	if hb.AuxiliaryRowIdColIdx < 0 || hb.AuxiliaryRowIdColIdx > 0 &&
		(!hb.IsDedup || hb.OnDuplicateAction != plan.Node_IGNORE || delColIdx < 0 || dedupDeleteMarkerColIdx < 0) {
		return moerr.NewInternalError(proc.Ctx, "invalid auxiliary IGNORE arbitration metadata")
	}
	if len(hb.executors) == 0 {
		needDupVec := false
		keyWidth := 0
		for _, expr := range keyCols {
			typ := expr.Typ
			width := types.T(typ.Id).TypeLen()
			// todo : for varlena type, always go strhashmap
			if types.T(typ.Id).FixedLength() < 0 {
				width = 128
			}
			keyWidth += width
		}
		executors, err := newExpressionExecutorsWithCapacityClassAndDiagnostic(
			proc,
			keyCols,
			hb.mapAllocationAccount,
			hb.recoveryCapacityClass,
			len(foldOwnedConstantCasts) > 0 && foldOwnedConstantCasts[0],
			hb.joinDiagnostic,
		)
		if err != nil {
			return err
		}
		hb.needDupVec = needDupVec
		hb.executors = executors
		hb.keyExprs = keyCols
		hb.keyWidth = keyWidth
		hb.InputBatchRowCount = 0
	}

	if hb.IsDedup {
		hb.delColIdx = delColIdx
		// The marker index is optional, while zero is both a valid column index
		// and the Go zero value for operators built outside the compiler. A real
		// column-zero marker carries its keep list; zero without one means absent.
		if dedupDeleteMarkerColIdx > 0 ||
			(dedupDeleteMarkerColIdx == 0 && len(dedupDeleteKeepColIdxList) > 0) {
			hb.dedupDeleteMarkerColIdx = dedupDeleteMarkerColIdx
			hb.dedupDeleteKeepColIdxList = dedupDeleteKeepColIdxList
		} else {
			hb.dedupDeleteMarkerColIdx = -1
			hb.dedupDeleteKeepColIdxList = nil
		}
	} else {
		hb.delColIdx = -1
		hb.dedupDeleteMarkerColIdx = -1
		hb.dedupDeleteKeepColIdxList = nil
	}

	return nil
}

func (hb *HashmapBuilder) Reset(proc *process.Process, hashTableHasNotSent bool) {
	hb.fullLookup = false
	hb.detachAndPruneCachedIterators()
	if hashTableHasNotSent || hb.InputBatchRowCount == 0 {
		hb.FreeHashMapAndBatches(proc)
	}

	hb.FreeTemporaryVectors(proc)
	hb.InputBatchRowCount = 0
	hb.HasNullKey = false
	hb.Batches.Reset()
	hb.IntHashMap = nil
	hb.StrHashMap = nil
	hb.freeIgnoreRows(proc.Mp())
	hb.freeDelRows(proc.Mp())
	hb.freeNullKeyRows()
	hb.uniqueKeys.free(proc.Mp())
	hb.uniqueKeySlots = nil
	hb.runtimeFilterKeysRequired = false
	hb.optionalRuntimeFilterMaxKeyBytes = 0
	hb.optionalRuntimeFilterMaxKeys = 0
	hb.uniqueKeyRowsHint = 0
	// Function executors retain result-vector capacity across ResetForNextQuery.
	// Destroy them here; immutable allocation selections remain installed until
	// the statement lifecycle calls ClearAllocationAccount.
	hb.FreeExecutors()
}

func (hb *HashmapBuilder) Free(proc *process.Process) {
	hb.detachAndPruneCachedIterators()
	hb.cachedIntIterator = nil
	hb.cachedStrIterator = nil
	hb.FreeHashMapAndBatches(proc)
	hb.FreeTemporaryVectors(proc)
	hb.freeIgnoreRows(proc.Mp())
	hb.freeDelRows(proc.Mp())
	hb.freeNullKeyRows()
	hb.needDupVec = false
	hb.HasNullKey = false
	hb.Batches.Reset()
	hb.IntHashMap = nil
	hb.StrHashMap = nil
	hb.FreeExecutors()
	hb.uniqueKeys.free(proc.Mp())
	hb.uniqueKeySlots = nil
	hb.runtimeFilterCollectionFallback = false
	hb.runtimeFilterKeysRequired = false
	hb.optionalRuntimeFilterMaxKeyBytes = 0
	hb.optionalRuntimeFilterMaxKeys = 0
	hb.uniqueKeyRowsHint = 0
	hb.retainedBatchRecoverySafe = false
}

func (hb *HashmapBuilder) FreeExecutors() {
	for i := range hb.executors {
		if hb.executors[i] != nil {
			hb.executors[i].Free()
		}
	}
	hb.executors = nil
	hb.keyExprs = nil
}

func (hb *HashmapBuilder) FreeTemporaryVectors(proc *process.Process) {
	if hb.needDupVec {
		for i := range hb.curVecs {
			if hb.curVecs[i] != nil {
				hb.curVecs[i].Free(proc.Mp())
			}
		}
	}
	hb.curVecs = nil
}

func (hb *HashmapBuilder) FreeHashMapAndBatches(proc *process.Process) {
	if hb.IntHashMap != nil {
		hb.IntHashMap.Free()
		hb.IntHashMap = nil
	}
	if hb.StrHashMap != nil {
		hb.StrHashMap.Free()
		hb.StrHashMap = nil
	}
	hb.Sels.Free(proc.Mp())
	mpool.FreeSlice(proc.Mp(), hb.batchRowEnds)
	hb.batchRowEnds = nil
	hb.Batches.Clean(proc.Mp())
	hb.freeIgnoreRows(proc.Mp())
	hb.freeDelRows(proc.Mp())
	hb.freeNullKeyRows()
	colexec.FreeOperatorMPool(&hb.bufMP)
}

// evalBatch evaluates join key expressions for one batch, storing results in hb.curVecs.
// If needDupVec, the previous curVecs are freed first.
func (hb *HashmapBuilder) evalBatch(batchIdx int, proc *process.Process) error {
	bat := hb.Batches.Buf[batchIdx]
	if hb.curVecs == nil {
		hb.curVecs = make([]*vector.Vector, len(hb.executors))
	} else if hb.needDupVec {
		for i := range hb.curVecs {
			if hb.curVecs[i] != nil {
				hb.curVecs[i].Free(proc.Mp())
				hb.curVecs[i] = nil
			}
		}
	}
	evalOne := func(idx int) error {
		vec, evalErr := hb.executors[idx].Eval(proc, []*batch.Batch{bat}, nil)
		if evalErr != nil {
			return evalErr
		}
		if hb.needDupVec {
			// The executor result is charged to the build account; keep its
			// copy on the same expression charge.
			dupMP, viewErr := proc.Mp().WithAccount(
				hb.mapAllocationAccount,
				mpool.AllocationOwnerHashBuild,
				executionResourceAllocationSiteExpressionData,
				hb.recoveryCapacityClass,
			)
			if viewErr != nil {
				return viewErr
			}
			hb.curVecs[idx], evalErr = vec.Dup(dupMP)
			if evalErr != nil {
				return evalErr
			}
		} else {
			hb.curVecs[idx] = vec
		}
		return nil
	}
	var err error
	for idx := range hb.executors {
		if err = evalOne(idx); err != nil {
			break
		}
	}
	if err != nil {
		hb.abortExpressionEval(proc)
		return err
	}
	return nil
}

// Only called for the optional native scan filter on a physical float join.
func containsFloatNaN(v *vector.Vector, start, n int) bool {
	if v.IsConstNull() || n == 0 {
		return false
	}
	if v.IsConst() {
		start, n = 0, 1
	}
	if v.GetType().Oid == types.T_float32 {
		for _, x := range vector.MustFixedColNoTypeCheck[float32](v)[start : start+n] {
			if math.IsNaN(float64(x)) {
				return true
			}
		}
	} else {
		for _, x := range vector.MustFixedColNoTypeCheck[float64](v)[start : start+n] {
			if math.IsNaN(x) {
				return true
			}
		}
	}
	return false
}

func (hb *HashmapBuilder) abortExpressionEval(proc *process.Process) {
	// Eval may allocate cached child/result vectors before returning an error.
	// Destroy the complete executor tree so every exact allocation is released.
	hb.FreeTemporaryVectors(proc)
	hb.FreeExecutors()
}

func (hb *HashmapBuilder) hasNonReflexiveFloatKey() bool {
	for _, expr := range hb.keyExprs {
		if expr == nil {
			continue
		}
		if hashmap.KeyNeedsNaNCheck(types.T(expr.Typ.Id)) {
			return true
		}
	}
	return false
}

func (hb *HashmapBuilder) BuildHashmap(hashOnPK bool, needAllocateSels bool, needUniqueVec bool, proc *process.Process) (retErr error) {
	return hb.buildHashmapWithRuntimeFilterLimit(
		hashOnPK, needAllocateSels, needUniqueVec, -1, proc)
}

// buildHashmapWithRuntimeFilterLimit bounds optional exact-runtime-filter key
// retention independently of the mandatory JoinMap. A negative limit disables
// the planner cardinality cutoff; chunk and wire-format limits still apply.
// Exceeding the bound fails only the optional filter open; the
// complete JoinMap continues to build.
func (hb *HashmapBuilder) buildHashmapWithRuntimeFilterLimit(
	hashOnPK bool,
	needAllocateSels bool,
	needUniqueVec bool,
	runtimeFilterLimit int32,
	proc *process.Process,
) (retErr error) {
	hb.runtimeFilterCollectionFallback = false
	hb.retainedBatchRecoverySafe = true
	hb.uniqueKeyRowsHint = 0
	if hashOnPK && needUniqueVec && (runtimeFilterLimit < 0 || hb.InputBatchRowCount <= int(runtimeFilterLimit)) {
		hb.uniqueKeyRowsHint = min(8192, hb.InputBatchRowCount)
	}
	return hb.buildHashmap(
		hashOnPK,
		needAllocateSels,
		needUniqueVec,
		runtimeFilterLimit,
		hb.DedupBuildKeepLast,
		proc,
	)
}

func (hb *HashmapBuilder) runtimeFilterFallbackState() (bool, bool) {
	return hb.runtimeFilterCollectionFallback,
		hb.retainedBatchRecoverySafe
}

func (hb *HashmapBuilder) collectUniqueKeySlot(slot int) bool {
	return len(hb.uniqueKeySlots) == 0 ||
		(slot >= 0 && slot < len(hb.uniqueKeySlots) &&
			hb.uniqueKeySlots[slot])
}

func (hb *HashmapBuilder) optionalRuntimeFilterKeysExceedLimit(limit int32) bool {
	if limit < 0 {
		return false
	}
	if hb.GetGroupCount() > uint64(limit) {
		return true
	}
	return hb.uniqueKeys.count() > int(limit)
}

// RetainedBatchRecoverySafe reports whether the batches retained by this
// builder are still semantically equivalent to its original ingress and may be
// replayed or repartitioned after BuildHashmap fails.
//
// Callers must read this before freeing partial hashmap state. A false result
// is sticky for the current BuildHashmap generation.
func (hb *HashmapBuilder) RetainedBatchRecoverySafe() bool {
	return hb.retainedBatchRecoverySafe
}

// An auxiliary IGNORE stage protects the preceding accepted image before
// admitting a changed key. Releases are persistent evidence, not competitors.
// Without auxiliary metadata, only claimant/owner priorities are used, retaining
// the generic IGNORE original-key-owner rule.
const (
	ignoreReleasePriority uint8 = iota
	ignoreClaimPriority
	ignoreReservationPriority
	ignoreOwnerPriority
)

func (hb *HashmapBuilder) initGroupSels(proc *process.Process, identityRows int) error {
	if err := hb.Sels.InitWithAllocation(
		hb.InputBatchRowCount,
		proc.Mp(),
		hb.mapAllocationAccount,
		mpool.AllocationOwnerHashBuild,
		HashBuildAllocationSiteGroupSels,
	); err != nil {
		return err
	}
	for row := range identityRows {
		if row%colexec.DefaultBatchSize == 0 {
			if err := checkHashBuildCanceled(proc); err != nil {
				return err
			}
		}
		hb.Sels.Insert(int32(row), int32(row))
	}
	return nil
}

func (hb *HashmapBuilder) buildHashmap(
	hashOnPK bool,
	needAllocateSels bool,
	needUniqueVec bool,
	runtimeFilterLimit int32,
	dedupBuildKeepLast bool,
	proc *process.Process,
) (retErr error) {
	// Auxiliary diagnostics need a physical build row for every group. Finalize
	// keeps explicit selections unless the mapping is the compact g -> g-1 form.
	needAllocateSels = needAllocateSels || hb.AuxiliaryRowIdColIdx > 0
	runtimeFilterRequested := needUniqueVec
	warningsEnabled := proc != nil && proc.GetStmtProfile() != nil &&
		proc.GetStmtProfile().GetStatementIgnore() && hb.IsDedup &&
		hb.OnDuplicateAction == plan.Node_IGNORE
	var duplicateWarnings process.WarningAccumulator
	duplicateWarnings.SetWarningRetentionForProcess(proc)
	defer func() {
		// Warnings belong to a successfully completed statement.  If the build
		// fails, the statement is rolled back and diagnostics from this partial
		// execution must not leak into the next statement.
		if retErr == nil && warningsEnabled {
			duplicateWarnings.Flush(proc)
		} else {
			duplicateWarnings.Reset()
		}
	}()
	recordDuplicateWarning := func(vec *vector.Vector, row int, inputRow int) {
		if !warningsEnabled {
			return
		}
		if hb.AuxiliaryRowIdColIdx > 0 {
			batIdx := inputRow / colexec.DefaultBatchSize
			colIdx := hb.AuxiliaryRowIdColIdx - 1
			if batIdx < 0 || batIdx >= len(hb.Batches.Buf) || int(colIdx) >= len(hb.Batches.Buf[batIdx].Vecs) {
				duplicateWarnings.AddCount()
				return
			}
			if hb.Batches.Buf[batIdx].Vecs[colIdx].IsNull(uint64(inputRow % colexec.DefaultBatchSize)) {
				return
			}
		}
		if !duplicateWarnings.NeedsDiagnostic() {
			duplicateWarnings.AddCount()
			return
		}
		if vec == nil {
			duplicateWarnings.AddCount()
			return
		}
		rowStr, err := hb.formatDuplicateEntry(proc, vec, row, inputRow)
		if err != nil {
			// IGNORE must preserve its historical data-path semantics even if a
			// user-facing rendering of a corrupt internal key is unavailable.
			duplicateWarnings.AddCount()
			return
		}
		duplicateWarnings.Add(
			moerr.ER_DUP_ENTRY,
			moerr.FormatDuplicateEntry(rowStr, hb.DedupColName),
		)
	}
	if err := checkHashBuildCanceled(proc); err != nil {
		return err
	}
	if hb.InputBatchRowCount == 0 {
		return nil
	}
	if hb.AuxiliaryRowIdColIdx > 0 {
		for _, bat := range hb.Batches.Buf {
			if int(hb.AuxiliaryRowIdColIdx) > len(bat.Vecs) ||
				hb.delColIdx < 0 || int(hb.delColIdx) >= len(bat.Vecs) ||
				hb.dedupDeleteMarkerColIdx < 0 || int(hb.dedupDeleteMarkerColIdx) >= len(bat.Vecs) ||
				bat.Vecs[hb.AuxiliaryRowIdColIdx-1] == nil ||
				bat.Vecs[hb.delColIdx] == nil ||
				bat.Vecs[hb.dedupDeleteMarkerColIdx] == nil ||
				bat.Vecs[hb.dedupDeleteMarkerColIdx].GetType().Oid != types.T_bool {
				return moerr.NewInternalError(proc.Ctx, "invalid auxiliary IGNORE arbitration columns")
			}
		}
	}
	dedupBuildKeepLast = dedupBuildKeepLast && hb.IsDedup && hb.OnDuplicateAction == plan.Node_FAIL
	defer func() {
		if retErr != nil {
			hashmap.IteratorClearOwner(hb.cachedIntIterator)
			hashmap.IteratorClearOwner(hb.cachedStrIterator)
			hb.cachedIntIterator = nil
			hb.cachedStrIterator = nil
		}
	}()

	// Defensive: cached iterators must not hold owners before reuse to avoid pinning old hashmaps.
	if hb.cachedIntIterator != nil {
		hashmap.IteratorClearOwner(hb.cachedIntIterator)
	}
	if hb.cachedStrIterator != nil {
		hashmap.IteratorClearOwner(hb.cachedStrIterator)
	}

	var err error
	var itr hashmap.Iterator
	rejectNaN := hb.hasNonReflexiveFloatKey()
	hugePages := proc.HugePagesEnabled()
	useIntHashMap := hb.keyWidth <= 8
	if hb.mapAllocation == nil || hb.mapAllocationAccount == nil ||
		hb.iteratorAllocation == nil || hb.batchAllocation == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if useIntHashMap {
		hb.IntHashMap, err = hashmap.NewIntHashMapWithAllocation(
			false,
			proc.Mp(),
			hb.mapAllocation,
		)
		if err != nil {
			if hb.IntHashMap != nil {
				hb.IntHashMap.Free()
				hb.IntHashMap = nil
			}
			return err
		}
		if rejectNaN {
			if err = hb.IntHashMap.SetRejectNaN(); err != nil {
				return err
			}
		}
		if err = hb.IntHashMap.SetHugePages(hugePages); err != nil {
			return err
		}
		if hb.cachedIntIterator != nil {
			hashmap.IteratorChangeOwner(hb.cachedIntIterator, hb.IntHashMap)
			itr = hb.cachedIntIterator
		} else {
			itr = hb.IntHashMap.NewIterator()
			hb.cachedIntIterator = itr
		}
	} else {
		hb.StrHashMap, err = hashmap.NewStrHashMapWithAllocations(
			false,
			proc.Mp(),
			hb.mapAllocation,
			hb.iteratorAllocation,
		)
		if err != nil {
			if hb.StrHashMap != nil {
				hb.StrHashMap.Free()
				hb.StrHashMap = nil
			}
			return err
		}
		if rejectNaN {
			if err = hb.StrHashMap.SetRejectNaN(); err != nil {
				return err
			}
		}
		if err = hb.StrHashMap.SetHugePages(hugePages); err != nil {
			return err
		}
		if hb.cachedStrIterator != nil {
			hashmap.IteratorChangeOwner(hb.cachedStrIterator, hb.StrHashMap)
			itr = hb.cachedStrIterator
		} else {
			itr = hb.StrHashMap.NewIterator()
			hb.cachedStrIterator = itr
		}
	}

	if hashOnPK || hb.IsDedup {
		// if hash on primary key, prealloc hashmap size to the count of batch
		if useIntHashMap {
			err = hb.IntHashMap.PreAlloc(uint64(hb.InputBatchRowCount))
			if err != nil {
				return err
			}
		} else {
			err = hb.StrHashMap.PreAlloc(uint64(hb.InputBatchRowCount))
			if err != nil {
				return err
			}
		}
	}

	// Ordinary joins assign successive group IDs in insertion order.
	// Finalize discards their row map if every input added a group. Avoid
	// charging the temporary pairs in the first place while that holds.
	implicitRows := needAllocateSels && !hashOnPK && !hb.IsDedup &&
		hb.AuxiliaryRowIdColIdx == 0 && hb.InputBatchRowCount <= math.MaxInt32 &&
		hb.GetGroupCount() == 0 && hb.Sels.Size() == 0
	if hb.fullLookup && implicitRows && useIntHashMap && !needUniqueVec &&
		!hb.TrackNullKeys && !hb.RecordNullKeyRows && hb.joinDiagnostic == nil {
		if done, err := hb.buildLookupRuns(proc, itr); done || err != nil {
			return err
		}
	}
	if needAllocateSels && !implicitRows {
		if err := hb.initGroupSels(proc, 0); err != nil {
			return err
		}
	}

	if hb.IsDedup && (hb.OnDuplicateAction == plan.Node_IGNORE || dedupBuildKeepLast) {
		// Every rebuild path frees it first today; freeing here keeps a new
		// retry path from leaking the previous bitmap.
		hb.freeIgnoreRows(proc.Mp())
		hb.IgnoreRows, err = hb.newDedupBitmap(
			hb.InputBatchRowCount,
			proc.Mp(),
			HashBuildAllocationSiteDedupIgnoreBitmap,
		)
		if err != nil {
			return err
		}
	}
	if hb.delColIdx != -1 && hb.DelRows == nil {
		hb.DelRows, err = hb.newDedupBitmap(
			hb.InputBatchRowCount,
			proc.Mp(),
			HashBuildAllocationSiteDedupDeleteBitmap,
		)
		if err != nil {
			return err
		}
	}

	var (
		vOld                    uint64
		cardinality             uint64
		lastBatch               = -1
		lastRows                []int64
		ignoreSurvivorRows      []int64
		ignoreSurvivorPriority  []uint8
		ignoreBuildGroups       []uint64
		ignoreBuildZvals        []int64
		ignoreCandidatePriority []uint8
		ignoreCandidateOldKey   []*vector.Vector
	)
	cleanupDedupScratch := func() {
		freeDedupSlice(hb, lastRows, proc.Mp())
		lastRows = nil
		freeDedupSlice(hb, ignoreSurvivorRows, proc.Mp())
		ignoreSurvivorRows = nil
		freeDedupSlice(hb, ignoreSurvivorPriority, proc.Mp())
		ignoreSurvivorPriority = nil
	}
	defer cleanupDedupScratch()
	if dedupBuildKeepLast {
		lastRows, err = makeDedupSlice[int64](
			hb,
			hb.InputBatchRowCount+1,
			proc.Mp(),
			HashBuildAllocationSiteDedupLastRows,
		)
		if err != nil {
			return err
		}
		for i := range lastRows {
			lastRows[i] = -1
		}
	}
	if hb.IsDedup && hb.OnDuplicateAction == plan.Node_IGNORE && hb.delColIdx >= 0 {
		ignoreSurvivorRows, err = makeDedupSlice[int64](
			hb,
			hb.InputBatchRowCount+1,
			proc.Mp(),
			HashBuildAllocationSiteDedupSurvivorRows,
		)
		if err != nil {
			return err
		}
		ignoreSurvivorPriority, err = makeDedupSlice[uint8](
			hb,
			hb.InputBatchRowCount+1,
			proc.Mp(),
			HashBuildAllocationSiteDedupSurvivorPriority,
		)
		if err != nil {
			return err
		}
		ignoreBuildGroups = make([]uint64, hashmap.UnitLimit)
		ignoreBuildZvals = make([]int64, hashmap.UnitLimit)
		ignoreCandidatePriority = make([]uint8, hashmap.UnitLimit)
		ignoreCandidateOldKey = make([]*vector.Vector, 1)
	}

	var vecIdx1, vecIdx2, n, nextCancelCheck int
	estimateSize := !hashOnPK && !hb.IsDedup && hb.InputBatchRowCount > hashmap.HashMapSizeThreshHold
buildUnits:
	for i := 0; i < hb.InputBatchRowCount; i, vecIdx2 = i+n, vecIdx2+n {
		if i >= nextCancelCheck {
			if err := checkHashBuildCanceled(proc); err != nil {
				return err
			}
			runtime.Gosched()
			nextCancelCheck = i + hashmap.UnitLimit*32
		}
		n = min(hashmap.UnitLimit, hb.InputBatchRowCount-i)
		if hb.boundBatchAllocations {
			for vecIdx1 < len(hb.Batches.Buf) && vecIdx2 == hb.Batches.Buf[vecIdx1].RowCount() {
				vecIdx1++
				vecIdx2 = 0
			}
			if vecIdx1 == len(hb.Batches.Buf) {
				return process.ErrExecutionResourceInvalid
			}
			n = min(n, hb.Batches.Buf[vecIdx1].RowCount()-vecIdx2)
		} else {
			vecIdx1, vecIdx2 = i/colexec.DefaultBatchSize, i%colexec.DefaultBatchSize
		}

		// if not hash on primary key, estimate the hashmap size after 8192 rows
		//preAlloc to improve performance and reduce memory reAlloc
		if estimateSize && i >= hashmap.HashMapSizeEstimate {
			estimateSize = false
			if useIntHashMap {
				groupCount := hb.IntHashMap.GroupCount()
				rate := float64(groupCount) / float64(i)
				hashmapCount := uint64(float64(hb.InputBatchRowCount) * rate)
				if hashmapCount > groupCount {
					err := hb.IntHashMap.PreAlloc(hashmapCount - groupCount)
					if err != nil {
						return err
					}
				}
			} else {
				groupCount := hb.StrHashMap.GroupCount()
				rate := float64(groupCount) / float64(i)
				hashmapCount := uint64(float64(hb.InputBatchRowCount) * rate)
				if hashmapCount > groupCount {
					err := hb.StrHashMap.PreAlloc(hashmapCount - groupCount)
					if err != nil {
						return err
					}
				}
			}
		}

		if vecIdx1 != lastBatch {
			if err = hb.evalBatch(vecIdx1, proc); err != nil {
				return err
			}
			hb.observeNullKeys(hb.curVecs)
			if hb.RecordNullKeyRows {
				if err = hb.recordNullKeyRows(hb.curVecs, int64(i-vecIdx2), proc.Mp()); err != nil {
					return err
				}
			}
			lastBatch = vecIdx1
		}
		vals, zvals, err := itr.Insert(vecIdx2, n, hb.curVecs)
		if err != nil {
			return err
		}
		if ignoreSurvivorRows != nil {
			// Iterator result buffers are reused by Find, so preserve the group
			// assignment from Insert before looking up each candidate's old key.
			copy(ignoreBuildGroups[:n], vals[:n])
			copy(ignoreBuildZvals[:n], zvals[:n])
			vals = ignoreBuildGroups[:n]
			zvals = ignoreBuildZvals[:n]
			ignoreCandidateOldKey[0] = hb.Batches.Buf[vecIdx1].Vecs[hb.delColIdx]
			oldVals, oldZvals, findErr := itr.Find(
				vecIdx2,
				n,
				ignoreCandidateOldKey,
			)
			if findErr != nil {
				return findErr
			}
			for k := 0; k < n; k++ {
				priority := ignoreClaimPriority
				if zvals[k] != 0 && oldZvals[k] != 0 && vals[k] != 0 && oldVals[k] == vals[k] {
					priority = ignoreOwnerPriority
				}
				if hb.AuxiliaryRowIdColIdx > 0 {
					bat := hb.Batches.Buf[vecIdx1]
					row := uint64(vecIdx2 + k)
					auxiliary := bat.Vecs[hb.AuxiliaryRowIdColIdx-1].IsNull(row)
					marker := bat.Vecs[hb.dedupDeleteMarkerColIdx]
					if marker.IsNull(row) {
						return moerr.NewInternalError(proc.Ctx, "NULL auxiliary IGNORE release marker")
					}
					release := vector.GetFixedAtNoTypeCheck[bool](marker, int(row))
					if release && !auxiliary {
						return moerr.NewInternalError(proc.Ctx, "non-auxiliary IGNORE release row")
					}
					if auxiliary {
						if release {
							priority = ignoreReleasePriority
						} else {
							priority = ignoreReservationPriority
						}
					}
				}
				ignoreCandidatePriority[k] = priority
			}
		}
		selectionGroups := vals[:n]
		if implicitRows {
			if hb.GetGroupCount() == uint64(i+n) {
				selectionGroups = nil
			} else {
				// The first duplicate or skipped key invalidates identity.
				// Restore only earlier units, then handle this one normally.
				if err := hb.initGroupSels(proc, i); err != nil {
					return err
				}
				implicitRows = false
			}
		}
		for k, v := range selectionGroups {
			if hb.IsDedup && hb.OnDuplicateAction == plan.Node_UPDATE {
				group := int32(v)
				if zvals[k] == 0 || v == 0 {
					group = 0
				}
				hb.Sels.Insert(group, int32(i+k))
				continue
			}

			if zvals[k] == 0 || v == 0 {
				continue
			}

			if hb.IsDedup {
				if v <= cardinality {
					switch hb.OnDuplicateAction {
					case plan.Node_FAIL:
						if dedupBuildKeepLast {
							if lastRows[v] >= 0 {
								hb.IgnoreRows.Add(uint64(lastRows[v]))
							}
							lastRows[v] = int64(i + k)
							continue
						}

						rowStr, err := hb.formatDuplicateEntry(proc, hb.curVecs[0], vecIdx2+k, i+k)
						if err != nil {
							return err
						}
						return moerr.NewDuplicateEntry(proc.Ctx, rowStr, hb.DedupColName)
					case plan.Node_IGNORE:
						if ignoreSurvivorRows != nil && ignoreCandidatePriority[k] == ignoreReleasePriority {
							// Release evidence must survive every shrink/rebuild, but
							// never wins against a real claimant or reservation.
							continue
						}
						if ignoreSurvivorRows != nil && ignoreCandidatePriority[k] > ignoreSurvivorPriority[v] {
							previousRow := ignoreSurvivorRows[v]
							if previousRow > 0 && ignoreSurvivorPriority[v] != ignoreReleasePriority {
								hb.IgnoreRows.Add(uint64(previousRow - 1))
								recordDuplicateWarning(hb.curVecs[0], vecIdx2+k, int(previousRow-1))
							}
							ignoreSurvivorRows[v] = int64(i+k) + 1
							ignoreSurvivorPriority[v] = ignoreCandidatePriority[k]
						} else {
							hb.IgnoreRows.Add(uint64(i + k))
							recordDuplicateWarning(hb.curVecs[0], vecIdx2+k, i+k)
						}
					}
				} else {
					cardinality = v
					if ignoreSurvivorRows != nil {
						ignoreSurvivorRows[v] = int64(i+k) + 1
						ignoreSurvivorPriority[v] = ignoreCandidatePriority[k]
					}
					if hb.OnDuplicateAction == plan.Node_IGNORE && needAllocateSels {
						hb.Sels.Insert(int32(v), int32(i+k))
					}
					if dedupBuildKeepLast {
						lastRows[v] = int64(i + k)
					}
				}
			} else if !hashOnPK && needAllocateSels {
				hb.Sels.Insert(int32(v-1), int32(i+k))
			}
		}

		if needUniqueVec &&
			hb.optionalRuntimeFilterKeysExceedLimit(runtimeFilterLimit) {
			if err := hb.abandonOptionalRuntimeFilterKeys(proc); err != nil {
				return err
			}
			needUniqueVec = false
			continue buildUnits
		}

		if needUniqueVec {
			keys := hb.curVecs
			var rawKeys [1]*vector.Vector
			if src := hb.floatFilterSource; src != nil {
				bat := hb.Batches.Buf[vecIdx1]
				slot := int(src.GetCol().ColPos)
				typ, _ := planExprType(src)
				if slot >= len(bat.Vecs) || bat.Vecs[slot] == nil || *bat.Vecs[slot].GetType() != typ ||
					containsFloatNaN(bat.Vecs[slot], vecIdx2, n) {
					// A NaN cannot safely prune persisted blocks with SQL IN.
					// Discard the whole optional set, including earlier chunks.
					if err := hb.abandonOptionalRuntimeFilterKeys(proc); err != nil {
						return err
					}
					needUniqueVec = false
					continue buildUnits
				}
				rawKeys[0] = bat.Vecs[slot]
				keys = rawKeys[:]
			}
			if hashOnPK {
				err = hb.appendUniqueKeys(proc, keys, vecIdx2, n, nil)
			} else {
				if hb.uniqueSels == nil {
					hb.uniqueSels = make([]int64, 0, hashmap.UnitLimit)
				}
				newSels := hb.uniqueSels[:0]
				for j, v := range vals[:n] {
					// NULL rows can retain group IDs from a previous insert.
					if zvals[j] != 0 && v > vOld {
						newSels = append(newSels, int64(vecIdx2+j))
						vOld = v
					}
				}
				hb.uniqueSels = newSels
				err = hb.appendUniqueKeys(proc, keys, 0, len(newSels), newSels)
			}
			if err != nil {
				cause := err
				if mpool.IsRetryableAllocationCapacity(err) {
					cause = runtimefilter.MarkOptionalAllocationError(err)
				}
				if fatalErr := hb.fallbackOptionalRuntimeFilterCollection(proc, cause); fatalErr != nil {
					return fatalErr
				}
				needUniqueVec = false
			}
			if needUniqueVec &&
				hb.optionalRuntimeFilterKeysExceedLimit(runtimeFilterLimit) {
				if err := hb.abandonOptionalRuntimeFilterKeys(proc); err != nil {
					return err
				}
				needUniqueVec = false
			}
		}
	}

	if dedupBuildKeepLast && hb.IgnoreRows.Count() > 0 {
		displaced := hb.IgnoreRows.Count()
		if needUniqueVec {
			if err := hb.releaseOptionalRuntimeFilterKeys(proc); err != nil {
				return err
			}
		}
		// keepDiscardedRowsForDelete rewrites Batches in place before copying
		// delete-only rows. An admission failure after that boundary cannot be
		// recovered by replaying the original BuildHashmap call.
		hb.retainedBatchRecoverySafe = false
		if err := hb.keepDiscardedRowsForDelete(proc); err != nil {
			return err
		}
		totalRowCount := hb.Batches.RowCount()
		if hb.DelRows != nil {
			hb.InputBatchRowCount = totalRowCount - hb.DelRows.Count()
		} else {
			hb.InputBatchRowCount = totalRowCount
		}
		cleanupDedupScratch()
		hb.resetHashStateForRebuild(proc)
		needUniqueVec, err = hb.prepareCanonicalRuntimeFilterCollection(
			runtimeFilterRequested)
		if err != nil {
			return err
		}
		if err := hb.buildHashmap(
			hashOnPK,
			needAllocateSels,
			needUniqueVec,
			runtimeFilterLimit,
			false,
			proc,
		); err != nil {
			return err
		}
		hb.InputBatchRowCount = totalRowCount
		proc.RecordReplaceDisplacements(displaced)
		return nil
	}
	if hb.IsDedup && hb.OnDuplicateAction == plan.Node_IGNORE && hb.IgnoreRows.Count() > 0 {
		if needUniqueVec {
			if err := hb.releaseOptionalRuntimeFilterKeys(proc); err != nil {
				return err
			}
		}
		hb.retainedBatchRecoverySafe = false
		// Shrinking changes physical row indexes. Rebuild before producing
		// DelRows and GroupSels so bucket-to-row mappings address the compacted
		// batches, including when a later unchanged-key owner replaced an earlier
		// representative.
		if err := hb.Batches.Shrink(hb.IgnoreRows, proc); err != nil {
			return err
		}
		hb.InputBatchRowCount = hb.Batches.RowCount()
		cleanupDedupScratch()
		hb.freeDelRows(proc.Mp())
		hb.freeNullKeyRows()
		hb.freeNullKeyRows()
		hb.resetHashStateForRebuild(proc)
		needUniqueVec, err = hb.prepareCanonicalRuntimeFilterCollection(
			runtimeFilterRequested)
		if err != nil {
			return err
		}
		return hb.buildHashmap(
			hashOnPK,
			needAllocateSels,
			needUniqueVec,
			runtimeFilterLimit,
			false,
			proc,
		)
	}

	if hb.delColIdx != -1 {
		if hb.DelRows == nil {
			delRows := max(cardinality, uint64(hb.Batches.RowCount()))
			if delRows > uint64(math.MaxInt) {
				return process.ErrExecutionResourceInvalid
			}
			hb.DelRows, err = hb.newDedupBitmap(
				int(delRows),
				proc.Mp(),
				HashBuildAllocationSiteDedupDeleteBitmap,
			)
			if err != nil {
				return err
			}
		}

		// Scan every build row, including the delete-only rows appended by
		// keepDiscardedRowsForDelete (which preserve their old-PK column). Those
		// rows are excluded from hb.InputBatchRowCount, so iterate the full batch
		// row count here; otherwise a discarded fan-out copy carrying the
		// conflicting old PK could not mark the surviving bucket as deleted
		// (issue #24428). For non-keep-last paths the two counts are equal.
		delScanRowCount := hb.Batches.RowCount()
		tmpVecs := make([]*vector.Vector, 1)
		var buildGroups []uint64
		if hb.OnDuplicateAction == plan.Node_IGNORE {
			buildGroups = make([]uint64, hashmap.UnitLimit)
		}
		for i := 0; i < delScanRowCount; i += hashmap.UnitLimit {
			if i%(hashmap.UnitLimit*32) == 0 {
				if err := checkHashBuildCanceled(proc); err != nil {
					return err
				}
				runtime.Gosched()
			}
			n := delScanRowCount - i
			if n > hashmap.UnitLimit {
				n = hashmap.UnitLimit
			}

			vecIdx1 := i / colexec.DefaultBatchSize
			vecIdx2 := i % colexec.DefaultBatchSize
			if hb.OnDuplicateAction == plan.Node_IGNORE {
				// UPDATE IGNORE is evaluated against the original keys. Only
				// exclude a candidate's own old key; treating every target row's
				// old key as released can let another candidate consume a key whose
				// owner is later ignored by a different unique constraint.
				if err = hb.evalBatch(vecIdx1, proc); err != nil {
					return err
				}
				newVals, newZvals, findErr := itr.Find(
					vecIdx2,
					n,
					hb.curVecs,
				)
				if findErr != nil {
					return findErr
				}
				for k := 0; k < n; k++ {
					buildGroups[k] = 0
					if newZvals[k] != 0 {
						buildGroups[k] = newVals[k]
					}
				}
			}
			tmpVecs[0] = hb.Batches.Buf[vecIdx1].Vecs[hb.delColIdx]
			vals, zvals, findErr := itr.Find(vecIdx2, n, tmpVecs)
			if findErr != nil {
				return findErr
			}

			for k, v := range vals[:n] {
				if zvals[k] == 0 || v == 0 {
					continue
				}
				if hb.OnDuplicateAction == plan.Node_IGNORE {
					row := uint64(i + k)
					releasedByPriorCandidate := false
					if hb.dedupDeleteMarkerColIdx >= 0 {
						markerVec := hb.Batches.Buf[vecIdx1].Vecs[hb.dedupDeleteMarkerColIdx]
						releasedByPriorCandidate = !markerVec.IsNull(uint64(vecIdx2+k)) &&
							vector.GetFixedAtNoTypeCheck[bool](markerVec, vecIdx2+k)
					}
					if hb.IgnoreRows.Contains(row) || (!releasedByPriorCandidate && buildGroups[k] != v) {
						continue
					}
				}
				hb.DelRows.Add(v - 1)
			}
		}
	}

	if hb.IsDedup && hb.OnDuplicateAction == plan.Node_IGNORE {
		err := hb.Batches.Shrink(hb.IgnoreRows, proc)
		if err != nil {
			return err
		}
		// Update InputBatchRowCount to reflect the actual row count after shrinking
		// This is critical because IgnoreRows removed duplicate rows, so the actual
		// row count in batches is now less than the original InputBatchRowCount
		hb.InputBatchRowCount = hb.Batches.RowCount()
	}

	return hb.Sels.Finalize(int(hb.GetGroupCount()), hb.InputBatchRowCount, proc.Mp())
}

func (hb *HashmapBuilder) resetHashStateForRebuild(proc *process.Process) {
	hb.detachAndPruneCachedIterators()
	hb.cachedIntIterator = nil
	hb.cachedStrIterator = nil
	if hb.IntHashMap != nil {
		hb.IntHashMap.Free()
		hb.IntHashMap = nil
	}
	if hb.StrHashMap != nil {
		hb.StrHashMap.Free()
		hb.StrHashMap = nil
	}
	hb.Sels.Free(proc.Mp())
	hb.uniqueKeys.free(proc.Mp())
	hb.FreeTemporaryVectors(proc)
	for i := range hb.executors {
		if hb.executors[i] != nil {
			hb.executors[i].ResetForNextQuery()
		}
	}
	hb.freeIgnoreRows(proc.Mp())
}

// FreeHashMapOnly discards a partial hash build while preserving the copied
// build batches for bounded spill recovery. It is the only supported
// transition from a failed BuildHashmap attempt to re-spill.
func (hb *HashmapBuilder) FreeHashMapOnly(proc *process.Process) {
	hb.resetHashStateForRebuild(proc)
	hb.freeDelRows(proc.Mp())
	hb.freeNullKeyRows()
}

func (hb *HashmapBuilder) keepDiscardedRowsForDelete(proc *process.Process) error {
	if hb.dedupDeleteMarkerColIdx < 0 {
		return hb.Batches.Shrink(hb.IgnoreRows, proc)
	}

	activeCount := int(hb.IgnoreRows.Len()) - hb.IgnoreRows.Count()

	discardedStorage, err := makeDedupSlice[int32](
		hb,
		hb.IgnoreRows.Count(),
		proc.Mp(),
		HashBuildAllocationSiteDedupDiscardedRows,
	)
	if err != nil {
		return err
	}
	defer freeDedupSlice(hb, discardedStorage, proc.Mp())
	discardedWithDeletes := discardedStorage[:0]
	itr := hb.IgnoreRows.Iterator()
	for itr.HasNext() {
		row := itr.Next()
		batIdx := row / colexec.DefaultBatchSize
		rowIdx := row % colexec.DefaultBatchSize
		markerVec := hb.Batches.Buf[batIdx].Vecs[hb.dedupDeleteMarkerColIdx]
		if !markerVec.IsNull(rowIdx) {
			discardedWithDeletes = append(discardedWithDeletes, int32(row))
		}
	}

	if len(discardedWithDeletes) == 0 {
		return hb.Batches.Shrink(hb.IgnoreRows, proc)
	}
	if len(hb.dedupDeleteKeepColIdxList) == 0 {
		hb.dedupDeleteKeepColIdxList = []int32{hb.dedupDeleteMarkerColIdx}
		// Also preserve the old-PK (delColIdx) column on the delete-only rows.
		// The post-shrink delColIdx pass in BuildHashmap marks the build bucket
		// whose new key equals a build row's old PK as deleted (so the probe
		// side does not raise a false DuplicateEntry for an existing row that
		// REPLACE is removing). When one new row fans out to several old rows
		// via different unique keys AND its new PK also matches an existing row
		// (issue #24428), the fan-out copy carrying that old PK loses keep-last
		// and becomes a delete-only row; keeping its old PK lets that pass still
		// mark the surviving bucket.
		if hb.delColIdx >= 0 && hb.delColIdx != hb.dedupDeleteMarkerColIdx {
			hb.dedupDeleteKeepColIdxList = append(hb.dedupDeleteKeepColIdxList, hb.delColIdx)
		}
	}
	deleteOnlyBat, deleteOnlyMP, err := hb.makeDeleteOnlyBatch(discardedWithDeletes, proc)
	if err != nil {
		return err
	}
	defer deleteOnlyBat.Clean(deleteOnlyMP)

	if err := hb.Batches.Shrink(hb.IgnoreRows, proc); err != nil {
		return err
	}
	if err := hb.copyBuildBatch(deleteOnlyBat, proc); err != nil {
		return err
	}
	if err := hb.Batches.FinishCopies(); err != nil {
		return err
	}

	newRows := activeCount + len(discardedWithDeletes)
	if hb.DelRows == nil {
		hb.DelRows, err = hb.newDedupBitmap(
			newRows,
			proc.Mp(),
			HashBuildAllocationSiteDedupDeleteBitmap,
		)
		if err != nil {
			return err
		}
	} else if err = hb.DelRows.InitWithSize(int64(newRows), hb.DelRows.MPool()); err != nil {
		return err
	}
	for i := range discardedWithDeletes {
		hb.DelRows.Add(uint64(activeCount + i))
	}
	return nil
}

// makeDeleteOnlyBatch also returns the pool the batch is created with; the
// caller frees the batch with it.
func (hb *HashmapBuilder) makeDeleteOnlyBatch(rows []int32, proc *process.Process) (*batch.Batch, *mpool.MPool, error) {
	keepCols := make(map[int32]struct{}, len(hb.dedupDeleteKeepColIdxList))
	for _, colIdx := range hb.dedupDeleteKeepColIdxList {
		keepCols[colIdx] = struct{}{}
	}

	bat := batch.NewWithSize(len(hb.Batches.Buf[0].Vecs))
	if hb.mapAllocationAccount == nil {
		bat.Clean(proc.Mp())
		return nil, nil, mpool.ErrAllocationAccountInvalid
	}
	deleteOnlyMP, err := proc.Mp().WithAccount(
		hb.mapAllocationAccount,
		mpool.AllocationOwnerHashBuild,
		HashBuildAllocationSiteDedupDeleteOnlyData,
		mpool.AllocationCapacityClassDefault,
	)
	if err != nil {
		bat.Clean(proc.Mp())
		return nil, nil, err
	}
	for colIdx, vec := range hb.Batches.Buf[0].Vecs {
		bat.SetVector(int32(colIdx), vector.NewVec(*vec.GetType(), deleteOnlyMP))
	}

	cleanOnErr := true
	defer func() {
		if cleanOnErr {
			bat.Clean(deleteOnlyMP)
		}
	}()

	for _, row := range rows {
		srcBatIdx := int(row) / colexec.DefaultBatchSize
		srcRowIdx := int64(int(row) % colexec.DefaultBatchSize)
		for colIdx, dst := range bat.Vecs {
			src := hb.Batches.Buf[srcBatIdx].Vecs[colIdx]
			if _, keep := keepCols[int32(colIdx)]; keep || src.IsNull(uint64(srcRowIdx)) {
				if err := dst.UnionOne(src, srcRowIdx, deleteOnlyMP); err != nil {
					return nil, nil, err
				}
			} else if err := dst.UnionNull(deleteOnlyMP); err != nil {
				return nil, nil, err
			}
		}
		bat.AddRowCount(1)
	}

	cleanOnErr = false
	return bat, deleteOnlyMP, nil
}

// ExtractCachedIteratorsForReuse detaches and returns cached iterators so they
// can be preserved across object pool resets without retaining old hashmaps.
// After extraction the builder no longer holds references to the iterators.
func (hb *HashmapBuilder) ExtractCachedIteratorsForReuse() (hashmap.Iterator, hashmap.Iterator) {
	hb.detachAndPruneCachedIterators()
	intItr := hb.cachedIntIterator
	strItr := hb.cachedStrIterator
	hb.cachedIntIterator = nil
	hb.cachedStrIterator = nil
	return intItr, strItr
}

// RestoreCachedIterators reattaches cached iterators (if any) after a pool
// reset so they can be reused by future builds.
func (hb *HashmapBuilder) RestoreCachedIterators(intItr, strItr hashmap.Iterator) {
	hb.cachedIntIterator = intItr
	hb.cachedStrIterator = strItr
}

// detachAndPruneCachedIterators clears iterator owners to avoid retaining old
// hashmaps and drops oversized string iterators to prevent unbounded growth
// when they handled very large strings.
func (hb *HashmapBuilder) detachAndPruneCachedIterators() {
	if hb.cachedIntIterator != nil {
		hashmap.IteratorClearOwner(hb.cachedIntIterator)
	}
	if hb.cachedStrIterator != nil {
		if hashmap.StrIteratorCapacity(hb.cachedStrIterator) > hashmap.MaxStrIteratorCapacity {
			hashmap.IteratorClearOwner(hb.cachedStrIterator)
			hb.cachedStrIterator = nil
			return
		}
		hashmap.IteratorClearOwner(hb.cachedStrIterator)
	}
}

func (hb *HashmapBuilder) formatDuplicateEntry(proc *process.Process, key *vector.Vector, keyRow, inputRow int) (string, error) {
	if len(hb.DedupKeyExprs) > 0 {
		return colexec.FormatDedupKeyFromRow(proc, hb.DedupKeyExprs,
			hb.Batches.Buf[inputRow/colexec.DefaultBatchSize], inputRow%colexec.DefaultBatchSize)
	}
	return colexec.FormatDedupEntry(key, keyRow, hb.DedupColName, hb.DedupColTypes)
}
