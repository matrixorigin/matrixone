// Copyright 2026 Matrix Origin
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
	"fmt"
	"io"
	"math"
	"os"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/remaplist"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillio"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	spillNumBuckets = 32
	spillMagic      = 0x12345678DEADBEEF
	spillBufferSize = 8192 // Buffer 8192 rows before flushing
	// Serialized records are accumulated per bucket across source batches.
	// Allocation is admitted lazily against the lifecycle scratch lease and
	// falls back to direct writes when the hard budget has no headroom.
	spillWriteCoalesceSize = 64 << 10
)

func (ctr *container) dropSpillScratchBuffers() {
	if cap(ctr.spillHashValues) > 0 {
		mpool.FreeSlice(ctr.spillAllocationMP, ctr.spillHashValues)
	}
	if cap(ctr.spillBucketRowIds) > 0 {
		mpool.FreeSlice(ctr.spillAllocationMP, ctr.spillBucketRowIds)
	}
	if ctr.spillAccountedWrite != nil {
		ctr.spillAccountedWrite.Free()
		ctr.spillAccountedWrite = nil
	}
	for i := range ctr.spillAccountedBuckets {
		if ctr.spillAccountedBuckets[i] != nil {
			ctr.spillAccountedBuckets[i].Free()
			ctr.spillAccountedBuckets[i] = nil
		}
	}
	for bucket := range ctr.spillBucketWriteRows {
		ctr.spillBucketWriteRows[bucket] = 0
	}
	ctr.spillHashValues = nil
	ctr.spillBucketRowIds = nil
	for i := range ctr.spillBucketOffsets {
		ctr.spillBucketOffsets[i] = 0
	}
	ctr.spillKeyVecs = nil
	ctr.spillAllocationMP = nil
	ctr.spillCoalesceDisabled = false
}

func growHashBuildSpillSlice[T any](
	values []T,
	length int,
	mp *mpool.MPool,
	account *mpool.AllocationAccount,
	site mpool.AllocationSite,
	capacityClass mpool.AllocationCapacityClass,
) ([]T, error) {
	if length < 0 || account == nil {
		return values, mpool.ErrAllocationAccountInvalid
	}
	if length <= cap(values) {
		return values[:length], nil
	}
	capacity := cap(values)
	if capacity == 0 {
		capacity = 1
	}
	for capacity < length {
		if capacity > math.MaxInt/2 {
			capacity = length
			break
		}
		capacity *= 2
	}
	next, err := mpool.MakeSliceAccountedWithCapacityClass[T](
		capacity,
		mp,
		account,
		mpool.AllocationOwnerHashBuild,
		site,
		capacityClass,
	)
	if err != nil {
		// The caller keeps owning values: its field still points to the
		// charged slice, so the scratch release frees it (#35684).
		return values, err
	}
	copy(next, values)
	if cap(values) > 0 {
		mpool.FreeSlice(mp, values)
	}
	return next[:length], nil
}

func marshalSpillRecordAccounted(
	bat *batch.Batch,
	buf *mpool.AccountedBuffer,
) (int64, error) {
	if bat == nil || bat.RowCount() == 0 || buf == nil {
		return 0, nil
	}
	cnt := int64(bat.RowCount())
	buf.Reset()
	batchSize, err := bat.MarshalFramedSize()
	if err != nil || batchSize > math.MaxInt-24 {
		if err != nil {
			return 0, err
		}
		return 0, process.ErrExecutionResourceInvalid
	}
	if err := buf.EnsureCapacity(batchSize + 24); err != nil {
		return 0, err
	}
	if err := buf.WriteInt64(cnt); err != nil {
		return 0, err
	}
	batchSizePos := buf.Len()
	if err := buf.WriteInt64(0); err != nil {
		return 0, err
	}
	batchStart := buf.Len()
	if err := bat.MarshalFramedTo(buf); err != nil {
		return 0, err
	}
	serializedSize := int64(buf.Len() - batchStart)
	if err := buf.SetInt64(batchSizePos, serializedSize); err != nil {
		return 0, err
	}
	if err := buf.WriteUint64(uint64(spillMagic)); err != nil {
		return 0, err
	}
	return cnt, nil
}

func (ctr *container) writeOpenSpillPayload(
	proc *process.Process,
	file *os.File,
	bucket int,
	payload []byte,
	rows int64,
	analyzer process.Analyzer,
) error {
	if file == nil || len(payload) == 0 {
		return process.ErrExecutionResourceInvalid
	}
	// All initial-spill writes funnel through this helper. Check after any
	// vector projection/marshal and immediately before the physical write so a
	// cancellation that raced lazy file creation or serialization does not
	// start stale I/O. An already-running os.File.Write is not interruptible.
	if err := checkHashBuildCanceled(proc); err != nil {
		return err
	}

	if ctr.hashmapBuilder.budget == nil || ctr.spillBundle == nil {
		return process.ErrExecutionResourceInvalid
	}
	if err := ctr.spillBundle.admitWrite(bucket, ctr.hashmapBuilder.budget, uint64(len(payload))); err != nil {
		return err
	}
	if err := checkHashBuildCanceled(proc); err != nil {
		return err
	}
	written, err := spillio.WritePreextended(file, payload)
	if err != nil {
		return err
	}
	if written != len(payload) {
		return io.ErrShortWrite
	}
	// The exact payload length was admitted. Record logical ownership only
	// after the full write; partial writes retain the conservative charge
	// until the enclosing bundle closes the file.
	if err := ctr.spillBundle.recordDiskWrite(
		bucket, file, rows, uint64(written),
	); err != nil {
		return err
	}
	if analyzer != nil {
		analyzer.Spill(int64(written))
		analyzer.SpillRows(rows)
	}

	return nil
}

func (ctr *container) getSpillFS(proc *process.Process) (fileservice.MutableFileService, error) {
	if ctr.spillFS != nil {
		return ctr.spillFS, nil
	}
	fs, err := proc.GetSpillFileService()
	if err != nil {
		return nil, err
	}
	ctr.spillFS = fs
	return fs, nil
}

// spillWriteWindow sizes optional cache grants once per build. Across all
// buckets keep the existing quarter-query ceiling and, in auto mode, use
// at most a quarter of this worker's spill allowance. A hard refusal without
// a share leaves only the default window.
func (ctr *container) spillWriteWindow() uint64 {
	const (
		maxWindow = 4 << 20
		divisor   = 4 * spillNumBuckets
	)
	if ctr.hashmapBuilder.budget.Cap()/divisor < maxWindow {
		return 0
	}
	window := uint64(maxWindow)
	if ctr.autoSpill {
		limit := ctr.autoSpillLimitAtTrigger / divisor
		// Halving keeps both writeback batches page aligned.
		for window > limit && window > spillio.DefaultWriteCacheBytes {
			window /= 2
		}
	}
	return window
}

// ensureSpillFile opens one named bucket only for the current physical write.
// closeSpillFile must follow before another bucket is opened.
func (ctr *container) ensureSpillFile(proc *process.Process, files []*os.File, bucket int) (*os.File, error) {
	if bucket < 0 || bucket >= len(files) {
		return nil, process.ErrExecutionResourceInvalid
	}
	if files[bucket] != nil {
		return files[bucket], nil
	}
	if ctr.spillUUID == "" {
		return nil, moerr.NewInternalErrorNoCtx("ensureSpillFile: spillUUID not initialized")
	}
	spillfs, err := ctr.getSpillFS(proc)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("join_%s_%d_build", ctr.spillUUID, bucket)
	if ctr.hashmapBuilder.budget == nil {
		return nil, process.ErrExecutionResourceInvalid
	}
	if ctr.spillBundle == nil {
		ctr.spillBundle = &spillFileBundle{writeWindow: ctr.spillWriteWindow()}
	}
	f, err := ctr.spillBundle.openFile(
		proc.Ctx,
		ctr.hashmapBuilder.budget,
		bucket,
		spillfs,
		name,
	)
	if err != nil {
		return nil, err
	}
	files[bucket] = f
	return f, nil
}

func (ctr *container) closeSpillFile(files []*os.File, bucket int) error {
	if ctr == nil || ctr.spillBundle == nil ||
		bucket < 0 || bucket >= len(files) || files[bucket] == nil {
		return process.ErrExecutionResourceInvalid
	}
	err := ctr.spillBundle.closeFile(bucket)
	files[bucket] = nil
	return err
}

func (ctr *container) writeSpillPayload(
	proc *process.Process,
	files []*os.File,
	bucket int,
	payload []byte,
	rows int64,
	analyzer process.Analyzer,
) error {
	file, err := ctr.ensureSpillFile(proc, files, bucket)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = ctr.closeSpillFile(files, bucket)
		}
	}()
	writeErr := ctr.writeOpenSpillPayload(
		proc, file, bucket, payload, rows, analyzer,
	)
	closeErr := ctr.closeSpillFile(files, bucket)
	closed = true
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

// spillBatchBounded partitions one input batch without retaining 32 bucket
// vectors. Hash values are classified with two linear passes (count, then
// scatter after prefix offsets), and a single row-id array describes every
// bucket. One selected batch is reused as each bucket is materialized and
// marshaled before advancing; serialized records are coalesced until the
// bounded buffers or final handoff flush.
func (ctr *container) spillBatchBounded(proc *process.Process, bat *batch.Batch, files []*os.File, executors []colexec.ExpressionExecutor, analyzer process.Analyzer, sourceAlreadyCharged bool) error {
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	if err := checkHashBuildCanceled(proc); err != nil {
		return err
	}
	if ctr.spillBatchAllocation == nil ||
		ctr.hashmapBuilder.mapAllocationAccount == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if ctr.spillAllocationMP != nil && ctr.spillAllocationMP != proc.Mp() {
		return mpool.ErrAllocationAccountInvalid
	}
	ctr.spillAllocationMP = proc.Mp()
	selectedMP, err := ctr.spillBatchAllocation.MP(proc.Mp())
	if err != nil {
		return err
	}
	if !sourceAlreadyCharged {
		externalBytes := bat.Allocated()
		if size := bat.Size(); size > externalBytes {
			externalBytes = size
		}
		analyzer.GetOpStats().SetMaxExtraStat(
			"HashBuildSpillBorrowedSourceBytes",
			int64(externalBytes),
		)
	}

	rows := bat.RowCount()
	if !keycodec.ValidVectors(bat.Vecs, rows) {
		return process.ErrExecutionResourceInvalid
	}

	if cap(ctr.spillKeyVecs) < len(executors) {
		ctr.spillKeyVecs = make([]*vector.Vector, len(executors))
	}
	ctr.spillHashValues, err = growHashBuildSpillSlice(
		ctr.spillHashValues,
		rows,
		proc.Mp(),
		ctr.hashmapBuilder.mapAllocationAccount,
		HashBuildSpillAllocationSiteHashValues,
		ctr.recoveryCapacityClass,
	)
	if err != nil {
		return err
	}
	ctr.spillBucketRowIds, err = growHashBuildSpillSlice(
		ctr.spillBucketRowIds,
		rows,
		proc.Mp(),
		ctr.hashmapBuilder.mapAllocationAccount,
		HashBuildSpillAllocationSiteRowIDs,
		ctr.recoveryCapacityClass,
	)
	if err != nil {
		return err
	}
	keyVecs := ctr.spillKeyVecs[:len(executors)]
	var selected *batch.Batch
	defer func() {
		if selected != nil {
			selected.Clean(selectedMP)
		}
		for i := range ctr.spillKeyVecs {
			ctr.spillKeyVecs[i] = nil
		}
	}()
	evalOne := func(i int) error {
		vec, evalErr := executors[i].Eval(proc, []*batch.Batch{bat}, nil)
		if evalErr == nil {
			keyVecs[i] = vec
		}
		return evalErr
	}
	for i := range executors {
		if err = evalOne(i); err != nil {
			break
		}
	}
	if err != nil {
		// Eval may leave child/result allocations cached. Destroy the tree so a
		// pressure retry starts from the exact post-rollback account state.
		ctr.freeSpillExprExecs()
		return err
	}
	if !keycodec.ValidVectors(keyVecs, rows) {
		return process.ErrExecutionResourceInvalid
	}
	if err := checkHashBuildCanceled(proc); err != nil {
		return err
	}
	ctr.hashmapBuilder.observeNullKeys(keyVecs)

	// Reuse hashValues buffer
	hashes := ctr.spillHashValues[:rows]
	computeXXHash(keyVecs, hashes)
	if ctr.spillBundle != nil && ctr.spillBundle.keyFilter != nil {
		ctr.spillBundle.keyFilter.Add(hashes)
	}
	if err := checkHashBuildCanceled(proc); err != nil {
		return err
	}
	// Replace each hash with its bucket (the low bits) and split the rows with
	// the shared counting sort. The offsets stay stable while each bucket is
	// materialized.
	for i, hash := range hashes {
		hashes[i] = hash & (spillNumBuckets - 1)
	}
	offsets := ctr.spillBucketOffsets[:]
	if err := remaplist.SplitBuckets(hashes, ctr.spillBucketRowIds, offsets); err != nil {
		return err
	}

	for bucket := 0; bucket < spillNumBuckets; bucket++ {
		if err := checkHashBuildCanceled(proc); err != nil {
			return err
		}
		start, end := offsets[bucket], offsets[bucket+1]
		if start == end {
			continue
		}
		if selected == nil {
			selected = batch.NewWithSize(len(bat.Vecs))
			for i, vec := range bat.Vecs {
				if vec == nil {
					return process.ErrExecutionResourceInvalid
				}
				selected.Vecs[i] = vector.NewVec(*vec.GetType(), selectedMP)
			}
		}
		chunk := end - start
		for cursor := start; cursor < end; {
			attemptEnd := min(end, cursor+chunk)
			reclaimedMinimum := false
			for {
				selected.CleanOnlyData()
				sels := ctr.spillBucketRowIds[cursor:attemptEnd]
				n := int(attemptEnd - cursor)
				var spillErr error
				for i, vec := range bat.Vecs {
					if vec == nil {
						spillErr = process.ErrExecutionResourceInvalid
						break
					}
					if spillErr = selected.Vecs[i].PreExtend(n, selectedMP); spillErr != nil {
						break
					}
					if spillErr = selected.Vecs[i].Union(vec, sels, selectedMP); spillErr != nil {
						break
					}
				}
				if spillErr == nil {
					selected.SetRowCount(n)
					spillErr = ctr.appendSpillRecord(
						proc,
						files,
						int(bucket),
						selected,
						analyzer,
					)
				}
				selected.CleanOnlyData()
				if spillErr == nil {
					cursor = attemptEnd
					break
				}
				if !IsRetryableMemoryCapacity(spillErr) {
					return spillErr
				}
				if err := checkHashBuildCanceled(proc); err != nil {
					return err
				}
				if n > 1 {
					// Reuse the reduced size for the rest of this bucket.
					chunk = int64((n + 1) / 2)
					attemptEnd = cursor + chunk
					analyzer.GetOpStats().AddExtraStat(
						"HashBuildSpillBatchReductions",
						1,
					)
					continue
				}
				if !reclaimedMinimum {
					before := ctr.hashmapBuilder.mapAllocationAccount.Snapshot().Used
					// CleanOnlyData keeps allocations from earlier selections.
					// Give the single-row retry the full admitted scratch space.
					selected.FreeColumns(selectedMP)
					if err := ctr.reclaimOptionalSpillBuffers(
						proc,
						files,
						analyzer,
					); err != nil {
						return err
					}
					reclaimedMinimum = true
					after := ctr.hashmapBuilder.mapAllocationAccount.Snapshot().Used
					if after >= before {
						analyzer.GetOpStats().AddExtraStat(
							"HashBuildSpillMinimumUnitErrors",
							1,
						)
						return NewMinimumAllocationPressureError(
							"hashbuild",
							"spill-selected-or-codec",
							ctr.hashmapBuilder.mapAllocationAccount,
							spillErr,
						)
					}
					analyzer.GetOpStats().AddExtraStat(
						"HashBuildSpillOptionalReclaims",
						1,
					)
					continue
				}
				analyzer.GetOpStats().AddExtraStat(
					"HashBuildSpillMinimumUnitErrors",
					1,
				)
				return NewMinimumAllocationPressureError(
					"hashbuild",
					"spill-selected-or-codec",
					ctr.hashmapBuilder.mapAllocationAccount,
					spillErr,
				)
			}
		}
	}
	return nil
}

// reclaimOptionalSpillBuffers publishes already completed coalesced records,
// then drops codec/coalesce capacity. The current selected record has not been
// published when this is called, so retrying that one record is idempotent.
func (ctr *container) reclaimOptionalSpillBuffers(
	proc *process.Process,
	files []*os.File,
	analyzer process.Analyzer,
) error {
	ctr.spillBundle.dropKeyFilter()
	for bucket, buffer := range ctr.spillAccountedBuckets {
		if buffer == nil {
			continue
		}
		if buffer.Len() > 0 {
			if err := ctr.flushPendingSpillBucket(
				proc,
				files,
				bucket,
				analyzer,
			); err != nil {
				return err
			}
		}
		buffer.Free()
		ctr.spillAccountedBuckets[bucket] = nil
	}
	ctr.spillCoalesceDisabled = true
	if ctr.spillAccountedWrite != nil {
		ctr.spillAccountedWrite.Free()
		ctr.spillAccountedWrite = nil
	}
	return nil
}

func (ctr *container) releaseSpillComputeScratch() {
	if ctr.spillBatchAllocation == nil || ctr.spillAllocationMP == nil {
		return
	}
	if cap(ctr.spillHashValues) > 0 {
		mpool.FreeSlice(ctr.spillAllocationMP, ctr.spillHashValues)
	}
	if cap(ctr.spillBucketRowIds) > 0 {
		mpool.FreeSlice(ctr.spillAllocationMP, ctr.spillBucketRowIds)
	}
	ctr.spillHashValues = nil
	ctr.spillBucketRowIds = nil
}

// dropMandatorySpillRecoveryScratch releases only allocations that borrow the
// retained-state recovery floor. Optional coalescing buffers use ordinary
// admission and may keep their already-produced records across the transition.
func (ctr *container) dropMandatorySpillRecoveryScratch() {
	ctr.freeSpillExprExecs()
	ctr.releaseSpillComputeScratch()
	if ctr.spillAccountedWrite != nil {
		ctr.spillAccountedWrite.Free()
		ctr.spillAccountedWrite = nil
	}
}

// spillBatchWithPressure retries only the unpublished prefix of an exact
// spill operation. Hash/expression capacity failures happen before any bucket
// write; selected/codec failures are handled transactionally inside
// spillBatchBounded. Each retry halves the input or reclaims memory, and a
// one-row failure becomes a controlled minimum-unit error.
func (ctr *container) spillBatchWithPressure(
	proc *process.Process,
	bat *batch.Batch,
	files []*os.File,
	executors []colexec.ExpressionExecutor,
	analyzer process.Analyzer,
	sourceAlreadyCharged bool,
) error {
	if ctr.spillBatchAllocation == nil || bat == nil || bat.RowCount() == 0 {
		return ctr.spillBatchBounded(
			proc,
			bat,
			files,
			executors,
			analyzer,
			sourceAlreadyCharged,
		)
	}
	rows := bat.RowCount()
	chunk := rows
	minimumRetried := false
	guard := NewPressureRetryGuard(PressureProgress{
		Used:             ctr.hashmapBuilder.mapAllocationAccount.Snapshot().Used,
		InputUnits:       chunk,
		OptionalDisabled: ctr.spillCoalesceDisabled,
	}, 64)
	for start := 0; start < rows; {
		if len(ctr.hashmapBuilder.executors) == 0 {
			var err error
			executors, err = ctr.initSpillExprExecs(
				proc, ctr.spillConditions)
			if err != nil {
				return err
			}
		}
		end := rows
		if chunk < rows-start {
			end = start + chunk
		}
		current := bat
		if start != 0 || end != rows {
			var err error
			current, err = bat.Window(start, end)
			if err != nil {
				return err
			}
		}
		err := ctr.spillBatchBounded(
			proc,
			current,
			files,
			executors,
			analyzer,
			sourceAlreadyCharged,
		)
		if current != bat {
			current.FreeWindow()
		}
		if err == nil {
			start = end
			minimumRetried = false
			nextUnits := chunk
			if remaining := rows - start; remaining < nextUnits {
				nextUnits = remaining
			}
			guard = NewPressureRetryGuard(PressureProgress{
				Used:             ctr.hashmapBuilder.mapAllocationAccount.Snapshot().Used,
				InputUnits:       nextUnits,
				OptionalDisabled: ctr.spillCoalesceDisabled,
			}, 64)
			continue
		}
		if !IsRetryableMemoryCapacity(err) {
			return err
		}
		if cancelErr := checkHashBuildCanceled(proc); cancelErr != nil {
			return cancelErr
		}
		ctr.releaseSpillComputeScratch()
		attempted := end - start
		if attempted <= 1 {
			if !minimumRetried {
				if reclaimErr := ctr.reclaimOptionalSpillBuffers(
					proc,
					files,
					analyzer,
				); reclaimErr != nil {
					return reclaimErr
				}
				next := PressureProgress{
					Used:             ctr.hashmapBuilder.mapAllocationAccount.Snapshot().Used,
					InputUnits:       attempted,
					OptionalDisabled: ctr.spillCoalesceDisabled,
				}
				if guard.Advance(next) != nil {
					return NewMinimumAllocationPressureError(
						"hashbuild",
						"spill-hash-or-expression",
						ctr.hashmapBuilder.mapAllocationAccount,
						err,
					)
				}
				minimumRetried = true
				analyzer.GetOpStats().AddExtraStat(
					"HashBuildSpillMinimumRetries",
					1,
				)
				continue
			}
			// Preserve the terminal classification; the original retryable cause
			// is diagnostic text, not another error in the unwrap chain.
			return NewMinimumAllocationPressureError(
				"hashbuild",
				"spill-hash-or-expression",
				ctr.hashmapBuilder.mapAllocationAccount,
				err,
			)
		}
		chunk = (attempted + 1) / 2
		if err := guard.Advance(PressureProgress{
			Used:       ctr.hashmapBuilder.mapAllocationAccount.Snapshot().Used,
			InputUnits: chunk,
		}); err != nil {
			return err
		}
		analyzer.GetOpStats().AddExtraStat("HashBuildSpillInputReductions", 1)
	}
	return nil
}

// appendSpillRecord appends one framed record to the bucket's bounded write
// buffer. Full buffers are written before accepting the next record. A record
// larger than the coalescing target is written directly, so no unbounded
// temporary copy can be retained.
func (ctr *container) appendSpillRecord(
	proc *process.Process,
	files []*os.File,
	bucket int,
	bat *batch.Batch,
	analyzer process.Analyzer,
) error {
	if bucket < 0 || bucket >= spillNumBuckets {
		return process.ErrExecutionResourceInvalid
	}
	if ctr.spillAllocationMP != proc.Mp() ||
		ctr.hashmapBuilder.mapAllocationAccount == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if ctr.spillAccountedWrite == nil {
		var err error
		ctr.spillAccountedWrite, err = mpool.NewAccountedBufferWithCapacityClass(
			proc.Mp(),
			ctr.hashmapBuilder.mapAllocationAccount,
			mpool.AllocationOwnerHashBuild,
			HashBuildSpillAllocationSiteMarshalBuffer,
			ctr.recoveryCapacityClass,
		)
		if err != nil {
			return err
		}
	}
	cnt, err := marshalSpillRecordAccounted(bat, ctr.spillAccountedWrite)
	if err != nil {
		return err
	}
	payload := ctr.spillAccountedWrite.Bytes()
	if ctr.spillCoalesceDisabled {
		return ctr.writeSpillPayload(proc, files, bucket, payload, cnt, analyzer)
	}
	buffer := ctr.spillAccountedBuckets[bucket]
	if buffer != nil && buffer.Len() > 0 &&
		buffer.Len()+len(payload) > spillWriteCoalesceSize {
		if err := ctr.flushPendingSpillBucket(
			proc,
			files,
			bucket,
			analyzer,
		); err != nil {
			return err
		}
	}
	if len(payload) > spillWriteCoalesceSize {
		return ctr.writeSpillPayload(proc, files, bucket, payload, cnt, analyzer)
	}
	if buffer == nil {
		buffer, err = mpool.NewAccountedBuffer(
			proc.Mp(),
			ctr.hashmapBuilder.mapAllocationAccount,
			mpool.AllocationOwnerHashBuild,
			HashBuildSpillAllocationSiteCoalesceBuffer,
		)
		if err != nil {
			return err
		}
		ctr.spillAccountedBuckets[bucket] = buffer
	}
	if buffer.Len() == 0 && buffer.Cap() < spillWriteCoalesceSize {
		if err := buffer.EnsureCapacity(spillWriteCoalesceSize); err != nil {
			if mpool.IsRetryableAllocationCapacity(err) {
				return ctr.writeSpillPayload(
					proc,
					files,
					bucket,
					payload,
					cnt,
					analyzer,
				)
			}
			return err
		}
	}
	if _, err := buffer.Write(payload); err != nil {
		return err
	}
	ctr.spillBucketWriteRows[bucket] += cnt
	if buffer.Len() >= spillWriteCoalesceSize {
		return ctr.flushPendingSpillBucket(
			proc,
			files,
			bucket,
			analyzer,
		)
	}
	return nil
}

func (ctr *container) flushPendingSpillBucket(
	proc *process.Process,
	files []*os.File,
	bucket int,
	analyzer process.Analyzer,
) error {
	if bucket < 0 || bucket >= spillNumBuckets {
		return process.ErrExecutionResourceInvalid
	}
	rows := ctr.spillBucketWriteRows[bucket]
	buffer := ctr.spillAccountedBuckets[bucket]
	if buffer == nil || buffer.Len() == 0 {
		return nil
	}
	err := ctr.writeSpillPayload(proc, files, bucket, buffer.Bytes(), rows, analyzer)
	// Clear even on a failed/partial write. A caller's enclosing failure path
	// owns cleanup, and retrying the same bytes could duplicate records.
	buffer.Reset()
	ctr.spillBucketWriteRows[bucket] = 0
	return err
}

// flushSpillBuffers writes all pending bucket records before files are rewound
// or handed to JoinMap. Cancellation is checked between physical writes. After
// the first error, the remaining buffers are discarded rather than written, so
// every buffer still reaches a terminal state without doing doomed I/O.
func (ctr *container) flushSpillBuffers(proc *process.Process, files []*os.File, analyzer process.Analyzer) error {
	var firstErr error
	for bucket := 0; bucket < spillNumBuckets; bucket++ {
		pending := 0
		if ctr.spillAccountedBuckets[bucket] != nil {
			pending = ctr.spillAccountedBuckets[bucket].Len()
		}
		if pending == 0 {
			continue
		}
		if firstErr != nil {
			if ctr.spillAccountedBuckets[bucket] != nil {
				ctr.spillAccountedBuckets[bucket].Reset()
			}
			ctr.spillBucketWriteRows[bucket] = 0
			continue
		}
		if err := checkHashBuildCanceled(proc); err != nil {
			firstErr = err
			if ctr.spillAccountedBuckets[bucket] != nil {
				ctr.spillAccountedBuckets[bucket].Reset()
			}
			ctr.spillBucketWriteRows[bucket] = 0
			continue
		}
		if err := ctr.flushPendingSpillBucket(proc, files, bucket, analyzer); err != nil {
			firstErr = err
		}
	}
	return firstErr
}

// initSpillExprExecs reuses the HashmapBuilder key executors. Spill and normal
// build are mutually exclusive after the transition, so a second executor
// tree would only duplicate retained capacity and its lifecycle.
func (ctr *container) initSpillExprExecs(proc *process.Process, conditions []*plan.Expr) ([]colexec.ExpressionExecutor, error) {
	for _, condition := range conditions {
		if condition == nil {
			return nil, &process.ExecutionResourceError{Kind: process.ExecutionResourceErrorInvalid, Message: "nil shuffle spill key"}
		}
	}
	ctr.spillConditions = conditions
	if len(ctr.hashmapBuilder.executors) != len(conditions) {
		ctr.hashmapBuilder.FreeExecutors()
		execs, err := newExpressionExecutorsWithCapacityClassAndDiagnostic(
			proc,
			conditions,
			ctr.hashmapBuilder.mapAllocationAccount,
			ctr.recoveryCapacityClass,
			ctr.hashmapBuilder.joinDiagnostic != nil,
			ctr.hashmapBuilder.joinDiagnostic,
		)
		if err != nil {
			return nil, err
		}
		ctr.hashmapBuilder.executors = execs
		ctr.hashmapBuilder.keyExprs = conditions
	}
	ctr.spillExprExecs = ctr.hashmapBuilder.executors
	return ctr.spillExprExecs, nil
}

// freeSpillExprExecs clears the spill alias and releases its builder-owned tree.
func (ctr *container) freeSpillExprExecs() {
	ctr.spillExprExecs = nil
	ctr.hashmapBuilder.FreeExecutors()
}

func (hb *HashmapBuilder) memUsed() int64 {
	// Completed batches are already charged. Only the tail can be partial.
	size := hb.GetSize() + hb.Batches.MemSize
	if batches := hb.Batches.Buf; len(batches) > 0 {
		tail := batches[len(batches)-1]
		if tail != nil && tail.RowCount() != colexec.DefaultBatchSize {
			size += int64(tail.Size())
		}
	}
	return size
}

// ShouldSpillBuild applies the same policy to initial builds and bucket replay.
// A participant indicates automatic mode. The returned byte limit is meaningful
// only when an automatic decision triggers spill.
func (hb *HashmapBuilder) ShouldSpillBuild(
	incomingBytes, projectedRows, threshold int64,
	participant *process.ExecutionMemoryGrowthParticipant,
) (bool, uint64, error) {
	retained := hb.memUsed()
	if retained < 0 {
		return false, 0, process.ErrExecutionResourceInvalid
	}
	payload := int64(math.MaxInt64)
	if incomingBytes >= 0 && retained <= math.MaxInt64-incomingBytes {
		payload = retained + incomingBytes
	}
	if participant == nil {
		return colexec.ShouldSpill(payload, projectedRows, threshold), 0, nil
	}
	limit, err := participant.RetainedLimit(uint64(retained))
	if err != nil {
		return false, 0, err
	}
	resident, err := hb.EstimatedResidentBuildBytesForInput(uint64(payload), projectedRows)
	if err != nil {
		return false, 0, err
	}
	if resident > limit {
		return true, limit, nil
	}
	// Idle workers can lend headroom. Keep the per-CPU baseline so a small
	// query cap is not discounted twice. The full live limit above always wins.
	target := max(threshold, colexec.AutoSpillTarget(limit))
	return payload > target, uint64(target), nil
}

func (hashBuild *HashBuild) canSpill() bool {
	return hashBuild.NeedHashMap && (hashBuild.IsShuffle ||
		hashBuild.LocalDedupSpill && hashBuild.JoinMapRefCnt == 1 && !hashBuild.DirectInput)
}

// InputBatchRowCount already includes the incoming rows. Pass zero bytes
// when checking the actual retained size after representation expansion.
func (hashBuild *HashBuild) shouldSpill(incomingBytes int64) (bool, error) {
	if !hashBuild.canSpill() {
		return false, nil
	}
	ctr := &hashBuild.ctr
	if ctr.autoSpill && ctr.memoryGrowthParticipant == nil {
		return false, process.ErrExecutionResourceInvalid
	}
	spill, limit, err := ctr.hashmapBuilder.ShouldSpillBuild(
		incomingBytes, int64(ctr.hashmapBuilder.InputBatchRowCount),
		ctr.spillThreshold, ctr.memoryGrowthParticipant,
	)
	if spill && ctr.autoSpill {
		ctr.autoSpillTriggered = true
		ctr.autoSpillLimitAtTrigger = limit
	}
	return spill, err
}

// computeXXHash computes hash values for spill-partitioning using
// column-at-a-time processing for better cache locality.
// Each column is processed in a tight loop over all rows, avoiding
// per-row buffer concatenation and giving sequential vector access.
func computeXXHash(keyVecs []*vector.Vector, hashValues []uint64) {
	if len(keyVecs) == 0 || len(hashValues) == 0 {
		return
	}
	keycodec.ComputeXXHash(keyVecs, hashValues, 0)
}
