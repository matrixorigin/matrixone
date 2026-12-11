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

package ioutil

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/pierrec/lz4/v4"
)

func byteWindowEnd(data *batch.Batch, start, maxRows int, base, limit int64) int {
	hi := min(data.RowCount(), start+maxRows)
	if limit <= 0 {
		return hi
	}
	size := func(end int) int64 {
		n := base
		for _, v := range data.Vecs {
			n += v.WindowSize(start, end)
		}
		return n
	}
	lo := start + 1
	// Grow the search window geometrically. A small byte window must not
	// repeatedly scan the whole remaining batch, while a fitting batch takes
	// only a linear total scan instead of a near-full scan per midpoint.
	for lo < hi {
		end := lo + min(lo-start, hi-lo)
		if size(end) > limit {
			hi = end - 1
			break
		}
		lo = end
	}
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		if size(mid) <= limit {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

// SinkerAppendAllocation predicts full new vector backing stores, taking the
// actual staged tail and reusable batches into account. Write preextends each
// selected window using precisely these same vector growth rules.
func SinkerAppendAllocation(data, tail *batch.Batch, buffers containers.IBatchBuffer, limit int64) int64 {
	return sinkerAppendAllocation(data, tail, buffers, limit, false)
}

func sinkerAppendAllocation(data, tail *batch.Batch, buffers containers.IBatchBuffer, limit int64, preExtend bool) int64 {
	var total int64
	offset, reused := 0, 0
	for offset < data.RowCount() {
		curr := tail
		tail = nil
		var first int64
		for _, v := range data.Vecs {
			first += v.WindowSize(offset, offset+1)
		}
		fetch := curr == nil || curr.RowCount() >= objectio.BlockMaxRows || limit > 0 && curr.RowCount() > 0 && int64(curr.Size())+first > limit
		if fetch {
			curr = nil
			if p, ok := buffers.(interface{ Peek(int) *batch.Batch }); ok {
				curr = p.Peek(reused)
				reused++
			}
		}
		rows, base := 0, int64(0)
		if curr != nil {
			rows = curr.RowCount()
			base = int64(curr.Size())
		}
		end := byteWindowEnd(data, offset, objectio.BlockMaxRows-rows, base, limit)
		for col, src := range data.Vecs {
			dst := (*vector.Vector)(nil)
			if curr != nil {
				dst = curr.Vecs[col]
			}
			// fetchBuffer detaches borrowed backing stores and resets constants
			// before writing. Their old capacity is not reusable flat storage.
			if dst == nil || dst.NeedDup() || dst.IsConst() {
				dst = vector.NewOffHeapVecWithType(*src.GetType())
			}
			growth := dst.AppendWindowAllocation(src, offset, end)
			if fetch && preExtend {
				// The default writer eagerly allocates full row-block capacity
				// before appending. Include it even for a short input window.
				growth += dst.AppendAllocation(max(0, objectio.BlockMaxRows-dst.Length()), 0)
			}
			if growth > math.MaxInt64-total {
				return math.MaxInt64
			}
			total += growth

		}
		offset = end
	}
	return total
}

func roundedPowerOfTwo(n int64) int64 {
	if n <= 1 {
		return 1
	}
	if n > 1<<62 {
		return math.MaxInt64
	}
	n--
	for shift := uint(1); shift < 64; shift <<= 1 {
		n |= n >> shift
	}
	return n + 1
}

func ioEncodingBound(payload, columns int64) (encoded, compressed, metadata int64) {
	metadata = columns*int64(objectio.ZoneMapSize+128) + int64(objectio.BlockMaxRows)*128
	encoded = payload + metadata
	compressed = int64(lz4.CompressBlockBound(int(encoded)))
	return
}

// warmArenaBytes covers all three retained arena components: data and LZ4
// power-of-two buffers, plus bytes.Buffer serialization capacity. IOEnvelope
// has a distinct warm-checkout term so historical capacity cannot consume the
// allocation/serialization/fallback growth promises of this operation.
func warmArenaBytes(payload, columns int64) int64 {
	_, compressed, _ := ioEncodingBound(payload, columns)
	return 4 * roundedPowerOfTwo(compressed)
}

// IOEnvelope is the sum of simultaneously live spill allocations. Borrowed
// source vectors belong to I/D. Capacity rounding follows Grow/WriteArena and
// compression uses LZ4's own bound. Every source window and merge output uses
// the same byte unit; a legal singleton can exceed that target.
func IOEnvelope(projections [][]types.Type, unit, maxRowBytes int64) (int64, error) {
	if unit <= 0 || maxRowBytes < 0 {
		return 0, moerr.NewInternalErrorNoCtx("invalid IO memory envelope")
	}
	payload := max(unit, maxRowBytes)
	var columns int64
	for _, schema := range projections {
		columns = max(columns, int64(len(schema)))
	}
	if payload > int64(math.MaxInt)/4 || columns > math.MaxInt64/(objectio.BlockMaxRows*128) {
		return 0, moerr.NewInternalErrorNoCtx("IO memory envelope overflow")
	}
	// Per-frame column headers, null masks and block/bloom/hash metadata. The
	// bloom builder's row-index/hash arrays are bounded by one object block.
	encoded, compressed, metadata := ioEncodingBound(payload, columns)
	// Clone/merge vector old+new, serialization bytes.Buffer old+new, native
	// compressed scratch, arena old+new/fallback, and bloom builder scratch.
	parts := []int64{3 * mpool.GrowthAllocation(0, payload), 3 * encoded, roundedPowerOfTwo(compressed), 3 * roundedPowerOfTwo(compressed), warmArenaBytes(payload, columns), metadata}
	var total int64
	for _, part := range parts {
		if part < 0 || total > math.MaxInt64-part {
			return 0, moerr.NewInternalErrorNoCtx("IO memory envelope overflow")
		}
		total += part
	}
	return total, nil
}

// UploadEnvelope retires only the raw clone/merge vectors after Sink has
// consumed them. Serialization, compression, arena growth and final metadata
// remain covered until Sync and Close have finished.
func UploadEnvelope(schema []types.Type, unit, payload int64) (int64, error) {
	peak, err := IOEnvelope([][]types.Type{schema}, unit, payload)
	if err != nil {
		return 0, err
	}
	return peak - 3*mpool.GrowthAllocation(0, max(unit, payload)), nil
}

// BatchIOEnvelope sizes a borrowed operation from the referenced window, not
// the upstream vector's entire backing area or the graph's largest legal row.
func BatchIOEnvelope(data *batch.Batch, unit int64) (peak, upload int64, err error) {
	var payload int64
	schema := make([]types.Type, 0, len(data.Vecs))
	for _, v := range data.Vecs {
		payload += v.WindowSize(0, data.RowCount())
		schema = append(schema, *v.GetType())
	}
	unit = min(unit, max(1, payload))
	peak, err = IOEnvelope([][]types.Type{schema}, unit, payload)
	if err == nil {
		upload, err = UploadEnvelope(schema, unit, payload)
	}
	return
}

// WriterBufferBytes separates the throttler's object target from the source
// batch unit. A larger target is legal only under the existing admitted W;
// singleton rows already have their independent complete graph bound.
func WriterBufferBytes(w *rscthrottler.WorkingSet, target int64, schemas [][]types.Type) int64 {
	if w == nil {
		return target
	}
	// The unchanged metadata protocol is row-count based. Flat writer rows
	// consume at least the fixed headers, so a wider byte target can preserve
	// the source-unit row bound without enlarging any output slot or frame.
	minimumRow := int64(math.MaxInt64)
	for _, schema := range schemas {
		var row int64
		for _, typ := range schema {
			row += int64(max(1, typ.TypeSize()))
		}
		minimumRow = min(minimumRow, row)
	}
	if minimumRow > 0 && minimumRow < math.MaxInt64/w.UnitBytes() {
		target = min(target, w.UnitBytes()*minimumRow)
	} else if minimumRow == 0 || len(schemas) == 0 {
		return w.UnitBytes()
	}
	for target > w.UnitBytes() {
		need, err := IOEnvelope(schemas, target, 0)
		if err == nil && need <= w.IOBytes() {
			return target
		}
		target = max(w.UnitBytes(), target/2)
	}
	return w.UnitBytes()
}

// stagedMaterializedBytes bounds both retained source area and expanded merge
// values. Constants and aliases can have a much smaller physical source area.
func (sinker *Sinker) stagedMaterializedBytes() int64 {
	if sinker.runSizeLimit() > 0 {
		return int64(sinker.staged.inMemorySize)
	}
	var total int64
	for _, bat := range sinker.staged.inMemory {
		for _, v := range bat.Vecs {
			size := int64(v.Size())
			if v.IsConst() || v.GetType().IsVarlen() && !v.VarlenaAreaIsDisjoint() {
				size = max(size, v.WindowSize(0, bat.RowCount()))
			}
			if size > math.MaxInt64-total {
				return math.MaxInt64
			}
			total += size
		}
	}
	return total
}

func maxSingleRowMaterializedBytes(data *batch.Batch) int64 {
	if data == nil || data.RowCount() == 0 {
		return 0
	}
	if data.RowCount() == 1 {
		size := materializedBatchSize(data)
		if size == math.MaxInt {
			return math.MaxInt64
		}
		return int64(size)
	}
	var maxRow int64
	for row := 0; row < data.RowCount(); row++ {
		var rowBytes int64
		for _, v := range data.Vecs {
			w := v.WindowSize(row, row+1)
			if w > math.MaxInt64-rowBytes {
				return math.MaxInt64
			}
			rowBytes += w
		}
		maxRow = max(maxRow, rowBytes)
	}
	return maxRow
}

// LegacySpillMemoryPeakForSchema bounds the temporary sort/merge buffer and
// encode/upload scratch needed to spill a synchronous (non-pipeline,
// non-workspace) run when WithFullMemoryThresholdRuns allows a run to grow
// beyond bufferBytes. It works both for existing sinkers and for a not-yet-created
// sinker (stagedBytes == 0), and accounts for an indivisible single row larger
// than runLimit.
func LegacySpillMemoryPeakForSchema(
	attrTypes []types.Type,
	sortKeyIdx int,
	stagedBytes int64,
	bufferBytes int64,
	runLimit int64,
	data *batch.Batch,
) int64 {
	if runLimit <= 0 || runLimit <= bufferBytes {
		return 0
	}
	payload := stagedBytes
	if data != nil && data.RowCount() > 0 {
		added := materializedBatchSize(data)
		if added == math.MaxInt {
			return math.MaxInt64
		}
		if int64(added) > runLimit-payload {
			// A run exceeding runLimit spills at runLimit, except an indivisible
			// single row exceeding runLimit is admitted once and spilled whole.
			payload = max(runLimit, maxSingleRowMaterializedBytes(data))
		} else {
			payload += int64(added)
		}
	}
	if payload <= bufferBytes {
		return 0
	}
	columns := int64(len(attrTypes))
	if payload > int64(math.MaxInt)/4 || columns > math.MaxInt64/(objectio.BlockMaxRows*128) {
		return math.MaxInt64
	}
	maxBlockBytes := payload
	allFixed := true
	var fixedRow int64
	for _, typ := range attrTypes {
		if typ.IsVarlen() {
			allFixed = false
			break
		}
		fixedRow += int64(typ.TypeSize())
	}
	if allFixed && fixedRow > 0 {
		maxBlockBytes = min(payload, int64(objectio.BlockMaxRows)*fixedRow)
	}
	var sortMergePeak int64
	if sortKeyIdx >= 0 {
		// trySortInMemoryStaged shuffles one staged batch (<= bufferBytes) at a time;
		// trySpillMergeSortStreaming fills one reusable BlockMaxRows output buffer (<= maxBlockBytes).
		// 2x GrowthAllocation covers old+new backing during power-of-two vector growth.
		bufPayload := max(maxBlockBytes, min(payload, bufferBytes))
		growth := mpool.GrowthAllocation(0, min(bufPayload, int64(mpool.CapLimit)))
		if growth > math.MaxInt64/2 {
			return math.MaxInt64
		}
		sortMergePeak = 2 * growth
	}
	encodedBlock, compressedBlock, _ := ioEncodingBound(maxBlockBytes, columns)
	_, compressedRun, metadataRun := ioEncodingBound(payload, columns)
	parts := []int64{
		sortMergePeak,
		roundedPowerOfTwo(compressedRun),
		encodedBlock,
		roundedPowerOfTwo(compressedBlock),
		metadataRun,
	}
	var total int64
	for _, part := range parts {
		if part < 0 || total > math.MaxInt64-part {
			return math.MaxInt64
		}
		total += part
	}
	return total
}

// LegacySpillMemoryPeak bounds the temporary sort/merge buffer and encode/upload
// scratch needed to spill a synchronous (non-pipeline, non-workspace) run when
// WithFullMemoryThresholdRuns allows a run to grow beyond bufferBytes.
// Passing data != nil predicts the peak if data is appended to this sinker;
// passing nil reports the peak for currently staged data.
func (sinker *Sinker) LegacySpillMemoryPeak(data *batch.Batch) int64 {
	if sinker.workspace != nil || sinker.pipe.enabled || !sinker.config.fullMemoryThresholdRuns {
		return 0
	}
	return LegacySpillMemoryPeakForSchema(
		sinker.schema.attrTypes,
		sinker.schema.sortKeyIdx,
		int64(sinker.staged.inMemorySize),
		sinker.config.bufferBytes,
		int64(sinker.runSizeLimit()),
		data,
	)
}
