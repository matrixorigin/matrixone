// Copyright 2023 Matrix Origin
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

package logtailreplay

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"time"

	goSort "sort"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/sort"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"

	"github.com/tidwall/btree"

	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

const (
	JTCDCLoad tasks.JobType = 300 + iota
)

func objectPrefetchWidth(fs fileservice.FileService, maxRows, maxBytes int) int {
	// Replay joins submitted jobs before returning. A backend that cannot
	// cancel in-flight reads must only load the current block.
	if maxRows > 0 || maxBytes > 0 || !fileservice.SupportsReadCancellation(fs) {
		return 1
	}
	return LoadParallism
}

var (
	_jobPool = sync.Pool{
		New: func() any {
			return new(tasks.Job)
		},
	}
)

func getJob(
	ctx context.Context,
	id string,
	typ tasks.JobType,
	exec tasks.JobExecutor) *tasks.Job {
	job := _jobPool.Get().(*tasks.Job)
	job.Init(ctx, id, typ, exec)
	return job
}

func putJob(job *tasks.Job) {
	job.Reset()
	_jobPool.Put(job)
}

const (
	ChangesHandle_Object uint8 = iota
	ChangesHandle_Row
)

const (
	RowHandle_DataBatchIDX uint8 = iota
	RowHandle_TombstoneBatchIDX
)

const (
	SmallBatchThreshold = objectio.BlockMaxRows
	CoarseMaxRow        = objectio.BlockMaxRows

	LoadParallism = 20
	LogThreshold  = time.Minute
)

type BatchHandle struct {
	rowOffsetCursor int
	mp              *mpool.MPool

	batches     *batch.Batch
	batchLength int
	ctx         context.Context

	baseHandle *baseHandle
	tombstone  bool
}

type replayRowHandle interface {
	init(bool, *mpool.MPool) error
	IsEmpty() bool
	Rows() int
	NextTS() types.TS
	Close()
	Next(**batch.Batch, *mpool.MPool) error
	QuickNext(**batch.Batch, *mpool.MPool) error
}

func batchesShareAppendSchema(dst, src *batch.Batch) bool {
	if dst == nil || src == nil {
		return true
	}
	if len(dst.Vecs) != len(src.Vecs) {
		return false
	}
	for i := range dst.Vecs {
		if dst.Vecs[i] == nil || src.Vecs[i] == nil {
			if dst.Vecs[i] != src.Vecs[i] {
				return false
			}
			continue
		}
		if *dst.Vecs[i].GetType() != *src.Vecs[i].GetType() {
			return false
		}
	}
	return true
}

func NewRowHandle(data *batch.Batch, mp *mpool.MPool, baseHandle *baseHandle, ctx context.Context, tombstone bool) (handle *BatchHandle) {
	handle = &BatchHandle{
		mp:         mp,
		batches:    data,
		ctx:        ctx,
		baseHandle: baseHandle,
		tombstone:  tombstone,
	}
	if data != nil {
		handle.batchLength = data.Vecs[0].Length()
	}
	return
}

func (r *BatchHandle) init(quick bool, mp *mpool.MPool) (err error) {
	if quick || r == nil {
		return
	}
	err = sortBatch(r.batches, len(r.batches.Vecs)-1, mp)
	return
}
func (r *BatchHandle) IsEmpty() bool {
	if r == nil {
		return true
	}
	return r.batchLength == 0
}
func (r *BatchHandle) Rows() int {
	if r == nil {
		return 0
	}
	return r.batchLength
}
func (r *BatchHandle) isEnd() bool {
	return r == nil || r.batches == nil || r.rowOffsetCursor >= r.batchLength
}
func (r *BatchHandle) NextTS() types.TS {
	if r.isEnd() {
		return types.TS{}
	}
	commitTSVec := r.batches.Vecs[len(r.batches.Vecs)-1]
	return vector.GetFixedAtNoTypeCheck[types.TS](commitTSVec, r.rowOffsetCursor)
}
func (r *BatchHandle) Close() {
	if r == nil || r.batches == nil {
		return
	}
	r.batches.Clean(r.mp)
	r.batches = nil
}
func (r *BatchHandle) Next(data **batch.Batch, mp *mpool.MPool) (err error) {
	if r.isEnd() {
		return moerr.GetOkExpectedEOF()
	}
	err = r.next(data, mp, r.rowOffsetCursor, r.rowOffsetCursor+1)
	if err != nil {
		return
	}
	r.rowOffsetCursor++
	return
}

func (r *BatchHandle) QuickNext(data **batch.Batch, mp *mpool.MPool) (err error) {
	if r.isEnd() {
		return moerr.GetOkExpectedEOF()
	}
	err = r.next(data, mp, r.rowOffsetCursor, r.batchLength)
	if err != nil {
		return
	}
	r.rowOffsetCursor = r.batchLength
	return
}

func (r *BatchHandle) next(bat **batch.Batch, mp *mpool.MPool, start, end int) (err error) {
	t0 := time.Now()
	if r.baseHandle.changesHandle.readSpec != nil {
		if err = appendProjectedChangeWindow(bat, r.batches, start, end, mp); err != nil {
			return err
		}
	} else if *bat == nil {
		*bat = batch.NewWithSize(0)
		for _, vec := range r.batches.Vecs {
			newVec, err := vec.CloneWindow(start, end, mp)
			if err != nil {
				return err
			}
			(*bat).Vecs = append((*bat).Vecs, newVec)
		}
	} else {
		if !batchesShareAppendSchema(*bat, r.batches) {
			return moerr.GetOkExpectedEOB()
		}
		for offset := start; offset < end; offset++ {
			for i, vec := range (*bat).Vecs {
				appendFromEntry(r.batches.Vecs[i], vec, offset, mp)
			}
		}
	}
	(*bat).SetRowCount((*bat).Vecs[0].Length())
	r.baseHandle.changesHandle.copyDuration += time.Since(t0)
	return
}

const rangeSpillRecordHeaderSize = int64(8)

type rangeSpillRecord struct {
	offset int64
	size   int64
	rows   int
}

type rangeSpillRun struct {
	firstRecord int
	endRecord   int
}

type rangeSpillFile struct {
	file        *os.File
	records     []rangeSpillRecord
	bytes       int64
	disk        engine.ChangeRangeGrowingSpillReservation
	fileReserve engine.ChangeRangeSpillReservation
}

type legacyColumnSpill struct {
	owner *rangeSpillFile
}

func newLegacyColumnSpill(
	ctx context.Context,
	config engine.ChangeRangeSpillConfig,
) (objectio.ColumnWindowSpill, error) {
	owner, err := newRangeSpillFile(ctx, config)
	if err != nil {
		return nil, err
	}
	return &legacyColumnSpill{owner: owner}, nil
}

func (s *legacyColumnSpill) ReadAt(data []byte, offset int64) (int, error) {
	if s == nil || s.owner == nil || s.owner.file == nil {
		return 0, os.ErrClosed
	}
	return s.owner.file.ReadAt(data, offset)
}

func (s *legacyColumnSpill) Write(data []byte) (int, error) {
	if s == nil || s.owner == nil || s.owner.file == nil {
		return 0, os.ErrClosed
	}
	return s.owner.file.Write(data)
}

func (s *legacyColumnSpill) Grow(size uint64) error {
	if s == nil || s.owner == nil || s.owner.disk == nil {
		return moerr.NewInternalErrorNoCtx("legacy object column spill reservation is missing")
	}
	return s.owner.disk.Grow(size)
}

func (s *legacyColumnSpill) Close() error {
	if s == nil || s.owner == nil {
		return nil
	}
	err := s.owner.Close()
	s.owner = nil
	return err
}

func newRangeSpillFile(ctx context.Context, config engine.ChangeRangeSpillConfig) (*rangeSpillFile, error) {
	if !config.Enabled() {
		return nil, moerr.NewInternalErrorNoCtx("change range spill is unavailable")
	}
	fileReserve, err := config.ReserveFiles(1)
	if err != nil {
		return nil, err
	}
	if fileReserve == nil {
		return nil, moerr.NewInternalErrorNoCtx("change range spill file reservation is nil")
	}
	disk, err := config.ReserveDisk(0)
	if err != nil || disk == nil {
		fileReserve.Release()
		if err != nil {
			return nil, err
		}
		return nil, moerr.NewInternalErrorNoCtx("change range spill disk reservation is nil")
	}
	file, err := config.FileFactory(ctx, "table_changes_range_"+uuid.NewString())
	if err != nil || file == nil {
		fileReserve.Release()
		disk.Release()
		if file != nil {
			_ = file.Close()
		}
		if err != nil {
			return nil, err
		}
		return nil, moerr.NewInternalErrorNoCtx("change range spill file is nil")
	}
	return &rangeSpillFile{file: file, fileReserve: fileReserve, disk: disk}, nil
}

func (f *rangeSpillFile) Append(bat *batch.Batch) error {
	if f == nil || f.file == nil || bat == nil || bat.RowCount() == 0 {
		return moerr.NewInternalErrorNoCtx("invalid change range spill append")
	}
	size, err := bat.MarshalBinarySize()
	if err != nil {
		return err
	}
	recordBytes := uint64(rangeSpillRecordHeaderSize) + uint64(size)
	if f.disk == nil {
		return moerr.NewInternalErrorNoCtx("change range spill disk reservation is missing")
	}
	if err := f.disk.Grow(recordBytes); err != nil {
		return err
	}
	var header [rangeSpillRecordHeaderSize]byte
	binary.LittleEndian.PutUint64(header[:], uint64(size))
	if n, err := f.file.Write(header[:]); err != nil {
		return err
	} else if n != len(header) {
		return io.ErrShortWrite
	}
	if err := bat.MarshalBinaryTo(f.file); err != nil {
		return err
	}
	f.records = append(f.records, rangeSpillRecord{
		offset: f.bytes + rangeSpillRecordHeaderSize,
		size:   int64(size),
		rows:   bat.RowCount(),
	})
	f.bytes += int64(recordBytes)
	return nil
}

func (f *rangeSpillFile) Read(record int, mp *mpool.MPool) (*batch.Batch, error) {
	if f == nil || f.file == nil || record < 0 || record >= len(f.records) {
		return nil, moerr.NewInternalErrorNoCtx("invalid change range spill record")
	}
	metadata := f.records[record]
	maxInt := int64(^uint(0) >> 1)
	if metadata.size < 0 || metadata.size > maxInt {
		return nil, moerr.NewInternalErrorNoCtx("invalid change range spill record size")
	}
	data := make([]byte, int(metadata.size))
	if _, err := f.file.ReadAt(data, metadata.offset); err != nil {
		return nil, err
	}
	bat := batch.NewWithSize(0)
	if err := bat.UnmarshalBinaryWithAnyMp(data, mp); err != nil {
		bat.Clean(mp)
		return nil, err
	}
	if bat.RowCount() != metadata.rows {
		bat.Clean(mp)
		return nil, moerr.NewInternalErrorNoCtx("change range spill row count mismatch")
	}
	return bat, nil
}

func (f *rangeSpillFile) Close() error {
	if f == nil {
		return nil
	}
	var firstErr error
	if f.file != nil {
		firstErr = f.file.Close()
		f.file = nil
	}
	if f.disk != nil {
		f.disk.Release()
		f.disk = nil
	}
	if f.fileReserve != nil {
		f.fileReserve.Release()
		f.fileReserve = nil
	}
	return firstErr
}

type rangeSpillRunReader struct {
	file      *rangeSpillFile
	run       rangeSpillRun
	record    int
	bat       *batch.Batch
	row       int
	mp        *mpool.MPool
	exhausted bool
}

func newRangeSpillRunReader(file *rangeSpillFile, run rangeSpillRun, mp *mpool.MPool) (*rangeSpillRunReader, error) {
	r := &rangeSpillRunReader{file: file, run: run, record: run.firstRecord, mp: mp}
	if err := r.load(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *rangeSpillRunReader) load() error {
	if r.bat != nil {
		r.bat.Clean(r.mp)
		r.bat = nil
	}
	if r.record >= r.run.endRecord {
		r.exhausted = true
		return nil
	}
	bat, err := r.file.Read(r.record, r.mp)
	if err != nil {
		return err
	}
	r.record++
	r.bat = bat
	r.row = 0
	return nil
}

func (r *rangeSpillRunReader) next() error {
	if r.exhausted {
		return nil
	}
	r.row++
	if r.row >= r.bat.RowCount() {
		return r.load()
	}
	return nil
}

func (r *rangeSpillRunReader) ts() types.TS {
	if r == nil || r.exhausted || r.bat == nil {
		return types.TS{}
	}
	return vector.GetFixedAtNoTypeCheck[types.TS](r.bat.Vecs[len(r.bat.Vecs)-1], r.row)
}

func (r *rangeSpillRunReader) close() {
	if r != nil && r.bat != nil {
		r.bat.Clean(r.mp)
		r.bat = nil
	}
}

func appendRangeSpillRow(dst **batch.Batch, src *batch.Batch, row int, mp *mpool.MPool) error {
	if *dst == nil {
		*dst = batch.NewWithSize(len(src.Vecs))
		for idx := range src.Vecs {
			(*dst).Vecs[idx] = vector.NewVec(*src.Vecs[idx].GetType(), mp)
		}
	} else if !batchesShareAppendSchema(*dst, src) {
		return moerr.GetOkExpectedEOB()
	}
	for idx := range src.Vecs {
		if err := (*dst).Vecs[idx].UnionOne(src.Vecs[idx], int64(row), mp); err != nil {
			return err
		}
	}
	(*dst).SetRowCount((*dst).Vecs[0].Length())
	return nil
}

// Replay and object reads can carry different logical type metadata
// (e.g. collation). Preserve each batch's schema. An EOB is signalled
// before any column is appended, so flush and retry the very same row.
func appendMergedSpillRow(dst **batch.Batch, src *batch.Batch, row int, mp *mpool.MPool, flush func() error) error {
	err := appendRangeSpillRow(dst, src, row, mp)
	if !moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	return appendRangeSpillRow(dst, src, row, mp)
}

func mergeRangeSpillRuns(
	ctx context.Context,
	input *rangeSpillFile,
	runs []rangeSpillRun,
	config engine.ChangeRangeSpillConfig,
	mp *mpool.MPool,
	chunkRows, chunkBytes int,
) (*rangeSpillFile, []rangeSpillRun, error) {
	for len(runs) > 1 {
		output, err := newRangeSpillFile(ctx, config)
		if err != nil {
			_ = input.Close()
			return nil, nil, err
		}
		outputRuns := make([]rangeSpillRun, 0, (len(runs)+1)/2)
		for idx := 0; idx < len(runs); idx += 2 {
			firstRecord := len(output.records)
			var right *rangeSpillRun
			if idx+1 < len(runs) {
				right = &runs[idx+1]
			}
			if err = mergeRangeSpillRunPair(ctx, input, runs[idx], right, output, mp, chunkRows, chunkBytes); err != nil {
				_ = output.Close()
				_ = input.Close()
				return nil, nil, err
			}
			outputRuns = append(outputRuns, rangeSpillRun{firstRecord: firstRecord, endRecord: len(output.records)})
		}
		if err = input.Close(); err != nil {
			_ = output.Close()
			return nil, nil, err
		}
		input, runs = output, outputRuns
	}
	return input, runs, nil
}

func mergeRangeSpillRunPair(
	ctx context.Context,
	input *rangeSpillFile,
	leftRun rangeSpillRun,
	rightRun *rangeSpillRun,
	output *rangeSpillFile,
	mp *mpool.MPool,
	chunkRows, chunkBytes int,
) (err error) {
	left, err := newRangeSpillRunReader(input, leftRun, mp)
	if err != nil {
		return err
	}
	defer left.close()
	var right *rangeSpillRunReader
	if rightRun != nil {
		right, err = newRangeSpillRunReader(input, *rightRun, mp)
		if err != nil {
			return err
		}
		defer right.close()
	}
	var out *batch.Batch
	defer func() {
		if out != nil {
			out.Clean(mp)
		}
	}()
	flush := func() error {
		if out == nil || out.RowCount() == 0 {
			return nil
		}
		if err := output.Append(out); err != nil {
			return err
		}
		out.Clean(mp)
		out = nil
		return nil
	}
	for !left.exhausted || (right != nil && !right.exhausted) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		selected := left
		leftTS, rightTS := left.ts(), types.TS{}
		if right != nil {
			rightTS = right.ts()
		}
		if left.exhausted || (right != nil && !right.exhausted && rightTS.LT(&leftTS)) {
			selected = right
		}
		if err := appendMergedSpillRow(&out, selected.bat, selected.row, mp, flush); err != nil {
			return err
		}
		if err := selected.next(); err != nil {
			return err
		}
		if (chunkRows > 0 && out.RowCount() >= chunkRows) ||
			(chunkBytes > 0 && out.Allocated() >= chunkBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

func batchPrimaryKeyIndex(bat *batch.Batch, primarySeqnum int, tombstone bool) int {
	idx := primarySeqnum
	if tombstone {
		idx = 0
	}
	if len(bat.Vecs) > 0 && bat.Vecs[0] != nil && bat.Vecs[0].GetType().Oid == types.T_Rowid {
		idx++
	}
	return idx
}

func encodedPrimaryKeyAt(bat *batch.Batch, pkIdx, row int, packer *types.Packer) []byte {
	return readutil.EncodePrimaryKey(vector.GetAny(bat.Vecs[pkIdx], row, false), packer)
}

func catalogTableIDVector(bat *batch.Batch, idx int) *vector.Vector {
	if idx < 0 || idx >= len(bat.Vecs) {
		return nil
	}
	vec := bat.Vecs[idx]
	if vec == nil || vec.GetType().Oid != types.T_uint64 {
		return nil
	}
	return vec
}

// A zone map can only prune candidate blocks. Match physical relation IDs
// after the storage columns have been normalized for replay.
func filterCatalogReplayBatch(bat *batch.Batch, filter *engine.PKFilter, tombstone bool, mp *mpool.MPool) error {
	if tombstone || filter == nil || filter.CatalogCreation == nil {
		return nil
	}
	ids := catalogTableIDVector(bat, batchPrimaryKeyIndex(bat, catalog.MO_TABLES_REL_ID_IDX, false))
	if ids == nil {
		return moerr.NewInternalErrorNoCtx("missing relation ID in catalog creation replay")
	}
	var discarded bitmap.Bitmap
	if err := discarded.InitWithSize(int64(bat.RowCount()), mp); err != nil {
		return err
	}
	defer discarded.Free()
	for row := range bat.RowCount() {
		if ids.IsNull(uint64(row)) || vector.GetFixedAtNoTypeCheck[uint64](ids, row) != filter.CatalogCreation.TableID {
			discarded.Add(uint64(row))
		}
	}
	if discarded.Count() == 0 {
		return nil
	}
	return bat.ShrinkByMask(&discarded, true, 0, mp)
}

func sortBatchByPrimaryKeyAndTS(bat *batch.Batch, pkIdx int, mp *mpool.MPool) error {
	if bat == nil || bat.RowCount() < 2 {
		return nil
	}
	packer := types.NewPacker()
	keys := readutil.EncodePrimaryKeyVector(bat.Vecs[pkIdx], packer)
	packer.Close()
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[len(bat.Vecs)-1])
	sels := make([]int64, bat.RowCount())
	for row := range sels {
		sels[row] = int64(row)
	}
	goSort.Slice(sels, func(i, j int) bool {
		left, right := int(sels[i]), int(sels[j])
		if cmp := bytes.Compare(keys[left], keys[right]); cmp != 0 {
			return cmp < 0
		}
		return timestamps[left].LT(&timestamps[right])
	})
	for _, vec := range bat.Vecs {
		if err := vec.Permute(sels, mp); err != nil {
			return err
		}
	}
	return nil
}

func rangeSpillRowLessByPrimaryKey(
	left *rangeSpillRunReader,
	leftPKIdx int,
	right *rangeSpillRunReader,
	rightPKIdx int,
	leftPacker, rightPacker *types.Packer,
) bool {
	leftKey := encodedPrimaryKeyAt(left.bat, leftPKIdx, left.row, leftPacker)
	rightKey := encodedPrimaryKeyAt(right.bat, rightPKIdx, right.row, rightPacker)
	if cmp := bytes.Compare(leftKey, rightKey); cmp != 0 {
		return cmp < 0
	}
	leftTS, rightTS := left.ts(), right.ts()
	return leftTS.LT(&rightTS)
}

func mergeRangeSpillRunPairByPrimaryKey(
	ctx context.Context,
	input *rangeSpillFile,
	leftRun rangeSpillRun,
	rightRun *rangeSpillRun,
	output *rangeSpillFile,
	pkIdx int,
	mp *mpool.MPool,
	chunkRows, chunkBytes int,
) (err error) {
	left, err := newRangeSpillRunReader(input, leftRun, mp)
	if err != nil {
		return err
	}
	defer left.close()
	var right *rangeSpillRunReader
	if rightRun != nil {
		right, err = newRangeSpillRunReader(input, *rightRun, mp)
		if err != nil {
			return err
		}
		defer right.close()
	}
	leftPacker, rightPacker := types.NewPacker(), types.NewPacker()
	defer leftPacker.Close()
	defer rightPacker.Close()
	var out *batch.Batch
	defer func() {
		if out != nil {
			out.Clean(mp)
		}
	}()
	flush := func() error {
		if out == nil || out.RowCount() == 0 {
			return nil
		}
		if err := output.Append(out); err != nil {
			return err
		}
		out.Clean(mp)
		out = nil
		return nil
	}
	for !left.exhausted || (right != nil && !right.exhausted) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		selected := left
		if left.exhausted || (right != nil && !right.exhausted &&
			rangeSpillRowLessByPrimaryKey(right, pkIdx, left, pkIdx, rightPacker, leftPacker)) {
			selected = right
		}
		if err := appendMergedSpillRow(&out, selected.bat, selected.row, mp, flush); err != nil {
			return err
		}
		if err := selected.next(); err != nil {
			return err
		}
		if (chunkRows > 0 && out.RowCount() >= chunkRows) ||
			(chunkBytes > 0 && out.Allocated() >= chunkBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

func mergeRangeSpillRunsByPrimaryKey(
	ctx context.Context,
	input *rangeSpillFile,
	runs []rangeSpillRun,
	config engine.ChangeRangeSpillConfig,
	pkIdx int,
	mp *mpool.MPool,
	chunkRows, chunkBytes int,
) (*rangeSpillFile, []rangeSpillRun, error) {
	for len(runs) > 1 {
		output, err := newRangeSpillFile(ctx, config)
		if err != nil {
			_ = input.Close()
			return nil, nil, err
		}
		outputRuns := make([]rangeSpillRun, 0, (len(runs)+1)/2)
		for idx := 0; idx < len(runs); idx += 2 {
			firstRecord := len(output.records)
			var right *rangeSpillRun
			if idx+1 < len(runs) {
				right = &runs[idx+1]
			}
			if err = mergeRangeSpillRunPairByPrimaryKey(
				ctx, input, runs[idx], right, output, pkIdx, mp, chunkRows, chunkBytes,
			); err != nil {
				_ = output.Close()
				_ = input.Close()
				return nil, nil, err
			}
			outputRuns = append(outputRuns, rangeSpillRun{firstRecord: firstRecord, endRecord: len(output.records)})
		}
		if err = input.Close(); err != nil {
			_ = output.Close()
			return nil, nil, err
		}
		input, runs = output, outputRuns
	}
	return input, runs, nil
}

func spillBaseHandleByPrimaryKey(
	ctx context.Context,
	source *baseHandle,
	primarySeqnum int,
	tombstone bool,
	config engine.ChangeRangeSpillConfig,
	mp *mpool.MPool,
	chunkRows, chunkBytes int,
) (file *rangeSpillFile, run *rangeSpillRun, rows int, err error) {
	var runs []rangeSpillRun
	defer func() {
		if err != nil && file != nil {
			_ = file.Close()
			file = nil
		}
	}()
	for {
		var bat *batch.Batch
		nextErr := source.QuickNext(ctx, &bat, mp)
		if bat != nil && bat.RowCount() > 0 {
			pkIdx := batchPrimaryKeyIndex(bat, primarySeqnum, tombstone)
			if err = sortBatchByPrimaryKeyAndTS(bat, pkIdx, mp); err != nil {
				bat.Clean(mp)
				return
			}
			if file == nil {
				if file, err = newRangeSpillFile(ctx, config); err != nil {
					bat.Clean(mp)
					return
				}
			}
			first := len(file.records)
			rows += bat.RowCount()
			if err = file.Append(bat); err != nil {
				bat.Clean(mp)
				return
			}
			runs = append(runs, rangeSpillRun{firstRecord: first, endRecord: len(file.records)})
		}
		if bat != nil {
			bat.Clean(mp)
		}
		if moerr.IsMoErrCode(nextErr, moerr.OkExpectedEOF) {
			break
		}
		if nextErr != nil && !moerr.IsMoErrCode(nextErr, moerr.OkExpectedEOB) {
			err = nextErr
			return
		}
	}
	if file == nil {
		return nil, nil, 0, nil
	}
	pkIdx := batchPrimaryKeyIndexFromSpill(file, primarySeqnum, tombstone, mp)
	if pkIdx < 0 {
		err = moerr.NewInternalErrorNoCtx("cannot resolve change range spill primary key")
		return
	}
	file, _, err = mergeRangeSpillRunsByPrimaryKey(
		ctx, file, runs, config, pkIdx, mp, chunkRows, chunkBytes,
	)
	if err != nil {
		return
	}
	r := rangeSpillRun{endRecord: len(file.records)}
	run = &r
	return
}

func batchPrimaryKeyIndexFromSpill(
	file *rangeSpillFile,
	primarySeqnum int,
	tombstone bool,
	mp *mpool.MPool,
) int {
	if file == nil || len(file.records) == 0 {
		return -1
	}
	bat, err := file.Read(0, mp)
	if err != nil {
		return -1
	}
	defer bat.Clean(mp)
	return batchPrimaryKeyIndex(bat, primarySeqnum, tombstone)
}

type rangeNetEffectRow struct {
	bat        *batch.Batch
	isDelete   bool
	primaryKey []byte
}

func (r *rangeNetEffectRow) clean(mp *mpool.MPool) {
	if r != nil && r.bat != nil {
		r.bat.Clean(mp)
		r.bat = nil
	}
}

func copyRangeNetEffectRow(
	reader *rangeSpillRunReader,
	pkIdx int,
	isDelete bool,
	packer *types.Packer,
	mp *mpool.MPool,
) (*rangeNetEffectRow, error) {
	row := &rangeNetEffectRow{
		isDelete:   isDelete,
		primaryKey: bytes.Clone(encodedPrimaryKeyAt(reader.bat, pkIdx, reader.row, packer)),
	}
	if err := appendRangeSpillRow(&row.bat, reader.bat, reader.row, mp); err != nil {
		row.clean(mp)
		return nil, err
	}
	return row, nil
}

func sameRangeNetEffectKey(left, right []byte) bool {
	return bytes.Equal(left, right)
}

func selectRangeNetEffectRows(
	first, last *rangeNetEffectRow,
	skipDeletes, recovery bool,
) (keepFirst, keepLast bool) {
	if first == nil || last == nil {
		return false, false
	}
	if first == last {
		return true, false
	}
	if first.isDelete {
		if last.isDelete {
			return false, true
		}
		return !skipDeletes, true
	}
	if last.isDelete {
		return false, recovery
	}
	return false, true
}

type rangeNetEffectOutput struct {
	file  *rangeSpillFile
	runs  []rangeSpillRun
	batch *batch.Batch
	rows  int
}

func (o *rangeNetEffectOutput) append(
	ctx context.Context,
	row *rangeNetEffectRow,
	config engine.ChangeRangeSpillConfig,
	mp *mpool.MPool,
	chunkRows, chunkBytes int,
) error {
	if row == nil || row.bat == nil {
		return nil
	}
	if err := appendMergedSpillRow(&o.batch, row.bat, 0, mp, func() error { return o.flush(ctx, config, mp) }); err != nil {
		return err
	}
	o.rows++
	if (chunkRows > 0 && o.batch.RowCount() >= chunkRows) ||
		(chunkBytes > 0 && o.batch.Allocated() >= chunkBytes) {
		return o.flush(ctx, config, mp)
	}
	return nil
}

func (o *rangeNetEffectOutput) flush(
	ctx context.Context,
	config engine.ChangeRangeSpillConfig,
	mp *mpool.MPool,
) error {
	if o.batch == nil || o.batch.RowCount() == 0 {
		return nil
	}
	if err := sortBatch(o.batch, len(o.batch.Vecs)-1, mp); err != nil {
		return err
	}
	if o.file == nil {
		file, err := newRangeSpillFile(ctx, config)
		if err != nil {
			return err
		}
		o.file = file
	}
	first := len(o.file.records)
	if err := o.file.Append(o.batch); err != nil {
		return err
	}
	o.runs = append(o.runs, rangeSpillRun{firstRecord: first, endRecord: len(o.file.records)})
	o.batch.Clean(mp)
	o.batch = nil
	return nil
}

func (o *rangeNetEffectOutput) close(mp *mpool.MPool) {
	if o.batch != nil {
		o.batch.Clean(mp)
		o.batch = nil
	}
	if o.file != nil {
		_ = o.file.Close()
		o.file = nil
	}
}

func prepareRangeNetEffectSpill(
	ctx context.Context,
	dataSource, tombstoneSource *baseHandle,
	primaryIdx int,
	skipDeletes, recovery bool,
	config engine.ChangeRangeSpillConfig,
	mp *mpool.MPool,
	chunkRows, chunkBytes int,
) (replayRowHandle, replayRowHandle, error) {
	dataFile, dataRun, _, err := spillBaseHandleByPrimaryKey(
		ctx, dataSource, primaryIdx, false, config, mp, chunkRows, chunkBytes,
	)
	if err != nil {
		return nil, nil, err
	}
	if dataFile != nil {
		defer func() {
			if dataFile != nil {
				_ = dataFile.Close()
			}
		}()
	}
	tombstoneFile, tombstoneRun, _, err := spillBaseHandleByPrimaryKey(
		ctx, tombstoneSource, primaryIdx, true, config, mp, chunkRows, chunkBytes,
	)
	if err != nil {
		return nil, nil, err
	}
	if tombstoneFile != nil {
		defer func() {
			if tombstoneFile != nil {
				_ = tombstoneFile.Close()
			}
		}()
	}
	var dataReader, tombstoneReader *rangeSpillRunReader
	if dataFile != nil {
		dataReader, err = newRangeSpillRunReader(dataFile, *dataRun, mp)
		if err != nil {
			return nil, nil, err
		}
		defer dataReader.close()
	}
	if tombstoneFile != nil {
		tombstoneReader, err = newRangeSpillRunReader(tombstoneFile, *tombstoneRun, mp)
		if err != nil {
			return nil, nil, err
		}
		defer tombstoneReader.close()
	}
	dataPKIdx, tombstonePKIdx := -1, -1
	if dataReader != nil && !dataReader.exhausted {
		dataPKIdx = batchPrimaryKeyIndex(dataReader.bat, primaryIdx, false)
	}
	if tombstoneReader != nil && !tombstoneReader.exhausted {
		tombstonePKIdx = batchPrimaryKeyIndex(tombstoneReader.bat, primaryIdx, true)
	}
	dataPacker, tombstonePacker := types.NewPacker(), types.NewPacker()
	defer dataPacker.Close()
	defer tombstonePacker.Close()
	dataOutput, tombstoneOutput := &rangeNetEffectOutput{}, &rangeNetEffectOutput{}
	defer dataOutput.close(mp)
	defer tombstoneOutput.close(mp)
	var first, last *rangeNetEffectRow
	defer func() {
		first.clean(mp)
		if last != first {
			last.clean(mp)
		}
	}()
	emitGroup := func() error {
		keepFirst, keepLast := selectRangeNetEffectRows(first, last, skipDeletes, recovery)
		appendSelected := func(row *rangeNetEffectRow) error {
			if row == nil {
				return nil
			}
			if row.isDelete {
				return tombstoneOutput.append(ctx, row, config, mp, chunkRows, chunkBytes)
			}
			return dataOutput.append(ctx, row, config, mp, chunkRows, chunkBytes)
		}
		if keepFirst {
			if err := appendSelected(first); err != nil {
				return err
			}
		}
		if keepLast {
			if err := appendSelected(last); err != nil {
				return err
			}
		}
		first.clean(mp)
		if last != first {
			last.clean(mp)
		}
		first, last = nil, nil
		return nil
	}
	for (dataReader != nil && !dataReader.exhausted) ||
		(tombstoneReader != nil && !tombstoneReader.exhausted) {
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		default:
		}
		selected, pkIdx, isDelete, packer := dataReader, dataPKIdx, false, dataPacker
		if selected == nil || selected.exhausted {
			selected, pkIdx, isDelete, packer = tombstoneReader, tombstonePKIdx, true, tombstonePacker
		} else if tombstoneReader != nil && !tombstoneReader.exhausted {
			dataKey := encodedPrimaryKeyAt(dataReader.bat, dataPKIdx, dataReader.row, dataPacker)
			tombstoneKey := encodedPrimaryKeyAt(tombstoneReader.bat, tombstonePKIdx, tombstoneReader.row, tombstonePacker)
			cmp := bytes.Compare(tombstoneKey, dataKey)
			dataTS, tombstoneTS := dataReader.ts(), tombstoneReader.ts()
			if cmp < 0 || (cmp == 0 && !dataTS.LT(&tombstoneTS)) {
				selected, pkIdx, isDelete, packer = tombstoneReader, tombstonePKIdx, true, tombstonePacker
			}
		}
		row, copyErr := copyRangeNetEffectRow(selected, pkIdx, isDelete, packer, mp)
		if copyErr != nil {
			return nil, nil, copyErr
		}
		if first != nil && !sameRangeNetEffectKey(first.primaryKey, row.primaryKey) {
			if err = emitGroup(); err != nil {
				row.clean(mp)
				return nil, nil, err
			}
		}
		if first == nil {
			first, last = row, row
		} else {
			if last != first {
				last.clean(mp)
			}
			last = row
		}
		if err = selected.next(); err != nil {
			return nil, nil, err
		}
	}
	if first != nil {
		if err = emitGroup(); err != nil {
			return nil, nil, err
		}
	}
	if err = dataOutput.flush(ctx, config, mp); err != nil {
		return nil, nil, err
	}
	if err = tombstoneOutput.flush(ctx, config, mp); err != nil {
		return nil, nil, err
	}
	makeHandle := func(output *rangeNetEffectOutput) (replayRowHandle, error) {
		if output.file == nil {
			return (*BatchHandle)(nil), nil
		}
		merged, _, mergeErr := mergeRangeSpillRuns(
			ctx, output.file, output.runs, config, mp, chunkRows, chunkBytes,
		)
		output.file = nil
		if mergeErr != nil {
			return nil, mergeErr
		}
		return newSpilledBatchHandle(merged, output.rows, chunkRows, chunkBytes, mp)
	}
	dataHandle, err := makeHandle(dataOutput)
	if err != nil {
		return nil, nil, err
	}
	// makeHandle moved the file out of dataOutput. Keep ownership here
	// until both handles can be returned to the caller.
	tombstoneHandle, err := makeHandle(tombstoneOutput)
	if err != nil {
		dataHandle.Close()
		return nil, nil, err
	}
	return dataHandle, tombstoneHandle, nil
}

type spilledBatchHandle struct {
	file     *rangeSpillFile
	reader   *rangeSpillRunReader
	rows     int
	maxRows  int
	maxBytes int
	mp       *mpool.MPool
}

func newSpilledBatchHandle(
	file *rangeSpillFile,
	rows, maxRows, maxBytes int,
	mp *mpool.MPool,
) (*spilledBatchHandle, error) {
	if file == nil || len(file.records) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("empty change range spill")
	}
	reader, err := newRangeSpillRunReader(file, rangeSpillRun{endRecord: len(file.records)}, mp)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if maxRows <= 0 {
		maxRows = int(objectio.BlockMaxRows)
	}
	return &spilledBatchHandle{
		file: file, reader: reader, rows: rows,
		maxRows: maxRows, maxBytes: maxBytes, mp: mp,
	}, nil
}

func (h *spilledBatchHandle) init(bool, *mpool.MPool) error { return nil }
func (h *spilledBatchHandle) IsEmpty() bool                 { return h == nil || h.rows == 0 }
func (h *spilledBatchHandle) Rows() int {
	if h == nil {
		return 0
	}
	return h.rows
}
func (h *spilledBatchHandle) NextTS() types.TS {
	if h == nil || h.reader == nil {
		return types.TS{}
	}
	return h.reader.ts()
}
func (h *spilledBatchHandle) Close() {
	if h == nil {
		return
	}
	if h.reader != nil {
		h.reader.close()
		h.reader = nil
	}
	if h.file != nil {
		_ = h.file.Close()
		h.file = nil
	}
}
func (h *spilledBatchHandle) Next(dst **batch.Batch, mp *mpool.MPool) error {
	if h == nil || h.reader == nil || h.reader.exhausted {
		return moerr.GetOkExpectedEOF()
	}
	if h.outputLimitReached(*dst) {
		return moerr.GetOkExpectedEOB()
	}
	if err := appendRangeSpillRow(dst, h.reader.bat, h.reader.row, mp); err != nil {
		return err
	}
	if err := h.reader.next(); err != nil {
		return err
	}
	if h.outputLimitReached(*dst) {
		return moerr.GetOkExpectedEOB()
	}
	return nil
}
func (h *spilledBatchHandle) QuickNext(dst **batch.Batch, mp *mpool.MPool) error {
	if h == nil || h.reader == nil || h.reader.exhausted {
		return moerr.GetOkExpectedEOF()
	}
	if h.outputLimitReached(*dst) {
		return moerr.GetOkExpectedEOB()
	}
	for !h.reader.exhausted {
		if err := appendRangeSpillRow(dst, h.reader.bat, h.reader.row, mp); err != nil {
			return err
		}
		if err := h.reader.next(); err != nil {
			return err
		}
		if h.outputLimitReached(*dst) {
			return moerr.GetOkExpectedEOB()
		}
	}
	return nil
}

func (h *spilledBatchHandle) outputLimitReached(bat *batch.Batch) bool {
	if h == nil || bat == nil {
		return false
	}
	return (h.maxRows > 0 && bat.RowCount() >= h.maxRows) ||
		(h.maxBytes > 0 && bat.Allocated() >= h.maxBytes)
}

type CNObjectHandle struct {
	isTombstone        bool
	objectOffsetCursor int
	blkOffsetCursor    int
	blockRowOffset     int
	objects            []*objectio.ObjectEntry
	fs                 fileservice.FileService
	mp                 *mpool.MPool
	base               *baseHandle

	cache    []*batch.Batch
	prepared []bool
	layouts  []objectio.SpecialColumnLayout
	blks     []types.Blockid
	TSs      []types.TS
	maxRows  int
	maxBytes int
}

func NewCNObjectHandle(isTombstone bool, objects []*objectio.ObjectEntry, fs fileservice.FileService, baseHandle *baseHandle, mp *mpool.MPool) *CNObjectHandle {
	return &CNObjectHandle{
		base:        baseHandle,
		isTombstone: isTombstone,
		objects:     objects,
		fs:          fs,
		mp:          mp,
		cache:       make([]*batch.Batch, 0),
		blks:        make([]types.Blockid, 0),
		maxRows:     baseHandle.changesHandle.maxInMemoryRows,
		maxBytes:    baseHandle.changesHandle.maxInMemoryBytes,
	}
}
func (h *CNObjectHandle) prefetch(ctx context.Context) error {
	t0 := time.Now()
	defer func() { h.base.changesHandle.readDuration += time.Since(t0) }()
	readCtx, cancel := context.WithCancelCause(ctx)

	jobs := make([]*tasks.Job, 0)
	defer func() {
		cancel(nil)
		releasePrefetchedChangeBlocks(jobs, h.mp)
	}()
	blks := make([]types.Blockid, 0)
	tsStart := len(h.TSs)
	prefetchWidth := objectPrefetchWidth(h.fs, h.maxRows, h.maxBytes)
	bounded := h.maxRows > 0 || h.maxBytes > 0
	for i := 0; i < prefetchWidth && readCtx.Err() == nil; i++ {
		if h.objectOffsetCursor >= len(h.objects) {
			break
		}
		entry := h.objects[h.objectOffsetCursor]
		stats := entry.ObjectStats
		blk := uint16(h.blkOffsetCursor)
		rowOffset := 0
		if bounded {
			rowOffset = h.blockRowOffset
		}
		h.TSs = append(h.TSs, entry.CreateTime)
		blks = append(blks, objectio.NewBlockidWithObjectID(stats.ObjectName().ObjectId(), blk))
		job := prefetchObjects(
			readCtx, cancel, uint32(h.blkOffsetCursor), rowOffset, h.fs, &stats,
			h.base.changesHandle.scheduler, h.maxRows, h.maxBytes,
			h.base.changesHandle.spillConfig, h.mp, h.base.changesHandle, h.isTombstone,
		)
		jobs = append(jobs, job)
		if !bounded {
			h.advanceBlock(stats.BlkCnt())
		}
	}
	var windows [LoadParallism]*persistedBlockWindow
	if err := collectPrefetchWindows(readCtx, cancel, jobs, windows[:len(jobs)], nil, h.mp); err != nil {
		h.TSs = h.TSs[:tsStart]
		return err
	}
	for i, window := range windows[:len(jobs)] {
		if !h.isTombstone {
			window.restoreColumnTypes(h.base.changesHandle.columnTypes)
		}
		h.cache = append(h.cache, window.batch)
		h.prepared = append(h.prepared, false)
		if !h.isTombstone && h.base.changesHandle.readSpec != nil {
			h.layouts = append(h.layouts, window.specialLayout)
		}
		h.blks = append(h.blks, blks[i])
		if bounded {
			h.blockRowOffset += window.rows
			if h.blockRowOffset >= window.totalRows {
				h.blockRowOffset = 0
				h.advanceBlock(h.objects[h.objectOffsetCursor].ObjectStats.BlkCnt())
			}
		}
	}
	return nil
}

func (h *CNObjectHandle) advanceBlock(blockCount uint32) {
	h.blkOffsetCursor++
	if h.blkOffsetCursor >= int(blockCount) {
		h.blkOffsetCursor = 0
		h.objectOffsetCursor++
	}
}
func (h *CNObjectHandle) isEnd() bool {
	return h.objectOffsetCursor >= len(h.objects) && len(h.cache) == 0
}
func (h *CNObjectHandle) IsEmpty() bool {
	return len(h.objects) == 0
}
func (h *CNObjectHandle) Next(ctx context.Context, bat **batch.Batch, mp *mpool.MPool) (err error) {
	if h.isEnd() {
		return moerr.GetOkExpectedEOF()
	}
	if len(h.cache) == 0 {
		err = h.prefetch(ctx)
		if err != nil {
			return
		}
	}
	data := h.cache[0]
	var blk *types.Blockid
	if len(h.blks) > 0 {
		blk = &h.blks[0]
	}
	ts := h.TSs[0]
	discardSource := func() {
		h.cache = h.cache[1:]
		if len(h.layouts) > 0 {
			h.layouts = h.layouts[1:]
		}
		if len(h.prepared) > 0 {
			h.prepared = h.prepared[1:]
		}
		if len(h.blks) > 0 {
			h.blks = h.blks[1:]
		}
		h.TSs = h.TSs[1:]
		data.Clean(h.mp)
	}
	prepared := len(h.prepared) > 0 && h.prepared[0]
	if !prepared {
		t0 := time.Now()
		if h.isTombstone {
			err = updateCNTombstoneBatch(
				data, ts, blk, h.base.changesHandle.retainRowID, h.mp,
			)
		} else if changes := h.base.changesHandle; changes.readSpec != nil {
			layout := h.layouts[0]
			commitTS, allocErr := vector.NewConstFixed(objectio.TSType, ts, data.RowCount(), h.mp)
			if allocErr != nil {
				discardSource()
				return allocErr
			}
			vectors := make([]*vector.Vector, 0, len(changes.logicalSeqnums)+2)
			if changes.retainRowID {
				vectors = append(vectors, data.Vecs[layout.PhysicalAddr])
			}
			vectors = append(vectors, data.Vecs[:len(changes.logicalSeqnums)]...)
			vectors = append(vectors, commitTS)
			for _, pos := range []uint16{layout.CommitTS, layout.Abort} {
				if pos != objectio.InvalidSpecialColumnPosition {
					data.Vecs[pos].Free(h.mp)
				}
			}
			data.Vecs = vectors
		} else {
			err = updateCNDataBatch(
				data, ts, blk, h.base.changesHandle.retainRowID, h.mp,
			)
		}
		if err != nil {
			discardSource()
			return err
		}
		if err = filterCatalogReplayBatch(data, h.base.changesHandle.pkFilter, h.isTombstone, h.mp); err != nil {
			discardSource()
			return err
		}
		if len(h.prepared) == 0 {
			h.prepared = append(h.prepared, true)
		} else {
			h.prepared[0] = true
		}
		h.base.changesHandle.updateDuration += time.Since(t0)
	}
	t0 := time.Now()
	if *bat == nil {
		*bat = batch.NewWithSize(0)
		for _, vec := range data.Vecs {
			newVec := vector.NewVec(*vec.GetType(), mp)
			if err != nil {
				return err
			}
			(*bat).Vecs = append((*bat).Vecs, newVec)
		}
	} else if !batchesShareAppendSchema(*bat, data) {
		return moerr.GetOkExpectedEOB()
	}
	srcLen := data.Vecs[0].Length()
	sels := make([]int64, srcLen)
	for j := 0; j < srcLen; j++ {
		sels[j] = int64(j)
	}
	for i, vec := range (*bat).Vecs {
		src := data.Vecs[i]
		if err = vec.Union(src, sels, mp); err != nil {
			discardSource()
			return err
		}
	}
	(*bat).SetRowCount((*bat).Vecs[0].Length())
	discardSource()
	h.base.changesHandle.copyDuration += time.Since(t0)
	return
}

func (h *CNObjectHandle) QuickNext(ctx context.Context, data **batch.Batch, mp *mpool.MPool) (err error) {
	return h.Next(ctx, data, mp)
}

func (h *CNObjectHandle) Close() {
	if h == nil {
		return
	}
	for _, bat := range h.cache {
		if bat != nil {
			bat.Clean(h.mp)
		}
	}
	h.cache = nil
	h.prepared = nil
	h.layouts = nil
	h.blks = nil
	h.TSs = nil
}

func (h *CNObjectHandle) NextTS() types.TS {
	if h.isEnd() {
		return types.TS{}
	}
	if len(h.cache) == 0 {
		return h.objects[h.objectOffsetCursor].CreateTime
	}
	return h.TSs[0]
}

type AObjectHandle struct {
	isTombstone        bool
	start, end         types.TS
	objectOffsetCursor int
	blkOffsetCursor    int
	rowOffsetCursor    int
	currentBatch       *batch.Batch
	batchLength        int
	objects            []*objectio.ObjectEntry
	quick              bool
	fs                 fileservice.FileService
	mp                 *mpool.MPool
	cache              []*batch.Batch
	specialLayouts     []objectio.SpecialColumnLayout
	seqnums            [][]uint16
	blks               []types.Blockid
	p                  *baseHandle
	coalesceReads      bool

	// blockPlans caches block-level commit-ts overlap decisions for objects.
	// It is only populated when checkpoint-range mode enables block pruning.
	blockPlans     map[string]*aobjBlockPlan
	maxRows        int
	maxBytes       int
	pendingObject  *objectio.ObjectEntry
	pendingBlock   uint16
	blockRowOffset int
}

type aobjBlockPlan struct {
	initialized      bool
	err              error
	evaluable        bool
	shouldReadByBlks []bool
	totalBlocks      int
	evaluableBlocks  int
	overlapBlocks    int
	prunedBlocks     int
	readRanges       []blockReadRange
	lastReadBlock    int
	// nonEvaluableReasons counts why a block cannot be pruned by commit-ts
	// zonemap, for example missing metadata or unsupported tail column type.
	nonEvaluableReasons map[string]int
	// nonEvaluableSamples stores a few representative block-level diagnostics.
	nonEvaluableSamples []string
	// evaluableSamples stores a few representative successful evaluations.
	evaluableSamples []string
}

func NewAObjectHandle(ctx context.Context, p *baseHandle, isTombstone bool, start, end types.TS, objects []*objectio.ObjectEntry, fs fileservice.FileService, mp *mpool.MPool) *AObjectHandle {
	handle := &AObjectHandle{
		isTombstone: isTombstone,
		start:       start,
		end:         end,
		objects:     objects,
		fs:          fs,
		mp:          mp,
		p:           p,
		cache:       make([]*batch.Batch, 0),
		blks:        make([]types.Blockid, 0),
		blockPlans:  make(map[string]*aobjBlockPlan),
		maxRows:     p.changesHandle.maxInMemoryRows,
		maxBytes:    p.changesHandle.maxInMemoryBytes,
		coalesceReads: p.changesHandle.maxInMemoryRows <= 0 && p.changesHandle.maxInMemoryBytes <= 0 &&
			(engine.PKFilterFromContext(ctx) != nil ||
				engine.SnapshotReadPolicyFromContext(ctx) == engine.SnapshotReadPolicyVisibleState),
	}
	return handle
}

// nextPrefetchTarget returns the next object/block pair that should be loaded.
// In checkpoint-range mode, TN-created non-appendable objects can be pruned by
// commit-ts zonemap at block granularity before loading block data.
func (h *AObjectHandle) nextPrefetchTarget(
	ctx context.Context,
	metadata *aobjPlanPrefetch,
) (obj *objectio.ObjectEntry, blk uint16, ok bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, err
		}
		if h.objectOffsetCursor >= len(h.objects) {
			return nil, 0, false, nil
		}
		obj = h.objects[h.objectOffsetCursor]
		if obj == nil || obj.BlkCnt() == 0 {
			h.objectOffsetCursor++
			h.blkOffsetCursor = 0
			continue
		}
		blk = uint16(h.blkOffsetCursor)
		if metadata != nil && blk == 0 && h.needsBlockPlan(obj) {
			if err := h.awaitBlockPlan(ctx, metadata, obj); err != nil {
				return nil, 0, false, err
			}
		}
		h.blkOffsetCursor++
		if h.blkOffsetCursor >= int(obj.BlkCnt()) {
			h.blkOffsetCursor = 0
			h.objectOffsetCursor++
		}
		okToRead, planErr := h.shouldReadBlock(ctx, obj, blk)
		if planErr != nil {
			return nil, 0, false, planErr
		}
		if okToRead {
			return obj, blk, true, nil
		}
	}
}

type aobjPlanRead struct {
	plan *aobjBlockPlan
	done chan struct{}
}

// aobjPlanPrefetch belongs to one payload prefetch call. Its workers only
// write their own plans. The replay cursor publishes completed plans.
type aobjPlanPrefetch struct {
	cancel  context.CancelFunc
	pending map[string]aobjPlanRead
}

func (h *AObjectHandle) awaitBlockPlan(ctx context.Context, prefetch *aobjPlanPrefetch, obj *objectio.ObjectEntry) error {
	key := obj.ObjectShortName().ShortString()
	if _, ok := h.blockPlans[key]; ok {
		return nil
	}
	read, pending := prefetch.pending[key]
	if !pending {
		h.finishBlockPlanPrefetch(prefetch)
		readCtx, cancel := context.WithCancel(ctx)
		prefetch.cancel = cancel
		first := h.objectOffsetCursor
		last := min(first+LoadParallism, len(h.objects))
		prefetch.pending = make(map[string]aobjPlanRead, last-first)
		for _, candidate := range h.objects[first:last] {
			if candidate == nil || candidate.BlkCnt() == 0 || !h.needsBlockPlan(candidate) {
				continue
			}
			candidateKey := candidate.ObjectShortName().ShortString()
			if _, ok := h.blockPlans[candidateKey]; ok {
				continue
			}
			if _, ok := prefetch.pending[candidateKey]; ok {
				continue
			}
			entry := aobjPlanRead{plan: &aobjBlockPlan{}, done: make(chan struct{})}
			prefetch.pending[candidateKey] = entry
			go func() {
				entry.plan.err = h.buildBlockPlan(readCtx, candidate, entry.plan)
				close(entry.done)
			}()
		}
		read = prefetch.pending[key]
	}

	// A later speculative plan may still be loading. Only the current
	// plan is required to choose and dispatch the next payload.
	select {
	case <-read.done:
		h.blockPlans[key] = read.plan
		delete(prefetch.pending, key)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *AObjectHandle) finishBlockPlanPrefetch(prefetch *aobjPlanPrefetch) {
	if prefetch.cancel == nil {
		return
	}
	prefetch.cancel()
	for key, read := range prefetch.pending {
		<-read.done
		// Keep useful read-ahead across payload windows. A speculative
		// failure may be the cancellation above, so retry it when needed.
		if read.plan.err == nil {
			h.blockPlans[key] = read.plan
		}
	}
	*prefetch = aobjPlanPrefetch{}
}

// shouldReadBlock decides whether one block may contain rows in [start, end].
//
// For checkpoint-range recovery of TN-created non-appendable objects, this
// method uses commit-ts zonemap to skip irrelevant blocks. PK column zonemaps
// can also prune persisted data and tombstone blocks. If strict commit-ts mode
// is enabled and its zonemap is unavailable, it returns ErrFileNotFound so the
// caller can fall back to exact visible-state reconstruction.
func (h *AObjectHandle) shouldReadBlock(
	ctx context.Context,
	obj *objectio.ObjectEntry,
	blk uint16,
) (bool, error) {
	if obj == nil {
		return false, nil
	}
	// Appendable objects do not use commit-TS block pruning, but persisted
	// appendable objects in a checkpoint can still be pruned by their PK column.
	if !h.needsBlockPlan(obj) {
		return true, nil
	}
	key := obj.ObjectShortName().ShortString()
	plan, ok := h.blockPlans[key]
	if !ok {
		plan = &aobjBlockPlan{}
		h.blockPlans[key] = plan
	}
	if !plan.initialized {
		plan.err = h.buildBlockPlan(ctx, obj, plan)
	}
	if plan.err != nil {
		return false, plan.err
	}
	if !plan.evaluable {
		if h.pruneByCommitTS(obj) && h.p.changesHandle.strictCommitTSBlockPrune {
			logutil.Warn(
				"ChangesHandle-CommitTSBlockPlan strict fallback",
				zap.String("object", obj.ObjectShortName().ShortString()),
				zap.Bool("tombstone", h.isTombstone),
				zap.String("start", h.start.ToString()),
				zap.String("end", h.end.ToString()),
				zap.Int("total-blocks", plan.totalBlocks),
				zap.Int("evaluable-blocks", plan.evaluableBlocks),
				zap.Int("overlap-blocks", plan.overlapBlocks),
				zap.Int("pruned-blocks", plan.prunedBlocks),
				zap.Float64("prune-rate", calcPruneRate(plan.prunedBlocks, plan.totalBlocks)),
				zap.Any("non-evaluable-reasons", plan.nonEvaluableReasons),
				zap.Strings("non-evaluable-samples", plan.nonEvaluableSamples),
				zap.Strings("evaluable-samples", plan.evaluableSamples),
			)
			return false, moerr.NewFileNotFoundNoCtx(obj.ObjectName().String())
		}
		return true, nil
	}
	if int(blk) >= len(plan.shouldReadByBlks) {
		return false, nil
	}
	return plan.shouldReadByBlks[blk], nil
}

func (h *AObjectHandle) pruneByCommitTS(obj *objectio.ObjectEntry) bool {
	return h.p.changesHandle.enableCommitTSBlockPrune && !obj.GetAppendable() && !obj.GetCNCreated()
}

func (h *AObjectHandle) needsBlockPlan(obj *objectio.ObjectEntry) bool {
	filter := h.p.changesHandle.pkFilter
	return h.pruneByCommitTS(obj) || (filter != nil && (len(filter.Segments) > 0 || filter.CatalogCreation != nil))
}

func (h *AObjectHandle) buildBlockPlan(
	ctx context.Context,
	obj *objectio.ObjectEntry,
	plan *aobjBlockPlan,
) error {
	plan.initialized = true
	plan.evaluable = false
	plan.shouldReadByBlks = make([]bool, int(obj.BlkCnt()))
	plan.totalBlocks = int(obj.BlkCnt())
	plan.evaluableBlocks = 0
	plan.overlapBlocks = 0
	plan.prunedBlocks = 0
	plan.nonEvaluableReasons = make(map[string]int, 4)
	plan.nonEvaluableSamples = make([]string, 0, 5)
	plan.evaluableSamples = make([]string, 0, 5)
	for i := range plan.shouldReadByBlks {
		plan.shouldReadByBlks[i] = true
	}
	metaLoc := obj.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &metaLoc, false, h.fs)
	if err != nil {
		logutil.Warn(
			"ChangesHandle-CommitTSBlockPlan load object meta failed",
			zap.String("object", obj.ObjectShortName().ShortString()),
			zap.String("object-name", obj.ObjectName().String()),
			zap.String("location", metaLoc.String()),
			zap.Error(err),
		)
		return err
	}
	dataMeta := meta.MustGetMeta(objectio.SchemaData)
	evaluableBlockCnt := 0
	overlapBlockCnt := 0
	pkf := h.p.changesHandle.pkFilter
	pkSeqnum := uint16(h.p.changesHandle.primarySeqnum)
	if h.isTombstone {
		pkSeqnum = objectio.TombstoneAttr_PK_SeqNum
	}
	for i := uint16(0); i < uint16(obj.BlkCnt()); i++ {
		blk := dataMeta.GetBlockMeta(uint32(i))
		overlap, evaluable, reason, detail := true, true, "", "commit-ts pruning not required"
		if h.pruneByCommitTS(obj) {
			overlap, evaluable, reason, detail = blockCommitTSOverlapsRange(blk, h.start, h.end)
		}
		if !evaluable {
			plan.nonEvaluableReasons[reason]++
			if len(plan.nonEvaluableSamples) < 5 {
				plan.nonEvaluableSamples = append(
					plan.nonEvaluableSamples,
					fmt.Sprintf("blk=%d reason=%s %s", i, reason, detail),
				)
			}
			if !replayBlockMayMatch(blk, pkf, pkSeqnum) {
				plan.shouldReadByBlks[i] = false
				plan.prunedBlocks++
			}
			continue
		}
		evaluableBlockCnt++
		overlap = overlap && replayBlockMayMatch(blk, pkf, pkSeqnum)
		plan.shouldReadByBlks[i] = overlap
		if overlap {
			overlapBlockCnt++
		} else {
			plan.prunedBlocks++
		}
		if len(plan.evaluableSamples) < 5 {
			plan.evaluableSamples = append(
				plan.evaluableSamples,
				fmt.Sprintf("blk=%d overlap=%t %s", i, overlap, detail),
			)
		}
	}
	// When commit-ts pruning is required, at least one block must expose a
	// usable commit-ts zonemap. Otherwise PK-only plans are evaluable without it.
	plan.evaluable = evaluableBlockCnt > 0
	plan.evaluableBlocks = evaluableBlockCnt
	plan.overlapBlocks = overlapBlockCnt
	if h.coalesceReads && plan.evaluable && plan.totalBlocks-plan.prunedBlocks > 1 {
		plan.readRanges = make([]blockReadRange, obj.BlkCnt())
		for id, read := range plan.shouldReadByBlks {
			if read {
				plan.readRanges[id] = physicalBlockReadRange(dataMeta.GetBlockMeta(uint32(id)), dataMeta.BlockHeader().ColumnCount())
				plan.lastReadBlock = id
			}
		}
	}
	if evaluableBlockCnt == 0 {
		fields := []zap.Field{
			zap.String("object", obj.ObjectShortName().ShortString()),
			zap.Bool("tombstone", h.isTombstone),
			zap.String("start", h.start.ToString()),
			zap.String("end", h.end.ToString()),
			zap.Int("total-blocks", plan.totalBlocks),
			zap.Any("non-evaluable-reasons", plan.nonEvaluableReasons),
			zap.Strings("non-evaluable-samples", plan.nonEvaluableSamples),
		}
		if h.p.changesHandle.debugLabel != "" {
			fields = append(fields, zap.String("debug-label", h.p.changesHandle.debugLabel))
		}
		logutil.Warn("ChangesHandle-CommitTSBlockPlan no evaluable blocks", fields...)
	} else {
		fields := []zap.Field{
			zap.String("object", obj.ObjectShortName().ShortString()),
			zap.Bool("tombstone", h.isTombstone),
			zap.Int("total-blocks", plan.totalBlocks),
			zap.Int("evaluable-blocks", plan.evaluableBlocks),
			zap.Int("overlap-blocks", plan.overlapBlocks),
			zap.Int("pruned-blocks", plan.prunedBlocks),
			zap.Float64("prune-rate", calcPruneRate(plan.prunedBlocks, plan.totalBlocks)),
			zap.Any("non-evaluable-reasons", plan.nonEvaluableReasons),
			zap.Strings("non-evaluable-samples", plan.nonEvaluableSamples),
			zap.Strings("evaluable-samples", plan.evaluableSamples),
		}
		if h.p.changesHandle.debugLabel != "" {
			fields = append(fields, zap.String("debug-label", h.p.changesHandle.debugLabel))
		}
		logutil.Info("ChangesHandle-CommitTSBlockPlan summary", fields...)
	}
	return nil
}

func replayBlockMayMatch(blk objectio.BlockObject, filter *engine.PKFilter, pkSeqnum uint16) bool {
	if filter == nil {
		return true
	}
	if lookup := filter.CatalogCreation; lookup != nil {
		zm := blk.MustGetColumn(catalog.MO_TABLES_REL_ID_IDX).ZoneMap()
		return !zm.IsInited() || zm.GetType() != types.T_uint64 || zm.Contains(lookup.TableID)
	}
	if len(filter.Segments) == 0 {
		return true
	}
	zm := blk.MustGetColumn(pkSeqnum).ZoneMap()
	return !zm.IsInited() || index.AnySegmentOverlaps(zm, filter.Segments)
}

// blockCommitTSOverlapsRange checks whether one block's commit-ts zonemap
// intersects [start, end]. The second return value is false when the block
// does not expose a usable commit-ts zonemap.
func blockCommitTSOverlapsRange(
	blk objectio.BlockObject,
	start, end types.TS,
) (bool, bool, string, string) {
	metaColCnt := blk.GetMetaColumnCount()
	maxSeqnum := blk.GetMaxSeqnum()
	base := fmt.Sprintf("meta_col_cnt=%d max_seqnum=%d", metaColCnt, maxSeqnum)
	if metaColCnt == 0 {
		return false, false, "no_meta_columns", base
	}
	commitPos, ok := objectio.ResolveSpecialColumnLayout(blk).Resolve(objectio.SEQNUM_COMMITTS)
	if !ok {
		return false, false, "tail_column_not_ts", base
	}
	commitCol := blk.ColumnMeta(commitPos)
	base = fmt.Sprintf("%s commit_pos=%d", base, commitPos)
	zm := commitCol.ZoneMap()
	if !zm.IsInited() {
		return false, false, "zonemap_not_inited", base
	}
	if zm.GetType() != types.T_TS {
		return false, false, "zonemap_type_not_ts", fmt.Sprintf("%s zm_type=%s", base, zm.GetType().String())
	}
	minTS := types.DecodeFixed[types.TS](zm.GetMinBuf())
	maxTS := types.DecodeFixed[types.TS](zm.GetMaxBuf())
	detail := fmt.Sprintf(
		"%s zm_type=%s zm_min=%s zm_max=%s range=[%s,%s]",
		base,
		zm.GetType().String(),
		minTS.ToString(),
		maxTS.ToString(),
		start.ToString(),
		end.ToString(),
	)
	if maxTS.LT(&start) || minTS.GT(&end) {
		return false, true, "", detail
	}
	return true, true, "", detail
}

func calcPruneRate(pruned, total int) float64 {
	if total <= 0 {
		return 0
	}
	return float64(pruned) / float64(total)
}

// Overlapping ranges are fetched only when the combined compressed read
// stays within this bound. A large block still uses the original single read.
const maxCoalescedBlockReadBytes = 8 << 20

type blockReadRange struct {
	start, end uint64
}

func physicalBlockReadRange(block objectio.BlockObject, columns uint16) blockReadRange {
	if columns == 0 || columns > block.GetMetaColumnCount() {
		return blockReadRange{}
	}
	first, last := uint64(^uint64(0)), uint64(0)
	for col := range columns {
		loc := block.ColumnMeta(col).Location()
		if loc.Length() == 0 {
			return blockReadRange{}
		}
		first = min(first, uint64(loc.Offset()))
		last = max(last, uint64(loc.Offset())+uint64(loc.Length()))
	}
	if last-first > maxCoalescedBlockReadBytes {
		return blockReadRange{}
	}
	return blockReadRange{start: first, end: last}
}

func (r blockReadRange) coalesce(next blockReadRange) (blockReadRange, bool) {
	if r.end <= r.start || next.end <= next.start {
		return blockReadRange{}, false
	}
	merged := blockReadRange{start: min(r.start, next.start), end: max(r.end, next.end)}
	overlapEnd, overlapStart := min(r.end, next.end), max(r.start, next.start)
	if merged.end-merged.start > maxCoalescedBlockReadBytes || overlapEnd <= overlapStart {
		return blockReadRange{}, false
	}
	smaller := min(r.end-r.start, next.end-next.start)
	return merged, overlapEnd-overlapStart >= (smaller+1)/2
}

type aObjectReadGroup struct {
	object     *objectio.ObjectEntry
	first, end int
	span       blockReadRange
}

func (h *AObjectHandle) prefetch(ctx context.Context) error {
	if !h.coalesceReads || (!h.isTombstone && h.p.changesHandle.readSpec != nil) {
		return h.prefetchWindows(ctx)
	}
	t0 := time.Now()
	defer func() {
		h.p.changesHandle.readDuration += time.Since(t0)
	}()

	readCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	width := objectPrefetchWidth(h.fs, h.maxRows, h.maxBytes)
	var metadata *aobjPlanPrefetch
	changes := h.p.changesHandle
	if width > 1 && changes.enableCommitTSBlockPrune && changes.pkFilter != nil && changes.pkFilter.PrefetchObjectMeta {
		metadata = &aobjPlanPrefetch{}
		defer h.finishBlockPlanPrefetch(metadata)
	}

	var blockIDs [LoadParallism]uint16
	var groups [LoadParallism]aObjectReadGroup
	var jobs [LoadParallism]*tasks.Job
	schedule := func(i int) {
		if readCtx.Err() != nil {
			return
		}
		group := groups[i]
		stats := group.object.ObjectStats
		ids := blockIDs[group.first:group.end]
		job := getJob(readCtx, stats.ObjectName().String(), JTCDCLoad, func(ctx context.Context) (result *tasks.JobResult) {
			// Results are drained in replay order. Cancel at the point of
			// failure so an earlier pending read cannot delay recovery.
			defer func() {
				if result != nil && result.Err != nil {
					cancel(result.Err)
				}
			}()
			loc := stats.BlockLocation(ids[0], objectio.BlockMaxRows)
			if len(ids) == 1 {
				bat, _, layout, err := ioutil.LoadOneBlockWithSpecialLayout(ctx, h.fs, loc, objectio.SchemaData)
				return &tasks.JobResult{Res: []persistedBlockWindow{{batch: bat, specialLayout: layout}}, Err: err}
			}
			batches, layouts, err := ioutil.LoadBlocksWithSpecialLayouts(ctx, h.fs, loc, ids, h.mp)
			if err != nil {
				return &tasks.JobResult{Err: err}
			}
			windows := make([]persistedBlockWindow, len(batches))
			for i, bat := range batches {
				windows[i] = persistedBlockWindow{batch: bat, specialLayout: layouts[i]}
			}
			return &tasks.JobResult{Res: windows}
		})
		if err := h.p.changesHandle.scheduler.Schedule(job); err != nil {
			cancel(err)
			job.DoneWithErr(err)
		}
		jobs[i] = job
	}

	groupCount := 0
	for i := range blockIDs[:width] {
		if readCtx.Err() != nil {
			break
		}
		obj, blk, ok, targetErr := h.nextPrefetchTarget(readCtx, metadata)
		if targetErr != nil {
			cancel(targetErr)
			break
		}
		if !ok {
			break
		}
		blockIDs[i] = blk
		var span blockReadRange
		lastInObject := false
		if plan := h.blockPlans[obj.ObjectShortName().ShortString()]; plan != nil && int(blk) < len(plan.readRanges) {
			span = plan.readRanges[blk]
			lastInObject = int(blk) == plan.lastReadBlock
		}
		if groupCount > 0 && jobs[groupCount-1] == nil {
			last := &groups[groupCount-1]
			if last.object == obj {
				if union, ok := last.span.coalesce(span); ok {
					last.end, last.span = i+1, union
					if lastInObject {
						schedule(groupCount - 1)
					}
					continue
				}
			}
			schedule(groupCount - 1)
		}
		groups[groupCount] = aObjectReadGroup{object: obj, first: i, end: i + 1, span: span}
		// Submit a finished group before looking for blocks in other objects.
		if span.end <= span.start || lastInObject {
			schedule(groupCount)
		}
		groupCount++
	}
	if groupCount > 0 && jobs[groupCount-1] == nil {
		schedule(groupCount - 1)
	}

	cacheStart, blocksStart := len(h.cache), len(h.blks)
	for i, job := range jobs[:groupCount] {
		if job == nil {
			continue
		}
		res := job.GetResult()
		putJob(job)
		if res.Err != nil {
			continue
		}
		windows := res.Res.([]persistedBlockWindow)
		if readCtx.Err() != nil {
			for _, window := range windows {
				window.batch.Clean(h.mp)
			}
			continue
		}
		group := groups[i]
		name := group.object.ObjectName()
		objID := name.ObjectId()
		for j, window := range windows {
			h.cache = append(h.cache, window.batch)
			h.specialLayouts = append(h.specialLayouts, window.specialLayout)
			h.seqnums = append(h.seqnums, nil)
			h.blks = append(h.blks, objectio.NewBlockidWithObjectID(objID, blockIDs[group.first+j]))
		}
	}
	err := context.Cause(readCtx)
	if err != nil {
		for _, bat := range h.cache[cacheStart:] {
			bat.Clean(h.mp)
		}
		clear(h.cache[cacheStart:])
		h.cache = h.cache[:cacheStart]
		h.specialLayouts = h.specialLayouts[:cacheStart]
		h.seqnums = h.seqnums[:cacheStart]
		h.blks = h.blks[:blocksStart]
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			logutil.Info("ChangesHandle-FileNotFound", zap.String("err", err.Error()))
		}
	}
	return err
}

func (h *AObjectHandle) prefetchWindows(ctx context.Context) error {
	t0 := time.Now()
	defer func() { h.p.changesHandle.readDuration += time.Since(t0) }()
	readCtx, cancel := context.WithCancelCause(ctx)

	jobs := make([]*tasks.Job, 0)
	defer func() {
		cancel(nil)
		releasePrefetchedChangeBlocks(jobs, h.mp)
	}()
	blks := make([]types.Blockid, 0)
	prefetchWidth := objectPrefetchWidth(h.fs, h.maxRows, h.maxBytes)
	bounded := h.maxRows > 0 || h.maxBytes > 0
	var planningErr error
	for i := 0; i < prefetchWidth && readCtx.Err() == nil; i++ {
		var obj *objectio.ObjectEntry
		var blk uint16
		if bounded && h.pendingObject != nil {
			obj, blk = h.pendingObject, h.pendingBlock
		} else {
			var ok bool
			// Bounded reads plan only the current block.
			obj, blk, ok, planningErr = h.nextPrefetchTarget(readCtx, nil)
			if planningErr != nil || !ok {
				break
			}
			if bounded {
				h.pendingObject, h.pendingBlock = obj, blk
			}
		}
		stats := obj.ObjectStats
		job := prefetchObjects(
			readCtx, cancel, uint32(blk), h.blockRowOffset, h.fs, &stats,
			h.p.changesHandle.scheduler, h.maxRows, h.maxBytes,
			h.p.changesHandle.spillConfig, h.mp, h.p.changesHandle, h.isTombstone,
		)
		jobs = append(jobs, job)
		blks = append(blks, objectio.NewBlockidWithObjectID(stats.ObjectName().ObjectId(), blk))
	}
	var windows [LoadParallism]*persistedBlockWindow
	if err := collectPrefetchWindows(readCtx, cancel, jobs, windows[:len(jobs)], planningErr, h.mp); err != nil {
		return err
	}
	for i, window := range windows[:len(jobs)] {
		if !h.isTombstone {
			window.restoreColumnTypes(h.p.changesHandle.columnTypes)
		}
		h.cache = append(h.cache, window.batch)
		h.specialLayouts = append(h.specialLayouts, window.specialLayout)
		h.seqnums = append(h.seqnums, window.seqnums)
		h.blks = append(h.blks, blks[i])
		if bounded {
			h.blockRowOffset += window.rows
			if h.blockRowOffset >= window.totalRows {
				h.blockRowOffset = 0
				h.pendingObject = nil
			}
		}
	}
	return nil
}

func (h *AObjectHandle) init(ctx context.Context, quick bool) (err error) {
	h.quick = quick
	err = h.getNextAObject(ctx)
	return
}
func (h *AObjectHandle) IsEmpty() bool {
	return len(h.objects) == 0
}
func (h *AObjectHandle) RowCount() int {
	cnt := 0
	for _, obj := range h.objects {
		cnt += int(obj.ObjectStats.Rows())
	}
	return cnt
}
func (h *AObjectHandle) getNextAObject(ctx context.Context) (err error) {
	for {
		if h.isEnd() {
			return
		}
		if len(h.cache) == 0 {
			err = h.prefetch(ctx)
			if err != nil {
				return
			}
			if len(h.cache) == 0 {
				if h.isEnd() {
					return
				}
				continue
			}
		}
		h.currentBatch = h.cache[0]
		h.cache = h.cache[1:]
		var specialLayout *objectio.SpecialColumnLayout
		if len(h.specialLayouts) > 0 {
			specialLayout = &h.specialLayouts[0]
			h.specialLayouts = h.specialLayouts[1:]
		}
		var seqnums []uint16
		if len(h.seqnums) > 0 {
			seqnums = h.seqnums[0]
			h.seqnums = h.seqnums[1:]
		}
		var blk *types.Blockid
		if len(h.blks) > 0 {
			blk = &h.blks[0]
			h.blks = h.blks[1:]
		}
		t0 := time.Now()
		if h.isTombstone {
			if err = updateTombstoneBatch(h.currentBatch, h.start, h.end, h.p.skipTS, !h.quick, blk, specialLayout, seqnums, h.p.changesHandle.retainRowID, h.mp); err != nil {
				return err
			}
		} else {
			if err = updateDataBatch(h.currentBatch, h.start, h.end, blk, specialLayout, seqnums, h.p.changesHandle.retainRowID, h.mp); err != nil {
				return err
			}
		}
		if err = filterCatalogReplayBatch(h.currentBatch, h.p.changesHandle.pkFilter, h.isTombstone, h.mp); err != nil {
			return err
		}
		h.p.changesHandle.updateDuration += time.Since(t0)
		h.batchLength = h.currentBatch.Vecs[0].Length()
		if h.batchLength > 0 {
			return
		}
		// The window was fully filtered by its timestamp/abort predicates. It is
		// no longer needed and must be released before fetching the next window;
		// otherwise a bounded replay retains every empty window it visits.
		h.currentBatch.Clean(h.mp)
		h.currentBatch = nil
		h.batchLength = 0
		h.rowOffsetCursor = 0
	}
}
func (h *AObjectHandle) isEnd() bool {
	return h.pendingObject == nil && h.objectOffsetCursor >= len(h.objects) && len(h.cache) == 0
}

func (h *AObjectHandle) QuickNext(ctx context.Context, data **batch.Batch, mp *mpool.MPool) (err error) {
	if h.isEnd() && h.rowOffsetCursor >= h.batchLength {
		return moerr.GetOkExpectedEOF()
	}
	err = h.next(ctx, data, mp, h.rowOffsetCursor, h.batchLength)
	if err != nil {
		return
	}
	return
}

func (h *AObjectHandle) Next(ctx context.Context, bat **batch.Batch, mp *mpool.MPool) (err error) {
	if h.isEnd() && h.rowOffsetCursor >= h.batchLength {
		return moerr.GetOkExpectedEOF()
	}
	return h.next(ctx, bat, mp, h.rowOffsetCursor, h.rowOffsetCursor+1)
}
func (h *AObjectHandle) next(ctx context.Context, bat **batch.Batch, mp *mpool.MPool, start, end int) (err error) {
	if h.isEnd() && h.rowOffsetCursor >= h.batchLength {
		return moerr.GetOkExpectedEOF()
	}
	t0 := time.Now()
	if !h.isTombstone && h.p.changesHandle.readSpec != nil {
		if err = appendProjectedChangeWindow(bat, h.currentBatch, start, end, mp); err != nil {
			return err
		}
	} else if *bat == nil {
		*bat = batch.NewWithSize(len(h.currentBatch.Vecs))
		for i, vec := range h.currentBatch.Vecs {
			newVec, err := vec.CloneWindow(start, end, mp)
			if err != nil {
				h.p.changesHandle.copyDuration += time.Since(t0)
				return err
			}
			(*bat).Vecs[i] = newVec
		}
	} else {
		if !batchesShareAppendSchema(*bat, h.currentBatch) {
			return moerr.GetOkExpectedEOB()
		}
		for i, vec := range (*bat).Vecs {
			for rowOffset := start; rowOffset < end; rowOffset++ {
				appendFromEntry(h.currentBatch.Vecs[i], vec, rowOffset, mp)
			}
		}
	}
	(*bat).SetRowCount((*bat).Vecs[0].Length())
	h.p.changesHandle.copyDuration += time.Since(t0)
	h.rowOffsetCursor = end
	if h.rowOffsetCursor >= h.batchLength {
		h.currentBatch.Clean(h.mp)
		h.currentBatch = nil
		h.batchLength = 0
		h.rowOffsetCursor = 0
		if !h.isEnd() {
			err = h.getNextAObject(ctx)
			if err != nil {
				return
			}
		}
	}
	return
}
func (h *AObjectHandle) NextTS() types.TS {
	if h.isEnd() && h.rowOffsetCursor >= h.batchLength {
		return types.TS{}
	}
	commitTSVec := h.currentBatch.Vecs[len(h.currentBatch.Vecs)-1]
	return vector.GetFixedAtNoTypeCheck[types.TS](commitTSVec, h.rowOffsetCursor)
}

func (h *AObjectHandle) Close() {
	if h == nil {
		return
	}
	if h.currentBatch != nil {
		h.currentBatch.Clean(h.mp)
		h.currentBatch = nil
	}
	for _, bat := range h.cache {
		if bat != nil {
			bat.Clean(h.mp)
		}
	}
	h.cache = nil
	h.specialLayouts = nil
	h.seqnums = nil
	h.blks = nil
	h.batchLength = 0
	h.rowOffsetCursor = 0
}

type baseHandle struct {
	aobjHandle     *AObjectHandle
	cnObjectHandle *CNObjectHandle
	inMemoryHandle replayRowHandle

	changesHandle *ChangeHandler

	skipTS map[types.TS]struct{}
}

const (
	NextChangeHandle_AObj = iota
	NextChangeHandle_CNObj
	NextChangeHandle_InMemory

	NextChangeHandle_Tombstone
	NextChangeHandle_Data
)

func NewBaseHandler(state *PartitionState, changesHandle *ChangeHandler, start, end types.TS, mp *mpool.MPool, tombstone bool, fs fileservice.FileService, ctx context.Context) (p *baseHandle, err error) {
	if filter := changesHandle.pkFilter; tombstone && filter != nil && filter.CatalogCreation != nil {
		return NewBaseHandlerWithObjEntries(ctx, changesHandle, start, end, nil, nil, true, mp, fs)
	}
	p = &baseHandle{
		skipTS:        make(map[types.TS]struct{}),
		changesHandle: changesHandle,
	}
	owned := p
	defer func() {
		if err != nil {
			owned.Close()
		}
	}()
	var iter btree.IterG[objectio.ObjectEntry]
	if tombstone {
		iter = state.tombstoneObjectsNameIndex.Iter()
	} else {
		iter = state.dataObjectsNameIndex.Iter()
	}
	defer iter.Release()
	if tombstone {
		dataIter := state.dataObjectsNameIndex.Iter()
		p.fillInSkipTS(dataIter, start, end)
		dataIter.Release()
	}
	rowIter, rowIterKind, pkFilterApplied := p.newReplayRowsIter(state, start, end, tombstone)
	defer rowIter.Close()
	p.inMemoryHandle, err = p.newBatchHandleWithRowIterator(
		ctx, rowIter, rowIterKind, pkFilterApplied, start, end, tombstone, mp,
	)
	if err != nil {
		return nil, err
	}
	aobj, cnObj, tnByCreateTS, tnCreateTSKeys := p.getObjectEntries(iter, start, end, tombstone)
	if p.changesHandle.enableDeleteChainResolve {
		resolvedAObj, resolveErr := p.resolveVisibleObjectsByDeleteChain(
			ctx, start, end, aobj, tnByCreateTS, tnCreateTSKeys, tombstone, "appendable",
		)
		if resolveErr != nil {
			return nil, resolveErr
		}
		resolvedCNObj, resolveErr := p.resolveVisibleObjectsByDeleteChain(
			ctx, start, end, cnObj, tnByCreateTS, tnCreateTSKeys, tombstone, "constant-commit-ts",
		)
		if resolveErr != nil {
			return nil, resolveErr
		}
		aobj, cnObj = classifyResolvedObjects(resolvedAObj, resolvedCNObj)
	}
	p.aobjHandle = NewAObjectHandle(ctx, p, tombstone, start, end, aobj, fs, mp)
	p.cnObjectHandle = NewCNObjectHandle(tombstone, cnObj, fs, p, mp)
	return
}

func (p *baseHandle) newReplayRowsIter(
	state *PartitionState,
	start, end types.TS,
	tombstone bool,
) (RowsIter, string, bool) {
	if p.changesHandle == nil || p.changesHandle.pkFilter == nil || p.changesHandle.pkFilter.ReplaySpec == nil {
		return state.NewRawReplayRowsIter(), "full-row-btree", false
	}

	spec := p.changesHandle.pkFilter.ReplaySpec
	if spec.Op == function.EQUAL && len(spec.Keys) == 1 {
		return state.NewExactPrimaryKeyReplayIter(start, end, spec.Keys[0], tombstone), "primary-key-exact-replay", true
	}

	return state.NewRawReplayRowsIter(), "full-row-btree", false
}

func NewBaseHandlerWithObjEntries(
	ctx context.Context,
	changesHandle *ChangeHandler,
	start, end types.TS,
	aobj, cnObj []*objectio.ObjectEntry,
	tombstone bool,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (p *baseHandle, err error) {
	p = &baseHandle{
		skipTS:        make(map[types.TS]struct{}),
		changesHandle: changesHandle,
	}
	p.aobjHandle = NewAObjectHandle(ctx, p, tombstone, start, end, aobj, fs, mp)
	p.cnObjectHandle = NewCNObjectHandle(tombstone, cnObj, fs, p, mp)
	return
}
func (p *baseHandle) init(ctx context.Context, quick bool, mp *mpool.MPool) (err error) {
	err = p.aobjHandle.init(ctx, quick)
	if err != nil {
		return
	}
	if p.inMemoryHandle != nil {
		err = p.inMemoryHandle.init(quick, mp)
	}
	return
}
func (p *baseHandle) fillInSkipTS(iter btree.IterG[objectio.ObjectEntry], start, end types.TS) {
	for iter.Next() {
		obj := iter.Item()
		if !obj.DeleteTime.IsEmpty() {
			ts := obj.DeleteTime
			if ts.GE(&start) && ts.LE(&end) {
				p.skipTS[obj.DeleteTime] = struct{}{}
			}
		}
	}
}

func (p *baseHandle) fillInSkipTSFromObjects(start, end types.TS, groups ...[]*objectio.ObjectEntry) {
	for _, group := range groups {
		for _, obj := range group {
			if obj == nil || obj.DeleteTime.IsEmpty() {
				continue
			}
			ts := obj.DeleteTime
			if ts.GE(&start) && ts.LE(&end) {
				p.skipTS[ts] = struct{}{}
			}
		}
	}
}
func (p *baseHandle) IsEmpty() bool {
	inMemoryEmpty := p.inMemoryHandle == nil || p.inMemoryHandle.IsEmpty()
	return p.aobjHandle.IsEmpty() && inMemoryEmpty && p.cnObjectHandle.IsEmpty()
}

func (p *baseHandle) IsSmall() bool {
	if !p.cnObjectHandle.IsEmpty() {
		return false
	}
	count := p.aobjHandle.RowCount()
	if p.inMemoryHandle != nil {
		count += p.inMemoryHandle.Rows()
	}
	return count < SmallBatchThreshold
}
func (p *baseHandle) Close() {
	if p == nil {
		return
	}
	if p.inMemoryHandle != nil {
		p.inMemoryHandle.Close()
	}
	p.aobjHandle.Close()
	p.cnObjectHandle.Close()
}
func (p *baseHandle) less(a, b types.TS) bool {
	if a.IsEmpty() {
		return false
	}
	if b.IsEmpty() {
		return true
	}
	return a.LE(&b)
}
func (p *baseHandle) nextTS() (types.TS, int) {
	var inMemoryTS types.TS
	if p.inMemoryHandle != nil {
		inMemoryTS = p.inMemoryHandle.NextTS()
	}
	aobjTS := p.aobjHandle.NextTS()
	cnObjTS := p.cnObjectHandle.NextTS()
	if p.less(inMemoryTS, aobjTS) && p.less(inMemoryTS, cnObjTS) {
		return inMemoryTS, NextChangeHandle_InMemory
	}
	if p.less(aobjTS, cnObjTS) {
		return aobjTS, NextChangeHandle_AObj
	}
	return cnObjTS, NextChangeHandle_CNObj
}
func (p *baseHandle) NextTS() types.TS {
	ts, _ := p.nextTS()
	return ts
}
func (p *baseHandle) Next(ctx context.Context, bat **batch.Batch, mp *mpool.MPool) (err error) {
	_, typ := p.nextTS()
	switch typ {
	case NextChangeHandle_AObj:
		err = p.aobjHandle.Next(ctx, bat, mp)
	case NextChangeHandle_InMemory:
		err = p.inMemoryHandle.Next(bat, mp)
	case NextChangeHandle_CNObj:
		err = p.cnObjectHandle.Next(ctx, bat, mp)
	}
	return
}
func (p *baseHandle) QuickNext(ctx context.Context, bat **batch.Batch, mp *mpool.MPool) (err error) {
	if p.aobjHandle != nil {
		err = p.aobjHandle.QuickNext(ctx, bat, mp)
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
			p.aobjHandle.Close()
			p.aobjHandle = nil
			err = nil
		}
		if err != nil {
			return
		}
	}
	if (*bat) != nil && (*bat).RowCount() > p.changesHandle.coarseMaxRow {
		return
	}
	if p.inMemoryHandle != nil {
		err = p.inMemoryHandle.QuickNext(bat, mp)
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
			p.inMemoryHandle.Close()
			p.inMemoryHandle = nil
			err = nil
		}
		if err != nil {
			return
		}
	}
	if (*bat) != nil && (*bat).RowCount() > p.changesHandle.coarseMaxRow {
		return
	}
	if p.cnObjectHandle != nil {
		err = p.cnObjectHandle.QuickNext(ctx, bat, mp)
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
			p.cnObjectHandle.Close()
			p.cnObjectHandle = nil
			err = nil
		}
		if err != nil {
			return
		}
	}
	if p.aobjHandle == nil && p.inMemoryHandle == nil && p.cnObjectHandle == nil {
		return moerr.GetOkExpectedEOF()
	}
	return nil
}
func (p *baseHandle) newBatchHandleWithRowIterator(
	ctx context.Context,
	iter RowsIter,
	iterKind string,
	pkFilterApplied bool,
	start, end types.TS,
	tombstone bool,
	mp *mpool.MPool,
) (h replayRowHandle, err error) {
	var bat *batch.Batch
	var spillFile *rangeSpillFile
	var spillRuns []rangeSpillRun
	var scanned, tsMatched, emitted int
	defer func() {
		if err != nil {
			if bat != nil {
				bat.Clean(mp)
			}
			if spillFile != nil {
				_ = spillFile.Close()
			}
		}
	}()
	flush := func() error {
		if bat == nil || bat.RowCount() == 0 {
			return nil
		}
		if !p.changesHandle.spillConfig.Enabled() {
			return moerr.NewInvalidInputNoCtx(
				"visible-state change range exceeded its memory limit and spill is unavailable",
			)
		}
		if err := sortBatch(bat, len(bat.Vecs)-1, mp); err != nil {
			return err
		}
		if spillFile == nil {
			spillFile, err = newRangeSpillFile(ctx, p.changesHandle.spillConfig)
			if err != nil {
				return err
			}
		}
		first := len(spillFile.records)
		if err := spillFile.Append(bat); err != nil {
			return err
		}
		spillRuns = append(spillRuns, rangeSpillRun{firstRecord: first, endRecord: len(spillFile.records)})
		bat.Clean(mp)
		bat = nil
		return nil
	}
	chunkRows, chunkBytes := p.changesHandle.rangeSpillChunkLimits()
	var catalogLookup *engine.CatalogCreationLookup
	if filter := p.changesHandle.pkFilter; filter != nil {
		catalogLookup = filter.CatalogCreation
	}
	for iter.Next() {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		scanned++
		entry := iter.Entry()
		if checkTS(start, end, entry.Time) {
			tsMatched++
			if !entry.Deleted && !tombstone {
				if catalogLookup != nil {
					// In-memory inserts start with row ID and commit timestamp.
					ids := catalogTableIDVector(entry.Batch.Batch, 2+catalog.MO_TABLES_REL_ID_IDX)
					if ids == nil {
						return nil, moerr.NewInternalErrorNoCtx("missing relation ID in in-memory catalog changes")
					}
					if ids.IsNull(uint64(entry.Offset)) ||
						vector.GetFixedAtNoTypeCheck[uint64](ids, int(entry.Offset)) != catalogLookup.TableID {
						continue
					}
				}
				changes := p.changesHandle
				if changes.readSpec == nil {
					fillInInsertBatch(&bat, entry, changes.retainRowID, changes.logicalSeqnums, mp)
				} else if err = changes.appendProjectedInsert(&bat, entry, mp); err != nil {
					return nil, err
				}
				bat.SetRowCount(bat.Vecs[0].Length())
				emitted++
			}
			if entry.Deleted && tombstone {
				if p.skipTS != nil {
					_, ok := p.skipTS[entry.Time]
					if ok {
						continue
					}
				}
				fillInDeleteBatch(&bat, entry, p.changesHandle.retainRowID, mp)
				bat.SetRowCount(bat.Vecs[0].Length())
				emitted++
			}
			if bat != nil && ((chunkRows > 0 && bat.RowCount() >= chunkRows) ||
				(chunkBytes > 0 && bat.Allocated() >= chunkBytes)) {
				if err = flush(); err != nil {
					return nil, err
				}
			}
		}
	}
	if p.changesHandle.debugLabel != "" {
		logutil.Info(
			"ChangesHandle-PKFilterRowIterSummary",
			zap.String("debug-label", p.changesHandle.debugLabel),
			zap.Bool("tombstone", tombstone),
			zap.String("iter-kind", iterKind),
			zap.Bool("has-pk-filter", p.changesHandle.pkFilter != nil && len(p.changesHandle.pkFilter.Segments) > 0),
			zap.Bool("pk-filter-applied", pkFilterApplied),
			zap.Int("scanned", scanned),
			zap.Int("ts-matched", tsMatched),
			zap.Int("emitted", emitted),
		)
	}
	if spillFile == nil {
		if bat == nil {
			// Keep a typed nil so baseHandle can use the nil-safe BatchHandle
			// methods through replayRowHandle.
			return (*BatchHandle)(nil), nil
		}
		return NewRowHandle(bat, mp, p, ctx, tombstone), nil
	}
	if err = flush(); err != nil {
		return nil, err
	}
	spillFile, spillRuns, err = mergeRangeSpillRuns(
		ctx, spillFile, spillRuns, p.changesHandle.spillConfig, mp, chunkRows, chunkBytes,
	)
	if err != nil {
		return nil, err
	}
	h, err = newSpilledBatchHandle(spillFile, emitted, chunkRows, chunkBytes, mp)
	if err != nil {
		return nil, err
	}
	spillFile = nil
	return h, nil
}
func (p *baseHandle) getObjectEntries(
	objIter btree.IterG[objectio.ObjectEntry],
	start, end types.TS,
	tombstone bool,
) (
	aobj, cnObj []*objectio.ObjectEntry,
	tnByCreateTS map[types.TS][]*objectio.ObjectEntry,
	tnCreateTSKeys []types.TS,
) {
	aobj = make([]*objectio.ObjectEntry, 0)
	cnObj = make([]*objectio.ObjectEntry, 0)
	tnByCreateTS = make(map[types.TS][]*objectio.ObjectEntry)
	tnKeySet := make(map[types.TS]struct{})
	var pkf *engine.PKFilter
	debugLabel := ""
	if p.changesHandle != nil {
		pkf = p.changesHandle.pkFilter
		debugLabel = p.changesHandle.debugLabel
	}
	var (
		totalAppendable, prunedAppendable int
		totalCNCreated, prunedCNCreated   int
		totalTNStatic                     int
	)
	for objIter.Next() {
		entry := objIter.Item()
		entryCopy := entry
		if entry.GetAppendable() {
			totalAppendable++
			if entry.CreateTime.GT(&end) {
				continue
			}
			if !entry.DeleteTime.IsEmpty() && entry.DeleteTime.LT(&start) {
				continue
			}
			// PK zonemap pruning: skip appendable objects whose sort-key range
			// does not overlap with the requested PK values.
			if !objectMayMatchPK(entry, pkf, tombstone) {
				prunedAppendable++
				continue
			}
			aobj = append(aobj, &entryCopy)
		} else {
			if entry.ObjectStats.GetCNCreated() {
				totalCNCreated++
				if entry.CreateTime.LT(&start) || entry.CreateTime.GT(&end) {
					continue
				}
				if !objectMayMatchPK(entry, pkf, tombstone) {
					prunedCNCreated++
					continue
				}
				cnObj = append(cnObj, &entryCopy)
				continue
			}
			totalTNStatic++
			if entry.CreateTime.GT(&end) {
				continue
			}
			// Keep every TN-produced non-appendable object in the create-time index so
			// delete-chain resolution can rewrite a deleted/missing predecessor to the
			// replacement object created at the predecessor's delete timestamp.
			// A disjoint replacement still proves that the chain is complete; its
			// payload can be pruned only after resolving terminal objects.
			tnByCreateTS[entry.CreateTime] = append(tnByCreateTS[entry.CreateTime], &entryCopy)
			tnKeySet[entry.CreateTime] = struct{}{}
			// After checkpoint + GC + restart, older appendable predecessors may be gone;
			// resolveVisibleObjectsByDeleteChain sweeps for orphaned live TN objects.
		}
	}
	tnCreateTSKeys = make([]types.TS, 0, len(tnKeySet))
	for ts := range tnKeySet {
		tnCreateTSKeys = append(tnCreateTSKeys, ts)
	}
	goSort.Slice(aobj, func(i, j int) bool {
		return aobj[i].CreateTime.LT(&aobj[j].CreateTime)
	})
	goSort.Slice(cnObj, func(i, j int) bool {
		return cnObj[i].CreateTime.LT(&cnObj[j].CreateTime)
	})
	goSort.Slice(tnCreateTSKeys, func(i, j int) bool {
		return tnCreateTSKeys[i].LT(&tnCreateTSKeys[j])
	})
	if debugLabel != "" {
		logutil.Info(
			"ChangesHandle-PKFilterObjectSummary",
			zap.String("debug-label", debugLabel),
			zap.Bool("has-pk-filter", pkf != nil && len(pkf.Segments) > 0),
			zap.Int("appendable-total", totalAppendable),
			zap.Int("appendable-pruned", prunedAppendable),
			zap.Int("cn-created-total", totalCNCreated),
			zap.Int("cn-created-pruned", prunedCNCreated),
			zap.Int("tn-static-total", totalTNStatic),
			zap.String("start", start.ToString()),
			zap.String("end", end.ToString()),
		)
	}
	return
}

// A tombstone object's sort key is the deleted rowid, not the user PK. Likewise,
// a data object's cluster-by key cannot be compared to a user-PK predicate.
// Unknown object zonemaps stay eligible; block pruning can still inspect the
// actual PK column before loading row data.
func objectMayMatchPK(obj objectio.ObjectEntry, filter *engine.PKFilter, tombstone bool) bool {
	if filter == nil {
		return true
	}
	if lookup := filter.CatalogCreation; lookup != nil {
		if tombstone {
			return false
		}
		if !filter.ObjectZMIsPK || len(lookup.DatabasePrefix) == 0 {
			return true
		}
		zm := obj.SortKeyZoneMap()
		return !zm.IsInited() || !zm.IsString() || zm.MaxTruncated() || zm.PrefixEq(lookup.DatabasePrefix)
	}
	if tombstone || !filter.ObjectZMIsPK || len(filter.Segments) == 0 {
		return true
	}
	zm := obj.SortKeyZoneMap()
	return !zm.IsInited() || index.AnySegmentOverlaps(zm, filter.Segments)
}

func (p *baseHandle) resolveVisibleObjectsByDeleteChain(
	ctx context.Context,
	start, end types.TS,
	visible []*objectio.ObjectEntry,
	tnByCreateTS map[types.TS][]*objectio.ObjectEntry,
	tnCreateTSKeys []types.TS,
	isTombstone bool,
	kind string,
) ([]*objectio.ObjectEntry, error) {
	if len(visible) == 0 && len(tnByCreateTS) == 0 {
		return visible, nil
	}
	var pkFilter *engine.PKFilter
	if p.changesHandle != nil {
		pkFilter = p.changesHandle.pkFilter
	}
	resolved := make([]*objectio.ObjectEntry, 0, len(visible))
	queue := make([]*objectio.ObjectEntry, 0, len(visible))
	queue = append(queue, visible...)
	visited := make(map[string]struct{}, len(visible))
	missingCnt := 0
	rewriteHopCnt := 0
	fuzzyHopCnt := 0
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		if current == nil {
			continue
		}
		name := current.ObjectShortName().ShortString()
		if _, ok := visited[name]; ok {
			continue
		}
		visited[name] = struct{}{}
		// For snapshot-state range replay, we only need terminal objects that are
		// still visible at range end. If an object has already been deleted at or
		// before end, keep following its delete-time chain instead of reading this
		// transient intermediate object.
		if !current.DeleteTime.IsEmpty() && current.DeleteTime.LE(&end) {
			next, successorTS, exact := lookupDeleteChainSuccessor(current.DeleteTime, tnByCreateTS, tnCreateTSKeys)
			if len(next) == 0 {
				// A tail flush writes the appendable snapshot even when every row
				// was deleted and the merge produced no replacement. Replay that
				// snapshot with the normal per-row commit TS and abort filters.
				if current.GetAppendable() && current.BlkCnt() > 0 {
					exists, err := p.objectFileExists(ctx, current)
					if err != nil {
						return nil, err
					}
					if exists {
						resolved = append(resolved, current)
						continue
					}
				}
				logutil.Warn(
					"ChangesHandle-DeleteChain no successor for non-visible object at end",
					zap.String("kind", kind),
					zap.Bool("tombstone", isTombstone),
					zap.String("start", start.ToString()),
					zap.String("end", end.ToString()),
					zap.String("current", name),
					zap.String("delete-time", current.DeleteTime.ToString()),
				)
				return nil, moerr.NewFileNotFoundNoCtx(current.ObjectName().String())
			}
			rewriteHopCnt++
			if !exact {
				fuzzyHopCnt++
				logutil.Info(
					"ChangesHandle-DeleteChain matched successor create-time",
					zap.String("kind", kind),
					zap.Bool("tombstone", isTombstone),
					zap.String("current", name),
					zap.String("delete-time", current.DeleteTime.ToString()),
					zap.String("successor-create-time", successorTS.ToString()),
				)
			}
			queue = append(queue, next...)
			continue
		}
		// Resolve deleted intermediates before applying payload pruning. Omitting
		// their metadata would make a disjoint successor look like a missing file.
		if !objectMayMatchPK(*current, pkFilter, isTombstone) {
			continue
		}
		exists, err := p.objectFileExists(ctx, current)
		if err != nil {
			return nil, err
		}
		if exists {
			resolved = append(resolved, current)
			continue
		}
		missingCnt++
		if current.DeleteTime.IsEmpty() {
			logutil.Warn(
				"ChangesHandle-DeleteChain unresolved object without delete-time",
				zap.String("kind", kind),
				zap.Bool("tombstone", isTombstone),
				zap.String("start", start.ToString()),
				zap.String("end", end.ToString()),
				zap.String("missing", name),
			)
			return nil, moerr.NewFileNotFoundNoCtx(current.ObjectName().String())
		}
		next, successorTS, exact := lookupDeleteChainSuccessor(current.DeleteTime, tnByCreateTS, tnCreateTSKeys)
		if len(next) == 0 {
			logutil.Warn(
				"ChangesHandle-DeleteChain no replacement at delete-time",
				zap.String("kind", kind),
				zap.Bool("tombstone", isTombstone),
				zap.String("start", start.ToString()),
				zap.String("end", end.ToString()),
				zap.String("missing", name),
				zap.String("delete-time", current.DeleteTime.ToString()),
			)
			return nil, moerr.NewFileNotFoundNoCtx(current.ObjectName().String())
		}
		rewriteHopCnt++
		if !exact {
			fuzzyHopCnt++
			logutil.Info(
				"ChangesHandle-DeleteChain matched successor create-time",
				zap.String("kind", kind),
				zap.Bool("tombstone", isTombstone),
				zap.String("missing", name),
				zap.String("delete-time", current.DeleteTime.ToString()),
				zap.String("successor-create-time", successorTS.ToString()),
			)
		}
		queue = append(queue, next...)
	}
	// Sweep for orphaned TN objects whose appendable predecessors were GC'd.
	// After checkpoint + GC + restart, no appendable seed remains in the visible
	// set, so these live TN objects are never reached by chain walking above.
	orphanCnt := 0
	for _, objs := range tnByCreateTS {
		for _, obj := range objs {
			name := obj.ObjectShortName().ShortString()
			if _, ok := visited[name]; ok {
				continue
			}
			visited[name] = struct{}{}
			if !obj.DeleteTime.IsEmpty() && obj.DeleteTime.LE(&end) {
				continue
			}
			if !objectMayMatchPK(*obj, pkFilter, isTombstone) {
				continue
			}
			exists, err := p.objectFileExists(ctx, obj)
			if err != nil {
				return nil, err
			}
			if exists {
				resolved = append(resolved, obj)
				orphanCnt++
			}
		}
	}
	goSort.Slice(resolved, func(i, j int) bool {
		return resolved[i].CreateTime.LT(&resolved[j].CreateTime)
	})
	if missingCnt > 0 || orphanCnt > 0 {
		logutil.Info(
			"ChangesHandle-DeleteChain resolved visible objects",
			zap.String("kind", kind),
			zap.Bool("tombstone", isTombstone),
			zap.String("start", start.ToString()),
			zap.String("end", end.ToString()),
			zap.Int("input-visible", len(visible)),
			zap.Int("output-readable", len(resolved)),
			zap.Int("missing", missingCnt),
			zap.Int("orphan-tn", orphanCnt),
			zap.Int("rewrite-hops", rewriteHopCnt),
			zap.Int("fuzzy-hops", fuzzyHopCnt),
		)
	}
	return resolved, nil
}

// lookupDeleteChainSuccessor returns replacement TN non-appendable objects for
// a missing visible object. It first tries exact delete-time -> create-time
// matching, and then falls back to the earliest TN create-time >= delete-time.
func lookupDeleteChainSuccessor(
	deleteTS types.TS,
	tnByCreateTS map[types.TS][]*objectio.ObjectEntry,
	tnCreateTSKeys []types.TS,
) (next []*objectio.ObjectEntry, successorTS types.TS, exact bool) {
	if objs := tnByCreateTS[deleteTS]; len(objs) > 0 {
		return objs, deleteTS, true
	}
	if len(tnCreateTSKeys) == 0 {
		return nil, types.TS{}, false
	}
	idx := goSort.Search(len(tnCreateTSKeys), func(i int) bool {
		return !tnCreateTSKeys[i].LT(&deleteTS)
	})
	if idx >= len(tnCreateTSKeys) {
		return nil, types.TS{}, false
	}
	successorTS = tnCreateTSKeys[idx]
	return tnByCreateTS[successorTS], successorTS, false
}

// classifyResolvedObjects routes resolved objects into:
//   - cnObjs: still CN-created non-appendable objects (constant commit-ts path)
//   - aobjs: appendable objects and TN-created non-appendable objects
//
// TN-created replacements must run through the row-level commit-ts filter path,
// so they must not remain on the CN-object constant commit-ts path.
func classifyResolvedObjects(groups ...[]*objectio.ObjectEntry) (aobjs, cnObjs []*objectio.ObjectEntry) {
	aobjs = make([]*objectio.ObjectEntry, 0)
	cnObjs = make([]*objectio.ObjectEntry, 0)
	seenA := make(map[string]struct{})
	seenCN := make(map[string]struct{})
	for _, group := range groups {
		for _, obj := range group {
			if obj == nil {
				continue
			}
			name := obj.ObjectShortName().ShortString()
			if obj.ObjectStats.GetCNCreated() {
				if _, ok := seenCN[name]; ok {
					continue
				}
				seenCN[name] = struct{}{}
				cnObjs = append(cnObjs, obj)
				continue
			}
			if _, ok := seenA[name]; ok {
				continue
			}
			seenA[name] = struct{}{}
			aobjs = append(aobjs, obj)
		}
	}
	goSort.Slice(aobjs, func(i, j int) bool {
		return aobjs[i].CreateTime.LT(&aobjs[j].CreateTime)
	})
	goSort.Slice(cnObjs, func(i, j int) bool {
		return cnObjs[i].CreateTime.LT(&cnObjs[j].CreateTime)
	})
	return
}

func (p *baseHandle) objectFileExists(ctx context.Context, obj *objectio.ObjectEntry) (bool, error) {
	if obj == nil {
		return false, nil
	}
	// FastLoadObjectMeta may be satisfied by object-meta cache even after file
	// GC. Use StatFile to validate physical existence before replay.
	_, err := p.changesHandle.fs.StatFile(ctx, obj.ObjectName().String())
	if err == nil {
		return true, nil
	}
	if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		return false, nil
	}
	return false, err
}

type changeReadSchemaKey struct{}

type changeReadSchema struct {
	seqnums []uint16
	spec    *objectio.ColumnReadSpec
}

// WithChangeReadSchema binds the same evolved schema to all parts of a split
// change range. The constructor takes its own copy of the logical sequence order.
func WithChangeReadSchema(ctx context.Context, seqnums []uint16, spec *objectio.ColumnReadSpec) context.Context {
	if spec == nil {
		return ctx
	}
	return context.WithValue(ctx, changeReadSchemaKey{}, changeReadSchema{seqnums: seqnums, spec: spec})
}

func (p *ChangeHandler) bindReadSchema(ctx context.Context) {
	layout, ok := ctx.Value(changeReadSchemaKey{}).(changeReadSchema)
	if !ok {
		return
	}
	p.readSpec = layout.spec
	p.logicalSeqnums = slices.Clone(layout.seqnums)
	p.primaryIdx = slices.Index(p.logicalSeqnums, uint16(p.primarySeqnum))
}

type ChangeHandler struct {
	columnTypes map[uint16]types.Type
	// When true, Case 2.2 (insert->delete) keeps the delete instead of dropping
	// the pair: CDC restart from checkpoint, or a caller that opts in through
	// engine.WithCollectChangesKeepTrailingDeletes because its state is seeded
	// from an earlier generation than the requested range start.
	isRecoveryMode      bool
	preserveAllVersions bool
	disableQuick        bool
	tombstoneHandle     *baseHandle
	dataHandle          *baseHandle
	coarseMaxRow        int
	quick               bool
	primarySeqnum       int
	primaryIdx          int
	logicalSeqnums      []uint16
	readSpec            *objectio.ColumnReadSpec
	scheduler           tasks.JobScheduler
	mp                  *mpool.MPool

	readDuration, copyDuration    time.Duration
	updateDuration, totalDuration time.Duration
	dataLength, tombstoneLength   int
	lastPrint                     time.Time

	start, end  types.TS
	fs          fileservice.FileService
	minTS       types.TS
	skipDeletes bool

	// commit-ts block prune is only enabled on the exact-range replay path used
	// by snapshot-read semantics; CDC recovery keeps its existing behavior.
	enableCommitTSBlockPrune bool
	strictCommitTSBlockPrune bool

	// When enabled, visible objects that were already GC-ed can be rewritten
	// through delete-time linked TN non-appendable objects before replay starts.
	enableDeleteChainResolve bool

	// pkFilter, when non-nil, enables PK-based pruning at the object, block,
	// and row level.  Only DATA BRANCH PICK sets this; other callers leave it nil.
	pkFilter *engine.PKFilter

	maxInMemoryRows         int
	maxInMemoryBytes        int
	spillConfig             engine.ChangeRangeSpillConfig
	spillNetEffectData      replayRowHandle
	spillNetEffectTombstone replayRowHandle
	// debugLabel scopes temporary diagnostics to a single CollectChanges call chain.
	debugLabel string

	retainRowID bool

	LogThreshold time.Duration
}

func (p *ChangeHandler) rangeSpillChunkLimits() (rows, bytes int) {
	// Construction can retain one chunk for the other replay side while a
	// merge holds two inputs and one output. Quarters keep that working set
	// within the caller's combined data+tombstone memory budget.
	if p.maxInMemoryRows > 0 {
		rows = max(1, p.maxInMemoryRows/4)
	}
	if p.maxInMemoryBytes > 0 {
		bytes = max(1, p.maxInMemoryBytes/4)
	}
	return
}

type checkpointObjectSelection uint8

const (
	checkpointObjectSelectionRecovery checkpointObjectSelection = iota
	checkpointObjectSelectionRange
)

type checkpointObjectKind uint8

const (
	checkpointObjectKindIgnore checkpointObjectKind = iota
	checkpointObjectKindRowCommitTS
	checkpointObjectKindConstantCommitTS
)

func NewChangesHandlerWithCheckpointEntries(
	ctx context.Context,
	tid uint64,
	sid string,
	checkpoints []*checkpoint.CheckpointEntry,
	start, end types.TS,
	skipDeletes bool,
	maxRow uint32,
	primarySeqnum int,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (changeHandle *ChangeHandler, err error) {
	return newChangesHandlerWithCheckpointEntries(
		ctx,
		tid,
		sid,
		checkpoints,
		start,
		end,
		skipDeletes,
		maxRow,
		primarySeqnum,
		mp,
		fs,
		checkpointObjectSelectionRecovery,
		true,
	)
}

// NewChangesHandlerWithCheckpointRange rebuilds CollectChanges(start, end)
// semantics from checkpoint metadata. It uses the same object eligibility rules
// as the normal partition-state path:
//   - row-commit-ts objects are selected when their object lifetime can still
//     contain rows committed in [start, end]
//   - constant-commit-ts objects are selected by object create ts because that
//     ts is also the commit ts of every row in the object
//
// This keeps snapshot-read recovery aligned with the meaning of the original
// CollectChanges arguments instead of using CDC restart semantics.
func NewChangesHandlerWithCheckpointRange(
	ctx context.Context,
	tid uint64,
	sid string,
	checkpoints []*checkpoint.CheckpointEntry,
	start, end types.TS,
	skipDeletes bool,
	maxRow uint32,
	primarySeqnum int,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (changeHandle *ChangeHandler, err error) {
	return newChangesHandlerWithCheckpointEntries(
		ctx,
		tid,
		sid,
		checkpoints,
		start,
		end,
		skipDeletes,
		maxRow,
		primarySeqnum,
		mp,
		fs,
		checkpointObjectSelectionRange,
		false,
	)
}

// NewChangesHandlerWithCheckpointRangeRecovery rebuilds CollectChanges(start,
// end) from checkpoint metadata using range-aware object selection while
// preserving CDC/checkpoint recovery merge semantics.
func NewChangesHandlerWithCheckpointRangeRecovery(
	ctx context.Context,
	tid uint64,
	sid string,
	checkpoints []*checkpoint.CheckpointEntry,
	start, end types.TS,
	skipDeletes bool,
	maxRow uint32,
	primarySeqnum int,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (changeHandle *ChangeHandler, err error) {
	return newChangesHandlerWithCheckpointEntries(
		ctx,
		tid,
		sid,
		checkpoints,
		start,
		end,
		skipDeletes,
		maxRow,
		primarySeqnum,
		mp,
		fs,
		checkpointObjectSelectionRange,
		true,
	)
}

// NewChangesHandlerWithPartitionStateRange rebuilds CollectChanges(start, end)
// from the partition state visible at the range end snapshot.
//
// Unlike CDC recovery, this path keeps exact range semantics and enables:
//   - delete-time chain rewrite for GC-ed visible objects
//   - commit-ts zonemap block pruning on TN non-appendable objects
//
// It is used by snapshot-read policies that need exact range meaning. Output
// is returned in batches. Callers may opt into bounded in-memory
// materialization with engine.WithChangeRangeLimit and provide spill ownership
// with engine.WithChangeRangeSpill. Existing callers remain unbounded by
// default.
func NewChangesHandlerWithPartitionStateRange(
	ctx context.Context,
	state *PartitionState,
	start, end types.TS,
	skipDeletes bool,
	maxRow uint32,
	primarySeqnum int,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (changeHandle *ChangeHandler, err error) {
	return NewChangesHandlerWithPartitionStateRangeAndPrimaryIdx(
		ctx, state, start, end, skipDeletes, maxRow, primarySeqnum, primarySeqnum, nil, nil, mp, fs, nil,
	)
}

// NewChangesHandlerWithPartitionStateRangeAndPrimaryIdx is the range-aware
// constructor for callers that keep logical column order separate from
// persisted physical seqnums.
func NewChangesHandlerWithPartitionStateRangeAndPrimaryIdx(
	ctx context.Context,
	state *PartitionState,
	start, end types.TS,
	skipDeletes bool,
	maxRow uint32,
	primarySeqnum, primaryIdx int,
	logicalSeqnums []uint16, logicalTypes []types.Type,
	mp *mpool.MPool,
	fs fileservice.FileService,
	readSpec *objectio.ColumnReadSpec,
) (changeHandle *ChangeHandler, err error) {
	rangeLimit := engine.ChangeRangeLimitFromContext(ctx)
	if rangeLimit.MaxInMemoryRows > 0 && rangeLimit.MaxInMemoryBytes <= 0 {
		return nil, moerr.NewInvalidInputNoCtx(
			"change range MaxInMemoryRows requires MaxInMemoryBytes to bound variable-width persisted columns",
		)
	}
	stateStart := state.GetStart()
	spillConfig := engine.ChangeRangeSpillFromContext(ctx)
	if stateStart.GT(&start) {
		logutil.Info("ChangesHandlerWithPartitionStateRange: stateStart > start, proceeding with range-aware scan",
			zap.String("stateStart", stateStart.ToString()),
			zap.String("start", start.ToString()),
			zap.String("end", end.ToString()),
		)
	}
	changeHandle = &ChangeHandler{
		coarseMaxRow:             int(maxRow),
		start:                    start,
		end:                      end,
		fs:                       fs,
		minTS:                    stateStart,
		skipDeletes:              skipDeletes,
		LogThreshold:             LogThreshold,
		primarySeqnum:            primarySeqnum,
		primaryIdx:               primaryIdx,
		logicalSeqnums:           append([]uint16(nil), logicalSeqnums...),
		readSpec:                 readSpec,
		mp:                       mp,
		scheduler:                tasks.NewParallelJobScheduler(LoadParallism),
		enableCommitTSBlockPrune: true,
		strictCommitTSBlockPrune: true,
		enableDeleteChainResolve: true,
		isRecoveryMode:           engine.CollectChangesKeepTrailingDeletesFromContext(ctx),
		pkFilter:                 engine.PKFilterFromContext(ctx),
		maxInMemoryRows:          rangeLimit.MaxInMemoryRows,
		maxInMemoryBytes:         rangeLimit.MaxInMemoryBytes,
		spillConfig:              spillConfig,
		debugLabel:               engine.CollectChangesDebugLabelFromContext(ctx),
		retainRowID:              engine.RetainRowIDFromContext(ctx),
		preserveAllVersions:      engine.CollectChangesPreserveAllVersionsFromContext(ctx),
		disableQuick:             engine.CollectChangesDisableQuickFromContext(ctx),
	}
	if rangeLimit.Enabled() {
		changeHandle.columnTypes = rangeColumnTags(logicalSeqnums, logicalTypes)
	}
	owned := changeHandle
	defer func() {
		if err != nil {
			_ = owned.Close()
		}
	}()
	changeHandle.tombstoneHandle, err = NewBaseHandler(state, changeHandle, start, end, mp, true, fs, ctx)
	if err != nil {
		return nil, err
	}
	changeHandle.dataHandle, err = NewBaseHandler(state, changeHandle, start, end, mp, false, fs, ctx)
	if err != nil {
		return nil, err
	}
	changeHandle.decideMode()
	if err = changeHandle.dataHandle.init(ctx, changeHandle.quick, mp); err != nil {
		return nil, err
	}
	if err = changeHandle.tombstoneHandle.init(ctx, changeHandle.quick, mp); err != nil {
		return nil, err
	}
	changeHandle.tombstoneHandle.fillInSkipTSFromObjects(
		start,
		end,
		changeHandle.dataHandle.aobjHandle.objects,
		changeHandle.dataHandle.cnObjectHandle.objects,
	)
	logRangeReplaySelection(
		start,
		end,
		changeHandle.dataHandle.aobjHandle.objects,
		changeHandle.dataHandle.cnObjectHandle.objects,
		changeHandle.tombstoneHandle.aobjHandle.objects,
		changeHandle.tombstoneHandle.cnObjectHandle.objects,
	)
	if rangeLimit.Enabled() {
		chunkRows, chunkBytes := changeHandle.rangeSpillChunkLimits()
		changeHandle.spillNetEffectData, changeHandle.spillNetEffectTombstone, err =
			prepareRangeNetEffectSpill(
				ctx,
				changeHandle.dataHandle,
				changeHandle.tombstoneHandle,
				primaryIdx,
				skipDeletes,
				changeHandle.isRecoveryMode,
				spillConfig,
				mp,
				chunkRows,
				chunkBytes,
			)
		if err != nil {
			return nil, err
		}
		changeHandle.quick = true
	}
	return changeHandle, nil
}

func newChangesHandlerWithCheckpointEntries(
	ctx context.Context,
	tid uint64,
	sid string,
	checkpoints []*checkpoint.CheckpointEntry,
	start, end types.TS,
	skipDeletes bool,
	maxRow uint32,
	primarySeqnum int,
	mp *mpool.MPool,
	fs fileservice.FileService,
	selection checkpointObjectSelection,
	isRecoveryMode bool,
) (changeHandle *ChangeHandler, err error) {
	changeHandle = &ChangeHandler{
		coarseMaxRow:        int(maxRow),
		start:               start,
		end:                 end,
		fs:                  fs,
		minTS:               start,
		skipDeletes:         skipDeletes,
		LogThreshold:        LogThreshold,
		primarySeqnum:       primarySeqnum,
		primaryIdx:          primarySeqnum,
		mp:                  mp,
		scheduler:           tasks.NewParallelJobScheduler(LoadParallism),
		isRecoveryMode:      isRecoveryMode || engine.CollectChangesKeepTrailingDeletesFromContext(ctx),
		pkFilter:            engine.PKFilterFromContext(ctx),
		debugLabel:          engine.CollectChangesDebugLabelFromContext(ctx),
		retainRowID:         engine.RetainRowIDFromContext(ctx),
		preserveAllVersions: engine.CollectChangesPreserveAllVersionsFromContext(ctx),
		disableQuick:        engine.CollectChangesDisableQuickFromContext(ctx),
	}
	changeHandle.bindReadSchema(ctx)
	defer func() {
		if err == nil {
			return
		}
		if changeHandle != nil {
			_ = changeHandle.Close()
			changeHandle = nil
		}
	}()
	if selection == checkpointObjectSelectionRange {
		changeHandle.enableCommitTSBlockPrune = true
		changeHandle.strictCommitTSBlockPrune = true
	}
	dataAobj, dataCNObj, tombstoneAobj, tombstoneCNObj, err := getObjectsFromCheckpointEntries(
		ctx,
		tid,
		sid,
		start,
		end,
		checkpoints,
		mp,
		fs,
		selection,
	)
	if err != nil {
		return
	}
	changeHandle.dataHandle, err = NewBaseHandlerWithObjEntries(ctx, changeHandle, start, end, dataAobj, dataCNObj, false, mp, fs)
	if err != nil {
		return
	}
	if err = changeHandle.dataHandle.init(ctx, changeHandle.quick, mp); err != nil {
		return
	}
	changeHandle.tombstoneHandle, err = NewBaseHandlerWithObjEntries(ctx, changeHandle, start, end, tombstoneAobj, tombstoneCNObj, true, mp, fs)
	if err != nil {
		return
	}
	if err = changeHandle.tombstoneHandle.init(ctx, changeHandle.quick, mp); err != nil {
		return
	}
	if selection == checkpointObjectSelectionRange {
		changeHandle.tombstoneHandle.fillInSkipTSFromObjects(start, end, dataAobj, dataCNObj)
		logRangeReplaySelection(start, end, dataAobj, dataCNObj, tombstoneAobj, tombstoneCNObj)
	}
	return changeHandle, nil
}

func logRangeReplaySelection(
	start, end types.TS,
	dataAobj, dataCNObj, tombstoneAobj, tombstoneCNObj []*objectio.ObjectEntry,
) {
	sumRows := func(entries []*objectio.ObjectEntry) int {
		total := 0
		for _, entry := range entries {
			if entry == nil {
				continue
			}
			total += int(entry.Rows())
		}
		return total
	}
	logutil.Info(
		"ChangesHandle-RangeReplaySelection",
		zap.String("start", start.ToString()),
		zap.String("end", end.ToString()),
		zap.Int("data-aobj-count", len(dataAobj)),
		zap.Int("data-aobj-rows", sumRows(dataAobj)),
		zap.Int("data-cnobj-count", len(dataCNObj)),
		zap.Int("data-cnobj-rows", sumRows(dataCNObj)),
		zap.Int("tombstone-aobj-count", len(tombstoneAobj)),
		zap.Int("tombstone-aobj-rows", sumRows(tombstoneAobj)),
		zap.Int("tombstone-cnobj-count", len(tombstoneCNObj)),
		zap.Int("tombstone-cnobj-rows", sumRows(tombstoneCNObj)),
	)
}

type checkpointObjectCacheKey struct{}

type checkpointObjectIdentity struct {
	service, filesystem, location string
	tableID                       uint64
	version                       uint32
}

type checkpointObject struct {
	entry       objectio.ObjectEntry
	isTombstone bool
}

// Checkpoint files are immutable. Reuse decoded table entries within a single
// statement, then apply each reader's time range and PK filter independently.
type checkpointObjectCache struct {
	mu      sync.Mutex
	entries map[checkpointObjectIdentity][]checkpointObject
	objects int
}

const (
	maxCachedCheckpointEntries = 64
	maxCachedCheckpointObjects = 4096
)

// WithCheckpointObjectReuse scopes checkpoint object metadata reuse to the
// lifetime of the statement using the returned context.
func WithCheckpointObjectReuse(ctx context.Context) context.Context {
	return context.WithValue(ctx, checkpointObjectCacheKey{}, new(checkpointObjectCache))
}

func (c *checkpointObjectCache) lookup(key checkpointObjectIdentity) ([]checkpointObject, bool, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	objects, ok := c.entries[key]
	if ok || len(c.entries) >= maxCachedCheckpointEntries {
		return objects, ok, 0
	}
	return nil, false, maxCachedCheckpointObjects - c.objects
}

func (c *checkpointObjectCache) store(key checkpointObjectIdentity, objects []checkpointObject) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[key]; ok || len(c.entries) >= maxCachedCheckpointEntries ||
		c.objects+len(objects) > maxCachedCheckpointObjects {
		return
	}
	if c.entries == nil {
		c.entries = make(map[checkpointObjectIdentity][]checkpointObject)
	}
	c.entries[key] = objects
	c.objects += len(objects)
}

func getObjectsFromCheckpointEntries(
	ctx context.Context,
	tid uint64,
	sid string,
	start, end types.TS,
	checkpoint []*checkpoint.CheckpointEntry,
	mp *mpool.MPool,
	fs fileservice.FileService,
	selection checkpointObjectSelection,
) (
	dataAobj, dataCNObj, tombstoneAobj, tombstoneCNObj []*objectio.ObjectEntry,
	err error,
) {
	dataAobjMap := make(map[string]*objectio.ObjectEntry)
	dataCNObjMap := make(map[string]*objectio.ObjectEntry)
	tombstoneAobjMap := make(map[string]*objectio.ObjectEntry)
	tombstoneCNObjMap := make(map[string]*objectio.ObjectEntry)
	pkFilter := engine.PKFilterFromContext(ctx)
	visit := func(obj objectio.ObjectEntry, isTombstone bool) {
		if !objectMayMatchPK(obj, pkFilter, isTombstone) {
			return
		}
		switch classifyCheckpointObject(obj, isTombstone, start, end, selection) {
		case checkpointObjectKindRowCommitTS:
			if isTombstone {
				tombstoneAobjMap[obj.ObjectShortName().ShortString()] = &obj
			} else {
				dataAobjMap[obj.ObjectShortName().ShortString()] = &obj
			}
		case checkpointObjectKindConstantCommitTS:
			if isTombstone {
				tombstoneCNObjMap[obj.ObjectShortName().ShortString()] = &obj
			} else {
				dataCNObjMap[obj.ObjectShortName().ShortString()] = &obj
			}
		}
	}
	cache, _ := ctx.Value(checkpointObjectCacheKey{}).(*checkpointObjectCache)
	type checkpointRead struct {
		reader checkpointEntryReader
		key    checkpointObjectIdentity
		cached []checkpointObject
		budget int
	}
	reads := make([]checkpointRead, len(checkpoint))
	for i, entry := range checkpoint {
		loc, version := entry.GetLocation(), entry.GetVersion()
		read := &reads[i]
		if cache != nil && fs != nil && !loc.IsEmpty() {
			read.key = checkpointObjectIdentity{
				service: sid, filesystem: fs.Name(), location: string(loc),
				tableID: tid, version: version,
			}
			cached, ok, budget := cache.lookup(read.key)
			if ok {
				read.cached = cached
				continue
			}
			read.budget = budget
		}
		read.reader = newCKPReaderWithTableID(version, loc, tid, mp, fs)
		if !loc.IsEmpty() {
			ioutil.Prefetch(sid, fs, loc)
		}
	}
	for _, read := range reads {
		if read.reader == nil {
			continue
		}
		if err = read.reader.ReadMeta(ctx); err != nil {
			return
		}
		read.reader.PrefetchData(sid)
	}

	for _, read := range reads {
		if err = ctx.Err(); err != nil {
			return
		}
		if read.reader == nil {
			for _, obj := range read.cached {
				visit(obj.entry, obj.isTombstone)
			}
			continue
		}
		var objects []checkpointObject
		budget := read.budget
		if err = read.reader.ConsumeCheckpointWithTableID(
			ctx,
			func(_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, isTombstone bool) error {
				if budget > 0 {
					if len(objects) < budget {
						objects = append(objects, checkpointObject{obj, isTombstone})
					} else {
						// Keep streaming the oversized checkpoint without retaining it.
						objects, budget = nil, 0
					}
				}
				visit(obj, isTombstone)
				return nil
			},
		); err != nil {
			return
		}
		if budget > 0 {
			cache.store(read.key, objects)
		}
	}
	sortByCreateTime := selection == checkpointObjectSelectionRange
	dataAobj = checkpointObjectMapToSlice(dataAobjMap, sortByCreateTime)
	dataCNObj = checkpointObjectMapToSlice(dataCNObjMap, sortByCreateTime)
	tombstoneAobj = checkpointObjectMapToSlice(tombstoneAobjMap, sortByCreateTime)
	tombstoneCNObj = checkpointObjectMapToSlice(tombstoneCNObjMap, sortByCreateTime)
	return
}

func classifyCheckpointObject(
	obj objectio.ObjectEntry,
	isTombstone bool,
	start, end types.TS,
	selection checkpointObjectSelection,
) checkpointObjectKind {
	if obj.GetAppendable() && obj.Rows() == 0 && obj.BlkCnt() == 0 {
		return checkpointObjectKindIgnore
	}
	switch selection {
	case checkpointObjectSelectionRange:
		if obj.GetAppendable() {
			if obj.CreateTime.GT(&end) {
				return checkpointObjectKindIgnore
			}
			if !obj.DeleteTime.IsEmpty() && obj.DeleteTime.LT(&start) {
				return checkpointObjectKindIgnore
			}
			return checkpointObjectKindRowCommitTS
		}
		if obj.GetCNCreated() {
			if obj.CreateTime.LT(&start) || obj.CreateTime.GT(&end) {
				return checkpointObjectKindIgnore
			}
			return checkpointObjectKindConstantCommitTS
		}
		if obj.CreateTime.LT(&start) || obj.CreateTime.GT(&end) {
			return checkpointObjectKindIgnore
		}
		// DN-created non-appendable objects may be rewritten by flush/merge, so
		// object create time alone does not describe which rows belong to
		// CollectChanges(start, end). Keep them on the row-commit-ts path and let
		// the batch-level TS filter recover only the rows whose commit TS falls in
		// the requested interval.
		return checkpointObjectKindRowCommitTS
	default:
		if obj.GetAppendable() && obj.CreateTime.GE(&start) {
			return checkpointObjectKindRowCommitTS
		}
		if obj.GetCNCreated() && obj.CreateTime.GE(&start) {
			return checkpointObjectKindConstantCommitTS
		}
		return checkpointObjectKindIgnore
	}
}

func checkpointObjectMapToSlice(entries map[string]*objectio.ObjectEntry, sortByCreateTime bool) []*objectio.ObjectEntry {
	ret := make([]*objectio.ObjectEntry, 0, len(entries))
	for _, obj := range entries {
		ret = append(ret, obj)
	}
	if sortByCreateTime {
		goSort.Slice(ret, func(i, j int) bool {
			return ret[i].CreateTime.LT(&ret[j].CreateTime)
		})
	}
	return ret
}

// NewChangesHandler creates a ChangeHandler that reads changes from the partition state.
//
// Error contract:
//   - Returns ErrStaleRead if state.start > start (logical range not covered).
//   - Returns ErrFileNotFound if a referenced object file has been physically
//     deleted by GC. Callers should treat this as recoverable and fall back
//     to the snapshot read path (reading from checkpoint files).
func NewChangesHandler(
	ctx context.Context,
	state *PartitionState,
	start, end types.TS,
	skipDeletes bool,
	maxRow uint32,
	primarySeqnum int,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (changeHandle *ChangeHandler, err error) {
	if state.start.GT(&start) {
		return nil, moerr.NewErrStaleReadNoCtx(state.start.ToString(), start.ToString())
	}
	changeHandle = &ChangeHandler{
		coarseMaxRow:        int(maxRow),
		start:               start,
		end:                 end,
		fs:                  fs,
		minTS:               state.start,
		skipDeletes:         skipDeletes,
		LogThreshold:        LogThreshold,
		primarySeqnum:       primarySeqnum,
		primaryIdx:          primarySeqnum,
		mp:                  mp,
		scheduler:           tasks.NewParallelJobScheduler(LoadParallism),
		isRecoveryMode:      engine.CollectChangesKeepTrailingDeletesFromContext(ctx),
		pkFilter:            engine.PKFilterFromContext(ctx),
		debugLabel:          engine.CollectChangesDebugLabelFromContext(ctx),
		retainRowID:         engine.RetainRowIDFromContext(ctx),
		preserveAllVersions: engine.CollectChangesPreserveAllVersionsFromContext(ctx),
		disableQuick:        engine.CollectChangesDisableQuickFromContext(ctx),
	}
	changeHandle.bindReadSchema(ctx)
	defer func() {
		if err != nil {
			changeHandle.scheduler.Stop()
			changeHandle = nil
		}
	}()
	changeHandle.tombstoneHandle, err = NewBaseHandler(state, changeHandle, start, end, mp, true, fs, ctx)
	if err != nil {
		return
	}
	changeHandle.dataHandle, err = NewBaseHandler(state, changeHandle, start, end, mp, false, fs, ctx)
	if err != nil {
		changeHandle.tombstoneHandle.Close()
		return
	}
	changeHandle.decideMode()
	err = changeHandle.dataHandle.init(ctx, changeHandle.quick, mp)
	if err != nil {
		changeHandle.dataHandle.Close()
		changeHandle.tombstoneHandle.Close()
		return
	}
	err = changeHandle.tombstoneHandle.init(ctx, changeHandle.quick, mp)
	if err != nil {
		changeHandle.dataHandle.Close()
		changeHandle.tombstoneHandle.Close()
	}
	return
}

func (p *ChangeHandler) Close() error {
	if p == nil {
		return nil
	}
	if p.dataHandle != nil {
		p.dataHandle.Close()
	}
	if p.tombstoneHandle != nil {
		p.tombstoneHandle.Close()
	}
	if p.spillNetEffectData != nil {
		p.spillNetEffectData.Close()
		p.spillNetEffectData = nil
	}
	if p.spillNetEffectTombstone != nil {
		p.spillNetEffectTombstone.Close()
		p.spillNetEffectTombstone = nil
	}
	if p.scheduler != nil {
		p.scheduler.Stop()
	}
	return nil
}
func (p *ChangeHandler) decideMode() {
	if p.disableQuick {
		return
	}
	if p.tombstoneHandle.IsEmpty() {
		p.quick = true
		return
	}
	if p.dataHandle.IsEmpty() {
		p.quick = true
		return
	}
	// todo:
	// if p.dataHandle.IsSmall() && p.tombstoneHandle.IsSmall() {
	// 	p.quick = true
	// }
}
func (p *ChangeHandler) decideNextHandle() int {
	tombstoneTS := p.tombstoneHandle.NextTS()
	dataTS := p.dataHandle.NextTS()
	if dataTS.IsEmpty() {
		return NextChangeHandle_Tombstone
	}
	if !tombstoneTS.IsEmpty() && tombstoneTS.LE(&dataTS) {
		return NextChangeHandle_Tombstone
	}
	return NextChangeHandle_Data
}
func (p *ChangeHandler) quickNext(ctx context.Context, mp *mpool.MPool) (data, tombstone *batch.Batch, err error) {
	if p.spillNetEffectData != nil || p.spillNetEffectTombstone != nil {
		read := func(handle replayRowHandle, dst **batch.Batch) error {
			if handle == nil || handle.IsEmpty() {
				return nil
			}
			nextErr := handle.QuickNext(dst, mp)
			if moerr.IsMoErrCode(nextErr, moerr.OkExpectedEOF) ||
				moerr.IsMoErrCode(nextErr, moerr.OkExpectedEOB) {
				return nil
			}
			return nextErr
		}
		if err = read(p.spillNetEffectData, &data); err != nil {
			return
		}
		if err = read(p.spillNetEffectTombstone, &tombstone); err != nil {
			return
		}
		return
	}
	for {
		dataEnd := false
		tombstoneEnd := false
		err = p.dataHandle.QuickNext(ctx, &data, mp)
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
			dataEnd = true
			err = nil
		} else if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			if err = p.coalesceBatch(data, tombstone, mp); err != nil {
				return
			}
			return
		}
		if err != nil {
			return
		}
		err = p.tombstoneHandle.QuickNext(ctx, &tombstone, mp)
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
			tombstoneEnd = true
			err = nil
		} else if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			if err = p.coalesceBatch(data, tombstone, mp); err != nil {
				return
			}
			return
		}
		if err != nil {
			return
		}
		if err = p.coalesceBatch(data, tombstone, mp); err != nil {
			return
		}
		if tombstoneEnd && dataEnd {
			break
		}
		if dataEnd && tombstone.RowCount() > p.coarseMaxRow {
			break
		}
		if tombstoneEnd && data.RowCount() > p.coarseMaxRow {
			break
		}
	}
	return
}

// coalesceBatch applies net-effect filtering to a pair of batches unless the
// caller explicitly requests all historical versions.
func (p *ChangeHandler) coalesceBatch(data, tombstone *batch.Batch, mp *mpool.MPool) error {
	if p.preserveAllVersions {
		return nil
	}
	return filterBatch(data, tombstone, p.primaryIdx, p.skipDeletes, p.isRecoveryMode, mp)
}

// filterBatch merges operations on the same primary key (pk) from data and tombstone batches.
// For each pk, it keeps only the latest operation based on timestamp order.
//
// The function takes:
// - data: batch containing insert/update operations
// - tombstone: batch containing delete operations
// - primarySeqnum: index of primary key column
//
// It works by:
// 1. Building a map of all operations (both data and tombstone) keyed by pk
// 2. For each pk, sorting operations by timestamp
// 3. Marking older operations for deletion to keep only the latest one
// 4. Shrinking both batches to remove the marked rows
//
// This ensures that for any pk, we only keep the most recent operation,
// whether it's an insert/update from data batch or a delete from tombstone batch.
//
// isRecoveryMode: When true (CDC restart from checkpoint, or a caller that opted in
// through engine.WithCollectChangesKeepTrailingDeletes), Case 2.2 (first insert, last
// delete) keeps the delete to ensure downstream consistency. When false (normal
// operation), Case 2.2 deletes all rows since the net effect is "no change" — sound
// only while the consumer's state matches the table state at the range start.
func filterBatch(data, tombstone *batch.Batch, primarySeqnum int, skipDeletes bool, isRecoveryMode bool, mp *mpool.MPool) (err error) {
	if data == nil || tombstone == nil {
		return
	}

	type rowInfo struct {
		row      int
		ts       types.TS
		isDelete bool
	}

	dataPKIdx := primarySeqnum
	if len(data.Vecs) > 0 && data.Vecs[0] != nil && data.Vecs[0].GetType().Oid == types.T_Rowid {
		dataPKIdx++
	}
	tombstonePKIdx := 0
	if len(tombstone.Vecs) > 0 && tombstone.Vecs[0] != nil && tombstone.Vecs[0].GetType().Oid == types.T_Rowid {
		tombstonePKIdx = 1
	}
	dataPK, tombstonePK := data.Vecs[dataPKIdx], tombstone.Vecs[tombstonePKIdx]
	dataTS := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[len(data.Vecs)-1])
	tombstoneTS := vector.MustFixedColWithTypeCheck[types.TS](tombstone.Vecs[tombstonePKIdx+1])
	dataRows := dataPK.Length()

	// Index rows from both batches in one slice. Each entry links to the
	// previous occurrence of the key. Index zero marks the end of a chain.
	previous := make([]int, 1+dataRows+tombstonePK.Length())
	lastByKey := make(map[any]int)
	indexKeys := func(pk *vector.Vector, offset int) {
		for i := range pk.Length() {
			key := vector.GetAny(pk, i, false)
			if keyBytes, ok := key.([]byte); ok {
				key = string(keyBytes)
			}
			row := offset + i + 1
			previous[row] = lastByKey[key]
			lastByKey[key] = row
		}
	}
	indexKeys(dataPK, 0)
	indexKeys(tombstonePK, dataRows)

	var dataRowsToDelete, tombstoneRowsToDelete bitmap.Bitmap
	dataRowsToDelete.Init(mp)
	defer dataRowsToDelete.Free()
	tombstoneRowsToDelete.Init(mp)
	defer tombstoneRowsToDelete.Free()
	if err = dataRowsToDelete.InitWithSize(int64(dataRows), mp); err != nil {
		return err
	}
	if err = tombstoneRowsToDelete.InitWithSize(int64(tombstonePK.Length()), mp); err != nil {
		return err
	}

	// Deletes precede inserts at the same timestamp.
	less := func(left, right rowInfo) bool {
		if left.ts.EQ(&right.ts) {
			return left.isDelete && !right.isDelete
		}
		return left.ts.LT(&right.ts)
	}
	var rowInfos []rowInfo
	for _, lastRow := range lastByKey {
		if previous[lastRow] == 0 {
			continue
		}
		rowInfos = rowInfos[:0]
		for ref := lastRow; ref != 0; ref = previous[ref] {
			row := ref - 1
			if row < dataRows {
				rowInfos = append(rowInfos, rowInfo{row: row, ts: dataTS[row]})
			} else {
				row -= dataRows
				rowInfos = append(rowInfos, rowInfo{row: row, ts: tombstoneTS[row], isDelete: true})
			}
		}
		// Restore the original input order for changes with equal timestamps.
		slices.Reverse(rowInfos)
		if len(rowInfos) == 2 {
			if less(rowInfos[1], rowInfos[0]) {
				rowInfos[0], rowInfos[1] = rowInfos[1], rowInfos[0]
			}
		} else {
			goSort.Slice(rowInfos, func(i, j int) bool {
				return less(rowInfos[i], rowInfos[j])
			})
		}

		first, last := rowInfos[0], rowInfos[len(rowInfos)-1]
		// Keep the latest change. A delete followed by an insert can also
		// retain the initial delete. A matching insert and delete cancel out
		// during normal replay, while recovery must deliver the final delete.
		removeFrom, removeTo := 0, len(rowInfos)-1
		if first.isDelete && !last.isDelete && !skipDeletes {
			removeFrom++
		}
		if !first.isDelete && last.isDelete && !isRecoveryMode {
			removeTo++
		}
		for _, row := range rowInfos[removeFrom:removeTo] {
			if row.isDelete {
				tombstoneRowsToDelete.Add(uint64(row.row))
			} else {
				dataRowsToDelete.Add(uint64(row.row))
			}
		}
	}

	if !tombstoneRowsToDelete.IsEmpty() {
		if err = tombstone.ShrinkByMask(&tombstoneRowsToDelete, true, 0, mp); err != nil {
			return err
		}
	}
	if !dataRowsToDelete.IsEmpty() {
		err = data.ShrinkByMask(&dataRowsToDelete, true, 0, mp)
	}
	return
}
func (p *ChangeHandler) Next(ctx context.Context, mp *mpool.MPool) (data, tombstone *batch.Batch, hint engine.ChangesHandle_Hint, err error) {
	if time.Since(p.lastPrint) > p.LogThreshold {
		p.lastPrint = time.Now()
		if p.dataLength != 0 || p.tombstoneLength != 0 {
			// use the max compact checkpoint end ts as the gc ts
			gcTS, err := ckputil.GetMaxTSOfCompactCKP(ctx, p.fs)
			if err != nil {
				logutil.Warnf("ChangesHandle-Slow, get GC TS failed: %v", err)
			}
			logutil.Warn(
				"SLOW-LOG-ChangeHandle",
				zap.String("start", p.start.ToString()),
				zap.String("min-ts", p.minTS.ToString()),
				zap.String("gc-ts", gcTS.ToString()),
				zap.Int("data-length", p.dataLength),
				zap.Int("tombstone-length", p.tombstoneLength),
				zap.Duration("read-duration", p.readDuration),
				zap.Duration("copy-duration", p.copyDuration),
				zap.Duration("update-duration", p.updateDuration),
				zap.Duration("total-duration", p.totalDuration),
			)
		}
	}
	defer func() {
		// Callers do not own output batches when Next returns an error. A
		// failed per-column mutation may leave a partially transformed batch.
		if data != nil && (err != nil || data.RowCount() == 0) {
			data.Clean(mp)
			data = nil
		}
		if tombstone != nil && (err != nil || tombstone.RowCount() == 0) {
			tombstone.Clean(mp)
			tombstone = nil
		}
	}()
	hint = engine.ChangesHandle_Tail_done
	t0 := time.Now()
	if p.quick {
		if data, tombstone, err = p.quickNext(ctx, mp); err != nil {
			return
		}
		p.totalDuration += time.Since(t0)
		if data != nil {
			p.dataLength += data.Vecs[0].Length()
		}
		if tombstone != nil {
			p.tombstoneLength += tombstone.Vecs[0].Length()
		}
		return
	}
	for {
		typ := p.decideNextHandle()
		switch typ {
		case NextChangeHandle_Data:
			err = p.dataHandle.Next(ctx, &data, mp)
			if err == nil && data.Vecs[0].Length() >= p.coarseMaxRow*2 {
				if err = p.coalesceBatch(data, tombstone, mp); err != nil {
					return
				}
				if data.Vecs[0].Length() > p.coarseMaxRow {
					p.totalDuration += time.Since(t0)
					if data != nil {
						p.dataLength += data.Vecs[0].Length()
					}
					if tombstone != nil {
						p.tombstoneLength += tombstone.Vecs[0].Length()
					}
					return
				}
			}
		case NextChangeHandle_Tombstone:
			err = p.tombstoneHandle.Next(ctx, &tombstone, mp)
			if err == nil && tombstone.Vecs[0].Length() >= p.coarseMaxRow*2 {
				if err = p.coalesceBatch(data, tombstone, mp); err != nil {
					return
				}
				if tombstone.Vecs[0].Length() > p.coarseMaxRow {
					p.totalDuration += time.Since(t0)
					if data != nil {
						p.dataLength += data.Vecs[0].Length()
					}
					if tombstone != nil {
						p.tombstoneLength += tombstone.Vecs[0].Length()
					}
					return
				}
			}
		}
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			err = nil
			if data != nil || tombstone != nil {
				if err = p.coalesceBatch(data, tombstone, mp); err != nil {
					return
				}
				p.totalDuration += time.Since(t0)
				if data != nil {
					p.dataLength += data.Vecs[0].Length()
				}
				if tombstone != nil {
					p.tombstoneLength += tombstone.Vecs[0].Length()
				}
				return
			}
			continue
		}
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
			err = nil
			if err = p.coalesceBatch(data, tombstone, mp); err != nil {
				return
			}
			p.totalDuration += time.Since(t0)
			if data != nil {
				p.dataLength += data.Vecs[0].Length()
			}
			if tombstone != nil {
				p.tombstoneLength += tombstone.Vecs[0].Length()
			}
			return
		}
		if err != nil {
			p.totalDuration += time.Since(t0)
			if data != nil {
				p.dataLength += data.Vecs[0].Length()
			}
			if tombstone != nil {
				p.tombstoneLength += tombstone.Vecs[0].Length()
			}
			return
		}
	}
}

func applyTSFilterForBatch(bat *batch.Batch, sortIdx int, skipTS map[types.TS]struct{}, start, end types.TS, mp *mpool.MPool) error {
	if bat == nil {
		return nil
	}
	if bat.Vecs[sortIdx].GetType().Oid != types.T_TS {
		panic(fmt.Sprintf("logic error, sort idx %d", sortIdx))
	}
	commitTSs := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[sortIdx])
	var deletes bitmap.Bitmap
	deletes.Init(mp)
	defer deletes.Free()
	if err := deletes.InitWithSize(int64(len(commitTSs)), mp); err != nil {
		return err
	}
	for i, ts := range commitTSs {
		if ts.LT(&start) || ts.GT(&end) {
			deletes.Add(uint64(i))
		} else {
			if skipTS != nil {
				_, ok := skipTS[ts]
				if ok {
					deletes.Add(uint64(i))
				}
			}
		}
	}
	for _, vec := range bat.Vecs {
		if err := vec.ShrinkByMask(&deletes, true, 0, mp); err != nil {
			return err
		}
	}
	return nil
}
func sortBatch(bat *batch.Batch, sortIdx int, mp *mpool.MPool) error {
	if bat == nil {
		return nil
	}
	if bat.Vecs[sortIdx].GetType().Oid != types.T_TS {
		panic(fmt.Sprintf("logic error, sort idx %d", sortIdx))
	}
	sortedIdx := make([]int64, bat.Vecs[0].Length())
	for i := 0; i < len(sortedIdx); i++ {
		sortedIdx[i] = int64(i)
	}
	sort.Sort(false, false, true, sortedIdx, bat.Vecs[sortIdx])
	for i := 0; i < len(bat.Vecs); i++ {
		err := bat.Vecs[i].Permute(sortedIdx, mp)
		if err != nil {
			return err
		}
	}
	return nil
}

func newDataBatchWithBatch(src *batch.Batch, retainRowID bool, logicalSeqnums []uint16, mp *mpool.MPool) (data *batch.Batch) {
	data = batch.NewWithSize(0)
	if retainRowID {
		data.Vecs = append(data.Vecs, vector.NewVec(types.T_Rowid.ToType(), mp))
	}
	if len(logicalSeqnums) > 0 {
		for _, seqnum := range logicalSeqnums {
			idx := 2 + int(seqnum)
			if idx >= len(src.Vecs) || src.Vecs[idx] == nil {
				continue
			}
			data.Vecs = append(data.Vecs, vector.NewVec(*src.Vecs[idx].GetType(), mp))
		}
	} else {
		for _, vec := range src.Vecs {
			if vec.GetType().Oid == types.T_Rowid || vec.GetType().Oid == types.T_TS {
				continue
			}
			data.Vecs = append(data.Vecs, vector.NewVec(*vec.GetType(), mp))
		}
	}
	newVec := vector.NewVec(types.T_TS.ToType(), mp)
	data.Vecs = append(data.Vecs, newVec)
	return
}

func appendFromEntry(src, vec *vector.Vector, offset int, mp *mpool.MPool) {
	if src.IsNull(uint64(offset)) {
		vector.AppendAny(vec, nil, true, mp)
		return
	}
	// AppendAny copies the value, so a view of it is enough
	vector.AppendAny(vec, vector.GetAny(src, offset, false), false, mp)
}

// The output may receive rows from several storage representations. Keep
// the destination mutable even when an entire source window is virtual NULL.
func appendProjectedChangeWindow(dst **batch.Batch, src *batch.Batch, start, end int, mp *mpool.MPool) error {
	if *dst == nil {
		*dst = batch.NewWithSize(len(src.Vecs))
		for i, vec := range src.Vecs {
			(*dst).Vecs[i] = vector.NewVec(*vec.GetType(), mp)
		}
	} else if !batchesShareAppendSchema(*dst, src) {
		return moerr.GetOkExpectedEOB()
	}
	for i, vec := range (*dst).Vecs {
		if err := vec.UnionBatch(src.Vecs[i], int64(start), end-start, nil, mp); err != nil {
			return err
		}
	}
	return nil
}

func (p *ChangeHandler) appendProjectedInsert(bat **batch.Batch, entry *RowEntry, mp *mpool.MPool) error {
	offset := 0
	if p.retainRowID {
		offset = 1
	}
	if *bat == nil {
		*bat = batch.NewWithSize(offset + len(p.logicalSeqnums) + 1)
		if p.retainRowID {
			(*bat).Vecs[0] = vector.NewVec(objectio.RowidType, mp)
		}
		for i, seq := range p.logicalSeqnums {
			typ, err := p.readSpec.ColumnType(seq)
			if err != nil {
				return err
			}
			(*bat).Vecs[offset+i] = vector.NewVec(typ, mp)
		}
		(*bat).Vecs[len((*bat).Vecs)-1] = vector.NewVec(objectio.TSType, mp)
	}
	if p.retainRowID {
		if err := vector.AppendFixed((*bat).Vecs[0], entry.RowID, false, mp); err != nil {
			return err
		}
	}
	for i, seq := range p.logicalSeqnums {
		src, err := entry.Batch.DataColumn(seq, p.readSpec)
		if err != nil {
			return err
		}
		dst := (*bat).Vecs[offset+i]
		if src == nil {
			err = p.readSpec.AppendMissingRows(seq, dst, 1, mp)
		} else if !objectio.HistoricalColumnTypeCompatible(*src.GetType(), *dst.GetType()) {
			return moerr.NewInternalErrorNoCtxf("column sequence %d has a different type in the logtail batch", seq)
		} else {
			err = dst.UnionOne(src, entry.Offset, mp)
		}
		if err != nil {
			return err
		}
	}
	return vector.AppendFixed((*bat).Vecs[len((*bat).Vecs)-1], entry.Time, false, mp)
}

func fillInInsertBatch(bat **batch.Batch, entry *RowEntry, retainRowID bool, logicalSeqnums []uint16, mp *mpool.MPool) {
	if *bat == nil {
		(*bat) = newDataBatchWithBatch(entry.Batch.Batch, retainRowID, logicalSeqnums, mp)
	}
	dstOffset := 0
	if retainRowID {
		if err := vector.AppendFixed((*bat).Vecs[0], entry.RowID, false, mp); err != nil {
			panic(err)
		}
		dstOffset = 1
	}
	if len(logicalSeqnums) > 0 {
		dstCol := dstOffset
		for _, seqnum := range logicalSeqnums {
			idx := 2 + int(seqnum)
			if idx >= len(entry.Batch.Vecs) || entry.Batch.Vecs[idx] == nil {
				continue
			}
			appendFromEntry(entry.Batch.Vecs[idx], (*bat).Vecs[dstCol], int(entry.Offset), mp)
			dstCol++
		}
	} else {
		for i, vec := range entry.Batch.Vecs {
			if vec.GetType().Oid == types.T_Rowid || vec.GetType().Oid == types.T_TS {
				continue
			}
			appendFromEntry(vec, (*bat).Vecs[i-2+dstOffset], int(entry.Offset), mp)
		}
	}
	if err := vector.AppendFixed((*bat).Vecs[len((*bat).Vecs)-1], entry.Time, false, mp); err != nil {
		panic(err)
	}

}
func fillInDeleteBatch(bat **batch.Batch, entry *RowEntry, retainRowID bool, mp *mpool.MPool) {
	// Replayed delete entries retain only the PK vector. Older in-memory
	// entries and test fixtures may still carry the original logtail layout.
	compact := len(entry.Batch.Vecs) == 1
	var pkVec *vector.Vector
	if compact {
		pkVec = entry.Batch.Vecs[0]
	} else {
		pkVec = entry.Batch.Vecs[2]
	}
	if *bat == nil {
		vecCnt := 2
		if retainRowID {
			vecCnt = 3
		}
		(*bat) = batch.NewWithSize(vecCnt)
		if retainRowID {
			(*bat).Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
			(*bat).Vecs[1] = vector.NewVec(*pkVec.GetType(), mp)
			(*bat).Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
		} else {
			(*bat).Vecs[0] = vector.NewVec(*pkVec.GetType(), mp)
			(*bat).Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
		}
	}
	pkIdx := 0
	tsIdx := 1
	if retainRowID {
		if compact {
			if err := vector.AppendFixed((*bat).Vecs[0], entry.RowID, false, mp); err != nil {
				panic(err)
			}
		} else {
			appendFromEntry(entry.Batch.Vecs[0], (*bat).Vecs[0], int(entry.Offset), mp)
		}
		pkIdx = 1
		tsIdx = 2
	}
	appendFromEntry(pkVec, (*bat).Vecs[pkIdx], int(entry.Offset), mp)
	vector.AppendFixed((*bat).Vecs[tsIdx], entry.Time, false, mp)
}

// PXU TODO
func checkTS(start, end types.TS, ts types.TS) bool {
	return ts.LE(&end) && ts.GE(&start)
}

// Only the snapshot can supply the missing tags for persisted columns.
// Never change a layout, overwrite an explicit tag, or use a positional match.
func rangeColumnTags(seqnums []uint16, columns []types.Type) map[uint16]types.Type {
	if len(seqnums) != len(columns) {
		return nil
	}
	var tags map[uint16]types.Type
	for i, typ := range columns {
		switch typ.Oid {
		case types.T_enum:
			if typ.GetEnumEncoding() != types.EnumEncodingFramed {
				continue
			}
		case types.T_char, types.T_varchar, types.T_text:
			if typ.Charset != types.CharsetUTF8 && typ.Charset != types.CharsetUTF8MB4Bin &&
				typ.Charset != types.CharsetUTF8MB4UnicodeCI && typ.Charset != types.CharsetUTF8MB3UnicodeCI {
				continue
			}
		default:
			continue
		}
		if tags == nil {
			tags = make(map[uint16]types.Type)
		}
		tags[seqnums[i]] = typ
	}
	return tags
}

// Alternating physical and replay rows would otherwise spill one record per row.
func (w *persistedBlockWindow) restoreColumnTypes(columns map[uint16]types.Type) {
	if len(columns) == 0 || len(w.seqnums) != len(w.batch.Vecs) {
		return
	}
	for i, seqnum := range w.seqnums {
		typ, ok := columns[seqnum]
		if !ok || w.batch.Vecs[i] == nil {
			continue
		}
		physical := typ
		physical.Charset = types.CharsetLegacy
		physical.CollationVersion = 0
		if *w.batch.Vecs[i].GetType() == physical {
			w.batch.Vecs[i].SetType(typ)
		}
	}
}

type persistedBlockWindow struct {
	batch         *batch.Batch
	rows          int
	totalRows     int
	specialLayout objectio.SpecialColumnLayout
	seqnums       []uint16
}

type persistedColumnSeqnum struct {
	seqnum uint16
	idx    uint16
}

func orderPersistedColumnSeqnums(columns []persistedColumnSeqnum) []uint16 {
	goSort.SliceStable(columns, func(i, j int) bool {
		return columns[i].idx < columns[j].idx
	})
	seqnums := make([]uint16, len(columns))
	for i, column := range columns {
		seqnums[i] = column.seqnum
	}
	return seqnums
}

func persistedColumnSeqnums(meta objectio.BlockObject) []uint16 {
	columns := make([]persistedColumnSeqnum, 0, meta.GetMetaColumnCount())
	for seqnum := uint16(0); seqnum < meta.GetMetaColumnCount(); seqnum++ {
		if meta.ColumnMeta(seqnum).DataType() != 0 {
			columns = append(columns, persistedColumnSeqnum{
				seqnum: seqnum,
				idx:    meta.ColumnMeta(seqnum).Idx(),
			})
		}
	}
	return orderPersistedColumnSeqnums(columns)
}

// releasePrefetchedChangeBlocks drains jobs whose results were not transferred
// to a handle, including jobs scheduled before a later block failed.
func releasePrefetchedChangeBlocks(jobs []*tasks.Job, mp *mpool.MPool) {
	for _, job := range jobs {
		if job != nil {
			res := job.GetResult()
			if window, ok := res.Res.(*persistedBlockWindow); ok && window != nil {
				window.batch.Clean(mp)
			}
			putJob(job)
		}
	}
}

func prefetchObjects(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	blockID uint32,
	rowOffset int,
	fs fileservice.FileService,
	stats *objectio.ObjectStats,
	scheduler tasks.JobScheduler,
	maxRows int,
	maxBytes int,
	spillConfig engine.ChangeRangeSpillConfig,
	mp *mpool.MPool,
	change *ChangeHandler,
	isTombstone bool,
) (job *tasks.Job) {
	job = getJob(
		ctx,
		stats.ObjectName().String(),
		JTCDCLoad,
		func(ctx context.Context) (res *tasks.JobResult) {
			// A failed read must stop siblings even when its result follows
			// a stalled read in replay order.
			defer func() {
				if res != nil && res.Err != nil {
					cancel(res.Err)
				}
			}()
			loc := stats.BlockLocation(uint16(blockID), 8192)
			project := !isTombstone && change.readSpec != nil
			if project || maxRows > 0 || maxBytes > 0 {
				meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
				if err != nil {
					return &tasks.JobResult{Err: err}
				}
				dataMeta := meta.MustGetMeta(objectio.SchemaData)
				blockMeta := dataMeta.GetBlockMeta(blockID)
				var decodedBytes uint64
				for seqnum := uint16(0); seqnum < blockMeta.GetMetaColumnCount(); seqnum++ {
					decodedBytes += uint64(blockMeta.ColumnMeta(seqnum).Location().OriginSize())
				}
				totalRows := int(blockMeta.GetRows())
				windowRows := totalRows - rowOffset
				if maxRows > 0 {
					windowRows = min(windowRows, max(1, maxRows/4))
				}
				windowByteBudget := 0
				if decodedBytes > 0 && totalRows > 0 {
					if maxBytes > 0 {
						windowByteBudget = max(1, maxBytes/4)
						windowRows = min(windowRows, max(1, int(uint64(windowByteBudget)*uint64(totalRows)/decodedBytes)))
					}
				}
				layout := objectio.ResolveSpecialColumnLayout(blockMeta)
				if project {
					// Use the same metadata and row window as the bounded legacy load.
					window, err := change.readProjectedChangeBlock(ctx, fs, loc, &dataMeta, blockMeta,
						layout, rowOffset, windowRows, windowByteBudget, mp)
					return &tasks.JobResult{Res: window, Err: err}
				}
				cols := persistedColumnSeqnums(blockMeta)
				bat, err := objectio.ReadOneBlockAllColumnsWindow(
					ctx, &dataMeta, loc.Name().String(), blockID, cols,
					rowOffset, windowRows, fileservice.SkipAllCache, fs, mp,
					windowByteBudget,
					func(ctx context.Context) (objectio.ColumnWindowSpill, error) {
						return newLegacyColumnSpill(ctx, spillConfig)
					},
				)
				if err != nil {
					return &tasks.JobResult{Err: err}
				}
				return &tasks.JobResult{Res: &persistedBlockWindow{
					batch: bat, rows: windowRows, totalRows: totalRows,
					specialLayout: layout, seqnums: cols,
				}}
			}
			bat, _, specialLayout, err := ioutil.LoadOneBlockWithSpecialLayout(
				ctx,
				fs,
				loc,
				objectio.SchemaData,
			)
			res = &tasks.JobResult{}
			if err != nil {
				res.Err = err
			} else {
				res.Res = &persistedBlockWindow{
					batch: bat, rows: bat.RowCount(), totalRows: bat.RowCount(),
					specialLayout: specialLayout, seqnums: nil,
				}
			}
			return
		},
	)
	if err := scheduler.Schedule(job); err != nil {
		cancel(err)
		job.DoneWithErr(err)
	}
	return
}

// collectPrefetchWindows owns all submitted jobs until the window can be
// published. A failed plan or payload must leave no reads using the handle.
func collectPrefetchWindows(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	jobs []*tasks.Job,
	windows []*persistedBlockWindow,
	planningErr error,
	mp *mpool.MPool,
) error {
	if planningErr != nil {
		cancel(planningErr)
	}
	for i, job := range jobs {
		res := job.GetResult()
		putJob(job)
		jobs[i] = nil
		if res.Err != nil {
			cancel(res.Err)
			continue
		}
		windows[i] = res.Res.(*persistedBlockWindow)
	}
	err := context.Cause(ctx)
	if err != nil {
		for _, window := range windows {
			if window != nil {
				window.batch.Clean(mp)
			}
		}
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			logutil.Info("ChangesHandle-FileNotFound", zap.String("err", err.Error()))
		}
	}
	return err
}

// readProjectedChangeBlock keeps logical data columns before their storage-only
// columns. Rewrite the special positions to match the projected vectors so an
// old commit timestamp cannot be mistaken for a new data column.
func (p *ChangeHandler) readProjectedChangeBlock(
	ctx context.Context, fs fileservice.FileService, loc objectio.Location,
	meta *objectio.ObjectDataMeta, block objectio.BlockObject, layout objectio.SpecialColumnLayout,
	rowOffset, rows, byteBudget int, mp *mpool.MPool,
) (*persistedBlockWindow, error) {
	physical := make([]uint16, 0, len(p.logicalSeqnums)+3)
	positions := make([]int, len(p.logicalSeqnums))
	typesByColumn := make([]types.Type, len(p.logicalSeqnums))
	for i, seq := range p.logicalSeqnums {
		typ, err := p.readSpec.ColumnType(seq)
		if err != nil {
			return nil, err
		}
		typesByColumn[i] = typ
		col, err := p.readSpec.ResolveColumnMeta(block, seq)
		if err != nil {
			return nil, err
		}
		if col.IsVirtual() {
			positions[i] = -1
			continue
		}
		positions[i] = len(physical)
		physical = append(physical, seq)
	}
	dataColumns := len(physical)
	if !p.retainRowID {
		layout.PhysicalAddr = objectio.InvalidSpecialColumnPosition
	}
	// These positions are indexes in the projected batch, not in the block.
	projectedLayout := layout
	next := uint16(len(positions))
	for _, pos := range []*uint16{&projectedLayout.PhysicalAddr, &projectedLayout.CommitTS, &projectedLayout.Abort} {
		if *pos != objectio.InvalidSpecialColumnPosition {
			physical = append(physical, *pos)
			*pos = next
			next++
		}
	}
	loaded, err := objectio.ReadOneBlockAllColumnsWindow(
		ctx, meta, loc.Name().String(), uint32(loc.ID()), physical,
		rowOffset, rows, fileservice.SkipAllCache, fs, mp, byteBudget,
		func(ctx context.Context) (objectio.ColumnWindowSpill, error) {
			return newLegacyColumnSpill(ctx, p.spillConfig)
		},
	)
	if err != nil {
		return nil, err
	}
	for i, pos := range positions {
		if pos >= 0 && !objectio.HistoricalColumnTypeCompatible(*loaded.Vecs[pos].GetType(), typesByColumn[i]) {
			loaded.Clean(mp)
			return nil, moerr.NewInternalErrorNoCtxf("column sequence %d has a different type in the persisted block", p.logicalSeqnums[i])
		}
	}
	var rowID *vector.Vector
	if p.retainRowID && projectedLayout.PhysicalAddr == objectio.InvalidSpecialColumnPosition {
		blockID := objectio.NewBlockidWithObjectID(loc.Name().ObjectId(), loc.ID())
		rowID, err = objectio.ConstructRowidColumn(&blockID, uint32(rowOffset), uint32(rows), mp)
		if err != nil {
			loaded.Clean(mp)
			return nil, err
		}
	}
	vectors := make([]*vector.Vector, len(positions), int(next)+1)
	for i, pos := range positions {
		if pos >= 0 {
			vectors[i] = loaded.Vecs[pos]
			*vectors[i].GetType() = typesByColumn[i]
		} else {
			vectors[i] = vector.NewConstNull(typesByColumn[i], rows, mp)
		}
	}
	vectors = append(vectors, loaded.Vecs[dataColumns:]...)
	if rowID != nil {
		projectedLayout.PhysicalAddr = uint16(len(vectors))
		vectors = append(vectors, rowID)
	}
	loaded.Vecs = vectors
	return &persistedBlockWindow{
		batch: loaded, rows: rows, totalRows: int(block.GetRows()), specialLayout: projectedLayout,
	}, nil
}

func prependRowIDVectorIfNeeded(bat *batch.Batch, blk *types.Blockid, mp *mpool.MPool) error {
	if bat == nil || blk == nil || bat.RowCount() == 0 {
		return nil
	}
	firstRowIDIdx := -1
	rowIDCnt := 0
	for i, vec := range bat.Vecs {
		if vec != nil && vec.GetType().Oid == types.T_Rowid {
			rowIDCnt++
			if firstRowIDIdx == -1 {
				firstRowIDIdx = i
			}
		}
	}
	if firstRowIDIdx >= 0 {
		if rowIDCnt == 1 && firstRowIDIdx == 0 {
			return nil
		}
		origVecs := bat.Vecs
		rebuiltVecs := make([]*vector.Vector, 0, len(origVecs)-rowIDCnt+1)
		rebuiltVecs = append(rebuiltVecs, origVecs[firstRowIDIdx])
		for i, vec := range origVecs {
			if i == firstRowIDIdx {
				continue
			}
			if vec != nil && vec.GetType().Oid == types.T_Rowid {
				vec.Free(mp)
				continue
			}
			rebuiltVecs = append(rebuiltVecs, vec)
		}
		bat.Vecs = rebuiltVecs
		return nil
	}
	rowIDVec := vector.NewVec(types.T_Rowid.ToType(), mp)
	for i := 0; i < bat.RowCount(); i++ {
		if err := vector.AppendFixed(rowIDVec, types.NewRowid(blk, uint32(i)), false, mp); err != nil {
			rowIDVec.Free(mp)
			return err
		}
	}
	bat.Vecs = append([]*vector.Vector{rowIDVec}, bat.Vecs...)
	return nil
}

func updateTombstoneBatch(
	bat *batch.Batch,
	start, end types.TS,
	skipTS map[types.TS]struct{},
	sort bool,
	blk *types.Blockid,
	specialLayout *objectio.SpecialColumnLayout,
	seqnums []uint16,
	retainRowID bool,
	mp *mpool.MPool,
) error {
	// The batch is rewritten in place: read-only (reference) columns, such
	// as a no-copy decode of persisted data, are copied into mp first.
	if err := bat.OwnReadOnlyVectors(mp); err != nil {
		return err
	}
	if specialLayout != nil {
		return updatePersistedTombstoneBatch(
			bat, start, end, skipTS, sort, *specialLayout, seqnums, retainRowID, mp,
		)
	}
	if retainRowID {
		if err := prependRowIDVectorIfNeeded(bat, blk, mp); err != nil {
			return err
		}
	}
	var rowIDVec *vector.Vector
	var pkVec *vector.Vector
	var commitTSVec *vector.Vector
	for _, vec := range bat.Vecs {
		switch vec.GetType().Oid {
		case types.T_Rowid:
			if rowIDVec == nil {
				rowIDVec = vec
			} else {
				vec.Free(mp)
			}
		case types.T_TS:
			if commitTSVec == nil {
				commitTSVec = vec
			} else {
				vec.Free(mp)
			}
		default:
			if pkVec == nil {
				pkVec = vec
			} else {
				vec.Free(mp)
			}
		}
	}
	if pkVec == nil || commitTSVec == nil || (retainRowID && rowIDVec == nil) {
		return moerr.NewInternalErrorNoCtx("invalid tombstone batch layout for collect changes")
	}
	if retainRowID {
		bat.Vecs = []*vector.Vector{rowIDVec, pkVec, commitTSVec}
		if err := applyTSFilterForBatch(bat, 2, skipTS, start, end, mp); err != nil {
			return err
		}
	} else {
		if rowIDVec != nil {
			rowIDVec.Free(mp)
		}
		bat.Vecs = []*vector.Vector{pkVec, commitTSVec}
		if err := applyTSFilterForBatch(bat, 1, skipTS, start, end, mp); err != nil {
			return err
		}
	}
	if sort {
		sortIdx := len(bat.Vecs) - 1
		return sortBatch(bat, sortIdx, mp)
	}
	return nil
}

func updatePersistedTombstoneBatch(
	bat *batch.Batch,
	start, end types.TS,
	skipTS map[types.TS]struct{},
	sortBatchByTS bool,
	layout objectio.SpecialColumnLayout,
	seqnums []uint16,
	retainRowID bool,
	mp *mpool.MPool,
) error {
	if bat == nil || len(bat.Vecs) <= int(objectio.TombstoneAttr_PK_SeqNum) {
		return moerr.NewInternalErrorNoCtx("invalid persisted tombstone batch layout for collect changes")
	}
	if seqnums != nil && len(seqnums) != len(bat.Vecs) {
		return moerr.NewInternalErrorNoCtx("persisted tombstone column sequence metadata mismatch")
	}
	physicalIndex := func(seqnum uint16) int {
		if seqnums == nil {
			return int(seqnum)
		}
		for i, physical := range seqnums {
			if physical == seqnum {
				return i
			}
		}
		return -1
	}
	commitPos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS)
	commitIdx := physicalIndex(commitPos)
	if !ok || commitIdx < 0 || commitIdx >= len(bat.Vecs) || bat.Vecs[commitIdx].GetType().Oid != types.T_TS {
		return moerr.NewInternalErrorNoCtx("persisted tombstone object has no valid commit-ts column")
	}
	abortPos, hasAbort := layout.Resolve(objectio.SEQNUM_ABORT)
	abortIdx := physicalIndex(abortPos)
	if hasAbort && (abortIdx < 0 || abortIdx >= len(bat.Vecs) || bat.Vecs[abortIdx].GetType().Oid != types.T_bool) {
		return moerr.NewInternalErrorNoCtx("persisted tombstone object has an invalid abort column")
	}
	rowIDIdx := physicalIndex(objectio.TombstoneAttr_Rowid_SeqNum)
	pkIdx := physicalIndex(objectio.TombstoneAttr_PK_SeqNum)
	if rowIDIdx < 0 || pkIdx < 0 || rowIDIdx >= len(bat.Vecs) || pkIdx >= len(bat.Vecs) {
		return moerr.NewInternalErrorNoCtx("persisted tombstone object has invalid key columns")
	}
	rowIDVec := bat.Vecs[rowIDIdx]
	pkVec := bat.Vecs[pkIdx]
	commitTSVec := bat.Vecs[commitIdx]
	if rowIDVec.GetType().Oid != types.T_Rowid || commitTSVec.IsConstNull() {
		return moerr.NewInternalErrorNoCtx("invalid persisted tombstone special columns")
	}
	commits := vector.MustFixedColWithTypeCheck[types.TS](commitTSVec)
	var abortVec *vector.Vector
	var aborts []bool
	if hasAbort {
		abortVec = bat.Vecs[abortIdx]
		if abortVec.IsConstNull() {
			return moerr.NewInternalErrorNoCtx("persisted tombstone abort column is null")
		}
		aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
		if len(aborts) != len(commits) {
			return moerr.NewInternalErrorNoCtx("persisted tombstone abort column length mismatch")
		}
	}
	var deletes bitmap.Bitmap
	deletes.Init(mp)
	defer deletes.Free()
	if err := deletes.InitWithSize(int64(len(commits)), mp); err != nil {
		return err
	}
	for i, ts := range commits {
		if commitTSVec.IsNull(uint64(i)) || (aborts != nil && abortVec.IsNull(uint64(i))) {
			return moerr.NewInternalErrorNoCtx("persisted tombstone special column contains null")
		}
		_, skip := skipTS[ts]
		if (aborts != nil && aborts[i]) || ts.LT(&start) || ts.GT(&end) || skip {
			deletes.Add(uint64(i))
		}
	}

	for i, vec := range bat.Vecs {
		physical := uint16(i)
		if seqnums != nil {
			physical = seqnums[i]
		}
		if physical == objectio.TombstoneAttr_Rowid_SeqNum ||
			physical == objectio.TombstoneAttr_PK_SeqNum ||
			physical == commitPos {
			continue
		}
		vec.Free(mp)
	}
	if retainRowID {
		bat.Vecs = []*vector.Vector{rowIDVec, pkVec, commitTSVec}
	} else {
		rowIDVec.Free(mp)
		bat.Vecs = []*vector.Vector{pkVec, commitTSVec}
	}
	for _, vec := range bat.Vecs {
		if err := vec.ShrinkByMask(&deletes, true, 0, mp); err != nil {
			return err
		}
	}
	bat.SetRowCount(bat.Vecs[0].Length())
	if sortBatchByTS {
		return sortBatch(bat, len(bat.Vecs)-1, mp)
	}
	return nil
}
func updateDataBatch(
	bat *batch.Batch,
	start, end types.TS,
	blk *types.Blockid,
	specialLayout *objectio.SpecialColumnLayout,
	seqnums []uint16,
	retainRowID bool,
	mp *mpool.MPool,
) error {
	// The batch is rewritten in place: read-only (reference) columns, such
	// as a no-copy decode of persisted data, are copied into mp first.
	if err := bat.OwnReadOnlyVectors(mp); err != nil {
		return err
	}
	if specialLayout != nil {
		return updatePersistedDataBatch(bat, start, end, blk, *specialLayout, seqnums, retainRowID, mp)
	}
	if retainRowID {
		if err := prependRowIDVectorIfNeeded(bat, blk, mp); err != nil {
			return err
		}
	}
	filteredVecs := make([]*vector.Vector, 0, len(bat.Vecs))
	var commitTSVec *vector.Vector

	for _, vec := range bat.Vecs {
		switch vec.GetType().Oid {
		case types.T_Rowid:
			if retainRowID {
				filteredVecs = append(filteredVecs, vec)
			} else {
				vec.Free(mp)
			}
		case types.T_TS:
			commitTSVec = vec
		default:
			filteredVecs = append(filteredVecs, vec)
		}
	}
	if commitTSVec != nil {
		filteredVecs = append(filteredVecs, commitTSVec)
	}
	bat.Vecs = filteredVecs
	return applyTSFilterForBatch(bat, len(bat.Vecs)-1, nil, start, end, mp)
}

func updatePersistedDataBatch(
	bat *batch.Batch,
	start, end types.TS,
	blk *types.Blockid,
	layout objectio.SpecialColumnLayout,
	seqnums []uint16,
	retainRowID bool,
	mp *mpool.MPool,
) error {
	if bat == nil {
		return moerr.NewInternalErrorNoCtx("updatePersistedDataBatch: nil batch")
	}
	if seqnums != nil && len(seqnums) != len(bat.Vecs) {
		return moerr.NewInternalErrorNoCtx("persisted appendable column sequence metadata mismatch")
	}
	physicalIndex := func(seqnum uint16) int {
		if seqnums == nil {
			return int(seqnum)
		}
		for i, physical := range seqnums {
			if physical == seqnum {
				return i
			}
		}
		return -1
	}
	commitPos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS)
	commitIdx := physicalIndex(commitPos)
	if !ok || commitIdx < 0 || commitIdx >= len(bat.Vecs) || bat.Vecs[commitIdx].GetType().Oid != types.T_TS {
		return moerr.NewInternalErrorNoCtx("persisted appendable object has no valid commit-ts column")
	}
	abortPos, hasAbort := layout.Resolve(objectio.SEQNUM_ABORT)
	abortIdx := physicalIndex(abortPos)
	if hasAbort && (abortIdx < 0 || abortIdx >= len(bat.Vecs) || bat.Vecs[abortIdx].GetType().Oid != types.T_bool) {
		return moerr.NewInternalErrorNoCtx("persisted appendable object has an invalid abort column")
	}
	rowIDPos := uint16(objectio.InvalidSpecialColumnPosition)
	if layout.PhysicalAddr != objectio.InvalidSpecialColumnPosition {
		rowIDPos = layout.PhysicalAddr
		rowIDIdx := physicalIndex(rowIDPos)
		if rowIDIdx < 0 || rowIDIdx >= len(bat.Vecs) || bat.Vecs[rowIDIdx] == nil ||
			bat.Vecs[rowIDIdx].GetType().Oid != types.T_Rowid {
			return moerr.NewInternalErrorNoCtx("persisted appendable object has an invalid rowid column")
		}
	}

	commitTSVec := bat.Vecs[commitIdx]
	if commitTSVec.IsConstNull() {
		return moerr.NewInternalErrorNoCtx("persisted appendable object commit-ts column is null")
	}
	var abortVec *vector.Vector
	if hasAbort {
		abortVec = bat.Vecs[abortIdx]
		if abortVec.IsConstNull() {
			return moerr.NewInternalErrorNoCtx("persisted appendable object abort column is null")
		}
	}
	commits := vector.MustFixedColWithTypeCheck[types.TS](commitTSVec)
	var aborts []bool
	if abortVec != nil {
		aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
		if len(aborts) != len(commits) {
			return moerr.NewInternalErrorNoCtx("persisted appendable object abort column length mismatch")
		}
	}
	var deletes bitmap.Bitmap
	deletes.Init(mp)
	defer deletes.Free()
	if err := deletes.InitWithSize(int64(len(commits)), mp); err != nil {
		return err
	}
	for i, ts := range commits {
		if commitTSVec.IsNull(uint64(i)) || (aborts != nil && abortVec.IsNull(uint64(i))) {
			return moerr.NewInternalErrorNoCtx("persisted appendable object special column contains null")
		}
		if (aborts != nil && aborts[i]) || ts.LT(&start) || ts.GT(&end) {
			deletes.Add(uint64(i))
		}
	}

	filteredVecs := make([]*vector.Vector, 0, len(bat.Vecs)-1)
	var rowIDVec *vector.Vector
	rowIDKept := false
	if retainRowID && rowIDPos == objectio.InvalidSpecialColumnPosition {
		if blk == nil {
			return moerr.NewInternalErrorNoCtx("persisted appendable object cannot synthesize rowid without block id")
		}
		rowIDVec = vector.NewVec(types.T_Rowid.ToType(), mp)
		for i := range commits {
			if err := vector.AppendFixed(rowIDVec, types.NewRowid(blk, uint32(i)), false, mp); err != nil {
				rowIDVec.Free(mp)
				return err
			}
		}
		rowIDKept = true
	}
	for i, vec := range bat.Vecs {
		pos := uint16(i)
		if seqnums != nil {
			pos = seqnums[i]
		}
		switch {
		case pos == commitPos:
		case hasAbort && pos == abortPos:
			vec.Free(mp)
		case pos == rowIDPos:
			if retainRowID {
				rowIDVec = vec
				rowIDKept = true
			} else {
				vec.Free(mp)
			}
		default:
			filteredVecs = append(filteredVecs, vec)
		}
	}
	if rowIDKept {
		filteredVecs = append([]*vector.Vector{rowIDVec}, filteredVecs...)
	}
	filteredVecs = append(filteredVecs, commitTSVec)
	bat.Vecs = filteredVecs
	for _, vec := range bat.Vecs {
		if err := vec.ShrinkByMask(&deletes, true, 0, mp); err != nil {
			return err
		}
	}
	if len(bat.Vecs) > 0 {
		bat.SetRowCount(bat.Vecs[0].Length())
	}
	return nil
}
func updateCNTombstoneBatch(bat *batch.Batch, committs types.TS, blk *types.Blockid, retainRowID bool, mp *mpool.MPool) error {
	if bat == nil {
		return moerr.NewInternalErrorNoCtx("updateCNTombstoneBatch: nil batch")
	}
	if retainRowID {
		if err := prependRowIDVectorIfNeeded(bat, blk, mp); err != nil {
			return err
		}
	}
	var rowid *vector.Vector
	var pk *vector.Vector
	for _, vec := range bat.Vecs {
		switch vec.GetType().Oid {
		case types.T_Rowid:
			if retainRowID {
				rowid = vec
			} else {
				vec.Free(mp)
			}
		case types.T_TS:
			vec.Free(mp)
		default:
			pk = vec
		}
	}
	if pk == nil {
		return moerr.NewInternalErrorNoCtx("updateCNTombstoneBatch: tombstone batch missing pk vector")
	}
	if retainRowID && rowid == nil {
		return moerr.NewInternalErrorNoCtx("updateCNTombstoneBatch: retainRowID set but rowid vector missing")
	}
	commitTS, err := vector.NewConstFixed(types.T_TS.ToType(), committs, pk.Length(), mp)
	if err != nil {
		return err
	}
	if retainRowID {
		bat.Vecs = []*vector.Vector{rowid, pk, commitTS}
	} else {
		bat.Vecs = []*vector.Vector{pk, commitTS}
	}
	return nil
}
func updateCNDataBatch(bat *batch.Batch, commitTS types.TS, blk *types.Blockid, retainRowID bool, mp *mpool.MPool) error {
	if bat == nil {
		return moerr.NewInternalErrorNoCtx("updateCNDataBatch: nil batch")
	}
	for i, vec := range bat.Vecs {
		if vec.GetType().Oid == types.T_TS {
			vec.Free(mp)
			bat.Vecs = append(bat.Vecs[:i], bat.Vecs[i+1:]...)
			break
		}
	}
	if retainRowID {
		if err := prependRowIDVectorIfNeeded(bat, blk, mp); err != nil {
			return err
		}
	}
	if len(bat.Vecs) == 0 {
		return moerr.NewInternalErrorNoCtx("updateCNDataBatch: data batch has no vectors after stripping commit-ts")
	}
	commitTSVec, err := vector.NewConstFixed(types.T_TS.ToType(), commitTS, bat.Vecs[0].Length(), mp)
	if err != nil {
		return err
	}
	bat.Vecs = append(bat.Vecs, commitTSVec)
	return nil
}

// TestGetObjectsFromCheckpointEntries exposes getObjectsFromCheckpointEntries for tests in other packages.
func TestGetObjectsFromCheckpointEntries(
	ctx context.Context,
	tid uint64,
	sid string,
	start, end types.TS,
	checkpoint []*checkpoint.CheckpointEntry,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (
	dataAobj, dataCNObj, tombstoneAobj, tombstoneCNObj []*objectio.ObjectEntry,
	err error,
) {
	return getObjectsFromCheckpointEntries(ctx, tid, sid, start, end, checkpoint, mp, fs, checkpointObjectSelectionRecovery)
}

// TestGetObjectsFromCheckpointRange exposes the range-aware checkpoint object
// selector for tests in other packages.
func TestGetObjectsFromCheckpointRange(
	ctx context.Context,
	tid uint64,
	sid string,
	start, end types.TS,
	checkpoint []*checkpoint.CheckpointEntry,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (
	dataAobj, dataCNObj, tombstoneAobj, tombstoneCNObj []*objectio.ObjectEntry,
	err error,
) {
	return getObjectsFromCheckpointEntries(ctx, tid, sid, start, end, checkpoint, mp, fs, checkpointObjectSelectionRange)
}

type CheckpointEntryReader = checkpointEntryReader

// SetCheckpointReaderFactoryForTest overrides the checkpoint reader factory during tests.
// It returns a restore function that should be deferred by callers.
func SetCheckpointReaderFactoryForTest(factory func(uint32, objectio.Location, uint64, *mpool.MPool, fileservice.FileService) checkpointEntryReader) func() {
	old := newCKPReaderWithTableID
	newCKPReaderWithTableID = factory
	return func() {
		newCKPReaderWithTableID = old
	}
}

type checkpointEntryReader interface {
	ReadMeta(context.Context) error
	PrefetchData(string)
	ConsumeCheckpointWithTableID(context.Context, func(context.Context, fileservice.FileService, objectio.ObjectEntry, bool) error) error
}

var newCKPReaderWithTableID = func(version uint32, location objectio.Location, tableID uint64, mp *mpool.MPool, fs fileservice.FileService) checkpointEntryReader {
	return logtail.NewCKPReaderWithTableID_V2(version, location, tableID, mp, fs)
}
