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

package ioutil

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/mergeutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/compute"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
)

const DefaultInMemoryStagedSize = mpool.MB * 16

// Cap each sort-key pipeline submission so backfill can produce reasonably
// sized objects without letting pending sorted batches grow without bound.
const pipelineSortKeySubmitThreshold = mpool.MB * 128

const (
	unpublishedObjectDeleteBatchSize = 1000
	unpublishedObjectDeleteTimeout   = 10 * time.Minute
	failedRunCleanupTimeout          = 10 * time.Second
)

type pipelineFlushKeyType struct{}

// PipelineFlushKey is the context key used to enable pipeline flush in Sinker.
// Set the context value to true to enable pipeline flush for INSERT operations
// (e.g., ALTER TABLE ADD PRIMARY KEY).
var PipelineFlushKey = pipelineFlushKeyType{}

type SinkerOption func(*Sinker)

// WithObjectReservation delegates unpublished object cleanup to the owner
// that reserves each output before the built-in file sinker uploads it.
func WithObjectReservation(reserve func(context.Context, objectio.ObjectId) error) SinkerOption {
	return func(s *Sinker) {
		factory := s.fSinker.factory
		s.fSinker.factory = func(mp *mpool.MPool, fs fileservice.FileService) FileSinker {
			writer := factory(mp, fs).(*FSinkerImpl)
			writer.reserveObject = reserve
			return writer
		}
		s.externalObjectCleanup = true
	}
}

func WithAllMergeSorted() SinkerOption {
	return func(sinker *Sinker) {
		sinker.config.allMergeSorted = true
	}
}

func WithDedupAll() SinkerOption {
	return func(sinker *Sinker) {
		sinker.config.dedupAll = true
	}
}

func WithTailSizeCap(size int) SinkerOption {
	return func(sinker *Sinker) {
		sinker.config.tailSizeCap = size
	}
}

func WithMemorySizeThreshold(size int) SinkerOption {
	return func(sinker *Sinker) {
		sinker.staged.memorySizeThreshold = size
	}
}

// WithByteBoundedRuns applies the staging byte threshold before copying input.
// Writers requiring a single merged or deduplicated result retain their existing
// behavior. One indivisible row may exceed the threshold.
func WithByteBoundedRuns() SinkerOption {
	return func(sinker *Sinker) {
		sinker.config.byteBoundedRuns = true
	}
}

// WithFullMemoryThresholdRuns allows a non-workspace, non-pipeline byte-bounded
// sinker to stage up to memorySizeThreshold even when bufferBytes is smaller.
// Callers opting in must pre-budget the spill merge/upload peak via
// LegacySpillMemoryPeak before staging past bufferBytes.
func WithFullMemoryThresholdRuns() SinkerOption {
	return func(sinker *Sinker) {
		sinker.config.fullMemoryThresholdRuns = true
	}
}

// WithUnpublishedRunCleanup enables cleanup of unpublished bounded-run objects
// on failure, reset, or close. The file-sinker factory must write into the supplied file
// service and return stats naming those same objects.
func WithUnpublishedRunCleanup() SinkerOption {
	return func(sinker *Sinker) {
		sinker.config.cleanupFailedRun = true
	}
}

func WithOffHeap() SinkerOption {
	return func(sinker *Sinker) {
		sinker.config.offHeap = true
	}
}

func WithBuffer(buffer containers.IBatchBuffer, isOwner bool) SinkerOption {
	return func(sinker *Sinker) {
		sinker.buf.isOwner = isOwner
		sinker.buf.buffers = buffer
	}
}

func WithPipelineFlush() SinkerOption {
	return func(sinker *Sinker) {
		sinker.pipe.enabled = true
	}
}

func WithBufferBytes(limit int64) SinkerOption {
	return func(sinker *Sinker) { sinker.config.bufferBytes = limit }
}

func WithRetainedRelease(fn func()) SinkerOption {
	return func(sinker *Sinker) { sinker.retainedRelease = fn }
}

func WithMemoryWorkspace(ticket *rscthrottler.WorkingSet) SinkerOption {
	return func(sinker *Sinker) { sinker.workspace = ticket }
}

type FileSinker interface {
	Sink(context.Context, *batch.Batch) error
	Sync(context.Context) (*objectio.ObjectStats, error)
	Reset()
	Close() error
}

var _ FileSinker = new(FSinkerImpl)

type FSinkerImpl struct {
	writer *BlockWriter
	arena  *objectio.WriteArena
	mp     *mpool.MPool
	fs     fileservice.FileService

	reserveObject func(context.Context, objectio.ObjectId) error

	sortKeyPos      int
	isPrimaryKey    bool
	isTombstone     bool
	seqnums         []uint16
	schemaVersion   uint32
	hiddenSelection objectio.HiddenColumnSelection
	workspaceBytes  int64
	arenaBytes      int64
}

func (s *FSinkerImpl) Sink(ctx context.Context, b *batch.Batch) error {
	if s.writer == nil {
		if s.arena == nil {
			if s.workspaceBytes > 0 {
				limit := s.arenaBytes
				if limit <= 0 {
					limit = warmArenaBytes(int64(b.Size()), int64(len(b.Vecs)))
				}
				s.arena = objectio.GetArenaWithin(objectio.ArenaLarge, int(min(limit, s.workspaceBytes)))
			} else {
				s.arena = objectio.GetArena(objectio.ArenaLarge)
			}
		}
		s.arena.Reset()
		if s.isTombstone {
			s.writer = ConstructTombstoneWriterWithArena(
				s.hiddenSelection,
				s.fs,
				s.arena,
			)
		} else {
			s.writer = ConstructWriterWithArena(
				s.schemaVersion,
				s.seqnums,
				s.sortKeyPos,
				s.isPrimaryKey,
				s.isTombstone,
				s.fs,
				s.arena,
			)
		}
	}

	_, err := s.writer.WriteBatch(b)
	return err
}

func (s *FSinkerImpl) Sync(ctx context.Context) (*objectio.ObjectStats, error) {
	if s.reserveObject != nil {
		if err := s.reserveObject(ctx, *s.writer.GetName().ObjectId()); err != nil {
			return nil, err
		}
	}
	if _, _, err := s.writer.Sync(ctx); err != nil {
		return nil, err
	}

	var ss objectio.ObjectStats
	if s.sortKeyPos > -1 {
		ss = s.writer.GetObjectStats(objectio.WithSorted(), objectio.WithCNCreated())
	} else {
		ss = s.writer.GetObjectStats(objectio.WithCNCreated())
	}

	// s.writer.Reset
	s.writer = nil

	return &ss, nil
}

func (s *FSinkerImpl) Reset() {
	// Scratch leaves the active workspace before its lease is returned.
	_ = s.Close()
}

func (s *FSinkerImpl) Close() error {
	s.writer = nil
	if s.arena != nil {
		// Reset grows the arena if needed (adaptive sizing), then return it
		// to the free list so the pre-warmed backing array, serialBuf and
		// compressBuf are reused by the next FSinkerImpl.
		s.arena.Reset()
		objectio.PutArena(s.arena)
		s.arena = nil
		// Debounce the idle-drain timer so pools stay warm during
		// active CN pipeline execution.  When CN (and TN) are both
		// idle for arenaDrainDelay the pools will drain automatically.
		objectio.ScheduleArenaDrain()
	}
	return nil
}

// FileSinkerFactory is a factory function to create a FileSinker
type FileSinkerFactory func(*mpool.MPool, fileservice.FileService) FileSinker

// This factory is used to create a FileSinker for tombstone
// hiddenSelection: whether to write hidden tombstone
//
//	true: TN created tombstone objects
//	false: CN created tombstone objects
func NewTombstoneFSinkerImplFactory(hidden objectio.HiddenColumnSelection) FileSinkerFactory {
	return func(mp *mpool.MPool, fs fileservice.FileService) FileSinker {
		return NewTombstoneFSinkerImpl(hidden, mp, fs)
	}
}

// This factory is used to create a FileSinker for all kinds of objects
// the user should provide the seqnums, sortKeyPos, isPrimaryKey, isTombstone, schemaVersion
func NewFSinkerImplFactory(
	seqnums []uint16,
	sortKeyPos int,
	isPrimaryKey bool,
	isTombstone bool,
	schemaVersion uint32,
) FileSinkerFactory {
	return func(mp *mpool.MPool, fs fileservice.FileService) FileSinker {
		return NewFSinkerImpl(
			seqnums,
			sortKeyPos,
			isPrimaryKey,
			isTombstone,
			schemaVersion,
			mp,
			fs,
		)
	}
}

func NewTombstoneFSinkerImpl(
	hidden objectio.HiddenColumnSelection,
	mp *mpool.MPool,
	fs fileservice.FileService,
) *FSinkerImpl {
	return &FSinkerImpl{
		fs:              fs,
		mp:              mp,
		isTombstone:     true,
		hiddenSelection: hidden,
	}
}

func NewFSinkerImpl(
	seqnums []uint16,
	sortKeyPos int,
	isPrimaryKey bool,
	isTombstone bool,
	schemaVersion uint32,
	mp *mpool.MPool,
	fs fileservice.FileService,
) *FSinkerImpl {
	return &FSinkerImpl{
		fs:            fs,
		mp:            mp,
		seqnums:       seqnums,
		sortKeyPos:    sortKeyPos,
		isPrimaryKey:  isPrimaryKey,
		isTombstone:   isTombstone,
		schemaVersion: schemaVersion,
	}
}

func NewTombstoneSinker(
	hidden objectio.HiddenColumnSelection,
	pkType types.Type,
	mp *mpool.MPool,
	fs fileservice.FileService,
	opts ...SinkerOption,
) *Sinker {
	factory := NewTombstoneFSinkerImplFactory(hidden)
	attrs, attrTypes := objectio.GetTombstoneSchema(pkType, hidden)
	return NewSinker(
		objectio.TombstonePrimaryKeyIdx,
		attrs,
		attrTypes,
		factory,
		mp,
		fs,
		opts...,
	)
}

func NewSinker(
	sortKeyIdx int,
	attrs []string,
	attrTypes []types.Type,
	factory FileSinkerFactory,
	mp *mpool.MPool,
	fs fileservice.FileService,
	opts ...SinkerOption,
) *Sinker {
	sinker := &Sinker{
		schema: struct {
			attrs      []string
			attrTypes  []types.Type
			sortKeyIdx int
		}{
			attrs:      attrs,
			attrTypes:  attrTypes,
			sortKeyIdx: sortKeyIdx,
		},
		fSinker: struct {
			executor FileSinker
			factory  FileSinkerFactory
		}{
			factory: factory,
		},

		mp: mp,
		fs: fs,
	}

	for _, opt := range opts {
		opt(sinker)
	}

	sinker.fillDefaults()
	return sinker
}

type sinkerStats struct {
	Name               string
	HighWatermarkCnt   uint64
	HighWatermarkBytes uint64
	CurrentCnt         uint64
	CurrentBytes       uint64
}

func (s *sinkerStats) String() string {
	return fmt.Sprintf("%s, high cnt: %d, current cnt: %d, hight bytes: %d, current bytes: %d",
		s.Name, s.HighWatermarkCnt, s.CurrentCnt, s.HighWatermarkBytes, s.CurrentBytes)
}

func (s *sinkerStats) updateCount(n int) {
	if n > 0 {
		s.CurrentCnt += uint64(n)
	} else if n < 0 {
		s.CurrentCnt -= uint64(-n)
	}

	if s.CurrentCnt > s.HighWatermarkCnt {
		s.HighWatermarkCnt = s.CurrentCnt
	}
}

func (s *sinkerStats) updateBytes(n int) {
	if n > 0 {
		s.CurrentBytes += uint64(n)
	} else if n < 0 {
		s.CurrentBytes -= uint64(-n)
	}
	if s.CurrentBytes > s.HighWatermarkBytes {
		s.HighWatermarkBytes = s.CurrentBytes
	}
}

type Sinker struct {
	closed bool

	externalObjectCleanup bool

	// Worker-owned sources keep their bitmap charge until destruction.
	pipelineBitmapBytes atomic.Int64
	schema              struct {
		attrs      []string
		attrTypes  []types.Type
		sortKeyIdx int
	}
	config struct {
		allMergeSorted          bool
		dedupAll                bool
		tailSizeCap             int
		offHeap                 bool
		byteBoundedRuns         bool
		fullMemoryThresholdRuns bool
		cleanupFailedRun        bool
		bufferBytes             int64
		preExtendBuffer         bool
	}
	fSinker struct {
		executor FileSinker
		factory  FileSinkerFactory
	}
	staged struct {
		inMemStats sinkerStats
		inMemory   []*batch.Batch
		// Bounds travel with the batches at matching indexes while a bounded
		// sorted run is staged. They include physical and expanded payload.
		inMemoryBounds      []int
		persisted           []objectio.ObjectStats
		inMemorySize        int
		memorySizeThreshold int
		aborted             bool
	}
	result struct {
		persisted []objectio.ObjectStats
		tail      []*batch.Batch
	}

	buf struct {
		isOwner  bool
		bufStats sinkerStats
		buffers  containers.IBatchBuffer
	}

	pipe struct {
		enabled bool
		result  *pipelineResult
	}

	timing struct {
		spillCount int64 // atomic
		sortNs     int64 // atomic, nanoseconds
		sinkNs     int64 // atomic, nanoseconds (sync path only)
		syncNs     int64 // atomic, nanoseconds (sync path only)
		waitNs     int64 // atomic, nanoseconds (main goroutine blocked on pool submit)
		spillNs    int64 // atomic, nanoseconds (total wall time in trySpill)
	}

	mp              *mpool.MPool
	fs              fileservice.FileService
	retainedRelease func()
	workspace       *rscthrottler.WorkingSet
	ioMP            *mpool.MPool
}

func (sinker *Sinker) String() string {
	buf := bytes.Buffer{}
	buf.WriteString(fmt.Sprintf(
		"schema:{attrs=%v, types=%v, sortIdx=%d}; ",
		sinker.schema.attrs, sinker.schema.attrTypes, sinker.schema.sortKeyIdx))

	buf.WriteString(fmt.Sprintf(
		"config:{allMergeSorted=%v, dedupAll=%v, tailSizeCap=%d}; ",
		sinker.config.allMergeSorted, sinker.config.dedupAll,
		sinker.config.tailSizeCap))

	return buf.String()
}

func (sinker *Sinker) fillDefaults() {
	if sinker.config.bufferBytes <= 0 {
		sinker.config.bufferBytes = 64 << 20
		sinker.config.preExtendBuffer = true
	}
	if sinker.staged.memorySizeThreshold == 0 {
		sinker.staged.memorySizeThreshold = DefaultInMemoryStagedSize
	}

	sinker.staged.inMemStats.Name = "staged inmem stats"
	sinker.buf.bufStats.Name = "buffer stats"

	if sinker.buf.buffers == nil {
		sinker.buf.isOwner = true
		sinker.buf.buffers = containers.NewBatchFreeList(
			sinker.schema.attrs,
			sinker.schema.attrTypes,
			sinker.config.offHeap,
		)
	}
}

func (sinker *Sinker) GetResult() ([]objectio.ObjectStats, []*batch.Batch) {
	return sinker.result.persisted, sinker.result.tail
}

// DeleteUnpublishedObjects deletes object files that have not crossed their
// caller's publication boundary. Object stores cap multi-delete requests at
// 1000 keys, so each bounded unit gets the same timeout used by checkpoint GC.
// The caller controls cancellation of the complete cleanup through ctx.
func DeleteUnpublishedObjects(
	ctx context.Context,
	fs fileservice.FileService,
	files ...string,
) (int, error) {
	seen := make(map[string]struct{}, len(files))
	unique := make([]string, 0, len(files))
	for _, file := range files {
		if file == "" {
			continue
		}
		if _, ok := seen[file]; ok {
			continue
		}
		seen[file] = struct{}{}
		unique = append(unique, file)
	}
	for start := 0; start < len(unique); start += unpublishedObjectDeleteBatchSize {
		end := min(start+unpublishedObjectDeleteBatchSize, len(unique))
		deleteCtx, cancel := context.WithTimeoutCause(
			ctx, unpublishedObjectDeleteTimeout, moerr.CauseCleanUpUselessFiles,
		)
		err := fs.Delete(deleteCtx, unique[start:end]...)
		cancel()
		if err != nil {
			return len(unique), errors.Join(
				moerr.NewInternalErrorf(
					ctx, "delete unpublished objects [%d:%d]", start, end),
				err,
			)
		}
	}
	return len(unique), nil
}

// DeletePersisted deletes every object that this sinker has successfully
// persisted but has not transferred out of its lifecycle yet. Callers use it
// when a larger operation aborts after one or more spills. The tracked object
// references are retained when deletion fails so the caller may retry.
func (sinker *Sinker) DeletePersisted(ctx context.Context) (int, error) {
	if sinker.pipe.enabled && sinker.pipe.result != nil {
		// A failed pipeline may still have successful sibling writes. Wait for
		// all of them before taking the ownership snapshot.
		_ = sinker.drainPipeline()
	}

	files := make([]string, 0,
		len(sinker.staged.persisted)+len(sinker.result.persisted))
	appendStats := func(stats []objectio.ObjectStats) {
		for i := range stats {
			files = append(files, stats[i].ObjectName().String())
		}
	}
	appendStats(sinker.staged.persisted)
	appendStats(sinker.result.persisted)
	if sinker.pipe.result != nil {
		sinker.pipe.result.mu.RLock()
		appendStats(sinker.pipe.result.persisted)
		sinker.pipe.result.mu.RUnlock()
	}
	count, err := DeleteUnpublishedObjects(ctx, sinker.fs, files...)
	if err != nil {
		return count, err
	}

	sinker.staged.persisted = sinker.staged.persisted[:0]
	sinker.result.persisted = sinker.result.persisted[:0]
	if sinker.pipe.result != nil {
		sinker.pipe.result.mu.Lock()
		sinker.pipe.result.persisted = sinker.pipe.result.persisted[:0]
		sinker.pipe.result.mu.Unlock()
	}
	return count, nil
}

func (sinker *Sinker) fetchBuffer() (*batch.Batch, error) {
	x := sinker.buf.buffers.Len()
	bat := sinker.buf.buffers.FetchWithSchema(sinker.schema.attrs, sinker.schema.attrTypes)
	y := sinker.buf.buffers.Len()

	if x < y {
		sinker.buf.bufStats.updateCount(-1)
		sinker.buf.bufStats.updateBytes(-bat.Size())
	}

	delivered := false
	defer func() {
		if !delivered {
			// Release partial allocations immediately; returning to a cache
			// alone can retain them after an allocation failure.
			bat.Clean(sinker.mp)
			sinker.putBackBuffer(bat)
		}
	}()
	// A transferred batch, or a shared buffer supplied by a caller, can hold
	// constant vectors or borrowed windows. They are not writable destinations.
	for _, vec := range bat.Vecs {
		if vec.NeedDup() {
			selection := vec.AllocationAccountSelection()
			if bat.AllocationAccountSelection() != nil {
				selection = bat.AllocationAccountSelection()
			}
			vec.Free(sinker.mp)
			if err := vec.SetAllocationAccount(selection); err != nil {
				return nil, err
			}
		} else if vec.IsConst() {
			vec.ResetWithSameType()
		}
	}

	// Admitted/byte-bounded writers grow only after their reservation.
	if sinker.workspace == nil && sinker.config.preExtendBuffer {
		if err := bat.PreExtend(sinker.mp, objectio.BlockMaxRows); err != nil {
			return nil, err
		}
	}
	delivered = true
	return bat, nil
}

func (sinker *Sinker) AppendAllocation(data *batch.Batch) int64 {
	var tail *batch.Batch
	if n := len(sinker.staged.inMemory); n > 0 {
		tail = sinker.staged.inMemory[n-1]
	}
	return sinkerAppendAllocation(data, tail, sinker.buf.buffers, sinker.config.bufferBytes,
		sinker.workspace == nil && sinker.config.preExtendBuffer)
}

func batchBitmapAllocation(bat *batch.Batch) int64 {
	var size int64
	if bat != nil {
		for _, vec := range bat.Vecs {
			size += int64(nulls.Allocated(vec.GetNulls()) + nulls.Allocated(vec.GetGrouping()))
		}
	}
	return size
}

// RetainedBitmapBytes reports Go bitmap backing not charged by MPool. Like
// AppendAllocation, local state must be inspected on the owning goroutine (or
// while that goroutine is excluded by its owner's mutation lock). Pipeline
// sources are counted atomically without visiting worker-owned batches.
func (sinker *Sinker) RetainedBitmapBytes() int64 {
	size := sinker.pipelineBitmapBytes.Load()
	for _, bat := range sinker.staged.inMemory {
		size += batchBitmapAllocation(bat)
	}
	for _, bat := range sinker.result.tail {
		size += batchBitmapAllocation(bat)
	}
	if buffers, ok := sinker.buf.buffers.(interface{ Peek(int) *batch.Batch }); ok {
		for i := 0; i < sinker.buf.buffers.Len(); i++ {
			size += batchBitmapAllocation(buffers.Peek(i))
		}
	}
	return size
}

// WriteBorrowedToFile is the zero-retained-credit path. The caller owns a W
// lease for the whole clone/sort/encode/IO operation. No ordinary data grant
// is acquired, and the input remains borrowed until this method returns.
func (sinker *Sinker) WriteBorrowedToFile(ctx context.Context, data *batch.Batch, lease *rscthrottler.WorkspaceLease) error {
	if lease == nil {
		return moerr.NewInternalErrorNoCtx("borrowed spill requires IO workspace")
	}
	need, uploadBytes, err := BatchIOEnvelope(data, sinker.config.bufferBytes)
	if err != nil {
		return err
	}
	if need > lease.Capacity() {
		return &rscthrottler.RequestTooLargeError{Requested: need, Maximum: lease.Capacity()}
	}
	ioMP := mpool.MustNew("sinker-borrowed-io")
	defer func() { mpool.DeleteMPool(ioMP) }()
	// The private copy is owned by the complete W lease. Preserve the source
	// allocation account on the source only; carrying it here would charge D
	// twice and prevent detached upload after the source generation seals.
	copy, err := data.CloneWithoutAllocationAccount(ioMP, sinker.config.offHeap)
	if err != nil {
		return err
	}
	defer func() {
		if copy != nil {
			copy.Clean(ioMP)
		}
	}()
	if sinker.schema.sortKeyIdx >= 0 {
		if err = mergeutil.SortColumnsByIndex(copy.Vecs, sinker.schema.sortKeyIdx, ioMP); err != nil {
			return err
		}
	}
	f := sinker.fSinker.factory(ioMP, sinker.fs)
	defer func() {
		if f != nil {
			f.Close()
		}
	}()
	if fs, ok := f.(*FSinkerImpl); ok {
		fs.workspaceBytes = lease.Capacity()
		fs.arenaBytes = warmArenaBytes(int64(copy.Size()), int64(len(copy.Vecs)))
	}
	for start := 0; start < copy.RowCount(); {
		end := min(copy.RowCount(), start+objectio.BlockMaxRows)
		window, windowErr := copy.Window(start, end)
		if windowErr != nil {
			return windowErr
		}
		err = f.Sink(ctx, window)
		window.Clean(ioMP)
		if err != nil {
			return err
		}
		start = end
	}
	if sinker.pipe.enabled && sinker.workspace != nil {
		// A borrowed caller already owns W. An additional upload owner is
		// optional and must never queue behind another workspace request.
		uploadLease, err := sinker.workspace.TryAcquireIO(ctx, uploadBytes)
		if err != nil {
			return err
		}
		if uploadLease != nil {
			copy.Clean(ioMP)
			copy = nil
			sinker.initPipelineResult(ctx)
			r := sinker.pipe.result
			r.pending.Add(1)
			job := &poolSyncJob{fSinker: f, result: r, workspace: uploadLease, ioMP: ioMP}
			f, ioMP = nil, nil
			return GetDefaultSinkPool().enqueueSync(job)
		}
	}
	stats, err := f.Sync(ctx)
	if err != nil {
		return err
	}
	sinker.staged.persisted = append(sinker.staged.persisted, *stats)
	return nil
}

func (sinker *Sinker) putBackBuffer(bat *batch.Batch) {
	x := sinker.buf.buffers.Len()
	sinker.buf.buffers.Putback(bat, sinker.mp)
	y := sinker.buf.buffers.Len()

	if x > y {
		sinker.buf.bufStats.updateCount(1)
		sinker.buf.bufStats.updateBytes(bat.Size())
	}
}

func (sinker *Sinker) putBackOneInMemory(idx int) {
	bat := sinker.staged.inMemory[idx]
	sinker.staged.inMemory[idx] = nil
	size := bat.Size()
	if sinker.runSizeLimit() > 0 {
		size = sinker.staged.inMemoryBounds[idx]
		sinker.staged.inMemoryBounds[idx] = 0
	}
	sinker.staged.inMemorySize -= size
	sinker.staged.inMemStats.updateCount(-1)
	sinker.staged.inMemStats.updateBytes(-bat.Size())
	sinker.putBackBuffer(bat)
}

func (sinker *Sinker) popStaged() (*batch.Batch, int) {
	if len(sinker.staged.inMemory) == 0 {
		return nil, 0
	}

	idx := len(sinker.staged.inMemory) - 1
	ret := sinker.staged.inMemory[idx]
	sinker.staged.inMemory = sinker.staged.inMemory[:idx]
	size := ret.Size()
	if sinker.runSizeLimit() > 0 {
		size = sinker.staged.inMemoryBounds[idx]
		sinker.staged.inMemoryBounds = sinker.staged.inMemoryBounds[:idx]
	}
	sinker.staged.inMemorySize -= size

	sinker.staged.inMemStats.updateCount(-1)
	sinker.staged.inMemStats.updateBytes(-ret.Size())

	return ret, size
}

// pushStaged take the ownership of the bat
func (sinker *Sinker) pushStaged(
	ctx context.Context, bat *batch.Batch, bound int,
) error {

	if n := len(sinker.staged.inMemory); sinker.schema.sortKeyIdx < 0 && n > 0 &&
		sinker.staged.inMemory[n-1].RowCount() < objectio.BlockMaxRows {
		// An unsorted writer cannot repack this partial block. Finish its
		// object before accepting another block; this call owns bat on error.
		if err := sinker.trySpill(ctx); err != nil {
			sinker.putBackBuffer(bat)
			return err
		}
	}

	sinker.staged.inMemStats.updateCount(1)
	sinker.staged.inMemStats.updateBytes(bat.Size())

	sinker.staged.inMemory = append(sinker.staged.inMemory, bat)
	if sinker.runSizeLimit() > 0 {
		sinker.staged.inMemoryBounds = append(sinker.staged.inMemoryBounds, bound)
	} else {
		bound = bat.Size()
	}
	sinker.staged.inMemorySize += bound
	threshold := sinker.staged.memorySizeThreshold
	if limit := sinker.runSizeLimit(); limit > 0 {
		threshold = limit
	}
	if sinker.staged.inMemorySize >= threshold {
		return sinker.trySpill(ctx)
	}
	return nil
}

// runSizeLimit is only applicable when separate runs may be returned as
// separate objects. The merge/dedup modes require a single result.
func (sinker *Sinker) runSizeLimit() int {
	if !sinker.config.byteBoundedRuns || sinker.config.allMergeSorted || sinker.config.dedupAll {
		return 0
	}
	if sinker.config.fullMemoryThresholdRuns && sinker.workspace == nil && !sinker.pipe.enabled {
		return sinker.staged.memorySizeThreshold
	}
	// Byte-sized merge buffers may be partial blocks. Keep each bounded run
	// within one such buffer so only its final persisted block can be partial.
	return min(sinker.staged.memorySizeThreshold, int(min(sinker.config.bufferBytes, int64(math.MaxInt))))
}

// cleanupUnpublishedRun removes only objects still owned by the staging run.
// Results already transferred to result.persisted or the caller are excluded.
// A failed deletion is logged without changing the original SQL error; durable
// retries require the separate unpublished-object ownership work.
func (sinker *Sinker) cleanupUnpublishedRun(ctx context.Context) error {
	if sinker.pipe.result != nil {
		sinker.pipe.result.cancel()
		_ = sinker.drainPipeline()
		sinker.pipe.result.mu.Lock()
		sinker.staged.persisted = append(sinker.staged.persisted, sinker.pipe.result.persisted...)
		sinker.pipe.result.persisted = nil
		sinker.pipe.result.mu.Unlock()
	}
	if sinker.externalObjectCleanup {
		sinker.staged.persisted = sinker.staged.persisted[:0]
		return nil
	}
	names := make([]string, 0, len(sinker.staged.persisted))
	for i := range sinker.staged.persisted {
		names = append(names, sinker.staged.persisted[i].ObjectName().String())
	}
	if len(names) == 0 {
		return nil
	}
	if sinker.fs == nil {
		logutil.Error("cannot clean unpublished run objects: missing file service", zap.Int("objectCount", len(names)))
		return moerr.NewInternalErrorNoCtx("missing file service for unpublished object cleanup")
	}
	cleanupCtx, cancel := context.WithTimeoutCause(
		context.WithoutCancel(ctx), failedRunCleanupTimeout, moerr.CauseCleanUpUselessFiles,
	)
	defer cancel()
	_, err := DeleteUnpublishedObjects(cleanupCtx, sinker.fs, names...)
	if err != nil {
		logutil.Error("failed to clean unpublished run objects",
			zap.Int("objectCount", len(names)),
			zap.Strings("sampleObjects", names[:min(len(names), 16)]), zap.Error(err))
	}
	if err == nil {
		sinker.staged.persisted = sinker.staged.persisted[:0]
	}
	return err
}

// A panic leaves completed false; cleanup runs while the original panic keeps
// unwinding. Returned errors retain their original type and code.
func (sinker *Sinker) cleanupRunOnFailure(ctx context.Context, errp *error, completed *bool) {
	if (!*completed || *errp != nil) && !sinker.staged.aborted {
		sinker.staged.aborted = true
		sinker.cleanupInMemoryStaged()
		_ = sinker.cleanupUnpublishedRun(ctx)
	}
}

func (sinker *Sinker) clearInMemoryStaged() {
	sinker.staged.inMemStats.CurrentCnt = 0
	sinker.staged.inMemStats.CurrentBytes = 0
	sinker.staged.inMemory = sinker.staged.inMemory[:0]
	sinker.staged.inMemoryBounds = sinker.staged.inMemoryBounds[:0]
	sinker.staged.inMemorySize = 0
}

func (sinker *Sinker) cleanupInMemoryStaged() {
	for i, bat := range sinker.staged.inMemory {
		if bat != nil {
			sinker.putBackBuffer(bat)
			sinker.staged.inMemory[i] = nil
		}
	}
	sinker.clearInMemoryStaged()
}

func (sinker *Sinker) trySortInMemoryStaged(ctx context.Context) error {
	if sinker.schema.sortKeyIdx == -1 {
		return nil
	}
	var idxBuf []int64
	var shuffleBuf []byte
	for _, bat := range sinker.staged.inMemory {
		if err := mergeutil.SortColumnsByIndexWithBuf(
			bat.Vecs,
			sinker.schema.sortKeyIdx,
			sinker.mp,
			&idxBuf,
			&shuffleBuf,
		); err != nil {
			return err
		}
	}
	return nil
}

// pipelineSubmit submits sorted batches to the global sink pool for async
// serialization + IO. Transfers batch ownership to the pool workers.
//
// The pipelineResult context is derived from the first caller's ctx. This
// assumes all Write calls within a single Sinker lifecycle share the same
// parent context (e.g., ALTER TABLE's process context). If the parent
// context is cancelled, all in-flight pipeline operations will be aborted.
func (sinker *Sinker) pipelineSubmit(ctx context.Context, data []*batch.Batch) error {
	return sinker.pipelineSubmitOwned(ctx, data, sinker.mp, nil)
}

func (sinker *Sinker) pipelineSubmitOwned(ctx context.Context, data []*batch.Batch, mp *mpool.MPool, lease *rscthrottler.WorkspaceLease) error {
	sinker.initPipelineResult(ctx)
	var bitmapBytes int64
	var sourceReleased func()
	if mp == sinker.mp {
		for _, bat := range data {
			bitmapBytes += batchBitmapAllocation(bat)
		}
		sinker.pipelineBitmapBytes.Add(bitmapBytes)
		sourceReleased = func() {
			sinker.pipelineBitmapBytes.Add(-bitmapBytes)
			if sinker.retainedRelease != nil {
				sinker.retainedRelease()
			}
		}
	}
	var ioMP *mpool.MPool
	if lease != nil {
		ioMP = mp
	}
	waitStart := time.Now()
	job := &poolSinkJob{
		data: data, factory: sinker.fSinker.factory, mp: mp, fs: sinker.fs,
		result: sinker.pipe.result, lease: lease, ioMP: ioMP,
		sourceReleased: sourceReleased,
	}
	if sinker.workspace != nil {
		var payload int64
		for _, b := range data {
			payload += int64(b.Size())
		}
		unit := min(sinker.config.bufferBytes, max(1, payload))
		need, err := IOEnvelope([][]types.Type{sinker.schema.attrTypes}, unit, payload)
		if err != nil {
			job.discard()
			return err
		}
		job.uploadBytes, err = UploadEnvelope(sinker.schema.attrTypes, unit, payload)
		if err != nil {
			job.discard()
			return err
		}
		if lease == nil {
			job.lease, err = sinker.workspace.AcquireIO(ctx, need)
			if err != nil {
				job.discard()
				return err
			}
			job.ioMP = mpool.MustNew("sink-pool-io")
		} else if need > lease.Capacity() {
			job.discard()
			return &rscthrottler.RequestTooLargeError{Requested: need, Maximum: lease.Capacity()}
		}
	}
	err := GetDefaultSinkPool().Submit(job)
	atomic.AddInt64(&sinker.timing.waitNs, int64(time.Since(waitStart)))
	return err
}

func (sinker *Sinker) initPipelineResult(ctx context.Context) {
	if sinker.pipe.result == nil {
		pctx, cancel := context.WithCancel(ctx)
		sinker.pipe.result = &pipelineResult{
			ctx:    pctx,
			cancel: cancel,
		}
	}
}

// drainPipeline waits for all in-flight pipeline jobs to complete and returns
// any accumulated error.
func (sinker *Sinker) drainPipeline() error {
	if sinker.pipe.result == nil {
		return nil
	}
	sinker.pipe.result.pending.Wait()
	return sinker.pipe.result.getError()
}

// Check before sorting, which invalidates the disjoint-area flag even
// for a permutation. WriteOwned may supply constants or shared payloads
// that have to be materialized by the merge.
func spillBlockMaterialized(b *batch.Batch) bool {
	for _, v := range b.Vecs {
		if v.IsConst() || v.NeedDup() {
			return false
		}
		area := len(v.GetArea())
		if area == 0 || v.VarlenaAreaIsDisjoint() {
			continue
		}
		// Byte-bounded runs copy an oversized row with UnionOne, which
		// clears the disjoint flag. A single live value occupying the
		// entire owned area needs no further materialization.
		if v.Length() != 1 || vector.VarlenaPayloadSize(v, 0) != int64(area) {
			return false
		}
	}
	return true
}

// A streaming merge packs full blocks except for its final block. Keep
// that layout even when byte limits split the input into smaller batches.
func (sinker *Sinker) canSpillWithoutRepacking() bool {
	if sinker.pipe.enabled || sinker.config.dedupAll {
		return false
	}
	for i, b := range sinker.staged.inMemory {
		if i+1 < len(sinker.staged.inMemory) && b.RowCount() != objectio.BlockMaxRows {
			return false
		}
		if !spillBlockMaterialized(b) {
			return false
		}
	}
	return true
}

// Compare endpoints after sorting each block. Leave ties to the merge heap
// and avoid inferring float order from endpoints in the presence of NaNs.
func (sinker *Sinker) blocksInOrder() bool {
	blocks := sinker.staged.inMemory
	if len(blocks) < 2 {
		return true
	}
	var prev *vector.Vector
	for _, b := range blocks {
		key := b.Vecs[sinker.schema.sortKeyIdx]
		typ := key.GetType()
		if key.Length() == 0 || key.HasNull() || typ.Oid == types.T_float32 || typ.Oid == types.T_float64 {
			return false
		}
		if prev != nil && compute.Compare(prev.GetRawBytesAt(prev.Length()-1), key.GetRawBytesAt(0), typ.Oid, typ.Scale, typ.Scale) >= 0 {
			return false
		}
		prev = key
	}
	return true
}

func (sinker *Sinker) trySpill(ctx context.Context) error {
	// Sorted merge output stays local while W runs. A pipeline output clone
	// must not outlive W without its own data credit; use streaming IO for this
	// bounded-workspace case. The no-sort path can transfer its existing D.
	if sinker.workspace != nil && sinker.schema.sortKeyIdx < 0 && sinker.pipe.enabled {
		jobData := sinker.TakeStagedBatches()
		return sinker.pipelineSubmit(ctx, jobData)
	}
	var workspace *rscthrottler.WorkspaceLease
	if sinker.workspace != nil {
		var err error
		payload := sinker.stagedMaterializedBytes()
		need, boundErr := IOEnvelope([][]types.Type{sinker.schema.attrTypes}, min(sinker.config.bufferBytes, max(1, payload)), payload)
		if boundErr != nil {
			return boundErr
		}
		workspace, err = sinker.workspace.AcquireIO(ctx, need)
		if err != nil {
			return err
		}
		sinker.ioMP = mpool.MustNew("sinker-spill-io")
		defer func() {
			if sinker.fSinker.executor != nil {
				_ = sinker.fSinker.executor.Close()
				sinker.fSinker.executor = nil
			}
			mpool.DeleteMPool(sinker.ioMP)
			sinker.ioMP = nil
			workspace.Release()
		}()
	}
	spillStart := time.Now()
	defer func() {
		atomic.AddInt64(&sinker.timing.spillCount, 1)
		atomic.AddInt64(&sinker.timing.spillNs, int64(time.Since(spillStart)))
	}()
	defer sinker.cleanupInMemoryStaged()

	direct := sinker.schema.sortKeyIdx == -1 || sinker.canSpillWithoutRepacking()
	sortStart := time.Now()
	if err := sinker.trySortInMemoryStaged(ctx); err != nil {
		return err
	}

	if sinker.schema.sortKeyIdx != -1 && (!direct || !sinker.blocksInOrder()) {
		if sinker.config.dedupAll {
			fSinker := sinker.getStageFileSinker()
			defer sinker.resetFileSinker()
			if fs, ok := fSinker.(*FSinkerImpl); ok && workspace != nil {
				fs.workspaceBytes = workspace.Capacity()
			}
			err := sinker.trySpillMergeSortAccumulate(ctx, fSinker)
			if err != nil {
				return err
			}
			atomic.AddInt64(&sinker.timing.sortNs, int64(time.Since(sortStart)))
			err = sinker.syncFileSinker(ctx, fSinker)
			return err
		}

		if sinker.pipe.enabled {
			if workspace != nil {
				return sinker.trySpillMergeSortBounded(ctx, workspace)
			}
			err := sinker.trySpillMergeSortPipeline(ctx)
			atomic.AddInt64(&sinker.timing.sortNs, int64(time.Since(sortStart)))
			return err
		}

		fSinker := sinker.getStageFileSinker()
		defer sinker.resetFileSinker()
		if fs, ok := fSinker.(*FSinkerImpl); ok && workspace != nil {
			fs.workspaceBytes = workspace.Capacity()
		}
		err := sinker.trySpillMergeSortStreaming(ctx, fSinker)
		if err != nil {
			return err
		}
		atomic.AddInt64(&sinker.timing.sortNs, int64(time.Since(sortStart)))
		err = sinker.syncFileSinker(ctx, fSinker)
		return err
	}

	atomic.AddInt64(&sinker.timing.sortNs, int64(time.Since(sortStart)))

	// no sort key: pipeline path — steal in-memory staged batches
	if sinker.pipe.enabled {
		jobData := make([]*batch.Batch, len(sinker.staged.inMemory))
		copy(jobData, sinker.staged.inMemory)
		for i := range sinker.staged.inMemory {
			sinker.staged.inMemory[i] = nil
		}
		sinker.clearInMemoryStaged()
		return sinker.pipelineSubmit(ctx, jobData)
	}

	// No sort key, or the staged blocks already form the sorted output.
	fSinker := sinker.getStageFileSinker()
	defer sinker.resetFileSinker()
	if fs, ok := fSinker.(*FSinkerImpl); ok && workspace != nil {
		fs.workspaceBytes = workspace.Capacity()
	}
	sinkStart := time.Now()
	for _, bat := range sinker.staged.inMemory {
		if err := fSinker.Sink(ctx, bat); err != nil {
			return err
		}
	}
	atomic.AddInt64(&sinker.timing.sinkNs, int64(time.Since(sinkStart)))
	err := sinker.syncFileSinker(ctx, fSinker)
	return err
}

// Merge output remains under W when it crosses the async boundary. The job
// already owns its complete encoding/upload peak and never waits for another W.
func (sinker *Sinker) trySpillMergeSortBounded(ctx context.Context, workspace *rscthrottler.WorkspaceLease) (err error) {
	mp := sinker.ioMP
	var owned []*batch.Batch
	newBuffer := func() *batch.Batch {
		b := batch.NewWithSchema(sinker.config.offHeap, sinker.schema.attrs, sinker.schema.attrTypes)
		owned = append(owned, b)
		return b
	}
	defer func() {
		for _, b := range owned {
			b.Clean(mp)
		}
	}()
	var data []*batch.Batch
	buffer, err := mergeutil.MergeSortBatches(sinker.staged.inMemory, sinker.schema.sortKeyIdx, newBuffer(),
		func(b *batch.Batch) (*batch.Batch, error) {
			data = append(data, b)
			return newBuffer(), nil
		}, mp, sinker.putBackOneInMemory, math.MaxInt64)
	if err != nil {
		return err
	}
	if buffer != nil {
		buffer.Clean(mp)
	}
	if len(data) == 0 {
		return nil
	}
	// The final empty buffer has already been retired. The submitted batches,
	// private pool and workspace now share the pool job's destruction owner.
	owned = nil
	sinker.ioMP = nil
	return sinker.pipelineSubmitOwned(ctx, data, mp, workspace.Transfer())
}

// syncFileSinker persists the file sinker's data. On error, the caller is
// responsible for cleanup via resetFileSinker(); the executor is eventually
// closed in Sinker.Close().
func (sinker *Sinker) syncFileSinker(ctx context.Context, fSinker FileSinker) error {
	syncStart := time.Now()
	stats, err := fSinker.Sync(ctx)
	atomic.AddInt64(&sinker.timing.syncNs, int64(time.Since(syncStart)))
	if err != nil {
		return err
	}
	sinker.staged.persisted = append(sinker.staged.persisted, *stats)
	return nil
}

// trySpillMergeSortStreaming streams full row blocks with one reusable buffer.
// Byte targets bound source windows/runs; admitted writers reserve the complete
// materialized run before merging, including rounded vector growth. Cutting
// output by capacity would publish invalid partial intermediate blocks.
func (sinker *Sinker) trySpillMergeSortStreaming(
	ctx context.Context, fSinker FileSinker,
) error {
	mp := sinker.mp
	var buffer *batch.Batch
	var err error
	temporaryBuffer := sinker.workspace != nil ||
		(sinker.config.fullMemoryThresholdRuns && sinker.stagedMaterializedBytes() > sinker.config.bufferBytes)
	if sinker.workspace != nil {
		mp = sinker.ioMP
	}
	if temporaryBuffer {
		// Release the merge output buffer immediately after spill so an
		// expanded wide-row buffer is never retained in a shared free list
		// where it could consume another sinker's pre-reserved spill headroom.
		buffer = batch.NewWithSchema(sinker.config.offHeap, sinker.schema.attrs, sinker.schema.attrTypes)
		ownedBuffer := buffer
		defer ownedBuffer.Clean(mp)
	} else {
		buffer, err = sinker.fetchBuffer()
		if err != nil {
			return err
		}
	}
	// The streaming callback reuses this buffer; retain one cleanup owner
	// even when the file writer panics while processing it.
	defer func() {
		if !temporaryBuffer {
			sinker.putBackBuffer(buffer)
		}
	}()
	streamSinker := func(data *batch.Batch) (*batch.Batch, error) {
		sinkStart := time.Now()
		if err := fSinker.Sink(ctx, data); err != nil {
			return data, err
		}
		atomic.AddInt64(&sinker.timing.sinkNs, int64(time.Since(sinkStart)))
		data.CleanOnlyData()
		return data, nil
	}
	_, err = mergeutil.MergeSortBatches(
		sinker.staged.inMemory,
		sinker.schema.sortKeyIdx,
		buffer,
		streamSinker,
		mp,
		sinker.putBackOneInMemory,
		math.MaxInt64,
	)
	return err
}

// trySpillMergeSortAccumulate merge-sorts staged data, accumulates all sorted
// blocks, runs dedup, then writes to the file sinker.
func (sinker *Sinker) trySpillMergeSortAccumulate(
	ctx context.Context, fSinker FileSinker,
) error {
	mp := sinker.mp
	getBuffer := sinker.fetchBuffer
	returnBuffer := sinker.putBackBuffer
	if sinker.workspace != nil {
		mp = sinker.ioMP
		var owned []*batch.Batch
		getBuffer = func() (*batch.Batch, error) {
			b := batch.NewWithSchema(sinker.config.offHeap, sinker.schema.attrs, sinker.schema.attrTypes)
			owned = append(owned, b)
			return b, nil
		}
		returnBuffer = func(*batch.Batch) {}
		defer func() {
			for _, b := range owned {
				b.Clean(mp)
			}
		}()
	}

	var sorted []*batch.Batch
	var active *batch.Batch
	defer func() {
		if active != nil {
			returnBuffer(active)
		}
	}()
	innersinker := func(data *batch.Batch) (*batch.Batch, error) {
		sorted = append(sorted, data)
		// sorted owns data before the next buffer is fetched.
		active = nil
		var err error
		active, err = getBuffer()
		return active, err
	}
	defer func() {
		for i, bat := range sorted {
			returnBuffer(bat)
			sorted[i] = nil
		}
		sorted = sorted[:0]
	}()

	buffer, err := getBuffer()
	if err != nil {
		return err
	}
	active = buffer
	_, err = mergeutil.MergeSortBatches(
		sinker.staged.inMemory,
		sinker.schema.sortKeyIdx,
		buffer,
		innersinker,
		mp,
		sinker.putBackOneInMemory,
		math.MaxInt64,
	)
	if err != nil {
		return err
	}

	// dedup
	if err := containers.DedupSortedBatches(
		sinker.schema.sortKeyIdx,
		sorted,
	); err != nil {
		return err
	}

	sinkStart := time.Now()
	for _, bat := range sorted {
		if err := fSinker.Sink(ctx, bat); err != nil {
			return err
		}
	}
	atomic.AddInt64(&sinker.timing.sinkNs, int64(time.Since(sinkStart)))
	return nil
}

// trySpillMergeSortPipeline merge-sorts staged data and submits sorted blocks
// to the pipeline in bounded groups. Grouping keeps the pipeline async path from
// turning every BlockMaxRows output block into its own tiny persisted object.
func (sinker *Sinker) trySpillMergeSortPipeline(ctx context.Context) (err error) {
	submitThreshold := sinker.staged.memorySizeThreshold
	if submitThreshold <= 0 {
		submitThreshold = DefaultInMemoryStagedSize
	}
	if submitThreshold > pipelineSortKeySubmitThreshold {
		submitThreshold = pipelineSortKeySubmitThreshold
	}

	var (
		pending     []*batch.Batch
		pendingSize int
	)
	cleanupPending := func() {
		for _, bat := range pending {
			if bat != nil {
				sinker.putBackBuffer(bat)
			}
		}
		pending = nil
		pendingSize = 0
	}
	defer cleanupPending()
	var active *batch.Batch
	defer func() {
		if active != nil {
			sinker.putBackBuffer(active)
		}
	}()

	submitPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		// Submit takes ownership even when it rejects the job.
		jobData := pending
		pending = nil
		pendingSize = 0
		return sinker.pipelineSubmit(ctx, jobData)
	}

	streamSubmit := func(data *batch.Batch) (*batch.Batch, error) {
		pending = append(pending, data)
		// pending owns data from this point.
		active = nil
		pendingSize += data.Size()
		if pendingSize >= submitThreshold {
			if err := submitPending(); err != nil {
				return nil, err
			}
		}
		var err error
		active, err = sinker.fetchBuffer()
		return active, err
	}

	buffer, err := sinker.fetchBuffer()
	if err != nil {
		return err
	}
	active = buffer
	_, err = mergeutil.MergeSortBatches(
		sinker.staged.inMemory,
		sinker.schema.sortKeyIdx,
		buffer,
		streamSubmit,
		sinker.mp,
		sinker.putBackOneInMemory,
		math.MaxInt64,
	)
	if err != nil {
		return err
	}
	if err := submitPending(); err != nil {
		return err
	}
	return nil
}

func (sinker *Sinker) resetFileSinker() {
	if sinker.fSinker.executor == nil {
		return
	}
	if sinker.workspace != nil {
		_ = sinker.fSinker.executor.Close()
		sinker.fSinker.executor = nil
		return
	}
	sinker.fSinker.executor.Reset()
}
func (sinker *Sinker) getStageFileSinker() FileSinker {
	if sinker.fSinker.executor == nil {
		mp := sinker.mp
		if sinker.ioMP != nil {
			mp = sinker.ioMP
		}
		sinker.fSinker.executor = sinker.fSinker.factory(mp, sinker.fs)
		if fs, ok := sinker.fSinker.executor.(*FSinkerImpl); ok && sinker.ioMP != nil {
			fs.arenaBytes = warmArenaBytes(sinker.stagedMaterializedBytes(), int64(len(sinker.schema.attrTypes)))
		}
	}
	return sinker.fSinker.executor
}

func (sinker *Sinker) GetInMemoryData() []*batch.Batch {
	return sinker.staged.inMemory
}

func (sinker *Sinker) GetMPool() *mpool.MPool {
	return sinker.mp
}

// Write always copy the data
func (sinker *Sinker) Write(
	ctx context.Context,
	data *batch.Batch,
) (err error) {
	if sinker.closed || sinker.staged.aborted {
		return moerr.NewInternalErrorNoCtx("cannot write an aborted spill run")
	}
	var curr *batch.Batch
	currBound := 0
	completed := false
	limit := sinker.runSizeLimit()
	inputSize := 0
	wholeInputFits := false
	// Keep the optional, per-call copy sizes on the stack for typical schemas.
	var payloadSizeStorage [64]int
	var payloadSizes []int
	if limit > 0 {
		if sinker.config.cleanupFailedRun {
			defer sinker.cleanupRunOnFailure(ctx, &err, &completed)
		}
		if data.RowCount() <= objectio.BlockMaxRows {
			if len(data.Vecs) <= len(payloadSizeStorage) {
				payloadSizes = payloadSizeStorage[:len(data.Vecs)]
			} else {
				// Wide schemas need scratch only for columns whose payload must
				// already be scanned and may benefit from a whole-window hint.
				for _, vec := range data.Vecs {
					if vec.GetType().IsVarlen() && !vec.IsConst() &&
						len(vec.GetArea()) > 0 && !vec.VarlenaAreaIsDisjoint() {
						payloadSizes = make([]int, len(data.Vecs))
						break
					}
				}
			}
		}
		var hasPayloadSize bool
		inputSize, hasPayloadSize = materializedBatchSizeWithPayloadSizes(data, payloadSizes)
		if !hasPayloadSize {
			payloadSizes = nil
		}
		wholeInputFits = inputSize != math.MaxInt && sinker.staged.inMemorySize <= limit &&
			inputSize <= limit-sinker.staged.inMemorySize
	}
	defer func() {
		if curr != nil {
			sinker.putBackBuffer(curr)
		}
	}()
	offset := 0
	left := data.RowCount()
	for left > 0 {
		if curr == nil {
			curr, currBound = sinker.popStaged()
			if curr == nil {
				if curr, err = sinker.fetchBuffer(); err != nil {
					return
				}
			} else if curr.RowCount() == objectio.BlockMaxRows {
				staged := curr
				curr = nil // pushStaged owns the batch even if the spill fails.
				if err = sinker.pushStaged(ctx, staged, currBound); err != nil {
					return
				}
				currBound = 0
				if curr, err = sinker.fetchBuffer(); err != nil {
					return
				}
			}
		}

		toAdd := left
		currPos := curr.RowCount()
		if currPos+toAdd > objectio.BlockMaxRows {
			toAdd = objectio.BlockMaxRows - currPos
		}
		var firstRowBytes int64
		for _, v := range data.Vecs {
			firstRowBytes += v.WindowSize(offset, offset+1)
		}
		if currPos > 0 && int64(curr.Size())+firstRowBytes > sinker.config.bufferBytes {
			staged := curr
			curr = nil // pushStaged owns the batch on both success and failure.
			if err = sinker.pushStaged(ctx, staged, currBound); err != nil {
				return
			}
			currBound = 0
			if curr, err = sinker.fetchBuffer(); err != nil {
				return
			}
			toAdd = min(left, objectio.BlockMaxRows)
		}
		end := byteWindowEnd(data, offset, toAdd, int64(curr.Size()), sinker.config.bufferBytes)
		toAdd = end - offset
		useOne := false
		measureAppend := false
		beforeAppend := 0
		addedBound := 0
		if limit > 0 {
			remaining := limit - sinker.staged.inMemorySize - currBound
			if wholeInputFits {
				if offset == 0 && toAdd == data.RowCount() {
					addedBound = inputSize
				} else {
					beforeAppend = curr.Size()
					measureAppend = true
				}
			} else {
				toAdd, addedBound = boundedRunRows(data, offset, toAdd, remaining)
				if toAdd == 0 {
					if curr.RowCount() > 0 || len(sinker.staged.inMemory) > 0 {
						if curr.RowCount() > 0 {
							staged := curr
							curr = nil // pushStaged takes ownership even on failure.
							if err = sinker.pushStaged(ctx, staged, currBound); err != nil {
								return
							}
							currBound = 0
						}
						// The run can be below threshold when the next row does
						// not fit, so pushStaged alone need not have spilled it.
						if len(sinker.staged.inMemory) > 0 {
							if err = sinker.trySpill(ctx); err != nil {
								return
							}
						}
						continue
					}
					// The run is empty, so this row alone exceeds the target.
					// Admit it once and spill immediately to make progress.
					toAdd = 1
					_, addedBound = boundedRunRows(data, offset, 1, math.MaxInt)
					useOne = true
				}
				// A full disjoint vector copy may include dead area bytes.
				// Partial windows (or UnionOne for a single row) copy only
				// live payload instead of copying that whole area.
				if offset == 0 && toAdd == data.RowCount() && inputSize > addedBound {
					if inputSize <= remaining {
						addedBound = inputSize
					} else if toAdd == 1 {
						useOne = true
					} else {
						toAdd--
						_, addedBound = boundedRunRows(data, offset, toAdd, remaining)
					}
				}
			}
			if addedBound == math.MaxInt || currBound > math.MaxInt-addedBound ||
				sinker.staged.inMemorySize > math.MaxInt-currBound-addedBound {
				err = moerr.NewInternalErrorNoCtx("sorted spill size exceeds supported range")
				return
			}
		}
		if !useOne && (sinker.workspace != nil || !sinker.config.preExtendBuffer) {
			for col, vec := range curr.Vecs {
				area := data.Vecs[col].UnionBatchAreaBytes(offset, offset+toAdd)
				if err = vec.PreExtendWithArea(toAdd, int(area), sinker.mp); err != nil {
					return
				}
			}
		}
		if useOne {
			err = curr.UnionOne(data, int64(offset), sinker.mp)
		} else if wholeInputFits && offset == 0 && toAdd == data.RowCount() && payloadSizes != nil {
			err = curr.UnionWholeBatchWithPayloadSizes(data, payloadSizes, sinker.mp)
		} else {
			err = curr.UnionWindow(data, offset, toAdd, sinker.mp)
		}
		if err != nil {
			return
		}
		if measureAppend {
			afterAppend := curr.Size()
			if beforeAppend < 0 || afterAppend < beforeAppend {
				err = moerr.NewInternalErrorNoCtx("spill size exceeds supported range")
				return
			}
			addedBound = addRunBytes(afterAppend-beforeAppend, constantRunExpansion(data, toAdd))
			if addedBound == math.MaxInt || currBound > math.MaxInt-addedBound ||
				sinker.staged.inMemorySize > math.MaxInt-currBound-addedBound {
				err = moerr.NewInternalErrorNoCtx("spill size exceeds supported range")
				return
			}
		}
		currBound += addedBound
		if curr.RowCount() == objectio.BlockMaxRows || int64(curr.Size()) >= sinker.config.bufferBytes ||
			(limit > 0 && currBound >= limit-sinker.staged.inMemorySize) {
			staged := curr
			curr = nil
			if err = sinker.pushStaged(ctx, staged, currBound); err != nil {
				return
			}
			currBound = 0
		}
		left -= toAdd
		offset += toAdd
	}
	if curr != nil && curr.RowCount() > 0 {
		staged := curr
		curr = nil
		if err = sinker.pushStaged(ctx, staged, currBound); err != nil {
			return
		}
	}
	completed = true
	return
}

// WriteOwned stages a full-block batch directly without copying. The caller
// transfers ownership: the sinker will clean the batch later. If owned is
// true, the caller must release its reference even when err is non-nil.
// If the batch is not exactly BlockMaxRows or there is a partially-filled
// staged buffer, falls back to Write (which copies).
func (sinker *Sinker) WriteOwned(
	ctx context.Context,
	data *batch.Batch,
) (owned bool, err error) {
	if sinker.closed || sinker.staged.aborted {
		return false, moerr.NewInternalErrorNoCtx("cannot write an aborted spill run")
	}
	if sinker.runSizeLimit() > 0 && sinker.config.cleanupFailedRun {
		completed := false
		defer sinker.cleanupRunOnFailure(ctx, &err, &completed)
		owned, err = sinker.writeOwned(ctx, data)
		completed = true
		return
	}
	return sinker.writeOwned(ctx, data)
}

func (sinker *Sinker) writeOwned(
	ctx context.Context,
	data *batch.Batch,
) (owned bool, err error) {
	if data.RowCount() != objectio.BlockMaxRows {
		return false, sinker.Write(ctx, data)
	}
	// Owned batches must match the logical batch length: the file writer and
	// sorter use vector lengths directly. An unsorted file writer also cannot
	// expand a short constant column, and sorting borrowed data mutates its owner.
	copyRequired := false
	for i, vec := range data.Vecs {
		if !vec.IsConst() && vec.Length() < data.RowCount() {
			return false, moerr.NewInvalidInputf(ctx, "spill column %d has %d rows, batch has %d", i, vec.Length(), data.RowCount())
		}
		if vec.NeedDup() || (!vec.IsConst() && vec.Length() != data.RowCount()) ||
			(vec.IsConst() && (sinker.schema.sortKeyIdx < 0 || sinker.schema.sortKeyIdx == i)) {
			copyRequired = true
		}
	}
	if copyRequired {
		return false, sinker.Write(ctx, data)
	}
	bound := 0
	if limit := sinker.runSizeLimit(); limit > 0 {
		bound = materializedBatchSize(data)
		if bound == math.MaxInt || bound > limit-sinker.staged.inMemorySize {
			return false, sinker.Write(ctx, data)
		}
	}
	// Check if the last staged batch is partial (not full).
	last, lastBound := sinker.popStaged()
	if last != nil {
		partial := last.RowCount() < objectio.BlockMaxRows
		if err = sinker.pushStaged(ctx, last, lastBound); err != nil {
			return false, err
		}
		if partial {
			// Partial staged buffer exists; must copy to fill it.
			return false, sinker.Write(ctx, data)
		}
	}
	// No partial buffer; stage the batch directly.
	return true, sinker.pushStaged(ctx, data, bound)
}

func (sinker *Sinker) Sync(ctx context.Context) (err error) {
	if sinker.closed || sinker.staged.aborted {
		return moerr.NewInternalErrorNoCtx("cannot sync an aborted spill run")
	}
	if sinker.runSizeLimit() > 0 && sinker.config.cleanupFailedRun {
		completed := false
		defer sinker.cleanupRunOnFailure(ctx, &err, &completed)
		err = sinker.sync(ctx)
		completed = true
		return
	}
	return sinker.sync(ctx)
}

func (sinker *Sinker) sync(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	default:
	}
	if sinker.pipe.enabled && sinker.pipe.result != nil {
		if err := sinker.pipe.result.getError(); err != nil {
			return err
		}
	}
	if len(sinker.staged.persisted) == 0 && len(sinker.staged.inMemory) == 0 &&
		(!sinker.pipe.enabled || sinker.pipe.result == nil) {
		return nil
	}
	// spill the remaining data
	if sinker.staged.inMemorySize > 0 &&
		sinker.staged.inMemorySize >= sinker.config.tailSizeCap {
		if err := sinker.trySpill(ctx); err != nil {
			return err
		}
	} else {
		if err := sinker.trySortInMemoryStaged(ctx); err != nil {
			return err
		}
		if sinker.config.dedupAll {
			if err := containers.DedupSortedBatches(
				sinker.schema.sortKeyIdx,
				sinker.staged.inMemory,
			); err != nil {
				return err
			}
		}
		sinker.result.tail = sinker.staged.inMemory
		sinker.clearInMemoryStaged()
	}

	// drain pipeline and collect results
	if sinker.pipe.enabled && sinker.pipe.result != nil {
		if err := sinker.drainPipeline(); err != nil {
			return err
		}
		sinker.pipe.result.mu.Lock()
		sinker.staged.persisted = append(sinker.staged.persisted, sinker.pipe.result.persisted...)
		sinker.pipe.result.persisted = nil
		sinker.pipe.result.mu.Unlock()
	}

	defer func() {
		sinker.staged.persisted = sinker.staged.persisted[:0]
	}()

	spillCount := atomic.LoadInt64(&sinker.timing.spillCount)
	if spillCount > 0 {
		var poolSinkNs, poolSyncNs int64
		if sinker.pipe.result != nil {
			poolSinkNs = atomic.LoadInt64(&sinker.pipe.result.sinkNs)
			poolSyncNs = atomic.LoadInt64(&sinker.pipe.result.syncNs)
		}
		logutil.Debug("Sinker flush stats",
			zap.Bool("pipeline", sinker.pipe.enabled),
			zap.Int64("spills", spillCount),
			zap.Duration("sortTime", time.Duration(atomic.LoadInt64(&sinker.timing.sortNs))),
			zap.Duration("serializeTime", time.Duration(atomic.LoadInt64(&sinker.timing.sinkNs)+poolSinkNs)),
			zap.Duration("ioTime", time.Duration(atomic.LoadInt64(&sinker.timing.syncNs)+poolSyncNs)),
			zap.Duration("submitWaitTime", time.Duration(atomic.LoadInt64(&sinker.timing.waitNs))),
			zap.Duration("totalSpillTime", time.Duration(atomic.LoadInt64(&sinker.timing.spillNs))),
			zap.Int("objects", len(sinker.staged.persisted)),
		)
	}

	// if there is only one file, it is sorted an deduped
	if len(sinker.staged.persisted) == 1 {
		sinker.result.persisted = append(sinker.result.persisted, sinker.staged.persisted[0])
		return nil
	}

	if !sinker.config.allMergeSorted && !sinker.config.dedupAll {
		sinker.result.persisted = append(sinker.result.persisted, sinker.staged.persisted...)
		return nil
	}
	panic("not implemented")
}

// Flush submits the current object without waiting for previously submitted
// uploads. Ordinary import writers spool completed metadata between objects.
func (sinker *Sinker) Flush(ctx context.Context) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if sinker.pipe.result != nil {
		if err := sinker.pipe.result.getError(); err != nil {
			return err
		}
	}
	if sinker.staged.inMemorySize > 0 {
		return sinker.trySpill(ctx)
	}
	return nil
}

// TakeCompletedResults publishes only objects with successful Sync. Callers
// must use Sync for all-merge/dedup results, which require the complete input.
func (sinker *Sinker) TakeCompletedResults() ([]objectio.ObjectStats, error) {
	if sinker.config.allMergeSorted || sinker.config.dedupAll {
		return nil, moerr.NewInternalErrorNoCtx("partial results require independent objects")
	}
	if sinker.pipe.result != nil {
		r := sinker.pipe.result
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.err != nil {
			return nil, r.err
		}
		sinker.staged.persisted = append(sinker.staged.persisted, r.persisted...)
		r.persisted = nil
	}
	stats := append(sinker.result.persisted, sinker.staged.persisted...)
	sinker.result.persisted = nil
	sinker.staged.persisted = nil
	return stats, nil
}

func (sinker *Sinker) GetInMemoryThreshold() int {
	return sinker.staged.memorySizeThreshold
}

// SyncAndTakeResults calls Sync, then extracts and returns the accumulated
// results, resetting the sinker so it can accept more Write calls.
func (sinker *Sinker) SyncAndTakeResults(ctx context.Context) ([]objectio.ObjectStats, []*batch.Batch, error) {
	if err := sinker.Sync(ctx); err != nil {
		return nil, nil, err
	}
	persisted := sinker.result.persisted
	tail := sinker.result.tail
	sinker.result.persisted = nil
	sinker.result.tail = nil
	return persisted, tail, nil
}

// TakeStagedBatches extracts the un-synced in-memory staged batches,
// transferring ownership to the caller. The sinker's staged area is cleared.
func (sinker *Sinker) TakeStagedBatches() []*batch.Batch {
	bats := sinker.staged.inMemory
	sinker.clearInMemoryStaged()
	sinker.staged.inMemory = nil
	sinker.staged.inMemoryBounds = nil
	return bats
}

// StagedSize returns the physical size, or a conservative materialized-size
// bound when byte-bounded runs are enabled.
func (sinker *Sinker) StagedSize() int {
	return sinker.staged.inMemorySize
}

// TakeAllPersistedNamesForAbort cancels and drains any in-flight pipeline
// uploads, then extracts and clears every persisted object name still owned
// by this sinker so the caller's cleanup owner can delete them and retain
// any transient delete failures for retry.
func (sinker *Sinker) TakeAllPersistedNamesForAbort() []string {
	if sinker.pipe.result != nil {
		sinker.pipe.result.cancel()
		_ = sinker.drainPipeline()
	}
	total := len(sinker.result.persisted) + len(sinker.staged.persisted)
	if sinker.pipe.result != nil {
		total += len(sinker.pipe.result.persisted)
	}
	if total == 0 {
		return nil
	}
	names := make([]string, 0, total)
	appendStats := func(stats []objectio.ObjectStats) {
		for i := range stats {
			names = append(names, stats[i].ObjectName().String())
		}
	}
	appendStats(sinker.result.persisted)
	appendStats(sinker.staged.persisted)
	if sinker.pipe.result != nil {
		appendStats(sinker.pipe.result.persisted)
		sinker.pipe.result.persisted = nil
	}
	sinker.result.persisted = nil
	sinker.staged.persisted = nil
	return names
}

// CleanupPersisted retires uploads and removes results of an aborted owner.
// Use only before result handoff, and still Close to release the buffers.
func (sinker *Sinker) CleanupPersisted(ctx context.Context) error {
	if sinker.pipe.result != nil {
		sinker.pipe.result.cancel()
		_ = sinker.drainPipeline()
	}
	var first error
	remove := func(stats []objectio.ObjectStats) {
		for _, stat := range stats {
			if err := sinker.fs.Delete(ctx, stat.ObjectName().String()); first == nil {
				first = err
			}
		}
	}
	remove(sinker.result.persisted)
	remove(sinker.staged.persisted)
	if sinker.pipe.result != nil {
		remove(sinker.pipe.result.persisted)
		sinker.pipe.result.persisted = nil
	}
	sinker.result.persisted = nil
	sinker.staged.persisted = nil
	return first
}

func (sinker *Sinker) Close() error {
	sinker.closed = true
	var cleanupErr error
	if sinker.config.cleanupFailedRun && sinker.runSizeLimit() > 0 {
		cleanupErr = sinker.cleanupUnpublishedRun(context.Background())
	}
	var drainErr error
	if sinker.pipe.enabled && sinker.pipe.result != nil {
		if sinker.workspace != nil {
			sinker.pipe.result.cancel()
		}
		drainErr = sinker.drainPipeline()
	}
	sinker.cleanupInMemoryStaged()
	if sinker.buf.buffers != nil {
		if sinker.buf.isOwner {
			// it's not safe to free a shared buffer
			sinker.buf.buffers.Close(sinker.mp)
		}

		sinker.buf.buffers = nil
	}
	for i := range sinker.result.tail {
		if sinker.result.tail[i] != nil {
			sinker.result.tail[i].Clean(sinker.mp)
			sinker.result.tail[i] = nil
		}
	}
	sinker.result.tail = nil
	if sinker.fSinker.executor != nil {
		sinker.fSinker.executor.Close()
		sinker.fSinker.executor = nil
	}
	sinker.fSinker.factory = nil
	sinker.mp = nil
	// Retain the failed cleanup's object references and file service for a
	// Close retry. DeletePersisted also retries them, but deletes returned
	// results as well. Buffers and arenas are released even on failure.
	sinker.pipe.result = nil
	if cleanupErr != nil {
		if drainErr != nil {
			return drainErr
		}
		return cleanupErr
	}
	sinker.staged.persisted = nil
	sinker.fs = nil
	return drainErr
}

// Reset discards all staged and result data without tearing down the sinker.
// It is safe to call after an aborted pipeline execution so that the next
// Write/Sync cycle starts from a clean state. The buf pool, file-sinker
// executor (and its arena), mpool, and fileservice references are all kept
// alive so they can be reused without reallocation.
func (sinker *Sinker) Reset() {
	if sinker.closed {
		return
	}
	if sinker.config.cleanupFailedRun && sinker.runSizeLimit() > 0 &&
		(len(sinker.staged.persisted) > 0 || sinker.pipe.result != nil) {
		if err := sinker.cleanupUnpublishedRun(context.Background()); err != nil {
			sinker.staged.aborted = true
			sinker.cleanupInMemoryStaged()
			return // Keep unpublished objects until a later retry succeeds.
		}
	}
	// Drain any in-flight pipeline jobs before clearing state, so pool
	// workers don't race with the cleanup below. Clearing pipe.result
	// ensures the next Write/Sync cycle gets a fresh pipelineResult and
	// doesn't inherit stale errors or persisted stats.
	if sinker.pipe.result != nil {
		if sinker.workspace != nil {
			sinker.pipe.result.cancel()
		}
		sinker.drainPipeline()
		sinker.pipe.result = nil
	}

	sinker.cleanupInMemoryStaged()
	sinker.staged.persisted = sinker.staged.persisted[:0]
	sinker.staged.aborted = false

	for i := range sinker.result.tail {
		if sinker.result.tail[i] != nil {
			sinker.result.tail[i].Clean(sinker.mp)
			sinker.result.tail[i] = nil
		}
	}
	sinker.result.tail = sinker.result.tail[:0]
	sinker.result.persisted = sinker.result.persisted[:0]

	if sinker.fSinker.executor != nil {
		sinker.fSinker.executor.Reset()
	}
}
