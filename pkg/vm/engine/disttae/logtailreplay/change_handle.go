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
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	goSort "sort"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/sort"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"go.uber.org/zap"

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
	r.batches.Clean(r.mp)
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
	if *bat == nil {
		*bat = batch.NewWithSize(0)
		(*bat).Attrs = append((*bat).Attrs, r.batches.Attrs...)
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

type CNObjectHandle struct {
	isTombstone        bool
	objectOffsetCursor int
	blkOffsetCursor    int
	objects            []*objectio.ObjectEntry
	fs                 fileservice.FileService
	mp                 *mpool.MPool
	base               *baseHandle

	cache []*batch.Batch
	blks  []types.Blockid
	TSs   []types.TS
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
	}
}
func (h *CNObjectHandle) prefetch(ctx context.Context) (err error) {
	t0 := time.Now()
	jobs := make([]*tasks.Job, 0)
	blks := make([]types.Blockid, 0)
	for i := 0; i < LoadParallism; i++ {
		if h.objectOffsetCursor >= len(h.objects) {
			break
		}
		entry := h.objects[h.objectOffsetCursor]
		stats := entry.ObjectStats
		blk := uint16(h.blkOffsetCursor)
		h.TSs = append(h.TSs, entry.CreateTime)
		blks = append(blks, objectio.NewBlockidWithObjectID(stats.ObjectName().ObjectId(), blk))
		job := prefetchObjects(ctx, uint32(h.blkOffsetCursor), h.fs, &stats, h.base.changesHandle.scheduler)
		jobs = append(jobs, job)
		h.blkOffsetCursor++
		if h.blkOffsetCursor >= int(stats.BlkCnt()) {
			h.blkOffsetCursor = 0
			h.objectOffsetCursor++
		}
	}
	for i, job := range jobs {
		res := job.GetResult()
		if res.Err != nil {
			err = res.Err
			if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
				logutil.Info("ChangesHandle-FileNotFound",
					zap.String("err", err.Error()))
			}
			h.base.changesHandle.readDuration += time.Since(t0)
			return
		}
		putJob(job)
		bat := res.Res.(*batch.Batch)
		h.cache = append(h.cache, bat)
		h.blks = append(h.blks, blks[i])
	}
	h.base.changesHandle.readDuration += time.Since(t0)
	return
}
func (h *CNObjectHandle) isEnd() bool {
	return h.objectOffsetCursor >= len(h.objects) && len(h.cache) == 0
}
func (h *CNObjectHandle) IsEmpty() bool {
	return len(h.objects) == 0
}
func (h *CNObjectHandle) Next(ctx context.Context, bat **batch.Batch, mp *mpool.MPool) (err error) {
	for !h.isEnd() {
		if len(h.cache) == 0 {
			err = h.prefetch(ctx)
			if err != nil {
				return
			}
		}
		if len(h.cache) == 0 {
			continue
		}
		data := h.cache[0]
		var blk *types.Blockid
		if len(h.blks) > 0 {
			blk = &h.blks[0]
		}
		ts := h.TSs[0]
		t0 := time.Now()
		if h.isTombstone {
			if err = updateCNTombstoneBatch(
				data,
				ts,
				blk,
				h.base.changesHandle.retainRowID,
				h.mp,
			); err != nil {
				return err
			}
		} else {
			if err = updateCNDataBatch(
				data,
				ts,
				blk,
				h.base.changesHandle.retainRowID,
				h.mp,
			); err != nil {
				return err
			}
		}
		if h.base.filterCatalogCreationRows(data, h.isTombstone) && data.RowCount() == 0 {
			h.consumeCachedBatch()
			data.Clean(h.mp)
			continue
		}
		h.base.changesHandle.updateDuration += time.Since(t0)
		t0 = time.Now()
		if *bat == nil {
			*bat = batch.NewWithSize(0)
			(*bat).Attrs = append((*bat).Attrs, data.Attrs...)
			for _, vec := range data.Vecs {
				newVec := vector.NewVec(*vec.GetType())
				if err != nil {
					return err
				}
				(*bat).Vecs = append((*bat).Vecs, newVec)
			}
		} else if !batchesShareAppendSchema(*bat, data) {
			return moerr.GetOkExpectedEOB()
		}
		h.consumeCachedBatch()
		srcLen := data.Vecs[0].Length()
		sels := make([]int64, srcLen)
		for j := 0; j < srcLen; j++ {
			sels[j] = int64(j)
		}
		for i, vec := range (*bat).Vecs {
			src := data.Vecs[i]
			vec.Union(src, sels, mp)
		}
		(*bat).SetRowCount((*bat).Vecs[0].Length())
		h.base.changesHandle.copyDuration += time.Since(t0)
		return nil
	}
	return moerr.GetOkExpectedEOF()
}

func (h *CNObjectHandle) consumeCachedBatch() {
	h.cache[0] = nil
	h.cache = h.cache[1:]
	if len(h.blks) > 0 {
		h.blks = h.blks[1:]
	}
	h.TSs = h.TSs[1:]
}

func (h *CNObjectHandle) QuickNext(ctx context.Context, data **batch.Batch, mp *mpool.MPool) (err error) {
	return h.Next(ctx, data, mp)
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
	blks               []types.Blockid
	p                  *baseHandle
	coalesceReads      bool

	// blockPlans caches block-level commit-ts overlap decisions for objects.
	// It is only populated when checkpoint-range mode enables block pruning.
	snapshotReadPolicy engine.SnapshotReadPolicy
	blockPlans         map[string]*aobjBlockPlan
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

type commitTSBlockNotEvaluableError struct {
	object string
}

func (e *commitTSBlockNotEvaluableError) Error() string {
	return fmt.Sprintf("commit-ts block metadata is not evaluable for object %s", e.object)
}

// IsCommitTSBlockNotEvaluable reports that exact range replay cannot recover
// row commit timestamps from a compacted TN object. Callers that require net
// visible-state semantics may rebuild the range from its boundary snapshots.
func IsCommitTSBlockNotEvaluable(err error) bool {
	var target *commitTSBlockNotEvaluableError
	return errors.As(err, &target)
}

func NewAObjectHandle(ctx context.Context, p *baseHandle, isTombstone bool, start, end types.TS, objects []*objectio.ObjectEntry, fs fileservice.FileService, mp *mpool.MPool) *AObjectHandle {
	snapshotReadPolicy := engine.SnapshotReadPolicyFromContext(ctx)
	handle := &AObjectHandle{
		snapshotReadPolicy: snapshotReadPolicy,
		isTombstone:        isTombstone,
		start:              start,
		end:                end,
		objects:            objects,
		fs:                 fs,
		mp:                 mp,
		p:                  p,
		cache:              make([]*batch.Batch, 0),
		blks:               make([]types.Blockid, 0),
		blockPlans:         make(map[string]*aobjBlockPlan),
		coalesceReads: engine.PKFilterFromContext(ctx) != nil ||
			snapshotReadPolicy == engine.SnapshotReadPolicyVisibleState,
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
		changes := h.p.changesHandle
		if metadata != nil && blk == 0 && changes.enableCommitTSBlockPrune &&
			changes.pkFilter != nil && changes.pkFilter.PrefetchObjectMeta && h.needsBlockPlan(obj) {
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
// method uses commit-ts zonemap to skip irrelevant blocks. When strict replay
// cannot determine commit timestamps, checkpoint consumers retain their
// history-gap recovery signal. Visible-state consumers can distinguish the
// missing metadata and reconstruct changes from their boundary snapshots.
// PK column zonemaps can also prune persisted data and tombstone blocks.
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
			if h.snapshotReadPolicy == engine.SnapshotReadPolicyVisibleState {
				return false, &commitTSBlockNotEvaluableError{object: obj.ObjectName().String()}
			}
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
	// Commit-ts is stored as the trailing hidden column when available.
	// Do not gate by max-seqnum here: merged/rewritten TN objects may expose
	// different seqnum layouts while still carrying valid commit-ts zonemap.
	commitCol := blk.ColumnMeta(metaColCnt - 1)
	base = fmt.Sprintf("%s tail_col_type=%d", base, commitCol.DataType())
	if commitCol.DataType() != uint8(types.T_TS) {
		return false, false, "tail_column_not_ts", base
	}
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
	t0 := time.Now()
	defer func() {
		h.p.changesHandle.readDuration += time.Since(t0)
	}()

	readCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var metadata aobjPlanPrefetch
	defer h.finishBlockPlanPrefetch(&metadata)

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
				bat, _, err := ioutil.LoadOneBlock(ctx, h.fs, loc, objectio.SchemaData)
				return &tasks.JobResult{Res: []*batch.Batch{bat}, Err: err}
			}
			batches, err := ioutil.LoadBlocks(ctx, h.fs, loc, ids, h.mp)
			return &tasks.JobResult{Res: batches, Err: err}
		})
		if err := h.p.changesHandle.scheduler.Schedule(job); err != nil {
			cancel(err)
			job.DoneWithErr(err)
		}
		jobs[i] = job
	}

	groupCount := 0
	for i := range blockIDs {
		if readCtx.Err() != nil {
			break
		}
		obj, blk, ok, targetErr := h.nextPrefetchTarget(readCtx, &metadata)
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
		if h.coalesceReads {
			if plan := h.blockPlans[obj.ObjectShortName().ShortString()]; plan != nil && int(blk) < len(plan.readRanges) {
				span = plan.readRanges[blk]
				lastInObject = int(blk) == plan.lastReadBlock
			}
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
		batches := res.Res.([]*batch.Batch)
		if readCtx.Err() != nil {
			for _, bat := range batches {
				bat.Clean(h.mp)
			}
			continue
		}
		group := groups[i]
		name := group.object.ObjectName()
		objID := name.ObjectId()
		for j, bat := range batches {
			h.cache = append(h.cache, bat)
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
		h.blks = h.blks[:blocksStart]
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			logutil.Info("ChangesHandle-FileNotFound", zap.String("err", err.Error()))
		}
	}
	return err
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
		var blk *types.Blockid
		if len(h.blks) > 0 {
			blk = &h.blks[0]
			h.blks = h.blks[1:]
		}
		t0 := time.Now()
		if h.isTombstone {
			if err = updateTombstoneBatch(h.currentBatch, h.start, h.end, h.p.skipTS, !h.quick, blk, h.p.changesHandle.retainRowID, h.mp); err != nil {
				return err
			}
		} else {
			if err = updateDataBatch(h.currentBatch, h.start, h.end, blk, h.p.changesHandle.retainRowID, h.mp); err != nil {
				return err
			}
		}
		h.p.filterCatalogCreationRows(h.currentBatch, h.isTombstone)
		h.p.changesHandle.updateDuration += time.Since(t0)
		h.batchLength = h.currentBatch.Vecs[0].Length()
		if h.batchLength > 0 {
			return
		}
		h.currentBatch.Clean(h.mp)
		h.currentBatch = nil
		h.rowOffsetCursor = 0
	}
}
func (h *AObjectHandle) isEnd() bool {
	return h.objectOffsetCursor >= len(h.objects) && len(h.cache) == 0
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
	if *bat == nil {
		*bat = batch.NewWithSize(len(h.currentBatch.Vecs))
		(*bat).Attrs = append((*bat).Attrs, h.currentBatch.Attrs...)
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

type baseHandle struct {
	aobjHandle     *AObjectHandle
	cnObjectHandle *CNObjectHandle
	inMemoryHandle *BatchHandle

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
	// Creation lookups use insert commits. Omitting tombstones also keeps
	// filterBatch from folding earlier versions of the same catalog row.
	if filter := changesHandle.pkFilter; tombstone && filter != nil && filter.CatalogCreation != nil {
		return NewBaseHandlerWithObjEntries(ctx, changesHandle, start, end, nil, nil, true, mp, fs)
	}
	p = &baseHandle{
		skipTS:        make(map[types.TS]struct{}),
		changesHandle: changesHandle,
	}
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
	p.inMemoryHandle = p.newBatchHandleWithRowIterator(
		ctx, rowIter, rowIterKind, pkFilterApplied, start, end, tombstone, mp,
	)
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
	err = p.inMemoryHandle.init(quick, mp)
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
	return p.aobjHandle.IsEmpty() && p.inMemoryHandle.IsEmpty() && p.cnObjectHandle.IsEmpty()
}

func (p *baseHandle) IsSmall() bool {
	if !p.cnObjectHandle.IsEmpty() {
		return false
	}
	count := p.aobjHandle.RowCount() + p.inMemoryHandle.Rows()
	return count < SmallBatchThreshold
}
func (p *baseHandle) Close() {
	if p == nil {
		return
	}
	if p.inMemoryHandle != nil {
		p.inMemoryHandle.Close()
	}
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
	inMemoryTS := p.inMemoryHandle.NextTS()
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
	err = p.cnObjectHandle.QuickNext(ctx, bat, mp)
	return
}
func (p *baseHandle) newBatchHandleWithRowIterator(
	ctx context.Context,
	iter RowsIter,
	iterKind string,
	pkFilterApplied bool,
	start, end types.TS,
	tombstone bool,
	mp *mpool.MPool,
) (h *BatchHandle) {
	bat := p.getBatchesFromRowIterator(iter, iterKind, pkFilterApplied, start, end, tombstone, mp)
	if bat == nil {
		return nil
	}
	h = NewRowHandle(bat, mp, p, ctx, tombstone)
	return
}
func (p *baseHandle) getBatchesFromRowIterator(
	iter RowsIter,
	iterKind string,
	pkFilterApplied bool,
	start, end types.TS,
	tombstone bool,
	mp *mpool.MPool,
) (bat *batch.Batch) {
	var scanned, tsMatched, emitted int
	var catalogLookup *engine.CatalogCreationLookup
	if filter := p.changesHandle.pkFilter; filter != nil {
		catalogLookup = filter.CatalogCreation
	}
	for iter.Next() {
		scanned++
		entry := iter.Entry()
		if checkTS(start, end, entry.Time) {
			tsMatched++
			if !entry.Deleted && !tombstone {
				if catalogLookup != nil {
					// The in-memory row begins with row ID and commit timestamp.
					ids := catalogTableIDVector(entry.Batch, 2+catalog.MO_TABLES_REL_ID_IDX)
					if ids != nil && (ids.IsNull(uint64(entry.Offset)) ||
						vector.GetFixedAtNoTypeCheck[uint64](ids, int(entry.Offset)) != catalogLookup.TableID) {
						continue
					}
				}
				fillInInsertBatch(&bat, entry, p.changesHandle.retainRowID, mp)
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
				emitted++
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
	return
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

// filterCatalogCreationRows narrows a persisted batch after its row layout
// and commit timestamp have been normalized.
func (p *baseHandle) filterCatalogCreationRows(bat *batch.Batch, tombstone bool) bool {
	filter := p.changesHandle.pkFilter
	if tombstone || filter == nil || filter.CatalogCreation == nil {
		return false
	}
	idx := catalog.MO_TABLES_REL_ID_IDX
	if len(bat.Vecs) > 0 && bat.Vecs[0] != nil && bat.Vecs[0].GetType().Oid == types.T_Rowid {
		idx++
	}
	ids := catalogTableIDVector(bat, idx)
	if ids == nil {
		return false
	}
	bat.SetRowCount(ids.Length())
	var discarded []int64
	for row := 0; row < ids.Length(); row++ {
		if ids.IsNull(uint64(row)) || vector.GetFixedAtNoTypeCheck[uint64](ids, row) != filter.CatalogCreation.TableID {
			discarded = append(discarded, int64(row))
		}
	}
	if len(discarded) != 0 {
		bat.Shrink(discarded, true)
	}
	return true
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

type ChangeHandler struct {
	isRecoveryMode  bool // Keep trailing deletes when the consumer may already hold the key.
	tombstoneHandle *baseHandle
	dataHandle      *baseHandle
	coarseMaxRow    int
	quick           bool
	primarySeqnum   int
	scheduler       tasks.JobScheduler
	mp              *mpool.MPool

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
	// debugLabel scopes temporary diagnostics to a single CollectChanges call chain.
	debugLabel string

	retainRowID bool

	LogThreshold time.Duration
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
// It is used only by snapshot-read policies that need exact range meaning after
// normal partition-state replay can no longer read older object files.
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
	stateStart := state.GetStart()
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
		mp:                       mp,
		scheduler:                tasks.NewParallelJobScheduler(LoadParallism),
		pkFilter:                 engine.PKFilterFromContext(ctx),
		isRecoveryMode:           engine.CollectChangesKeepTrailingDeletesFromContext(ctx),
		enableCommitTSBlockPrune: true,
		strictCommitTSBlockPrune: true,
		enableDeleteChainResolve: true,
		debugLabel:               engine.CollectChangesDebugLabelFromContext(ctx),
		retainRowID:              engine.RetainRowIDFromContext(ctx),
	}
	defer func() {
		if err != nil {
			if changeHandle != nil {
				_ = changeHandle.Close()
				changeHandle = nil
			}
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
		coarseMaxRow:   int(maxRow),
		start:          start,
		end:            end,
		fs:             fs,
		minTS:          start,
		skipDeletes:    skipDeletes,
		LogThreshold:   LogThreshold,
		primarySeqnum:  primarySeqnum,
		mp:             mp,
		scheduler:      tasks.NewParallelJobScheduler(LoadParallism),
		isRecoveryMode: isRecoveryMode || engine.CollectChangesKeepTrailingDeletesFromContext(ctx),
		pkFilter:       engine.PKFilterFromContext(ctx),
		debugLabel:     engine.CollectChangesDebugLabelFromContext(ctx),
		retainRowID:    engine.RetainRowIDFromContext(ctx),
	}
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
		coarseMaxRow:   int(maxRow),
		start:          start,
		end:            end,
		fs:             fs,
		minTS:          state.start,
		skipDeletes:    skipDeletes,
		LogThreshold:   LogThreshold,
		primarySeqnum:  primarySeqnum,
		mp:             mp,
		scheduler:      tasks.NewParallelJobScheduler(LoadParallism),
		isRecoveryMode: engine.CollectChangesKeepTrailingDeletesFromContext(ctx),
		pkFilter:       engine.PKFilterFromContext(ctx),
		debugLabel:     engine.CollectChangesDebugLabelFromContext(ctx),
		retainRowID:    engine.RetainRowIDFromContext(ctx),
	}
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
	if p.scheduler != nil {
		p.scheduler.Stop()
	}
	return nil
}
func (p *ChangeHandler) decideMode() {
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
	for {
		dataEnd := false
		tombstoneEnd := false
		err = p.dataHandle.QuickNext(ctx, &data, mp)
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
			dataEnd = true
			err = nil
		} else if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			if err = filterBatch(data, tombstone, p.primarySeqnum, p.skipDeletes, p.isRecoveryMode); err != nil {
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
			if err = filterBatch(data, tombstone, p.primarySeqnum, p.skipDeletes, p.isRecoveryMode); err != nil {
				return
			}
			return
		}
		if err != nil {
			return
		}
		if err = filterBatch(data, tombstone, p.primarySeqnum, p.skipDeletes, p.isRecoveryMode); err != nil {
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
// When isRecoveryMode is set by checkpoint recovery or an opted-in caller,
// keep the trailing DELETE of an insert-then-delete key that the consumer may
// already hold. In normal replay the pair has no net effect.
func filterBatch(data, tombstone *batch.Batch, primarySeqnum int, skipDeletes bool, isRecoveryMode bool) (err error) {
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

	dataRowsToDelete := make([]int64, 0)
	tombstoneRowsToDelete := make([]int64, 0)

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
				tombstoneRowsToDelete = append(tombstoneRowsToDelete, int64(row.row))
			} else {
				dataRowsToDelete = append(dataRowsToDelete, int64(row.row))
			}
		}
	}

	if len(tombstoneRowsToDelete) > 0 {
		slices.Sort(tombstoneRowsToDelete)
		tombstone.Shrink(tombstoneRowsToDelete, true)
	}
	if len(dataRowsToDelete) > 0 {
		slices.Sort(dataRowsToDelete)
		data.Shrink(dataRowsToDelete, true)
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
		if data != nil && data.RowCount() == 0 {
			data.Clean(p.mp)
			data = nil
		}
		if tombstone != nil && tombstone.RowCount() == 0 {
			tombstone.Clean(p.mp)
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
				if err = filterBatch(data, tombstone, p.primarySeqnum, p.skipDeletes, p.isRecoveryMode); err != nil {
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
				if err = filterBatch(data, tombstone, p.primarySeqnum, p.skipDeletes, p.isRecoveryMode); err != nil {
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
				if err = filterBatch(data, tombstone, p.primarySeqnum, p.skipDeletes, p.isRecoveryMode); err != nil {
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
			if err = filterBatch(data, tombstone, p.primarySeqnum, p.skipDeletes, p.isRecoveryMode); err != nil {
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

func applyTSFilterForBatch(bat *batch.Batch, sortIdx int, skipTS map[types.TS]struct{}, start, end types.TS) error {
	if bat == nil {
		return nil
	}
	if bat.Vecs[sortIdx].GetType().Oid != types.T_TS {
		panic(fmt.Sprintf("logic error, batch attrs %v, sort idx %d", bat.Attrs, sortIdx))
	}
	commitTSs := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[sortIdx])
	deletes := make([]int64, 0)
	for i, ts := range commitTSs {
		if ts.LT(&start) || ts.GT(&end) {
			deletes = append(deletes, int64(i))
		} else {
			if skipTS != nil {
				_, ok := skipTS[ts]
				if ok {
					deletes = append(deletes, int64(i))
				}
			}
		}
	}
	for _, vec := range bat.Vecs {
		vec.Shrink(deletes, true)
	}
	return nil
}
func sortBatch(bat *batch.Batch, sortIdx int, mp *mpool.MPool) error {
	if bat == nil {
		return nil
	}
	if bat.Vecs[sortIdx].GetType().Oid != types.T_TS {
		panic(fmt.Sprintf("logic error, batch attrs %v, sort idx %d", bat.Attrs, sortIdx))
	}
	sortedIdx := make([]int64, bat.Vecs[0].Length())
	for i := 0; i < len(sortedIdx); i++ {
		sortedIdx[i] = int64(i)
	}
	sort.Sort(false, false, true, sortedIdx, bat.Vecs[sortIdx])
	for i := 0; i < len(bat.Vecs); i++ {
		err := bat.Vecs[i].Shuffle(sortedIdx, mp)
		if err != nil {
			return err
		}
	}
	return nil
}

//func checkObjectEntry(entry *ObjectEntry, start, end types.TS) bool {
//	if entry.GetAppendable() {
//		if entry.CreateTime.GT(&end) {
//			return false
//		}
//		if !entry.DeleteTime.IsEmpty() && entry.DeleteTime.LT(&start) {
//			return false
//		}
//		return true
//	} else {
//		if !entry.ObjectStats.GetCNCreated() {
//			return false
//		}
//		return entry.CreateTime.GE(&start) && entry.DeleteTime.LE(&end)
//	}
//}

func newDataBatchWithBatch(src *batch.Batch, retainRowID bool) (data *batch.Batch) {
	data = batch.NewWithSize(0)
	if retainRowID {
		data.Attrs = append(data.Attrs, catalog.Row_ID)
		data.Vecs = append(data.Vecs, vector.NewVec(types.T_Rowid.ToType()))
	}
	data.Attrs = append(data.Attrs, src.Attrs[2:]...)
	for _, vec := range src.Vecs {
		if vec.GetType().Oid == types.T_Rowid || vec.GetType().Oid == types.T_TS {
			continue
		}
		newVec := vector.NewVec(*vec.GetType())
		data.Vecs = append(data.Vecs, newVec)
	}
	data.Attrs = append(data.Attrs, objectio.DefaultCommitTS_Attr)
	newVec := vector.NewVec(types.T_TS.ToType())
	data.Vecs = append(data.Vecs, newVec)
	return
}

func appendFromEntry(src, vec *vector.Vector, offset int, mp *mpool.MPool) {
	if src.IsNull(uint64(offset)) {
		vector.AppendAny(vec, nil, true, mp)
	} else {
		var val any
		switch vec.GetType().Oid {
		case types.T_bool:
			val = vector.GetFixedAtNoTypeCheck[bool](src, offset)
		case types.T_bit:
			val = vector.GetFixedAtNoTypeCheck[uint64](src, offset)
		case types.T_int8:
			val = vector.GetFixedAtNoTypeCheck[int8](src, offset)
		case types.T_int16:
			val = vector.GetFixedAtNoTypeCheck[int16](src, offset)
		case types.T_int32:
			val = vector.GetFixedAtNoTypeCheck[int32](src, offset)
		case types.T_int64:
			val = vector.GetFixedAtNoTypeCheck[int64](src, offset)
		case types.T_uint8:
			val = vector.GetFixedAtNoTypeCheck[uint8](src, offset)
		case types.T_uint16:
			val = vector.GetFixedAtNoTypeCheck[uint16](src, offset)
		case types.T_uint32:
			val = vector.GetFixedAtNoTypeCheck[uint32](src, offset)
		case types.T_uint64:
			val = vector.GetFixedAtNoTypeCheck[uint64](src, offset)
		case types.T_decimal64:
			val = vector.GetFixedAtNoTypeCheck[types.Decimal64](src, offset)
		case types.T_decimal128:
			val = vector.GetFixedAtNoTypeCheck[types.Decimal128](src, offset)
		case types.T_decimal256:
			val = vector.GetFixedAtNoTypeCheck[types.Decimal256](src, offset)
		case types.T_uuid:
			val = vector.GetFixedAtNoTypeCheck[types.Uuid](src, offset)
		case types.T_float32:
			val = vector.GetFixedAtNoTypeCheck[float32](src, offset)
		case types.T_float64:
			val = vector.GetFixedAtNoTypeCheck[float64](src, offset)
		case types.T_date:
			val = vector.GetFixedAtNoTypeCheck[types.Date](src, offset)
		case types.T_year:
			val = vector.GetFixedAtNoTypeCheck[types.MoYear](src, offset)
		case types.T_time:
			val = vector.GetFixedAtNoTypeCheck[types.Time](src, offset)
		case types.T_datetime:
			val = vector.GetFixedAtNoTypeCheck[types.Datetime](src, offset)
		case types.T_timestamp:
			val = vector.GetFixedAtNoTypeCheck[types.Timestamp](src, offset)
		case types.T_enum:
			val = vector.GetFixedAtNoTypeCheck[types.Enum](src, offset)
		case types.T_TS:
			val = vector.GetFixedAtNoTypeCheck[types.TS](src, offset)
		case types.T_Rowid:
			val = vector.GetFixedAtNoTypeCheck[types.Rowid](src, offset)
		case types.T_Blockid:
			val = vector.GetFixedAtNoTypeCheck[types.Blockid](src, offset)
		case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary, types.T_json, types.T_blob, types.T_text,
			types.T_array_float32, types.T_array_float64,
			types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8,
			types.T_datalink, types.T_geometry, types.T_geometry32:
			val = src.GetBytesAt(offset)
		default:
			//return vector.ErrVecTypeNotSupport
			panic(any("No Support"))
		}
		vector.AppendAny(vec, val, false, mp)
	}

}

func fillInInsertBatch(bat **batch.Batch, entry *RowEntry, retainRowID bool, mp *mpool.MPool) {
	if *bat == nil {
		(*bat) = newDataBatchWithBatch(entry.Batch, retainRowID)
	}
	dstOffset := 0
	if retainRowID {
		appendFromEntry(entry.Batch.Vecs[0], (*bat).Vecs[0], int(entry.Offset), mp)
		dstOffset = 1
	}
	for i, vec := range entry.Batch.Vecs {
		if vec.GetType().Oid == types.T_Rowid || vec.GetType().Oid == types.T_TS {
			continue
		}
		appendFromEntry(vec, (*bat).Vecs[i-2+dstOffset], int(entry.Offset), mp)
	}
	appendFromEntry(entry.Batch.Vecs[1], (*bat).Vecs[len((*bat).Vecs)-1], int(entry.Offset), mp)

}
func fillInDeleteBatch(bat **batch.Batch, entry *RowEntry, retainRowID bool, mp *mpool.MPool) {
	pkVec := entry.Batch.Vecs[2]
	if *bat == nil {
		vecCnt := 2
		attrs := []string{objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}
		if retainRowID {
			vecCnt = 3
			attrs = []string{catalog.Row_ID, objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}
		}
		(*bat) = batch.NewWithSize(vecCnt)
		(*bat).SetAttributes(attrs)
		if retainRowID {
			(*bat).Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
			(*bat).Vecs[1] = vector.NewVec(*pkVec.GetType())
			(*bat).Vecs[2] = vector.NewVec(types.T_TS.ToType())
		} else {
			(*bat).Vecs[0] = vector.NewVec(*pkVec.GetType())
			(*bat).Vecs[1] = vector.NewVec(types.T_TS.ToType())
		}
	}
	pkIdx := 0
	tsIdx := 1
	if retainRowID {
		appendFromEntry(entry.Batch.Vecs[0], (*bat).Vecs[0], int(entry.Offset), mp)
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

func prefetchObjects(
	ctx context.Context,
	blockID uint32,
	fs fileservice.FileService,
	stats *objectio.ObjectStats,
	scheduler tasks.JobScheduler) (job *tasks.Job) {
	job = getJob(
		ctx,
		stats.ObjectName().String(),
		JTCDCLoad,
		func(ctx context.Context) (res *tasks.JobResult) {
			loc := stats.BlockLocation(uint16(blockID), 8192)
			bat, _, err := ioutil.LoadOneBlock(
				ctx,
				fs,
				loc,
				objectio.SchemaData,
			)
			res = &tasks.JobResult{}
			if err != nil {
				res.Err = err
			} else {
				res.Res = bat
			}
			return
		},
	)
	scheduler.Schedule(job)
	return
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
		if len(bat.Attrs) == len(origVecs) {
			rebuiltAttrs := make([]string, 0, len(rebuiltVecs))
			rebuiltAttrs = append(rebuiltAttrs, catalog.Row_ID)
			for i, attr := range bat.Attrs {
				if i == firstRowIDIdx {
					continue
				}
				if origVecs[i] != nil && origVecs[i].GetType().Oid == types.T_Rowid {
					continue
				}
				rebuiltAttrs = append(rebuiltAttrs, attr)
			}
			bat.Attrs = rebuiltAttrs
		}
		return nil
	}
	rowIDVec := vector.NewVec(types.T_Rowid.ToType())
	for i := 0; i < bat.RowCount(); i++ {
		if err := vector.AppendFixed(rowIDVec, types.NewRowid(blk, uint32(i)), false, mp); err != nil {
			rowIDVec.Free(mp)
			return err
		}
	}
	bat.Vecs = append([]*vector.Vector{rowIDVec}, bat.Vecs...)
	if len(bat.Attrs) == len(bat.Vecs)-1 {
		bat.Attrs = append([]string{catalog.Row_ID}, bat.Attrs...)
	}
	return nil
}

func updateTombstoneBatch(bat *batch.Batch, start, end types.TS, skipTS map[types.TS]struct{}, sort bool, blk *types.Blockid, retainRowID bool, mp *mpool.MPool) error {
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
		bat.Attrs = []string{
			catalog.Row_ID,
			objectio.TombstoneAttr_PK_Attr,
			objectio.DefaultCommitTS_Attr,
		}
		applyTSFilterForBatch(bat, 2, skipTS, start, end)
	} else {
		if rowIDVec != nil {
			rowIDVec.Free(mp)
		}
		bat.Vecs = []*vector.Vector{pkVec, commitTSVec}
		bat.Attrs = []string{
			objectio.TombstoneAttr_PK_Attr,
			objectio.DefaultCommitTS_Attr}
		applyTSFilterForBatch(bat, 1, skipTS, start, end)
	}
	if sort {
		sortIdx := len(bat.Vecs) - 1
		return sortBatch(bat, sortIdx, mp)
	}
	return nil
}
func updateDataBatch(bat *batch.Batch, start, end types.TS, blk *types.Blockid, retainRowID bool, mp *mpool.MPool) error {
	if retainRowID {
		if err := prependRowIDVectorIfNeeded(bat, blk, mp); err != nil {
			return err
		}
	}
	filteredVecs := make([]*vector.Vector, 0, len(bat.Vecs))
	var commitTSVec *vector.Vector
	rebuildAttrs := len(bat.Attrs) == len(bat.Vecs)
	filteredAttrs := make([]string, 0, len(bat.Attrs))
	var commitTSAttr string

	for i, vec := range bat.Vecs {
		switch vec.GetType().Oid {
		case types.T_Rowid:
			if retainRowID {
				filteredVecs = append(filteredVecs, vec)
				if rebuildAttrs {
					filteredAttrs = append(filteredAttrs, bat.Attrs[i])
				}
			} else {
				vec.Free(mp)
			}
		case types.T_TS:
			commitTSVec = vec
			if rebuildAttrs {
				commitTSAttr = bat.Attrs[i]
			}
		default:
			filteredVecs = append(filteredVecs, vec)
			if rebuildAttrs {
				filteredAttrs = append(filteredAttrs, bat.Attrs[i])
			}
		}
	}
	if commitTSVec != nil {
		filteredVecs = append(filteredVecs, commitTSVec)
		if rebuildAttrs {
			if commitTSAttr == "" {
				commitTSAttr = objectio.DefaultCommitTS_Attr
			}
			filteredAttrs = append(filteredAttrs, commitTSAttr)
		}
	}
	bat.Vecs = filteredVecs
	if rebuildAttrs {
		bat.Attrs = filteredAttrs
	}
	applyTSFilterForBatch(bat, len(bat.Vecs)-1, nil, start, end)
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
		bat.Attrs = []string{catalog.Row_ID, objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}
	} else {
		bat.Vecs = []*vector.Vector{pk, commitTS}
		bat.Attrs = []string{objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}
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
			if len(bat.Attrs) == len(bat.Vecs)+1 {
				bat.Attrs = append(bat.Attrs[:i], bat.Attrs[i+1:]...)
			}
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
	if len(bat.Attrs) == len(bat.Vecs)-1 {
		bat.Attrs = append(bat.Attrs, objectio.DefaultCommitTS_Attr)
	}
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
