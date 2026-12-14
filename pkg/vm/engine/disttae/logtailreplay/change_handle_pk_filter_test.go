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

package logtailreplay

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

type replayReadRecorder struct {
	fileservice.FileService
	reads atomic.Int64
}

func (*replayReadRecorder) SupportsReadCancellation() bool {
	return true
}

func (fs *replayReadRecorder) Read(ctx context.Context, v *fileservice.IOVector) error {
	if len(v.Entries) > 1 {
		fs.reads.Add(1)
	}
	return fs.FileService.Read(ctx, v)
}

func writeReplayTestObject(t *testing.T, ctx context.Context, mp *mpool.MPool, mem fileservice.FileService, ts types.TS, keys ...int32) *objectio.ObjectEntry {
	t.Helper()
	writer := ioutil.ConstructWriter(0, []uint16{0, 1, objectio.SEQNUM_COMMITTS}, 0, true, false, mem)
	for i, key := range keys {
		b := batch.NewWithSize(3)
		b.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		b.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		b.Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
		require.NoError(t, vector.AppendFixed(b.Vecs[0], key, false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[1], int64(i+1), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[2], ts, false, mp))
		b.SetRowCount(1)
		_, err := writer.WriteBatch(b)
		b.Clean(mp)
		require.NoError(t, err)
	}
	_, _, err := writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.Stats()
	objectio.WithAppendable()(&stats)
	return &objectio.ObjectEntry{ObjectStats: stats}
}

func TestHistoricalChangesCoalescedReadsPreservePruning(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	mem, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer mem.Close(ctx)

	ts := types.BuildTS(100, 0)
	obj := writeReplayTestObject(t, ctx, mp, mem, ts, 11, 99, 11)
	key := int32(11)
	zm := index.NewZM(types.T_int32, 0)
	index.UpdateZM(zm, types.EncodeInt32(&key))
	filter := &engine.PKFilter{Segments: [][]byte{zm}}

	replay := func(ctx context.Context) int64 {
		fs := &replayReadRecorder{FileService: mem}
		changes := &ChangeHandler{pkFilter: filter, scheduler: tasks.NewParallelJobScheduler(LoadParallism)}
		defer changes.scheduler.Stop()
		handle := NewAObjectHandle(ctx, &baseHandle{changesHandle: changes}, false, ts, ts, []*objectio.ObjectEntry{obj}, fs, mp)
		require.NoError(t, handle.init(ctx, true))
		var payload []int64
		var commits []types.TS
		for {
			var b *batch.Batch
			err := handle.QuickNext(ctx, &b, mp)
			if moerr.IsMoErrCode(err, moerr.OkExpectedEOF) {
				break
			}
			require.NoError(t, err)
			payload = append(payload, vector.MustFixedColWithTypeCheck[int64](b.Vecs[1])...)
			commits = append(commits, vector.MustFixedColWithTypeCheck[types.TS](b.Vecs[2])...)
			b.Clean(mp)
		}
		require.Equal(t, []int64{1, 3}, payload)
		require.Equal(t, []types.TS{ts, ts}, commits)
		return fs.reads.Load()
	}

	individual := replay(ctx)
	coalesced := replay(engine.WithPKFilter(ctx, filter))
	require.Less(t, coalesced, individual, "separate reads covered the same physical byte range")
}

// The first object is ready to read. Delay metadata for the next object
// until its payload request starts, as a slow cold object lookup would.
type replayDispatchFS struct {
	fileservice.FileService
	firstObject, nextObject string
	firstRead               chan struct{}
	onFirstRead             sync.Once
}

func (*replayDispatchFS) SupportsReadCancellation() bool {
	return true
}

func (fs *replayDispatchFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if v.FilePath == fs.firstObject && len(v.Entries) > 1 {
		fs.onFirstRead.Do(func() { close(fs.firstRead) })
	}
	if v.FilePath == fs.nextObject && len(v.Entries) == 1 {
		select {
		case <-fs.firstRead:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fs.FileService.Read(ctx, v)
}

func TestHistoricalChangesSubmitFinishedObjectBeforePlanningNext(t *testing.T) {
	for _, tc := range []struct {
		name     string
		keys     []int32
		metadata bool
	}{
		{name: "single surviving block", keys: []int32{11, 99, 99}},
		{name: "finished group", keys: []int32{11, 99, 11}, metadata: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			mem, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer mem.Close(ctx)
			ts := types.BuildTS(100, 0)
			first := writeReplayTestObject(t, ctx, mp, mem, ts, tc.keys...)
			next := writeReplayTestObject(t, ctx, mp, mem, ts, 11)
			fs := &replayDispatchFS{
				FileService: mem,
				firstObject: first.ObjectName().String(),
				nextObject:  next.ObjectName().String(),
				firstRead:   make(chan struct{}),
			}
			zm := index.NewZM(types.T_int32, 0)
			pk := int32(11)
			index.UpdateZM(zm, types.EncodeInt32(&pk))
			filter := &engine.PKFilter{Segments: [][]byte{zm}, PrefetchObjectMeta: tc.metadata}
			ctx = engine.WithPKFilter(ctx, filter)
			changes := &ChangeHandler{pkFilter: filter, enableCommitTSBlockPrune: tc.metadata, scheduler: tasks.NewParallelJobScheduler(LoadParallism)}
			defer changes.scheduler.Stop()
			handle := NewAObjectHandle(ctx, &baseHandle{changesHandle: changes}, false, ts, ts, []*objectio.ObjectEntry{first, next}, fs, mp)
			require.NoError(t, handle.prefetch(ctx))
			for _, b := range handle.cache {
				b.Clean(mp)
			}
		})
	}
}

type replayReadFailureFS struct {
	fileservice.FileService
	slowMetadata    bool
	missingMetadata bool
	slowObject      string
	missingObject   string
	missingErr      error
	started         chan struct{}
	stopped         chan struct{}
}

func (*replayReadFailureFS) SupportsReadCancellation() bool {
	return true
}

func (fs *replayReadFailureFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	metadata := len(v.Entries) == 1
	switch {
	case v.FilePath == fs.slowObject && metadata == fs.slowMetadata:
		close(fs.started)
		<-ctx.Done()
		close(fs.stopped)
		return ctx.Err()
	case v.FilePath == fs.missingObject && metadata == fs.missingMetadata:
		select {
		case <-fs.started:
			return fs.missingErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fs.FileService.Read(ctx, v)
}

func TestHistoricalChangesCancelPendingReadsOnMissingFile(t *testing.T) {
	for _, tc := range []struct {
		name            string
		missingFirst    bool
		slowMetadata    bool
		missingMetadata bool
	}{
		{name: "missing block first", missingFirst: true},
		{name: "missing block second"},
		{name: "missing first object's metadata", slowMetadata: true, missingMetadata: true, missingFirst: true},
		{name: "missing second object's metadata", slowMetadata: true, missingMetadata: true},
		{name: "missing payload while later metadata is pending", slowMetadata: true, missingFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			mem, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer mem.Close(ctx)

			ts := types.BuildTS(100, 0)
			slow := writeReplayTestObject(t, ctx, mp, mem, ts, 11)
			missing := writeReplayTestObject(t, ctx, mp, mem, ts, 11)
			objects := []*objectio.ObjectEntry{slow, missing}
			if tc.slowMetadata {
				// The blocked read is speculative, later than the missing
				// object. A preceding valid plan must keep its replay order.
				objects = []*objectio.ObjectEntry{missing, slow}
				if !tc.missingFirst {
					first := writeReplayTestObject(t, ctx, mp, mem, ts, 11)
					objects = append([]*objectio.ObjectEntry{first}, objects...)
				}
			} else if tc.missingFirst {
				objects[0], objects[1] = objects[1], objects[0]
			}
			fs := &replayReadFailureFS{
				FileService:     mem,
				slowMetadata:    tc.slowMetadata,
				missingMetadata: tc.missingMetadata,
				slowObject:      slow.ObjectName().String(),
				missingObject:   missing.ObjectName().String(),
				missingErr:      moerr.NewFileNotFoundNoCtx(missing.ObjectName().String()),
				started:         make(chan struct{}),
				stopped:         make(chan struct{}),
			}
			zm := index.NewZM(types.T_int32, 0)
			pk := int32(11)
			index.UpdateZM(zm, types.EncodeInt32(&pk))
			filter := &engine.PKFilter{Segments: [][]byte{zm}, PrefetchObjectMeta: tc.slowMetadata}
			ctx = engine.WithPKFilter(ctx, filter)
			changes := &ChangeHandler{
				pkFilter:                 filter,
				enableCommitTSBlockPrune: tc.slowMetadata,
				scheduler:                tasks.NewParallelJobScheduler(LoadParallism),
			}
			defer changes.scheduler.Stop()
			handle := NewAObjectHandle(ctx, &baseHandle{changesHandle: changes}, false, ts, ts, objects, fs, mp)
			err = handle.init(ctx, true)
			require.NoError(t, ctx.Err(), "the caller must still be able to read the snapshot")
			require.ErrorIs(t, err, fs.missingErr)
			select {
			case <-fs.stopped:
			default:
				t.Fatal("replay returned before the canceled read finished")
			}
		})
	}
}

type replayUninterruptibleFS struct {
	fileservice.FileService
	object   string
	metadata bool
	started  chan struct{}
	release  chan struct{}
	onRead   sync.Once
}

func (fs *replayUninterruptibleFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if v.FilePath == fs.object && (len(v.Entries) == 1) == fs.metadata {
		fs.onRead.Do(func() { close(fs.started) })
		<-fs.release
	}
	return fs.FileService.Read(ctx, v)
}

func TestHistoricalChangesAvoidUninterruptibleReadAhead(t *testing.T) {
	for _, tc := range []struct {
		name         string
		blockedMeta  bool
		prefetchMeta bool
	}{
		{name: "later object metadata", blockedMeta: true, prefetchMeta: true},
		{name: "later object payload", prefetchMeta: true},
		{name: "later payload without metadata prefetch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			mem, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer mem.Close(ctx)

			ts := types.BuildTS(100, 0)
			first := writeReplayTestObject(t, ctx, mp, mem, ts, 11)
			later := writeReplayTestObject(t, ctx, mp, mem, ts.Next(), 11)
			filter := &engine.PKFilter{Segments: [][]byte{index.NewZM(types.T_int32, 0)}, PrefetchObjectMeta: tc.prefetchMeta}
			key := int32(11)
			index.UpdateZM(filter.Segments[0], types.EncodeInt32(&key))
			ctx = engine.WithPKFilter(ctx, filter)
			changes := &ChangeHandler{
				pkFilter:                 filter,
				enableCommitTSBlockPrune: true,
				scheduler:                tasks.NewParallelJobScheduler(LoadParallism),
			}
			defer changes.scheduler.Stop()
			fs := &replayUninterruptibleFS{
				FileService: mem,
				object:      later.ObjectName().String(),
				metadata:    tc.blockedMeta,
				started:     make(chan struct{}),
				release:     make(chan struct{}),
			}
			handle := NewAObjectHandle(ctx, &baseHandle{changesHandle: changes}, false, ts, ts.Next(),
				[]*objectio.ObjectEntry{first, later}, fs, mp)
			done := make(chan struct{})
			defer func() {
				close(fs.release)
				<-done
				for _, b := range handle.cache {
					b.Clean(mp)
				}
			}()
			go func() {
				err = handle.prefetch(ctx)
				close(done)
			}()
			select {
			case <-fs.started:
				t.Fatal("reading the first object waited on a later object")
			case <-ctx.Done():
				t.Fatal("the first object failed to make progress")
			case <-done:
				require.NoError(t, err)
			}
			require.NotEmpty(t, handle.cache)
			require.Equal(t, []types.TS{ts}, vector.MustFixedColWithTypeCheck[types.TS](handle.cache[0].Vecs[2]))
		})
	}
}

type replayWindowScheduler struct {
	schedule func(*tasks.Job)
}

func (s replayWindowScheduler) Schedule(job *tasks.Job) error {
	s.schedule(job)
	return nil
}

func (replayWindowScheduler) Stop() {}

func TestHistoricalChangesReturnMissingFileBeforeUninterruptibleReadAhead(t *testing.T) {
	for _, mode := range []string{"CN", "appendable window"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)

			ts := types.BuildTS(100, 0)
			first := writeReplayTestObject(t, ctx, mp, fs, ts, 11)
			later := writeReplayTestObject(t, ctx, mp, fs, ts.Next(), 11)
			objects := []*objectio.ObjectEntry{first, later}
			missing := moerr.NewFileNotFoundNoCtx(first.ObjectName().String())
			laterStarted := make(chan struct{})
			releaseLater := make(chan struct{})
			base := &baseHandle{changesHandle: &ChangeHandler{
				scheduler: replayWindowScheduler{schedule: func(job *tasks.Job) {
					if job.ID() == first.ObjectName().String() {
						job.DoneWithErr(missing)
						return
					}
					close(laterStarted)
					// Model an in-flight storage read that cannot be canceled.
					go func() {
						<-releaseLater
						job.DoneWithErr(context.Canceled)
					}()
				}},
			}}
			var prefetch func(context.Context) error
			if mode == "CN" {
				handle := NewCNObjectHandle(false, objects, fs, base, mp)
				defer handle.Close()
				prefetch = handle.prefetch
			} else {
				handle := NewAObjectHandle(ctx, base, false, ts, ts.Next(), objects, fs, mp)
				defer handle.Close()
				prefetch = handle.prefetch
			}

			done := make(chan struct{})
			defer func() {
				close(releaseLater)
				<-done
			}()
			go func() {
				err = prefetch(ctx)
				close(done)
			}()
			select {
			case <-laterStarted:
				t.Fatal("an unrelated uncancellable read blocked the missing-file error")
			case <-ctx.Done():
				t.Fatal("the missing-file error did not reach the caller")
			case <-done:
				require.ErrorIs(t, err, missing)
				require.NoError(t, ctx.Err(), "the caller can still read the snapshot")
			}
		})
	}
}

func TestHistoricalChangesReclaimAbortedWindows(t *testing.T) {
	for _, scenario := range []string{"canceled after final window", "appendable read failure", "CN read failure"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			mem, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer mem.Close(ctx)

			ts := types.BuildTS(100, 0)
			first := writeReplayTestObject(t, ctx, mp, mem, ts, 11)
			objects := []*objectio.ObjectEntry{first}
			canceled := scenario == "canceled after final window"
			if !canceled {
				objects = append(objects, writeReplayTestObject(t, ctx, mp, mem, ts, 12))
			}
			baseline := mp.CurrNB()
			payload := batch.NewWithSize(1)
			defer func() {
				if payload.RowCount() != 0 {
					payload.Clean(mp)
				}
			}()
			payload.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
			require.NoError(t, vector.AppendFixed(payload.Vecs[0], int32(12), false, mp))
			payload.SetRowCount(1)

			missing := moerr.NewFileNotFoundNoCtx(first.ObjectName().String())
			scheduler := replayWindowScheduler{schedule: func(job *tasks.Job) {
				if !canceled && job.ID() == first.ObjectName().String() {
					job.DoneWithErr(missing)
					return
				}
				job.DoneWithResult(&persistedBlockWindow{batch: payload, rows: 1, totalRows: 1})
				if canceled {
					cancel()
				}
			}}
			base := &baseHandle{changesHandle: &ChangeHandler{scheduler: scheduler}}
			fs := &replayReadRecorder{FileService: mem}
			if scenario == "CN read failure" {
				handle := NewCNObjectHandle(false, objects, fs, base, mp)
				defer handle.Close()
				require.ErrorIs(t, handle.prefetch(ctx), missing)
			} else {
				handle := NewAObjectHandle(ctx, base, false, ts, ts, objects, fs, mp)
				defer handle.Close()
				err := handle.prefetch(ctx)
				if canceled {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.ErrorIs(t, err, missing)
				}
			}
			require.Equal(t, baseline, mp.CurrNB(), "an aborted replay must release its loaded data")
		})
	}
}

func TestPersistedChangeWindowsCancelPendingReadsOnMissingFile(t *testing.T) {
	for _, tc := range []struct {
		name         string
		missingFirst bool
		appendable   bool
	}{
		{name: "CN object missing first", missingFirst: true},
		{name: "CN object missing second"},
		{name: "appendable object windows", appendable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			mem, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer mem.Close(t.Context())

			ts := types.BuildTS(100, 0)
			slow := writeReplayTestObject(t, t.Context(), mp, mem, ts, 11)
			missing := writeReplayTestObject(t, t.Context(), mp, mem, ts, 11)
			objects := []*objectio.ObjectEntry{slow, missing}
			if tc.missingFirst {
				objects[0], objects[1] = objects[1], objects[0]
			}
			fs := &replayReadFailureFS{
				FileService:   mem,
				slowObject:    slow.ObjectName().String(),
				missingObject: missing.ObjectName().String(),
				missingErr:    moerr.NewFileNotFoundNoCtx(missing.ObjectName().String()),
				started:       make(chan struct{}),
				stopped:       make(chan struct{}),
			}
			scheduler := tasks.NewParallelJobScheduler(LoadParallism)
			defer scheduler.Stop()
			base := &baseHandle{changesHandle: &ChangeHandler{scheduler: scheduler}}

			// The deadline bounds the unfixed code path. Cancellation must
			// leave the caller's context usable for the snapshot fallback.
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if tc.appendable {
				handle := NewAObjectHandle(ctx, base, false, ts, ts, objects, fs, mp)
				defer handle.Close()
				err = handle.prefetch(ctx)
			} else {
				handle := NewCNObjectHandle(false, objects, fs, base, mp)
				defer handle.Close()
				err = handle.prefetch(ctx)
			}
			require.NoError(t, ctx.Err())
			require.ErrorIs(t, err, fs.missingErr)
			select {
			case <-fs.stopped:
			default:
				t.Fatal("prefetch returned before the canceled read finished")
			}
		})
	}
}

// Tombstones store the deleted user PK at seqnum 1, independently of its
// position in the data schema. Both paths must prune the unrelated block, while
// an unfiltered consumer must still read both blocks.
func TestHistoricalChangesPKBlockPruning(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		tombstone, appendable bool
		clusterBy             bool
	}{
		{name: "data"},
		{name: "tombstone", tombstone: true},
		{name: "appendable data", appendable: true},
		{name: "appendable tombstone", tombstone: true, appendable: true},
		{name: "cluster-by data", clusterBy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName,
				fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(context.Background())

			const dataPKSeqnum = 17
			var writer *ioutil.BlockWriter
			switch {
			case tc.tombstone:
				writer = ioutil.ConstructTombstoneWriter(objectio.HiddenColumnSelection_CommitTS, fs)
			case tc.clusterBy:
				writer = ioutil.ConstructWriter(0,
					[]uint16{dataPKSeqnum, dataPKSeqnum + 1, objectio.SEQNUM_COMMITTS}, 1, false, false, fs)
			default:
				writer = ioutil.ConstructWriter(0,
					[]uint16{dataPKSeqnum, objectio.SEQNUM_COMMITTS}, 0, true, false, fs)
			}
			for _, key := range []int32{11, 99} {
				b := batch.NewWithSize(2)
				b.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
				require.NoError(t, vector.AppendFixed(b.Vecs[0], key, false, mp))
				b.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
				require.NoError(t, vector.AppendFixed(b.Vecs[1], types.BuildTS(100, 0), false, mp))
				if tc.clusterBy {
					clusterKey := vector.NewVec(types.T_int32.ToType(), mp)
					require.NoError(t, vector.AppendFixed(clusterKey, key+100, false, mp))
					b.Vecs = []*vector.Vector{b.Vecs[0], clusterKey, b.Vecs[1]}
				}
				if tc.tombstone {
					rowids := vector.NewVec(types.T_Rowid.ToType(), mp)
					require.NoError(t, vector.AppendFixed(rowids, types.Rowid{}, false, mp))
					b.Vecs = append([]*vector.Vector{rowids}, b.Vecs...)
				}
				b.SetRowCount(1)
				_, err = writer.WriteBatch(b)
				b.Clean(mp)
				require.NoError(t, err)
			}
			_, _, err = writer.Sync(context.Background())
			require.NoError(t, err)
			obj := &objectio.ObjectEntry{ObjectStats: writer.Stats(), CreateTime: types.BuildTS(110, 0)}
			if tc.appendable {
				objectio.WithAppendable()(&obj.ObjectStats)
			}
			zm := index.NewZM(types.T_int32, 0)
			requestedKey := int32(11)
			index.UpdateZM(zm, types.EncodeInt32(&requestedKey))

			for _, filtered := range []bool{false, true} {
				h := &AObjectHandle{
					p: &baseHandle{changesHandle: &ChangeHandler{
						primarySeqnum:            dataPKSeqnum,
						enableCommitTSBlockPrune: true,
						strictCommitTSBlockPrune: true,
					}},
					fs:          fs,
					isTombstone: tc.tombstone,
					start:       types.BuildTS(50, 0),
					end:         types.BuildTS(200, 0),
					blockPlans:  make(map[string]*aobjBlockPlan),
				}
				if filtered {
					h.p.changesHandle.pkFilter = &engine.PKFilter{
						Segments: [][]byte{zm}, PrimarySeqnum: dataPKSeqnum, ObjectZMIsPK: !tc.clusterBy,
					}
				}
				if tc.clusterBy && filtered {
					require.False(t, index.AnySegmentOverlaps(obj.SortKeyZoneMap(), h.p.changesHandle.pkFilter.Segments),
						"the cluster key is disjoint from the requested PK even though its physical type matches")
				}
				require.True(t, objectMayMatchPK(*obj, h.p.changesHandle.pkFilter, tc.tombstone),
					"object pruning must preserve the block containing the requested PK")
				read, err := h.shouldReadBlock(context.Background(), obj, 0)
				require.NoError(t, err)
				require.True(t, read, "the requested PK must remain readable")
				read, err = h.shouldReadBlock(context.Background(), obj, 1)
				require.NoError(t, err)
				require.Equal(t, !filtered, read, "only a filtered consumer may skip PK 99")
			}
		})
	}
}

func TestHistoricalChangesObjectPKPruning(t *testing.T) {
	requested := int32(11)
	other := int32(99)
	segment := index.NewZM(types.T_int32, 0)
	index.UpdateZM(segment, types.EncodeInt32(&requested))
	otherZM := index.NewZM(types.T_int32, 0)
	index.UpdateZM(otherZM, types.EncodeInt32(&other))
	filter := &engine.PKFilter{Segments: [][]byte{segment}, ObjectZMIsPK: true}
	for _, tc := range []struct {
		name      string
		zm        index.ZM
		filter    *engine.PKFilter
		tombstone bool
		wantRead  bool
	}{
		{name: "matching PK", zm: segment, filter: filter, wantRead: true},
		{name: "unrelated PK", zm: otherZM, filter: filter},
		{name: "unfiltered", zm: otherZM, wantRead: true},
		{name: "unknown object zonemap", zm: index.NewZM(types.T_int32, 0), filter: filter, wantRead: true},
		{name: "cluster-by is not the user PK", zm: otherZM,
			filter: &engine.PKFilter{Segments: [][]byte{segment}}, wantRead: true},
		{name: "tombstone sort key is not the user PK", zm: otherZM, filter: filter,
			tombstone: true, wantRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj := objectio.ObjectEntry{}
			require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&obj.ObjectStats, tc.zm))
			require.Equal(t, tc.wantRead, objectMayMatchPK(obj, tc.filter, tc.tombstone))
		})
	}
}

func TestCatalogCreationPrunesByDatabaseAndPhysicalID(t *testing.T) {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(42)
	packer.EncodeStringType([]byte("sales"))
	prefix := append([]byte(nil), packer.Bytes()...)
	packer.EncodeStringType([]byte("old_table_name"))
	matching := index.BuildZM(types.T_varchar, packer.Bytes())
	packer.Reset()
	packer.EncodeUint32(42)
	packer.EncodeStringType([]byte("other_db"))
	packer.EncodeStringType([]byte("old_table_name"))
	unrelated := index.BuildZM(types.T_varchar, packer.Bytes())

	const tableID = uint64(1234)
	filter := &engine.PKFilter{
		ObjectZMIsPK:    true,
		CatalogCreation: &engine.CatalogCreationLookup{TableID: tableID, DatabasePrefix: prefix},
	}
	var object objectio.ObjectEntry
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&object.ObjectStats, matching))
	require.True(t, objectMayMatchPK(object, filter, false))
	require.False(t, objectMayMatchPK(object, filter, true))
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&object.ObjectStats, unrelated))
	require.False(t, objectMayMatchPK(object, filter, false))
	unrelated.SetMaxTruncated()
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&object.ObjectStats, unrelated))
	require.True(t, objectMayMatchPK(object, filter, false))

	block := objectio.BuildBlockMeta(1)
	block.BlockHeader().SetMetaColumnCount(1)
	idColumn := block.MustGetColumn(catalog.MO_TABLES_REL_ID_IDX)
	require.True(t, replayBlockMayMatch(block, filter, 0))
	candidateID := tableID + 1
	idColumn.SetZoneMap(index.BuildZM(types.T_uint64, types.EncodeUint64(&candidateID)))
	require.False(t, replayBlockMayMatch(block, filter, 0))
	candidateID = tableID
	idColumn.SetZoneMap(index.BuildZM(types.T_uint64, types.EncodeUint64(&candidateID)))
	require.True(t, replayBlockMayMatch(block, filter, 0))
}

// Exercise the range-recovery constructor and actual object reads together:
// payload pruning must not erase the metadata needed to follow a replacement.
func TestHistoricalChangesPKFilterReplacementChain(t *testing.T) {
	for _, tc := range []struct {
		name                                           string
		cnPredecessor, coarsePredecessor               bool
		missingMetadata, missingFile, missingFollowing bool
	}{
		{name: "unknown appendable predecessor"},
		{name: "coarse appendable predecessor", coarsePredecessor: true},
		{name: "unknown CN predecessor", cnPredecessor: true},
		{name: "coarse CN predecessor", cnPredecessor: true, coarsePredecessor: true},
		{name: "missing successor metadata", missingMetadata: true},
		{name: "missing matching successor file", missingFile: true},
		{name: "disjoint intermediate still requires successor", missingFollowing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			write := func(key int32, create, commit int64) *objectio.ObjectEntry {
				t.Helper()
				writer := ioutil.ConstructWriter(0, []uint16{0, objectio.SEQNUM_COMMITTS}, 0, true, false, fs)
				b := batch.NewWithSize(2)
				b.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
				b.Vecs[1] = vector.NewVec(types.T_TS.ToType(), mp)
				require.NoError(t, vector.AppendFixed(b.Vecs[0], key, false, mp))
				require.NoError(t, vector.AppendFixed(b.Vecs[1], types.BuildTS(commit, 0), false, mp))
				b.SetRowCount(1)
				_, err := writer.WriteBatch(b)
				b.Clean(mp)
				require.NoError(t, err)
				_, _, err = writer.Sync(ctx)
				require.NoError(t, err)
				return &objectio.ObjectEntry{ObjectStats: writer.Stats(), CreateTime: types.BuildTS(create, 0)}
			}
			wanted := write(11, 2, 2)
			replacementKey := int32(99)
			if tc.missingFile {
				replacementKey = 11
			}
			replacement := write(replacementKey, 7, 3)
			predecessor := makeTestObjectEntry(t, 1, !tc.cnPredecessor, tc.cnPredecessor, types.BuildTS(3, 0))
			predecessor.DeleteTime = types.BuildTS(7, 0)
			if tc.coarsePredecessor {
				zm := index.NewZM(types.T_int32, 0)
				for _, key := range []int32{11, 99} {
					index.UpdateZM(zm, types.EncodeInt32(&key))
				}
				require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&predecessor.ObjectStats, zm))
			}
			if tc.missingFollowing {
				predecessor.DeleteTime = types.BuildTS(5, 0)
				replacement.CreateTime = types.BuildTS(5, 0)
				replacement.DeleteTime = types.BuildTS(7, 0)
			}
			if tc.missingFile {
				require.NoError(t, fs.Delete(ctx, replacement.ObjectName().String()))
			}
			state := NewPartitionState("", false, 1, false)
			state.start = types.BuildTS(8, 0)
			state.dataObjectsNameIndex.Set(*predecessor)
			state.dataObjectsNameIndex.Set(*wanted)
			if !tc.missingMetadata {
				state.dataObjectsNameIndex.Set(*replacement)
			}
			zm := index.NewZM(types.T_int32, 0)
			key := int32(11)
			index.UpdateZM(zm, types.EncodeInt32(&key))
			filter := &engine.PKFilter{
				Segments: [][]byte{zm}, PrimarySeqnum: 0, ObjectZMIsPK: true,
				PrefetchObjectMeta: true,
			}
			for _, filtered := range []bool{false, true} {
				readCtx := ctx
				if filtered {
					readCtx = engine.WithPKFilter(ctx, filter)
				}
				h, err := NewChangesHandlerWithPartitionStateRange(readCtx, state,
					types.BuildTS(1, 0), types.BuildTS(10, 0), false, CoarseMaxRow, 0, mp, fs)
				if tc.missingMetadata || tc.missingFile || tc.missingFollowing {
					require.Error(t, err, "filtering must not hide an unresolvable replacement")
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
					require.Nil(t, h)
					continue
				}
				require.NoError(t, err, "filtered=%t", filtered)
				type version struct {
					key int32
					ts  types.TS
				}
				var got []version
				for {
					data, tombstone, _, err := h.Next(readCtx, mp)
					require.NoError(t, err)
					require.Nil(t, tombstone)
					if data == nil {
						break
					}
					keys := vector.MustFixedColWithTypeCheck[int32](data.Vecs[0])
					commit := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[len(data.Vecs)-1])
					for i, key := range keys {
						got = append(got, version{key, commit[i]})
					}
					data.Clean(mp)
				}
				require.NoError(t, h.Close())
				want := []version{{11, types.BuildTS(2, 0)}}
				if !filtered {
					want = append(want, version{99, types.BuildTS(3, 0)})
				}
				require.ElementsMatch(t, want, got, "filtered=%t", filtered)
			}
		})
	}
}
