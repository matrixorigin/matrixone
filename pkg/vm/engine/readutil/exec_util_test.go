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

package readutil

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func filterTestObject(t *testing.T, id byte) objectio.ObjectStats {
	t.Helper()
	objID := types.Objectid{id}
	stats := objectio.NewObjectStatsWithObjectID(&objID, false, true, true)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 2))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, objectio.BlockMaxRows+1))
	return *stats
}

func TestFilterObjectsUncommittedOwnership(t *testing.T) {
	uncommitted := filterTestObject(t, 11)
	extra := filterTestObject(t, 22)
	committed := filterTestObject(t, 33)
	node := &plan.Node{Stats: plan2.DefaultStats()}
	node.Stats.HashmapStats.ShuffleType = plan.ShuffleType_Hash

	for _, cnCount := range []int32{1, 2, 3} {
		t.Run(fmt.Sprintf("cn-count=%d", cnCount), func(t *testing.T) {
			owner := int32(plan2.SimpleCharHashToRange(uncommitted.ObjectName().ObjectId()[:], uint64(cnCount)))
			localCN := (owner + 1) % cnCount
			seen := make(map[types.Blockid]int)
			for cn := int32(0); cn < cnCount; cn++ {
				rsp := &engine.RangesShuffleParam{Node: node, CNCNT: cnCount, CNIDX: cn, IsLocalCN: cn == localCN}
				var workspace []objectio.ObjectStats
				if cn == localCN {
					workspace = []objectio.ObjectStats{uncommitted}
					if cnCount > 1 {
						require.True(t, plan2.ShouldSkipObjByShuffle(rsp, &uncommitted), "must exercise a different object's bucket")
					}
				}
				nextCalled := false
				next := func() (objectio.ObjectStats, error) {
					if nextCalled {
						return objectio.ZeroObjectStats, ErrNoMore
					}
					nextCalled = true
					return committed, nil
				}
				var blocks objectio.BlockInfoSlice
				_, _, _, _, _, _, _, _, err := FilterObjects(
					context.Background(), engine.RangesParam{Rsp: rsp}, nil, nil, nil, nil, nil,
					next, workspace, []objectio.ObjectStats{extra}, &blocks, false, nil, nil,
				)
				require.NoError(t, err)
				var want []types.Blockid
				for i, obj := range []objectio.ObjectStats{uncommitted, extra, committed} {
					if (i == 0 && cn != localCN) || (i != 0 && plan2.ShouldSkipObjByShuffle(rsp, &obj)) {
						continue
					}
					for blk := uint16(0); blk < 2; blk++ {
						want = append(want, obj.ConstructBlockInfo(blk).BlockID)
					}
				}
				var got []types.Blockid
				for i := 0; i < blocks.Len(); i++ {
					id := blocks.Get(i).BlockID
					got = append(got, id)
					seen[id]++
				}
				require.Equal(t, want, got)
			}
			require.Len(t, seen, 6)
			for _, count := range seen {
				require.Equal(t, 1, count, "every block must have exactly one reader")
			}
		})
	}
}

func TestFilterObjectsUncommittedStillFiltered(t *testing.T) {
	obj := filterTestObject(t, 11)
	node := &plan.Node{Stats: plan2.DefaultStats()}
	owner := int32(plan2.SimpleCharHashToRange(obj.ObjectName().ObjectId()[:], 2))
	rsp := &engine.RangesShuffleParam{Node: node, CNCNT: 2, CNIDX: 1 - owner, IsLocalCN: true}
	require.True(t, plan2.ShouldSkipObjByShuffle(rsp, &obj))
	wantErr := errors.New("filter failed")
	for _, tc := range []struct {
		name string
		keep bool
		err  error
	}{
		{name: "match", keep: true},
		{name: "reject"},
		{name: "error", err: wantErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			filter := func(stats *objectio.ObjectStats) (bool, error) {
				calls++
				require.Equal(t, obj, *stats)
				return tc.keep, tc.err
			}
			var blocks objectio.BlockInfoSlice
			_, _, _, _, _, _, _, _, err := FilterObjects(
				context.Background(), engine.RangesParam{Rsp: rsp}, filter, nil, nil, nil, nil,
				nil, []objectio.ObjectStats{obj}, nil, &blocks, false, nil, nil,
			)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, 1, calls)
			want := 0
			if tc.keep {
				want = 2
			}
			require.Equal(t, want, blocks.Len())
		})
	}
}

func TestMetadataOnlyLoadReportsCacheMiss(t *testing.T) {
	stats := filterTestObject(t, 181)
	load := loadMetadataOnlyOpFactory(nil)
	meta, bf, err := load(context.Background(), &stats, nil, nil, true)
	require.ErrorIs(t, err, errMetadataCacheMiss)
	require.Nil(t, meta)
	require.Nil(t, bf)
}

func TestFilterObjectsLoadsOnlyCacheMissesAndPreservesOrder(t *testing.T) {
	objects := []objectio.ObjectStats{
		filterTestObject(t, 1), filterTestObject(t, 2),
		filterTestObject(t, 3), filterTestObject(t, 4),
	}
	var probes []byte
	var reads atomic.Int32
	partial := objectio.BloomFilter{23}
	load := func(_ context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, bf objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
		id := stats.ObjectName().ObjectId()[0]
		if cacheOnly {
			probes = append(probes, id)
			if id == 2 {
				return nil, partial, errMetadataCacheMiss
			}
			return nil, nil, nil
		}
		reads.Add(1)
		if id != 2 || len(bf) != 1 || bf[0] != partial[0] {
			return nil, nil, fmt.Errorf("unexpected storage load for object %d with partial bloom filter %v", id, bf)
		}
		return nil, bf, nil
	}
	var blocks objectio.BlockInfoSlice
	_, loads, _, _, _, _, _, _, err := FilterObjects(
		context.Background(), engine.RangesParam{}, nil, load, nil, nil, nil,
		nil, nil, objects, &blocks, false, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2, 3, 4}, probes)
	require.Equal(t, int32(1), reads.Load())
	require.Equal(t, len(objects), loads)
	require.Equal(t, 2*len(objects), blocks.Len())
	for i := range objects {
		for block := uint16(0); block < 2; block++ {
			require.Equal(t, objects[i].ConstructBlockInfo(block).BlockID, blocks.Get(i*2+int(block)).BlockID)
		}
	}
}

func TestFilterObjectsLoadsMetadataConcurrentlyInOrder(t *testing.T) {
	objects := make([]objectio.ObjectStats, 20)
	for i := range objects {
		objects[i] = filterTestObject(t, byte(i+1))
	}
	started := make(chan struct{}, len(objects))
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	var active, peak atomic.Int32
	load := func(ctx context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
		if cacheOnly {
			return nil, nil, errMetadataCacheMiss
		}
		current := active.Add(1)
		for old := peak.Load(); current > old && !peak.CompareAndSwap(old, current); old = peak.Load() {
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			active.Add(-1)
			return nil, nil, ctx.Err()
		}
		active.Add(-1)
		return nil, nil, nil
	}
	var blocks objectio.BlockInfoSlice
	done := make(chan error, 1)
	go func() {
		_, _, _, _, _, _, _, _, err := FilterObjects(
			context.Background(), engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		done <- err
	}()
	for i := 0; i < 16; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("metadata loads did not start concurrently")
		}
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("metadata batch did not finish")
	}
	require.Equal(t, int32(16), peak.Load())
	require.Equal(t, 40, blocks.Len())
	for i := range objects {
		for blk := uint16(0); blk < 2; blk++ {
			require.Equal(t, objects[i].ConstructBlockInfo(blk).BlockID, blocks.Get(i*2+int(blk)).BlockID)
		}
	}
}

func TestFilterObjectsCancelsPeerMetadataLoadsOnError(t *testing.T) {
	objects := make([]objectio.ObjectStats, 16)
	for i := range objects {
		objects[i] = filterTestObject(t, byte(i+1))
	}
	started := make(chan struct{}, len(objects))
	releaseFailure := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseFailure) }) })
	wantErr := errors.New("metadata read failed")
	var active atomic.Int32
	load := func(ctx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
		if cacheOnly {
			return nil, nil, errMetadataCacheMiss
		}
		active.Add(1)
		defer active.Add(-1)
		started <- struct{}{}
		if stats.ObjectName().ObjectId()[0] == 1 {
			select {
			case <-releaseFailure:
				return nil, nil, wantErr
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	var blocks objectio.BlockInfoSlice
	done := make(chan error, 1)
	go func() {
		_, _, _, _, _, _, _, _, err := FilterObjects(
			context.Background(), engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		done <- err
	}()
	for range objects {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("metadata loads did not start")
		}
	}
	releaseOnce.Do(func() { close(releaseFailure) })
	select {
	case err := <-done:
		require.ErrorIs(t, err, wantErr)
	case <-time.After(5 * time.Second):
		t.Fatal("peer metadata loads were not canceled")
	}
	require.Zero(t, active.Load())
	require.Zero(t, blocks.Len())
}

func TestFilterObjectsContainsMetadataLoadPanic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2), filterTestObject(t, 3)}
	peerStarted := make(chan struct{})
	peerExited := make(chan error, 1)
	load := func(ctx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
		id := stats.ObjectName().ObjectId()[0]
		if cacheOnly {
			if id == 3 {
				return nil, nil, nil
			}
			return nil, nil, errMetadataCacheMiss
		}
		if id == 1 {
			select {
			case <-peerStarted:
				panic("metadata loader panic")
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		close(peerStarted)
		<-ctx.Done()
		peerExited <- ctx.Err()
		return nil, nil, ctx.Err()
	}

	var blocks objectio.BlockInfoSlice
	_, _, _, _, _, _, _, _, err := FilterObjects(
		ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
		nil, nil, objects, &blocks, false, nil, nil,
	)
	require.ErrorContains(t, err, "metadata loader panic")
	require.NoError(t, ctx.Err())
	select {
	case err := <-peerExited:
		require.ErrorIs(t, err, context.Canceled)
	default:
		t.Fatal("FilterObjects returned before its peer load exited")
	}
	require.Zero(t, blocks.Len())
}

func TestFilterObjectsReturnsCancellationDuringConsumption(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cacheHit bool
		count    int
	}{
		{name: "before later objects in final batch", count: 2},
		{name: "during last object in final batch", count: 1},
		{name: "during inline cache hit", count: 1, cacheHit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("canceled during object filtering")
			objects := make([]objectio.ObjectStats, tc.count)
			for i := range objects {
				objects[i] = filterTestObject(t, byte(i+1))
			}
			load := func(_ context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
				if cacheOnly && !tc.cacheHit {
					return nil, nil, errMetadataCacheMiss
				}
				return nil, nil, nil
			}
			consumed := 0
			filter := func(objectio.ObjectMeta, objectio.BloomFilter) (bool, error) {
				consumed++
				cancel(cause)
				return false, nil
			}
			var blocks objectio.BlockInfoSlice
			_, _, _, _, _, _, _, _, err := FilterObjects(
				ctx, engine.RangesParam{}, nil, load, filter, nil, nil,
				nil, nil, objects, &blocks, false, nil, nil,
			)
			require.ErrorIs(t, err, cause)
			require.Equal(t, 1, consumed)
			require.Zero(t, blocks.Len())
		})
	}
}

func TestFilterObjectsLastBatchContextCauseAndPartialFailure(t *testing.T) {
	customCause := errors.New("parent query canceled with custom cause")

	t.Run("last batch cache-hit checks parent cause before consuming", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2)}
		var loads atomic.Int32
		load := func(_ context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			loads.Add(1)
			cancel(customCause)
			// Cache-hit loader ignores ctx and returns nil.
			return nil, nil, nil
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, customCause)
		require.Equal(t, int32(2), loads.Load())
		require.Zero(t, blocks.Len())
	})

	t.Run("last batch canceled after enumeration skips load and returns cause", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2)}
		idx := 0
		next := func() (objectio.ObjectStats, error) {
			if idx < len(objects) {
				obj := objects[idx]
				idx++
				return obj, nil
			}
			cancel(customCause)
			return objectio.ZeroObjectStats, ErrNoMore
		}
		var loads atomic.Int32
		load := func(_ context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			loads.Add(1)
			return nil, nil, nil
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			next, nil, nil, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, customCause)
		require.Zero(t, loads.Load())
		require.Zero(t, blocks.Len())
	})

	t.Run("generic ctx.Err from dedup miss does not mask parent cause", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2)}
		load := func(loadCtx context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			cancel(customCause)
			<-loadCtx.Done()
			// Simulate dedupLoad returning generic loadCtx.Err() (context.Canceled).
			return nil, nil, loadCtx.Err()
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, customCause)
		require.Zero(t, blocks.Len())
	})

	t.Run("partial batch preserves real storage error", func(t *testing.T) {
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2), filterTestObject(t, 3)}
		storageErr := errors.New("s3 object metadata io failure")
		started := make(chan struct{}, len(objects))
		release := make(chan struct{})
		load := func(loadCtx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			started <- struct{}{}
			if stats.ObjectName().ObjectId()[0] == 2 {
				<-release
				return nil, nil, storageErr
			}
			<-loadCtx.Done()
			return nil, nil, loadCtx.Err()
		}
		var blocks objectio.BlockInfoSlice
		done := make(chan error, 1)
		go func() {
			_, _, _, _, _, _, _, _, err := FilterObjects(
				context.Background(), engine.RangesParam{}, nil, load, nil, nil, nil,
				nil, nil, objects, &blocks, false, nil, nil,
			)
			done <- err
		}()
		for range objects {
			<-started
		}
		close(release)
		err := <-done
		require.ErrorIs(t, err, storageErr)
		require.Zero(t, blocks.Len())
	})

	t.Run("parent cancel does not mask concurrent storage error in same batch", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2)}
		storageErr := errors.New("concurrent s3 storage failure")
		worker1Returned := make(chan struct{})
		worker2Started := make(chan struct{})
		load := func(loadCtx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			if stats.ObjectName().ObjectId()[0] == 1 {
				<-worker2Started
				cancel(customCause)
				<-loadCtx.Done()
				close(worker1Returned)
				return nil, nil, loadCtx.Err()
			}
			close(worker2Started)
			// Return storageErr strictly AFTER worker 1 already returned ctx.Err().
			<-worker1Returned
			return nil, nil, storageErr
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, storageErr)
		require.Zero(t, blocks.Len())
	})

	t.Run("joined storage and cancel error is not replaced by parent cause", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1)}
		storageErr := errors.New("joined storage failure")
		load := func(loadCtx context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			cancel(customCause)
			<-loadCtx.Done()
			return nil, nil, errors.Join(storageErr, loadCtx.Err())
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, storageErr)
		require.Zero(t, blocks.Len())
	})

	t.Run("loader returning custom parent cause does not mask concurrent storage error", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2)}
		storageErr := errors.New("concurrent storage failure after custom cause")
		worker1Returned := make(chan struct{})
		worker2Started := make(chan struct{})
		load := func(loadCtx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			if stats.ObjectName().ObjectId()[0] == 1 {
				<-worker2Started
				cancel(customCause)
				<-loadCtx.Done()
				close(worker1Returned)
				return nil, nil, context.Cause(loadCtx)
			}
			close(worker2Started)
			<-worker1Returned
			return nil, nil, storageErr
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, storageErr)
		require.Zero(t, blocks.Len())
	})

	t.Run("wrapped joined storage and custom cause error preserves storage error", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1)}
		storageErr := errors.New("wrapped joined storage failure")
		load := func(loadCtx context.Context, _ *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			cancel(customCause)
			<-loadCtx.Done()
			return nil, nil, fmt.Errorf("load metadata: %w", errors.Join(storageErr, context.Cause(loadCtx)))
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, storageErr)
		require.Zero(t, blocks.Len())
	})

	t.Run("wrapped parent cause returned by loader does not mask concurrent storage error", func(t *testing.T) {
		innerStop := errors.New("inner stop")
		wrappedCause := fmt.Errorf("stop: %w", innerStop)
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2)}
		storageErr := errors.New("storage failure alongside wrapped parent cause")
		worker1Returned := make(chan struct{})
		worker2Started := make(chan struct{})
		load := func(loadCtx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			if stats.ObjectName().ObjectId()[0] == 1 {
				<-worker2Started
				cancel(wrappedCause)
				<-loadCtx.Done()
				close(worker1Returned)
				return nil, nil, context.Cause(loadCtx)
			}
			close(worker2Started)
			<-worker1Returned
			return nil, nil, storageErr
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, storageErr)
		require.Zero(t, blocks.Len())
	})

	t.Run("non-comparable dynamic cause value does not panic and preserves storage error", func(t *testing.T) {
		type dynamicCauseErr struct{ detail any }
		nonComparableCause := dynamicCauseErr{detail: []int{1, 2}}
		// Wrap via local error adapter so dynamicCauseErr satisfies error.
		var causeErr error = nonComparableTestError{detail: nonComparableCause.detail}
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		objects := []objectio.ObjectStats{filterTestObject(t, 1), filterTestObject(t, 2)}
		storageErr := errors.New("storage failure alongside dynamic non-comparable cause")
		worker1Returned := make(chan struct{})
		worker2Started := make(chan struct{})
		load := func(loadCtx context.Context, stats *objectio.ObjectStats, _ objectio.ObjectMeta, _ objectio.BloomFilter, cacheOnly bool) (objectio.ObjectMeta, objectio.BloomFilter, error) {
			if cacheOnly {
				return nil, nil, errMetadataCacheMiss
			}
			if stats.ObjectName().ObjectId()[0] == 1 {
				<-worker2Started
				cancel(causeErr)
				<-loadCtx.Done()
				close(worker1Returned)
				return nil, nil, context.Cause(loadCtx)
			}
			close(worker2Started)
			<-worker1Returned
			return nil, nil, storageErr
		}
		var blocks objectio.BlockInfoSlice
		_, _, _, _, _, _, _, _, err := FilterObjects(
			ctx, engine.RangesParam{}, nil, load, nil, nil, nil,
			nil, nil, objects, &blocks, false, nil, nil,
		)
		require.ErrorIs(t, err, storageErr)
		require.Zero(t, blocks.Len())
	})
}

type nonComparableTestError struct{ detail any }

func (e nonComparableTestError) Error() string { return "non-comparable cause" }
