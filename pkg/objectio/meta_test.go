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

package objectio

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObjectMetadataReadersRejectEmptyLocation(t *testing.T) {
	ctx := context.Background()

	_, err := FastLoadObjectMeta(ctx, nil, false, nil)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

	for _, test := range []struct {
		name     string
		location Location
	}{
		{name: "missing encoding"},
		{
			name:     "truncated encoding",
			location: append(Location{1}, make(Location, LocationLen-2)...),
		},
		{name: "zero object name", location: make(Location, LocationLen)},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := FastLoadObjectMeta(ctx, &test.location, false, nil)
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

			_, err = FastLoadBF(ctx, test.location, false, nil)
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

			_, err = LoadBFWithMeta(ctx, nil, test.location, nil)
			assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
		})
	}
}

func TestCheckedDataBlocks(t *testing.T) {
	for _, version := range []uint16{IOET_ObjectMeta_V2, IOET_ObjectMeta_V3} {
		_, raw := cachedColumnFixture(t)
		DecodeIOEntryHeader(raw).Version = version
		blocks, ok := ObjectMeta(raw).CheckedDataBlocks(2)
		require.True(t, ok)
		require.Len(t, blocks, 2)
		require.Equal(t, uint16(1), blocks[1].GetID())
		require.Equal(t, uint32(10), blocks[1].GetRows())
	}

	for _, scenario := range []string{
		"header", "type", "location count", "missing data", "data offset", "block count",
		"start block", "block index", "block offset", "block end", "block sequence", "column count",
	} {
		t.Run(scenario, func(t *testing.T) {
			_, raw := cachedColumnFixture(t)
			expected := uint16(2)
			meta := objectMetaV3(raw[IOEntryHeaderSize:])
			data, ok := meta.DataMeta()
			require.True(t, ok)
			offset, length := data.BlockIndex().BlockMetaPos(1)
			switch scenario {
			case "header":
				raw = raw[:IOEntryHeaderSize]
			case "type":
				DecodeIOEntryHeader(raw).Type = IOET_ColData
			case "location count":
				expected--
			case "missing data":
				meta.SetDataMetaCount(0)
			case "data offset":
				meta.SetDataMetaOffset(^uint32(0))
			case "block count":
				data.BlockHeader().SetSequence(1)
			case "start block":
				data.BlockHeader().SetStartID(1)
			case "block index":
				data.BlockIndex().SetBlockCount(1)
			case "block offset":
				data.BlockIndex().SetBlockMetaPos(1, offset-1, length)
			case "block end":
				data.BlockIndex().SetBlockMetaPos(1, offset, ^uint32(0))
			case "block sequence":
				data.GetBlockMeta(1).BlockHeader().SetSequence(0)
			case "column count":
				data.GetBlockMeta(1).BlockHeader().SetMetaColumnCount(2)
			}
			blocks, ok := ObjectMeta(raw).CheckedDataBlocks(expected)
			require.False(t, ok)
			require.Nil(t, blocks)
		})
	}
}

func TestBuildMetaData(t *testing.T) {
	objectMeta := BuildMetaData(20, 30)
	for i := uint16(0); i < 20; i++ {
		blkMeta := objectMeta.GetBlockMeta(uint32(i))
		assert.Equal(t, i, blkMeta.BlockHeader().Sequence())
		assert.Equal(t, uint16(30), blkMeta.BlockHeader().ColumnCount())
	}
}

type dedupLoadWaiterContext struct {
	context.Context
	admitted chan struct{}
	once     sync.Once
}

const dedupLoadWaiterAdmissionTimeout = time.Second

// dedupLoad calls Done only after it finds an existing load call. Observing
// that call gives these tests a phase barrier without relying on scheduling.
func (c *dedupLoadWaiterContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.admitted) })
	return c.Context.Done()
}

func newDedupLoadWaiterContext() (*dedupLoadWaiterContext, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	return &dedupLoadWaiterContext{
		Context:  ctx,
		admitted: make(chan struct{}),
	}, cancel
}

func waitForDedupLoadWaiterAdmission(
	t *testing.T,
	waiterCtx *dedupLoadWaiterContext,
	waiterDone <-chan struct{},
	ownerDone <-chan struct{},
	releaseOwner func(),
	cancelWaiter context.CancelFunc,
) {
	t.Helper()

	timer := time.NewTimer(dedupLoadWaiterAdmissionTimeout)
	defer timer.Stop()

	select {
	case <-waiterCtx.admitted:
		return
	case <-waiterDone:
		cancelWaiter()
		releaseOwner()
		drainDedupLoadAfterAdmissionFailure(t, ownerDone, waiterDone)
		t.Fatalf("dedup load waiter completed before admission")
	case <-timer.C:
		cancelWaiter()
		releaseOwner()
		drainDedupLoadAfterAdmissionFailure(t, ownerDone, waiterDone)
		t.Fatalf("timed out waiting for dedup load waiter admission")
	}
}

func drainDedupLoadAfterAdmissionFailure(
	t *testing.T,
	ownerDone <-chan struct{},
	waiterDone <-chan struct{},
) {
	t.Helper()
	if !waitForDedupLoadCompletion(ownerDone) {
		t.Errorf("dedup load owner did not exit after admission failure")
	}
	if !waitForDedupLoadCompletion(waiterDone) {
		t.Errorf("dedup load waiter did not exit after admission failure")
	}
}

func waitForDedupLoadCompletion(done <-chan struct{}) bool {
	timer := time.NewTimer(dedupLoadWaiterAdmissionTimeout)
	defer timer.Stop()

	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func TestDedupLoadCleansUpAfterPanic(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(1024))
	defer func() {
		metaCache = oldMetaCache
	}()

	var key mataCacheKey
	key[0] = 1
	started := make(chan struct{})
	release := make(chan struct{})
	ownerDone := make(chan struct{})
	var panicValue any

	go func() {
		defer func() {
			panicValue = recover()
			close(ownerDone)
		}()
		_, _ = dedupLoad(context.Background(), key, func() ([]byte, error) {
			close(started)
			<-release
			panic("boom")
		})
	}()

	<-started
	waiterCtx, cancelWaiter := newDedupLoadWaiterContext()
	defer cancelWaiter()
	waiterDone := make(chan struct{})
	var waiterErr error
	go func() {
		_, waiterErr = dedupLoad(waiterCtx, key, func() ([]byte, error) {
			return nil, errors.New("unexpected waiter load")
		})
		close(waiterDone)
	}()

	waitForDedupLoadWaiterAdmission(
		t,
		waiterCtx,
		waiterDone,
		ownerDone,
		func() { close(release) },
		cancelWaiter,
	)
	close(release)
	<-ownerDone
	<-waiterDone
	assert.Equal(t, "boom", panicValue)
	assert.Error(t, waiterErr)
	assert.Contains(t, waiterErr.Error(), "dedup load did not complete")

	metaLoadMu.Lock()
	_, ok := metaLoadCalls[key]
	metaLoadMu.Unlock()
	assert.False(t, ok)

	v, err := dedupLoad(context.Background(), key, func() ([]byte, error) {
		return []byte("ok"), nil
	})
	assert.NoError(t, err)
	assert.Equal(t, []byte("ok"), v)
}

func TestDedupLoadWaiterGetsSuccessfulOwnerValue(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(1024))
	defer func() {
		metaCache = oldMetaCache
	}()

	var key mataCacheKey
	key[0] = 8
	started := make(chan struct{})
	release := make(chan struct{})
	ownerDone := make(chan struct{})

	go func() {
		defer close(ownerDone)
		_, _ = dedupLoad(context.Background(), key, func() ([]byte, error) {
			close(started)
			<-release
			return []byte("ok"), nil
		})
	}()
	<-started

	waiterCtx, cancelWaiter := newDedupLoadWaiterContext()
	defer cancelWaiter()
	waiterDone := make(chan struct{})
	var waiterVal []byte
	var waiterErr error
	go func() {
		waiterVal, waiterErr = dedupLoad(waiterCtx, key, func() ([]byte, error) {
			return nil, errors.New("unexpected waiter load")
		})
		close(waiterDone)
	}()

	waitForDedupLoadWaiterAdmission(
		t,
		waiterCtx,
		waiterDone,
		ownerDone,
		func() { close(release) },
		cancelWaiter,
	)
	close(release)
	<-ownerDone
	<-waiterDone
	assert.NoError(t, waiterErr)
	assert.Equal(t, []byte("ok"), waiterVal)
}

func TestDedupLoadWaiterTimeoutWhileOwnerStillLoading(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(1024))
	defer func() {
		metaCache = oldMetaCache
	}()

	var key mataCacheKey
	key[0] = 7
	started := make(chan struct{})
	release := make(chan struct{})
	ownerDone := make(chan error, 1)

	go func() {
		_, err := dedupLoad(context.Background(), key, func() ([]byte, error) {
			close(started)
			<-release
			return []byte("ok"), nil
		})
		ownerDone <- err
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := dedupLoad(ctx, key, func() ([]byte, error) {
		return nil, errors.New("unexpected waiter load")
	})
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotContains(t, err.Error(), "dedup load did not complete")

	close(release)
	assert.NoError(t, <-ownerDone)
}

func TestDedupLoadCleansUpAfterLoadCancel(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(1024))
	defer func() {
		metaCache = oldMetaCache
	}()

	var key mataCacheKey
	key[0] = 2
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	ownerDone := make(chan struct{})
	var ownerErr error

	go func() {
		defer close(ownerDone)
		_, ownerErr = dedupLoad(ctx, key, func() ([]byte, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})
	}()
	<-started

	waiterCtx, cancelWaiter := newDedupLoadWaiterContext()
	defer cancelWaiter()
	var waiterLoadCount atomic.Int32
	waiterDone := make(chan struct{})
	var waiterValue []byte
	var waiterErr error
	go func() {
		waiterValue, waiterErr = dedupLoad(waiterCtx, key, func() ([]byte, error) {
			waiterLoadCount.Add(1)
			return []byte("ok"), nil
		})
		close(waiterDone)
	}()

	waitForDedupLoadWaiterAdmission(
		t,
		waiterCtx,
		waiterDone,
		ownerDone,
		cancel,
		cancelWaiter,
	)
	cancel()
	<-ownerDone
	<-waiterDone
	assert.ErrorIs(t, ownerErr, context.Canceled)
	assert.NoError(t, waiterCtx.Err())
	assert.NoError(t, waiterErr)
	assert.Equal(t, []byte("ok"), waiterValue)
	assert.Equal(t, int32(1), waiterLoadCount.Load())

	metaLoadMu.Lock()
	_, ok := metaLoadCalls[key]
	metaLoadMu.Unlock()
	assert.False(t, ok)
}

func TestEvictCacheToCapacityPercent(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(10))
	defer func() {
		metaCache = oldMetaCache
	}()

	ctx := context.Background()
	var key mataCacheKey
	key[0] = 3
	metaCache.Set(key, []byte("1234567890"), 10)

	used := EvictCacheToCapacityPercent(ctx, 50)

	assert.LessOrEqual(t, used, int64(5))
	assert.Equal(t, used, metaCache.Used())
}

func TestMetaCachePressureAdmissionSkipsWritesAboveTarget(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(10))
	clearMetaCachePressureTargetForTest()
	defer func() {
		clearMetaCachePressureTargetForTest()
		metaCache = oldMetaCache
	}()

	ctx := context.Background()
	var existingKey mataCacheKey
	existingKey[0] = 4
	metaCache.Set(existingKey, []byte("12345"), 5)

	SetMetaCachePressureTargetPercent(50, time.Now().Add(time.Minute))

	var key mataCacheKey
	key[0] = 5
	v, err := dedupLoad(ctx, key, func() ([]byte, error) {
		return []byte("6"), nil
	})
	assert.NoError(t, err)
	assert.Equal(t, []byte("6"), v)
	assert.Equal(t, int64(5), metaCache.Used())

	_, ok := getMeta(key)
	assert.False(t, ok)
}

func TestMetaCachePressureAdmissionExpires(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(10))
	clearMetaCachePressureTargetForTest()
	defer func() {
		clearMetaCachePressureTargetForTest()
		metaCache = oldMetaCache
	}()

	ctx := context.Background()
	SetMetaCachePressureTargetPercent(50, time.Now().Add(-time.Second))

	var key mataCacheKey
	key[0] = 6
	v, err := dedupLoad(ctx, key, func() ([]byte, error) {
		return []byte("1"), nil
	})
	assert.NoError(t, err)
	assert.Equal(t, []byte("1"), v)
	assert.Equal(t, int64(1), metaCache.Used())
}

func TestLoadObjectMetaChecksCachedAndLoadedHeader(t *testing.T) {
	ctx := t.Context()
	oldCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(1 << 20))
	t.Cleanup(func() { metaCache = oldCache })
	fs, err := fileservice.NewMemoryFS("header-test", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	valid := objectHeaderFixture(IOET_ObjectMeta_V1)
	wrong := bytes.Clone(valid)
	DecodeIOEntryHeader(wrong).Type = IOET_ColData
	for n, raw := range [][]byte{nil, {1}, {1, 2, 3}, wrong, valid} {
		for _, cached := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/cached=%v", n, cached), func(t *testing.T) {
				id := NewObjectid()
				name := BuildObjectNameWithObjectID(&id)
				// Empty backing can only be supplied by cache: FS cannot read zero bytes.
				if len(raw) == 0 && !cached {
					return
				}
				if cached {
					metaCache.Set(encodeCacheKey(*name.Short(), cacheKeyTypeMeta), raw, int64(len(raw)))
				} else {
					require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: name.String(), Entries: []fileservice.IOEntry{{Data: raw, Size: int64(len(raw))}}}))
				}
				extent := NewExtent(0, 0, uint32(len(raw)), uint32(len(raw)))
				got, err := LoadObjectMetaByExtent(ctx, &name, &extent, false, 0, fs)
				if n == 4 {
					require.NoError(t, err)
					require.Equal(t, raw, []byte(got))
				} else {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
					require.Nil(t, got)
				}
			})
		}
	}
}

func objectHeaderFixture(version uint16) []byte {
	data := BuildMetaData(2, 2)
	data.BlockHeader().SetMaxSeqnum(1)
	header := IOEntryHeader{Type: IOET_ObjMeta, Version: version}
	raw := bytes.Clone(EncodeIOEntryHeader(&header))
	if version == IOET_ObjectMeta_V1 {
		return append(raw, data...)
	}
	prefix := buildObjectMetaV3()
	prefix.SetDataMetaCount(2)
	prefix.SetDataMetaOffset(metaHeaderLen + schemaCountLen)
	raw = append(raw, prefix...)
	raw = append(raw, 0, 0)
	return append(raw, data...)
}

func TestClearCacheEmptiesMetaCache(t *testing.T) {
	oldMetaCache := metaCache
	metaCache = newMetaCache(fscache.ConstCapacity(100))
	defer func() {
		metaCache = oldMetaCache
	}()

	ctx := context.Background()
	for i := byte(0); i < 3; i++ {
		var key mataCacheKey
		key[0] = i
		metaCache.Set(key, []byte("1234567890"), 10)
	}
	require.Equal(t, int64(30), metaCache.Used())

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := ClearCache(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(30), metaCache.Used())

	used, err := ClearCache(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(30), used)
	assert.Zero(t, metaCache.Used())
	used, err = ClearCache(ctx)
	require.NoError(t, err)
	assert.Zero(t, used)
}
