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

package test

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

func Test_StorageUsageCache(t *testing.T) {
	// new cache with no option
	cache := logtail.NewStorageUsageCache(logtail.WithLazyThreshold(1))
	cache.Lock()
	defer cache.Unlock()

	require.True(t, cache.IsExpired())

	allocator := atomic.Uint64{}

	accCnt, dbCnt, tblCnt := 10, 10, 10
	usages := logtail.MockUsageData(accCnt, dbCnt, tblCnt, &allocator)
	for idx := range usages {
		cache.SetOrReplace(usages[idx])
	}

	fmt.Println(cache.String())

	// 1. test expired
	{
		require.Equal(t, len(usages), cache.CacheLen())
		require.False(t, cache.IsExpired())

		time.Sleep(time.Second * 1)
		require.True(t, cache.IsExpired())
	}

	// 2. test the less func
	{
		sort.Slice(usages, func(i, j int) bool {
			return cache.LessFunc()(usages[i], usages[j])
		})

		for idx := 1; idx < len(usages); idx++ {
			require.True(t, usages[idx].AccId >= usages[idx-1].AccId)

			if usages[idx].AccId == usages[idx-1].AccId {
				require.True(t, usages[idx].DbId >= usages[idx-1].DbId)

				if usages[idx].DbId == usages[idx-1].DbId {
					require.True(t, usages[idx].TblId >= usages[idx-1].TblId)
				}
			}
		}
	}

	// 3. test gather account size
	{
		totalSize := uint64(0)
		for idx := 0; idx < len(usages); idx++ {
			totalSize += usages[idx].Size
		}

		gathered := cache.GatherAllAccSize()
		for accId := range gathered {
			totalSize -= gathered[accId][0]

			size, _, exist := cache.GatherAccountSize(accId)
			require.True(t, exist)
			require.Equal(t, gathered[accId][0], size)
		}

		require.Equal(t, uint64(0), totalSize)

		size := uint64(0)
		preAccId := usages[0].AccId
		for idx := 0; idx < len(usages); idx++ {
			if usages[idx].AccId == preAccId {
				size += usages[idx].Size
				continue
			}

			gsize, _, exist := cache.GatherAccountSize(preAccId)
			require.True(t, exist)
			require.Equal(t, size, gsize)

			size = usages[idx].Size
			preAccId = usages[idx].AccId
		}
	}

	// 4. test mem used
	{
		require.Equal(t, len(usages), cache.CacheLen())
		used := float64(int(unsafe.Sizeof(logtail.UsageData{})) * len(usages))
		require.True(t, cache.MemUsed() > math.Round(used/1048576.0*1e6)/10e6)
	}

	// 5. test delete and get
	{
		for idx := 0; usages[idx].AccId == usages[0].AccId; idx++ {
			cache.Delete(usages[idx])
			_, exist := cache.Get(usages[idx])
			require.False(t, exist)
		}

		require.False(t, cache.IsExpired())

		_, _, exist := cache.GatherAccountSize(usages[0].AccId)
		require.False(t, exist)
	}

}

func Test_UsageDataMerge(t *testing.T) {
	a := logtail.UsageData{
		Size: 90,
		ObjectAbstract: logtail.ObjectAbstract{
			TotalObjCnt: 1,
			TotalBlkCnt: 2,
			TotalRowCnt: 1,
		},
	}

	b := logtail.UsageData{
		Size: 20,
		ObjectAbstract: logtail.ObjectAbstract{
			TotalObjCnt: 1,
			TotalBlkCnt: 2,
			TotalRowCnt: 1,
		},
	}

	c := logtail.UsageData{
		Size: 10,
		ObjectAbstract: logtail.ObjectAbstract{
			TotalObjCnt: 2,
			TotalBlkCnt: 4,
			TotalRowCnt: 2,
		},
	}

	a.Merge(b, false)
	a.Merge(c, true)

	require.Equal(t, uint64(100), a.Size)
	require.Equal(t, 0, a.TotalObjCnt)
	require.Equal(t, 0, a.TotalBlkCnt)
	require.Equal(t, 0, a.TotalRowCnt)
}

// The TN reports the size of the files that only snapshots need, by account.
func TestSnapshotSizes(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	schema := catalog.MockSchemaAll(3, 1)
	schema.Extra.BlockMaxRows = 10
	data := testutils.MockSchemaBatch(schema, 100)
	defer data.Close()
	accounts := []uint32{1, 2, 3}
	for _, account := range accounts {
		txn, err := tae.StartTxn(nil)
		require.NoError(t, err)
		txn.BindAccessInfo(account, 0, 0)
		database, err := testutil.CreateDatabase2(ctx, txn, testutil.DefaultTestDB)
		require.NoError(t, err)
		rel, err := testutil.CreateRelation2(ctx, txn, database, schema)
		require.NoError(t, err)
		require.NoError(t, rel.Append(ctx, data))
		require.NoError(t, txn.Commit(ctx))
		testutil.CompactBlocks(t, account, tae.DB, testutil.DefaultTestDB, schema, false)
	}
	snapshot := tae.TxnMgr.Now()
	dropped := make(map[uint64]uint64)
	for _, account := range accounts[:2] { // nothing is dropped in the last one
		txn, rel := testutil.GetRelation(t, account, tae.DB, testutil.DefaultTestDB, schema.Name)
		for _, object := range testutil.GetAllBlockMetas(rel, false) {
			dropped[uint64(account)] += uint64(object.Size())
		}
		database, err := txn.GetDatabase(testutil.DefaultTestDB)
		require.NoError(t, err)
		require.NoError(t, testutil.DropRelation2(ctx, txn, database, schema.Name))
		require.NoError(t, txn.Commit(ctx))
	}
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))

	entries := tae.BGCheckpointRunner.GetAllIncrementalCheckpoints()
	require.Len(t, entries, 1)
	entry := entries[0]
	reader, err := logtail.GetCheckpointReader(ctx, "", tae.Opts.Fs, entry.GetLocation(), entry.GetVersion())
	require.NoError(t, err)
	meta := logtail.NewSnapshotMeta()
	require.NoError(t, meta.Update(ctx, tae.Opts.Fs, reader, entry.GetStart(), entry.GetEnd(), t.Name()))
	location := logtail.CheckpointLocation{Version: entry.GetVersion(), Location: entry.GetLocation()}
	update := func(snapshots ...types.TS) map[uint64]uint64 {
		info, err := meta.GetSnapshot(ctx, "", tae.Opts.Fs, engine.DebugAllocator, snapshots...)
		require.NoError(t, err)
		memo := tae.GetUsageMemo()
		// Twice, because GC replaces the sizes each time.
		for range 2 {
			require.NoError(t, memo.UpdateSnapshotSizes(ctx, location, meta.TableSnapshots(info, logtail.NewPitrInfo(),
				logtail.NewScanMoTables(tae.BGCheckpointRunner.CheckpointsUpTo(entry.GetEnd()), entry.GetEnd(),
					tae.Opts.Fs, engine.DebugAllocator)), engine.DebugAllocator, tae.Opts.Fs))
		}
		return memo.SnapshotSizes()
	}
	require.NotZero(t, dropped[1])
	require.Equal(t, dropped, update(snapshot))
	require.Empty(t, update())
}

func TestUsageTraceIsBounded(t *testing.T) {
	memo := logtail.NewTNUsageMemo()
	const n = 100_000
	for i := range n {
		memo.AddReqTrace(uint64(i), 0, time.Now(), "req")
	}
	accounts, _, _, _ := memo.GetAllReqTrace()
	require.GreaterOrEqual(t, len(accounts), 10_000)
	require.LessOrEqual(t, len(accounts), 20_000)
	require.Equal(t, uint64(n-1), accounts[len(accounts)-1])
}
