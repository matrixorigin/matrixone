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

package logtail

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/tidwall/btree"
)

// SHOW ACCOUNTS asks the TN for the storage usage of accounts, and caches the
// answer on the CN for a few seconds. The TN knows the size of the files that only
// snapshots and PITRs still need: GC adds them up when it merges checkpoints. The
// size of the live data comes from mo_table_stats, and from the open tables on the TN
// if that is not available.

const StorageUsageMagic uint64 = 0x1A2B3C4D5E6F

type UsageData struct {
	AccId        uint64
	DbId         uint64
	TblId        uint64
	Size         uint64
	SnapshotSize uint64

	// this will not persist
	// only global ckp will update
	ObjectAbstract
}

type ObjectAbstract struct {
	TotalObjCnt  int
	TotalObjSize int
	TotalBlkCnt  int
	TotalRowCnt  int
}

var zeroUsageData UsageData = UsageData{
	AccId:        math.MaxUint32,
	DbId:         math.MaxUint64,
	TblId:        math.MaxUint64,
	Size:         math.MaxInt64,
	SnapshotSize: math.MaxInt64,
}

// MockUsageData generates accCnt * dbCnt * tblCnt UsageDatas.
// the accIds, dbIds and tblIds are random produced.
// this func ensure that all ids are different.
func MockUsageData(accCnt, dbCnt, tblCnt int, allocator *atomic.Uint64) (result []UsageData) {
	for x := 0; x < accCnt; x++ {
		accId := allocator.Add(1)

		for y := 0; y < dbCnt; y++ {
			dbId := allocator.Add(1)

			for z := 0; z < tblCnt; z++ {
				result = append(result, UsageData{
					AccId: accId,
					DbId:  dbId,
					TblId: allocator.Add(1),
					Size:  uint64(rand.Int63() % 0x3fff),
				})
			}
		}
	}

	return
}

func (u UsageData) String() string {
	return fmt.Sprintf("account id = %d; database id = %d; table id = %d; size = %d; snapshot size = %d",
		u.AccId, u.DbId, u.TblId, u.Size, u.SnapshotSize)
}

func (u *UsageData) Merge(other UsageData, delete bool) {
	if delete {
		if u.Size <= other.Size {
			u.Size = 0
			u.TotalObjSize = 0
		} else {
			u.Size -= other.Size
			u.TotalObjSize -= other.TotalObjSize
		}

		u.TotalObjCnt -= other.TotalObjCnt
		u.TotalRowCnt -= other.TotalRowCnt
		u.TotalBlkCnt -= other.TotalBlkCnt

	} else {
		u.Size += other.Size
		u.TotalObjSize += other.TotalObjSize
		u.TotalObjCnt += other.TotalObjCnt
		u.TotalRowCnt += other.TotalRowCnt
		u.TotalBlkCnt += other.TotalBlkCnt
	}
}

func (u UsageData) IsZero() bool {
	return u == zeroUsageData
}

func usageLess(a UsageData, b UsageData) bool {
	if a.AccId != b.AccId {
		return a.AccId < b.AccId
	}

	if a.DbId != b.DbId {
		return a.DbId < b.DbId
	}

	return a.TblId < b.TblId
}

type StorageUsageCache struct {
	// when two requests happens within [lastUpdate, lastUpdate + lazyThreshold],
	// it will reuse the cached result, no new query to TN.
	sync.Mutex
	lazyThreshold time.Duration
	lastUpdate    time.Time
	// accId -> dbId -> [tblId, size]
	data     *btree.BTreeG[UsageData]
	lessFunc func(a UsageData, b UsageData) bool
}

type StorageUsageCacheOption = func(c *StorageUsageCache)

// WithLazyThreshold sets lazyThreshold to lazy seconds
func WithLazyThreshold(lazy int) StorageUsageCacheOption {
	return StorageUsageCacheOption(func(c *StorageUsageCache) {
		c.lazyThreshold = time.Second * time.Duration(lazy)
	})
}

func NewStorageUsageCache(opts ...StorageUsageCacheOption) *StorageUsageCache {
	cache := new(StorageUsageCache)

	cache.fillDefault()

	for _, opt := range opts {
		opt(cache)
	}

	cache.data = btree.NewBTreeG[UsageData](cache.lessFunc)
	cache.data.Clear()

	return cache
}

func (c *StorageUsageCache) fillDefault() {
	c.lessFunc = usageLess
	c.lazyThreshold = 0
}

func (c *StorageUsageCache) LessFunc() func(a UsageData, b UsageData) bool {
	return c.lessFunc
}

func (c *StorageUsageCache) CacheLen() int {
	return c.data.Len()
}

// MemUsed returns the memory used in megabytes
func (c *StorageUsageCache) MemUsed() float64 {
	itemCnt := uint64(c.data.Len())

	treeCost := uint64(unsafe.Sizeof(btree.BTreeG[UsageData]{})) + itemCnt/2*12
	itemCost := itemCnt * uint64(unsafe.Sizeof(UsageData{}))

	return math.Round(float64(treeCost+itemCost)/1048576.0*10e6) / 10e6
}

func (c *StorageUsageCache) Iter() btree.IterG[UsageData] {
	return c.data.Iter()
}

func (c *StorageUsageCache) IsExpired() bool {
	if c.lastUpdate.IsZero() || c.lazyThreshold == 0 {
		return true
	}

	return time.Since(c.lastUpdate).Seconds() >= c.lazyThreshold.Seconds()
}

func (c *StorageUsageCache) String() string {
	return fmt.Sprintf("lazy threshold = %f s, last update = %s",
		c.lazyThreshold.Seconds(), c.lastUpdate.String())
}

func (c *StorageUsageCache) setUpdateTime(t time.Time) {
	c.lastUpdate = t
}

func (c *StorageUsageCache) SetOrReplace(usage UsageData) {
	c.data.Set(usage)
	c.setUpdateTime(time.Now())
}

func (c *StorageUsageCache) ClearForUpdate() {
	c.data.Clear()
}

func (c *StorageUsageCache) GatherAllAccSize() (usages map[uint64][]uint64) {
	usages = make(map[uint64][]uint64)
	c.data.Scan(func(item UsageData) bool {
		if len(usages[item.AccId]) == 0 {
			usages[item.AccId] = make([]uint64, 2)
		}
		usages[item.AccId][0] += item.Size
		usages[item.AccId][1] += item.SnapshotSize
		return true
	})

	return
}

func (c *StorageUsageCache) GatherObjectAbstractForAccounts() (abstract map[uint64]ObjectAbstract) {
	abstract = make(map[uint64]ObjectAbstract)
	c.data.Scan(func(item UsageData) bool {
		a := abstract[item.AccId]
		a.TotalObjCnt += item.TotalObjCnt
		a.TotalObjSize += item.TotalObjSize
		a.TotalBlkCnt += item.TotalBlkCnt
		a.TotalRowCnt += item.TotalRowCnt
		abstract[item.AccId] = a
		return true
	})

	return
}

func (c *StorageUsageCache) GatherAccountSize(id uint64) (size, snapshotSize uint64, exist bool) {
	iter := c.data.Iter()
	defer iter.Release()

	piovt := UsageData{AccId: id}

	if found := iter.Seek(piovt); !found {
		return
	}

	if iter.Item().AccId != id {
		return
	}

	size += iter.Item().Size
	snapshotSize += iter.Item().SnapshotSize
	for iter.Next() && iter.Item().AccId == id {
		size += iter.Item().Size
		snapshotSize += iter.Item().SnapshotSize
	}

	exist = true
	return
}

func (c *StorageUsageCache) Get(usage UsageData) (ret UsageData, exist bool) {
	return c.data.Get(usage)
}

func (c *StorageUsageCache) Delete(usage UsageData) {
	c.data.Delete(usage)
	c.setUpdateTime(time.Now())
}

// maxUsageTraces is how many requests per account are kept for `inspect storage_usage`.
const maxUsageTraces = 10000

// TNUsageMemo has the size of the snapshots of each account.
type TNUsageMemo struct {
	sync.Mutex
	snapshotSizes map[uint64]uint64
	reqTrace      []usageTrace
}

type usageTrace struct {
	hint      string
	timeStamp time.Time
	accountId uint64
	totalSize uint64
}

func NewTNUsageMemo() *TNUsageMemo {
	return &TNUsageMemo{snapshotSizes: make(map[uint64]uint64)}
}

// SnapshotSizes returns the size by account. The caller must not change it.
func (m *TNUsageMemo) SnapshotSizes() map[uint64]uint64 {
	m.Lock()
	defer m.Unlock()
	return m.snapshotSizes
}

func (m *TNUsageMemo) AddReqTrace(accountId uint64, tSize uint64, t time.Time, hint string) {
	m.Lock()
	defer m.Unlock()
	if len(m.reqTrace) >= 2*maxUsageTraces {
		m.reqTrace = slices.Clone(m.reqTrace[len(m.reqTrace)-maxUsageTraces:])
	}
	m.reqTrace = append(m.reqTrace, usageTrace{hint: hint, timeStamp: t, accountId: accountId, totalSize: tSize})
}

func (m *TNUsageMemo) GetAllReqTrace() (accountIds []uint64, timestamps []time.Time, sizes []uint64, hints []string) {
	m.Lock()
	defer m.Unlock()
	for _, trace := range m.reqTrace {
		timestamps = append(timestamps, trace.timeStamp)
		accountIds = append(accountIds, trace.accountId)
		sizes = append(sizes, trace.totalSize)
		hints = append(hints, trace.hint)
	}
	return
}

// MemoryUsed returns the memory used in megabytes.
func (m *TNUsageMemo) MemoryUsed() float64 {
	m.Lock()
	defer m.Unlock()
	return m.memoryUsedLocked()
}

func (m *TNUsageMemo) memoryUsedLocked() float64 {
	return float64(16*len(m.snapshotSizes)+int(unsafe.Sizeof(usageTrace{}))*cap(m.reqTrace)) / 1048576
}

// UpdateSnapshotSizes adds up the size of the objects of a compacted checkpoint that
// only snapshots and PITRs need.
func (m *TNUsageMemo) UpdateSnapshotSizes(
	ctx context.Context, compacted CheckpointLocation, tables *TableSnapshots, mp *mpool.MPool, fs fileservice.FileService,
) error {
	start := time.Now()
	defer func() {
		v2.TaskCompactedCollectUsageDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	sizes := make(map[uint64]uint64)
	add := func(ctx context.Context, object checkpointRow) error {
		if object.deleteTS.IsEmpty() {
			if _, dropped := tables.sm.GetTableDropAt(object.table); !dropped {
				return nil
			}
		}
		snapshots, pitr, err := tables.Get(ctx, object.db, object.table)
		if err != nil || !ObjectIsSnapshotRefers(&object.stats, pitr, &object.createTS, &object.deleteTS, snapshots) {
			return err
		}
		account, ok, err := tables.Account(ctx, object.db, object.table)
		if err != nil || !ok {
			return err
		}
		sizes[uint64(account)] += uint64(object.stats.Size())
		return nil
	}
	if _, _, err := visitObjects(ctx, []CheckpointLocation{compacted}, mp, fs, add); err != nil {
		return err
	}
	m.Lock()
	defer m.Unlock()
	m.snapshotSizes = sizes
	v2.TaskStorageUsageCacheMemUsedGauge.Set(m.memoryUsedLocked())
	return nil
}
