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

package cache

import (
	"bytes"
	"context"
	"reflect"
	"runtime"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/tidwall/btree"
)

// CatalogVisibility guards reads of a projection that can be evicted.
type CatalogVisibility interface {
	Read(account uint32, at timestamp.Timestamp, touch bool) bool
	CanReuseVersion(account uint32, baseline timestamp.Timestamp, identityMatched bool) bool
	CoversSince(account uint32, at timestamp.Timestamp) bool
}

// BindActivity is called before publication. Observe mode only installs touch.
func (cc *CatalogCache) BindActivity(touch func(uint32), visibility CatalogVisibility) {
	cc.touch, cc.visibility = touch, visibility
}

func (cc *CatalogCache) WithoutActivity() *CatalogCache {
	if cc.touch == nil && cc.visibility == nil {
		return cc
	}
	return &CatalogCache{catalogCacheData: cc.catalogCacheData}
}

func (cc *CatalogCache) ascendTables(key *TableItem, ts timestamp.Timestamp, visit func(*TableItem) bool) bool {
	return ascendCatalog(cc, cc.tables.data, key, key.AccountId, ts, visit)
}

func (cc *CatalogCache) ascendDatabases(key *DatabaseItem, ts timestamp.Timestamp, visit func(*DatabaseItem) bool) bool {
	return ascendCatalog(cc, cc.databases.data, key, key.AccountId, ts, visit)
}

func ascendCatalog[T any](cc *CatalogCache, tree *btree.BTreeG[T], key T, id uint32, ts timestamp.Timestamp, visit func(T) bool) bool {
	if cc.visibility == nil || id == 0 {
		if cc.touch != nil && id != 0 {
			cc.touch(id)
		}
		tree.Ascend(key, visit)
		return true
	}
	// Check once while holding the tree read lock. Eviction cannot remove a
	// version between this visibility check and its use, even for an unpinned lookup.
	iter := tree.Iter()
	defer iter.Release()
	if !cc.visibility.Read(id, ts, true) {
		return false
	}
	for ok := iter.Seek(key); ok; ok = iter.Next() {
		if !visit(iter.Item()) {
			break
		}
	}
	return true
}

func (cc *CatalogCache) setTableVersion(item *TableItem) {
	cc.tables.data.Set(item)
	if cc.touch != nil {
		cc.touch(item.AccountId)
	}
}

func (cc *CatalogCache) setDatabaseVersion(item *DatabaseItem) {
	cc.databases.data.Set(item)
	if cc.touch != nil {
		cc.touch(item.AccountId)
	}
}

// walkCatalogRange releases the B-tree read lock before visiting each batch.
// A retained pivot can disappear due to GC; Ascend still seeks its successor.
func walkCatalogRange[T comparable](ctx context.Context, tree *btree.BTreeG[T], pivot T, belongs func(T) bool, visit func([]T)) error {
	const limit = 128
	batch := make([]T, 0, limit)
	var previous T
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch = batch[:0]
		tree.Ascend(pivot, func(item T) bool {
			if !belongs(item) {
				return false
			}
			if item != previous {
				batch = append(batch, item)
			}
			return len(batch) < limit
		})
		if len(batch) == 0 {
			return nil
		}
		pivot = batch[len(batch)-1]
		previous = pivot
		visit(batch)
		if len(batch) < limit {
			return nil
		}
		runtime.Gosched()
	}
}

// EvictAccount removes all versions, including any secondary-index-only keys.
// Its caller has already fenced writes to this account on this generation.
func (cc *CatalogCache) EvictAccount(ctx context.Context, id uint32) error {
	if id == 0 {
		return nil
	}
	var buf [16]byte
	p := types.NewPackerWithFixedBuffer(buf[:])
	p.EncodeUint32(id)
	prefix := p.GetBuf()
	if err := deleteIdleRange(ctx, cc, cc.tables.data, &TableItem{AccountId: id}, func(i *TableItem) bool { return i.AccountId == id }); err != nil {
		return err
	}
	if err := deleteIdleRange(ctx, cc, cc.databases.data, &DatabaseItem{AccountId: id}, func(i *DatabaseItem) bool { return i.AccountId == id }); err != nil {
		return err
	}
	if err := deleteIdleRange(ctx, cc, cc.tables.cpkeyIndex, &TableItem{CPKey: prefix}, func(i *TableItem) bool { return i.AccountId == id && bytes.HasPrefix(i.CPKey, prefix) }); err != nil {
		return err
	}
	return deleteIdleRange(ctx, cc, cc.databases.cpkeyIndex, &DatabaseItem{CPKey: prefix}, func(i *DatabaseItem) bool { return i.AccountId == id && bytes.HasPrefix(i.CPKey, prefix) })
}

func deleteIdleRange[T comparable](ctx context.Context, cc *CatalogCache, tree *btree.BTreeG[T], key T, match func(T) bool) error {
	return walkCatalogRange(ctx, tree, key, match, func(items []T) {
		// Do not race an older GC deletion list or an ongoing
		// WithTableVersion publication. Release both guards between batches.
		cc.gcMu.Lock()
		defer cc.gcMu.Unlock()
		cc.tableChange.Lock()
		defer cc.tableChange.Unlock()
		for _, item := range items {
			tree.Delete(item)
		}
	})
}

// EstimateAccountBytes counts primary items once and estimates schema payload
// by its wire size. It is a comparison metric, not a heap or RSS measurement.
func (cc *CatalogCache) EstimateAccountBytes(ctx context.Context, id uint32) (int64, error) {
	tableSize := int64(reflect.TypeFor[TableItem]().Size())
	dbSize := int64(reflect.TypeFor[DatabaseItem]().Size())
	var total int64
	err := walkCatalogRange(ctx, cc.tables.data, &TableItem{AccountId: id}, func(i *TableItem) bool { return i.AccountId == id }, func(items []*TableItem) {
		for _, i := range items {
			total += tableSize + int64(len(i.Name)+len(i.DatabaseName)+len(i.CPKey)+len(i.Constraint)+len(i.CreateSql)+len(i.Partition)+len(i.ViewDef)+len(i.Comment))
			if i.schema != nil && i.schema.planner != nil {
				total += int64(i.schema.planner.ProtoSize())
			}
		}
	})
	if err != nil {
		return 0, err
	}
	err = walkCatalogRange(ctx, cc.databases.data, &DatabaseItem{AccountId: id}, func(i *DatabaseItem) bool { return i.AccountId == id }, func(items []*DatabaseItem) {
		for _, i := range items {
			total += dbSize + int64(len(i.Name)+len(i.CPKey)+len(i.CreateSql)+len(i.Typ))
		}
	})
	return total, err
}
