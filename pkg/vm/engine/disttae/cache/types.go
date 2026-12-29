// Copyright 2022 Matrix Origin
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
	"encoding/hex"
	"fmt"
	"sync"
	"unsafe"

	"github.com/tidwall/btree"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

const (
	GcBuffer = 128
)

const (
	MO_OFF           = 2
	MO_ROWID_IDX     = 0
	MO_TIMESTAMP_IDX = 1
)

type TableChangeQuery struct {
	AccountId    uint32
	DatabaseId   uint64
	DatabaseName string
	Name         string
	Version      uint32
	Owner        *uint32 // Relation handles also depend on ownership when the schema version is unchanged.
	TableId      uint64
	Ts           timestamp.Timestamp
}

const tableChangeBucketCount = 4096

// catalog cache
type CatalogCache struct {
	mu struct {
		sync.Mutex
		start types.TS
		end   types.TS
	}
	gcMu sync.Mutex
	// gcDeleteObserverForTesting is nil in production. Tests use it to inspect
	// the reader-visible state between separately locked B-tree deletions.
	gcDeleteObserverForTesting func(catalogGCDeleteKind)
	tableChange                struct {
		sync.RWMutex
		// Account IDs hash into a fixed number of monotonic high-watermark
		// buckets. Collisions can only cause conservative replanning; they
		// cannot hide a change, and memory use is independent of tenant churn.
		byAccount [tableChangeBucketCount]timestamp.Timestamp
	}
	preparedMetadata struct {
		sync.RWMutex
		ts timestamp.Timestamp
	}
	//tables and database is safe to be read concurrently.
	tables    *tableCache
	databases *databaseCache
	residency *schemaResidency
	// accounts is nil if the cache holds the whole catalog.
	accounts               *accountSet
	accountBudget          int64
	tableQueryProbePool    sync.Pool
	databaseQueryProbePool sync.Pool
}

// database cache:
//
//		. get by database key
//	    . del by consulting cpkey
//	    . gc by timestamp
type databaseCache struct {
	data       *btree.BTreeG[*DatabaseItem]
	cpkeyIndex *btree.BTreeG[*DatabaseItem]
}

// table cache:
//
//		. get by table key
//	    . del by consulting cpkey
//	    . gc by timestamp
type tableCache struct {
	data       *btree.BTreeG[*TableItem]
	cpkeyIndex *btree.BTreeG[*TableItem]
	// idIndex holds the live versions in data, ordered by table ID. It only
	// finds candidate names: data decides whether a version is visible.
	// Change data and idIndex together through set and delete.
	idIndex *btree.BTreeG[*TableItem]
}

func newTableCache() *tableCache {
	return &tableCache{
		data:       btree.NewBTreeG(tableItemLess),
		cpkeyIndex: btree.NewBTreeG(tableItemCPKeyLess),
		idIndex:    btree.NewBTreeG(tableItemIDLess),
	}
}

func (c *tableCache) set(item *TableItem) (old *TableItem, replaced bool) {
	// A table that readers find by name can also be found by ID.
	if !item.deleted {
		c.idIndex.Set(item)
	}
	old, replaced = c.data.Set(item)
	if replaced && !old.deleted && old.Id != item.Id {
		c.idIndex.Delete(old)
	}
	return
}

func (c *tableCache) delete(item *TableItem) (removed *TableItem, ok bool) {
	removed, ok = c.data.Delete(item)
	if ok && !removed.deleted {
		c.idIndex.Delete(removed)
	}
	return
}

type DatabaseItem struct {
	// database key
	AccountId uint32
	Name      string
	Ts        timestamp.Timestamp
	deleted   bool // Mark if it is a delete

	// database value
	Id        uint64
	Typ       string
	CreateSql string
	Rowid     types.Rowid
	CPKey     []byte
}

func (item *DatabaseItem) String() string {
	return fmt.Sprintln(
		"item ptr", uintptr(unsafe.Pointer(item)),
		"item pk",
		hex.EncodeToString(item.CPKey),
		"accId",
		item.AccountId, item.Name, item.Id, item.Ts, item.deleted)
}

type TableItem struct {
	// table key
	AccountId  uint32
	DatabaseId uint64
	Name       string
	Ts         timestamp.Timestamp
	deleted    bool // Mark if it is a delete

	// table value
	// An uninitialized row is the only mutable publication. Use an atomic
	// word, not an embedded lock: table headers are copied by value.
	columnPending    uint32
	Id               uint64
	Defs             []engine.TableDef
	schema           *candidateSchema
	ref              *schemaRef
	unmanaged        int64 // see schemaResidency.publish
	replayClusterKey *readutil.ClusterKeyDescriptor
	Version          uint32
	Owner            uint32
	DatabaseName     string

	CPKey []byte

	// table def
	Kind           string
	ViewDef        string
	Constraint     []byte
	Comment        string
	Partitioned    int8
	Partition      string
	CreateSql      string
	CatalogVersion uint32
	ExtraInfo      *api.SchemaExtra

	// primary index
	PrimaryIdx    int
	PrimarySeqnum int
	// clusterBy key
	ClusterByIdx int

	LogicalId uint64
}

func (item *TableItem) IsDeleted() bool {
	return item.deleted
}

func (item *TableItem) IsPartitionTable() bool {
	return item.schemaPublished() && features.IsPartitioned(item.ExtraInfo.GetFeatureFlag())
}

func (item *TableItem) IsIndexTable() bool {
	return item.schemaPublished() && features.IsIndexTable(item.ExtraInfo.GetFeatureFlag())
}

func (item *TableItem) schemaPublished() bool {
	return item.Defs != nil || item.schema != nil || item.ref != nil
}

func (item *TableItem) String() string {
	return fmt.Sprintln(
		"item ptr", uintptr(unsafe.Pointer(item)),
		"item pk",
		hex.EncodeToString(item.CPKey),
		"accId",
		item.AccountId, item.DatabaseName, item.DatabaseId, item.Name, item.Id, item.Ts, item.deleted)
}

type noSliceTs struct {
	pTime  int64
	lTime  uint32
	nodeId uint32
}

func (s *noSliceTs) fromTs(ts *timestamp.Timestamp) {
	s.pTime = ts.PhysicalTime
	s.lTime = ts.LogicalTime
	s.nodeId = ts.NodeID
}

func (s *noSliceTs) toTs() timestamp.Timestamp {
	return timestamp.Timestamp{
		PhysicalTime: s.pTime,
		LogicalTime:  s.lTime,
		NodeID:       s.nodeId,
	}
}

type TableItemKey struct {
	AccountId  uint32
	DatabaseId uint64
	Name       string
	Id         uint64
	Ts         noSliceTs
}

type Columns []catalog.Column

func (cols Columns) Len() int           { return len(cols) }
func (cols Columns) Swap(i, j int)      { cols[i], cols[j] = cols[j], cols[i] }
func (cols Columns) Less(i, j int) bool { return cols[i].Num < cols[j].Num }

func databaseItemLess(a, b *DatabaseItem) bool {
	if a.AccountId < b.AccountId {
		return true
	}
	if a.AccountId > b.AccountId {
		return false
	}
	if a.Name < b.Name {
		return true
	}
	if a.Name > b.Name {
		return false
	}
	if a.Ts.Equal(b.Ts) {
		if !a.deleted && b.deleted {
			return true
		}
	}
	return a.Ts.Greater(b.Ts)
}

func tableItemLess(a, b *TableItem) bool {
	if a.AccountId < b.AccountId {
		return true
	}
	if a.AccountId > b.AccountId {
		return false
	}
	if a.DatabaseId < b.DatabaseId {
		return true
	}
	if a.DatabaseId > b.DatabaseId {
		return false
	}
	if a.Name < b.Name {
		return true
	}
	if a.Name > b.Name {
		return false
	}

	// Let's think about how to arrange items for the same name table.
	// how many types of items does a table have?
	// 1. create table (deleted=false, ts=t1, tid=x1, rowid=r1)
	// 2. drop table (deleted=true, ts=t2, tid=x1, rowid=r1)
	// 3. truncate
	//    1. drop table (delete=true, ts=t1, tid=x1， rowid=r1)
	//    2. create table (delete=false, ts=t1, tid=x2, rowid=r2)
	// 4. alter table
	//    1. delete table row (delete=true, ts=t1，tid=x1, rowid=r1)
	//    2. create table row (delete=false, ts=t1, tid=x1, rowid=r2)
	//
	// Note: What logtail in mo_tables/mo_columns will CN receive is exactly dependent on what CN sends to TN.
	// No matter how many ddl operations happened in one txn, it will eventually generate at most a pair of delete and insert batch.
	// --- example1:
	// begin;
	// truncate table t1; (drop x1, create t1 with tid x2)
	// truncate table t1; (drop x2, create t1 with tid x3)
	// alter table t1 comment 'new comment1'; (as x3 is created in the txn, adjust its create batch with new comment1)
	// alter table t1 comment 'new comment1'; (as x3 is created in the txn, adjust its create batch again)
	// commit;
	// --- TN received requests to drop x1 and create x3
	// --- TN replayed logtail as:
	// drop table t1 (delete=true, ts=t1, tid=x1, rowid=r1)
	// create table t1 (delete=false, ts=t1, tid=x3, rowid=r2, comment='new comment2')
	//
	// Order rule:
	// 1. By timestamp descending (order by txn)
	// 2. By delete flag, delete is behind of insert (check the last status in the txn)
	//
	// Given the order of the items, it is simple to lookup a table by name:
	// 1. Find the first item with the same name, if it is not deleted, return found, not found otherwise.

	if a.Ts.Equal(b.Ts) { // happen in the same txn. it is a delete and a insert.
		if !a.deleted && b.deleted {
			return true
		}
	}
	return a.Ts.Greater(b.Ts)
}

// tableItemIDLess orders the versions of one table from newest to oldest.
func tableItemIDLess(a, b *TableItem) bool {
	if a.Id != b.Id {
		return a.Id < b.Id
	}
	if a.AccountId != b.AccountId {
		return a.AccountId < b.AccountId
	}
	if !a.Ts.Equal(b.Ts) {
		return a.Ts.Greater(b.Ts)
	}
	if a.DatabaseId != b.DatabaseId {
		return a.DatabaseId < b.DatabaseId
	}
	return a.Name < b.Name
}

func databaseItemCPKeyLess(a, b *DatabaseItem) bool {
	cmp := bytes.Compare(a.CPKey[:], b.CPKey[:])
	if cmp < 0 {
		return true
	}
	if cmp > 0 {
		return false
	}
	return a.Ts.Greater(b.Ts)
}

func tableItemCPKeyLess(a, b *TableItem) bool {
	cmp := bytes.Compare(a.CPKey[:], b.CPKey[:])
	if cmp < 0 {
		return true
	}
	if cmp > 0 {
		return false
	}
	return a.Ts.Greater(b.Ts)
}

// copyTableItem copies src to dst
func copyTableItem(dst, src *TableItem) {
	dst.Id = src.Id
	dst.DatabaseName = src.DatabaseName
	dst.CatalogVersion = src.CatalogVersion
	dst.Defs = src.Defs
	dst.schema = src.schema
	dst.ref = src.ref
	dst.replayClusterKey = src.replayClusterKey
	dst.Kind = src.Kind
	dst.Comment = src.Comment
	dst.ViewDef = src.ViewDef
	dst.Constraint = src.Constraint
	dst.Partitioned = src.Partitioned
	dst.Partition = src.Partition
	dst.CreateSql = src.CreateSql
	dst.PrimaryIdx = src.PrimaryIdx
	dst.ClusterByIdx = src.ClusterByIdx
	dst.PrimarySeqnum = src.PrimarySeqnum
	dst.Version = src.Version
	dst.Owner = src.Owner
	dst.ExtraInfo = api.CloneExtra(src.ExtraInfo)
	dst.LogicalId = src.LogicalId
}

func copyDatabaseItem(dest, src *DatabaseItem) {
	dest.AccountId = src.AccountId
	dest.Name = src.Name
	dest.Ts = src.Ts
	dest.Id = src.Id
	copy(dest.Rowid[:], src.Rowid[:])
	dest.Typ = src.Typ
	dest.CreateSql = src.CreateSql
	//deleted bool
}
