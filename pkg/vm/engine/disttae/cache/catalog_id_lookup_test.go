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
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestGetTableByIdAndTimeSnapshotVisibility(t *testing.T) {
	cc := NewCatalog()
	cc.UpdateDuration(types.TS{}, types.MaxTs())
	item := func(aid uint32, db, id uint64, name string, ts int64, version uint32, deleted bool) *TableItem {
		return &TableItem{AccountId: aid, DatabaseId: db, Id: id, Name: name,
			Ts: timestamp.Timestamp{PhysicalTime: ts}, Version: version, deleted: deleted}
	}
	old := item(1, 10, 101, "a", 10, 1, false)
	recreated := item(1, 10, 102, "a", 30, 1, false)
	altered := item(1, 10, 102, "a", 40, 2, false)
	truncated := item(1, 10, 103, "a", 50, 1, false)
	b := item(1, 10, 201, "b", 10, 1, false)
	view := item(1, 10, 202, "view", 20, 1, false)
	view.Kind = "v"
	otherDB := item(1, 20, 301, "a", 10, 1, false)
	otherTenant := item(2, 10, 401, "a", 10, 1, false)
	for _, value := range []*TableItem{
		old, item(1, 10, 101, "a", 20, 0, true), recreated,
		item(1, 10, 102, "a", 40, 0, true), altered,
		item(1, 10, 102, "a", 50, 0, true), truncated,
		b, item(1, 10, 201, "b", 60, 0, true), view, otherDB, otherTenant,
	} {
		cc.setTableItem(value, false)
	}
	ids := []uint64{103, 101, 999, 102, 301, 201, 201, 202, 401}
	for _, tc := range []struct {
		name string
		aid  uint32
		db   uint64
		ts   int64
		want []*TableItem
	}{
		{"before-create", 1, 10, 9, []*TableItem{nil, nil, nil, nil, nil, nil, nil, nil, nil}},
		{"created", 1, 10, 10, []*TableItem{nil, old, nil, nil, nil, b, b, nil, nil}},
		{"dropped", 1, 10, 20, []*TableItem{nil, nil, nil, nil, nil, b, b, view, nil}},
		{"recreated", 1, 10, 30, []*TableItem{nil, nil, nil, recreated, nil, b, b, view, nil}},
		{"same-timestamp-alter", 1, 10, 40, []*TableItem{nil, nil, nil, altered, nil, b, b, view, nil}},
		{"same-timestamp-truncate", 1, 10, 50, []*TableItem{truncated, nil, nil, nil, nil, b, b, view, nil}},
		{"latest-drop", 1, 10, 60, []*TableItem{truncated, nil, nil, nil, nil, nil, nil, view, nil}},
		{"wildcard-database", 1, 0, 40, []*TableItem{nil, nil, nil, altered, otherDB, b, b, view, nil}},
		{"other-database", 1, 20, 40, []*TableItem{nil, nil, nil, nil, otherDB, nil, nil, nil, nil}},
		{"other-tenant", 2, 10, 40, []*TableItem{nil, nil, nil, nil, nil, nil, nil, nil, otherTenant}},
		{"absent-scope", 3, 0, 40, []*TableItem{nil, nil, nil, nil, nil, nil, nil, nil, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := timestamp.Timestamp{PhysicalTime: tc.ts}
			got := lookupTablesByID(cc, tc.aid, tc.db, ids, ts)
			require.Len(t, got, len(ids))
			for i := range got {
				require.Same(t, tc.want[i], got[i], "id=%d", ids[i])
			}
		})
	}
	t.Run("GC-retained-boundary", func(t *testing.T) {
		cc.GC(timestamp.Timestamp{PhysicalTime: 45})
		require.False(t, cc.CanServe(types.BuildTS(40, 0)))
		require.True(t, cc.CanServe(types.BuildTS(45, 0)))
		for _, ts := range []int64{45, 50, 60} {
			stamp := timestamp.Timestamp{PhysicalTime: ts}
			got := lookupTablesByID(cc, 1, 0, []uint64{101, 102, 103, 201, 202, 301}, stamp)
			want := []*TableItem{nil, altered, nil, b, view, otherDB}
			if ts >= 50 {
				want[1], want[2] = nil, truncated
			}
			if ts >= 60 {
				want[3] = nil
			}
			for i := range got {
				require.Same(t, want[i], got[i], "ts=%d index=%d", ts, i)
			}
		}
	})
}

func TestGetTableByIdAndTimeConcurrentWriterAndGC(t *testing.T) {
	cc := NewCatalog()
	cc.UpdateDuration(types.TS{}, types.MaxTs())
	old := &TableItem{AccountId: 1, DatabaseId: 10, Id: 101, Name: "a", Ts: timestamp.Timestamp{PhysicalTime: 10}}
	visible := &TableItem{AccountId: 1, DatabaseId: 10, Id: 102, Name: "a", Ts: timestamp.Timestamp{PhysicalTime: 40}, Version: 2}
	for _, item := range []*TableItem{
		old,
		{AccountId: 1, DatabaseId: 10, Id: 101, Name: "a", Ts: timestamp.Timestamp{PhysicalTime: 30}, deleted: true},
		{AccountId: 1, DatabaseId: 10, Id: 102, Name: "a", Ts: timestamp.Timestamp{PhysicalTime: 30}},
		visible,
	} {
		cc.setTableItem(item, false)
	}
	ids := []uint64{101, 102, 103, 999, 102}
	want := []*TableItem{nil, visible, nil, nil, visible}
	stamp := timestamp.Timestamp{PhysicalTime: 50}
	start := make(chan struct{})
	ready := make(chan struct{}, 3)
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		ready <- struct{}{}
		<-start
		for i := int64(60); i < 124; i++ {
			cc.setTableItem(&TableItem{AccountId: 1, DatabaseId: 10, Id: 103, Name: "a", Ts: timestamp.Timestamp{PhysicalTime: i}}, false)
		}
	}()
	go func() {
		defer wg.Done()
		ready <- struct{}{}
		<-start
		for range 16 {
			cc.GC(stamp)
		}
	}()
	go func() {
		defer wg.Done()
		ready <- struct{}{}
		<-start
		for range 256 {
			got := lookupTablesByID(cc, 1, 10, ids, stamp)
			for i := range want {
				if got[i] != want[i] {
					t.Errorf("retained snapshot id=%d: got %p, want %p", ids[i], got[i], want[i])
					return
				}
			}
		}
	}()
	for range 3 {
		<-ready
	}
	close(start)
	wg.Wait()
	require.True(t, cc.CanServe(types.BuildTS(50, 0)))
	require.Equal(t, want, lookupTablesByID(cc, 1, 10, ids, stamp))
}

// scanTableByIDForTest is the lookup that preceded the ID index: a walk over
// every table of the account in name order. It defines the expected results.
func scanTableByIDForTest(cc *CatalogCache, accountID uint32, databaseID, tableID uint64, ts timestamp.Timestamp) (rel *TableItem) {
	prevName, prevDatabaseID := "", databaseID
	cc.tables.data.Ascend(&TableItem{AccountId: accountID, DatabaseId: databaseID}, func(item *TableItem) bool {
		if item.AccountId != accountID {
			return false
		}
		if item.DatabaseId != prevDatabaseID {
			if databaseID != 0 {
				return false
			}
			prevDatabaseID, prevName = item.DatabaseId, ""
		}
		if item.Ts.Greater(ts) || item.Name == prevName {
			return true
		}
		prevName = item.Name
		if !item.deleted && item.Id == tableID {
			rel = item
		}
		return rel == nil
	})
	return
}

func lookupTablesByID(cc *CatalogCache, accountID uint32, databaseID uint64, ids []uint64, ts timestamp.Timestamp) []*TableItem {
	items := make([]*TableItem, len(ids))
	for i, id := range ids {
		items[i] = cc.GetTableByIdAndTime(accountID, databaseID, id, ts)
	}
	return items
}

// Apply random CREATE, ALTER, RENAME, TRUNCATE and DROP histories, and compare
// the ID index with the scan at every timestamp, before and after GC.
func TestTableIDIndexMatchesScan(t *testing.T) {
	type table struct {
		account  uint32
		database uint64
		name     string
		id       uint64
	}
	for seed := range uint64(40) {
		rnd := rand.New(rand.NewPCG(seed, 36589))
		cc := NewCatalog()
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		var live []table
		used := map[table]bool{}
		nextID := uint64(1000)
		const steps = 60
		put := func(tbl table, ts int, deleted bool) {
			cc.setTableItem(&TableItem{AccountId: tbl.account, DatabaseId: tbl.database, Name: tbl.name, Id: tbl.id,
				Ts: timestamp.Timestamp{PhysicalTime: int64(ts)}, deleted: deleted}, false)
		}
		randomTable := func() table {
			return table{account: 1 + rnd.Uint32N(2), database: 10 + rnd.Uint64N(2), name: fmt.Sprintf("t%d", rnd.IntN(5))}
		}
		free := func(tbl table) bool { tbl.id = 0; return !used[tbl] }
		mark := func(tbl table, v bool) { tbl.id = 0; used[tbl] = v }
		for ts := 1; ts <= steps; ts++ {
			if len(live) == 0 || rnd.IntN(4) == 0 {
				if tbl := randomTable(); free(tbl) {
					nextID++
					tbl.id = nextID
					mark(tbl, true)
					live = append(live, tbl)
					put(tbl, ts, false)
				}
				continue
			}
			i := rnd.IntN(len(live))
			tbl := live[i]
			switch rnd.IntN(4) {
			case 0: // drop
				put(tbl, ts, true)
				mark(tbl, false)
				live = append(live[:i], live[i+1:]...)
			case 1: // alter
				put(tbl, ts, true)
				put(tbl, ts, false)
			case 2: // truncate
				put(tbl, ts, true)
				nextID++
				live[i].id = nextID
				put(live[i], ts, false)
			case 3: // rename
				to := randomTable()
				to.account, to.database, to.id = tbl.account, tbl.database, tbl.id
				if !free(to) {
					continue
				}
				put(tbl, ts, true)
				put(to, ts, false)
				mark(tbl, false)
				mark(to, true)
				live[i] = to
			}
		}
		check := func(from int) {
			versions := 0
			cc.tables.data.Scan(func(item *TableItem) bool {
				if !item.deleted {
					versions++
				}
				return true
			})
			require.Equal(t, versions, cc.tables.idIndex.Len())
			for at := from; at <= steps+1; at++ {
				ts := timestamp.Timestamp{PhysicalTime: int64(at)}
				for account := uint32(1); account <= 2; account++ {
					for _, database := range []uint64{0, 10, 11} {
						for id := uint64(1000); id <= nextID+1; id++ {
							want := scanTableByIDForTest(cc, account, database, id, ts)
							got := cc.GetTableByIdAndTime(account, database, id, ts)
							if want != got {
								t.Fatalf("seed=%d ts=%d account=%d db=%d id=%d: got %v, want %v", seed, at, account, database, id, got, want)
							}
						}
					}
				}
			}
		}
		check(0)
		cc.GC(timestamp.Timestamp{PhysicalTime: steps / 2})
		check(steps / 2)
	}
}

// A same-key publication may carry another table ID. The old ID must go.
func TestTableIDIndexReplacedVersion(t *testing.T) {
	cc := NewCatalog()
	item := TableItem{AccountId: 1, DatabaseId: 10, Name: "t", Id: 100, Ts: timestamp.Timestamp{PhysicalTime: 1}}
	next := item
	next.Id = 101
	cc.setTableItem(&item, false)
	cc.setTableItem(&next, false)
	require.Nil(t, cc.GetTableById(1, 10, 100))
	require.Same(t, &next, cc.GetTableById(1, 0, 101))
	require.Equal(t, 1, cc.tables.idIndex.Len())
}

func BenchmarkGetTableByID(b *testing.B) {
	for _, tables := range []int{1000, 100000} {
		cc := NewCatalog()
		names := make([]string, tables)
		for i := range tables {
			names[i] = fmt.Sprintf("t%08d", i)
			cc.setTableItem(&TableItem{AccountId: 1, DatabaseId: 10, Name: names[i],
				Id: uint64(i + 1000), Ts: timestamp.Timestamp{PhysicalTime: 1}}, false)
		}
		ts := timestamp.Timestamp{PhysicalTime: 100}
		for name, lookup := range map[string]func(uint64) *TableItem{
			"name": func(id uint64) *TableItem {
				item := &TableItem{AccountId: 1, DatabaseId: 10, Name: names[id-1000], Ts: ts}
				if !cc.GetTable(item) {
					return nil
				}
				return item
			},
			"index": func(id uint64) *TableItem { return cc.GetTableByIdAndTime(1, 0, id, ts) },
			"scan":  func(id uint64) *TableItem { return scanTableByIDForTest(cc, 1, 0, id, ts) },
		} {
			b.Run(fmt.Sprintf("tables=%d/%s", tables, name), func(b *testing.B) {
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					i = (i + 7919) % tables
					if lookup(uint64(i+1000)) == nil {
						b.Fatal("table not found")
					}
				}
			})
		}
	}
}

func readTableByID(t *testing.T, cc *CatalogCache, account uint32, id uint64, ts timestamp.Timestamp) *TableItem {
	found := cc.FindTableByID(account, id, ts)
	if found == nil {
		return nil
	}
	item, err := cc.ReadTable(t.Context(), found, ts)
	require.NoError(t, err)
	return item
}

func TestReadTableByID(t *testing.T) {
	cc, _, _ := newSchemaTestCatalog(t)
	for _, evicted := range []bool{false, true} {
		if evicted {
			forceCold(t, cc)
		}
		decodes := cc.SchemaCacheStats().Decodes
		require.NotNil(t, cc.FindTableByID(7, 9, schemaLookup(105).Ts))
		require.Equal(t, decodes, cc.SchemaCacheStats().Decodes, "finding a table must not decode it")
		item := readTableByID(t, cc, 7, 9, schemaLookup(105).Ts)
		query := schemaLookup(105)
		found, err := cc.GetTableWithSchema(t.Context(), &query)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, query, *item)
	}

	cc.setTableItem(&TableItem{AccountId: 7, DatabaseId: 8, Id: 9, Name: "t", Ts: timestamp.Timestamp{PhysicalTime: 110}, deleted: true}, false)
	for ts, exists := range map[int64]bool{1: false, 109: true, 110: false} {
		require.Equal(t, exists, readTableByID(t, cc, 7, 9, schemaLookup(ts).Ts) != nil)
	}
}
