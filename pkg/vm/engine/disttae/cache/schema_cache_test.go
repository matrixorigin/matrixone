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

package cache

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func schemaLookup(at int64) TableItem {
	return TableItem{AccountId: 7, DatabaseId: 8, Name: "t", Ts: timestamp.Timestamp{PhysicalTime: at}}
}

func newSchemaTestCatalog(t *testing.T) (*CatalogCache, *TableItem, Columns) {
	t.Helper()
	cc := NewCatalogWithSchemaCache(SchemaCacheConfig{MemoryBudget: 32 << 20})
	cc.CompleteReplay()
	t.Cleanup(cc.CloseSchemaCache)
	_, orig, cols := columnUpdateFixture(t, 6)
	typ := types.T_varchar.ToType()
	wire, err := typ.Marshal()
	require.NoError(t, err)
	cols[1].Name = "__mo_cbkey_001a001b"
	cols[1].Typ = wire
	cols[1].IsHidden = 1
	enum := types.T_enum.ToType()
	enum.SetEnumEncoding(types.EnumEncodingFramed)
	enum.SetEnumCollation(types.EnumCollationUTF8Bin)
	cols[3].Typ, err = enum.Marshal()
	require.NoError(t, err)
	cols[3].EnumValues = "red,green,blue"
	InitTableItemWithColumns(orig, cols)
	header := schemaLookup(100)
	header.Id = 9
	header.PrimaryIdx, header.ClusterByIdx, header.PrimarySeqnum = -1, -1, -1
	header.CPKey = []byte("table-9")
	cc.setTableItem(&header, true)
	cc.InsertColumns(columnUpdateBatch(t, cols, 100))
	current := cc.GetTableById(7, 8, 9)
	require.NotNil(t, current.ref)
	require.Equal(t, orig.ReadPlanTableDef(), current.ref.hot.Load().planner)
	return cc, current, cols
}

func forceCold(t *testing.T, cc *CatalogCache) {
	t.Helper()
	m := cc.residency
	m.mu.Lock()
	high, low := m.high, m.low
	m.high, m.low = 1, 0
	m.scheduleLocked()
	done := m.trimming
	m.mu.Unlock()
	require.NotNil(t, done)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("schema trim did not finish")
	}
	m.mu.Lock()
	m.high, m.low = high, low
	m.mu.Unlock()
	require.Zero(t, cc.SchemaCacheStats().Resident)
}

func TestCatalogSchemaResidency(t *testing.T) {
	cc, item, _ := newSchemaTestCatalog(t)
	expected := item.ref.hot.Load()
	hot := schemaLookup(105)
	found, err := cc.GetTableWithSchema(t.Context(), &hot)
	require.NoError(t, err)
	require.True(t, found)
	require.Same(t, expected.planner, hot.ReadPlanTableDef())
	forceCold(t, cc)
	require.Nil(t, item.ref.hot.Load())
	require.Same(t, expected.planner, hot.ReadPlanTableDef(), "eviction invalidated an open relation")
	query := schemaLookup(105)
	require.True(t, cc.GetTable(&query))
	require.Equal(t, 0, query.PrimaryIdx)
	require.Equal(t, 1, query.ClusterByIdx)
	require.Equal(t, item, cc.GetTableByIdAndTime(7, 8, 9, query.Ts))
	require.Zero(t, cc.SchemaCacheStats().Decodes)
	require.Positive(t, cc.SchemaCacheStats().EncodedBytes)
	found, err = cc.GetTableWithSchema(t.Context(), &query)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, expected.planner, query.ReadPlanTableDef())
	require.Equal(t, hot.SchemaSource().Columns(false), query.SchemaSource().Columns(false))
	require.Nil(t, query.Defs)
	byID, err := cc.ReadPlanTableDefByID(t.Context(), 7, 8, 9)
	require.NoError(t, err)
	require.Same(t, query.ReadPlanTableDef(), byID)
	forceCold(t, cc)
	byID, err = cc.ReadPlanTableDefByID(t.Context(), 7, 8, 9)
	require.NoError(t, err)
	require.Equal(t, expected.planner, byID)
	require.EqualValues(t, 1, cc.SchemaCacheStats().Encodes)
	require.EqualValues(t, 2, cc.SchemaCacheStats().Decodes)
}

func TestReadColdTableByIDAfterReplacement(t *testing.T) {
	cc, item, _ := newSchemaTestCatalog(t)
	want := item.ref.hot.Load().planner
	forceCold(t, cc)
	at := schemaLookup(105).Ts
	found := cc.GetTableByIdAndTime(7, 0, 9, at)
	require.Same(t, item, found)

	next := schemaLookup(110)
	next.Id = 10
	cc.setTableItem(&next, true)
	require.Nil(t, cc.GetTableById(7, 8, 9))
	require.Same(t, &next, cc.GetTableByName(7, 8, next.Name))
	require.Zero(t, cc.SchemaCacheStats().Decodes)
	read, err := cc.ReadTable(t.Context(), found, at)
	require.NoError(t, err)
	require.Equal(t, item.Id, read.Id)
	require.Equal(t, at, read.Ts)
	require.Equal(t, want, read.ReadPlanTableDef())
	require.EqualValues(t, 1, cc.SchemaCacheStats().Decodes)
}

func TestCatalogSchemaColdHeader(t *testing.T) {
	cc, _, cols := newSchemaTestCatalog(t)
	header := schemaLookup(200)
	header.Id = 9
	header.CPKey = []byte("table-9")
	header.ExtraInfo = &api.SchemaExtra{FeatureFlag: features.IndexTable | features.Partitioned}
	cc.setTableItem(&header, true)
	cc.InsertColumns(columnUpdateBatch(t, cols, 200))
	forceCold(t, cc)

	q := schemaLookup(205)
	require.True(t, cc.GetTable(&q))
	require.True(t, q.IsIndexTable())
	require.True(t, q.IsPartitionTable())
	require.Zero(t, cc.SchemaCacheStats().Decodes)

	def, err := cc.ReadPlanTableDefByID(t.Context(), 7, 8, 9)
	require.NoError(t, err)
	require.Equal(t, header.ExtraInfo.FeatureFlag, def.FeatureFlag)
	require.EqualValues(t, 1, cc.SchemaCacheStats().Decodes)
}

func TestCatalogSchemaOpenDuringUnrelatedColumnBatch(t *testing.T) {
	cc, _, _ := newSchemaTestCatalog(t)
	for _, cold := range []bool{false, true} {
		if cold {
			forceCold(t, cc)
		}
		func() {
			cc.tableChange.Lock()
			defer cc.tableChange.Unlock()
			done := make(chan bool, 1)
			go func() {
				q := schemaLookup(100)
				ok, err := cc.GetTableWithSchema(t.Context(), &q)
				done <- err == nil && ok && q.ReadPlanTableDef() != nil
			}()
			select {
			case ok := <-done:
				require.True(t, ok)
			case <-time.After(3 * time.Second):
				t.Fatal("published table waited for an unrelated DDL batch")
			}
		}()
	}
}

func TestCatalogSchemaInitialPublication(t *testing.T) {
	cc, _, cols := newSchemaTestCatalog(t)
	for i := range cols {
		cols[i].TableName, cols[i].TableId = "other", 19
	}
	header := schemaLookup(100)
	header.Id, header.Name, header.CPKey = 19, "other", []byte("other")
	cc.setTableItem(&header, true)
	bat := columnUpdateBatch(t, cols, 100)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			<-start
			for range 100 {
				q := schemaLookup(100)
				q.Name = "other"
				ok, err := cc.GetTableWithSchema(t.Context(), &q)
				if err != nil || !ok || q.Id != 19 || q.ref != nil {
					t.Errorf("bad initial publication: found=%t err=%v", ok, err)
					return
				}
				if def := q.ReadPlanTableDef(); def != nil && len(def.Cols) != len(cols) {
					t.Errorf("observed partially initialized columns")
					return
				}
			}
		})
	}
	close(start)
	cc.InsertColumns(bat)
	wg.Wait()
	require.Nil(t, header.ref)
	require.NotNil(t, cc.GetTableById(7, 8, 19).ref)
}

func TestCatalogSchemaSameTimestamp(t *testing.T) {
	cc, old, cols := newSchemaTestCatalog(t)
	expected := old.ref.hot.Load()
	forceCold(t, cc)
	cols[0].Comment = "new"
	cc.InsertColumns(columnUpdateBatch(t, cols, 100))
	current := cc.GetTableById(7, 8, 9)
	require.NotSame(t, old.ref, current.ref)
	require.True(t, old.ref.retired)
	got, err := cc.residency.resolve(t.Context(), old.ref)
	require.NoError(t, err)
	require.Equal(t, expected, got)
	require.Nil(t, old.ref.hot.Load())
	after := schemaLookup(100)
	found, err := cc.GetTableWithSchema(t.Context(), &after)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "new", after.ReadPlanTableDef().Cols[0].Comment)
}

func TestCatalogSchemaColdReadSurvivesGC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cc, original, _ := newSchemaTestCatalog(t)
		expected := original.ref.hot.Load()
		forceCold(t, cc)
		// Block both readers after MVCC selection and before decoding.
		slots := cc.residency.readers
		for range cap(slots) {
			slots <- struct{}{}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		canceled := make(chan error, 1)
		go func() { _, err := cc.ReadPlanTableDefByID(ctx, 7, 8, 9); canceled <- err }()
		q := schemaLookup(120)
		done := make(chan error, 1)
		go func() { _, err := cc.GetTableWithSchema(t.Context(), &q); done <- err }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)
		require.Zero(t, cc.SchemaCacheStats().Decodes)
		drop := schemaLookup(200)
		drop.Id, drop.deleted = 9, true
		cc.setTableItem(&drop, false)
		replacement := schemaLookup(300)
		replacement.Id = 10
		cc.setTableItem(&replacement, true)
		require.Nil(t, cc.GetTableByIdAndTime(7, 8, 9, replacement.Ts))
		cc.GC(timestamp.Timestamp{PhysicalTime: 400})
		require.True(t, original.ref.retired)
		require.Zero(t, cc.SchemaCacheStats().EncodedBytes)
		<-slots
		require.NoError(t, <-done)
		require.Equal(t, expected.planner, q.ReadPlanTableDef())
		require.Nil(t, original.ref.hot.Load())
		require.Zero(t, cc.SchemaCacheStats().Resident)
	})
}

func TestCatalogSchemaConcurrentDecode(t *testing.T) {
	before := testutil.ToFloat64(schemaDecodes)
	cc, item, _ := newSchemaTestCatalog(t)
	expected := item.ref.hot.Load()
	forceCold(t, cc)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			def, err := cc.ReadPlanTableDefByID(t.Context(), 7, 8, 9)
			if err != nil || def == nil || def.TblId != expected.planner.TblId {
				t.Errorf("unexpected schema: %v, %v", def, err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, cc.SchemaCacheStats().Decodes)
	require.Equal(t, before+1, testutil.ToFloat64(schemaDecodes))
	require.Equal(t, expected, item.ref.hot.Load())
	forceCold(t, cc)
	cc.CloseSchemaCache()
	got, err := cc.residency.resolve(t.Context(), item.ref)
	require.NoError(t, err)
	require.Equal(t, expected, got)
	require.Nil(t, item.ref.hot.Load())
}

func TestCatalogSchemaReplayAndRejection(t *testing.T) {
	require.Nil(t, NewCatalogWithSchemaCache(SchemaCacheConfig{}).residency)
	cc := NewCatalogWithSchemaCache(SchemaCacheConfig{MemoryBudget: 32 << 20})
	t.Cleanup(cc.CloseSchemaCache)
	m := cc.residency
	m.high, m.low = 1, 0
	_, item, cols := columnUpdateFixture(t, 6)
	item.schema.planner.Cols[0].Default.XXX_unrecognized = []byte{}
	m.publish(item, cols)
	require.NotNil(t, item.ref)
	require.Nil(t, m.trimming)
	cc.CompleteReplay()
	m.mu.Lock()
	done := m.trimming
	m.mu.Unlock()
	if done != nil {
		<-done
	}
	require.EqualValues(t, 1, cc.SchemaCacheStats().Rejected)
	require.NotNil(t, item.ref.hot.Load())
	require.Nil(t, item.ref.image)
}

func TestCatalogBudgetSplit(t *testing.T) {
	cc := NewCatalogWithSchemaCache(SchemaCacheConfig{MemoryBudget: 640 << 20})
	t.Cleanup(cc.CloseSchemaCache)
	cc.LoadAccountsOnDemand(nil, nil)
	require.EqualValues(t, 320<<20, cc.accounts.limit)
	require.EqualValues(t, 256<<20, cc.residency.high)
	require.EqualValues(t, 192<<20, cc.residency.low)

	uncapped := NewCatalogWithSchemaCache(SchemaCacheConfig{})
	uncapped.LoadAccountsOnDemand(nil, nil)
	require.Zero(t, uncapped.accounts.limit)
	require.Nil(t, uncapped.residency)
}

func TestCatalogConstraintAccounting(t *testing.T) {
	_, src, cols := columnUpdateFixture(t, 1)
	// An empty child list has a wire header but no decoded IDs.
	for _, tc := range []struct {
		name string
		ids  []uint64
	}{
		{"no constraint", nil},
		{"empty list", []uint64{}},
		{"child tables", []uint64{11, 12, 13}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var raw []byte
			if tc.ids != nil {
				var err error
				raw, err = (&engine.ConstraintDef{Cts: []engine.Constraint{
					&engine.RefChildTableDef{Tables: tc.ids},
				}}).MarshalBinary()
				require.NoError(t, err)
				require.NotEmpty(t, raw)
			}
			header := *src
			header.schema, header.Constraint = nil, raw
			want := tableItemWeight(src) + int64(len(raw))
			require.Equal(t, want, tableItemWeight(&header))
			direct := header
			InitTableItemWithColumns(&direct, cols)
			require.Nil(t, direct.Constraint)
			require.Equal(t, want, tableItemWeight(&direct))

			cc := newAccountModel(t, 0).lazy
			cc.accounts.load = func(context.Context, uint32, timestamp.Timestamp) (AccountRows, error) {
				return AccountRows{At: physical(100), Tables: []*TableItem{&header},
					Columns: map[TableItemKey]Columns{tableItemKey(&header): cols}}, nil
			}
			pin, err := cc.AcquireAccount(t.Context(), header.AccountId)
			require.NoError(t, err)
			pin.Release()
			check := func() {
				t.Helper()
				require.Equal(t, raw, header.ConstraintBytes())
				require.Equal(t, want, tableItemWeight(&header))
				require.Equal(t, accountStateWeight+want, cc.AccountCacheStats().Bytes)
			}
			check()
			decoded := schemaWeight(src, cols) + int64(8*len(tc.ids))
			require.Equal(t, decoded, cc.SchemaCacheStats().ResidentBytes)
			forceCold(t, cc)
			check()
			_, err = cc.residency.resolve(t.Context(), header.ref)
			require.NoError(t, err)
			check()
			require.Equal(t, decoded, cc.SchemaCacheStats().ResidentBytes)
			unloadAll(cc)
			require.Zero(t, cc.AccountCacheStats().Bytes)
			require.Zero(t, cc.SchemaCacheStats().ResidentBytes)
			require.Zero(t, cc.SchemaCacheStats().EncodedBytes)
		})
	}
}

func TestCatalogSchemaConstraintWeight(t *testing.T) {
	// Keep 1 MiB for decoded schemas so the constraint fits the single-item limit.
	cc := NewCatalogWithSchemaCache(SchemaCacheConfig{MemoryBudget: 2 << 20})
	t.Cleanup(cc.CloseSchemaCache)
	_, item, cols := columnUpdateFixture(t, 1)
	base := schemaWeight(item, cols)
	ids := make([]uint64, 2048)
	for i := range ids {
		ids[i] = uint64(i + 100)
	}
	raw, err := (&engine.ConstraintDef{Cts: []engine.Constraint{
		&engine.RefChildTableDef{Tables: ids},
	}}).MarshalBinary()
	require.NoError(t, err)
	item.Constraint = raw
	InitTableItemWithColumns(item, cols)
	cc.residency.publish(item, cols)
	require.NotNil(t, item.ref)
	weight := cc.SchemaCacheStats().ResidentBytes
	require.GreaterOrEqual(t, weight, base+int64(8*len(ids)))

	cc.CompleteReplay()
	forceCold(t, cc)
	require.Zero(t, cc.SchemaCacheStats().ResidentBytes)
	s, err := cc.residency.resolve(t.Context(), item.ref)
	require.NoError(t, err)
	require.Equal(t, ids, s.planner.RefChildTbls)
	require.Equal(t, weight, cc.SchemaCacheStats().ResidentBytes)
}

func TestCatalogSchemaSizeLimit(t *testing.T) {
	cc := NewCatalogWithSchemaCache(SchemaCacheConfig{MemoryBudget: 1 << 20})
	t.Cleanup(cc.CloseSchemaCache)
	_, normal, cols := columnUpdateFixture(t, 32)
	cc.residency.publish(normal, cols)
	require.NotNil(t, normal.ref)
	_, wide, cols := columnUpdateFixture(t, 256)
	original := wide.schema
	cc.residency.publish(wide, cols)
	require.Nil(t, wide.ref)
	require.Same(t, original, wide.schema)
	require.EqualValues(t, 1, cc.SchemaCacheStats().Oversized)
	require.Zero(t, cc.SchemaCacheStats().Rejected)
}

func TestCatalogSchemaExclusions(t *testing.T) {
	cc, item, cols := newSchemaTestCatalog(t)
	for _, id := range []uint64{catalog.MO_DATABASE_ID, catalog.MO_TABLES_ID, catalog.MO_COLUMNS_ID, catalog.MO_TABLES_LOGICAL_ID_INDEX_ID} {
		v := schemaLookup(100)
		v.Id, v.schema = id, item.ref.hot.Load()
		cc.residency.publish(&v, cols)
		require.Nil(t, v.ref)
		require.NotNil(t, v.schema)
	}
}
