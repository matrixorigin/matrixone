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

package catalog

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/stretchr/testify/require"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// blockedSource loads a table when finish is closed, or fails when the load is
// canceled.
type blockedSource struct {
	TableSource
	finish  chan struct{}
	started atomic.Int32
	ended   atomic.Int32
}

func (s *blockedSource) LoadTable(ctx context.Context, db *DBEntry, _ uint32, _ string, id uint64) (*TableEntry, error) {
	s.started.Add(1)
	defer s.ended.Add(1)
	select {
	case <-s.finish:
		return MockTableEntryWithDB(db, id), nil
	case <-ctx.Done():
		return nil, errors.New("read was canceled")
	}
}

func (s *blockedSource) TableVersion(context.Context, *DBEntry, uint32, string, uint64, types.TS) (uint32, error) {
	return 0, nil
}

func (s *blockedSource) TableID(context.Context, *DBEntry, uint32, string) (uint64, error) {
	return 1000, nil
}

func (s *blockedSource) TableIDs(context.Context) (*roaring64.Bitmap, error) {
	return roaring64.New(), nil
}

type openResult struct {
	table *TableEntry
	err   error
}

func newBlockedCatalog(t *testing.T) (*Catalog, *blockedSource, func(context.Context, uint64) <-chan openResult) {
	catalog := MockCatalog(nil)
	source := &blockedSource{finish: make(chan struct{})}
	catalog.SetTableSource(source)
	db, err := catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	return catalog, source, func(ctx context.Context, id uint64) <-chan openResult {
		result := make(chan openResult, 1)
		go func() {
			table, err := catalog.OpenTable(ctx, db, 0, "", id, types.TS{})
			result <- openResult{table, err}
		}()
		return result
	}
}

// The caller that starts a load does not own it: its cancellation ends only its
// own wait.
func TestOpenTableSharesLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog, source, open := newBlockedCatalog(t)
		defer catalog.StopLoading()

		gone := errors.New("the client is gone")
		ctx, cancel := context.WithCancelCause(context.Background())
		first := open(ctx, 1000)
		synctest.Wait()
		require.EqualValues(t, 1, source.started.Load())
		others := make([]<-chan openResult, 0, 10)
		for range 10 {
			others = append(others, open(context.Background(), 1000))
		}
		synctest.Wait() // all of them wait for the load

		cancel(gone)
		require.ErrorIs(t, (<-first).err, gone)
		synctest.Wait()
		require.Zero(t, source.ended.Load())
		for _, other := range others {
			require.Empty(t, other)
		}

		close(source.finish)
		table := (<-others[0]).table
		require.NotNil(t, table)
		for _, other := range others[1:] {
			result := <-other
			require.NoError(t, result.err)
			require.Same(t, table, result.table)
		}
		require.EqualValues(t, 1, source.started.Load())
		require.EqualValues(t, len(others), table.pins.Load())

		// A caller that is canceled already does not start a load.
		require.ErrorIs(t, (<-open(ctx, 1001)).err, gone)
		require.EqualValues(t, 1, source.started.Load())
	})
}

func TestStopLoading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog, source, open := newBlockedCatalog(t)
		close(source.finish)
		require.NoError(t, (<-open(context.Background(), 1000)).err)

		source.finish = make(chan struct{})
		waiting := make([]<-chan openResult, 0, 6)
		for id := range uint64(3) {
			waiting = append(waiting, open(context.Background(), 1001+id), open(context.Background(), 1001+id))
		}
		synctest.Wait()
		require.EqualValues(t, 4, source.started.Load())

		// It returns after all loads, and their callers get the reason.
		catalog.StopLoading()
		require.EqualValues(t, 4, source.ended.Load())
		for _, result := range waiting {
			require.ErrorIs(t, (<-result).err, ErrCatalogClosed)
		}

		// Then no load starts, but open tables can be used.
		require.ErrorIs(t, (<-open(context.Background(), 1001)).err, ErrCatalogClosed)
		require.EqualValues(t, 4, source.started.Load())
		require.NoError(t, (<-open(context.Background(), 1000)).err)
		catalog.StopLoading()
	})
}

// A database must not keep the memory of its largest number of open tables.
func TestDatabaseShrinksAfterUnload(t *testing.T) {
	db := NewDBEntryWithID(MockCatalog(nil), "db", "", "", 1000, nil)
	empty := db.MemorySize()
	tables := make([]*TableEntry, 300)
	for i := range tables {
		tables[i] = MockTableEntryWithDB(db, uint64(2000+i))
		schema := MockSchema(1, 0)
		schema.Name = fmt.Sprintf("t%d", i)
		tables[i].schema.Store(schema)
		tables[i].CreateWithTSLocked(types.BuildTS(1, 0), &TableMVCCNode{Schema: schema})
		db.Lock()
		require.NoError(t, db.AddEntryLocked(tables[i], nil, true))
		db.Unlock()
	}
	full := db.MemorySize()
	require.Greater(t, full, empty+300*50)

	for _, table := range tables[10:] {
		require.True(t, db.UnloadTable(table))
	}
	require.Less(t, db.MemorySize(), full/4)
	require.Len(t, db.nameNodes, 10)
	for _, table := range tables[:10] {
		found, err := db.GetTableEntryByID(table.ID)
		require.NoError(t, err)
		require.Same(t, table, found)
		require.Same(t, table, db.nameNodes[table.GetFullName()].GetNode().GetPayload())
	}
	require.Equal(t, 10, db.CoarseTableCnt())
}
