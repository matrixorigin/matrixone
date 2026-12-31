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

package test

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
)

// newCleanTables makes tables with 25 rows each, which can be unloaded. The caller
// gets a pin of their database.
func newCleanTables(t *testing.T, tae *testutil.TestEngine, count int) (db *catalog.DBEntry, tables []*catalog.TableEntry) {
	schemas := make([]*catalog.Schema, count)
	for i := range schemas {
		schema := catalog.MockSchemaAll(3, 1)
		schema.Name = fmt.Sprintf("t%d", i)
		schema.Extra.BlockMaxRows = 10
		schema.Extra.ObjectMaxBlocks = 2
		schemas[i] = schema
		tae.BindSchema(schema)
		bat := testutils.MockSchemaBatch(schema, 25)
		tae.CreateRelAndAppend2(bat, i == 0)
		bat.Close()
	}
	tae.ForceCheckpoint()
	tae.ForceCheckpoint()
	for _, schema := range schemas {
		tae.BindSchema(schema)
		txn, rel := tae.GetRelation()
		tables = append(tables, rel.GetMeta().(*catalog.TableEntry))
		require.NoError(t, txn.Rollback(context.Background()))
	}
	db, err := tae.Catalog.OpenDatabase(context.Background(), tables[0].GetDB().ID)
	require.NoError(t, err)
	require.Same(t, tables[0].GetDB(), db)
	return db, tables
}

func TestOpenTable(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 3)
	open := func(table *catalog.TableEntry, name string, snapshot types.TS) (*catalog.TableEntry, error) {
		return tae.Catalog.OpenTable(ctx, db, db.GetTenantID(), name, table.ID, snapshot)
	}

	// An open table is returned as it is, and is not unloaded while pinned.
	got, err := open(tables[0], "", types.TS{})
	require.NoError(t, err)
	require.Same(t, tables[0], got)
	require.False(t, db.UnloadTable(got))
	got.Unpin()
	require.Panics(t, got.Unpin)

	// Transactions pin their tables until they end, also if they only read.
	for _, commit := range []bool{true, false} {
		tae.BindSchema(tables[1].GetLastestSchema(false))
		txn, _ := tae.GetRelation()
		require.False(t, db.UnloadTable(tables[1]))
		if commit {
			require.NoError(t, txn.Commit(ctx))
		} else {
			require.NoError(t, txn.Rollback(ctx))
		}
	}

	// A table is loaded once for concurrent callers. Its name can be missing or
	// wrong.
	for _, name := range []string{"t1", "", "t0"} {
		table, err := db.PinTable(tables[1].ID)
		require.NoError(t, err)
		table.Unpin()
		_, wantObjects := describeTable(t, table)
		require.True(t, db.UnloadTable(table))
		require.False(t, db.UnloadTable(table))
		_, err = db.PinTable(table.ID)
		require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))

		opened := make([]*catalog.TableEntry, 20)
		var wg sync.WaitGroup
		for i := range opened {
			wg.Go(func() {
				var err error
				opened[i], err = open(tables[1], name, types.TS{})
				require.NoError(t, err)
			})
		}
		wg.Wait()
		for _, entry := range opened {
			require.NotSame(t, table, entry)
			require.Same(t, opened[0], entry)
			require.False(t, db.UnloadTable(entry))
			entry.Unpin()
		}
		_, objects := describeTable(t, opened[0])
		require.Equal(t, wantObjects, objects)
	}

	// The loaded table can be read and written.
	require.True(t, db.UnloadTable(tables[2]))
	loaded, err := open(tables[2], "t2", types.TS{})
	require.NoError(t, err)
	loaded.Unpin()
	tae.BindSchema(loaded.GetLastestSchema(false))
	tae.CheckRowsByScan(25, true)
	require.NoError(t, tae.DeleteAll(true))
	tae.CheckRowsByScan(0, true)

	// Tables that do not exist, and canceled callers.
	_, err = tae.Catalog.OpenTable(ctx, db, 0, "t0", 1<<40, types.TS{})
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = tae.Catalog.OpenTable(canceled, db, 0, "t0", 1<<40, types.TS{})
	require.ErrorIs(t, err, context.Canceled)

	system, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	columns, err := system.GetTableEntryByID(pkgcatalog.MO_COLUMNS_ID)
	require.NoError(t, err)
	require.False(t, system.UnloadTable(columns))
}

// A table that is loaded after a GC of the catalog has the same objects as one
// that the GC cleaned, wherever the checkpoints have the drops.
func TestLoadTableAfterCatalogGC(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, entries := newCleanTables(t, tae, 1)
	table := entries[0]
	tae.BindSchema(table.GetLastestSchema(false))
	require.NoError(t, tae.DeleteAll(true))
	tae.CompactBlocks(false) // drops objects
	tae.ForceCheckpoint()
	tae.ForceCheckpoint()

	type row struct {
		objectType   int8
		stats        objectio.ObjectStats
		create, drop types.TS
	}
	var rows []row
	require.NoError(t, logtail.VisitTableInCheckpoints(ctx, tae.BGCheckpointRunner.FinishedCheckpoints(), table.ID, tae.Opts.Fs,
		func(objectType int8, stats objectio.ObjectStats, create, drop types.TS) {
			rows = append(rows, row{objectType, stats, create, drop})
		}))
	require.True(t, slices.ContainsFunc(rows, func(r row) bool { return !r.drop.IsEmpty() }))
	separate := make([]row, 0, 2*len(rows)) // all creations, then all drops
	for _, r := range rows {
		separate = append(separate, row{r.objectType, r.stats, r.create, types.TS{}})
	}
	for _, r := range rows {
		if !r.drop.IsEmpty() {
			separate = append(separate, r)
		}
	}
	reversed := slices.Clone(separate)
	slices.Reverse(reversed)

	load := func(rows []row) string {
		txn, err := tae.StartTxn(nil)
		require.NoError(t, err)
		defer txn.Rollback(ctx)
		loader := &catalog.TableLoader{Scan: tables.ScanSysTableByKey,
			Objects: func(_ context.Context, _ uint64, visit func(int8, objectio.ObjectStats, types.TS, types.TS)) error {
				for _, r := range rows {
					visit(r.objectType, r.stats, r.create, r.drop)
				}
				return nil
			}}
		entry, err := loader.Load(ctx, txn, db, 0, "t0", table.ID)
		require.NoError(t, err)
		_, objects := describeTable(t, entry)
		return fmt.Sprint(objects)
	}
	_, before := describeTable(t, table)
	require.Equal(t, fmt.Sprint(before), load(rows))
	require.Equal(t, fmt.Sprint(before), load(separate))

	tae.Catalog.GCByTS(ctx, tae.TxnMgr.Now())
	_, after := describeTable(t, table)
	require.NotEqual(t, before, after)
	for _, order := range [][]row{rows, separate, reversed} {
		require.Equal(t, fmt.Sprint(after), load(order))
	}
}

// A transaction that is older than the load must not use a newer schema.
func TestOpenTableWithOldSnapshot(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 2)
	before := tae.TxnMgr.Now()

	tae.BindSchema(tables[0].GetLastestSchema(false))
	txn, rel := tae.GetRelation()
	old := rel.Schema(false).(*catalog.Schema)
	require.NoError(t, rel.AlterTable(ctx, api.NewUpdateCommentReq(0, 0, "changed")))
	database, err := txn.GetDatabase(testutil.DefaultTestDB)
	require.NoError(t, err)
	require.NoError(t, testutil.ReplaceRelationCatalogRows(ctx, txn, database, rel, old))
	require.NoError(t, txn.Commit(ctx))
	after := tae.TxnMgr.Now()
	tae.ForceCheckpoint()
	tae.ForceCheckpoint()

	for i, table := range tables {
		require.True(t, db.UnloadTable(table))
		for _, snapshot := range []types.TS{after, before, after, before, tae.TxnMgr.Now()} {
			opened, err := tae.Catalog.OpenTable(ctx, db, db.GetTenantID(), fmt.Sprintf("t%d", i), table.ID, snapshot)
			if i == 0 && snapshot == before {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				continue
			}
			require.NoError(t, err)
			opened.Unpin()
		}
	}
	// The failed attempts did not leave a pin.
	opened, err := db.PinTable(tables[0].ID)
	require.NoError(t, err)
	opened.Unpin()
	require.True(t, db.UnloadTable(opened))
	// The table did not exist.
	_, err = tae.Catalog.OpenTable(ctx, db, db.GetTenantID(), "t0", tables[0].ID, types.BuildTS(1, 0))
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
}

// A table is found by its ID alone, and the load reads all of mo_tables only if
// nothing else finds it.
func TestLoadTableByID(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tableEntries := newCleanTables(t, tae, 3)

	// Tables of the system database, which has tables of all accounts.
	txn, err := tae.StartTxn(nil)
	require.NoError(t, err)
	system, err := txn.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	for i := range 2 {
		schema := catalog.MockSchemaAll(3, 1)
		schema.Name = fmt.Sprintf("s%d", i)
		rel, err := testutil.CreateRelation2(ctx, txn, system, schema)
		require.NoError(t, err)
		tableEntries = append(tableEntries, rel.GetMeta().(*catalog.TableEntry))
	}
	// The index has some of the tables, and one row is out of date.
	index, err := system.GetRelationByID(pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID)
	require.NoError(t, err)
	addToIndex := func(table *catalog.TableEntry, database, name string) {
		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeUint32(0)
		packer.EncodeStringType([]byte(database))
		packer.EncodeStringType([]byte(name))
		mp := engine.DebugAllocator
		bat := batch.NewBatchWithDeletes(0)
		defer bat.Close()
		for _, typ := range []types.T{types.T_uint64, types.T_varchar} {
			bat.AddVector(vector.NewVec(typ.ToType(), mp))
		}
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], table.ID, false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], packer.Bytes(), false, mp))
		require.NoError(t, index.Append(ctx, bat))
	}
	addToIndex(tableEntries[0], testutil.DefaultTestDB, "t0")
	addToIndex(tableEntries[1], testutil.DefaultTestDB, "t2")
	addToIndex(tableEntries[3], pkgcatalog.MO_CATALOG, "s0")
	require.NoError(t, txn.Commit(ctx))
	sysDB, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)

	const (
		byName   = "2 " + pkgcatalog.SystemRelAttr_CPKey
		byIndex  = "4 " + pkgcatalog.IndexTableIndexColName
		byColumn = "2 " + pkgcatalog.SystemRelAttr_ID
	)
	check := func() {
		for _, c := range []struct {
			db    *catalog.DBEntry
			table int
			name  string
			scans []string
		}{
			{db, 0, "t0", []string{byName}},
			{db, 0, "", []string{byIndex, byName}},
			{db, 0, "old", []string{byName, byIndex, byName}},
			{db, 1, "", []string{byIndex, byName, byName}},
			{db, 2, "", []string{byIndex, byName}},
			{sysDB, 3, "", []string{byIndex, byName}},
			{sysDB, 4, "", []string{byIndex, byColumn}},
			{sysDB, 4, "s1", []string{byName}},
		} {
			txn, err := tae.StartTxn(nil)
			require.NoError(t, err)
			var scans []string
			loader := catalog.TableLoader{Scan: func(ctx context.Context, table *catalog.TableEntry, txn txnif.AsyncTxn,
				columns []string, column string, key []byte, visit func(*batch.BatchWithDeletes, int) error) error {
				scans = append(scans, fmt.Sprint(table.ID, " ", column))
				return tables.ScanSysTableByKey(ctx, table, txn, columns, column, key, visit)
			}}
			_, err = loader.Version(ctx, txn, c.db, 0, c.name, tableEntries[c.table].ID)
			require.NoError(t, err)
			require.Equal(t, c.scans, scans, "table %d, name %q", c.table, c.name)
			_, err = loader.Version(ctx, txn, c.db, 0, c.name, 1<<40)
			require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
			require.NoError(t, txn.Rollback(ctx))
		}
	}
	check() // from memory
	tae.ForceCheckpoint()
	tae.ForceCheckpoint()
	check() // from objects

	txn, err = tae.StartTxn(nil)
	require.NoError(t, err)
	defer txn.Rollback(ctx)
	moTables, err := sysDB.GetTableEntryByID(pkgcatalog.MO_TABLES_ID)
	require.NoError(t, err)
	require.ErrorContains(t, tables.ScanSysTableByKey(ctx, moTables, txn, nil, "missing", []byte("key"), nil), "no column missing")
}

// Rows in memory are found through the index of the primary key. The rows must be
// the same as those of a full scan, also while other transactions commit.
func TestScanSysTableByKeyInMemory(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer func() { _ = tae.Close() }()
	newCleanTables(t, tae, 1)
	const writers, tablesOfWriter = 4, 40
	name := func(writer, table int) string { return fmt.Sprintf("w%d_%d", writer, table) }

	sysDB, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	check := func(rnd *rand.Rand) error {
		start := func() (txnif.AsyncTxn, error) { return tae.StartTxn(nil) }
		if rnd.IntN(2) == 0 {
			// This snapshot has transactions that are just about to commit.
			start = func() (txnif.AsyncTxn, error) {
				return tae.StartTxnWithStartTSAndSnapshotTS(nil, tae.TxnMgr.Now())
			}
		}
		txn, err := start()
		if err != nil {
			return err
		}
		defer txn.Rollback(ctx)
		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeUint32(0)
		packer.EncodeStringType([]byte(testutil.DefaultTestDB))
		if rnd.IntN(4) > 0 {
			packer.EncodeStringType([]byte(name(rnd.IntN(writers), rnd.IntN(tablesOfWriter))))
		}
		key := packer.Bytes()
		for _, c := range []struct {
			table  uint64
			column string
		}{
			{pkgcatalog.MO_COLUMNS_ID, pkgcatalog.SystemColAttr_CPKey},
			{pkgcatalog.MO_TABLES_ID, pkgcatalog.SystemRelAttr_CPKey},
		} {
			entry, err := sysDB.GetTableEntryByID(c.table)
			if err != nil {
				return err
			}
			idx := entry.GetLastestSchema(false).GetColIdx(c.column)
			var found, want []string
			if err = tables.ScanSysTableByKey(ctx, entry, txn, nil, c.column, key, func(bat *batch.BatchWithDeletes, row int) error {
				found = append(found, bat.Vecs[idx].GetStringAt(row))
				return nil
			}); err != nil {
				return err
			}
			if err = tables.ScanSysTable(ctx, entry, txn, func(bat *batch.BatchWithDeletes, row int) error {
				if v := bat.Vecs[idx].GetStringAt(row); strings.HasPrefix(v, string(key)) {
					want = append(want, v)
				}
				return nil
			}); err != nil {
				return err
			}
			slices.Sort(found)
			slices.Sort(want)
			if !slices.Equal(want, found) {
				return moerr.NewInternalErrorNoCtxf("table %d: found %d rows, want %d", c.table, len(found), len(want))
			}
		}
		return nil
	}

	var group, readers errgroup.Group
	var done atomic.Bool
	for reader := range 4 {
		readers.Go(func() error {
			rnd := rand.New(rand.NewPCG(uint64(reader), 0))
			for !done.Load() {
				if err := check(rnd); err != nil {
					return err
				}
			}
			return nil
		})
	}
	for writer := range writers {
		group.Go(func() error {
			for table := range tablesOfWriter {
				schema := catalog.MockSchemaAll(3, 1)
				schema.Name = name(writer, table)
				txn, err := tae.StartTxn(nil)
				if err != nil {
					return err
				}
				database, err := txn.GetDatabase(testutil.DefaultTestDB)
				if err != nil {
					return err
				}
				if _, err = testutil.CreateRelation2(ctx, txn, database, schema); err != nil {
					return err
				}
				if table%7 == 3 {
					if err = txn.Rollback(ctx); err != nil {
						return err
					}
					continue
				}
				if table%5 == 4 {
					if err = testutil.DropRelation2(ctx, txn, database, name(writer, table-2)); err != nil &&
						!moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
						return err
					}
				}
				if err = txn.Commit(ctx); err != nil {
					return err
				}
			}
			return nil
		})
	}
	err = group.Wait()
	done.Store(true)
	readErr := readers.Wait()
	require.NoError(t, err)
	require.NoError(t, readErr)
	rnd := rand.New(rand.NewPCG(9, 9))
	for range 50 {
		require.NoError(t, check(rnd))
	}
	// The scans leave no transaction open.
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	require.NoError(t, tae.TxnMgr.WaitEmpty(waitCtx))
}

// The scans read the file cache without a copy, and do not change it.
func TestScanSysTableWithCache(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	capacity := toml.ByteSize(64 << 20)
	fs, err := fileservice.NewLocalFS2(ctx, defines.SharedFileServiceName, t.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &capacity}, nil)
	require.NoError(t, err)
	opts.Fs = fs
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()

	create := func(name string) {
		schema := catalog.MockSchemaAll(3, 1)
		schema.Name = name
		tae.BindSchema(schema)
		bat := testutils.MockSchemaBatch(schema, 1)
		defer bat.Close()
		tae.CreateRelAndAppend2(bat, name == "a")
	}
	create("a")
	create("c")
	before, err := tae.StartTxn(nil)
	require.NoError(t, err)
	defer before.Rollback(ctx)
	create("b")
	sysDB, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	moTables, err := sysDB.GetTableEntryByID(pkgcatalog.MO_TABLES_ID)
	require.NoError(t, err)
	nameIdx := moTables.GetLastestSchema(false).GetColIdx(pkgcatalog.SystemRelAttr_Name)
	testutil.CompactBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, moTables.GetLastestSchema(false), false)
	after, err := tae.StartTxn(nil)
	require.NoError(t, err)
	defer after.Rollback(ctx)

	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(0)
	packer.EncodeStringType([]byte(testutil.DefaultTestDB))
	for range 3 {
		for _, c := range []struct {
			txn  txnif.AsyncTxn
			want []string
		}{{before, []string{"a", "c"}}, {after, []string{"a", "b", "c"}}} {
			var byKey, byColumn []string
			require.NoError(t, tables.ScanSysTableByKey(ctx, moTables, c.txn, nil, pkgcatalog.SystemRelAttr_CPKey, packer.Bytes(),
				func(bat *batch.BatchWithDeletes, row int) error {
					byKey = append(byKey, bat.Vecs[nameIdx].GetStringAt(row))
					return nil
				}))
			require.ElementsMatch(t, c.want, byKey)
			require.NoError(t, tables.ScanSysTableColumn(ctx, moTables, c.txn, pkgcatalog.SystemRelAttr_Name,
				func(names *vector.Vector, row int) error {
					byColumn = append(byColumn, names.GetStringAt(row))
					return nil
				}))
			require.ElementsMatch(t, c.want, byColumn)
		}
	}
}

// Checkpoints and disk GC do not take a table that is not open for a dropped one.
// A restart reads only the part of the system tables from the checkpoints, and
// must find all their objects.
func TestRestartReplaysSystemTables(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer func() { _ = tae.Close() }()
	newCleanTables(t, tae, 6)
	drop := func(name string) {
		txn, database := tae.GetTestDB()
		_, err := database.GetRelationByName(name) // opens it, as a request does
		require.NoError(t, err)
		require.NoError(t, testutil.DropRelation2(ctx, txn, database, name))
		require.NoError(t, txn.Commit(ctx))
	}
	objects := func() map[uint64][]string {
		all := make(map[uint64][]string)
		database, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
		require.NoError(t, err)
		txn, err := tae.StartTxn(nil)
		require.NoError(t, err)
		defer func() { require.NoError(t, txn.Rollback(ctx)) }()
		for _, id := range []uint64{pkgcatalog.MO_DATABASE_ID, pkgcatalog.MO_TABLES_ID,
			pkgcatalog.MO_COLUMNS_ID, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID} {
			table, err := database.GetTableEntryByID(id)
			require.NoError(t, err)
			data, tombstones := table.MakeDataVisibleObjectIt(txn), table.MakeTombstoneVisibleObjectIt(txn)
			for data.Next() {
				all[id] = append(all[id], "data "+data.Item().ID().String())
			}
			for tombstones.Next() {
				all[id] = append(all[id], "tombstone "+tombstones.Item().ID().String())
			}
			data.Release()
			tombstones.Release()
			slices.Sort(all[id])
			if id != pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID { // only CNs write to it
				require.NotEmpty(t, all[id], id)
			}
		}
		return all
	}

	drop("t0")
	tae.ForceCheckpoint()
	want := objects()
	tae.Restart(ctx)
	require.Equal(t, want, objects())

	// Also with a global checkpoint and one after it.
	require.NoError(t, tae.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), 0))
	drop("t1")
	tae.ForceCheckpoint()
	want = objects()
	tae.Restart(ctx)
	require.Equal(t, want, objects())
	for i := 2; i < 6; i++ {
		tae.BindSchema(&catalog.Schema{Name: fmt.Sprintf("t%d", i)})
		tae.CheckRowsByScan(25, true)
	}
}

func TestCheckpointAndGCWithUnloadedTables(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 6)
	dropped, unloaded := tables[0], tables[1:]

	objects := make(map[uint64][]string)
	for _, table := range tables {
		_, objects[table.ID] = describeTable(t, table)
	}
	txn, database := tae.GetTestDB()
	require.NoError(t, testutil.DropRelation2(ctx, txn, database, "t0"))
	require.NoError(t, txn.Commit(ctx))

	lookup := tae.Catalog.NewTableLookup()
	get := func(id uint64) (*catalog.TableEntry, bool) {
		entry, exists, err := lookup.Get(ctx, db.ID, id)
		require.NoError(t, err)
		return entry, exists
	}
	_, exists := get(1 << 40)
	require.False(t, exists)
	require.False(t, tae.Catalog.HasUnloadedTables())

	// No table is unloaded while someone needs all changed tables.
	release := tae.Catalog.KeepTables()
	done := make(chan bool)
	go func() { done <- db.UnloadTable(unloaded[0]) }()
	select {
	case <-done:
		t.Fatal("unloaded a table that must stay open")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	require.True(t, <-done)
	for _, table := range unloaded[1:] {
		require.True(t, db.UnloadTable(table))
	}
	require.True(t, tae.Catalog.HasUnloadedTables())
	for _, table := range unloaded {
		entry, exists := get(table.ID)
		require.Nil(t, entry)
		require.True(t, exists)
	}
	entry, exists := get(dropped.ID)
	require.Same(t, dropped, entry)
	require.True(t, exists)
	_, exists = get(1 << 40)
	require.False(t, exists)

	// A global checkpoint after the catalog GC has the unloaded tables, and not
	// the dropped one.
	tae.ForceCheckpoint()
	tae.Catalog.GCByTS(ctx, tae.BGCheckpointRunner.MaxCheckpoint().GetEnd())
	_, exists = get(dropped.ID)
	require.False(t, exists)
	require.NoError(t, tae.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), time.Hour))
	checkpoints := tae.BGCheckpointRunner.FinishedCheckpoints()
	require.NotEmpty(t, checkpoints)
	found := make(map[uint64]int)
	for _, table := range tables {
		require.NoError(t, logtail.VisitTableInCheckpoints(ctx, checkpoints[:1], table.ID, tae.Opts.Fs,
			func(int8, objectio.ObjectStats, types.TS, types.TS) { found[table.ID]++ }))
	}
	require.Zero(t, found[dropped.ID])
	for _, table := range unloaded {
		require.NotZero(t, found[table.ID])
	}
	// A visit of the catalog would lose them.
	_, err := logtail.GlobalCheckpointDataFactory(tae.TxnMgr.Now(), 0, tae.Opts.Fs)(tae.Catalog)
	require.ErrorContains(t, err, "does not have all tables")

	// The tables are the same after they are opened from that checkpoint.
	for _, table := range unloaded {
		opened, err := tae.Catalog.OpenTable(ctx, db, db.GetTenantID(), "", table.ID, types.TS{})
		require.NoError(t, err)
		_, got := describeTable(t, opened)
		for _, object := range got {
			require.Contains(t, objects[table.ID], object)
		}
		opened.Unpin()
	}

	// And after a restart.
	tae.Restart(ctx)
	for _, table := range unloaded {
		tae.BindSchema(table.GetLastestSchema(false))
		tae.CheckRowsByScan(25, true)
	}
}

// A name of a table that is not open cannot be used again: the primary key of
// mo_tables has the name.
func TestCreateTableWithNameOfUnloadedTable(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 2)
	require.True(t, db.UnloadTable(tables[0]))

	create := func() error {
		txn, database := tae.GetTestDB()
		schema := catalog.MockSchemaAll(3, 1)
		schema.Name = "t0"
		_, err := testutil.CreateRelation2(ctx, txn, database, schema)
		if err == nil {
			err = txn.Commit(ctx)
		}
		if err != nil {
			require.NoError(t, txn.Rollback(ctx))
		}
		return err
	}
	require.True(t, moerr.IsMoErrCode(create(), moerr.ErrDuplicateEntry))

	rename := func() error {
		tae.BindSchema(tables[1].GetLastestSchema(false))
		txn, rel := tae.GetRelation()
		old := rel.Schema(false).(*catalog.Schema)
		err := rel.AlterTable(ctx, api.NewRenameTableReq(0, 0, "t1", "t0"))
		require.NoError(t, err)
		database, err := txn.GetDatabase(testutil.DefaultTestDB)
		require.NoError(t, err)
		if err = testutil.ReplaceRelationCatalogRows(ctx, txn, database, rel, old); err == nil {
			err = txn.Commit(ctx)
		}
		if err != nil {
			require.NoError(t, txn.Rollback(ctx))
		}
		return err
	}
	require.True(t, moerr.IsMoErrCode(rename(), moerr.ErrDuplicateEntry))
}

// unloadAll unloads tables until none of them is open. Merges can change a table
// after a checkpoint, so it needs more than one.
func unloadAll(t *testing.T, tae *testutil.TestEngine, db *catalog.DBEntry, tables ...*catalog.TableEntry) {
	require.Eventually(t, func() bool {
		tae.ForceCheckpoint()
		tae.UnloadTables(1)
		for _, table := range tables {
			if _, err := db.GetTableEntryByID(table.ID); err == nil {
				return false
			}
		}
		return true
	}, 30*time.Second, 10*time.Millisecond)
}

// A table that no CN subscribes to is unloaded also below the budget.
func TestUnloadUnsubscribedTables(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 4)
	const budget = 1 << 40
	var mu sync.Mutex
	subscribed := map[uint64]struct{}{tables[0].ID: {}, tables[1].ID: {}}
	tae.SetSubscribedTables(func() map[uint64]struct{} {
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(subscribed)
	})
	open := func() (ids []uint64) {
		for _, table := range tables {
			if _, err := db.GetTableEntryByID(table.ID); err == nil {
				ids = append(ids, table.ID)
			}
		}
		return ids
	}
	waitOpen := func(ids ...uint64) {
		require.Eventually(t, func() bool {
			tae.ForceCheckpoint()
			tae.UnloadTables(budget)
			require.Subset(t, open(), ids)
			return len(open()) == len(ids)
		}, 30*time.Second, 10*time.Millisecond)
	}
	waitOpen(tables[0].ID, tables[1].ID)

	// The last subscription of a table ends.
	mu.Lock()
	delete(subscribed, tables[1].ID)
	mu.Unlock()
	waitOpen(tables[0].ID)

	// The rows are still there, and it is unloaded again after its use.
	tae.BindSchema(tables[1].GetLastestSchema(false))
	tae.CheckRowsByScan(25, true)
	require.Contains(t, open(), tables[1].ID)
	waitOpen(tables[0].ID)
}

// A subscription does not open a table without changes since the last checkpoint.
func TestSubscribeWithoutOpeningTable(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 2)
	table := tables[0]
	isOpen := func() bool { return tae.Catalog.IsTableOpen(db.ID, table.ID) }
	subscribe := func(described bool) (checkpoints string, commands int) {
		schema := table.GetLastestSchema(false)
		from, to := types.TS{}.ToTimestamp(), tae.TxnMgr.Now().ToTimestamp()
		resp, closeResp, err := logtail.HandleSyncLogTailReq(ctx, tae.DB, tae.LogtailMgr, tae.Catalog,
			api.SyncLogTailReq{CnHave: &from, CnWant: &to, Table: &api.TableID{
				DbId: db.ID, TbId: table.ID, AccId: schema.AcInfo.TenantID, DbName: db.GetName(), TbName: schema.Name,
				PrimarySeqnum: uint32(schema.GetPrimaryKey().SeqNum), Described: described,
			}}, true)
		require.NoError(t, err)
		if closeResp != nil {
			defer closeResp() // it has a pin of the table
		}
		return resp.CkpLocation, len(resp.Commands)
	}

	unloadAll(t, tae, db, tables...)
	checkpoints, commands := subscribe(true)
	require.False(t, isOpen())
	require.NotEmpty(t, checkpoints)
	require.Zero(t, commands)

	// A CN of an older version does not describe the table.
	same, commands := subscribe(false)
	require.True(t, isOpen())
	require.Equal(t, checkpoints, same)
	require.Zero(t, commands)

	// Rows that are not in a checkpoint are in the response.
	unloadAll(t, tae, db, tables...)
	tae.BindSchema(table.GetLastestSchema(false))
	require.NoError(t, tae.DeleteAll(true))
	_, commands = subscribe(true)
	require.NotZero(t, commands)

	// After the next checkpoint, the table is closed and the checkpoint has them.
	unloadAll(t, tae, db, tables...)
	last, commands := subscribe(true)
	require.False(t, isOpen())
	require.Zero(t, commands)
	require.NotEqual(t, checkpoints, last)
}

func TestUnloadTables(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 4)
	isOpen := func(table *catalog.TableEntry) bool {
		_, err := db.GetTableEntryByID(table.ID)
		return err == nil
	}

	size, unloaded := tae.UnloadTables(1 << 40)
	require.Greater(t, size, len(tables)*tables[0].MemorySize()/2)
	require.Zero(t, unloaded)

	// A pinned table stays, and also one with a change after the checkpoint.
	pinned, dirty := tables[0], tables[1]
	_, err := db.PinTable(pinned.ID)
	require.NoError(t, err)
	unloadAll(t, tae, db, tables[1:]...)
	require.True(t, isOpen(pinned))
	pinned.Unpin()

	dirty, err = tae.Catalog.OpenTable(ctx, db, db.GetTenantID(), "", dirty.ID, types.TS{})
	require.NoError(t, err)
	dirty.Unpin()
	tae.BindSchema(dirty.GetLastestSchema(false))
	require.NoError(t, tae.DeleteAll(true))
	watermark := tae.TxnMgr.Now()
	dirty.RecordKnownDMLPrepare(watermark)
	for range 5 {
		tae.UnloadTables(1)
	}
	require.True(t, isOpen(dirty))

	// It does not count as unloaded, so another one is unloaded instead.
	require.Eventually(t, func() bool {
		tae.ForceCheckpoint()
		candidates := append(make([]*catalog.TableEntry, 0, len(tables)-1), dirty)
		for _, table := range tables[2:] {
			table, err := tae.Catalog.OpenTable(ctx, db, db.GetTenantID(), "", table.ID, types.TS{})
			require.NoError(t, err)
			table.Unpin()
			table.ClearUsed()
			candidates = append(candidates, table)
		}
		changed := model.NewTree()
		changed.AddTable(db.ID, dirty.ID)
		size := candidates[1].MemorySize()
		stats := tae.Catalog.UnloadTables(candidates, 1, func() *model.Tree { return changed })
		if stats.Unloaded == 0 {
			return false // merges come first
		}
		require.Equal(t, 1, stats.Unloaded)
		require.Equal(t, size, stats.Freed)
		require.True(t, isOpen(dirty))
		require.False(t, isOpen(tables[2]) && isOpen(tables[3]))
		return true
	}, 30*time.Second, 10*time.Millisecond)

	// It is clean after the next checkpoint, and its state comes back.
	unloadAll(t, tae, db, tables...)
	tae.CheckRowsByScan(0, true)
	opened, err := db.GetTableEntryByID(dirty.ID)
	require.NoError(t, err)
	require.NotSame(t, dirty, opened)
	got := opened.GetLatestKnownDMLPrepare()
	require.True(t, got.GE(&watermark))
	for _, table := range tables[2:] {
		tae.BindSchema(table.GetLastestSchema(false))
		tae.CheckRowsByScan(25, true)
	}

	// Transactions find tables that are not open by ID, and not missing ones.
	unloadAll(t, tae, db, tables...)
	txn, database := tae.GetTestDB()
	rel, err := database.GetRelationByID(tables[2].ID)
	require.NoError(t, err)
	require.Equal(t, tables[2].ID, rel.ID())
	_, err = database.UnsafeGetRelation(tables[3].ID)
	require.NoError(t, err)
	_, err = database.GetRelationByID(1 << 40)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
	_, err = database.GetRelationByName("missing")
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
	require.NoError(t, txn.Commit(ctx))
}

// Nothing may refer to an unloaded table, or its memory is not freed.
func TestUnloadedTablesAreFreed(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	const count = 20
	alive := make(map[string]weak.Pointer[catalog.TableEntry], count)
	func() {
		db, tables := newCleanTables(t, tae, count)
		defer db.Unpin()
		for _, table := range tables {
			alive[table.GetLastestSchema(false).Name] = weak.Make(table)
			require.True(t, db.UnloadTable(table))
		}
	}()
	deadline := time.Now().Add(20 * time.Second)
	for {
		runtime.GC()
		maps.DeleteFunc(alive, func(_ string, table weak.Pointer[catalog.TableEntry]) bool { return table.Value() == nil })
		if len(alive) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.Empty(t, slices.Sorted(maps.Keys(alive)))
}

// No row is lost if tables are unloaded and opened all the time.
func TestUnloadTablesWhileWriting(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	const tableCount, writers, rounds, rows = 4, 4, 16, 5
	const perTable = rounds / tableCount * writers * rows
	database, tables := newCleanTables(t, tae, tableCount)
	database.Unpin()
	all := testutils.MockSchemaBatch(tables[0].GetLastestSchema(false), 25+perTable)
	defer all.Close()

	// use runs f in a transaction with the table, which can be not open.
	use := func(table int, f func(handle.Relation) error) {
		txn, err := tae.StartTxn(nil)
		if err != nil {
			t.Errorf("start: %v", err)
			return
		}
		database, err := txn.GetDatabase(testutil.DefaultTestDB)
		if err == nil {
			var rel handle.Relation
			if rel, err = database.GetRelationByName(fmt.Sprintf("t%d", table)); err == nil {
				err = f(rel)
			}
		}
		if err == nil {
			err = txn.Commit(ctx)
		} else {
			_ = txn.Rollback(ctx)
		}
		if err != nil {
			t.Errorf("table %d: %v", table, err)
		}
	}

	stop := make(chan struct{})
	var background sync.WaitGroup
	repeat := func(pause time.Duration, f func(i int)) {
		background.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				case <-time.After(pause):
					f(i)
				}
			}
		})
	}
	total := 0
	repeat(time.Millisecond, func(int) {
		_, unloaded := tae.UnloadTables(1)
		total += unloaded
	})
	repeat(time.Millisecond, func(int) {
		if err := tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()); err != nil {
			t.Errorf("checkpoint: %v", err)
		}
	})
	repeat(7*time.Millisecond, func(i int) {
		use(i%tableCount, func(handle.Relation) error { return nil })
	})

	// Each round writes to one table, so that the others get clean.
	for round := range rounds {
		var group sync.WaitGroup
		for writer := range writers {
			group.Go(func() {
				for i := range rows {
					row := all.Window(25+(round/tableCount*writers+writer)*rows+i, 1)
					use(round%tableCount, func(rel handle.Relation) error { return rel.Append(ctx, row) })
					time.Sleep(50 * time.Millisecond)
				}
			})
		}
		group.Wait()
	}
	close(stop)
	background.Wait()
	t.Logf("%d tables unloaded", total)
	require.NotZero(t, total)
	check := func() {
		for _, table := range tables {
			tae.BindSchema(table.GetLastestSchema(false))
			tae.CheckRowsByScan(25+perTable, true)
		}
	}
	check()
	tae.Restart(ctx)
	check()
}

// A start opens only the tables that changed after the last checkpoint.
func TestRestartOpensTablesOfLog(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	const written, altered, dropped, idle = 0, 1, 2, 3
	_, tables := newCleanTables(t, tae, 4)
	_, want := describeTable(t, tables[idle])
	maxID := tables[idle].ID

	tae.BindSchema(tables[written].GetLastestSchema(false))
	require.NoError(t, tae.DeleteAll(true))
	txn, database := tae.GetTestDB()
	require.NoError(t, testutil.DropRelation2(ctx, txn, database, "t2"))
	require.NoError(t, txn.Commit(ctx))
	tae.BindSchema(tables[altered].GetLastestSchema(false))
	txn, rel := tae.GetRelation()
	old := rel.Schema(false).(*catalog.Schema)
	require.NoError(t, rel.AlterTable(ctx, api.NewUpdateCommentReq(0, 0, "changed")))
	database, err := txn.GetDatabase(testutil.DefaultTestDB)
	require.NoError(t, err)
	require.NoError(t, testutil.ReplaceRelationCatalogRows(ctx, txn, database, rel, old))
	require.NoError(t, txn.Commit(ctx))
	schema := catalog.MockSchemaAll(3, 1)
	schema.Name = "created"
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 25)
	defer bat.Close()
	tae.CreateRelAndAppend2(bat, false)

	check := func(open map[int]bool) {
		db, err := tae.Catalog.TxnGetDBEntryByName(testutil.DefaultTestDB, mustStart(t, tae))
		require.NoError(t, err)
		for i, table := range tables {
			_, err := db.GetTableEntryByID(table.ID)
			require.Equal(t, open[i], err == nil, "table %d", i)
		}
		require.Greater(t, tae.Catalog.NextTable(), maxID)

		for name, rows := range map[string]int{"t0": 0, "t1": 25, "t3": 25, "created": 25} {
			s := catalog.MockSchemaAll(3, 1)
			s.Name = name
			tae.BindSchema(s)
			tae.CheckRowsByScan(rows, true)
		}
		txn, database := tae.GetTestDB()
		_, err = database.GetRelationByName("t2")
		require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
		rel, err := database.GetRelationByName("t1")
		require.NoError(t, err)
		require.Equal(t, "changed", rel.Schema(false).(*catalog.Schema).Comment)
		require.NoError(t, txn.Commit(ctx))
		opened, err := db.GetTableEntryByID(tables[idle].ID)
		require.NoError(t, err)
		_, got := describeTable(t, opened)
		require.Equal(t, want, got)
	}
	// The log can be replayed again.
	for range 2 {
		tae.Restart(ctx)
		check(map[int]bool{written: true, altered: true, dropped: true})
	}
	// After a checkpoint, the log has no change of a table.
	tae.ForceCheckpoint()
	tae.ForceCheckpoint()
	tae.Restart(ctx)
	check(nil)
}

// Databases are unloaded after their last table, and come back when they are used.
func TestUnloadDatabases(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	db, tables := newCleanTables(t, tae, 2)
	isOpen := func() bool {
		_, err := tae.Catalog.GetDatabaseByID(db.ID)
		return err == nil
	}
	unload := func() {
		require.Eventually(t, func() bool {
			tae.ForceCheckpoint()
			tae.UnloadTables(1)
			return !isOpen()
		}, 30*time.Second, 10*time.Millisecond)
	}
	create := func(name string) error {
		txn, err := tae.StartTxn(nil)
		require.NoError(t, err)
		if _, err = testutil.CreateDatabase2(ctx, txn, name); err == nil {
			return txn.Commit(ctx)
		}
		require.NoError(t, txn.Rollback(ctx))
		return err
	}
	missing := func(err error) {
		require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
	}
	_, err := tae.Catalog.OpenDatabase(ctx, 1<<40)
	missing(err)

	// It stays while it has a pin, an open table or an open transaction.
	unloadAll(t, tae, db, tables...)
	for range 3 {
		tae.UnloadTables(1)
	}
	require.True(t, isOpen())
	db.Unpin()
	txn, database := tae.GetTestDB()
	for range 3 {
		tae.UnloadTables(1)
	}
	require.True(t, isOpen())
	_, err = database.GetRelationByName("t0")
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctx))
	require.True(t, isOpen())
	unload()

	// It is found by ID and by name, with everything that it had.
	opened, err := tae.Catalog.OpenDatabase(ctx, db.ID)
	require.NoError(t, err)
	require.NotSame(t, db, opened)
	require.Equal(t, db.GetName(), opened.GetName())
	require.Equal(t, db.GetTenantID(), opened.GetTenantID())
	require.Equal(t, db.GetUserID(), opened.GetUserID())
	require.Equal(t, db.GetRoleID(), opened.GetRoleID())
	require.Equal(t, db.GetCreateSql(), opened.GetCreateSql())
	require.Equal(t, db.GetDatType(), opened.GetDatType())
	opened.Unpin()
	unload()
	for _, table := range tables {
		tae.BindSchema(table.GetLastestSchema(false))
		tae.CheckRowsByScan(25, true)
	}
	unload()
	_, err = tae.Catalog.OpenDatabase(ctx, 1<<40)
	missing(err)
	_, err = tae.Catalog.OpenDatabaseByName(ctx, db.GetTenantID(), "missing")
	missing(err)
	_, err = tae.Catalog.OpenDatabaseByName(ctx, db.GetTenantID()+1, db.GetName())
	missing(err)

	// Its name is still taken.
	require.Error(t, create(db.GetName()))
	require.NoError(t, create("other"))
	unload()
	lookup := tae.Catalog.NewTableLookup()
	account, exists, err := lookup.Account(ctx, db.ID)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, db.GetTenantID(), account)
	_, exists, err = lookup.Get(ctx, db.ID, tables[0].ID)
	require.NoError(t, err)
	require.True(t, exists)
	_, exists, err = lookup.Get(ctx, 1<<40, tables[0].ID)
	require.NoError(t, err)
	require.False(t, exists)
	require.False(t, isOpen())

	// A global checkpoint and a restart keep the data of closed databases.
	require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), 0))
	unload()
	tae.Restart(ctx)
	require.True(t, isOpen())
	for _, table := range tables {
		tae.BindSchema(table.GetLastestSchema(false))
		tae.CheckRowsByScan(25, true)
	}
	unload()

	// It can be dropped while it is closed, and then its name is free.
	txn, err = tae.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, testutil.DropDatabase2(ctx, txn, db.GetName()))
	require.NoError(t, txn.Commit(ctx))
	require.NoError(t, create(db.GetName()))
	txn, database = tae.GetTestDB()
	require.NotEqual(t, db.ID, database.GetID())
	require.NoError(t, txn.Commit(ctx))
	tae.Catalog.GCByTS(ctx, tae.TxnMgr.Now())
	require.False(t, isOpen())
	_, err = tae.Catalog.OpenDatabase(ctx, db.ID)
	missing(err)
}

func mustStart(t *testing.T, tae *testutil.TestEngine) txnif.AsyncTxn {
	txn, err := tae.StartTxn(nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = txn.Rollback(context.Background()) })
	return txn
}

// MODIFY COLUMN can make a VARCHAR column wider, and changes only the rows of the
// system tables. The log then has rows with the width of a table that was opened
// after it, and a restart opens the table as of the last checkpoint.
func TestRestartAfterWideningColumnOfUnloadedTable(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	const rows, added = 25, 5
	schema := catalog.MockSchemaAll(13, 1) // the last one is a VARCHAR
	schema.Name = "widened"
	tae.BindSchema(schema)
	all := testutils.MockSchemaBatch(schema, rows+added)
	defer all.Close()
	tae.CreateRelAndAppend2(all.Window(0, rows), true)
	txn, rel := tae.GetRelation()
	table := rel.GetMeta().(*catalog.TableEntry)
	require.NoError(t, txn.Commit(ctx))
	db := table.GetDB()
	unloadAll(t, tae, db, table)

	// Only the rows change, not the open table.
	txn, rel = tae.GetRelation()
	database, err := txn.GetDatabase(testutil.DefaultTestDB)
	require.NoError(t, err)
	opened := rel.Schema(false).(*catalog.Schema)
	narrow := opened.Clone()
	column := slices.IndexFunc(opened.ColDefs, func(col *catalog.ColDef) bool { return col.Type.Oid == types.T_varchar })
	require.GreaterOrEqual(t, column, 0)
	opened.ColDefs[column].Type.Width += 36
	width := opened.ColDefs[column].Type.Width
	require.NoError(t, testutil.ReplaceRelationCatalogRows(ctx, txn, database, rel, narrow))
	require.NoError(t, txn.Commit(ctx))
	require.Eventually(t, func() bool {
		tae.UnloadTables(1)
		_, err := db.GetTableEntryByID(table.ID)
		return err != nil
	}, 10*time.Second, time.Millisecond)

	txn, rel = tae.GetRelation()
	require.Equal(t, width, rel.Schema(false).(*catalog.Schema).ColDefs[column].Type.Width)
	require.NoError(t, rel.Append(ctx, all.Window(rows, added)))
	require.NoError(t, txn.Commit(ctx))
	for range 2 {
		tae.Restart(ctx)
		tae.CheckRowsByScan(rows+added, true)
	}
}
