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
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// accountModel applies the same commits to a cache that holds the whole catalog
// and to one that loads accounts on demand.
type accountModel struct {
	t           testing.TB
	mp          *mpool.MPool
	packer      *types.Packer
	whole, lazy *CatalogCache
	applied     atomic.Int64
	changed     [modelAccounts + 1]atomic.Int64 // last change of each account that both caches have
	loads       atomic.Int64
	tableLoads  atomic.Int64
	complete    atomic.Int64 // lookups that the lazy cache could answer
	// partial tells which accounts are loaded without their tables.
	partial func(account uint32) bool
	columns sync.Map // table version -> Columns

	// Used by run only.
	live   map[[2]int]*modelTable // by account and number of the name
	second map[uint32]bool        // accounts that have a second database
	nextID uint64
}

type modelTable struct {
	id      uint64
	version uint32
}

func physical(ts int64) timestamp.Timestamp { return timestamp.Timestamp{PhysicalTime: ts} }

func newAccountModel(t testing.TB, budget int64) *accountModel {
	m := &accountModel{t: t, mp: mpool.MustNewZero(), packer: types.NewPacker(),
		live: map[[2]int]*modelTable{}, second: map[uint32]bool{}, nextID: 100_000,
		whole: NewCatalog(), lazy: NewCatalogWithSchemaCache(SchemaCacheConfig{MemoryBudget: 1 << 20})}
	t.Cleanup(m.packer.Close)
	t.Cleanup(m.lazy.CloseSchemaCache)
	m.lazy.accountBudget = budget
	m.lazy.LoadAccountsOnDemand(m.load, m)
	for _, cc := range []*CatalogCache{m.whole, m.lazy} {
		cc.UpdateDuration(types.TS{}, types.MaxTs())
		cc.CompleteReplay()
	}
	return m
}

type columnsKey struct {
	id      uint64
	version uint32
}

func (m *accountModel) load(ctx context.Context, account uint32, after timestamp.Timestamp) (rows AccountRows, err error) {
	m.loads.Add(1)
	for m.applied.Load() < after.PhysicalTime {
		if ctx.Err() != nil {
			return rows, ctx.Err()
		}
		time.Sleep(time.Microsecond)
	}
	rows.At = physical(m.applied.Load())
	rows.Columns = map[TableItemKey]Columns{}
	seen := map[string]bool{}
	m.whole.databases.data.Ascend(&DatabaseItem{AccountId: account, Ts: types.MaxTs().ToTimestamp()}, func(item *DatabaseItem) bool {
		if item.AccountId != account {
			return false
		}
		if item.Ts.Greater(rows.At) || seen[item.Name] {
			return true
		}
		seen[item.Name] = true
		if !item.deleted {
			c := *item
			rows.Databases = append(rows.Databases, &c)
		}
		return true
	})
	if m.partial != nil && m.partial(account) {
		rows.Partial = true
		return rows, nil
	}
	for _, db := range rows.Databases {
		_, ids := m.whole.Tables(account, db.Id, rows.At)
		for _, id := range ids {
			item := m.whole.GetTableByIdAndTime(account, db.Id, id, rows.At)
			c, cols := m.row(item, db.Name)
			rows.Tables = append(rows.Tables, c)
			rows.Columns[tableItemKey(c)] = cols
		}
	}
	return rows, nil
}

// row returns a table as a query would.
func (m *accountModel) row(item *TableItem, database string) (*TableItem, Columns) {
	cols, _ := m.columns.Load(columnsKey{item.Id, item.Version})
	return &TableItem{AccountId: item.AccountId, DatabaseId: item.DatabaseId, DatabaseName: database, Id: item.Id, Name: item.Name,
		Version: item.Version, CPKey: item.CPKey, Kind: item.Kind, ExtraInfo: item.ExtraInfo,
		PrimaryIdx: -1, PrimarySeqnum: -1, ClusterByIdx: -1}, slices.Clone(cols.(Columns))
}

func (m *accountModel) LoadTable(_ context.Context, account uint32, name TableName, after timestamp.Timestamp) (*TableItem, Columns, timestamp.Timestamp, error) {
	m.tableLoads.Add(1)
	for m.applied.Load() < after.PhysicalTime {
		time.Sleep(time.Microsecond)
	}
	at := physical(m.applied.Load())
	item := &TableItem{AccountId: account, DatabaseId: name.DatabaseID, Name: name.Table, Ts: at}
	if !m.whole.GetTable(item) {
		return nil, nil, at, nil
	}
	// The copy has no primary key.
	row, cols := m.row(m.whole.GetTableByIdAndTime(account, name.DatabaseID, item.Id, at), name.Database)
	return row, cols, at, nil
}

func (m *accountModel) FindTable(_ context.Context, account uint32, id uint64, after timestamp.Timestamp) (TableName, bool, error) {
	for m.applied.Load() < after.PhysicalTime {
		time.Sleep(time.Microsecond)
	}
	item := m.whole.GetTableByIdAndTime(account, 0, id, physical(m.applied.Load()))
	if item == nil {
		return TableName{}, false, nil
	}
	return TableName{DatabaseID: item.DatabaseId, Database: "db", Table: item.Name}, true, nil
}

func (m *accountModel) stamped(bat *batch.Batch, err error, ts int64) *batch.Batch {
	require.NoError(m.t, err)
	stamps := vector.NewVec(types.T_TS.ToType())
	rowids := vector.NewVec(types.T_Rowid.ToType())
	for range bat.RowCount() {
		require.NoError(m.t, vector.AppendFixed(stamps, types.BuildTS(ts, 0), false, m.mp))
		require.NoError(m.t, vector.AppendFixed(rowids, types.Rowid{}, false, m.mp))
	}
	bat.Vecs = append([]*vector.Vector{rowids, stamps}, bat.Vecs...)
	return bat
}

// deletion returns the batch of a DELETE entry, which holds only the primary key.
func (m *accountModel) deletion(ts int64, key ...any) *batch.Batch {
	m.packer.Reset()
	m.packer.EncodeUint32(key[0].(uint32))
	for _, k := range key[1:] {
		m.packer.EncodeStringType([]byte(k.(string)))
	}
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	require.NoError(m.t, vector.AppendBytes(bat.Vecs[0], m.packer.Bytes(), false, m.mp))
	bat.SetRowCount(1)
	return m.stamped(bat, nil, ts)
}

func (m *accountModel) apply(f func(cc *CatalogCache)) {
	f(m.whole)
	f(m.lazy)
}

func (m *accountModel) createDatabase(ts int64, account uint32, id uint64, name string) {
	bat, err := catalog.GenCreateDatabaseTuple("", account, 0, 0, name, id, "", m.mp, m.packer)
	bat = m.stamped(bat, err, ts)
	m.apply(func(cc *CatalogCache) { cc.InsertDatabase(bat) })
	bat.Clean(m.mp)
}

func (m *accountModel) createTable(ts int64, account uint32, db uint64, dbName string, id uint64, name string, version uint32) {
	tables, err := catalog.GenCreateTableTuple(catalog.Table{AccountId: account, DatabaseId: db, DatabaseName: dbName,
		TableId: id, TableName: name, Version: version, Kind: catalog.SystemOrdinaryRel}, m.mp, m.packer)
	tables = m.stamped(tables, err, ts)
	cols, err := catalog.GenColumnsFromDefs(account, name, dbName, id, db, []engine.TableDef{
		&engine.AttributeDef{Attr: engine.Attribute{Name: fmt.Sprintf("c_%d_%d", id, version), Type: types.T_int64.ToType()}}})
	require.NoError(m.t, err)
	columns, err := catalog.GenCreateColumnTuples(cols, m.mp, m.packer)
	columns = m.stamped(columns, err, ts)
	ParseColumnsBatchAnd(columns, func(parsed map[TableItemKey]Columns) {
		for _, c := range parsed {
			m.columns.Store(columnsKey{id, version}, c)
		}
	})
	m.apply(func(cc *CatalogCache) {
		cc.InsertTable(tables)
		cc.InsertColumns(columns)
	})
	tables.Clean(m.mp)
	columns.Clean(m.mp)
}

func (m *accountModel) dropTable(ts int64, account uint32, dbName, name string) {
	bat := m.deletion(ts, account, dbName, name)
	m.apply(func(cc *CatalogCache) { cc.DeleteTable(bat) })
	bat.Clean(m.mp)
}

func (m *accountModel) dropDatabase(ts int64, account uint32, name string) {
	bat := m.deletion(ts, account, name)
	m.apply(func(cc *CatalogCache) { cc.DeleteDatabase(bat) })
	bat.Clean(m.mp)
}

const (
	modelAccounts = 6
	modelTables   = 8
)

func modelDatabaseID(account uint32) uint64 { return uint64(account)*1000 + 1 }

// run commits random DDL. Every account starts with one database.
func (m *accountModel) run(rnd *rand.Rand, commits int) {
	ts := m.applied.Load()
	for range commits {
		ts++
		account := 1 + rnd.Uint32N(modelAccounts)
		n := rnd.IntN(modelTables)
		name := fmt.Sprintf("t%d", n)
		key := [2]int{int(account), n}
		switch tbl := m.live[key]; {
		case rnd.IntN(10) == 0:
			if m.second[account] {
				m.dropDatabase(ts, account, "second")
			} else {
				m.nextID++
				m.createDatabase(ts, account, m.nextID, "second")
			}
			m.second[account] = !m.second[account]
		case tbl == nil:
			m.nextID++
			m.live[key] = &modelTable{id: m.nextID}
			m.createTable(ts, account, modelDatabaseID(account), "db", m.nextID, name, 0)
		case rnd.IntN(3) == 0:
			m.dropTable(ts, account, "db", name)
			delete(m.live, key)
		case m.live[[2]int{int(account), (n + 1) % modelTables}] == nil: // rename
			to := (n + 1) % modelTables
			tbl.version++
			m.live[[2]int{int(account), to}] = tbl
			delete(m.live, key)
			m.dropTable(ts, account, "db", name)
			m.createTable(ts, account, modelDatabaseID(account), "db", tbl.id, fmt.Sprintf("t%d", to), tbl.version)
		case rnd.IntN(2) == 0: // alter
			tbl.version++
			m.dropTable(ts, account, "db", name)
			m.createTable(ts, account, modelDatabaseID(account), "db", tbl.id, name, tbl.version)
		default: // truncate
			m.nextID++
			*tbl = modelTable{id: m.nextID}
			m.dropTable(ts, account, "db", name)
			m.createTable(ts, account, modelDatabaseID(account), "db", tbl.id, name, 0)
		}
		m.changed[account].Store(ts)
		m.applied.Store(ts)
	}
}

// check compares lookups of one account at a snapshot that has been applied.
func (m *accountModel) check(rnd *rand.Rand) error {
	account := 1 + rnd.Uint32N(modelAccounts)
	name := fmt.Sprintf("t%d", rnd.IntN(modelTables))
	at := m.applied.Load() - rnd.Int64N(4)
	query := func() *TableItem {
		return &TableItem{AccountId: account, DatabaseId: modelDatabaseID(account), Name: name, Ts: physical(at)}
	}
	want, got := query(), query()
	exists := m.whole.GetTable(want)

	pin, err := m.lazy.AcquireAccount(context.Background(), account)
	if err != nil {
		return err
	}
	defer pin.Release()
	// Half of the lookups are by ID.
	if exists && rnd.IntN(2) == 0 {
		complete, err := m.lazy.EnsureTableID(context.Background(), pin, want.Id, physical(at))
		if err != nil {
			return err
		}
		if item := m.lazy.GetTableByIdAndTime(account, 0, want.Id, physical(at)); complete && (item == nil || item.Name != name || item.Version != want.Version) {
			return fmt.Errorf("account %d table %d at %d not found by ID", account, want.Id, at)
		}
	}
	complete, err := m.lazy.EnsureTable(context.Background(), pin, TableName{DatabaseID: modelDatabaseID(account), Database: "db", Table: name}, physical(at))
	if err != nil {
		return err
	}
	if complete {
		m.complete.Add(1)
		found, err := m.lazy.GetTableWithSchema(context.Background(), got)
		if err != nil {
			return err
		}
		if found != exists || found && (got.Id != want.Id || got.Version != want.Version) {
			return fmt.Errorf("account %d %s at %d: got %v %d/%d, want %v %d/%d", account, name, at, found, got.Id, got.Version, exists, want.Id, want.Version)
		}
		if found {
			if col := got.ReadPlanTableDef().Cols[0].Name; col != fmt.Sprintf("c_%d_%d", want.Id, want.Version) {
				return fmt.Errorf("table %d version %d has column %s", want.Id, want.Version, col)
			}
			if item := m.lazy.GetTableByIdAndTime(account, 0, want.Id, physical(at)); item == nil || item.Name != name {
				return fmt.Errorf("table %d not found by ID", want.Id)
			}
		}
		a := &DatabaseItem{AccountId: account, Name: "second", Ts: physical(at)}
		b := &DatabaseItem{AccountId: account, Name: "second", Ts: physical(at)}
		if fa, fb := m.lazy.GetDatabase(a), m.whole.GetDatabase(b); fa != fb || a.Id != b.Id {
			return fmt.Errorf("account %d database at %d: got %v %d, want %v %d", account, at, fa, a.Id, fb, b.Id)
		}
	}
	return nil
}

// checkNewer verifies that a change is never missed, loaded or not.
func (m *accountModel) checkNewer(rnd *rand.Rand) error {
	account := 1 + rnd.Uint32N(modelAccounts)
	name := fmt.Sprintf("t%d", rnd.IntN(modelTables))
	now := m.applied.Load()
	at := now - rnd.Int64N(40)
	if last := m.changed[account].Load(); last > at &&
		!m.lazy.HasNewerVersion(&TableChangeQuery{AccountId: account, Ts: physical(at)}) {
		return fmt.Errorf("missed change %d of account %d after %d", last, account, at)
	}
	lookup := func(ts int64) (*TableItem, bool) {
		item := &TableItem{AccountId: account, DatabaseId: modelDatabaseID(account), Name: name, Ts: physical(ts)}
		return item, m.whole.GetTable(item)
	}
	old, ok := lookup(at)
	if !ok {
		return nil
	}
	current, ok := lookup(now)
	changed := !ok || current.Id != old.Id || current.Version != old.Version
	if changed && !m.lazy.HasNewerVersion(&TableChangeQuery{AccountId: account, DatabaseId: old.DatabaseId,
		Name: name, Version: old.Version, TableId: old.Id, Ts: physical(at)}) {
		return fmt.Errorf("missed a change of account %d %s between %d and %d", account, name, at, now)
	}
	return nil
}

func TestAccountsOnDemandMatchWholeCatalog(t *testing.T) {
	// The budget holds about two of the six accounts.
	testAccountsMatchWholeCatalog(t, 20<<10, nil)
}

func TestPartialAccountsMatchWholeCatalog(t *testing.T) {
	m := testAccountsMatchWholeCatalog(t, 20<<10, func(account uint32) bool { return account%2 == 0 })
	require.Greater(t, m.tableLoads.Load(), int64(modelTables))
}

func testAccountsMatchWholeCatalog(t *testing.T, budget int64, partial func(uint32) bool) *accountModel {
	m := newAccountModel(t, budget)
	m.partial = partial
	for account := uint32(1); account <= modelAccounts; account++ {
		m.createDatabase(1, account, modelDatabaseID(account), "db")
	}
	m.applied.Store(1)
	m.run(rand.New(rand.NewPCG(1, 1)), 200)

	stop := make(chan struct{})
	errs := make(chan error, 16)
	var wg sync.WaitGroup
	for reader := range 8 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(2, uint64(reader)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := errors.Join(m.check(rnd), m.checkNewer(rnd)); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	m.run(rand.New(rand.NewPCG(3, 3)), 5000)
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	require.Greater(t, m.loads.Load(), int64(2*modelAccounts), "accounts must have been unloaded and loaded again")
	require.Greater(t, m.complete.Load(), int64(1000), "too few comparisons")
	requireWithinBudget(t, m.lazy)
	if partial == nil { // partial accounts are small
		require.Less(t, m.lazy.AccountCacheStats().Accounts, modelAccounts)
	}

	// Unloading everything leaves nothing behind.
	unloadAll(m.lazy)
	require.Equal(t, AccountCacheStats{}, m.lazy.AccountCacheStats())
	require.Zero(t, m.lazy.tables.data.Len())
	require.Zero(t, m.lazy.tables.byID.Len())
	require.Zero(t, m.lazy.tables.cpkeyIndex.Len())
	require.Zero(t, m.lazy.databases.data.Len())
	require.Zero(t, m.lazy.databases.cpkeyIndex.Len())
	return m
}

// Readers find a loaded account without a lock. They must not find it before the
// changes that arrived during the load are applied.
func TestAccountIsVisibleAfterQueuedChanges(t *testing.T) {
	m := newAccountModel(t, 0)
	m.createDatabase(1, 1, modelDatabaseID(1), "db")
	m.applied.Store(1)
	var applied bool
	m.lazy.accounts.load = func(ctx context.Context, account uint32, after timestamp.Timestamp) (AccountRows, error) {
		rows, err := m.load(ctx, account, after)
		m.lazy.tableChange.Lock()
		defer m.lazy.finishTableChanges()
		m.lazy.changeAccountLocked(account, physical(2), func() {
			applied = true
			require.Nil(t, m.lazy.accounts.pin(account), "visible before all changes are applied")
		})
		return rows, err
	}
	pin, err := m.lazy.AcquireAccount(t.Context(), 1)
	require.NoError(t, err)
	defer pin.Release()
	require.True(t, applied)
}

func TestAccountReplayYieldsBetweenBatches(t *testing.T) {
	m := newAccountModel(t, 0)
	cc := m.lazy
	applied := 0
	cc.accounts.load = func(_ context.Context, account uint32, _ timestamp.Timestamp) (AccountRows, error) {
		cc.tableChange.Lock()
		defer cc.finishTableChanges()
		cc.changeAccountLocked(account, physical(1), func() { t.Fatal("replayed change included in snapshot") })
		for i := range accountLockBatch + 1 {
			cc.changeAccountLocked(account, physical(int64(i+2)), func() {
				require.Equal(t, i, applied)
				applied++
				if i == 0 {
					// Simulate a logtail arrival while the account is still unpublished.
					cc.changeAccountLocked(account, physical(accountLockBatch+3), func() {
						require.Nil(t, cc.accounts.pin(account))
						require.Equal(t, accountLockBatch+1, applied)
						applied++
					})
				}
				if i == accountLockBatch {
					require.False(t, cc.tableChange.byAccount[tableChangeBucket(account)].held,
						"first batch still holds its change bucket")
				}
			})
		}
		return AccountRows{At: physical(1)}, nil
	}
	pin, err := cc.AcquireAccount(t.Context(), 1)
	require.NoError(t, err)
	defer pin.Release()
	require.Equal(t, accountLockBatch+2, applied)
	require.Nil(t, pin.state.queued)
}

func TestEmptyAccountsRemainBudgetedAfterGC(t *testing.T) {
	m := newAccountModel(t, 2*accountStateWeight)
	m.applied.Store(1)
	var pins []AccountPin
	for account := uint32(1); account <= 3; account++ {
		pin, err := m.lazy.AcquireAccount(t.Context(), account)
		require.NoError(t, err)
		pins = append(pins, pin)
		m.createDatabase(2, account, modelDatabaseID(account), "db")
		m.dropDatabase(3, account, "db")
	}
	m.lazy.GC(physical(4))
	require.EqualValues(t, 3*accountStateWeight, m.lazy.AccountCacheStats().Bytes)
	for _, pin := range pins {
		pin.Release()
	}
	requireWithinBudget(t, m.lazy)
	require.Equal(t, AccountCacheStats{Accounts: 2, Bytes: 2 * accountStateWeight}, m.lazy.AccountCacheStats())
}

func requireWithinBudget(t *testing.T, cc *CatalogCache) {
	t.Helper()
	require.Eventually(t, func() bool {
		return !cc.accounts.over.Load() && !cc.accounts.evicting.Load()
	}, 10*time.Second, time.Millisecond)
	require.LessOrEqual(t, cc.AccountCacheStats().Bytes, cc.accounts.limit)
}

func unloadAll(cc *CatalogCache) {
	cc.accounts.states.Range(func(_, v any) bool {
		if s := v.(*accountState); s.users.CompareAndSwap(0, accountEvicting) {
			cc.unloadAccount(s)
		}
		return true
	})
}

// The cache returns to its budget by itself when accounts are released.
func TestAccountReleaseUnloads(t *testing.T) {
	m := newAccountModel(t, 4<<10)
	const accounts = 5
	for account := uint32(1); account <= accounts; account++ {
		m.createDatabase(1, account, modelDatabaseID(account), "db")
		m.createTable(1, account, modelDatabaseID(account), "db", uint64(100+account), "t0", 0)
	}
	m.applied.Store(1)
	var pins []AccountPin
	for account := uint32(1); account <= accounts; account++ {
		pin, err := m.lazy.AcquireAccount(t.Context(), account)
		require.NoError(t, err)
		pins = append(pins, pin)
	}
	require.Eventually(t, func() bool { return !m.lazy.accounts.evicting.Load() }, 10*time.Second, time.Millisecond)
	require.Greater(t, m.lazy.AccountCacheStats().Bytes, m.lazy.accounts.limit)
	for account := uint32(1); account <= accounts; account++ {
		require.NotNil(t, m.lazy.GetTableById(account, 0, uint64(100+account)), "a pinned account was unloaded")
	}
	for _, pin := range pins {
		pin.Release()
	}
	requireWithinBudget(t, m.lazy)
}

// All accounts can be unloaded before the evictor starts, so the order of
// their last use alone decides.
func TestLeastRecentlyUsedAccountUnloads(t *testing.T) {
	const accounts = 5
	m := newAccountModel(t, 1<<20)
	for account := uint32(1); account <= accounts; account++ {
		m.createDatabase(1, account, modelDatabaseID(account), "db")
		m.createTable(1, account, modelDatabaseID(account), "db", uint64(100+account), "t0", 0)
	}
	m.applied.Store(1)
	for _, account := range []uint32{1, 2, 3, 4, 5, 1, 3} {
		pin, err := m.lazy.AcquireAccount(t.Context(), account)
		require.NoError(t, err)
		pin.Release()
	}
	set := m.lazy.accounts
	require.False(t, set.evicting.Load())
	left := []uint32{2, 4, 5, 1, 3} // the least recently used first
	for len(left) > 1 {
		// All accounts have the same weight. Make room for all but one.
		m.lazy.tableChange.Lock()
		set.limit = set.weight - 1
		set.over.Store(true)
		m.lazy.tableChange.Unlock()
		m.lazy.evictAccounts()
		require.Nil(t, m.lazy.GetTableById(left[0], 0, uint64(100+left[0])), "account %d must be unloaded first", left[0])
		left = left[1:]
		for _, account := range left {
			require.NotNil(t, m.lazy.GetTableById(account, 0, uint64(100+account)), "account %d must stay", account)
		}
	}
}

// Changes to loaded accounts also make the cache return to its budget.
func TestAccountGrowthUnloads(t *testing.T) {
	m := newAccountModel(t, 1<<20)
	for account := uint32(1); account <= 2; account++ {
		m.createDatabase(1, account, modelDatabaseID(account), "db")
	}
	for i := range uint64(4) {
		m.createTable(1, 1, modelDatabaseID(1), "db", 100+i, fmt.Sprintf("t%d", i), 0)
	}
	m.applied.Store(1)
	for account := uint32(1); account <= 2; account++ {
		pin, err := m.lazy.AcquireAccount(t.Context(), account)
		require.NoError(t, err)
		pin.Release()
	}
	m.lazy.accounts.limit = m.lazy.AccountCacheStats().Bytes
	m.createTable(2, 2, modelDatabaseID(2), "db", 200, "t", 0)
	requireWithinBudget(t, m.lazy)
	require.Nil(t, m.lazy.GetTableById(1, 0, 100))
	require.NotNil(t, m.lazy.GetTableById(2, 0, 200))

	// The last account stays, even if it does not fit.
	for i := range uint64(7) {
		m.createTable(int64(20+i), 2, modelDatabaseID(2), "db", 300+i, fmt.Sprintf("u%d", i), 0)
	}
	require.Eventually(t, func() bool { return !m.lazy.accounts.evicting.Load() }, 10*time.Second, time.Millisecond)
	require.NotNil(t, m.lazy.GetTableById(2, 0, 300))
}

func TestAccountLoadsAreBounded(t *testing.T) {
	const accounts = 4 * maxAccountsLoading
	m := newAccountModel(t, 0)
	entered, proceed := make(chan struct{}, accounts), make(chan struct{})
	m.lazy.accounts.load = func(ctx context.Context, account uint32, after timestamp.Timestamp) (AccountRows, error) {
		entered <- struct{}{}
		<-proceed
		return m.load(ctx, account, after)
	}
	var wg sync.WaitGroup
	for account := range uint32(accounts) {
		for range 2 {
			wg.Go(func() {
				pin, err := m.lazy.AcquireAccount(t.Context(), 1+account)
				if err != nil {
					t.Error(err)
				}
				pin.Release()
			})
		}
	}
	// Loads stop inside the loader, so these all overlap. A load needs a slot
	// first, and no slot is left.
	for range maxAccountsLoading {
		<-entered
	}
	select {
	case m.lazy.accounts.loads <- struct{}{}:
		t.Error("a slot is free although the maximum number of accounts is loading")
	case <-entered:
		t.Error("too many accounts are loading")
	default:
	}
	close(proceed)
	wg.Wait()
	require.EqualValues(t, accounts, m.loads.Load(), "an account was not loaded exactly once")
	require.Empty(t, m.lazy.accounts.loads)
	require.Zero(t, m.lazy.AccountCacheStats().Loading)
}

func TestAccountLoadFailureDoesNotAffectOthers(t *testing.T) {
	before := testutil.ToFloat64(accountLoadError)
	m := newAccountModel(t, 0)
	m.createDatabase(1, 1, modelDatabaseID(1), "db")
	m.applied.Store(1)
	entered := make(chan struct{})
	var calls atomic.Int64
	m.lazy.accounts.load = func(ctx context.Context, account uint32, after timestamp.Timestamp) (AccountRows, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
			return AccountRows{}, ctx.Err()
		}
		return m.load(ctx, account, after)
	}
	ctx, cancel := context.WithCancel(t.Context())
	failed := make(chan error, 1)
	go func() {
		_, err := m.lazy.AcquireAccount(ctx, 1)
		failed <- err
	}()
	<-entered
	done := make(chan error, 1)
	go func() {
		pin, err := m.lazy.AcquireAccount(t.Context(), 1)
		pin.Release()
		done <- err
	}()
	cancel()
	require.ErrorIs(t, <-failed, context.Canceled)
	require.NoError(t, <-done)
	require.Equal(t, before+1, testutil.ToFloat64(accountLoadError))
	require.True(t, m.lazy.GetDatabase(&DatabaseItem{AccountId: 1, Name: "db", Ts: physical(1)}))
}
