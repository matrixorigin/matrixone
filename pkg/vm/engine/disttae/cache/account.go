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
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// A CatalogCache either holds the whole catalog, or, with an AccountLoader,
// only the accounts in use. In the second case an account is loaded from the
// catalog tables by AcquireAccount, and unloaded when the cache is over its
// budget and nobody has it acquired.
//
// Changes from logtail are applied to loaded accounts, queued for accounts that
// are being loaded, and otherwise only recorded in accountSet.changed.

// AccountLoader reads the catalog rows of one account. The snapshot it reads at
// must not be older than after, and every change up to that snapshot must have
// been passed to the cache before the loader returns.
type AccountLoader func(ctx context.Context, account uint32, after timestamp.Timestamp) (AccountRows, error)

// AccountRows is the catalog content of one account at a snapshot. The
// timestamps of the items are not used. If Partial is set, Tables and Columns
// hold only the tables in mo_catalog.
type AccountRows struct {
	At        timestamp.Timestamp
	Partial   bool
	Databases []*DatabaseItem
	Tables    []*TableItem
	Columns   map[TableItemKey]Columns
}

// AddDatabases, AddTables and AddColumns copy the rows of a query result.
func (r *AccountRows) AddDatabases(bat *batch.Batch) {
	ParseDatabaseBatchAnd(bat, func(item *DatabaseItem) { r.Databases = append(r.Databases, item) })
}

func (r *AccountRows) AddTables(bat *batch.Batch) {
	ParseTablesBatchAnd(bat, func(item *TableItem) { r.Tables = append(r.Tables, item) })
}

func (r *AccountRows) AddColumns(bat *batch.Batch) {
	ParseColumnsBatchAnd(bat, func(m map[TableItemKey]Columns) {
		if r.Columns == nil {
			r.Columns = m
			return
		}
		for key, cols := range m {
			r.Columns[key] = append(r.Columns[key], cols...)
		}
	})
}

type accountSet struct {
	load   AccountLoader
	tables TableLoader
	limit  int64 // of weight and the definitions; 0 means no limit
	// maxWhole is the number of tables up to which an account is loaded whole.
	maxWhole atomic.Int64
	clock    atomic.Int64
	states   sync.Map // uint32 -> *accountState
	// loads has a slot for each account that may be loading. Rows are part of
	// weight only after they were read, so this bounds them.
	loads chan struct{}

	evicting, evictMe atomic.Bool

	// weight is the sum of the weights of all accounts. The definitions of the
	// tables are not part of it: see schemaResidency.used.
	weight atomic.Int64
	// size is the number of states.
	size atomic.Int64

	// Protected by CatalogCache.tableChange.
	// changed holds the timestamp of the newest database or table change of the
	// accounts in each bucket, loaded or not. A collision can only make an
	// account look changed when it is not.
	changed [tableChangeBucketCount]timestamp.Timestamp
}

const (
	accountEvicting    = math.MinInt32
	maxAccountsLoading = 64
)

type accountState struct {
	id uint32
	// users counts the pins. Eviction replaces 0 by accountEvicting.
	users    atomic.Int32
	loaded   atomic.Bool
	lastUsed atomic.Int64
	// done is closed when loading has finished or failed. gone is closed when
	// the state has been removed from accountSet.
	done, gone chan struct{}

	// start is the oldest snapshot this account can serve, and partial tells
	// that tables may be missing. Set before loaded.
	start   timestamp.Timestamp
	partial bool

	// Protected by CatalogCache.tableChange.
	queued     []accountChange
	weight     int64
	tableLoads map[TableName]*tableLoad
}

type accountChange struct {
	ts    timestamp.Timestamp
	apply func()
}

// AccountPin keeps an account loaded until Release. The zero value is valid and
// pins nothing.
type AccountPin struct {
	cc    *CatalogCache
	state *accountState
}

func (p AccountPin) Release() {
	if p.state != nil && p.state.users.Add(-1) == 0 && p.cc.overBudget() {
		p.cc.wakeEvictor()
	}
}

// LoadAccountsOnDemand makes cc hold only the accounts in use. It must be called
// before cc is shared.
func (cc *CatalogCache) LoadAccountsOnDemand(load AccountLoader, tables TableLoader) {
	cc.accounts = &accountSet{load: load, tables: tables, limit: cc.accountBudget, loads: make(chan struct{}, maxAccountsLoading)}
	cc.SetMaxWholeAccountTables(maxWholeAccountTables)
}

// AcquireAccount returns when the account is loaded. Until the pin is released,
// lookups in the account are complete for all snapshots that CanServeAccount
// accepts.
func (cc *CatalogCache) AcquireAccount(ctx context.Context, account uint32) (AccountPin, error) {
	set := cc.accounts
	if set == nil {
		return AccountPin{}, nil
	}
	slot, waited := false, false
	defer func() {
		if slot {
			<-set.loads
		}
	}()
	for {
		if s := set.pin(account); s != nil {
			if !waited {
				v2.CatalogCacheAccountHitCounter.Inc()
			}
			return AccountPin{cc, s}, nil
		}
		cc.tableChange.Lock()
		var wait chan struct{}
		if v, ok := set.states.Load(account); ok {
			if s := v.(*accountState); s.users.Load() < 0 {
				wait = s.gone
			} else {
				wait = s.done
			}
		}
		if wait == nil && !slot {
			cc.tableChange.Unlock()
			select {
			case set.loads <- struct{}{}:
				slot = true
			case <-ctx.Done():
				return AccountPin{}, context.Cause(ctx)
			}
			continue
		}
		if wait == nil {
			s := &accountState{id: account, done: make(chan struct{}), gone: make(chan struct{})}
			s.users.Store(1)
			set.states.Store(account, s)
			set.size.Add(1)
			after := set.changed[tableChangeBucket(account)]
			cc.tableChange.Unlock()
			start := time.Now()
			if err := cc.loadAccount(ctx, s, after); err != nil {
				return AccountPin{}, err
			}
			v2.CatalogCacheLoadAccountDuration.Observe(time.Since(start).Seconds())
			cc.reportMemory()
			return AccountPin{cc, s}, nil
		}
		cc.tableChange.Unlock()
		if slot { // another caller has started to load this account
			<-set.loads
			slot = false
		}
		waited = true
		// If the load of another caller fails, for example because it was
		// canceled, try again with this context.
		select {
		case <-wait:
		case <-ctx.Done():
			return AccountPin{}, context.Cause(ctx)
		}
	}
}

// TryAcquireAccount is AcquireAccount for an account that is already loaded.
func (cc *CatalogCache) TryAcquireAccount(account uint32) (AccountPin, bool) {
	if cc.accounts == nil {
		return AccountPin{}, true
	}
	if s := cc.accounts.pin(account); s != nil {
		return AccountPin{cc, s}, true
	}
	return AccountPin{}, false
}

// pin returns nil if the account is not loaded.
func (set *accountSet) pin(account uint32) *accountState {
	v, ok := set.states.Load(account)
	if !ok {
		return nil
	}
	s := v.(*accountState)
	if !s.loaded.Load() {
		return nil
	}
	for {
		n := s.users.Load()
		if n < 0 {
			return nil
		}
		if s.users.CompareAndSwap(n, n+1) {
			s.lastUsed.Store(set.clock.Add(1))
			return s
		}
	}
}

// accountLockBatch bounds the work done in one critical section of tableChange,
// which logtail also needs.
const accountLockBatch = 1024

func (cc *CatalogCache) loadAccount(ctx context.Context, s *accountState, after timestamp.Timestamp) (err error) {
	set := cc.accounts
	loaded := false
	defer func() {
		if !loaded {
			cc.tableChange.Lock()
			set.states.Delete(s.id)
			set.size.Add(-1)
			s.queued = nil
			cc.tableChange.Unlock()
		}
		close(s.done)
	}()

	rows, err := set.load(ctx, s.id, after)
	if err != nil {
		return err
	}

	// The rows are the content at rows.At. The account did not change between its
	// last change and rows.At, so they are also the content since then.
	cc.tableChange.Lock()
	s.partial = rows.Partial
	s.start = after
	for _, change := range s.queued {
		if change.ts.LessEq(rows.At) && change.ts.Greater(s.start) {
			s.start = change.ts
		}
	}
	cc.tableChange.Unlock()
	if first := cc.GetStartTS().ToTimestamp(); first.Greater(s.start) {
		s.start = first
	}

	byKey := make(map[TableItemKey]*TableItem, len(rows.Tables))
	for _, item := range rows.Tables {
		byKey[tableItemKey(item)] = item
	}
	for key, cols := range rows.Columns {
		key.Ts = noSliceTs{}
		if item := byKey[key]; item != nil {
			item.Ts = s.start
			InitTableItemWithColumns(item, cols)
			if cc.residency != nil {
				cc.residency.publish(item, cols)
			}
		}
	}

	// Nobody can see the account yet, so it may be inserted piece by piece.
	for items := range slices.Chunk(rows.Databases, accountLockBatch) {
		cc.tableChange.Lock()
		for _, item := range items {
			item.Ts = s.start
			cc.setDatabaseItemLocked(item, true)
			cc.addWeightLocked(s.id, databaseItemWeight(item))
		}
		cc.tableChange.Unlock()
	}
	for items := range slices.Chunk(rows.Tables, accountLockBatch) {
		cc.tableChange.Lock()
		for _, item := range items {
			item.Ts = s.start
			cc.setTableItemLocked(item, true)
			cc.addWeightLocked(s.id, tableItemWeight(item))
		}
		cc.tableChange.Unlock()
	}

	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()
	for _, change := range s.queued {
		if change.ts.Greater(rows.At) {
			change.apply()
		}
	}
	s.queued = nil
	s.lastUsed.Store(set.clock.Add(1))
	// Readers check loaded without a lock, so everything must be in place.
	s.loaded.Store(true)
	loaded = true
	return nil
}

// changeAccountLocked passes one change of an account to the cache. The caller
// holds tableChange.
func (cc *CatalogCache) changeAccountLocked(account uint32, ts timestamp.Timestamp, apply func()) {
	set := cc.accounts
	if set == nil {
		apply()
		return
	}
	bucket := tableChangeBucket(account)
	if ts.Greater(set.changed[bucket]) {
		set.changed[bucket] = ts
	}
	v, ok := set.states.Load(account)
	if !ok {
		return
	}
	switch s := v.(*accountState); {
	case s.loaded.Load():
		if s.users.Load() >= 0 {
			apply()
		}
	default:
		s.queued = append(s.queued, accountChange{ts, apply})
	}
}

// wantsAccountLocked reports whether changeAccountLocked needs the content of a
// change. The caller holds tableChange.
func (cc *CatalogCache) wantsAccountLocked(account uint32) bool {
	if cc.accounts == nil {
		return true
	}
	_, ok := cc.accounts.states.Load(account)
	return ok
}

// overBudget reports whether accounts must be unloaded, because the accounts
// and all definitions together exceed the budget. Decoded definitions stay below
// their own target, so the accounts get all that these do not use.
func (cc *CatalogCache) overBudget() bool {
	set := cc.accounts
	return set != nil && set.limit > 0 && cc.memoryUsed() > set.limit
}

// memoryUsed estimates the memory of everything that can be unloaded.
func (cc *CatalogCache) memoryUsed() int64 {
	return cc.accounts.weight.Load() + cc.residency.used()
}

func (cc *CatalogCache) checkBudget() {
	if cc.overBudget() {
		cc.wakeEvictor()
	}
}

// wakeEvictor makes sure that evictAccounts runs after this call. At most one
// goroutine does this work.
func (cc *CatalogCache) wakeEvictor() {
	set := cc.accounts
	set.evictMe.Store(true)
	if !set.evicting.CompareAndSwap(false, true) {
		return
	}
	go func() {
		for {
			for set.evictMe.Swap(false) {
				cc.evictAccounts()
			}
			cc.reportMemory()
			set.evicting.Store(false)
			// A call that came before the last line relies on this goroutine.
			if !set.evictMe.Load() || !set.evicting.CompareAndSwap(false, true) {
				return
			}
		}
	}()
}

// evictAccounts unloads the least recently used accounts until the cache is
// within its budget, or the others are all in use. It keeps the last account if
// that would be loaded as a whole again: if it alone exceeds the budget,
// unloading it would only make every use of it load it again.
func (cc *CatalogCache) evictAccounts() {
	set := cc.accounts
	for cc.overBudget() {
		var victim *accountState
		oldest, loaded := int64(math.MaxInt64), 0
		set.states.Range(func(_, v any) bool {
			s := v.(*accountState)
			if !s.loaded.Load() {
				return true
			}
			loaded++
			if used := s.lastUsed.Load(); s.users.Load() == 0 && used < oldest {
				victim, oldest = s, used
			}
			return true
		})
		if victim == nil || loaded == 1 && !cc.becomesPartial(victim) {
			return
		}
		if victim.users.CompareAndSwap(0, accountEvicting) {
			cc.unloadAccount(victim)
			v2.CatalogCacheEvictAccountCounter.Inc()
		}
	}
}

func (cc *CatalogCache) unloadAccount(s *accountState) {
	// GC deletes the same items.
	cc.gcMu.Lock()
	defer cc.gcMu.Unlock()

	// A change that was being applied when the account became a victim is
	// finished after this, and no later one is applied.
	cc.tableChange.Lock()
	//nolint:staticcheck // the empty critical section is a barrier
	cc.tableChange.Unlock()

	var databases []*DatabaseItem
	cc.databases.data.Ascend(&DatabaseItem{AccountId: s.id, Ts: types.MaxTs().ToTimestamp()}, func(item *DatabaseItem) bool {
		if item.AccountId == s.id && item.Id != catalog.MO_CATALOG_ID {
			databases = append(databases, item)
		}
		return item.AccountId == s.id
	})
	var tables []*TableItem
	cc.tables.data.Ascend(&TableItem{AccountId: s.id, Ts: types.MaxTs().ToTimestamp()}, func(item *TableItem) bool {
		if item.AccountId == s.id && !isBuiltinTable(item) {
			tables = append(tables, item)
		}
		return item.AccountId == s.id
	})
	for items := range slices.Chunk(tables, accountLockBatch) {
		cc.tableChange.Lock()
		for _, item := range items {
			if removed, ok := cc.tables.delete(item); ok && cc.residency != nil {
				cc.residency.retire(removed)
			}
			cc.tables.cpkeyIndex.Delete(item)
		}
		cc.tableChange.Unlock()
	}
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()
	for _, item := range databases {
		cc.databases.data.Delete(item)
		cc.databases.cpkeyIndex.Delete(item)
	}
	cc.accounts.weight.Add(-s.weight)
	cc.accounts.states.Delete(s.id)
	cc.accounts.size.Add(-1)
	close(s.gone)
}

// addWeightLocked accounts for an item that was added to or removed from an
// account that is loaded or being loaded. The caller holds tableChange.
func (cc *CatalogCache) addWeightLocked(account uint32, n int64) {
	if cc.accounts == nil {
		return
	}
	if v, ok := cc.accounts.states.Load(account); ok {
		s := v.(*accountState)
		s.weight += n
		cc.accounts.weight.Add(n)
		if n > 0 {
			cc.checkBudget()
		}
	}
}

// The weights estimate the heap that an item uses, with its tree entries but
// without the definition: see schemaResidency.used. The weight of a table is the
// same before and after its columns arrive.
func tableItemWeight(item *TableItem) int64 {
	if item.deleted {
		return 640
	}
	n := 1024 + len(item.Name) + len(item.DatabaseName) + len(item.ViewDef) + len(item.constraintBytes()) +
		len(item.Comment) + len(item.Partition) + len(item.CreateSql) + 2*len(item.CPKey)
	return int64(n)
}

func databaseItemWeight(item *DatabaseItem) int64 {
	return int64(256 + len(item.Name) + len(item.CreateSql) + 2*len(item.CPKey))
}

// isBuiltinTable reports whether item describes one of the tables that hold the
// catalog. They are never loaded or unloaded, because loading reads them.
func isBuiltinTable(item *TableItem) bool {
	return item.AccountId == catalog.System_Account && item.Id <= catalog.MO_TABLES_LOGICAL_ID_INDEX_ID
}

func tableItemKey(item *TableItem) TableItemKey {
	return TableItemKey{AccountId: item.AccountId, DatabaseId: item.DatabaseId, Name: item.Name, Id: item.Id}
}

// CanServeAccount reports whether lookups in an acquired account are complete
// at ts.
func (cc *CatalogCache) CanServeAccount(pin AccountPin, ts types.TS) bool {
	if !cc.CanServe(ts) {
		return false
	}
	return pin.state == nil || ts.ToTimestamp().GreaterEq(pin.state.start)
}

// AccountCacheStats describes the accounts that are loaded.
type AccountCacheStats struct {
	Accounts int   // loaded or being loaded
	Loading  int   // admitted to load
	Bytes    int64 // without definitions
}

func (cc *CatalogCache) AccountCacheStats() (stats AccountCacheStats) {
	if cc.accounts == nil {
		return
	}
	set := cc.accounts
	return AccountCacheStats{Accounts: int(set.size.Load()), Loading: len(set.loads), Bytes: set.weight.Load()}
}

// reportMemory sets the metrics of the memory in use. It runs after loads and
// evictions. Changes from logtail alone show up with the next of them, or with
// the next GC of the cache.
func (cc *CatalogCache) reportMemory() {
	accounts := cc.AccountCacheStats()
	decoded, encoded := cc.residency.usedParts()
	v2.CatalogCacheAccountBytesGauge.Set(float64(accounts.Bytes))
	v2.CatalogCacheDecodedBytesGauge.Set(float64(decoded))
	v2.CatalogCacheEncodedBytesGauge.Set(float64(encoded))
	v2.CatalogCacheAccountsGauge.Set(float64(accounts.Accounts))
	if cc.accounts != nil {
		v2.CatalogCacheBudgetGauge.Set(float64(cc.accounts.limit))
	}
}
