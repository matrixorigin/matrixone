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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

// An account with very many tables is loaded partially: with its databases and
// its tables in mo_catalog. Every other table is loaded when it is first used.
//
// In a partial account a missing table means "not known", not "does not exist".
// A table is known from its oldest cached version on. Logtail adds every new
// version, also of tables that are not known. A deletion of a table that is not
// known is ignored: the table stays unknown, and loading it finds nothing.

// maxWholeAccountTables is the default number of tables up to which an account
// is loaded as a whole.
const maxWholeAccountTables = 1024

// MaxWholeAccountTables returns the number of tables up to which an account is
// loaded as a whole.
func (cc *CatalogCache) MaxWholeAccountTables() int { return int(cc.accounts.maxWhole.Load()) }

// SetMaxWholeAccountTables lets tests have partial accounts with few tables. It
// affects accounts that are loaded later.
func (cc *CatalogCache) SetMaxWholeAccountTables(n int) { cc.accounts.maxWhole.Store(int64(n)) }

// TableName identifies a table within an account.
type TableName struct {
	DatabaseID      uint64
	Database, Table string
}

// TableLoader reads single tables of an account. The rules for the snapshot are
// those of AccountLoader.
type TableLoader interface {
	// LoadTable returns a nil item if the table does not exist.
	LoadTable(ctx context.Context, account uint32, name TableName, after timestamp.Timestamp) (*TableItem, Columns, timestamp.Timestamp, error)
	// FindTable returns the name of a table, and false if it does not exist.
	FindTable(ctx context.Context, account uint32, id uint64, after timestamp.Timestamp) (TableName, bool, error)
}

// tableLoad is one table that is being loaded.
type tableLoad struct {
	name TableName
	// since is the time of the newest change to the table, or an upper bound of
	// it. Protected by CatalogCache.tableChange.
	since timestamp.Timestamp
	pk    []byte // its primary key in mo_tables
	done  chan struct{}
	// A validated miss is shared only with callers already waiting on done.
	missing bool
}

// Partial reports whether tables may be missing from the acquired account.
func (p AccountPin) Partial() bool { return p.state != nil && p.state.partial }

// CanConfirmTableMiss must be called after a lookup misses. The pin prevents
// eviction, but GC can retire versions after EnsureTable or EnsureTableID.
func (cc *CatalogCache) CanConfirmTableMiss(pin AccountPin, ts timestamp.Timestamp, complete bool) bool {
	return complete && cc.CanServeAccount(pin, types.TimestampToTS(ts))
}

// EnsureTable makes lookups of a table by name complete at ts. It loads the
// table if necessary. It returns false if the cache cannot serve ts.
func (cc *CatalogCache) EnsureTable(ctx context.Context, pin AccountPin, name TableName, ts timestamp.Timestamp) (bool, error) {
	if !cc.CanServeAccount(pin, types.TimestampToTS(ts)) {
		return false, nil
	}
	if !pin.Partial() {
		return true, nil
	}
	s := pin.state
	for {
		if known, complete := cc.tableKnown(s.id, name, ts); known {
			return complete, nil
		}
		cc.tableChange.Lock()
		if known, _ := cc.tableKnown(s.id, name, ts); known {
			cc.tableChange.Unlock()
			continue
		}
		if other := s.tableLoads[name]; other != nil {
			cc.tableChange.Unlock()
			select {
			case <-other.done:
				if other.missing {
					return ts.GreaterEq(other.since), nil
				}
			case <-ctx.Done():
				return false, context.Cause(ctx)
			}
			continue
		}
		load := &tableLoad{name: name, since: cc.accounts.changed[tableChangeBucket(s.id)],
			pk: tablePrimaryKey(s.id, name), done: make(chan struct{})}
		if s.tableLoads == nil {
			s.tableLoads = make(map[TableName]*tableLoad)
		}
		s.tableLoads[name] = load
		after := load.since
		cc.tableChange.Unlock()

		item, cols, at, err := cc.accounts.tables.LoadTable(ctx, s.id, name, after)
		switch {
		case err != nil:
			tableLoadError.Inc()
		case item == nil:
			tableLoadMissing.Inc()
		default:
			tableLoadOK.Inc()
		}

		cc.tableChange.Lock()
		delete(s.tableLoads, name)
		if err != nil {
			close(load.done)
			cc.tableChange.Unlock()
			return false, err
		}
		if known, _ := cc.tableKnown(s.id, name, ts); known || load.since.Greater(at) {
			// The table changed during the load.
			close(load.done)
			cc.tableChange.Unlock()
			continue
		}
		if first := cc.GetStartTS().ToTimestamp(); first.Greater(load.since) {
			load.since = first
		}
		if item != nil {
			cc.addLoadedTableLocked(item, cols, load.since)
		} else {
			load.missing = true
		}
		close(load.done)
		cc.finishTableChanges()
		return ts.GreaterEq(load.since), nil
	}
}

// EnsureTableID is EnsureTable for lookups by ID.
func (cc *CatalogCache) EnsureTableID(ctx context.Context, pin AccountPin, id uint64, ts timestamp.Timestamp) (bool, error) {
	if !cc.CanServeAccount(pin, types.TimestampToTS(ts)) {
		return false, nil
	}
	if !pin.Partial() || cc.GetTableByIdAndTime(pin.state.id, 0, id, ts) != nil {
		return true, nil
	}
	changed := func() timestamp.Timestamp {
		cc.tableChange.RLock()
		defer cc.tableChange.RUnlock()
		return cc.accounts.changed[tableChangeBucket(pin.state.id)]
	}
	after := changed()
	name, found, err := cc.accounts.tables.FindTable(ctx, pin.state.id, id, after)
	if err != nil {
		return false, err
	}
	if found {
		complete, err := cc.EnsureTable(ctx, pin, name, ts)
		// Knowing the name at ts is not enough: the table may have had another
		// name then, and this name may have belonged to another table.
		return complete && cc.GetTableByIdAndTime(pin.state.id, 0, id, ts) != nil, err
	}
	return ts.GreaterEq(after) && changed().Equal(after), nil
}

// tableKnown reports whether the cache has a version of a table, and whether
// the oldest one is visible at ts.
func (cc *CatalogCache) tableKnown(account uint32, name TableName, ts timestamp.Timestamp) (known, complete bool) {
	// In this order, because the table may be published at any time.
	if cc.newestTableVersion(account, name.DatabaseID, name.Table, types.MaxTs().ToTimestamp()) == nil {
		return false, false
	}
	return true, cc.newestTableVersion(account, name.DatabaseID, name.Table, ts) != nil
}

// addLoadedTableLocked publishes a table that was not known. The caller holds
// tableChange.
func (cc *CatalogCache) addLoadedTableLocked(item *TableItem, cols Columns, since timestamp.Timestamp) {
	item.Ts = since
	InitTableItemWithColumns(item, cols)
	if cc.residency != nil {
		cc.residency.publish(item, cols)
	}
	cc.setTableItemLocked(item, true)
	cc.addWeightLocked(item.AccountId, tableItemWeight(item))
}

// tableChangedLocked tells the loads of a partial account that a table changed.
// The caller holds tableChange.
func (cc *CatalogCache) tableChangedLocked(account uint32, ts timestamp.Timestamp, isTable func(*tableLoad) bool) {
	if cc.accounts == nil {
		return
	}
	if v, ok := cc.accounts.states.Load(account); ok {
		for _, load := range v.(*accountState).tableLoads {
			if ts.Greater(load.since) && isTable(load) {
				load.since = ts
			}
		}
	}
}

func tablePrimaryKey(account uint32, name TableName) []byte {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(account)
	packer.EncodeStringType([]byte(name.Database))
	packer.EncodeStringType([]byte(name.Table))
	return bytes.Clone(packer.Bytes())
}

// isPartialLocked reports whether a loaded account is partial. The caller holds
// tableChange.
func (cc *CatalogCache) isPartialLocked(account uint32) bool {
	if cc.accounts == nil {
		return false
	}
	v, ok := cc.accounts.states.Load(account)
	return ok && v.(*accountState).partial
}

// becomesPartial reports whether an account would be partial if it was loaded
// again.
func (cc *CatalogCache) becomesPartial(s *accountState) bool {
	if s.partial {
		return true
	}
	tables, most := 0, cc.MaxWholeAccountTables()
	cc.tables.data.Ascend(&TableItem{AccountId: s.id, Ts: types.MaxTs().ToTimestamp()}, func(item *TableItem) bool {
		if item.AccountId != s.id {
			return false
		}
		if !item.deleted {
			tables++
		}
		return tables <= most
	})
	return tables > most
}
