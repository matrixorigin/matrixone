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
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

var errUnresolvedSchema = moerr.NewInternalErrorNoCtx("catalog schema requires GetTableWithSchema")

type schemaLoad struct {
	done   chan struct{}
	schema *candidateSchema
	err    error
}

// Hot opens take no manager lock and never update a shared hit counter.
func (m *schemaResidency) resolve(ctx context.Context, r *schemaRef) (*candidateSchema, error) {
	if s := r.hot.Load(); s != nil {
		if !r.recent.Load() {
			r.recent.Store(true)
		}
		return s, nil
	}
	return m.decode(ctx, r)
}

// Decode on the caller's stack. The owner only publishes a flight after
// acquiring capacity; cancellation while queued cannot strand other readers.
func (m *schemaResidency) decode(ctx context.Context, r *schemaRef) (*candidateSchema, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case m.readers <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	m.mu.Lock()
	if s := r.hot.Load(); s != nil {
		m.mu.Unlock()
		<-m.readers
		return s, nil
	}
	if l := r.loading; l != nil {
		m.mu.Unlock()
		<-m.readers
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-l.done:
			return l.schema, l.err
		}
	}
	l := &schemaLoad{done: make(chan struct{})}
	r.loading = l
	m.mu.Unlock()

	start := time.Now()
	l.schema, l.err = r.image.decode(r.item)
	v2.CatalogCacheDecodeDefinitionDuration.Observe(time.Since(start).Seconds())
	m.mu.Lock()
	m.stats.Decodes++
	if l.err != nil {
		m.stats.DecodeErrors++
	} else if !m.closed && !r.retired {
		r.recent.Store(true)
		m.admitLocked(r, l.schema)
	}
	r.loading = nil
	close(l.done)
	m.mu.Unlock()
	<-m.readers
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return l.schema, l.err
}

// The header contains a stable reference to the selected MVCC version.
// Decode after releasing the tree lock. Only a genuine miss permits fallback.
func (cc *CatalogCache) GetTableWithSchema(ctx context.Context, item *TableItem) (bool, error) {
	if !cc.GetTable(item) {
		return false, nil
	}
	if item.ref != nil {
		s, err := cc.residency.resolve(ctx, item.ref)
		if err != nil {
			return false, err
		}
		item.schema, item.ref = s, nil
	}
	return true, nil
}

// FindTableByID returns the version of a table that is visible at ts, or nil. The
// result is read-only and does not include the definition: ReadTable adds it.
func (cc *CatalogCache) FindTableByID(accountID uint32, tableID uint64, ts timestamp.Timestamp) *TableItem {
	found := cc.GetTableByIdAndTime(accountID, 0, tableID, ts)
	if found == nil || cc.residency == nil || atomic.LoadUint32(&found.columnPending) == 0 {
		return found
	}
	// The columns are not published yet. Select again and copy under the
	// publication guard, as GetTable does.
	cc.tableChange.RLock()
	defer cc.tableChange.RUnlock()
	if found = cc.GetTableByIdAndTime(accountID, 0, tableID, ts); found == nil {
		return nil
	}
	return copyTable(found, ts)
}

// ReadTable returns a copy of a version found by FindTableByID, with its
// definition.
func (cc *CatalogCache) ReadTable(ctx context.Context, found *TableItem, ts timestamp.Timestamp) (*TableItem, error) {
	item := copyTable(found, ts)
	if item.ref != nil {
		s, err := cc.residency.resolve(ctx, item.ref)
		if err != nil {
			return nil, err
		}
		item.schema, item.ref = s, nil
	}
	return item, nil
}

func copyTable(src *TableItem, ts timestamp.Timestamp) *TableItem {
	item := &TableItem{AccountId: src.AccountId, DatabaseId: src.DatabaseId, Name: src.Name, Ts: ts}
	copyTableItem(item, src)
	return item
}

// Select the version under the publication guard, not across the decode.
func (cc *CatalogCache) ReadPlanTableDefByID(ctx context.Context, accountID uint32, databaseID, tableID uint64) (*plan.TableDef, error) {
	cc.tableChange.RLock()
	item := cc.GetTableById(accountID, databaseID, tableID)
	if item == nil || item.ref == nil {
		def := item.ReadPlanTableDef()
		cc.tableChange.RUnlock()
		return def, nil
	}
	ref := item.ref
	cc.tableChange.RUnlock()
	s, err := cc.residency.resolve(ctx, ref)
	if err != nil {
		return nil, err
	}
	return s.planner, nil
}
