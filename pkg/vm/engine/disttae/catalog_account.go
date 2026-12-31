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

package disttae

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
)

// acquireCatalog returns the catalog cache with the account loaded. The caller
// must release the pin after its last lookup.
func (e *Engine) acquireCatalog(ctx context.Context, account uint32) (*cache.CatalogCache, cache.AccountPin, error) {
	for {
		cc := e.GetLatestCatalogCache()
		pin, err := cc.AcquireAccount(ctx, account)
		if err == nil {
			return cc, pin, nil
		}
		// A reconnect replaces the cache, and the old one can no longer load.
		if ctx.Err() != nil || e.GetLatestCatalogCache() == cc {
			return nil, pin, err
		}
	}
}

func (e *Engine) readPlanTableDefByID(ctx context.Context, account uint32, databaseID, tableID uint64) (*plan.TableDef, error) {
	cc, pin, err := e.acquireCatalog(ctx, account)
	if err != nil {
		return nil, err
	}
	defer pin.Release()
	if _, err = cc.EnsureTableID(ctx, pin, tableID, types.MaxTs().ToTimestamp()); err != nil {
		return nil, err
	}
	return cc.ReadPlanTableDefByID(ctx, account, databaseID, tableID)
}

// catalogLoader reads the catalog tables for cc.
type catalogLoader struct {
	engine *Engine
	cc     *cache.CatalogCache
}

// snapshot returns a timestamp not older than after. Consumers pass changes to
// the cache before they advance the applied timestamp, so the cache has seen
// every change up to it.
func (l catalogLoader) snapshot(ctx context.Context, account uint32, after timestamp.Timestamp) (at timestamp.Timestamp, err error) {
	e := l.engine
	if !after.IsEmpty() {
		if _, err = e.cli.WaitLogTailAppliedAt(ctx, after); err != nil {
			return at, err
		}
	}
	at = e.pClient.LatestLogtailAppliedTime()
	if !e.pClient.receivedLogTailTime.ready.Load() || at.Less(after) {
		return at, errCatalogReplaced(ctx, account)
	}
	return at, l.check(ctx, account)
}

func (l catalogLoader) check(ctx context.Context, account uint32) error {
	if l.engine.GetLatestCatalogCache() != l.cc {
		return errCatalogReplaced(ctx, account)
	}
	return nil
}

func errCatalogReplaced(ctx context.Context, account uint32) error {
	return moerr.NewInternalErrorf(ctx, "logtail reconnected while loading the catalog of account %d", account)
}

// read runs a query on the catalog tables. The statements of one transaction
// run one after the other, so each query has its own transaction, and queries
// at one snapshot can run in parallel.
func (l catalogLoader) read(ctx context.Context, at timestamp.Timestamp, sql string, add func(*batch.Batch, *mpool.MPool) error) (err error) {
	// The rows of every account are in tables of the sys account.
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	op, err := l.engine.newCatalogReadTxn(ctx, at)
	if err != nil {
		return err
	}
	defer func() { finishReplayTransaction(ctx, l.engine.Hints().CommitOrRollbackTimeout, op, err) }()
	result, err := execReadSql(ctx, op, sql, true)
	if err != nil {
		return err
	}
	defer result.Close()
	for _, bat := range result.Batches {
		if err = add(bat, result.Mp); err != nil {
			return err
		}
	}
	return nil
}

// readRows is read for the parsers of the cache, which expect a timestamp.
func (l catalogLoader) readRows(ctx context.Context, at timestamp.Timestamp, sql string, add func(*batch.Batch)) error {
	return l.read(ctx, at, sql, func(bat *batch.Batch, mp *mpool.MPool) error {
		if err := fillTsVecForSysTableQueryBatch(bat, types.TimestampToTS(at), mp); err != nil {
			return err
		}
		add(bat)
		return nil
	})
}

// LoadAccount implements cache.AccountLoader.
func (l catalogLoader) LoadAccount(ctx context.Context, account uint32, after timestamp.Timestamp) (rows cache.AccountRows, err error) {
	start := time.Now()
	at, err := l.snapshot(ctx, account, after)
	if err != nil {
		return rows, err
	}
	rows.At = at
	mostTables := l.cc.MaxWholeAccountTables()
	// Each query fills another field of rows.
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return l.readRows(groupCtx, at, fmt.Sprintf(catalog.MoDatabaseAccountQueryFormat, account), rows.AddDatabases)
	})
	// The tables in mo_catalog are needed in any case. Whether the others are too
	// depends on their number, which takes only one small column.
	group.Go(func() error {
		return l.readRows(groupCtx, at, fmt.Sprintf(catalog.MoTablesInCatalogQueryFormat, account), rows.AddTables)
	})
	group.Go(func() error {
		return l.readRows(groupCtx, at, fmt.Sprintf(catalog.MoColumnsInCatalogQueryFormat, account), rows.AddColumns)
	})
	tables := 0
	group.Go(func() error {
		return l.read(groupCtx, at, fmt.Sprintf(catalog.MoTablesIDsAccountQueryFormat+" limit %d", account, mostTables+1),
			func(bat *batch.Batch, _ *mpool.MPool) error {
				tables += bat.RowCount()
				return nil
			})
	})
	if err = group.Wait(); err != nil {
		return rows, err
	}
	rows.Partial = tables > mostTables
	if !rows.Partial && tables > len(rows.Tables) {
		group, groupCtx = errgroup.WithContext(ctx)
		group.Go(func() error {
			return l.readRows(groupCtx, at, fmt.Sprintf(catalog.MoTablesNotInCatalogQueryFormat, account), rows.AddTables)
		})
		group.Go(func() error {
			return l.readRows(groupCtx, at, fmt.Sprintf(catalog.MoColumnsNotInCatalogQueryFormat, account), rows.AddColumns)
		})
		if err = group.Wait(); err != nil {
			return rows, err
		}
	}
	if cost := time.Since(start); cost > time.Second {
		logutil.Info("catalog.cache.load.account.slow", zap.Uint32("account", account),
			zap.Int("tables", len(rows.Tables)), zap.Bool("partial", rows.Partial), zap.Duration("cost", cost))
	}
	return rows, l.check(ctx, account)
}

// LoadTable implements cache.TableLoader.
func (l catalogLoader) LoadTable(ctx context.Context, account uint32, name cache.TableName, after timestamp.Timestamp) (*cache.TableItem, cache.Columns, timestamp.Timestamp, error) {
	at, err := l.snapshot(ctx, account, after)
	if err != nil {
		return nil, nil, at, err
	}
	var rows cache.AccountRows
	database, table := sqlquote.String(name.Database), sqlquote.String(name.Table)
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return l.readRows(groupCtx, at, fmt.Sprintf(catalog.MoTablesAllQueryFormat, account, database, table), rows.AddTables)
	})
	group.Go(func() error {
		return l.readRows(groupCtx, at, fmt.Sprintf(catalog.MoColumnsTableQueryFormat, account, database, table), rows.AddColumns)
	})
	if err = group.Wait(); err != nil {
		return nil, nil, at, err
	}
	if err = l.check(ctx, account); err != nil {
		return nil, nil, at, err
	}
	for _, item := range rows.Tables {
		// The database may have been dropped and created again.
		if item.DatabaseId != name.DatabaseID {
			continue
		}
		for key, cols := range rows.Columns {
			if key.Id == item.Id {
				return item, cols, at, nil
			}
		}
		return nil, nil, at, moerr.NewInternalErrorf(ctx, "table %d of account %d has no columns", item.Id, account)
	}
	return nil, nil, at, nil
}

// FindTable implements cache.TableLoader.
func (l catalogLoader) FindTable(ctx context.Context, account uint32, id uint64, after timestamp.Timestamp) (name cache.TableName, found bool, err error) {
	at, err := l.snapshot(ctx, account, after)
	if err != nil {
		return name, false, err
	}
	err = l.read(ctx, at, fmt.Sprintf(catalog.MoTablesNameByIdQueryFormat, account, id), func(bat *batch.Batch, _ *mpool.MPool) error {
		if bat.RowCount() > 0 {
			found = true
			name = cache.TableName{DatabaseID: vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[0], 0),
				Database: bat.Vecs[1].GetStringAt(0), Table: bat.Vecs[2].GetStringAt(0)}
		}
		return nil
	})
	if err == nil {
		err = l.check(ctx, account)
	}
	return name, found, err
}

// newCatalogReadTxn starts a transaction for catalog reads at ts. It is
// optimistic because the reads take no locks, and the end of a pessimistic
// transaction could wait for the CN to become ready.
func (e *Engine) newCatalogReadTxn(ctx context.Context, ts timestamp.Timestamp, options ...client.TxnOption) (client.TxnOperator, error) {
	options = append(options,
		client.WithSnapshotTS(ts),
		client.WithTxnMode(txn.TxnMode_Optimistic),
		client.WithTxnCreateBy(catalog.System_Account, "", "catalogRead", 0))
	op, err := e.cli.New(ctx, timestamp.Timestamp{}, options...)
	if err != nil {
		return nil, err
	}
	if err = e.New(ctx, op); err != nil {
		finishReplayTransaction(ctx, e.Hints().CommitOrRollbackTimeout, op, err)
		return nil, err
	}
	return op, nil
}

// PrefetchCatalogTables starts to load an account and to subscribe some of its
// tables in mo_catalog. Without it, the statements that read these tables wait
// for one subscription after the other. It does not wait, and the statements
// find and report any error themselves. If nothing is missing, it does nothing.
func (e *Engine) PrefetchCatalogTables(ctx context.Context, account uint32, names ...string) {
	cc := e.GetLatestCatalogCache()
	if pin, ok := cc.TryAcquireAccount(account); ok {
		missing := e.unsubscribedCatalogTables(cc, account, names)
		pin.Release()
		if len(missing) == 0 {
			return
		}
	}
	go func() { _ = e.prefetchCatalogTables(ctx, account, names, e.TryToSubscribeTable) }()
}

// prefetchCatalogTables returns when all subscriptions have ended. One that
// fails does not affect the others.
func (e *Engine) prefetchCatalogTables(ctx context.Context, account uint32, names []string,
	subscribe func(ctx context.Context, account, databaseID, tableID uint64, database, table string) error) error {
	cc, pin, err := e.acquireCatalog(ctx, account)
	if err != nil {
		return err
	}
	missing := e.unsubscribedCatalogTables(cc, account, names)
	pin.Release()
	var group errgroup.Group // without a shared context
	for _, item := range missing {
		group.Go(func() error {
			return subscribe(ctx, uint64(account), item.DatabaseId, item.Id, item.DatabaseName, item.Name)
		})
	}
	return group.Wait()
}

func (e *Engine) unsubscribedCatalogTables(cc *cache.CatalogCache, account uint32, names []string) (items []*cache.TableItem) {
	for _, name := range names {
		item := cc.GetTableByName(account, catalog.MO_CATALOG_ID, name)
		if item != nil && !e.pClient.subscribed.isSubscribed(item.DatabaseId, item.Id) {
			items = append(items, item)
		}
	}
	return
}
