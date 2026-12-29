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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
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
	return cc.ReadPlanTableDefByID(ctx, account, databaseID, tableID)
}

// loadCatalogAccount returns the AccountLoader of cc.
func (e *Engine) loadCatalogAccount(cc *cache.CatalogCache) cache.AccountLoader {
	return func(ctx context.Context, account uint32, after timestamp.Timestamp) (rows cache.AccountRows, err error) {
		start := time.Now()
		// The rows of every account are in tables of the sys account.
		ctx = defines.AttachAccountId(ctx, catalog.System_Account)

		// Consumers pass changes to the cache before they advance the applied
		// timestamp, so the cache has seen every change up to it.
		if !after.IsEmpty() {
			if _, err = e.cli.WaitLogTailAppliedAt(ctx, after); err != nil {
				return rows, err
			}
		}
		rows.At = e.pClient.LatestLogtailAppliedTime()
		if !e.pClient.receivedLogTailTime.ready.Load() || rows.At.Less(after) || e.GetLatestCatalogCache() != cc {
			return rows, moerr.NewInternalErrorf(ctx, "logtail reconnected while loading the catalog of account %d", account)
		}

		// The statements of one transaction run one after the other, so each query
		// has its own. They read the same snapshot.
		read := func(ctx context.Context, format string, add func(*batch.Batch)) (err error) {
			op, err := e.newCatalogReadTxn(ctx, rows.At)
			if err != nil {
				return err
			}
			defer func() { finishReplayTransaction(ctx, e.Hints().CommitOrRollbackTimeout, op, err) }()
			result, err := execReadSql(ctx, op, fmt.Sprintf(format, account), true)
			if err != nil {
				return err
			}
			defer result.Close()
			for _, bat := range result.Batches {
				if err = fillTsVecForSysTableQueryBatch(bat, types.TimestampToTS(rows.At), result.Mp); err != nil {
					return err
				}
				add(bat)
			}
			return nil
		}
		// Each query fills another field of rows.
		group, groupCtx := errgroup.WithContext(ctx)
		group.Go(func() error { return read(groupCtx, catalog.MoDatabaseAccountQueryFormat, rows.AddDatabases) })
		group.Go(func() error { return read(groupCtx, catalog.MoTablesAccountQueryFormat, rows.AddTables) })
		group.Go(func() error { return read(groupCtx, catalog.MoColumnsAccountQueryFormat, rows.AddColumns) })
		if err = group.Wait(); err != nil {
			return rows, err
		}
		if e.GetLatestCatalogCache() != cc {
			return rows, moerr.NewInternalErrorf(ctx, "logtail reconnected while loading the catalog of account %d", account)
		}
		if cost := time.Since(start); cost > time.Second {
			logutil.Info("catalog.cache.load.account.slow",
				zap.Uint32("account", account), zap.Int("tables", len(rows.Tables)), zap.Duration("cost", cost))
		}
		return rows, nil
	}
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
