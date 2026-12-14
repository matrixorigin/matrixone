// Copyright 2022 Matrix Origin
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
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	client2 "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/version"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/route"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

var _ engine.Engine = new(Engine)
var _ engine.TableVersionedStats = new(Engine)
var _ engine.RemoteStatsExporter = new(Engine)
var _ engine.StatsRefresher = new(Engine)
var _ engine.StatsRefresherWithOptions = new(Engine)
var _ engine.LogtailReadBarrier = new(Engine)

func New(
	ctx context.Context,
	service string,
	mp *mpool.MPool,
	fs fileservice.FileService,
	cli client.TxnClient,
	hakeeper logservice.CNHAKeeperClient,
	keyRouter client2.KeyRouter[pb.StatsInfoKey],
	updateWorkerFactor int,
	publish func(*Engine),
	options ...EngineOptions,
) *Engine {
	if publish == nil {
		panic("disttae engine requires an owner")
	}
	cluster, err := clusterservice.GetMOClusterWithContext(ctx, service)
	if err != nil {
		panic(err)
	}
	_, err = clusterservice.GetAllTNServicesWithContext(ctx, cluster)
	if err != nil {
		panic(err)
	}

	ls, ok := moruntime.ServiceRuntime(service).GetGlobalVariables(moruntime.LockService)
	if !ok {
		logutil.Fatalf("missing lock service")
	}

	e := &Engine{
		service:  service,
		mp:       mp,
		fs:       fs,
		ls:       ls.(lockservice.LockService),
		hakeeper: hakeeper,
		cli:      cli,
		idGen:    hakeeper,
		packerPool: fileservice.NewPool(
			128,
			func() *types.Packer {
				return types.NewPacker()
			},
			func(packer *types.Packer) {
				packer.Reset()
			},
			func(packer *types.Packer) {
				packer.Close()
			},
		),
	}
	constructed := false
	defer func() {
		if constructed {
			return
		}
		if err := e.Close(); err != nil {
			logutil.Error("failed to retire disttae engine construction", zap.Error(err))
		}
	}()
	publish(e)
	// Initialize snapshot manager
	e.snapshotMgr = NewSnapshotManager()
	e.snapshotMgr.Init()

	pool, err := ants.NewPool(GCPoolSize)
	if err != nil {
		panic(err)
	}
	e.gcPool = pool

	e.globalStats = NewGlobalStats(ctx, e, keyRouter,
		func(owner *GlobalStats) { e.globalStats = owner },
		WithUpdateWorkerFactor(updateWorkerFactor))

	e.messageCenter = &message.MessageCenter{
		StmtIDToBoard: make(map[uuid.UUID]*message.MessageBoard, 64),
		RwMutex:       &sync.Mutex{},
	}

	e.fillDefaults()

	for _, opt := range options {
		opt(e)
	}
	if e.TracksTenantCatalog() {
		s := newLazyCatalogCNState()
		s.idle = newCatalogIdlePolicy(e.config.idleMode, e.config.idleTTL, e.config.retainAccounts)
		s.idle.applied = e.pClient.LatestLogtailAppliedTime
		e.pClient.lazyCatalog = s
	}

	if err := e.init(ctx); err != nil {
		panic(err)
	}

	e.pClient.LogtailRPCClientFactory = DefaultNewRpcStreamToTnLogTailService

	err = initMoTableStatsConfig(ctx, e)
	if err != nil {
		panic(err)
	}

	if e.config.memThrottler == nil {
		e.rssPressure = rscthrottler.NewRSSPressureSource()
		throttlerOptions := []rscthrottler.MemThrottlerOption{
			rscthrottler.WithRSSPressureSource(e.rssPressure),
		}
		if e.config.quota.Load() != 0 {
			throttlerOptions = append(
				throttlerOptions,
				rscthrottler.WithConstLimit(int64(e.config.quota.Load())),
			)
		}
		e.config.memThrottler = rscthrottler.NewMemThrottler(
			"Workspace",
			5.0/100.0,
			throttlerOptions...,
		)

		v2.TxnExtraWorkspaceQuotaGauge.Set(float64(e.config.memThrottler.Available()))
	}

	e.cloneTxnCache = newCloneTxnCache()
	e.ccprTxnCache = NewCCPRTxnCache(e.gcPool, e.fs)

	logutil.Info(
		"INIT-ENGINE-CONFIG",
		zap.Int("InsertEntryMaxCount", e.config.insertEntryMaxCount),
		zap.Uint64("CommitWorkspaceThreshold", e.config.commitWorkspaceThreshold),
		zap.Uint64("WriteWorkspaceThreshold", e.config.writeWorkspaceThreshold),
		zap.Int64("ExtraWorkspaceThresholdQuota", e.config.memThrottler.Available()),
		zap.Duration("CNTransferTxnLifespanThreshold", e.config.cnTransferTxnLifespanThreshold),
	)

	constructed = true
	return e
}

// snapshotShutdownObligations reads the shutdown obligations — the
// queue length, the producer count and the arrival sequence of the
// queue — as ONE consistent triple (issue #25590 round-16 review): the
// queue mutex first, then gcMu, held together while all three values
// are read. The orphan-handoff window (clear to enqueue) runs whole
// under the same queue mutex, and every producer registration runs
// under gcMu BEFORE its transfer enters that window with its decrement
// only after the enqueue: a triple therefore observes a transfer
// either before its registration (names still transaction-owned), at
// registration mid-window (producers >= 1 — the queue-mutex exclusion
// keeps the triple out of the window itself), or after the enqueue
// (names queued and the arrival sequence bumped). A conclusion drawn
// on a triple with producers == 0, an empty queue and an unchanged
// arrival horizon therefore cut none of the two observations of a
// transfer apart the way the round-15 loop's separately-read count
// could, and the no-progress rule can tell a genuinely progress-free
// attempt from one whose retirable names a mid-attempt enqueue
// compensated. The order — queue mutex then gcMu — is the only nested
// acquisition of the two in the package, and no site acquires gcMu
// while holding the queue mutex, so the triple cannot deadlock.
func (e *Engine) snapshotShutdownObligations() (
	producers int64, queued int, arrivals uint64,
) {
	e.unpublishedPending.mu.Lock()
	e.gcMu.Lock()
	queued = len(e.unpublishedPending.names)
	producers = e.gcProducers
	arrivals = e.unpublishedPending.arrivalSeq
	e.gcMu.Unlock()
	e.unpublishedPending.mu.Unlock()
	return producers, queued, arrivals
}

func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.rssPressure.Close()
		// Linearize statistics admission before waiting on any engine-owned
		// resource. A callback must not start work after engine teardown begins.
		e.dynamicCtx.closed.Store(true)
		if e.globalStats != nil && e.globalStats.cancel != nil {
			e.globalStats.cancel()
		}

		// The scheduler reads pClient and snapshotMgr. Stop and join it before
		// retiring either dependency so a tick already in flight cannot use a
		// closed resource.
		e.gcMu.Lock()
		cancel := e.gcSchedulerCancel
		done := e.gcSchedulerDone
		e.gcMu.Unlock()
		if cancel != nil {
			cancel()
			<-done
		}

		// Statistics roots and accepted jobs can issue internal SQL and subscribe
		// through pClient. Cancel and join producers before closing logtail.
		if err := e.dynamicCtx.Close(); err != nil {
			e.closeErr = err
			return
		}
		if e.globalStats != nil {
			e.globalStats.Close()
		}

		// Shutdown drains under ONE overall deadline (issue #25590
		// round-11 review): the bounded join of an already-running drain,
		// the final deletion attempt and the GC pool release all fit in
		// the same budget. A deletion that honors its context aborts on
		// the engine-owned cancellation; one that IGNORES it (LocalFS
		// deleteSingle does synchronous filesystem work without looking
		// at its context) can no longer hold Close: the final attempt
		// detaches behind the deadline and keeps the engine, the file
		// service and the queue alive by reference until it finishes —
		// ownership is untouched, only a successful delete retires
		// names, and what a still-dirty file service keeps leaks exactly
		// like a crash-mid-queue would.
		closeDeadline := time.Now().Add(unpublishedPendingCloseDrainTimeout)
		e.cancelUnpublishedPendingDrains()
		e.waitUnpublishedPendingDrains(time.Until(closeDeadline))

		// The one shutdown deadline every tail step below shares — the
		// GC pool release and the final delete attempt both fit inside
		// it, each consuming only what it needs.
		closeCtx, closeCancel := context.WithDeadline(
			context.Background(), closeDeadline)
		defer closeCancel()

		if err := e.pClient.Close(); err != nil {
			e.closeErr = err
		}
		if e.ccprTxnCache != nil {
			e.ccprTxnCache.Close()
		}
		if e.snapshotMgr != nil {
			e.snapshotMgr.Close()
		}

		if e.gcPool != nil {
			// The pool release stops waiting on the SAME deadline: ants
			// closes the pool immediately and bounds only the worker-exit
			// wait, so a worker parked in a context-blind deletion cannot
			// hold Close here either — it finishes and exits on its own,
			// its pool and task references keeping the unfinished work's
			// dependencies alive (issue #25590 round-11 review). A failed
			// release joins into closeErr but never stops the tail: the
			// parked worker is exactly what the detached final deletion
			// attempt below exists for, and skipping it would leave the
			// freed callers' unsent tails with no attempt at all.
			if err := e.gcPool.ReleaseContext(closeCtx); err != nil {
				e.closeErr = errors.Join(e.closeErr, err)
			}
		}

		// One bounded drain of the engine-owned unpublished-pending
		// queue: names that survived a refused scheduling or an exhausted
		// ladder get their final attempt at graceful shutdown, while
		// Close never waits for a drain ladder (issue #25590 round-9
		// review). The attempt runs detached under the same deadline and
		// logs its own failure, removing only successfully deleted names.
		// It runs AFTER the GC pool release on purpose (issue #25590
		// round-13): releasing the pool is what frees every GC caller
		// parked in the worker wait with the pool-closed error, and each
		// freed caller hands its unsent tail to this queue exactly then.
		// The loop is co-ordinated with those callers and with
		// transaction-owned orphan handoffs through the producer count
		// (issue #25590 round-14 and round-15 reviews). Round 16 makes
		// every conclusion read that count and the queue as ONE
		// consistent pair — snapshot under the queue mutex and gcMu,
		// never behind gcMu alone — because the orphan-transferring
		// window (clear to enqueue) now runs whole under the queue
		// mutex: a handoff that registers while the drain is mid-flight
		// can no longer slip behind a decision the drain already made
		// off a stale separately-read count, and the no-progress rule
		// decides on a FRESH pair taken after its own attempt (issue
		// #25590 round-16 review). It stops once the queue is empty of
		// names and producing callers alike, on the deadline, or when
		// an attempt retires nothing with nobody en route; whatever
		// remains stays owned by the queue exactly like a crash
		// mid-queue would.
		finalDone := make(chan struct{})
		go func() {
			defer close(finalDone)
			for {
				producers, queued, arrivals := e.snapshotShutdownObligations()
				switch {
				case queued == 0 && producers == 0:
					return
				case queued > 0:
					attemptErr := e.deleteQueuedUnpublishedPendingOnce(closeCtx)
					if closeCtx.Err() != nil {
						return
					}
					// The no-progress rule decides on a triple taken
					// AFTER this attempt: a handoff that registered
					// while the attempt ran must hold the loop open,
					// and an enqueue that landed mid-attempt is owed
					// a fresh decision even when its arrivals
					// compensate the retired count.
					producersAfter, remaining, arrivalsAfter :=
						e.snapshotShutdownObligations()
					if attemptErr == nil || remaining < queued ||
						arrivalsAfter != arrivals {
						continue
					}
					if producersAfter == 0 {
						return
					}
					// Nothing retired while a producer is still en
					// route: poll inside the deadline instead of
					// spinning on stalled storage.
					select {
					case <-time.After(10 * time.Millisecond):
					case <-closeCtx.Done():
						return
					}
				default:
					// Only producers outstanding: the queue is empty
					// while a caller still owns names on its way to an
					// owner. Wait for it inside the same deadline.
					select {
					case <-time.After(10 * time.Millisecond):
					case <-closeCtx.Done():
						return
					}
				}
			}
		}()
		select {
		case <-finalDone:
		case <-closeCtx.Done():
			logutil.Warn(
				"WORKSPACE-UNPUBLISHED-PENDING-CLOSE-DETACH",
				zap.Time("deadline", closeDeadline),
			)
		}
		e.cloneTxnCache = nil
		e.ccprTxnCache = nil
	})

	return e.closeErr
}

func (e *Engine) fillDefaults() {
	if e.config.insertEntryMaxCount <= 0 {
		e.config.insertEntryMaxCount = InsertEntryThreshold
	}
	if e.config.commitWorkspaceThreshold <= 0 {
		e.config.commitWorkspaceThreshold = CommitWorkspaceThreshold
	}
	if e.config.writeWorkspaceThreshold <= 0 {
		e.config.writeWorkspaceThreshold = WriteWorkspaceThreshold
	}
	if e.config.extraWorkspaceThreshold <= 0 {
		e.config.extraWorkspaceThreshold = ExtraWorkspaceThreshold
	}
	if e.config.cnTransferTxnLifespanThreshold <= 0 {
		e.config.cnTransferTxnLifespanThreshold = CNTransferTxnLifespanThreshold
	}
}

// SetWorkspaceThreshold updates the commit and write workspace thresholds (in MB).
// Non-zero values override the current thresholds, while zero keeps them unchanged.
// Returns the previous thresholds (in MB).
func (e *Engine) SetWorkspaceThreshold(commitThreshold, writeThreshold uint64) (commit, write uint64) {
	commit = e.config.commitWorkspaceThreshold / mpool.MB
	write = e.config.writeWorkspaceThreshold / mpool.MB
	if commitThreshold != 0 {
		e.config.commitWorkspaceThreshold = commitThreshold * mpool.MB
	}
	if writeThreshold != 0 {
		e.config.writeWorkspaceThreshold = writeThreshold * mpool.MB
	}
	return
}

// for UT
func (e *Engine) ForceGC(ctx context.Context, ts types.TS) {
	parts := make(map[[2]uint64]*logtailreplay.Partition)
	e.Lock()
	for ids, part := range e.partitions {
		parts[ids] = part
	}
	e.Unlock()
	collector := logtailreplay.NewTruncateCollector()
	for ids, part := range parts {
		part.Truncate(ctx, ids, ts, collector)
	}
	e.catalog.Load().GC(ts.ToTimestamp())
}

// GCCatalogCache implements engine.CatalogCacheGCer.
func (e *Engine) GCCatalogCache(ctx context.Context, ago time.Duration) error {
	ts := types.BuildTS(time.Now().UTC().UnixNano()-ago.Nanoseconds(), 0)
	e.catalog.Load().GC(ts.ToTimestamp())
	return nil
}

func (e *Engine) AcquireQuota(v int64) (int64, bool) {
	left, ok := e.config.memThrottler.Acquire(v)
	if ok {
		v2.TxnExtraWorkspaceQuotaGauge.Set(float64(left))
	}

	return left, ok
}

func (e *Engine) ReleaseQuota(quota int64) (left uint64) {
	left = uint64(e.config.memThrottler.Release(quota))
	v2.TxnExtraWorkspaceQuotaGauge.Set(float64(left))
	return
}

func (e *Engine) GetService() string {
	return e.service
}

func (e *Engine) Create(ctx context.Context, name string, op client.TxnOperator) error {
	if op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("create database in snapshot txn")
	}
	txn, err := txnIsValid(op)
	if err != nil {
		return err
	}
	txn.beginCatalogMutation()
	defer txn.endCatalogMutation()
	typ := getTyp(ctx)
	sql := getSql(ctx)
	accountId, userId, _, err := getAccessInfo(ctx)
	if err != nil {
		return err
	}
	roleId := getDDLOwnerRoleId(ctx)
	databaseId, err := txn.allocateID(ctx)
	if err != nil {
		return err
	}

	var packer *types.Packer
	put := e.packerPool.Get(&packer)
	defer put.Put()
	bat, err := catalog.GenCreateDatabaseTuple(sql, accountId, userId, roleId,
		name, databaseId, typ, txn.proc.Mp(), packer)
	if err != nil {
		return err
	}
	// WriteBatch copies the rows into the workspace; the batch stays ours.
	defer bat.Clean(txn.proc.Mp())
	// non-io operations do not need to pass context
	note := noteForCreate(uint64(accountId), name)
	if _, err = txn.WriteBatch(INSERT, note, catalog.System_Account, catalog.MO_CATALOG_ID, catalog.MO_DATABASE_ID,
		catalog.MO_CATALOG, catalog.MO_DATABASE, bat, catalog.MoDatabaseSchema, txn.tnStores[0]); err != nil {
		return err
	}

	key := genDatabaseKey(accountId, name)
	txn.databaseOps.addCreateDatabase(key, txn.statementID, &txnDatabase{
		accountId:    accountId,
		op:           op,
		databaseId:   databaseId,
		databaseName: name,
	})
	return nil
}

func (e *Engine) loadDatabaseFromStorage(
	ctx context.Context,
	accountID uint32,
	name string,
	op client.TxnOperator,
) (*cache.DatabaseItem, error) {
	sql := fmt.Sprintf(catalog.MoDatabaseAllQueryFormat, accountID, sqlquote.String(name))
	now := time.Now()
	defer func() {
		if time.Since(now) > time.Second {
			logutil.Info(
				"engine.database.load.from.storage.slow",
				zap.String("sql", sql),
				zap.Duration("cost", time.Since(now)),
			)
		}
	}()
	res, err := execReadSql(ctx, op, sql, true)
	if err != nil {
		return nil, err
	}
	defer res.Close()
	logerror := func() {
		logutil.Error(
			"engine.database.load.from.storage.bad",
			zap.String("sql", sql),
			zap.String("batch", stringifySlice(res.Batches, func(a any) string {
				bat := a.(*batch.Batch)
				return batch.MoBatchToString(bat, 10)
			})),
		)
	}

	if len(res.Batches) != 1 { // not found
		if len(res.Batches) > 1 {
			logerror()
		}
		return nil, nil
	}
	if row := res.Batches[0].RowCount(); row != 1 {
		logerror()
		return nil, moerr.NewInternalErrorf(ctx,
			"catalog-load loadDatabaseFromStorage: unexpected row count %d for %s.%v",
			row, name, accountID)
	}
	bat := res.Batches[0]

	ts := types.TimestampToTS(op.SnapshotTS())
	if err := fillTsVecForSysTableQueryBatch(bat, ts, res.Mp); err != nil {
		return nil, err
	}
	var ret *cache.DatabaseItem
	cache.ParseDatabaseBatchAnd(bat, func(di *cache.DatabaseItem) {
		ret = di
	})
	return ret, nil
}

type creatingAccountKey uint32

// WithAccountCreation scopes an empty committed catalog to the transaction
// that just allocated this account. Its own DDL is still visible via the workspace.
func WithAccountCreation(ctx context.Context, id uint32, txnID []byte) context.Context {
	return context.WithValue(ctx, creatingAccountKey(id), string(txnID))
}

func creatingAccount(ctx context.Context, id uint32, op client.TxnOperator) bool {
	if id == 0 {
		return false
	}
	owner, _ := ctx.Value(creatingAccountKey(id)).(string)
	return owner != "" && owner == string(op.Txn().ID)
}

func (e *Engine) Database(
	ctx context.Context,
	name string,
	op client.TxnOperator,
) (engine.Database, error) {

	txn, err := txnIsValid(op)
	if err != nil {
		return nil, err
	}
	if name == catalog.MO_CATALOG {
		db := &txnDatabase{
			op:           op,
			databaseId:   catalog.MO_CATALOG_ID,
			databaseName: name,
		}
		return db, nil
	}
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}

	// check the database is deleted or not
	key := genDatabaseKey(accountId, name)
	if txn.databaseOps.existAndDeleted(key) {
		// Keep all authoritative "database does not exist" results on the same
		// typed contract.  In particular, DROP DATABASE followed by CREATE
		// DATABASE in the same transaction (used by PITR and snapshot restore)
		// reaches this transaction-local tombstone before consulting the catalog.
		return nil, moerr.GetOkExpectedEOB()
	}

	if v := txn.databaseOps.existAndActive(key); v != nil {
		return v, nil
	}

	item := &cache.DatabaseItem{
		Name:      name,
		AccountId: accountId,
		Ts:        txn.op.SnapshotTS(),
	}

	catalog := e.GetLatestCatalogCache()

	if found, visible := catalog.LookupDatabase(item); !found {
		if !visible || !catalog.CanServe(types.TimestampToTS(op.SnapshotTS())) ||
			!e.pClient.CanServeAccount(accountId, op.SnapshotTS()) {
			if creatingAccount(ctx, accountId, op) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				return nil, moerr.GetOkExpectedEOB()
			}
			logutil.Info(
				"engine.database.load.from.storage",
				zap.String("name", name),
				zap.String("cache-start", catalog.GetStartTS().ToString()),
				zap.String("txn", op.Txn().DebugString()),
			)
			// read batch from storage
			if item, err = e.loadDatabaseFromStorage(ctx, accountId, name, op); err != nil {
				logutil.Error(
					"engine.database.load.from.storage.error",
					zap.String("name", name),
					zap.Uint32("account-id", accountId),
					zap.String("snapshot-ts", types.TimestampToTS(op.SnapshotTS()).ToString()),
					zap.String("txn", op.Txn().DebugString()),
					zap.Error(err),
				)
				return nil, err
			}
			if item == nil {
				logutil.Warn(
					"engine.database.not-found.at.snapshot",
					zap.String("name", name),
					zap.Uint32("account-id", accountId),
					zap.String("snapshot-ts", types.TimestampToTS(op.SnapshotTS()).ToString()),
					zap.String("cache-start", catalog.GetStartTS().ToString()),
					zap.String("txn", op.Txn().DebugString()),
				)
				return nil, moerr.GetOkExpectedEOB()
			}
		} else {
			logutil.Warn(
				"engine.database.not-found.in-cache",
				zap.String("name", name),
				zap.Uint32("account-id", accountId),
				zap.String("snapshot-ts", types.TimestampToTS(op.SnapshotTS()).ToString()),
				zap.String("cache-start", catalog.GetStartTS().ToString()),
				zap.String("txn", op.Txn().DebugString()),
			)
			return nil, moerr.GetOkExpectedEOB()
		}
	}

	return &txnDatabase{
		accountId:         accountId,
		op:                op,
		databaseName:      name,
		databaseId:        item.Id,
		databaseType:      item.Typ,
		databaseCreateSql: item.CreateSql,
	}, nil
}

func (e *Engine) Databases(ctx context.Context, op client.TxnOperator) ([]string, error) {
	aid, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf(catalog.MoDatabasesInEngineQueryFormat, aid)

	res, err := execReadSql(ctx, op, sql, true)
	if err != nil {
		return nil, err
	}

	defer res.Close()

	var dbs []string
	for _, b := range res.Batches {
		for i, v := 0, b.Vecs[0]; i < v.Length(); i++ {
			dbs = append(dbs, v.GetStringAt(i))
		}
	}
	return dbs, nil
}

func (e *Engine) GetNameById(ctx context.Context, op client.TxnOperator, tableId uint64) (dbName string, tblName string, err error) {
	dbName, tblName, _, err = e.GetRelationById(ctx, op, tableId)
	return
}

func loadNameByIdFromStorage(
	ctx context.Context,
	op client.TxnOperator,
	accountId uint32,
	tableId uint64,
) (dbName string, tblName string, err error) {
	sql := fmt.Sprintf(catalog.MoTablesQueryNameById, accountId, tableId)
	tblanmes, dbnames := []string{}, []string{}
	result, err := execReadSql(ctx, op, sql, true)
	if err != nil {
		return "", "", err
	}
	defer result.Close()
	for _, b := range result.Batches {
		for i := 0; i < b.RowCount(); i++ {
			tblanmes = append(tblanmes, b.Vecs[0].GetStringAt(i))
			dbnames = append(dbnames, b.Vecs[1].GetStringAt(i))
		}
	}
	if len(tblanmes) != 1 {
		logutil.Warn(
			"engine.relation.load.from.storage.bad",
			zap.Uint64("table-id", tableId),
			zap.Uint32("account-id", accountId),
			zap.Strings("table-names", tblanmes),
			zap.Strings("db-names", dbnames),
			zap.String("txn", op.Txn().DebugString()),
		)
	} else {
		tblName = tblanmes[0]
		dbName = dbnames[0]
	}
	return
}

func (e *Engine) GetRelationById(ctx context.Context, op client.TxnOperator, tableId uint64) (dbName, tableName string, rel engine.Relation, err error) {
	if catalog.IsSystemTable(tableId) {
		dbName = catalog.MO_CATALOG
		db := &txnDatabase{
			op:           op,
			databaseId:   catalog.MO_CATALOG_ID,
			databaseName: dbName,
		}
		switch tableId {
		case catalog.MO_DATABASE_ID:
			tableName = catalog.MO_DATABASE
		case catalog.MO_TABLES_ID:
			tableName = catalog.MO_TABLES
		case catalog.MO_COLUMNS_ID:
			tableName = catalog.MO_COLUMNS
		}
		rel, err = db.Relation(ctx, tableName, nil)
		return
	}

	accountId, _ := defines.GetAccountId(ctx)
	txn := op.GetWorkspace().(*Transaction)
	dbName, tableName, deleted := txn.tableOps.queryNameByTid(tableId)
	latestCatalogFallback := false
	if tableName == "" && deleted {
		return "", "", nil, moerr.NewNoSuchTablef(ctx, "can not find table by id %d: accountId: %d. Deleted in txn", tableId, accountId)
	}

	// not found in tableOps, try cache
	if tableName == "" {
		cache := e.GetLatestCatalogCache()
		cacheItem, visible := cache.LookupTableByID(accountId, 0 /*db is not specified */, tableId, txn.op.SnapshotTS())
		if cacheItem == nil {
			latest := cache.GetTableById(accountId, 0, tableId)
			if latest != nil && isSessionTemporaryCatalogItem(
				cache, latest, accountId, latest.DatabaseId, latest.DatabaseName,
			) {
				cacheItem = latest
				latestCatalogFallback = true
			}
		}
		if cacheItem != nil {
			tableName = cacheItem.Name
			dbName = cacheItem.DatabaseName
			logutil.Debug(
				"engine.relation.resolve.by-id.cache-hit",
				zap.Uint64("table-id", tableId),
				zap.Uint32("account-id", accountId),
				zap.String("db-name", dbName),
				zap.String("table-name", tableName),
				zap.String("snapshot-ts", types.TimestampToTS(op.SnapshotTS()).ToString()),
				zap.String("txn", op.Txn().DebugString()),
			)
		} else if !visible || !cache.CanServe(types.TimestampToTS(op.SnapshotTS())) ||
			!e.pClient.CanServeAccount(accountId, op.SnapshotTS()) {
			// not found in cache, try storage
			logutil.Info(
				"engine.relation.load.from.storage",
				zap.String("txn", op.Txn().DebugString()),
				zap.Uint64("table-id", tableId),
			)
			if dbName, tableName, err = loadNameByIdFromStorage(
				ctx, op, accountId, tableId,
			); err != nil {
				return "", "", nil, err
			}
			if tableName != "" {
				logutil.Info(
					"engine.relation.resolve.by-id.storage-hit",
					zap.Uint64("table-id", tableId),
					zap.Uint32("account-id", accountId),
					zap.String("db-name", dbName),
					zap.String("table-name", tableName),
					zap.String("snapshot-ts", types.TimestampToTS(op.SnapshotTS()).ToString()),
					zap.String("txn", op.Txn().DebugString()),
				)
			}
		}
	}

	if tableName == "" {
		accountId, _ := defines.GetAccountId(ctx)
		return "", "", nil, moerr.NewNoSuchTablef(
			ctx,
			"can not find table by id %d: accountId: %d",
			tableId, accountId,
		)
	}

	txnDb, err := e.Database(ctx, dbName, op)
	if err != nil {
		logutil.Error(
			"engine.relation.resolve.by-id.database-error",
			zap.Uint64("table-id", tableId),
			zap.Uint32("account-id", accountId),
			zap.String("db-name", dbName),
			zap.String("table-name", tableName),
			zap.String("snapshot-ts", types.TimestampToTS(op.SnapshotTS()).ToString()),
			zap.String("txn", op.Txn().DebugString()),
			zap.Error(err),
		)
		return "", "", nil, err
	}

	txnTable, err := txnDb.Relation(ctx, tableName, nil)
	if err != nil {
		logutil.Error(
			"engine.relation.resolve.by-id.table-error",
			zap.Uint64("table-id", tableId),
			zap.Uint32("account-id", accountId),
			zap.String("db-name", dbName),
			zap.String("table-name", tableName),
			zap.String("snapshot-ts", types.TimestampToTS(op.SnapshotTS()).ToString()),
			zap.String("txn", op.Txn().DebugString()),
			zap.Error(err),
		)
		return "", "", nil, err
	}
	if latestCatalogFallback {
		var resolvedTableID uint64
		if txnTable != nil {
			resolvedTableID = txnTable.GetTableID(ctx)
		}
		if resolvedTableID != tableId {
			return "", "", nil, moerr.NewInternalErrorf(
				ctx,
				"can not find table by id %d: accountId: %d. latest catalog name resolved to table id %d",
				tableId, accountId, resolvedTableID,
			)
		}
	}

	return dbName, tableName, txnTable, nil
}

func (e *Engine) AllocateIDByKey(ctx context.Context, key string) (uint64, error) {
	return e.idGen.AllocateIDByKey(ctx, key)
}

func (e *Engine) Delete(ctx context.Context, name string, op client.TxnOperator) (err error) {
	if op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("delete database in snapshot txn")
	}

	var txn *Transaction
	txn, err = txnIsValid(op)
	if err != nil {
		return err
	}
	txn.beginCatalogMutation()
	defer txn.endCatalogMutation()

	// Get the database to be deleted
	toDelDB, err := e.Database(ctx, name, op)
	if err != nil {
		return err
	}

	// delete all tables of the database
	rels, err := toDelDB.Relations(ctx)
	if err != nil {
		return err
	}
	txnDB := toDelDB.(*txnDatabase)
	rels = filterDeleteDatabaseRelations(txnDB, rels, name, op)
	for _, relName := range rels {
		if err := toDelDB.Delete(ctx, relName); err != nil {
			return err
		}
	}

	// fetch (accountid, databaseid, rowid) to delete the database
	databaseId := txnDB.databaseId
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	res, err := execReadSql(
		ctx, op, fmt.Sprintf(catalog.MoDatabaseRowidQueryFormat, accountId, sqlquote.String(name)), true,
	)
	if err != nil {
		return err
	}
	defer res.Close()
	if len(res.Batches) != 1 || res.Batches[0].Vecs[0].Length() != 1 {
		logutil.Error(
			"engine.delete.relation.bad",
			zap.Uint64("db-id", databaseId),
			zap.Uint32("account-id", accountId),
			zap.String("name", name),
			zap.String("workspace", op.GetWorkspace().PPString()),
			zap.String("bat", stringifySlice(res.Batches, func(a any) string {
				bat := a.(*batch.Batch)
				return batch.MoBatchToString(bat, 10)
			})),
		)
		panic("delete table failed: query failed")
	}
	rowId := vector.GetFixedAtNoTypeCheck[types.Rowid](res.Batches[0].Vecs[0], 0)

	// write the batch to delete the database
	var packer *types.Packer
	put := e.packerPool.Get(&packer)
	defer put.Put()
	bat, err := catalog.GenDropDatabaseTuple(rowId, accountId, databaseId, name, txn.proc.Mp(), packer)
	if err != nil {
		return err
	}
	// WriteBatch copies the rows into the workspace; the batch stays ours.
	defer bat.Clean(txn.proc.Mp())

	bat, err = txn.deleteBatch(bat, catalog.MO_CATALOG_ID, catalog.MO_DATABASE_ID, txn.proc.Mp())
	if err != nil {
		return err
	}
	if bat.RowCount() > 0 {
		note := noteForDrop(uint64(accountId), name)
		if _, err := txn.WriteBatch(DELETE, note, catalog.System_Account, catalog.MO_CATALOG_ID, catalog.MO_DATABASE_ID,
			catalog.MO_CATALOG, catalog.MO_DATABASE, bat, catalog.DropDatabaseTupleAttrs, txn.tnStores[0]); err != nil {
			return err
		}
	}

	// adjust the state of txn cache
	key := genDatabaseKey(accountId, name)
	txn.databaseOps.addDeleteDatabase(key, txn.statementID, databaseId)
	return nil
}

func filterDeleteDatabaseRelations(db *txnDatabase, rels []string, databaseName string, op client.TxnOperator) []string {
	filtered := make([]string, 0, len(rels))
	for _, relName := range rels {
		if isDeleteDatabaseRelationDeletedInTxn(db, db.accountId, relName) {
			logutil.Info(
				"skip table already deleted in txn during database delete",
				zap.String("database", databaseName),
				zap.String("table", relName),
				zap.String("txn", op.Txn().DebugString()),
			)
			continue
		}
		filtered = append(filtered, relName)
	}
	return filtered
}

func isDeleteDatabaseRelationDeletedInTxn(db *txnDatabase, accountId uint32, relName string) bool {
	if db.databaseId == catalog.MO_CATALOG_ID && catalog.IsSystemTableByName(relName) {
		accountId = catalog.System_Account
	}
	key := genTableKey(accountId, relName, db.databaseId, db.databaseName)
	return db.getTxn().tableOps.existAndDeleted(key)
}

func (e *Engine) New(ctx context.Context, op client.TxnOperator) error {
	logutil.DoIfDebugEnabled(func() {
		logutil.Debug(
			"Transaction.New",
			zap.String("txn", op.Txn().DebugString()),
		)
	})
	proc := process.NewTopProcess(
		ctx,
		e.mp,
		e.cli,
		op,
		e.fs,
		e.ls,
		e.qc,
		e.hakeeper,
		e.us,
		nil,
		nil,
	)
	txn := NewTxnWorkSpace(e, proc)
	op.AddWorkspace(txn)
	txn.BindTxnOp(op)

	e.pClient.validLogTailMustApplied(txn.op.SnapshotTS())
	return nil
}

func (e *Engine) Nodes(
	isInternal bool, tenant string, username string, cnLabel map[string]string,
) (engine.Nodes, error) {
	candidates, err := e.DiscoverQueryCandidates(context.Background())
	if err != nil {
		return nil, err
	}
	pool, err := e.ResolveQueryCandidatePool(context.Background(), candidates, engine.QueryCandidatePoolRequest{
		IsInternal: isInternal,
		Tenant:     tenant,
		Username:   username,
		CNLabel:    cnLabel,
	})
	return pool.Nodes, err
}

var _ engine.QueryCandidateDiscoverer = (*Engine)(nil)
var _ engine.QueryCandidatePoolResolver = (*Engine)(nil)

// DiscoverQueryCandidates reads a version-compatible CN inventory without
// applying tenant or label policy.
func (e *Engine) DiscoverQueryCandidates(ctx context.Context) (engine.QueryCandidates, error) {
	start := time.Now()
	defer func() {
		v2.TxnStatementNodesHistogram.Observe(time.Since(start).Seconds())
	}()

	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cluster, err := clusterservice.GetMOClusterWithContext(ctx, e.service)
	if err != nil {
		return nil, err
	}

	var candidates engine.QueryCandidates
	err = clusterservice.GetCNServiceWithoutWorkingStateWithContext(
		ctx,
		cluster,
		clusterservice.NewSelector(),
		func(c metadata.CNService) bool {
			if ctx.Err() != nil {
				return false
			}
			if c.CommitID == version.CommitID {
				candidates = append(candidates, engine.QueryCandidate{
					Service: c,
					Mcpu:    normalizedQueryCandidateCPU(c.CPUTotal),
				})
			}
			return true
		})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return candidates, nil
}

func normalizedQueryCandidateCPU(cpuTotal uint64) int {
	if cpuTotal == 0 {
		return 1
	}
	maxInt := int(^uint(0) >> 1)
	if cpuTotal > uint64(maxInt) {
		// Invalid control-plane input must not turn into enormous execution DOP.
		return 1
	}
	return int(cpuTotal)
}

// ResolveQueryCandidatePool applies the historical disttae tenant/label route
// to one candidate snapshot. It does not rank or choose a worker subset.
func (e *Engine) ResolveQueryCandidatePool(
	ctx context.Context,
	candidates engine.QueryCandidates,
	request engine.QueryCandidatePoolRequest,
) (engine.ResolvedQueryPool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return engine.ResolvedQueryPool{}, err
	}
	if !request.FallbackPolicy.Valid() {
		return engine.ResolvedQueryPool{}, moerr.NewInvalidInput(ctx, "invalid query pool fallback policy")
	}
	if len(request.CNLabel) == 0 {
		if request.FallbackPolicy == engine.QueryPoolFallbackStrict {
			identity := request.RequestedPool
			if identity == "" {
				identity = string(engine.QueryPoolResolutionNoMatch)
			}
			return engine.ResolvedQueryPool{
				RequestedIdentity: request.RequestedPool,
				Identity:          identity,
				Resolution:        engine.QueryPoolResolutionNoMatch,
				FallbackReason:    "strict-missing-label-selector",
			}, nil
		}
		nodes, err := queryCandidateNodes(ctx, candidates)
		return engine.ResolvedQueryPool{
			Nodes:             nodes,
			RequestedIdentity: request.RequestedPool,
			Identity:          "all-compatible",
			Resolution:        engine.QueryPoolResolutionAllCompatible,
		}, err
	}

	labels, err := cloneStringMap(ctx, request.CNLabel)
	if err != nil {
		return engine.ResolvedQueryPool{}, err
	}
	selector := clusterservice.NewSelector().SelectByLabel(labels, clusterservice.EQ_Globbing)
	services, byRoute, err := queryCandidateRoutingInput(ctx, candidates)
	if err != nil {
		return engine.ResolvedQueryPool{}, err
	}
	var nodes engine.Nodes
	appendCandidate := func(service *metadata.CNService) {
		candidate, ok := byRoute[queryCandidateRouteKey{
			serviceID: service.ServiceID,
			address:   service.PipelineServiceAddress,
		}]
		if ok {
			nodes = append(nodes, queryCandidateNode(candidate))
		}
	}
	var routeResolution route.PoolResolution
	if request.IsInternal || strings.ToLower(request.Tenant) == "sys" {
		routeResolution, err = route.ResolveForSuperTenantCandidates(ctx, services, selector, request.Username, nil, appendCandidate)
	} else {
		routeResolution, err = route.ResolveForCommonTenantCandidates(ctx, services, selector, nil, appendCandidate)
	}
	if err != nil {
		return engine.ResolvedQueryPool{}, err
	}
	resolution := toQueryPoolResolution(routeResolution)
	fallback := routeResolution != route.PoolResolutionExactLabels && routeResolution != route.PoolResolutionNoMatch
	if request.FallbackPolicy == engine.QueryPoolFallbackStrict && fallback {
		// Strict mode rejects the compatibility branch, but preserves exact
		// requested-pool members that are currently draining/drained. Eligibility
		// filtering owns that state transition and needs these nodes for an
		// accurate empty-pool reason and dropped-candidate trace.
		var strictNodes engine.Nodes
		if err = appendRuntimeIneligibleQueryCandidates(ctx, candidates, selector, &strictNodes); err != nil {
			return engine.ResolvedQueryPool{}, err
		}
		strictResolution := engine.QueryPoolResolutionNoMatch
		if len(strictNodes) > 0 {
			strictResolution = engine.QueryPoolResolutionExactLabels
		}
		return engine.ResolvedQueryPool{
			Nodes:             strictNodes,
			RequestedIdentity: request.RequestedPool,
			Identity:          request.RequestedPool,
			Resolution:        strictResolution,
			FallbackReason:    "strict-rejected-" + string(routeResolution),
		}, nil
	}
	if err = appendRuntimeIneligibleQueryCandidates(ctx, candidates, selector, &nodes); err != nil {
		return engine.ResolvedQueryPool{}, err
	}
	if resolution == engine.QueryPoolResolutionNoMatch && len(nodes) > 0 {
		resolution = engine.QueryPoolResolutionExactLabels
	}
	identity := request.RequestedPool
	if fallback || identity == "" {
		identity = string(resolution)
	}
	return engine.ResolvedQueryPool{
		Nodes:             nodes,
		RequestedIdentity: request.RequestedPool,
		Identity:          identity,
		Resolution:        resolution,
		Fallback:          fallback,
		FallbackReason:    fallbackReason(fallback, routeResolution),
	}, nil
}

func toQueryPoolResolution(resolution route.PoolResolution) engine.QueryPoolResolution {
	switch resolution {
	case route.PoolResolutionExactLabels:
		return engine.QueryPoolResolutionExactLabels
	case route.PoolResolutionNonAccountLabels:
		return engine.QueryPoolResolutionNonAccountLabels
	case route.PoolResolutionSharedUnlabeled:
		return engine.QueryPoolResolutionSharedUnlabeled
	case route.PoolResolutionPrivilegedAny:
		return engine.QueryPoolResolutionPrivilegedAny
	default:
		return engine.QueryPoolResolutionNoMatch
	}
}

func fallbackReason(fallback bool, resolution route.PoolResolution) string {
	if !fallback {
		return ""
	}
	return string(resolution)
}

func queryCandidateNodes(ctx context.Context, candidates engine.QueryCandidates) (engine.Nodes, error) {
	if len(candidates) == 0 {
		return nil, ctx.Err()
	}
	nodes := make(engine.Nodes, 0, len(candidates))
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if candidate.Service.WorkState == metadata.WorkState_Working ||
			candidate.Service.WorkState == metadata.WorkState_Unknown {
			nodes = append(nodes, queryCandidateNode(candidate))
		}
	}
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if candidate.Service.WorkState == metadata.WorkState_Draining ||
			candidate.Service.WorkState == metadata.WorkState_Drained {
			nodes = append(nodes, queryCandidateNode(candidate))
		}
	}
	return nodes, ctx.Err()
}

func queryCandidateNode(candidate engine.QueryCandidate) engine.Node {
	return engine.Node{
		Mcpu:      candidate.Mcpu,
		Id:        candidate.Service.ServiceID,
		Addr:      candidate.Service.PipelineServiceAddress,
		WorkState: candidate.Service.WorkState,
	}
}

type queryCandidateRouteKey struct {
	serviceID string
	address   string
}

func queryCandidateRoutingInput(
	ctx context.Context,
	candidates engine.QueryCandidates,
) ([]metadata.CNService, map[queryCandidateRouteKey]engine.QueryCandidate, error) {
	services := make([]metadata.CNService, 0, len(candidates))
	byRoute := make(map[queryCandidateRouteKey]engine.QueryCandidate, len(candidates))
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		services = append(services, candidate.Service)
		byRoute[queryCandidateRouteKey{
			serviceID: candidate.Service.ServiceID,
			address:   candidate.Service.PipelineServiceAddress,
		}] = candidate
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return services, byRoute, nil
}

func appendRuntimeIneligibleQueryCandidates(
	ctx context.Context,
	candidates engine.QueryCandidates,
	selector clusterservice.Selector,
	nodes *engine.Nodes,
) error {
	seen := make(map[queryCandidateRouteKey]struct{}, len(*nodes))
	matcher := new(clusterservice.SelectorMatcher)
	for _, node := range *nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		seen[queryCandidateRouteKey{serviceID: node.Id, address: node.Addr}] = struct{}{}
	}
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		service := candidate.Service
		if service.WorkState != metadata.WorkState_Draining && service.WorkState != metadata.WorkState_Drained {
			continue
		}
		if !matcher.MatchCN(selector, service) {
			continue
		}
		key := queryCandidateRouteKey{
			serviceID: service.ServiceID,
			address:   service.PipelineServiceAddress,
		}
		if _, ok := seen[key]; ok {
			continue
		}
		*nodes = append(*nodes, queryCandidateNode(candidate))
		seen[key] = struct{}{}
	}
	return ctx.Err()
}

func cloneStringMap(ctx context.Context, values map[string]string) (map[string]string, error) {
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cloned[key] = value
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return cloned, nil
}

func (e *Engine) Hints() (h engine.Hints) {
	h.CommitOrRollbackTimeout = time.Minute * 5
	return
}

func (e *Engine) BuildBlockReaders(
	ctx context.Context,
	p any,
	ts timestamp.Timestamp,
	expr *plan.Expr,
	def *plan.TableDef,
	relData engine.RelData,
	num int,
	filterHint ...engine.FilterHint) ([]engine.Reader, error) {
	var rds []engine.Reader
	proc := p.(*process.Process)
	if combined, ok := relData.(*CombinedRelData); ok {
		if num <= 0 {
			return nil, moerr.NewInvalidInputNoCtx("partition block reader count must be positive")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if combined.DataCnt() == 0 {
			return ensureReaders(nil, num), nil
		}
		hint := engine.FilterHint{}
		if len(filterHint) > 0 {
			hint = filterHint[0]
		}
		// Decode once. Recursive ordinary builders borrow this root and give
		// each reader its own share; only this frame owns the decoded root.
		hint, filter, owned, err := prepareMembershipFilter(hint, docfilter.AdmissionForService(e.service))
		if err != nil {
			return nil, err
		}
		if owned {
			defer filter.Free()
		}
		if hint.BF != nil && filter == nil {
			return nil, moerr.NewInvalidInputNoCtx("partition block readers require a shareable membership filter")
		}
		// CombinedRelData is a partition-to-range mapping, not a splittable
		// block list. Keep each child's shipped tombstones and the caller's
		// snapshot on the remote reader path, without a local relation reader.
		return buildPartitionBlockReaders(ctx, combined.tables, num, func(data engine.RelData) ([]engine.Reader, error) {
			return e.BuildBlockReaders(ctx, proc, ts, expr, def, data, num, hint)
		})
	}
	blkCnt := relData.DataCnt()
	newNum := num
	if blkCnt < num {
		newNum = blkCnt
		for i := 0; i < num-blkCnt; i++ {
			rds = append(rds, new(readutil.EmptyReader))
		}
	}
	if blkCnt == 0 {
		return rds, nil
	}
	fs, err := fileservice.Get[fileservice.FileService](e.fs, defines.SharedFileServiceName)
	if err != nil {
		return nil, err
	}

	hint := engine.FilterHint{}
	if len(filterHint) > 0 {
		hint = filterHint[0]
	}

	hint, mainFilter, owned, err := prepareMembershipFilter(
		hint,
		docfilter.AdmissionForService(e.service),
	)
	if err != nil {
		return nil, err
	}
	if owned {
		defer mainFilter.Free()
	}

	shards := relData.Split(newNum)
	var sharedFilter readutil.SharedMemPKFilter
	for i := 0; i < newNum; i++ {
		readerHint := hint
		var readerFilter docfilter.MembershipFilter
		if mainFilter != nil {
			readerFilter = mainFilter.Share()
			readerHint.BF = readerFilter
		}
		ds := readutil.NewRemoteDataSource(ctx, fs, ts, shards[i])
		rd, err := readutil.NewReaderWithSharedFilter(
			ctx,
			proc.Mp(),
			e.packerPool,
			e.fs,
			def,
			ts,
			expr,
			ds,
			readerHint,
			&sharedFilter,
		)
		if err != nil {
			// NewReader owns the current source and filter share even when its
			// construction fails.
			closeReaders(rds)
			return nil, err
		}
		rds = append(rds, rd)
	}
	return rds, nil
}

func (e *Engine) GetTNServices() []DNStore {
	cluster := clusterservice.GetMOCluster(e.service)
	return cluster.GetAllTNServices()
}

// GetPrimaryTNShardID returns the shard selected by a transaction workspace.
// A zero result makes durable cleanup ownership fail closed.
func (e *Engine) GetPrimaryTNShardID(workspace client.Workspace) uint64 {
	txn, ok := workspace.(*Transaction)
	if !ok || len(txn.tnStores) == 0 || len(txn.tnStores[0].Shards) == 0 {
		return 0
	}
	return txn.tnStores[0].Shards[0].ShardID
}

func (e *Engine) setPushClientStatus(ready bool) {
	e.Lock()
	defer e.Unlock()

	if ready {
		e.cli.Resume()
	} else {
		e.cli.Pause()
	}

	e.pClient.receivedLogTailTime.ready.Store(ready)
	if e.pClient.subscriber != nil {
		if ready {
			e.pClient.subscriber.setReady()
		} else {
			e.pClient.subscriber.setNotReady()
		}
	}
}

func (e *Engine) cleanMemoryTableWithTable(dbId, tblId uint64) {
	e.Lock()
	// XXX it's probably not a good way to do that.
	// after we set it to empty, actually this part of memory was not immediately released.
	// maybe a very old transaction still using that.
	delete(e.partitions, [2]uint64{dbId, tblId})
	e.Unlock()

	// Remove the tid from globalStats AFTER releasing Engine lock to avoid
	// deadlock: cleanMemoryTableWithTable holds Engine.mu→GlobalStats.mu,
	// while GlobalStats.Get holds GlobalStats.mu→Engine.mu (via GetOrCreateLatestPart).
	e.globalStats.RemoveTid(tblId)
}

func (e *Engine) PushClient() *PushClient {
	return &e.pClient
}

// ActivateTenantCatalog implements engine.TenantCatalogActivator.
func (e *Engine) ActivateTenantCatalog(ctx context.Context, accountID uint32) error {
	return e.pClient.ActivateTenantCatalog(ctx, e, accountID)
}

func (e *Engine) EnsureTenantCatalogHistory(ctx context.Context, id uint32, at timestamp.Timestamp) error {
	c := &e.pClient
	if c.lazyCatalog == nil || !c.lazyCatalog.isEnabled() || id == 0 {
		return nil
	}
	if c.lazyCatalog.idle == nil || !c.lazyCatalog.idle.evict {
		return c.ActivateTenantCatalog(ctx, e, id)
	}
	if c.LatestLogtailAppliedTime().Less(at) {
		if _, err := e.cli.WaitLogTailAppliedAt(ctx, at); err != nil {
			return err
		}
	}
	c.lifecycleMu.Lock()
	owner := c.ctx
	c.lifecycleMu.Unlock()
	if owner == nil || c.closed.Load() {
		return context.Canceled
	}
	if err := owner.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := c.recoverIdleCatalog(ctx, owner, e, id, true)
	return err
}

func (e *Engine) HasFullCatalogSubscription() bool {
	return !e.config.lazyCatalogSubscription
}

func (e *Engine) TracksTenantCatalog() bool {
	return e.config.lazyCatalogSubscription && e.config.idleTTL > 0 && (e.config.idleMode == "observe" || e.config.idleMode == "evict")
}

func (e *Engine) AcquireTenantCatalog(ctx context.Context, id uint32) (func(), error) {
	return e.pClient.acquireTenantCatalog(ctx, e, id)
}

// TryToSubscribeTable implements the LogtailEngine interface.
func (e *Engine) TryToSubscribeTable(ctx context.Context, accId, dbID, tbID uint64, dbName, tblName string) error {
	return e.PushClient().TryToSubscribeTable(ctx, accId, dbID, tbID, dbName, tblName)
}

// UnsubscribeTable implements the LogtailEngine interface.
func (e *Engine) UnsubscribeTable(ctx context.Context, accId, dbID, tbID uint64) error {
	return e.PushClient().UnsubscribeTable(ctx, accId, dbID, tbID)
}

func (e *Engine) Stats(ctx context.Context, key pb.StatsInfoKey, sync bool) *pb.StatsInfo {
	return e.globalStats.Get(ctx, key, sync)
}

func (e *Engine) StatsForRemote(ctx context.Context, key pb.StatsInfoKey) *pb.StatsInfo {
	return e.globalStats.GetForRemote(ctx, key)
}

func (e *Engine) StatsAtTableVersion(
	ctx context.Context,
	key pb.StatsInfoKey,
	sync bool,
	tableDefVersion uint32,
) *pb.StatsInfo {
	return e.globalStats.GetAtTableVersion(ctx, key, sync, tableDefVersion)
}

// RefreshTableStats synchronously replaces the local optimizer statistics for
// key. The cache swap is the publication boundary observed by later plans.
func (e *Engine) RefreshTableStats(ctx context.Context, key pb.StatsInfoKey) (*pb.StatsInfo, error) {
	return e.RefreshTableStatsWithOptions(ctx, key, engine.StatsRefreshOptions{})
}

func (e *Engine) RefreshTableStatsWithOptions(
	ctx context.Context,
	key pb.StatsInfoKey,
	options engine.StatsRefreshOptions,
) (*pb.StatsInfo, error) {
	return refreshTableStats(ctx, key, options, e.globalStats)
}

// PublishAnalyzedStats installs one successfully collected manual generation.
// Collection and publication are separate so failed scans never expose a
// partially populated statistics object.
func (e *Engine) PublishAnalyzedStats(
	ctx context.Context,
	key pb.StatsInfoKey,
	tableDefVersion uint32,
	stats *pb.StatsInfo,
) (*pb.StatsInfo, error) {
	return e.globalStats.publishAnalyzedStats(ctx, key, tableDefVersion, stats)
}

type optimizerStatsStore interface {
	refreshStatsWithMode(
		context.Context,
		pb.StatsInfoKey,
		string,
		engine.StatsRefreshOptions,
	) (*pb.StatsInfo, error)
}

func refreshTableStats(
	ctx context.Context,
	key pb.StatsInfoKey,
	options engine.StatsRefreshOptions,
	store optimizerStatsStore,
) (*pb.StatsInfo, error) {
	return store.refreshStatsWithMode(ctx, key, "auto", options)
}

// GetGlobalStats returns the GlobalStats instance
func (e *Engine) GetGlobalStats() *GlobalStats {
	return e.globalStats
}

// return true if the prefetch is received
// return false if the prefetch is not rejected
func (e *Engine) PrefetchTableMeta(ctx context.Context, key pb.StatsInfoKey) bool {
	return e.globalStats.PrefetchTableMeta(ctx, key)
}

func (e *Engine) GetMessageCenter() any {
	return e.messageCenter
}

func (e *Engine) FS() fileservice.FileService {
	return e.fs
}

func (e *Engine) PackerPool() *fileservice.Pool[*types.Packer] {
	return e.packerPool
}

func (e *Engine) LatestLogtailAppliedTime() timestamp.Timestamp {
	return e.pClient.LatestLogtailAppliedTime()
}

func (e *Engine) LatestLogtailAdmissionTime(_ context.Context) (timestamp.Timestamp, error) {
	return e.pClient.latestLogtailAdmissionTime(), nil
}

func (e *Engine) AcquireLogtailReadBarrier(
	ctx context.Context,
) (timestamp.Timestamp, error) {
	return e.pClient.AcquireLogtailReadBarrier(ctx)
}

// StartGCScheduler starts the engine-owned GC scheduler. The scheduler is
// started at most once and is joined by Close.
func (e *Engine) StartGCScheduler(ctx context.Context) error {
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("engine GC scheduler context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	e.gcMu.Lock()
	defer e.gcMu.Unlock()
	if e.dynamicCtx.closed.Load() {
		return moerr.NewInvalidStateNoCtx("engine is closed")
	}
	if e.gcSchedulerDone != nil {
		return nil
	}
	schedulerCtx, cancel := context.WithCancel(ctx)
	e.gcSchedulerCancel = cancel
	e.gcSchedulerDone = make(chan struct{})
	done := e.gcSchedulerDone
	go func() {
		defer close(done)
		e.runGCScheduler(schedulerCtx)
	}()
	return nil
}

// runGCScheduler runs all GC tasks in a single goroutine with different intervals.
func (e *Engine) runGCScheduler(ctx context.Context) {
	unusedTableTicker := time.NewTicker(unsubscribeProcessTicker)
	partitionStateTicker := time.NewTicker(gcPartitionStateTicker)
	snapshotTicker := time.NewTicker(gcSnapshotTicker)
	unpublishedPendingObjectTicker := time.NewTicker(gcUnpublishedPendingObjectTicker)

	defer unusedTableTicker.Stop()
	defer partitionStateTicker.Stop()
	defer snapshotTicker.Stop()
	defer unpublishedPendingObjectTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			logutil.Info("engine.gc.scheduler.stopped")
			return

		case <-unusedTableTicker.C:
			// GC unused tables in PushClient
			e.pClient.TryGC(ctx)

		case <-partitionStateTicker.C:
			// GC partition states
			e.gcPartitionState(ctx)

		case <-snapshotTicker.C:
			// GC snapshot partitions
			e.snapshotMgr.MaybeStartGC()

		case <-unpublishedPendingObjectTicker.C:
			// The engine-owned retry of the unpublished-pending queue: a
			// backlog stranded by a refused submission or an exhausted
			// drain ladder may not wait for the next orphan — the tick
			// costs one mutex round-trip while the queue is empty and
			// coalesces behind an in-flight drain (issue #25590 round-9).
			e.scheduleUnpublishedPendingDrain()
		}
	}
}

// gcPartitionState runs GC for partition states
func (e *Engine) gcPartitionState(ctx context.Context) {
	if e.pClient.subscriber == nil {
		return
	}
	if !e.pClient.receivedLogTailTime.ready.Load() {
		return
	}
	e.pClient.doGCPartitionState(ctx, e)
}
