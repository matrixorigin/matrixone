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
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/ctl"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// checkCatalogBootstrap preserves the initial catalog read before replay
// confirmation. A read error aborts replay; an empty catalog is checked again
// on reconnect. The replay rows already own their encoded data at this point.
func (e *Engine) checkCatalogBootstrap(ctx context.Context, ts timestamp.Timestamp) (err error) {
	if e.catalogBootstrapChecked {
		return nil
	}
	op, err := e.newCatalogReadTxn(ctx, ts, client.WithSkipPushClientReady())
	if err != nil {
		return err
	}
	defer func() { finishReplayTransaction(ctx, e.Hints().CommitOrRollbackTimeout, op, err) }()
	result, err := execReadSql(ctx, op, catalog.MoUserCreatedTimeQuery, true)
	if err != nil {
		return err
	}
	defer result.Close()
	for _, bat := range result.Batches {
		if bat.RowCount() > 0 {
			e.catalogBootstrapChecked = true
			break
		}
	}
	return nil
}

// initSysTable seeds one partition. Snapshot partitions have no catalog cache.
func (e *Engine) initSysTable(ctx context.Context, tid uint64, part *logtailreplay.Partition, cc *cache.CatalogCache) error {
	var packer *types.Packer
	put := e.packerPool.Get(&packer)
	defer put.Put()
	state, publish := part.MutateState()
	// Replay owns the encoded rows and the cache copies its fields. Release
	// each source batch, including its row ID and timestamp, after both reads.
	insert := func(bat *batch.Batch, attrs []string, primary int) error {
		defer bat.Clean(e.mp)
		data, names, err := fillRandomRowidAndZeroTs(bat, attrs, e.mp)
		if err != nil {
			return err
		}
		state.HandleRowsInsert(ctx, data, names, primary, packer, e.mp)
		if cc != nil {
			switch tid {
			case catalog.MO_DATABASE_ID:
				cc.InsertDatabase(bat)
			case catalog.MO_TABLES_ID:
				cc.InsertTable(bat)
			case catalog.MO_COLUMNS_ID:
				cc.InsertColumns(bat)
			}
		}
		return nil
	}
	if tid == catalog.MO_DATABASE_ID {
		bat, err := catalog.GenCreateDatabaseTuple("", 0, 0, 0, catalog.MO_CATALOG, catalog.MO_CATALOG_ID, "", e.mp, packer)
		if err != nil {
			return err
		}
		if err = insert(bat, catalog.MoDatabaseSchema, catalog.MO_DATABASE_CPKEY_IDX); err != nil {
			return err
		}
	} else {
		defs := catalog.GetDefines(e.service)
		for _, table := range []struct {
			id         uint64
			name       string
			constraint []byte
			columns    []engine.TableDef
		}{
			{catalog.MO_DATABASE_ID, catalog.MO_DATABASE, defs.MoDatabaseConstraint, defs.MoDatabaseTableDefs},
			{catalog.MO_TABLES_ID, catalog.MO_TABLES, defs.MoTableConstraint, defs.MoTablesTableDefs},
			{catalog.MO_COLUMNS_ID, catalog.MO_COLUMNS, defs.MoColumnConstraint, defs.MoColumnsTableDefs},
			{catalog.MO_TABLES_LOGICAL_ID_INDEX_ID, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME, defs.MoTablesLogicalIdIndexConstraint, defs.MoTablesLogicalIdIndexTableDefs},
		} {
			switch tid {
			case catalog.MO_TABLES_ID:
				bat, err := catalog.GenCreateTableTuple(catalog.Table{
					DatabaseId: catalog.MO_CATALOG_ID, DatabaseName: catalog.MO_CATALOG,
					TableId: table.id, TableName: table.name, Constraint: table.constraint, Kind: catalog.SystemOrdinaryRel,
				}, e.mp, packer)
				if err != nil {
					return err
				}
				if err = insert(bat, catalog.MoTablesSchema, catalog.MO_TABLES_CPKEY_IDX); err != nil {
					return err
				}
			case catalog.MO_COLUMNS_ID:
				cols, err := catalog.GenColumnsFromDefs(0, table.name, catalog.MO_CATALOG, table.id, catalog.MO_CATALOG_ID, table.columns)
				if err != nil {
					return err
				}
				bat, err := catalog.GenCreateColumnTuples(cols, e.mp, packer)
				if err != nil {
					return err
				}
				if err = insert(bat, catalog.MoColumnsSchema, catalog.MO_COLUMNS_ATT_CPKEY_IDX); err != nil {
					return err
				}
			}
		}
	}
	publish()
	return nil
}

// init is used to insert some data that will not be synchronized by logtail.
func (e *Engine) init(ctx context.Context) error {
	e.Lock()
	defer e.Unlock()

	newcache := cache.NewCatalogWithSchemaCache(e.config.schemaCache)
	e.partitions = make(map[[2]uint64]*logtailreplay.Partition)

	for _, tid := range []uint64{catalog.MO_DATABASE_ID, catalog.MO_TABLES_ID, catalog.MO_COLUMNS_ID, catalog.MO_TABLES_LOGICAL_ID_INDEX_ID} {
		part := logtailreplay.NewPartition(e.service, nil, 0, catalog.MO_CATALOG_ID, tid, nil)
		e.partitions[[2]uint64{catalog.MO_CATALOG_ID, tid}] = part
		// The index is represented in mo_tables and mo_columns but has no seed rows.
		if tid != catalog.MO_TABLES_LOGICAL_ID_INDEX_ID {
			if err := e.initSysTable(ctx, tid, part, newcache); err != nil {
				newcache.CloseSchemaCache()
				return err
			}
		}
	}

	// Without a client nothing can be loaded, and the cache holds what it is given.
	if e.cli != nil {
		newcache.LoadAccountsOnDemand(catalogLoader{e, newcache}.LoadAccount, catalogLoader{e, newcache})
	}
	e.catalog.Swap(newcache).CloseSchemaCache()
	return nil
}

func (e *Engine) GetLatestCatalogCache() *cache.CatalogCache {
	return e.catalog.Load()
}

func GetSnapshotReadFnWithHandler(
	handleFn func(
		ctx context.Context,
		meta txn.TxnMeta,
		req *cmd_util.SnapshotReadReq,
		resp *cmd_util.SnapshotReadResp,
	) (func(), error),
) func(ctx context.Context, tbl *txnTable, snapshot *types.TS) (resp any, err error) {
	return func(ctx context.Context, tbl *txnTable, snapshot *types.TS) (resp any, err error) {
		req := &cmd_util.SnapshotReadReq{}
		payload := func(tnShardID uint64, parameter string, proc *process.Process) ([]byte, error) {
			ts := snapshot.ToTimestamp()
			req.Snapshot = &ts

			return req.MarshalBinary()
		}
		tableProc := tbl.proc.Load()
		proc := process.NewTopProcess(ctx, tableProc.GetMPool(),
			tableProc.Base.TxnClient, tableProc.GetTxnOperator(),
			tableProc.Base.FileService, tableProc.Base.LockService,
			tableProc.Base.QueryClient, tableProc.Base.Hakeeper,
			tableProc.Base.UdfService, tableProc.Base.Aicm,
			tableProc.Base.TaskService,
		)
		resp = &cmd_util.SnapshotReadResp{}
		payload(0, "", proc)
		handleFn(ctx, txn.TxnMeta{}, req, resp.(*cmd_util.SnapshotReadResp))
		return

	}
}

var RequestSnapshotRead = func(ctx context.Context, tbl *txnTable, snapshot *types.TS) (resp any, err error) {
	whichTN := func(string) ([]uint64, error) { return nil, nil }
	payload := func(tnShardID uint64, parameter string, proc *process.Process) ([]byte, error) {
		req := cmd_util.SnapshotReadReq{}
		ts := snapshot.ToTimestamp()
		req.Snapshot = &ts

		return req.MarshalBinary()
	}

	responseUnmarshaler := func(payload []byte) (any, error) {
		checkpoints := &cmd_util.SnapshotReadResp{}
		if err = checkpoints.UnmarshalBinary(payload); err != nil {
			return nil, err
		}
		return checkpoints, nil
	}
	tableProc := tbl.proc.Load()
	proc := process.NewTopProcess(ctx, tableProc.GetMPool(),
		tableProc.Base.TxnClient, tableProc.GetTxnOperator(),
		tableProc.Base.FileService, tableProc.Base.LockService,
		tableProc.Base.QueryClient, tableProc.Base.Hakeeper,
		tableProc.Base.UdfService, tableProc.Base.Aicm,
		tableProc.Base.TaskService,
	)
	handler := ctl.GetTNHandlerFunc(api.OpCode_OpSnapshotRead, whichTN, payload, responseUnmarshaler)
	result, err := handler(proc, "DN", "", ctl.MoCtlTNCmdSender)
	sleep, sarg, exist := fault.TriggerFault("snapshot_read_timeout")
	if exist {
		time.Sleep(time.Duration(sleep) * time.Second)
		return nil, moerr.NewInternalError(ctx, sarg)
	}
	if moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
		// try the previous RPC method
		return nil, moerr.NewNotSupportedNoCtx("current tn version not supported `snapshot read`")
	}
	if err != nil {
		return nil, err
	}
	if len(result.Data.([]any)) == 0 {
		return &cmd_util.SnapshotReadResp{Succeed: false}, nil
	}
	return result.Data.([]any)[0], nil
}

const (
	snapshotReadRetryInterval = time.Second
	snapshotReadRetryTimeout  = 30 * time.Second
	snapshotReadFileRetries   = 3
)

func snapshotCheckpointsCanServe(
	checkpointEntries []*checkpoint.CheckpointEntry,
	ts types.TS,
) bool {
	if len(checkpointEntries) == 0 {
		return false
	}

	hasAuthoritativeBase, err := validateSnapshotCheckpointChain(checkpointEntries)
	if err != nil {
		return false
	}

	// A fresh snapshot partition can only be rebuilt from an authoritative
	// checkpoint base. In the absence of a global or compacted checkpoint, the
	// incremental chain must start at the empty timestamp. A later incremental
	// may cover ts numerically, but applying it to an empty partition would omit
	// all state from the missing prefix.
	if !hasAuthoritativeBase {
		firstStart := checkpointEntries[0].GetStart()
		if !firstStart.IsEmpty() {
			return false
		}
	}

	// The requested snapshot can contain data that is flushed only by the
	// checkpoint following it, so the returned coverage must reach ts.
	end := checkpointEntries[len(checkpointEntries)-1].GetEnd()
	return !end.LT(&ts)
}

// validateSnapshotCheckpointChain validates the structural contract shared by
// all snapshot-read consumers. A producer may retain one predecessor before a
// global checkpoint. A compacted checkpoint is authoritative when first, but
// ConsumeSnapCkps treats one appearing later as a continuation; that shape is
// reachable while GC has published compacted metadata but has not yet removed
// an older global metadata file.
//
// The returned bool reports whether the chain contains an authoritative global
// or compacted checkpoint for rebuilding a fresh partition. Stale predecessor
// metadata does not change the authority of the checkpoint that follows it.
func validateSnapshotCheckpointChain(
	checkpointEntries []*checkpoint.CheckpointEntry,
) (bool, error) {
	hasAuthoritativeBase := false
	globalIndex := -1
	compactedIndex := -1
	for i, entry := range checkpointEntries {
		if entry == nil {
			return false, moerr.NewInternalErrorNoCtxf(
				"invalid nil checkpoint entry at index %d in snapshot read response", i,
			)
		}

		start := entry.GetStart()
		end := entry.GetEnd()
		if end.LT(&start) {
			return false, moerr.NewInternalErrorNoCtxf(
				"invalid checkpoint range at index %d in snapshot read response: %s-%s",
				i, start.ToString(), end.ToString(),
			)
		}

		switch entry.GetType() {
		case checkpoint.ET_Global:
			if !start.IsEmpty() {
				return false, moerr.NewInternalErrorNoCtxf(
					"invalid global checkpoint start at index %d in snapshot read response: %s",
					i, start.ToString(),
				)
			}
			if globalIndex != -1 {
				return false, moerr.NewInternalErrorNoCtx(
					"multiple global checkpoints in snapshot read response",
				)
			}
			if i > 1 {
				return false, moerr.NewInternalErrorNoCtx(
					"global checkpoint has more than one predecessor in snapshot read response",
				)
			}
			globalIndex = i
			hasAuthoritativeBase = true
		case checkpoint.ET_Compacted:
			if compactedIndex != -1 {
				return false, moerr.NewInternalErrorNoCtx(
					"multiple compacted checkpoints in snapshot read response",
				)
			}
			compactedIndex = i
			hasAuthoritativeBase = true
		case checkpoint.ET_Incremental:
		default:
			return false, moerr.NewInternalErrorNoCtxf(
				"unsupported checkpoint type %d at index %d in snapshot read response",
				entry.GetType(), i,
			)
		}

		if i > 0 {
			previous := checkpointEntries[i-1]
			previousEnd := previous.GetEnd()
			if end.LT(&previousEnd) {
				return false, moerr.NewInternalErrorNoCtxf(
					"out-of-order checkpoint end at index %d in snapshot read response",
					i,
				)
			}

			// Global and non-leading compacted entries are producer-supported
			// replacement/continuation checkpoints, so their start can overlap
			// prior history. Incrementals must remain continuous with the entry
			// immediately before them.
			if entry.GetType() == checkpoint.ET_Compacted {
				next := previousEnd.Next()
				if start.GT(&next) {
					return false, moerr.NewInternalErrorNoCtxf(
						"checkpoint gap before compacted entry at index %d in snapshot read response",
						i,
					)
				}
			}
			if entry.GetType() == checkpoint.ET_Incremental {
				// Snapshot metadata selection uses >= to find a candidate after
				// compacted metadata; that does not make a missing history range
				// consumable. Checkpoint producers create continuations at the
				// prior end or its successor, so keep larger gaps fail-closed.
				if !start.Equal(&previousEnd) {
					next := previousEnd.Next()
					if !start.Equal(&next) {
						return false, moerr.NewInternalErrorNoCtxf(
							"checkpoint gap or overlap at index %d in snapshot read response",
							i,
						)
					}
				} else if previous.GetType() != checkpoint.ET_Global &&
					previous.GetType() != checkpoint.ET_Compacted {
					return false, moerr.NewInternalErrorNoCtxf(
						"overlapping incremental checkpoint at index %d in snapshot read response",
						i,
					)
				}
			}
		}
	}

	return hasAuthoritativeBase, nil
}

func parseSnapshotCheckpointEntries(
	resp *cmd_util.SnapshotReadResp,
) (
	checkpointEntries []*checkpoint.CheckpointEntry,
	minTS types.TS,
	maxTS types.TS,
	err error,
) {
	if resp == nil || !resp.Succeed {
		return nil, types.MaxTs(), types.TS{}, moerr.NewInternalErrorNoCtx(
			"snapshot read response is not ready",
		)
	}

	minTS = types.MaxTs()
	if len(resp.Entries) == 0 {
		return nil, minTS, maxTS, nil
	}

	checkpointEntries = make([]*checkpoint.CheckpointEntry, 0, len(resp.Entries))
	for i, entry := range resp.Entries {
		if entry == nil || entry.Start == nil || entry.End == nil {
			return nil, types.MaxTs(), types.TS{}, moerr.NewInternalErrorNoCtxf(
				"invalid checkpoint entry at index %d in snapshot read response", i,
			)
		}

		start := types.TimestampToTS(*entry.Start)
		end := types.TimestampToTS(*entry.End)
		checkpointEntry := checkpoint.NewCheckpointEntry(
			"", start, end, checkpoint.EntryType(entry.EntryType),
		)
		checkpointEntry.SetLocation(entry.Location1, entry.Location2)
		if entry.Version != 0 {
			checkpointEntry.SetVersion(entry.Version)
		}
		checkpointEntries = append(checkpointEntries, checkpointEntry)
		if start.LT(&minTS) {
			minTS = start
		}
		if end.GT(&maxTS) {
			maxTS = end
		}
	}

	if _, err = validateSnapshotCheckpointChain(checkpointEntries); err != nil {
		return nil, types.MaxTs(), types.TS{}, err
	}
	return checkpointEntries, minTS, maxTS, nil
}

// requestSnapshotReadUntilReady distinguishes a temporarily lagging checkpoint
// from a checkpoint set that cannot cover the requested snapshot. TN reports
// the former as Succeed=false, so retry it with a context-aware wait. A caller
// deadline is the operation's authoritative budget; the fallback timeout only
// protects callers that did not provide one.
// Once TN reports success, getOrCreateSnapPartBy still validates the returned
// checkpoint range before using it.
func requestSnapshotReadUntilReady(
	ctx context.Context,
	tbl *txnTable,
	snapshot *types.TS,
	retryInterval time.Duration,
	fallbackRetryTimeout time.Duration,
) (*cmd_util.SnapshotReadResp, error) {
	retryCtx := ctx
	cancel := func() {}
	if _, hasCallerDeadline := ctx.Deadline(); !hasCallerDeadline {
		retryCtx, cancel = context.WithTimeoutCause(
			ctx,
			fallbackRetryTimeout,
			moerr.NewServiceUnavailableNoCtx("checkpoint not ready for snapshot read"),
		)
	}
	defer cancel()

	var resp *cmd_util.SnapshotReadResp
	err := util.RetryWithInterval(
		retryCtx,
		func() (bool, error) {
			// TxnOperator.Debug requires a deadline. retryCtx preserves the caller's
			// deadline when present and supplies the bounded fallback otherwise.
			response, err := RequestSnapshotRead(retryCtx, tbl, snapshot)
			if err != nil {
				if retryCtx.Err() != nil {
					return true, context.Cause(retryCtx)
				}
				return true, err
			}

			var ok bool
			resp, ok = response.(*cmd_util.SnapshotReadResp)
			if !ok || resp == nil {
				return true, moerr.NewInternalErrorNoCtxf(
					"invalid snapshot read response type %T", response,
				)
			}
			if !resp.Succeed {
				v2.TaskSnapshotReadRetryCounter.Inc()
			}
			return resp.Succeed, nil
		},
		retryInterval,
	)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func requestSnapshotCheckpointEntries(
	ctx context.Context,
	tbl *txnTable,
	snapshot *types.TS,
) (
	checkpointEntries []*checkpoint.CheckpointEntry,
	minTS types.TS,
	maxTS types.TS,
	err error,
) {
	resp, err := requestSnapshotReadUntilReady(
		ctx,
		tbl,
		snapshot,
		snapshotReadRetryInterval,
		snapshotReadRetryTimeout,
	)
	if err != nil {
		return nil, types.MaxTs(), types.TS{}, err
	}
	return parseSnapshotCheckpointEntries(resp)
}

// getOrCreateSnapPartBy is used to get or create a snapshot partition state by the given timestamp.
//
// Disk GC on the TN replaces checkpoints, also while they are read here. The TN then
// already knows the new ones.
func (e *Engine) getOrCreateSnapPartBy(
	ctx context.Context,
	tbl *txnTable,
	ts types.TS) (ps *logtailreplay.PartitionState, err error) {
	for range snapshotReadFileRetries {
		if ps, err = e.tryGetOrCreateSnapPartBy(ctx, tbl, ts); !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			return ps, err
		}
	}
	return nil, err
}

func (e *Engine) tryGetOrCreateSnapPartBy(
	ctx context.Context,
	tbl *txnTable,
	ts types.TS) (*logtailreplay.PartitionState, error) {
	checkpointEntries, _, _, err := requestSnapshotCheckpointEntries(ctx, tbl, &ts)
	if err != nil {
		return nil, err
	}

	if !snapshotCheckpointsCanServe(checkpointEntries, ts) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"No available checkpoints for snapshot read at:%s, table:%s, tid:%v, txn:%s",
			ts.ToString(),
			tbl.tableName,
			tbl.tableId,
			tbl.db.op.Txn().DebugString())
	}
	// Try to find existing snapshot that can serve this timestamp
	if ps := e.snapshotMgr.Find(tbl.db.databaseId, tbl.tableId, ts); ps != nil {
		return ps, nil
	}

	//new snapshot partition and apply checkpoints into it.
	snap := logtailreplay.NewPartition(
		e.service, e.GetLatestCatalogCache(),
		uint64(tbl.accountId), tbl.db.databaseId, tbl.tableId,
		e.getPrefetchOnSubscribed(),
	)
	if tbl.tableId == catalog.MO_TABLES_ID ||
		tbl.tableId == catalog.MO_DATABASE_ID ||
		tbl.tableId == catalog.MO_COLUMNS_ID {
		if err := e.initSysTable(ctx, tbl.tableId, snap, nil); err != nil {
			return nil, err
		}

	}
	ckps := checkpointEntries
	err = snap.ConsumeSnapCkps(ctx, ckps, func(
		checkpoint *checkpoint.CheckpointEntry,
		state *logtailreplay.PartitionState) error {
		locs := make([]string, 0, 2)
		locs = append(locs, checkpoint.GetLocation().String())
		locs = append(locs, strconv.Itoa(int(checkpoint.GetVersion())))
		locations := strings.Join(locs, ";")
		err := logtail.ConsumeCheckpointEntries(
			ctx,
			e.service,
			locations,
			tbl.tableId,
			tbl.tableName,
			tbl.db.databaseId,
			tbl.db.databaseName,
			state.HandleObjectEntry,
			e.mp,
			e.fs)
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		logutil.Error("Snapshot consumeSnapCkps failed", zap.Error(err))
		return nil, err
	}
	if !snap.Snapshot().CanServe(ts) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"snapshot partition cannot serve ts after consuming checkpoints, ts:%s, table:%s",
			ts.ToString(), tbl.tableName)
	}
	// Add the new snapshot with LRU eviction
	ps := e.snapshotMgr.Add(
		tbl.db.databaseId,
		tbl.tableId,
		snap,
		tbl.tableName,
		ts,
	)

	// Log total snapshots
	metrics := e.snapshotMgr.GetMetrics()
	logutil.Info(
		"Snapshot-Added",
		zap.Int64("total-snaps-global", metrics.TotalSnapshots.Load()),
	)

	// Trigger GC check if needed
	e.snapshotMgr.MaybeStartGC()

	return ps, nil
}

func (e *Engine) GetOrCreateLatestPart(
	ctx context.Context,
	accId uint64,
	databaseId,
	tableId uint64,
) *logtailreplay.Partition {
	key := [2]uint64{databaseId, tableId}
	e.RLock()
	partition, ok := e.partitions[key]
	e.RUnlock()
	// A present nil is still an existing entry, as on the creation path.
	if ok {
		return partition
	}
	e.Lock()
	defer e.Unlock()
	// Another caller may have populated the entry after the read lock was released.
	partition, ok = e.partitions[key]
	if !ok { // create a new table
		partition = logtailreplay.NewPartition(
			e.service, e.GetLatestCatalogCache(),
			accId, databaseId, tableId,
			e.getPrefetchOnSubscribed(),
		)
		e.partitions[key] = partition
	}
	return partition
}

// HasPartition is only for tests.
func (e *Engine) HasPartition(databaseID, tableID uint64) bool {
	e.RLock()
	defer e.RUnlock()
	return e.partitions[[2]uint64{databaseID, tableID}] != nil
}

// unsubscribedState returns the state of a table that this CN does not need to
// subscribe to. It does not add a partition: only an unsubscription removes them.
func (e *Engine) unsubscribedState(databaseID, tableID uint64) *logtailreplay.PartitionState {
	e.RLock()
	partition := e.partitions[[2]uint64{databaseID, tableID}]
	e.RUnlock()
	if partition != nil {
		return partition.Snapshot()
	}
	return logtailreplay.NewPartitionState(e.service, false, tableID, false)
}

func (e *Engine) LazyLoadLatestCkp(
	ctx context.Context,
	accId uint64,
	tableID uint64,
	tableName string,
	dbID uint64,
	dbName string) (*logtailreplay.Partition, error) {

	part := e.GetOrCreateLatestPart(ctx, accId, dbID, tableID)
	if err := e.consumeLatestCkp(ctx, part, tableID, tableName, dbID, dbName); err != nil {
		return nil, err
	}
	return part, nil
}

func (e *Engine) consumeLatestCkp(
	ctx context.Context,
	part *logtailreplay.Partition,
	tableID uint64,
	tableName string,
	dbID uint64,
	dbName string,
) error {
	return part.ConsumeCheckpoints(
		ctx,
		func(checkpoint string, state *logtailreplay.PartitionState) error {
			err := logtail.ConsumeCheckpointEntries(
				ctx,
				e.service,
				checkpoint,
				tableID,
				tableName,
				dbID,
				dbName,
				state.HandleObjectEntry,
				e.mp,
				e.fs)
			if err != nil {
				return err
			}
			return nil
		},
	)
}
