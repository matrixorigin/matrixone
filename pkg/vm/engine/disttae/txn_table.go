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
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/shardservice"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

const (
	AllColumns = "*"
)

// docfilter.MembershipFilter (producer view, with Share) must stay assignable to
// engine.MembershipFilter (consumer view) so a reconstructed docfilter share
// can be stored in FilterHint.BF. This compile-time assertion locks that
// relationship from a package that imports both, since docfilter cannot import
// engine.
var _ engine.MembershipFilter = (docfilter.MembershipFilter)(nil)

var traceFilterExprInterval atomic.Uint64
var traceFilterExprInterval2 atomic.Uint64

// pkCheckSemaphore limits concurrent block I/O in PKPersistedBetween to prevent
// mpool explosion when many transactions simultaneously check primary key conflicts.
var pkCheckSemaphore = make(chan struct{}, 16)

const maxChangedObjectsForIO = 64
const maxCandidateBlksForIO = 32

func shouldBailoutOnChangedObjects(cnt int) bool {
	return cnt > maxChangedObjectsForIO
}

func shouldBailoutOnCandidateBlocks(cnt int) bool {
	return cnt > maxCandidateBlksForIO
}

func pkCheckBailoutOnChangedObjects(cnt int) bool {
	if !shouldBailoutOnChangedObjects(cnt) {
		return false
	}
	v2.TxnPKChangeCheckBailoutCounter.Inc()
	return true
}

func pkCheckBailoutOnCandidateBlocks(cnt int) bool {
	if !shouldBailoutOnCandidateBlocks(cnt) {
		return false
	}
	v2.TxnPKChangeCheckBailoutCounter.Inc()
	return true
}

func acquirePKCheckSemaphore(ctx context.Context) error {
	select {
	case pkCheckSemaphore <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releasePKCheckSemaphore() {
	<-pkCheckSemaphore
}

// Keep this diagnostic narrow; PK range checks can be hot under concurrent DML.
func shouldLogPKPersistedChanged(tableID uint64) bool {
	switch tableID {
	case catalog.MO_DATABASE_ID, catalog.MO_TABLES_ID, catalog.MO_COLUMNS_ID:
		return true
	default:
		return false
	}
}

var _ engine.Relation = new(txnTable)

func (tbl *txnTable) NewRelationHandle() engine.Relation {
	canonical := &txnTableDelegate{origin: tbl}
	return canonical.NewRelationHandle()
}

func newTxnTable(
	ctx context.Context,
	db *txnDatabase,
	item cache.TableItem,
) (engine.Relation, error) {
	txn := db.getTxn()
	process := txn.proc
	eng := txn.engine

	tbl := &txnTableDelegate{
		origin: newTxnTableWithItem(
			db,
			item,
			process,
			eng,
		),
	}

	ps := process.GetPartitionService()
	if ps.Enabled() && item.IsIndexTable() {
		_, _, r, err := eng.GetRelationById(
			ctx,
			db.op,
			item.ExtraInfo.ParentTableID,
		)
		if err != nil && !strings.Contains(err.Error(), "can not find table by id") {
			return nil, err
		}
		tbl.parent = r
	}

	tbl.isLocal = tbl.isLocalFunc

	if db.databaseId != catalog.MO_CATALOG_ID {
		if ps.Enabled() && (item.IsPartitionTable() || tbl.IsPartitionIndexTable()) {
			proc := tbl.origin.proc.Load()

			var combined *combinedTxnTable
			if item.IsPartitionTable() {
				metadata, err := ps.GetPartitionMetadata(
					ctx,
					item.Id,
					db.op,
				)
				if err != nil {
					return nil, err
				}
				combined = newCombinedTxnTable(
					tbl.origin,
					getPartitionTableFunc(proc, metadata, db),
					getPruneTablesFunc(proc, metadata, db),
					getPartitionPrunePKFunc(proc, metadata, db),
				)
			} else {
				relations, err := tbl.getPartitionIndexesTables(process)
				if err != nil {
					return nil, err
				}
				combined = newCombinedTxnTable(
					tbl.origin,
					getArrayTableFunc(relations),
					getArrayPruneTablesFunc(relations),
					getArrayPrunePKFunc(relations),
				)
			}

			tbl.combined.tbl = combined
			tbl.combined.is = true
		}

		tbl.shard.service = shardservice.GetService(process.GetService())
		tbl.shard.is = false

		if tbl.shard.service.Config().Enable {
			tableID, policy, is, err := tbl.shard.service.GetShardInfo(item.Id)
			if err != nil {
				return nil, err
			}

			tbl.shard.is = is
			tbl.shard.policy = policy
			tbl.shard.tableID = tableID
		}
	}

	return tbl, nil
}

func (tbl *txnTable) getEngine() engine.Engine {
	return tbl.eng
}

func (tbl *txnTable) getTxn() *Transaction {
	return tbl.db.getTxn()
}

// true if the prefetch is received
// false if the prefetch is rejected
func (tbl *txnTable) PrefetchAllMeta(ctx context.Context) bool {
	// TODO: remove this check
	if !tbl.db.op.IsSnapOp() {
		return tbl.eng.PrefetchTableMeta(
			ctx,
			pb.StatsInfoKey{
				AccId:      tbl.accountId,
				DatabaseID: tbl.db.databaseId,
				TableID:    tbl.tableId,
			},
		)
	}
	return true
}

func (tbl *txnTable) Stats(ctx context.Context, sync bool) (*pb.StatsInfo, error) {
	published, err := tbl.getPublishedStats(ctx, sync)
	if err != nil || tbl.isLogicalView(ctx) || strings.EqualFold(tbl.relKind, catalog.SystemGraphRel) {
		return published, err
	}
	if published != nil && (len(published.ByteRangeMap) > 0 || published.JoinDistribution != nil) && (tbl.db.op.IsSnapOp() || !tbl.getTxn().Readonly()) {
		published = transientTableStats(published, published.TableCnt)
	}
	if tbl.remoteWorkspace {
		if plan2.StatsInfoUsableForCache(published) && tbl.getTxn().Readonly() {
			return published, nil
		}
		return transientTableStats(published, float64(^uint64(0))), nil
	}
	workspaceRows := tbl.workspaceInsertRowEstimate()
	if workspaceRows == 0 && plan2.StatsInfoUsable(published) {
		return published, nil
	}
	if tbl.getTxn().tableOps.existCreatedInTxn(tbl.tableId) {
		if workspaceRows == 0 {
			return published, nil
		}
		return transientTableStats(published, workspaceRows), nil
	}
	if workspaceRows >= float64(^uint64(0)) {
		return transientTableStats(published, workspaceRows), nil
	}

	part, ready, err := tbl.getLatestPartitionState(ctx)
	if err != nil || !ready || part == nil {
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		// Optional statistics must neither replay historical checkpoints nor
		// replace unavailable metadata with a new, misleadingly small estimate.
		return transientTableStats(published, float64(^uint64(0))), nil
	}
	rows, err := partitionRowEstimate(part, types.TimestampToTS(tbl.db.op.SnapshotTS()))
	if err != nil {
		return transientTableStats(published, float64(^uint64(0))), nil
	}
	if plan2.StatsInfoUsable(published) {
		rows = math.Max(rows, published.TableCnt)
	}
	rows = math.Min(rows+workspaceRows, float64(^uint64(0)))
	if rows == 0 {
		return published, nil
	}
	return transientTableStats(published, rows), nil
}

func (tbl *txnTable) isLogicalView(ctx context.Context) bool {
	if !strings.EqualFold(tbl.relKind, "V") {
		return false
	}
	def := tbl.GetTableDef(ctx)
	return mvdefinition.PropertyValue(def, mvdefinition.Property) == "" &&
		mvdefinition.PropertyValue(def, mvdefinition.OwnerProperty) == ""
}

// transientTableStats borrows immutable published maps without modifying their
// generation. An anonymous estimate must be refreshed at statement admission.
func transientTableStats(published *pb.StatsInfo, rows float64) *pb.StatsInfo {
	var stats pb.StatsInfo
	if published != nil {
		stats = *published
		validCounts := published.TableCnt > 0 && !math.IsInf(published.TableCnt, 0) &&
			!math.IsNaN(published.TableCnt) && rows > 0 && !math.IsInf(rows, 0) && !math.IsNaN(rows)
		if len(published.SizeMap) != 0 && (rows > published.TableCnt || !validCounts) {
			// SizeMap contains total bytes, so a changed row denominator must
			// retain the observed average width. Only transient growth copies
			// this map; completed read-only statistics keep their fast owner.
			stats.SizeMap = nil
			if validCounts {
				sizes := make(map[string]uint64, len(published.SizeMap))
				var sum uint64
				for name, total := range published.SizeMap {
					width := float64(total) / published.TableCnt
					scaled := math.Ceil(width * rows)
					if scaled >= float64(math.MaxUint64) || math.IsNaN(scaled) {
						// An unrepresentable total must use the existing incomplete
						// width model, rather than expose a partial/shrunken map.
						sizes = nil
						break
					}
					bytes := uint64(scaled)
					if float64(bytes)/rows < width || bytes > math.MaxUint64-sum {
						sizes = nil
						break
					}
					sum += bytes
					sizes[name] = bytes
				}
				stats.SizeMap = sizes
			}
		}
	}
	stats.ByteRangeMap = nil
	stats.JoinDistribution = nil
	stats.TableName = ""
	stats.TableCnt = rows
	return &stats
}

func partitionRowEstimate(part *logtailreplay.PartitionState, snapshot types.TS) (float64, error) {
	rows := float64(part.ApproxInMemRows())
	if part.ApproxDataObjectsNum() == 0 {
		return rows, nil
	}
	iter, err := part.NewObjectsIter(snapshot, true, false)
	if err != nil {
		return 0, err
	}
	defer iter.Close()
	for iter.Next() {
		obj := iter.Entry()
		objectRows := obj.Rows()
		if (obj.GetAppendable() && obj.DeleteTime.IsEmpty()) || objectRows == 0 {
			// Deleted appendable objects are sealed; their recorded rows bound
			// historical snapshots. Only growing/incomplete objects need the
			// structural uint32 capacity instead of a zero/partial bound.
			objectRows = math.MaxUint32
		}
		rows += float64(objectRows)
	}
	return math.Min(rows, float64(^uint64(0))), nil
}

// workspaceInsertRowEstimate bounds all existing writes using only metadata.
// Execution visibility is still owned by the statement prefix, advanced after
// planning; including the log tail conservatively avoids missing prior writes.
// TryLock also permits internal SQL while a dump owns the workspace mutex;
// unavailable observations fail closed, without waiting.
func (tbl *txnTable) workspaceInsertRowEstimate() float64 {
	txn := tbl.getTxn()
	if txn.Readonly() {
		return 0
	}
	if !txn.TryLock() {
		return float64(^uint64(0))
	}
	defer txn.Unlock()
	var rows float64
	for i := range txn.writes {
		entry := &txn.writes[i]
		if entry.typ != INSERT || entry.databaseId != tbl.db.databaseId || entry.tableId != tbl.tableId || entry.bat == nil || entry.bat.IsEmpty() {
			continue
		}
		if entry.fileName == "" {
			rows += float64(entry.bat.RowCount())
			continue
		}
		idx := slices.Index(entry.attrs, catalog.ObjectMeta_ObjectStats)
		if idx < 0 || idx >= len(entry.bat.Vecs) || entry.bat.Vecs[idx] == nil || entry.bat.Vecs[idx].GetType().Oid != types.T_varchar {
			return float64(^uint64(0))
		}
		vec := entry.bat.Vecs[idx]
		if vec.Length() != entry.bat.RowCount() {
			return float64(^uint64(0))
		}
		for j := 0; j < vec.Length(); j++ {
			data := vec.GetBytesAt(j)
			if vec.IsNull(uint64(j)) || len(data) != objectio.ObjectStatsLen {
				return float64(^uint64(0))
			}
			var stats objectio.ObjectStats
			stats.UnMarshal(data)
			if stats.Rows() == 0 {
				return float64(^uint64(0))
			}
			rows += float64(stats.Rows())
		}
	}
	return math.Min(rows, float64(^uint64(0)))
}

func (tbl *txnTable) getPublishedStats(ctx context.Context, sync bool) (*pb.StatsInfo, error) {
	// Published statistics retain their original committed-data contract.
	if tbl.db.getTxn().tableOps.existCreatedInTxn(tbl.tableId) ||
		catalog.IsCatalogOnlyRelation(tbl.relKind) {
		return nil, nil
	}
	key := pb.StatsInfoKey{
		AccId:      tbl.accountId,
		DatabaseID: tbl.db.databaseId,
		TableID:    tbl.tableId,
		TableName:  tbl.tableName,
		DbName:     tbl.db.databaseName,
	}
	if versioned, ok := tbl.getEngine().(engine.TableVersionedStats); ok {
		return versioned.StatsAtTableVersion(ctx, key, sync, tbl.version), nil
	}
	return tbl.getEngine().Stats(ctx, key, sync), nil
}

func (tbl *txnTable) Rows(ctx context.Context) (uint64, error) {
	var rows uint64
	deletes := make(map[types.Rowid]struct{})

	rows += tbl.getUncommittedRows(deletes)

	v, err := tbl.getCommittedRows(
		ctx,
		deletes,
	)
	if err != nil {
		return 0, err
	}

	return v + rows, nil
}

func replayRowColumnSize(entry *logtailreplay.RowEntry, neededCols map[string]*plan.ColDef) uint64 {
	var size uint64
	for i, name := range entry.Batch.Attrs {
		if _, ok := neededCols[name]; !ok {
			continue
		}
		vec := entry.Batch.Vecs[i]
		if vec.Length() == 0 {
			// Replayed rows keep the physical RowID on RowEntry rather than
			// duplicating it in the retained batch. Size("*") includes it.
			if name == catalog.Row_ID {
				size += types.RowidSize
			}
			continue
		}
		size += uint64(vec.Size() / vec.Length())
	}
	return size
}

func (tbl *txnTable) Size(ctx context.Context, columnName string) (uint64, error) {
	ts := types.TimestampToTS(tbl.db.op.SnapshotTS())
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}

	szInPart := uint64(0)
	neededCols := make(map[string]*plan.ColDef)
	cols := tbl.GetTableDef(ctx).Cols
	found := false

	for i := range cols {
		if columnName == AllColumns || cols[i].Name == columnName {
			neededCols[cols[i].Name] = cols[i]
			found = true
		}
	}

	if !found {
		return 0, moerr.NewInvalidInputf(ctx, "bad input column name %v", columnName)
	}

	deletes := make(map[types.Rowid]struct{})
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		tbl.getTxn().GetSnapshotWriteOffset(),
		func(entry Entry) {
			if entry.typ == INSERT {
				for i, s := range entry.attrs {
					if _, ok := neededCols[s]; ok {
						szInPart += uint64(entry.bat.Vecs[i].Size())
					}
				}
			} else {
				if entry.bat.GetVector(0).GetType().Oid == types.T_Rowid {
					vs := vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.GetVector(0))
					for _, v := range vs {
						deletes[v] = struct{}{}
					}
				}
			}
		})

	iter := part.NewRowsIter(ts, nil, false)
	defer func() { _ = iter.Close() }()
	for iter.Next() {
		entry := iter.Entry()
		if _, ok := deletes[entry.RowID]; ok {
			continue
		}

		szInPart += replayRowColumnSize(entry, neededCols)
	}

	s, _ := tbl.getPublishedStats(ctx, true)
	if s == nil {
		return szInPart, nil
	}
	if columnName == AllColumns {
		var ret uint64
		for _, z := range s.SizeMap {
			ret += z
		}
		return ret + szInPart, nil
	}
	sz, ok := s.SizeMap[columnName]
	if !ok {
		return 0, moerr.NewInvalidInputf(ctx, "bad input column name %v", columnName)
	}
	return sz + szInPart, nil
}

func ForeachVisibleObjects(
	ctx context.Context,
	state *logtailreplay.PartitionState,
	ts types.TS,
	fn func(context.Context, objectio.ObjectEntry) error,
	executor ConcurrentExecutor,
	visitTombstone bool,
) (err error) {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	var executorLifecycle context.Context
	if executor != nil {
		executorLifecycle = executor.LifecycleContext()
		if executorLifecycle != nil {
			if cause := context.Cause(executorLifecycle); cause != nil {
				return cause
			}
		}
	}
	iter, err := state.NewObjectsIter(ts, true, visitTombstone)
	if err != nil {
		return err
	}
	defer iter.Close()

	taskCtx, cancelTasks := context.WithCancelCause(ctx)
	defer cancelTasks(nil)
	if executorLifecycle != nil {
		stopLifecycleWatch := context.AfterFunc(executorLifecycle, func() {
			cause := context.Cause(executorLifecycle)
			if cause == nil {
				cause = context.Canceled
			}
			cancelTasks(cause)
		})
		defer stopLifecycleWatch()
		// Close the check/register race. AfterFunc is only a cancellation
		// delivery mechanism; its callback runs asynchronously and is not the
		// authoritative lifecycle predicate.
		if cause := context.Cause(executorLifecycle); cause != nil {
			cancelTasks(cause)
			return cause
		}
	}
	var (
		wg           sync.WaitGroup
		firstErrOnce sync.Once
		firstErr     error
	)
	completeTask := func(taskErr error) {
		if taskErr != nil {
			firstErrOnce.Do(func() {
				firstErr = taskErr
				// Stop sibling object I/O and prevent further admission. Already
				// admitted work is still joined below before its accumulator dies.
				cancelTasks(taskErr)
			})
		}
		wg.Done()
	}

	for iter.Next() {
		if cause := context.Cause(taskCtx); cause != nil {
			err = cause
			break
		}
		entry := iter.Entry()
		if executor != nil {
			wg.Add(1)
			appendErr := executor.AppendTask(
				taskCtx,
				func() error { return fn(taskCtx, entry) },
				completeTask,
			)
			if appendErr != nil {
				// Ownership was not transferred to the executor.
				completeTask(appendErr)
				err = appendErr
				break
			}
		} else {
			if err = fn(taskCtx, entry); err != nil {
				cancelTasks(err)
				break
			}
		}
	}
	if executor != nil {
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
		// Executor shutdown is a failed traversal even when a running callback
		// ignores taskCtx and happens to return nil. Without this check, the
		// caller can publish a partial accumulator after the executor lifecycle
		// has already canceled the work group.
		if cause := context.Cause(taskCtx); cause != nil {
			return cause
		}
		// The lifecycle callback can be scheduled but not yet run. Read the
		// executor-owned predicate directly before declaring the joined group a
		// success.
		if executorLifecycle != nil {
			if cause := context.Cause(executorLifecycle); cause != nil {
				return cause
			}
		}
	}
	if err != nil {
		return err
	}
	return context.Cause(ctx)
}

func (tbl *txnTable) VisibleObjectCount(ctx context.Context) (int, error) {
	state, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}
	snapshot := types.TimestampToTS(tbl.db.op.SnapshotTS())
	n := 0
	count := func(context.Context, objectio.ObjectEntry) error {
		n++
		return nil
	}
	for _, tombstone := range []bool{false, true} {
		if err := ForeachVisibleObjects(ctx, state, snapshot, count, nil, tombstone); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// not accurate!  only used by stats
func (tbl *txnTable) ApproxObjectsNum(ctx context.Context) int {
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0
	}
	return part.ApproxDataObjectsNum()
}

// MaxAndMinValuesUsePlannerColumns reports whether the published planner is
// also the source of TableColumns, in the order used by MaxAndMinValues.
func (tbl *txnTable) MaxAndMinValuesUsePlannerColumns() bool {
	return tbl.source.Valid()
}

func (tbl *txnTable) MaxAndMinValues(ctx context.Context) ([][2]any, []uint8, error) {
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return nil, nil, err
	}

	var inited bool
	tableDef := tbl.GetTableDef(ctx)
	readSpec := objectio.NewColumnReadSpecFromTableDef(tableDef)
	cols := tableDef.GetCols()
	dataLength := len(cols) - 1

	tableVal := make([][2]any, dataLength)
	tableTypes := make([]uint8, dataLength)
	zms := make([]objectio.ZoneMap, dataLength)

	fs, err := fileservice.Get[fileservice.FileService](
		tbl.getTxn().proc.Base.FileService,
		defines.SharedFileServiceName)
	if err != nil {
		return nil, nil, err
	}
	onObjFn := func(objCtx context.Context, obj objectio.ObjectEntry) error {
		location := obj.Location()
		objMeta, err := objectio.FastLoadObjectMeta(objCtx, &location, false, fs)
		if err != nil {
			return err
		}
		meta := objMeta.MustDataMeta()
		for idx := range zms {
			col, err := objectio.ResolveColumnMeta(readSpec, meta, uint16(cols[idx].Seqnum))
			if err != nil {
				return err
			}
			zm := col.ZoneMap()
			if !inited || (zm.IsInited() && !zms[idx].IsInited()) {
				zms[idx] = zm.Clone()
				tableTypes[idx] = uint8(cols[idx].Typ.Id)
			} else {
				index.MergeZM(zms[idx], zm)
			}
		}
		inited = true

		return nil
	}

	if err = ForeachVisibleObjects(
		ctx,
		part,
		types.TimestampToTS(tbl.db.op.SnapshotTS()),
		onObjFn,
		nil,
		false,
	); err != nil {
		return nil, nil, err
	}

	if !inited {
		return nil, nil, moerr.NewInvalidInputNoCtx("table meta is nil")
	}

	for idx, zm := range zms {
		tableVal[idx] = [2]any{zm.GetMin(), zm.GetMax()}
	}

	return tableVal, tableTypes, nil
}

type metadataScanNullCounts struct{}

// WithMetadataScanNullCounts requests column summaries for wildcard scans.
// Inventory-only queries can use object statistics without loading metadata.
func WithMetadataScanNullCounts(ctx context.Context, need bool) context.Context {
	return context.WithValue(ctx, metadataScanNullCounts{}, need)
}

func needsMetadataScanNullCounts(ctx context.Context, name string, visitTombstone bool) bool {
	return name == AllColumns && !visitTombstone && ctx.Value(metadataScanNullCounts{}) == true
}

func (tbl *txnTable) GetColumMetadataScanInfo(ctx context.Context, name string, visitTombstone bool) ([]*plan.MetadataScanInfo, error) {
	state, err := tbl.getPartitionState(ctx)
	if err != nil {
		return nil, err
	}

	tableDef := tbl.GetTableDef(ctx)
	cols := tableDef.GetCols()
	var readSpec *objectio.ColumnReadSpec
	if !visitTombstone {
		readSpec = objectio.NewColumnReadSpecFromTableDef(tableDef)
	}
	found := false
	n := 0
	for _, c := range cols {
		// TODO: We can keep hidden column but need a better way to know
		// whether it has the colmeta or not
		if !c.Hidden && (c.Name == name || name == AllColumns) {
			n++
			found = true
		}
	}
	if !found {
		return nil, moerr.NewInvalidInputf(ctx, "bad input column name %v", name)
	}

	needCols := make([]*plan.ColDef, 0, n)
	for _, c := range cols {
		if !c.Hidden && (c.Name == name || name == AllColumns) {
			needCols = append(needCols, c)
		}
	}

	fs, err := fileservice.Get[fileservice.FileService](
		tbl.getTxn().proc.Base.FileService,
		defines.SharedFileServiceName)
	if err != nil {
		return nil, err
	}
	readNullCounts := needsMetadataScanNullCounts(ctx, name, visitTombstone)
	infoList := make([]*plan.MetadataScanInfo, 0, state.ApproxDataObjectsNum())
	onObjFn := func(objCtx context.Context, obj objectio.ObjectEntry) error {
		createTs, err := obj.CreateTime.Marshal()
		if err != nil {
			return err
		}
		deleteTs, err := obj.DeleteTime.Marshal()
		if err != nil {
			return err
		}

		location := obj.Location()
		objName := location.Name().String()
		if name == AllColumns && readSpec == nil && obj.StatsValid() {
			// Wildcard sizes and rows describe the whole object. Only NULL
			// counts need the per-column summary, loaded once per object.
			var meta objectio.ObjectDataMeta
			if readNullCounts {
				objMeta, err := objectio.FastLoadObjectMeta(objCtx, &location, false, fs)
				if err != nil {
					return err
				}
				meta = objMeta.MustDataMeta()
			}
			for _, col := range needCols {
				var nullCnt int64
				if meta != nil {
					nullCnt = int64(meta.MustGetColumn(uint16(col.Seqnum)).NullCnt())
				}
				infoList = append(infoList, &plan.MetadataScanInfo{
					ColName:      col.Name,
					IsHidden:     col.Hidden,
					ObjectName:   objName,
					ObjLoc:       location,
					CreateTs:     createTs,
					DeleteTs:     deleteTs,
					RowCnt:       int64(obj.Rows()),
					NullCnt:      nullCnt,
					ZoneMap:      objectio.EmptyZm[:],
					CompressSize: int64(obj.ObjectStats.Size()),
					OriginSize:   int64(obj.ObjectStats.OriginSize()),
					Level:        int32(obj.ObjectStats.GetLevel()),
				})
			}
			return nil
		}

		objMeta, err := objectio.FastLoadObjectMeta(objCtx, &location, false, fs)
		if err != nil {
			return err
		}
		meta := objMeta.MustDataMeta()
		rowCnt := int64(meta.BlockHeader().Rows())

		for _, col := range needCols {
			colMeta, err := objectio.ResolveColumnMeta(readSpec, meta, uint16(col.Seqnum))
			if err != nil {
				return err
			}
			infoList = append(infoList, &plan.MetadataScanInfo{
				ColName:      col.Name,
				IsHidden:     col.Hidden,
				ObjectName:   objName,
				ObjLoc:       location,
				CreateTs:     createTs,
				DeleteTs:     deleteTs,
				RowCnt:       rowCnt,
				NullCnt:      int64(colMeta.NullCnt()),
				CompressSize: int64(colMeta.Location().Length()),
				OriginSize:   int64(colMeta.Location().OriginSize()),
				ZoneMap:      colMeta.ZoneMap(),
				Level:        int32(obj.ObjectStats.GetLevel()),
			})
		}
		return nil
	}

	if err = ForeachVisibleObjects(
		ctx,
		state,
		types.TimestampToTS(tbl.db.op.SnapshotTS()),
		onObjFn,
		nil,
		visitTombstone,
	); err != nil {
		return nil, err
	}

	return infoList, nil
}

func (tbl *txnTable) GetEngineType() engine.EngineType {
	return engine.Disttae
}

func (tbl *txnTable) GetProcess() any {
	return tbl.proc.Load()
}

func (tbl *txnTable) CollectTombstones(
	ctx context.Context,
	txnOffset int,
	policy engine.TombstoneCollectPolicy,
) (engine.Tombstoner, error) {
	return tbl.collectTombstones(ctx, txnOffset, policy, nil)
}

func (tbl *txnTable) collectTombstones(
	ctx context.Context,
	txnOffset int,
	policy engine.TombstoneCollectPolicy,
	blocks []objectio.Blockid,
) (engine.Tombstoner, error) {
	tombstone := readutil.NewEmptyTombstoneData()
	if blocks != nil {
		blocks = slices.Clone(blocks)
		slices.SortFunc(blocks, func(a, b objectio.Blockid) int {
			return a.Compare(&b)
		})
		blocks = slices.CompactFunc(blocks, func(a, b objectio.Blockid) bool {
			return a.EQ(&b)
		})
		tombstone = readutil.NewBlockScopedTombstoneData(blocks)
	}

	//collect uncommitted tombstones

	if policy&engine.Policy_CollectUncommittedTombstones != 0 {

		offset := txnOffset
		if tbl.db.op.IsSnapOp() {
			offset = tbl.getTxn().GetSnapshotWriteOffset()
		}

		tbl.getTxn().ForEachTableWrites(tbl.db.databaseId, tbl.tableId,
			offset, func(entry Entry) {
				if entry.typ == INSERT {
					return
				}
				//entry.typ == DELETE
				if entry.bat.GetVector(0).GetType().Oid == types.T_Rowid {
					/*
						CASE:
						create table t1(a int);
						begin;
						truncate t1; //txnDatabase.Truncate will DELETE mo_tables
						show tables; // t1 must be shown
					*/
					//if entry.IsGeneratedByTruncate() {
					//	return
					//}
					//deletes in txn.Write maybe comes from PartitionState.Rows ,
					// PartitionReader need to skip them.
					vs := vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.GetVector(0))
					tombstone.AppendInMemory(vs...)
				}
			})

		//collect uncommitted in-memory tombstones belongs to blocks persisted by CN writing S3
		appendDeletedRow := func(row types.Rowid) {
			tombstone.AppendInMemory(row)
		}
		if blocks == nil {
			tbl.getTxn().deletedBlocks.getDeletedRowIDs(tbl.tableId, appendDeletedRow)
		} else {
			tbl.getTxn().deletedBlocks.getDeletedRowIDsForBlocks(tbl.tableId, blocks, appendDeletedRow)
		}

		//collect uncommitted persisted tombstones.
		tbl.getTxn().flushedTombstones.forEach(tbl.tableId, func(stats objectio.ObjectStats) {
			tombstone.AppendFiles(stats)
		})
	}

	//collect committed tombstones.

	if policy&engine.Policy_CollectCommittedTombstones != 0 {

		//collect committed in-memory tombstones from partition state.
		state, err := tbl.getPartitionState(ctx)
		if err != nil {
			return nil, err
		}
		collectRows := func(block *types.Blockid) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			ts := tbl.db.op.SnapshotTS()
			iter := state.NewRowsIter(types.TimestampToTS(ts), block, true)
			defer iter.Close()
			for iter.Next() {
				if err := ctx.Err(); err != nil {
					return err
				}
				entry := iter.Entry()
				tombstone.AppendInMemory(entry.RowID)
			}
			return nil
		}
		if blocks == nil {
			if err = collectRows(nil); err != nil {
				return nil, err
			}
		} else {
			for i := range blocks {
				if err = collectRows(&blocks[i]); err != nil {
					return nil, err
				}
			}
		}

		//tombstone.SortInMemory()
		//collect committed persisted tombstones from partition state.
		snapshot := types.TimestampToTS(tbl.db.op.Txn().SnapshotTS)
		err = state.CollectTombstoneObjects(snapshot,
			func(stats *objectio.ObjectStats) {
				tombstone.AppendFiles(*stats)
			})
		if err != nil {
			return nil, err
		}
	}
	tombstone.SortInMemory()
	return tombstone, nil
}

// Ranges returns all unmodified blocks from the table.
// Parameters:
//   - ctx: Context used to control the lifecycle of the request.
//   - exprs: A slice of expressions used to filter data.
//   - txnOffset: Transaction offset used to specify the starting position for reading data.
func (tbl *txnTable) Ranges(ctx context.Context, rangesParam engine.RangesParam) (data engine.RelData, err error) {
	if len(rangesParam.BlockFilters) == 0 && rangesParam.PreAllocBlocks > 128 && !rangesParam.DontSupportRelData {
		//no block filters, no agg optimization, not partition table, then we can return object list instead of block list
		return tbl.getObjList(ctx, rangesParam)
	}
	return tbl.doRanges(ctx, rangesParam)
}

func (tbl *txnTable) StarCount(ctx context.Context) (uint64, error) {
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}

	snapshot := tbl.db.op.SnapshotTS()
	fs, err := fileservice.Get[fileservice.FileService](
		tbl.getTxn().proc.Base.FileService,
		defines.SharedFileServiceName)
	if err != nil {
		return 0, err
	}

	// Fast path: readonly transaction has no uncommitted data
	if tbl.getTxn().ReadOnly() {
		return part.CountRows(ctx, types.TimestampToTS(snapshot), fs, tbl.getTxn().proc.Mp())
	}

	// Determine the range of workspace entries to scan.
	// For snapshot operations, only scan entries before the snapshot offset.
	// For normal operations, scan all entries.
	txnOffset := len(tbl.getTxn().writes)
	if tbl.db.op.IsSnapOp() {
		txnOffset = tbl.getTxn().GetSnapshotWriteOffset()
	}

	// Check if there are uncommitted tombstones in the workspace.
	// This determines whether we can use the fast path (inserts only) or
	// need the slow path (inserts minus tombstones).
	hasUncommittedTombstones := false
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if entry.typ == DELETE && entry.bat != nil && !entry.bat.IsEmpty() {
				hasUncommittedTombstones = true
			}
		})

	// Get committed row count from PartitionState.
	// This already accounts for committed inserts minus committed tombstones.
	committedRows, err := part.CountRows(ctx, types.TimestampToTS(snapshot), fs, tbl.getTxn().proc.Mp())
	if err != nil {
		return 0, err
	}

	// Count uncommitted inserts from workspace (both in-memory and persisted).
	uncommittedInserts := uint64(0)
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if entry.typ != INSERT || entry.bat == nil || entry.bat.IsEmpty() {
				return
			}

			// Persisted inserts have ObjectStats in column 1 (one row per object; batch may have multiple objects).
			// In-memory inserts have raw data rows.
			if len(entry.attrs) >= 2 && entry.attrs[1] == catalog.ObjectMeta_ObjectStats {
				vec := entry.bat.Vecs[1]
				for i := 0; i < vec.Length(); i++ {
					var stats objectio.ObjectStats
					stats.UnMarshal(vec.GetBytesAt(i))
					uncommittedInserts += uint64(stats.Rows())
				}
			} else {
				uncommittedInserts += uint64(entry.bat.RowCount())
			}
		})

	// Fast path: no uncommitted tombstones, just add uncommitted inserts
	if !hasUncommittedTombstones {
		return committedRows + uncommittedInserts, nil
	}

	// Slow path: has uncommitted tombstones.
	// Formula: CommittedRows + UncommittedInserts - UncommittedTombstones
	//
	// Uncommitted tombstones come in two forms:
	// 1. In-memory: rowids stored directly in batch, no visibility check needed
	//    because transfer mechanism updates rowids in-place when compaction happens.
	// 2. Persisted: tombstone objects on S3, need visibility check because
	//    after transfer, both old (pointing to deleted objects) and new
	//    (pointing to new objects) tombstone entries exist in workspace.
	uncommittedDeletes := uint64(0)
	inMemoryDeletes := uint64(0)
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if entry.typ != DELETE || entry.bat == nil || entry.bat.IsEmpty() {
				return
			}

			if entry.fileName == "" {
				// In-memory tombstones: direct count without visibility check.
				// Transfer updates rowids in-place, so all rowids point to visible objects.
				count := uint64(entry.bat.RowCount())
				uncommittedDeletes += count
				inMemoryDeletes += count
			}
			// Persisted tombstones are handled separately below
		})

	// Count persisted uncommitted tombstones with visibility check.
	// These require reading from S3 and checking if target data objects are visible.
	persistedTombstoneCount, err := tbl.countUncommittedPersistedTombstones(
		ctx, part, types.TimestampToTS(snapshot), fs, txnOffset)
	if err != nil {
		return 0, err
	}
	uncommittedDeletes += persistedTombstoneCount

	return committedRows + uncommittedInserts - uncommittedDeletes, nil
}

// countUncommittedPersistedTombstones counts tombstones from persisted tombstone objects
// in the transaction workspace.
//
// Unlike committed tombstones, uncommitted tombstones do not need:
// - Timestamp check: uncommitted data has no commit timestamp, always visible to current txn
// - Deduplication: visibility check automatically filters out old tombstones after transfer
//
// However, they do need visibility check because:
// - After transfer, old tombstone entries (pointing to deleted objects) remain in workspace
// - New tombstone entries (pointing to new objects) are added
// - We must only count tombstones pointing to visible data objects
func (tbl *txnTable) countUncommittedPersistedTombstones(
	ctx context.Context,
	part *logtailreplay.PartitionState,
	snapshot types.TS,
	fs fileservice.FileService,
	txnOffset int,
) (uint64, error) {
	count := uint64(0)
	var firstErr error
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			if firstErr != nil {
				return
			}
			if entry.typ != DELETE || entry.fileName == "" {
				return
			}
			if entry.bat == nil || entry.bat.IsEmpty() {
				return
			}

			// Persisted tombstones have ObjectStats in column 0
			for i := 0; i < entry.bat.Vecs[0].Length(); i++ {
				var stats objectio.ObjectStats
				stats.UnMarshal(entry.bat.Vecs[0].GetBytesAt(i))

				objDeleteCount, err := tbl.countSingleTombstoneObject(ctx, part, snapshot, fs, stats)
				if err != nil {
					firstErr = err
					return
				}
				count += objDeleteCount
			}
		})

	return count, firstErr
}

// countSingleTombstoneObject counts visible tombstones from a single tombstone object.
//
// For each rowid in the tombstone object:
// 1. Check if the target data object is visible at snapshot
// 2. If visible, count the tombstone
//
// No timestamp check is needed because uncommitted tombstones have no commit timestamp.
// No deduplication is needed because visibility check filters out duplicates from transfer.
func (tbl *txnTable) countSingleTombstoneObject(
	ctx context.Context,
	part *logtailreplay.PartitionState,
	snapshot types.TS,
	fs fileservice.FileService,
	stats objectio.ObjectStats,
) (uint64, error) {
	count := uint64(0)

	// Read only rowid column, no need for commit timestamp
	attrs := objectio.GetTombstoneAttrs(objectio.HiddenColumnSelection_None)
	var persistedDeletes batch.Batch
	persistedDeletes.InitVectors(len(attrs))

	var readErr error

	objectio.ForeachBlkInObjStatsList(true, nil,
		func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
			var release func()
			// cnCreated=true because uncommitted tombstones are always CN-created
			if _, release, readErr = ioutil.ReadDeletes(
				ctx, blk.MetaLoc[:], fs, true, &persistedDeletes, nil,
			); readErr != nil {
				return false
			}
			defer release()

			rowIds := vector.MustFixedColNoTypeCheck[types.Rowid](persistedDeletes.Vecs[0])

			// Cache visibility check result for consecutive rowids from same object
			var lastObjId types.Objectid
			var lastVisible bool
			var lastObjIdSet bool

			for j := 0; j < len(rowIds); j++ {
				objId := rowIds[j].BorrowObjectID()

				// Optimization: cache visibility result for same object
				if !lastObjIdSet || !objId.EQ(&lastObjId) {
					lastObjId = *objId
					lastObjIdSet = true
					lastVisible = part.IsDataObjectVisible(objId, snapshot)
				}

				if lastVisible {
					count++
				}
			}

			return true
		}, stats)

	return count, readErr
}

// EstimateCommittedTombstoneCount returns an estimated count of committed tombstone rows.
// This is very lightweight (only reads metadata, no S3 I/O) and can be used to decide
// whether to use StarCount optimization.
func (tbl *txnTable) EstimateCommittedTombstoneCount(ctx context.Context) (int, error) {
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}
	snapshot := tbl.db.op.SnapshotTS()
	return part.EstimateCommittedTombstoneCount(types.TimestampToTS(snapshot)), nil
}

func (tbl *txnTable) getObjList(ctx context.Context, rangesParam engine.RangesParam) (data engine.RelData, err error) {
	needUncommited := rangesParam.Policy&engine.Policy_CollectUncommittedData != 0

	var part *logtailreplay.PartitionState
	if part, err = tbl.getPartitionState(ctx); err != nil {
		return
	}

	objRelData := &readutil.ObjListRelData{
		NeedFirstEmpty: needUncommited,
		Rsp:            rangesParam.Rsp,
		PState:         part,
	}

	if needUncommited {
		objRelData.TotalBlocks = 1 // first empty block
		uncommittedObjects, _ := tbl.collectUnCommittedDataObjs(rangesParam.TxnOffset)
		for i := range uncommittedObjects {
			objRelData.AppendObj(&uncommittedObjects[i])
		}
	}

	// get the table's snapshot
	if !(rangesParam.Policy&engine.Policy_CollectCommittedData != 0) {
		part = nil
	}

	if err = ForeachSnapshotObjects(
		tbl.db.op.SnapshotTS(),
		func(obj objectio.ObjectEntry, isCommitted bool) (err2 error) {
			//if need to shuffle objects
			if shuffle.ShouldSkipObject(rangesParam.Rsp, &obj.ObjectStats) {
				return
			}
			objRelData.AppendObj(&obj.ObjectStats)
			return
		},
		part, nil, nil...); err != nil {
		return nil, err
	}

	if rangesParam.MarkKeyRuns {
		if whole := tbl.objectsWithKeyRuns(part, int(objRelData.TotalBlocks), rangesParam.KeyRunProof); len(whole) > 0 {
			for i := range objRelData.Objlist {
				if _, ok := whole[*objRelData.Objlist[i].ObjectName().ObjectId()]; ok {
					objRelData.Objlist[i][objectio.ObjectStatsLen-1] |= objectio.ObjectFlag_KeyRuns
				}
			}
		}
	}

	data = objRelData
	return
}

func (tbl *txnTable) doRanges(ctx context.Context, rangesParam engine.RangesParam) (data engine.RelData, err error) {
	start := time.Now()

	var part *logtailreplay.PartitionState
	var uncommittedObjects []objectio.ObjectStats
	blocks := objectio.PreAllocBlockInfoSlice(rangesParam.PreAllocBlocks)
	if rangesParam.Policy&engine.Policy_CollectCommittedInmemData != 0 ||
		rangesParam.Policy&engine.Policy_CollectUncommittedInmemData != 0 {
		blocks.AppendBlockInfo(&objectio.EmptyBlockInfo)
	}

	defer func() {
		cost := time.Since(start)

		var (
			step, slowStep uint64
		)

		rangesLen := blocks.Len()
		if rangesLen < 5 {
			step = uint64(1)
		} else if rangesLen < 10 {
			step = uint64(5)
		} else if rangesLen < 30 {
			step = uint64(10)
		} else {
			slowStep = uint64(1)
		}
		tbl.enableLogFilterExpr.Store(false)
		if traceFilterExprInterval.Add(step) >= 10000000 {
			traceFilterExprInterval.Store(0)
			tbl.enableLogFilterExpr.Store(true)
		}
		if traceFilterExprInterval2.Add(slowStep) >= 500 {
			traceFilterExprInterval2.Store(0)
			tbl.enableLogFilterExpr.Store(true)
		}

		if rangesLen >= 100 {
			tbl.enableLogFilterExpr.Store(true)
		}

		if ok, _ := objectio.RangesLogInjected(tbl.db.databaseName, tbl.tableDef.Name); ok ||
			err != nil ||
			tbl.enableLogFilterExpr.Load() ||
			cost > 5*time.Second {
			logutil.Info(
				"txn.table.ranges.log",
				zap.String("name", tbl.tableDef.Name),
				zap.String("exprs", util.FormatExprs(
					rangesParam.BlockFilters, util.FormatOption{
						ExpandVec: false,
						MaxDepth:  5,
					},
				)),
				zap.Uint64("tbl-id", tbl.tableId),
				zap.String("txn", tbl.db.op.Txn().DebugString()),
				zap.Int("blocks", blocks.Len()),
				zap.String("ps", fmt.Sprintf("%p", part)),
				zap.Duration("cost", cost),
				zap.Error(err),
			)
		}

		v2.TxnTableRangeDurationHistogram.Observe(cost.Seconds())
		if err != nil {
			logutil.Errorf("txn: %s, error: %v", tbl.db.op.Txn().DebugString(), err)
		}
	}()

	if rangesParam.Policy&engine.Policy_CollectUncommittedPersistedData != 0 {
		uncommittedObjects, _ = tbl.collectUnCommittedDataObjs(rangesParam.TxnOffset)
	}

	// get the table's snapshot
	if rangesParam.Policy&engine.Policy_CollectCommittedPersistedData != 0 {
		if part, err = tbl.getPartitionState(ctx); err != nil {
			return
		}
	}

	if err = tbl.rangesOnePart(
		ctx,
		part,
		tbl.GetTableDef(ctx),
		rangesParam,
		&blocks,
		tbl.proc.Load(),
		uncommittedObjects,
	); err != nil {
		return
	}

	if part == nil {
		if part, err = tbl.getPartitionState(ctx); err != nil {
			return
		}
	}

	if rangesParam.MarkKeyRuns {
		if whole := tbl.objectsWithKeyRuns(part, blocks.Len(), rangesParam.KeyRunProof); len(whole) > 0 {
			for i := range blocks.Len() {
				if blk := blocks.Get(i); !blk.IsMemBlk() {
					if _, ok := whole[*blk.BlockID.Object()]; ok {
						blk.ObjectFlags |= objectio.ObjectFlag_KeyRuns
					}
				}
			}
		}
	}

	blklist := readutil.NewBlockListRelationData(
		0,
		readutil.WithPartitionState(part))
	blklist.SetBlockList(blocks)
	data = blklist

	return
}

// txn can read :
//  1. snapshot data:
//      1>. committed block data resides in S3.
//      2>. partition state data resides in memory. read by partitionReader.

//      deletes(rowids) for committed block exist in the following four places:
//      1. in delta location formed by TN writing S3. read by blockReader.
//      2. in CN's partition state, read by partitionReader.
//  	3. in txn's workspace(txn.writes) being deleted by txn, read by partitionReader.
//  	4. in delta location being deleted through CN writing S3, read by blockMergeReader.

//  2. data in txn's workspace:
//     1>.Raw batch data resides in txn.writes,read by partitionReader.
//     2>.CN blocks resides in S3, read by blockReader.

var slowPathCounter atomic.Int64

// rangesOnePart collect blocks which are visible to this txn,
// include committed blocks and uncommitted blocks by CN writing S3.
// notice that only clean blocks can be distributed into remote CNs.
func (tbl *txnTable) rangesOnePart(
	ctx context.Context,
	state *logtailreplay.PartitionState, // snapshot state of this transaction
	tableDef *plan.TableDef,
	rangesParam engine.RangesParam,
	outBlocks *objectio.BlockInfoSlice, // output marshaled block list after filtering
	proc *process.Process,
	uncommittedObjects []objectio.ObjectStats,
) (err error) {
	var done bool

	if done, err = readutil.TryFastFilterBlocksWithZone(
		ctx,
		tbl.db.op.SnapshotTS(),
		tableDef,
		rangesParam,
		state,
		nil,
		uncommittedObjects,
		outBlocks,
		tbl.PrefetchAllMeta,
		tbl.getTxn().engine.fs,
		proc.GetSessionInfo().TimeZone,
	); err != nil {
		return err
	} else if done {
		return nil
	}

	if slowPathCounter.Add(1) >= 1000 {
		slowPathCounter.Store(0)
		logutil.Info(
			"SLOW-RANGES:",
			zap.String("table", tbl.tableDef.Name),
			zap.String("exprs", util.FormatExprs(
				rangesParam.BlockFilters,
				util.FormatOption{
					ExpandVec:       true,
					ExpandVecMaxLen: 2,
					MaxDepth:        5,
				},
			)),
		)
	}

	// Fold is a materialized statement value, not a reason to discard every
	// predicate. Only standalone unavailable values have no metadata proof.
	// Use a private slice so the caller's reusable filter list stays intact.
	filters := make([]*plan.Expr, 0, len(rangesParam.BlockFilters))
	for _, expr := range rangesParam.BlockFilters {
		if folded, ok := expr.Expr.(*plan.Expr_Fold); ok && (folded.Fold == nil || folded.Fold.Data == nil) {
			continue
		}
		filters = append(filters, expr)
	}
	rangesParam.BlockFilters = filters

	var (
		objMeta    objectio.ObjectMeta
		zms        []objectio.ZoneMap
		vecs       []*vector.Vector
		skipObj    bool
		auxIdCnt   int32
		loadObjCnt uint32
		s3BlkCnt   uint32
	)

	defer func() {
		for i := range vecs {
			if vecs[i] != nil {
				vecs[i].Free(proc.Mp())
			}
		}
	}()

	// check if expr is monotonic, if not, we can skip evaluating expr for each block
	for _, expr := range rangesParam.BlockFilters {
		auxIdCnt += plan2.AssignAuxIdForExpr(expr, auxIdCnt)
	}

	columnMap := make(map[int]int)
	if auxIdCnt > 0 {
		zms = make([]objectio.ZoneMap, auxIdCnt)
		vecs = make([]*vector.Vector, auxIdCnt)
		plan2.GetColumnMapByExprs(rangesParam.BlockFilters, tableDef, columnMap)
	}

	errCtx := errutil.ContextWithNoReport(ctx, true)
	readSpec := objectio.NewColumnReadSpecFromTableDef(tableDef)
	matches := func(meta objectio.BlockHeaderMeta) (bool, error) {
		var source objectio.ColumnMetaFetcher = meta
		var fetcher *objectio.EvolvedColumnMetaFetcher
		if readSpec != nil {
			fetcher = readSpec.WrapColumnMetaFetcher(meta)
			source = fetcher
		}
		for _, expr := range rangesParam.BlockFilters {
			ok := colexec.EvaluateFilterByZoneMap(errCtx, proc, expr, source, columnMap, zms, vecs)
			if fetcher != nil && fetcher.Err() != nil {
				return false, fetcher.Err()
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	}

	if err = ForeachSnapshotObjects(
		tbl.db.op.SnapshotTS(),
		func(obj objectio.ObjectEntry, isCommitted bool) (err2 error) {
			// Only the local workspace enumerates uncommitted objects; remote CNs cannot take ownership.
			if isCommitted && shuffle.ShouldSkipObject(rangesParam.Rsp, &obj.ObjectStats) {
				return
			}
			var meta objectio.ObjectDataMeta
			skipObj = false

			s3BlkCnt += obj.BlkCnt()
			if auxIdCnt > 0 {
				location := obj.ObjectLocation()
				loadObjCnt++
				if objMeta, err2 = objectio.FastLoadObjectMeta(
					errCtx, &location, false, tbl.getTxn().engine.fs,
				); err2 != nil {
					return
				}

				meta = objMeta.MustDataMeta()

				// here we only eval expr on the object meta if it has more than one blocks
				if meta.BlockCount() > 2 {
					var ok bool
					ok, err2 = matches(meta)
					skipObj = !ok
				}
			}
			if skipObj {
				return
			}

			if obj.Rows() == 0 && meta.IsEmpty() {
				loadObjCnt++
				location := obj.ObjectLocation()
				if objMeta, err2 = objectio.FastLoadObjectMeta(
					errCtx, &location, false, tbl.getTxn().engine.fs,
				); err2 != nil {
					return
				}
				meta = objMeta.MustDataMeta()
			}

			objectio.ForeachBlkInObjStatsList(true, meta, func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
				skipBlk := false

				if auxIdCnt > 0 {
					var ok bool
					if ok, err2 = matches(blkMeta); err2 != nil {
						return false
					}
					skipBlk = !ok

					// if the block is not needed, skip it
					if skipBlk {
						return true
					}
				}

				blk.SetFlagByObjStats(&obj.ObjectStats)

				outBlocks.AppendBlockInfo(&blk)

				return true

			},
				obj.ObjectStats,
			)
			return
		},
		state,
		nil,
		uncommittedObjects...,
	); err != nil {
		return
	}

	bhit, btotal := outBlocks.Len()-1, int(s3BlkCnt)
	if btotal > 0 {
		v2.TxnRangesSlowPathLoadObjCntHistogram.Observe(float64(loadObjCnt))
		v2.TxnRangesSlowPathSelectedBlockCntHistogram.Observe(float64(bhit))
		v2.TxnRangesSlowPathBlockSelectivityHistogram.Observe(float64(bhit) / float64(btotal))
	}
	return
}

// Parameters:
//   - txnOffset: Transaction writes offset used to specify the starting position for reading data.
//   - typ: Transaction write entry type to collect object stats from.
func (tbl *txnTable) collectUnCommittedObjStats(
	txnOffset int,
	typ int,
) ([]objectio.ObjectStats, map[objectio.ObjectNameShort]struct{}) {
	var unCommittedObjects []objectio.ObjectStats
	unCommittedObjNames := make(map[objectio.ObjectNameShort]struct{})

	if tbl.db.op.IsSnapOp() {
		txnOffset = tbl.getTxn().GetSnapshotWriteOffset()
	}
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		txnOffset,
		func(entry Entry) {
			stats := objectio.ObjectStats{}
			if entry.typ != typ ||
				entry.bat == nil ||
				entry.bat.IsEmpty() {
				return
			}

			// Data and tombstone write batches do not have to place object stats
			// at the same column offset.
			statsIdx := slices.Index(entry.attrs, catalog.ObjectMeta_ObjectStats)
			if statsIdx == -1 {
				return
			}

			for i := 0; i < entry.bat.Vecs[statsIdx].Length(); i++ {
				stats.UnMarshal(entry.bat.Vecs[statsIdx].GetBytesAt(i))
				unCommittedObjects = append(unCommittedObjects, stats)
				unCommittedObjNames[*stats.ObjectShortName()] = struct{}{}
			}
		})

	return unCommittedObjects, unCommittedObjNames
}

func (tbl *txnTable) collectUnCommittedDataObjs(txnOffset int) ([]objectio.ObjectStats, map[objectio.ObjectNameShort]struct{}) {
	return tbl.collectUnCommittedObjStats(txnOffset, INSERT)
}

func (tbl *txnTable) collectUnCommittedTombstoneObjs(txnOffset int) ([]objectio.ObjectStats, map[objectio.ObjectNameShort]struct{}) {
	return tbl.collectUnCommittedObjStats(txnOffset, DELETE)
}

// the return defs has no rowid column
// internalDefs reconstructs a private internal view without changing source state.
func (tbl *txnTable) internalDefs() ([]engine.TableDef, error) {
	if !tbl.source.Valid() {
		return tbl.defs, nil
	}
	item := &cache.TableItem{Comment: tbl.comment, ViewDef: tbl.viewdef, Partitioned: tbl.partitioned, Partition: tbl.partition, Kind: tbl.relKind, CreateSql: tbl.createSql, ExtraInfo: tbl.extraInfo}
	return tbl.source.EngineDefs(item)
}

// ValidatedCatalogKind returns the kind used by TableDefs when the published
// schema has already validated the constraint stream.
func (tbl *txnTable) ValidatedCatalogKind() (string, bool) {
	return tbl.relKind, tbl.source.Valid()
}

func (tbl *txnTable) TableDefs(ctx context.Context) ([]engine.TableDef, error) {
	//return tbl.defs, nil
	// I don't understand why the logic now is not to get all the tableDef. Don't understand.
	// copy from tae's logic
	defs := make([]engine.TableDef, 0, len(tbl.defs))
	defs = append(defs, &engine.VersionDef{Version: tbl.version})
	if tbl.comment != "" {
		commentDef := new(engine.CommentDef)
		commentDef.Comment = tbl.comment
		defs = append(defs, commentDef)
	}
	if tbl.partitioned > 0 || tbl.partition != "" {
		partitionDef := new(engine.PartitionDef)
		partitionDef.Partitioned = tbl.partitioned
		partitionDef.Partition = tbl.partition
		defs = append(defs, partitionDef)
	}

	if tbl.viewdef != "" {
		viewDef := new(engine.ViewDef)
		viewDef.View = tbl.viewdef
		defs = append(defs, viewDef)
	}
	wire := tbl.constraint
	if tbl.source.Valid() {
		wire = tbl.source.ConstraintBytes()
	}
	if len(wire) > 0 {
		c := &engine.ConstraintDef{}
		err := c.UnmarshalBinary(wire)
		if err != nil {
			return nil, err
		}
		defs = append(defs, c)
	}
	if tbl.source.Valid() {
		for _, attr := range tbl.source.Columns(false) {
			if !objectio.IsPhysicalAddr(attr.Name) {
				defs = append(defs, &engine.AttributeDef{Attr: *attr})
			}
		}
	} else {
		for _, def := range tbl.defs {
			if attr, ok := def.(*engine.AttributeDef); ok {
				if !objectio.IsPhysicalAddr(attr.Attr.Name) {
					copyAttr := *attr
					copyAttr.Attr = cloneTableAttribute(attr.Attr)
					defs = append(defs, &copyAttr)
				}
			}
		}
	}
	pro := new(engine.PropertiesDef)
	pro.Properties = append(pro.Properties, engine.Property{
		Key:   catalog.SystemRelAttr_Kind,
		Value: string(tbl.relKind),
	})
	if tbl.createSql != "" {
		pro.Properties = append(pro.Properties, engine.Property{
			Key:   catalog.SystemRelAttr_CreateSQL,
			Value: tbl.createSql,
		})
	}
	defs = append(defs, pro)
	return defs, nil
}

// cloneTableAttribute isolates mutable expression trees from catalog definitions.
func cloneTableAttribute(attr engine.Attribute) engine.Attribute {
	if attr.Default != nil {
		attr.Default = proto.Clone(attr.Default).(*plan.Default)
	}
	if attr.OnUpdate != nil {
		attr.OnUpdate = proto.Clone(attr.OnUpdate).(*plan.OnUpdate)
	}
	if attr.GeneratedCol != nil {
		attr.GeneratedCol = proto.Clone(attr.GeneratedCol).(*plan.GeneratedCol)
	}
	return attr
}

func (tbl *txnTable) refreshTableDef(ctx context.Context) {
	tbl.tableDef = nil
	tbl.GetTableDef(ctx)
}

func (tbl *txnTable) GetTableDef(ctx context.Context) *plan.TableDef {
	if tbl.tableDef == nil {
		var clusterByDef *plan.ClusterByDef
		var cols []*plan.ColDef
		var defs []*plan.TableDef_DefType
		var properties []*plan.Property
		var TableType string
		var Createsql string
		var viewSql *plan.ViewDef
		var foreignKeys []*plan.ForeignKeyDef
		var primarykey *plan.PrimaryKeyDef
		var indexes []*plan.IndexDef
		var refChildTbls []uint64
		var hasRowId bool
		var partition *plan.Partition

		i := int32(0)
		name2index := make(map[string]int32)
		for _, def := range tbl.defs {
			if attr, ok := def.(*engine.AttributeDef); ok {
				privateAttr := cloneTableAttribute(attr.Attr)
				name := strings.ToLower(attr.Attr.Name)
				name2index[name] = i
				cols = append(cols, &plan.ColDef{
					ColId:        attr.Attr.ID,
					Name:         name,
					OriginName:   attr.Attr.Name,
					Typ:          attr.Attr.PlanType(tbl.tableName),
					Primary:      attr.Attr.Primary,
					Default:      privateAttr.Default,
					OnUpdate:     privateAttr.OnUpdate,
					Comment:      attr.Attr.Comment,
					GeneratedCol: privateAttr.GeneratedCol,
					ClusterBy:    attr.Attr.ClusterBy,
					Hidden:       attr.Attr.IsHidden,
					Seqnum:       uint32(attr.Attr.Seqnum),
				})
				if attr.Attr.ClusterBy {
					clusterByDef = &plan.ClusterByDef{
						Name: name,
					}
				}
				if objectio.IsPhysicalAddr(attr.Attr.Name) {
					hasRowId = true
				}
				i++
			}
		}

		if tbl.comment != "" {
			properties = append(properties, &plan.Property{
				Key:   catalog.SystemRelAttr_Comment,
				Value: tbl.comment,
			})
		}

		if tbl.partitioned > 0 {
			partition = &plan.Partition{}
			err := partition.Unmarshal(([]byte)(tbl.partition))
			if err != nil {
				//panic(fmt.Sprintf("cannot unmarshal partition metadata information: %s", err))
				return nil
			}
		}

		if tbl.viewdef != "" {
			viewSql = &plan.ViewDef{
				View: tbl.viewdef,
			}
		}

		if len(tbl.constraint) > 0 {
			c := &engine.ConstraintDef{}
			err := c.UnmarshalBinary(tbl.constraint)
			if err != nil {
				//panic(fmt.Sprintf("cannot unmarshal table constraint information: %s", err))
				return nil
			}
			for _, ct := range c.Cts {
				switch k := ct.(type) {
				case *engine.IndexDef:
					indexes = k.Indexes
				case *engine.ForeignKeyDef:
					foreignKeys = k.Fkeys
				case *engine.RefChildTableDef:
					refChildTbls = k.Tables
				case *engine.PrimaryKeyDef:
					primarykey = k.Pkey
				case *engine.StreamConfigsDef:
					properties = catalog.AppendStreamConfigProperties(properties, k.Configs)
				}
			}
		}

		properties = append(properties, &plan.Property{
			Key:   catalog.SystemRelAttr_Kind,
			Value: tbl.relKind,
		})
		TableType = tbl.relKind

		if tbl.createSql != "" {
			properties = append(properties, &plan.Property{
				Key:   catalog.SystemRelAttr_CreateSQL,
				Value: tbl.createSql,
			})
			Createsql = tbl.createSql
		}

		physicalColumns := len(cols)
		if hasRowId {
			physicalColumns--
		}
		if extra := tbl.extraInfo; extra != nil &&
			(features.IsSchemaEvolved(extra.FeatureFlag) || extra.NextColSeqnum > uint32(physicalColumns)) {
			properties = append(properties, &plan.Property{
				Key:   catalog.PropSchemaExtra,
				Value: string(api.MustMarshalTblExtra(&api.SchemaExtra{NextColSeqnum: extra.NextColSeqnum})),
			})
		}

		if len(properties) > 0 {
			defs = append(defs, &plan.TableDef_DefType{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: properties,
					},
				},
			})
		}

		if primarykey != nil && primarykey.PkeyColName == catalog.CPrimaryKeyColName {
			primarykey.CompPkeyCol = plan2.GetColDefFromTable(cols, catalog.CPrimaryKeyColName)
		}
		if clusterByDef != nil && util.JudgeIsCompositeClusterByColumn(clusterByDef.Name) {
			clusterByDef.CompCbkeyCol = plan2.GetColDefFromTable(cols, clusterByDef.Name)
		}
		if !hasRowId {
			rowIdCol := plan2.MakeRowIdColDef()
			cols = append(cols, rowIdCol)
			name2index[catalog.Row_ID] = int32(len(cols) - 1)
		}

		// IsTemporary is session state, not a projection of the durable marker.
		// The compiler sets it only after resolving a session's temporary alias.
		tbl.tableDef = &plan.TableDef{
			TblId:         tbl.tableId,
			Name:          tbl.tableName,
			DbName:        tbl.db.databaseName,
			Cols:          cols,
			Name2ColIndex: name2index,
			Defs:          defs,
			TableType:     TableType,
			Createsql:     Createsql,
			Pkey:          primarykey,
			ViewSql:       viewSql,
			Fkeys:         foreignKeys,
			RefChildTbls:  refChildTbls,
			ClusterBy:     clusterByDef,
			Indexes:       indexes,
			Version:       tbl.version,
			DbId:          tbl.GetDBID(ctx),
			Partition:     partition,
			LogicalId:     tbl.logicalId,
		}
		if tbl.extraInfo != nil {
			tbl.tableDef.FeatureFlag = tbl.extraInfo.FeatureFlag
			tbl.tableDef.AutoIncrOffset = tbl.extraInfo.AutoIncrOffset
			tbl.tableDef.AutoIncrEpoch = tbl.extraInfo.AutoIncrEpoch
			tbl.tableDef.AutoIdCache = tbl.extraInfo.AutoIdCache
			tbl.tableDef.Checks = tbl.extraInfo.Checks
			tbl.tableDef.DefaultCharset = tbl.extraInfo.DefaultCharset
			tbl.tableDef.EnumUnsupportedDefault = plan.CloneEnumUnsupportedDefault(tbl.extraInfo.EnumUnsupportedDefault)
			tbl.tableDef.CollationVersion = tbl.extraInfo.CollationVersion
			tbl.tableDef.KeyFormat = tbl.extraInfo.KeyFormat
		}
	}
	mvdefinition.PlannerKind(tbl.tableDef)
	return tbl.tableDef
}

func (tbl *txnTable) CopyTableDef(ctx context.Context) *plan.TableDef {
	tbl.GetTableDef(ctx)
	return plan2.DeepCopyTableDef(tbl.tableDef, true)
}

func (tbl *txnTable) UpdateConstraint(ctx context.Context, c *engine.ConstraintDef) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("cannot update table constraint in snapshot operation")
	}
	ct, err := c.MarshalBinary()
	if err != nil {
		return err
	}
	if updated, err := tbl.updateCreatingConstraint(ctx, c, ct); updated || err != nil {
		return err
	}
	req := api.NewUpdateConstraintReq(tbl.db.databaseId, tbl.tableId, string(ct))
	return tbl.AlterTable(ctx, c, []*api.AlterTableReq{req})
}

// A CREATE and its initial FK updates belong to one statement. Before that
// statement ends, its private mo_tables INSERT can carry the final constraint
// without deleting and regenerating every column and logical-ID index row.
// Earlier-statement creates keep the ALTER path and its rollback history.
func (tbl *txnTable) updateCreatingConstraint(ctx context.Context, constraint *engine.ConstraintDef, encoded []byte) (bool, error) {
	if tbl.source.Valid() || tbl.fake || tbl.remoteWorkspace || catalog.IsSystemTable(tbl.tableId) {
		return false, nil
	}
	previous := new(engine.ConstraintDef)
	if err := previous.UnmarshalBinary(tbl.constraint); err != nil {
		return false, err
	}
	withoutReferences := func(def *engine.ConstraintDef) ([]byte, error) {
		stable := new(engine.ConstraintDef)
		for _, entry := range def.Cts {
			switch entry.(type) {
			case *engine.ForeignKeyDef, *engine.RefChildTableDef:
			default:
				stable.Cts = append(stable.Cts, entry)
			}
		}
		return stable.MarshalBinary()
	}
	oldStable, err := withoutReferences(previous)
	if err != nil {
		return false, err
	}
	newStable, err := withoutReferences(constraint)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(oldStable, newStable) {
		return false, nil
	}
	txn := tbl.getTxn()
	txn.beginCatalogMutation()
	defer txn.endCatalogMutation()
	txn.Lock()
	defer txn.Unlock()
	key := genTableKey(tbl.accountId, tbl.tableName, tbl.db.databaseId, tbl.db.databaseName)
	txn.tableOps.RLock()
	ops := txn.tableOps.names[key]
	current := len(ops) != 0 && ops[len(ops)-1].kind == INSERT &&
		ops[len(ops)-1].statementId == txn.statementID &&
		ops[len(ops)-1].payload == tbl
	created, exists := txn.tableOps.creatdInTxn[tbl.tableId]
	txn.tableOps.RUnlock()
	if !current || !exists || created != txn.statementID {
		return false, nil
	}
	start := 0
	if txn.statementID > 0 {
		start = txn.offsets[txn.statementID-1]
	}
	for i := len(txn.writes) - 1; i >= start; i-- {
		entry := &txn.writes[i]
		if entry.typ != INSERT || entry.databaseId != catalog.MO_CATALOG_ID ||
			entry.tableId != catalog.MO_TABLES_ID || entry.bat == nil || entry.fileName != "" {
			continue
		}
		bat := entry.bat
		ids := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[catalog.MO_TABLES_REL_ID_IDX+1])
		for row, id := range ids {
			if id != tbl.tableId {
				continue
			}
			// A pending deletion means this catalog generation is already
			// being replaced. Its owning mutation must retain the normal path.
			if len(txn.batchSelectList[bat]) != 0 {
				return false, nil
			}
			slot := catalog.MO_TABLES_CONSTRAINT_IDX + 1
			value, err := bat.Vecs[slot].CloneToFlatCompact(txn.workspaceMP())
			if err != nil {
				return true, err
			}
			if err = vector.SetBytesAt(value, row, encoded, txn.workspaceMP()); err != nil {
				value.Free(txn.workspaceMP())
				return true, err
			}
			// The primary key and row layout are unchanged. Preserve their
			// probe index while replacing only the owned constraint vector.
			txn.unaccountWorkspaceEntryLocked(entry)
			bat.Vecs[slot].Free(txn.workspaceMP())
			bat.Vecs[slot] = value
			txn.accountWorkspaceEntryLocked(entry)
			defs := make([]engine.TableDef, 0, len(tbl.defs)+1)
			for _, def := range tbl.defs {
				if _, isConstraint := def.(*engine.ConstraintDef); !isConstraint {
					defs = append(defs, def)
				}
			}
			defs = append(defs, constraint)
			tbl.defs = defs
			tbl.constraint = encoded
			tbl.refreshTableDef(ctx)
			return true, nil
		}
	}
	return false, nil
}

func (tbl *txnTable) isCreatedInTxn(_ context.Context) (bool, error) {
	// test or mo_table_stats
	if tbl.fake {
		return false, nil
	}

	if tbl.remoteWorkspace {
		return tbl.createdInTxn, nil
	}

	if tbl.db.op.IsSnapOp() || catalog.IsSystemTable(tbl.tableId) {
		// if the operation is snapshot read, isCreatedInTxn can not be called by AlterTable
		// So if the snapshot read want to subcribe logtail tail, let it go ahead.
		return false, nil
	}

	return tbl.db.getTxn().tableOps.existCreatedInTxn(tbl.tableId), nil

}

func (tbl *txnTable) CreatedInCurrentTxn(ctx context.Context) (bool, error) {
	return tbl.isCreatedInTxn(ctx)
}

func validateAutoIncrEpochAdvance(current uint32, resets uint64) error {
	if uint64(current)+resets > math.MaxUint32 {
		return moerr.NewInternalErrorNoCtx("AUTO_INCREMENT epoch exhausted")
	}
	return nil
}

func validateReplaceDefVersion(current uint32, replaceDef *api.AlterTableReplaceDef) error {
	if replaceDef != nil && replaceDef.GetCheckVersion() && replaceDef.GetExpectedVersion() != current {
		return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
	}
	return nil
}

func (tbl *txnTable) AlterTable(ctx context.Context, c *engine.ConstraintDef, reqs []*api.AlterTableReq) error {
	return tbl.alterTable(ctx, c, reqs, tbl.owner)
}

// RenameAsReplacement publishes a private replica using the original relation from the DDL transaction.
func (tbl *txnTable) RenameAsReplacement(ctx context.Context, source engine.Relation) error {
	original := unwrapTxnTable(source)
	if original == nil {
		return moerr.NewInternalErrorf(ctx, "ALTER COPY requires a disttae source relation, got %T", source)
	}
	if original.accountId != tbl.accountId || original.db.databaseId != tbl.db.databaseId || original.getTxn() != tbl.getTxn() {
		return moerr.NewInternalError(ctx, "ALTER COPY source and replacement must belong to the same database and transaction")
	}
	req := api.NewRenameTableReq(tbl.db.databaseId, tbl.tableId, tbl.tableName, original.tableName)
	return tbl.alterTable(ctx, nil, []*api.AlterTableReq{req}, original.owner)
}

func (tbl *txnTable) alterTable(ctx context.Context, c *engine.ConstraintDef, reqs []*api.AlterTableReq, owner uint32) error {
	tbl.getTxn().beginCatalogMutation()
	defer tbl.getTxn().endCatalogMutation()
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("cannot alter table in snapshot operation")
	}
	var autoIncrResetCount uint64
	var replaceDefReq *api.AlterTableReq
	var add *api.AlterTableAddColumn
	for _, req := range reqs {
		switch req.GetKind() {
		case api.AlterKind_UpdateAutoIncrement:
			autoIncrResetCount++
		case api.AlterKind_ReplaceDef:
			replaceDefReq = req
			if err := validateReplaceDefVersion(tbl.version, req.GetReplaceDef()); err != nil {
				return err
			}
		case api.AlterKind_AddColumn:
			if add != nil || req.GetAddColumn().GetColumn() == nil {
				return moerr.NewInvalidInput(ctx, "invalid ADD COLUMN request")
			}
			add = req.GetAddColumn()
		}
	}
	if add != nil {
		replacement := replaceDefReq.GetReplaceDef()
		cols := replacement.GetDef().GetCols()
		pos := int(add.GetInsertPosition())
		if !replacement.GetCheckVersion() || pos < 0 || pos >= len(cols) || !proto.Equal(add.Column, cols[pos]) {
			return moerr.NewInvalidInput(ctx, "ADD COLUMN requires a matching guarded replacement definition")
		}
		seq := add.Column.Seqnum
		if seq >= objectio.SEQNUM_UPPER {
			return moerr.NewErrTooManyFields(ctx)
		}
		if seq == 0 || seq != tbl.extraInfo.NextColSeqnum {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}
	if err := validateAutoIncrEpochAdvance(tbl.extraInfo.AutoIncrEpoch, autoIncrResetCount); err != nil {
		return err
	}
	// Prepare the complete transaction-owned state before any DDL mutation.
	oldSource := tbl.source
	oldPlanner := tbl.tableDef
	if oldSource.Valid() {
		defs, err := tbl.internalDefs()
		if err != nil {
			return err
		}
		tbl.defs = defs
		tbl.constraint = oldSource.ConstraintBytes()
		tbl.source = cache.SchemaSource{}
	}
	var err error
	var checkCstr []byte
	oldTableName := tbl.tableName
	oldOwner := tbl.owner
	oldCreateSQL := tbl.createSql
	olddefs := tbl.defs
	oldVersion := tbl.version
	oldSeqnums, oldTyps := tbl.seqnums, tbl.typs
	oldFeatureFlag, oldNextSeq := tbl.extraInfo.FeatureFlag, tbl.extraInfo.NextColSeqnum
	oldPart := tbl.partitioned
	oldPartInfo := tbl.partition
	oldComment := tbl.comment
	oldConstraint := tbl.constraint
	oldAutoIncrOffset := tbl.extraInfo.AutoIncrOffset
	oldAutoIncrEpoch := tbl.extraInfo.AutoIncrEpoch
	oldChecks := api.CloneExtra(&api.SchemaExtra{Checks: tbl.extraInfo.Checks}).Checks
	oldDefaultCharset := tbl.extraInfo.DefaultCharset
	oldEnumUnsupportedDefault := plan.CloneEnumUnsupportedDefault(tbl.extraInfo.EnumUnsupportedDefault)
	oldCollationVersion := tbl.extraInfo.CollationVersion
	// The fact that the tableDef brought by alter requests can appended to the tail of original defs presupposes:
	// 1. late arriving tableDef will overwrite the existing tableDef
	// 2. any TableDef about columns, like AttritebuteDef, PrimaryKeyDef, or CluterbyDef do not change, ensuring genColumnsFromDefs works well
	appendDef := make([]engine.TableDef, 0)

	txn := tbl.getTxn()
	restore := func() {
		tbl.owner = oldOwner
		for _, req := range reqs {
			switch req.GetKind() {
			case api.AlterKind_AddPartition:
				tbl.partitioned = oldPart
				tbl.partition = oldPartInfo
			case api.AlterKind_UpdateComment:
				tbl.comment = oldComment
			case api.AlterKind_RenameTable:
				tbl.tableName = oldTableName
				tbl.createSql = oldCreateSQL
				tbl.extraInfo.Checks = oldChecks
			case api.AlterKind_ReplaceDef:
				tbl.extraInfo.Checks = oldChecks
				tbl.extraInfo.DefaultCharset = oldDefaultCharset
				tbl.extraInfo.EnumUnsupportedDefault = oldEnumUnsupportedDefault
				tbl.extraInfo.CollationVersion = oldCollationVersion
			case api.AlterKind_RenameColumn:
				// RenameColumn takes effect in form of ReplaceDef
				tbl.extraInfo.Checks = oldChecks
			case api.AlterKind_UpdateAutoIncrement:
				tbl.extraInfo.AutoIncrOffset = oldAutoIncrOffset
				tbl.extraInfo.AutoIncrEpoch = oldAutoIncrEpoch
			}
		}
		tbl.createSql = oldCreateSQL
		tbl.seqnums, tbl.typs = oldSeqnums, oldTyps
		tbl.extraInfo.FeatureFlag, tbl.extraInfo.NextColSeqnum = oldFeatureFlag, oldNextSeq
		tbl.source = oldSource
		if oldSource.Valid() {
			tbl.defs = nil
			tbl.constraint = nil
			tbl.version = oldVersion
			tbl.tableDef = oldPlanner
			return
		}
		tbl.defs = olddefs
		tbl.constraint = oldConstraint
		tbl.version = oldVersion
		tbl.tableDef = nil
		tbl.GetTableDef(ctx)
	}
	txn.Lock()
	txn.restoreTxnTableFunc = append(txn.restoreTxnTableFunc, restore)
	txn.Unlock()

	// update tbl properties and reconstruct supplement TableDef
	var hasReplaceDef bool
	for _, req := range reqs {
		switch req.GetKind() {
		case api.AlterKind_AddPartition:
			// TODO: reimplement partition
		case api.AlterKind_UpdateComment:
			tbl.comment = req.GetUpdateComment().Comment
			appendDef = append(appendDef, &engine.CommentDef{Comment: tbl.comment})
		case api.AlterKind_UpdateConstraint:
			// do not modify, leave it to marshaling `c`
			checkCstr = req.GetUpdateCstr().Constraints
			if c == nil {
				panic("mismatch cstr AlterTable")
			}
			appendDef = append(appendDef, c)
		case api.AlterKind_RenameTable:
			rename := req.GetRenameTable()
			if slices.ContainsFunc(tbl.extraInfo.Checks, func(c *plan.CheckDef) bool { return c != nil }) {
				// The original CREATE can prove a released anonymous CHECK only
				// while it still names this table. Persist that proof with the rename.
				source := &plan.TableDef{
					Name: tbl.tableName, DbName: tbl.db.databaseName,
					Createsql: tbl.createSql, Checks: tbl.extraInfo.Checks,
				}
				source = plan2.RecoverGeneratedCheckOrdinals(ctx, source)
				tbl.extraInfo.Checks = plan2.RenameTableCheckConstraintNames(ctx, source, rename.OldName, rename.NewName)
				rename.Checks = api.CloneExtra(&api.SchemaExtra{Checks: tbl.extraInfo.Checks}).Checks
			} else if tbl.relKind == "" || tbl.relKind == catalog.SystemOrdinaryRel {
				createSQL, err := plan2.RenameLegacyCheckConstraintNames(ctx, tbl.createSql, rename.OldName, rename.NewName)
				if err != nil {
					return err
				}
				if createSQL != tbl.createSql {
					tbl.createSql = createSQL
					// createWithID consumes properties, while GetTableDef reads
					// createSql. Publish the same fallback identity through both.
					appendDef = append(appendDef, &engine.PropertiesDef{Properties: []engine.Property{{
						Key: catalog.SystemRelAttr_CreateSQL, Value: createSQL,
					}}})
				}
			}
			tbl.tableName = rename.NewName
		case api.AlterKind_AddColumn:
			tbl.extraInfo.FeatureFlag |= features.SchemaEvolved
			tbl.extraInfo.NextColSeqnum = add.Column.Seqnum + 1
			tbl.seqnums, tbl.typs = nil, nil
		case api.AlterKind_ReplaceDef:
			hasReplaceDef = true
			// ReplaceDef precedes composed rename actions. Publish its CHECKs
			// here so later requests retain their final names and expressions.
			tbl.extraInfo.Checks = api.CloneExtra(&api.SchemaExtra{Checks: req.GetReplaceDef().GetDef().GetChecks()}).Checks
		case api.AlterKind_RenameColumn:
			hasReplaceDef = true
			re := req.GetRenameCol()
			if re.Checks != nil {
				tbl.extraInfo.Checks = api.CloneExtra(&api.SchemaExtra{Checks: re.Checks}).Checks
			}
		case api.AlterKind_UpdateAutoIncrement:
			tbl.extraInfo.AutoIncrOffset = req.GetUpdateAutoIncrement().GetOffset()
			tbl.extraInfo.AutoIncrEpoch++
			req.GetUpdateAutoIncrement().Epoch = tbl.extraInfo.AutoIncrEpoch
		default:
			panic("not supported")
		}
	}

	if c != nil {
		if tbl.constraint, err = c.MarshalBinary(); err != nil {
			return err
		}
	}

	if len(checkCstr) > 0 && !bytes.Equal(tbl.constraint, checkCstr) {
		panic("not equal cstr")
	}

	var baseDefs []engine.TableDef
	// update TableDef
	if hasReplaceDef {
		// When ReplaceDef exists, replace the entire table definition
		replaceDef := replaceDefReq.GetReplaceDef()
		var replacementExtra *api.SchemaExtra
		baseDefs, replacementExtra, err = engine.PlanDefsToExeDefs(replaceDef.Def)
		if err != nil {
			return err
		}
		// Catalog regeneration uses extraInfo independently of the property
		// factory in baseDefs. CHECKs already follow the ordered requests above;
		// publishing the replacement again would discard composed renames.
		tbl.extraInfo.DefaultCharset = replacementExtra.DefaultCharset
		tbl.extraInfo.EnumUnsupportedDefault = plan.CloneEnumUnsupportedDefault(replacementExtra.EnumUnsupportedDefault)
		tbl.extraInfo.CollationVersion = replacementExtra.CollationVersion
		if add != nil {
			tbl.createSql = replaceDef.Def.Createsql
		}
		baseDefs = append(baseDefs, engine.PlanColsToExeCols(replaceDef.Def.Cols)...)
	} else {
		baseDefs = append([]engine.TableDef{}, tbl.defs...)
	}

	// 0. check if the table is created in txn.
	// For a table created in txn, alter means to recreate table and put relating dml/alter batch behind the new create batch.
	// For a normal table, alter means sending Alter request to TN, no creating command, and no dropping command.
	createdInTxn, err := tbl.isCreatedInTxn(ctx)
	if err != nil {
		return err
	}
	if !createdInTxn {
		tbl.version += 1
		appendDef = append(appendDef, &engine.VersionDef{Version: tbl.version})
		// For normal Alter, send Alter request to TN
		reqPayload := make([][]byte, 0, len(reqs))
		for _, req := range reqs {
			if req.GetKind() == api.AlterKind_ReplaceDef {
				// ReplaceDef works only in CN, do not send it to TN
				continue
			}
			payload, err := req.Marshal()
			if err != nil {
				return err
			}
			reqPayload = append(reqPayload, payload)
		}
		bat, err := catalog.GenTableAlterTuple(reqPayload, txn.proc.Mp())
		if err != nil {
			return err
		}
		// WriteBatch copies the rows into the workspace; the batch stays ours.
		_, err = txn.WriteBatch(ALTER, "", tbl.accountId, tbl.db.databaseId, tbl.tableId,
			tbl.db.databaseName, tbl.tableName, bat, catalog.TableAlterTupleAttrs, txn.tnStores[0])
		bat.Clean(txn.proc.Mp())
		if err != nil {
			return err
		}
	}

	//------------------------------------------------------------------------------------------------------------------
	// 1. delete old table metadata
	if err := tbl.db.deleteTable(ctx, oldTableName, true, !createdInTxn); err != nil {
		return err
	}

	// update table defs after deleting old table metadata
	tbl.defs = append(baseDefs, appendDef...)
	tbl.refreshTableDef(ctx)

	//------------------------------------------------------------------------------------------------------------------
	// 2. insert new table metadata
	ownership := tableCatalogOwnership{creator: defines.GetUserId(ctx), owner: owner}
	if replaceDefReq != nil && replaceDefReq.GetReplaceDef().GetPreserveOwnership() {
		ownership = tableCatalogOwnership{
			creator:     replaceDefReq.GetReplaceDef().GetPreservedCreator(),
			owner:       replaceDefReq.GetReplaceDef().GetPreservedOwner(),
			createdTime: types.Timestamp(replaceDefReq.GetReplaceDef().GetPreservedCreatedTime()),
		}
	}
	// deleteTable(forAlter=true) deliberately leaves the logical-ID index row for
	// the recreation to replace. Pass that intent explicitly: inferring it from
	// the hidden-table name would leave the old row and insert a duplicate.
	if err := tbl.db.createWithID(
		ctx, tbl.tableName, tbl.tableId, tbl.logicalId, true,
		tbl.defs, !createdInTxn, tbl.extraInfo, ownership,
	); err != nil {
		return err
	}
	tbl.owner = ownership.owner
	if createdInTxn {
		// 3. adjust writes for the table
		txn.Lock()
		defer txn.Unlock()
		return txn.transferWorkspaceWritesForAlterLocked(tbl.tableId, tbl.tableName, composeAlterColumnRenames(reqs))
	}
	if tbl.tableName != oldTableName && (tbl.relKind == "" || tbl.relKind == catalog.SystemOrdinaryRel) &&
		tbl.partitioned == 0 && !catalog.IsSystemTable(tbl.tableId) {
		accountID, databaseID, tableID := tbl.accountId, tbl.db.databaseId, tbl.tableId
		newTableName := tbl.tableName
		txn.Lock()
		txn.renameWorkspaceWritesLocked(accountID, databaseID, tableID, oldTableName, newTableName)
		txn.restoreTxnTableFunc = append(txn.restoreTxnTableFunc, func() {
			txn.renameWorkspaceWritesLocked(accountID, databaseID, tableID, newTableName, oldTableName)
		})
		txn.Unlock()
	}

	return nil
}

func (tbl *txnTable) TableColumns(ctx context.Context) ([]*engine.Attribute, error) {
	if tbl.source.Valid() {
		return tbl.source.Columns(false), nil
	}
	var attrs []*engine.Attribute
	for _, def := range tbl.defs {
		if attr, ok := def.(*engine.AttributeDef); ok {
			copyAttr := cloneTableAttribute(attr.Attr)
			attrs = append(attrs, &copyAttr)
		}
	}
	return attrs, nil
}

func (tbl *txnTable) GetPrimaryKeys(ctx context.Context) ([]*engine.Attribute, error) {
	if tbl.source.Valid() {
		return tbl.source.Columns(true), nil
	}
	attrs := make([]*engine.Attribute, 0, 1)
	for _, def := range tbl.defs {
		if attr, ok := def.(*engine.AttributeDef); ok {
			if attr.Attr.Primary {
				copyAttr := cloneTableAttribute(attr.Attr)
				attrs = append(attrs, &copyAttr)
			}
		}
	}
	return attrs, nil
}

func (tbl *txnTable) Write(ctx context.Context, bat *batch.Batch, attrs []string) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("write operation is not allowed in snapshot transaction")
	}
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	// for writing S3 Block
	if attrs[0] == catalog.BlockMeta_BlockInfo {
		tbl.getTxn().hasS3Op.Store(true)
		//bocks maybe come from different S3 object, here we just need to make sure fileName is not Nil.
		fileName := objectio.DecodeBlockInfo(bat.Vecs[0].GetBytesAt(0)).MetaLocation().Name().String()
		return tbl.getTxn().writeFileWithAutoIncrEpochAndSeqnum(
			INSERT,
			tbl.accountId,
			tbl.db.databaseId,
			tbl.tableId,
			tbl.db.databaseName,
			tbl.writeTableName(ctx),
			fileName,
			bat,
			attrs,
			tbl.getTxn().tnStores[0],
			tbl.extraInfo.AutoIncrEpoch,
			tbl.effectiveNextColSeqnum(),
		)
	}
	txn := tbl.getTxn()
	if bat.RowCount() > options.DefaultBlockMaxRows {
		err := txn.writeMultiBlockInsert(ctx, Entry{
			typ: INSERT, bat: bat, attrs: attrs,
			accountId: tbl.accountId, databaseId: tbl.db.databaseId, tableId: tbl.tableId,
			databaseName: tbl.db.databaseName, tableName: tbl.writeTableName(ctx),
			tnStore: txn.tnStores[0], autoIncrEpoch: tbl.extraInfo.AutoIncrEpoch, autoIncrEpochKnown: true,
			writtenNextColSeqnum: tbl.effectiveNextColSeqnum(),
		})
		if err != nil {
			return err
		}
	} else {
		ibat, err := txn.copyWorkspaceBatchForTable(bat, tbl.db.databaseName)
		if err != nil {
			return err
		}
		tableName := tbl.writeTableName(ctx)
		if _, err := txn.writeBatchWithAutoIncrEpochAndSeqnum(
			ctx,
			INSERT,
			"",
			tbl.accountId,
			tbl.db.databaseId,
			tbl.tableId,
			tbl.db.databaseName,
			tableName,
			ibat,
			attrs,
			txn.tnStores[0],
			tbl.extraInfo.AutoIncrEpoch,
			tbl.effectiveNextColSeqnum(),
		); err != nil {
			txn.takeWorkspaceCopy(ibat)
			ibat.Clean(txn.workspaceMP())
			return err
		}
	}
	if err := txn.dumpBatch(ctx, txn.GetSnapshotWriteOffset()); err != nil {
		return err
	}
	if fault.Status() {
		_, message, injected := fault.TriggerFaultScoped(
			objectio.FJ_CNWorkspaceWriteFailed,
			fault.StringSelector(objectio.FJ_CNWorkspaceWriteTargetTxn, hex.EncodeToString(txn.op.Txn().ID)),
			fault.IntSelector(objectio.FJ_CNWorkspaceWriteTargetTable, int64(tbl.tableId)),
		)
		if injected {
			return moerr.NewInternalError(ctx, message)
		}
	}
	return nil
}

func (tbl *txnTable) effectiveNextColSeqnum() uint32 {
	if catalog.IsSystemTable(tbl.tableId) {
		return 0
	}
	if tbl.extraInfo != nil && tbl.extraInfo.NextColSeqnum != 0 {
		return tbl.extraInfo.NextColSeqnum
	}
	var next uint32
	for _, def := range tbl.defs {
		if attr, ok := def.(*engine.AttributeDef); ok &&
			!objectio.IsPhysicalAddr(attr.Attr.Name) &&
			attr.Attr.Seqnum != objectio.SEQNUM_ROWID {
			if uint32(attr.Attr.Seqnum)+1 > next {
				next = uint32(attr.Attr.Seqnum) + 1
			}
		}
	}
	return next
}

func (tbl *txnTable) ensureSeqnumsAndTypesExpectRowid() {
	if tbl.seqnums != nil && tbl.typs != nil {
		return
	}
	n := len(tbl.tableDef.Cols) - 1
	idxs := make([]uint16, 0, n)
	typs := make([]types.Type, 0, n)
	for i := 0; i < len(tbl.tableDef.Cols)-1; i++ {
		col := tbl.tableDef.Cols[i]
		idxs = append(idxs, uint16(col.Seqnum))
		typs = append(typs, vector.ProtoTypeToType(col.Typ))
	}
	tbl.seqnums = idxs
	tbl.typs = typs
}

// objectTombstones snapshots the logical table's files that may delete rows of
// this object. The workspace index lock is released before reading any files.
func (t *workspaceFlushedTombstones) objectTombstones(tableID uint64, objectID *objectio.ObjectId) []objectio.ObjectStats {
	var tombstones []objectio.ObjectStats
	t.forEach(tableID, func(stats objectio.ObjectStats) {
		if stats.SortKeyZoneMap().RowidPrefixEq(objectID[:]) {
			tombstones = append(tombstones, stats)
		}
	})
	return tombstones
}

// mergeTombstoneOffsets applies persisted visibility to the old block ID before
// its surviving rows receive new RowIDs. It leaves the input offsets untouched.
func mergeTombstoneOffsets(
	ctx context.Context,
	fs fileservice.FileService,
	snapshot *types.TS,
	blockID *objectio.Blockid,
	tombstones []objectio.ObjectStats,
	deletes []int64,
	scratch *[]int64,
) ([]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mask := objectio.GetReusableBitmap()
	defer mask.Release()

	next := func() (*objectio.ObjectStats, error) {
		if len(tombstones) == 0 {
			return nil, nil
		}
		stats := &tombstones[0]
		tombstones = tombstones[1:]
		return stats, nil
	}
	if err := ioutil.GetTombstonesByBlockId(ctx, snapshot, blockID, next, &mask, fs); err != nil {
		return nil, err
	}
	if mask.IsEmpty() {
		return deletes, nil
	}
	for _, offset := range deletes {
		mask.Add(uint64(offset))
	}
	offsets := mask.ToI64Array(scratch)
	if scratch != nil {
		*scratch = offsets
	}
	return offsets, nil
}

// rewriteObjectByDeletion rewrites obj's surviving rows into a fresh object and
// returns the replacement's metadata batch, its file name, the names of
// the objects the rewrite persisted (or may have persisted through a
// commit-ambiguous Sync error; the snapshot is taken BEFORE the writer's
// close drops its tracked references), and any error. The writer carries
// this transaction's per-object capacity option, so a persisted
// replacement object reserves one in-flight unit under the admission
// bound BEFORE it goes durable and a saturated ledger refuses the spill
// with nothing half-persisted behind it; the parent that called the
// rewrite records the result, and only a recorded result retires the
// original — a refused or failed rewrite's persisted names are the
// caller's to retain for asynchronous cleanup (issue #25590 round-19
// review, finding 1).
func (tbl *txnTable) rewriteObjectByDeletion(
	ctx context.Context,
	obj objectio.ObjectStats,
	blockDeletes map[objectio.Blockid][]int64,
) (bat *batch.Batch, fileName string, persisted []string, err error) {

	proc := tbl.proc.Load()

	var fs fileservice.FileService
	if fs, err = colexec.GetSharedFSFromProc(proc); err != nil {
		return nil, "", nil, err
	}

	txn := tbl.getTxn()
	var tombstones []objectio.ObjectStats
	var snapshot types.TS
	var offsetsScratch []int64
	if txn.isCloneTxn.Load() {
		tombstones = txn.flushedTombstones.objectTombstones(tbl.tableId, obj.ObjectName().ObjectId())
		if len(tombstones) != 0 {
			snapshot = types.TimestampToTS(txn.op.SnapshotTS())
		}
	}

	s3Writer := colexec.NewCNS3DataWriterForService(
		proc.GetService(), proc.Mp(), fs, tbl.tableDef, -1, false,
		tbl.getTxn().SinkerCapacityOption(),
	)

	defer func() {
		// The ownership snapshot of this rewrite's objects is taken before
		// the close drops the sinker's tracked references — done by the
		// deferred epilogue because every return path takes it, and
		// handed out so a caller whose record never lands can transfer
		// the physical objects to its asynchronous cleanup owner
		// instead of dropping the last reference to persisted files
		// (issue #25590 round-19 review).
		persisted = s3Writer.AbandonAndRetainableNames()
		if closeErr := s3Writer.Close(); err == nil {
			err = closeErr
		}
	}()

	var stats []objectio.ObjectStats
	var infoBat *batch.Batch
	var rowsBat *batch.Batch
	// One delete mask for every block of the object, reinitialized per block.
	var deleteMask bitmap.Bitmap
	deleteMask.Init(tbl.getTxn().proc.GetMPool())
	defer deleteMask.Free()
	readSpec := objectio.NewColumnReadSpecFromTableDef(tbl.GetTableDef(ctx))
	readCtx := objectio.WithColumnReadSpec(tbl.getTxn().proc.Ctx, readSpec)

	defer func() {
		// The rows batch is the rewrite's scratch — its surviving rows
		// stream block by block into the writer — and the fill batch
		// feeds the caller's copy, so every interrupted path and the
		// successful return settle both here while only the duplicated
		// result leaves the function.
		if rowsBat != nil {
			rowsBat.Clean(proc.Mp())
		}
		if infoBat != nil {
			infoBat.Clean(proc.Mp())
		}
	}()

	objectio.ForeachBlkInObjStatsList(
		true,
		nil,
		func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
			// The mask only needs to reach the last deleted row: rows past
			// it are kept. (blkMeta is not loaded here.)
			deletes := blockDeletes[blk.BlockID]
			if len(tombstones) != 0 {
				deletes, err = mergeTombstoneOffsets(ctx, fs, &snapshot, &blk.BlockID, tombstones, deletes, &offsetsScratch)
				if err != nil {
					return false
				}
			}
			var maskLen int64
			for _, row := range deletes {
				maskLen = max(maskLen, row+1)
			}
			if err = deleteMask.InitWithRows(maskLen, deletes, tbl.getTxn().proc.GetMPool()); err != nil {
				return false
			}
			if rowsBat == nil {
				rowsBat = batch.NewWithSize(len(tbl.seqnums))
			}
			rowsBat.CleanOnlyData()

			if err = blockio.CopyBlockData(
				readCtx,
				blk.MetaLoc[:],
				&deleteMask,
				tbl.seqnums,
				tbl.typs,
				rowsBat,
				tbl.getTxn().engine.fs,
				tbl.getTxn().proc.GetMPool(),
			); err != nil {
				return false
			}

			if rowsBat.RowCount() == 0 {
				return true
			}

			if err = s3Writer.Write(ctx, rowsBat); err != nil {
				return false
			}

			return true
		},
		obj,
	)

	if err != nil {
		return nil, fileName, persisted, err
	}

	if stats, err = s3Writer.Sync(ctx); err != nil {
		return nil, fileName, persisted, err
	}

	if infoBat, err = s3Writer.FillBlockInfoBat(proc.Mp()); err != nil {
		return nil, fileName, persisted, err
	}

	// A rewrite whose deletions removed the object's every row persists
	// no replacement object (round-32 review, finding 1): an empty
	// metadata batch would stage and publish an EMPTY workspace entry —
	// merges skip its rows, but only nil slots ever compact (issue
	// #25590 invariant I1), so repeated same-PK mutations spilling
	// between statements would leave one inert entry per fully
	// superseded object and rebuild the history-bound rescans the fix
	// retired. The fully deleted rewrite is therefore NO replacement
	// record: the caller stages nothing, and the original entry retires
	// through the pass's own loop below while the original object GCs
	// with it. The temporary info batch releases through the deferred
	// epilogue, so no temporary batch outlives the call.
	if len(stats) == 0 {
		return nil, "", persisted, nil
	}

	fileName = stats[0].ObjectLocation().String()
	// The caller releases the replacement batch with the transaction pool.
	bat, err = infoBat.Dup(tbl.getTxn().proc.Mp())

	return bat, fileName, persisted, err
}

// writeClonedTombstoneRows imports deletes of objects already registered by the
// clone. Ordinary Delete would compact these objects as uncommitted CN writes,
// although clone borrows the committed source objects without rewriting them.
func (tbl *txnTable) writeClonedTombstoneRows(ctx context.Context, bat *batch.Batch) error {
	txn := tbl.getTxn()
	if !txn.isCloneTxn.Load() {
		return moerr.NewInternalErrorNoCtx("clone row deletion requires a clone transaction")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	copy, err := txn.copyWorkspaceBatchForTable(bat, tbl.db.databaseName)
	if err != nil {
		return err
	}
	release := func() {
		txn.takeWorkspaceCopy(copy)
		copy.Clean(txn.workspaceMP())
	}
	rows := vector.MustFixedColWithTypeCheck[types.Rowid](copy.Vecs[0])
	selected := make([]int64, 0, len(rows))
	txn.Lock()
	objects := txn.cnObjsSummary[tbl.tableId]
	for i := range rows {
		if _, exists := objects[*rows[i].BorrowObjectID()]; exists {
			selected = append(selected, int64(i))
		}
	}
	txn.Unlock()
	if len(selected) == 0 {
		release()
		return nil
	}
	if err = copy.Permute(selected, txn.workspaceMP()); err != nil {
		release()
		return err
	}
	return tbl.writeTnPartitionCopy(ctx, copy, colexec.DeleteRowsAttrs)
}

func (tbl *txnTable) Delete(
	ctx context.Context, bat *batch.Batch, attrs []string, name string,
) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("delete operation is not allowed in snapshot transaction")
	}
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("disttae table delete context is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var (
		deletionTyp = attrs[0]
	)

	switch deletionTyp {
	case catalog.Row_ID:
		// The caller's batch is in the caller's pool: filter a workspace
		// copy, which then enters the workspace as is.
		txn := tbl.getTxn()
		ibat, err := txn.copyWorkspaceBatchForTable(bat, tbl.db.databaseName)
		if err != nil {
			return err
		}
		ibat, err = txn.deleteBatch(ibat, tbl.db.databaseId, tbl.tableId, txn.workspaceMP())
		if err != nil || ibat.RowCount() == 0 {
			txn.takeWorkspaceCopy(ibat)
			ibat.Clean(txn.workspaceMP())
			return err
		}
		return tbl.writeTnPartitionCopy(ctx, ibat, attrs)

	case catalog.ObjectMeta_ObjectStats:
		tbl.getTxn().hasS3Op.Store(true)
		stats := objectio.ObjectStats(bat.Vecs[0].GetBytesAt(0))
		fileName := stats.ObjectLocation().String()

		// Check if skipTransfer is requested via context (used by CCPR)
		skipTransfer := ctx.Value(defines.SkipTransferKey{}) != nil
		if skipTransfer {
			tbl.getTxn().Lock()
			err := tbl.getTxn().writeFileLockedSkipTransferWithAutoIncrEpoch(DELETE, tbl.accountId, tbl.db.databaseId, tbl.tableId,
				tbl.db.databaseName, tbl.writeTableName(ctx), fileName, bat, attrs, tbl.getTxn().tnStores[0], tbl.extraInfo.AutoIncrEpoch)
			tbl.getTxn().Unlock()
			return err
		}

		if err := tbl.getTxn().writeFileWithAutoIncrEpoch(DELETE, tbl.accountId, tbl.db.databaseId, tbl.tableId,
			tbl.db.databaseName, tbl.writeTableName(ctx), fileName, bat, attrs, tbl.getTxn().tnStores[0], tbl.extraInfo.AutoIncrEpoch); err != nil {
			return err
		}

		return nil

	default:
		panic(moerr.NewInternalErrorNoCtxf(
			"Unsupport type for table delete %s", batch.MoBatchToString(bat, 100)))
	}
}

// SoftDeleteObject soft deletes an object by setting its deleteat timestamp
// This is similar to merge's soft delete mechanism
func (tbl *txnTable) SoftDeleteObject(ctx context.Context, objID *objectio.ObjectId, isTombstone bool) error {
	if tbl.db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("soft delete object operation is not allowed in snapshot transaction")
	}

	// Create a batch containing ObjectID for soft delete object
	// Batch structure: one column with ObjectID bytes (18 bytes as binary)
	bat := batch.NewWithSize(1)

	// The entry enters the workspace directly, so it is built in its pool.
	objIDVec, wmp, err := tbl.getTxn().newWorkspaceVector(types.T_binary.ToType())
	if err != nil {
		return err
	}
	objIDBytes := objID[:]
	if err := vector.AppendBytes(objIDVec, objIDBytes, false, wmp); err != nil {
		objIDVec.Free(wmp)
		return err
	}
	bat.Vecs[0] = objIDVec
	bat.SetRowCount(1)

	// Create entry with EntrySoftDeleteObject type
	entry := Entry{
		typ:                SOFT_DELETE_OBJECT,
		bat:                bat,
		attrs:              []string{"object_id"},
		tnStore:            tbl.getTxn().tnStores[0],
		tableId:            tbl.tableId,
		databaseId:         tbl.db.databaseId,
		tableName:          tbl.tableName,
		databaseName:       tbl.db.databaseName,
		accountId:          tbl.accountId,
		fileName:           makeSoftDeleteFileName(isTombstone),
		autoIncrEpoch:      tbl.extraInfo.AutoIncrEpoch,
		autoIncrEpochKnown: true,
	}

	txn := tbl.getTxn()
	txn.Lock()
	defer txn.Unlock()
	txn.appendWorkspaceEntryLocked(entry)
	return nil
}

func (tbl *txnTable) writeTnPartition(ctx context.Context, bat *batch.Batch, attrs []string) error {
	ibat, err := tbl.getTxn().copyWorkspaceBatchForTable(bat, tbl.db.databaseName)
	if err != nil {
		return err
	}
	return tbl.writeTnPartitionCopy(ctx, ibat, attrs)
}

// writeTnPartitionCopy writes ibat, a workspace copy, as a delete entry.
func (tbl *txnTable) writeTnPartitionCopy(ctx context.Context, ibat *batch.Batch, attrs []string) error {
	txn := tbl.getTxn()
	if _, err := txn.writeBatchWithAutoIncrEpoch(ctx, DELETE, "", tbl.accountId, tbl.db.databaseId, tbl.tableId,
		tbl.db.databaseName, tbl.writeTableName(ctx), ibat, attrs, txn.tnStores[0], tbl.extraInfo.AutoIncrEpoch); err != nil {
		txn.takeWorkspaceCopy(ibat)
		ibat.Clean(txn.workspaceMP())
		return err
	}
	return nil
}

func (tbl *txnTable) writeTableName(ctx context.Context) string {
	if tbl.tableId == catalog.MO_COLUMNS_ID && ctx.Value(defines.MoColumnsUpdateKey{}) != nil {
		return catalog.MO_COLUMNS_UPDATE
	}
	return tbl.tableName
}

func (tbl *txnTable) AddTableDef(ctx context.Context, def engine.TableDef) error {
	return nil
}

func (tbl *txnTable) DelTableDef(ctx context.Context, def engine.TableDef) error {
	return nil
}

// GetPhysicalWriteTableIDs also covers transaction-created relations returned
// directly from tableOps, before a combined delegate exists. Use the same
// transaction's partition metadata as the DML router, never a root-only
// fallback for a known partitioned table.
func (tbl *txnTable) GetPhysicalWriteTableIDs(ctx context.Context) ([]uint64, error) {
	if tbl == nil || tbl.tableId == 0 {
		return nil, moerr.NewInternalError(ctx, "cannot establish physical write table membership: missing relation")
	}
	id := tbl.tableId
	if !features.IsPartitioned(tbl.extraInfo.GetFeatureFlag()) && tbl.partitioned == 0 {
		return []uint64{id}, nil
	}
	proc := tbl.proc.Load()
	if proc == nil || tbl.db == nil || tbl.db.op == nil {
		return nil, moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current partitioned table membership")
	}
	metadata, err := proc.GetPartitionService().GetPartitionMetadata(ctx, id, tbl.db.op)
	if err != nil {
		return nil, err
	}
	return partitionPhysicalWriteTableIDs(ctx, id, metadata)
}

func partitionPhysicalWriteTableIDs(ctx context.Context, rootID uint64, metadata partition.PartitionMetadata) ([]uint64, error) {
	if rootID == 0 || metadata.TableID != rootID || len(metadata.Partitions) == 0 {
		return nil, moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current partitioned table membership")
	}
	ids := make([]uint64, 1, len(metadata.Partitions)+1)
	ids[0] = rootID
	seen := make(map[uint64]struct{}, len(metadata.Partitions))
	for _, member := range metadata.Partitions {
		if _, duplicate := seen[member.PartitionID]; duplicate || member.PartitionID == 0 || member.PartitionID == rootID ||
			member.PrimaryTableID != rootID || member.PartitionTableName == "" {
			return nil, moerr.NewNotSupported(ctx, "DATA BRANCH cannot verify current partitioned table membership: invalid member")
		}
		seen[member.PartitionID] = struct{}{}
		ids = append(ids, member.PartitionID)
	}
	return ids, nil
}

func (tbl *txnTable) GetTableID(ctx context.Context) uint64 {
	return tbl.tableId
}

func (tbl *txnTable) GetTableIdentity() defines.TableIdentity {
	logicalID := tbl.logicalId
	if logicalID == 0 {
		logicalID = tbl.tableId
	}
	return defines.TableIdentity{LogicalID: logicalID, OwnerRoleID: tbl.owner}
}

// GetTableName implements the engine.Relation interface.
func (tbl *txnTable) GetTableName() string {
	return tbl.tableName
}

func (tbl *txnTable) GetDBID(ctx context.Context) uint64 {
	return tbl.db.databaseId
}

// for test
func buildRemoteDS(
	ctx context.Context,
	tbl *txnTable,
	txnOffset int,
	relData engine.RelData,
) (source engine.DataSource, err error) {

	tombstones, err := tbl.CollectTombstones(ctx, txnOffset, engine.Policy_CollectAllTombstones)
	if err != nil {
		return nil, err
	}
	//tombstones.Init()

	if err = relData.AttachTombstones(tombstones); err != nil {
		return nil, err
	}
	buf, err := relData.MarshalBinary()
	if err != nil {
		return
	}

	newRelData, err := readutil.UnmarshalRelationData(buf)
	if err != nil {
		return
	}

	source = readutil.NewRemoteDataSource(
		ctx,
		tbl.getTxn().engine.fs,
		tbl.db.op.SnapshotTS(),
		newRelData,
	)
	return
}

// for ut
func BuildLocalDataSource(
	ctx context.Context,
	rel engine.Relation,
	ranges engine.RelData,
	txnOffset int,
) (source engine.DataSource, err error) {

	var (
		ok  bool
		tbl *txnTable
	)

	if tbl, ok = rel.(*txnTable); !ok {
		tbl = rel.(*txnTableDelegate).origin
	}

	return tbl.buildLocalDataSource(
		ctx,
		txnOffset,
		ranges,
		engine.Policy_CheckAll,
		engine.GeneralLocalDataSource)
}

func extractPStateFromRelData(
	ctx context.Context,
	tbl *txnTable,
	relData engine.RelData,
) (*logtailreplay.PartitionState, error) {

	var part any

	if x1, o1 := relData.(*readutil.ObjListRelData); o1 {
		part = x1.PState
	} else if x2, o2 := relData.(*readutil.BlockListRelData); o2 {
		part = x2.GetPState()
	}

	if part == nil {
		// why the partition will be nil ??
		sql := ""
		if p := tbl.proc.Load().GetStmtProfile(); p != nil {
			sql = p.GetSqlOfStmt()
		}

		logutil.Warn("RELDATA-WITH-EMPTY-PSTATE",
			zap.String("db", tbl.db.databaseName),
			zap.String("table", tbl.tableName),
			zap.String("sql", commonutil.Abbreviate(sql, 500)),
			zap.String("relDataType", fmt.Sprintf("%T", relData)),
			zap.Int("relDataLen", relData.DataCnt()),
			zap.String("txn", tbl.db.op.Txn().DebugString()),
		)

		pState, err := tbl.getPartitionState(ctx)
		if err != nil {
			return nil, err
		}

		return pState, nil
	}

	return part.(*logtailreplay.PartitionState), nil
}

func (tbl *txnTable) buildLocalDataSource(
	ctx context.Context,
	txnOffset int,
	relData engine.RelData,
	policy engine.TombstoneApplyPolicy,
	category engine.DataSourceType,
) (source engine.DataSource, err error) {

	switch relData.GetType() {
	case engine.RelDataObjList, engine.RelDataBlockList:
		var pState *logtailreplay.PartitionState

		pState, err = extractPStateFromRelData(ctx, tbl, relData)
		if err != nil {
			return nil, err
		}

		ranges := relData.GetBlockInfoSlice()
		skipReadMem := !ranges.Get(0).IsMemBlk()

		if tbl.db.op.IsSnapOp() {
			txnOffset = tbl.getTxn().GetSnapshotWriteOffset()
		}

		if skipReadMem && tbl.forceBuildRemoteDS() {
			source, err = buildRemoteDS(ctx, tbl, txnOffset, relData)
		} else {
			source, err = NewLocalDataSource(
				ctx,
				tbl,
				txnOffset,
				pState,
				ranges,
				relData.GetTombstones(),
				skipReadMem,
				policy,
				category,
			)
		}

	default:
		logutil.Fatalf("unsupported rel data type: %v", relData.GetType())
	}

	return source, err
}

func (tbl *txnTable) forceBuildRemoteDS() bool {
	if force, tbls := engine.GetForceBuildRemoteDS(); force {
		for _, t := range tbls {
			if t == tbl.tableId {
				return true
			}
		}
	}
	return false
}

// newScanSharedBlocks returns the block queues the readers of an unordered
// scan share, or nil when they keep their static shards alone: one reader, an
// ordered scan (each reader sorts its own blocks), or the remote data source
// test mode.
func (tbl *txnTable) newScanSharedBlocks(relData engine.RelData, readers int, orderBy bool) *sharedBlocks {
	if readers < 2 || orderBy || tbl.forceBuildRemoteDS() {
		return nil
	}
	switch relData.GetType() {
	case engine.RelDataObjList, engine.RelDataBlockList:
	default:
		return nil
	}
	return newSharedBlocks(readers)
}

// BuildReaders BuildReader creates a new list of Readers to read data from the table.
// Parameters:
//   - ctx: Context used to control the lifecycle of the request.
//   - num: The number of Readers to create.
//   - expr: Expression used to filter data.
//   - ranges: Byte array representing the data range to read.
//   - orderedScan: Whether to scan the data in order.
//   - txnOffset: Transaction offset used to specify the starting position for reading data.
func (tbl *txnTable) BuildReaders(
	ctx context.Context,
	p any,
	expr *plan.Expr,
	relData engine.RelData,
	num int,
	txnOffset int,
	orderBy bool,
	tombstonePolicy engine.TombstoneApplyPolicy,
	filterHint engine.FilterHint,
) ([]engine.Reader, error) {
	var rds []engine.Reader
	proc := p.(*process.Process)

	//if orderBy && num != 1 {
	//	return nil, moerr.NewInternalErrorNoCtx("orderBy only support one reader")
	//}

	// relData maybe is nil, indicate that only read data from memory.
	// When relData is non-nil but DataCnt()==0, caller explicitly requests no blocks (e.g. StarCount optimization: only relation.StarCount() is used, no scan).
	if relData == nil {
		part, err := tbl.getPartitionState(ctx)
		if err != nil {
			return nil, err
		}

		relData = readutil.NewBlockListRelationData(
			1,
			readutil.WithPartitionState(part))
	} else if relData.DataCnt() == 0 {
		// No blocks to read — return only EmptyReaders so no data flows.
		for i := 0; i < num; i++ {
			rds = append(rds, new(readutil.EmptyReader))
		}
		return rds, nil
	}

	blkCnt := relData.DataCnt()
	newNum := num
	if blkCnt < num {
		newNum = blkCnt
		for i := 0; i < num-blkCnt; i++ {
			rds = append(rds, new(readutil.EmptyReader))
		}
	}

	def := tbl.GetTableDef(ctx)
	singleBlock := !readutil.IsPartialScanScope(ctx) && readutil.HasSinglePersistedBlock(relData)
	shards := relData.Split(newNum)
	shared := tbl.newScanSharedBlocks(relData, newNum, orderBy)

	preparedHint, mainFilter, owned, err := prepareMembershipFilter(
		filterHint,
		docfilter.AdmissionForService(proc.GetService()),
	)
	if err != nil {
		return nil, err
	}
	if owned {
		defer mainFilter.Free()
	}

	var sharedFilter readutil.SharedMemPKFilter
	for i := 0; i < newNum; i++ {
		hint := preparedHint
		var readerFilter docfilter.MembershipFilter
		if mainFilter != nil {
			readerFilter = mainFilter.Share()
			hint.BF = readerFilter
		}
		ds, err := tbl.buildLocalDataSource(ctx, txnOffset, shards[i], tombstonePolicy, engine.GeneralLocalDataSource)
		if lds, ok := ds.(*LocalDisttaeDataSource); ok {
			lds.SetSingleBlockScan(singleBlock)
			if shared != nil {
				shared.attach(i, lds)
			}
		} else if rds, ok := ds.(*readutil.RemoteDataSource); ok {
			rds.SetSingleBlockScan(singleBlock)
		}
		if err != nil {
			if readerFilter != nil {
				readerFilter.Free()
			}
			closeReaders(rds)
			return nil, err
		}
		rd, err := readutil.NewReaderWithSharedFilter(
			ctx,
			proc.Mp(),
			tbl.getTxn().engine.packerPool,
			tbl.getTxn().engine.fs,
			def,
			tbl.db.op.SnapshotTS(),
			expr,
			ds,
			hint,
			&sharedFilter,
		)
		if err != nil {
			// NewReader consumes the current source and filter share on every
			// return. Close only the readers that completed earlier iterations.
			closeReaders(rds)
			return nil, err
		}

		rds = append(rds, rd)
	}

	return rds, nil
}

func (tbl *txnTable) BuildShardingReaders(
	ctx context.Context,
	p any,
	expr *plan.Expr,
	relData engine.RelData,
	num int,
	txnOffset int,
	orderBy bool,
	tombstonePolicy engine.TombstoneApplyPolicy,
) ([]engine.Reader, error) {
	panic("Not Support")
}

// getLatestPartitionState owns subscription and the pending-logtail fence.
// Statistics reuse this admission without triggering historical checkpoint I/O.
func (tbl *txnTable) getLatestPartitionState(ctx context.Context) (*logtailreplay.PartitionState, bool, error) {
	createdInTxn, err := tbl.isCreatedInTxn(ctx)
	if err != nil {
		return nil, false, err
	}
	// Materialized views keep the view kind but own a physical table, so only
	// logical views and graphs skip subscription.
	if createdInTxn || tbl.isLogicalView(ctx) || strings.EqualFold(tbl.relKind, catalog.SystemGraphRel) {
		return tbl.getTxn().engine.unsubscribedState(tbl.db.databaseId, tbl.tableId), true, nil
	}
	eng := tbl.eng.(*Engine)
	var pending bool
	ps, err := eng.PushClient().toSubscribeTable(ctx, uint64(tbl.accountId), tbl.tableId, tbl.tableName,
		tbl.db.databaseId, tbl.db.databaseName, &pending)
	if err != nil {
		if tbl.db.op.IsSnapOp() && moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return ps, false, err // dropped after the snapshot
		}
		logutil.Error("Txn-Table-ToSubscribeTable-Failed",
			zap.String("db-name", tbl.db.databaseName), zap.Uint64("db-id", tbl.db.databaseId),
			zap.String("tbl-name", tbl.tableName), zap.Uint64("tbl-id", tbl.tableId),
			zap.String("txn-info", tbl.db.op.Txn().DebugString()), zap.Bool("is-snapshot-op", tbl.db.op.IsSnapOp()), zap.Error(err))
		return ps, false, err
	}
	return eng.PushClient().waitCanServeTableSnapshot(ctx, uint64(tbl.accountId), tbl.db.databaseId,
		tbl.tableId, ps, pending, tbl.db.op.SnapshotTS())
}

func (tbl *txnTable) getPartitionState(ctx context.Context) (ps *logtailreplay.PartitionState, err error) {
	var ready bool
	ps, ready, err = tbl.getLatestPartitionState(ctx)
	if err != nil && !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
		return nil, err
	}
	if ready {
		return ps, nil
	}

	//Try to create a snapshot partition state for the table through consume the history checkpoints.
	start, end := types.MaxTs(), types.MinTs()
	if ps != nil {
		start, end = ps.GetDuration()
	}
	logutil.Info(
		"Txn-Table-GetSSPS",
		zap.String("table-name", tbl.tableName),
		zap.Uint64("table-id", tbl.tableId),
		zap.String("txn", tbl.db.op.Txn().DebugString()),
		zap.String("ps", fmt.Sprintf("%p", ps)),
		zap.String("start", start.ToString()),
		zap.String("end", end.ToString()),
		zap.Bool("is-snapshot", tbl.db.op.IsSnapOp()),
		zap.Error(err),
	)

	//If ps == nil, it indicates that subscribe failed due to 1: network timeout,
	//2:table id is too old for snapshot read,pls ref to issue:https://github.com/matrixorigin/matrixone/issues/17012

	// To get a partition state for snapshot read, we need to consume the history checkpoints.
	var (
		logger = logutil.Info
		msg    string
	)
	ps, err = tbl.getTxn().engine.getOrCreateSnapPartBy(
		ctx,
		tbl,
		types.TimestampToTS(tbl.db.op.Txn().SnapshotTS))

	start, end = types.MaxTs(), types.MinTs()
	if ps != nil {
		start, end = ps.GetDuration()
		msg = "table.get.snapshot.state.succeed"
	} else {
		logger = logutil.Error
		msg = "table.get.snapshot.state.failed"
	}

	logger(
		msg,
		zap.String("table-name", tbl.tableName),
		zap.Uint64("table-id", tbl.tableId),
		zap.String("txn", tbl.db.op.Txn().DebugString()),
		zap.String("ps", fmt.Sprintf("%p", ps)),
		zap.String("start", start.ToString()),
		zap.String("end", end.ToString()),
		zap.Bool("is-snapshot", tbl.db.op.IsSnapOp()),
		zap.Error(err),
	)
	return
}

// pkCommitTSMatchedInRange narrows PK hits with row-level commit-ts. The second
// return value is false when the commit-ts vector is unavailable or unusable;
// callers should keep the original conservative behavior in that case.
// searchAndCheckCommitTS runs search over the PK column cacheVectors[0] and
// reports whether a matching row's commit timestamp (cacheVectors[1], aborts
// in cacheVectors[2]) lies in (from, to]. usable is false when the commit
// timestamps cannot answer.
func searchAndCheckCommitTS(
	cacheVectors []*vector.Vector,
	search objectio.ReadFilterSearchFuncType,
	from, to types.TS,
	mp *mpool.MPool,
) (matched, usable bool, err error) {
	var sels bitmap.Bitmap
	defer sels.Free()
	if err = sels.InitWithSize(int64(cacheVectors[0].Length()), mp.Base()); err != nil {
		return
	}
	search(cacheVectors, &sels)
	if sels.IsEmpty() {
		return false, true, nil
	}
	matched, usable = pkCommitTSMatchedInRange(cacheVectors[1], cacheVectors[2], &sels, from, to)
	return
}

func pkCommitTSMatchedInRange(
	commitTSVec *vector.Vector,
	abortVec *vector.Vector,
	sels *bitmap.Bitmap,
	from, to types.TS,
) (bool, bool) {
	if commitTSVec == nil {
		return false, false
	}
	rowCount := commitTSVec.Length()
	timestamps, err := ioutil.ValidateTombstoneCommitTSColumn(rowCount, commitTSVec)
	if err != nil {
		return false, false
	}
	abortColumn, err := ioutil.ValidateTombstoneAbortColumn(rowCount, abortVec)
	if err != nil {
		return false, false
	}
	if last := sels.Len(); last > int64(rowCount) && sels.CountRange(uint64(rowCount), uint64(last)) > 0 {
		return false, false
	}
	itr := sels.IteratorValue()
	for itr.HasNext() {
		sel := int(itr.Next())
		if abortColumn.IsPresent() {
			if abortColumn.IsAborted(sel) {
				continue
			}
		}
		ts := timestamps.At(sel)
		if ts.GT(&from) && ts.LE(&to) {
			return true, true
		}
	}
	return false, true
}

// pkCheckZoneMapUsable rejects absent or incompatible bounds. AnyIn returns
// false for an uninitialized ZM; that is not proof that a PK is absent.
func pkCheckZoneMapUsable(zm objectio.ZoneMap, typ *types.Type) bool {
	scale := typ.Scale
	if typ.Oid.IsInteger() && scale == -1 {
		// SQL integer types use -1 for unspecified scale. ZoneMap.SetScale
		// stores six bits, so the same type reads back as 63 in persisted ZMs.
		scale = int32(uint8(scale) & 0x3f)
	}
	return len(zm) == index.ZMSize && zm.IsInited() &&
		zm.GetType() == typ.Oid && zm.GetScale() == scale
}

// collectPKCheckObjects only inspects snapshot metadata. Complete this phase
// before any file reads so a large unknown working set still bails out cheaply.
// keys is sorted and NULL-free. A fake PK's sort-key ZM may describe another
// column, so only real PK stats can prove an object irrelevant.
func collectPKCheckObjects(
	ctx context.Context,
	p *logtailreplay.PartitionState,
	created, deleted map[objectio.ObjectNameShort]struct{},
	keys *vector.Vector,
	isFakePK bool,
) ([]objectio.ObjectEntry, bool, error) {
	candidates := make([]objectio.ObjectEntry, 0, maxChangedObjectsForIO)
	for i, objects := range []map[objectio.ObjectNameShort]struct{}{created, deleted} {
		for name := range objects {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			if i == 1 {
				if _, counted := created[name]; counted {
					continue
				}
			}
			obj, ok := p.GetObject(name)
			if !ok {
				return nil, true, nil
			}
			if !isFakePK {
				zm := obj.SortKeyZoneMap()
				if pkCheckZoneMapUsable(zm, keys.GetType()) && !zm.AnyIn(keys) {
					continue
				}
			}
			// Count both created and deleted objects that can require I/O. Do
			// not let unrelated, metadata-proven negatives force a SQL retry.
			if pkCheckBailoutOnChangedObjects(len(candidates) + 1) {
				return nil, true, nil
			}
			candidates = append(candidates, obj)
		}
	}
	return candidates, false, ctx.Err()
}

// PKPersistedBetween may sort keys in place; the public PK-check entry point
// supplies an owned, NULL-free copy of the caller's vector.
func (tbl *txnTable) PKPersistedBetween(
	ctx context.Context,
	p *logtailreplay.PartitionState,
	from types.TS,
	to types.TS,
	keys *vector.Vector,
	checkTombstone bool,
) (changed bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if tbl.primarySeqnum < 0 {
		// Without the physical key column, metadata cannot prove absence.
		return true, nil
	}
	// A generated component of a composite primary key is not the stored
	// primary-key vector. Keep the existing conservative policy until that
	// caller can identify the component across the sharding boundary.
	if !checkTombstone {
		def := tbl.GetTableDef(ctx)
		if def != nil && def.Pkey != nil &&
			def.Pkey.PkeyColName != catalog.CPrimaryKeyColName &&
			def.Pkey.PkeyColName != catalog.FakePrimaryKeyColName &&
			tbl.primaryIdx >= 0 && tbl.primaryIdx < len(def.Cols) &&
			def.Cols[tbl.primaryIdx] != nil &&
			types.T(def.Cols[tbl.primaryIdx].Typ.Id).IsInteger() &&
			types.T(def.Cols[tbl.primaryIdx].Typ.Id) == keys.GetType().Oid {
			return tbl.pkUpsertPersistedBetween(ctx, p, from, to, keys)
		}
	}

	start := time.Now()
	reason := ""
	delObjs := make(map[objectio.ObjectNameShort]struct{})
	cObjs := make(map[objectio.ObjectNameShort]struct{})
	candidateBlks := make(map[types.Blockid]*objectio.BlockInfo)
	v2.TxnPKChangeCheckTotalCounter.Inc()
	defer func() {
		// A statement (including internal SQL in an existing transaction) may
		// have a shorter lifetime than the relation's transaction process.
		// Cancellation is terminal, not evidence of a PK/metadata conflict.
		if ctxErr := ctx.Err(); ctxErr != nil {
			changed, err = false, ctxErr
		}
		if err == nil && changed {
			v2.TxnPKChangeCheckChangedCounter.Inc()
		}
		if changed {
			if !shouldLogPKPersistedChanged(tbl.tableId) {
				return
			}
			if reason == "" {
				reason = "unknown"
			}
			logutil.Info(
				"txn pk persisted check changed",
				zap.String("reason", reason),
				zap.String("table-name", tbl.tableName),
				zap.String("txn", tbl.db.op.Txn().DebugString()),
				zap.String("from", from.ToString()),
				zap.String("to", to.ToString()),
				zap.Int("key-count", keys.Length()),
				zap.Int("changed-objects", len(cObjs)),
				zap.Int("deleted-objects", len(delObjs)),
				zap.Int("candidate-blocks", len(candidateBlks)),
				zap.Bool("check-tombstone", checkTombstone),
				zap.Duration("duration", time.Since(start)),
				zap.Error(err),
			)
		}
	}()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	fs := tbl.getTxn().engine.fs
	primarySeqnum := uint16(tbl.primarySeqnum)
	// AnyIn/SubVecIn binary-search NULL-free vectors. Establish ordering
	// before even the snapshot-only pruning, not just before row filtering.
	if err := keys.InplaceSort(tbl.proc.Load().GetMPool()); err != nil {
		return false, err
	}

	var (
		meta objectio.ObjectDataMeta
		bf   objectio.BloomFilter
	)

	// Only check data objects. A matching object/block can still be an older
	// version, so later row-level commit-ts checks narrow the final answer.
	// GetChangedObjsBetween already selects (from, end]. Advancing from here
	// would skip an object transition committed at the valid HLC timestamp
	// from.Next(), weakening the PK-conflict check at that exact boundary.
	delObjs, cObjs = p.GetChangedObjsBetween(from, types.MaxTs())

	isFakePK := tbl.GetTableDef(ctx).Pkey.PkeyColName == catalog.FakePrimaryKeyColName
	objects, unknown, err := collectPKCheckObjects(ctx, p, cObjs, delObjs, keys, isFakePK)
	if err != nil {
		return false, err
	}
	if unknown {
		reason = "data_objects_bailout"
		return true, nil
	}

	checkObject := func(obj objectio.ObjectEntry) (err2 error) {
		if err2 = ctx.Err(); err2 != nil {
			return
		}
		var objMeta objectio.ObjectMeta
		location := obj.Location()

		// load object metadata
		if objMeta, err2 = objectio.FastLoadObjectMeta(
			ctx, &location, false, fs,
		); err2 != nil {
			return
		}

		// reset bloom filter to nil for each object
		meta = objMeta.MustDataMeta()

		zm := meta.MustGetColumn(primarySeqnum).ZoneMap()
		if pkCheckZoneMapUsable(zm, keys.GetType()) && !zm.AnyIn(keys) {
			return
		}

		bf = nil
		//fake pk has no bf
		if !isFakePK {
			if bf, err2 = objectio.LoadBFWithMeta(
				ctx, meta, location, fs,
			); err2 != nil {
				return
			}
		}

		objectio.ForeachBlkInObjStatsList(false, meta,
			func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
				var blockZM objectio.ZoneMap
				if !blkMeta.IsEmpty() {
					blockZM = blkMeta.MustGetColumn(primarySeqnum).ZoneMap()
				}
				usableZM := pkCheckZoneMapUsable(blockZM, keys.GetType())
				if usableZM && !blockZM.AnyIn(keys) {
					return true
				}
				//fake pk has no bf
				if !isFakePK {
					blkBf := bf.GetBloomFilter(uint32(blk.BlockID.Sequence()))
					blkBfIdx := index.NewEmptyBloomFilter()
					if err2 = index.DecodeBloomFilter(blkBfIdx, blkBf); err2 != nil {
						return false
					}
					var exist bool
					lowerBound, upperBound := 0, keys.Length()
					if usableZM {
						lowerBound, upperBound = blockZM.SubVecIn(keys)
					}
					if exist = blkBfIdx.MayContainsAny(keys, lowerBound, upperBound); !exist {
						return true
					}
				}

				blk.SetFlagByObjStats(&obj.ObjectStats)

				candidateBlks[blk.BlockID] = &blk
				return true
			}, obj.ObjectStats)

		return
	}
	// At most 64 objects can reach metadata/BF I/O, including deleted objects.
	for _, obj := range objects {
		if err := checkObject(obj); err != nil {
			if !checkTombstone && pkCheckObsoleteObjectMissing(obj, to, err) {
				reason = "data_history_unavailable"
				return true, moerr.NewTxnNeedRetry(ctx)
			}
			reason = "data_object_check_error"
			return true, err
		}
	}

	checkTombstones := func() (bool, error) {
		if checkTombstone {
			pkDef := tbl.tableDef.Cols[tbl.primaryIdx]
			pkType := plan2.ExprType2Type(&pkDef.Typ)
			changed, tombstoneReason, err := tombstonePKExistsInRange(
				ctx, tbl.tableId, p, from, to, keys, pkType, fs, tbl.proc.Load().GetMPool(),
			)
			if changed {
				reason = tombstoneReason
			}
			return changed, err
		}
		return false, nil
	}
	if len(candidateBlks) == 0 {
		return checkTombstones()
	}

	if pkCheckBailoutOnCandidateBlocks(len(candidateBlks)) {
		reason = "candidate_blocks_bailout"
		return true, nil
	}

	bytes, _ := keys.MarshalBinary()
	colExpr := readutil.NewColumnExpr(0, plan2.MakePlan2Type(keys.GetType()), tbl.tableDef.Pkey.PkeyColName)
	inExpr := util.MakeInExpr(
		ctx,
		colExpr,
		int32(keys.Length()),
		bytes,
		false)

	basePKFilter, err := readutil.ConstructBasePKFilter(inExpr, tbl.tableDef, tbl.proc.Load().Mp())
	if err != nil {
		return false, err
	}

	filter, err := readutil.ConstructBlockPKFilter(
		catalog.IsFakePkName(tbl.tableDef.Pkey.PkeyColName),
		basePKFilter,
		nil,
	)
	if err != nil {
		return false, err
	}
	if filter.Cleanup != nil {
		defer filter.Cleanup()
	}

	buildUnsortedFilter := func() objectio.ReadFilterSearchFuncType {
		inner := LinearSearchOffsetByValFactory(keys)
		return func(cacheVectors []*vector.Vector, out *bitmap.Bitmap) {
			if len(cacheVectors) == 0 || cacheVectors[0].Length() == 0 {
				return
			}
			inner(cacheVectors[0], out)
		}
	}

	var cacheBat batch.Batch
	cacheBat.InitVectors(3)
	pkDef := tbl.tableDef.Cols[tbl.primaryIdx]
	pkSeq := pkDef.Seqnum
	pkType := plan2.ExprType2Type(&pkDef.Typ)
	// Acquire semaphore to limit concurrent block I/O across all transactions.
	// This prevents 1000 goroutines from simultaneously reading blocks and
	// exhausting mpool capacity. Release before the tombstone phase, which
	// acquires its own permit (never nest acquisitions).
	if err := acquirePKCheckSemaphore(ctx); err != nil {
		return false, err
	}

	v2.TxnPKChangeCheckIOCounter.Inc()

	for _, blk := range candidateBlks {
		if err := ctx.Err(); err != nil {
			releasePKCheckSemaphore()
			return false, err
		}
		searchFunc := filter.DecideSearchFunc(blk.IsSorted())
		if searchFunc == nil {
			searchFunc = buildUnsortedFilter()
		}

		var matched, usable bool
		if filter.CachedSearch != nil {
			matched, usable, _, err = ioutil.LoadColumnDataBySearchAndCheckTS(
				ctx,
				uint16(pkSeq),
				pkType,
				fs,
				blk.MetaLocation(),
				filter.CachedSearch,
				blk.IsSorted() && !filter.HasFakePK,
				objectio.SEQNUM_COMMITTS,
				from,
				to,
				tbl.proc.Load().GetMPool(),
				fileservice.ExactColumnsRead,
			)
		} else {
			var release func()
			release, _, err = ioutil.LoadColumns(
				ctx,
				[]uint16{uint16(pkSeq), objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
				[]types.Type{pkType, objectio.TSType, types.T_bool.ToType()},
				fs,
				blk.MetaLocation(),
				&cacheBat,
				tbl.proc.Load().GetMPool(),
				fileservice.ExactColumnsRead,
			)
			if err == nil {
				matched, usable, err = searchAndCheckCommitTS(
					cacheBat.Vecs, searchFunc, from, to, tbl.proc.Load().GetMPool(),
				)
				release()
			}
		}
		if err != nil {
			releasePKCheckSemaphore()
			reason = "data_block_read_error"
			if !checkTombstone {
				obj, ok := p.GetObject(*objectio.ShortName(&blk.BlockID))
				if ok && pkCheckObsoleteObjectMissing(obj, to, err) {
					return true, moerr.NewTxnNeedRetry(ctx)
				}
			}
			return true, err
		}
		if !usable || matched {
			releasePKCheckSemaphore()
			if usable {
				reason = "data_commit_ts_hit"
			} else {
				reason = "data_commit_ts_unavailable"
			}
			return true, nil
		}
	}
	releasePKCheckSemaphore()
	return checkTombstones()
}

// tombstonePKExistsInRange checks whether any tombstone object created or deleted
// after 'from' contains a PK that intersects with 'keys'.
// User tables retain a row-count cost guard. System catalog checks must inspect
// the requested keys: unrelated DDL/compaction can rewrite many historical
// tombstones, and a false conflict restarts the entire (potentially expensive)
// DDL statement. Object row counts are not evidence of a catalog-key change.
func tombstonePKExistsInRange(
	ctx context.Context,
	tableID uint64,
	p *logtailreplay.PartitionState,
	from types.TS,
	to types.TS,
	keys *vector.Vector,
	pkType types.Type,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (bool, string, error) {
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	tombObjs := p.GetChangedTombstoneObjsBetween(from)
	if len(tombObjs) == 0 {
		return false, "", nil
	}
	const tombstoneRowsThreshold = 50000
	if !catalog.IsSystemTable(tableID) {
		var totalRows uint64
		for i := range tombObjs {
			totalRows += uint64(tombObjs[i].Rows())
			if totalRows > tombstoneRowsThreshold {
				return true, "tombstone_rows_bailout", nil
			}
		}
	}
	// Bound concurrent pinned/decoded blocks, not the number of unrelated
	// catalog rows. Each iteration releases its block before reading the next.
	if err := acquirePKCheckSemaphore(ctx); err != nil {
		return false, "", err
	}
	defer releasePKCheckSemaphore()
	// Preserve conservative I/O-failure handling, but do not turn cancellation
	// into a metadata-change retry. All readers receive the same caller context.
	readFailure := func() (bool, string, error) {
		if err := ctx.Err(); err != nil {
			return false, "", err
		}
		return true, "tombstone_read_error", nil
	}
	searchKeys := LinearSearchOffsetByValFactory(keys)
	var cachedSearch *objectio.ReadFilterSearch
	switch pkType.Oid {
	case types.T_char, types.T_varchar, types.T_json, types.T_binary,
		types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		if keys.GetType().Oid != pkType.Oid {
			break
		}
		cachedSearch = objectio.NewReadFilterSearch(
			pkType.Oid,
			vector.InefficientMustBytesCol(keys),
		)
	}
	for _, obj := range tombObjs {
		for blkIdx := uint32(0); blkIdx < obj.BlkCnt(); blkIdx++ {
			if err := ctx.Err(); err != nil {
				return false, "", err
			}
			loc := obj.BlockLocation(uint16(blkIdx), objectio.BlockMaxRows)
			isCNCreated := obj.GetCNCreated()
			if cachedSearch != nil {
				// Tombstone objects are ordered by rowid, not by the copied PK
				// column. Always use the unsorted-source search even when object
				// metadata carries a sorted flag.
				if isCNCreated {
					var hits bitmap.Bitmap
					_, err := ioutil.LoadColumnDataBySearch(
						ctx,
						objectio.TombstoneAttr_PK_SeqNum,
						pkType,
						fs,
						loc,
						cachedSearch,
						false,
						nil,
						&hits,
						mp,
						fileservice.Policy(0),
					)
					hit := err == nil && !hits.IsEmpty()
					hits.Free()
					if err != nil {
						return readFailure()
					}
					if hit {
						return true, "tombstone_cn_hit", nil
					}
					continue
				}

				changed, usable, _, err := ioutil.LoadColumnDataBySearchAndCheckTS(
					ctx,
					objectio.TombstoneAttr_PK_SeqNum,
					pkType,
					fs,
					loc,
					cachedSearch,
					false,
					objectio.TombstoneAttr_CommitTs_SeqNum,
					from,
					to,
					mp,
					fileservice.Policy(0),
				)
				if err != nil {
					return readFailure()
				}
				if !usable || changed {
					if usable {
						return true, "tombstone_commit_ts_hit", nil
					}
					return true, "tombstone_commit_ts_unavailable", nil
				}
				continue
			}

			vecCount := 4
			if isCNCreated {
				vecCount = 2
			}
			var tombBat batch.Batch
			tombBat.InitVectors(vecCount)
			_, release, err := ioutil.ReadDeletes(ctx, loc, fs, isCNCreated, &tombBat, &pkType)
			if err != nil {
				return readFailure()
			}
			pkVec := tombBat.Vecs[1]
			var hits bitmap.Bitmap
			if err = hits.InitWithSize(int64(pkVec.Length()), mp.Base()); err != nil {
				release()
				return false, "", err
			}
			searchKeys(pkVec, &hits)
			if !hits.IsEmpty() {
				if isCNCreated {
					hits.Free()
					release()
					return true, "tombstone_cn_hit", nil
				}
				changed, ok := pkCommitTSMatchedInRange(tombBat.Vecs[2], tombBat.Vecs[3], &hits, from, to)
				hits.Free()
				release()
				if !ok || changed {
					if ok {
						return true, "tombstone_commit_ts_hit", nil
					}
					return true, "tombstone_commit_ts_unavailable", nil
				}
				continue
			}
			hits.Free()
			release()
		}
	}
	return false, "", nil
}

// A missing source already obsolete at the caller's snapshot is unavailable
// history, not proof of no conflict. Missing currently visible data stays fatal.
func pkCheckObsoleteObjectMissing(obj objectio.ObjectEntry, to types.TS, err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrFileNotFound) &&
		!obj.DeleteTime.IsEmpty() && obj.DeleteTime.LE(&to)
}

// PrimaryKeysMayBeUpserted returns ErrTxnNeedRetry for unavailable history. The
// generated-ID caller must refresh its allocation before retrying that signal.
func (tbl *txnTable) PrimaryKeysMayBeUpserted(
	ctx context.Context,
	from types.TS,
	to types.TS,
	batch *batch.Batch,
	pkIndex int32,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	keysVector := batch.GetVector(pkIndex)
	return tbl.primaryKeysMayBeChanged(ctx, from, to, keysVector, false, false)
}

func (tbl *txnTable) PrimaryKeysMayBeModified(
	ctx context.Context,
	from types.TS,
	to types.TS,
	batch *batch.Batch,
	pkIndex int32,
	_ int32,
) (bool, error) {
	keysVector := batch.GetVector(pkIndex)
	return tbl.primaryKeysMayBeChanged(ctx, from, to, keysVector, true, true)
}

func (tbl *txnTable) getPartitionStateForPKCheck(
	ctx context.Context,
	to types.TS,
) (*logtailreplay.PartitionState, bool, error) {
	eng := tbl.eng.(*Engine)
	var checkedCreatedInTxn bool
	var createdInTxn bool
	var ticker *time.Ticker
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}

		ps, subscribed, state, pending := eng.PushClient().getSubscribedSnapshotForPKCheck(
			ctx,
			uint64(tbl.accountId),
			tbl.db.databaseId,
			tbl.tableId,
		)
		if subscribed {
			canServe, needWait := canServeTableSnapshotWithPending(
				ps,
				to.ToTimestamp(),
				pending,
			)
			if canServe || !needWait {
				return ps, canServe, nil
			}

			if ticker == nil {
				ticker = time.NewTicker(time.Millisecond)
			}
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case <-ticker.C:
			}
			continue
		}
		if !checkedCreatedInTxn {
			var err error
			createdInTxn, err = tbl.isCreatedInTxn(ctx)
			if err != nil {
				return nil, false, err
			}
			checkedCreatedInTxn = true
		}
		if createdInTxn {
			// A table created by this transaction has no committed remote history.
			// Preserve the existing empty latest-state behavior without requiring a
			// logtail subscription for a table that TN cannot expose yet.
			part, err := eng.LazyLoadLatestCkp(
				ctx,
				uint64(tbl.accountId),
				tbl.tableId,
				tbl.tableName,
				tbl.db.databaseId,
				tbl.db.databaseName,
			)
			if err != nil {
				return nil, false, err
			}
			return part.Snapshot(), true, nil
		}
		if state == InvalidSubState {
			// Reconnect closes the push-client admission gate before clearing the
			// old subscription map. Do not let getPartitionState reuse an entry
			// from that old generation. The caller already holds the row lock, so
			// waiting for an unbounded reconnect would retain locks and active-txn
			// admission. This error is handled as a whole-txn rollback by frontend.
			return nil, false, moerr.NewRetryForCNRollingRestart()
		}

		// Drive the existing subscription state machine to completion, then
		// recapture both the pending marker and partition snapshot atomically with
		// respect to reconnect/unsubscribe generation changes. Do not use the
		// returned state directly: reconnect may replace its generation meanwhile.
		loaded, err := tbl.getPartitionState(ctx)
		if err != nil {
			return nil, false, err
		}
		if loaded != nil {
			_, end := loaded.GetDuration()
			if end != types.MaxTs() {
				// SubRspTableNotExist can still produce a finite historical
				// partition for an old-table snapshot. It is a terminal fallback:
				// use it only when it physically covers the PK-check upper bound.
				return loaded, loaded.CanServe(to), nil
			}
		}
	}
}

func (tbl *txnTable) primaryKeysMayBeChanged(
	ctx context.Context,
	from types.TS,
	to types.TS,
	keysVector *vector.Vector,
	checkTombstone bool,
	requireSubscribed bool,
) (bool, error) {
	return tbl.primaryKeysMayBeChangedWithHistory(ctx, from, to, keysVector, checkTombstone, requireSubscribed, false)
}

// requireHistory protects optimistic writes whose older dependency snapshot can
// outlive the operator's advanced RC read snapshot. A truncated interval is
// unknown, never evidence that those writes had no competitors.
func (tbl *txnTable) primaryKeysMayBeChangedWithHistory(
	ctx context.Context, from, to types.TS, keysVector *vector.Vector,
	checkTombstone, requireSubscribed, requireHistory bool,
) (bool, error) {
	start := time.Now()
	defer func() {
		v2.TxnPKMayBeChangedDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	v2.TxnPKMayBeChangedTotalCounter.Inc()

	// SQL standard: NULL != NULL, filter out NULLs before duplicate checking.
	// Also creates a owned copy so InplaceSort in PKPersistedBetween won't
	// corrupt the caller's batch vector or its null bitmap.
	mp := tbl.proc.Load().Mp()
	keysVector, err := dupVectorWithoutNulls(keysVector, mp)
	if err != nil {
		return false, err
	}
	defer keysVector.Free(mp)
	if keysVector.Length() == 0 {
		return false, nil
	}

	if tbl.db.op.IsSnapOp() {
		return false,
			moerr.NewInternalErrorNoCtx("primary key modification is not allowed in snapshot transaction")
	}

	if !requireSubscribed && from.GE(&to) {
		return false, nil
	}

	var snap *logtailreplay.PartitionState
	if requireSubscribed {
		var ready bool
		observation := resource.LockReadPKFromContext(ctx)
		start := observation.Start()
		snap, ready, err = tbl.getPartitionStateForPKCheck(ctx, to)
		observation.Finish(ctx, resource.LockReadPKReadiness, start, err)
		if err != nil {
			return false, err
		}
		if !ready {
			// A subscribed state that cannot cover the upper timestamp is unknown,
			// not proof that the primary keys were unchanged. Returning true makes
			// LockOp retry the statement on a fresh table snapshot.
			return true, nil
		}
	} else {
		// Measure LazyLoadLatestCkp duration
		lazyLoadStart := time.Now()
		part, err := tbl.eng.(*Engine).LazyLoadLatestCkp(
			ctx,
			uint64(tbl.accountId),
			tbl.tableId,
			tbl.tableName,
			tbl.db.databaseId,
			tbl.db.databaseName)
		v2.TxnLazyLoadCkpDurationHistogram.Observe(time.Since(lazyLoadStart).Seconds())
		if err != nil {
			return false, err
		}
		snap = part.Snapshot()
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}
	if requireHistory && !snap.CanServe(from) {
		return true, nil
	}

	historyStart, _ := snap.GetDuration()
	// Only generated-ID probes recover their allocation window. Ordinary
	// modification probes retain their existing row/object checks. An empty
	// partition's MaxTs start is a sentinel, not a history-GC lower bound.
	if !requireSubscribed && !snap.IsEmpty() && from.LT(&historyStart) {
		created, err := tbl.isCreatedInTxn(ctx)
		if err != nil {
			return false, err
		}
		if !created {
			return true, moerr.NewTxnNeedRetry(ctx)
		}
	}

	var packer *types.Packer
	put := tbl.eng.(*Engine).packerPool.Get(&packer)
	defer put.Put()
	packer.Reset()

	keys := readutil.EncodePrimaryKeyVector(keysVector, packer)
	// Measure PKExistInMemBetween duration
	memCheckStart := time.Now()
	exist, flushed := snap.PKExistInMemBetween(from, to, keys)
	v2.TxnPKExistInMemDurationHistogram.Observe(time.Since(memCheckStart).Seconds())

	if exist {
		v2.TxnPKMayBeChangedMemHitCounter.Inc()
		return true, nil
	}
	if !flushed {
		v2.TxnPKMayBeChangedMemNotFlushedCounter.Inc()
		return false, nil
	}

	//need check pk whether exist on S3 block.
	v2.TxnPKMayBeChangedPersistedCounter.Inc()
	return tbl.PKPersistedBetween(
		ctx,
		snap,
		from,
		to,
		keysVector, checkTombstone)
}

func (tbl *txnTable) Reset(op client.TxnOperator) error {
	return moerr.NewInternalErrorNoCtx("cannot reset a shared relation; use an exclusive relation handle")
}

func (tbl *txnTable) getUncommittedRows(
	deletes map[types.Rowid]struct{},
) uint64 {
	rows := uint64(0)
	tbl.getTxn().ForEachTableWrites(
		tbl.db.databaseId,
		tbl.tableId,
		tbl.getTxn().GetSnapshotWriteOffset(),
		func(entry Entry) {
			if entry.typ == INSERT {
				rows = rows + uint64(entry.bat.RowCount())
			} else {
				if entry.bat.GetVector(0).GetType().Oid == types.T_Rowid {
					vs := vector.MustFixedColWithTypeCheck[types.Rowid](entry.bat.GetVector(0))
					for _, v := range vs {
						deletes[v] = struct{}{}
					}
				}
			}
		},
	)
	return rows
}

func (tbl *txnTable) getCommittedRows(
	ctx context.Context,
	deletes map[types.Rowid]struct{},
) (uint64, error) {
	rows := uint64(0)
	ts := types.TimestampToTS(tbl.db.op.SnapshotTS())
	partition, err := tbl.getPartitionState(ctx)
	if err != nil {
		return 0, err
	}
	iter := partition.NewRowsIter(ts, nil, false)
	defer func() { _ = iter.Close() }()
	for iter.Next() {
		entry := iter.Entry()
		if _, ok := deletes[entry.RowID]; ok {
			continue
		}
		rows++
	}
	s, _ := tbl.getPublishedStats(ctx, true)
	if s == nil {
		return rows, nil
	}
	return uint64(s.TableCnt) + rows, nil
}

func (tbl *txnTable) GetExtraInfo() *api.SchemaExtra {
	return tbl.extraInfo
}

// dupVectorWithoutNulls returns an owned copy of v with NULL rows removed.
// If v has no NULLs it returns Dup(v). The caller must Free the result.
func dupVectorWithoutNulls(v *vector.Vector, mp *mpool.MPool) (*vector.Vector, error) {
	if !v.HasNull() {
		// PK validation borrows caller-owned data. Its locally sorted copy is a
		// short-lived transaction-engine owner charged through mp.
		return v.Dup(mp)
	}
	filtered := vector.NewVec(*v.GetType(), mp)
	nsp := v.GetNulls()
	for i := 0; i < v.Length(); i++ {
		if !nsp.Contains(uint64(i)) {
			if err := filtered.UnionOne(v, int64(i), mp); err != nil {
				filtered.Free(mp)
				return nil, err
			}
		}
	}
	return filtered, nil
}
