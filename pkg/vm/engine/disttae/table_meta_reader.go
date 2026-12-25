// Copyright 2025 Matrix Origin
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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"go.uber.org/zap"
)

var _ engine.Reader = new(TableMetaReader)

const (
	dataMetaState = iota
	tombstoneMetaState
	endState
)

type cloneObjectSource int

const (
	cloneObjectFromCommittedState cloneObjectSource = iota
	cloneObjectFromTxnWorkspace
)

type TableMetaReader struct {
	table     *txnTable
	fs        fileservice.FileService
	snapshot  types.TS
	txnOffset int
	state     int
	//tblDef   *plan.TableDef
	pState *logtailreplay.PartitionState

	immutableOnly bool
	maxObjects    int
	objectCount   int

	cloneTail struct {
		enabled    bool
		mp         *mpool.MPool
		data       []*batch.Batch
		tombstones []*batch.Batch
	}

	// sinkerOption is the RECORDING transaction's per-object admission
	// option (round-32 review, finding 2): the materializing writers this
	// reader builds persist brand-new objects whose metadata the clone's
	// destination relation records into the RECORDING transaction's
	// workspace, so both writer families join the same capacity bound the
	// other producers reserve under BEFORE anything goes durable — a
	// saturated ledger refuses the spill with nothing half-persisted
	// behind it. The option deliberately does NOT come from
	// r.table.getTxn(): a snapshot-source clone reads through a snapshot
	// operator, so sourcing it from the source table would park the
	// reservations on a workspace that never records the metadata and
	// whose terminal drain cannot convert them. table_clone passes the
	// destination (recording) transaction's option through the
	// constructor; an unbound reader keeps the pre-fix unhooked writers,
	// exactly like the other producer families' forward-compat stance.
	sinkerOption   ioutil.SinkerOption
	writeCloneRows func(*batch.Batch) error
}

// UseCloneRowWrites stages rewritten rows in the destination transaction,
// where normal workspace limits govern spilling. This applies only to local
// clones with identical physical column layouts. Immutable objects and their
// tombstones still go through the object-sharing path.
// Schema-evolved tables opt out so A1-Keep always materializes visible rows
// into fresh full-column non-appendable S3 objects validated by TN.
func (r *TableMetaReader) UseCloneRowWrites(ctx context.Context, destination engine.Relation) {
	if features.IsSchemaEvolved(r.table.tableDef.FeatureFlag) {
		return
	}
	target := cloneSourceTable(destination)
	if r.table.accountId != target.accountId || target.db.op.IsSnapOp() {
		return
	}
	sourceDef, targetDef := r.table.GetTableDef(ctx), target.GetTableDef(ctx)
	if len(sourceDef.Cols) != len(targetDef.Cols) {
		return
	}
	attrs := make([]string, 0, len(targetDef.Cols)-1)
	for i, src := range sourceDef.Cols {
		dst := targetDef.Cols[i]
		if src.Name != dst.Name || src.Typ.Enumvalues != dst.Typ.Enumvalues ||
			!types.MustTypeFromPlan(src.Typ).Eq(types.MustTypeFromPlan(dst.Typ)) {
			return
		}
		if dst.Name != catalog.Row_ID {
			// The planner normalizes Name, but TN's physical schema retains
			// OriginName, including mixed-case and information_schema columns.
			attrs = append(attrs, dst.GetOriginCaseName())
		}
	}
	r.writeCloneRows = func(rows *batch.Batch) error {
		return destination.Write(ctx, rows, attrs)
	}
}

func (r *TableMetaReader) GetTableDef() *plan.TableDef {
	return r.table.tableDef
}

func (r *TableMetaReader) GetTxnInfo() string {
	return r.table.getTxn().op.Txn().DebugString()
}

func (r *TableMetaReader) Close() error {
	r.releaseCloneTail()
	//r.tblDef = nil
	r.table = nil
	r.pState = nil
	r.state = endState
	return nil
}

// ReadForClone keeps staged data and tombstone tails within their sinker's
// default memory budgets. With UseCloneRowWrites, data rows instead enter the
// destination workspace during this read, before object metadata is registered.
// FlushCloneTail delivers only staged tails; workspace ordering places imported
// objects and deletes before new rows for commit.
func (r *TableMetaReader) ReadForClone(ctx context.Context, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if r.cloneTail.mp != nil && r.cloneTail.mp != mp {
		return false, moerr.NewInternalErrorNoCtx("clone tail pool changed between reads")
	}
	r.cloneTail.mp = mp
	r.cloneTail.enabled = true
	defer func() { r.cloneTail.enabled = false }()
	return r.Read(ctx, nil, nil, mp, out)
}

func (r *TableMetaReader) retainCloneTail(isTombstone bool) func([]*batch.Batch) {
	if !r.cloneTail.enabled {
		return nil
	}
	// A1-Keep requires evolved table clones to materialize into fresh
	// full-column non-appendable objects rather than in-memory appendable
	// row tails.
	if !isTombstone && features.IsSchemaEvolved(r.table.tableDef.FeatureFlag) {
		return nil
	}
	return func(batches []*batch.Batch) {
		if isTombstone {
			r.cloneTail.tombstones = append(r.cloneTail.tombstones, batches...)
		} else {
			r.cloneTail.data = append(r.cloneTail.data, batches...)
		}
	}
}

func (r *TableMetaReader) releaseCloneTail() {
	for _, batches := range [][]*batch.Batch{r.cloneTail.data, r.cloneTail.tombstones} {
		for _, bat := range batches {
			bat.Clean(r.cloneTail.mp)
		}
	}
	r.cloneTail.data, r.cloneTail.tombstones = nil, nil
	r.cloneTail.mp = nil
}

// FlushCloneTail runs after both metadata batches were recorded. Only deletions
// of shared, registered objects survive; rewritten rows already applied their
// source deletes and have new rowids. Deletes precede new rows for PK visibility.
func (r *TableMetaReader) FlushCloneTail(ctx context.Context, destination engine.Relation) error {
	defer r.releaseCloneTail()
	if err := ctx.Err(); err != nil {
		return err
	}
	table, ok := destination.(*txnTable)
	if !ok {
		table = destination.(*txnTableDelegate).origin
	}
	for _, bat := range r.cloneTail.tombstones {
		if err := table.writeClonedTombstoneRows(ctx, bat); err != nil {
			return err
		}
	}
	if len(r.cloneTail.data) == 0 {
		return nil
	}
	// Row writes, like ordinary INSERT, address the destination's physical
	// column names. Planner names are lowercased and do not name mixed-case
	// columns in the TN schema; object metadata imports did not need these names.
	tableDef := destination.GetTableDef(ctx)
	attrs := make([]string, 0, len(tableDef.Cols))
	columns := make([]int, 0, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		if col.Name != catalog.Row_ID {
			index, exists := r.table.tableDef.Name2ColIndex[col.Name]
			if !exists {
				return moerr.NewInternalErrorf(ctx, "clone source has no column %q", col.GetOriginCaseName())
			}
			attrs = append(attrs, col.GetOriginCaseName())
			columns = append(columns, int(index))
		}
	}
	for _, bat := range r.cloneTail.data {
		// Recreated tables can move a composite key behind later-added columns.
		// Project a borrowed view into destination order; Write copies it into
		// the workspace before releaseCloneTail frees the original vectors.
		if err := destination.Write(ctx, bat.SelectColumns(columns), attrs); err != nil {
			return err
		}
	}
	return nil
}

func (r *TableMetaReader) addCloneSharedFile(
	stats *objectio.ObjectStats,
	source cloneObjectSource,
) {
	txnId := r.table.db.getTxn().op.Txn().ID
	name := stats.ObjectName().String()
	if source == cloneObjectFromCommittedState {
		r.table.db.getEng().cloneTxnCache.AddSharedFile(txnId, name)
		return
	}
	r.table.db.getEng().cloneTxnCache.AddTxnLocalSharedFile(txnId, name)
}

func NewTableMetaReader(
	ctx context.Context,
	rel engine.Relation,
	sinkerOpts ...ioutil.SinkerOption,
) (engine.Reader, error) {
	return newTableMetaReader(ctx, rel, false, sinkerOpts...)
}

// NewImmutableTableMetaReader returns table metadata only when every visible
// row and tombstone is already represented by an immutable object. It never
// materializes appendable or in-memory data into temporary objects.
func NewImmutableTableMetaReader(
	ctx context.Context,
	rel engine.Relation,
	maxObjects int,
) (engine.Reader, error) {
	reader, err := newTableMetaReader(ctx, rel, true)
	if err != nil {
		return nil, err
	}
	reader.(*TableMetaReader).maxObjects = maxObjects
	return reader, nil
}

func cloneSourceTable(relation engine.Relation) *txnTable {
	if table, ok := relation.(*txnTable); ok {
		return table
	}
	return relation.(*txnTableDelegate).origin
}

func newTableMetaReader(
	ctx context.Context,
	rel engine.Relation,
	immutableOnly bool,
	sinkerOpts ...ioutil.SinkerOption,
) (engine.Reader, error) {

	var (
		err error

		fs        fileservice.FileService
		snapshot  types.TS
		txnOffset int
		//tblDef   *plan.TableDef
		pState *logtailreplay.PartitionState

		table *txnTable
	)

	table = cloneSourceTable(rel)

	//tblDef = table.GetTableDef(ctx)
	fs = table.getTxn().proc.GetFileService()
	snapshot = types.TimestampToTS(table.getTxn().op.SnapshotTS())
	// A clone source may itself be created by an earlier ALTER in the same
	// transaction. Keep the visible write boundary so metadata and row scans
	// include those txn-local objects without seeing later writes.
	txnOffset = len(table.getTxn().writes)
	if table.db.op.IsSnapOp() {
		txnOffset = table.getTxn().GetSnapshotWriteOffset()
	}

	if pState, err = table.getPartitionState(ctx); err != nil {
		return nil, err
	}

	var sinkerOption ioutil.SinkerOption
	if len(sinkerOpts) > 0 {
		sinkerOption = sinkerOpts[0]
	}
	return &TableMetaReader{
		fs:        fs,
		snapshot:  snapshot,
		txnOffset: txnOffset,
		//tblDef:   tblDef,
		table:  table,
		pState: pState,

		immutableOnly: immutableOnly,

		sinkerOption: sinkerOption,
	}, nil
}

// sinkerOptions carries the option to the materializing writers ONLY
// when one is bound (round-33 review, finding 1): a nil option - the
// exported constructor's defaulted form, or the explicit nil a
// workspace without the owner surface resolves to - means the pre-fix
// HOOKLESS writer. ioutil.NewSinker's option loop calls every element
// without a nil check, so forwarding a nil option as a one-element
// slice would panic the reader entering either materializing phase,
// before any row knows whether it needs materialization; spreading a
// nil slice passes exactly the pre-fix zero-option construction.
func (r *TableMetaReader) sinkerOptions() []ioutil.SinkerOption {
	if r.sinkerOption == nil {
		return nil
	}
	return []ioutil.SinkerOption{r.sinkerOption}
}

func (r *TableMetaReader) Read(
	ctx context.Context,
	_ []string,
	_ *plan.Expr,
	mp *mpool.MPool,
	outBatch *batch.Batch,
) (end bool, err error) {

	if r.state == endState {
		return true, nil
	}

	var (
		attrs    []string
		seqnums  []uint16
		colTypes []types.Type

		logs []zap.Field

		isTombstone = r.state == tombstoneMetaState
	)

	defer func() {
		stateStr := "data"
		if r.state == tombstoneMetaState {
			stateStr = "tombstone"
		}

		if r.state == dataMetaState {
			r.state = tombstoneMetaState
		} else {
			r.state = endState
		}

		level := zap.DebugLevel
		if err != nil {
			level = zap.ErrorLevel
		}
		entry := logutil.GetGlobalLogger().Check(level, "TableMetaReader")
		if entry == nil {
			return
		}
		logs = append(logs, zap.String("table",
			fmt.Sprintf("%s(%d)-%s(%d)-%s",
				r.table.db.databaseName, r.table.db.databaseId,
				r.table.tableName, r.table.tableId,
				r.GetTxnInfo())))

		logs = append(logs, zap.String("state", stateStr))
		logs = append(logs, zap.Error(err))
		if r.cloneTail.enabled {
			batches := r.cloneTail.data
			if isTombstone {
				batches = r.cloneTail.tombstones
			}
			rows := 0
			for _, bat := range batches {
				rows += bat.RowCount()
			}
			logs = append(logs, zap.Int("txn-tail-rows", rows))
		}

		entry.Write(logs...)
	}()

	outBatch.CleanOnlyData()

	if isTombstone {
		pkCol := plan2.PkColByTableDef(r.table.tableDef)
		pkType := plan2.ExprType2Type(&pkCol.Typ)

		seqnums = []uint16{0, 1}
		colTypes = []types.Type{types.T_Rowid.ToType(), pkType}
		attrs = objectio.TombstoneAttrs_CN_Created
	} else {
		seqnums, colTypes, attrs, _, _ = colexec.GetSequmsAttrsSortKeyIdxFromTableDef(r.table.tableDef)
	}

	if logs, err = r.collect(
		ctx, mp, outBatch, isTombstone, seqnums, attrs, colTypes,
	); err != nil {
		return false, err
	}

	return false, err
}

func (r *TableMetaReader) SetOrderBy(specs []*plan.OrderBySpec) {
}

func (r *TableMetaReader) SetIndexParam(param *plan.IndexReaderParam) {
}

func (r *TableMetaReader) GetOrderBy() []*plan.OrderBySpec {
	return nil
}

func (r *TableMetaReader) SetFilterZM(zoneMap objectio.ZoneMap) {
}

// RESTORE shares immutable data and tombstones without reading them. Refuse
// a missing source before registering its metadata in the destination.
func verifyRestoreObject(ctx context.Context, fs fileservice.FileService, stats *objectio.ObjectStats) error {
	switch ctx.Value(tree.CloneLevelCtxKey{}) {
	case tree.RestoreCloneLevelTable, tree.RestoreCloneLevelDatabase, tree.RestoreCloneLevelAccount, tree.RestoreCloneLevelCluster:
		_, err := fs.StatFile(ctx, stats.ObjectName().String())
		return err
	}
	return nil
}

func (r *TableMetaReader) collect(
	ctx context.Context,
	mp *mpool.MPool,
	outBatch *batch.Batch,
	isTombstone bool,
	seqnums []uint16,
	attrs []string,
	colTypes []types.Type,
) (logs []zap.Field, err error) {
	if r.immutableOnly {
		if err = r.rejectInMemoryRows(isTombstone); err != nil {
			return nil, err
		}
	}

	// A1-Keep (Native Schema Evolution v1): evolved tables materialize all
	// visible rows through NewLocalDataSource (applying ColumnReadSpec and
	// Policy_CheckAll tombstones) into fresh full-column objects. Because no
	// historical data objects are shared, zero source tombstones carry over.
	materializeEvolved := !r.immutableOnly && features.IsSchemaEvolved(r.table.tableDef.FeatureFlag)
	if materializeEvolved && isTombstone {
		outBatch.SetRowCount(0)
		return nil, nil
	}

	var (
		iter       objectio.ObjectIter
		objRelData readutil.ObjListRelData

		objCnt, blkCnt, rowCnt int

		log1, log2, log3 zap.Field
	)

	defer func() {
		if iter != nil {
			iter.Close()
		}
	}()

	if iter, err = r.pState.NewObjectsIter(
		r.snapshot, true, isTombstone,
	); err != nil {
		return nil, err
	}

	appendObjectStats := func(stats *objectio.ObjectStats, source cloneObjectSource) error {
		if r.immutableOnly && stats.GetAppendable() {
			return moerr.NewInvalidInputNoCtxf(
				"table %s contains appendable objects; flush it before DUMP TABLE",
				r.table.tableName,
			)
		}
		if !materializeEvolved && (stats.GetCNCreated() || !stats.GetAppendable()) {
			if r.immutableOnly && r.maxObjects > 0 && r.objectCount >= r.maxObjects {
				return moerr.NewInvalidInputNoCtxf(
					"table %s contains more than %d objects",
					r.table.tableName, r.maxObjects,
				)
			}
			if !r.immutableOnly && source == cloneObjectFromCommittedState {
				if err := verifyRestoreObject(ctx, r.fs, stats); err != nil {
					return err
				}
			}
			objCnt++
			r.objectCount++
			blkCnt += int(stats.BlkCnt())
			rowCnt += int(stats.Rows())

			if r.immutableOnly {
				statsIndex := 1
				if isTombstone {
					statsIndex = 0
				}
				if err = vector.AppendBytes(outBatch.Vecs[statsIndex], stats.Marshal(), false, mp); err != nil {
					return err
				}
			} else {
				if err = colexec.ExpandObjectStatsToBatch(mp, isTombstone, outBatch, false, *stats); err != nil {
					return err
				}
			}

			if !r.immutableOnly {
				// Committed pState objects are owned outside this transaction and
				// must survive any clone rollback. Txn-local objects can be shared
				// by later ALTER/clone writes in this transaction, so intermediate
				// workspace GC must keep them, but full transaction rollback must
				// still delete them.
				r.addCloneSharedFile(stats, source)
			}

		} else {
			// we can see an appendable object, if the snapshot falls into [createTS, deleteTS).
			// so there may exist rows which commitTS > snapshot, we need to scan all rows to filter them out.
			objRelData.AppendObj(stats)
		}
		return nil
	}

	for iter.Next() {
		obj := iter.Entry()
		if err = appendObjectStats(&obj.ObjectStats, cloneObjectFromCommittedState); err != nil {
			return nil, err
		}
	}

	// pState only contains committed objects. Repeated ALTER statements in one
	// transaction can clone from objects produced by an earlier ALTER, so include
	// txn-local object stats up to the reader's write boundary.
	var uncommittedObjs []objectio.ObjectStats
	if isTombstone {
		uncommittedObjs, _ = r.table.collectUnCommittedTombstoneObjs(r.txnOffset)
	} else {
		uncommittedObjs, _ = r.table.collectUnCommittedDataObjs(r.txnOffset)
	}
	for i := range uncommittedObjs {
		if err = appendObjectStats(&uncommittedObjs[i], cloneObjectFromTxnWorkspace); err != nil {
			return nil, err
		}
	}

	log1 = zap.String("collect-naobjs",
		fmt.Sprintf("%d-%d-%d", objCnt, blkCnt, rowCnt),
	)
	logs = append(logs, log1)
	if r.immutableOnly {
		statsIndex := 1
		if isTombstone {
			statsIndex = 0
		}
		outBatch.SetRowCount(outBatch.Vecs[statsIndex].Length())
		return logs, nil
	}

	if isTombstone {
		if log2, err = r.collectTombstoneOfAObjsAndInMem(
			ctx, mp, outBatch, seqnums, attrs, colTypes, objRelData,
		); err != nil {
			return nil, err
		}

		logs = append(logs, log2)
	} else {
		if log3, err = r.collectDataOfAObjsAndInMem(
			ctx, mp, outBatch, seqnums, attrs, colTypes, objRelData,
		); err != nil {
			return nil, err
		}

		logs = append(logs, log3)
	}

	outBatch.SetRowCount(outBatch.Vecs[0].Length())

	return logs, nil
}

func (r *TableMetaReader) rejectInMemoryRows(isTombstone bool) error {
	iter := r.pState.NewRowsIter(r.snapshot, nil, isTombstone)
	defer iter.Close()
	if iter.Next() {
		return moerr.NewInvalidInputNoCtxf(
			"table %s contains in-memory rows; flush it before DUMP TABLE",
			r.table.tableName,
		)
	}

	wantType := INSERT
	if isTombstone {
		wantType = DELETE
	}
	found := false
	r.table.getTxn().ForEachTableWrites(
		r.table.db.databaseId,
		r.table.tableId,
		r.txnOffset,
		func(entry Entry) {
			if found || entry.typ != wantType || entry.bat == nil || entry.bat.IsEmpty() {
				return
			}
			if slices.Index(entry.attrs, catalog.ObjectMeta_ObjectStats) == -1 {
				found = true
			}
		},
	)
	if found {
		return moerr.NewInvalidInputNoCtxf(
			"table %s contains uncommitted in-memory rows; flush it before DUMP TABLE",
			r.table.tableName,
		)
	}
	return nil
}

func (r *TableMetaReader) collectDataOfAObjsAndInMem(
	ctx context.Context,
	mp *mpool.MPool,
	outBatch *batch.Batch,
	seqnums []uint16,
	attrs []string,
	colTypes []types.Type,
	objRelData readutil.ObjListRelData,
) (log zap.Field, err error) {

	source, err := NewLocalDataSource(
		ctx,
		r.table,
		r.txnOffset,
		r.pState,
		objRelData.GetBlockInfoSlice(),
		nil,
		false,
		// Rewritten rows receive new rowids, so apply transaction deletes
		// while their original rowids can still be matched. Shared objects
		// retain their rowids and still need the separately collected tombstones.
		engine.Policy_CheckAll,
		engine.GeneralLocalDataSource,
	)
	if err != nil {
		return zap.Skip(), err
	}
	// Use the normal local data source so appendable object scans share the same
	// txn visibility rules as regular table reads.
	source.snapshotTS = r.snapshot

	readCtx := objectio.WithColumnReadSpec(objectio.WithoutColumnReadSpec(ctx), source.readSpec)
	dataReader := readutil.SimpleReaderWithDataSource(
		readCtx, r.fs,
		source, r.snapshot.ToTimestamp(),
		readutil.WithColumns(seqnums, colTypes),
	)

	defer dataReader.Close()
	if r.writeCloneRows != nil {
		err = readCloneBatches(readCtx, dataReader, mp, attrs, colTypes, func(rows *batch.Batch) error {
			return r.writeCloneRows(rows)
		})
		return zap.Skip(), err
	}

	s3Writer := colexec.NewCNS3DataWriterForService(
		r.table.getTxn().proc.GetService(), mp, r.fs, r.table.tableDef, -1, false,
		// round-32 review, finding 2: the data-materializing family joins
		// the recording transaction's per-object admission - one
		// in-flight unit per object BEFORE it goes durable, converted by
		// the same record choke that admits the destination relation's
		// metadata batch (issue #25590 invariant I4). The spread skips
		// the option when nil so an unbound reader keeps its hookless
		// pre-fix writer (round-33 review, finding 1).
		r.sinkerOptions()...,
	)
	defer func() { err = s3Writer.CloseWithCleanup(ctx, err) }()

	var objCnt, blkCnt, rowCnt int
	if objCnt, blkCnt, rowCnt, err = readWriteHelper(
		readCtx, dataReader, outBatch, mp, attrs, colTypes, s3Writer, r.retainCloneTail(false),
	); err != nil {
		return zap.Skip(), err
	}

	log = zap.String("collect-aobj-inmem",
		fmt.Sprintf("%d-%d-%d", objCnt, blkCnt, rowCnt),
	)

	return log, nil
}

func inMemTombstonePKVector(entry *logtailreplay.RowEntry) *vector.Vector {
	if len(entry.Batch.Vecs) == 1 {
		return entry.Batch.Vecs[0]
	}
	return entry.Batch.Vecs[2]
}

func (r *TableMetaReader) collectTombstoneOfAObjsAndInMem(
	ctx context.Context,
	mp *mpool.MPool,
	outBatch *batch.Batch,
	seqnums []uint16,
	attrs []string,
	colTypes []types.Type,
	objRelData readutil.ObjListRelData,
) (log zap.Field, err error) {

	var (
		rowsBatch *batch.Batch
		s3Writer  *colexec.CNS3Writer

		iter            logtailreplay.RowsIter
		tombstoneReader engine.Reader

		objCnt, blkCnt, rowCnt int
	)

	defer func() {
		if iter != nil {
			iter.Close()
		}
		if s3Writer != nil {
			err = s3Writer.CloseWithCleanup(ctx, err)
		}

		if tombstoneReader != nil {
			tombstoneReader.Close()
		}

		if rowsBatch != nil {
			rowsBatch.Clean(mp)
		}
	}()

	appendTombstoneRow := func(rowid types.Rowid, pkVec *vector.Vector, offset int64) error {
		if rowsBatch == nil {
			rowsBatch = batch.NewWithSize(len(attrs))
			for i := 0; i < len(attrs); i++ {
				rowsBatch.Vecs[i] = vector.NewVec(colTypes[i], mp)
			}
		}
		if err = vector.AppendFixed(rowsBatch.Vecs[0], rowid, false, mp); err != nil {
			return err
		}
		return rowsBatch.Vecs[1].UnionOne(pkVec, offset, mp)
	}

	var appendErr error
	// Row-level tombstones created earlier in this transaction are not in pState
	// yet, but clone must carry them into the new tombstone object.
	r.table.getTxn().ForEachTableWrites(
		r.table.db.databaseId,
		r.table.tableId,
		r.txnOffset,
		func(entry Entry) {
			if appendErr != nil ||
				entry.typ != DELETE ||
				entry.bat == nil ||
				entry.bat.IsEmpty() ||
				len(entry.bat.Vecs) < 2 ||
				entry.bat.Vecs[0].GetType().Oid != types.T_Rowid {
				return
			}
			for i := 0; i < entry.bat.RowCount(); i++ {
				rowid := vector.GetFixedAtNoTypeCheck[types.Rowid](entry.bat.Vecs[0], i)
				if appendErr = appendTombstoneRow(rowid, entry.bat.Vecs[1], int64(i)); appendErr != nil {
					return
				}
			}
		})
	if appendErr != nil {
		return zap.Skip(), appendErr
	}

	iter = r.pState.NewRowsIter(r.snapshot, nil, true)
	for iter.Next() {
		entry := iter.Entry()

		// RowEntry owns the tombstone RowID; replay retains only its PK vector.
		if err = appendTombstoneRow(entry.RowID, inMemTombstonePKVector(entry), entry.Offset); err != nil {
			return zap.Skip(), err
		}
	}

	if rowsBatch == nil && objRelData.DataCnt() == 0 {
		return zap.Skip(), nil
	}

	s3Writer = colexec.NewCNS3TombstoneWriterForService(
		r.table.getTxn().proc.GetService(), mp, r.fs, colTypes[1], -1,
		// round-32 review, finding 2: the tombstone-materializing family
		// joins the recording transaction's per-object admission through
		// the SAME option the data family carries - both writers a
		// materializing pass builds reserve before persistence and the
		// record choke converts (issue #25590 invariant I4). The spread
		// skips the option when nil so an unbound reader keeps its
		// hookless pre-fix writer (round-33 review, finding 1).
		r.sinkerOptions()...,
	)

	if rowsBatch != nil {
		rowsBatch.SetRowCount(rowsBatch.Vecs[0].Length())
		if err = s3Writer.Write(ctx, rowsBatch); err != nil {
			return zap.Skip(), err
		}
	}

	if objRelData.DataCnt() != 0 {
		tombstoneReader = readutil.SimpleMultiObjectsReader(
			ctx, r.fs, objRelData.Objlist, r.snapshot.ToTimestamp(),
			readutil.WithColumns(seqnums, colTypes),
		)
	}

	if objCnt, blkCnt, rowCnt, err = readWriteHelper(
		ctx, tombstoneReader, outBatch, mp, attrs, colTypes, s3Writer, r.retainCloneTail(true),
	); err != nil {
		return zap.Skip(), err
	}

	log = zap.String("collect-aobj-inmem",
		fmt.Sprintf("%d-%d-%d", objCnt, blkCnt, rowCnt),
	)

	return log, nil
}

func readCloneBatches(
	ctx context.Context,
	reader engine.Reader,
	mp *mpool.MPool,
	attrs []string,
	colTypes []types.Type,
	write func(*batch.Batch) error,
) error {
	if reader == nil {
		return nil
	}
	data := batch.NewWithSize(len(attrs))
	for i, typ := range colTypes {
		data.Vecs[i] = vector.NewVec(typ, mp)
	}
	defer data.Clean(mp)

	for {
		data.CleanOnlyData()
		end, err := reader.Read(ctx, attrs, nil, mp, data)
		if err != nil || end {
			return err
		}
		if data.RowCount() > 0 {
			if err := write(data); err != nil {
				return err
			}
		}
	}
}

func readWriteHelper(
	ctx context.Context,
	reader engine.Reader,
	outBatch *batch.Batch,
	mp *mpool.MPool,
	attrs []string,
	colTypes []types.Type,
	s3Writer *colexec.CNS3Writer,
	retainTail func([]*batch.Batch),
) (objCnt, blkCnt, rowCnt int, err error) {
	err = readCloneBatches(ctx, reader, mp, attrs, colTypes, func(rows *batch.Batch) error {
		return s3Writer.Write(ctx, rows)
	})
	if err != nil {
		return
	}

	var (
		sl     []objectio.ObjectStats
		tmpBat *batch.Batch
	)

	if retainTail != nil {
		retainTail(s3Writer.TakeStagedBatches(ioutil.DefaultInMemoryStagedSize))
	}

	if sl, err = s3Writer.Sync(ctx); err != nil {
		return
	}

	if tmpBat, err = s3Writer.FillBlockInfoBat(mp); err != nil {
		return
	}

	if _, err = outBatch.Append(ctx, mp, tmpBat); err != nil {
		return
	}

	for _, s := range sl {
		objCnt++
		blkCnt += int(s.BlkCnt())
		rowCnt += int(s.Rows())
	}

	return
}
