// Copyright 2021 Matrix Origin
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

package txnimpl

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/updates"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

type rowLookupObject struct {
	data.Object
	lookup func(context.Context, containers.Vector) error
}

type dedupReadFailureFS struct {
	fileservice.FileService
	beforeRead func(context.Context) error
}

func (f *dedupReadFailureFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := f.beforeRead(ctx); err != nil {
		return err
	}
	return f.FileService.Read(ctx, v)
}

func TestLogicalIDIndexDedupChecksCommittedAndPersistedRows(t *testing.T) {
	ctx := t.Context()
	for _, test := range []struct {
		name     string
		database uint64
		table    uint64
		policy   txnif.DedupPolicy
		want     txnif.DedupPolicy
	}{
		{"default catalog index", pkgcatalog.MO_CATALOG_ID, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID, txnif.DedupPolicy_CheckIncremental, txnif.DedupPolicy_SkipWorkspace},
		{"catalog requests full check", pkgcatalog.MO_CATALOG_ID, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID, txnif.DedupPolicy_CheckAll, txnif.DedupPolicy_CheckAll},
		{"catalog requests full check without workspace", pkgcatalog.MO_CATALOG_ID, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID, txnif.DedupPolicy_SkipWorkspace, txnif.DedupPolicy_SkipWorkspace},
		{"catalog explicit skip", pkgcatalog.MO_CATALOG_ID, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID, txnif.DedupPolicy_SkipAll | txnif.DedupPolicy_SkipSourcePersisted, txnif.DedupPolicy_SkipAll | txnif.DedupPolicy_SkipSourcePersisted},
		{"ordinary table default", 100, 110, txnif.DedupPolicy_CheckIncremental, txnif.DedupPolicy_CheckIncremental},
		{"different system relation", pkgcatalog.MO_CATALOG_ID, pkgcatalog.MO_TABLES_ID, txnif.DedupPolicy_CheckIncremental, txnif.DedupPolicy_CheckIncremental},
	} {
		t.Run(test.name, func(t *testing.T) {
			entry := catalog.MockTableEntryWithDB(catalog.MockDBEntryWithAccInfo(0, test.database), test.table)
			schema := entry.GetLastestSchema(false)
			require.NoError(t, schema.AppendPKCol("pk", types.T_uint64.ToType(), 0))
			require.NoError(t, schema.Finalize(false))
			txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(10, 0))
			txn.SetDedupType(test.policy)
			fs, err := fileservice.NewMemoryFS(t.Name(), fileservice.CacheConfig{}, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)
			readError := moerr.NewInternalErrorNoCtx("persisted logical-ID tombstone must be checked")
			failingFS := &dedupReadFailureFS{FileService: fs, beforeRead: func(context.Context) error { return readError }}
			rt := dbutils.NewRuntime(dbutils.WithRuntimeObjectFS(failingFS))
			table := &txnTable{entry: entry, store: &txnStore{ctx: ctx, txn: txn, rt: rt}}
			table.tombstoneTable = newBaseTable(catalog.GetTombstoneSchema(schema), true, table)
			table.tombstoneTable.tableSpace = &tableSpace{table: table}
			require.Equal(t, test.want, table.writeDedupPolicy())

			objectID := objectio.NewObjectid()
			deleted := catalog.NewCNTombstoneBatchByPKType(types.T_uint64.ToType(), common.WorkspaceAllocator)
			defer deleted.Close()
			deleted.Vecs[0].Append(types.NewRowIDWithObjectIDBlkNumAndRowID(objectID, 0, 0), false)
			deleted.Vecs[1].Append(uint64(1), false)
			writer := ioutil.ConstructTombstoneWriter(objectio.HiddenColumnSelection_None, fs)
			_, err = writer.WriteBatch(containers.ToCNBatch(deleted))
			require.NoError(t, err)
			_, _, err = writer.Sync(ctx)
			require.NoError(t, err)
			attached := table.tombstoneTable.addObjsWithMetaLoc(ctx, writer.GetObjectStats())
			if test.want.SkipSourcePersisted() {
				require.NoError(t, attached)
				require.Len(t, table.tombstoneTable.tableSpace.stats, 1)
			} else {
				require.ErrorIs(t, attached, readError)
				require.Empty(t, table.tombstoneTable.tableSpace.stats)
			}
		})
	}
}

func TestPrePrepareDedupRetainsFrontiersOnWorkspaceReadFailure(t *testing.T) {
	for _, cancelRead := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelRead), func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := moerr.NewInternalErrorNoCtx("workspace tombstone read failed")
			fs, err := fileservice.NewMemoryFS(t.Name(), fileservice.CacheConfig{}, nil)
			require.NoError(t, err)
			defer fs.Close(t.Context())
			var reads atomic.Int32
			failingFS := &dedupReadFailureFS{FileService: fs, beforeRead: func(actual context.Context) error {
				if reads.Add(1) != 1 {
					return nil
				}
				want, hasWant := ctx.Deadline()
				got, hasGot := actual.Deadline()
				require.Equal(t, hasWant, hasGot)
				require.Equal(t, want, got)
				if cancelRead {
					cancel(cause)
					return context.Cause(actual)
				}
				return cause
			}}
			entry := catalog.MockTableEntryWithDB(catalog.MockDBEntryWithAccInfo(0, 1), 2)
			schema := entry.GetLastestSchema(false)
			require.NoError(t, schema.AppendPKCol("pk", types.T_int64.ToType(), 0))
			require.NoError(t, schema.Finalize(false))
			id := objectio.NewObjectid()
			stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
			require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 1))
			objectio.WithCNCreated()(stats)
			block := objectio.NewBlockidWithObjectID(&id, 0)
			rowID := types.NewRowid(&block, 0)
			object := catalog.MockObjectEntry(entry, stats, false, func(*catalog.ObjectEntry) data.Object {
				return &rowLookupObject{lookup: func(_ context.Context, rows containers.Vector) error {
					rows.Update(0, rowID, false)
					return nil
				}}
			}, types.BuildTS(2, 0))
			entry.AddEntryLocked(object)
			pool := containers.NewVectorPool(t.Name(), 2)
			defer pool.Destory()
			txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(1, 0))
			txn.SetDedupType(txnif.DedupPolicy_CheckAll)
			rt := dbutils.NewRuntime(dbutils.WithRuntimeSmallPool(pool), dbutils.WithRuntimeObjectFS(failingFS))
			rt.Now = func() types.TS { return types.BuildTS(3, 0) }
			table := &txnTable{entry: entry, store: &txnStore{ctx: ctx, txn: txn, rt: rt}}
			table.dataTable = newBaseTable(schema, false, table)
			table.tombstoneTable = newBaseTable(catalog.GetTombstoneSchema(schema), true, table)
			staged := containers.NewBatch()
			defer staged.Close()
			keys := containers.MakeVector(types.T_int64.ToType(), common.DefaultAllocator)
			keys.Append(int64(1), false)
			staged.AddVector("pk", keys)
			table.dataTable.tableSpace = &tableSpace{node: &anode{data: staged, rows: 1}}
			deleted := catalog.NewCNTombstoneBatchByPKType(types.T_int64.ToType(), common.DefaultAllocator)
			defer deleted.Close()
			deleted.Vecs[0].Append(rowID, false)
			deleted.Vecs[1].Append(int64(1), false)
			writer := ioutil.ConstructTombstoneWriter(objectio.HiddenColumnSelection_None, fs)
			_, err = writer.WriteBatch(containers.ToCNBatch(deleted))
			require.NoError(t, err)
			_, _, err = writer.Sync(t.Context())
			require.NoError(t, err)
			table.tombstoneTable.tableSpace = &tableSpace{node: &anode{data: deleted, rows: 1}, stats: []objectio.ObjectStats{writer.GetObjectStats()}}
			frontier := types.BuildTS(1, 0)
			table.dataTable.dedupTS, table.tombstoneTable.dedupTS = frontier, frontier
			before := common.WorkspaceAllocator.CurrNB()
			err = table.PrePrepareDedup(ctx, false, txnif.PrePreparePhase, rt.Now())
			require.Greater(t, reads.Load(), int32(0), "the error occurs during actual tombstone IO")
			require.Equal(t, frontier, table.dataTable.dedupTS)
			require.Equal(t, frontier, table.tombstoneTable.dedupTS)
			require.Same(t, cause, err)
			used, _ := pool.Used(false)
			require.Zero(t, used)
			// Retry the same staged rows after the one-shot read failure. The
			// caller's fresh context owns this work even if store.ctx was cancelled.
			table.tombstoneTable.tableSpace.node = nil // The same deletion is persisted.
			require.NoError(t, table.PrePrepareDedup(t.Context(), false, txnif.PrePreparePhase, rt.Now()))
			require.Equal(t, rt.Now(), table.dataTable.dedupTS)
			require.Equal(t, frontier, table.tombstoneTable.dedupTS)
			used, _ = pool.Used(false)
			require.Zero(t, used)
			pool.Destory()
			require.Equal(t, before, common.WorkspaceAllocator.CurrNB())
		})
	}
}

func (o *rowLookupObject) GetDuplicatedRows(ctx context.Context, _ txnif.TxnReader, _ containers.Vector, _ index.ZM, _ types.TS, _ types.TS, rows containers.Vector, _ *mpool.MPool) error {
	return o.lookup(ctx, rows)
}

func TestRowLookupCallersReleaseVectors(t *testing.T) {
	for _, caller := range []string{"GetByFilter", "DedupSnapByPK"} {
		for _, outcome := range []string{"error", "canceled", "deadline", "conflict", "missing", "found"} {
			t.Run(caller+"/"+outcome, func(t *testing.T) {
				ctx := context.Background()
				var lookupErr error
				switch outcome {
				case "error":
					lookupErr = moerr.NewInternalErrorNoCtx("dedup read")
				case "canceled":
					var cancel context.CancelFunc
					ctx, cancel = context.WithCancel(ctx)
					cancel()
					lookupErr = ctx.Err()
				case "deadline":
					var cancel context.CancelFunc
					ctx, cancel = context.WithDeadline(ctx, time.Time{})
					t.Cleanup(cancel)
					lookupErr = ctx.Err()
				case "conflict":
					lookupErr = moerr.NewTxnWWConflict(ctx, 2, "test conflict")
				}
				entry := catalog.MockTableEntryWithDB(catalog.MockDBEntryWithAccInfo(0, 1), 2)
				schema := entry.GetLastestSchema(false)
				require.NoError(t, schema.AppendPKCol("pk", types.T_int64.ToType(), 0))
				require.NoError(t, schema.Finalize(false))
				id := objectio.NewObjectid()
				stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
				require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 1))
				objectio.WithCNCreated()(stats)
				blk := objectio.NewBlockidWithObjectID(&id, 0)
				expectedRow := types.NewRowid(&blk, 7)
				calls := 0
				object := catalog.MockObjectEntry(entry, stats, false, func(*catalog.ObjectEntry) data.Object {
					return &rowLookupObject{lookup: func(actualCtx context.Context, rows containers.Vector) error {
						calls++
						require.Equal(t, ctx, actualCtx)
						if outcome == "conflict" || outcome == "found" {
							rows.Update(0, expectedRow, false)
						}
						return lookupErr
					}}
				}, types.BuildTS(2, 0))
				entry.AddEntryLocked(object)
				mp := mpool.MustNewZero()
				pool := containers.NewVectorPool(t.Name(), 2, containers.WithMPool(mp), containers.WithFixedSizeRatio(1))
				t.Cleanup(pool.Destory)
				txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(3, 0))
				table := &txnTable{entry: entry, store: &txnStore{ctx: ctx, txn: txn, rt: dbutils.NewRuntime(dbutils.WithRuntimeSmallPool(pool))}}
				table.dataTable = newBaseTable(schema, false, table)
				// rowIDs may use the pool or its fallback; check both checkout and allocator ownership.
				workspaceBefore := common.WorkspaceAllocator.CurrNB()
				if caller == "GetByFilter" {
					gotID, offset, err := table.GetByFilter(ctx, handle.NewEQFilter(int64(1)))
					if outcome == "conflict" || outcome == "found" {
						require.NoError(t, err)
						require.NotNil(t, gotID)
						require.Equal(t, blk, gotID.BlockID)
						require.Equal(t, uint32(7), offset)
					} else if lookupErr != nil {
						require.ErrorIs(t, err, lookupErr)
					} else {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotFound))
					}
				} else {
					keys := containers.MakeVector(types.T_int64.ToType(), mp)
					t.Cleanup(keys.Close)
					keys.Append(int64(1), false)
					err := table.DedupSnapByPK(ctx, keys, false)
					if lookupErr != nil {
						require.ErrorIs(t, err, lookupErr)
					} else if outcome == "found" {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
					} else {
						require.NoError(t, err)
					}
					keys.Close()
				}
				require.Equal(t, 1, calls)
				used, _ := pool.Used(false)
				require.Zero(t, used)
				// Returned pooled storage may remain cached; destruction must release it, including cross-pool allocations.
				pool.Destory()
				require.Zero(t, mp.CurrNB())
				require.Equal(t, workspaceBefore, common.WorkspaceAllocator.CurrNB())
			})
		}
	}
}

type ownershipAppender struct {
	data.ObjectAppender
	sameColumns              bool
	prepareErr               error
	meta                     *catalog.ObjectEntry
	locks, unlocks, prepared int
}

func (a *ownershipAppender) IsSameColumns(any) bool { return a.sameColumns }
func (a *ownershipAppender) LockFreeze()            { a.locks++ }
func (a *ownershipAppender) UnlockFreeze()          { a.unlocks++ }
func (*ownershipAppender) CheckFreeze() bool        { return false }
func (a *ownershipAppender) GetMeta() any           { return a.meta }
func (a *ownershipAppender) PrepareAppend(_ bool, _ uint32, _ txnif.AsyncTxn) (txnif.AppendNode, bool, uint32, error) {
	a.prepared++
	if a.prepareErr != nil {
		return nil, false, 0, a.prepareErr
	}
	return updates.NewAppendNode(nil, 0, 1, false, nil), true, 1, nil
}

type ownershipTableHandle struct {
	data.TableHandle
	appender *ownershipAppender
}

func (h ownershipTableHandle) GetAppender() (data.ObjectAppender, error) { return h.appender, nil }

func TestPrepareApplyANodeVectorOwnership(t *testing.T) {
	for _, scenario := range []string{"schema_error", "prepare_error", "late_error", "transfer", "borrowed_error", "borrowed_success"} {
		t.Run(scenario, func(t *testing.T) {
			schema := catalog.MockSchemaAll(4, 3)
			entry := catalog.MockStaloneTableEntry(1, schema)
			mp := mpool.MustNewZero()
			pool := containers.NewVectorPool(t.Name(), 2, containers.WithMPool(mp), containers.WithFixedSizeRatio(1))
			t.Cleanup(pool.Destory)
			seed := pool.GetVector(&objectio.RowidType)
			t.Cleanup(seed.Close)
			require.NoError(t, seed.PreExtend(1))
			seed.Close()
			table := &txnTable{entry: entry, store: &txnStore{isOffline: true, rt: dbutils.NewRuntime(dbutils.WithRuntimeSmallPool(pool))}}
			table.dataTable = newBaseTable(schema, false, table)
			bat := containers.NewBatch()
			t.Cleanup(bat.Close)
			for i, typ := range schema.AllTypes() {
				bat.AddVector(schema.ColDefs[i].Name, containers.MakeVector(typ, mp))
			}
			old := bat.Vecs[schema.PhyAddrKey.Idx]
			offset := uint32(0)
			rows := 1
			if scenario == "transfer" {
				rows = 0
			}
			if scenario == "borrowed_error" || scenario == "borrowed_success" {
				rows = 2
				offset = 1
				old.Close()
				old = pool.GetVector(&objectio.RowidType)
				bat.Vecs[schema.PhyAddrKey.Idx] = old
			}
			for _, v := range bat.Vecs {
				for range rows {
					v.Append(nil, true)
				}
			}
			if scenario == "borrowed_success" {
				offset = uint32(rows)
			}
			node := &anode{data: bat}
			id := objectio.NewObjectid()
			stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
			app := &ownershipAppender{sameColumns: scenario != "schema_error" && scenario != "borrowed_error", meta: catalog.MockObjectEntry(entry, stats, false, nil, types.BuildTS(2, 0))}
			sentinel := moerr.NewInternalErrorNoCtx("prepare append")
			if scenario == "prepare_error" {
				app.prepareErr = sentinel
			}
			space := &tableSpace{table: table, tableHandle: ownershipTableHandle{appender: app}}
			err := space.prepareApplyANode(node, offset)
			switch scenario {
			case "schema_error", "borrowed_error":
				require.ErrorContains(t, err, "schema changed")
			case "prepare_error":
				require.ErrorIs(t, err, sentinel)
			case "late_error":
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrOfflineTxnWrite))
				require.Equal(t, 1, app.prepared)
			default:
				require.NoError(t, err)
			}
			require.Equal(t, app.locks, app.unlocks)
			used, _ := pool.Used(false)
			if scenario == "transfer" {
				require.NotSame(t, old, bat.Vecs[schema.PhyAddrKey.Idx])
				require.Equal(t, 1, used)
				require.Zero(t, bat.Vecs[schema.PhyAddrKey.Idx].Length())
			} else {
				require.Same(t, old, bat.Vecs[schema.PhyAddrKey.Idx])
				require.Equal(t, rows, old.Length())
				if offset > 0 {
					require.Equal(t, 1, used)
					require.True(t, old.IsNull(0))
				} else {
					require.Zero(t, used)
				}
			}
			bat.Close()
			used, _ = pool.Used(false)
			require.Zero(t, used)
			pool.Destory()
			require.Zero(t, mp.CurrNB())
		})
	}
}

type extendingAppendOwnershipAppender struct {
	data.ObjectAppender
	meta        *catalog.ObjectEntry
	id          *common.ID
	appendNode  *updates.AppendNode
	nextRow     uint32
	applyOffset uint32
}

type extendingAppendOwnershipTableHandle struct {
	data.TableHandle
	appender data.ObjectAppender
}

func (h extendingAppendOwnershipTableHandle) GetAppender() (data.ObjectAppender, error) {
	return h.appender, nil
}

func (a *extendingAppendOwnershipAppender) GetID() *common.ID    { return a.id }
func (a *extendingAppendOwnershipAppender) GetMeta() any         { return a.meta }
func (*extendingAppendOwnershipAppender) LockFreeze()            {}
func (*extendingAppendOwnershipAppender) UnlockFreeze()          {}
func (*extendingAppendOwnershipAppender) CheckFreeze() bool      { return false }
func (*extendingAppendOwnershipAppender) IsSameColumns(any) bool { return true }
func (*extendingAppendOwnershipAppender) IsAppendable() bool     { return true }
func (*extendingAppendOwnershipAppender) Close()                 {}

func (a *extendingAppendOwnershipAppender) PrepareAppend(_ bool, rows uint32, txn txnif.AsyncTxn) (txnif.AppendNode, bool, uint32, error) {
	count := min(rows, uint32(1))
	created := a.appendNode == nil
	if created {
		a.appendNode = updates.NewAppendNode(txn, a.nextRow, a.nextRow+count, false, nil)
	} else {
		a.appendNode.SetMaxRow(a.nextRow + count)
	}
	a.nextRow += count
	return a.appendNode, created, count, nil
}

func (a *extendingAppendOwnershipAppender) ApplyAppend(bat *containers.Batch, _ txnif.AsyncTxn) (int, error) {
	offset := a.applyOffset
	a.applyOffset += uint32(bat.Length())
	return int(offset), nil
}

func TestPrepareApplyUsesImmutableReservedOffsets(t *testing.T) {
	schema := catalog.MockSchemaAll(4, 3)
	dbEntry := catalog.MockDBEntryWithAccInfo(0, 1)
	tableEntry := catalog.MockTableEntryWithDB(dbEntry, 2)

	mp := mpool.MustNewZero()
	pool := containers.NewVectorPool(t.Name(), 2, containers.WithMPool(mp), containers.WithFixedSizeRatio(1))
	t.Cleanup(pool.Destory)
	txn := txnbase.NewTxn(nil, &txnbase.NoopTxnStore{}, []byte("append-offset"), types.BuildTS(1, 0), types.TS{})
	store := &txnStore{
		txn:        txn,
		rt:         dbutils.NewRuntime(dbutils.WithRuntimeSmallPool(pool)),
		warChecker: newWarChecker(txn, nil),
	}
	table := &txnTable{entry: tableEntry, store: store, txnEntries: newTxnEntries()}
	table.dataTable = newBaseTable(schema, false, table)

	objID := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&objID, false, false, false)
	meta := catalog.MockObjectEntry(tableEntry, stats, false, nil, types.BuildTS(2, 0))
	appender := &extendingAppendOwnershipAppender{meta: meta, id: meta.AsCommonID()}
	space := &tableSpace{table: table, tableHandle: extendingAppendOwnershipTableHandle{appender: appender}}
	bat := containers.NewBatch()
	t.Cleanup(bat.Close)
	for i, typ := range schema.AllTypes() {
		bat.AddVector(schema.ColDefs[i].Name, containers.MakeVector(typ, mp))
	}
	for _, vec := range bat.Vecs {
		vec.Append(nil, true)
		vec.Append(nil, true)
	}
	node := &anode{data: bat, rows: 2}
	require.NoError(t, space.prepareApplyANode(node, 0))
	require.Len(t, space.appends, 2)
	require.Same(t, space.appends[0].anode, space.appends[1].anode)
	require.Equal(t, uint32(0), space.appends[0].destOff)
	require.Equal(t, uint32(1), space.appends[1].destOff)
	infos := node.GetAppends()
	require.Len(t, infos, 2)
	require.Equal(t, uint32(0), infos[0].GetDestOff())
	require.Equal(t, uint32(1), infos[1].GetDestOff())
	space.tableHandle = nil
	require.NoError(t, space.ApplyAppend())
	require.Equal(t, uint32(2), appender.applyOffset)
}
