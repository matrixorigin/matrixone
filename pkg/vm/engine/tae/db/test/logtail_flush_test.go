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

package test

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

// A flush replaces the rows in memory by a file when it commits. A logtail that
// ends before the flush does not have the new objects, so it must still have
// the rows. Otherwise a CN that subscribes to the table at this time reads a
// table without rows.
func TestLogtailThatEndsBeforeFlush(t *testing.T) {
	t.Run("one object", func(t *testing.T) { testLogtailThatEndsBeforeFlush(t, 100) })
	t.Run("many objects", func(t *testing.T) { testLogtailThatEndsBeforeFlush(t, 4) })
}

func testLogtailThatEndsBeforeFlush(t *testing.T, blockRows uint32) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	schema := catalog.MockSchemaAll(13, 2)
	schema.Extra.BlockMaxRows = blockRows
	schema.Extra.ObjectMaxBlocks = 2
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 30)
	defer bat.Close()
	bats := bat.Split(3)
	tae.CreateRelAndAppend(bats[0], true)

	deleteRow := func(row int) {
		txn, rel := tae.GetRelation()
		filter := handle.NewEQFilter(bat.Vecs[2].GetValue(row))
		require.NoError(t, rel.DeleteByFilter(ctx, filter))
		require.NoError(t, txn.Commit(ctx))
	}
	deleteRow(1)
	txn, rel := tae.GetRelation()
	table := &api.TableID{DbId: rel.GetMeta().(*catalog.TableEntry).GetDB().ID, TbId: rel.ID()}
	middle := tae.TxnMgr.Now()
	require.NoError(t, txn.Commit(ctx))

	// Rows of a transaction that is rolled back stay in the object.
	txn, rel = tae.GetRelation()
	require.NoError(t, rel.Append(ctx, bats[1]))
	require.NoError(t, txn.Rollback(ctx))
	tae.DoAppend(bats[2])
	deleteRow(2)
	last := tae.TxnMgr.Now()

	type rows struct {
		kind  api.Entry_EntryType
		attrs []string
		count int
		vecs  []string
	}
	collect := func(from, to types.TS) (all []rows) {
		resp, closeResp, err := logtail.HandleSyncLogTailReq(ctx, new(dummyCpkGetter), tae.LogtailMgr, tae.Catalog,
			api.SyncLogTailReq{CnHave: totsp(from), CnWant: totsp(to), Table: table}, true)
		if closeResp != nil {
			defer closeResp()
		}
		require.NoError(t, err)
		for _, entry := range resp.Commands {
			if entry.EntryType != api.Entry_Insert && entry.EntryType != api.Entry_Delete {
				continue
			}
			view, err := batch.ViewBinary(entry.Bat.Bytes())
			require.NoError(t, err)
			r := rows{kind: entry.EntryType, attrs: entry.Attrs, count: view.RowCount()}
			for _, vec := range view.Vecs {
				r.vecs = append(r.vecs, vec.String())
			}
			all = append(all, r)
		}
		return all
	}
	ranges := [][2]types.TS{{{}, middle}, {{}, last}, {middle.Next(), last}}
	counts := [][2]int{{10, 1}, {20, 2}, {10, 1}}
	want := make([][]rows, 0, len(ranges))
	for i, r := range ranges {
		got := collect(r[0], r[1])
		require.Len(t, got, 2)
		require.Equal(t, counts[i], [2]int{got[0].count, got[1].count})
		want = append(want, got)
	}

	// The new column is not in the rows and also not in the file.
	txn, rel = tae.GetRelation()
	require.NoError(t, rel.AlterTable(ctx, api.NewAddColumnReq(0, 0, "added", types.NewProtoType(types.T_int32), 13)))
	require.NoError(t, txn.Commit(ctx))
	tae.CompactBlocks(false)

	for i, r := range ranges {
		got := collect(r[0], r[1])
		require.Len(t, got, 2, "range %d", i)
		inserts, columns := &got[0], len(want[i][0].attrs)
		require.Equal(t, "added", inserts.attrs[columns])
		inserts.attrs, inserts.vecs = inserts.attrs[:columns], inserts.vecs[:columns]
		require.Equal(t, want[i], got, "range %d", i)
	}
	// After the flush there are only objects.
	require.Empty(t, collect(types.TS{}, tae.TxnMgr.Now()))
}

// An object is created before its first rows. If it is flushed without rows, there
// is no file, and a logtail that ends before the flush must not look for it.
func TestLogtailThatEndsBeforeFlushOfEmptyObject(t *testing.T) {
	for _, filled := range []bool{true, false} {
		t.Run(map[bool]string{true: "filled", false: "empty"}[filled], func(t *testing.T) {
			ctx := context.Background()
			tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
			defer tae.Close()
			schema := catalog.MockSchemaAll(5, 2)
			tae.BindSchema(schema)
			bat := testutils.MockSchemaBatch(schema, 20)
			defer bat.Close()
			bats := bat.Split(2)
			tae.CreateRelAndAppend(bats[0], true)
			tae.CompactBlocks(false)

			start := tae.TxnMgr.Now()
			txn, rel := tae.GetRelation()
			table := &api.TableID{DbId: rel.GetMeta().(*catalog.TableEntry).GetDB().ID, TbId: rel.ID()}
			object, err := rel.CreateObject(false)
			require.NoError(t, err)
			created := object.GetMeta().(*catalog.ObjectEntry)
			require.NoError(t, object.Close())
			require.NoError(t, txn.Commit(ctx))
			rows := 0
			if filled {
				tae.DoAppend(bats[1])
				rows = bats[1].Length()
			}
			end := tae.TxnMgr.Now()
			require.NoError(t, tae.BGFlusher.ForceFlush(ctx, end))
			flushed := created.GetLatestNode()
			require.True(t, flushed.HasDropCommitted() && flushed.DeletedAt.GT(&end))
			if !filled {
				require.Zero(t, flushed.ObjectStats.BlkCnt())
			}

			resp, closeResp, err := logtail.HandleSyncLogTailReq(ctx, new(dummyCpkGetter), tae.LogtailMgr, tae.Catalog,
				api.SyncLogTailReq{CnHave: totsp(start.Next()), CnWant: totsp(end), Table: table}, true)
			if closeResp != nil {
				defer closeResp()
			}
			require.NoError(t, err)
			got := 0
			for _, entry := range resp.Commands {
				if entry.EntryType != api.Entry_Insert && entry.EntryType != api.Entry_Delete {
					continue
				}
				view, err := batch.ViewBinary(entry.Bat.Bytes())
				require.NoError(t, err)
				got += view.RowCount()
			}
			require.Equal(t, rows, got)
		})
	}
}
