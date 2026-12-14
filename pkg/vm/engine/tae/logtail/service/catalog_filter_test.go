// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

func TestSessionConfigureLazyCatalogSubscription(t *testing.T) {
	ss := newCatalogTestSession(t)

	req := &logtail.SubscribeRequest{
		Table:                 &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_TABLES_ID},
		LazyCatalog:           true,
		InitialActiveAccounts: []uint32{0, 10},
	}
	require.NoError(t, ss.configureLazyCatalogSubscription(req))
	require.True(t, ss.lazyCatalog.enabled)
	require.True(t, ss.lazyCatalog.activeAccounts.contains(0))
	require.True(t, ss.lazyCatalog.activeAccounts.contains(10))
	require.Nil(t, ss.lazyCatalog.activatingSeqByAccount)

	err := ss.configureLazyCatalogSubscription(&logtail.SubscribeRequest{
		Table:       &api.TableID{DbId: 10, TbId: 20},
		LazyCatalog: true,
	})
	require.Error(t, err)
}

func TestSessionPrepareLazyCatalogPublishWrapsFiltersCatalogRowsByAccount(t *testing.T) {
	ss := newCatalogTestSession(t)
	table := api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_COLUMNS_ID}
	id := MarshalTableID(&table)

	require.False(t, ss.Register(id, table))
	require.NoError(t, ss.configureLazyCatalogSubscription(&logtail.SubscribeRequest{
		Table:                 &table,
		LazyCatalog:           true,
		InitialActiveAccounts: []uint32{0},
	}))
	ss.AdvanceState(id)

	wraps := []wrapLogtail{{
		id: id,
		tail: logtail.TableLogtail{
			Table: &table,
			Ts:    &timestamp.Timestamp{PhysicalTime: 1},
			Commands: []api.Entry{
				mustCatalogColumnInsertEntry(t, []uint32{0}),
				mustCatalogColumnInsertEntry(t, []uint32{10}),
			},
		},
	}}
	filtered, closeCB, err := ss.prepareLazyCatalogPublishWrapsFromIndex(wraps, slices.IndexFunc(wraps, func(w wrapLogtail) bool {
		return catalog.IsLazyCatalogTableID(w.tail.Table.TbId)
	}), nil)
	require.NoError(t, err)
	if closeCB != nil {
		t.Cleanup(closeCB)
	}
	require.Len(t, filtered, 1)
	require.Len(t, filtered[0].tail.Commands, 1)
	require.Equal(t, []uint32{0}, mustAccountIDsFromEntry(t, filtered[0].tail.Commands[0]))
}

func TestActivationReleasesUnfilteredHistoryBeforeHandoff(t *testing.T) {
	table := lazyCatalogTableIDs[2]
	meta := []byte("shared metadata")
	commands := []api.Entry{
		mustCatalogColumnInsertEntry(t, []uint32{0, 10, 20}),
		{EntryType: api.Entry_DataObject, Bat: api.NewEncodedBatch(meta)},
	}
	released := 0
	s := newUnitLogtailServerWithStart(t, &controlledLogtailer{
		tableFn: func(context.Context, api.TableID, timestamp.Timestamp, timestamp.Timestamp) (logtail.TableLogtail, func(), error) {
			return logtail.TableLogtail{Table: &table, Commands: commands}, func() {
				released++
				clear(meta)
			}, nil
		},
	}, false)
	tail, release, err := s.pullTableLogtail(t.Context(), table, timestamp.Timestamp{}, timestamp.Timestamp{PhysicalTime: 3}, newLazyCatalogAllowedAccounts(10))
	require.NoError(t, err)
	require.Equal(t, 1, released)
	require.Len(t, tail.Commands, 2)
	require.Equal(t, []uint32{10}, mustAccountIDsFromEntry(t, tail.Commands[0]))
	require.Equal(t, "shared metadata", string(tail.Commands[1].Bat.Bytes()))
	closeCallbacks(release)
	require.Equal(t, 1, released)
}

func TestFilterLazyCatalogSubscribeRowsInTailCopiesMixedInsertEntry(t *testing.T) {
	filtered, closeCB, err := filterLazyCatalogPulledTail(logtail.TableLogtail{
		Table:       &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_COLUMNS_ID},
		CkpLocation: "ckp:should-be-preserved",
		Commands: []api.Entry{
			mustCatalogColumnInsertEntry(t, []uint32{0, 10, 20}),
		},
	}, newLazyCatalogAllowedAccounts(10))
	require.NoError(t, err)
	require.NotNil(t, closeCB)
	if closeCB != nil {
		t.Cleanup(closeCB)
	}
	// CkpLocation is preserved so the CN can load checkpoint data into
	// partition state; account filtering happens at the SQL replay layer.
	require.Equal(t, "ckp:should-be-preserved", filtered.CkpLocation)
	require.Len(t, filtered.Commands, 1)
	require.Equal(t, []uint32{10}, mustAccountIDsFromEntry(t, filtered.Commands[0]))
}

func TestLazyCatalogPublishSplitsMixedAccountEntries(t *testing.T) {
	for _, kind := range []api.Entry_EntryType{api.Entry_Insert, api.Entry_Update, api.Entry_Delete} {
		t.Run(kind.String(), func(t *testing.T) {
			entry := mustCatalogColumnInsertEntry(t, []uint32{0, 10, 20, 10})
			entry.EntryType = kind
			accounts := mustAccountIDsFromEntry
			if kind == api.Entry_Delete {
				entry = mustCatalogTableDeleteEntry(t, []uint32{0, 10, 20, 10})
				accounts = mustCPKeyAccountsFromEntry
			}
			tail := logtail.TableLogtail{
				Table:    &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: entry.TableId},
				Commands: []api.Entry{entry},
			}
			baseline := lazyCatalogSubscribeFilterMP.CurrNB() + lazyCatalogSubscribeFilterMP.OnHeapCurrNB()
			filtered, changed, closeCB, err := filterLazyCatalogPublishRowsInTail(tail,
				newLazyCatalogAllowedAccounts(10, 20), nil)
			require.NoError(t, err)
			if closeCB != nil {
				t.Cleanup(func() {
					closeCB()
					require.Equal(t, baseline, lazyCatalogSubscribeFilterMP.CurrNB()+lazyCatalogSubscribeFilterMP.OnHeapCurrNB())
				})
			}
			require.True(t, changed)
			require.Len(t, filtered.Commands, 2)
			require.Equal(t, []uint32{10, 10}, accounts(t, filtered.Commands[0]))
			require.Equal(t, []uint32{20}, accounts(t, filtered.Commands[1]))
			require.Equal(t, []uint32{0, 10, 20, 10}, accounts(t, entry), "shared source must remain unchanged")

			budget := &catalogBufferBudget{limit: 1 << 20}
			w := &activationWindow{buffer: &catalogDeltaBuffer{budget: budget}}
			defer w.discard()
			tail.Commands = append(tail.Commands, api.Entry{EntryType: api.Entry_TombstoneObject})
			live, _, release, err := filterLazyCatalogPublishRowsInTail(tail, newLazyCatalogAllowedAccounts(20), activationWindows{10: w})
			require.NoError(t, err)
			require.Len(t, live.Commands, 2)
			require.Equal(t, []uint32{20}, accounts(t, live.Commands[0]))
			require.Equal(t, api.Entry_TombstoneObject, live.Commands[1].EntryType)
			closeCallbacks(release)
			staged := w.buffer.tails[lazyCatalogTableCount:]
			require.Len(t, staged, 1)
			require.Len(t, staged[0].Commands, 2)
			require.Equal(t, []uint32{10, 10}, accounts(t, staged[0].Commands[0]))
			require.Equal(t, api.Entry_TombstoneObject, staged[0].Commands[1].EntryType)
		})
	}
}

type observedCatalogBatch struct {
	api.EncodedBatch
	beforeEncode func()
}

func (b observedCatalogBatch) EncodeTo(dst []byte) error {
	b.beforeEncode()
	_, err := b.MarshalTo(dst)
	return err
}

func catalogFilterPoolBytes() int64 {
	return lazyCatalogSubscribeFilterMP.CurrNB() + lazyCatalogSubscribeFilterMP.OnHeapCurrNB()
}

func TestLazyCatalogPublishReleasesDiscardedCopiesBeforeNextCommand(t *testing.T) {
	mixed := mustCatalogColumnInsertEntry(t, []uint32{10, 11})
	live := mustCatalogColumnInsertEntry(t, []uint32{20, 11})
	for _, tc := range []struct {
		name     string
		headroom int64
	}{{"estimate", 0}, {"reservation", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			budget := &catalogBufferBudget{limit: 1 << 20}
			w := &activationWindow{buffer: &catalogDeltaBuffer{budget: budget}}
			t.Cleanup(w.discard)
			base := catalogFilterPoolBytes()
			beforeReject, afterReject := int64(-1), int64(-1)
			var estimateAllowed bool
			rejected := mixed
			rejected.TableName += "x" // Same batch estimate, larger actual reservation.
			rejected.Bat = api.NewBorrowedEncodedBatch(observedCatalogBatch{mixed.Bat, func() {
				beforeReject = catalogFilterPoolBytes()
				// At the watermark the estimate fails. One byte below it the
				// estimate passes, but the larger reservation fails after Union.
				budget.limit = budget.used.Load() + tc.headroom
				estimateAllowed = budget.allows(int64(mixed.Bat.Len()) / 2)
			}}, mixed.Bat.Len())
			next := live
			next.Bat = api.NewBorrowedEncodedBatch(observedCatalogBatch{live.Bat, func() {
				afterReject = catalogFilterPoolBytes()
			}}, live.Bat.Len())
			tail := logtail.TableLogtail{Commands: []api.Entry{mixed, rejected, next}}
			out, _, release, err := filterLazyCatalogPublishRowsInTail(tail,
				newLazyCatalogAllowedAccounts(20), activationWindows{10: w})
			require.NoError(t, err)
			t.Cleanup(func() {
				closeCallbacks(release)
				require.Equal(t, base, catalogFilterPoolBytes())
			})
			require.Equal(t, tc.headroom != 0, estimateAllowed)
			require.Greater(t, beforeReject, base, "the earlier staged copy must still be owned")
			require.Equal(t, base, afterReject, "no discarded copy should reach the next command")
			require.Nil(t, w.buffer)
			require.Zero(t, budget.used.Load())
			require.Len(t, out.Commands, 1)
			require.Equal(t, []uint32{20}, mustAccountIDsFromEntry(t, out.Commands[0]))
			require.Greater(t, catalogFilterPoolBytes(), base, "the live copy belongs to the caller")
		})
	}
}

func TestLazyCatalogPublishReleasesEachWindowAfterAppendCopy(t *testing.T) {
	mixed := mustCatalogColumnInsertEntry(t, []uint32{10, 20, 30})
	var duringCopy []int64
	// Object metadata is staged in both windows, so its encoder observes
	// both appendCopy calls regardless of window iteration order.
	object := api.Entry{EntryType: api.Entry_DataObject, Bat: api.NewBorrowedEncodedBatch(
		observedCatalogBatch{mixed.Bat, func() { duringCopy = append(duringCopy, catalogFilterPoolBytes()) }}, mixed.Bat.Len())}
	windows := make(activationWindows)
	for _, id := range []uint32{10, 20} {
		w := &activationWindow{buffer: &catalogDeltaBuffer{budget: &catalogBufferBudget{limit: 1 << 20}}}
		t.Cleanup(w.discard)
		windows[id] = w
	}
	base := catalogFilterPoolBytes()
	tail := logtail.TableLogtail{Commands: []api.Entry{mixed, object}}
	out, _, release, err := filterLazyCatalogPublishRowsInTail(tail, newLazyCatalogAllowedAccounts(30), windows)
	require.NoError(t, err)
	t.Cleanup(func() {
		closeCallbacks(release)
		require.Equal(t, base, catalogFilterPoolBytes())
	})
	require.Len(t, duringCopy, 2)
	require.Greater(t, duringCopy[0], duringCopy[1], "the first window's copy must already be released")
	require.Greater(t, duringCopy[1], catalogFilterPoolBytes(), "the last window's copy must be released on return")
	for id, w := range windows {
		require.NotNil(t, w.buffer)
		staged := w.buffer.tails[lazyCatalogTableCount:]
		require.Len(t, staged, 1)
		require.Len(t, staged[0].Commands, 2)
		require.Equal(t, []uint32{id}, mustAccountIDsFromEntry(t, staged[0].Commands[0]))
	}
	require.Len(t, out.Commands, 2)
	require.Equal(t, []uint32{30}, mustAccountIDsFromEntry(t, out.Commands[0]))
}

func TestSessionPrepareLazyCatalogPublishWrapsLeavesNormalTableUntouched(t *testing.T) {
	ss := newCatalogTestSession(t)
	require.NoError(t, ss.configureLazyCatalogSubscription(&logtail.SubscribeRequest{
		Table:                 &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_TABLES_ID},
		LazyCatalog:           true,
		InitialActiveAccounts: []uint32{0},
	}))

	normal := wrapLogtail{
		id: MarshalTableID(&api.TableID{DbId: 10, TbId: 20}),
		tail: logtail.TableLogtail{
			Table: &api.TableID{DbId: 10, TbId: 20},
			Ts:    &timestamp.Timestamp{PhysicalTime: 1},
			Commands: []api.Entry{{
				EntryType: api.Entry_Insert,
			}},
		},
	}

	wraps := []wrapLogtail{normal}
	filtered, closeCB, err := ss.prepareLazyCatalogPublishWrapsFromIndex(wraps, slices.IndexFunc(wraps, func(w wrapLogtail) bool {
		return catalog.IsLazyCatalogTableID(w.tail.Table.TbId)
	}), nil)
	require.NoError(t, err)
	require.Nil(t, closeCB)
	require.Len(t, filtered, 1)
	require.Equal(t, normal.tail.Table.String(), filtered[0].tail.Table.String())
	require.Len(t, filtered[0].tail.Commands, 1)
}

func TestFilterLazyCatalogSubscribeRowsInTailUsesCPKeyForDelete(t *testing.T) {
	filtered, closeCB, err := filterLazyCatalogPulledTail(logtail.TableLogtail{
		Table: &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_TABLES_ID},
		Commands: []api.Entry{
			mustCatalogTableDeleteEntry(t, []uint32{0, 10}),
		},
	}, newLazyCatalogAllowedAccounts(10))
	require.NoError(t, err)
	require.NotNil(t, closeCB)
	if closeCB != nil {
		t.Cleanup(closeCB)
	}
	require.Len(t, filtered.Commands, 1)
	require.Equal(t, []uint32{10}, mustCPKeyAccountsFromEntry(t, filtered.Commands[0]))
}

func TestFilterLazyCatalogPullRetainsObjectMetadata(t *testing.T) {
	tail := logtail.TableLogtail{
		Table: &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_COLUMNS_ID},
		Commands: []api.Entry{
			{EntryType: api.Entry_DataObject},
			mustCatalogColumnInsertEntry(t, []uint32{10, 20}),
			{EntryType: api.Entry_TombstoneObject},
		},
	}
	filtered, release, err := filterLazyCatalogPulledTail(tail, newLazyCatalogAllowedAccounts(10))
	require.NoError(t, err)
	defer closeCallbacks(release)
	require.Len(t, filtered.Commands, 3)
	require.Equal(t, api.Entry_DataObject, filtered.Commands[0].EntryType)
	require.Equal(t, []uint32{10}, mustAccountIDsFromEntry(t, filtered.Commands[1]))
	require.Equal(t, api.Entry_TombstoneObject, filtered.Commands[2].EntryType)
}

func TestCatalogFilterConstantAccountColumn(t *testing.T) {
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	defer bat.Clean(mp)
	v, err := vector.NewConstFixed(types.T_uint32.ToType(), uint32(42), 4, mp)
	require.NoError(t, err)
	bat.Vecs[0] = v
	bat.SetRowCount(4)
	data, err := batch.Encode(bat)
	require.NoError(t, err)
	entry := api.Entry{EntryType: api.Entry_Insert, Attrs: []string{catalog.SystemDBAttr_AccID}, Bat: data}
	for _, id := range []uint32{0, 42} {
		filtered, keep, release, err := filterLazyCatalogSubscribeEntry(entry, newLazyCatalogAllowedAccounts(id))
		defer closeCallbacks(release)
		require.NoError(t, err)
		require.Equal(t, id == 42, keep)
		if keep {
			got, err := catalog.ViewLazyCatalogEntryBatch(filtered)
			require.NoError(t, err)
			require.Equal(t, 4, got.RowCount())
		}
	}
}

func TestCatalogFilterRejectsTruncatedAccountKey(t *testing.T) {
	mp := mpool.MustNewZero()
	p := types.NewPacker()
	defer p.Close()
	p.EncodeUint32(10001)
	key := p.GetBuf()
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	defer bat.Clean(mp)
	require.NoError(t, vector.AppendBytes(bat.Vecs[0], key[:len(key)-1], false, mp))
	bat.SetRowCount(1)
	data, err := batch.Encode(bat)
	require.NoError(t, err)
	tail := logtail.TableLogtail{
		Table: &api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_COLUMNS_ID},
		Commands: []api.Entry{{
			EntryType: api.Entry_Delete,
			Attrs:     []string{catalog.CPrimaryKeyColName},
			Bat:       data,
		}},
	}
	allowed := newLazyCatalogAllowedAccounts(10001)
	pull, release, err := filterLazyCatalogPulledTail(tail, allowed)
	closeCallbacks(release)
	require.Error(t, err)
	require.Empty(t, pull.Commands)
	push, _, release, err := filterLazyCatalogPublishRowsInTail(tail, allowed, nil)
	closeCallbacks(release)
	require.Error(t, err)
	require.Empty(t, push.Commands)
}

func TestFilterLazyCatalogPublishRowsInTailUsesEntryAccountSummary(t *testing.T) {
	table := api.TableID{DbId: catalog.MO_CATALOG_ID, TbId: catalog.MO_COLUMNS_ID}
	entry := api.Entry{
		EntryType:  api.Entry_Insert,
		TableId:    catalog.MO_COLUMNS_ID,
		DatabaseId: catalog.MO_CATALOG_ID,
	}
	catalog.SetLazyCatalogEntryAccountSummary(&entry, 10)

	tail := logtail.TableLogtail{
		Table:    &table,
		Commands: []api.Entry{entry},
	}

	filtered, changed, closeCB, err := filterLazyCatalogPublishRowsInTail(
		tail,
		newLazyCatalogAllowedAccounts(10), nil,
	)
	require.NoError(t, err)
	require.Nil(t, closeCB)
	require.False(t, changed)
	require.True(t, &filtered.Commands[0] == &tail.Commands[0])

	filtered, changed, closeCB, err = filterLazyCatalogPublishRowsInTail(
		tail,
		newLazyCatalogAllowedAccounts(20), nil,
	)
	require.NoError(t, err)
	require.Nil(t, closeCB)
	require.True(t, changed)
	require.Empty(t, filtered.Commands)
}

func newCatalogTestSession(t *testing.T) *Session {
	t.Helper()
	session := NewSession(
		context.Background(),
		mockMOLogger(),
		NewLogtailResponsePool(),
		mockSessionErrorNotifier(logutil.GetGlobalLogger()),
		mockMorpcStream(&normalStream{}, 1, 1024),
		time.Second,
		time.Second,
		time.Second,
		time.Second,
	)
	t.Cleanup(session.PostClean)
	return session
}

func mustCatalogColumnInsertEntry(t *testing.T, accountIDs []uint32) api.Entry {
	t.Helper()
	mp := mpool.MustNew("catalog-filter-columns")
	packer := types.NewPacker()
	defer packer.Close()
	typ := types.T_int64.ToType()
	typEncoded, err := types.Encode(&typ)
	require.NoError(t, err)

	cols := make([]catalog.Column, 0, len(accountIDs))
	for i, accountID := range accountIDs {
		cols = append(cols, catalog.Column{
			AccountId:    accountID,
			DatabaseId:   uint64(100 + i),
			DatabaseName: "db",
			TableId:      uint64(200 + i),
			TableName:    "tbl",
			Name:         string(rune('a' + i)),
			Num:          int32(i),
			Typ:          typEncoded,
			TypLen:       int32(len(typEncoded)),
		})
	}

	bat, err := catalog.GenCreateColumnTuples(cols, mp, packer)
	require.NoError(t, err)
	t.Cleanup(func() { bat.Clean(mp) })

	pbBat, err := batch.Encode(bat)
	require.NoError(t, err)
	return api.Entry{
		EntryType:  api.Entry_Insert,
		TableId:    catalog.MO_COLUMNS_ID,
		DatabaseId: catalog.MO_CATALOG_ID,
		Attrs:      catalog.MoColumnsSchema,
		Bat:        pbBat,
	}
}

func mustCatalogTableDeleteEntry(t *testing.T, accountIDs []uint32) api.Entry {
	t.Helper()
	mp := mpool.MustNew("catalog-filter-delete")
	packer := types.NewPacker()
	defer packer.Close()

	var batAcc *batch.Batch
	for i, accountID := range accountIDs {
		bat, err := catalog.GenDropTableTuple(
			types.RandomRowid(),
			accountID,
			uint64(200+i),
			uint64(100+i),
			"tbl",
			"db",
			mp,
			packer,
		)
		require.NoError(t, err)
		if batAcc == nil {
			batAcc = bat
			continue
		}
		require.NoError(t, batAcc.UnionOne(bat, 0, mp))
		bat.Clean(mp)
	}
	t.Cleanup(func() { batAcc.Clean(mp) })

	pbBat, err := batch.Encode(batAcc)
	require.NoError(t, err)
	return api.Entry{
		EntryType:  api.Entry_Delete,
		TableId:    catalog.MO_TABLES_ID,
		DatabaseId: catalog.MO_CATALOG_ID,
		Attrs:      catalog.DropTableTupleAttrs,
		Bat:        pbBat,
	}
}

func mustAccountIDsFromEntry(t *testing.T, entry api.Entry) []uint32 {
	t.Helper()
	bat, err := catalog.ViewLazyCatalogEntryBatch(entry)
	require.NoError(t, err)
	accountIdx := catalog.FindBatchAttrIndex(entry.Attrs, catalog.SystemDBAttr_AccID)
	require.GreaterOrEqual(t, accountIdx, 0)
	return append([]uint32(nil), vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(int32(accountIdx)))...)
}

func mustCPKeyAccountsFromEntry(t *testing.T, entry api.Entry) []uint32 {
	t.Helper()
	bat, err := catalog.ViewLazyCatalogEntryBatch(entry)
	require.NoError(t, err)
	cpkeyIdx := catalog.FindBatchAttrIndex(entry.Attrs, catalog.CPrimaryKeyColName)
	require.GreaterOrEqual(t, cpkeyIdx, 0)

	accounts := make([]uint32, 0, bat.RowCount())
	cpkeyVec := bat.GetVector(int32(cpkeyIdx))
	for row := 0; row < bat.RowCount(); row++ {
		accountID, err := catalog.DecodeLazyCatalogAccountFromCPKey(cpkeyVec.GetBytesAt(row))
		require.NoError(t, err)
		accounts = append(accounts, accountID)
	}
	return accounts
}
