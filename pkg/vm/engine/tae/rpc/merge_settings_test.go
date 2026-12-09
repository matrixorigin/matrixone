// Copyright 2021 - 2022 Matrix Origin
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

package rpc

import (
	"context"
	"testing"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/merge"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

func TestHandleCommitRejectsInvalidMergeSettings(t *testing.T) {
	ctx := context.Background()
	h := mockTAEHandle(ctx, t, config.WithLongScanAndCKPOpts(nil))
	defer h.HandleClose(ctx)

	_, target := testutil.CreateRelation(t, h.db, testutil.DefaultTestDB, catalog.MockSchema(1, 0), true)
	table := catalog.ToMergeTable(target.GetMeta().(*catalog.TableEntry))
	schema := catalog.NewEmptySchema(pkgcatalog.MO_MERGE_SETTINGS)
	require.NoError(t, schema.AppendCol("account_id", types.T_uint32.ToType()))
	require.NoError(t, schema.AppendPKCol("tid", types.T_uint64.ToType(), 0))
	require.NoError(t, schema.AppendCol("version", types.T_uint32.ToType()))
	require.NoError(t, schema.AppendCol("settings", types.T_json.ToType()))
	require.NoError(t, schema.Finalize(false))
	txn, err := h.db.StartTxn(nil)
	require.NoError(t, err)
	db, err := txn.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	rel, err := db.CreateRelation(schema)
	require.NoError(t, err)
	settingsTableID := rel.ID()
	require.NoError(t, txn.Commit(ctx))

	writeSetting := func(version uint32, setting *merge.MergeSettings) error {
		t.Helper()
		bat := batch.New([]string{"account_id", "tid", "version", "settings"})
		defer bat.Clean(h.m)
		bat.Vecs[0] = vector.NewVec(types.T_uint32.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_uint64.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_uint32.ToType())
		bat.Vecs[3] = vector.NewVec(types.T_json.ToType())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], uint32(0), false, h.m))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], table.ID(), false, h.m))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], version, false, h.m))
		encoded, err := types.ParseStringToByteJson(setting.String())
		require.NoError(t, err)
		require.NoError(t, vector.AppendByteJson(bat.Vecs[3], encoded, false, h.m))
		bat.SetRowCount(1)

		entry, err := makePBEntry(INSERT, pkgcatalog.MO_CATALOG_ID, settingsTableID,
			pkgcatalog.MO_CATALOG, pkgcatalog.MO_MERGE_SETTINGS, "", bat)
		require.NoError(t, err)
		payload, err := (&api.PrecommitWriteCmd{EntryList: []*api.Entry{entry}}).MarshalBinary()
		require.NoError(t, err)
		_, err = h.HandleCommit(ctx, mock1PCTxn(h.db), nil, &txnpb.TxnCommitRequest{
			Payload: []*txnpb.TxnRequest{{CNRequest: &txnpb.CNOpRequest{
				OpCode: uint32(api.OpCode_OpPreCommit), Payload: payload,
			}}},
		})
		return err
	}

	valid := merge.DefaultMergeSettings.Clone()
	valid.L0MaxCountStart = 58
	require.NoError(t, writeSetting(merge.MergeSettingsVersion_Curr, valid))
	want, err := valid.ToMMsgTaskTrigger()
	require.NoError(t, err)
	current, err := h.db.MergeScheduler.Query(ctx, table)
	require.NoError(t, err)
	require.Equal(t, want.String(), current.BaseTrigger)

	require.ErrorContains(t, writeSetting(merge.MergeSettingsVersion_Curr+1, valid), "unknown merge settings version")
	invalid := valid.Clone()
	invalid.L0MaxCountDecayControl = nil
	require.ErrorContains(t, writeSetting(merge.MergeSettingsVersion_Curr, invalid), "decay control")
	current, err = h.db.MergeScheduler.Query(ctx, table)
	require.NoError(t, err)
	require.Equal(t, want.String(), current.BaseTrigger)

	source := merge.TNCatalogEventSource{Catalog: h.db.Catalog, TxnManager: h.db.TxnMgr}
	persisted, release, _, err := source.GetMergeSettingsBatchFn()(ctx)
	require.NoError(t, err)
	require.NotNil(t, release)
	defer release()
	require.Equal(t, 1, persisted.RowCount())
	require.Equal(t, table.ID(), vector.GetFixedAtNoTypeCheck[uint64](persisted.Vecs[1], 0))
	got, err := merge.DecodeMergeSettings(merge.MergeSettingsVersion_Curr, persisted.Vecs[3].GetBytesAt(0))
	require.NoError(t, err)
	require.Equal(t, valid, got)
}
