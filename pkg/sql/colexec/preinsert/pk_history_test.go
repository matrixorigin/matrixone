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

package preinsert

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

func TestGenAutoIncrColUnavailableHistoryRecovery(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		conflicts            int
		cancelOnConflict     bool
		signal, refreshed    bool
		probeErr, refreshErr error
		want                 uint16
	}{
		{name: "clear"},
		{name: "next_range_after_conflicts", conflicts: 2},
		{name: "cancel_during_conflict", conflicts: 1, cancelOnConflict: true},
		{name: "history_unavailable_after_conflict", conflicts: 1, signal: true, refreshed: true, want: moerr.ErrTxnNeedRetry},
		{name: "ordinary_conflict_keeps_private_cache", conflicts: maxAutoPKProbes, want: moerr.ErrTxnNeedRetry},
		{name: "unavailable_committed", signal: true, refreshed: true, want: moerr.ErrTxnNeedRetry},
		{name: "unavailable_private", signal: true, want: moerr.ErrInternal},
		{name: "refresh_cancelled", signal: true, refreshErr: context.Canceled},
		{name: "current_data_missing", probeErr: moerr.NewFileNotFoundNoCtx("current"), want: moerr.ErrFileNotFound},
		{name: "probe_cancelled", probeErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := min(tc.conflicts+1, maxAutoPKProbes)
			if tc.cancelOnConflict {
				attempts = 1
			}
			ctrl := gomock.NewController(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			op.EXPECT().GetWorkspace().Return(mock_frontend.NewMockWorkspace(ctrl)).Times(attempts)
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 50}).Times(attempts)
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			eng.EXPECT().Database(gomock.Any(), "d", op).Return(db, nil).Times(attempts)
			db.EXPECT().Relation(gomock.Any(), "t", nil).Return(rel, nil).Times(attempts)
			incr := mock_frontend.NewMockAutoIncrementService(ctrl)
			probeErr := tc.probeErr
			if tc.signal {
				probeErr = moerr.NewTxnNeedRetry(context.Background())
				incr.EXPECT().ReloadForPKRetry(gomock.Any(), uint64(42), uint32(3), op).Return(tc.refreshed, tc.refreshErr)
			}
			proc := testutil.NewProc(t)
			ctx, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			proc.Ctx = ctx
			proc.Base.TxnOperator = op
			proc.Base.IncrService = incr
			proc.Base.SessionInfo.StorageEngine = eng
			pre := &PreInsert{HasAutoCol: true, SchemaName: "d", Attrs: []string{"id"}, EstimatedRowCount: 1, TableDef: &plan.TableDef{Name: "t", TblId: 42, AutoIncrEpoch: 3, Cols: []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), AutoIncr: true}}}, Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}}}
			pre.ctr.tblId = 42
			bat := batch.NewWithSize(1)
			defer bat.Clean(proc.Mp())
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(0), true, proc.Mp()))
			bat.SetRowCount(1)
			// Model a cache refill between attempts. Each candidate must be
			// generated from NULL and checked using its own allocation window.
			var generated, checked int
			incr.EXPECT().GetLastAllocateTS(gomock.Any(), uint64(42), uint32(3), op, 0).
				DoAndReturn(func(context.Context, uint64, uint32, client.TxnOperator, int) (timestamp.Timestamp, error) {
					return timestamp.Timestamp{PhysicalTime: int64(10 + min(generated, 1))}, nil
				}).Times(attempts)
			incr.EXPECT().InsertValues(gomock.Any(), uint64(42), uint32(3), op, gomock.Any(), 1, int64(1)).
				DoAndReturn(func(_ context.Context, _ uint64, _ uint32, _ client.TxnOperator, cols []*vector.Vector, _ int, _ int64) (uint64, error) {
					require.Equal(t, checked, generated)
					require.True(t, cols[0].AllNull())
					generated++
					id := int64(6 + generated)
					vector.MustFixedColWithTypeCheck[int64](cols[0])[0] = id
					cols[0].SetNulls(nil)
					return uint64(id), nil
				}).Times(attempts)
			rel.EXPECT().PrimaryKeysMayBeUpserted(gomock.Any(), gomock.Any(), types.BuildTS(50, 0), bat, int32(0)).
				DoAndReturn(func(_ context.Context, from, _ types.TS, b *batch.Batch, _ int32) (bool, error) {
					require.Equal(t, types.BuildTS(int64(10+min(checked, 1)), 0), from)
					checked++
					require.Equal(t, int64(6+checked), vector.MustFixedColWithTypeCheck[int64](b.Vecs[0])[0])
					if tc.cancelOnConflict {
						cancel()
					}
					if checked <= tc.conflicts {
						return true, nil
					}
					return false, probeErr
				}).Times(attempts)
			err := genAutoIncrCol(bat, proc, pre)
			if err != nil {
				require.Zero(t, proc.GetLastInsertID())
			}
			if tc.want != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.want), "%v", err)
			} else if tc.cancelOnConflict || tc.probeErr == context.Canceled || tc.refreshErr == context.Canceled {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
				require.Equal(t, uint64(6+attempts), proc.GetLastInsertID())
			}
		})
	}
}

func TestCanRegenerateAutoPK(t *testing.T) {
	pre := &PreInsert{TableDef: &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{AutoIncr: true}},
			{Name: "other"},
		},
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}},
	}}
	bat := batch.NewWithSize(2)
	bat.SetRowCount(1)
	require.True(t, canRegenerateAutoPK(bat, pre, 0))
	pre.TableDef.Cols[1].Typ.AutoIncr = true
	require.False(t, canRegenerateAutoPK(bat, pre, 0))
	pre.TableDef.Cols[1].Typ.AutoIncr = false
	pre.TableDef.Pkey.Names = []string{"id", "other"}
	require.False(t, canRegenerateAutoPK(bat, pre, 0))
}
