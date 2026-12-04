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

package table_function

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func TestTableChangesCallPropagatesCollectionAndCloseErrors(t *testing.T) {
	sentinel := errors.New("change stream unavailable")
	for _, stage := range []string{"collect", "close"} {
		t.Run(stage, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProc(t)
			defer proc.Free()
			tf := &TableFunction{
				Attrs: []string{"id"},
				ctr:   container{retSchema: []types.Type{types.T_int64.ToType()}},
			}
			state := &tableChangesState{
				batch: tf.createResultBatch(), relation: mock_frontend.NewMockRelation(ctrl),
			}
			defer state.free(tf, proc, false, nil)
			if stage == "collect" {
				state.relation.(*mock_frontend.MockRelation).EXPECT().CollectChanges(
					gomock.Any(), types.TS{}, types.TS{}, false, proc.Mp(),
				).DoAndReturn(func(ctx context.Context, _, _ types.TS, _ bool, _ *mpool.MPool) (engine.ChangesHandle, error) {
					require.Equal(t, engine.SnapshotReadPolicyVisibleState, engine.SnapshotReadPolicyFromContext(ctx))
					require.False(t, engine.ChangeRangeLimitFromContext(ctx).Enabled())
					return nil, sentinel
				})
			} else {
				handle := mock_frontend.NewMockChangesHandle(ctrl)
				state.handle = handle
				handle.EXPECT().Next(gomock.Any(), proc.Mp()).Return(
					nil, nil, engine.ChangesHandle_Tail_done, nil)
				handle.EXPECT().Close().Return(sentinel)
			}
			_, err := state.call(tf, proc)
			require.ErrorIs(t, err, sentinel)
			require.Nil(t, state.handle, "a failed close must not retain the handle")
		})
	}
}

func TestTableChangesCallReleasesBatchesWhenMaterializationFails(t *testing.T) {
	for _, stage := range []string{"insert", "delete"} {
		t.Run(stage, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProc(t)
			defer proc.Free()
			tf := &TableFunction{
				Attrs: []string{"missing"},
				ctr:   container{retSchema: []types.Type{types.T_int64.ToType()}},
			}
			handle := mock_frontend.NewMockChangesHandle(ctrl)
			state := &tableChangesState{
				batch: tf.createResultBatch(), handle: handle,
				tableDef: &plan.TableDef{
					Name2ColIndex: map[string]int32{},
					Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
				},
			}
			defer state.free(tf, proc, false, nil)
			handle.EXPECT().Close().Return(nil)
			var data, tombstone *batch.Batch
			if stage == "insert" {
				data = batch.NewWithSize(2)
				data.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
				data.Vecs[1] = vector.NewVec(types.T_TS.ToType())
				require.NoError(t, vector.AppendBytes(data.Vecs[0], bytes.Repeat([]byte("x"), 1024), false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(data.Vecs[1], types.BuildTS(10, 0), false, proc.Mp()))
				data.SetRowCount(1)
			} else {
				tombstone = batch.NewWithSize(2)
				tombstone.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
				tombstone.Vecs[1] = vector.NewVec(types.T_TS.ToType())
				require.NoError(t, vector.AppendBytes(tombstone.Vecs[0], bytes.Repeat([]byte("x"), 1024), false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(tombstone.Vecs[1], types.BuildTS(10, 0), false, proc.Mp()))
				tombstone.SetRowCount(1)
			}
			source := data
			if source == nil {
				source = tombstone
			}
			require.NotEmpty(t, source.Vecs)
			handle.EXPECT().Next(gomock.Any(), proc.Mp()).Return(
				data, tombstone, engine.ChangesHandle_Tail_done, nil)
			_, err := state.call(tf, proc)
			require.ErrorContains(t, err, "source column \"missing\" not found")
			require.Nil(t, source.Vecs,
				"a failed materialization must release the source batch")
		})
	}
}

func TestTableChangesStartPropagatesSourceAndSchemaFailures(t *testing.T) {
	sentinel := errors.New("source metadata unavailable")
	for _, stage := range []string{"database", "relation", "runtime validation", "schema snapshot", "account key"} {
		t.Run(stage, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProc(t)
			defer proc.Free()
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			relation := mock_frontend.NewMockRelation(ctrl)
			txn.EXPECT().SnapshotTS().Return(types.BuildTS(100, 0).ToTimestamp()).AnyTimes()
			proc.Base.TxnOperator = txn
			proc.Ctx = context.WithValue(defines.AttachAccountId(proc.Ctx, 7), defines.EngineKey{}, engine.Engine(eng))
			args := make([]*vector.Vector, 4)
			for i, value := range []string{"db", "t", "", "90-0"} {
				args[i] = vector.NewVec(types.T_varchar.ToType())
				require.NoError(t, vector.AppendBytes(args[i], []byte(value), false, proc.Mp()))
				defer args[i].Free(proc.Mp())
			}
			tf := &TableFunction{
				Attrs: []string{"id"},
				ctr:   container{argVecs: args, retSchema: []types.Type{types.T_int64.ToType()}},
			}
			if stage == "account key" {
				tf.Params = []byte{1}
			}
			state := &tableChangesState{accountColumnIdx: -1}
			defer state.free(tf, proc, false, nil)
			if stage == "database" {
				eng.EXPECT().Database(gomock.Any(), "db", txn).Return(nil, sentinel)
			} else {
				eng.EXPECT().Database(gomock.Any(), "db", txn).Return(db, nil)
				if stage == "relation" {
					db.EXPECT().Relation(gomock.Any(), "t", nil).Return(nil, sentinel)
				} else {
					db.EXPECT().Relation(gomock.Any(), "t", nil).Return(relation, nil)
					tableDef := &plan.TableDef{
						TblId: 42, TableType: catalog.SystemOrdinaryRel,
						Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
					}
					if stage == "runtime validation" {
						tableDef.TableType = catalog.SystemViewRel
					}
					if stage == "account key" {
						tableDef.TableType = catalog.SystemClusterRel
						tableDef.Pkey.Names = []string{"account_id"}
					}
					relation.EXPECT().CopyTableDef(gomock.Any()).Return(tableDef)
					if stage == "schema snapshot" {
						txn.EXPECT().CloneSnapshotOp(types.BuildTS(90, 0).ToTimestamp()).Return(txn)
						eng.EXPECT().Database(gomock.Any(), "db", txn).Return(nil, sentinel)
					} else if stage == "account key" {
						txn.EXPECT().CloneSnapshotOp(types.BuildTS(90, 0).ToTimestamp()).Return(txn)
						eng.EXPECT().Database(gomock.Any(), "db", txn).Return(db, nil)
						db.EXPECT().Relation(gomock.Any(), "t", nil).Return(relation, nil)
						relation.EXPECT().CopyTableDef(gomock.Any()).Return(tableDef)
					}
				}
			}
			err := state.start(tf, proc, 0, nil)
			if stage == "runtime validation" {
				require.ErrorContains(t, err, "does not support table type")
			} else if stage == "account key" {
				require.ErrorContains(t, err, "no account_id column")
			} else {
				require.ErrorIs(t, err, sentinel)
			}
		})
	}
}
