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
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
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
				).Return(nil, sentinel)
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
