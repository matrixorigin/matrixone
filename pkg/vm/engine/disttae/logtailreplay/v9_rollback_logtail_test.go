// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logtailreplay_test

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

func TestV9RollbackSentinelDoesNotReachPartitionState(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	src := batch.NewBatchWithDeletes(3)
	schema := catalog.NewEmptySchema("test")
	require.NoError(t, schema.AppendPKCol("pk", types.T_int64.ToType(), 0))
	require.NoError(t, schema.Finalize(false))
	defer src.Close()

	primaryKeys := vector.NewVec(types.T_int64.ToType(), mp)
	rowIDs := vector.NewVec(types.T_Rowid.ToType(), mp)
	commitTSs := vector.NewVec(types.T_TS.ToType(), mp)
	var blockID types.Blockid
	for row, key := range []int64{42, 7} {
		primaryKeys.MustAppendValue(key, false)
		rowIDs.MustAppendValue(types.NewRowid(&blockID, uint32(row)), false)
		if row == 0 {
			commitTSs.MustAppendValue(txnif.UncommitTS, false)
		} else {
			commitTSs.MustAppendValue(types.BuildTS(5, 0), false)
		}
	}
	src.AddVector(primaryKeys)
	src.AddVector(rowIDs)
	src.AddVector(commitTSs)

	logtailBatch, attrs, err := logtail.DataChangeToLogtailBatch(src, schema)
	require.NoError(t, err)
	require.Equal(t, 1, logtailBatch.Length())
	encoded, err := batch.MarshalVectors(containers.ToCNBatch(logtailBatch).Vecs)
	require.NoError(t, err)

	state := logtailreplay.NewPartitionState("test", false, 42, false)
	packer := types.NewPacker()
	defer packer.Close()
	state.HandleRowsInsert(context.Background(), encoded, attrs, 0, packer, mp)

	packer.Reset()
	abortedKey := readutil.EncodePrimaryKey(int64(42), packer)
	modified, _ := state.PKExistInMemBetween(types.TS{}, txnif.UncommitTS, [][]byte{abortedKey})
	require.False(t, modified)

	packer.Reset()
	liveKey := readutil.EncodePrimaryKey(int64(7), packer)
	modified, _ = state.PKExistInMemBetween(types.TS{}, txnif.UncommitTS, [][]byte{liveKey})
	require.True(t, modified)
}
