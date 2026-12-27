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

package cdc

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestChangeBatchSnapshotShortColumn(t *testing.T) {
	mp := newBuilderTestMPool(t)
	def := makeCDCEvolvedCompositePKTableDef()
	builder, err := NewCDCStatementBuilder("db1", "t_cpk", def, 4096, false, omitGeneratedContractFor(def))
	require.NoError(t, err)
	bat := makeCDCEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 7}, {2, 20, 8}}, types.BuildTS(20, 0))
	defer bat.Clean(mp)

	// The allocated backing buffer still holds 8, but x has no second row.
	// No statement may replicate the stale value or a partially built prefix.
	bat.Vecs[3].SetLength(1)
	sqls, err := builder.BuildInsertSQL(context.Background(), bat, types.BuildTS(10, 0), types.BuildTS(30, 0), nil)
	require.ErrorContains(t, err, "vector 3")
	require.Empty(t, sqls)
}

func TestChangeBatchRejectsPartialDeleteTSBeforeTransfer(t *testing.T) {
	h := newDataProcessorHarness(t, false)
	defer func() { require.Zero(t, h.mp.CurrNB()+h.mp.OnHeapCurrNB()) }()
	defer h.dp.Cleanup()
	ts := types.BuildTS(20, 0)
	data := &ChangeData{
		Type:        ChangeTypeTailWip,
		InsertBatch: buildBatch(t, h.mp, []int32{4}, ts),
		DeleteBatch: buildBatch(t, h.mp, []int32{1, 2, 3}, ts),
	}
	defer data.Clean(h.mp)
	// A scalar timestamp can repeat. A two-row prefix cannot cover three keys.
	data.DeleteBatch.Vecs[1].SetLength(2)
	err := h.dp.ProcessChange(context.Background(), data)
	require.ErrorContains(t, err, "commit-ts")
	require.NotNil(t, data.InsertBatch)
	require.NotNil(t, data.DeleteBatch)
	require.Nil(t, h.dp.insertAtmBatch)
	require.Nil(t, h.dp.deleteAtmBatch)
	require.Empty(t, h.sinker.sinkCallsSnapshot())
}
