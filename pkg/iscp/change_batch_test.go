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

package iscp

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestChangeBatchAtomicProjection(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB()) }()
	bat := makeEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 7}, {2, 20, 8}}, types.BuildTS(20, 0))
	bat.Vecs[3].SetLength(1)
	a := NewAtomicBatch(mp)
	defer a.Close()
	packer := types.NewPacker()
	defer packer.Close()
	a.Append(packer, bat, 4, 2)
	// The shorter x must not make a projection of the two key columns fail.
	for _, tc := range []struct {
		name   string
		cols   []int
		first  []any
		second []any
	}{
		{"partial", []int{3, 0}, []any{int32(7), int32(1)}, nil},
		{"keys", []int{1, 0}, []any{int32(10), int32(1)}, []any{int32(20), int32(2)}},
		{"prefix", nil, []any{int32(1), int32(10)}, []any{int32(2), int32(20)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			it := a.GetProjectedRowIterator(tc.cols)
			defer it.Close()
			row := make([]any, 2)
			require.True(t, it.Next())
			require.NoError(t, it.Row(context.Background(), row))
			require.Equal(t, tc.first, row)
			require.True(t, it.Next())
			err := it.Row(context.Background(), row)
			if tc.second == nil {
				require.ErrorContains(t, err, "vector 3")
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.second, row)
			}
		})
	}
}

func TestChangeBatchRejectsShortKeyBeforeConsumption(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB()) }()
	bat := makeEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 7}, {2, 20, 8}}, types.BuildTS(20, 0))
	// Iterating the encoded keys alone would silently discard the second row.
	bat.Vecs[2].SetLength(1)
	changes := &scriptedChangesHandle{steps: []struct {
		insert *batch.Batch
		del    *batch.Batch
		hint   engine.ChangesHandle_Hint
	}{{insert: bat, hint: engine.ChangesHandle_Tail_done}}}
	consumer := &recordingISCPConsumer{}
	packer := types.NewPacker()
	defer packer.Close()
	iterCtx := testIterationContext("short_pk")
	runISCPTaskIterationConsumers(context.Background(), nil, iterCtx,
		[]iterationSourceChanges{{tableID: iterCtx.tableID, changes: changes}},
		[]Consumer{consumer}, []*JobStatus{{}}, nil, ISCPDataType_Tail, packer, mp, 4, 2, 1, 0, false, nil)
	require.ErrorContains(t, consumer.err, "primary key")
	require.Empty(t, consumer.rows)
}

func TestChangeBatchSnapshotRowCount(t *testing.T) {
	for _, kind := range []string{"constant", "short"} {
		t.Run(kind, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			defer func() { require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB()) }()
			bat := makeEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 7}, {1, 20, 8}}, types.BuildTS(20, 0))
			defer bat.Clean(mp)
			if kind == "constant" {
				v, err := vector.NewConstFixed(types.T_int32.ToType(), int32(1), 1, mp)
				require.NoError(t, err)
				bat.Vecs[0].Free(mp)
				bat.Vecs[0] = v
			} else {
				bat.Vecs[0].SetLength(1)
			}
			w := &flushEveryRowWriter{neverFull: true}
			c := &IndexConsumer{rowdata: make([]any, 2), sqlWriter: w}
			err := c.sinkSnapshot(context.Background(), nil, &AtomicBatch{Batches: []*batch.Batch{bat}})
			if kind == "constant" {
				require.NoError(t, err)
				require.Equal(t, 2, w.rows)
			} else {
				require.ErrorContains(t, err, "vector 0")
			}
		})
	}
}

func TestChangeBatchIndexCommitTime(t *testing.T) {
	for _, kind := range []string{"scalar", "constant", "per-row"} {
		t.Run(kind, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			defer func() { require.Zero(t, mp.CurrNB()+mp.OnHeapCurrNB()) }()
			first, second := types.BuildTS(20, 0), types.BuildTS(20, 0)
			bat := makeEvolvedCompositePKInsertBatch(t, mp, [][3]int32{{1, 10, 7}, {2, 20, 8}}, first)
			switch kind {
			case "scalar":
				bat.Vecs[4].SetLength(1)
			case "constant":
				v, err := vector.NewConstFixed(types.T_TS.ToType(), first, 2, mp)
				require.NoError(t, err)
				bat.Vecs[4].Free(mp)
				bat.Vecs[4] = v
			case "per-row":
				second = types.BuildTS(21, 0)
				require.NoError(t, vector.SetFixedAtNoTypeCheck(bat.Vecs[4], 1, second))
			}
			require.NoError(t, validateAtomicBatchColIndices(bat, 4, 2))
			a := NewAtomicBatch(mp)
			defer a.Close()
			packer := types.NewPacker()
			defer packer.Close()
			a.Append(packer, bat, 4, 2)
			// The index consumer reads the entire insert, including commit-ts.
			w := &flushEveryRowWriter{neverFull: true}
			c := &IndexConsumer{rowdata: make([]any, len(bat.Vecs)), sqlWriter: w}
			it := a.GetRowIterator().(*atomicBatchRowIter)
			defer it.Close()
			for i, want := range []types.TS{first, second} {
				require.True(t, it.Next())
				require.Equal(t, want, it.Item().Ts)
				require.NoError(t, c.sinkInsert(t.Context(), nil, it))
				require.Equal(t, int32(i+1), c.rowdata[0])
				require.Equal(t, want, c.rowdata[4])
			}
			require.False(t, it.Next())
			require.NoError(t, c.sinkSnapshot(t.Context(), nil, a))
			require.Equal(t, second, c.rowdata[4])
			require.Equal(t, 4, w.rows)
		})
	}
}
