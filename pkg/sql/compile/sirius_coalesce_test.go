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

package compile

import (
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

var siriusCoalesceColumns = []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_int64)}}, {Type: planpb.Type{Id: int32(types.T_varchar)}}}

// siriusCoalesceBatch builds rows of (int64, varchar); a nil string is NULL.
func siriusCoalesceBatch(t *testing.T, mp *mpool.MPool, ints []int64, nullInt map[int]bool, strs []*string) *batch.Batch {
	bat := batch.NewWithSize(2)
	t.Cleanup(func() { bat.Clean(mp) })
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	for i, n := range ints {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], n, nullInt[i], mp))
		value, null := []byte(nil), strs[i] == nil
		if !null {
			value = []byte(*strs[i])
		}
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], value, null, mp))
	}
	bat.SetRowCount(len(ints))
	return bat
}

func siriusUint32s(data []byte) []uint32 {
	out := make([]uint32, len(data)/4)
	for i := range out {
		out[i] = binary.LittleEndian.Uint32(data[i*4:])
	}
	return out
}

func TestSiriusCoalescerConcatenatesRowsInNativeLayout(t *testing.T) {
	proc := testutil.NewProcess(t)
	long := strings.Repeat("y", 40)
	a, b, c := "a", long, ""
	first := siriusCoalesceBatch(t, proc.Mp(), []int64{1, 2}, nil, []*string{&a, nil})
	second := siriusCoalesceBatch(t, proc.Mp(), []int64{3, 4, 5}, map[int]bool{1: true}, []*string{&b, &c, &a})
	recorder := &siriusBatchRecorder{}
	inputs := proc.Mp().CurrNB()
	coalescer := newSiriusCoalescer(proc.Mp(), 1, siriusCoalesceColumns, false)
	require.NoError(t, coalescer.add(t.Context(), recorder, first))
	require.NoError(t, coalescer.add(t.Context(), recorder, second))
	require.Zero(t, recorder.acquired, "small batches wait for the target")
	require.Greater(t, proc.Mp().CurrNB(), inputs, "buffered rows are charged to the statement mpool")
	require.NoError(t, coalescer.flush(t.Context(), recorder))
	require.Equal(t, 1, recorder.published)
	require.Equal(t, 1, recorder.released)
	require.Equal(t, uint32(5), recorder.rows)

	ints := recorder.vectors[0]
	require.Equal(t, uint32(0), ints.Class)
	for i, want := range []int64{1, 2, 3} {
		require.Equal(t, want, int64(binary.LittleEndian.Uint64(ints.Data[i*8:])))
	}
	require.Len(t, ints.Data, 5*8)
	// The first batch had no NULLs: its rows stay valid in the late bitmap.
	require.Equal(t, []byte{1 << 3, 0, 0, 0, 0, 0, 0, 0}, ints.Nulls, "whole native words")

	strs := recorder.vectors[1]
	require.Equal(t, uint32(siriusVectorStringOffsets), strs.Class)
	require.Equal(t, []uint32{0, 1, 1, 41, 41, 42}, siriusUint32s(strs.Data))
	require.Equal(t, []byte("a"+long+"a"), strs.Area)
	require.Equal(t, []byte{1 << 1, 0, 0, 0, 0, 0, 0, 0}, strs.Nulls)
	require.Equal(t, uint64(5*8+8+6*4+42+8), recorder.capacity, "the lease is sized for the payload")

	// The buffer is empty again and keeps working after a flush.
	require.NoError(t, coalescer.flush(t.Context(), recorder))
	require.Equal(t, 1, recorder.published, "an empty buffer publishes nothing")
	require.NoError(t, coalescer.add(t.Context(), recorder, first))
	require.NoError(t, coalescer.flush(t.Context(), recorder))
	require.Equal(t, uint32(2), recorder.rows)
	require.Nil(t, recorder.vectors[0].Nulls)
	require.Equal(t, []uint32{0, 1, 1}, siriusUint32s(recorder.vectors[1].Data))
	coalescer.free()
	require.Equal(t, inputs, proc.Mp().CurrNB(), "free returns every buffer")
}

func TestSiriusCoalescerChargesBuffersBeforeCopying(t *testing.T) {
	proc := testutil.NewProcess(t)
	a, b := "a", strings.Repeat("b", 2<<20)
	small := siriusCoalesceBatch(t, proc.Mp(), []int64{1}, nil, []*string{&a})
	big := siriusCoalesceBatch(t, proc.Mp(), []int64{2}, map[int]bool{0: true}, []*string{&b})
	// A capped pool admits the first batch's buffers but not the second's.
	limited, err := mpool.NewMPool("sirius_coalesce_limit", 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	recorder := &siriusBatchRecorder{}
	coalescer := newSiriusCoalescer(limited, 1, siriusCoalesceColumns, false)
	require.NoError(t, coalescer.add(t.Context(), recorder, small))
	charged := limited.CurrNB()
	require.Positive(t, charged)
	require.Error(t, coalescer.add(t.Context(), recorder, big), "a buffer the pool cannot admit fails the add")
	require.Equal(t, 1, coalescer.shards[0].rows, "a failed add leaves the buffered rows intact")
	require.NoError(t, coalescer.flush(t.Context(), recorder))
	require.Equal(t, uint32(1), recorder.rows)
	require.Equal(t, []uint32{0, 1}, siriusUint32s(recorder.vectors[1].Data))
	require.Equal(t, []byte("a"), recorder.vectors[1].Area)
	coalescer.free()
	require.Zero(t, limited.CurrNB())
}

func TestSiriusCoalescerPublishesUnbufferableBatchesDirectly(t *testing.T) {
	proc := testutil.NewProcess(t)
	recorder := &siriusBatchRecorder{}
	coalescer := newSiriusCoalescer(proc.Mp(), 1, siriusCoalesceColumns, false)
	t.Cleanup(coalescer.free)

	huge := strings.Repeat("z", siriusCoalesceTarget)
	big := siriusCoalesceBatch(t, proc.Mp(), []int64{1}, nil, []*string{&huge})
	require.NoError(t, coalescer.add(t.Context(), recorder, big))
	require.Equal(t, 1, recorder.published, "a batch at the target is not copied")
	require.Equal(t, uint32(siriusVectorStringOffsets), recorder.vectors[1].Class)

	constant := siriusCoalesceBatch(t, proc.Mp(), []int64{1, 2}, nil, []*string{&huge, &huge})
	k, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("k"), 2, proc.Mp())
	require.NoError(t, err)
	constant.Vecs[1].Free(proc.Mp())
	constant.Vecs[1] = k
	require.NoError(t, coalescer.add(t.Context(), recorder, constant))
	require.Equal(t, 2, recorder.published, "constants keep their native class")
	require.Equal(t, uint32(1), recorder.vectors[1].Class)

	notNull := []SiriusReadColumn{{Type: planpb.Type{Id: int32(types.T_int64), NotNullable: true}}, siriusCoalesceColumns[1]}
	a := "a"
	withNull := siriusCoalesceBatch(t, proc.Mp(), []int64{1}, map[int]bool{0: true}, []*string{&a})
	require.ErrorContains(t, newSiriusCoalescer(proc.Mp(), 1, notNull, false).add(t.Context(), recorder, withNull), "nonnullable")

	recorder.acquireErr = errors.New("no credit")
	small := siriusCoalesceBatch(t, proc.Mp(), []int64{1}, nil, []*string{&a})
	require.NoError(t, coalescer.add(t.Context(), recorder, small))
	require.ErrorIs(t, coalescer.flush(t.Context(), recorder), recorder.acquireErr)
}

func TestSiriusCoalescerPublishesEveryRowOnceUnderConcurrency(t *testing.T) {
	proc := testutil.NewProcess(t)
	const workers, batches, rows = 8, 40, 500
	var (
		mu     sync.Mutex
		seen   = make(map[int64]int)
		leases int
	)
	recorder := &siriusBatchRecorder{onPublish: func(n uint32, vs []SiriusInputVector) error {
		mu.Lock()
		defer mu.Unlock()
		leases++
		offsets := siriusUint32s(vs[1].Data)
		for i := 0; i < int(n); i++ {
			value := int64(binary.LittleEndian.Uint64(vs[0].Data[i*8:]))
			if string(vs[1].Area[offsets[i]:offsets[i+1]]) != strings.Repeat("s", int(value%7)) {
				return errors.New("string does not belong to its row")
			}
			seen[value]++
		}
		return nil
	}}
	inputs := make([][]*batch.Batch, workers)
	for w := range inputs {
		for b := 0; b < batches; b++ {
			ints, strs := make([]int64, rows), make([]*string, rows)
			for r := range ints {
				ints[r] = int64((w*batches+b)*rows + r)
				s := strings.Repeat("s", int(ints[r]%7))
				strs[r] = &s
			}
			inputs[w] = append(inputs[w], siriusCoalesceBatch(t, proc.Mp(), ints, nil, strs))
		}
	}
	coalescer := newSiriusCoalescer(proc.Mp(), workers, siriusCoalesceColumns, false)
	defer coalescer.free()
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for w := range inputs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, bat := range inputs[w] {
				if errs[w] = coalescer.add(t.Context(), recorder, bat); errs[w] != nil {
					return
				}
			}
		}()
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	require.NoError(t, coalescer.flush(t.Context(), recorder))
	require.Len(t, seen, workers*batches*rows)
	for value, count := range seen {
		require.Equal(t, 1, count, "row %d", value)
	}
	require.Less(t, leases, workers*batches, "batches share leases")
}

func TestEmbeddedSiriusReaderCoalescesParallelScanOutput(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctrl := gomock.NewController(t)
	tx := mock_frontend.NewMockTxnOperator(ctrl)
	tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()

	proc.Base.TxnOperator = tx
	intType := planpb.Type{Id: int32(types.T_int64)}
	definition := &planpb.TableDef{TblId: 7, Version: 3, Name: "t", Cols: []*planpb.ColDef{{Name: "n", Typ: intType}}}
	node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: definition,
		Stats: &planpb.Stats{Outcnt: 6, BlockNum: 16}, ProjectList: []*planpb.Expr{plan2.GetColExpr(intType, 0, 0)},
	}
	readers := []engine.Reader{&siriusCountingReader{}, &siriusCountingReader{}}
	relation := &siriusSpecRelation{readerPathCaptureRelation: &readerPathCaptureRelation{rangesData: readutil.BuildEmptyRelData()}, definition: definition, readers: readers}
	eng := &readerPathCaptureEngine{database: &readerPathCaptureDatabase{relation: relation}}
	spec := siriusReaderSpec{parent: proc, e: eng, addr: "cn:6001", ncpu: 2, txnOffset: 3, node: node,
		columns: []SiriusReadColumn{{Type: intType}}, stringOffsets: true}
	var (
		mu     sync.Mutex
		values []int64
	)
	recorder := &siriusBatchRecorder{onPublish: func(rows uint32, vectors []SiriusInputVector) error {
		mu.Lock()
		defer mu.Unlock()
		for i := range rows {
			values = append(values, int64(binary.LittleEndian.Uint64(vectors[0].Data[int(i)*8:])))
		}
		return nil
	}}
	require.NoError(t, spec.run(t.Context(), recorder))
	require.ElementsMatch(t, []int64{0, 1, 2, 0, 1, 2, 0, 1, 2, 0, 1, 2}, values, "the final flush publishes every buffered row")
	require.LessOrEqual(t, recorder.published, 2, "four reader batches share at most one lease per shard")
	require.Equal(t, recorder.acquired, recorder.released)
	require.Zero(t, proc.Mp().CurrNB())
}
