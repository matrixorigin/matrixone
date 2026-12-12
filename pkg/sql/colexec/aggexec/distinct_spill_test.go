// Copyright 2026 Matrix Origin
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

package aggexec

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCountDistinctArgumentDrainCommitAndRestore(t *testing.T) {
	mp := mpool.MustNewZero()
	input := testutil.NewInt64Vector(
		5,
		types.T_int64.ToType(),
		mp,
		false,
		nil,
		[]int64{1, 1, 2, 3, 3},
	)
	defer input.Free(mp)
	baseline := mp.CurrNB()

	exec := newCountColumnExec(
		mp,
		AggIdOfCountColumn,
		true,
		[]types.Type{types.T_int64.ToType()},
	)
	restored, ok := AggFuncExec(exec).(ExactCountDistinctSpillState)
	require.True(t, ok)
	require.NoError(t, restored.GroupGrow(2))
	require.NoError(t, restored.BatchFill(
		0,
		[]uint64{1, 1, 1, 2, 2},
		[]*vector.Vector{input},
	))

	drain, err := restored.BeginArgumentDrain(nil)
	require.NoError(t, err)
	require.Equal(t, uint64(3), drain.KeyCount())
	require.Positive(t, drain.RetainedBytes())
	payloads := make(map[int][][]byte)
	require.NoError(t, drain.ForEach(func(group int, payload []byte) error {
		payloads[group] = append(payloads[group], bytes.Clone(payload))
		return nil
	}))
	require.Len(t, payloads[0], 2)
	require.Len(t, payloads[1], 1)
	require.NoError(t, drain.Commit())

	zero, err := restored.Flush()
	require.NoError(t, err)
	require.Equal(t, []int64{0, 0},
		vector.MustFixedColNoTypeCheck[int64](zero[0]))
	zero[0].Free(mp)
	require.NoError(t, restored.AddDistinctCountContribution(1, 5, nil))

	for group, values := range payloads {
		for _, payload := range values {
			require.NoError(t, restored.InsertDistinctArgument(group, payload))
			require.NoError(t, restored.InsertDistinctArgument(group, payload))
		}
	}
	result, err := restored.Flush()
	require.NoError(t, err)
	require.Equal(t, []int64{2, 6},
		vector.MustFixedColNoTypeCheck[int64](result[0]))
	result[0].Free(result[0].MPool())
	restored.Free()
	require.Equal(t, baseline, mp.CurrNB())
}

func TestCountDistinctArgumentDrainUsesCanonicalMembershipKey(t *testing.T) {
	mp := mpool.MustNewZero()
	input := testutil.NewFloat32Vector(
		2,
		types.New(types.T_float32, 10, 2),
		mp,
		false,
		nil,
		[]float32{1.2300001, 1.23},
	)
	defer input.Free(mp)

	exec := newCountColumnExec(
		mp,
		AggIdOfCountColumn,
		true,
		[]types.Type{types.New(types.T_float32, 10, 2)},
	)
	spill := exec.(ExactCountDistinctSpillState)
	require.NoError(t, spill.GroupGrow(1))
	require.NoError(t, spill.BatchFill(
		0, []uint64{1, 1}, []*vector.Vector{input}))

	drain, err := spill.BeginArgumentDrain(nil)
	require.NoError(t, err)
	var payloads [][]byte
	require.NoError(t, drain.ForEach(func(_ int, payload []byte) error {
		payloads = append(payloads, bytes.Clone(payload))
		return nil
	}))
	require.Len(t, payloads, 1)
	require.NoError(t, drain.Commit())
	for _, payload := range payloads {
		require.NoError(t, spill.InsertDistinctArgument(0, payload))
	}
	result, err := spill.Flush()
	require.NoError(t, err)
	require.Equal(t, []int64{1}, vector.MustFixedColNoTypeCheck[int64](result[0]))
	result[0].Free(result[0].MPool())
	exec.Free()
}

func TestCountDistinctArgumentDrainKeepsRepresentative(t *testing.T) {
	mp := mpool.MustNewZero()
	json, err := types.ParseStringToByteJson("1")
	require.NoError(t, err)
	raw, err := types.EncodeJson(json)
	require.NoError(t, err)
	values := vector.NewVec(types.T_json.ToType(), mp)
	require.NoError(t, vector.AppendBytes(values, raw, false, mp))

	exec := newCountColumnExec(
		mp, AggIdOfCountColumn, true, []types.Type{types.T_json.ToType()},
	).(*countColumnExec)
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{values}))

	drain, err := exec.BeginArgumentDrain(nil)
	require.NoError(t, err)
	var membership, representative []byte
	require.NoError(t, drain.ForEachWithRepresentative(
		func(_ int, payload, value []byte) error {
			membership = bytes.Clone(payload)
			representative = bytes.Clone(value)
			return nil
		}))
	require.NotEqual(t, raw, membership)
	require.Equal(t, raw, representative)
	drain.Abort()

	exec.Free()
	values.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestCountDistinctStateRestoresFloatEquivalencePeers(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  types.Type
		data [][]byte
	}{
		{
			name: "float32",
			typ:  types.T_float32.ToType(),
			data: [][]byte{
				types.EncodeFixed(math.Float32frombits(0x7fc00000)),
				types.EncodeFixed(math.Float32frombits(0xffc00001)),
				types.EncodeFixed(float32(math.Copysign(0, -1))),
				types.EncodeFixed(float32(0)),
			},
		},
		{
			name: "float64",
			typ:  types.T_float64.ToType(),
			data: [][]byte{
				types.EncodeFixed(math.Float64frombits(0x7ff8000000000000)),
				types.EncodeFixed(math.Float64frombits(0xfff8000000000001)),
				types.EncodeFixed(math.Copysign(0, -1)),
				types.EncodeFixed(float64(0)),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			exec := newCountColumnExec(
				mp, AggIdOfCountColumn, true, []types.Type{tc.typ},
			).(*countColumnExec)
			require.NoError(t, exec.GroupGrow(1))

			// This is the pre-canonical fixed-width DISTINCT state: every raw
			// spelling is present on the wire, even though the receiver must
			// rebuild SQL-equivalence membership.
			var wire bytes.Buffer
			require.NoError(t, types.WriteInt32(&wire, 1))
			require.NoError(t, types.WriteUint32(&wire, uint32(len(tc.data))))
			for _, value := range tc.data {
				_, err := wire.Write(value)
				require.NoError(t, err)
			}
			_, err := exec.state[0].readState(mp, &wire, &exec.aggInfo)
			require.NoError(t, err)

			result, err := exec.Flush()
			require.NoError(t, err)
			require.Equal(t, []int64{2},
				vector.MustFixedColNoTypeCheck[int64](result[0]))
			result[0].Free(result[0].MPool())
			exec.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// An intermediate DISTINCT state carries each argument with its canonical
// membership key. A payload without that key cannot be restored: guessing the
// key from raw bytes is how a payload could mimic a canonical frame.
func TestCountDistinctRejectsPayloadWithoutCanonicalKey(t *testing.T) {
	mp := mpool.MustNewZero()
	exec := newCountColumnExec(
		mp, AggIdOfCountColumn, true,
		[]types.Type{types.New(types.T_varchar, 16, 0)},
	).(*countColumnExec)
	require.NoError(t, exec.GroupGrow(1))
	var wire bytes.Buffer
	require.NoError(t, types.WriteInt32(&wire, 1))
	require.NoError(t, types.WriteUint32(&wire, 2))
	for _, value := range [][]byte{[]byte("MOCDK1a"), []byte("a")} {
		require.NoError(t, types.WriteInt32(&wire, int32(len(value))))
		_, err := wire.Write(value)
		require.NoError(t, err)
	}
	_, err := exec.state[0].readState(mp, &wire, &exec.aggInfo)
	require.ErrorContains(t, err, "without its canonical key")
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestCountDistinctArgumentDrainAbortKeepsResidentOwner(t *testing.T) {
	mp := mpool.MustNewZero()
	input := testutil.NewInt64Vector(
		3,
		types.T_int64.ToType(),
		mp,
		false,
		nil,
		[]int64{7, 7, 8},
	)
	defer input.Free(mp)
	baseline := mp.CurrNB()

	exec := newCountColumnExec(
		mp,
		AggIdOfCountColumn,
		true,
		[]types.Type{types.T_int64.ToType()},
	)
	spill, ok := exec.(ExactCountDistinctSpillState)
	require.True(t, ok)
	require.NoError(t, spill.GroupGrow(1))
	require.NoError(t, spill.BatchFill(
		0,
		[]uint64{1, 1, 1},
		[]*vector.Vector{input},
	))

	drain, err := spill.BeginArgumentDrain(nil)
	require.NoError(t, err)
	wantErr := errors.New("injected drain failure")
	err = drain.ForEach(func(int, []byte) error { return wantErr })
	require.ErrorIs(t, err, wantErr)
	drain.Abort()

	result, err := spill.Flush()
	require.NoError(t, err)
	require.Equal(t, []int64{2},
		vector.MustFixedColNoTypeCheck[int64](result[0]))
	result[0].Free(result[0].MPool())
	spill.Free()
	require.Equal(t, baseline, mp.CurrNB())
}

func TestCountDistinctDrainCommitFailureKeepsResidentOwner(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(20 << 10)
	require.NoError(t, err)
	allocation, err := NewAllocationAccount(
		account,
		mpool.AllocationOwnerGroup,
		AllocationAccountSites{
			VectorData: 1, VectorArea: 2, ArgumentCount: 5, ArgumentArena: 6,
		},
	)
	require.NoError(t, err)
	exec, err := MakeSingleGroupAgg(
		mp,
		AggIdOfCountColumn,
		true,
		allocation,
		nil,
		types.T_int64.ToType(),
	)
	require.NoError(t, err)
	SyncAggregatorsToChunkSize([]GroupAggFuncExec{exec}, 1)
	require.NoError(t, exec.GroupGrow(1))
	input := testutil.NewInt64Vector(
		1, types.T_int64.ToType(), mp, false, nil, []int64{9})
	require.NoError(t, exec.PreflightBatchFill(
		0, []uint64{1}, []*vector.Vector{input}))
	require.NoError(t, exec.BatchFill(
		0, []uint64{1}, []*vector.Vector{input}))
	spill := exec.(ExactCountDistinctSpillState)
	drain, err := spill.BeginArgumentDrain(allocation)
	require.NoError(t, err)
	err = drain.Commit()
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	drain.Abort()

	result, err := spill.Flush()
	require.NoError(t, err)
	require.Equal(t, []int64{1},
		vector.MustFixedColNoTypeCheck[int64](result[0]))
	result[0].Free(result[0].MPool())
	input.Free(mp)
	spill.Free()
	require.NoError(t, spill.ClearAllocationAccount(allocation))
	finishTestAggregateAllocation(t, registry, account)
	require.Zero(t, mp.CurrNB())
}

func TestCountDistinctSpillStateRejectsInvalidTransitions(t *testing.T) {
	mp := mpool.MustNewZero()
	plain := newCountColumnExec(
		mp, AggIdOfCountColumn, false, []types.Type{types.T_int64.ToType()}).(ExactCountDistinctSpillState)
	require.False(t, plain.SupportsExactCountDistinctSpill())
	_, err := plain.HasDistinctArguments()
	require.Error(t, err)
	_, _, err = plain.DistinctArgumentStats()
	require.Error(t, err)
	_, err = plain.BeginArgumentDrain(nil)
	require.Error(t, err)
	require.Error(t, plain.RehomeDistinctArgumentState(nil))
	require.Error(t, plain.InsertDistinctArgument(0, nil))
	require.Error(t, plain.AddDistinctCountContribution(0, 1, nil))
	plain.Free()

	var nilDrain *countDistinctArgumentDrain
	require.Zero(t, nilDrain.KeyCount())
	require.Zero(t, nilDrain.RetainedBytes())
	require.Error(t, nilDrain.ForEach(func(int, []byte) error { return nil }))
	require.Error(t, nilDrain.Commit())
	nilDrain.Abort()

	exec := newCountColumnExec(
		mp, AggIdOfCountColumn, true, []types.Type{types.T_int64.ToType()}).(ExactCountDistinctSpillState)
	require.NoError(t, exec.GroupGrow(1))
	has, err := exec.HasDistinctArguments()
	require.NoError(t, err)
	require.False(t, has)
	keys, retained, err := exec.DistinctArgumentStats()
	require.NoError(t, err)
	require.Zero(t, keys)
	require.Positive(t, retained)
	require.Error(t, exec.InsertDistinctArgument(-1, nil))
	require.Error(t, exec.InsertDistinctArgument(1, nil))
	require.Error(t, exec.AddDistinctCountContribution(-1, 1, nil))
	require.Error(t, exec.AddDistinctCountContribution(0, math.MaxUint64, nil))
	require.NoError(t, exec.AddDistinctCountContribution(0, math.MaxInt64, nil))
	require.ErrorContains(t, exec.AddDistinctCountContribution(0, 1, nil), "overflow")
	// Fixed-width exact-distinct states accept the canonical payload emitted by
	// their drain.  An arbitrary byte string would violate the type contract;
	// malformed/retyped payloads are rejected before publication.
	value := int64(7)
	require.NoError(t, exec.InsertDistinctArgument(0, types.EncodeInt64(&value)))
	require.ErrorContains(t, exec.RehomeDistinctArgumentState(nil), "non-empty")

	drain, err := exec.BeginArgumentDrain(nil)
	require.NoError(t, err)
	drain.Abort()
	require.Error(t, drain.ForEach(func(int, []byte) error { return nil }))
	require.Error(t, drain.Commit())
	drain.Abort()
	exec.Free()
	require.Zero(t, mp.CurrNB())
}
