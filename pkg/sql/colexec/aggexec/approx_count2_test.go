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

package aggexec

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"testing"

	hll "github.com/axiomhq/hyperloglog"
	metro "github.com/dgryski/go-metro"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestAccountedHllLazilyActivatesNonNullGroups(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, account, allocation := newTestAggregateAllocation(t)
	exec := testHLLExec(t, mp, AggIdOfApproxCount, types.T_int64.ToType())
	owner := any(exec).(AllocationAccountOwner)
	require.NoError(t, owner.SetAllocationAccount(allocation))
	require.NoError(t, exec.GroupGrow(4))
	baseline := account.Snapshot().Used

	nulls := vector.NewConstNull(types.T_int64.ToType(), 4, mp)
	groups := []uint64{1, 2, 3, 4}
	require.NoError(t,
		exec.PreflightBatchFill(0, groups, []*vector.Vector{nulls}))
	require.Equal(t, baseline, account.Snapshot().Used)
	require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{nulls}))
	for _, state := range exec.state {
		for _, mob := range state.objects {
			require.Nil(t, mob)
		}
	}

	values := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t,
		vector.AppendFixedList(values, []int64{7}, nil, mp))
	require.NoError(t,
		exec.PreflightBatchFill(0, []uint64{2}, []*vector.Vector{values}))
	require.Equal(t, baseline+uint64(hllRegisterCnt), account.Snapshot().Used)
	require.NoError(t,
		exec.BatchFill(0, []uint64{2}, []*vector.Vector{values}))
	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, uint64(0),
		vector.GetFixedAtNoTypeCheck[uint64](results[0], 0))
	require.Equal(t, uint64(1),
		vector.GetFixedAtNoTypeCheck[uint64](results[0], 1))
	for _, result := range results {
		result.Free(result.MPool())
	}
	values.Free(mp)
	nulls.Free(mp)
	exec.Free()
	require.NoError(t, owner.ClearAllocationAccount(allocation))
	finishTestAggregateAllocation(t, registry, account)
	require.Zero(t, mp.CurrNB())
}

func TestAccountedHllPreflightBroadcastsScalarConstPastPhysicalRows(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, account, allocation := newTestAggregateAllocation(t)
	exec := testHLLExec(t, mp, AggIdOfApproxCount, types.T_int64.ToType())
	owner := any(exec).(AllocationAccountOwner)
	require.NoError(t, owner.SetAllocationAccount(allocation))
	require.NoError(t, exec.GroupGrow(1))

	input, err := vector.NewConstFixed(
		types.T_int64.ToType(), int64(7), 1, mp)
	require.NoError(t, err)
	groups := []uint64{1, 1}
	require.NoError(t, exec.PreflightBatchFill(
		3, groups, []*vector.Vector{input}))
	require.NoError(t, exec.BatchFill(
		3, groups, []*vector.Vector{input}))
	results, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, uint64(1),
		vector.GetFixedAtNoTypeCheck[uint64](results[0], 0))
	results[0].Free(results[0].MPool())
	input.Free(mp)
	exec.Free()
	require.NoError(t, owner.ClearAllocationAccount(allocation))
	finishTestAggregateAllocation(t, registry, account)
	require.Zero(t, mp.CurrNB())
}

func TestAccountedHllCanonicalScratchIsReservedBeforeFill(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, account, allocation := newTestAggregateAllocation(t)
	exec := testHLLExec(t, mp, AggIdOfApproxCount, types.T_json.ToType())
	owner := any(exec).(AllocationAccountOwner)
	require.NoError(t, owner.SetAllocationAccount(allocation))
	require.NoError(t, exec.GroupGrow(1))
	baseline := account.Snapshot().Used

	input := vector.NewVec(types.T_json.ToType(), mp)
	require.NoError(t, vector.AppendBytes(
		input, mustHLLJSON(t, "[1,{\"n\":2.0}]"), false, mp))
	require.NoError(t, exec.PreflightBatchFill(
		0, []uint64{1}, []*vector.Vector{input}))
	require.NotNil(t, exec.objectScratch)
	require.Equal(t, baseline+uint64(hllRegisterCnt)+
		uint64(cap(exec.objectScratch)), account.Snapshot().Used)
	require.NoError(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{input}))

	input.Free(mp)
	exec.Free()
	require.NoError(t, owner.ClearAllocationAccount(allocation))
	finishTestAggregateAllocation(t, registry, account)
	require.Zero(t, mp.CurrNB())
}

func TestHllSketchMarshalAndUnmarshalFromReader(t *testing.T) {
	mp := mpool.MustNewZero()
	sketch, err := makeHllSketch(mp, nil)
	require.NoError(t, err)

	hlls := sketch.(*hllSketch)
	hlls.Insert(types.EncodeInt64(ptr(int64(1))))
	hlls.Insert(types.EncodeInt64(ptr(int64(2))))

	data, err := hlls.MarshalBinary()
	require.NoError(t, err)

	restoredMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	restored := restoredMU.(*hllSketch)
	require.NoError(t, restored.UnmarshalBinary(data))
	require.Equal(t, hlls.Estimate(), restored.Estimate())
	require.NoError(t, restored.UnmarshalBinary(canonicalEmptyHLL[:]))
	require.False(t, restored.hasValue)

	readerRestoredMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	readerRestored := readerRestoredMU.(*hllSketch)
	require.NoError(t, readerRestored.UnmarshalFromReader(bytes.NewReader(data)))
	require.Equal(t, hlls.Estimate(), readerRestored.Estimate())

	hlls.Free()
	restored.Free()
	readerRestored.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHllSketchLegacyWireAndEstimateCompatibility(t *testing.T) {
	mp := mpool.MustNewZero()
	legacy := hll.NewNoSparse()
	currentMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	current := currentMU.(*hllSketch)
	defer func() {
		current.Free()
		require.Zero(t, mp.CurrNB())
	}()

	for value := int64(0); value < 10_000; value++ {
		encoded := types.EncodeInt64(&value)
		legacy.Insert(encoded)
		current.Insert(encoded)
	}
	legacyBytes, err := legacy.MarshalBinary()
	require.NoError(t, err)
	currentBytes, err := current.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, hllLegacyVersion, legacyBytes[0])
	require.Equal(t, hllVersion, currentBytes[0])
	require.Equal(t, legacyBytes[1:], currentBytes[1:])
	require.Equal(t, legacy.Estimate(), current.Estimate())

	legacyDecoder := hll.NewNoSparse()
	require.NoError(t, legacyDecoder.UnmarshalBinary(currentBytes))
	require.Equal(t, current.Estimate(), legacyDecoder.Estimate())

	currentDecoderMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	currentDecoder := currentDecoderMU.(*hllSketch)
	defer currentDecoder.Free()
	require.NoError(t, currentDecoder.UnmarshalBinary(legacyBytes))
	require.Equal(t, hllLegacyVersion, currentDecoder.wireVersion)
	require.Equal(t, legacy.Estimate(), currentDecoder.Estimate())
}

func TestHllSketchMergesLegacySparseWire(t *testing.T) {
	mp := mpool.MustNewZero()
	legacy := hll.New()
	for value := int64(0); value < 100; value++ {
		legacy.Insert(types.EncodeInt64(&value))
	}
	legacyBytes, err := legacy.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, byte(1), legacyBytes[3])

	currentMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	current := currentMU.(*hllSketch)
	require.NoError(t, current.mergeBytes(legacyBytes))
	require.Equal(t, legacy.Estimate(), current.Estimate())
	legacySparseCurrent := bytes.Clone(legacyBytes)
	legacySparseCurrent[0] = hllVersion
	require.ErrorContains(t, current.mergeBytes(legacySparseCurrent), "invalid HLL sparse hash version")

	currentNonEmptyMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	currentNonEmpty := currentNonEmptyMU.(*hllSketch)
	currentNonEmpty.Insert(types.EncodeInt64(ptr(int64(101))))
	require.ErrorContains(t, currentNonEmpty.mergeBytes(legacyBytes), "incompatible HLL hash versions")
	currentNonEmpty.Free()
	current.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHllMergeEmptyStatesAreVersionNeutral(t *testing.T) {
	mp := mpool.MustNewZero()
	legacySource := hll.NewNoSparse()
	legacyValue := types.EncodeInt64(ptr(int64(1)))
	legacySource.Insert(legacyValue)
	legacyBytes, err := legacySource.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, hllLegacyVersion, legacyBytes[0])

	currentMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	currentSource := currentMU.(*hllSketch)
	currentSource.Insert(legacyValue)
	currentBytes, err := currentSource.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, hllVersion, currentBytes[0])
	currentSource.Free()

	sparse, err := hll.New().MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, byte(1), sparse[3])
	require.Len(t, sparse, 20)
	sparseLegacy := bytes.Clone(sparse)
	sparseLegacy[0] = hllLegacyVersion
	sparseCurrent := bytes.Clone(sparse)
	sparseCurrent[0] = hllVersion

	emptyDenseLegacy := bytes.Clone(canonicalEmptyHLL[:])
	emptyDenseLegacy[0] = hllLegacyVersion
	emptyDenseCurrent := bytes.Clone(canonicalEmptyHLL[:])
	emptyDenseCurrent[0] = hllVersion

	for _, tc := range []struct {
		name        string
		destination []byte
		empties     [][]byte
		version     byte
	}{
		{
			name:        "legacy destination accepts all empty versions",
			destination: legacyBytes,
			empties:     [][]byte{emptyDenseCurrent, emptyDenseLegacy, sparseCurrent, sparseLegacy},
			version:     hllLegacyVersion,
		},
		{
			name:        "current destination accepts all empty versions",
			destination: currentBytes,
			empties:     [][]byte{emptyDenseLegacy, emptyDenseCurrent, sparseLegacy, sparseCurrent},
			version:     hllVersion,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destinationMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			destination := destinationMU.(*hllSketch)
			defer destination.Free()
			require.NoError(t, destination.UnmarshalBinary(tc.destination))
			want := bytes.Clone(destination.regs)
			for _, empty := range tc.empties {
				require.NoError(t, destination.mergeBytes(empty))
			}
			require.Equal(t, want, destination.regs)
			require.Equal(t, tc.version, destination.effectiveWireVersion())
		})
	}

	empties := [][]byte{emptyDenseLegacy, emptyDenseCurrent, sparseLegacy, sparseCurrent}
	for _, empty := range empties {
		for _, nonEmpty := range [][]byte{legacyBytes, currentBytes} {
			t.Run("empty then non-empty", func(t *testing.T) {
				destinationMU, err := makeHllSketch(mp, nil)
				require.NoError(t, err)
				destination := destinationMU.(*hllSketch)
				defer destination.Free()
				require.NoError(t, destination.mergeBytes(empty))
				require.False(t, destination.hasRegisters())

				require.NoError(t, destination.mergeBytes(nonEmpty))
				expectedMU, err := makeHllSketch(mp, nil)
				require.NoError(t, err)
				expected := expectedMU.(*hllSketch)
				require.NoError(t, expected.UnmarshalBinary(nonEmpty))
				require.Equal(t, expected.regs, destination.regs)
				require.Equal(t, nonEmpty[0], destination.effectiveWireVersion())
				expected.Free()
			})
		}
	}
	require.Zero(t, mp.CurrNB())
}

func TestHllWireVersionValidation(t *testing.T) {
	require.Equal(t, hllVersion, (&hllSketch{}).effectiveWireVersion())
	sketch := &hllSketch{regs: make([]byte, hllRegisterCnt), wireVersion: hllVersion}
	require.Equal(t, hllVersion, sketch.effectiveWireVersion())
	require.ErrorContains(t, sketch.useWireVersion(1), "invalid HLL hash version")
}

func TestHllV4UsesCanonicalTypedValues(t *testing.T) {
	tests := []struct {
		name  string
		typ   types.Type
		left  []byte
		right []byte
	}{
		{
			name: "char-pad-space",
			typ:  types.New(types.T_char, 4, 0),
			left: []byte("a"), right: []byte("a "),
		},
		{
			name:  "json-numeric-encoding",
			typ:   types.T_json.ToType(),
			left:  mustHLLJSON(t, "[1,{\"n\":2.0}]"),
			right: mustHLLJSON(t, "[1.0,{\"n\":2}]"),
		},
		{
			name:  "vector-signed-zero",
			typ:   types.T_array_float32.ToType(),
			left:  types.ArrayToBytes([]float32{1, 0, 3}),
			right: types.ArrayToBytes([]float32{1, float32(math.Copysign(0, -1)), 3}),
		},
		{
			name:  "float32-nan-payload",
			typ:   types.T_float32.ToType(),
			left:  types.EncodeFixed(math.Float32frombits(0x7fc00000)),
			right: types.EncodeFixed(math.Float32frombits(0xffc00001)),
		},
		{
			name:  "float64-nan-payload",
			typ:   types.T_float64.ToType(),
			left:  types.EncodeFixed(math.Float64frombits(0x7ff8000000000000)),
			right: types.EncodeFixed(math.Float64frombits(0xfff8000000000001)),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			leftMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			rightMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			left := leftMU.(*hllSketch)
			right := rightMU.(*hllSketch)
			insertHLLValue(left, tc.typ, tc.left)
			insertHLLValue(right, tc.typ, tc.right)
			require.Equal(t, left.regs, right.regs)
			left.Free()
			right.Free()
			require.Zero(t, mp.CurrNB())
		})
	}

	mp := mpool.MustNewZero()
	v3MU, err := makeHllSketchWithVersion(mp, nil, hllFloatZeroVersion)
	require.NoError(t, err)
	v4MU, err := makeHllSketchWithVersion(mp, nil, hllVersion)
	require.NoError(t, err)
	v3 := v3MU.(*hllSketch)
	v4 := v4MU.(*hllSketch)
	v3.Insert([]byte("a"))
	v4.Insert([]byte("a"))
	require.ErrorContains(t, v4.Merge(v3), "incompatible HLL hash versions")
	v3.Free()
	v4.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHllAddUsesCanonicalTypedStateForCharAndJSON(t *testing.T) {
	tests := []struct {
		name  string
		typ   types.Type
		left  []byte
		right []byte
	}{
		{
			name:  "char-pad-space",
			typ:   types.New(types.T_char, 4, 0),
			left:  []byte("a"),
			right: []byte("a "),
		},
		{
			name:  "json-numeric-encoding",
			typ:   types.T_json.ToType(),
			left:  mustHLLJSON(t, "[1,{\"n\":2.0}]"),
			right: mustHLLJSON(t, "[1.0,{\"n\":2}]"),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			run := func(valuesBytes ...[]byte) []byte {
				exec := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
				require.Equal(t, hllVersion, testHLLVersion(t, exec))
				require.NoError(t, exec.GroupGrow(1))
				values := vector.NewVec(tc.typ, mp)
				for _, value := range valuesBytes {
					require.NoError(t, vector.AppendBytes(values, value, false, mp))
				}
				require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))
				result, err := exec.Flush()
				require.NoError(t, err)
				encoded := bytes.Clone(result[0].GetBytesAt(0))
				require.Equal(t, hllVersion, encoded[0])
				result[0].Free(result[0].MPool())
				values.Free(mp)
				exec.Free()
				return encoded
			}

			leftOnly := run(tc.left)
			rightOnly := run(tc.right)
			both := run(tc.left, tc.right)
			require.Equal(t, leftOnly, rightOnly)
			require.Equal(t, leftOnly, both)
			require.Zero(t, mp.CurrNB())
		})
	}

	// VARCHAR is the control: trailing spaces are significant in its SQL
	// equality domain and must not be folded by HLL_ADD_AGG.
	mp := mpool.MustNewZero()
	typ := types.New(types.T_varchar, 4, 0)
	run := func(value []byte) []byte {
		exec := testHLLExec(t, mp, AggIdOfHllAdd, typ)
		require.Equal(t, hllLegacyVersion, testHLLVersion(t, exec))
		require.NoError(t, exec.GroupGrow(1))
		values := vector.NewVec(typ, mp)
		require.NoError(t, vector.AppendBytes(values, value, false, mp))
		require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))
		result, err := exec.Flush()
		require.NoError(t, err)
		encoded := bytes.Clone(result[0].GetBytesAt(0))
		result[0].Free(result[0].MPool())
		values.Free(mp)
		exec.Free()
		return encoded
	}
	require.NotEqual(t, run([]byte("a")), run([]byte("a ")))
	require.Zero(t, mp.CurrNB())
}

func mustHLLJSON(t *testing.T, text string) []byte {
	t.Helper()
	value, err := types.ParseStringToByteJson(text)
	require.NoError(t, err)
	encoded, err := types.EncodeJson(value)
	require.NoError(t, err)
	return encoded
}

func TestHllAddVectorCanonicalizesWithVersionedWireState(t *testing.T) {
	tests := []struct {
		name  string
		typ   types.Type
		left  []byte
		right []byte
	}{
		{
			name:  "float32",
			typ:   types.T_array_float32.ToType(),
			left:  types.ArrayToBytes([]float32{1, 0, 3}),
			right: types.ArrayToBytes([]float32{1, float32(math.Copysign(0, -1)), 3}),
		},
		{
			name:  "float64",
			typ:   types.T_array_float64.ToType(),
			left:  types.ArrayToBytes([]float64{1, 0, 3}),
			right: types.ArrayToBytes([]float64{1, math.Copysign(0, -1), 3}),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			exec := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
			require.Equal(t, hllVersion, testHLLVersion(t, exec))
			require.NoError(t, exec.GroupGrow(1))
			runOne := func(value []byte) []byte {
				one := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
				require.NoError(t, one.GroupGrow(1))
				input := vector.NewVec(tc.typ, mp)
				require.NoError(t, vector.AppendBytes(input, value, false, mp))
				require.NoError(t, one.BulkFill(0, []*vector.Vector{input}))
				oneResult, err := one.Flush()
				require.NoError(t, err)
				data := bytes.Clone(oneResult[0].GetBytesAt(0))
				oneResult[0].Free(mp)
				input.Free(mp)
				one.Free()
				return data
			}
			leftOnly := runOne(tc.left)
			rightOnly := runOne(tc.right)
			require.Equal(t, leftOnly, rightOnly)

			partialLeft := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
			partialRight := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
			require.NoError(t, partialLeft.GroupGrow(1))
			require.NoError(t, partialRight.GroupGrow(1))
			leftValues := vector.NewVec(tc.typ, mp)
			rightValues := vector.NewVec(tc.typ, mp)
			require.NoError(t, vector.AppendBytes(leftValues, tc.left, false, mp))
			require.NoError(t, vector.AppendBytes(rightValues, tc.right, false, mp))
			require.NoError(t, partialLeft.BulkFill(0, []*vector.Vector{leftValues}))
			require.NoError(t, partialRight.BulkFill(0, []*vector.Vector{rightValues}))
			require.NoError(t, partialLeft.BatchMerge(
				partialRight, 0, []uint64{1}))
			partialResult, err := partialLeft.Flush()
			require.NoError(t, err)
			require.Equal(t, leftOnly, partialResult[0].GetBytesAt(0))
			partialResult[0].Free(mp)
			leftValues.Free(mp)
			rightValues.Free(mp)
			partialLeft.Free()
			partialRight.Free()

			values := vector.NewVec(tc.typ, mp)
			require.NoError(t, vector.AppendBytes(values, tc.left, false, mp))
			require.NoError(t, vector.AppendBytes(values, tc.right, false, mp))
			require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))
			result, err := exec.Flush()
			require.NoError(t, err)
			encoded := result[0].GetBytesAt(0)
			require.Equal(t, hllVersion, encoded[0])

			require.Equal(t, leftOnly, encoded)

			// Canonicalization is scratch-only; the input vector must retain the
			// original representative bytes for downstream consumers.
			require.Equal(t, tc.left, values.GetBytesAt(0))
			require.Equal(t, tc.right, values.GetBytesAt(1))

			result[0].Free(result[0].MPool())
			values.Free(mp)
			exec.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestAccountedHllAddVectorReservesCanonicalScratch(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, account, allocation := newTestAggregateAllocation(t)
	exec := testHLLExec(t, mp, AggIdOfHllAdd, types.T_array_float32.ToType())
	owner := any(exec).(AllocationAccountOwner)
	require.NoError(t, owner.SetAllocationAccount(allocation))
	require.NoError(t, exec.GroupGrow(1))

	values := vector.NewVec(types.T_array_float32.ToType(), mp)
	require.NoError(t, vector.AppendBytes(values,
		types.ArrayToBytes([]float32{1, float32(math.Copysign(0, -1)), 3}), false, mp))
	require.NoError(t, exec.PreflightBatchFill(
		0, []uint64{1}, []*vector.Vector{values}))
	require.NotNil(t, exec.objectScratch)
	require.NoError(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{values}))

	result, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, hllVersion, result[0].GetBytesAt(0)[0])
	result[0].Free(result[0].MPool())
	values.Free(mp)
	exec.Free()
	require.NoError(t, owner.ClearAllocationAccount(allocation))
	finishTestAggregateAllocation(t, registry, account)
	require.Zero(t, mp.CurrNB())
}

func TestHllSketchMalformedSparseMergeIsAtomic(t *testing.T) {
	mp := mpool.MustNewZero()
	destinationMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	destination := destinationMU.(*hllSketch)
	defer func() {
		destination.Free()
		require.Zero(t, mp.CurrNB())
	}()
	for value := int64(0); value < 32; value++ {
		destination.Insert(types.EncodeInt64(&value))
	}
	want := bytes.Clone(destination.regs)

	legacy := hll.New()
	for value := int64(100); value < 180; value++ {
		legacy.Insert(types.EncodeInt64(&value))
	}
	encoded, err := legacy.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, byte(1), encoded[3])

	// Keep a valid temporary-set prefix and a fully decodable list, but make
	// the published list cardinality inconsistent with the payload.
	temporaryCount := binary.BigEndian.Uint32(encoded[4:8])
	metadata := 8 + int(temporaryCount)*4
	require.LessOrEqual(t, metadata+12, len(encoded))
	malformed := bytes.Clone(encoded)
	count := binary.BigEndian.Uint32(malformed[metadata : metadata+4])
	binary.BigEndian.PutUint32(malformed[metadata:metadata+4], count+1)

	require.Error(t, destination.mergeBytes(malformed))
	require.Equal(t, want, destination.regs)

	emptyDestinationMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	emptyDestination := emptyDestinationMU.(*hllSketch)
	emptyWant := bytes.Clone(emptyDestination.regs)
	require.Error(t, emptyDestination.mergeBytes(malformed))
	require.Equal(t, emptyWant, emptyDestination.regs)
	require.False(t, emptyDestination.hasValue)
	require.Equal(t, hllVersion, emptyDestination.effectiveWireVersion())
	emptyDestination.Free()
}

func TestApproxCountExecFillMergeFlush(t *testing.T) {
	mp := mpool.MustNewZero()

	left := testHLLExec(t, mp, AggIdOfApproxCount, types.T_int64.ToType())
	right := testHLLExec(t, mp, AggIdOfApproxCount, types.T_int64.ToType())
	require.NoError(t, left.GroupGrow(2))
	require.NoError(t, right.GroupGrow(2))

	values := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(values, []int64{1, 2, 2, 3}, nil, mp))
	require.NoError(t, left.BatchFill(0, []uint64{1, 1, 1, GroupNotMatched}, []*vector.Vector{values}))

	constVec, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), 2, mp)
	require.NoError(t, err)
	require.NoError(t, left.BulkFill(1, []*vector.Vector{constVec}))

	nullVec := vector.NewConstNull(types.T_int64.ToType(), 1, mp)
	require.NoError(t, left.Fill(0, 0, []*vector.Vector{nullVec}))

	rightValues := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(rightValues, []int64{3, 4}, nil, mp))
	require.NoError(t, right.BatchFill(0, []uint64{1, 2}, []*vector.Vector{rightValues}))

	require.NoError(t, left.Configure(nil))
	require.NoError(t, left.BatchMerge(right, 0, []uint64{1, 2}))
	require.NoError(t, left.BatchMerge(right, 0, []uint64{1}))
	require.Greater(t, left.Size(), int64(0))

	vecs, err := left.Flush()
	require.NoError(t, err)
	require.Equal(t, uint64(3), vector.GetFixedAtNoTypeCheck[uint64](vecs[0], 0))
	require.Equal(t, uint64(2), vector.GetFixedAtNoTypeCheck[uint64](vecs[0], 1))

	values.Free(mp)
	constVec.Free(mp)
	nullVec.Free(mp)
	rightValues.Free(mp)
	vecs[0].Free(vecs[0].MPool())
	left.Free()
	right.Free()
}

func TestHllFloatSignedZeroUsesOneSQLValue(t *testing.T) {
	mp := mpool.MustNewZero()
	values := vector.NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(values,
		[]float64{0, math.Copysign(0, -1)}, nil, mp))

	approx := testHLLExec(t, mp, AggIdOfApproxCount, types.T_float64.ToType())
	require.NoError(t, approx.GroupGrow(1))
	require.NoError(t, approx.BatchFill(0, []uint64{1, 1}, []*vector.Vector{values}))
	approxResult, err := approx.Flush()
	require.NoError(t, err)
	require.Equal(t, uint64(1), vector.GetFixedAtNoTypeCheck[uint64](approxResult[0], 0))

	values.Free(mp)
	approxResult[0].Free(mp)
	approx.Free()

	float32Values := vector.NewVec(types.T_float32.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(float32Values,
		[]float32{0, float32(math.Copysign(0, -1))}, nil, mp))
	float32Approx := testHLLExec(t, mp, AggIdOfApproxCount, types.T_float32.ToType())
	require.NoError(t, float32Approx.GroupGrow(1))
	require.NoError(t, float32Approx.BatchFill(
		0, []uint64{1, 1}, []*vector.Vector{float32Values}))
	float32Result, err := float32Approx.Flush()
	require.NoError(t, err)
	require.Equal(t, uint64(1), vector.GetFixedAtNoTypeCheck[uint64](float32Result[0], 0))
	float32Values.Free(mp)
	float32Result[0].Free(mp)
	float32Approx.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHllAddFloatSignedZeroUsesCanonicalState(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  types.Type
		data any
	}{
		{name: "float32", typ: types.T_float32.ToType(), data: []float32{0, float32(math.Copysign(0, -1))}},
		{name: "float64", typ: types.T_float64.ToType(), data: []float64{0, math.Copysign(0, -1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			exec := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
			require.Equal(t, hllVersion, testHLLVersion(t, exec))
			require.NoError(t, exec.GroupGrow(1))
			values := vector.NewVec(tc.typ, mp)
			switch data := tc.data.(type) {
			case []float32:
				require.NoError(t, vector.AppendFixedList(values, data, nil, mp))
			case []float64:
				require.NoError(t, vector.AppendFixedList(values, data, nil, mp))
			}
			require.NoError(t, exec.BulkFill(0, []*vector.Vector{values}))
			result, err := exec.Flush()
			require.NoError(t, err)
			encoded := result[0].GetBytesAt(0)
			require.Equal(t, hllVersion, encoded[0])
			restoredMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			restored := restoredMU.(*hllSketch)
			require.NoError(t, restored.UnmarshalBinary(encoded))
			require.Equal(t, uint64(1), restored.Estimate())
			values.Free(mp)
			result[0].Free(result[0].MPool())
			restored.Free()
			exec.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestHllMergeAcceptsNewCanonicalFloatState(t *testing.T) {
	mp := mpool.MustNewZero()
	left := testHLLExec(t, mp, AggIdOfHllAdd, types.T_float64.ToType())
	require.NoError(t, left.GroupGrow(1))
	leftValues := vector.NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(leftValues, float64(0), false, mp))
	require.NoError(t, left.BulkFill(0, []*vector.Vector{leftValues}))
	leftEncoded, err := left.Flush()
	require.NoError(t, err)
	require.Equal(t, hllVersion, leftEncoded[0].GetBytesAt(0)[0])

	right := testHLLExec(t, mp, AggIdOfHllAdd, types.T_float64.ToType())
	require.NoError(t, right.GroupGrow(1))
	rightValues := vector.NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(
		rightValues, math.Copysign(0, -1), false, mp))
	require.NoError(t, right.BulkFill(0, []*vector.Vector{rightValues}))
	rightEncoded, err := right.Flush()
	require.NoError(t, err)
	require.Equal(t, hllVersion, rightEncoded[0].GetBytesAt(0)[0])

	merge := testHLLExec(t, mp, AggIdOfHllMerge, types.T_varbinary.ToType())
	require.NoError(t, merge.GroupGrow(1))
	input := vector.NewVec(types.T_varbinary.ToType(), mp)
	require.NoError(t, vector.AppendBytes(input, leftEncoded[0].GetBytesAt(0), false, mp))
	require.NoError(t, vector.AppendBytes(input, rightEncoded[0].GetBytesAt(0), false, mp))
	require.NoError(t, merge.BulkFill(0, []*vector.Vector{input}))
	merged, err := merge.Flush()
	require.NoError(t, err)
	require.Equal(t, hllVersion, merged[0].GetBytesAt(0)[0])
	mergedSketchMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	mergedSketch := mergedSketchMU.(*hllSketch)
	require.NoError(t, mergedSketch.UnmarshalBinary(merged[0].GetBytesAt(0)))
	require.Equal(t, uint64(1), mergedSketch.Estimate())

	leftValues.Free(mp)
	leftEncoded[0].Free(mp)
	left.Free()
	rightValues.Free(mp)
	rightEncoded[0].Free(mp)
	right.Free()
	input.Free(mp)
	merged[0].Free(mp)
	mergedSketch.Free()
	merge.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHllFloatSignedZeroHashVersionsCannotBeMerged(t *testing.T) {
	tests := []struct {
		name       string
		typ        types.Type
		legacyZero []byte
		newZero    []byte
	}{
		{
			name:       "float32",
			typ:        types.T_float32.ToType(),
			legacyZero: types.EncodeFixed(float32(math.Copysign(0, -1))),
			newZero:    types.EncodeFixed(float32(0)),
		},
		{
			name:       "float64",
			typ:        types.T_float64.ToType(),
			legacyZero: types.EncodeFixed(math.Copysign(0, -1)),
			newZero:    types.EncodeFixed(float64(0)),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			legacy := hll.NewNoSparse()
			legacy.Insert(tc.legacyZero)
			legacyBytes, err := legacy.MarshalBinary()
			require.NoError(t, err)
			require.Equal(t, hllLegacyVersion, legacyBytes[0])

			currentMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			current := currentMU.(*hllSketch)
			defer func() {
				current.Free()
				require.Zero(t, mp.CurrNB())
			}()
			insertHLLValue(current, tc.typ, tc.newZero)
			currentBytes, err := current.MarshalBinary()
			require.NoError(t, err)
			require.Equal(t, hllVersion, currentBytes[0])
			require.NotEqual(t, legacyBytes[hllHeaderSize:], currentBytes[hllHeaderSize:])
			require.Equal(t, uint64(1), current.Estimate())

			legacyRestoredMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			legacyRestored := legacyRestoredMU.(*hllSketch)
			defer legacyRestored.Free()
			require.NoError(t, legacyRestored.UnmarshalBinary(legacyBytes))
			require.Equal(t, uint64(1), legacyRestored.Estimate())

			currentRestoredMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			currentRestored := currentRestoredMU.(*hllSketch)
			defer currentRestored.Free()
			require.NoError(t, currentRestored.UnmarshalBinary(currentBytes))
			require.Equal(t, uint64(1), currentRestored.Estimate())

			legacyRegs := bytes.Clone(legacyRestored.regs)
			require.ErrorContains(t, legacyRestored.Merge(currentRestored), "incompatible HLL hash versions")
			require.Equal(t, legacyRegs, legacyRestored.regs)
			currentRegs := bytes.Clone(currentRestored.regs)
			require.ErrorContains(t, currentRestored.Merge(legacyRestored), "incompatible HLL hash versions")
			require.Equal(t, currentRegs, currentRestored.regs)

			legacyDestinationMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			legacyDestination := legacyDestinationMU.(*hllSketch)
			defer legacyDestination.Free()
			require.NoError(t, legacyDestination.mergeBytes(legacyBytes))
			require.ErrorContains(t, legacyDestination.mergeBytes(currentBytes), "incompatible HLL hash versions")

			currentDestinationMU, err := makeHllSketch(mp, nil)
			require.NoError(t, err)
			currentDestination := currentDestinationMU.(*hllSketch)
			defer currentDestination.Free()
			require.NoError(t, currentDestination.mergeBytes(currentBytes))
			require.ErrorContains(t, currentDestination.mergeBytes(legacyBytes), "incompatible HLL hash versions")
		})
	}
}

func TestHllMergePreservesLegacyWireVersion(t *testing.T) {
	mp := mpool.MustNewZero()
	legacy := hll.NewNoSparse()
	value := types.EncodeFixed(math.Copysign(0, -1))
	legacy.Insert(value)
	legacyBytes, err := legacy.MarshalBinary()
	require.NoError(t, err)
	require.Equal(t, hllLegacyVersion, legacyBytes[0])

	exec := testHLLExec(t, mp, AggIdOfHllMerge, types.T_varbinary.ToType())
	values := vector.NewVec(types.T_varbinary.ToType(), mp)
	require.NoError(t, vector.AppendBytes(values, legacyBytes, false, mp))
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{values}))
	result, err := exec.Flush()
	require.NoError(t, err)
	require.Equal(t, hllLegacyVersion, result[0].GetBytesAt(0)[0])

	restoredMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	restored := restoredMU.(*hllSketch)
	require.NoError(t, restored.UnmarshalBinary(result[0].GetBytesAt(0)))
	require.Equal(t, uint64(1), restored.Estimate())

	values.Free(mp)
	result[0].Free(result[0].MPool())
	restored.Free()
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHllAddExecFillMergeFlush(t *testing.T) {
	mp := mpool.MustNewZero()

	left := testHLLExec(t, mp, AggIdOfHllAdd, types.T_int64.ToType())
	right := testHLLExec(t, mp, AggIdOfHllAdd, types.T_int64.ToType())
	require.NoError(t, left.GroupGrow(2))
	require.NoError(t, right.GroupGrow(2))

	values := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(values, []int64{1, 2, 2, 3}, nil, mp))
	require.NoError(t, left.BatchFill(0, []uint64{1, 1, 1, GroupNotMatched}, []*vector.Vector{values}))

	rightValues := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(rightValues, []int64{3, 4}, nil, mp))
	require.NoError(t, right.BatchFill(0, []uint64{1, 2}, []*vector.Vector{rightValues}))

	require.NoError(t, left.Configure(nil))
	require.NoError(t, left.BatchMerge(right, 0, []uint64{1, 2}))
	require.NoError(t, left.BatchMerge(right, 0, []uint64{1}))
	require.Greater(t, left.Size(), int64(0))

	vecs, err := left.Flush()
	require.NoError(t, err)
	require.False(t, vecs[0].IsNull(0))
	require.False(t, vecs[0].IsNull(1))
	require.Equal(t, hllLegacyVersion, vecs[0].GetBytesAt(0)[0])
	require.Equal(t, hllLegacyVersion, vecs[0].GetBytesAt(1)[0])

	group1MU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	group1 := group1MU.(*hllSketch)
	require.NoError(t, group1.UnmarshalBinary(vecs[0].GetBytesAt(0)))
	require.Equal(t, uint64(3), group1.Estimate())

	group2MU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	group2 := group2MU.(*hllSketch)
	require.NoError(t, group2.UnmarshalBinary(vecs[0].GetBytesAt(1)))
	require.Equal(t, uint64(1), group2.Estimate())
	group1.Free()
	group2.Free()

	values.Free(mp)
	rightValues.Free(mp)
	vecs[0].Free(vecs[0].MPool())
	left.Free()
	right.Free()
}

func TestHllAddPersistedLegacyStateSurvivesUpgradeAppendAndMerge(t *testing.T) {
	mp := mpool.MustNewZero()

	buildLegacyState := func(values ...int64) []byte {
		// hll.NewNoSparse is the independent pre-upgrade producer. Keeping this
		// state outside makeHllAdd prevents the regression from proving only that
		// two current producers agree with each other.
		legacy := hll.NewNoSparse()
		for _, value := range values {
			legacy.Insert(types.EncodeInt64(&value))
		}
		data, err := legacy.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, hllLegacyVersion, data[0])
		return data
	}

	buildAddState := func(values ...int64) []byte {
		exec := testHLLExec(t, mp, AggIdOfHllAdd, types.T_int64.ToType())
		require.NoError(t, exec.GroupGrow(1))
		input := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(input, values, nil, mp))
		groups := slices.Repeat([]uint64{1}, len(values))
		require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{input}))
		result, err := exec.Flush()
		require.NoError(t, err)
		data := bytes.Clone(result[0].GetBytesAt(0))
		require.Equal(t, hllLegacyVersion, data[0])
		result[0].Free(result[0].MPool())
		input.Free(mp)
		exec.Free()
		return data
	}

	baseState := buildLegacyState(1, 2)
	appendedState := buildAddState(3)

	merge := testHLLExec(t, mp, AggIdOfHllMerge, types.T_varbinary.ToType())
	require.NoError(t, merge.GroupGrow(1))
	states := vector.NewVec(types.T_varbinary.ToType(), mp)
	require.NoError(t, vector.AppendBytes(states, baseState, false, mp))
	require.NoError(t, vector.AppendBytes(states, appendedState, false, mp))
	require.NoError(t, merge.BatchFill(0, []uint64{1, 1}, []*vector.Vector{states}))
	result, err := merge.Flush()
	require.NoError(t, err)
	require.Equal(t, hllLegacyVersion, result[0].GetBytesAt(0)[0])

	restoredMU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	restored := restoredMU.(*hllSketch)
	require.NoError(t, restored.UnmarshalBinary(result[0].GetBytesAt(0)))
	require.Equal(t, uint64(3), restored.Estimate())

	result[0].Free(result[0].MPool())
	states.Free(mp)
	restored.Free()
	merge.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHllMergeExecFillMergeFlush(t *testing.T) {
	mp := mpool.MustNewZero()

	buildSketch := func(values ...int64) []byte {
		sketch, err := makeHllSketch(mp, nil)
		require.NoError(t, err)
		hlls := sketch.(*hllSketch)
		for _, value := range values {
			hlls.Insert(types.EncodeInt64(&value))
		}
		data, err := hlls.MarshalBinary()
		require.NoError(t, err)
		hlls.Free()
		return data
	}

	left := testHLLExec(t, mp, AggIdOfHllMerge, types.T_varbinary.ToType())
	right := testHLLExec(t, mp, AggIdOfHllMerge, types.T_varbinary.ToType())
	require.NoError(t, left.GroupGrow(2))
	require.NoError(t, right.GroupGrow(2))

	values := vector.NewVec(types.T_varbinary.ToType(), mp)
	require.NoError(t, vector.AppendBytes(values, buildSketch(1, 2), false, mp))
	require.NoError(t, vector.AppendBytes(values, buildSketch(2, 3), false, mp))
	require.NoError(t, vector.AppendBytes(values, nil, true, mp))
	require.NoError(t, left.BatchFill(0, []uint64{1, 1, 2}, []*vector.Vector{values}))

	rightValues := vector.NewVec(types.T_varbinary.ToType(), mp)
	require.NoError(t, vector.AppendBytes(rightValues, buildSketch(3, 4), false, mp))
	require.NoError(t, vector.AppendBytes(rightValues, buildSketch(5), false, mp))
	require.NoError(t, right.BatchFill(0, []uint64{1, 2}, []*vector.Vector{rightValues}))

	require.NoError(t, left.BatchMerge(right, 0, []uint64{1, 2}))
	require.NoError(t, left.BatchMerge(right, 0, []uint64{1}))
	require.Greater(t, left.Size(), int64(0))

	vecs, err := left.Flush()
	require.NoError(t, err)

	group1MU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	group1 := group1MU.(*hllSketch)
	require.NoError(t, group1.UnmarshalBinary(vecs[0].GetBytesAt(0)))
	require.Equal(t, uint64(4), group1.Estimate())

	group2MU, err := makeHllSketch(mp, nil)
	require.NoError(t, err)
	group2 := group2MU.(*hllSketch)
	require.NoError(t, group2.UnmarshalBinary(vecs[0].GetBytesAt(1)))
	require.Equal(t, uint64(1), group2.Estimate())
	group1.Free()
	group2.Free()

	invalid := vector.NewVec(types.T_varbinary.ToType(), mp)
	require.NoError(t, vector.AppendBytes(invalid, []byte("bad"), false, mp))
	require.Error(t, left.BatchFill(0, []uint64{1}, []*vector.Vector{invalid}))

	values.Free(mp)
	rightValues.Free(mp)
	invalid.Free(mp)
	vecs[0].Free(vecs[0].MPool())
	left.Free()
	right.Free()
}

// testHLLExec builds the registered HLL aggregate id over arg.
func testHLLExec(t testing.TB, mp *mpool.MPool, id int64, arg types.Type) *groupAggExec {
	exec, err := MakeAgg(mp, id, false, arg)
	require.NoError(t, err)
	return exec.(*groupAggExec)
}

// testHLLVersion is the hash version of the sketches exec makes.
func testHLLVersion(t *testing.T, exec *groupAggExec) byte {
	obj, err := exec.object.New(mpool.MustNewZero(), nil)
	require.NoError(t, err)
	defer obj.Free()
	return obj.(*hllSketch).effectiveWireVersion()
}

func makeHllSketch(mp *mpool.MPool, allocation *AllocationAccount) (AggObject, error) {
	return newHLLSketch(mp, allocation, hllVersion)
}

func makeHllSketchWithVersion(mp *mpool.MPool, allocation *AllocationAccount, version byte) (AggObject, error) {
	return newHLLSketch(mp, allocation, version)
}

func instrumentHLLHash(t testing.TB, exec *groupAggExec, typ types.Type, want []byte) *int {
	t.Helper()
	calls := 0
	exec.def.Step = hllInsertStepWithHash(typ, func(value []byte, seed uint64) uint64 {
		calls++
		require.Equal(t, want, value)
		require.Equal(t, uint64(1337), seed)
		return metro.Hash64(value, seed)
	})
	return &calls
}

func TestHllInsertStepConstantRawHashing(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 4096)
	t.Run("raw constant", func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer func() { require.Zero(t, mp.CurrNB()) }()
		exec := testHLLExec(t, mp, AggIdOfApproxCountDistinct, types.T_varchar.ToType())
		defer exec.Free()
		calls := instrumentHLLHash(t, exec, types.T_varchar.ToType(), payload)
		highGroup := uint64(AggBatchSize + 2)
		require.NoError(t, exec.GroupGrow(AggBatchSize+2))
		input, err := vector.NewConstBytes(types.T_varchar.ToType(), payload, 1, mp)
		require.NoError(t, err)
		defer input.Free(mp)
		groups := []uint64{GroupNotMatched, 5, 1, highGroup, GroupNotMatched, 3, 5, 2, 1}
		baseline := mp.CurrNB()
		require.NoError(t, exec.BatchFill(3, groups, []*vector.Vector{input}))
		require.Equal(t, 1, *calls)
		require.Equal(t, baseline+int64(5*hllRegisterCnt), mp.CurrNB())
		for _, group := range []uint64{1, 2, 3, 5, highGroup} {
			chunk, row := exec.states.Pos(group - 1)
			obj := exec.states.PeekObject(chunk, row)
			require.NotNil(t, obj)
			sketch := obj.(*hllSketch)
			require.Equal(t, hllVersion, sketch.effectiveWireVersion())
			require.Equal(t, uint64(1), sketch.Estimate())
		}

		// A second call gets its own hash; nothing is cached across input batches.
		require.NoError(t, exec.BatchFill(11, groups, []*vector.Vector{input}))
		require.Equal(t, 2, *calls)
		require.Equal(t, baseline+int64(5*hllRegisterCnt), mp.CurrNB())
		require.NoError(t, exec.BatchFill(0, nil, []*vector.Vector{input}))
		require.NoError(t, exec.BatchFill(0, []uint64{GroupNotMatched, GroupNotMatched}, []*vector.Vector{input}))
		nulls := vector.NewConstNull(types.T_varchar.ToType(), 1, mp)
		defer nulls.Free(mp)
		require.NoError(t, exec.BatchFill(0, []uint64{4}, []*vector.Vector{nulls}))
		require.Equal(t, 2, *calls)
		chunk, row := exec.states.Pos(3)
		require.Nil(t, exec.states.PeekObject(chunk, row))
		require.Equal(t, baseline+int64(5*hllRegisterCnt), mp.CurrNB())
	})

	for _, tc := range []struct {
		name        string
		typ         types.Type
		value       []byte
		constant    bool
		float64Zero bool
	}{
		{name: "nonconstant raw control", typ: types.T_varchar.ToType(), value: payload},
		{name: "canonical char control", typ: types.New(types.T_char, 4, 0), value: []byte("a "), constant: true},
		{name: "canonical float control", typ: types.T_float64.ToType(), constant: true, float64Zero: true},
		{name: "canonical json control", typ: types.T_json.ToType(), value: mustHLLJSON(t, "[1,{\"n\":2.0}]"), constant: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer func() { require.Zero(t, mp.CurrNB()) }()
			exec := testHLLExec(t, mp, AggIdOfApproxCount, tc.typ)
			defer exec.Free()
			calls := instrumentHLLHash(t, exec, tc.typ, tc.value)
			require.NoError(t, exec.GroupGrow(1))
			var input *vector.Vector
			var err error
			groups := []uint64{1, 1, 1, GroupNotMatched}
			if !tc.constant {
				input = vector.NewVec(tc.typ, mp)
				for range groups {
					require.NoError(t, vector.AppendBytes(input, tc.value, false, mp))
				}
			} else if tc.float64Zero {
				input, err = vector.NewConstFixed(tc.typ, math.Copysign(0, -1), 1, mp)
				require.NoError(t, err)
			} else {
				input, err = vector.NewConstBytes(tc.typ, tc.value, 1, mp)
				require.NoError(t, err)
			}
			defer input.Free(mp)
			require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{input}))
			require.Zero(t, *calls)
			results, err := exec.Flush()
			require.NoError(t, err)
			defer results[0].Free(results[0].MPool())
			require.Equal(t, uint64(1), vector.GetFixedAtNoTypeCheck[uint64](results[0], 0))
		})
	}

	t.Run("object error happens before hashing", func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer func() { require.Zero(t, mp.CurrNB()) }()
		exec := testHLLExec(t, mp, AggIdOfApproxCount, types.T_varchar.ToType())
		defer exec.Free()
		calls := instrumentHLLHash(t, exec, types.T_varchar.ToType(), payload)
		require.NoError(t, exec.GroupGrow(1))
		exec.makeObject = func(*mpool.MPool, *AllocationAccount) (AggObject, error) {
			return nil, mpool.ErrAllocationAccountInvalid
		}
		input, err := vector.NewConstBytes(types.T_varchar.ToType(), payload, 1, mp)
		require.NoError(t, err)
		defer input.Free(mp)
		require.ErrorIs(t, exec.BatchFill(0, []uint64{1}, []*vector.Vector{input}), mpool.ErrAllocationAccountInvalid)
		require.Zero(t, *calls)
	})
}

func TestHllLowPrecisionConstantRawPreservesBytes(t *testing.T) {
	negativeZero := float32(math.Copysign(0, -1))
	for _, tc := range []struct {
		name         string
		typ          types.Type
		positiveZero []byte
		negativeZero []byte
	}{
		{name: "bf16", typ: types.T_bf16.ToType(), positiveZero: types.EncodeFixed(types.BF16FromFloat32(0)), negativeZero: types.EncodeFixed(types.BF16FromFloat32(negativeZero))},
		{name: "float16", typ: types.T_float16.ToType(), positiveZero: types.EncodeFixed(types.Float16FromFloat32(0)), negativeZero: types.EncodeFixed(types.Float16FromFloat32(negativeZero))},
		{name: "float8", typ: types.T_float8.ToType(), positiveZero: types.EncodeFixed(types.Float8FromFloat32(0)), negativeZero: types.EncodeFixed(types.Float8FromFloat32(negativeZero))},
		{name: "float4", typ: types.T_float4.ToType(), positiveZero: types.EncodeFixed(types.Float4FromFloat32(0)), negativeZero: types.EncodeFixed(types.Float4FromFloat32(negativeZero))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer func() { require.Zero(t, mp.CurrNB()) }()
			buildState := func(value []byte) []byte {
				exec := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
				defer exec.Free()
				require.Equal(t, hllLegacyVersion, testHLLVersion(t, exec))
				require.NoError(t, exec.GroupGrow(1))
				input, err := vector.NewVecWithDataCopy(tc.typ, 1, value, nil, mp)
				require.NoError(t, err)
				input.ToConst()
				defer input.Free(mp)
				valueBytes := bytes.Clone(input.GetRawBytesAt(0))
				calls := instrumentHLLHash(t, exec, tc.typ, valueBytes)
				require.NoError(t, exec.BatchFill(0, []uint64{1, 1, 1, GroupNotMatched}, []*vector.Vector{input}))
				require.Equal(t, 1, *calls)

				chunk, row := exec.states.Pos(0)
				got := exec.states.PeekObject(chunk, row).(*hllSketch)
				var expected []byte
				for _, version := range []byte{hllLegacyVersion, hllFloatZeroVersion, hllVersion} {
					func() {
						reference, err := newHLLSketch(mp, nil, version)
						require.NoError(t, err)
						defer reference.Free()
						insertHLLValue(reference, tc.typ, valueBytes)
						require.Equal(t, reference.regs, got.regs, "wire version %d", version)
						if version == hllLegacyVersion {
							expected, err = reference.MarshalBinary()
							require.NoError(t, err)
						}
					}()
				}
				results, err := exec.Flush()
				require.NoError(t, err)
				defer results[0].Free(results[0].MPool())
				require.Len(t, results, 1)
				encoded := bytes.Clone(results[0].GetBytesAt(0))
				require.Equal(t, hllLegacyVersion, encoded[0])
				require.Equal(t, expected, encoded)
				return encoded
			}

			positiveState := buildState(tc.positiveZero)
			negativeState := buildState(tc.negativeZero)
			require.NotEqual(t, positiveState, negativeState, "signed zero must retain its raw hash domain")

			merge := testHLLExec(t, mp, AggIdOfHllMerge, types.T_varbinary.ToType())
			defer merge.Free()
			require.NoError(t, merge.GroupGrow(1))
			states := vector.NewVec(types.T_varbinary.ToType(), mp)
			defer states.Free(mp)
			require.NoError(t, vector.AppendBytes(states, positiveState, false, mp))
			require.NoError(t, vector.AppendBytes(states, negativeState, false, mp))
			require.NoError(t, merge.BatchFill(0, []uint64{1, 1}, []*vector.Vector{states}))
			merged, err := merge.Flush()
			require.NoError(t, err)
			defer merged[0].Free(merged[0].MPool())
			mergedState := bytes.Clone(merged[0].GetBytesAt(0))
			require.Equal(t, hllLegacyVersion, mergedState[0])
			func() {
				sketch, err := newHLLSketch(mp, nil, hllLegacyVersion)
				require.NoError(t, err)
				defer sketch.Free()
				require.NoError(t, sketch.UnmarshalBinary(mergedState))
				require.Equal(t, uint64(2), sketch.Estimate())
			}()

			appendExec := testHLLExec(t, mp, AggIdOfHllAdd, tc.typ)
			defer appendExec.Free()
			require.NoError(t, appendExec.GroupGrow(1))
			for _, value := range [][]byte{tc.positiveZero, tc.negativeZero} {
				func() {
					input, err := vector.NewVecWithDataCopy(tc.typ, 1, value, nil, mp)
					require.NoError(t, err)
					input.ToConst()
					defer input.Free(mp)
					require.NoError(t, appendExec.BatchFill(0, []uint64{1}, []*vector.Vector{input}))
				}()
			}
			appended, err := appendExec.Flush()
			require.NoError(t, err)
			defer appended[0].Free(appended[0].MPool())
			require.Equal(t, mergedState, appended[0].GetBytesAt(0))
		})
	}
}

func TestHllConstantRawConsumerEquivalence(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   int64
	}{
		{name: "approx count", id: AggIdOfApproxCount},
		{name: "approx count distinct", id: AggIdOfApproxCountDistinct},
		{name: "hll add and merge", id: AggIdOfHllAdd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := func(vec *vector.Vector) [][]byte {
				rows := make([][]byte, vec.Length())
				for row := range rows {
					if tc.id == AggIdOfHllAdd {
						rows[row] = bytes.Clone(vec.GetBytesAt(row))
					} else {
						value := vector.GetFixedAtNoTypeCheck[uint64](vec, row)
						rows[row] = types.EncodeFixed(value)
					}
				}
				return rows
			}
			run := func(constant bool) (resultRows, mergedRows [][]byte) {
				mp := mpool.MustNewZero()
				defer func() { require.Zero(t, mp.CurrNB()) }()
				left := testHLLExec(t, mp, tc.id, types.T_varchar.ToType())
				right := testHLLExec(t, mp, tc.id, types.T_varchar.ToType())
				defer left.Free()
				defer right.Free()
				require.NoError(t, left.GroupGrow(5))
				require.NoError(t, right.GroupGrow(5))
				fill := func(exec *groupAggExec, offset int, groups []uint64, value []byte) {
					var input *vector.Vector
					var err error
					if constant {
						input, err = vector.NewConstBytes(types.T_varchar.ToType(), value, 1, mp)
						require.NoError(t, err)
					} else {
						input = vector.NewVec(types.T_varchar.ToType(), mp)
						for range offset + len(groups) {
							require.NoError(t, vector.AppendBytes(input, value, false, mp))
						}
					}
					defer input.Free(mp)
					require.NoError(t, exec.BatchFill(offset, groups, []*vector.Vector{input}))
				}
				fill(left, 2, []uint64{5, GroupNotMatched, 3, 5, 1, GroupNotMatched, 4}, []byte("x"))
				fill(right, 0, []uint64{3, 3, GroupNotMatched, 2}, []byte("y"))

				// The nonconstant batch exercises mixed input beside the constant batches.
				mixed := vector.NewVec(types.T_varchar.ToType(), mp)
				defer mixed.Free(mp)
				for _, value := range [][]byte{[]byte("x"), []byte("x"), []byte("y")} {
					require.NoError(t, vector.AppendBytes(mixed, value, false, mp))
				}
				require.NoError(t, right.BatchFill(0, []uint64{1, 2, 3}, []*vector.Vector{mixed}))
				require.NoError(t, left.BatchMerge(right, 0, []uint64{1, 2, 3, 4, 5}))
				results, err := left.Flush()
				require.NoError(t, err)
				defer func() {
					for _, result := range results {
						result.Free(result.MPool())
					}
				}()
				require.Len(t, results, 1)
				resultRows = snapshot(results[0])
				want := []uint64{1, 2, 2, 1, 1}
				if tc.id != AggIdOfHllAdd {
					for row, expected := range want {
						require.Equalf(t, expected, vector.GetFixedAtNoTypeCheck[uint64](results[0], row), "group %d", row+1)
					}
					return resultRows, nil
				}
				for row, expected := range want {
					func() {
						require.Equal(t, hllLegacyVersion, resultRows[row][0])
						sketch, err := newHLLSketch(mp, nil, hllVersion)
						require.NoError(t, err)
						defer sketch.Free()
						require.NoError(t, sketch.UnmarshalBinary(resultRows[row]))
						require.Equalf(t, expected, sketch.Estimate(), "group %d", row+1)
					}()
				}

				merge := testHLLExec(t, mp, AggIdOfHllMerge, types.T_varbinary.ToType())
				defer merge.Free()
				require.NoError(t, merge.GroupGrow(5))
				require.NoError(t, merge.BatchFill(0, []uint64{1, 2, 3, 4, 5}, results))
				merged, err := merge.Flush()
				require.NoError(t, err)
				defer func() {
					for _, result := range merged {
						result.Free(result.MPool())
					}
				}()
				require.Len(t, merged, 1)
				mergedRows = snapshot(merged[0])
				require.Equal(t, resultRows, mergedRows)
				return resultRows, mergedRows
			}
			constantResult, constantMerge := run(true)
			referenceResult, referenceMerge := run(false)
			require.Equal(t, referenceResult, constantResult)
			require.Equal(t, referenceMerge, constantMerge)
		})
	}
}

func BenchmarkHllInsertStepConstantRawBytes(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 4096)
	rowCases := []struct {
		name string
		rows int
	}{
		{name: "8192", rows: 8192},
		{name: "16384", rows: 16384},
	}
	inputCases := []struct {
		name     string
		constant bool
	}{
		{name: "constant", constant: true},
		{name: "nonconstant", constant: false},
	}
	for _, rowCase := range rowCases {
		b.Run(rowCase.name, func(b *testing.B) {
			for _, inputCase := range inputCases {
				b.Run(inputCase.name, func(b *testing.B) {
					mp := mpool.MustNewZero()
					exec := testHLLExec(b, mp, AggIdOfApproxCountDistinct, types.T_varchar.ToType())
					if err := exec.GroupGrow(1); err != nil {
						b.Fatal(err)
					}
					var input *vector.Vector
					var err error
					if inputCase.constant {
						input, err = vector.NewConstBytes(
							types.T_varchar.ToType(), payload, rowCase.rows, mp)
					} else {
						input = vector.NewVec(types.T_varchar.ToType(), mp)
						for range rowCase.rows {
							if err = vector.AppendBytes(input, payload, false, mp); err != nil {
								break
							}
						}
					}
					if err != nil {
						input.Free(mp)
						exec.Free()
						b.Fatal(err)
					}
					groups := make([]uint64, rowCase.rows)
					for i := range groups {
						groups[i] = 1
					}
					args := []*vector.Vector{input}
					if err = exec.BatchFill(0, groups, args); err != nil {
						input.Free(mp)
						exec.Free()
						b.Fatal(err)
					}
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						if err = exec.BatchFill(0, groups, args); err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					results, err := exec.Flush()
					if err != nil {
						b.Fatal(err)
					}
					if got := vector.GetFixedAtNoTypeCheck[uint64](results[0], 0); got != 1 {
						b.Fatalf("estimate = %d, want 1", got)
					}
					results[0].Free(results[0].MPool())
					input.Free(mp)
					exec.Free()
					if used := mp.CurrNB(); used != 0 {
						b.Fatalf("memory leak: %d bytes", used)
					}
				})
			}
		})
	}
}
