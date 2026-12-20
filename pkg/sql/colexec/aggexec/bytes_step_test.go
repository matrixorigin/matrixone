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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestBytesMinMaxConstantStepComparisonCount(t *testing.T) {
	for _, tc := range []struct {
		name               string
		isMin              bool
		initial, candidate byte
		want               byte
		comparisons        int
	}{
		{name: "min loses", isMin: true, initial: 1, candidate: 2, want: 1, comparisons: 4},
		{name: "min wins", isMin: true, initial: 2, candidate: 1, want: 1, comparisons: 2},
		{name: "max loses", isMin: false, initial: 3, candidate: 2, want: 3, comparisons: 4},
		{name: "max wins", isMin: false, initial: 2, candidate: 3, want: 3, comparisons: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
			typ := types.New(types.T_varbinary, 1, 0)
			comparisons := 0
			def := bytesMinMaxDef(typ, tc.isMin, func(x, y []byte) int {
				comparisons++
				return bytes.Compare(x, y)
			})
			id := AggIdOfMax
			if tc.isMin {
				id = AggIdOfMin
			}
			exec, err := newGroupAggExec(mp, id, def, false)
			require.NoError(t, err)
			t.Cleanup(exec.Free)
			require.NoError(t, exec.GroupGrow(2))
			seed := vector.NewVec(typ, mp)
			t.Cleanup(func() { seed.Free(mp) })
			for row := 0; row < 2; row++ {
				require.NoError(t, vector.AppendBytes(seed, []byte{tc.initial}, false, mp))
			}
			require.NoError(t, exec.BatchFill(0, []uint64{1, 2}, []*vector.Vector{seed}))

			groups := []uint64{1, 2, 1, 2, 1, 2, GroupNotMatched, 2, 1}
			constant, err := vector.NewConstBytes(typ, []byte{tc.candidate}, len(groups), mp)
			require.NoError(t, err)
			t.Cleanup(func() { constant.Free(mp) })
			comparisons = 0
			require.NoError(t, exec.BatchFill(0, nil, []*vector.Vector{constant}))
			require.Zero(t, comparisons)
			require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{constant}))
			require.Equal(t, 2, comparisons, "one comparison per interleaved group per call")
			require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{constant}))
			require.Equal(t, tc.comparisons, comparisons,
				"a repeated batch compares a losing constant once per group and a stored byte-identical winner never")

			nullInput := vector.NewConstNull(typ, len(groups), mp)
			t.Cleanup(func() { nullInput.Free(mp) })
			require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{nullInput}))
			require.Equal(t, tc.comparisons, comparisons)
			results, err := exec.Flush()
			require.NoError(t, err)
			require.Len(t, results, 1)
			t.Cleanup(func() { results[0].Free(mp) })
			require.Equal(t, []byte{tc.want}, results[0].GetBytesAt(0))
			require.Equal(t, []byte{tc.want}, results[0].GetBytesAt(1))
		})
	}
}

func TestBytesMinMaxConstantBulkAndNonconstantControl(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	typ := types.New(types.T_varbinary, 1, 0)
	for _, isMin := range []bool{true, false} {
		t.Run(fmt.Sprintf("bulk/min=%t", isMin), func(t *testing.T) {
			comparisons := 0
			def := bytesMinMaxDef(typ, isMin, func(x, y []byte) int {
				comparisons++
				return bytes.Compare(x, y)
			})
			exec, err := newGroupAggExec(mp, AggIdOfMin, def, false)
			require.NoError(t, err)
			t.Cleanup(exec.Free)
			require.NoError(t, exec.GroupGrow(1))
			seed := vector.NewVec(typ, mp)
			t.Cleanup(func() { seed.Free(mp) })
			initial := []byte{1}
			candidate := []byte{2}
			if !isMin {
				initial, candidate = []byte{3}, []byte{2}
			}
			require.NoError(t, vector.AppendBytes(seed, initial, false, mp))
			require.NoError(t, exec.BulkFill(0, []*vector.Vector{seed}))
			constant, err := vector.NewConstBytes(typ, candidate, 32, mp)
			require.NoError(t, err)
			t.Cleanup(func() { constant.Free(mp) })
			comparisons = 0
			require.NoError(t, exec.BulkFill(0, []*vector.Vector{constant}))
			require.Equal(t, 1, comparisons)
		})
	}

	t.Run("nonconstant identical bytes still compare", func(t *testing.T) {
		comparisons := 0
		def := bytesMinMaxDef(typ, true, func(x, y []byte) int {
			comparisons++
			return bytes.Compare(x, y)
		})
		exec, err := newGroupAggExec(mp, AggIdOfMin, def, false)
		require.NoError(t, err)
		t.Cleanup(exec.Free)
		require.NoError(t, exec.GroupGrow(2))
		seed := vector.NewVec(typ, mp)
		t.Cleanup(func() { seed.Free(mp) })
		for row := 0; row < 2; row++ {
			require.NoError(t, vector.AppendBytes(seed, []byte{1}, false, mp))
		}
		require.NoError(t, exec.BatchFill(0, []uint64{1, 2}, []*vector.Vector{seed}))
		input := vector.NewVec(typ, mp)
		t.Cleanup(func() { input.Free(mp) })
		groups := []uint64{1, 2, 1, 2}
		for range groups {
			require.NoError(t, vector.AppendBytes(input, []byte{2}, false, mp))
		}
		comparisons = 0
		require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{input}))
		require.Equal(t, len(groups), comparisons)
	})
}

func TestBytesMinMaxConstantPreservesCollationRepresentative(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	typ := types.T_varchar.ToType()
	comparisons := 0
	def := bytesMinMaxDef(typ, true, func(x, y []byte) int {
		comparisons++
		if bytes.EqualFold(x, y) {
			return 0
		}
		return bytes.Compare(x, y)
	})
	exec, err := newGroupAggExec(mp, AggIdOfMin, def, false)
	require.NoError(t, err)
	t.Cleanup(exec.Free)
	require.NoError(t, exec.GroupGrow(1))
	seed := vector.NewVec(typ, mp)
	t.Cleanup(func() { seed.Free(mp) })
	require.NoError(t, vector.AppendBytes(seed, []byte("a"), false, mp))
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{seed}))
	constant, err := vector.NewConstBytes(typ, []byte("A"), 8, mp)
	require.NoError(t, err)
	t.Cleanup(func() { constant.Free(mp) })
	comparisons = 0
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{constant}))
	require.Equal(t, 1, comparisons, "collation equality is not byte identity")
	results, err := exec.Flush()
	require.NoError(t, err)
	require.Len(t, results, 1)
	t.Cleanup(func() { results[0].Free(mp) })
	require.Equal(t, []byte("a"), results[0].GetBytesAt(0))
}

func referenceBitOpBytes(t *testing.T, id int64, current, value []byte) []byte {
	t.Helper()
	if current == nil {
		return bytes.Clone(value)
	}
	result := bytes.Clone(current)
	var err error
	switch id {
	case AggIdOfBitAnd:
		err = types.BitAnd(result, result, value)
	case AggIdOfBitOr:
		err = types.BitOr(result, result, value)
	case AggIdOfBitXor:
		err = types.BitXor(result, result, value)
	default:
		t.Fatalf("unexpected aggregate %d", id)
	}
	require.NoError(t, err)
	return result
}

func TestBitOpBytesAbsorbingGroupsBatchesAndControls(t *testing.T) {
	for _, tc := range []struct {
		name      string
		id        int64
		absorbing byte
		neutral   byte
	}{
		{name: "and", id: AggIdOfBitAnd, absorbing: 0x00, neutral: 0xff},
		{name: "or", id: AggIdOfBitOr, absorbing: 0xff, neutral: 0x00},
		{name: "xor control", id: AggIdOfBitXor, absorbing: 0x00, neutral: 0x00},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
			typ := types.New(types.T_varbinary, 3, 0)
			absorbing := bytes.Repeat([]byte{tc.absorbing}, 3)
			batches := []struct {
				values [][]byte
				nulls  []bool
				groups []uint64
			}{
				{
					values: [][]byte{absorbing, {0x0f, 0x55, 0xaa}, {0xf0, 0x0f, 0x55}, absorbing, {0x33, 0xcc, 0xff}, {0xff, 0xff, 0xff}},
					nulls:  []bool{false, false, false, false, true, false},
					groups: []uint64{1, 2, 1, 2, 1, 2},
				},
				{
					values: [][]byte{{0x55, 0xaa, 0x0f}, {0xaa, 0x33, 0xcc}, absorbing, {0x0f, 0xf0, 0x55}},
					groups: []uint64{2, 1, 2, 1},
				},
			}
			exec := makeBitAggExec(mp, tc.id, typ)
			t.Cleanup(exec.Free)
			require.NoError(t, exec.GroupGrow(3))
			want := make([][]byte, 3)
			for _, batch := range batches {
				input := vector.NewVec(typ, mp)
				t.Cleanup(func() { input.Free(mp) })
				require.NoError(t, vector.AppendBytesList(input, batch.values, batch.nulls, mp))
				require.NoError(t, exec.BatchFill(0, batch.groups, []*vector.Vector{input}))
				for row, group := range batch.groups {
					if batch.nulls != nil && batch.nulls[row] {
						continue
					}
					want[group-1] = referenceBitOpBytes(t, tc.id, want[group-1], batch.values[row])
				}
			}
			want[2] = bytes.Repeat([]byte{tc.neutral}, 3)
			results, err := exec.Flush()
			require.NoError(t, err)
			require.Len(t, results, 1)
			t.Cleanup(func() { results[0].Free(mp) })
			for group := range want {
				require.Equal(t, want[group], results[0].GetBytesAt(group))
			}

			bulk := makeBitAggExec(mp, tc.id, typ)
			t.Cleanup(bulk.Free)
			require.NoError(t, bulk.GroupGrow(1))
			input := vector.NewVec(typ, mp)
			t.Cleanup(func() { input.Free(mp) })
			values := [][]byte{absorbing, {0x0f, 0x55, 0xaa}, {0xf0, 0x0f, 0x55}, {0x33, 0xcc, 0xff}}
			require.NoError(t, vector.AppendBytesList(input, values, nil, mp))
			require.NoError(t, bulk.BulkFill(0, []*vector.Vector{input}))
			require.NoError(t, bulk.BulkFill(0, []*vector.Vector{input}))
			var bulkWant []byte
			for repeat := 0; repeat < 2; repeat++ {
				for _, value := range values {
					bulkWant = referenceBitOpBytes(t, tc.id, bulkWant, value)
				}
			}
			bulkResults, err := bulk.Flush()
			require.NoError(t, err)
			require.Len(t, bulkResults, 1)
			t.Cleanup(func() { bulkResults[0].Free(mp) })
			require.Equal(t, bulkWant, bulkResults[0].GetBytesAt(0))
		})
	}
}

func TestBitOpBytesValidationAfterAbsorbing(t *testing.T) {
	for _, tc := range []struct {
		name      string
		id        int64
		absorbing []byte
	}{
		{name: "and", id: AggIdOfBitAnd, absorbing: make([]byte, 511)},
		{name: "or", id: AggIdOfBitOr, absorbing: bytes.Repeat([]byte{0xff}, 511)},
		{name: "xor control", id: AggIdOfBitXor, absorbing: make([]byte, 511)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, sameBatch := range []bool{true, false} {
				t.Run(fmt.Sprintf("same batch=%t", sameBatch), func(t *testing.T) {
					mp := mpool.MustNewZero()
					t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
					typ := types.T_blob.ToType()
					exec := makeBitAggExec(mp, tc.id, typ)
					t.Cleanup(exec.Free)
					require.NoError(t, exec.GroupGrow(1))
					if sameBatch {
						input := vector.NewVec(typ, mp)
						t.Cleanup(func() { input.Free(mp) })
						require.NoError(t, vector.AppendBytesList(input, [][]byte{tc.absorbing, make([]byte, 512)}, nil, mp))
						err := exec.BatchFill(0, []uint64{1, 1}, []*vector.Vector{input})
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidBitwiseAggregateOperandsSize), "%v", err)
					} else {
						initial := vector.NewVec(typ, mp)
						t.Cleanup(func() { initial.Free(mp) })
						require.NoError(t, vector.AppendBytes(initial, tc.absorbing, false, mp))
						require.NoError(t, exec.BulkFill(0, []*vector.Vector{initial}))
						invalid := vector.NewVec(typ, mp)
						t.Cleanup(func() { invalid.Free(mp) })
						require.NoError(t, vector.AppendBytes(invalid, make([]byte, 512), false, mp))
						err := exec.BulkFill(0, []*vector.Vector{invalid})
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidBitwiseAggregateOperandsSize), "%v", err)
					}

					unequal := vector.NewVec(typ, mp)
					t.Cleanup(func() { unequal.Free(mp) })
					require.NoError(t, vector.AppendBytes(unequal, []byte{1, 2}, false, mp))
					err := exec.BulkFill(0, []*vector.Vector{unequal})
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidBitwiseOperandsSize), "%v", err)

					ignored := vector.NewVec(typ, mp)
					t.Cleanup(func() { ignored.Free(mp) })
					require.NoError(t, vector.AppendBytesList(ignored,
						[][]byte{make([]byte, 512), make([]byte, 512)}, []bool{true, false}, mp))
					require.NoError(t, exec.BatchFill(0, []uint64{1, GroupNotMatched}, []*vector.Vector{ignored}))
				})
			}

			t.Run("empty then nonempty", func(t *testing.T) {
				mp := mpool.MustNewZero()
				t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
				exec := makeBitAggExec(mp, tc.id, types.T_blob.ToType())
				t.Cleanup(exec.Free)
				require.NoError(t, exec.GroupGrow(1))
				input := vector.NewVec(types.T_blob.ToType(), mp)
				t.Cleanup(func() { input.Free(mp) })
				require.NoError(t, vector.AppendBytesList(input, [][]byte{{}, {1}}, nil, mp))
				err := exec.BulkFill(0, []*vector.Vector{input})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidBitwiseOperandsSize), "%v", err)
			})
		})
	}
}

func TestBitOpBytesMergeAfterAbsorbing(t *testing.T) {
	for _, tc := range []struct {
		name      string
		id        int64
		absorbing []byte
	}{
		{name: "and", id: AggIdOfBitAnd, absorbing: make([]byte, 1)},
		{name: "or", id: AggIdOfBitOr, absorbing: []byte{0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
			typ := types.T_blob.ToType()
			destination := makeBitAggExec(mp, tc.id, typ)
			t.Cleanup(destination.Free)
			require.NoError(t, destination.GroupGrow(1))
			input := vector.NewVec(typ, mp)
			t.Cleanup(func() { input.Free(mp) })
			require.NoError(t, vector.AppendBytes(input, tc.absorbing, false, mp))
			require.NoError(t, destination.BulkFill(0, []*vector.Vector{input}))

			source := makeBitAggExec(mp, tc.id, typ)
			t.Cleanup(source.Free)
			require.NoError(t, source.GroupGrow(1))
			valid := vector.NewVec(typ, mp)
			t.Cleanup(func() { valid.Free(mp) })
			require.NoError(t, vector.AppendBytes(valid, []byte{0x5a}, false, mp))
			require.NoError(t, source.BulkFill(0, []*vector.Vector{valid}))
			require.NoError(t, destination.BatchMerge(source, 0, []uint64{1}))
			require.Equal(t, []byte{0x5a}, source.(*groupAggExec).state[0].vecs[0].GetBytesAt(0))

			malformed := makeBitAggExec(mp, tc.id, typ).(*groupAggExec)
			t.Cleanup(malformed.Free)
			require.NoError(t, malformed.GroupGrow(1))
			require.NoError(t, vector.SetBytesAt(malformed.state[0].vecs[0], 0, make([]byte, 512), mp))
			malformed.state[0].vecs[0].UnsetNull(0)
			err := destination.BatchMerge(malformed, 0, []uint64{1})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidBitwiseAggregateOperandsSize), "%v", err)
		})
	}
}
