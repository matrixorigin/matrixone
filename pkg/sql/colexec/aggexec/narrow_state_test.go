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
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// A narrow sum state is an in-memory form only. Its oracle is the same
// executor made wide before its first row: given the same calls, the two must
// flush the same results and write byte-identical intermediate and spill
// states, whether the narrow sums stay narrow, overflow int64 in the middle
// of a call, or meet a value that does not fit int64.

const narrowTestGroups = 2*AggBatchSize + 1000

type narrowTestCase struct {
	name  string
	param types.Type
	// value returns row i's unscaled value; null reports a NULL row.
	value func(r *rand.Rand, i int) (lo, hi uint64, null bool)
	// staysNarrow reports whether every chunk must stay narrow.
	staysNarrow bool
}

func narrowTestCases() []narrowTestCase {
	small := func(r *rand.Rand, i int) (uint64, uint64, bool) {
		v := r.Int63n(2_000_000) - 1_000_000
		return uint64(v), uint64(v >> 63), i%97 == 0
	}
	// Close to the largest DECIMAL64 value: a hot group's sum leaves int64
	// after about ten of its rows (narrowTestGroupIDs), in the middle of a call.
	large := func(r *rand.Rand, i int) (uint64, uint64, bool) {
		v := int64(999_999_999_999_999_999) - r.Int63n(1<<40)
		if i%7 == 0 {
			v = -v
		}
		return uint64(v), uint64(v >> 63), false
	}
	var cases []narrowTestCase
	for _, p := range []types.Type{types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal128, 38, 4)} {
		cases = append(cases,
			narrowTestCase{name: p.String() + "/fits", param: p, value: small, staysNarrow: true},
			narrowTestCase{name: p.String() + "/overflows", param: p, value: large})
	}
	// A Decimal128 value beyond int64 widens the state by itself.
	wideValue := func(r *rand.Rand, i int) (uint64, uint64, bool) {
		if i == 3000 {
			return 5, 1, false // 2^64 + 5
		}
		return small(r, i)
	}
	cases = append(cases, narrowTestCase{
		name: "decimal128/wide-value", param: types.New(types.T_decimal128, 38, 4), value: wideValue})
	return cases
}

func narrowTestInput(t *testing.T, mp *mpool.MPool, tc narrowTestCase, rows int) *vector.Vector {
	r := rand.New(rand.NewSource(1))
	vec := vector.NewVec(tc.param, mp)
	for i := range rows {
		lo, hi, null := tc.value(r, i)
		var err error
		switch tc.param.Oid {
		case types.T_decimal64:
			err = vector.AppendFixed(vec, types.Decimal64(lo), null, mp)
		case types.T_decimal128:
			err = vector.AppendFixed(vec, types.Decimal128{B0_63: lo, B64_127: hi}, null, mp)
		}
		require.NoError(t, err)
	}
	return vec
}

func narrowTestGroupIDs(rows int) []uint64 {
	r := rand.New(rand.NewSource(2))
	groups := make([]uint64, rows)
	for i := range groups {
		switch {
		case i%101 == 0:
			groups[i] = GroupNotMatched
		case i%4 == 0:
			groups[i] = uint64(i%8) + 1 // a few hot groups
		default:
			groups[i] = uint64(r.Intn(narrowTestGroups)) + 1
		}
	}
	return groups
}

// narrowTestExec is a group aggregate whose state can be widened.
type narrowTestExec interface {
	GroupAggFuncExec
	widenIfNarrow() error
}

func newNarrowTestExec(t *testing.T, mp *mpool.MPool, id int64, param types.Type, wide bool) narrowTestExec {
	exec, err := MakeGroupAgg(mp, id, false, nil, nil, param)
	require.NoError(t, err)
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
	require.NoError(t, exec.GroupGrow(narrowTestGroups))
	n, ok := exec.(narrowTestExec)
	require.True(t, ok, "%T", exec)
	if wide {
		require.NoError(t, n.widenIfNarrow())
	}
	return n
}

func narrowTestChunks(t *testing.T, exec AggFuncExec) []aggState {
	switch e := exec.(type) {
	case *sumAvgDecExec[types.Decimal64, types.Decimal256]:
		return e.state
	case *sumAvgDecExec[types.Decimal128, types.Decimal256]:
		return e.state
	case *sumDecimal64FastExec:
		return e.state
	}
	t.Fatalf("unexpected executor %T", exec)
	return nil
}

func encodedFlush(t *testing.T, exec AggFuncExec) []byte {
	vecs, err := exec.Flush()
	require.NoError(t, err)
	var out bytes.Buffer
	for _, v := range vecs {
		b, err := v.MarshalBinary()
		require.NoError(t, err)
		out.Write(b)
		v.Free(v.MPool())
	}
	return out.Bytes()
}

func TestNarrowSumStateMatchesWideState(t *testing.T) {
	const rows = 40_000
	for _, tc := range narrowTestCases() {
		for _, id := range []int64{AggIdOfSum, AggIdOfAvg} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, id), func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
				input := narrowTestInput(t, mp, tc, rows)
				defer input.Free(mp)
				groups := narrowTestGroupIDs(rows)

				narrow := newNarrowTestExec(t, mp, id, tc.param, false)
				defer narrow.Free()
				wide := newNarrowTestExec(t, mp, id, tc.param, true)
				defer wide.Free()
				for _, chunk := range narrowTestChunks(t, narrow) {
					require.True(t, isNarrow(chunk.vecs[0]), "a decimal sum starts narrow")
				}

				// Calls of the group operator's size, and one single row.
				fill := func(exec AggFuncExec) {
					for start := 0; start < rows; start += 256 {
						end := min(start+256, rows)
						require.NoError(t, exec.BatchFill(start, groups[start:end], []*vector.Vector{input}))
					}
				}
				fill(narrow)
				fill(wide)

				narrowed := false
				for _, chunk := range narrowTestChunks(t, narrow) {
					narrowed = narrowed || isNarrow(chunk.vecs[0])
				}
				if tc.staysNarrow {
					for _, chunk := range narrowTestChunks(t, narrow) {
						require.True(t, isNarrow(chunk.vecs[0]))
					}
				} else {
					require.False(t, narrowed, "a sum beyond int64 widens every chunk")
				}

				// The intermediate, per-chunk and spill encodings are unchanged.
				flags := make([][]uint8, len(narrowTestChunks(t, wide)))
				for i, chunk := range narrowTestChunks(t, wide) {
					flags[i] = bytes.Repeat([]byte{1}, int(chunk.length))
					flags[i][0] = 0
				}
				encode := func(exec narrowTestExec) (all, chunk, spill []byte) {
					var a, c, s bytes.Buffer
					require.NoError(t, exec.SaveIntermediateResult(int64(narrowTestGroups), flags, &a))
					require.NoError(t, exec.SaveIntermediateResultOfChunk(1, &c))
					require.NoError(t, exec.SaveSpillIntermediateRows(2, []int64{0, 7, 999}, &s))
					return a.Bytes(), c.Bytes(), s.Bytes()
				}
				na, nc, ns := encode(narrow)
				wa, wc, ws := encode(wide)
				require.Equal(t, wa, na)
				require.Equal(t, wc, nc)
				require.Equal(t, ws, ns)
				if tc.staysNarrow {
					// Writing reads a wire view; the state itself stays narrow.
					require.True(t, isNarrow(narrowTestChunks(t, narrow)[1].vecs[0]))
				}

				// A decoded state flushes as the wide one does.
				decoded := newNarrowTestExec(t, mp, id, tc.param, false)
				defer decoded.Free()
				require.NoError(t, decoded.UnmarshalFromReader(bytes.NewReader(wc), mp))
				for _, chunk := range narrowTestChunks(t, decoded) {
					require.False(t, isNarrow(chunk.vecs[0]), "decoded chunks keep the wire type")
				}
				respilled := newNarrowTestExec(t, mp, id, tc.param, false)
				defer respilled.Free()
				require.NoError(t, respilled.UnmarshalSpillFromReader(bytes.NewReader(ns), mp))
				var again bytes.Buffer
				require.NoError(t, respilled.SaveSpillIntermediateRows(0, []int64{0, 1, 2}, &again))
				require.Equal(t, ws, again.Bytes())

				require.Equal(t, encodedFlush(t, wide), encodedFlush(t, narrow))
			})
		}
	}
}

// A narrow state merges into a narrow one, and a single-row Fill after
// narrow calls widens the state first: both end where the wide state does.
func TestNarrowSumStateMergeAndRowFill(t *testing.T) {
	const rows = 20_000
	for _, tc := range narrowTestCases() {
		for _, id := range []int64{AggIdOfSum, AggIdOfAvg} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, id), func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
				input := narrowTestInput(t, mp, tc, rows)
				defer input.Free(mp)
				groups := narrowTestGroupIDs(rows)
				vecs := []*vector.Vector{input}

				wide := newNarrowTestExec(t, mp, id, tc.param, true)
				defer wide.Free()
				require.NoError(t, wide.BatchFill(0, groups, vecs))

				left := newNarrowTestExec(t, mp, id, tc.param, false)
				defer left.Free()
				right := newNarrowTestExec(t, mp, id, tc.param, false)
				defer right.Free()
				half := rows / 2
				require.NoError(t, left.BatchFill(0, groups[:half-1], vecs))
				// One row through Fill, between two narrow calls.
				if g := groups[half-1]; g != GroupNotMatched {
					require.NoError(t, left.Fill(int(g-1), half-1, vecs))
				}
				require.NoError(t, right.BatchFill(half, groups[half:], vecs))
				identity := make([]uint64, narrowTestGroups)
				for i := range identity {
					identity[i] = uint64(i) + 1
				}
				require.NoError(t, left.BatchMerge(right, 0, identity))
				require.Equal(t, encodedFlush(t, wide), encodedFlush(t, left))
			})
		}
	}
}

// The wire scratch is charged to the aggregate's allocation account like its
// chunks, and released with them.
func TestNarrowSumStateReleasesItsAccount(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
	_, account, allocation := newTestAggregateAllocation(t)
	param := types.New(types.T_decimal128, 38, 4)
	exec, err := MakeGroupAgg(mp, AggIdOfSum, false, allocation, nil, param)
	require.NoError(t, err)
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
	require.NoError(t, exec.GroupGrow(narrowTestGroups))
	input := narrowTestInput(t, mp, narrowTestCases()[2], 1000)
	defer input.Free(mp)
	require.NoError(t, exec.BatchFill(0, narrowTestGroupIDs(1000), []*vector.Vector{input}))
	require.True(t, isNarrow(narrowTestChunks(t, exec)[0].vecs[0]))
	var spill bytes.Buffer
	before := account.Snapshot().Used
	require.NoError(t, exec.SaveSpillIntermediateRows(0, []int64{0, 1}, &spill))
	require.NotNil(t, exec.(*sumAvgDecExec[types.Decimal128, types.Decimal256]).wireScratch)
	require.Greater(t, account.Snapshot().Used, before, "the scratch is charged")
	exec.Free()
	require.NoError(t, exec.ClearAllocationAccount(allocation))
	require.Zero(t, account.Snapshot().Used)
}
