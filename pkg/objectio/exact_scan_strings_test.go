// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

// TestExactScanStringIn: TPC-H Q12's l_shipmode IN ('MAIL', 'SHIP') beside
// its date comparison keeps exactly the rows a per-row reference keeps, on a
// plain and on a dictionary-coded column, with NULLs, and with CHAR's
// trailing-space rule; the kept rows' strings are copied out intact.
func TestExactScanStringIn(t *testing.T) {
	modes := []string{"MAIL", "SHIP", "AIR", "RAIL", "TRUCK", "REG AIR", "FOB", "MAIL  "}
	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		for _, coded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/coded=%t", oid, coded), func(t *testing.T) {
				testExactScanStringIn(t, oid, coded, modes)
			})
		}
	}
}

func testExactScanStringIn(t *testing.T, oid types.T, coded bool, modes []string) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	const n = 1000
	strTyp := types.New(oid, 10, 0)
	dateTyp := types.T_date.ToType()
	shipmode := vector.NewVec(strTyp, mp)
	commit, receipt := vector.NewVec(dateTyp, mp), vector.NewVec(dateTyp, mp)
	t.Cleanup(func() { shipmode.Free(mp); commit.Free(mp); receipt.Free(mp) })
	values := make([]string, n)
	nulls := make([]bool, n)
	for i := range values {
		values[i] = modes[(i*7)%len(modes)]
		nulls[i] = i%101 == 7
		require.NoError(t, vector.AppendBytes(shipmode, []byte(values[i]), nulls[i], mp))
		require.NoError(t, vector.AppendFixed(commit, types.Date(i%50), false, mp))
		require.NoError(t, vector.AppendFixed(receipt, types.Date((i*13)%50), false, mp))
	}
	stored := shipmode
	if coded {
		stored = vector.NewVec(strTyp, mp)
		t.Cleanup(func() { stored.Free(mp) })
		ok, err := vector.EncodeDict(stored, shipmode, mp)
		require.NoError(t, err)
		require.True(t, ok)
	}
	entries := []fileservice.IOEntry{exactEntry(t, stored), exactEntry(t, commit), exactEntry(t, receipt)}
	typs := []types.Type{strTyp, dateTyp, dateTyp}
	padSpace := oid == types.T_char
	predicates := []ExactScanPredicate{
		{Column: 1, Against: 2, Compare: true, Type: dateTyp, Op: ExactScanLT},
		{Column: 0, Type: strTyp, Op: ExactScanIn, Values: [][]byte{[]byte("MAIL"), []byte("SHIP")}, PadSpace: padSpace},
	}
	var want []int64
	for i := 0; i < n; i++ {
		v := values[i]
		if padSpace {
			v = string(bytes.TrimRight([]byte(v), " "))
		}
		if !nulls[i] && i%50 < (i*13)%50 && (v == "MAIL" || v == "SHIP") {
			want = append(want, int64(i))
		}
	}
	state := NewExactScanState(NewExactScanFilter(predicates))
	defer state.Close()
	dsts := []*vector.Vector{vector.NewVec(strTyp, mp), vector.NewVec(dateTyp, mp), vector.NewVec(dateTyp, mp)}
	defer func() {
		for _, dst := range dsts {
			dst.Free(mp)
		}
	}()
	stats, err := MaterializeExactScan(t.Context(), entries, typs, dsts, nil, state, nil, mp)
	require.NoError(t, err)
	require.True(t, stats.Applied, "a string column no longer forces the generic path")
	require.Equal(t, len(want), dsts[0].Length())
	for k, row := range want {
		require.Equal(t, values[row], dsts[0].GetStringAt(k))
		require.Equal(t, types.Date(int(row)%50), vector.MustFixedColNoTypeCheck[types.Date](dsts[1])[k])
	}
}

func TestExactScanStringInAdmission(t *testing.T) {
	str := types.T_varchar.ToType()
	require.Nil(t, NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: str, Op: ExactScanIn}}), "empty list")
	require.Nil(t, NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: types.T_int64.ToType(), Op: ExactScanIn, Values: [][]byte{{1}}}}))
	values := [][]byte{[]byte("a")}
	f := NewExactScanFilter([]ExactScanPredicate{{Column: 0, Type: str, Op: ExactScanIn, Values: values}})
	require.NotNil(t, f)
	values[0][0] = 'b'
	require.True(t, f.predicates[0].members.contains([]byte("a")), "the filter owns its members")
}

// TestExactStringSetLengths: a short list (compared member by member) and a
// long one (a map) agree with a reference on hits, misses, duplicates and
// CHAR's trailing spaces.
func TestExactStringSetLengths(t *testing.T) {
	for _, members := range []int{1, 2, exactStringShortMembers, exactStringShortMembers + 1, 40} {
		for _, padSpace := range []bool{false, true} {
			t.Run(fmt.Sprintf("members=%d/pad=%t", members, padSpace), func(t *testing.T) {
				var values [][]byte
				want := map[string]bool{}
				for i := range members {
					value := fmt.Sprintf("m%02d", i)
					values = append(values, []byte(value))
					want[value] = true
				}
				values = append(values, []byte("m00")) // a duplicate
				set := newExactStringSet(values, padSpace)
				require.Equal(t, len(values) <= exactStringShortMembers, set.keys == nil, "short lists skip the map")
				for i := range members + 3 {
					probe := fmt.Sprintf("m%02d", i)
					require.Equal(t, want[probe], set.contains([]byte(probe)), probe)
					require.Equal(t, want[probe] && padSpace, set.contains([]byte(probe+"  ")), probe+" with trailing spaces")
				}
				require.False(t, set.contains(nil))
			})
		}
	}
}
