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

package group

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// TestRuneGroupBy groups on RuneX keys and checks the groups and their
// counts against the keys' text: hash codec (H8 for two non-null Rune1, HStr
// otherwise), the compact lookup for Rune1, NULL keys, a mix with an integer
// key, and spill.
func TestRuneGroupBy(t *testing.T) {
	type keyCol struct {
		x        int32
		nullable bool
		ascii    bool // only code points below 256: the compact lookup applies
	}
	for _, tc := range []struct {
		name    string
		keys    []keyCol
		withInt bool
		spill   int64
		mtyp    int32
		compact bool
	}{
		{name: "rune1", keys: []keyCol{{1, false, true}}, mtyp: H8, compact: true},
		{name: "rune1x2", keys: []keyCol{{1, false, true}, {1, false, true}}, mtyp: H8, compact: true},
		{name: "rune1x2-wide", keys: []keyCol{{1, false, false}, {1, false, false}}, mtyp: H8},
		{name: "rune1x2-spill", keys: []keyCol{{1, false, true}, {1, false, false}}, spill: 2, mtyp: H8},
		{name: "rune1-null", keys: []keyCol{{1, true, true}}, mtyp: H8},
		{name: "rune2", keys: []keyCol{{2, false, false}}, mtyp: H8},
		{name: "rune3", keys: []keyCol{{3, true, false}}, mtyp: HStr},
		{name: "rune4-int", keys: []keyCol{{4, false, false}}, withInt: true, mtyp: HStr},
		{name: "rune4x2-spill", keys: []keyCol{{4, true, false}, {2, false, false}}, spill: 2, mtyp: HStr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			t.Cleanup(proc.Free)
			rng := rand.New(rand.NewSource(11))
			cols := len(tc.keys)
			if tc.withInt {
				cols++
			}
			input := batch.NewWithSize(cols)
			t.Cleanup(func() { input.Clean(proc.Mp()) })
			exprs := make([]*plan.Expr, cols)
			appendText := make([]func(string) error, len(tc.keys))
			for i, k := range tc.keys {
				typ, ok := types.NewRuneType(k.x, true, types.CharsetUTF8)
				require.True(t, ok)
				input.Vecs[i] = vector.NewVec(typ, proc.Mp())
				exprs[i] = colExprWithType(int32(i), typ)
				exprs[i].Typ.NotNullable = !k.nullable
				appendRune, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
				require.NoError(t, err)
				vec := input.Vecs[i]
				appendText[i] = func(s string) error { return appendRune(vec, s, proc.Mp()) }
			}
			if tc.withInt {
				input.Vecs[cols-1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				exprs[cols-1] = colExprWithType(int32(cols-1), types.T_int64.ToType())
				exprs[cols-1].Typ.NotNullable = true
			}
			const rows = 4 * hashmap.UnitLimit
			expected := make(map[string]int64)
			for row := 0; row < rows; row++ {
				var key []string
				for i, k := range tc.keys {
					alphabet := []rune{'a', 'A', ' ', 'b', 'é', 0, 0xfe}
					if !k.ascii {
						alphabet = append(alphabet, '中', 0x10ffff)
					}
					if k.nullable && rng.Intn(5) == 0 {
						require.NoError(t, vector.AppendAny(input.Vecs[i], nil, true, proc.Mp()))
						key = append(key, "<null>")
						continue
					}
					rs := make([]rune, 1+rng.Intn(int(k.x)))
					for j := range rs {
						rs[j] = alphabet[rng.Intn(len(alphabet))]
					}
					require.NoError(t, appendText[i](string(rs)))
					key = append(key, string(rs))
				}
				if tc.withInt {
					n := int64(rng.Intn(3))
					require.NoError(t, vector.AppendFixed(input.Vecs[cols-1], n, false, proc.Mp()))
					key = append(key, fmt.Sprint(n))
				}
				expected[strings.Join(key, "|")]++
			}
			input.SetRowCount(rows)

			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			g := newGroupOp(proc, exprs, []aggexec.AggFuncExecExpression{countStarAgg()})
			g.SpillMem = tc.spill
			g.AppendChild(child)
			allocation := installGroupTestAllocation(t, g, proc, 64<<20)
			t.Cleanup(func() {
				g.Free(proc, false, nil)
				finalizeGroupTestAllocation(t, g, allocation)
			})
			require.NoError(t, g.Prepare(proc))
			got := make(map[string]int64)
			for {
				result, err := vm.Exec(g, proc)
				require.NoError(t, err)
				if result.Batch == nil {
					break
				}
				counts := vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[cols])
				for row, count := range counts {
					var key []string
					for i := 0; i < cols; i++ {
						vec := result.Batch.Vecs[i]
						require.Equal(t, input.Vecs[i].GetType().Oid, vec.GetType().Oid)
						if vec.IsNull(uint64(row)) {
							key = append(key, "<null>")
						} else {
							key = append(key, types.ValueText(*vec.GetType(), vector.GetAny(vec, row, false)))
						}
					}
					got[strings.Join(key, "|")] += count
				}
			}
			require.Equal(t, expected, got)
			require.EqualValues(t, tc.mtyp, g.ctr.mtyp, "hash key codec")
			stats := g.OpAnalyzer.GetOpStats().ExtraStats
			if tc.compact {
				require.Positive(t, stats["GroupCompactLookupRows"])
			}
			if tc.spill != 0 {
				require.Positive(t, stats["GroupSpillRecords"])
			}
		})
	}
}
