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

package hashjoin

import (
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// runeKeyBatch makes a one-column batch of RuneX type typ from keys, "" for
// a NULL row when null[i].
func runeKeyBatch(t *testing.T, proc *process.Process, typ types.Type, keys []string, null []bool) *batch.Batch {
	appendText, err := vector.TextAppender(typ, types.TextParseOptions{Loc: time.UTC})
	require.NoError(t, err)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(typ, proc.Mp())
	for i, k := range keys {
		if null[i] {
			require.NoError(t, vector.AppendAny(bat.Vecs[0], nil, true, proc.Mp()))
		} else {
			require.NoError(t, appendText(bat.Vecs[0], k, proc.Mp()))
		}
	}
	bat.SetRowCount(len(keys))
	return bat
}

// TestRuneHashJoin: an inner hash join on RuneX keys pairs exactly the rows
// whose keys have equal text, NULL matching nothing; one-key widths cover the
// integer map (Rune1, Rune2) and the string map (Rune3, Rune4).
func TestRuneHashJoin(t *testing.T) {
	rng := rand.New(rand.NewSource(13))
	alphabet := []rune{'a', 'A', ' ', 'é', '中', 0x10ffff}
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		typ, _ := types.NewRuneType(x, true, types.CharsetUTF8)
		gen := func(n int) ([]string, []bool) {
			keys, null := make([]string, n), make([]bool, n)
			for i := range keys {
				if rng.Intn(8) == 0 {
					null[i] = true
					continue
				}
				rs := make([]rune, rng.Intn(int(x)+1))
				for j := range rs {
					rs[j] = alphabet[rng.Intn(3+int(x))%len(alphabet)]
				}
				keys[i] = string(rs)
			}
			return keys, null
		}
		buildKeys, buildNull := gen(300)
		probeKeys, probeNull := gen(400)

		var want []string
		for i, p := range probeKeys {
			for j, b := range buildKeys {
				if !probeNull[i] && !buildNull[j] && p == b {
					want = append(want, p+"|"+b)
				}
			}
		}
		sort.Strings(want)

		conds := [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}}
		tc := newTestCase(t, []types.Type{typ}, []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)}, conds)
		tc.arg.JoinType = plan.Node_INNER
		tc.arg.NonEqCond = nil
		resetHashBuildChildrenWithBatch(tc.barg, runeKeyBatch(t, tc.proc, typ, buildKeys, buildNull))
		resetChildrenWithBatch(tc.arg, runeKeyBatch(t, tc.proc, typ, probeKeys, probeNull))

		require.NoError(t, tc.arg.Prepare(tc.proc))
		require.NoError(t, tc.barg.Prepare(tc.proc))
		res, err := vm.Exec(tc.barg, tc.proc)
		require.NoError(t, err)
		require.Nil(t, res.Batch)
		var got []string
		for {
			res, err = vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			if res.Batch == nil {
				break
			}
			for row := 0; row < res.Batch.RowCount(); row++ {
				var pair [2]string
				for c := 0; c < 2; c++ {
					vec := res.Batch.Vecs[c]
					require.Equal(t, typ.Oid, vec.GetType().Oid)
					require.False(t, vec.IsNull(uint64(row)))
					pair[c] = types.ValueText(typ, vector.GetAny(vec, row, false))
				}
				got = append(got, pair[0]+"|"+pair[1])
			}
		}
		sort.Strings(got)
		require.Equal(t, want, got, typ.Oid.String())

		tc.arg.Free(tc.proc, false, nil)
		freeTestChildren(tc.arg)
		tc.barg.Free(tc.proc, false, nil)
		freeTestChildren(tc.barg)
		tc.proc.Free()
		tc.cancel()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}
}
