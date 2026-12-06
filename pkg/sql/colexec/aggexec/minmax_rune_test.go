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
	"math/rand"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestRuneMinMaxMatchesVarchar: MIN and MAX of a RuneX column, by group,
// equal MIN and MAX of the same values as a VARCHAR of the same collation,
// through a spill round trip and a merge.
func TestRuneMinMaxMatchesVarchar(t *testing.T) {
	for _, charset := range []uint8{types.CharsetLegacy, types.CharsetUTF8MB4Bin, types.CharsetUTF8} {
		testRuneMinMaxMatchesVarchar(t, charset)
	}
}

func testRuneMinMaxMatchesVarchar(t *testing.T, charset uint8) {
	mp := mpool.MustNewZero()
	rng := rand.New(rand.NewSource(5))
	alphabet := []rune{'\t', ' ', 'a', 'A', 'b', 'B', 'é', 'É', '中', 0x10ffff}
	const rows, groups = 200, 7
	varchar := types.T_varchar.ToType()
	varchar.Charset = charset
	for x := int32(1); x <= types.MaxRuneLen; x++ {
		rt, _ := types.NewRuneType(x, true, charset)
		appendRune, err := vector.TextAppender(rt, types.TextParseOptions{Loc: time.UTC})
		require.NoError(t, err)
		runes := vector.NewVec(rt, mp)
		strs := vector.NewVec(varchar, mp)
		grps := make([]uint64, rows)
		for i := 0; i < rows; i++ {
			grps[i] = uint64(rng.Intn(groups) + 1)
			if rng.Intn(6) == 0 {
				require.NoError(t, vector.AppendAny(runes, nil, true, mp))
				require.NoError(t, vector.AppendBytes(strs, nil, true, mp))
				continue
			}
			rs := make([]rune, rng.Intn(int(x)+1))
			for j := range rs {
				rs[j] = alphabet[rng.Intn(len(alphabet))]
			}
			require.NoError(t, appendRune(runes, string(rs), mp))
			require.NoError(t, vector.AppendBytes(strs, []byte(string(rs)), false, mp))
		}
		grps[0] = groups + 1 // a group of only one row
		for _, isMin := range []bool{true, false} {
			aggID := AggIdOfMax
			if isMin {
				aggID = AggIdOfMin
			}
			run := func(typ types.Type, vec *vector.Vector) []string {
				exec := makeMinMaxExec(mp, aggID, isMin, typ)
				defer exec.Free()
				require.NoError(t, exec.GroupGrow(groups+1))
				half := rows / 2
				require.NoError(t, exec.BatchFill(0, grps[:half], []*vector.Vector{vec}))

				// the second half in another exec, spilled, reloaded and merged
				other := makeMinMaxExec(mp, aggID, isMin, typ)
				defer other.Free()
				require.NoError(t, other.GroupGrow(groups+1))
				require.NoError(t, other.BatchFill(half, grps[half:], []*vector.Vector{vec}))
				var spilled bytes.Buffer
				all := make([]int64, groups+1)
				merge := make([]uint64, groups+1)
				for i := range all {
					all[i] = int64(i)
					merge[i] = uint64(i + 1)
				}
				require.NoError(t, other.(SpillStateCodec).SaveSpillIntermediateRows(0, all, &spilled))
				reloaded := makeMinMaxExec(mp, aggID, isMin, typ)
				defer reloaded.Free()
				require.NoError(t, reloaded.(SpillStateCodec).UnmarshalSpillFromReader(bytes.NewReader(spilled.Bytes()), mp))
				require.NoError(t, exec.BatchMerge(reloaded, 0, merge))

				results, err := exec.Flush()
				require.NoError(t, err)
				out := make([]string, 0, groups+1)
				for _, r := range results {
					require.Equal(t, typ.Oid, r.GetType().Oid)
					for i := 0; i < r.Length(); i++ {
						if r.IsNull(uint64(i)) {
							out = append(out, "<null>")
						} else {
							out = append(out, types.ValueText(typ, vector.GetAny(r, i, false)))
						}
					}
					r.Free(mp)
				}
				return out
			}
			want := run(varchar, strs)
			got := run(rt, runes)
			require.Len(t, got, groups+1)
			require.Equal(t, want, got, "%s charset=%d min=%v", rt.Oid, charset, isMin)
		}
		runes.Free(mp)
		strs.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
