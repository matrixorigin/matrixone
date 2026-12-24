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

package group

import (
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestCompactDictTupleLookup: two DICT key columns, Rune1 or CHAR(1), take
// the codes, hits and group IDs of the same rows FLAT, chunk by chunk and at
// any offset; an entry without a compact code makes the chunk ineligible on
// both.
func TestCompactDictTupleLookup(t *testing.T) {
	for _, oid := range []types.T{types.T_rune1, types.T_char} {
		t.Run(oid.String(), func(t *testing.T) {
			mp := mpool.MustNewZero()
			r := rand.New(rand.NewSource(59))
			const rows = 3000
			values := [][]string{{"A", "N", "R", ""}, {"F", "O", " ", "x"}}
			newCol := func() *vector.Vector { return vector.NewVec(types.New(oid, 1, 0), mp) }
			appendValue := func(vec *vector.Vector, s string) {
				if oid == types.T_rune1 {
					v := types.Rune1{types.RuneFill}
					if s != "" {
						v[0] = rune(s[0])
					}
					require.NoError(t, vector.AppendFixed(vec, v, false, mp))
				} else {
					require.NoError(t, vector.AppendBytes(vec, []byte(s), false, mp))
				}
			}
			flat := []*vector.Vector{newCol(), newCol()}
			for i := 0; i < rows; i++ {
				for col := range flat {
					appendValue(flat[col], values[col][r.Intn(len(values[col]))])
				}
			}
			dict := []*vector.Vector{newCol(), newCol()}
			for col := range dict {
				ok, err := vector.EncodeDict(dict[col], flat[col], mp)
				require.NoError(t, err)
				require.True(t, ok)
			}
			newCtr := func() *container {
				ctr := &container{mp: mp}
				ctr.hr.mp = mp
				ctr.hr.compactRows = 2 * hashmap.UnitLimit
				return ctr
			}
			fc, dc := newCtr(), newCtr()
			var next uint64
			for start := 0; start < rows; {
				count := min(1+r.Intn(hashmap.UnitLimit), rows-start)
				for pass := 0; pass < 2; pass++ {
					fp, fhit, err := fc.previewCompactGroups(flat, start, count)
					require.NoError(t, err)
					dp, dhit, err := dc.previewCompactGroups(dict, start, count)
					require.NoError(t, err)
					require.Equal(t, fhit, dhit)
					require.Equal(t, fc.hr.compact.eligible, dc.hr.compact.eligible)
					require.Equal(t, fc.hr.compact.codes[:count], dc.hr.compact.codes[:count])
					if fhit {
						require.Equal(t, fp.values, dp.values)
						break
					}
					// Give every new code an ID, as the generic insert would.
					ids := make([]uint64, count)
					seen := map[uint32]uint64{}
					for i, code := range fc.hr.compact.codes[:count] {
						if id := fc.hr.compact.ids[code]; id != 0 {
							ids[i] = id
						} else if id, ok := seen[code]; ok {
							ids[i] = id
						} else {
							next++
							seen[code], ids[i] = next, next
						}
					}
					fc.hr.publishCompactGroups(ids)
					dc.hr.publishCompactGroups(ids)
				}
				require.True(t, dict[0].IsDict() && dict[1].IsDict(), "the lookup reads codes")
				start += count
			}

			// A value without a compact code: neither lookup takes the chunk.
			for col := range flat {
				appendValue(flat[col], "")
			}
			if oid == types.T_rune1 {
				vector.MustFixedColNoTypeCheck[types.Rune1](flat[1])[rows] = types.Rune1{0x4e2d}
			} else {
				require.NoError(t, vector.SetBytesAt(flat[1], rows, []byte("AB"), mp))
			}
			for col := range dict {
				dict[col].Free(mp)
				dict[col] = newCol()
				ok, err := vector.EncodeDict(dict[col], flat[col], mp)
				require.NoError(t, err)
				require.True(t, ok)
			}
			_, fhit, err := fc.previewCompactGroups(flat, rows-10, 11)
			require.NoError(t, err)
			_, dhit, err := dc.previewCompactGroups(dict, rows-10, 11)
			require.NoError(t, err)
			require.False(t, fhit)
			require.False(t, dhit)
			require.Equal(t, fc.hr.compact.eligible, dc.hr.compact.eligible)

			fc.hr.Free0()
			dc.hr.Free0()
			for col := range flat {
				flat[col].Free(mp)
				dict[col].Free(mp)
			}
			require.Zero(t, mp.CurrNB())
		})
	}
}
