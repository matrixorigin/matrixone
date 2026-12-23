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

package vector

import (
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// randomDictMask returns a mask over rows rows of a random density, and its
// rows as a list.
func randomDictMask(t *testing.T, r *rand.Rand, rows int, mp *mpool.MPool) (*bitmap.Bitmap, []int64) {
	mask := new(bitmap.Bitmap)
	require.NoError(t, mask.InitWithSize(int64(rows), mp))
	keep := []int{0, 3, 50, 97, 100}[r.Intn(5)]
	var sels []int64
	for i := 0; i < rows; i++ {
		if r.Intn(100) < keep {
			mask.Add(uint64(i))
			sels = append(sels, int64(i))
		}
	}
	return mask, sels
}

func TestCopyDictByMask(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(41))
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			src := buildDictSource(t, c, mp, r)
			dict := NewVec(c.typ, mp)
			ok, err := EncodeDict(dict, src, mp)
			require.NoError(t, err)
			require.True(t, ok)

			// One destination, reused as a scan reuses its own.
			dst := NewVec(c.typ, mp)
			for iter := 0; iter < 12; iter++ {
				mask, sels := randomDictMask(t, r, c.rows, mp)
				dst.CleanOnlyData()
				ok, err := CopyDictByMask(dst, dict, mask, mp)
				require.NoError(t, err)
				require.True(t, ok)
				require.True(t, dst.IsDict())
				want := NewVec(c.typ, mp)
				require.NoError(t, want.Union(src, sels, mp))
				requireSameDictRows(t, want, dst)
				want.Free(mp)
				mask.Free()
			}
			// A FLAT source is not copied, and dst is left as it was.
			mask, _ := randomDictMask(t, r, c.rows, mp)
			dst.CleanOnlyData()
			ok, err = CopyDictByMask(dst, src, mask, mp)
			require.NoError(t, err)
			require.False(t, ok)
			require.Zero(t, dst.Length())
			mask.Free()

			dst.Free(mp)
			dict.Free(mp)
			src.Free(mp)
		})
	}
	require.Zero(t, mp.CurrNB())
}

func TestDictShrinkKeepsCodes(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(43))
	for _, c := range dictCases {
		t.Run(c.name, func(t *testing.T) {
			src := buildDictSource(t, c, mp, r)
			for iter := 0; iter < 8; iter++ {
				dict := NewVec(c.typ, mp)
				ok, err := EncodeDict(dict, src, mp)
				require.NoError(t, err)
				require.True(t, ok)
				want, err := src.Dup(mp)
				require.NoError(t, err)
				mask, sels := randomDictMask(t, r, c.rows, mp)
				switch iter % 3 {
				case 0:
					require.NoError(t, dict.ShrinkByRows(sels, mp))
					require.NoError(t, want.ShrinkByRows(sels, mp))
				case 1:
					require.NoError(t, dict.ShrinkByMask(mask, false, 0, mp))
					require.NoError(t, want.ShrinkByMask(mask, false, 0, mp))
				default:
					require.NoError(t, dict.ShrinkByMask(mask, true, 0, mp))
					require.NoError(t, want.ShrinkByMask(mask, true, 0, mp))
				}
				require.True(t, dict.IsDict(), "an owned DICT vector shrinks its codes")
				requireSameDictRows(t, want, dict)
				mask.Free()
				want.Free(mp)
				dict.Free(mp)
			}
			src.Free(mp)
		})
	}
	require.Zero(t, mp.CurrNB())
}

func TestDictEntryAccessors(t *testing.T) {
	mp := mpool.MustNewZero()
	r := rand.New(rand.NewSource(47))
	for _, c := range dictCases {
		src := buildDictSource(t, c, mp, r)
		dict := NewVec(c.typ, mp)
		ok, err := EncodeDict(dict, src, mp)
		require.NoError(t, err)
		require.True(t, ok)
		var view Vector
		dict.DictEntries(&view)
		codes := dict.DictCodes()
		for i := 0; i < dict.Length(); i++ {
			if dict.IsNull(uint64(i)) {
				continue
			}
			switch c.typ.Oid {
			case types.T_int32:
				require.Equal(t, GetFixedAtNoTypeCheck[int32](src, i), DictFixedEntries[int32](dict)[codes[i]])
			case types.T_int64:
				require.Equal(t, GetFixedAtNoTypeCheck[int64](src, i), DictFixedEntries[int64](dict)[codes[i]])
			case types.T_decimal128:
				require.Equal(t, GetFixedAtNoTypeCheck[types.Decimal128](src, i), DictFixedEntries[types.Decimal128](dict)[codes[i]])
			default:
				entries, area := DictVarlenaEntries(dict)
				require.Equal(t, src.GetStringAt(i), entries[codes[i]].UnsafeGetString(area))
			}
		}
		require.Equal(t, view.Length(), len(DictFixedEntries[uint8](dict)))
		dict.Free(mp)
		src.Free(mp)
	}
	require.Zero(t, mp.CurrNB())
}
