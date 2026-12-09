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

package disttae

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func makeCachedIndexPrefixBlock(lower, upper string) objectio.ColumnBlockMeta {
	zm := index.BuildZM(types.T_varchar, []byte(lower))
	index.UpdateZM(zm, []byte(upper))
	return objectio.ColumnBlockMeta{Rows: objectio.BlockMaxRows, ZoneMap: [objectio.ZoneMapSize]byte(zm)}
}

func TestCachedIndexPrefixBounds(t *testing.T) {
	keyType := types.T_varchar.ToType()
	for _, tc := range []struct {
		name, prefix string
		block        objectio.ColumnBlockMeta
		want         uint64
	}{
		{"whole block", "b", makeCachedIndexPrefixBlock("b1", "b9"), objectio.BlockMaxRows},
		{"lower endpoint only", "b", makeCachedIndexPrefixBlock("b1", "c1"), 0},
		{"upper endpoint only", "c", makeCachedIndexPrefixBlock("b1", "c1"), 0},
		{"rounded max has no flag", "b", makeCachedIndexPrefixBlock("b1", "b"+strings.Repeat("x", 31)), 0},
		{"truncated minimum", "b", makeCachedIndexPrefixBlock("b1"+strings.Repeat("x", 30), "b9"), 0},
		{"saturated maximum", "b", makeCachedIndexPrefixBlock("b1", strings.Repeat("\xff", 31)), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := 10
			rows := cachedIndexPrefixRows(t.Context(), 1, func(uint32) (objectio.ColumnBlockMeta, bool) {
				return tc.block, true
			}, keyType, []byte(tc.prefix), 0, &budget)
			require.Equal(t, tc.want, rows)
		})
	}
	rounded := makeCachedIndexPrefixBlock("b1", "b"+strings.Repeat("x", 31))
	require.False(t, index.ZM(rounded.ZoneMap[:]).MaxTruncated())
}

func TestCachedIndexPrefixSeek(t *testing.T) {
	// The range is near the end of a large sorted object, bracketed by blocks
	// which meet the prefix but cannot be counted in full.
	blocks := make([]objectio.ColumnBlockMeta, 1024)
	for i := range blocks {
		key := fmt.Sprintf("%04d", i)
		blocks[i] = makeCachedIndexPrefixBlock(key+"1", key+"9")
	}
	blocks[997] = makeCachedIndexPrefixBlock("09971", "09981")
	blocks[998] = makeCachedIndexPrefixBlock("09982", "09983")
	blocks[999] = makeCachedIndexPrefixBlock("09984", "09985")
	blocks[1000] = makeCachedIndexPrefixBlock("09986", "10009")
	blockAt := func(i uint32) (objectio.ColumnBlockMeta, bool) { return blocks[i], true }
	assertRows := func(prefix string, limit, want uint64, budget int) {
		rows := cachedIndexPrefixRows(t.Context(), uint32(len(blocks)), blockAt, types.T_varchar.ToType(), []byte(prefix), limit, &budget)
		require.Equal(t, want, rows)
	}
	assertRows("0998", 10_000, 2*objectio.BlockMaxRows, 16)
	assertRows("0998", 2*objectio.BlockMaxRows, 2*objectio.BlockMaxRows, 16)
	assertRows("09980", 10_000, 0, 16)
	assertRows("0998", 10_000, 0, 1)
}

func TestCachedIndexPrefixInputs(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	t.Cleanup(func() { vec.Free(mp) })
	for _, key := range []string{"b", "aa", "a", "b"} {
		require.NoError(t, vector.AppendBytes(vec, []byte(key), false, mp))
	}
	var scratch [maxCachedIndexPrefixes][]byte
	require.Equal(t, [][]byte{[]byte("a"), []byte("b")}, cachedIndexPrefixes(vec, &scratch))
	require.NoError(t, vector.AppendBytes(vec, bytes.Repeat([]byte("x"), indexPrefixZoneMapBoundLen), false, mp))
	require.Nil(t, cachedIndexPrefixes(vec, &scratch))
	for vec.Length() <= maxCachedIndexPrefixes {
		require.NoError(t, vector.AppendBytes(vec, []byte("c"), false, mp))
	}
	require.Nil(t, cachedIndexPrefixes(vec, &scratch))
}
