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

package aggexec

import (
	"bytes"
	"testing"

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

func TestPrefixFrequenciesPartialMerge(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	typ := types.T_varchar.ToType()
	_, err := MakeAgg(mp, AggIdOfIndexPrefixFrequencies, true, typ)
	require.Error(t, err)
	newExec := func() AggFuncExec { return makePrefixFrequencies(mp, AggIdOfIndexPrefixFrequencies, typ) }
	left, right := newExec(), newExec()
	defer left.Free()
	defer right.Free()
	require.NoError(t, left.GroupGrow(2))
	require.NoError(t, right.GroupGrow(1))
	hot, err := vector.NewConstBytes(typ, []byte("hot"), 900, mp)
	require.NoError(t, err)
	defer hot.Free(mp)
	require.NoError(t, left.BulkFill(0, []*vector.Vector{hot}))
	cold := vector.NewVec(typ)
	defer cold.Free(mp)
	for i := range 100 {
		require.NoError(t, vector.AppendBytes(cold, []byte{byte(i)}, false, mp))
	}
	require.NoError(t, vector.AppendBytes(cold, nil, true, mp))
	require.NoError(t, right.BulkFill(0, []*vector.Vector{cold}))

	// Remote partials and spilled groups both use this wire path.
	var encoded bytes.Buffer
	require.NoError(t, right.SaveIntermediateResult(1, [][]uint8{{1}}, &encoded))
	restored := newExec()
	defer restored.Free()
	require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(encoded.Bytes()), mp))
	require.NoError(t, left.Merge(restored, 0, 0))
	result, err := left.Flush()
	require.NoError(t, err)
	defer result[0].Free(mp)
	var s pb.IndexPrefixStats
	require.NoError(t, s.Unmarshal(result[0].GetBytesAt(0)))
	require.EqualValues(t, 1000, s.Rows)
	require.LessOrEqual(t, len(s.Frequent), pb.MaxFrequentKeys)
	require.True(t, s.ValidFrequencies())
	s.Finalize(101)
	require.InDelta(t, 900, s.Estimate(xxhash.Sum64String("hot")), 1000.0/(pb.MaxFrequentKeys+1))
	require.InDelta(t, 1, s.Estimate(xxhash.Sum64String("other")), 1)
	require.Empty(t, result[0].GetBytesAt(1))

	var invalid prefixFrequencyState
	require.Error(t, invalid.UnmarshalFromReader(bytes.NewReader(make([]byte, maxFrequencyWireSize+1))))
	bad := pb.IndexPrefixStats{Rows: 1, Frequent: map[uint64]uint64{1: 2}}
	data, err := bad.Marshal()
	require.NoError(t, err)
	require.Error(t, invalid.UnmarshalBinary(data))
}
