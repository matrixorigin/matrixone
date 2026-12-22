// Copyright 2021 Matrix Origin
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
	"encoding/binary"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// TestFunctionResultAppendVector: a NULL varlena row is appended as NULL
// without reading its header, which its producer may have left unset.
func TestFunctionResultAppendVector(t *testing.T) {
	mp := mpool.MustNewZero()

	typ := types.T_varchar.ToType()
	data := make([]byte, 2*types.VarlenaSize)
	small, _, err := types.BuildVarlena([]byte("ab"), nil, mp)
	require.NoError(t, err)
	require.True(t, small.IsSmall())
	copy(data, small[:])
	// row 1: a header pointing far past the 4-byte area
	binary.LittleEndian.PutUint32(data[types.VarlenaSize:], 1<<20)
	binary.LittleEndian.PutUint32(data[types.VarlenaSize+4:], 1<<20)
	var src Vector
	require.NoError(t, ReferenceInto(&src, typ, 2, data, make([]byte, 4), []uint64{2}, 2))
	res := NewFunctionResultWrapper(typ, mp)
	defer res.Free()
	require.NoError(t, res.PreExtendAndReset(2))
	require.NoError(t, res.AppendVector(&src, 2))
	got := res.GetResultVector()
	require.Equal(t, "ab", got.GetStringAt(0))
	require.True(t, got.IsNull(1))

	i64 := types.T_int64.ToType()
	fixed := make([]byte, 16)
	binary.LittleEndian.PutUint64(fixed, 7)
	var src64 Vector
	require.NoError(t, ReferenceInto(&src64, i64, 2, fixed, nil, []uint64{2}, 2))
	res64 := NewFunctionResultWrapper(i64, mp)
	defer res64.Free()
	require.NoError(t, res64.PreExtendAndReset(2))
	require.NoError(t, res64.AppendVector(&src64, 2))
	got = res64.GetResultVector()
	require.Equal(t, int64(7), MustFixedColNoTypeCheck[int64](got)[0])
	require.True(t, got.IsNull(1))
	require.Error(t, res64.AppendVector(&src, 2), "a varchar into a bigint result")
}
