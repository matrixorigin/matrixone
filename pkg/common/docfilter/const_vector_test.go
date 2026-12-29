// Copyright 2022 Matrix Origin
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

package docfilter

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// constProbeFilter is the minimal surface the const-vector regression needs.
type constProbeFilter interface {
	TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8
	Free()
}

func TestPagedBitmapConstVector(t *testing.T) {
	runConstVectorFilterTest(t, func(t *testing.T, v *vector.Vector) constProbeFilter {
		p, err := NewPagedBitmap(nil)
		require.NoError(t, err)
		defer p.Free()
		require.NoError(t, p.Add(v))
		// Build would turn these small sets into a dense bitmap.
		require.NoError(t, p.finalize())
		return p.membership()
	})
}

// runConstVectorFilterTest covers #25621 for an integer membership filter: constant vectors
// carry a single physical value but a logical Length() of the row count, so TestVector must test
// that one value and broadcast the result to all rows (const-null -> all zero, no panic), and
// Build from a constant must contain the value. newFromVec builds the concrete filter from v.
func runConstVectorFilterTest(t *testing.T, newFromVec func(*testing.T, *vector.Vector) constProbeFilter) {
	mp := mpool.MustNewZero()
	typ := types.T_int64.ToType()

	// filter over regular values including 42.
	v := buildIntVec(t, mp, typ, []int64{1, 42, 100, 7}, nil)
	defer v.Free(mp)
	f := newFromVec(t, v)
	defer f.Free()

	cPresent, err := vector.NewConstFixed[int64](typ, 42, 3, mp)
	require.NoError(t, err)
	defer cPresent.Free(mp)
	require.Equal(t, []uint8{1, 1, 1}, f.TestVector(cPresent, nil), "const present value must broadcast to all rows")

	cAbsent, err := vector.NewConstFixed[int64](typ, 9999, 3, mp)
	require.NoError(t, err)
	defer cAbsent.Free(mp)
	require.Equal(t, []uint8{0, 0, 0}, f.TestVector(cAbsent, nil))

	cNull := vector.NewConstNull(typ, 3, mp)
	defer cNull.Free(mp)
	var res []uint8
	require.NotPanics(t, func() { res = f.TestVector(cNull, nil) })
	require.Equal(t, []uint8{0, 0, 0}, res)

	// build a filter FROM a constant vector -> it must contain the value.
	cBuild, err := vector.NewConstFixed[int64](typ, 55, 3, mp)
	require.NoError(t, err)
	defer cBuild.Free(mp)
	f2 := newFromVec(t, cBuild)
	defer f2.Free()
	probe, err := vector.NewConstFixed[int64](typ, 55, 2, mp)
	require.NoError(t, err)
	defer probe.Free(mp)
	require.Equal(t, []uint8{1, 1}, f2.TestVector(probe, nil))

	// A non-null constant shrunk to logical length 0 (public SetLength(0)) retains its
	// physical value but has no rows: building a filter FROM it must yield an EMPTY filter,
	// NOT one containing the retained value. Regression: vecFixedArgs used to return nitem=1
	// for it, inserting the value.
	cEmpty, err := vector.NewConstFixed[int64](typ, 77, 1, mp)
	require.NoError(t, err)
	cEmpty.SetLength(0)
	require.Equal(t, 0, cEmpty.Length())
	defer cEmpty.Free(mp)
	fEmpty := newFromVec(t, cEmpty)
	defer fEmpty.Free()
	probe77, err := vector.NewConstFixed[int64](typ, 77, 2, mp)
	require.NoError(t, err)
	defer probe77.Free(mp)
	require.Equal(t, []uint8{0, 0}, fEmpty.TestVector(probe77, nil), "zero-length const must build an empty filter")
}
