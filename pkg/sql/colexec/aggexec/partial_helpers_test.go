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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// newPartialVecs makes empty columns of exec's partial-result types.
func newPartialVecs(exec interface{ PartialTypes() []types.Type }, mp *mpool.MPool) []*vector.Vector {
	typs := exec.PartialTypes()
	vecs := make([]*vector.Vector, len(typs))
	for i, typ := range typs {
		vecs[i] = vector.NewVec(typ, mp)
	}
	return vecs
}

func freeVecs(vecs []*vector.Vector, mp *mpool.MPool) {
	for _, vec := range vecs {
		vec.Free(mp)
	}
}

// partialColumns returns the partial-result columns of exec's chunk; the
// caller frees them with freeVecs.
func partialColumns(t testing.TB, exec AggFuncExec, chunk int, mp *mpool.MPool) []*vector.Vector {
	t.Helper()
	vecs := newPartialVecs(exec, mp)
	if err := exec.PartialColumns(chunk, vecs, mp); err != nil {
		freeVecs(vecs, mp)
		require.NoError(t, err)
	}
	return vecs
}

// transferPartial loads the partial result of source's chunk into target.
func transferPartial(t testing.TB, source AggFuncExec, chunk int, target AggFuncExec, mp *mpool.MPool) {
	t.Helper()
	vecs := partialColumns(t, source, chunk, mp)
	defer freeVecs(vecs, mp)
	require.NoError(t, target.LoadPartial(vecs, mp))
}

// partialBytes encodes the partial-result columns of exec's chunk, to compare
// the states of two executors.
func partialBytes(t testing.TB, exec AggFuncExec, chunk int, mp *mpool.MPool) [][]byte {
	t.Helper()
	vecs := partialColumns(t, exec, chunk, mp)
	defer freeVecs(vecs, mp)
	out := make([][]byte, len(vecs))
	for i, vec := range vecs {
		data, err := vec.MarshalBinary()
		require.NoError(t, err)
		out[i] = data
	}
	return out
}
