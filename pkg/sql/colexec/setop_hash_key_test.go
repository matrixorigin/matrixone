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

package colexec

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestSetOpHashVectors(t *testing.T) {
	vecs := []*vector.Vector{new(vector.Vector), new(vector.Vector), new(vector.Vector)}
	var scratch []*vector.Vector
	selected, err := SetOpHashVectors(vecs, nil, &scratch)
	require.NoError(t, err)
	require.Same(t, vecs[0], selected[0])
	require.Nil(t, scratch)

	selected, err = SetOpHashVectors(vecs, []int32{0, 2}, &scratch)
	require.NoError(t, err)
	require.Same(t, vecs[0], selected[0])
	require.Same(t, vecs[2], selected[1])
	storage := &scratch[0]
	_, err = SetOpHashVectors(vecs, []int32{1}, &scratch)
	require.NoError(t, err)
	require.Same(t, storage, &scratch[0], "reuse the operator's vector selection storage")

	for _, key := range [][]int32{{-1}, {3}, {2, 1}, {1, 1}, {0, 1, 2}} {
		_, err = SetOpHashVectors(vecs, key, &scratch)
		require.Error(t, err, "%v", key)
	}
}
