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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// SetOpHashVectors selects equality columns without changing the input batch,
// so the set operation retains the original representative. The scratch slice
// is owned by the operator and reused across batches.
func SetOpHashVectors(vecs []*vector.Vector, key []int32, scratch *[]*vector.Vector) ([]*vector.Vector, error) {
	if len(key) == 0 {
		return vecs, nil
	}
	if len(key) >= len(vecs) {
		return nil, moerr.NewInternalErrorNoCtx("set-operation equality key must be a strict subset")
	}
	if cap(*scratch) < len(key) {
		*scratch = make([]*vector.Vector, len(key))
	} else {
		*scratch = (*scratch)[:len(key)]
	}
	prev := int32(-1)
	for i, pos := range key {
		if pos <= prev || int(pos) >= len(vecs) {
			return nil, moerr.NewInternalErrorNoCtx("invalid set-operation equality key")
		}
		(*scratch)[i] = vecs[pos]
		prev = pos
	}
	return *scratch, nil
}
