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

package batch

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// NewTestBatch leaves writable NULL bitmaps for callers that populate them later.
// The caller takes ownership only after every column is initialized.
func NewTestBatch(ts []types.Type, random bool, n int, mp *mpool.MPool,
	newVector func(int, types.Type, *mpool.MPool, bool, any) *vector.Vector,
) (result *Batch) {
	bat := NewWithSize(len(ts))
	defer func() {
		if result == nil {
			bat.Clean(mp)
		}
	}()
	for i, typ := range ts {
		v := newVector(n, typ, mp, random, nil)
		if v == nil {
			panic(moerr.NewInternalErrorNoCtxf("cannot construct test vector for %s", typ))
		}
		bat.Vecs[i] = v
		if err := v.GetNulls().InitWithSize(n, mp); err != nil {
			panic(err)
		}
	}
	bat.SetRowCount(n)
	return bat
}
