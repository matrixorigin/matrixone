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

package mock_executor

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// NewResultPool checks the consumer released every mock result before teardown.
func NewResultPool(t testing.TB) *mpool.MPool {
	t.Helper()
	mp := mpool.MustNew(t.Name())
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		if n := mp.AllocatedBytes(); n != 0 {
			t.Errorf("mock result pool has %d outstanding bytes", n)
		}
	})
	return mp
}

// Int64Result transfers ownership of one complete batch to the caller.
func Int64Result(mp *mpool.MPool, cols ...[]int64) (executor.Result, error) {
	if len(cols) == 0 {
		return executor.Result{}, moerr.NewInvalidInputNoCtx("mock result requires at least one column")
	}
	b := batch.NewWithSize(len(cols))
	complete := false
	defer func() {
		if !complete {
			b.Clean(mp)
		}
	}()
	b.SetRowCount(len(cols[0]))
	for i, col := range cols {
		if len(col) != b.RowCount() {
			return executor.Result{}, moerr.NewInvalidInputNoCtxf("column %d has %d rows, expected %d", i, len(col), b.RowCount())
		}
		b.Vecs[i] = vector.NewVec(types.T_int64.ToType())
		if err := vector.AppendFixedList(b.Vecs[i], col, nil, mp); err != nil {
			return executor.Result{}, err
		}
	}
	complete = true
	return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}, nil
}
