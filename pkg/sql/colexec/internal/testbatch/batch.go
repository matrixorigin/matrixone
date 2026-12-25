// Copyright 2024 Matrix Origin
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

// Package testbatch provides input batches shared by operator tests.
package testbatch

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// Mixed returns two rows with int32, UUID, varchar, JSON and datetime columns.
func Mixed(mp *mpool.MPool) *batch.Batch {
	return testutil.NewBatchWithVectors(mixedVectors(mp, []int32{1, 1000}, nil), nil)
}

// WithNulls marks the selected rows of the first column as NULL.
func WithNulls(mp *mpool.MPool, rows ...uint64) *batch.Batch {
	return testutil.NewBatchWithVectors(mixedVectors(mp, []int32{1, 1}, rows), nil)
}

func WithRowID(mp *mpool.MPool) *batch.Batch {
	values := mixedVectors(mp, []int32{1, 1000}, nil)
	block := objectio.NewBlockid(objectio.NewSegmentid(), 0, 0)
	id := objectio.NewRowid(block, 0)
	bat := batch.NewWithSize(1 + len(values))
	bat.Vecs[0] = testutil.MakeRowIdVector([]types.Rowid{id, id}, nil, mp)
	copy(bat.Vecs[1:], values)
	bat.SetRowCount(values[0].Length())
	return bat
}

func mixedVectors(mp *mpool.MPool, values []int32, nulls []uint64) []*vector.Vector {
	vecs := make([]*vector.Vector, 5)
	vecs[0] = testutil.MakeInt32Vector(values, nulls, mp)
	uuid1, _ := types.BuildUuid()
	uuid2, _ := types.BuildUuid()
	vecs[1] = testutil.MakeUUIDVector([]types.Uuid{uuid1, uuid2}, nil, mp)
	vecs[2] = testutil.MakeVarcharVector([]string{"abcd", "中文..............................................."}, nil, mp)
	vecs[3] = testutil.MakeJsonVector([]string{"{\"a\":1, \"b\":\"dd\"}", "{\"a\":2, \"b\":\"dd\"}"}, nil, mp)
	vecs[4] = testutil.MakeDatetimeVector([]string{"2021-01-01 00:00:00", "2025-01-01 00:00:00"}, nil, mp)
	return vecs
}

func Partition(val int32, mp *mpool.MPool) *batch.Batch {
	return testutil.NewBatchWithVectors([]*vector.Vector{
		testutil.MakeInt32Vector([]int32{val, val, val}, nil, mp),
	}, nil)
}

func TimeWindow(mp *mpool.MPool) *batch.Batch {
	return testutil.NewBatchWithVectors([]*vector.Vector{
		testutil.MakeDatetimeVector([]string{
			"2021-01-01 00:00:01", "2025-01-01 00:00:02",
			"2021-01-01 00:00:03", "2025-01-01 00:00:04",
		}, nil, mp),
		testutil.MakeInt32Vector([]int32{1, 4, 5, 1000}, nil, mp),
	}, nil)
}
