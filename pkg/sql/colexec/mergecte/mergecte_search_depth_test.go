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

package mergecte

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// newSearchDepthCTE returns a recursive CTE over one int64 column whose rounds
// add the given values, one round each. search sets the dedup keys of a
// generated search.
func newSearchDepthCTE(t *testing.T, proc *process.Process, search bool, rounds ...int64) *MergeCTE {
	t.Helper()
	arg := &MergeCTE{NodeCnt: 1, Distinct: true}
	if search {
		arg.DedupKeys = []int32{0}
	}
	specs := make([]mergeCTEDepthBatchSpec, 0, 2*len(rounds)+1)
	for _, value := range rounds {
		specs = append(specs, mergeCTEDepthBatchSpec{values: []int64{value}}, mergeCTEDepthBatchSpec{last: true})
	}
	specs = append(specs, mergeCTEDepthBatchSpec{last: true})
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{makeMergeCTEDepthBatch(t, proc, []int64{1}, false)}))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs(makeMergeCTEDepthBatches(t, proc, specs)))
	t.Cleanup(func() {
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, arg.Prepare(proc))
	return arg
}

// A search the planner generates runs past cte_max_recursion_depth. A recursive
// CTE of a query still stops there.
func TestMergeCTESearchIgnoresRecursionDepth(t *testing.T) {
	for _, search := range []bool{true, false} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		setMergeCTEDepth(proc, 1)
		arg := newSearchDepthCTE(t, proc, search, 2, 3, 4)
		rows, err := runMergeCTEDepth(t, arg, proc)
		if search {
			require.NoError(t, err)
			require.Equal(t, []int64{1, 2, 3, 4}, rows)
		} else {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCheckRecursiveLevel), err)
			require.Equal(t, []int64{1, 2}, rows)
		}
	}
}

// A cancelled query stops a search within a round, although its children have
// more rounds to give.
func TestMergeCTESearchStopsWhenCancelled(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	setMergeCTEDepth(proc, 0)
	ctx, cancel := context.WithCancel(proc.Ctx)
	defer cancel()
	proc.Ctx = ctx
	arg := newSearchDepthCTE(t, proc, true, 2, 3, 4, 5)
	// The batches are 2, its marker, 3, its marker and so on. Cancel when the
	// second round has given its rows, before its marker.
	read := -1
	arg.Children[1].(*colexec.MockOperator).WithBatchCallback(func(i int) {
		read = i
		if i == 2 {
			cancel()
		}
	})
	rows, err := runMergeCTEDepth(t, arg, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []int64{1, 2}, rows)
	require.Equal(t, 2, read)
}

// cte_max_memory_bytes still limits a search.
func TestMergeCTESearchMemoryQuota(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	initial := batch.NewWithSize(1)
	initial.Vecs[0] = testutil.MakeVarcharVector([]string{"seed"}, nil, proc.Mp())
	initial.SetRowCount(1)
	large := batch.NewWithSize(1)
	large.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 4096)}, nil, proc.Mp())
	large.SetRowCount(1)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(1024), nil })

	arg := &MergeCTE{NodeCnt: 1, Distinct: true, DedupKeys: []int32{0}}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{initial}))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{large}))
	defer func() {
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		colexec.FreeMockChildren(arg)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}()
	require.NoError(t, arg.Prepare(proc))
	var err error
	for range 10 {
		var result vm.CallResult
		if result, err = arg.Call(proc); err != nil || result.Batch == nil {
			break
		}
	}
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded), err)
}
