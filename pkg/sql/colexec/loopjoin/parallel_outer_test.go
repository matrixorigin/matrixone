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

package loopjoin

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// outerJoinWorkers are the workers of one FULL OUTER JOIN on equal values. The
// planner would use a hash join, but a loop join evaluates any condition. Each
// worker has its own probe rows; all read the same build rows.
func outerJoinWorkers(
	t *testing.T, proc *process.Process, probe [][]int32, build []int32,
) (
	joins []*LoopJoin, hashBuild *hashbuild.HashBuild, account *mpool.AllocationAccount,
) {
	const tag = 77
	typ := types.T_int32.ToType()
	cond := loopJoinIssuePredicate(t, "=", []types.Type{typ, typ},
		loopJoinIssueColumn(typ, 0, 0), loopJoinIssueColumn(typ, 1, 0))
	proc.SetMessageBoard(message.NewMessageBoard())
	joins = make([]*LoopJoin, len(probe))
	hashBuild = &hashbuild.HashBuild{NeedBatches: true, JoinMapTag: tag, JoinMapRefCnt: int32(len(probe))}
	owners := make([]loopJoinTestAllocationOwner, 0, len(probe)+1)
	owners = append(owners, hashBuild)
	mailbox := hashjoin.NewBitmapMailbox(len(probe))
	for i, rows := range probe {
		joins[i] = &LoopJoin{
			ResultCols: []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(1, 0)},
			LeftTypes:  []types.Type{typ},
			RightTypes: []types.Type{typ},
			JoinType:   plan.Node_OUTER,
			NonEqCond:  cond,
			JoinMapTag: tag,
			Mailbox:    mailbox,
			NumCPU:     uint64(len(probe)),
			IsMerger:   i == 0,
		}
		bat := batch.EmptyBatch
		if len(rows) > 0 {
			bat = makeInt32LoopJoinBatch(proc.Mp(), rows)
		}
		resetChildrenWithBatch(joins[i], bat)
		owners = append(owners, joins[i])
	}
	account = installLoopJoinTestAllocation(t, owners...)
	for _, join := range joins {
		require.NoError(t, join.Prepare(proc))
	}
	resetHashBuildChildrenWithBatch(hashBuild, makeInt32LoopJoinBatch(proc.Mp(), build))
	require.NoError(t, hashBuild.Prepare(proc))
	res, err := vm.Exec(hashBuild, proc)
	require.NoError(t, err)
	require.Nil(t, res.Batch)
	return joins, hashBuild, account
}

// freeOuterJoinWorkers checks that nothing of the execution is left.
func freeOuterJoinWorkers(
	t *testing.T, proc *process.Process, joins []*LoopJoin, build *hashbuild.HashBuild, account *mpool.AllocationAccount,
) {
	build.Reset(proc, false, nil)
	for _, join := range joins {
		require.NoError(t, join.ClearAllocationAccount(account))
		join.Free(proc, false, nil)
		freeTestChildren(join)
	}
	require.NoError(t, build.ClearAllocationAccount(account))
	build.Free(proc, false, nil)
	freeTestChildren(build)
	proc.Free()
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, proc.Mp().CurrNB())
}

// unmatchedBuildRows runs a worker to its end, resets it as its pipeline does,
// and returns the build rows it emitted without a probe row.
func unmatchedBuildRows(join *LoopJoin, proc *process.Process) (rows []int32, err error) {
	defer func() { join.Reset(proc, err != nil, err) }()
	for {
		res, err := vm.Exec(join, proc)
		if err != nil || res.Batch == nil || res.Status == vm.ExecStop {
			return rows, err
		}
		for i := range res.Batch.RowCount() {
			if res.Batch.Vecs[0].GetNulls().Contains(uint64(i)) || res.Batch.Vecs[0].IsConstNull() {
				rows = append(rows, vector.GetFixedAtNoTypeCheck[int32](res.Batch.Vecs[1], i))
			}
		}
	}
}

// An unmatched build row appears once, however many workers probe, and a row
// that only one of them matched does not appear.
func TestParallelOuterJoinEmitsUnmatchedBuildRowsOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		probe [][]int32
		want  []int32
	}{
		{"each worker matches another row", [][]int32{{10}, {20}, {30}}, []int32{40, 50}},
		{"only the merger matches", [][]int32{{10, 20}, {1}, {2}}, []int32{30, 40, 50}},
		{"some workers get no rows", [][]int32{{}, {50}, {}}, []int32{10, 20, 30, 40}},
		{"nothing matches", [][]int32{{1}, {2}, {3}, {4}}, []int32{10, 20, 30, 40, 50}},
		{"all match", [][]int32{{10, 50}, {20}, {30, 40}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			joins, build, account := outerJoinWorkers(t, proc, tc.probe, []int32{10, 20, 30, 40, 50})

			rows, errs := make([][]int32, len(joins)), make([]error, len(joins))
			var wg sync.WaitGroup
			for i, join := range joins {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rows[i], errs[i] = unmatchedBuildRows(join, proc)
				}()
			}
			wg.Wait()
			require.NoError(t, errors.Join(errs...))
			got := slices.Concat(rows...)
			slices.Sort(got)
			require.Equal(t, tc.want, got)
			freeOuterJoinWorkers(t, proc, joins, build, account)
		})
	}
}

// A worker that stops early, for example for a LIMIT, must not leave the merger
// waiting. Build rows are then not emitted, because its matches are unknown.
func TestParallelOuterJoinWorkerStopsEarly(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	ctx, cancel := context.WithTimeout(proc.Ctx, time.Minute) // only to fail instead of hanging
	defer cancel()
	proc.Ctx = ctx
	joins, build, account := outerJoinWorkers(t, proc, [][]int32{{10}, {20}, {30}}, []int32{10, 20, 30, 40})

	rows, err := unmatchedBuildRows(joins[1], proc)
	require.NoError(t, err)
	require.Empty(t, rows)
	joins[2].Reset(proc, false, nil) // it has not read anything
	rows, err = unmatchedBuildRows(joins[0], proc)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.NoError(t, ctx.Err())
	require.True(t, joins[0].Mailbox.Terminal())
	freeOuterJoinWorkers(t, proc, joins, build, account)
}

// The matches of a finished worker wait for the merger. Until then they count
// against the memory of the statement.
func TestParallelOuterJoinAccountsWaitingMatches(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	build := make([]int32, 8000)
	joins, hashBuild, account := outerJoinWorkers(t, proc, [][]int32{{1}, {2}}, build)

	_, err := unmatchedBuildRows(joins[1], proc)
	require.NoError(t, err)
	waiting := account.Snapshot().Used
	joins[0].Mailbox.SealAndDrain(proc.Mp())
	require.Equal(t, uint64(len(build)/8), uint64(waiting-account.Snapshot().Used))

	joins[0].Reset(proc, true, nil)
	freeOuterJoinWorkers(t, proc, joins, hashBuild, account)
}
