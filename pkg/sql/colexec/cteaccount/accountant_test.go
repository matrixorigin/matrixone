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

package cteaccount

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newAccountantTestProcess(t *testing.T, limit int64) *process.Process {
	t.Helper()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return limit, nil })
	return proc
}

func makeAccountantBatch(proc *process.Process, value string) *batch.Batch {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeVarcharVector([]string{value}, nil, proc.Mp())
	bat.SetRowCount(1)
	return bat
}

func TestAccountantAdmissionRollbackCommitAndRelease(t *testing.T) {
	proc := newAccountantTestProcess(t, 1<<20)
	src := makeAccountantBatch(proc, "recursive payload")

	var accountant Accountant
	require.NoError(t, accountant.Bind(proc, nil))
	txn, err := accountant.BeginReplacement(proc.Ctx, nil, src)
	require.NoError(t, err)
	_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
	require.Equal(t, uint64(src.Size()), used)
	txn.Rollback()
	_, used, _ = proc.GetCTEMemoryBudget().Snapshot()
	require.Zero(t, used)

	txn, err = accountant.BeginReplacement(proc.Ctx, nil, src)
	require.NoError(t, err)
	cached, err := src.Dup(proc.Mp())
	require.NoError(t, err)
	require.NoError(t, txn.Commit(cached))
	require.Equal(t, uint64(cached.Allocated()), accountant.Retained())
	_, used, _ = proc.GetCTEMemoryBudget().Snapshot()
	require.Equal(t, accountant.Retained(), used)

	accountant.Release()
	accountant.Release()
	_, used, _ = proc.GetCTEMemoryBudget().Snapshot()
	require.Zero(t, used)
	cached.Clean(proc.Mp())
	src.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountantReplacementAdmissionKeepsOldSlotCharged(t *testing.T) {
	proc := newAccountantTestProcess(t, 1<<20)
	old := makeAccountantBatch(proc, "old retained payload")
	src := makeAccountantBatch(proc, "new replacement payload")
	limit := int64(old.Allocated() + src.Size() - 1)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return limit, nil })
	defer old.Clean(proc.Mp())
	defer src.Clean(proc.Mp())

	var accountant Accountant
	require.NoError(t, accountant.Bind(proc, []*batch.Batch{old}))
	_, err := accountant.BeginReplacement(proc.Ctx, old, src)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded))
	_, used, closed := proc.GetCTEMemoryBudget().Snapshot()
	require.False(t, closed)
	require.Equal(t, uint64(old.Allocated()), used)
	accountant.Release()
}

func TestAccountantPreCopyAndReconcileRejection(t *testing.T) {
	proc := newAccountantTestProcess(t, 32)
	large := makeAccountantBatch(proc, "a logical payload larger than the configured limit")
	defer large.Clean(proc.Mp())
	var accountant Accountant
	require.NoError(t, accountant.Bind(proc, nil))
	_, err := accountant.BeginReplacement(proc.Ctx, nil, large)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded))
	_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
	require.Zero(t, used)
	accountant.Release()
	proc.Free()

	proc = newAccountantTestProcess(t, 512)
	small := makeAccountantBatch(proc, "x")
	defer small.Clean(proc.Mp())
	var reconcile Accountant
	require.NoError(t, reconcile.Bind(proc, nil))
	txn, err := reconcile.BeginReplacement(proc.Ctx, nil, small)
	require.NoError(t, err)
	oversized, err := small.Dup(proc.Mp())
	require.NoError(t, err)
	require.NoError(t, oversized.Vecs[0].PreExtendWithArea(1, 4096, proc.Mp()))
	require.Greater(t, oversized.Allocated(), 512)
	err = txn.Commit(oversized)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded))
	oversized.Clean(proc.Mp())
	txn.Discard()
	require.Zero(t, reconcile.Retained())
	_, used, _ = proc.GetCTEMemoryBudget().Snapshot()
	require.Zero(t, used)
	reconcile.Release()
	proc.Free()
}

func TestAccountantMarkerReleasesOldSlotAndOwnersShareBudget(t *testing.T) {
	proc := newAccountantTestProcess(t, 1<<20)
	firstCache := makeAccountantBatch(proc, "first")
	secondCache := makeAccountantBatch(proc, "second")
	var first, second Accountant
	require.NoError(t, first.Bind(proc, []*batch.Batch{firstCache}))
	require.NoError(t, second.Bind(proc, []*batch.Batch{secondCache}))
	want := uint64(firstCache.Allocated() + secondCache.Allocated())
	_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
	require.Equal(t, want, used)

	marker := makeAccountantBatch(proc, "marker")
	marker.SetLast()
	txn, err := first.BeginReplacement(proc.Ctx, firstCache, marker)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(marker))
	require.Zero(t, first.Retained())
	_, used, _ = proc.GetCTEMemoryBudget().Snapshot()
	require.Equal(t, uint64(secondCache.Allocated()), used)

	first.Release()
	second.Release()
	firstCache.Clean(proc.Mp())
	secondCache.Clean(proc.Mp())
	marker.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountantDiscardAfterMutation(t *testing.T) {
	proc := newAccountantTestProcess(t, 1<<20)
	old := makeAccountantBatch(proc, "old")
	additional := makeAccountantBatch(proc, "additional")
	var accountant Accountant
	require.NoError(t, accountant.Bind(proc, []*batch.Batch{old, additional}))
	txn, err := accountant.BeginReplacement(context.Background(), old, old)
	require.NoError(t, err)
	old.Clean(proc.Mp())
	txn.Discard()
	require.Equal(t, uint64(additional.Allocated()), accountant.Retained())
	accountant.Release()
	additional.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountantAppendRows(t *testing.T) {
	proc := newAccountantTestProcess(t, 1<<20)
	analyzer := process.NewAnalyzer(0, false, false, "append rows test")
	many := func(from, n int) *batch.Batch {
		values := make([]string, n)
		for i := range values {
			values[i] = fmt.Sprintf("a value of some length %d", from+i)
		}
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = testutil.MakeVarcharVector(values, nil, proc.Mp())
		bat.SetRowCount(n)
		return bat
	}
	rows := func(size int, selected ...uint64) *bitmap.Bitmap {
		mask := &bitmap.Bitmap{}
		require.NoError(t, mask.InitWithSize(int64(size), proc.Mp()))
		t.Cleanup(mask.Free)
		for _, row := range selected {
			mask.Add(row)
		}
		return mask
	}
	var accountant Accountant
	require.NoError(t, accountant.Bind(proc, nil))
	var slots []*batch.Batch
	src := many(0, 1000)
	defer src.Clean(proc.Mp())
	cached, err := accountant.CacheBatch(proc, analyzer, &slots, 0, src, rows(1000, 3, 999))
	require.NoError(t, err)
	require.Equal(t, 2, cached.RowCount())
	// Two rows keep the memory of two rows.
	require.Less(t, cached.Allocated(), src.Allocated()/10)
	require.EqualValues(t, cached.Allocated(), accountant.Retained())

	require.NoError(t, accountant.AppendRows(proc, analyzer, slots, 0, src, rows(1000, 5)))
	require.Equal(t, 3, cached.RowCount())
	require.Equal(t, "a value of some length 5", cached.Vecs[0].GetStringAt(2))
	require.EqualValues(t, cached.Allocated(), accountant.Retained())
	_, used, _ := proc.GetCTEMemoryBudget().Snapshot()
	require.Equal(t, accountant.Retained(), used)

	// Rows over the limit are refused before they are copied.
	retained := accountant.Retained()
	big := many(0, 60_000)
	defer big.Clean(proc.Mp())
	all := rows(60_000)
	all.AddRange(0, 60_000)
	err = accountant.AppendRows(proc, analyzer, slots, 0, big, all)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded), "%v", err)
	require.Equal(t, 3, slots[0].RowCount())
	require.Equal(t, retained, accountant.Retained())

	accountant.Release()
	slots[0].Clean(proc.Mp())
}
