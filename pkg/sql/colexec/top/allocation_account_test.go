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

package top

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/topsites"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type topTestAllocation struct {
	generation *process.ExecutionResourceGeneration
	registry   *mpool.AllocationAccountRegistry
	account    *mpool.AllocationAccount
}

func installTopTestAllocation(
	t testing.TB,
	op *Top,
	proc *process.Process,
	limit uint64,
) topTestAllocation {
	t.Helper()
	return installTopTestAllocationWithAccountLimit(t, op, proc, limit, limit)
}

func installTopTestAllocationWithAccountLimit(
	t testing.TB,
	op *Top,
	proc *process.Process,
	limit, accountLimit uint64,
) topTestAllocation {
	t.Helper()
	proc.Base.Lim.Size = int64(limit)
	// Tests that exercise spill need disk capacity independently of the memory limit.
	proc.Base.Lim.SpillSize = 64 << 20
	generation, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 1<<14)
	require.NoError(t, err)
	account, err := registry.OpenWithController(accountLimit, generation)
	require.NoError(t, err)
	require.NoError(t, op.SetAllocationAccount(account))
	return topTestAllocation{
		generation: generation,
		registry:   registry,
		account:    account,
	}
}

func finalizeTopTestAllocation(
	t testing.TB,
	op *Top,
	state topTestAllocation,
) {
	t.Helper()
	require.Zero(t, state.account.Snapshot().Used)
	require.NoError(t, op.ClearAllocationAccount(state.account))
	require.Zero(t, state.generation.Snapshot().Used)
	require.Zero(t, state.generation.SpillDiskUsed())
	require.Zero(t, state.generation.SpillFDUsed())
	snapshot, first, err := state.registry.CompleteTerminal(state.account)
	require.NoError(t, err)
	require.True(t, first)
	require.Zero(t, snapshot.Used)
	for _, owner := range snapshot.Owners {
		require.Zero(t, owner.Current)
	}
}

func newAccountedTop(limit uint64) *Top {
	return &Top{
		Limit: plan2.MakePlan2Uint64ConstExprWithType(limit),
		Fs: []*plan.OrderBySpec{{
			Expr: newExpression(0),
		}},
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{Idx: 0},
		},
	}
}

func newInt64TopBatch(
	t testing.TB,
	proc *process.Process,
	values []int64,
) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], values, nil, proc.Mp()))
	bat.SetRowCount(len(values))
	return bat
}

func newNullableVarcharTopBatch(
	t testing.TB,
	proc *process.Process,
	key int64,
	value []byte,
	isNull bool,
) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], key, false, proc.Mp()))
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(bat.Vecs[1], value, isNull, proc.Mp()))
	bat.SetRowCount(1)
	return bat
}

func collectTopInt64(
	t testing.TB,
	op *Top,
	proc *process.Process,
) []int64 {
	t.Helper()
	var values []int64
	for {
		result, err := vm.Exec(op, proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			return values
		}
		values = append(values,
			vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])...)
	}
}

func TestAccountedTopResidentLifecycle(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(3)
	state := installTopTestAllocation(t, op, proc, 64<<20)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newInt64TopBatch(t, proc, []int64{7, 1, 4}),
		newInt64TopBatch(t, proc, []int64{3, 2, 8}),
	})
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	require.Equal(t, []int64{1, 2, 3}, collectTopInt64(t, op, proc))

	owner, ok := state.account.OwnerUsage(mpool.AllocationOwnerTop)
	require.True(t, ok)
	require.Positive(t, owner.Peak)
	require.Positive(t, owner.Current)

	child.Free(proc, false, nil)
	op.Free(proc, false, nil)
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopLargeLimitSmallInputUnderResourcePressure(t *testing.T) {
	lowMemoryCap := uint64(max(8, system.GoMaxProcs())) * (512 << 10)
	for _, tc := range []struct {
		name          string
		memory        uint64
		memoryBlocked uint64
		reserveFD     bool
		limit         uint64
	}{
		{name: "spill file descriptors unavailable", memory: 64 << 20, reserveFD: true},
		{name: "spill disk unavailable with small memory budget", memory: 4 << 20},
		{name: "spill disk unavailable with little memory remaining", memory: lowMemoryCap, memoryBlocked: lowMemoryCap - 256<<10},
		{name: "maximum limit", memory: 4 << 20, limit: math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			limit := tc.limit
			if limit == 0 {
				limit = topSpillThreshold + 1
			}
			op := newAccountedTop(limit)
			state := installTopTestAllocation(t, op, proc, tc.memory)
			t.Cleanup(func() {
				op.Free(proc, false, nil)
				finalizeTopTestAllocation(t, op, state)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			if tc.memoryBlocked > 0 {
				blocker, err := state.generation.ReserveTransientMemory(tc.memoryBlocked)
				require.NoError(t, err)
				t.Cleanup(func() { blocker.Release() })
			}
			if tc.reserveFD {
				blocker, err := state.generation.ReserveSpillFD(state.generation.SpillFDCap())
				require.NoError(t, err)
				t.Cleanup(func() { blocker.Release() })
			} else {
				blocker, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap())
				require.NoError(t, err)
				t.Cleanup(func() { blocker.Release() })
			}
			child := colexec.NewMockOperator()
			t.Cleanup(func() { child.Free(proc, false, nil) })
			for _, key := range []int64{5, 1, 4, 2, 3} {
				child.WithBatchs([]*batch.Batch{
					newNullableVarcharTopBatch(t, proc, key, []byte("payload"), false),
				})
			}
			op.AppendChild(child)
			require.NoError(t, op.Prepare(proc))
			require.Equal(t, []int64{1, 2, 3, 4, 5}, collectTopInt64(t, op, proc))
			require.False(t, op.ctr.spilling)
			require.Nil(t, op.ctr.spillFile)
		})
	}
}

func TestAccountedTopLargeLimitKeepsNarrowInputResident(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(topSpillThreshold + 1)
	state := installTopTestAllocation(t, op, proc, 64<<20)
	t.Cleanup(func() {
		op.Free(proc, false, nil)
		finalizeTopTestAllocation(t, op, state)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	blocker, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap())
	require.NoError(t, err)
	t.Cleanup(func() { blocker.Release() })
	values := make([]int64, int(topSpillThreshold)+2)
	for i := range values {
		values[i] = int64(len(values) - i)
	}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{newInt64TopBatch(t, proc, values)})
	t.Cleanup(func() { child.Free(proc, false, nil) })
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	got := collectTopInt64(t, op, proc)
	require.Len(t, got, int(topSpillThreshold)+1)
	for i, value := range got {
		require.Equal(t, int64(i+1), value)
	}
	require.Nil(t, op.ctr.spillFile)
}

func TestAccountedTopLargeLimitRejectsUnavailableRecoveryCapacity(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(topSpillThreshold + 1)
	memoryCap := uint64(max(8, system.GoMaxProcs())) * (512 << 10)
	state := installTopTestAllocation(t, op, proc, memoryCap)
	t.Cleanup(func() {
		op.Free(proc, false, nil)
		finalizeTopTestAllocation(t, op, state)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	blocker, err := state.generation.ReserveTransientMemory(memoryCap - 64<<10)
	require.NoError(t, err)
	t.Cleanup(func() { blocker.Release() })
	err = op.Prepare(proc)
	require.Error(t, err)
	require.True(t, mpool.IsRetryableAllocationCapacity(err), err)
	require.Zero(t, state.generation.SpillFDUsed())
	require.Zero(t, state.generation.SpillDiskUsed())
}

func TestAccountedTopMigrationWithinBatchRespectsSpillBudget(t *testing.T) {
	for _, tc := range []struct {
		name     string
		headroom int
		wantErr  bool
	}{
		{name: "resident to spill", headroom: 32 << 10},
		{name: "direct spill", headroom: 64 << 10},
		{name: "spill budget exhausted during suffix", headroom: -(512 << 10), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const rows = 8192
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			op := newAccountedTop(topSpillThreshold + 1)
			state := installTopTestAllocation(t, op, proc, 24<<20)
			var runErr error
			t.Cleanup(func() {
				op.Free(proc, runErr != nil, runErr)
				finalizeTopTestAllocation(t, op, state)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			memory, err := state.generation.ReserveTransientMemory(10 << 20)
			require.NoError(t, err)
			t.Cleanup(func() { memory.Release() })
			child := colexec.NewMockOperator()
			t.Cleanup(func() { child.Free(proc, false, nil) })
			input := batch.NewWithSize(2)
			child.WithBatchs([]*batch.Batch{input})
			input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			input.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			payload := bytes.Repeat([]byte("x"), 512)
			for i := range rows {
				require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), false, proc.Mp()))
				binary.LittleEndian.PutUint64(payload, uint64(i))
				value := payload
				if i%89 == 0 {
					value = []byte("inline")
				}
				require.NoError(t, vector.AppendBytes(input.Vecs[1], value, i%97 == 0, proc.Mp()))
			}
			input.SetRowCount(rows)
			serialized, err := input.MarshalBinarySize()
			require.NoError(t, err)
			availableDisk := uint64(serialized + tc.headroom)
			disk, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap() - availableDisk)
			require.NoError(t, err)
			t.Cleanup(func() { disk.Release() })
			op.AppendChild(child)
			require.NoError(t, op.Prepare(proc))
			var got int
			for {
				result, err := vm.Exec(op, proc)
				runErr = err
				if tc.wantErr && err != nil {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM), err)
					require.Contains(t, err.Error(), "top spill disk budget exceeded")
					require.Positive(t, op.ctr.spillOffset, "retained rows were written before the suffix failed")
					require.True(t, input.Vecs[1].IsNull(0))
					require.Equal(t, uint64(rows-1), binary.LittleEndian.Uint64(input.Vecs[1].GetBytesAt(rows-1)))
					return
				}
				require.NoError(t, err)
				if result.Batch == nil || result.Status == vm.ExecStop {
					break
				}
				for row, key := range vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]) {
					require.Equal(t, int64(got), key)
					value := result.Batch.Vecs[1]
					require.Equal(t, got%97 == 0, value.IsNull(uint64(row)))
					if got%97 != 0 {
						payload := value.GetBytesAt(row)
						if got%89 == 0 {
							require.Equal(t, "inline", string(payload))
						} else {
							require.Len(t, payload, 512)
							require.Equal(t, uint64(got), binary.LittleEndian.Uint64(payload))
						}
					}
					got++
				}
			}
			require.False(t, tc.wantErr, "insufficient spill space must be reported")
			require.Equal(t, rows, got)
			require.True(t, op.ctr.spilling)
			require.LessOrEqual(t, op.OpAnalyzer.GetOpStats().SpillSize, int64(serialized+4096))
			require.Equal(t, int64(rows), op.OpAnalyzer.GetOpStats().SpillRows)
		})
	}
}

func TestAccountedTopMigrationSpillsOnlyLiveWinners(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(1)
	op.ctr.residentByteLimit = 1 << 20
	state := installTopTestAllocation(t, op, proc, 64<<20)
	var runErr error
	t.Cleanup(func() {
		op.Free(proc, runErr != nil, runErr)
		finalizeTopTestAllocation(t, op, state)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	child := colexec.NewMockOperator()
	t.Cleanup(func() { child.Free(proc, false, nil) })
	first := batch.NewWithSize(2)
	child.WithBatchs([]*batch.Batch{first})
	first.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	first.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	priorPayload := bytes.Repeat([]byte("a"), 64<<10)
	for _, key := range []int64{100, 101, 99, 98, 97, 96, 95, 94} {
		require.NoError(t, vector.AppendFixed(first.Vecs[0], key, false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(first.Vecs[1], priorPayload, false, proc.Mp()))
	}
	first.SetRowCount(8)
	// This winner cannot fit beside the live row even after compaction.
	winner := bytes.Repeat([]byte("b"), 1<<20)
	last := batch.NewWithSize(2)
	child.WithBatchs([]*batch.Batch{last})
	last.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	last.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(last.Vecs[0], int64(1), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(last.Vecs[1], winner, false, proc.Mp()))
	last.SetRowCount(1)
	serialized, err := last.MarshalBinarySize()
	require.NoError(t, err)
	availableDisk := uint64(serialized + (128 << 10))
	disk, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap() - availableDisk)
	require.NoError(t, err)
	t.Cleanup(func() { disk.Release() })
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	result, err := vm.Exec(op, proc)
	runErr = err
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, []int64{1}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
	require.Equal(t, winner, result.Batch.Vecs[1].GetBytesAt(0))
	require.True(t, op.ctr.spilling)
	require.LessOrEqual(t, op.OpAnalyzer.GetOpStats().SpillSize, int64(serialized+(64<<10)+4096))
	require.Equal(t, int64(2), op.OpAnalyzer.GetOpStats().SpillRows)
}

func TestAccountedTopSpillSkipsLosingPrefix(t *testing.T) {
	const limit = topSpillThreshold + 1
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(limit)
	state := installTopTestAllocation(t, op, proc, 64<<20)
	var runErr error
	t.Cleanup(func() {
		op.Free(proc, runErr != nil, runErr)
		finalizeTopTestAllocation(t, op, state)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	child := colexec.NewMockOperator()
	t.Cleanup(func() { child.Free(proc, false, nil) })
	first := batch.NewWithSize(2)
	child.WithBatchs([]*batch.Batch{first})
	first.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	first.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	payload := bytes.Repeat([]byte("x"), 64)
	for i := range int(limit) {
		require.NoError(t, vector.AppendFixed(first.Vecs[0], int64(100+i), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(first.Vecs[1], payload, false, proc.Mp()))
	}
	first.SetRowCount(int(limit))
	serialized, err := first.MarshalBinarySize()
	require.NoError(t, err)
	second := batch.NewWithSize(2)
	child.WithBatchs([]*batch.Batch{second})
	second.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	second.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	loserPayload := bytes.Repeat([]byte("z"), 256<<10)
	for _, key := range []int64{20000, 20001, 20002, 20003, 1, 2} {
		require.NoError(t, vector.AppendFixed(second.Vecs[0], key, false, proc.Mp()))
		value := loserPayload
		if key < 100 {
			value = []byte("winner")
		}
		require.NoError(t, vector.AppendBytes(second.Vecs[1], value, false, proc.Mp()))
	}
	second.SetRowCount(6)
	availableDisk := uint64(serialized + (128 << 10))
	disk, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap() - availableDisk)
	require.NoError(t, err)
	t.Cleanup(func() { disk.Release() })
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	var got []int64
	for {
		result, err := vm.Exec(op, proc)
		runErr = err
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		got = append(got, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])...)
	}
	require.Len(t, got, int(limit))
	require.Equal(t, []int64{1, 2}, got[:2])
	for i, key := range got[2:] {
		require.Equal(t, int64(100+i), key)
	}
	require.Equal(t, int64(limit+2), op.OpAnalyzer.GetOpStats().SpillRows)
	require.LessOrEqual(t, op.OpAnalyzer.GetOpStats().SpillSize, int64(serialized+4096))
}

func TestAccountedTopWideRowFitsMemoryWithoutSpill(t *testing.T) {
	for _, tc := range []struct {
		name    string
		limit   uint64
		shared  bool
		blockFD bool
	}{
		{name: "small limit, query disk", limit: 1},
		{name: "large limit, query disk", limit: topSpillThreshold + 1},
		{name: "large limit, CN disk", limit: topSpillThreshold + 1, shared: true},
		{name: "large limit, query file descriptors", limit: topSpillThreshold + 1, blockFD: true},
		{name: "large limit, CN file descriptors", limit: topSpillThreshold + 1, shared: true, blockFD: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			op := newAccountedTop(tc.limit)
			memoryCap := uint64(max(8, system.GoMaxProcs())) * (1 << 20)
			var other *process.ExecutionResourceGeneration
			if tc.shared {
				budget := process.MustNewExecutionResourceBudget(memoryCap, memoryCap)
				t.Cleanup(budget.Close)
				require.NoError(t, budget.SetSpillCaps(64<<20, 4))
				generation, err := budget.OpenGenerationWithSpillCaps(1, memoryCap, 64<<20, 4)
				require.NoError(t, err)
				t.Cleanup(generation.Close)
				require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
				other, err = budget.OpenGenerationWithSpillCaps(2, memoryCap, 64<<20, 4)
				require.NoError(t, err)
				t.Cleanup(other.Close)
			}
			state := installTopTestAllocation(t, op, proc, memoryCap)
			t.Cleanup(func() {
				op.Free(proc, false, nil)
				finalizeTopTestAllocation(t, op, state)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			memory, err := state.generation.ReserveTransientMemory(memoryCap - 4<<20)
			require.NoError(t, err)
			t.Cleanup(func() { memory.Release() })
			owner := state.generation
			if other != nil {
				owner = other
			}
			if tc.blockFD {
				fd, err := owner.ReserveSpillFD(owner.SpillFDCap())
				require.NoError(t, err)
				t.Cleanup(func() { fd.Release() })
			} else {
				disk, err := owner.ReserveSpillDisk(owner.SpillDiskCap())
				require.NoError(t, err)
				t.Cleanup(func() { disk.Release() })
			}
			if tc.shared {
				require.Zero(t, state.generation.SpillDiskUsed())
				require.Zero(t, state.generation.SpillFDUsed())
			}
			for attempt := 0; attempt < 2; attempt++ {
				child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
					newNullableVarcharTopBatch(t, proc, 1, bytes.Repeat([]byte("x"), 1100<<10), false),
				})
				t.Cleanup(func() { child.Free(proc, false, nil) })
				op.Children = nil
				op.AppendChild(child)
				require.NoError(t, op.Prepare(proc))
				require.Equal(t, []int64{1}, collectTopInt64(t, op, proc))
				if attempt == 0 {
					child.Free(proc, false, nil)
					op.Reset(proc, false, nil)
					capacity, borrowed := op.ctr.recoveryCapacity.Snapshot()
					require.Zero(t, capacity)
					require.Zero(t, borrowed)
					require.Zero(t, state.account.Snapshot().Used)
				}
			}
		})
	}
}

func TestAccountedTopLargeLimitSpillsBeforeMemoryExhaustion(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		queryLimit, accountLimit uint64
		otherMemory              uint64
		shared                   bool
		latePressure             bool
		fixedWidth               bool
	}{
		{name: "query budget", queryLimit: 16 << 20, accountLimit: 16 << 20, otherMemory: 6 << 20},
		{name: "shared CN budget", queryLimit: 16 << 20, accountLimit: 16 << 20, otherMemory: 6 << 20, shared: true},
		{name: "account budget", queryLimit: 64 << 20, accountLimit: 8 << 20},
		{name: "small output budget", queryLimit: 64 << 20, accountLimit: 4 << 20},
		{name: "memory pressure after first batch", queryLimit: 16 << 20, accountLimit: 16 << 20, latePressure: true},
		{name: "fixed width memory pressure after first batch", queryLimit: 64 << 20, accountLimit: 64 << 20, latePressure: true, fixedWidth: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			op := newAccountedTop(topSpillThreshold + 1)
			if tc.shared {
				budget := process.MustNewExecutionResourceBudget(tc.queryLimit, tc.queryLimit)
				t.Cleanup(budget.Close)
				generation, err := budget.OpenGeneration(1)
				require.NoError(t, err)
				t.Cleanup(generation.Close)
				require.NoError(t, proc.SetExecutionResourceBudgetForTesting(generation))
			}
			state := installTopTestAllocationWithAccountLimit(t, op, proc, tc.queryLimit, tc.accountLimit)
			t.Cleanup(func() {
				op.Free(proc, false, nil)
				finalizeTopTestAllocation(t, op, state)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			if tc.otherMemory > 0 {
				memoryOwner := state.generation
				if tc.shared {
					other, err := state.generation.OpenIndependentGeneration()
					require.NoError(t, err)
					t.Cleanup(other.Close)
					memoryOwner = other
				}
				memory, err := memoryOwner.ReserveTransientMemory(tc.otherMemory)
				require.NoError(t, err)
				t.Cleanup(func() { memory.Release() })
			}
			disk, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap() - 12<<20)
			require.NoError(t, err)
			t.Cleanup(func() { disk.Release() })
			const rows = 16000
			const batchRows = 1000
			child := colexec.NewMockOperator()
			t.Cleanup(func() { child.Free(proc, false, nil) })
			if tc.latePressure {
				child.WithBatchCallback(func(index int) {
					if index != 1 {
						return
					}
					require.False(t, op.ctr.spilling)
					if tc.fixedWidth {
						require.False(t, op.ctr.boundedResident)
					}
					snapshot := state.generation.Snapshot()
					available := uint64(8 << 20)
					if tc.fixedWidth {
						available = 512 << 10
					}
					require.Greater(t, snapshot.Cap-snapshot.Used, available)
					memory, err := state.generation.ReserveTransientMemory(snapshot.Cap - snapshot.Used - available)
					require.NoError(t, err)
					t.Cleanup(func() { memory.Release() })
				})
			}
			keys := make([]int64, rows)
			payload := bytes.Repeat([]byte("x"), 300)
			for start := 0; start < rows; {
				end := min(start+batchRows, rows)
				if tc.latePressure && start == 0 {
					end = 1
				}
				columns := 2
				if tc.fixedWidth {
					columns = 21
				}
				input := batch.NewWithSize(columns)
				child.WithBatchs([]*batch.Batch{input})
				input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
				for i := start; i < end; i++ {
					keys[i] = int64(i)
				}
				require.NoError(t, vector.AppendFixedList(input.Vecs[0], keys[start:end], nil, proc.Mp()))
				if tc.fixedWidth {
					for i := 1; i < columns; i++ {
						input.Vecs[i] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
						require.NoError(t, vector.AppendFixedList(input.Vecs[i], keys[start:end], nil, proc.Mp()))
					}
				} else {
					input.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
					for i := start; i < end; i++ {
						require.NoError(t, vector.AppendBytes(input.Vecs[1], payload, false, proc.Mp()))
					}
				}
				input.SetRowCount(end - start)
				start = end
			}
			op.AppendChild(child)
			require.NoError(t, op.Prepare(proc))
			require.Equal(t, keys, collectTopInt64(t, op, proc))
			require.True(t, op.ctr.spilling)
			require.Positive(t, op.OpAnalyzer.GetOpStats().SpillSize)
		})
	}
}

func TestAccountedTopDoesNotUndoMemoryDrivenSpill(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(1)
	memoryCap := uint64(max(8, system.GoMaxProcs())) * (512 << 10)
	state := installTopTestAllocation(t, op, proc, memoryCap)
	t.Cleanup(func() {
		op.Free(proc, false, nil)
		finalizeTopTestAllocation(t, op, state)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	memory, err := state.generation.ReserveTransientMemory(memoryCap - 256<<10)
	require.NoError(t, err)
	t.Cleanup(func() { memory.Release() })
	disk, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap() - 2<<20)
	require.NoError(t, err)
	t.Cleanup(func() { disk.Release() })
	child := colexec.NewMockOperator()
	t.Cleanup(func() { child.Free(proc, false, nil) })
	for key := int64(6); key > 0; key-- {
		child.WithBatchs([]*batch.Batch{
			newNullableVarcharTopBatch(t, proc, key, bytes.Repeat([]byte("x"), 16<<10), false),
		})
	}
	op.AppendChild(child)

	require.NoError(t, op.Prepare(proc))
	// Resident recovery cannot be admitted, but the smaller spill floor can.
	require.True(t, op.ctr.spilling)
	require.Equal(t, []int64{1}, collectTopInt64(t, op, proc))
	require.True(t, op.ctr.spilling)
	require.Positive(t, op.OpAnalyzer.GetOpStats().SpillSize)
}

func TestAccountedTopCopiesLateNullVarchar(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(1)
	state := installTopTestAllocation(t, op, proc, 64<<20)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newNullableVarcharTopBatch(t, proc, 2, []byte("seed"), false),
		newNullableVarcharTopBatch(t, proc, 1, nil, true),
	})
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))

	result, err := vm.Exec(op, proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, int64(1), vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])[0])
	require.True(t, result.Batch.Vecs[1].GetNulls().Contains(0))

	child.Free(proc, false, nil)
	op.Free(proc, false, nil)
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopSpillLifecycleAndStableOrder(t *testing.T) {
	const limit = topSpillThreshold + 1
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(limit)
	op.ctr.residentByteLimit = 8 << 10
	state := installTopTestAllocation(t, op, proc, 64<<20)
	values := make([]int64, 3*8192)
	for i := range values {
		values[i] = int64(len(values) - i)
	}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newInt64TopBatch(t, proc, values[:8192]),
		newInt64TopBatch(t, proc, values[8192:2*8192]),
		newInt64TopBatch(t, proc, values[2*8192:]),
	})
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	got := collectTopInt64(t, op, proc)
	require.Len(t, got, int(limit))
	for i, value := range got {
		require.Equal(t, int64(i+1), value)
	}
	require.Positive(t, op.OpAnalyzer.GetOpStats().SpillSize)
	require.Zero(t, state.generation.SpillDiskUsed())
	require.Zero(t, state.generation.SpillFDUsed())
	owner, ok := state.account.OwnerUsage(mpool.AllocationOwnerTop)
	require.True(t, ok)
	require.Positive(t, owner.Peak)

	child.Free(proc, false, nil)
	op.Free(proc, false, nil)
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopSpillMetadataIndependentOfInputBatchCount(t *testing.T) {
	const limit = topSpillThreshold + 1
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(limit)
	op.ctr.residentByteLimit = 8 << 10
	state := installTopTestAllocation(t, op, proc, 64<<20)
	require.NoError(t, op.Prepare(proc))
	op.ctr.n = 1
	initialValues := make([]int64, int(limit))
	for i := range initialValues {
		initialValues[i] = int64(i)
	}
	initial := newInt64TopBatch(t, proc, initialValues)
	require.NoError(t, op.ctr.build(op, initial, proc, op.OpAnalyzer))
	initial.Clean(proc.Mp())
	usedAfterLimit := state.account.Snapshot().Used
	require.Positive(t, usedAfterLimit)

	for i := range 2000 {
		extra := newInt64TopBatch(t, proc, []int64{int64(limit) + int64(i)})
		require.NoError(t, op.ctr.build(op, extra, proc, op.OpAnalyzer))
		extra.Clean(proc.Mp())
	}
	require.Equal(t, usedAfterLimit, state.account.Snapshot().Used,
		"input batch count must grow disk bytes, not resident metadata")
	require.Positive(t, state.generation.SpillDiskUsed())
	require.Equal(t, uint64(1), state.generation.SpillFDUsed())

	op.Free(proc, false, nil)
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopResetAndReuse(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(2)
	first := installTopTestAllocation(t, op, proc, 64<<20)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newInt64TopBatch(t, proc, []int64{2, 1}),
	})
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	require.Equal(t, []int64{1, 2}, collectTopInt64(t, op, proc))
	child.Free(proc, false, nil)
	op.Reset(proc, false, nil)
	require.Zero(t, first.account.Snapshot().Used)
	require.Nil(t, op.ctr.limitExecutor)
	require.Empty(t, op.ctr.executorsForOrderColumn)
	finalizeTopTestAllocation(t, op, first)

	second := installTopTestAllocation(t, op, proc, 64<<20)
	child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newInt64TopBatch(t, proc, []int64{4, 3}),
	})
	op.Children = nil
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	require.Equal(t, []int64{3, 4}, collectTopInt64(t, op, proc))
	child.Free(proc, false, nil)
	op.Free(proc, false, nil)
	finalizeTopTestAllocation(t, op, second)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopPrepareExactCapacityBoundary(t *testing.T) {
	prepare := func(t *testing.T, capacity uint64) (uint64, error) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		op := newAccountedTop(3)
		state := installTopTestAllocation(t, op, proc, capacity)
		err := op.Prepare(proc)
		used := state.account.Snapshot().Used
		op.Free(proc, err != nil, err)
		finalizeTopTestAllocation(t, op, state)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
		return used, err
	}

	required, err := prepare(t, 64<<20)
	require.NoError(t, err)
	require.Positive(t, required)
	used, err := prepare(t, required)
	require.NoError(t, err)
	require.Equal(t, required, used)
	_, err = prepare(t, required-1)
	require.Error(t, err)
	require.True(t, mpool.IsRetryableAllocationCapacity(err))
}

func TestAccountedTopRuntimeCapacityRejectionCleans(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	// Fixed-width input retains the resident allocation-rejection contract;
	// varlen payload now takes the spill-resource admission path.
	op := newAccountedTop(8192)
	state := installTopTestAllocation(t, op, proc, 64<<10)
	src := newInt64TopBatch(t, proc, make([]int64, 8192))
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{src})
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	_, err := vm.Exec(op, proc)
	require.Error(t, err)
	require.True(t, mpool.IsRetryableAllocationCapacity(err))

	child.Free(proc, true, err)
	op.Free(proc, true, err)
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopRecoveryFloorPublishesAtFullOrdinaryBudget(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(3)
	state := installTopTestAllocation(t, op, proc, 4<<20)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newInt64TopBatch(t, proc, []int64{5, 1, 3, 2, 4}),
	})
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	capacity, borrowed := op.ctr.recoveryCapacity.Snapshot()
	require.Positive(t, capacity)
	require.Positive(t, borrowed)
	require.Less(t, borrowed, capacity)

	snapshot := state.generation.Snapshot()
	require.Less(t, snapshot.Used, snapshot.Cap)
	ordinaryBlocker := snapshot.Cap - snapshot.Used
	require.NoError(t,
		state.generation.AcquireAllocationCapacity(ordinaryBlocker))

	require.Equal(t, []int64{1, 2, 3}, collectTopInt64(t, op, proc))
	capacity, borrowed = op.ctr.recoveryCapacity.Snapshot()
	require.Positive(t, borrowed)
	require.Equal(t, borrowed, capacity)

	child.Free(proc, false, nil)
	op.Free(proc, false, nil)
	state.generation.ReleaseAllocationCapacity(ordinaryBlocker)
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopSmallVarlenSpillRejectionCleans(t *testing.T) {
	testAccountedTopSmallVarlenSpillRejectionCleans(t, false)
}

func TestAccountedTopOrderedSmallVarlenSpillRejectionCleans(t *testing.T) {
	testAccountedTopSmallVarlenSpillRejectionCleans(t, true)
}

func testAccountedTopSmallVarlenSpillRejectionCleans(t *testing.T, ordered bool) {
	t.Helper()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(3)
	op.OrderedOutput = ordered
	state := installTopTestAllocation(t, op, proc, 64<<20)
	// Exhaust disk before actual winner pressure triggers resident migration.
	op.ctr.residentByteLimit = 512 << 10
	blocker, err := state.generation.ReserveSpillDisk(state.generation.SpillDiskCap())
	require.NoError(t, err)
	t.Cleanup(func() { blocker.Release() })
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newNullableVarcharTopBatch(t, proc, 1, make([]byte, 1<<20), false),
	})
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	require.False(t, op.ctr.spilling)
	_, err = vm.Exec(op, proc)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM), err)
	require.Contains(t, err.Error(), "top spill disk budget exceeded")
	require.NotContains(t, err.Error(), process.ErrExecutionResourceAdmission.Error())
	child.Free(proc, true, err)
	op.Free(proc, true, err)
	blocker.Release()
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopSpillResourceAdmissionCleans(t *testing.T) {
	tests := []struct {
		name    string
		message string
		reserve func(*process.ExecutionResourceGeneration) (func(), error)
	}{
		{
			name:    "disk",
			message: "top spill disk budget exceeded",
			reserve: func(g *process.ExecutionResourceGeneration) (func(), error) {
				token, err := g.ReserveSpillDisk(g.SpillDiskCap())
				return func() {
					if token != nil {
						token.Release()
					}
				}, err
			},
		},
		{
			name:    "file-descriptor",
			message: "top spill file descriptor budget exceeded",
			reserve: func(g *process.ExecutionResourceGeneration) (func(), error) {
				token, err := g.ReserveSpillFD(g.SpillFDCap())
				return func() {
					if token != nil {
						token.Release()
					}
				}, err
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			op := newAccountedTop(topSpillThreshold + 1)
			op.ctr.residentByteLimit = 8 << 10
			state := installTopTestAllocation(t, op, proc, 64<<20)
			releaseBlocker, err := test.reserve(state.generation)
			require.NoError(t, err)
			released := false
			defer func() {
				if !released {
					releaseBlocker()
				}
			}()
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
				newInt64TopBatch(t, proc, make([]int64, int(topSpillThreshold)+1)),
			})
			op.AppendChild(child)
			require.NoError(t, op.Prepare(proc))
			_, err = vm.Exec(op, proc)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOOM), err)
			require.Contains(t, err.Error(), test.message)
			require.NotContains(t, err.Error(), process.ErrExecutionResourceAdmission.Error())

			child.Free(proc, true, err)
			op.Free(proc, true, err)
			releaseBlocker()
			released = true
			finalizeTopTestAllocation(t, op, state)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestAccountedTopCorruptSpillFailsClosed(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(topSpillThreshold + 1)
	state := installTopTestAllocation(t, op, proc, 64<<20)
	require.NoError(t, op.Prepare(proc))
	op.ctr.n = 1
	src := newInt64TopBatch(t, proc, []int64{1})
	record, err := op.ctr.spillBatch(
		src,
		0,
		proc,
		process.NewAnalyzer(0, false, false, "top-corrupt-spill"),
	)
	require.NoError(t, err)
	require.NoError(t, op.ctr.flushSpillWriter())
	op.ctr.sels, err = growTopSlice(
		op.ctr.sels,
		1,
		proc,
		op.ctr.spillAllocation,
		topsites.TopSelections,
	)
	require.NoError(t, err)
	op.ctr.rowRefs, err = growTopSlice(
		op.ctr.rowRefs,
		1,
		proc,
		op.ctr.spillAllocation,
		topsites.TopRowReferences,
	)
	require.NoError(t, err)
	op.ctr.sels[0] = 0
	op.ctr.rowRefs[0] = rowRef{
		offset:      record.offset,
		size:        record.size - 1,
		rowIdx:      0,
		outputBytes: uint64(types.T_int64.ToType().TypeSize()),
	}
	op.ctr.spillOrdered = true
	var result vm.CallResult
	done, err := op.ctr.evalSpill(topSpillThreshold+1, 1, proc, &result)
	require.Error(t, err)
	require.False(t, done)
	require.Nil(t, result.Batch)

	src.Clean(proc.Mp())
	op.Free(proc, true, err)
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopCancellationCleans(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	op := newAccountedTop(topSpillThreshold + 1)
	state := installTopTestAllocation(t, op, proc, 64<<20)
	baseCtx := proc.Ctx
	ctx, cancel := context.WithCancel(baseCtx)
	proc.Ctx = ctx
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newInt64TopBatch(t, proc, []int64{3, 2, 1}),
	}).WithEndOfDataCallback(cancel)
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	result, err := vm.Exec(op, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)

	child.Free(proc, true, err)
	op.Free(proc, true, err)
	proc.Ctx = baseCtx
	finalizeTopTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestAccountedTopSetClearContract(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.Base.Lim.Size = 64 << 20
	generation, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(2, 32)
	require.NoError(t, err)
	first, err := registry.OpenWithController(64<<20, generation)
	require.NoError(t, err)
	second, err := registry.OpenWithController(64<<20, generation)
	require.NoError(t, err)
	op := newAccountedTop(1)
	var nilOp *Top
	require.ErrorIs(t, nilOp.SetAllocationAccount(first), mpool.ErrAllocationAccountInvalid)
	require.ErrorIs(t, nilOp.ClearAllocationAccount(first), mpool.ErrAllocationAccountInvalid)
	var nilCtr *container
	require.ErrorIs(t, nilCtr.setAllocationAccount(first), mpool.ErrAllocationAccountInvalid)
	require.NoError(t, nilCtr.clearAllocationAccount(first))
	require.ErrorIs(t, op.SetAllocationAccount(nil), mpool.ErrAllocationAccountInvalid)
	require.NoError(t, op.SetAllocationAccount(first))
	require.NoError(t, op.SetAllocationAccount(first))
	require.ErrorIs(t, op.SetAllocationAccount(second), mpool.ErrAllocationAccountMismatch)
	require.ErrorIs(t, op.ClearAllocationAccount(second), mpool.ErrAllocationAccountMismatch)
	require.NoError(t, op.Prepare(proc))
	require.ErrorIs(t, op.ClearAllocationAccount(first), mpool.ErrAllocationAccountInvariant)
	op.Free(proc, false, nil)
	require.NoError(t, op.ClearAllocationAccount(first))
	_, _, err = registry.CompleteTerminal(first)
	require.NoError(t, err)
	_, _, err = registry.CompleteTerminal(second)
	require.NoError(t, err)
	proc.Free()
}

func BenchmarkTopAccountedResident(b *testing.B) {
	benchmarkTopResident(b, true)
}

func BenchmarkTopUnaccountedResident(b *testing.B) {
	benchmarkTopResident(b, false)
}

func benchmarkTopResident(b *testing.B, accounted bool) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	defer proc.Free()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		op := newAccountedTop(3)
		var state topTestAllocation
		if accounted {
			state = installTopTestAllocation(b, op, proc, 64<<20)
		}
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
			newBatch([]types.Type{types.T_int8.ToType()}, proc, BenchmarkRows),
			newBatch([]types.Type{types.T_int8.ToType()}, proc, BenchmarkRows),
		})
		op.AppendChild(child)
		b.StartTimer()
		require.NoError(b, op.Prepare(proc))
		for {
			result, err := vm.Exec(op, proc)
			require.NoError(b, err)
			if result.Status == vm.ExecStop {
				break
			}
		}
		b.StopTimer()
		child.Free(proc, false, nil)
		op.Free(proc, false, nil)
		if accounted {
			finalizeTopTestAllocation(b, op, state)
		}
		require.Zero(b, proc.Mp().CurrNB())
		b.StartTimer()
	}
}
