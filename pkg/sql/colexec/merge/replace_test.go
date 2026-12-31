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

package merge

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestReplaceWinnerScan(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(context.Background())
	defer proc.Cancel(nil)
	mp := proc.Mp()
	source := materialized.NewSource(2)
	defer source.Close()
	m := NewArgument().WithSinkScan(true)
	defer m.Release()
	defer m.Free(proc, false, nil)
	m.MaterializedSource = source
	m.ReplaceWinners = true
	appendRows := func(rows ...[3]uint64) {
		b := batch.NewWithTypes([]types.Type{types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType()}, mp)
		defer b.Clean(mp)
		for _, row := range rows {
			require.NoError(t, vector.AppendFixed(b.Vecs[0], row[0], false, mp))
			require.NoError(t, vector.AppendBytes(b.Vecs[1], strconv.AppendUint(nil, row[1], 10), row[1] == 0, mp))
			require.NoError(t, vector.AppendFixed(b.Vecs[2], row[2], false, mp))
		}
		b.SetRowCount(len(rows))
		require.NoError(t, source.Append(b))
	}
	registry, err := mpool.NewAllocationAccountRegistry(1, 4096)
	require.NoError(t, err)
	for round := range 2 {
		account, err := registry.Open(1 << 30)
		require.NoError(t, err)
		require.NoError(t, m.SetAllocationAccount(account))
		proc.ResetODKUResult()
		require.NoError(t, source.Begin(mp))
		require.NoError(t, m.Prepare(proc))
		if round == 0 {
			// A later claim arrives first. Row 2 displaces row 1 even though
			// row 3 displaces row 2. Row 3 then loses on both keys at once.
			appendRows([3]uint64{2, 20, 3}, [3]uint64{3, 0, 4}, [3]uint64{4, 0, 5}, [3]uint64{2, 20, 6})
		}
		appendRows([3]uint64{1, 10, 1}, [3]uint64{2, 10, 2})
		source.Finish(nil)
		result, err := m.Call(proc)
		require.NoError(t, err)
		require.NotNil(t, result.Batch)
		// The key maps have drained. Only the displacement bitmap survives.
		snapshot := account.Snapshot()
		require.Positive(t, snapshot.Used)
		require.Greater(t, snapshot.Peak, snapshot.Used)
		require.ErrorIs(t, m.ClearAllocationAccount(account), mpool.ErrAllocationAccountInvariant)
		want, count := []uint64{4, 5, 6}, uint64(3)
		if round == 1 {
			want, count = []uint64{2}, 1
		}
		require.Equal(t, want, vector.MustFixedColWithTypeCheck[uint64](result.Batch.Vecs[2]))
		result, err = m.Call(proc)
		require.NoError(t, err)
		require.Nil(t, result.Batch)
		require.Equal(t, count, proc.GetODKUResultSummary().ReplaceDisplacements)
		// Stored lookups must see every input, including discarded ones.
		original, end, err := source.Next(proc.Ctx, 1, 1-round)
		require.NoError(t, err)
		require.False(t, end)
		require.Equal(t, 2, original.RowCount())
		original.Clean(source.ReaderMP())
		source.ReleaseReader(1)
		m.Reset(proc, false, nil)
		require.Zero(t, account.Snapshot().Used)
		require.NoError(t, m.ClearAllocationAccount(account))
		_, _, err = registry.CompleteTerminal(account)
		require.NoError(t, err)
	}
}

func TestReplaceWinnerAllocationFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.BuildPipelineContext(t.Context())
	defer proc.Cancel(nil)
	mp := proc.Mp()
	source := materialized.NewSource(1)
	defer source.Close()
	require.NoError(t, source.Begin(mp))
	b := batch.NewWithTypes([]types.Type{types.T_varchar.ToType(), types.T_int64.ToType(), types.T_uint64.ToType()}, mp)
	defer b.Clean(mp)
	require.NoError(t, vector.AppendBytes(b.Vecs[0], []byte("key"), false, mp))
	require.NoError(t, vector.AppendFixed(b.Vecs[1], int64(7), false, mp))
	require.NoError(t, vector.AppendFixed(b.Vecs[2], uint64(1), false, mp))
	b.SetRowCount(1)
	require.NoError(t, source.Append(b))
	source.Finish(nil)
	m := NewArgument()
	defer m.Release()
	m.MaterializedSource = source
	m.ReplaceWinners = true
	registry, err := mpool.NewAllocationAccountRegistry(1, 4096)
	require.NoError(t, err)
	account, err := registry.Open(1)
	require.NoError(t, err)
	require.NoError(t, m.SetAllocationAccount(account))
	require.NoError(t, m.Prepare(proc))
	_, err = m.Call(proc)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	m.Free(proc, true, err)
	require.Zero(t, account.Snapshot().Used)
	require.NoError(t, m.ClearAllocationAccount(account))
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}
