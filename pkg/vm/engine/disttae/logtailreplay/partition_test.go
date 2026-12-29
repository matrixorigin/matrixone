// Copyright 2022 Matrix Origin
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

package logtailreplay

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
)

func TestConsumeSnapCkpsWithPredecessorBeforeGlobal(t *testing.T) {
	predecessorEnd := types.BuildTS(300, 0)
	globalEnd := predecessorEnd.Next()
	continuationEnd := types.BuildTS(400, 0)
	entries := []*checkpoint.CheckpointEntry{
		checkpoint.NewCheckpointEntry(
			"", types.BuildTS(200, 0), predecessorEnd, checkpoint.ET_Incremental,
		),
		checkpoint.NewCheckpointEntry(
			"", types.TS{}, globalEnd, checkpoint.ET_Global,
		),
		checkpoint.NewCheckpointEntry(
			"", globalEnd, continuationEnd, checkpoint.ET_Incremental,
		),
	}

	partition := NewPartition("", nil, 0, 0, 42, nil)
	require.NoError(t, partition.ConsumeSnapCkps(
		context.Background(), entries,
		func(*checkpoint.CheckpointEntry, *PartitionState) error { return nil },
	))
	start, end := partition.Snapshot().GetDuration()
	require.Equal(t, globalEnd, start)
	require.Equal(t, continuationEnd, end)
}

func BenchmarkPartitonConsumeCheckpoint(b *testing.B) {
	partition := NewPartition("", nil, 0, 0, 42, nil)

	state, done := partition.MutateState()
	state.checkpoints = append(state.checkpoints, "a", "b", "c")
	done()

	b.ResetTimer()

	ctx := context.Background()
	for i := 0; i < b.N; i++ {
		err := partition.ConsumeCheckpoints(ctx, func(checkpoint string, state *PartitionState) error {
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConcurrentPartitionConsumeCheckpoint(b *testing.B) {
	partition := NewPartition("", nil, 0, 0, 42, nil)

	state, done := partition.MutateState()
	state.checkpoints = append(state.checkpoints, "a", "b", "c")
	done()

	b.ResetTimer()

	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			err := partition.ConsumeCheckpoints(ctx, func(checkpoint string, state *PartitionState) error {
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

}

func TestConsumeSnapCkpsStopsAtCancellation(t *testing.T) {
	entries := []*checkpoint.CheckpointEntry{
		checkpoint.NewCheckpointEntry("", types.TS{}, types.BuildTS(1, 0), checkpoint.ET_Global),
		checkpoint.NewCheckpointEntry("", types.BuildTS(1, 0), types.BuildTS(2, 0), checkpoint.ET_Incremental),
	}
	partition := NewPartition("", nil, 0, 0, 42, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err := partition.ConsumeSnapCkps(ctx, entries, func(*checkpoint.CheckpointEntry, *PartitionState) error {
		calls++
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, calls)

	ctx, cancel = context.WithCancel(context.Background())
	calls = 0
	err = partition.ConsumeSnapCkps(ctx, entries, func(*checkpoint.CheckpointEntry, *PartitionState) error {
		calls++
		cancel()
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
	start, end := partition.Snapshot().GetDuration()
	require.Equal(t, types.MaxTs(), start)
	require.True(t, end.IsEmpty())
}

func TestPartitionTruncateWithPendingCheckpoint(t *testing.T) {
	for _, tombstone := range []bool{false, true} {
		t.Run(map[bool]string{false: "data", true: "tombstone"}[tombstone], func(t *testing.T) {
			ctx := t.Context()
			p := NewPartition("", nil, 0, 1, 42, nil)
			ids := [2]uint64{1, 42}
			id := objectio.NewObjectid()
			stats := objectio.NewObjectStatsWithObjectID(&id, true, false, false)
			require.NoError(t, objectio.SetObjectStatsSize(stats, 1000))
			require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
			require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 3))
			created := objectio.ObjectEntry{ObjectStats: *stats, CreateTime: types.BuildTS(1, 0)}
			dropped := created
			dropped.DeleteTime = types.BuildTS(3, 0)
			cutoff := types.BuildTS(4, 0)

			// A lazy subscription publishes the newer drop before replaying the creation.
			state, publish := p.MutateState()
			state.UpdateDuration(created.CreateTime, types.MaxTs())
			require.NoError(t, state.HandleObjectEntry(ctx, nil, dropped, tombstone))
			state.AppendCheckpoint("older", p)
			publish()

			// An unsuccessful replay leaves the checkpoint pending for the next attempt.
			require.ErrorIs(t, p.ConsumeCheckpoints(ctx, func(string, *PartitionState) error {
				return context.Canceled
			}), context.Canceled)
			require.NoError(t, p.Truncate(ctx, ids, cutoff, nil))
			require.NoError(t, p.ConsumeCheckpoints(ctx, func(_ string, s *PartitionState) error {
				return s.HandleObjectEntry(ctx, nil, created, tombstone)
			}))

			lookup := func() (objectio.ObjectEntry, bool) {
				s := p.Snapshot()
				if tombstone {
					return s.tombstoneObjectsNameIndex.Get(created)
				}
				return s.dataObjectsNameIndex.Get(created)
			}
			got, ok := lookup()
			require.True(t, ok)
			require.False(t, got.Visible(cutoff), "checkpoint replay resurrected a dropped object")
			require.True(t, got.Visible(created.CreateTime))

			require.NoError(t, p.Truncate(ctx, ids, cutoff, nil))
			_, ok = lookup()
			require.False(t, ok, "GC must resume after checkpoint replay")
		})
	}
}
