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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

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

func TestPartitionIndexSnapshots(t *testing.T) {
	p := NewPartition("", nil, 0, 1, 42, nil)
	empty := p.Snapshot()
	row := &RowEntry{Time: types.BuildTS(2, 0)}
	it := empty.rows.Iter()
	defer it.Release()
	require.False(t, it.Seek(row))
	require.False(t, it.First())
	require.False(t, it.Last())
	require.False(t, it.Prev())
	require.False(t, it.Next())

	draft, publish := p.MutateState()
	draft.rows.Delete(row)
	require.Nil(t, draft.rows.tree)
	draft.rows.Set(row)
	publish()
	full := p.Snapshot()
	require.Nil(t, empty.rows.tree)

	draft, publish = p.MutateState()
	draft.rows.Delete(row)
	publish()
	cleared := p.Snapshot()
	require.Nil(t, cleared.rows.tree)
	draft, _ = p.MutateState()
	require.Nil(t, draft.rows.tree)
	draft.rows.Set(row)
	require.Zero(t, cleared.ApproxInMemRows())
	require.Equal(t, 1, full.ApproxInMemRows())
	require.Same(t, cleared, p.Snapshot(), "discarding a draft must leave the published state unchanged")
}

func TestPartitionContentPublication(t *testing.T) {
	p := NewPartition("", nil, 0, 0, 42, nil)
	original := p.Snapshot()
	state, publish := p.MutateState()
	state.UpdateAppliedTo(types.BuildTS(10, 0))
	publish()
	version, upper := p.Snapshot().ContentVersion()
	require.Zero(t, version, "an empty logtail must not invalidate reusable reads")
	require.True(t, upper.IsEmpty())

	state, publish = p.MutateState()
	state.RecordContentChange(types.BuildTS(10, 0))
	publish()
	version, upper = p.Snapshot().ContentVersion()
	require.Equal(t, uint64(1), version)
	require.Equal(t, types.BuildTS(10, 0), upper)
	oldVersion, oldUpper := original.ContentVersion()
	require.Zero(t, oldVersion, "publication must not relabel an older read")
	require.True(t, oldUpper.IsEmpty())

	// Lazy checkpoint completion publishes its own content change. Failure
	// must not expose a partially filled state or a new usable version.
	state, publish = p.MutateState()
	state.AppendCheckpoint("checkpoint", p)
	publish()
	before := p.Snapshot()
	failure := context.Canceled
	err := p.ConsumeCheckpoints(context.Background(), func(_ string, state *PartitionState) error {
		state.RecordContentChange(types.BuildTS(20, 0))
		return failure
	})
	require.ErrorIs(t, err, failure)
	require.Same(t, before, p.Snapshot())
	require.NoError(t, p.ConsumeCheckpoints(context.Background(), func(_ string, _ *PartitionState) error { return nil }))
	version, upper = p.Snapshot().ContentVersion()
	require.Equal(t, uint64(2), version)
	require.Equal(t, types.BuildTS(10, 0), upper)
	before = p.Snapshot()
	require.NoError(t, p.ConsumeCheckpoints(context.Background(), func(_ string, _ *PartitionState) error {
		t.Fatal("completed checkpoints must not load again")
		return nil
	}))
	require.Same(t, before, p.Snapshot())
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

func TestTruncateLogRows(t *testing.T) {
	ctx := t.Context()
	collector := NewTruncateCollector()
	ids := [2]uint64{1, 42}
	p := NewPartition("", nil, 0, ids[0], ids[1], nil)
	p.TableInfo.Name = "table,新\n"
	start := types.BuildTS(5, 2)
	p.Snapshot().UpdateDuration(start, types.MaxTs())
	require.NoError(t, p.Truncate(ctx, ids, start.Next(), collector))
	s, publish := p.MutateState()
	s.AppendCheckpoint("pending", p)
	publish()
	require.NoError(t, p.Truncate(ctx, ids, start.Next(), collector))

	// Only the first call published a new state. Its ID is available even
	// before the first logtail has filled in the table metadata.
	infos := collector.GetAll()
	require.Len(t, infos, 1)
	row := infos[0]
	require.NotEqual(t, row.PrevState, row.NewState)
	enc := zapcore.NewMapObjectEncoder()
	require.NoError(t, enc.AddArray("items", collector))
	require.Equal(t, []any{[]any{
		ids[1], p.TableInfo.Name, row.PrevState, row.NewState, int64(row.Duration), start.ToString(),
	}}, enc.Fields["items"])
}

func TestPartitionTruncatePreservesPublishedSnapshots(t *testing.T) {
	p := NewPartition("", nil, 0, 1, 42, nil)
	ids := [2]uint64{1, 42}
	created, dropped := types.BuildTS(1, 0), types.BuildTS(3, 0)
	s, publish := p.MutateState()
	s.UpdateDuration(created, types.MaxTs())
	addObject(s, created, dropped)
	id := objectio.NewObjectid()
	tomb := objectio.ObjectEntry{
		ObjectStats: *objectio.NewObjectStatsWithObjectID(&id, false, true, false),
		CreateTime:  created, DeleteTime: dropped,
	}
	s.tombstoneObjectsNameIndex.Set(tomb)
	s.tombstoneObjectDTSIndex.Set(tomb)
	publish()

	// Readers can retain either snapshot through a later GC and logtail.
	before := p.Snapshot()
	require.NoError(t, p.Truncate(t.Context(), ids, created, nil))
	quiet := p.Snapshot()
	require.NoError(t, p.Truncate(t.Context(), ids, dropped, nil))
	after := p.Snapshot()
	s, publish = p.MutateState()
	s.rows.Set(&RowEntry{Time: dropped.Next()})
	publish()

	for i, snapshot := range []*PartitionState{before, quiet, after} {
		version, _ := snapshot.ContentVersion()
		require.Equal(t, uint64(i), version)
		require.Zero(t, snapshot.rows.Len())
	}
	for _, snapshot := range []*PartitionState{before, quiet} {
		require.Equal(t, created, snapshot.GetStart())
		require.Equal(t, 2, snapshot.dataObjectTSIndex.Len())
		require.Equal(t, 1, snapshot.dataObjectsNameIndex.Len())
		require.Equal(t, 1, snapshot.tombstoneObjectsNameIndex.Len())
		require.Equal(t, 1, snapshot.tombstoneObjectDTSIndex.Len())
	}
	require.Equal(t, dropped.Next(), after.GetStart())
	require.Zero(t, after.dataObjectTSIndex.Len())
	require.Zero(t, after.dataObjectsNameIndex.Len())
	require.Zero(t, after.tombstoneObjectsNameIndex.Len())
	require.Zero(t, after.tombstoneObjectDTSIndex.Len())
	require.Equal(t, 1, p.Snapshot().rows.Len())
}
