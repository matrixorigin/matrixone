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

package checkpoint

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func TestCheckpointChain(t *testing.T) {
	entry := func(kind EntryType, start, end types.TS) *CheckpointEntry {
		return NewCheckpointEntry("", start, end, kind)
	}
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	after := func(n int64) types.TS { ts := ts(n); return ts.Next() }

	first := entry(ET_Incremental, types.TS{}, ts(10))
	second := entry(ET_Incremental, after(10), ts(20))
	third := entry(ET_Incremental, after(20), ts(30))
	global := entry(ET_Global, types.TS{}, after(20))
	for _, test := range []struct {
		name    string
		entries []*CheckpointEntry
		end     types.TS
		want    int
	}{
		{"no checkpoints", nil, ts(20), 0},
		{"incremental only", []*CheckpointEntry{first, second}, ts(20), 2},
		{"newer ones are not used", []*CheckpointEntry{first, second, third}, ts(20), 2},
		{"after a global one", []*CheckpointEntry{global, third}, ts(30), 2},
		{"does not start at the beginning", []*CheckpointEntry{second, third}, ts(30), 0},
		{"gap", []*CheckpointEntry{first, third}, ts(30), 0},
		{"ends too early", []*CheckpointEntry{first, second}, ts(30), 0},
		{"ends elsewhere", []*CheckpointEntry{first, second}, ts(15), 0},
		{"compacted", []*CheckpointEntry{entry(ET_Compacted, types.TS{}, after(20)), third}, ts(30), 0},
		{"after a compacted one", []*CheckpointEntry{entry(ET_Compacted, types.TS{}, ts(20)), third}, ts(30), 2},
		{"compacted without the beginning", []*CheckpointEntry{entry(ET_Compacted, ts(5), ts(20)), third}, ts(30), 0},
		{"two global ones", []*CheckpointEntry{global, global}, ts(30), 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Len(t, checkpointChain(test.entries, test.end), test.want)
		})
	}
}

func TestGlobalBoundarySingleton(t *testing.T) {
	store := newRunnerStore("", 0, 0)
	r := &runner{store: store}
	g := types.BuildTS(20, 1)
	entry := func(kind EntryType, start, end types.TS) *CheckpointEntry {
		return NewCheckpointEntry("", start, end, kind, WithStateEntryOption(ST_Finished))
	}
	global := entry(ET_Global, types.TS{}, g)
	store.AddGCKPFinishedEntry(global)
	require.Len(t, r.CheckpointsUpTo(g.Prev()), 1)
	require.Empty(t, r.CheckpointsUpTo(g))
	first := entry(ET_Incremental, g, g)
	store.AddNewIncrementalEntry(first)
	require.Equal(t, []*CheckpointEntry{global, first}, store.GetAllCheckpointsForBackup(nil))
	require.Len(t, r.CheckpointsUpTo(g), 2)
	require.Len(t, r.FinishedCheckpoints(), 2)
	require.Equal(t, []*CheckpointEntry{first}, r.ICKPSeekLT(g.Prev(), 1))
	require.Empty(t, r.ICKPSeekLT(g, 1))
	compact := entry(ET_Compacted, types.TS{}, g)
	require.Equal(t, []*CheckpointEntry{compact, global}, store.GetAllCheckpointsForBackup(compact))
}
