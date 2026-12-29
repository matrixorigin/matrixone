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

package disttae

import (
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	testfront "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/stretchr/testify/require"
)

func TestPointSampleCountsJointMatchesOnTheSameRow(t *testing.T) {
	keys := [][]engine.IndexPointKey{
		{{Seqnum: 1, Value: 5}, {Seqnum: 2, Value: 6}},
		{{Seqnum: 3, Value: 7}},
	}
	positions := [engine.MaxPointSampleCandidates][engine.MaxPointSampleColumns]int{{0, 1}, {2}}
	var counts [engine.MaxPointSampleCandidates]int
	rows := []objectio.CachedInt32Row{
		{Values: [4]int32{5, 8, 7}, Present: 0b111},
		{Values: [4]int32{9, 6, 7}, Present: 0b111},
		{Values: [4]int32{5, 6, 7}, Present: 0b001},
	}
	countPointSampleMatches(&counts, rows, keys, positions)
	require.Equal(t, [engine.MaxPointSampleCandidates]int{0, 2}, counts)
	// The marginals remain the same after flipping column 2 between rows.
	rows[0].Values[1], rows[1].Values[1] = rows[1].Values[1], rows[0].Values[1]
	clear(counts[:])
	countPointSampleMatches(&counts, rows, keys, positions)
	require.Equal(t, [engine.MaxPointSampleCandidates]int{1, 2}, counts)
}

func newSubscribedTestPartition(t testing.TB, table *plan.TableDef) (*Engine, *logtailreplay.Partition) {
	t.Helper()
	ctx := t.Context()
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	p := e.GetOrCreateLatestPart(ctx, 0, table.DbId, table.TblId)
	c := &e.pClient
	c.eng = e
	c.subscriber = &logTailSubscriber{}
	c.subscribed.eng = e
	c.subscribed.m = make(map[uint64]*subEntry)
	c.subscribed.setTableSubscribed(table.DbId, table.TblId)
	c.replayVersion.Store(nextReplayVersion.Add(1))
	c.receivedLogTailTime.initLogTailTimestamp(nil)
	for i := range c.receivedLogTailTime.tList {
		c.receivedLogTailTime.tList[i].Store(timestamp.Timestamp{PhysicalTime: 40})
	}
	c.receivedLogTailTime.ready.Store(true)
	return e, p
}

func TestIndexPrefixStatsRejectLateAnalyze(t *testing.T) {
	ctx := t.Context()
	table := &plan.TableDef{DbId: 10, TblId: 42, Version: 1}
	e, p := newSubscribedTestPartition(t, table)
	c := &e.pClient

	change := func(at int64) timestamp.Timestamp {
		ts := types.BuildTS(at, 0)
		state, publish := p.MutateState()
		state.UpdateDuration(types.TS{}, types.MaxTs())
		state.UpdateAppliedTo(ts)
		state.RecordContentChange(ts)
		publish()
		return ts.ToTimestamp().Next()
	}
	snapshot := change(10)
	workspace := &Transaction{engine: e}
	workspace.readOnly.Store(true)
	op := testfront.NewMockTxnOperator(gomock.NewController(t))
	op.EXPECT().IsSnapOp().Return(false).AnyTimes()
	op.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
	op.EXPECT().SnapshotTS().DoAndReturn(func() timestamp.Timestamp { return snapshot }).AnyTimes()
	first := engine.IndexPrefixFrequencies{"c": {Rows: 100, Frequent: map[uint64]uint64{1: 100}}}
	second := engine.IndexPrefixFrequencies{"c": {Rows: 120, Frequent: map[uint64]uint64{1: 120}}}
	lookup := func(def *plan.TableDef) engine.IndexPrefixFrequencies {
		freq, _ := e.IndexPrefixStats(ctx, op, engine.TableContentDependency{DatabaseID: def.DbId, TableID: def.TblId}, def.Version)
		return freq
	}
	before := snapshot
	e.SetIndexPrefixStats(ctx, before, table, first)
	require.Equal(t, first, lookup(table))
	workspace.readOnly.Store(false)
	workspace.writes = make([]Entry, 1024)
	require.Nil(t, lookup(table), "large writer workspaces skip optional costing")
	require.False(t, workspace.HasTableWrites(table.TblId), "exact callers still examine the whole workspace")
	workspace.writes = nil
	workspace.readOnly.Store(true)
	snapshot = change(20)
	require.Nil(t, lookup(table))
	e.SetIndexPrefixStats(ctx, snapshot, table, second)
	e.SetIndexPrefixStats(ctx, before, table, first)
	require.Equal(t, second, lookup(table), "a late scan must not replace the newer distribution")

	altered := &plan.TableDef{DbId: table.DbId, TblId: table.TblId, Version: table.Version + 1}
	require.Nil(t, lookup(altered))
	e.SetIndexPrefixStats(ctx, snapshot, altered, second)
	e.SetIndexPrefixStats(ctx, snapshot, table, first)
	require.Equal(t, second, lookup(altered))
	c.invalidateReadContinuity()
	c.receivedLogTailTime.ready.Store(true)
	require.Nil(t, lookup(altered), "reconnect cannot reuse a local observation")
}
