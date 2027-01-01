// Copyright 2021 - 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"testing"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	taelogtail "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

func TestLogtailMerge(t *testing.T) {
	const base = "2;A;13;[0-0_5-0]"
	const refreshed = "2;A;13;B;13;[0-0_15-0]"
	for _, tc := range []struct {
		name, first, second, want string
	}{
		{"commands only", "", "", ""},
		{"delta after checkpoint", base, "", base},
		{"first checkpoint", "", refreshed, refreshed},
		{"new checkpoint", base, refreshed, refreshed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var released []int64
			phase := func(ts int64, loc, name string) *LogtailPhase {
				return &LogtailPhase{
					tail: logtail.TableLogtail{
						CkpLocation: loc,
						Ts:          &timestamp.Timestamp{PhysicalTime: ts},
						Table:       &api.TableID{DbId: 1, TbId: 2},
						Commands:    []api.Entry{{TableId: 2, TableName: name}},
					},
					closeCB: func() { released = append(released, ts) },
				}
			}
			p1 := phase(10, tc.first, "first")
			p2 := phase(20, tc.second, "second")
			tail, release := mergeLogtailPhases(p1, p2)
			require.Equal(t, tc.want, tail.CkpLocation)
			require.Equal(t, int64(20), tail.Ts.PhysicalTime)
			if tc.second == "" {
				require.Empty(t, released)
				require.Equal(t, []api.Entry{p1.tail.Commands[0], p2.tail.Commands[0]}, tail.Commands)
			} else {
				require.Equal(t, []int64{10}, released)
				require.Equal(t, p2.tail.Commands, tail.Commands)
			}
			release()
			require.Equal(t, []int64{10, 20}, released)
		})
	}
}

func TestLogtailMergeCheckpointBoundary(t *testing.T) {
	ctx := t.Context()
	cat := catalog.MockCatalog(nil)
	defer cat.Close()
	runner := checkpoint.NewRunner(ctx, nil, cat, nil, nil, nil)
	runner.Start()
	defer runner.Stop()

	replay := func(start, end types.TS, kind checkpoint.EntryType) {
		t.Helper()
		entry := checkpoint.NewCheckpointEntry("", start, end, kind)
		entry.SetLocation(objectio.NewRandomLocation(0, 1), nil)
		entry.SetState(checkpoint.ST_Finished)
		require.NoError(t, runner.ReplayCKPEntry(entry))
		timer := time.NewTimer(10 * time.Second)
		defer timer.Stop()
		select {
		case <-entry.Wait():
		case <-timer.C:
			t.Fatalf("timed out waiting for checkpoint replay %s..%s", start.ToString(), end.ToString())
		}
		require.Equal(t, end, runner.MaxCheckpoint().GetEnd())
	}
	l := taelogtail.NewLogtailer(ctx, &db.DB{BGCheckpointRunner: runner}, &taelogtail.Manager{}, cat)
	table := api.TableID{DbId: pkgcatalog.MO_CATALOG_ID, TbId: pkgcatalog.MO_DATABASE_ID}
	pull := func(from, to types.TS) *LogtailPhase {
		t.Helper()
		tail, cb, err := l.TableLogtail(ctx, table, from.ToTimestamp(), to.ToTimestamp())
		if err != nil {
			if cb != nil {
				cb()
			}
			require.NoError(t, err)
		}
		return &LogtailPhase{tail: tail, closeCB: cb}
	}
	// A two-phase subscription must carry exactly the checkpoint chain
	// selected by a single pull at the final waterline.
	check := func(first *LogtailPhase, end types.TS, refreshed bool) {
		t.Helper()
		ownedFirst := first
		defer func() { releaseLogtailPhase(ownedFirst) }()
		second := pull(types.TimestampToTS(*first.tail.Ts), end)
		ownedFirst = nil
		merged, release := mergeLogtailPhases(first, second)
		if release != nil {
			defer release()
		}
		want, _, err := runner.CollectCheckpointsInRange(ctx, types.TS{}, end)
		require.NoError(t, err)
		require.Equal(t, want, merged.CkpLocation)
		require.Equal(t, refreshed, second.tail.CkpLocation != "")
		require.Equal(t, end.ToTimestamp(), *merged.Ts)
	}

	zero := types.TS{}
	a, b, c := types.BuildTS(10, 0), types.BuildTS(20, 0), types.BuildTS(30, 0)
	replay(zero, a, checkpoint.ET_Incremental)
	check(pull(zero, a), a, false)        // No change in waterline.
	check(pull(zero, a), a.Next(), false) // The checkpoint ends at the boundary.

	first := pull(zero, a)
	ownedFirst := first
	defer func() { releaseLogtailPhase(ownedFirst) }()
	replay(a.Next(), b, checkpoint.ET_Incremental)
	ownedFirst = nil
	check(first, b, true)                // A suffix alone would omit the first checkpoint.
	check(pull(zero, a), a.Next(), true) // The first tick after the boundary counts.
	check(pull(zero, a.Next()), b, true) // One checkpoint spans both phases.

	first = pull(zero, b)
	ownedGlobalFirst := first
	defer func() { releaseLogtailPhase(ownedGlobalFirst) }()
	replay(zero, c, checkpoint.ET_Global)
	ownedGlobalFirst = nil
	check(first, c, true) // A new global checkpoint replaces both incrementals.
}

// A later metadata read can race checkpoint replacement. A partial chain
// cannot replace phase one if the full lookup no longer reaches the boundary.
type regressingCheckpoints struct {
	taelogtail.CheckpointClient
}

func (regressingCheckpoints) CollectCheckpointsInRange(_ context.Context, from, to types.TS) (string, types.TS, error) {
	if from.IsEmpty() {
		return "2;old;13;[0-0_5-0]", types.BuildTS(5, 0), nil
	}
	return "2;delta;13;[10-0_20-0]", to, nil
}

func TestLogtailRejectsLostCheckpointCoverage(t *testing.T) {
	cat := catalog.MockCatalog(nil)
	defer cat.Close()
	l := taelogtail.NewLogtailer(t.Context(), regressingCheckpoints{}, &taelogtail.Manager{}, cat)
	table := api.TableID{DbId: pkgcatalog.MO_CATALOG_ID, TbId: pkgcatalog.MO_DATABASE_ID}
	_, closeCB, err := l.TableLogtail(t.Context(), table, timestamp.Timestamp{PhysicalTime: 10}, timestamp.Timestamp{PhysicalTime: 20})
	if closeCB != nil {
		defer closeCB()
	}
	require.ErrorContains(t, err, "no longer covers the phase boundary")
}
