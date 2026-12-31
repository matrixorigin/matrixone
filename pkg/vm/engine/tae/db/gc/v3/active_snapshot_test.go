// Copyright 2021 Matrix Origin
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

package gc

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/stretchr/testify/require"
)

type readerCheckpointRunner struct {
	checkpoint.Runner
	global *checkpoint.CheckpointEntry
}

func (r readerCheckpointRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry { return r.global }

func TestActiveSnapshotDefersScannedWindow(t *testing.T) {
	end := types.BuildTS(100, 2)
	global := checkpoint.NewCheckpointEntry("", types.TS{}, end, checkpoint.ET_Global)
	c := &checkpointCleaner{checkpointCli: readerCheckpointRunner{global: global}}
	window := &GCWindow{}
	c.mutation.scanned = window
	var minTS types.TS
	var probeErr error
	calls := 0
	WithMinActiveSnapshot(func(context.Context) (types.TS, error) { calls++; return minTS, probeErr })(c)
	for _, ts := range []types.TS{end.Prev(), end} {
		minTS = ts
		require.NoError(t, c.tryGCLocked(t.Context(), nil))
		require.Nil(t, c.GetGCWaterMark())
		require.Same(t, window, c.GetScannedWindowLocked())
	}
	probeErr = context.DeadlineExceeded
	require.ErrorIs(t, c.tryGCLocked(t.Context(), nil), probeErr)
	require.Nil(t, c.GetGCWaterMark())
	require.Equal(t, 3, calls)
}

func TestIncompleteSnapshotSetRetainsWindow(t *testing.T) {
	end := types.BuildTS(100, 2)
	global := checkpoint.NewCheckpointEntry("", types.TS{}, end, checkpoint.ET_Global)
	c := &checkpointCleaner{checkpointCli: readerCheckpointRunner{global: global}}
	window := &GCWindow{}
	c.mutation.scanned = window
	WithMinActiveSnapshot(func(context.Context) (types.TS, error) {
		t.Fatal("automatic GC must not perform a second minimum-only probe")
		return types.TS{}, nil
	})(c)
	var probeErr error
	calls := 0
	WithActiveSnapshots(func(_ context.Context, got types.TS) ([]types.TS, bool, error) {
		calls++
		require.Equal(t, end, got)
		return []types.TS{end.Prev()}, false, probeErr
	})(c)
	require.NoError(t, c.tryGCLocked(t.Context(), nil))
	require.Nil(t, c.GetGCWaterMark())
	require.Same(t, window, c.GetScannedWindowLocked())
	probeErr = context.DeadlineExceeded
	require.ErrorIs(t, c.tryGCLocked(t.Context(), nil), probeErr)
	require.Nil(t, c.GetGCWaterMark())
	require.Same(t, window, c.GetScannedWindowLocked())
	require.Equal(t, 2, calls)
}
