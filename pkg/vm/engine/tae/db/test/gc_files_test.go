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

package test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
)

// One run scans all checkpoints, also if there are more than fit in one scan.
func TestGCScansAllCheckpoints(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.GCCfg = &options.GCCfg{GCScanCount: 2}
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	tae.BindSchema(schema)
	bat := catalog.MockBatch(schema, 7)
	defer bat.Close()
	bats := bat.Split(7)
	tae.CreateRelAndAppend(bats[0], true)
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	for _, bat := range bats[1:] {
		tae.DoAppend(bat)
		require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	}
	require.Len(t, tae.BGCheckpointRunner.ICKPSeekLT(types.TS{}, 100), 7)

	cleaner := tae.DiskCleaner.GetCleaner()
	require.NoError(t, cleaner.Process(ctx, func(*checkpoint.CheckpointEntry) bool { return true }))
	last := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.Equal(t, last.GetEnd(), cleaner.GetScanWaterMark().GetEnd())
}

// If the server stops while GC deletes files, GC deletes the rest after the restart.
func TestGCDeletesFilesAfterRestart(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.CheckpointCfg.GlobalVersionInterval = time.Millisecond
	opts.GCCfg = &options.GCCfg{GCDeleteTimeout: time.Nanosecond}
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	tae.BindSchema(schema)
	bat := catalog.MockBatch(schema, 40)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	require.NoError(t, tae.DB.ForceFlush(ctx, tae.TxnMgr.Now()))

	var files []string
	txn, rel := tae.GetRelation()
	it := rel.GetMeta().(*catalog.TableEntry).MakeDataObjectIt()
	for it.Next() {
		if stats := it.Item().GetObjectStats(); stats.BlkCnt() > 0 {
			files = append(files, stats.ObjectName().String())
		}
	}
	it.Release()
	require.NoError(t, txn.Commit(ctx))
	require.NotEmpty(t, files)
	exists := func(file string) bool {
		_, err := tae.Opts.Fs.StatFile(ctx, file)
		if err != nil {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
		}
		return err == nil
	}
	checkpoints := func() {
		require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
		time.Sleep(10 * time.Millisecond)
		require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), time.Millisecond))
	}
	all := func(*checkpoint.CheckpointEntry) bool { return true }
	tae.DropRelation(t)
	checkpoints()
	require.ErrorIs(t, tae.DiskCleaner.GetCleaner().Process(ctx, all), context.DeadlineExceeded)
	for _, file := range files {
		require.True(t, exists(file))
	}

	tae.Opts.GCCfg.GCDeleteTimeout = time.Minute
	tae.Restart(ctx)
	checkpoints()
	require.NoError(t, tae.DiskCleaner.GetCleaner().Process(ctx, all))
	for _, file := range files {
		require.False(t, exists(file), file)
	}
}

// While tables are written and dropped, the number of files must not grow.
func TestGCKeepsUp(t *testing.T) {
	ctx := context.Background()
	opts := config.WithQuickScanAndCKPOpts(nil)
	opts.GCCfg.GCScanCount = 1
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	files := func() (names []string) {
		for entry, err := range tae.Opts.Fs.List(ctx, "") {
			require.NoError(t, err)
			if !entry.IsDir {
				names = append(names, entry.Name)
			}
		}
		return names
	}
	const limit = 40
	written := make(map[string]bool)
	schema := catalog.MockSchemaAll(3, 1)
	tae.BindSchema(schema)
	bat := catalog.MockBatch(schema, 40)
	defer bat.Close()
	for round := range 20 {
		tae.CreateRelAndAppend(bat, round == 0)
		require.NoError(t, tae.DB.ForceFlush(ctx, tae.TxnMgr.Now()))
		tae.DropRelation(t)
		for _, name := range files() {
			written[name] = true
		}
		// GC may be behind for a moment, but must not need a pause of the writes.
		if round%10 == 9 {
			for deadline := time.Now().Add(20 * time.Second); len(files()) > limit; time.Sleep(10 * time.Millisecond) {
				require.True(t, time.Now().Before(deadline), "%d files after %d rounds", len(files()), round+1)
			}
		}
	}
	require.Greater(t, len(written), 2*limit)
	t.Logf("%d files written, %d left", len(written), len(files()))
}
