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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
)

// An incremental checkpoint visits only the tables that changed. It must have
// the same rows as one that visits every table.
func TestCheckpointOfChangedTables(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	read := func(data *logtail.CheckpointData_V2) (location objectio.Location, found []string) {
		defer data.Close()
		location, _, err := data.Sync(ctx, tae.Opts.Fs)
		require.NoError(t, err)
		reader := logtail.NewCKPReader(logtail.CheckpointCurrentVersion, location, engine.DebugAllocator, tae.Opts.Fs)
		require.NoError(t, reader.ReadMeta(ctx))
		require.NoError(t, reader.ForEachRow(ctx, func(account uint32, db, table uint64, kind int8,
			stats objectio.ObjectStats, create, drop types.TS, _ types.Rowid) error {
			found = append(found, fmt.Sprint(account, db, table, kind, stats.String(), create.ToString(), drop.ToString()))
			return nil
		}))
		return location, found
	}
	incremental := func(start, end types.TS, tables *model.Tree) (objectio.Location, []string) {
		data, err := logtail.IncrementalCheckpointDataFactory(start, end, 0, tae.Opts.Fs, tables)(tae.Catalog)
		require.NoError(t, err)
		return read(data)
	}
	rows := func(start, end types.TS, tables *model.Tree) []string {
		_, found := incremental(start, end, tables)
		return found
	}
	changed := func(start, end types.TS) *model.Tree {
		return logtail.NewDirtyCollector(tae.LogtailMgr, tae.Opts.Clock, tae.Catalog, nil).ChangedTables(start, end)
	}

	schemas := make([]*catalog.Schema, 0, 4)
	for i := range 4 {
		schema := catalog.MockSchemaAll(5, 2)
		schema.Name = fmt.Sprintf("t%d", i)
		schema.Extra.BlockMaxRows = 10
		schema.Extra.ObjectMaxBlocks = 2
		schemas = append(schemas, schema)
	}
	use := func(i int) { tae.BindSchema(schemas[i]) }
	steps := []func(){
		func() {
			for i, schema := range schemas {
				use(i)
				bat := testutils.MockSchemaBatch(schema, 25)
				defer bat.Close()
				tae.CreateRelAndAppend(bat, i == 0)
			}
		},
		func() { use(0); tae.CompactBlocks(false) },
		func() { use(1); require.NoError(t, tae.DeleteAll(true)) },
		func() { use(1); tae.CompactBlocks(false); use(2); tae.CompactBlocks(false) },
		func() { use(0); tae.MergeBlocks(false) },
		func() { use(2); tae.DropRelation(t) },
		func() { use(3); tae.CompactBlocks(false); tae.MergeBlocks(false) },
	}
	now := tae.TxnMgr.Now()
	times := append(make([]types.TS, 0, 1+len(steps)), now)
	for _, step := range steps {
		step()
		times = append(times, tae.TxnMgr.Now())
	}
	compared, tables := 0, make(map[int]bool)
	compare := func() {
		for i, start := range times {
			for _, end := range times[i+1:] {
				tree := changed(start.Next(), end)
				require.NotNil(t, tree)
				tables[tree.TableCount()] = true
				want := rows(start.Next(), end, nil)
				require.Equal(t, want, rows(start.Next(), end, tree))
				compared += len(want)
			}
		}
	}
	compare()
	tae.LogtailMgr.TryCompactTable()
	compare()
	require.Greater(t, compared, 100)
	require.True(t, tables[1], "some ranges changed one table only: %v", tables)

	// A global checkpoint that merges the checkpoints before it has the same
	// rows as one that visits every table, for each history that it keeps.
	chain := make([]logtail.CheckpointLocation, 0, len(times))
	merged := 0
	for i, end := range times {
		var start types.TS
		if i > 0 {
			start = times[i-1].Next()
		}
		location, _ := incremental(start, end, nil)
		chain = append(chain, logtail.CheckpointLocation{Version: logtail.CheckpointCurrentVersion, Location: location})
		for _, keepFrom := range times[:i+1] {
			end := end.Next()
			interval := time.Duration(end.Physical() - keepFrom.Physical())
			data, err := logtail.GlobalCheckpointDataFactory(end, interval, tae.Opts.Fs)(tae.Catalog)
			require.NoError(t, err)
			_, want := read(data)
			data, err = logtail.MergeCheckpoints(ctx, end, interval, chain, tae.Catalog, tae.Opts.Fs)
			require.NoError(t, err)
			global, got := read(data)
			require.Equal(t, want, got)
			merged += len(want)

			// The next one starts from this global checkpoint.
			if i+1 < len(times) {
				next, _ := incremental(end, times[i+1], nil)
				end := times[i+1].Next()
				interval := time.Duration(end.Physical() - keepFrom.Physical())
				data, err = logtail.GlobalCheckpointDataFactory(end, interval, tae.Opts.Fs)(tae.Catalog)
				require.NoError(t, err)
				_, want = read(data)
				data, err = logtail.MergeCheckpoints(ctx, end, interval, []logtail.CheckpointLocation{
					{Version: logtail.CheckpointCurrentVersion, Location: global}, {Version: logtail.CheckpointCurrentVersion, Location: next},
				}, tae.Catalog, tae.Opts.Fs)
				require.NoError(t, err)
				_, got = read(data)
				require.Equal(t, want, got)
			}
		}
	}
	require.Greater(t, merged, 100)

	// The logtail before a truncation is gone, so the caller visits every table.
	tae.LogtailMgr.GCByTS(ctx, times[3])
	require.Nil(t, changed(times[2], times[5]))
	require.NotNil(t, changed(times[3].Next(), times[5]))

	// A table that the catalog does not have any more is skipped.
	gone := model.NewTree()
	gone.AddTable(1<<40, 1<<40)
	require.Empty(t, rows(times[0], times[len(times)-1], gone))

	// The catalog GC removes dropped objects before the version interval ends.
	// The merged checkpoint must not keep them: disk GC would keep their files.
	end := times[len(times)-1].Next()
	interval := time.Duration(end.Physical())
	sizes := make([]int, 0, len(times))
	for _, ts := range times {
		tae.Catalog.GCByTS(ctx, ts)
		data, err := logtail.GlobalCheckpointDataFactory(end, interval, tae.Opts.Fs)(tae.Catalog)
		require.NoError(t, err)
		_, want := read(data)
		data, err = logtail.MergeCheckpoints(ctx, end, interval, chain, tae.Catalog, tae.Opts.Fs)
		require.NoError(t, err)
		_, got := read(data)
		require.Equal(t, want, got)
		sizes = append(sizes, len(got))
	}
	require.Less(t, sizes[len(sizes)-1], sizes[0])
}

func BenchmarkIncrementalCheckpointOfOneTable(b *testing.B) {
	c := catalog.MockCatalog(nil)
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(b, err)
	tree := model.NewTree()
	for i := range 100_000 {
		schema := catalog.MockSchema(2, 0)
		schema.Name = fmt.Sprintf("t%d", i)
		table, err := db.CreateTableEntry(schema, nil, nil)
		require.NoError(b, err)
		if i == 0 {
			tree.AddTable(db.ID, table.ID)
		}
	}
	for name, tables := range map[string]*model.Tree{"all": nil, "changed": tree} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				data, err := logtail.IncrementalCheckpointDataFactory(types.TS{}, types.BuildTS(1, 0), 0, nil, tables)(c)
				require.NoError(b, err)
				data.Close()
			}
		})
	}
}
