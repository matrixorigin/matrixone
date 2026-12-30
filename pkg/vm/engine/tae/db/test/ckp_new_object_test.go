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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
)

// An appendable object is created before the transaction that needs it gets its
// timestamp. A checkpoint that ends between the two must wait for the flush of the
// object and include it, because the next checkpoint begins after its creation.
func TestCheckpointEndsAfterCreationOfAppendableObject(t *testing.T) {
	for _, filled := range []bool{true, false} {
		t.Run(map[bool]string{true: "filled", false: "empty"}[filled], func(t *testing.T) {
			ctx := context.Background()
			tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
			defer tae.Close()
			schema := catalog.MockSchemaAll(5, 2)
			tae.BindSchema(schema)
			bat := testutils.MockSchemaBatch(schema, 20)
			defer bat.Close()
			bats := bat.Split(2)
			tae.CreateRelAndAppend(bats[0], true)
			tae.CompactBlocks(false)

			start := tae.TxnMgr.Now()
			txn, rel := tae.GetRelation()
			object, err := rel.CreateObject(false)
			require.NoError(t, err)
			id := object.GetID()
			created := object.GetMeta().(*catalog.ObjectEntry).CreatedAt
			require.NoError(t, object.Close())
			require.NoError(t, txn.Commit(ctx))
			end := tae.TxnMgr.Now()
			require.True(t, created.GT(&start) && created.LT(&end))
			if filled {
				tae.DoAppend(bats[1])
			}

			collector := logtail.NewDirtyCollector(tae.LogtailMgr, tae.Opts.Clock, tae.Catalog, nil)
			require.False(t, checkpoint.IsAllDirtyFlushed(collector, tae.Catalog, start.Next(), end, false))
			require.NoError(t, tae.BGFlusher.ForceFlush(ctx, end))
			require.True(t, checkpoint.IsAllDirtyFlushed(collector, tae.Catalog, start.Next(), end, false))

			data, err := logtail.IncrementalCheckpointDataFactory(
				start.Next(), end, 0, tae.Opts.Fs, collector.ChangedTables(start.Next(), end))(tae.Catalog)
			require.NoError(t, err)
			defer data.Close()
			location, _, err := data.Sync(ctx, tae.Opts.Fs)
			require.NoError(t, err)
			reader := logtail.NewCKPReader(logtail.CheckpointCurrentVersion, location, engine.DebugAllocator, tae.Opts.Fs)
			require.NoError(t, reader.ReadMeta(ctx))
			found := 0
			require.NoError(t, reader.ForEachRow(ctx, func(_ uint32, _, _ uint64, _ int8,
				stats objectio.ObjectStats, create, drop types.TS, _ types.Rowid) error {
				if *stats.ObjectName().ObjectId() == *id {
					found++
					require.Equal(t, created, create)
					require.True(t, drop.IsEmpty())
				}
				return nil
			}))
			require.Equal(t, 1, found)

			// The list of new objects lasts as long as the logtail in memory.
			require.True(t, tae.LogtailMgr.GCByTS(ctx, end))
			tae.Catalog.ForgetNewAppendableObjects(end)
			require.True(t, tae.Catalog.TablesWithNewAppendableObjects(types.TS{}, end).IsEmpty())
		})
	}
}
