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
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
)

// describeTable has everything that a table entry gets from storage.
func describeTable(t *testing.T, table *catalog.TableEntry) (schema string, objects []string) {
	for _, tombstone := range []bool{false, true} {
		text, err := json.Marshal(table.GetLastestSchema(tombstone))
		require.NoError(t, err)
		schema += string(text) + "\n"
	}
	visit := func(object *catalog.ObjectEntry) error {
		objects = append(objects, fmt.Sprint(object.IsTombstone, object.ObjectStats.String(), fmt.Sprintf(" %x ", object.ObjectStats[:]),
			object.CreatedAt.ToString(), object.DeletedAt.ToString(), object.HasDCounterpart(), object.IsDEntry()))
		return nil
	}
	require.NoError(t, table.RecurLoop(&catalog.LoopProcessor{ObjectFn: visit, TombstoneFn: visit}))
	sort.Strings(objects)
	return schema, objects
}

// A table that is loaded alone is the same as one that a restart loads.
func TestLoadTable(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	schemas := make([]*catalog.Schema, 0, 40)
	for i := range cap(schemas) {
		schema := catalog.MockSchemaAll(2+i%7, i%2)
		schema.Name = fmt.Sprintf("t%d", i)
		schema.Comment = fmt.Sprintf("comment %d", i)
		schema.Extra.BlockMaxRows = 10
		schema.Extra.ObjectMaxBlocks = 2
		schemas = append(schemas, schema)
		tae.BindSchema(schema)
		bat := testutils.MockSchemaBatch(schema, 25)
		tae.CreateRelAndAppend2(bat, i == 0)
		bat.Close()
	}
	// The flush for a checkpoint commits after the end of the checkpoint, so
	// the tables are clean after the next one.
	checkpoint := func() {
		tae.ForceCheckpoint()
		tae.ForceCheckpoint()
	}
	alter := func(schema *catalog.Schema, change func(rel handle.Relation) error) {
		tae.BindSchema(schema)
		txn, rel := tae.GetRelation()
		old := rel.Schema(false).(*catalog.Schema)
		require.NoError(t, change(rel))
		db, err := txn.GetDatabase(testutil.DefaultTestDB)
		require.NoError(t, err)
		require.NoError(t, testutil.ReplaceRelationCatalogRows(ctx, txn, db, rel, old))
		require.NoError(t, txn.Commit(ctx))
	}
	drop := func(schema *catalog.Schema) {
		txn, db := tae.GetTestDB()
		require.NoError(t, testutil.DropRelation2(ctx, txn, db, schema.Name))
		require.NoError(t, txn.Commit(ctx))
	}
	compare := func(restarted bool) (loaded, objects int) {
		database, err := tae.Catalog.GetDatabaseByID(func() uint64 {
			txn, db := tae.GetTestDB()
			defer txn.Rollback(ctx)
			return db.GetID()
		}())
		require.NoError(t, err)
		it := database.MakeTableIt(true)
		for ; it.Valid(); it.Next() {
			want := it.Get().GetPayload()
			schema := want.GetLastestSchema(false)
			got, err := tae.LoadTable(ctx, database, schema.AcInfo.TenantID, schema.Name, want.ID)
			if want.HasDropCommitted() {
				require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "%v", err)
				continue
			}
			require.NoError(t, err)
			require.Equal(t, want.ID, got.ID)
			require.Same(t, database, got.GetDB())
			wantSchema, wantObjects := describeTable(t, want)
			gotSchema, gotObjects := describeTable(t, got)
			if !restarted {
				// These differ between a new table and one that was read from storage.
				normalize := strings.NewReplacer("null", `""`, `"SortIdx":-1`, `"SortIdx":0`)
				wantSchema, gotSchema = normalize.Replace(wantSchema), normalize.Replace(gotSchema)
			}
			require.Equal(t, wantSchema, gotSchema)
			require.Equal(t, strings.Join(wantObjects, "\n"), strings.Join(gotObjects, "\n"), "%s", schema.Name)
			loaded++
			objects += len(gotObjects)
		}
		return loaded, objects
	}

	// Several incremental checkpoints, then a global one and more changes.
	tae.ForceCheckpoint()
	for i, schema := range schemas[:20] {
		tae.BindSchema(schema)
		switch i % 4 {
		case 0:
			require.NoError(t, tae.DeleteAll(true))
		case 1:
			tae.MergeBlocks(true)
		case 2:
			drop(schema)
		case 3:
			alter(schema, func(rel handle.Relation) error {
				return rel.AlterTable(ctx, api.NewRenameTableReq(0, 0, schema.Name, schema.Name+"_new"))
			})
		}
	}
	checkpoint()
	loaded, objects := compare(false)
	require.Equal(t, 35, loaded)
	require.Greater(t, objects, 60)

	tae.ForceLongCheckpoint()
	alter(schemas[30], func(rel handle.Relation) error {
		return rel.AlterTable(ctx, api.NewAddColumnReq(0, 0, "added", types.NewProtoType(types.T_char), 1))
	})
	tae.BindSchema(schemas[31])
	require.NoError(t, tae.DeleteAll(true))
	checkpoint()
	loaded, _ = compare(false)
	require.Equal(t, 35, loaded)
	tae.Restart(ctx)
	loaded, _ = compare(true)
	require.Equal(t, 35, loaded)

	// A name or an ID alone does not find a table.
	database, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	_, err = tae.LoadTable(ctx, database, 0, "t30", 1<<40)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = tae.LoadTable(canceled, database, 0, "t30", 1<<40)
	require.ErrorIs(t, err, context.Canceled)
}
