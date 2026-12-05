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

package disttae

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/stretchr/testify/require"
)

func TestCreateWithIDPreservesColumnSequences(t *testing.T) {
	for _, tc := range []struct {
		name       string
		next, want uint32
		alterNote  bool
	}{{"retain high-water mark", 31, 31, true}, {"advance over largest sequence", 3, 10, true},
		{"rewrite private replacement before commit", 31, 31, false}} {
		t.Run(tc.name, func(t *testing.T) {
			txn := newTransactionWithActivePKTableForTest(t, "pk")
			defer txn.closeWorkspaceAllocation()
			defer func() {
				for _, entry := range txn.writes {
					entry.bat.Clean(txn.workspaceMP())
				}
			}()

			op := txn.op.(*mock_frontend.MockTxnOperator)
			op.EXPECT().IsSnapOp().Return(false).AnyTimes()
			txn.tnStores = []DNStore{{}}
			txn.tableCache = &sync.Map{}
			packer := types.NewPacker()
			defer packer.Close()
			txn.engine.packerPool = fileservice.NewPool(1, func() *types.Packer { return packer }, (*types.Packer).Reset, nil)
			// The catalog index INSERT resolves its PK through the workspace.
			catalogDB := &txnDatabase{op: op, databaseId: catalog.MO_CATALOG_ID, databaseName: catalog.MO_CATALOG}
			txn.tableCache.Store(genTableKey(catalog.System_Account, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
				catalog.MO_CATALOG_ID, catalog.MO_CATALOG), &txnTableDelegate{origin: &txnTable{db: catalogDB, tableId: catalog.MO_TABLES_LOGICAL_ID_INDEX_ID}})
			db := txn.databaseOps.existAndActive(genDatabaseKey(1, "db"))
			ctx := defines.AttachAccountId(t.Context(), 1)
			typ := types.T_int64.ToType()
			defs := []engine.TableDef{
				&engine.AttributeDef{Attr: engine.Attribute{Name: "payload", Seqnum: 9, Type: typ}},
				&engine.AttributeDef{Attr: engine.Attribute{Name: "pk", Seqnum: 3, Type: typ, Primary: true}},
				&engine.AttributeDef{Attr: engine.Attribute{Name: "original", Seqnum: 0, Type: typ}},
			}
			extra := &api.SchemaExtra{NextColSeqnum: tc.next, CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 45,
				Columns: []*api.CopyColumnOrigin{{Sequence: 9, OriginalPhysicalId: 30, OriginalSequence: 2}}}}
			require.NoError(t, db.createWithID(ctx, "evolved", 45, 45, false, defs, tc.alterNote, extra, tableCatalogOwnership{}))
			recreated := txn.tableOps.existAndActive(genTableKey(1, "evolved", 7, "db"))
			require.NotNil(t, recreated)
			require.Equal(t, tc.want, recreated.extraInfo.NextColSeqnum)
			require.Equal(t, 1, recreated.primaryIdx)
			require.Equal(t, 3, recreated.primarySeqnum)
			require.Equal(t, uint32(9), recreated.tableDef.Cols[0].Seqnum)
			require.Equal(t, uint32(0), recreated.tableDef.Cols[2].Seqnum)
			written := txn.writes[1].bat
			seq := vector.MustFixedColWithTypeCheck[uint16](written.Vecs[1+catalog.MO_COLUMNS_ATT_SEQNUM_IDX])
			require.Equal(t, []uint16{9, 3, 0, objectio.SEQNUM_ROWID}, seq)
			persisted := api.MustUnmarshalTblExtra(txn.writes[0].bat.Vecs[1+catalog.MO_TABLES_EXTRA_INFO_IDX].GetBytesAt(0))
			require.Equal(t, tc.want, persisted.NextColSeqnum)
			require.Equal(t, api.CopyColumnIdentity{PhysicalID: 30, Sequence: 2}, api.ResolveCopyColumnIdentity(persisted, 45, 9))
		})
	}
}

func TestCreateIndexTableKeepsOwnLogicalIdentity(t *testing.T) {
	packer := types.NewPacker()
	t.Cleanup(packer.Close)
	eng := &Engine{packerPool: fileservice.NewPool(1,
		func() *types.Packer { return packer }, (*types.Packer).Reset, nil)}
	eng.catalog.Store(cache.NewCatalog())

	op, txn := newResetTxnForTest(t, eng)
	t.Cleanup(func() { cleanTxnWritesForTest(txn) })
	txn.tnStores = []DNStore{{}}
	catalogDB := &txnDatabase{op: op, databaseId: catalog.MO_CATALOG_ID, databaseName: catalog.MO_CATALOG}
	txn.tableCache.Store(genTableKey(catalog.System_Account, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
		catalog.MO_CATALOG_ID, catalog.MO_CATALOG), &txnTableDelegate{origin: &txnTable{
		db: catalogDB, tableId: catalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
	}})

	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	ctx = context.WithValue(ctx, defines.TableIDKey{}, uint64(101))
	ctx = context.WithValue(ctx, defines.LogicalIdKey{}, uint64(77))
	name := catalog.IndexTableNamePrefix + "test"
	db := &txnDatabase{op: op, databaseId: 10, databaseName: "db"}
	defs := []engine.TableDef{
		&engine.AttributeDef{Attr: engine.Attribute{Name: "key", Type: types.T_int64.ToType(), Primary: true}},
	}
	require.NoError(t, db.Create(ctx, name, defs))
	rel, err := db.Relation(ctx, name, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(101), rel.GetTableDef(ctx).GetLogicalId())
}

func TestPhysicalCopyColumnOrigins(t *testing.T) {
	definitions := []engine.TableDef{
		&engine.AttributeDef{Attr: engine.Attribute{Name: "new_first", Type: types.T_int32.ToType()}},
		&engine.AttributeDef{Attr: engine.Attribute{Name: "Kept", Type: types.T_int32.ToType()}},
	}
	columns, err := catalog.GenColumnsFromDefs(1, "replica", "db", 33, 4, definitions)
	require.NoError(t, err)
	byName := map[string]api.CopyColumnIdentity{"kept": {PhysicalID: 22, Sequence: 0}}
	ctx := api.WithCopyColumnOrigins(t.Context(), "db", "replica", 22, byName)
	require.Nil(t, api.CopyColumnOriginsForTable(ctx, "other_db", "replica", 33, 22))
	require.Nil(t, api.CopyColumnOriginsForTable(ctx, "db", "index", 33, 22))
	require.Nil(t, api.CopyColumnOriginsForTable(ctx, "db", "replica", 33, 30))
	extra := &api.SchemaExtra{CopyColumnOrigins: physicalCopyColumnOrigins(33, columns,
		api.CopyColumnOriginsForTable(ctx, "db", "replica", 33, 22))}
	durable := api.MustUnmarshalTblExtra(api.MustMarshalTblExtra(api.CloneExtra(extra)))
	require.Equal(t, api.CopyColumnIdentity{PhysicalID: 22, Sequence: 0}, api.ResolveCopyColumnIdentity(durable, 33, 1))
	require.Equal(t, api.CopyColumnIdentity{PhysicalID: 33, Sequence: 0}, api.ResolveCopyColumnIdentity(durable, 33, 0))
	require.Equal(t, api.CopyColumnIdentity{PhysicalID: 99, Sequence: 1}, api.ResolveCopyColumnIdentity(durable, 99, 1))
}
