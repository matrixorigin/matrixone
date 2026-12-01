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

package txnimpl

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/stretchr/testify/require"
)

func TestDeleteRowsOfImportedWorkspaceObject(t *testing.T) {
	ctx := t.Context()
	catalogue, manager, driver := initTestContext(ctx, t, t.TempDir())
	defer driver.Close()
	defer catalogue.Close()
	defer manager.Stop()
	txn, err := manager.StartTxn(nil)
	require.NoError(t, err)
	defer txn.Rollback(context.Background())
	database, err := txn.CreateDatabase("clone_rows", "", "")
	require.NoError(t, err)
	schema := catalog.MockSchema(1, 0)
	relation, err := database.CreateRelation(schema)
	require.NoError(t, err)
	table := relation.(*txnRelation).table
	table.store.rt.Options = &options.Options{}
	table.dataTable.tableSpace = newTableSpace(table, false)
	objectID := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&objectID, false, false, false)
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 1))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
	table.dataTable.tableSpace.registerStats(*stats)
	rowID := types.NewRowIDWithObjectIDBlkNumAndRowID(objectID, 0, 0)
	rows := vector.NewVec(objectio.RowidType, common.WorkspaceAllocator)
	defer rows.Free(common.WorkspaceAllocator)
	require.NoError(t, vector.AppendFixed(rows, rowID, false, common.WorkspaceAllocator))
	keys := vector.NewVec(types.T_int32.ToType(), common.WorkspaceAllocator)
	defer keys.Free(common.WorkspaceAllocator)
	require.NoError(t, vector.AppendFixed(keys, int32(7), false, common.WorkspaceAllocator))
	require.NoError(t, relation.DeleteByPhyAddrKeys(rows, keys, handle.DT_Normal))
	probe := vector.NewVec(objectio.RowidType, common.WorkspaceAllocator)
	defer probe.Free(common.WorkspaceAllocator)
	require.NoError(t, vector.AppendFixed(probe, rowID, false, common.WorkspaceAllocator))
	require.NoError(t, table.contains(ctx, probe, nil))
	require.True(t, probe.IsNull(0), "the pending-object delete participates in workspace visibility")

	unknown := objectio.NewObjectid()
	unknownRows := vector.NewVec(objectio.RowidType, common.WorkspaceAllocator)
	defer unknownRows.Free(common.WorkspaceAllocator)
	require.NoError(t, vector.AppendFixed(unknownRows, types.NewRowIDWithObjectIDBlkNumAndRowID(unknown, 0, 0), false, common.WorkspaceAllocator))
	err = relation.DeleteByPhyAddrKeys(unknownRows, keys, handle.DT_Normal)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedEOB), "unregistered objects must still be rejected: %v", err)
}
