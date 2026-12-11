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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestOdkuOverlayPlanDeepCopyAndGates(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	configureMockGeneratedIndex(t, mock, true)

	pl, err := runOneStmt(mock, t,
		"insert into constraint_test.t_on_update_gen (id, val, updated_at) values (1, 1, null) "+
			"on duplicate key update val = values(val)")
	require.NoError(t, err)

	copied := DeepCopyPlan(pl)
	require.NotNil(t, copied)
	var origOverlay, copyOverlay *planpb.Node
	for _, n := range pl.GetQuery().GetNodes() {
		if n.NodeType == planpb.Node_ODKU_OVERLAY {
			origOverlay = n
			break
		}
	}
	for _, n := range copied.GetQuery().GetNodes() {
		if n.NodeType == planpb.Node_ODKU_OVERLAY {
			copyOverlay = n
			break
		}
	}
	require.NotNil(t, origOverlay)
	require.NotNil(t, copyOverlay)
	require.NotSame(t, origOverlay.OdkuOverlayCtx, copyOverlay.OdkuOverlayCtx)
	require.Equal(t, len(origOverlay.OdkuOverlayCtx.UniqueIndexes), len(copyOverlay.OdkuOverlayCtx.UniqueIndexes))
	require.Equal(t, origOverlay.OdkuOverlayCtx.BaseTableDef.TblId, copyOverlay.OdkuOverlayCtx.BaseTableDef.TblId)

	// Confirm NO LOCK_OP was emitted for the OdkuOverlay path (pre-read exclusive table lock owns locking).
	for _, n := range pl.GetQuery().GetNodes() {
		require.NotEqual(t, planpb.Node_LOCK_OP, n.NodeType)
	}

	// Float unique key gate must reject at bind time.
	base := mock.ctxt.tables["t_on_update_gen"]
	valCol := base.Cols[mockTableColPos(t, base, "val")]
	valCol.Typ = planpb.Type{Id: int32(types.T_float64)}
	gCol := base.Cols[mockTableColPos(t, base, "g")]
	gCol.Typ = planpb.Type{Id: int32(types.T_float64)}
	gCol.GeneratedCol.Expr = generatedColumnRefExpr(valCol.Typ, mockTableColPos(t, base, "val"), "val")
	base.Indexes[0].TableExist = true
	base.Indexes[0].Unique = true
	base.Indexes[0].Parts = []string{"g"}
	idxTbl := mock.ctxt.tables[base.Indexes[0].IndexTableName]
	if idxTbl != nil {
		idxTbl.Cols[idxTbl.Name2ColIndex[catalog.IndexTableIndexColName]].Typ = planpb.Type{Id: int32(types.T_float64)}
	}
	_, err = runOneStmt(mock, t,
		"insert into constraint_test.t_on_update_gen (id, val, updated_at) values (1, 1.5, null) "+
			"on duplicate key update val = values(val)")
	require.Error(t, err)
	require.Contains(t, err.Error(), "float/double")
}
