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

package compile

import (
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	_ "github.com/matrixorigin/matrixone/pkg/indexplugin/all"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// Verify the correspondence by storage identity when a released name is
// assigned to a different index. Replaying by name would hide the wrong one.
func TestRenameIndexCopyVisibility(t *testing.T) {
	ctrl := gomock.NewController(t)
	pool := mpool.MustNewZero()
	result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, pool)
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(result, 0, []string{"a"}))
	const read = "select distinct name from mo_catalog.mo_indexes where table_id = 17 and is_visible = 0"
	spy := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{read: result.GetResult()}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spy)
	defer c.Release()
	src := &plan.TableDef{Indexes: []*plan.IndexDef{{IndexName: "a", IndexTableName: "one"}, {IndexName: "b", IndexTableName: "two", Visible: true}}}
	dst := &plan.TableDef{Indexes: []*plan.IndexDef{{IndexName: "C", IndexTableName: "one"}, {IndexName: "a", IndexTableName: "two", Visible: true}}}
	target := mock_frontend.NewMockRelation(ctrl)
	target.EXPECT().GetTableID(gomock.Any()).Return(uint64(42))
	defs := &engine.IndexDef{Indexes: []*plan.IndexDef{{IndexName: "c", IndexTableName: "three", Visible: true}, {IndexName: "a", IndexTableName: "four", Visible: true}}}
	constraint := &engine.ConstraintDef{Cts: []engine.Constraint{defs}}
	target.EXPECT().TableDefs(gomock.Any()).Return([]engine.TableDef{constraint}, nil)
	target.EXPECT().UpdateConstraint(gomock.Any(), constraint).Return(nil)
	require.NoError(t, c.preserveAlterCopyIndexMetadata(src, dst, 17, target))
	require.Equal(t, "C", defs.Indexes[0].IndexName)
	require.False(t, defs.Indexes[0].Visible)
	require.True(t, defs.Indexes[1].Visible)
	require.Equal(t, []string{
		"update mo_catalog.mo_indexes set name = 'C' where table_id = 42 and name = 'c'",
		read,
		"update mo_catalog.mo_indexes set is_visible = 0 where table_id = 42 and name = 'C'",
	}, spy.executedSQLs)
	require.Zero(t, pool.CurrNB())
}

func TestRenameIndexDropConstraintPreservesIndependentConstraints(t *testing.T) {
	pk := &engine.PrimaryKeyDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	fks := &engine.ForeignKeyDef{
		Fkeys: []*plan.ForeignKeyDef{
			{Name: "fk_shared", ForeignTbl: 10},
			{Name: "fk_other", ForeignTbl: 20},
		},
	}
	refs := &engine.RefChildTableDef{Tables: []uint64{101, 202}}
	stream := &engine.StreamConfigsDef{
		Configs: []*plan.Property{{Key: "k", Value: "v"}},
	}
	idxs := &engine.IndexDef{
		Indexes: []*plan.IndexDef{
			{
				IndexName:          "fk_shared",
				IndexTableName:     "__meta",
				IndexAlgo:          "hnsw",
				IndexAlgoTableType: catalog.Hnsw_TblType_Metadata,
			},
			{
				IndexName:          "fk_shared",
				IndexTableName:     "__storage",
				IndexAlgo:          "hnsw",
				IndexAlgoTableType: catalog.Hnsw_TblType_Storage,
			},
			{
				IndexName:      "idx_keep",
				IndexTableName: "__keep",
			},
		},
	}
	oldCt := &engine.ConstraintDef{
		Cts: []engine.Constraint{pk, fks, refs, stream, idxs},
	}

	newCt, dropTables, err := makeNewDropConstraint(oldCt, "fk_shared")
	require.NoError(t, err)
	require.Equal(t, []string{"__storage", "__meta"}, dropTables)
	require.Len(t, newCt.Cts, 5)
	require.Equal(t, pk, newCt.Cts[0])
	gotFKs, ok := newCt.Cts[1].(*engine.ForeignKeyDef)
	require.True(t, ok)
	require.Len(t, gotFKs.Fkeys, 2)
	require.Equal(t, "fk_shared", gotFKs.Fkeys[0].Name)
	require.Equal(t, "fk_other", gotFKs.Fkeys[1].Name)
	require.Equal(t, refs, newCt.Cts[2])
	require.Equal(t, stream, newCt.Cts[3])
	gotIdxs, ok := newCt.Cts[4].(*engine.IndexDef)
	require.True(t, ok)
	require.Len(t, gotIdxs.Indexes, 1)
	require.Equal(t, "idx_keep", gotIdxs.Indexes[0].IndexName)

	// Verify caller's original IndexDef slice was not mutated in place.
	require.Len(t, idxs.Indexes, 3)
}
