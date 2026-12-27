// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR7AlterCopyMasterOptionsClearsSkipIndexes(t *testing.T) {
	opt := &plan2.AlterCopyOpt{
		SkipIndexesCopy: map[string]bool{"k0": true, "m0": true},
	}
	planned := &plan2.TableDef{
		TblId: 10, Version: 1, FeatureFlag: features.Partitioned,
		Cols: []*plan2.ColDef{{Name: "a", Seqnum: 1}},
		Indexes: []*plan2.IndexDef{
			{IndexName: "k0", IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(), Parts: []string{"a"}},
			{IndexName: "m0", IndexAlgo: catalog.MOIndexMasterAlgo.ToString(), Parts: []string{"a"}},
		},
	}
	replica := &plan2.TableDef{
		TblId: 11, Version: 1, FeatureFlag: features.Partitioned,
		Cols: []*plan2.ColDef{{Name: "a", Seqnum: 1}},
	}
	eff, err := alterCopyMasterOptions(t.Context(), opt, planned, replica, func(context.Context) *plan2.TableDef { return planned })
	require.NoError(t, err)
	require.Empty(t, eff.GetSkipIndexesCopy())
	require.True(t, opt.SkipIndexesCopy["k0"], "input options map must not be mutated")

	plainPlanned := &plan2.TableDef{
		TblId: 10, Version: 1,
		Cols: []*plan2.ColDef{{Name: "a", Seqnum: 1}},
		Indexes: []*plan2.IndexDef{
			{IndexName: "k0", IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(), Parts: []string{"a"}},
		},
	}
	plainReplica := &plan2.TableDef{TblId: 11, Version: 1, Cols: []*plan2.ColDef{{Name: "a", Seqnum: 1}}}
	plainOpt := &plan2.AlterCopyOpt{SkipIndexesCopy: map[string]bool{"k0": true}}
	plainEff, err := alterCopyMasterOptions(t.Context(), plainOpt, plainPlanned, plainReplica, func(context.Context) *plan2.TableDef { return plainPlanned })
	require.NoError(t, err)
	require.True(t, plainEff.GetSkipIndexesCopy()["k0"])
}

type r7CombinedCopyRel struct {
	engine.Relation
	dbID            uint64
	tblID           uint64
	constraint      *engine.ConstraintDef
	children        []engine.Relation
	combined        bool
	alterTableCalls int
	lastConstraint  *engine.ConstraintDef
	lastReqs        []*api.AlterTableReq
}

func (r *r7CombinedCopyRel) GetDBID(context.Context) uint64    { return r.dbID }
func (r *r7CombinedCopyRel) GetTableID(context.Context) uint64 { return r.tblID }
func (r *r7CombinedCopyRel) TableDefs(context.Context) ([]engine.TableDef, error) {
	return []engine.TableDef{r.constraint}, nil
}
func (r *r7CombinedCopyRel) UpdateConstraint(context.Context, *engine.ConstraintDef) error {
	panic("not implemented")
}
func (r *r7CombinedCopyRel) AlterTable(_ context.Context, c *engine.ConstraintDef, reqs []*api.AlterTableReq) error {
	r.alterTableCalls++
	r.lastConstraint = c
	r.lastReqs = reqs
	return nil
}
func (r *r7CombinedCopyRel) CombinedRelations(context.Context) ([]engine.Relation, bool, error) {
	return r.children, r.combined, nil
}

func TestPartitionDDLR7PreserveAlterCopyIndexMetadataUsesAlterTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	resultMP := mpool.MustNewZero()
	result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, resultMP)
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(result, 0, []string{"k0"}))
	const readInvisible = "select distinct name from mo_catalog.mo_indexes where table_id = 100 and is_visible = 0"
	spy := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{readInvisible: result.GetResult()}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spy)

	makeRel := func(tblID uint64) *r7CombinedCopyRel {
		return &r7CombinedCopyRel{
			dbID:  10,
			tblID: tblID,
			constraint: &engine.ConstraintDef{
				Cts: []engine.Constraint{
					&engine.IndexDef{
						Indexes: []*plan2.IndexDef{{
							IndexName:      "k0",
							IndexTableName: "new_hidden_k0",
							Visible:        true,
						}},
					},
				},
			},
		}
	}
	child0 := makeRel(201)
	child1 := makeRel(202)
	parent := makeRel(200)
	parent.combined = true
	parent.children = []engine.Relation{child0, child1}

	src := &plan2.TableDef{
		TblId: 100,
		Indexes: []*plan2.IndexDef{{
			IndexName:      "k0",
			IndexTableName: "orig_hidden_k0",
			Visible:        false,
		}},
	}
	copyDef := &plan2.TableDef{
		TblId: 200,
		Indexes: []*plan2.IndexDef{{
			IndexName:      "k0",
			IndexTableName: "orig_hidden_k0",
			Visible:        false,
		}},
	}

	var err error
	require.NotPanics(t, func() {
		err = c.preserveAlterCopyIndexMetadata(src, copyDef, 100, parent)
	})
	require.NoError(t, err)

	for _, rel := range []*r7CombinedCopyRel{parent, child0, child1} {
		require.Equal(t, 1, rel.alterTableCalls)
		require.Len(t, rel.lastReqs, 1)
		require.Equal(t, api.AlterKind_UpdateConstraint, rel.lastReqs[0].Kind)
		require.Equal(t, rel.tblID, rel.lastReqs[0].TableId)
		idxDef := rel.lastConstraint.Cts[0].(*engine.IndexDef)
		require.False(t, idxDef.Indexes[0].Visible)
	}
	require.Contains(t, spy.executedSQLs, "update mo_catalog.mo_indexes set is_visible = 0 where table_id = 200 and name = 'k0'")
	require.Contains(t, spy.executedSQLs, "update mo_catalog.mo_indexes set is_visible = 0 where table_id = 201 and name = 'k0'")
	require.Contains(t, spy.executedSQLs, "update mo_catalog.mo_indexes set is_visible = 0 where table_id = 202 and name = 'k0'")
	require.Zero(t, resultMP.CurrNB())
}
