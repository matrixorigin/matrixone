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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestDeleteIndexTableIDs(t *testing.T) {
	target := &plan.TableDef{TblId: 1, Indexes: []*plan.IndexDef{
		{IndexTableName: "idx_live", TableExist: true},
		{IndexTableName: "idx_absent"},
		{IndexTableName: "idx_wrong_key", TableExist: true},
		{IndexTableName: "idx_missing_id", TableExist: true},
	}}
	index := func(id uint64, name, primary string) *plan.UpdateCtx {
		return &plan.UpdateCtx{
			ObjRef: &plan.ObjectRef{SchemaName: "db"},
			TableDef: &plan.TableDef{
				TblId: id, Name: name, Pkey: &plan.PrimaryKeyDef{PkeyColName: primary},
			},
		}
	}
	wrongSchema := index(99, "idx_live", catalog.IndexTableIndexColName)
	wrongSchema.ObjRef.SchemaName = "other"
	root := &plan.Node{UpdateCtxList: []*plan.UpdateCtx{
		{ObjRef: &plan.ObjectRef{SchemaName: "db"}, TableDef: target},
		wrongSchema,
		index(2, "idx_live", catalog.IndexTableIndexColName),
		index(3, "idx_absent", catalog.IndexTableIndexColName),
		index(4, "idx_wrong_key", catalog.IndexTablePrimaryColName),
		index(0, "idx_missing_id", catalog.IndexTableIndexColName),
		index(5, "unrelated", catalog.IndexTableIndexColName),
	}}
	require.Equal(t, map[uint64]struct{}{2: {}}, deleteIndexTableIDs(root))
	target.TblId = 0
	require.Nil(t, deleteIndexTableIDs(root))
}

func TestDeleteLookupSourceDependencies(t *testing.T) {
	makeSource := func() (*plan.Query, *plan.Node) {
		scan := &plan.Node{
			NodeType: plan.Node_TABLE_SCAN, TableDef: &plan.TableDef{TblId: 42},
			FilterList: []*plan.Expr{{}}, RuntimeFilterProbeList: []*plan.RuntimeFilterSpec{{Tag: 1}},
		}
		index := &plan.Node{
			NodeType: plan.Node_TABLE_SCAN, IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true},
		}
		source := &plan.Node{
			NodeType: plan.Node_JOIN, JoinType: plan.Node_INDEX, Children: []int32{0, 1},
			ProjectList: []*plan.Expr{{}}, Stats: &plan.Stats{},
			RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{{Tag: 1}},
		}
		return &plan.Query{Nodes: []*plan.Node{scan, index, source}}, source
	}
	q, source := makeSource()
	require.True(t, validDeleteLookupSource(q, source, 42))
	require.False(t, validDeleteLookupSource(q, source, 43))

	q, source = makeSource()
	q.Nodes[0].RuntimeFilterProbeList[0].Tag = 2
	require.False(t, validDeleteLookupSource(q, source, 42))

	q, source = makeSource()
	q.Nodes[1].RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: 2}}
	require.False(t, validDeleteLookupSource(q, source, 42))

	q, source = makeSource()
	q.Nodes[0].FilterList = nil
	require.False(t, validDeleteLookupSource(q, source, 42))
}
