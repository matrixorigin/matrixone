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

package plan

import (
	"math"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestRepeatableUnionProofChecksBoundPlanIdentity(t *testing.T) {
	makeBuilder := func() *QueryBuilder {
		typ := planpb.Type{Id: int32(types.T_int64)}
		column := func(tag int32) *planpb.Expr {
			return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag}}}
		}
		table := &planpb.TableDef{TblId: 42, TableType: catalog.SystemOrdinaryRel}
		left := column(1)
		right := column(3)
		return &QueryBuilder{
			qry: &Query{Nodes: []*Node{
				{NodeType: planpb.Node_TABLE_SCAN, TableDef: table, BindingTags: []int32{1}},
				{NodeType: planpb.Node_PROJECT, Children: []int32{0}, BindingTags: []int32{2}, ProjectList: []*planpb.Expr{left}},
				{NodeType: planpb.Node_TABLE_SCAN, TableDef: table, BindingTags: []int32{3}},
				{NodeType: planpb.Node_PROJECT, Children: []int32{2}, BindingTags: []int32{4}, ProjectList: []*planpb.Expr{right}},
			}},
			ctxByNode: []*BindContext{nil, {results: []*planpb.Expr{left}}, nil, {results: []*planpb.Expr{right}}},
		}
	}
	t.Run("same plan with different local tags", func(t *testing.T) {
		require.True(t, makeBuilder().canReuseRepeatableUnionInputs(1, 3))
	})
	t.Run("equivalent table definitions", func(t *testing.T) {
		b := makeBuilder()
		b.qry.Nodes[2].TableDef = proto.Clone(b.qry.Nodes[2].TableDef).(*planpb.TableDef)
		require.True(t, b.canReuseRepeatableUnionInputs(1, 3))
		b.qry.Nodes[2].TableDef.Cols = []*planpb.ColDef{}
		require.True(t, b.canReuseRepeatableUnionInputs(1, 3))
	})
	t.Run("same outer binding", func(t *testing.T) {
		b := makeBuilder()
		b.qry.Nodes[0].FilterList = []*planpb.Expr{{Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{RelPos: 10, Depth: 1}}}}
		b.qry.Nodes[2].FilterList = []*planpb.Expr{{Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{RelPos: 10, Depth: 1}}}}
		require.True(t, b.canReuseRepeatableUnionInputs(1, 3))
	})
	for _, tc := range []struct {
		name   string
		change func(*QueryBuilder)
	}{
		{"different snapshot", func(b *QueryBuilder) {
			b.qry.Nodes[2].ScanSnapshot = &planpb.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
		}},
		{"different table definition", func(b *QueryBuilder) {
			b.qry.Nodes[2].TableDef = proto.Clone(b.qry.Nodes[2].TableDef).(*planpb.TableDef)
			b.qry.Nodes[2].TableDef.Name = "other"
		}},
		{"different projected column", func(b *QueryBuilder) {
			b.qry.Nodes[3].ProjectList[0].GetCol().ColPos = 1
		}},
		{"different output type", func(b *QueryBuilder) {
			result := proto.Clone(b.ctxByNode[3].results[0]).(*planpb.Expr)
			result.Typ.Width = 32
			b.ctxByNode[3].results[0] = result
		}},
		{"different filter", func(b *QueryBuilder) {
			b.qry.Nodes[2].FilterList = []*planpb.Expr{makePlan2BoolConstExprWithType(false)}
		}},
		{"different internal type", func(b *QueryBuilder) {
			left, right := makePlan2Int64ConstExprWithType(1), makePlan2Int64ConstExprWithType(1)
			right.Typ.Width = 32
			b.qry.Nodes[0].FilterList = []*planpb.Expr{left}
			b.qry.Nodes[2].FilterList = []*planpb.Expr{right}
		}},
		{"different outer binding", func(b *QueryBuilder) {
			b.qry.Nodes[0].FilterList = []*planpb.Expr{{Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{RelPos: 10, Depth: 1}}}}
			b.qry.Nodes[2].FilterList = []*planpb.Expr{{Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{RelPos: 11, Depth: 1}}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := makeBuilder()
			tc.change(b)
			require.False(t, b.canReuseRepeatableUnionInputs(1, 3))
		})
	}
}

func TestPlanIdentityDoesNotEquateSharedNaN(t *testing.T) {
	expr := makePlan2Float64ConstExprWithType(math.NaN())
	left := &planpb.Node{NodeType: planpb.Node_PROJECT, ProjectList: []*planpb.Expr{expr}}
	right := *left
	require.False(t, equalPlanIdentities([]*planpb.Node{left}, []*planpb.Node{&right}))
}
