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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedScalarDomainColumnsCoverAllOuterBindings(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int32), Width: 32}
	ctx := &BindContext{
		bindings: []*Binding{
			{tag: 10, types: []*planpb.Type{&typ}},
			{tag: 20, types: []*planpb.Type{&typ}},
		},
		bindingByTag: map[int32]*Binding{
			10: {tag: 10, types: []*planpb.Type{&typ}},
			20: {tag: 20, types: []*planpb.Type{&typ}},
		},
	}
	predicate := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Args: []*Expr{
		GetColExpr(typ, 20, 0), GetColExpr(typ, 10, 0), GetColExpr(typ, 99, 0),
	}}}}
	columns, ok := correlatedScalarDomainColumns([]*Expr{predicate}, ctx)
	require.True(t, ok)
	require.Len(t, columns, 2)
	require.EqualValues(t, 10, columns[0].GetCorr().RelPos)
	require.EqualValues(t, 20, columns[1].GetCorr().RelPos)

	ctx.bindingByTag[20].types = nil
	_, ok = correlatedScalarDomainColumns([]*Expr{predicate}, ctx)
	require.False(t, ok)
}

func TestRemapCorrelatedScalarDomainPredicate(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int32), Width: 32}
	predicate := &Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Args: []*Expr{
		GetColExpr(typ, 10, 0), GetColExpr(typ, 20, 1),
	}}}}
	mapping := map[[2]int32]*Expr{
		{10, 0}: GetColExpr(typ, 50, 0),
		{20, 1}: GetColExpr(typ, 50, 1),
	}
	require.True(t, remapCorrelatedScalarDomainPredicate(predicate, map[int32]bool{10: true, 20: true}, mapping))
	require.EqualValues(t, 50, predicate.GetF().Args[0].GetCol().RelPos)
	require.EqualValues(t, 0, predicate.GetF().Args[0].GetCol().ColPos)
	require.EqualValues(t, 50, predicate.GetF().Args[1].GetCol().RelPos)
	require.EqualValues(t, 1, predicate.GetF().Args[1].GetCol().ColPos)

	missing := DeepCopyExpr(predicate)
	require.False(t, remapCorrelatedScalarDomainPredicate(missing, map[int32]bool{50: true}, nil))
}

func TestCorrelatedScalarAggregateDomainRequiresRepeatableInputs(t *testing.T) {
	scan := func(tag int32) *planpb.Node {
		return &planpb.Node{
			NodeType:    planpb.Node_TABLE_SCAN,
			BindingTags: []int32{tag},
			TableDef:    &planpb.TableDef{TableType: catalog.SystemOrdinaryRel},
		}
	}
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, false)
	builder.qry.Nodes = []*planpb.Node{
		scan(1), scan(2),
		{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER, Children: []int32{0, 1}},
	}
	require.True(t, builder.correlatedScalarAggregateInputSafe(2))

	builder.qry.Nodes[2].JoinType = planpb.Node_MARK
	require.False(t, builder.correlatedScalarAggregateInputSafe(2))
	builder.qry.Nodes[2].JoinType = planpb.Node_INNER
	builder.qry.Nodes[1].NotCacheable = true
	require.False(t, builder.correlatedScalarAggregateInputSafe(2))
}

func TestCorrelatedScalarDomainAllowsExecutionParameters(t *testing.T) {
	parameter := &planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_int32), Width: 32},
		Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
	}
	require.True(t, correlatedScalarDomainExprSafe(parameter))
	require.False(t, correlatedScalarDomainExprSafe(&planpb.Expr{Expr: &planpb.Expr_P{}}))
}

func TestCorrelatedScalarAggregateDomainInFilter(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(true), t, `
		select n.n_nationkey
		from tpch.nation n join tpch.region r on r.r_regionkey=n.n_nationkey
		where n.n_nationkey<5
		  and (select count(*) from tpch.region x where x.r_regionkey<n.n_nationkey)>0`)
	require.NoError(t, err)
}

func TestScalarHavingLookupDoesNotCopyOuterInput(t *testing.T) {
	logical, err := runOneStmt(NewMockOptimizer(true), t, `
		select n.n_regionkey,
		       if(n.n_regionkey>0, (select max(r.r_regionkey) from tpch.region r
		           where r.r_regionkey=n.n_regionkey having max(r.r_regionkey)>0), 42),
		       (select count(*) from tpch.region r
		           where r.r_regionkey=n.n_regionkey having count(*)=0)
		from tpch.nation n group by n.n_regionkey`)
	require.NoError(t, err)
	query := logical.GetQuery()
	outerScans := 0
	for id := range reachablePlanNodes(query) {
		node := query.Nodes[id]
		if node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef.GetName() == "nation" {
			outerScans++
		}
	}
	require.Equal(t, 1, outerScans)
}
