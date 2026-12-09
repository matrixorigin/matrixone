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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestEnumEqualityKeyPreservesZeroAndNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() { proc.Free(); require.Zero(t, proc.Mp().CurrNB()) })
	payload, encoding, err := types.EncodeEnumMembers([]string{"a", "A", ""})
	require.NoError(t, err)
	typ := planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, EnumEncoding: encoding, EnumCollation: types.EnumCollationGeneralCI}
	raw := GetColExpr(typ, 0, 0)
	key, ok, err := EnumEqualityKey(proc.Ctx, raw)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, key.GetF())
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_enum.ToType())
	for _, v := range []types.Enum{1, 2, 3, 0, 0} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], v, false, proc.Mp()))
	}
	input.Vecs[0].GetNulls().Add(4)
	input.SetRowCount(5)
	exec, err := colexec.NewExpressionExecutor(proc, key)
	require.NoError(t, err)
	defer exec.Free()
	out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Equal(t, []types.Enum{1, 1, 3, 0, 0}, vector.MustFixedColWithTypeCheck[types.Enum](out))
	require.True(t, out.GetNulls().Contains(4))
}

func TestReleasedEnumEqualityKeyKeepsBytewiseLabels(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() { proc.Free(); require.Zero(t, proc.Mp().CurrNB()) })
	typ := planpb.Type{Id: int32(types.T_enum), Enumvalues: "same,same,Same,"}
	key, ok, err := EnumEqualityKey(proc.Ctx, GetColExpr(typ, 0, 0))
	require.NoError(t, err)
	require.True(t, ok)
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_enum.ToType())
	for _, value := range []types.Enum{1, 2, 3, 4, 0} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], value, false, proc.Mp()))
	}
	input.SetRowCount(5)
	exec, err := colexec.NewExpressionExecutor(proc, key)
	require.NoError(t, err)
	defer exec.Free()
	out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.Equal(t, []types.Enum{1, 1, 3, 4, 0}, vector.MustFixedColWithTypeCheck[types.Enum](out))
}

func TestEnumGroupingUsesPhysicalEquality(t *testing.T) {
	mock := newMySQLSpecialOrderMock()
	payload, encoding, err := types.EncodeEnumMembers([]string{"a", "A", ""})
	require.NoError(t, err)
	typ := &mock.ctxt.tables["enum_order_t"].Cols[1].Typ
	typ.Enumvalues, typ.EnumEncoding, typ.EnumCollation = payload, encoding, types.EnumCollationGeneralCI
	p, err := runOneStmt(mock, t, "select e,e+0,count(*) from enum_order_t group by e")
	require.NoError(t, err)
	var group *planpb.Node
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == planpb.Node_AGG {
			group = node
			break
		}
	}
	require.NotNil(t, group)
	require.Len(t, group.GroupBy, 2)
	require.Equal(t, []int32{1}, group.GroupByHashKey)
}

func TestScalarDistinctProbeUsesCompletePhysicalKey(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, newMySQLSpecialOrderMock().CurrentContext(), false, true)
	payload, encoding, err := types.EncodeEnumMembers([]string{"one", "ONE", "two"})
	require.NoError(t, err)
	typ := planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, EnumEncoding: encoding, EnumCollation: types.EnumCollationGeneralCI}
	for _, tc := range []struct {
		name       string
		secondSlot int32
		wantProbe  bool
	}{
		{name: "shared physical key", secondSlot: 0, wantProbe: true},
		{name: "independent physical keys", secondSlot: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			project := &planpb.Node{
				BindingTags: []int32{1},
				ProjectList: []*Expr{GetColExpr(typ, 0, 0), GetColExpr(typ, 0, tc.secondSlot)},
			}
			key, err := builder.appendScalarDistinctProbeKey(scalarDistinctProbeInput{project: project})
			require.NoError(t, err)
			if tc.wantProbe {
				require.NotNil(t, key.GetCol())
				require.Equal(t, int32(2), key.GetCol().ColPos)
				require.Len(t, project.ProjectList, 3)
			} else {
				require.Nil(t, key)
				require.Len(t, project.ProjectList, 2)
			}
		})
	}
}

func TestIdenticalUnionReuseRequiresRepeatableInputsAndRawEquality(t *testing.T) {
	for _, tc := range []struct {
		query       string
		wantUnion   bool
		enumMembers []string
	}{
		{"select v from enum_order_t union select v from enum_order_t", false, nil},
		{"select e from enum_order_t union select e from enum_order_t", false, nil},
		{"select rand() from enum_order_t union select rand() from enum_order_t", true, nil},
		{"select v from enum_order_t where id>1 union select v from enum_order_t where id>1", false, nil},
		{"select v+1 from enum_order_t union select v+1 from enum_order_t", false, nil},
		{"select v from enum_order_t where id>rand() union select v from enum_order_t where id>rand()", true, nil},
		{"select distinct v from enum_order_t union select distinct v from enum_order_t", false, nil},
		{"select distinct rand() from enum_order_t union select distinct rand() from enum_order_t", true, nil},
		{"select distinct e from enum_order_t union select distinct e from enum_order_t", false, nil},
		{"select distinct e from enum_order_t union select distinct e from enum_order_t", false, []string{"", "x"}},
		{"select distinct e from enum_order_t union select distinct e from enum_order_t", false, []string{"same", "same"}},
		{"select distinct e from enum_order_t union select distinct e from enum_order_t", true, []string{"a", "A"}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			mock.ctxt.tables["enum_order_t"].TableType = catalog.SystemOrdinaryRel
			if tc.enumMembers != nil {
				payload, encoding, err := types.EncodeEnumMembers(tc.enumMembers)
				require.NoError(t, err)
				typ := &mock.ctxt.tables["enum_order_t"].Cols[1].Typ
				typ.Enumvalues, typ.EnumEncoding, typ.EnumCollation = payload, encoding, types.EnumCollationGeneralCI
			}
			p, err := runOneStmt(mock, t, tc.query)
			require.NoError(t, err)
			found := false
			seen := make(map[int32]bool)
			var visit func(int32)
			visit = func(id int32) {
				if seen[id] {
					return
				}
				seen[id] = true
				node := p.GetQuery().Nodes[id]
				found = found || node.NodeType == planpb.Node_UNION
				for _, child := range node.Children {
					visit(child)
				}
			}
			for _, step := range p.GetQuery().Steps {
				visit(step)
			}
			require.Equal(t, tc.wantUnion, found)
		})
	}
}

func TestIdenticalCorrelatedUnionRetainsValidPlan(t *testing.T) {
	queries := []string{
		"select 2 from outer_t o where exists ((select 1 from inner_t i where o.a=i.a) union (select 1 from inner_t i where o.a=i.a))",
		"select o.a, o.a in (select max(i.a) from inner_t i where i.b=o.b group by i.b union select max(i.a) from inner_t i where i.b=o.b group by i.b) from outer_t o",
		"select o.a, (select count(*) from inner_t i where i.a=o.a union select count(*) from inner_t i where i.a=o.a) from outer_t o",
		"select o.a, (select count(i.e)+1 from inner_t i where i.a=o.a union select count(i.e)+1 from inner_t i where i.a=o.a) from outer_t o",
		"select o.a, (select count(distinct i.e) from inner_t i where i.a=o.a union select count(distinct i.e) from inner_t i where i.a=o.a) from outer_t o",
		"select o.a, (select max(i.b) from inner_t i where i.a=o.a union select max(i.b) from inner_t i where i.a=o.a) from outer_t o",
		"select o.a, (select sum(i.b) from inner_t i where i.a=o.a union select max(i.b) from inner_t i where i.a=o.a) from outer_t o",
	}
	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			for i, name := range []string{"outer_t", "inner_t"} {
				id := uint64(9100 + i)
				mock.ctxt.objects[name] = &planpb.ObjectRef{Obj: int64(id), ObjName: name}
				mock.ctxt.tables[name] = &planpb.TableDef{
					TblId: id, Name: name, TableType: catalog.SystemOrdinaryRel,
					Cols: []*planpb.ColDef{
						{Name: "a", Typ: planpb.Type{Id: int32(types.T_int64)}},
						{Name: "b", Typ: planpb.Type{Id: int32(types.T_int64)}},
						{Name: "e", Typ: planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}},
					},
				}
			}
			_, err := runOneStmt(mock, t, query)
			require.NoError(t, err)
		})
	}
}
