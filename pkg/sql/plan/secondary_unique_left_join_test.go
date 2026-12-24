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
	"slices"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestSecondaryUniqueLeftJoinElimination(t *testing.T) {
	for _, tc := range []struct {
		name, selectList, on, tail string
		prepare, keepJoin          bool
		explicitPK                 bool
		mutate                     func(*plan.TableDef)
		hint                       string
	}{
		{name: "composite reordered reversed", prepare: true},
		{name: "existing primary key", explicitPK: true},
		{name: "single secondary key", on: "r.a=l.a", mutate: func(d *plan.TableDef) {
			d.Indexes[1].Parts = []string{"a"}
		}},
		{name: "direct projection", selectList: "l.a, l.b"},
		{name: "group and left filter", selectList: "l.a, count(l.b), min(l.b), max(l.c)", tail: " where l.a=l.b group by l.a"},
		{name: "partial key", on: "r.a=l.a", keepJoin: true},
		{name: "duplicate key component", on: "r.a=l.a and r.b=l.b and r.b=l.c", keepJoin: true},
		{name: "nullable key", keepJoin: true, mutate: func(d *plan.TableDef) {
			d.Cols[1].Default.NullAbility = true
			d.Cols[1].Typ.NotNullable = false
		}},
		{name: "ordinary index", keepJoin: true, mutate: func(d *plan.TableDef) {
			d.Indexes[1].Unique = false
			d.Indexes[1].Parts = append(d.Indexes[1].Parts, catalog.CreateAlias(d.Pkey.PkeyColName))
		}},
		{name: "malformed key", keepJoin: true, mutate: func(d *plan.TableDef) {
			d.Indexes[1].Parts = []string{"a", "b", "a"}
		}},
		{name: "right projection", selectList: "l.a, r.b", keepJoin: true},
		{name: "right aggregate", selectList: "count(r.a)", keepJoin: true},
		{name: "right filter", tail: " where r.id>0", keepJoin: true},
		{name: "explicit conversion", on: "cast(r.a as signed)=l.a and r.b=l.b and r.c=l.c", keepJoin: true},
		{name: "implicit conversion", on: "r.a=l.payload and r.b=l.b and r.c=l.c", keepJoin: true},
		{name: "extra predicate", tail: " and r.id>0", keepJoin: true},
		{name: "volatile ON", tail: " and rand()>0.1", keepJoin: true},
		{name: "volatile output", selectList: "rand(), l.a", keepJoin: true},
		{name: "order by hidden reference", selectList: "l.a", tail: " order by r.id", keepJoin: true},
		{name: "limit", tail: " limit 10", keepJoin: true},
		{name: "removal hint", hint: "removeEffectLessLeftJoins=1", keepJoin: true},
		{name: "hash proof hint", hint: "determineHashOnPK=1", keepJoin: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			addCompositeUniqueInTableForTest(mock)
			left := mock.ctxt.tables["composite_unique_in_t"]
			right := DeepCopyTableDef(left, true)
			right.TblId, right.Version, right.Name = 25405, 17, "secondary_unique_right"
			if !tc.explicitPK {
				setSecondaryUniqueJoinHiddenPrimaryKey(right)
			}
			for _, pos := range []int{1, 2, 3} {
				right.Cols[pos].Default.NullAbility = false
				right.Cols[pos].Typ.NotNullable = true
			}
			if tc.mutate != nil {
				tc.mutate(right)
			}
			for i, index := range right.Indexes {
				index.IndexTableName = right.Name + "_" + index.IndexName
				addIndexHintIndexTableForTest(mock, index.IndexTableName, right.TblId+1+uint64(i))
				setSecondaryUniqueJoinIndexTypes(mock.ctxt.tables[index.IndexTableName], right, index)
			}
			mock.ctxt.objects[right.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: right.Name, Obj: int64(right.TblId)}
			mock.ctxt.tables[right.Name] = right
			mock.ctxt.id2name[right.TblId] = right.Name
			if tc.hint != "" {
				setPlanTestGlobalVariable(t, mock.CurrentContext().GetProcess().GetService(), "optimizer_hints", tc.hint)
			}

			selectList, on := tc.selectList, tc.on
			if selectList == "" {
				selectList = "count(*), sum(l.a)"
			}
			if on == "" {
				on = "r.c=l.c and l.a=r.a and r.b=l.b"
			}
			ctx := mock.CurrentContext()
			stmt, err := mysql.ParseOne(ctx.GetContext(), "select "+selectList+
				" from composite_unique_in_t l left join secondary_unique_right r on "+on+tc.tail, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, tc.prepare, nil)
			require.NoError(t, err)
			q := p.GetQuery()
			require.Equal(t, tc.keepJoin, reachablePlanHasNodeType(q, plan.Node_JOIN))
			if tc.keepJoin {
				return
			}
			uses := (&QueryBuilder{qry: q}).nodeUseCounts(q.Steps)
			for id := range uses {
				require.NotEqual(t, right.TblId, q.Nodes[id].GetTableDef().GetTblId())
			}
			require.True(t, slices.ContainsFunc(q.Nodes, func(n *plan.Node) bool {
				return n.NodeType == plan.Node_TABLE_SCAN && n.GetTableDef().GetTblId() == right.TblId &&
					n.GetObjRef().GetObjName() == right.Name &&
					n.ExtraOptions == validationPrivilegeCarrierExtraOptions && uses[n.NodeId] == 0
			}))
			if tc.prepare {
				schemas, _, err := ResetPreparePlan(mock.CurrentContext(), p)
				require.NoError(t, err)
				require.True(t, slices.ContainsFunc(schemas, func(obj *plan.ObjectRef) bool {
					return obj.Obj == int64(right.TblId) && obj.Server == int64(right.Version)
				}))
			}
		})
	}
}

// An ordinary table without a declared primary key still has a hidden key
// and secondary-index handles that refer to it.
func setSecondaryUniqueJoinHiddenPrimaryKey(table *plan.TableDef) {
	name := catalog.FakePrimaryKeyColName
	pos := len(table.Cols)
	table.Cols[0].Primary = false
	table.Cols[0].Pkidx = 0
	table.Cols = append(table.Cols, &plan.ColDef{
		ColId: uint64(pos), Name: name, OriginName: name, Hidden: true, Primary: true, NotNull: true,
		Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}, Default: &plan.Default{},
	})
	table.Name2ColIndex[name] = int32(pos)
	table.Pkey = &plan.PrimaryKeyDef{PkeyColName: name, Names: []string{name}, Cols: []uint64{uint64(pos)}}
	for _, index := range table.Indexes {
		if !index.Unique {
			index.Parts[len(index.Parts)-1] = catalog.CreateAlias(name)
		}
	}
}

func setSecondaryUniqueJoinIndexTypes(indexTable, base *plan.TableDef, index *plan.IndexDef) {
	pk := base.Cols[base.Name2ColIndex[base.Pkey.PkeyColName]]
	indexTable.Cols[1].Typ = indexTablePrimaryKeyPayloadType(pk.Typ)
	indexTable.Cols[0].Typ = makeHiddenColTyp()
	if index.Unique && len(index.Parts) == 1 {
		key := base.Cols[base.Name2ColIndex[index.Parts[0]]]
		indexTable.Cols[0].Typ = indexTableKeyTypeForSinglePartWithFormat(key, nil, index.KeyFormat)
	}
}

func TestSecondaryUniqueLeftJoinRejectsUnexpectedBoundState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(project, join, right *plan.Node)
	}{
		{name: "original binding"},
		{name: "hidden right value", mutate: func(project, join, right *plan.Node) {
			project.PhysicalEqualityKeyList = []*plan.Expr{GetColExpr(right.TableDef.Cols[1].Typ, right.BindingTags[0], 1)}
		}},
		{name: "duplicate tag producer", mutate: func(project, join, right *plan.Node) {
			project.BindingTags[0] = right.BindingTags[0]
		}},
		{name: "shared input", mutate: func(project, join, right *plan.Node) {
			join.Children[0] = right.NodeId
		}},
		{name: "wrong equality overload", mutate: func(project, join, right *plan.Node) {
			join.OnList[0].GetF().Func.Obj++
		}},
		{name: "right plugin catalog dependency", mutate: func(project, join, right *plan.Node) {
			right.TableDef.Indexes = append(right.TableDef.Indexes, &plan.IndexDef{
				IndexAlgo: catalog.MOIndexFullTextAlgo.ToString(), IndexTableName: "right_fulltext_index",
			})
		}},
		{name: "locking", mutate: func(project, join, right *plan.Node) {
			right.LockTargets = []*plan.LockTarget{{}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			addCompositeUniqueInTableForTest(mock)
			table := mock.ctxt.tables["composite_unique_in_t"]
			setSecondaryUniqueJoinHiddenPrimaryKey(table)
			for _, index := range table.Indexes {
				setSecondaryUniqueJoinIndexTypes(mock.ctxt.tables[index.IndexTableName], table, index)
			}
			for _, pos := range []int{1, 2, 3} {
				table.Cols[pos].Typ.NotNullable = true
				table.Cols[pos].Default.NullAbility = false
			}
			ctx := mock.CurrentContext()
			stmt, err := mysql.ParseOne(ctx.GetContext(),
				"select l.a from composite_unique_in_t l left join composite_unique_in_t r on r.a=l.a and r.b=l.b and r.c=l.c", 1)
			require.NoError(t, err)
			defer stmt.Free()
			builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
			builder.zeroScalarPolicy = zeroScalarExecutable
			root, err := builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
			require.NoError(t, err)
			builder.qry.Steps = []int32{root}
			project := builder.qry.Nodes[root]
			join := builder.qry.Nodes[project.Children[0]]
			require.Equal(t, plan.Node_JOIN, join.NodeType)
			right := builder.qry.Nodes[join.Children[1]]
			if tc.mutate == nil {
				builder.eliminateSecondaryUniqueLeftJoin(root)
				require.Len(t, builder.validationPrivilegeCarriers, 1)
				return
			}
			tc.mutate(project, join, right)
			before := proto.Clone(builder.qry).(*plan.Query)
			builder.eliminateSecondaryUniqueLeftJoin(root)
			require.True(t, proto.Equal(before, builder.qry), "rejected rewrite modified the query")
			require.Empty(t, builder.validationPrivilegeCarriers)
		})
	}
}
