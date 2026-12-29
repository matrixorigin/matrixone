// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPublishedViewOutputCanonicalColumnName(t *testing.T) {
	compCtx := NewMockOptimizer(false).CurrentContext()
	builder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, true)
	viewCtx := NewBindContext(builder, nil)
	stmt, err := mysql.ParseOne(builder.GetContext(), "select n_nationkey as `İ` from nation where n_regionkey = 1", 1)
	require.NoError(t, err)
	defer stmt.Free()
	definition, err := builder.bindSelect(stmt.(*tree.Select), viewCtx, false)
	require.NoError(t, err)
	require.Equal(t, []string{"İ"}, viewCtx.headings)

	columns := []*ColDef{{Name: "other", Typ: viewCtx.projects[0].Typ}}
	_, err = builder.finishPublishedViewOutput(definition, viewCtx, columns)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList), "%v", err)
	require.Empty(t, builder.qry.Steps)

	// CREATE VIEW persists U+0130 as i, but the binding keeps the alias.
	columns[0].Name = "i"
	outside, err := builder.finishPublishedViewOutput(definition, viewCtx, columns)
	require.NoError(t, err)
	require.Len(t, builder.qry.Steps, 1)
	require.Equal(t, viewCtx.headings, builder.ctxByNode[outside].headings)
}

func TestPublishedViewOutputBoundary(t *testing.T) {
	for _, caller := range []string{"second column", "count rows"} {
		t.Run(caller, func(t *testing.T) {
			compCtx := NewMockOptimizer(false).CurrentContext()
			builder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, true)
			viewCtx := NewBindContext(builder, nil)
			viewCtx.cteName = "v"
			stmt, err := mysql.ParseOne(builder.GetContext(), "select n_nationkey as k, n_name as name from nation where n_regionkey = 1", 1)
			require.NoError(t, err)
			defer stmt.Free()
			definition, err := builder.bindSelect(stmt.(*tree.Select), viewCtx, false)
			require.NoError(t, err)
			visible := []*ColDef{{Name: "k", Typ: viewCtx.projects[0].Typ}, {Name: "name", Typ: viewCtx.projects[1].Typ}}
			if caller == "second column" {
				_, err = builder.finishPublishedViewOutput(definition, viewCtx, visible[:1])
				require.Error(t, err)
				_, err = builder.finishPublishedViewOutput(definition, viewCtx, []*ColDef{visible[1], visible[0]})
				require.Error(t, err)
				require.Empty(t, builder.qry.Steps, "an invalid layout cannot publish a producer")
			}
			outside, err := builder.finishPublishedViewOutput(definition, viewCtx, visible)
			require.NoError(t, err)
			callerCtx := NewBindContext(builder, nil)
			require.NoError(t, builder.addBinding(outside, tree.AliasClause{}, callerCtx))
			require.Equal(t, []string{"k", "name"}, callerCtx.bindingByTable["v"].cols)

			consumer := builder.qry.Nodes[outside].Children[0]
			outTag := builder.qry.Nodes[outside].BindingTags[0]
			name := publishedViewSlot(outTag, 1, visible[1].Typ)
			var result int32
			if caller == "second column" {
				cond, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{DeepCopyExpr(name)})
				require.NoError(t, bindErr)
				filter := builder.appendNode(&Node{NodeType: planpb.Node_FILTER, Children: []int32{outside}, FilterList: []*Expr{cond}}, callerCtx)
				result = builder.appendNode(&Node{NodeType: planpb.Node_PROJECT, Children: []int32{filter}, ProjectList: []*Expr{name}, BindingTags: []int32{builder.genNewBindTag()}}, callerCtx)
			} else {
				count, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), "starcount", []*Expr{makePlan2Int64ConstExprWithType(1)})
				require.NoError(t, bindErr)
				tag := builder.genNewBindTag()
				result = builder.appendNode(&Node{NodeType: planpb.Node_AGG, Children: []int32{outside}, AggList: []*Expr{count}, BindingTags: []int32{builder.genNewBindTag(), tag}, ProjectList: []*Expr{publishedViewSlot(tag, 0, count.Typ)}}, callerCtx)
			}
			builder.qry.Steps = append(builder.qry.Steps, result)
			query, err := builder.createQuery()
			require.NoError(t, err)
			require.Len(t, query.Steps, 2)
			source := query.Nodes[query.Steps[0]]
			require.Equal(t, planpb.Node_SINK, source.NodeType)
			require.Equal(t, []int32{0}, query.Nodes[consumer].SourceStep)
			require.Empty(t, query.Nodes[consumer].Children)
			require.Len(t, source.Children, 1)
			require.Len(t, query.Nodes[source.Children[0]].ProjectList, 2)
			if caller == "second column" {
				require.Len(t, query.Nodes[consumer].ProjectList, 1)
				require.Equal(t, int32(1), query.Nodes[consumer].ProjectList[0].GetCol().ColPos)
			} else {
				require.NotEmpty(t, query.Nodes[consumer].ProjectList, "the consumer must still count input rows")
			}
			require.Equal(t, 1, countReachableNodeType(query, planpb.Node_TABLE_SCAN))
			for id := range cteReachablePlanNodes(query) {
				node := query.Nodes[id]
				if node.NodeType == planpb.Node_TABLE_SCAN {
					require.Len(t, node.FilterList, 1, "outer name predicate must not reach the source scan")
					require.Equal(t, "=", node.FilterList[0].GetF().GetFunc().GetObjName())
					require.Empty(t, node.RuntimeFilterProbeList)
				}
			}
		})
	}
}

// The released parser discarded COLLATE but saved the original view SQL and
// the raw member domain. Rebind that metadata through the private source path.
func TestR43PublishedViewCollation(t *testing.T) {
	for _, member := range []struct {
		name string
		id   types.T
	}{{"enum", types.T_enum}, {"set", types.T_uint64}, {"varchar", types.T_varchar}} {
		for _, tc := range []struct {
			name, equality, order string
		}{
			{"utf8mb4_bin", "_collation_utf8_bin_key", "cast"},
			{"utf8mb4_general_ci", "_enum_general_ci_key", "cast"},
			{"utf8mb4_unicode_ci", "_unicode_ci_key", "_unicode_ci_order_key"},
			{"utf8mb4_0900_ai_ci", "_uca0900_ai_ci_key", "_uca0900_ai_ci_key"},
			{"utf8mb4_0900_as_cs", "_uca0900_ai_ci_key", "_uca0900_ai_ci_key"},
		} {
			for _, metadata := range []string{"legacy", "fresh"} {
				if member.id == types.T_varchar && metadata == "legacy" {
					continue
				}
				t.Run(member.name+"/"+tc.name+"/"+metadata, func(t *testing.T) {
					f := newPublishedViewBindingFixture(t)
					domain := Type{Id: int32(member.id), Enumvalues: "z,a", EnumCollation: types.EnumCollationUTF8Bin}
					if member.id == types.T_varchar {
						domain = Type{Id: int32(types.T_varchar), Width: 32, EnumEncoding: types.EnumCollationUTF8Bin}
					}
					f.defs["base"].Cols[0].Typ = domain
					body := "select k collate " + tc.name + " as x from base"
					f.view("v", 41, "src", "create view src.v as "+body, "x")
					if metadata == "legacy" {
						f.defs["v"].Cols[0].Typ = domain
					} else {
						f.localBase = f.defs["base"]
						stmt, err := mysql.ParseOne(f.GetContext(), body, 1)
						require.NoError(t, err)
						defer stmt.Free()
						def, err := genViewTableDef(f, stmt.(*tree.Select), nil)
						require.NoError(t, err)
						require.Len(t, def.Cols, 1)
						require.Equal(t, int32(types.T_varchar), def.Cols[0].Typ.Id)
						require.False(t, hasPlannerOnlyCollationType(&def.Cols[0].Typ))
						f.defs["v"].Cols = def.Cols
					}
					bound, err := f.build("select x, rank() over (partition by x order by x) from sub.v", true)
					require.NoError(t, err)
					require.Equal(t, []string{"v->base"}, f.private)
					require.Len(t, bound.Requirements, 2)
					require.Len(t, bound.Requirements[0].Output, 1)
					require.Equal(t, int32(types.T_varchar), bound.Requirements[0].Output[0].Id)
					_, err = ValidatePublishedViewStreams(f.GetContext(), bound.Plan.GetQuery(), bound.Requirements)
					require.NoError(t, err)
					assertNoPlannerOnlyCollationInPlan(t, bound.Plan)
					var window *planpb.Node
					for _, node := range bound.Plan.GetQuery().Nodes {
						if node.NodeType == planpb.Node_WINDOW {
							window = node
						}
					}
					require.NotNil(t, window)
					spec := window.WinSpecList[0].GetW()
					require.Len(t, spec.PartitionBy, 1)
					require.Len(t, spec.OrderBy, 1)
					require.Equal(t, tc.equality, spec.PartitionBy[0].GetF().GetFunc().GetObjName())
					require.Equal(t, tc.order, spec.OrderBy[0].Expr.GetF().GetFunc().GetObjName())
					if tc.name == "utf8mb4_0900_as_cs" {
						require.True(t, spec.PartitionBy[0].GetF().Args[1].GetLit().GetBval())
					}
				})
			}
		}
	}
}

func TestR43PublishedViewRejectsChangedMemberDomain(t *testing.T) {
	for _, id := range []types.T{types.T_enum, types.T_uint64} {
		for _, changed := range []string{"members", "collation", "varchar"} {
			t.Run(id.String()+"/"+changed, func(t *testing.T) {
				f := newPublishedViewBindingFixture(t)
				f.view("v", 41, "src", "create view src.v as select k collate utf8mb4_bin as x from base", "x")
				original := Type{Id: int32(id), Enumvalues: "a,b", EnumCollation: types.EnumCollationUTF8Bin}
				altered := original
				switch changed {
				case "members":
					altered.Enumvalues = "a,c"
				case "collation":
					altered.EnumCollation = types.EnumCollationGeneralCI
				case "varchar":
					altered = Type{Id: int32(types.T_varchar), Width: 32, EnumEncoding: types.EnumCollationUTF8Bin}
				}
				f.defs["v"].Cols[0].Typ = original
				f.defs["base"].Cols[0].Typ = altered
				bound, err := f.build("select x from sub.v", true)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList), "%v", err)
				require.Nil(t, bound)
			})
		}
	}
}

// Legacy metadata belongs to the display value's original member column,
// even when the explicit text collation is separated by query boundaries.
func TestR44PublishedViewProjectionCollation(t *testing.T) {
	for _, id := range []types.T{types.T_enum, types.T_uint64} {
		for _, collation := range []string{"utf8mb4_bin", "utf8mb4_unicode_ci"} {
			inner := "select k collate " + collation + " as x from base"
			for _, tc := range []struct{ name, body string }{
				{"direct", inner},
				{"derived", "select d.x from (" + inner + ") d"},
				{"nested_derived", "select q.y as x from (select d.x as y from (" + inner + ") d) q"},
				{"cte", "with c as (" + inner + ") select x from c"},
				{"chained_cte", "with c as (" + inner + "), d as (select x as y from c) select y as x from d"},
				{"join_filter", "select d.x from (" + inner + ") d join (select 1 as n) j on j.n = 1 where d.x is not null"},
				{"parenthesized", "select (d.x) as x from (" + inner + ") d"},
				{"nested_view", "select x from inner_v"},
			} {
				t.Run(id.String()+"/"+collation+"/"+tc.name, func(t *testing.T) {
					f := newPublishedViewBindingFixture(t)
					domain := Type{Id: int32(id), Enumvalues: "z,a", EnumCollation: types.EnumCollationUTF8Bin}
					f.defs["base"].Cols[0].Typ = domain
					f.view("inner_v", 42, "src", "create view src.inner_v as "+inner, "x")
					f.defs["inner_v"].Cols[0].Typ = domain
					f.view("v", 41, "src", "create view src.v as "+tc.body, "x")
					f.defs["v"].Cols[0].Typ = domain
					bound, err := f.build("select x, rank() over (partition by x order by x) from sub.v", true)
					require.NoError(t, err)
					require.Equal(t, int32(types.T_varchar), bound.Requirements[0].Output[0].Id)
					_, err = ValidatePublishedViewStreams(f.GetContext(), bound.Plan.GetQuery(), bound.Requirements)
					require.NoError(t, err)
					assertNoPlannerOnlyCollationInPlan(t, bound.Plan)
					var window *planpb.Node
					for _, node := range bound.Plan.GetQuery().Nodes {
						if node.NodeType == planpb.Node_WINDOW {
							window = node
						}
					}
					require.NotNil(t, window)
					spec := window.WinSpecList[0].GetW()
					if collation == "utf8mb4_bin" {
						require.Equal(t, "_collation_utf8_bin_key", spec.PartitionBy[0].GetF().GetFunc().GetObjName())
						require.Equal(t, "cast", spec.OrderBy[0].Expr.GetF().GetFunc().GetObjName())
					} else {
						require.Equal(t, "_unicode_ci_key", spec.PartitionBy[0].GetF().GetFunc().GetObjName())
						require.Equal(t, "_unicode_ci_order_key", spec.OrderBy[0].Expr.GetF().GetFunc().GetObjName())
					}
				})
			}
		}
	}
}

func TestR44PublishedViewCollateAdmission(t *testing.T) {
	for _, tc := range []struct{ clause, key string }{
		{"utf8_unicode_ci", "_unicode_ci_key"},
		{"utf8mb3_general_ci", "_enum_general_ci_key"},
		{"utf8mb3_bin", "_collation_utf8_bin_key"},
		{"utf8mb3_unicode_ci", "_unicode_ci_key"},
		{"binary", ""},
		{"utf8mb4_bin collate utf8mb4_general_ci", "_enum_general_ci_key"},
	} {
		for _, metadata := range []string{"legacy", "fresh"} {
			t.Run(tc.clause+"/"+metadata, func(t *testing.T) {
				f := newPublishedViewBindingFixture(t)
				f.defs["base"].Cols[0].Typ = Type{Id: int32(types.T_enum), Enumvalues: "z,a", EnumCollation: types.EnumCollationUTF8Bin}
				body := "select k collate " + tc.clause + " as x from base"
				f.view("v", 41, "src", "create view src.v as "+body, "x")
				if metadata == "legacy" {
					f.defs["v"].Cols[0].Typ = f.defs["base"].Cols[0].Typ
				} else {
					f.localBase = f.defs["base"]
					stmt, err := mysql.ParseOne(f.GetContext(), body, 1)
					require.NoError(t, err)
					defer stmt.Free()
					def, err := genViewTableDef(f, stmt.(*tree.Select), nil)
					require.NoError(t, err)
					require.Len(t, def.Cols, 1)
					require.Equal(t, int32(types.T_varchar), def.Cols[0].Typ.Id)
					f.defs["v"].Cols = def.Cols
				}
				bound, err := f.build("select x, rank() over (partition by x order by x) from sub.v", true)
				require.NoError(t, err)
				_, err = ValidatePublishedViewStreams(f.GetContext(), bound.Plan.GetQuery(), bound.Requirements)
				require.NoError(t, err)
				for _, node := range bound.Plan.GetQuery().Nodes {
					if node.NodeType == planpb.Node_WINDOW && tc.key != "" {
						require.Equal(t, tc.key, node.WinSpecList[0].GetW().PartitionBy[0].GetF().GetFunc().GetObjName())
					}
				}
			})
		}
	}
	for _, body := range []string{
		"select concat(k, '') collate utf8mb3_bin from base",
		"select cast(k as char) collate utf8mb3_bin from base",
		"select (select k from base limit 1) collate utf8mb3_bin",
		"select k collate utf8mb4_bin from base order by k",
		"select k collate utf8mb4_bin from base limit 1",
		"select k collate utf8mb4_bin from base group by k",
		"select distinct k collate utf8mb4_bin from base",
	} {
		t.Run(body, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), body, 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.False(t, (publishedViewAdmission{}).selectAllowed(stmt.(*tree.Select)))
		})
	}
}

func TestR44PublishedViewProjectionRejectsDrift(t *testing.T) {
	for _, id := range []types.T{types.T_enum, types.T_uint64} {
		for _, tc := range []string{"members", "collation", "varchar", "concat", "cast", "literal"} {
			t.Run(id.String()+"/"+tc, func(t *testing.T) {
				f := newPublishedViewBindingFixture(t)
				original := Type{Id: int32(id), Enumvalues: "a,b", EnumCollation: types.EnumCollationUTF8Bin}
				altered := original
				expr := "k"
				switch tc {
				case "members":
					altered.Enumvalues = "a,c"
				case "collation":
					altered.EnumCollation = types.EnumCollationGeneralCI
				case "varchar":
					altered = Type{Id: int32(types.T_varchar), Width: 32, EnumEncoding: types.EnumCollationUTF8Bin}
				case "concat":
					expr = "concat(k, '')"
				case "cast":
					expr = "cast(k as char)"
				case "literal":
					expr = "'a'"
				}
				f.defs["base"].Cols[0].Typ = altered
				f.localBase = f.defs["base"]
				// Exercise the strict output validator itself even for expressions
				// rejected earlier by published-view AST admission.
				builder := NewQueryBuilder(planpb.Query_SELECT, f, false, true)
				ctx := NewBindContext(builder, nil)
				stmt, err := mysql.ParseOne(f.GetContext(), "select d.x from (select "+expr+" collate utf8mb4_bin as x from base) d", 1)
				require.NoError(t, err)
				defer stmt.Free()
				root, err := builder.bindSelect(stmt.(*tree.Select), ctx, false)
				require.NoError(t, err)
				_, err = builder.finishPublishedViewOutput(root, ctx, []*ColDef{{Name: "x", Typ: original}})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList), "%v", err)
				require.Empty(t, builder.qry.Steps)
			})
		}
	}
}

func TestR44PublishedViewProjectionClearedCoercibility(t *testing.T) {
	for _, tc := range []string{"cleared", "cycle", "without_explicit"} {
		t.Run(tc, func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			domain := Type{Id: int32(types.T_enum), Enumvalues: "z,a", EnumCollation: types.EnumCollationUTF8Bin}
			f.defs["base"].Cols[0].Typ = domain
			f.localBase = f.defs["base"]
			builder := NewQueryBuilder(planpb.Query_SELECT, f, false, true)
			ctx := NewBindContext(builder, nil)
			stmt, err := mysql.ParseOne(f.GetContext(), "select d.x from (select k collate utf8mb4_bin as x from base) d", 1)
			require.NoError(t, err)
			defer stmt.Free()
			root, err := builder.bindSelect(stmt.(*tree.Select), ctx, false)
			require.NoError(t, err)
			outer := *ctx.projects[0]
			outer.Typ.CollationCoercibilitySet = false
			ctx.projects[0] = &outer
			col := outer.GetCol()
			require.NotNil(t, col)
			node := builder.qry.Nodes[builder.tag2NodeID[col.RelPos]]
			require.Equal(t, planpb.Node_PROJECT, node.NodeType)
			require.True(t, hasExplicitCollation(node.ProjectList[col.ColPos]))
			switch tc {
			case "cycle":
				node.ProjectList[col.ColPos] = &outer
			case "without_explicit":
				inner := *node.ProjectList[col.ColPos]
				inner.Typ.CollationCoercibilitySet = false
				node.ProjectList[col.ColPos] = &inner
			}
			outside, err := builder.finishPublishedViewOutput(root, ctx, []*ColDef{{Name: "x", Typ: domain}})
			if tc != "cleared" {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList), "%v", err)
				require.Empty(t, builder.qry.Steps)
				return
			}
			require.NoError(t, err)
			require.Nil(t, builder.ctxByNode[outside].mysqlSpecialOrderTypeForProject(0))
			require.True(t, hasExplicitCollation(node.ProjectList[col.ColPos]), "validation must not mutate the producer")
		})
	}
}

// Exercise the validator's bind-time graph boundary directly. The normal
// admission rules reject grouping, sorting and DISTINCT in private view SQL;
// their row-preserving nodes can still be traced without accepting malformed
// stream links or a different logical value.
func TestR44PublishedViewProjectionGraph(t *testing.T) {
	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{"group_key", true}, {"passthrough", true}, {"sink", true},
		{"aggregate_value", false}, {"missing_tag", false}, {"invalid_node", false},
		{"missing_project", false}, {"incompatible_width", false}, {"non_text", false},
		{"scan_without_source", false}, {"scan_invalid_step", false}, {"scan_non_sink_step", false},
		{"sink_missing_slot", false}, {"sink_non_column", false}, {"passthrough_non_column", false},
		{"passthrough_without_child", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			domain := Type{Id: int32(types.T_enum), Enumvalues: "z,a", EnumCollation: types.EnumCollationUTF8Bin}
			f.defs["base"].Cols[0].Typ = domain
			f.localBase = f.defs["base"]
			builder := NewQueryBuilder(planpb.Query_SELECT, f, false, true)
			ctx := NewBindContext(builder, nil)
			stmt, err := mysql.ParseOne(f.GetContext(), "select d.x from (select k collate utf8mb4_bin as x from base) d", 1)
			require.NoError(t, err)
			defer stmt.Free()
			root, err := builder.bindSelect(stmt.(*tree.Select), ctx, false)
			require.NoError(t, err)
			outer := *ctx.projects[0]
			outer.Typ.CollationCoercibilitySet = false
			ctx.projects[0] = &outer
			col := outer.GetCol()
			require.NotNil(t, col)
			id := builder.tag2NodeID[col.RelPos]
			node := builder.qry.Nodes[id]
			original := *node
			appendGraphNode := func(n *Node) int32 {
				n.NodeId = int32(len(builder.qry.Nodes))
				builder.qry.Nodes = append(builder.qry.Nodes, n)
				builder.ctxByNode = append(builder.ctxByNode, builder.ctxByNode[id])
				return n.NodeId
			}
			slot := publishedViewSlot(col.RelPos, col.ColPos, outer.Typ)
			switch tc.name {
			case "group_key", "aggregate_value":
				node.NodeType = planpb.Node_AGG
				node.GroupBy = original.ProjectList
				if tc.name == "aggregate_value" {
					node.BindingTags = []int32{builder.genNewBindTag(), col.RelPos}
				}
			case "passthrough":
				child := appendGraphNode(&original)
				for _, typ := range []planpb.Node_NodeType{planpb.Node_DISTINCT, planpb.Node_SORT} {
					child = appendGraphNode(&Node{NodeType: typ, Children: []int32{child}, Stats: original.Stats})
				}
				node.NodeType, node.Children, node.ProjectList = planpb.Node_FILTER, []int32{child}, nil
			case "sink":
				child := appendGraphNode(&original)
				node.NodeType, node.Children, node.ProjectList = planpb.Node_SINK, []int32{child}, []*Expr{slot}
			case "missing_tag":
				delete(builder.tag2NodeID, col.RelPos)
			case "invalid_node":
				builder.tag2NodeID[col.RelPos] = -1
			case "missing_project":
				node.ProjectList = nil
			case "incompatible_width":
				inner := *node.ProjectList[col.ColPos]
				inner.Typ.Width++
				node.ProjectList[col.ColPos] = &inner
			case "non_text":
				outer.Typ.Id = int32(types.T_int64)
			case "scan_without_source", "scan_invalid_step", "scan_non_sink_step":
				node.NodeType, node.ProjectList = planpb.Node_SINK_SCAN, []*Expr{slot}
				if tc.name != "scan_without_source" {
					node.SourceStep = []int32{0}
				}
				if tc.name == "scan_non_sink_step" {
					builder.qry.Steps = []int32{appendGraphNode(&original)}
				}
			case "sink_missing_slot":
				node.NodeType, node.ProjectList = planpb.Node_SINK, nil
			case "sink_non_column":
				node.NodeType = planpb.Node_SINK
			case "passthrough_non_column":
				node.NodeType = planpb.Node_FILTER
			case "passthrough_without_child":
				node.NodeType, node.Children, node.ProjectList = planpb.Node_FILTER, nil, nil
			}
			steps := len(builder.qry.Steps)
			outside, err := builder.finishPublishedViewOutput(root, ctx, []*ColDef{{Name: "x", Typ: domain}})
			if tc.valid {
				require.NoError(t, err)
				require.Nil(t, builder.ctxByNode[outside].mysqlSpecialOrderTypeForProject(0))
				return
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList), "%v", err)
			require.Len(t, builder.qry.Steps, steps)
		})
	}
}
