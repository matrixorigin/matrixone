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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// Discover incoming cascades before binding any writer. A later sibling
// can contribute victims to a table reached by an earlier branch.
func (builder *QueryBuilder) bindCascadeSources(ctx *BindContext, root *dmlPlanCtx) error {
	var finished []*deleteActionTarget
	var visit func(*ObjectRef, *TableDef, bool) error
	visit = func(ref *ObjectRef, parent *TableDef, explicit bool) error {
		seen := make(map[uint64]bool)
		for _, id := range parent.RefChildTbls {
			if seen[id] {
				continue
			}
			seen[id] = true
			obj, child := ref, parent
			if t := root.deleteActions[id]; t != nil {
				obj, child = t.ref, t.table
			} else if id != 0 {
				var err error
				obj, child, err = builder.compCtx.ResolveById(id, nil)
				if err != nil {
					return err
				}
				if child == nil {
					return moerr.NewInternalErrorf(builder.GetContext(), "missing cascade table %d", id)
				}
			}
			for _, fk := range child.Fkeys {
				self := fk.ForeignTbl == 0 && child.TblId == parent.TblId
				if fk.ForeignTbl != parent.TblId && !self {
					continue
				}
				m := deleteActionMatch{parent: parent, fk: fk, root: explicit}
				switch fk.OnDelete {
				case plan.ForeignKeyDef_SET_NULL:
					m.columns = fk.Cols
				case plan.ForeignKeyDef_CASCADE:
					switch {
					case self && builder.qry.StmtType == plan.Query_DELETE:
						// A filtered self-delete retains its immediate restriction.
						if explicit && root.isDeleteWithoutFilters && !builder.roleRuleRowLocalWrite && !util.TableIsClusterTable(parent.GetTableType()) {
							continue
						}
					case child.TblId == root.tableDef.TblId && !explicit:
						// The root self-cascade is already bound from the explicit source.
						if self {
							continue
						}
						m.checkCoverage = true
					case explicit && self && slices.ContainsFunc(child.Fkeys, func(other *plan.ForeignKeyDef) bool {
						return other != fk && other.ForeignTbl == 0 && other.OnDelete == plan.ForeignKeyDef_CASCADE
					}):
						m.checkCoverage = true
					default:
						t, err := builder.deleteTarget(root.deleteActions, obj, child)
						if err != nil {
							return err
						}
						t.cascades = append(t.cascades, m)
						if len(t.cascades) == 1 {
							if err := visit(obj, child, false); err != nil {
								return err
							}
							finished = append(finished, t)
						}
						continue
					}
				}
				if err := builder.collectDeleteAction(ctx, root.deleteActions, obj, child, m); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := visit(root.objRef, root.tableDef, true); err != nil {
		return err
	}
	// Traverse the transposed graph in reverse finishing order (Kosaraju).
	// Each group is ready only after all of its external sources were bound.
	for _, first := range slices.Backward(finished) {
		if first.component != nil {
			continue
		}
		first.component = first
		group := []*deleteActionTarget{first}
		for i := 0; i < len(group); i++ {
			for _, m := range group[i].cascades {
				if m.root {
					continue
				}
				parent := root.deleteActions[m.parent.TblId]
				if parent.component == nil {
					parent.component = first
					group = append(group, parent)
				}
			}
		}
		if err := builder.bindCascadeGroup(ctx, root, group); err != nil {
			return err
		}
	}
	return nil
}

func (builder *QueryBuilder) bindCascadeGroup(ctx *BindContext, root *dmlPlanCtx, group []*deleteActionTarget) error {
	builder.qry.HasForeignKeyAction = true
	cyclic := len(group) > 1 || slices.ContainsFunc(group[0].cascades, func(m deleteActionMatch) bool {
		return !m.root && m.parent.TblId == group[0].table.TblId
	})
	for i, t := range group {
		t.label = int32(i)
	}
	var inputs, edges []int32
	for _, t := range group {
		for _, m := range t.cascades {
			if parent := root.deleteActions[m.parent.TblId]; !m.root && parent.component == t.component {
				// Reserve labels [0, len(group)) for tables. Each FK adds at
				// least one edge, so a grouped key always gets a fresh label.
				keyLabel := int32(len(group) + len(edges))
				var err error
				edges, err = builder.appendCascadeEdges(ctx, edges, parent, t, m.fk, keyLabel)
				if err != nil {
					return err
				}
				continue
			}
			child, tag := builder.scanDeleteChild(ctx, t)
			matched, _, err := builder.appendDeleteMatch(ctx, child, t.table, tag, root.sourceStep, m, true)
			if err != nil {
				return err
			}
			cols := foreignKeyRowProject(t.table, tag)
			if t.table.TblId == root.tableDef.TblId {
				source, err := appendSelfReferCascadeSource(builder, ctx, matched, cols, t.ref, t.table, m.fk, root.sourceStep, int32(root.rowIdPos))
				if err != nil {
					return err
				}
				return builder.bindCascadeWriter(ctx, root, t, source, 0)
			}
			if cyclic {
				cols = []*Expr{makePlan2Int32ConstExprWithType(t.label), cols[t.rowID]}
			}
			inputs = append(inputs, builder.cascadeProject(ctx, matched, cols))
		}
	}
	if len(inputs) == 0 {
		return moerr.NewInternalError(builder.GetContext(), "cascade component has no source")
	}
	if len(edges) == 0 {
		id, tag := builder.cascadeUnion(ctx, inputs, plan.Node_UNION)
		return builder.bindCascadeWriter(ctx, root, group[0], appendSinkNodeWithTag(builder, ctx, id, tag), tag)
	}
	step, err := builder.cascadeClosure(ctx, inputs, edges)
	if err != nil {
		return err
	}
	for _, t := range group {
		rows, rt := builder.scanDeleteChild(ctx, t)
		vt := builder.genNewBindTag()
		victims := builder.appendDeleteRowScan(ctx, step, vt)
		keys := getProjectionByLastNodeWithTag(builder, victims, vt)
		isTable, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{keys[0], makePlan2Int32ConstExprWithType(t.label)})
		if err != nil {
			return err
		}
		victims = builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{victims}, FilterList: []*Expr{isTable}}, ctx)
		cols := foreignKeyRowProject(t.table, rt)
		eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{DeepCopyExpr(cols[t.rowID]), keys[1]})
		if err != nil {
			return err
		}
		join := builder.appendNode(&Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, Children: []int32{rows, victims}, OnList: []*Expr{eq}}, ctx)
		proj := builder.cascadeProject(ctx, join, cols)
		tag := builder.qry.Nodes[proj].BindingTags[0]
		if err := builder.bindCascadeWriter(ctx, root, t, appendSinkNodeWithTag(builder, ctx, proj, tag), tag); err != nil {
			return err
		}
	}
	return nil
}

func (builder *QueryBuilder) bindCascadeWriter(ctx *BindContext, root *dmlPlanCtx, t *deleteActionTarget, sink, tag int32) error {
	builder.keepSinkColumns(sink)
	d := getDmlPlanCtx()
	defer putDmlPlanCtx(d)
	d.tableDef, d.objRef, d.rowIdPos = t.table, t.ref, t.rowID
	d.sourceStep, d.sourceTag = builder.appendStep(sink), tag
	d.isFkRecursionCall, d.deleteActions = true, root.deleteActions
	if err := buildDeletePlans(builder.compCtx, builder, ctx, d); err != nil {
		return err
	}
	builder.deleteStreams[t.table.TblId] = deleteStream{step: d.sourceStep}
	return nil
}

func (builder *QueryBuilder) cascadeProject(ctx *BindContext, input int32, cols []*Expr) int32 {
	return builder.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{input}, ProjectList: cols, BindingTags: []int32{builder.genNewBindTag()}}, ctx)
}

func (builder *QueryBuilder) cascadeUnion(ctx *BindContext, arms []int32, op plan.Node_NodeType) (int32, int32) {
	id := arms[0]
	tag := builder.qry.Nodes[id].BindingTags[0]
	for _, other := range arms[1:] {
		cols := getProjectionByLastNodeWithTag(builder, id, tag)
		tag = builder.genNewBindTag()
		id = builder.appendNode(&Node{NodeType: op, Children: []int32{id, other}, ProjectList: cols, BindingTags: []int32{tag}}, ctx)
	}
	return id, tag
}

// A table row or a distinct referenced key in one cyclic component.
// The label isolates keys from physical rows even when their Rowids coincide.
type cascadeEndpoint struct {
	node, label int32
	row         *Expr
	key         []*Expr
}

func (builder *QueryBuilder) cascadeEndpoint(ctx *BindContext, t *deleteActionTarget, ids []uint64) (cascadeEndpoint, error) {
	scan, tag := builder.scanDeleteChild(ctx, t)
	key, err := builder.deleteKeyColumns(t.table, tag, ids)
	if err != nil {
		return cascadeEndpoint{}, err
	}
	return cascadeEndpoint{node: scan, label: t.label, key: key, row: GetColExpr(t.table.Cols[t.rowID].Typ, tag, int32(t.rowID))}, nil
}

func (builder *QueryBuilder) cascadeEdge(ctx *BindContext, from, to cascadeEndpoint) (int32, error) {
	conds, err := builder.matchDeleteKeys(from.key, to.key)
	if err != nil {
		return 0, err
	}
	join := builder.appendNode(&Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER,
		Children: []int32{from.node, to.node}, OnList: conds,
	}, ctx)
	return builder.cascadeProject(ctx, join, []*Expr{
		makePlan2Int32ConstExprWithType(from.label), from.row,
		makePlan2Int32ConstExprWithType(to.label), to.row,
	}), nil
}

// For a non-unique prefix, P parents and C children with the same key
// need P+C edges. A direct join would materialize P*C before recursion,
// even for an empty frontier. Both ends read the same grouped relation.
// The representative Rowid identifies a key only within this FK.
func (builder *QueryBuilder) cascadeKeyGroup(ctx *BindContext, parent *deleteActionTarget, ids []uint64, label int32) (func() cascadeEndpoint, error) {
	src, err := builder.cascadeEndpoint(ctx, parent, ids)
	if err != nil {
		return nil, err
	}
	rep, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "any_value", []*Expr{src.row})
	if err != nil {
		return nil, err
	}
	groupTag, aggTag := builder.genNewBindTag(), builder.genNewBindTag()
	group := builder.appendNode(&Node{
		NodeType: plan.Node_AGG, Children: []int32{src.node}, BindingTags: []int32{groupTag, aggTag},
		GroupBy: src.key, AggList: []*Expr{rep}, SpillMem: builder.aggSpillMem,
	}, ctx)
	cols := make([]*Expr, len(ids)+1)
	for i, k := range src.key {
		cols[i] = GetColExpr(k.Typ, groupTag, int32(i))
	}
	cols[len(ids)] = GetColExpr(rep.Typ, aggTag, 0)
	project := builder.cascadeProject(ctx, group, cols)
	sink := appendSinkNodeWithTag(builder, ctx, project, builder.qry.Nodes[project].BindingTags[0])
	builder.keepSinkColumns(sink)
	step := builder.appendStep(sink)
	return func() cascadeEndpoint {
		tag := builder.genNewBindTag()
		node := builder.appendDeleteRowScan(ctx, step, tag)
		refs := getProjectionByLastNodeWithTag(builder, node, tag)
		return cascadeEndpoint{node: node, label: label, key: refs[:len(ids)], row: refs[len(ids)]}
	}, nil
}

func (builder *QueryBuilder) appendCascadeEdges(ctx *BindContext, edges []int32, parent, child *deleteActionTarget, fk *plan.ForeignKeyDef, label int32) ([]int32, error) {
	from, err := builder.cascadeEndpoint(ctx, parent, fk.ForeignCols)
	if err != nil {
		return nil, err
	}
	to, err := builder.cascadeEndpoint(ctx, child, fk.Cols)
	if err != nil {
		return nil, err
	}
	unique, err := updateParentReferenceIsUnique(builder.GetContext(), parent.table, fk.ForeignCols)
	if err != nil {
		return nil, err
	}
	if !unique {
		key, err := builder.cascadeKeyGroup(ctx, parent, fk.ForeignCols, label)
		if err != nil {
			return nil, err
		}
		edge, err := builder.cascadeEdge(ctx, from, key())
		if err != nil {
			return nil, err
		}
		edges = append(edges, edge)
		from = key()
	}
	edge, err := builder.cascadeEdge(ctx, from, to)
	if err != nil {
		return nil, err
	}
	return append(edges, edge), nil
}

// One recursive term sees every internal edge. UNION DISTINCT deduplicates
// both the seeds and each new frontier, including returns to a prior level.
func (builder *QueryBuilder) cascadeClosure(ctx *BindContext, inputs, edges []int32) (int32, error) {
	anchor, cteTag := builder.cascadeUnion(ctx, inputs, plan.Node_UNION_ALL)
	initialSink := appendSinkNodeWithTag(builder, ctx, anchor, cteTag)
	builder.keepSinkColumns(initialSink)
	initialStep := builder.appendStep(initialSink)
	proj := getProjectionByLastNodeWithTag(builder, initialSink, cteTag)
	scan := builder.appendNode(&Node{
		NodeType: plan.Node_RECURSIVE_SCAN, SourceStep: []int32{initialStep},
		ProjectList: proj, BindingTags: []int32{cteTag},
		TableDef: &TableDef{Cols: []*ColDef{
			{Name: "label", Typ: proj[0].Typ}, {Name: "row_id", Typ: proj[1].Typ},
		}},
	}, ctx)
	right, edgeTag := builder.cascadeUnion(ctx, edges, plan.Node_UNION_ALL)
	edge := getProjectionByLastNodeWithTag(builder, right, edgeTag)
	terms, err := builder.matchDeleteKeys(edge[:2], DeepCopyExprList(proj))
	if err != nil {
		return 0, err
	}
	join := builder.appendNode(&Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{scan, right}, OnList: terms}, ctx)
	rec := builder.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{join}, ProjectList: edge[2:], BindingTags: []int32{cteTag}}, ctx)
	return builder.finishCascadeRecursion(ctx, initialStep, scan, appendSinkNodeWithTag(builder, ctx, rec, cteTag), cteTag, true), nil
}

func (builder *QueryBuilder) finishCascadeRecursion(bindCtx *BindContext, initialSourceStep, recursiveScanID, recursiveSinkID, cteTag int32, distinct bool) int32 {
	initialSinkID := builder.qry.Steps[initialSourceStep]
	builder.qry.Nodes[recursiveSinkID].RecursiveCte = true
	builder.keepSinkColumns(recursiveSinkID)
	recursiveSourceStep := builder.appendStep(recursiveSinkID)

	cteScanID := builder.appendNode(&Node{
		NodeType: plan.Node_RECURSIVE_CTE, RecursiveUnionDistinct: distinct,
		SourceStep: []int32{
			initialSourceStep,
			recursiveSourceStep,
		},
		ProjectList: getProjectionByLastNodeWithTag(builder, initialSinkID, cteTag),
		BindingTags: []int32{cteTag},
	}, bindCtx)
	cteSinkID := appendSinkNodeWithTag(builder, bindCtx, cteScanID, cteTag)
	builder.qry.Nodes[cteSinkID].RecursiveSink = true
	builder.keepSinkColumns(cteSinkID)
	step := builder.appendStep(cteSinkID)
	builder.qry.Nodes[recursiveScanID].SourceStep[0] = step
	return step
}
