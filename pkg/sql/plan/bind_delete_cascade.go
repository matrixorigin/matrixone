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
func (b *QueryBuilder) bindCascadeSources(ctx *BindContext, root *dmlPlanCtx) error {
	enabled, err := IsForeignKeyChecksEnabled(b.compCtx)
	if err != nil || !enabled {
		return err
	}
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
			if id != 0 {
				if t := root.deleteActions[id]; t != nil {
					obj, child = t.ref, t.table
				} else {
					var err error
					obj, child, err = b.compCtx.ResolveById(id, nil)
					if err != nil {
						return err
					}
					if child == nil {
						return moerr.NewInternalErrorf(b.GetContext(), "missing cascade table %d", id)
					}
				}
			}
			for _, fk := range child.Fkeys {
				if fk.ForeignTbl != parent.TblId && !(fk.ForeignTbl == 0 && child.TblId == parent.TblId) {
					continue
				}
				m := deleteActionMatch{parent: parent, fk: fk, root: explicit}
				switch fk.OnDelete {
				case plan.ForeignKeyDef_SET_NULL:
					m.columns = fk.Cols
				case plan.ForeignKeyDef_CASCADE:
					switch {
					case fk.ForeignTbl == 0 && b.qry.StmtType == plan.Query_DELETE:
						// A filtered self-delete retains its immediate restriction.
						if explicit && root.isDeleteWithoutFilters && !b.roleRuleRowLocalWrite && !util.TableIsClusterTable(parent.GetTableType()) {
							continue
						}
					case child.TblId == root.tableDef.TblId && !explicit:
						if fk.ForeignTbl == 0 {
							continue
						} // already covered by the root self-cascade
						m.checkCoverage = true
					case explicit && fk.ForeignTbl == 0 && slices.ContainsFunc(child.Fkeys, func(other *plan.ForeignKeyDef) bool {
						return other != fk && other.ForeignTbl == 0 && other.OnDelete == plan.ForeignKeyDef_CASCADE
					}):
						m.checkCoverage = true
					default:
						t, err := b.deleteTarget(root.deleteActions, obj, child)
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
				if err := b.collectDeleteAction(ctx, root.deleteActions, obj, child, m); err != nil {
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
		if err := b.bindCascadeGroup(ctx, root, group); err != nil {
			return err
		}
	}
	return nil
}

func (b *QueryBuilder) bindCascadeGroup(ctx *BindContext, root *dmlPlanCtx, group []*deleteActionTarget) error {
	b.qry.HasForeignKeyAction = true
	cyclic := len(group) > 1 || slices.ContainsFunc(group[0].cascades, func(m deleteActionMatch) bool { return !m.root && m.parent.TblId == group[0].table.TblId })
	var inputs, edges []int32
	for _, t := range group {
		for _, m := range t.cascades {
			child, tag := b.scanDeleteChild(ctx, t)
			if !m.root && root.deleteActions[m.parent.TblId].component == t.component {
				edge, err := b.cascadeEdge(ctx, root.deleteActions[m.parent.TblId], t, m.fk, child, tag)
				if err != nil {
					return err
				}
				edges = append(edges, edge)
				continue
			}
			matched, _, err := b.appendDeleteMatch(ctx, child, t.table, tag, root.sourceStep, m, true)
			if err != nil {
				return err
			}
			cols := foreignKeyRowProject(t.table, tag)
			if t.table.TblId == root.tableDef.TblId {
				source, err := appendSelfReferCascadeSource(b, ctx, matched, cols, t.ref, t.table, m.fk, root.sourceStep, int32(root.rowIdPos))
				if err != nil {
					return err
				}
				return b.bindCascadeWriter(ctx, root, t, source, 0)
			}
			if cyclic {
				cols = []*Expr{makePlan2Uint64ConstExprWithType(t.table.TblId), cols[t.rowID]}
			}
			inputs = append(inputs, b.cascadeProject(ctx, matched, cols))
		}
	}
	if len(inputs) == 0 {
		return moerr.NewInternalError(b.GetContext(), "cascade component has no source")
	}
	if len(edges) == 0 {
		id, tag := b.cascadeUnion(ctx, inputs, plan.Node_UNION)
		return b.bindCascadeWriter(ctx, root, group[0], appendSinkNodeWithTag(b, ctx, id, tag), tag)
	}
	step, err := b.cascadeClosure(ctx, inputs, edges)
	if err != nil {
		return err
	}
	for _, t := range group {
		rows, rt := b.scanDeleteChild(ctx, t)
		vt := b.genNewBindTag()
		victims := b.appendDeleteRowScan(ctx, step, vt)
		keys := getProjectionByLastNodeWithTag(b, victims, vt)
		isTable, err := BindFuncExprImplByPlanExpr(b.GetContext(), "=", []*Expr{keys[0], makePlan2Uint64ConstExprWithType(t.table.TblId)})
		if err != nil {
			return err
		}
		victims = b.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{victims}, FilterList: []*Expr{isTable}}, ctx)
		cols := foreignKeyRowProject(t.table, rt)
		eq, err := BindFuncExprImplByPlanExpr(b.GetContext(), "=", []*Expr{DeepCopyExpr(cols[t.rowID]), keys[1]})
		if err != nil {
			return err
		}
		join := b.appendNode(&Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, Children: []int32{rows, victims}, OnList: []*Expr{eq}}, ctx)
		proj := b.cascadeProject(ctx, join, cols)
		tag := b.qry.Nodes[proj].BindingTags[0]
		if err := b.bindCascadeWriter(ctx, root, t, appendSinkNodeWithTag(b, ctx, proj, tag), tag); err != nil {
			return err
		}
	}
	return nil
}

func (b *QueryBuilder) bindCascadeWriter(ctx *BindContext, root *dmlPlanCtx, t *deleteActionTarget, sink, tag int32) error {
	b.keepSinkColumns(sink)
	d := getDmlPlanCtx()
	defer putDmlPlanCtx(d)
	d.tableDef, d.objRef, d.rowIdPos = t.table, t.ref, t.rowID
	d.sourceStep, d.sourceTag = b.appendStep(sink), tag
	d.isFkRecursionCall, d.fkActionRoot, d.deleteActions = true, root.tableDef.TblId, root.deleteActions
	if err := buildDeletePlans(b.compCtx, b, ctx, d); err != nil {
		return err
	}
	b.deleteStreams[t.table.TblId] = deleteStream{step: d.sourceStep}
	return nil
}

func (b *QueryBuilder) cascadeProject(ctx *BindContext, input int32, cols []*Expr) int32 {
	return b.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{input}, ProjectList: cols, BindingTags: []int32{b.genNewBindTag()}}, ctx)
}

func (b *QueryBuilder) cascadeUnion(ctx *BindContext, arms []int32, op plan.Node_NodeType) (int32, int32) {
	id := arms[0]
	tag := b.qry.Nodes[id].BindingTags[0]
	for _, other := range arms[1:] {
		cols := getProjectionByLastNodeWithTag(b, id, tag)
		tag = b.genNewBindTag()
		id = b.appendNode(&Node{NodeType: op, Children: []int32{id, other}, ProjectList: cols, BindingTags: []int32{tag}}, ctx)
	}
	return id, tag
}

// Inside a cyclic component, describe a matched edge using only its two
// physical endpoints. The frontier can then cross tables of different widths.
func (b *QueryBuilder) cascadeEdge(ctx *BindContext, parent, t *deleteActionTarget, fk *plan.ForeignKeyDef, child, tag int32) (int32, error) {
	ps, pt := b.scanDeleteChild(ctx, parent)
	conds, _, err := b.deleteKeyConditions(parent.table, t.table, fk, pt, tag, false)
	if err != nil {
		return 0, err
	}
	join := b.appendNode(&Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{ps, child}, OnList: conds}, ctx)
	return b.cascadeProject(ctx, join, []*Expr{
		makePlan2Uint64ConstExprWithType(parent.table.TblId), GetColExpr(parent.table.Cols[parent.rowID].Typ, pt, int32(parent.rowID)),
		makePlan2Uint64ConstExprWithType(t.table.TblId), GetColExpr(t.table.Cols[t.rowID].Typ, tag, int32(t.rowID)),
	}), nil
}

// One recursive term sees every internal edge. UNION DISTINCT deduplicates
// both the seeds and each new frontier, including returns to a prior level.
func (b *QueryBuilder) cascadeClosure(ctx *BindContext, inputs, edges []int32) (int32, error) {
	anchor, cteTag := b.cascadeUnion(ctx, inputs, plan.Node_UNION_ALL)
	initialSink := appendSinkNodeWithTag(b, ctx, anchor, cteTag)
	b.keepSinkColumns(initialSink)
	initialStep := b.appendStep(initialSink)
	proj := getProjectionByLastNodeWithTag(b, initialSink, cteTag)
	scan := b.appendNode(&Node{NodeType: plan.Node_RECURSIVE_SCAN, SourceStep: []int32{initialStep}, ProjectList: proj, BindingTags: []int32{cteTag},
		TableDef: &TableDef{Cols: []*ColDef{{Name: "table_id", Typ: proj[0].Typ}, {Name: "row_id", Typ: proj[1].Typ}}}}, ctx)
	right, et := b.cascadeUnion(ctx, edges, plan.Node_UNION_ALL)
	edge := getProjectionByLastNodeWithTag(b, right, et)
	terms := make([]*Expr, 2)
	for i := range terms {
		cond, err := BindFuncExprImplByPlanExpr(b.GetContext(), "=", []*Expr{DeepCopyExpr(proj[i]), edge[i]})
		if err != nil {
			return 0, err
		}
		terms[i] = cond
	}
	join := b.appendNode(&Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{scan, right}, OnList: terms}, ctx)
	rec := b.appendNode(&Node{NodeType: plan.Node_PROJECT, Children: []int32{join}, ProjectList: edge[2:], BindingTags: []int32{cteTag}}, ctx)
	return b.finishCascadeRecursion(ctx, initialStep, scan, appendSinkNodeWithTag(b, ctx, rec, cteTag), cteTag, true), nil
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
	cteSourceStep := int32(len(builder.qry.Steps))
	builder.qry.Nodes[recursiveScanID].SourceStep[0] = cteSourceStep
	cteSinkID := appendSinkNodeWithTag(builder, bindCtx, cteScanID, cteTag)
	builder.qry.Nodes[cteSinkID].RecursiveSink = true
	builder.keepSinkColumns(cteSinkID)
	return builder.appendStep(cteSinkID)

}
