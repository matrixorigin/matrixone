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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// groupByLabelKey carries a dimension's primary key through the remaining
// joins instead of its wide grouping columns. Each joined row still belongs
// to exactly one row of D, even when joins duplicate it. The second scan
// finds that row in the same snapshot. Different keys may have equal or NULL
// labels, so the original aggregation must still combine the partials.
//
//	GROUP(label, g) SUM(x)          GROUP(D2.label, g) SUM(s)
//	  joins ... D          =>        JOIN D2.pk = pk
//	                                   D2   GROUP(D.pk, g) SUM(x) AS s
//	                                          joins ... D
//
// Run after join orientation, shuffle and ordinary runtime filter planning.
func (builder *QueryBuilder) groupByLabelKey(root int32) {
	if builder.isForUpdate || builder.sqlCalcFoundRows || len(builder.qry.Steps) != 1 ||
		builder.optimizerHints != nil && (builder.optimizerHints.lateGroupFetch != 0 || builder.optimizerHints.aggPushDown != 0) {
		return
	}
	project := builder.qry.Nodes[root]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 {
		return
	}
	parent := project
	if sort := builder.qry.Nodes[project.Children[0]]; sort.NodeType == plan.Node_SORT && len(sort.Children) == 1 {
		parent = sort
	}
	agg := builder.qry.Nodes[parent.Children[0]]
	if !lateGroupFetchAggIsPlain(agg) || len(agg.BindingTags) != 2 || len(agg.AggList) == 0 || len(agg.GroupByHashKey) > 0 ||
		agg.Stats == nil || agg.Stats.GetHashmapStats().GetShuffle() {
		return
	}
	input := builder.qry.Nodes[agg.Children[0]]
	if input.NodeType != plan.Node_JOIN || input.JoinType != plan.Node_INNER || input.Stats == nil {
		return
	}
	seen := make(map[int32]bool)
	for _, g := range agg.GroupBy {
		c := g.GetCol()
		if c == nil || seen[c.RelPos] || !groupLabelType(g) {
			continue
		}
		seen[c.RelPos] = true
		id, ok := builder.tag2NodeID[c.RelPos]
		if !ok || builder.qry.Nodes[id].NodeType != plan.Node_TABLE_SCAN || !builder.lateGroupFetchScanIsPlain(id) {
			continue
		}
		// The direct dimension case belongs to pushDownGroupedMeasures.
		if len(input.Children) != 2 || input.Children[0] == id || input.Children[1] == id {
			continue
		}
		scan := builder.qry.Nodes[id]
		pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(scan.TableDef)
		if !ok || len(pk) != 1 || scan.Stats == nil {
			continue
		}
		key := scan.TableDef.Cols[pk[0]]
		if !types.T(key.Typ.Id).IsInteger() {
			continue
		}
		labels := builder.groupLabels(agg, scan, pk[0], input.Stats.Outcnt)
		if len(labels) == 0 || !builder.groupLabelsUnusedBelow(agg, id, labels) {
			continue
		}
		builder.splitLabelGroup(project, parent, agg, scan, pk[0], labels)
		return
	}
}

func groupLabelType(e *plan.Expr) bool {
	return types.T(e.Typ.Id) == types.T_char || types.T(e.Typ.Id) == types.T_varchar
}

func groupLabelPays(input, dimension, partial, saved float64) bool {
	return saved >= 16 && finitePositive(input) && input*saved >= 256<<20 &&
		finitePositive(dimension) && dimension <= input/16 && finitePositive(partial) && partial <= input/16
}

// Price the new groups by dimension keys, not by the original label NDV.
// A product above input/16 already fails, even if capped at the input size.
func (builder *QueryBuilder) groupLabels(agg, scan *plan.Node, pk int32, input float64) map[int32]struct{} {
	tag := scan.BindingTags[0]
	labels := make(map[int32]struct{})
	cols := make(map[int32]bool)
	partial := scan.Stats.Outcnt
	for i, g := range agg.GroupBy {
		if c := g.GetCol(); c != nil && c.RelPos == tag {
			if c.ColPos == pk {
				return nil
			}
			if groupLabelType(g) && builder.lateGroupFetchDirectColumn(g) && builder.lateGroupFetchColumnKeepsType(g) &&
				g.Typ.SameCollation(scan.TableDef.Cols[c.ColPos].Typ) {
				labels[int32(i)] = struct{}{}
				cols[c.ColPos] = true
				continue
			}
		}
		// EXTRACT's first argument is a unit literal. The date's NDV
		// bounds the number of years without assuming a dense date range.
		if f := g.GetF(); IsBuiltinFunction(f, function.EXTRACT) && len(f.Args) == 2 &&
			f.Args[0].GetLit().GetSval() == "year" && types.T(f.Args[1].Typ.Id) == types.T_date {
			g = f.Args[1]
		}
		// getExprNdv can price a function by just its first argument.
		// For x-y that can underestimate the new join build by the
		// cardinality of y. Require a column estimate for this key.
		if g.GetCol() == nil {
			return nil
		}
		col := *g.GetCol() // Stats lookup can fill in a missing name.
		ndv := builder.getColNdv(&col)
		if !finitePositive(ndv) {
			return nil
		}
		partial *= ndv
	}
	saved := len(cols)*types.VarlenaSize - types.T(scan.TableDef.Cols[pk].Typ.Id).TypeLen()
	if !groupLabelPays(input, scan.Stats.Outcnt, partial, float64(saved)) {
		return nil
	}
	return labels
}

func groupLabelMeasure(e *plan.Expr) bool {
	f := e.GetF()
	if f == nil || f.Func == nil || f.AggConfig != nil || len(f.Args) != 1 || f.Args[0] == nil || uint64(f.Func.Obj)&function.Distinct != 0 {
		return false
	}
	arg := f.Args[0]
	switch {
	case IsBuiltinFunction(f, function.SUM):
		// Every subtotal, in either order, fits the original result:
		// even 2^64 input coefficients need at most 20 extra digits.
		return validDecimalPlanType(arg.Typ) && arg.Typ.Width <= 38 && types.T(e.Typ.Id) == types.T_decimal256 &&
			e.Typ.Width >= arg.Typ.Width+20 && e.Typ.Scale == arg.Typ.Scale
	case IsBuiltinFunction(f, function.MIN, function.MAX):
		return arg.GetCol() != nil && (types.T(arg.Typ.Id).IsInteger() || validDecimalPlanType(arg.Typ))
	}
	return false
}

// Bind everything before publishing nodes. Unlike preaggregation below a
// join, the partial evaluates the original arguments on exactly the same rows.
func (builder *QueryBuilder) splitLabelGroup(project, parent, agg, scan *plan.Node, pk int32, labels map[int32]struct{}) {
	oldTag := builder.nextBindTag
	partialTags := []int32{builder.genNewBindTag(), builder.genNewBindTag()}
	fetchTag := builder.genNewBindTag()
	finalTags := []int32{builder.genNewBindTag(), builder.genNewBindTag()}
	restoreTag := builder.genNewBindTag()
	committed := false
	defer func() {
		if !committed {
			builder.nextBindTag = oldTag
		}
	}()

	key := scan.TableDef.Cols[pk]
	keys := []*plan.Expr{plan.NewColExpr(key.Typ, scan.BindingTags[0], pk, key.Name)}
	on, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{
		plan.NewColExpr(key.Typ, fetchTag, pk, key.Name), GetColExpr(key.Typ, partialTags[0], 0),
	})
	if err != nil {
		return
	}
	group := make([]*plan.Expr, len(agg.GroupBy))
	merged := make([]*plan.Expr, len(agg.AggList))
	restore := make([]*plan.Expr, 0, len(group)+len(merged))
	local := make(map[[2]int32]*plan.Expr)
	for i, g := range agg.GroupBy {
		if _, label := labels[int32(i)]; label {
			// Preserve the bound comparison domain, including CHAR padding.
			group[i] = DeepCopyExpr(g)
			group[i].GetCol().RelPos = fetchTag
		} else {
			group[i] = GetColExpr(g.Typ, partialTags[0], int32(len(keys)))
			keys = append(keys, g)
		}
		ref := GetColExpr(g.Typ, finalTags[0], int32(i))
		restore = append(restore, ref)
		local[[2]int32{agg.BindingTags[0], int32(i)}] = ref
	}
	for i, e := range agg.AggList {
		if !groupLabelMeasure(e) {
			return
		}
		arg := GetColExpr(e.Typ, partialTags[1], int32(i))
		name, _ := groupedMeasureMergeName(e)
		merged[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), name, []*plan.Expr{arg})
		if err != nil {
			return
		}
		// A width-only restore stays a column. A computed projection
		// would disable scan-sourced runtime filter domains in this tree.
		out, err := builder.scalarTotalValue(GetColExpr(merged[i].Typ, finalTags[1], int32(i)), e.Typ)
		if err != nil || out.GetCol() == nil {
			return
		}
		restore = append(restore, out)
		local[[2]int32{agg.BindingTags[1], int32(i)}] = out
	}

	// Physical decisions are final. Install only the new nodes' stats,
	// without recosting the joins or changing their shuffle choices.
	appendLate := func(n *plan.Node, owner *plan.Node) int32 {
		n.NodeId = int32(len(builder.qry.Nodes))
		builder.qry.Nodes = append(builder.qry.Nodes, n)
		builder.ctxByNode = append(builder.ctxByNode, builder.ctxByNode[owner.NodeId])
		for _, tag := range n.BindingTags {
			builder.tag2NodeID[tag] = n.NodeId
		}
		return n.NodeId
	}
	fetch := lateGroupFetchScan(scan, fetchTag)
	fetch.Stats = DeepCopyStats(scan.Stats)
	fetch.Stats.HashmapStats = &plan.HashMapStats{}
	builder.registerGroupFetchScan(scan, fetch)
	fetchID := appendLate(fetch, scan)
	partialID := appendLate(&plan.Node{
		NodeType: plan.Node_AGG, Children: agg.Children, BindingTags: partialTags,
		GroupBy: keys, AggList: agg.AggList, SpillMem: agg.SpillMem, Stats: DeepCopyStats(agg.Stats),
	}, agg)
	joinStats := DeepCopyStats(agg.Stats)
	// A key can occur once per combination of the remaining group keys.
	joinStats.HashmapStats = &plan.HashMapStats{HashmapSize: agg.Stats.Outcnt}
	joinID := appendLate(&plan.Node{
		NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{fetchID, partialID},
		OnList: []*plan.Expr{on}, Stats: joinStats,
	}, agg)
	upper := make(map[[2]int32]*plan.Expr, len(local))
	for ref, value := range local {
		pos := ref[1]
		if ref[0] == agg.BindingTags[1] {
			pos += int32(len(group))
		}
		upper[ref] = GetColExpr(value.Typ, restoreTag, pos)
		builder.nameByColRef[[2]int32{restoreTag, pos}] = builder.nameByColRef[ref]
	}
	replaceColumnsForExprList(agg.FilterList, local)
	for i, tag := range agg.BindingTags {
		delete(builder.tag2NodeID, tag)
		builder.tag2NodeID[finalTags[i]] = agg.NodeId
	}
	agg.Children = []int32{joinID}
	agg.BindingTags, agg.GroupBy, agg.AggList = finalTags, group, merged
	parent.Children[0] = appendLate(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{agg.NodeId}, BindingTags: []int32{restoreTag},
		ProjectList: restore, Stats: DeepCopyStats(agg.Stats),
	}, agg)
	replaceColumnsForNode(project, upper)
	if parent != project {
		replaceColumnsForNode(parent, upper)
	}
	committed = true
}
