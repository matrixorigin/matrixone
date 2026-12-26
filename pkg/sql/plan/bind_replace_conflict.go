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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

type replaceConflictKey struct {
	index int   // -1 for a user primary key
	pos   int32 // fully evaluated input slot, including any prefix or key encoding
}

func (builder *QueryBuilder) replaceConflictKeys(table *TableDef, cols map[string]int32, skip []bool) ([]replaceConflictKey, error) {
	var keys []replaceConflictKey
	if pk := table.Pkey.PkeyColName; pk != catalog.FakePrimaryKeyColName {
		pos, ok := cols[table.Name+"."+pk]
		if !ok {
			return nil, moerr.NewInternalErrorf(builder.GetContext(), "missing REPLACE primary key %s", pk)
		}
		keys = append(keys, replaceConflictKey{index: -1, pos: pos})
	}
	for i, index := range table.Indexes {
		if !index.Unique || skip[i] {
			continue
		}
		pos, ok := cols[index.IndexTableName+"."+catalog.IndexTableIndexColName]
		if !ok {
			return nil, moerr.NewInternalErrorf(builder.GetContext(), "missing REPLACE key for index %s", index.IndexName)
		}
		keys = append(keys, replaceConflictKey{index: i, pos: pos})
	}
	return keys, nil
}

func (builder *QueryBuilder) replaceSingleValue(id int32) bool {
	n := builder.qry.Nodes[id]
	for (n.NodeType == plan.Node_PROJECT || n.NodeType == plan.Node_PRE_INSERT || n.NodeType == plan.Node_ASSERT) && len(n.Children) == 1 {
		n = builder.qry.Nodes[n.Children[0]]
	}
	return n.NodeType == plan.Node_VALUE_SCAN && n.GetRowsetData().GetRowCount() == 1
}

func (builder *QueryBuilder) appendReplaceOrdinal(bindCtx *BindContext, lastNodeID int32) (int32, error) {
	rowNumberFunc, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "row_number", nil)
	if err != nil {
		return 0, err
	}

	ordinalTag := builder.genNewBindTag()
	windowID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_WINDOW,
		Children: []int32{lastNodeID},
		WinSpecList: []*plan.Expr{{
			Typ: rowNumberFunc.Typ,
			Expr: &plan.Expr_W{W: &plan.WindowSpec{
				WindowFunc: rowNumberFunc,
				Name:       "row_number",
				Frame: &plan.FrameClause{
					Type:  plan.FrameClause_ROWS,
					Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
					End:   &plan.FrameBound{Type: plan.FrameBound_FOLLOWING, UnBounded: true},
				},
			}},
		}},
		WindowIdx:   0,
		BindingTags: []int32{ordinalTag},
		SpillMem:    builder.sortSpillMem,
	}, bindCtx)

	input := builder.qry.Nodes[lastNodeID]
	cols := getProjectionByLastNodeWithTag(builder, lastNodeID, input.BindingTags[0])
	cols = append(cols, GetColExpr(rowNumberFunc.Typ, ordinalTag, 0))
	return builder.replaceProject(bindCtx, windowID, cols), nil
}

// replaceInput shares evaluated rows across the key lookups. In a batch the
// key step exposes the keys in constraint order, followed by the ordinal.
type replaceInput struct {
	rows, keys int32 // step IDs
	ordinal    int32 // ordinal position in rows, -1 for one VALUES row
}

func (builder *QueryBuilder) shareReplaceInput(
	ctx *BindContext, id, tag int32, cols []*Expr, keys []replaceConflictKey, ordered bool,
) replaceInput {
	// A singleton needs neither replay nor a decision among input rows.
	if !ordered {
		rows := builder.appendStep(appendSinkNodeWithTag(builder, ctx, id, tag))
		return replaceInput{rows: rows, keys: rows, ordinal: -1}
	}

	ordinal := int32(len(cols))
	compact := len(cols) == len(keys)
	for i, k := range keys {
		compact = compact && k.pos == int32(i)
	}
	if compact {
		rows := builder.appendDMLMaterialization(ctx, id, tag)
		return replaceInput{rows: rows, keys: rows, ordinal: ordinal}
	}

	// A full row can exceed the replay record limit. Stream it to the
	// writer build and replay just the keys for all dependent readers.
	rows := builder.appendStep(appendSinkNodeWithTag(builder, ctx, id, tag))
	keyTag := builder.genNewBindTag()
	scan := builder.appendTaggedSinkScan(ctx, rows, keyTag)
	projection := make([]*Expr, 0, len(keys)+1)
	for _, k := range keys {
		projection = append(projection, GetColExpr(cols[k.pos].Typ, keyTag, k.pos))
	}
	projection = append(projection, GetColExpr(builder.qry.Nodes[scan].ProjectList[ordinal].Typ, keyTag, ordinal))
	project := builder.replaceProject(ctx, scan, projection)
	step := builder.appendDMLMaterialization(ctx, project, builder.qry.Nodes[project].BindingTags[0])
	return replaceInput{rows: rows, keys: step, ordinal: ordinal}
}

// appendReplaceConflictLookup keeps two decisions independent. Every incoming
// key can remove a stored row, even when its input loses to a later input.
// Each stored row and each surviving input must reach the writer only once.
func (builder *QueryBuilder) appendReplaceConflictLookup(
	ctx *BindContext, input, inputTag, outputTag int32, newCols []*Expr, keys []replaceConflictKey, ordered bool,
	ref *ObjectRef, table *TableDef, indexRefs []*ObjectRef, indexes []*TableDef,
	oldPos map[string][2]int32, requiredOldCols map[string]bool, routing []int32,
) (int32, []*Expr, error) {
	multi := len(keys) > 1
	var source replaceInput
	if multi {
		source = builder.shareReplaceInput(ctx, input, inputTag, newCols, keys, ordered)
	}

	pk := table.Name2ColIndex[table.Pkey.PkeyColName]
	pkType := table.Cols[pk].Typ
	// With one constraint the LEFT joins preserve the original single-key
	// keep-last path. With several, collect candidate PKs from every source key.
	candidates := make([]int32, 0, len(keys))
	var oldInput int32
	var matchPK *Expr
	for i, k := range keys {
		scan, tag := input, inputTag
		if multi {
			tag = builder.genNewBindTag()
			scan = builder.appendTaggedSinkScan(ctx, source.keys, tag)
		}
		pos := k.pos
		if ordered {
			pos = int32(i)
		}
		key := GetColExpr(newCols[k.pos].Typ, tag, pos)
		oldInput, matchPK = scan, key
		if k.index >= 0 {
			idx := indexes[k.index]
			idxTag := builder.genNewBindTag()
			builder.addNameByColRef(idxTag, idx)
			idxID := builder.appendNode(&Node{
				NodeType:     plan.Node_TABLE_SCAN,
				TableDef:     idx,
				ObjRef:       indexRefs[k.index],
				BindingTags:  []int32{idxTag},
				ScanSnapshot: ctx.snapshot,
			}, ctx)
			keyPos := idx.Name2ColIndex[catalog.IndexTableIndexColName]
			target := GetColExpr(idx.Cols[keyPos].Typ, idxTag, keyPos)
			var err error
			oldInput, err = builder.replaceLookupJoin(ctx, scan, idxID, key, target, multi)
			if err != nil {
				return 0, nil, err
			}
			matchPK = GetColExpr(pkType, idxTag, idx.Name2ColIndex[catalog.IndexTablePrimaryColName])
		}
		if multi {
			candidates = append(candidates, builder.replaceProject(ctx, oldInput, []*Expr{matchPK}))
		}
	}
	if multi {
		oldInput = builder.appendDMLUnionAll(ctx, candidates)
		matchPK = GetColExpr(pkType, builder.qry.Nodes[oldInput].BindingTags[0], 0)
	}
	oldTag := builder.genNewBindTag()
	builder.addNameByColRef(oldTag, table)
	main := builder.appendNode(&Node{
		NodeType:     plan.Node_TABLE_SCAN,
		TableDef:     CloneTableDefForPlan(table, true),
		ObjRef:       ref,
		BindingTags:  []int32{oldTag},
		ScanSnapshot: ctx.snapshot,
	}, ctx)
	victims, err := builder.replaceLookupJoin(ctx, oldInput, main, matchPK, GetColExpr(pkType, oldTag, pk), multi)
	if err != nil {
		return 0, nil, err
	}
	cols, err := builder.appendReplaceOldColumns(newCols, outputTag, oldTag, table, oldPos, requiredOldCols)
	if err != nil {
		return 0, nil, err
	}
	if !multi {
		id := builder.appendNode(&Node{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{victims},
			ProjectList: cols,
			BindingTags: []int32{outputTag},
		}, ctx)
		return id, cols, nil
	}

	writerTag := builder.genNewBindTag()
	writers := builder.appendTaggedSinkScan(ctx, source.rows, writerTag)
	if ordered {
		writers, err = builder.appendReplaceWinners(ctx, source, writers, writerTag, keys)
		if err != nil {
			return 0, nil, err
		}
	}
	// A delete-only action must route by its stored image even when the
	// new row that caused the conflict was itself displaced.
	imageWidth := len(cols)
	for _, pos := range routing {
		cols = append(cols, GetColExpr(table.Cols[pos].Typ, oldTag, pos))
	}
	if ordered && keys[0].index < 0 && keys[0].determinesRoute(table, routing) {
		oldPK := oldPos[table.Name+"."+table.Pkey.PkeyColName][1]
		return builder.packReplaceByPK(ctx, writers, writerTag, victims, outputTag, cols, source.ordinal, keys[0].pos, oldPK, routing)
	}

	// The existing delete-only convention uses a NULL new PK. Mask all
	// new index keys as well, including the serialized non-unique ones.
	inserts := make([]*Expr, imageWidth, len(cols))
	for i, e := range cols[:imageWidth] {
		if i < len(newCols) {
			inserts[i] = GetColExpr(e.Typ, writerTag, int32(i))
			cols[i] = typedNullExpr(e.Typ)
		} else {
			inserts[i] = typedNullExpr(e.Typ)
		}
	}
	// Keep routing independent of NULL placeholders, including a NULL
	// partition column on a real row. The input slots follow schema order.
	for _, pos := range routing {
		inserts = append(inserts, GetColExpr(table.Cols[pos].Typ, writerTag, pos))
	}
	del := builder.replaceProject(ctx, victims, cols)
	ins := builder.replaceProject(ctx, writers, inserts)
	result := builder.appendDMLUnionAll(ctx, []int32{del, ins})
	builder.qry.Nodes[result].BindingTags[0] = outputTag
	return result, builder.qry.Nodes[result].ProjectList, nil
}

// Both phases of a partition move prune the full batch. For an insert
// without a stored match, use its valid new route even in the delete phase.
// Check the RowID because a real stored partition key can itself be NULL.
func (builder *QueryBuilder) replaceDeleteRoute(rowID, old, next *Expr) (*Expr, error) {
	ctx := builder.GetContext()
	matched, err := BindFuncExprImplByPlanExpr(ctx, "isnotnull", []*Expr{DeepCopyExpr(rowID)})
	if err != nil {
		return nil, err
	}
	return BindFuncExprImplByPlanExpr(ctx, "if", []*Expr{matched, old, DeepCopyExpr(next)})
}

// A conflict fixes the route only when equality on the complete key
// implies equality on every routing column. NULL unique keys never match.
func (key replaceConflictKey) determinesRoute(table *TableDef, routing []int32) bool {
	if len(routing) == 0 {
		return true
	}
	var positions []int32
	var ok bool
	if key.index < 0 {
		positions, ok = sqlEqualityCompatiblePrimaryKeyColumnPositions(table)
	} else {
		positions, ok = sqlEqualityCompatibleUniqueIndexColumnPositions(table, table.Indexes[key.index])
	}
	if !ok {
		return false
	}
	for _, pos := range routing {
		if !slices.Contains(positions, pos) {
			return false
		}
	}
	return true
}

// Each real PK occurs at most once on either side. Pairing equal PKs lets a
// replacement travel through validation, index lookups and locks once. Both
// sets have already been decided. Unmatched actions keep a NULL opposite image.
func (builder *QueryBuilder) packReplaceByPK(
	ctx *BindContext, writers, writerTag, victims, outputTag int32, cols []*Expr, width, newPK, oldPK int32, routing []int32,
) (int32, []*Expr, error) {
	old := builder.replaceProject(ctx, victims, cols[width:])
	tag := builder.qry.Nodes[old].BindingTags[0]
	oldPK -= width
	eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{
		GetColExpr(cols[newPK].Typ, writerTag, newPK), GetColExpr(cols[newPK].Typ, tag, oldPK),
	})
	if err != nil {
		return 0, nil, err
	}
	actions := builder.appendNode(&Node{
		NodeType:    plan.Node_JOIN,
		JoinType:    plan.Node_OUTER,
		IsRightJoin: true,
		Children:    []int32{writers, old},
		OnList:      []*Expr{eq},
	}, ctx)
	images := make([]*Expr, len(cols))
	for i, e := range cols {
		typ := e.Typ
		typ.NotNullable = false
		if int32(i) < width {
			images[i] = GetColExpr(typ, writerTag, int32(i))
		} else {
			images[i] = GetColExpr(typ, tag, int32(i)-width)
		}
	}
	// Routing columns belong to the non-null PK. For a pair either image
	// gives the same value. For an unmatched row only one side is present.
	for i, pos := range routing {
		slot := len(images) - len(routing) + i
		images[slot], err = BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce", []*Expr{
			GetColExpr(images[pos].Typ, writerTag, pos), images[slot],
		})
		if err != nil {
			return 0, nil, err
		}
	}
	id := builder.appendNode(&Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{actions},
		ProjectList: images,
		BindingTags: []int32{outputTag},
	}, ctx)
	return id, images, nil
}

// The stored side of a semi join emits each physical row at most once,
// regardless of duplicate inputs or overlapping constraint matches.
func (builder *QueryBuilder) replaceLookupJoin(ctx *BindContext, source, target int32, key, stored *Expr, multi bool) (int32, error) {
	eq, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{key, stored})
	if err != nil {
		return 0, err
	}
	join := &Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT, Children: []int32{source, target}, OnList: []*Expr{eq}}
	if multi {
		join.JoinType = plan.Node_SEMI
		join.Children = []int32{target, source}
	}
	return builder.appendNode(join, ctx), nil
}

func (builder *QueryBuilder) replaceProject(ctx *BindContext, child int32, cols []*Expr) int32 {
	return builder.appendNode(&Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{child},
		ProjectList: cols,
		BindingTags: []int32{builder.genNewBindTag()},
	}, ctx)
}

// A key participates exactly when equality can find it. Grouping alone
// would also combine NULLs and non-reflexive floating point values.
func (builder *QueryBuilder) replaceKeyParticipates(key *Expr) (*Expr, error) {
	if hashmap.KeyNeedsNaNCheck(types.T(key.Typ.Id)) {
		return BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{key, DeepCopyExpr(key)})
	}
	return BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{key})
}

// An input survives iff it is the last occurrence on every participating
// key. Count owners by ordinal independently of stored matches.
// In particular (1,a),(2,a),(2,b) must remove both earlier inputs.
func (builder *QueryBuilder) appendReplaceWinners(
	ctx *BindContext, input replaceInput, source, tag int32, keys []replaceConflictKey,
) (int32, error) {
	bind := func(name string, args ...*Expr) (*Expr, error) {
		return BindFuncExprImplByPlanExpr(builder.GetContext(), name, args)
	}
	ordType := builder.qry.Nodes[source].ProjectList[input.ordinal].Typ
	owners := make([]int32, 0, len(keys))
	var needed *Expr
	for i, k := range keys {
		keyTag := builder.genNewBindTag()
		scan := builder.appendTaggedSinkScan(ctx, input.keys, keyTag)
		typ := builder.qry.Nodes[source].ProjectList[k.pos].Typ
		col := GetColExpr(typ, keyTag, int32(i))
		valid, err := builder.replaceKeyParticipates(DeepCopyExpr(col))
		if err != nil {
			return 0, err
		}
		scan = builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{scan}, FilterList: []*Expr{valid}}, ctx)
		last, err := bind("max", GetColExpr(ordType, keyTag, int32(len(keys))))
		if err != nil {
			return 0, err
		}
		lastTag := builder.genNewBindTag()
		group := builder.appendNode(&Node{
			NodeType: plan.Node_AGG, Children: []int32{scan}, GroupBy: []*Expr{col}, AggList: []*Expr{last},
			BindingTags: []int32{builder.genNewBindTag(), lastTag}, SpillMem: builder.aggSpillMem,
		}, ctx)
		owners = append(owners, builder.replaceProject(ctx, group, []*Expr{GetColExpr(last.Typ, lastTag, 0)}))

		valid, err = builder.replaceKeyParticipates(GetColExpr(typ, tag, k.pos))
		if err != nil {
			return 0, err
		}
		n, err := bind("if", valid, makePlan2Int64ConstExprWithType(1), makePlan2Int64ConstExprWithType(0))
		if err != nil {
			return 0, err
		}
		if needed == nil {
			needed = n
		} else {
			needed, err = bind("+", needed, n)
			if err != nil {
				return 0, err
			}
		}
	}
	all := builder.appendDMLUnionAll(ctx, owners)
	owner := GetColExpr(builder.qry.Nodes[all].ProjectList[0].Typ, builder.qry.Nodes[all].BindingTags[0], 0)
	cnt, err := bind("starcount", DeepCopyExpr(owner))
	if err != nil {
		return 0, err
	}
	groupTag, countTag := builder.genNewBindTag(), builder.genNewBindTag()
	counts := builder.appendNode(&Node{
		NodeType: plan.Node_AGG, Children: []int32{all}, GroupBy: []*Expr{owner}, AggList: []*Expr{cnt},
		BindingTags: []int32{groupTag, countTag}, SpillMem: builder.aggSpillMem,
	}, ctx)
	eq, err := bind("=", GetColExpr(ordType, tag, input.ordinal), GetColExpr(owner.Typ, groupTag, 0))
	if err != nil {
		return 0, err
	}
	match := &Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_LEFT,
		Children: []int32{source, counts},
		OnList:   []*Expr{eq},
	}
	if input.rows != input.keys {
		// Build on the input, never on counts. Waiting for counts before
		// draining the streaming sink could block its sibling key producer.
		match.JoinType = plan.Node_RIGHT
		match.IsRightJoin = true
		match.Children = []int32{counts, source}
	}
	join := builder.appendNode(match, ctx)
	// A heap row with all unique keys NULL has zero claims and survives.
	countType := cnt.Typ
	countType.NotNullable = false
	won, err := bind("coalesce", GetColExpr(countType, countTag, 0), makePlan2Int64ConstExprWithType(0))
	if err != nil {
		return 0, err
	}
	keep, err := bind("=", won, needed)
	if err != nil {
		return 0, err
	}
	return builder.appendNode(&Node{NodeType: plan.Node_FILTER, Children: []int32{join}, FilterList: []*Expr{keep}}, ctx), nil
}

// filterReplaceAction selects real images by a non-nullable physical identity
// (new PK for inserts, old RowID for deletes), never by a nullable user key.
func (builder *QueryBuilder) filterReplaceAction(ctx *BindContext, scan, identity int32) (int32, error) {
	n := builder.qry.Nodes[scan]
	col := GetColExpr(n.ProjectList[identity].Typ, n.BindingTags[0], identity)
	present, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnotnull", []*Expr{col})
	if err != nil {
		return 0, err
	}
	return builder.appendNode(&Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{scan},
		FilterList: []*Expr{present},
	}, ctx), nil
}

func (builder *QueryBuilder) replaceActionStep(ctx *BindContext, source, identity int32) (int32, error) {
	tag := builder.genNewBindTag()
	scan := builder.appendTaggedSinkScan(ctx, source, tag)
	rows, err := builder.filterReplaceAction(ctx, scan, identity)
	if err != nil {
		return 0, err
	}
	return builder.appendStep(appendSinkNodeWithTag(builder, ctx, rows, tag)), nil
}
