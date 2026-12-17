// Copyright 2022 Matrix Origin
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
	"context"
	"strings"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func (builder *QueryBuilder) buildUnpivot(tbl *tree.UnpivotTableExpr, outer *BindContext) (int32, error) {
	source := NewBindContext(builder, outer)
	projection := NewProjectionBinder(builder, source, nil)
	ctx := projection.GetContext()
	// A JOIN inside the source supplies its own table-function input. The
	// enclosing JOIN sees the UNPIVOT projection and cannot supply that input.
	sourceID, _, err := builder.buildTable(tbl.Source, source, nil)
	if err != nil {
		return 0, err
	}
	accountID, err := builder.compCtx.GetAccountId()
	if err != nil {
		return 0, err
	}
	columns, names, headings, err := source.unfoldStar(ctx, "", accountID == catalog.System_Account)
	if err != nil {
		return 0, err
	}
	positions, consumed, err := unpivotColumnPositions(ctx, tbl, names)
	if err != nil {
		return 0, err
	}
	if err = bindProjectionList(source, projection, columns); err != nil {
		return 0, err
	}

	source.projectTag = builder.genNewBindTag()
	leaves := make([]*plan.Expr, len(positions))
	labels := make([]string, len(positions))
	for i, pos := range positions {
		leaves[i], err = bindUnpivotLeaf(ctx, source, pos, names[pos])
		if err != nil {
			return 0, err
		}
		if i > 0 && !sameUnpivotDomain(leaves[0].Typ, leaves[i].Typ) {
			return 0, moerr.NewInvalidInputf(ctx, "UNPIVOT columns %q and %q have different types: %s and %s",
				labels[0], names[pos], leaves[0].Typ.String(), leaves[i].Typ.String())
		}
		labels[i] = names[pos]
	}

	// All selected and retained expressions start from the same evaluated row.
	node := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{sourceID},
		ProjectList: source.projects,
		BindingTags: []int32{source.projectTag},
	}, source)
	value := leaves[0]
	name := makePlan2StringConstExprWithType(labels[0])
	if len(leaves) == 1 {
		// Check exactly the same IF capability without adding any executable
		// expression or introducing a constant-foldable condition.
		condition := GetColExpr(plan.Type{Id: int32(types.T_bool), NotNullable: true}, -1, 0)
		_, err = bindUnpivotIf(ctx, condition, value, value, labels[0])
	} else {
		var ordinal *plan.Expr
		node, ordinal, name = builder.appendUnpivotLabels(node, source, labels)
		value, err = bindUnpivotSelection(ctx, ordinal, leaves, labels, 0, len(leaves))
	}
	if err != nil {
		return 0, err
	}

	result := NewBindContext(builder, outer)
	for i, displayName := range names {
		if consumed[i] {
			continue
		}
		out := int32(len(result.headings))
		result.appendHeading(displayName, headings[int32(i)])
		result.projects = append(result.projects, makeProjectColRef(source, int32(i)))
		result.setOutputColumnProvenance(out, source.outputColumnProvenanceForProject(int32(i)))
		if typ := source.mysqlSpecialCanonicalTypeForProject(int32(i)); typ != nil {
			result.setMySQLSpecialCanonicalType(out, typ)
		}
		if typ := source.mysqlSpecialOrderTypeForProject(int32(i)); typ != nil {
			result.setMySQLSpecialOrderType(out, typ)
		}
	}
	result.appendHeading(string(tbl.Name), headingProvenance{})
	result.appendHeading(string(tbl.Value), headingProvenance{})
	result.projects = append(result.projects, name, value)
	selectedTag := builder.genNewBindTag()
	node = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{node},
		ProjectList: result.projects,
		BindingTags: []int32{selectedTag},
	}, result)

	// Filtering a reference to the selected value keeps NULL elimination part
	// of the relation even when the caller only takes labels or counts rows.
	finalProjects := make([]*plan.Expr, len(result.projects))
	for i, expr := range result.projects {
		finalProjects[i] = GetColExpr(expr.Typ, selectedTag, int32(i))
	}
	valueRef := GetColExpr(value.Typ, selectedTag, int32(len(finalProjects)-1))
	notNull, err := BindFuncExprImplByPlanExpr(ctx, "isnotnull", []*plan.Expr{valueRef})
	if err != nil {
		return 0, err
	}
	node = builder.appendWhereNode(result, node, []*plan.Expr{notNull}, false)
	result.projects = finalProjects
	result.projectTag = builder.genNewBindTag()
	node = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{node},
		ProjectList: result.projects,
		BindingTags: []int32{result.projectTag},
	}, result)
	if err = builder.addBinding(node, tree.AliasClause{Alias: tbl.Alias}, outer, ""); err != nil {
		return 0, err
	}
	return node, nil
}

// Resolve names on the visible projection so USING, hidden columns, and column
// alias lists follow the same names and order as SELECT * on the source.
func unpivotColumnPositions(ctx context.Context, tbl *tree.UnpivotTableExpr, names []string) ([]int, []bool, error) {
	value, name := strings.ToLower(string(tbl.Value)), strings.ToLower(string(tbl.Name))
	if name == value {
		return nil, nil, moerr.NewInvalidInputf(ctx, "duplicate UNPIVOT output column %q", tbl.Name)
	}
	byName := make(map[string]int, len(names))
	for i, displayName := range names {
		key := strings.ToLower(displayName)
		if key == name || key == value {
			return nil, nil, moerr.NewInvalidInputf(ctx, "UNPIVOT output name conflicts with source column %q", displayName)
		}
		if _, exists := byName[key]; exists {
			byName[key] = -1
		} else {
			byName[key] = i
		}
	}
	positions := make([]int, len(tbl.Columns))
	consumed := make([]bool, len(names))
	for i, input := range tbl.Columns {
		pos, ok := byName[strings.ToLower(string(input))]
		switch {
		case !ok:
			return nil, nil, moerr.NewInvalidInputf(ctx, "unknown UNPIVOT source column %q", input)
		case pos < 0:
			return nil, nil, moerr.NewInvalidInputf(ctx, "ambiguous UNPIVOT source column %q", input)
		case consumed[pos]:
			return nil, nil, moerr.NewInvalidInputf(ctx, "duplicate UNPIVOT source column %q", input)
		}
		positions[i], consumed[pos] = pos, true
	}
	for _, displayName := range names {
		if byName[strings.ToLower(displayName)] < 0 {
			return nil, nil, moerr.NewInvalidInputf(ctx, "duplicate UNPIVOT output column %q", displayName)
		}
	}
	return positions, consumed, nil
}

func bindUnpivotLeaf(ctx context.Context, source *BindContext, pos int, name string) (*plan.Expr, error) {
	leaf := makeProjectColRef(source, int32(pos))
	special := source.mysqlSpecialCanonicalTypeForProject(int32(pos))
	if special == nil {
		special = enumSetResultTypeFromProvenance(source.outputColumnProvenanceForProject(int32(pos)))
	}
	if special != nil && !sameUnpivotDomain(*special, leaf.Typ) {
		return nil, unsupportedUnpivotType(ctx, name, *special)
	}
	if leaf.Typ.CollationMergeConflict {
		return nil, moerr.NewInvalidInputf(ctx, "UNPIVOT source column %q has conflicting collations", name)
	}
	if !types.T(leaf.Typ.Id).IsRune() {
		return leaf, nil
	}

	// RuneX is a physical representation of its declared string type.
	// The ordinary cast reads the stored value using the session's CHAR mode.
	declared := makeTypeByPlan2Expr(leaf).DeclaredType()
	target := leaf.Typ
	target.Id, target.Width, target.Scale = int32(declared.Oid), declared.Width, declared.Scale
	if !target.CollationCoercibilitySet {
		target.CollationCoercibility, target.CollationCoercibilitySet = 2, true
	}
	read, err := appendCastBeforeExpr(ctx, leaf, target)
	if err != nil || !sameUnpivotDomain(target, read.Typ) {
		return nil, unsupportedUnpivotType(ctx, name, target)
	}
	return read, nil
}

func sameUnpivotDomain(left, right plan.Type) bool {
	return left.Id == right.Id && left.Width == right.Width && left.Scale == right.Scale &&
		left.NumericAttributes == right.NumericAttributes && left.Charset == right.Charset &&
		left.CollationVersion == right.CollationVersion && left.PadSpace == right.PadSpace &&
		left.Enumvalues == right.Enumvalues && left.EnumCollation == right.EnumCollation &&
		!left.CollationMergeConflict && !right.CollationMergeConflict
}

func unsupportedUnpivotType(ctx context.Context, name string, typ plan.Type) error {
	return moerr.NewInvalidInputf(ctx, "UNPIVOT source column %q has an unsupported type: %s", name, typ.String())
}

func bindUnpivotIf(ctx context.Context, condition, left, right *plan.Expr, name string) (*plan.Expr, error) {
	args := []*plan.Expr{condition, left, right}
	selected, err := BindFuncExprImplByPlanExpr(ctx, "if", args)
	if err != nil {
		return nil, unsupportedUnpivotType(ctx, name, left.Typ)
	}
	fn := selected.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 3 {
		return nil, unsupportedUnpivotType(ctx, name, left.Typ)
	}
	fid, overload := function.DecodeOverloadID(fn.Func.Obj)
	if fid != function.IFF || overload != 0 ||
		!sameUnpivotBranch(left, fn.Args[1]) || !sameUnpivotBranch(right, fn.Args[2]) ||
		!sameUnpivotDomain(left.Typ, selected.Typ) {
		return nil, unsupportedUnpivotType(ctx, name, left.Typ)
	}
	expected := left.Typ
	if err := setExpressionCollation(ctx, "if", args, &expected); err != nil {
		return nil, err
	}
	if got, ok := collationForExpression(selected); ok {
		want, _ := collationForExpression(GetColExpr(expected, 0, 0))
		if got != want {
			return nil, unsupportedUnpivotType(ctx, name, left.Typ)
		}
	}
	return selected, nil
}

func sameUnpivotBranch(input, bound *plan.Expr) bool {
	// The collation resolver may copy the expression header to record
	// coercibility. The executable subtree and the declared domain must match.
	return bound != nil && bound.Expr == input.Expr && sameUnpivotDomain(bound.Typ, input.Typ) &&
		bound.Typ.NotNullable == input.Typ.NotNullable
}

func bindUnpivotSelection(ctx context.Context, ordinal *plan.Expr, leaves []*plan.Expr, labels []string, lo, hi int) (*plan.Expr, error) {
	if hi-lo == 1 {
		return leaves[lo], nil
	}
	mid := lo + (hi-lo)/2
	left, err := bindUnpivotSelection(ctx, ordinal, leaves, labels, lo, mid)
	if err != nil {
		return nil, err
	}
	right, err := bindUnpivotSelection(ctx, ordinal, leaves, labels, mid, hi)
	if err != nil {
		return nil, err
	}
	condition, err := BindFuncExprImplByPlanExpr(ctx, "<", []*plan.Expr{DeepCopyExpr(ordinal), makePlan2Int64ConstExprWithType(int64(mid))})
	if err != nil {
		return nil, err
	}
	return bindUnpivotIf(ctx, condition, left, right, labels[lo])
}

func (builder *QueryBuilder) appendUnpivotLabels(sourceID int32, ctx *BindContext, labels []string) (int32, *plan.Expr, *plan.Expr) {
	ordinals := &plan.ColData{Data: make([]*plan.RowsetExpr, len(labels))}
	names := &plan.ColData{Data: make([]*plan.RowsetExpr, len(labels))}
	ordinalType := makePlan2Int64ConstExprWithType(0).Typ
	nameType := makePlan2StringConstExprWithType(labels[0]).Typ
	for i, label := range labels {
		ordinals.Data[i] = &plan.RowsetExpr{RowPos: int32(i), Expr: makePlan2Int64ConstExprWithType(int64(i))}
		literal := makePlan2StringConstExprWithType(label)
		nameType.Width = max(nameType.Width, literal.Typ.Width)
		names.Data[i] = &plan.RowsetExpr{RowPos: int32(i), Expr: literal}
	}
	for _, row := range names.Data {
		row.Expr.Typ = nameType
	}

	tag := builder.genNewBindTag()
	id, _ := uuid.NewV7()
	labelID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_VALUE_SCAN,
		BindingTags: []int32{tag},
		RowsetData:  &plan.RowsetData{Cols: []*plan.ColData{ordinals, names}, RowCount: int32(len(labels))},
		TableDef: &plan.TableDef{Cols: []*plan.ColDef{
			{Name: "ordinal", Typ: ordinalType},
			{Name: "label", Typ: nameType},
		}},
		Uuid:         id[:],
		NotCacheable: true,
	}, ctx)
	node := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_INNER,
		Children: []int32{sourceID, labelID},
	}, ctx)
	return node, GetColExpr(ordinalType, tag, 0), GetColExpr(nameType, tag, 1)
}
