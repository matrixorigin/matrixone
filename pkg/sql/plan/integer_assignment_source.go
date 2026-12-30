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
	"context"
	"maps"
	"slices"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type integerAssignmentSourceParamsKey struct{}

type integerAssignmentSourceParams struct {
	proc  *process.Process
	first int
}

// WithIntegerAssignmentSourceParams exposes the current EXECUTE bindings to
// source type inference. A PREPARE plan must remain independent of the values
// and types from any particular execution.
func WithIntegerAssignmentSourceParams(ctx context.Context, proc *process.Process, parameters *tree.ParameterRange) context.Context {
	first := 1
	if parameters != nil {
		first = parameters.First
	}
	return context.WithValue(ctx, integerAssignmentSourceParamsKey{}, integerAssignmentSourceParams{proc: proc, first: first})
}

// NeedsIntegerAssignmentSourceTypes identifies prepared writes whose source
// relation can materialize a bare parameter before its destination conversion.
// Direct VALUES assignments already own their conversion and keep the normal
// cached-compile path.
func NeedsIntegerAssignmentSourceTypes(p *Plan) bool {
	if prep := p.GetDcl().GetPrepare(); prep != nil {
		p = prep.Plan
	}
	q := p.GetQuery()
	if q == nil || (q.StmtType != plan.Query_INSERT && q.StmtType != plan.Query_UPDATE) {
		return false
	}
	var hasMarker, hasAssignment bool
	for _, node := range q.Nodes {
		for _, expr := range node.ProjectList {
			hasMarker = hasMarker || sourceAssignmentParam(expr) != nil
			hasAssignment = hasAssignment || hasIntegerSourceAssignment(expr)
		}
		if hasMarker && hasAssignment {
			return true
		}
	}
	// Ordinary direct VALUES assignments do not have a diagnostic write
	// projection. Avoid scanning their potentially large parameter rowsets.
	if !hasAssignment {
		return false
	}
	for _, node := range q.Nodes {
		for _, col := range node.GetRowsetData().GetCols() {
			for _, cell := range col.Data {
				if sourceAssignmentParam(cell.Expr) != nil {
					return true
				}
			}
		}
	}
	return false
}

func hasIntegerSourceAssignment(expr *Expr) bool {
	if f := expr.GetF(); f != nil {
		if types.T(expr.Typ.Id).IsInteger() && (f.Func.GetObjName() == "cast_assign" || f.Func.GetObjName() == "cast_ignore") {
			return true
		}
		for _, arg := range f.Args {
			if hasIntegerSourceAssignment(arg) {
				return true
			}
		}
	}
	return false
}

func (builder *QueryBuilder) hasBoundIntegerAssignmentSourceParams() bool {
	_, bound := builder.GetContext().Value(integerAssignmentSourceParamsKey{}).(integerAssignmentSourceParams)
	return bound
}

// A bare marker is bound as text at PREPARE so its protocol signature is
// stable. At EXECUTE, select its source type before binding relational keys;
// ordinary common-domain coercion then has the same inputs as typed SQL.
func (builder *QueryBuilder) bindIntegerAssignmentSourceParam(expr *Expr) (*Expr, error) {
	params, ok := builder.GetContext().Value(integerAssignmentSourceParamsKey{}).(integerAssignmentSourceParams)
	if !ok || expr.GetP() == nil {
		return expr, nil
	}
	pos := int(expr.GetP().Pos) - params.first
	raw, err := params.proc.GetPrepareParamsAt(pos)
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return makePlan2NullConstExprWithType(), nil
	}
	var typ Type
	switch params.proc.GetPrepareParamKind(pos) {
	case vector.PrepareParamInteger:
		if _, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
			typ = makeSimplePlan2Type(types.T_int64)
		} else {
			typ = makeSimplePlan2Type(types.T_uint64)
		}
	case vector.PrepareParamFloat, vector.PrepareParamFloat32:
		oid := types.T_float64
		if params.proc.GetPrepareParamKind(pos) == vector.PrepareParamFloat32 {
			oid = types.T_float32
		}
		typ = Type{Id: int32(oid), Width: tree.NotDefineDisplayWidth, Scale: tree.NotDefineDec}
	case vector.PrepareParamDecimal:
		decimal, err := makePlan2DecimalExprWithType(builder.GetContext(), string(raw))
		if err != nil {
			return nil, err
		}
		typ = decimal.Typ
	case vector.PrepareParamBoolean:
		typ = makeSimplePlan2Type(types.T_bool)
	default:
		return expr, nil
	}
	typ.NotNullable = false
	return appendCastBeforeExpr(builder.GetContext(), expr, typ)
}

// sourceAssignmentParam follows only implicit coercions of a marker; an explicit
// user cast has its own semantics and must not recover the pre-cast value.
func sourceAssignmentParam(expr *Expr) *Expr {
	for expr != nil {
		if expr.GetP() != nil {
			return expr
		}
		f := expr.GetF()
		if f == nil || f.GetSyntaxExplicitCast() || f.Func.GetObjName() != "cast" || len(f.Args) != 2 {
			break
		}
		_, overload := function.DecodeOverloadID(f.Func.Obj)
		if overload != 0 && overload != function.WidenFloatCastOverload {
			break
		}
		expr = f.Args[0]
	}
	return nil
}

// projectedIntegerParamAssignment recovers a numeric marker only from its
// actual source row when the relational result uses a common text domain.
// The hidden ordinal remains data through filters and ordering, and is a
// representative payload (never a comparison key) at equality boundaries.
func (builder *QueryBuilder) projectedIntegerParamAssignment(expr *Expr, target Type, ignore bool, column ...string) (*Expr, bool, error) {
	ctx := builder.GetContext()
	params, bound := ctx.Value(integerAssignmentSourceParamsKey{}).(integerAssignmentSourceParams)
	if !bound || !types.T(expr.Typ.Id).IsMySQLString() {
		return nil, false, nil
	}
	distinctInputs := make(map[int32][]*plan.Node)
	for _, node := range builder.qry.Nodes {
		if node.NodeType != plan.Node_DISTINCT || len(node.Children) != 1 {
			continue
		}
		input := builder.qry.Nodes[node.Children[0]]
		for len(input.BindingTags) == 0 && len(input.ProjectList) == 0 && len(input.Children) == 1 {
			input = builder.qry.Nodes[input.Children[0]]
		}
		distinctInputs[input.NodeId] = append(distinctInputs[input.NodeId], node)
	}
	markers := make(map[int32]*Expr)
	if _, found, err := builder.materializeIntegerSourceMarker(expr, params, true, distinctInputs, make(map[[2]int32]*Expr), markers); err != nil || !found || len(markers) == 0 {
		return nil, false, err
	}
	ordinal, found, err := builder.materializeIntegerSourceMarker(expr, params, false, distinctInputs, make(map[[2]int32]*Expr), markers)
	if err != nil {
		return nil, true, err
	}
	if !found {
		return nil, true, moerr.NewInternalError(ctx, "integer assignment source marker changed during binding")
	}
	result, err := builder.forceAssignmentCastExpr(expr, target, ignore, column...)
	if err != nil {
		return nil, true, err
	}
	// NULL belongs to the surviving relational value, even when the
	// input row had a numeric parameter before grouping or null extension.
	isNull, err := BindFuncExprImplByPlanExpr(ctx, "isnull", []*Expr{DeepCopyExpr(expr)})
	if err != nil {
		return nil, true, err
	}
	cases := make([]*Expr, 0, 2*len(markers)+3)
	cases = append(cases, isNull, DeepCopyExpr(result))
	for _, pos := range slices.Sorted(maps.Keys(markers)) {
		condition, err := BindFuncExprImplByPlanExpr(ctx, "=", []*Expr{DeepCopyExpr(ordinal), makePlan2Int64ConstExprWithType(int64(pos))})
		if err != nil {
			return nil, true, err
		}
		converted, err := builder.forceAssignmentCastExpr(DeepCopyExpr(markers[pos]), target, ignore, column...)
		if err != nil {
			return nil, true, err
		}
		cases = append(cases, condition, converted)
	}
	value, err := BindFuncExprImplByPlanExpr(ctx, "case", append(cases, result))
	return value, true, err
}

// materializeIntegerSourceMarker carries the marker's parser ordinal as a
// hidden payload through the source relation. Zero represents an ordinary
// value. The probe pass verifies the complete forwarding path before any
// projection or rowset is extended.
func (builder *QueryBuilder) materializeIntegerSourceMarker(expr *Expr, params integerAssignmentSourceParams, probe bool, distinctInputs map[int32][]*plan.Node, slots map[[2]int32]*Expr, markers map[int32]*Expr) (*Expr, bool, error) {
	if param := sourceAssignmentParam(expr); param != nil {
		ordinal := int64(0)
		if !params.proc.GetPrepareParamKind(int(param.GetP().Pos) - params.first).IsString() {
			ordinal = int64(param.GetP().Pos)
			markers[param.GetP().Pos] = param
		}
		return makePlan2Int64ConstExprWithType(ordinal), true, nil
	}
	if expr.GetLit() != nil {
		return makePlan2Int64ConstExprWithType(0), true, nil
	}
	if f := expr.GetF(); f != nil && !f.GetSyntaxExplicitCast() && f.Func.GetObjName() == "cast" && len(f.Args) == 2 && types.T(expr.Typ.Id).IsMySQLString() {
		_, overload := function.DecodeOverloadID(f.Func.Obj)
		if overload == 0 {
			return builder.materializeIntegerSourceMarker(f.Args[0], params, probe, distinctInputs, slots, markers)
		}
	}
	col := expr.GetCol()
	if col == nil {
		// A computed SQL value has its own result domain.
		return makePlan2Int64ConstExprWithType(0), true, nil
	}
	if col.ColPos < 0 {
		return nil, false, nil
	}
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return nil, false, nil
	}
	key := [2]int32{nodeID, col.ColPos}
	if cached, exists := slots[key]; exists {
		return cached, cached != nil, nil
	}
	// A repeated reference on the current recursion path is not forwarding.
	slots[key] = nil
	node := builder.qry.Nodes[nodeID]
	markerType := makeSimplePlan2Type(types.T_int64)
	position := int32(len(node.ProjectList))
	if node.NodeType == plan.Node_VALUE_SCAN && node.RowsetData != nil && node.TableDef != nil {
		if int(col.ColPos) >= len(node.RowsetData.Cols) {
			return nil, false, nil
		}
		position = int32(len(node.TableDef.Cols))
		data := &plan.ColData{}
		for _, row := range node.RowsetData.Cols[col.ColPos].Data {
			marker, found, err := builder.materializeIntegerSourceMarker(row.Expr, params, probe, distinctInputs, slots, markers)
			if err != nil || !found || marker.GetLit() == nil {
				return nil, false, err
			}
			data.Data = append(data.Data, &plan.RowsetExpr{Expr: marker})
		}
		if !probe {
			node.RowsetData.Cols = append(node.RowsetData.Cols, data)
			node.TableDef.Cols = append(node.TableDef.Cols, &plan.ColDef{Name: "_assignment_marker", Typ: markerType, Hidden: true})
		}
	} else if isSetOperation(node.NodeType) {
		union := node.NodeType == plan.Node_UNION || node.NodeType == plan.Node_UNION_ALL
		for side, childID := range node.Children {
			child := builder.qry.Nodes[childID]
			if len(child.BindingTags) != 1 || int(col.ColPos) >= len(child.ProjectList) {
				return nil, false, nil
			}
			if !union && side == 1 {
				// Membership and counts need a matching tuple layout.
				// The right input never supplies assignment provenance,
				// so pad its output without walking or altering its keys.
				if len(child.ProjectList) != int(position) {
					return nil, false, nil
				}
				if !probe {
					if child.NodeType != plan.Node_PROJECT {
						tag := builder.genNewBindTag()
						projects := make([]*Expr, len(child.ProjectList))
						for i, expr := range child.ProjectList {
							projects[i] = GetColExpr(expr.Typ, child.BindingTags[0], int32(i))
							builder.nameByColRef[[2]int32{tag, int32(i)}] = builder.nameByColRef[[2]int32{child.BindingTags[0], int32(i)}]
						}
						child = &plan.Node{
							NodeType: plan.Node_PROJECT, ProjectList: projects,
							BindingTags: []int32{tag}, Children: []int32{childID},
						}
						node.Children[side] = builder.appendNode(child, nil)
					}
					child.ProjectList = append(child.ProjectList, makePlan2Int64ConstExprWithType(0))
				}
				continue
			}
			marker, found, err := builder.materializeIntegerSourceMarker(GetColExpr(child.ProjectList[col.ColPos].Typ, child.BindingTags[0], col.ColPos), params, probe, distinctInputs, slots, markers)
			if err != nil || !found || marker.GetCol() == nil || marker.GetCol().ColPos != position {
				return nil, false, err
			}
		}
		if !probe {
			leftTag := builder.qry.Nodes[node.Children[0]].BindingTags[0]
			node.ProjectList = append(node.ProjectList, GetColExpr(markerType, leftTag, position))
			switch node.NodeType {
			case plan.Node_UNION, plan.Node_MINUS, plan.Node_INTERSECT:
				// DISTINCT compares only visible columns. Prefer the common
				// text domain (ordinal zero) when an ordinary row shares a key.
				payload, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "min", []*Expr{GetColExpr(markerType, 0, position)})
				if err != nil {
					return nil, false, err
				}
				node.AggList = append(node.AggList, payload)
			case plan.Node_MINUS_ALL, plan.Node_INTERSECT_ALL:
				// ALL preserves the payload of each surviving left row.
				// Record its slot so membership excludes it from counting.
				node.AggList = append(node.AggList, GetColExpr(markerType, 0, position))
			}
		}
	} else if node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2 && col.RelPos == node.BindingTags[0] && int(col.ColPos) < len(node.GroupBy) {
		if int(col.ColPos) < len(node.GroupingFlag) && !node.GroupingFlag[col.ColPos] {
			marker := makePlan2Int64ConstExprWithType(0)
			slots[key] = marker
			return marker, true, nil
		}
		marker, found, err := builder.materializeIntegerSourceMarker(node.GroupBy[col.ColPos], params, probe, distinctInputs, slots, markers)
		if err != nil || !found {
			return nil, false, err
		}
		position := int32(len(node.AggList))
		if !probe {
			payload, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "min", []*Expr{marker})
			if err != nil {
				return nil, false, err
			}
			node.AggList = append(node.AggList, payload)
		}
		marker = GetColExpr(markerType, node.BindingTags[1], position)
		slots[key] = marker
		return marker, true, nil
	} else if node.NodeType == plan.Node_PROJECT && int(col.ColPos) < len(node.ProjectList) {
		marker, found, err := builder.materializeIntegerSourceMarker(node.ProjectList[col.ColPos], params, probe, distinctInputs, slots, markers)
		if err != nil || !found {
			return nil, false, err
		}
		if !probe {
			node.ProjectList = append(node.ProjectList, marker)
		}
	} else if node.NodeType == plan.Node_TABLE_SCAN || node.NodeType == plan.Node_FUNCTION_SCAN || (node.NodeType == plan.Node_AGG && len(node.BindingTags) == 2 && col.RelPos == node.BindingTags[1]) {
		marker := makePlan2Int64ConstExprWithType(0)
		slots[key] = marker
		return marker, true, nil
	} else {
		return nil, false, nil
	}
	if !probe {
		for _, distinct := range distinctInputs[nodeID] {
			payload, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "min", []*Expr{GetColExpr(markerType, col.RelPos, position)})
			if err != nil {
				return nil, false, err
			}
			distinct.AggList = append(distinct.AggList, payload)
		}
		builder.nameByColRef[[2]int32{col.RelPos, position}] = "_assignment_marker"
	}
	marker := GetColExpr(markerType, col.RelPos, position)
	slots[key] = marker
	return marker, true, nil
}
