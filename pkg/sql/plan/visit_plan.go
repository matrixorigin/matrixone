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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

type VisitPlanRule interface {
	MatchNode(*Node) bool
	IsApplyExpr() bool
	ApplyNode(*Node) error
	ApplyExpr(*Expr) (*Expr, error)
}

type VisitPlan struct {
	plan         *Plan
	isUpdatePlan bool
	rules        []VisitPlanRule
}

func NewVisitPlan(pl *Plan, rules []VisitPlanRule) *VisitPlan {
	return &VisitPlan{
		plan:         pl,
		isUpdatePlan: false,
		rules:        rules,
	}
}

func (vq *VisitPlan) visitNode(ctx context.Context, qry *Query, node *Node, idx int32) error {
	for i := range node.Children {
		if err := vq.visitNode(ctx, qry, qry.Nodes[node.Children[i]], node.Children[i]); err != nil {
			return err
		}
	}

	for _, rule := range vq.rules {
		if rule.MatchNode(node) {
			err := rule.ApplyNode(node)
			if err != nil {
				return err
			}
		} else if rule.IsApplyExpr() {
			err := vq.exploreNode(ctx, rule, node, idx)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (vq *VisitPlan) exploreNode(ctx context.Context, rule VisitPlanRule, node *Node, _ int32) error {
	var err error
	if node.Limit != nil {
		node.Limit, err = rule.ApplyExpr(node.Limit)
		if err != nil {
			return err
		}
	}

	if node.Offset != nil {
		node.Offset, err = rule.ApplyExpr(node.Offset)
		if err != nil {
			return err
		}
	}

	if param := node.IndexReaderParam; param != nil {
		if param.Limit != nil {
			param.Limit, err = rule.ApplyExpr(param.Limit)
			if err != nil {
				return err
			}
		}
		for i := range param.OrderBy {
			param.OrderBy[i].Expr, err = rule.ApplyExpr(param.OrderBy[i].Expr)
			if err != nil {
				return err
			}
		}
		if param.DistRange != nil {
			if param.DistRange.LowerBound != nil {
				param.DistRange.LowerBound, err = rule.ApplyExpr(param.DistRange.LowerBound)
				if err != nil {
					return err
				}
			}
			if param.DistRange.UpperBound != nil {
				param.DistRange.UpperBound, err = rule.ApplyExpr(param.DistRange.UpperBound)
				if err != nil {
					return err
				}
			}
		}
	}

	if scan := node.IndexSearchScan; scan != nil {
		if scan.QueryPayload != nil {
			scan.QueryPayload, err = rule.ApplyExpr(scan.QueryPayload)
			if err != nil {
				return err
			}
		}
		if scan.CandidateLimit != nil {
			scan.CandidateLimit, err = rule.ApplyExpr(scan.CandidateLimit)
			if err != nil {
				return err
			}
		}
		for i := range scan.AlgoExprs {
			scan.AlgoExprs[i], err = rule.ApplyExpr(scan.AlgoExprs[i])
			if err != nil {
				return err
			}
		}
		for i := range scan.PreFilters {
			scan.PreFilters[i], err = rule.ApplyExpr(scan.PreFilters[i])
			if err != nil {
				return err
			}
		}
		if scan.DistanceRange != nil {
			if scan.DistanceRange.LowerBound != nil {
				scan.DistanceRange.LowerBound, err = rule.ApplyExpr(scan.DistanceRange.LowerBound)
				if err != nil {
					return err
				}
			}
			if scan.DistanceRange.UpperBound != nil {
				scan.DistanceRange.UpperBound, err = rule.ApplyExpr(scan.DistanceRange.UpperBound)
				if err != nil {
					return err
				}
			}
		}
	}

	for i := range node.OnList {
		node.OnList[i], err = rule.ApplyExpr(node.OnList[i])
		if err != nil {
			return err
		}
	}

	for i := range node.DedupKeyExprs {
		node.DedupKeyExprs[i], err = rule.ApplyExpr(node.DedupKeyExprs[i])
		if err != nil {
			return err
		}
	}
	if node.PreInsertUkCtx != nil {
		for _, exprs := range node.PreInsertUkCtx.KeyDiagnosticExprs {
			for i := range exprs.GetList() {
				exprs.List[i], err = rule.ApplyExpr(exprs.List[i])
				if err != nil {
					return err
				}
			}
		}
	}

	for i := range node.FilterList {
		node.FilterList[i], err = rule.ApplyExpr(node.FilterList[i])
		if err != nil {
			return err
		}
	}

	for i := range node.AggList {
		node.AggList[i], err = rule.ApplyExpr(node.AggList[i])
		if err != nil {
			return err
		}
	}

	for i := range node.GroupBy {
		node.GroupBy[i], err = rule.ApplyExpr(node.GroupBy[i])
		if err != nil {
			return err
		}
	}

	for i := range node.PhysicalEqualityKeyList {
		node.PhysicalEqualityKeyList[i], err = rule.ApplyExpr(node.PhysicalEqualityKeyList[i])
		if err != nil {
			return err
		}
	}

	for i := range node.OrderBy {
		node.OrderBy[i].Expr, err = rule.ApplyExpr(node.OrderBy[i].Expr)
		if err != nil {
			return err
		}
	}

	for i := range node.TimeWindowPartitionBy {
		node.TimeWindowPartitionBy[i], err = rule.ApplyExpr(node.TimeWindowPartitionBy[i])
		if err != nil {
			return err
		}
	}

	if node.GapFillStart != nil {
		node.GapFillStart, err = rule.ApplyExpr(node.GapFillStart)
		if err != nil {
			return err
		}
	}

	if node.GapFillEnd != nil {
		node.GapFillEnd, err = rule.ApplyExpr(node.GapFillEnd)
		if err != nil {
			return err
		}
	}

	for i := range node.BlockFilterList {
		node.BlockFilterList[i], err = rule.ApplyExpr(node.BlockFilterList[i])
		if err != nil {
			return err
		}
	}

	// LockRows is evaluated by LOCK_OP before the writer consumes the row
	// batch. Prepared DML predicates can place a parameter-derived primary-key
	// expression here; it must receive the same execute-time coercion as the
	// scan filter or the lock path can still run the stale strict cast.
	for _, target := range node.LockTargets {
		if target == nil {
			continue
		}
		if normalizer, ok := rule.(interface {
			NormalizePreparedLockRows(*Expr, plan.Type) (*Expr, error)
		}); ok {
			if target.LockRows != nil {
				target.LockRows, err = rule.ApplyExpr(target.LockRows)
				if err != nil {
					return err
				}
				rewrittenLockRows := target.LockRows
				target.LockRows, err = normalizer.NormalizePreparedLockRows(
					rewrittenLockRows, target.PrimaryColTyp)
				if err != nil {
					return err
				}
			}
		} else if target.LockRows != nil {
			target.LockRows, err = rule.ApplyExpr(target.LockRows)
			if err != nil {
				return err
			}
		}
	}

	for i := range node.OnUpdateExprs {
		node.OnUpdateExprs[i], err = rule.ApplyExpr(node.OnUpdateExprs[i])
		if err != nil {
			return err
		}
	}

	for i := range node.TblFuncExprList {
		node.TblFuncExprList[i], err = rule.ApplyExpr(node.TblFuncExprList[i])
		if err != nil {
			return err
		}
	}

	for i := range node.WinSpecList {
		node.WinSpecList[i], err = rule.ApplyExpr(node.WinSpecList[i])
		if err != nil {
			return err
		}
	}

	typ := types.New(types.T_varchar, 65000, 0)
	toTyp := makePlan2Type(&typ)
	targetTyp := &plan.Expr{
		Typ: toTyp,
		Expr: &plan.Expr_T{
			T: &plan.TargetType{},
		},
	}

	applyAndResetType := func(e *Expr) (*Expr, error) {
		preserveAssignmentCast := false
		if preserver, ok := rule.(interface {
			PreserveAssignmentCast(*Expr) bool
		}); ok {
			preserveAssignmentCast = preserver.PreserveAssignmentCast(e)
		}
		oldType := e.Typ
		e, err = rule.ApplyExpr(e)
		if err != nil {
			return nil, err
		}
		// Some prepared DML expressions are the positional values consumed by
		// the write operator.  A runtime specialization may replace nested
		// parameters in those expressions, but it must not rebuild the outer
		// assignment cast: that cast carries the target-column layout and SQL
		// mode semantics for the write path.
		if preserveAssignmentCast {
			return e, nil
		}
		// This visitor owns type restoration, not assignment semantics.  A
		// same-physical-type TIME or constrained TINYTEXT expression can still
		// require an assignment cast at the writer boundary, but adding it to an
		// unchanged intermediate projection breaks operators such as JOIN whose
		// result list is a positional column mapping.  The binder already owns the
		// real DML assignment cast; only restore a type changed by the visit rule.
		if makeTypeByPlan2Expr(e).Eq(makeTypeByPlan2Type(oldType)) {
			return e, nil
		}
		if (oldType.Id == int32(types.T_float32) || oldType.Id == int32(types.T_float64)) && (e.Typ.Id == int32(types.T_decimal64) || e.Typ.Id == int32(types.T_decimal128)) {
			e, err = forceCastExpr2(ctx, e, typ, targetTyp)
			if err != nil {
				return nil, err
			}
		}
		return forceAssignmentCastExpr(ctx, e, oldType)
	}

	if node.RowsetData != nil {
		for i := range node.RowsetData.Cols {
			for j := range node.RowsetData.Cols[i].Data {
				node.RowsetData.Cols[i].Data[j].Expr, err = applyAndResetType(node.RowsetData.Cols[i].Data[j].Expr)
				if err != nil {
					return err
				}
			}
		}
	}

	if node.DedupJoinCtx != nil {
		for i := range node.DedupJoinCtx.UpdateColExprList {
			node.DedupJoinCtx.UpdateColExprList[i], err = applyAndResetType(node.DedupJoinCtx.UpdateColExprList[i])
			if err != nil {
				return err
			}
		}
	}

	if ctx := node.OdkuOverlayCtx; ctx != nil {
		for i := range ctx.UpdateColExprList {
			ctx.UpdateColExprList[i], err = applyAndResetType(ctx.UpdateColExprList[i])
			if err != nil {
				return err
			}
		}
		if ctx.InputPkIdentityExpr != nil {
			ctx.InputPkIdentityExpr, err = rule.ApplyExpr(ctx.InputPkIdentityExpr)
			if err != nil {
				return err
			}
		}
		if ctx.BasePkIdentityExpr != nil {
			ctx.BasePkIdentityExpr, err = rule.ApplyExpr(ctx.BasePkIdentityExpr)
			if err != nil {
				return err
			}
		}
		for i := range ctx.UpdateRowChecks {
			ctx.UpdateRowChecks[i], err = rule.ApplyExpr(ctx.UpdateRowChecks[i])
			if err != nil {
				return err
			}
		}
		for i := range ctx.BasePkDiagnosticExprs {
			ctx.BasePkDiagnosticExprs[i], err = rule.ApplyExpr(ctx.BasePkDiagnosticExprs[i])
			if err != nil {
				return err
			}
		}
		for _, u := range ctx.UniqueIndexes {
			if u == nil {
				continue
			}
			if u.InputKeyExpr != nil {
				u.InputKeyExpr, err = rule.ApplyExpr(u.InputKeyExpr)
				if err != nil {
					return err
				}
			}
			if u.CurrentKeyExpr != nil {
				u.CurrentKeyExpr, err = rule.ApplyExpr(u.CurrentKeyExpr)
				if err != nil {
					return err
				}
			}
			for i := range u.DiagnosticExprs {
				u.DiagnosticExprs[i], err = rule.ApplyExpr(u.DiagnosticExprs[i])
				if err != nil {
					return err
				}
			}
		}
	}

	for i := range node.ProjectList {
		if vq.isUpdatePlan {
			node.ProjectList[i], err = applyAndResetType(node.ProjectList[i])

		} else {
			node.ProjectList[i], err = rule.ApplyExpr(node.ProjectList[i])

		}
		if err != nil {
			return err
		}
	}

	return nil
}

func (vq *VisitPlan) Visit(ctx context.Context) error {
	switch pl := vq.plan.Plan.(type) {
	case *Plan_Query:
		qry := pl.Query
		vq.isUpdatePlan = (pl.Query.StmtType == plan.Query_UPDATE)

		if len(qry.Steps) == 0 {
			return nil
		}

		for _, step := range qry.Steps {
			err := vq.visitNode(ctx, qry, qry.Nodes[step], step)
			if err != nil {
				return err
			}
		}

	default:
		// do nothing

	}

	return nil
}

// visitMissingNodeExprs applies expression rules to node fields that VisitPlan
// does not currently cover. Keeping this pass separate makes callers safe both
// before and after those fields are added to the generic visitor: parameter
// collection is map-backed, and ordinal normalization tracks seen ParamRefs.
func visitMissingNodeExprs(
	qry *Query,
	roots []int32,
	rules []VisitPlanRule,
) error {
	visited := make(map[int32]struct{})
	var visitNode func(int32) error
	visitNode = func(nodeID int32) error {
		if _, ok := visited[nodeID]; ok {
			return nil
		}
		if nodeID < 0 || int(nodeID) >= len(qry.Nodes) {
			return moerr.NewInternalErrorNoCtx("invalid query node id")
		}
		visited[nodeID] = struct{}{}
		node := qry.Nodes[nodeID]
		for _, child := range node.Children {
			if err := visitNode(child); err != nil {
				return err
			}
		}
		for _, rule := range rules {
			if !rule.IsApplyExpr() {
				continue
			}
			for i := range node.GroupBy {
				var err error
				node.GroupBy[i], err = rule.ApplyExpr(node.GroupBy[i])
				if err != nil {
					return err
				}
			}
			for i := range node.PhysicalEqualityKeyList {
				var err error
				node.PhysicalEqualityKeyList[i], err = rule.ApplyExpr(node.PhysicalEqualityKeyList[i])
				if err != nil {
					return err
				}
			}
			for i := range node.AggList {
				var err error
				node.AggList[i], err = rule.ApplyExpr(node.AggList[i])
				if err != nil {
					return err
				}
			}
			for i := range node.WinSpecList {
				var err error
				node.WinSpecList[i], err = rule.ApplyExpr(node.WinSpecList[i])
				if err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, root := range roots {
		if err := visitNode(root); err != nil {
			return err
		}
	}
	return nil
}
