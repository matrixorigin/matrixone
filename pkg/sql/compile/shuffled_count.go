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

package compile

import (
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
)

// fuseShuffledCount replaces DISTINCT(keys, x) followed immediately by
// GROUP BY keys COUNT(x) on the same worker. Each worker still receives the
// same rows. It now interns keys once and checks (group ID, x) in the fixed
// DISTINCT index, instead of saving and hashing wide strings a second time.
// Only values cross workers. The final count of a worker is exactly one
// ordinary COUNT partial (countDef's non-null int64), including zero for a
// group of NULL arguments. MergeGroup therefore keeps the original COUNT.
func (c *Compile) fuseShuffledCount(n, child *plan.Node, s *Scope, partial *group.Group) bool {
	if child.NodeType != plan.Node_AGG || len(partial.Aggs) != 1 ||
		len(c.cnList) != 1 || c.addr == "" || c.cnList[0].Addr != c.addr || c.isPrepare ||
		s.IsEnd || s.IsRemote || s.HasPartialResults || s.NodeInfo.Mcpu <= 1 || s.NodeInfo.Addr != c.addr ||
		n.SpillMem != 0 || child.SpillMem != 0 || child.Limit != nil || child.Offset != nil ||
		len(child.FilterList) != 0 || len(child.OrderBy) != 0 || len(child.AggList) != 0 ||
		child.ExtraOptions != "" || n.ExtraOptions != "" || !isIdentityGroupByProjection(child) ||
		len(n.PhysicalEqualityKeyList) != 0 || len(child.PhysicalEqualityKeyList) != 0 ||
		len(partial.GroupByHashKey) != 0 || partial.ProducesGroupingSets() {
		return false
	}
	count := &partial.Aggs[0]
	if count.GetAggID() != aggexec.AggIdOfCountColumn || count.IsDistinct() ||
		len(count.GetExtraConfig()) != 0 || len(count.GetArgExpressions()) != 1 {
		return false
	}
	d, ok := s.RootOp.(*group.Group)
	k := len(partial.GroupBy)
	if !ok || !d.NeedEval || d.NumChildren() != 1 || len(d.Aggs) != 0 || len(d.GroupBy) != k+1 ||
		!slices.Equal(d.GroupBy, child.GroupBy) || !slices.Equal(d.ProjectList, child.ProjectList) ||
		d.MembershipThreshold != 0 || d.ProducesGroupingSets() || len(d.GroupByHashKey) != 0 ||
		d.SortRollup || d.SpillMem != 0 || d.LocalAutoSpillShares != 0 {
		return false
	}
	route, ok := d.GetChildren(0).(*shuffle.Shuffle)
	arg := d.GroupBy[k]
	if !ok || route.ShuffleExpr != nil || route.GroupInputCols != 0 ||
		arg.GetCol() == nil || route.ShuffleColIdx != arg.GetCol().ColPos ||
		!types.T(arg.Typ.Id).IsInteger() || types.T(arg.Typ.Id).FixedLength() > 8 ||
		!shuffledCountColumn(count.GetArgExpressions()[0], arg, k) {
		return false
	}

	// Favor large, weakly reducing tuple sets with many values per key.
	// An AGG's cost is input + output. For strongly reducing DISTINCTs
	// the second pass already handles few rows.
	tuples, groups := child.Stats.GetOutcnt(), finalMergeGroupBound(n)
	if !(tuples >= 1<<20 && tuples*3 >= child.Stats.GetCost() && groups >= 1024 && tuples >= 8*groups) ||
		math.IsInf(tuples, 0) || c.pn.GetQuery() == nil || queryMayProduceGroupingSentinels(c.pn.GetQuery()) {
		return false
	}
	wide := false
	for i, key := range partial.GroupBy {
		if !shuffledCountColumn(key, d.GroupBy[i], i) {
			return false
		}
		typ := types.T(key.Typ.Id)
		if typ == types.T_char || typ == types.T_varchar {
			if key.Typ.Charset > 255 || types.IsUnicodeCollation(uint8(key.Typ.Charset)) {
				return false
			}
			wide = true
		} else if !typ.IsInteger() {
			return false
		}
	}
	if !wide {
		return false
	}
	d.GroupBy = d.GroupBy[:k:k]
	d.GroupingFlag = partial.GroupingFlag
	d.ProjectList = nil
	d.Aggs = []aggexec.AggFuncExecExpression{
		aggexec.MakeAggFunctionExpression(aggexec.AggIdOfCountColumn, true, []*plan.Expr{arg}, nil),
	}
	return true
}

func shuffledCountColumn(out, in *plan.Expr, pos int) bool {
	col := out.GetCol()
	return col != nil && col.RelPos == 0 && col.ColPos == int32(pos) &&
		in.GetCol() != nil && in.GetCol().RelPos == 0 && in.GetCol().ColPos >= 0 &&
		out.Typ.Id == in.Typ.Id && out.Typ.Width == in.Typ.Width && out.Typ.Scale == in.Typ.Scale &&
		out.Typ.NotNullable == in.Typ.NotNullable && out.Typ.Charset == in.Typ.Charset &&
		out.Typ.CollationVersion == in.Typ.CollationVersion && !out.Typ.PadSpace && !in.Typ.PadSpace
}
