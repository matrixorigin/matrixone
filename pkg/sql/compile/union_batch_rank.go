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

package compile

import (
	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Before the UNION fan-in, discard only rows with K strictly better witnesses
// inside the same group and batch. The regular exact global reducer remains.
// Eager evaluation here requires a total projection: don't change errors,
// row demand, or observable order. No remote pipeline encoding of the hint.
func (c *Compile) unionBatchRank(step int32, n *plan.Node, nodes []*plan.Node, demand bool) *partition.BatchRankSpec {
	if n == nil || demand || c.isPrepare || c.IsTpQuery() || len(c.cnList) != 1 || c.cnList[0].Addr != c.addr || c.effectiveNCPU() < 2 ||
		!n.PartitionTopNWithTies || n.Offset != nil || n.Limit.GetLit().GetU64Val() == 0 ||
		n.PartitionByCount != 1 || len(n.OrderBy) != 2 || n.OrderBy[0].GetExpr() == nil || n.OrderBy[1].GetExpr() == nil ||
		len(n.Children) != 1 || !c.canCompileParallelUnionAllProjection(step, n.Children[0], nodes, false) {
		return nil
	}
	group, order := n.OrderBy[0].Expr, n.OrderBy[1].Expr
	input := nodes[n.Children[0]].ProjectList
	fixed := func(oid types.T) bool {
		return oid.IsInteger() || oid.IsDecimal() || (types.Type{Oid: oid}).IsTemporal()
	}
	encoding := func(t plan.Type) bool {
		return (t.Charset == uint32(types.CharsetLegacy) || t.Charset == uint32(types.CharsetUTF8)) &&
			t.CollationVersion == 0 && !t.CollationMergeConflict
	}
	if order.GetCol() == nil || !fixed(types.T(order.Typ.Id)) || !parallelUnionProjectionExprIsTotal(order, input) || !encoding(group.Typ) {
		return nil
	}
	spec := &partition.BatchRankSpec{OrderCol: int(order.GetCol().ColPos)}
	if k := group.GetCol(); k != nil {
		if !(fixed(types.T(group.Typ.Id)) || types.T(group.Typ.Id) == types.T_varchar) || !parallelUnionProjectionExprIsTotal(group, input) {
			return nil
		}
		spec.GroupCol = int(k.ColPos)
		return spec
	}
	// Binder CHAR padding conversion: reject ordinary casts, narrowing,
	// transcoding conflicts, and any projection that might fail or have effects.
	f := group.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != "cast" || len(f.Args) != 2 || f.Args[0].GetCol() == nil ||
		f.Args[1].GetT() == nil || !parallelUnionProjectionExprIsTotal(f.Args[0], input) || !proto.Equal(&f.Args[1].Typ, &group.Typ) {
		return nil
	}
	id, overload := function.DecodeOverloadID(f.Func.Obj)
	a, b := f.Args[0].Typ, group.Typ
	if id != function.CAST || overload != 2 || types.T(a.Id) != types.T_char || types.T(b.Id) != types.T_varchar ||
		a.Width <= 0 || b.Width < a.Width || a.Scale != b.Scale || !encoding(a) {
		return nil
	}
	spec.GroupCol, spec.ComparisonCharCast = int(f.Args[0].GetCol().ColPos), true
	return spec
}
