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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type equalityBoundContext struct {
	CompilerContext
	rows             uint64
	total            uint64
	calls            int
	value            string
	observed         *statsinfo.StatsInfo
	statsCache       *StatsCache
	statsCalls       int
	resolveCalls     int
	cachedIndex      *plan.TableDef
	prefixCandidates uint64
	prefixTotal      uint64
	prefixCalls      int
}

func (c *equalityBoundContext) BorrowCachedIndexTable(_ *plan.TableDef, _ string) (*plan.TableDef, *BorrowedTable, bool) {
	if c.cachedIndex == nil {
		return nil, nil, false
	}
	return c.cachedIndex, &BorrowedTable{}, true
}

func (c *equalityBoundContext) BoundEqualityRows(_ *plan.TableDef, _ *plan.ColDef, value []byte, _ types.Type) (uint64, uint64) {
	c.calls++
	c.value = string(value)
	return c.rows, c.total
}

func (c *equalityBoundContext) GetStatsCache() *StatsCache {
	if c.statsCache == nil {
		c.statsCache = NewStatsCache()
	}
	return c.statsCache
}

func (c *equalityBoundContext) Stats(obj *plan.ObjectRef, _ *plan.Snapshot) (*statsinfo.StatsInfo, error) {
	c.statsCalls++
	if obj != nil && obj.Obj > 0 {
		c.GetStatsCache().Set(uint64(obj.Obj), c.observed)
	}
	return c.observed, nil
}

func (c *equalityBoundContext) ResolveIndexTableByRef(ref *plan.ObjectRef, tblName string, snapshot *plan.Snapshot, output *TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	c.resolveCalls++
	obj, def, err := c.CompilerContext.ResolveIndexTableByRef(ref, tblName, snapshot, output)
	if output != nil && output.Borrow == nil {
		output.Borrow = &BorrowedTable{}
	}
	return obj, def, err
}

func (c *equalityBoundContext) ObserveIndexPrefixRows(_ *BorrowedTable, _ []byte, _ types.Type, _ *statsinfo.StatsInfo, _ *int) (uint64, uint64, bool) {
	c.prefixCalls++
	if c.prefixTotal == 0 {
		return 0, 0, false
	}
	return c.prefixCandidates, c.prefixTotal, true
}

func newEqualityObservation(rows uint64, blocks int64) *statsinfo.StatsInfo {
	return &statsinfo.StatsInfo{TableCnt: float64(rows), BlockNumber: blocks}
}

func TestIndexedEqualityUsesOnlyCheapObservedBounds(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_varchar)}
	node := &plan.Node{
		ObjRef:      &plan.ObjectRef{Obj: 100001},
		BindingTags: []int32{1},
		TableDef: &plan.TableDef{TblId: 100001, TableType: catalog.SystemOrdinaryRel,
			Cols:          []*plan.ColDef{{Name: "group_id", Typ: typ}, {Name: "other", Typ: typ}},
			Indexes:       []*plan.IndexDef{{TableExist: true, Parts: []string{"group_id", "other"}}},
			Name2ColIndex: map[string]int32{"group_id": 0, "other": 1},
		},
	}
	eq := func(col int32) *plan.Expr {
		constant := makePlan2StringConstExprWithType("rare")
		constant.Typ = typ
		column := GetColExpr(typ, 1, col)
		column.GetCol().Name = node.TableDef.Cols[col].Name
		return &plan.Expr{Selectivity: 0.5, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "="},
			Args: []*plan.Expr{column, constant},
		}}}
	}
	proc := testutil.NewProcess(t)
	mock := NewMockCompilerContext(true, proc)
	mock.SetContext(proc.Ctx)
	ctx := &equalityBoundContext{CompilerContext: mock, rows: 8000, total: 100000}
	builder := &QueryBuilder{compCtx: ctx}
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(1), 100000))
	require.Zero(t, ctx.calls)
	node.TableDef.Name2ColIndex["group_id"] = 1
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 100000))
	require.Zero(t, ctx.calls)
	node.TableDef.Name2ColIndex["group_id"] = 0
	node.TableDef.Cols[0].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 100000))
	require.Zero(t, ctx.calls, "byte zone maps cannot observe Unicode equality")
	node.TableDef.Cols[0].Typ = typ
	node.TableDef.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"group_id:3"}`
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 100000))
	require.Zero(t, ctx.calls)
	node.TableDef.Indexes[0].IndexAlgoParams = ""
	node.TableDef.Pkey = &plan.PrimaryKeyDef{PkeyColName: "other", Names: []string{"other"}}
	node.FilterList = []*plan.Expr{eq(0), eq(1)}
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, node.FilterList[0], 100000))
	require.Zero(t, ctx.calls)
	node.FilterList = nil
	node.TableDef.Pkey = nil
	expr := eq(0)
	require.Equal(t, 0.08, builder.tightenIndexedEquality(node, expr, 100000))
	require.Equal(t, 0.08, builder.tightenIndexedEquality(node, expr, 100000))
	require.Equal(t, 1, ctx.calls, "recalculation must reuse the observation")
	require.Equal(t, "rare", ctx.value)

	ctx.rows = 90000
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 1000000), "snapshot coverage limits the effect of stale table size")
	ctx.rows = 100000
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 1000000), "stale table size alone must not tighten the estimate")
	ctx.rows, ctx.total = 0, 0
	for range 5 {
		require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 100000))
	}
	require.Equal(t, equalityRowBoundAttempts, ctx.calls)
	require.Zero(t, ctx.statsCalls, "cheap equality bounds must not fetch stats")
}
