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

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type equalityBoundContext struct {
	CompilerContext
	rows        uint64
	total       uint64
	calls       int
	probeLimit  uint64
	frequencies engine.IndexPrefixFrequencies
}

func (c *equalityBoundContext) BoundEqualityRows(_ *plan.TableDef, _ *plan.ColDef, _ *plan.Expr, limit uint64) (uint64, uint64) {
	c.calls++
	c.probeLimit = limit
	return c.rows, c.total
}

func (c *equalityBoundContext) IndexPrefixStats(*plan.TableDef) engine.IndexPrefixFrequencies {
	return c.frequencies
}

func indexPrefixHashForTest(t *testing.T, builder *QueryBuilder, lit *plan.Expr) uint64 {
	t.Helper()
	key, err := bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "serial_full", []*plan.Expr{lit})
	require.NoError(t, err)
	require.NotNil(t, key.GetLit())
	return xxhash.Sum64String(key.GetLit().GetSval())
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
	ctx := &equalityBoundContext{rows: 8000, total: 100000}
	builder := &QueryBuilder{compCtx: ctx}
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(1), 100000))
	require.Zero(t, ctx.calls)
	ambiguous := eq(0)
	node.TableDef.Cols[0].Name = "prefix.group_id"
	node.TableDef.Indexes[0].Parts[0] = "prefix.group_id"
	ambiguous.GetF().Args[0].GetCol().Name = "prefix.group_id"
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, ambiguous, 100000))
	require.Zero(t, ctx.calls)
	node.TableDef.Cols[0].Name = "group_id"
	node.TableDef.Indexes[0].Parts[0] = "group_id"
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

	ctx.rows = 90000
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 1000000), "snapshot coverage limits the effect of stale table size")
	ctx.rows = 100000
	require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 1000000), "stale table size alone must not tighten the estimate")
	ctx.rows, ctx.total = 0, 0
	for range 5 {
		require.Equal(t, 0.5, builder.tightenIndexedEquality(node, eq(0), 100000))
	}
	require.Equal(t, equalityRowBoundAttempts, ctx.calls)

	for _, kind := range []plan.Query_StatementType{plan.Query_SELECT, plan.Query_DELETE, plan.Query_UPDATE} {
		observer := &equalityBoundContext{}
		b := &QueryBuilder{compCtx: observer, qry: &plan.Query{StmtType: kind}}
		b.tightenIndexedEquality(node, eq(0), 100000)
		require.Equal(t, 1, observer.calls)
		if kind == plan.Query_SELECT {
			require.Zero(t, observer.probeLimit)
		} else {
			require.Equal(t, uint64(30000), observer.probeLimit)
		}
	}

}

func TestIndexedEqualityPrefixFrequencyBounds(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_varchar)}
	node := &plan.Node{
		ObjRef:      &plan.ObjectRef{Obj: 100001},
		BindingTags: []int32{1},
		TableDef: &plan.TableDef{
			TblId: 100001, TableType: catalog.SystemOrdinaryRel,
			Cols:          []*plan.ColDef{{Name: "group_id", Typ: typ}, {Name: "other", Typ: typ}},
			Indexes:       []*plan.IndexDef{{TableExist: true, Parts: []string{"group_id", "other"}}},
			Name2ColIndex: map[string]int32{"group_id": 0, "other": 1},
		},
	}
	newExpr := func(value string, reverse bool) *plan.Expr {
		constant := makePlan2StringConstExprWithType(value)
		constant.Typ = typ
		column := GetColExpr(typ, 1, 0)
		column.GetCol().Name = "group_id"
		args := []*plan.Expr{column, constant}
		if reverse {
			args[0], args[1] = args[1], args[0]
		}
		return &plan.Expr{Selectivity: 0.5, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "="}, Args: args,
		}}}
	}

	for _, tc := range []struct {
		name          string
		literal       string
		tableRows     float64
		frequent      map[string]uint64
		maxError      uint64
		metadataRows  uint64
		metadataTotal uint64
		want          float64
		wantCalls     int
		reverse       bool
	}{
		{name: "exact rare bound", literal: "rare", tableRows: 100000, frequent: map[string]uint64{"rare": 8000, "hot": 92000}, want: 0.08},
		{name: "untracked key uses error upper bound", literal: "rare", tableRows: 100000, frequent: map[string]uint64{"hot": 90000}, maxError: 50, want: 0.0005},
		{name: "invalid summary falls back", literal: "rare", tableRows: 100000, frequent: map[string]uint64{"rare": 8000, "hot": 92000}, maxError: 1000, metadataRows: 8000, metadataTotal: 100000, want: 0.08, wantCalls: 1},
		{name: "hot key does not tighten", literal: "hot", tableRows: 100000, frequent: map[string]uint64{"rare": 10000, "hot": 90000}, want: 0.5, wantCalls: 1},
		{name: "smaller stale table size bounds ratio", literal: "rare", tableRows: 50000, frequent: map[string]uint64{"rare": 8000, "hot": 92000}, want: 0.16},
		{name: "reversed literal uses same bound", literal: "rare", tableRows: 100000, frequent: map[string]uint64{"rare": 8000, "hot": 92000}, want: 0.08, reverse: true},
		{name: "missing summary falls back", literal: "rare", tableRows: 100000, metadataRows: 8000, metadataTotal: 100000, want: 0.08, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true)
			ctx := &equalityBoundContext{CompilerContext: mock.CurrentContext(), rows: tc.metadataRows, total: tc.metadataTotal}
			builder := &QueryBuilder{compCtx: ctx}
			rareHash := indexPrefixHashForTest(t, builder, newExpr("rare", false).GetF().Args[1])
			hotHash := indexPrefixHashForTest(t, builder, newExpr("hot", false).GetF().Args[1])
			if tc.frequent != nil {
				frequent := make(map[uint64]uint64, len(tc.frequent))
				for key, count := range tc.frequent {
					hash := rareHash
					if key == "hot" {
						hash = hotHash
					}
					frequent[hash] = count
				}
				ctx.frequencies = engine.IndexPrefixFrequencies{
					"group_id": {Rows: 100000, Frequent: frequent, MaxError: tc.maxError},
				}
			}
			expr := newExpr(tc.literal, tc.reverse)
			require.InDelta(t, tc.want, builder.tightenIndexedEquality(node, expr, tc.tableRows), 1e-12)
			require.InDelta(t, tc.want, builder.tightenIndexedEquality(node, expr, tc.tableRows), 1e-12)
			require.Equal(t, tc.wantCalls, ctx.calls)
		})
	}
}
