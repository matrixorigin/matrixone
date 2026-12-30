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
	"encoding/hex"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func groupedNumericFunctions(p *planpb.Plan, name string) []*planpb.Expr {
	var found []*planpb.Expr
	for _, n := range p.GetQuery().Nodes {
		for _, list := range [][]*planpb.Expr{n.ProjectList, n.FilterList, n.OnList, n.GroupBy, n.AggList, n.WinSpecList} {
			for _, expr := range list {
				walkPlanExpr(expr, func(e *planpb.Expr) {
					if f := e.GetF(); f != nil && f.Func.GetObjName() == name {
						found = append(found, e)
					}
				})
			}
		}
	}
	return found
}

func TestGroupedMySQLSpecialNumericContexts(t *testing.T) {
	for _, tc := range []struct {
		name, query, fn string
		want            bool
	}{
		{"enum", "select e + 0 from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"set", "select s + 0 from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"enum cast", "select cast(e as signed) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"set cast", "select cast(s as unsigned) from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"enum decimal cast", "select cast(e as decimal(10,2)) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"row-level cast", "select cast(e as signed) from enum_order_t", moEnumDisplayToIndexFun, false},
		{"derived", "select d.e + 0 from (select e from enum_order_t group by e) d", moEnumDisplayToIndexFun, true},
		{"cte", "with c as (select e from enum_order_t group by e) select e + 0 from c", moEnumDisplayToIndexFun, true},
		{"having", "select e from enum_order_t group by e having e + 0 > 1", moEnumDisplayToIndexFun, true},
		{"enum numeric comparison", "select e = 1 from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"set numeric comparison", "select s < 2 from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"numeric in", "select e in (1,2) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"numeric in null", "select e in (1,null) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"numeric not in null", "select s not in (1,null) from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"numeric no-FROM enum scalar", "select (select e)+0 from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"numeric no-FROM set scalar", "select (select s)+0 from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"distinct singleton enum", "select (select distinct e)+0 from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"distinct singleton set", "select (select distinct s)+0 from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"implicit row", "select (select e from dual)+0 from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"positive limit", "select (select s limit 1)+0 from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"one-row derived table", "select (select e from (select 1) t)+0 from enum_order_t group by e", moEnumDisplayToIndexFun, false},
		{"filtered scalar", "select (select e where id>1)+0 from enum_order_t group by id,e", moEnumDisplayToIndexFun, false},
		{"cast no-FROM enum scalar", "select cast((select e) as signed) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"lexical no-FROM enum scalar", "select concat((select e), '') from enum_order_t group by e", moEnumDisplayToIndexFun, false},
		{"correlated enum", "select (select e+0) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"correlated set", "select (select s+0) from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"nested correlated enum", "select (select (select e+0)) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"correlated projected enum", "select (select 1 in (select enum_order_t.e)) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"correlated projected set", "select (select 1 in (select enum_order_t.s)) from enum_order_t group by s", moSetCastValueToIndexFun, true},
		{"correlated explicit char", "select (select cast(e as char)+0) from enum_order_t group by e", moEnumDisplayToIndexFun, false},
		{"left subquery", "select e in (select 1) from enum_order_t group by e", moEnumDisplayToIndexFun, true},
		{"right subquery", "select 1 in (select e from enum_order_t group by e)", moEnumDisplayToIndexFun, true},
		{"quantified", "select 1 = any (select e from enum_order_t group by e)", moEnumDisplayToIndexFun, true},
		{"row-level", "select e + 0 from enum_order_t", moEnumDisplayToIndexFun, false},
		{"numeric group key", "select e + 0 from enum_order_t group by e + 0", moEnumDisplayToIndexFun, false},
		{"explicit char", "select cast(e as char) + 0 from enum_order_t group by e", moEnumDisplayToIndexFun, false},
		{"mixed in", "select e in ('low', 1) from enum_order_t group by e", moEnumDisplayToIndexFun, false},
		{"mixed in null", "select e in ('low', 1, null) from enum_order_t group by e", moEnumDisplayToIndexFun, false},
		{"all null in", "select e in (null, null) from enum_order_t group by e", moEnumDisplayToIndexFun, false},
		{"ambiguous", "select e + 0 from enum_duplicate_t group by e", moEnumDisplayToIndexFun, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newMySQLSpecialOrderMock(), t, tc.query)
			require.NoError(t, err)
			found := groupedNumericFunctions(p, tc.fn)
			if !tc.want {
				require.Empty(t, found)
				return
			}
			require.NotEmpty(t, found)
			if tc.fn == moEnumDisplayToIndexFun {
				_, overload := planfunction.DecodeOverloadID(found[0].GetF().Func.Obj)
				require.Zero(t, overload)
				require.Len(t, found[0].GetF().Args, 3)
			}
		})
	}
}

func TestGroupByEnumWithEmptyMemberUsesOneOrdinalKey(t *testing.T) {
	for _, labels := range [][]string{{"A", "a", ""}, {"", "a,b"}, {""}} {
		domain, encoding, err := types.EncodeEnumMembers(labels)
		require.NoError(t, err)
		mock := newMySQLSpecialOrderMock()
		typ := &mock.ctxt.tables["enum_order_t"].Cols[1].Typ
		typ.Enumvalues, typ.EnumEncoding, typ.EnumCollation = domain, encoding, types.EnumCollationUTF8Bin

		groupKey := func(sql string, keyCount int) (*planpb.Plan, *planpb.Expr) {
			t.Helper()
			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			var keys []*planpb.Expr
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == planpb.Node_AGG {
					keys = append(keys, node.GroupBy...)
				}
			}
			require.Len(t, keys, keyCount)
			return p, keys[0]
		}
		p, key := groupKey("select e as k, e+0, count(*) from enum_order_t group by k having e+0 >= 0 order by k", 1)
		require.NotNil(t, key.GetCol())
		require.Equal(t, *typ, key.Typ)
		require.Empty(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun))
		requireSingleSortKeyType(t, p, types.T_enum)

		// The text result keeps its visible value and groups by a PAD SPACE key.
		_, key = groupKey("select concat(e,''),count(*) from enum_order_t group by concat(e,'')", 2)
		require.True(t, types.T(key.Typ.Id).IsMySQLString())
	}
}

func TestScalarMemberResultTypes(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  types.T
	}{
		{"select (select distinct e from enum_order_t)", types.T_varchar},
		{"select (select distinct s from enum_order_t)", types.T_varchar},
		{"select (select e from enum_order_t) + 0", types.T_float64},
		{"select (select distinct s from enum_order_t) + 0", types.T_float64},
		{"select (select e from enum_order_t) + (select s from enum_order_t)", types.T_float64},
		{"select (select (select e from enum_order_t)) + 0", types.T_float64},
		{"select case when (select s from enum_order_t) then 1 else 0 end", types.T_int64},
		{"select not (select distinct s from enum_order_t)", types.T_bool},
		{"select not (select 0)", types.T_bool},
		{"select not exists (select e from enum_order_t)", types.T_bool},
	} {
		t.Run(tc.query, func(t *testing.T) {
			p, err := runOneStmt(newMySQLSpecialOrderMock(), t, tc.query)
			require.NoError(t, err)
			cols := GetResultColumnsFromPlan(p)
			require.Len(t, cols, 1)
			require.Equal(t, tc.want, types.T(cols[0].Typ.Id))
			require.Empty(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun))
			require.Empty(t, groupedNumericFunctions(p, moSetCastValueToIndexFun))
		})
	}
}

func TestSingletonMemberFilter(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	one := makePlan2Int64ConstExprWithType(1)
	predicate, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{one, DeepCopyExpr(one)})
	require.NoError(t, err)
	require.True(t, builder.singletonFilterTrue(predicate))
	require.NotNil(t, predicate.GetF(), "probing a predicate must not fold the original plan")

	// A cached value may differ when the prepared statement is executed again.
	predicate.GetF().Args[0].GetLit().Src = &Expr{Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}}
	require.False(t, builder.singletonFilterTrue(predicate))
	require.False(t, builder.singletonFilterTrue(makePlan2NullConstExprWithType()))
	require.False(t, builder.singletonFilterTrue(makePlan2BoolConstExprWithType(false)))
}

func TestScalarMemberComparisonDomain(t *testing.T) {
	for _, tc := range []struct {
		predicate string
		exact     bool
	}{
		{"id=(select e from enum_order_t)", true},
		{"(select distinct s from enum_order_t)<=>id", true},
		{"id>=(select e from enum_order_t)", true},
		{"id=(select (select e from enum_order_t))", true},
		{"id=(select e from enum_order_t)+0", false},
		{"v=(select e from enum_order_t)", false},
		{"id in (select e from enum_order_t)", false},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			p, err := runOneStmt(newMySQLSpecialOrderMock(), t, "select id from enum_order_t where "+tc.predicate)
			require.NoError(t, err)
			var exact int
			for _, cast := range groupedNumericFunctions(p, "cast") {
				if cast.GetF().Func.Obj == planfunction.EncodeOverloadID(planfunction.CAST, planfunction.NumericPrefixCastOverload) {
					exact++
				}
				if tc.exact {
					require.NotEqual(t, types.T_float64, types.T(cast.Typ.Id))
				}
			}
			require.Equal(t, tc.exact, exact > 0)
		})
	}
}

func TestNoFromSpecialScalarInUsesOneRecovery(t *testing.T) {
	for _, op := range []string{"in", "not in"} {
		t.Run(op, func(t *testing.T) {
			query := "select (select e) " + op + " (1,null) from enum_order_t group by e"
			p, err := runOneStmt(newMySQLSpecialOrderMock(), t, query)
			require.NoError(t, err)
			require.Len(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun), 1)

			query = "select (select e) " + op + " (1.5,2,null) from enum_order_t group by e"
			_, err = runOneStmt(newMySQLSpecialOrderMock(), t, query)
			require.ErrorContains(t, err, "numeric scalar IN list needs a proven lossless shared type")
		})
	}
}

func TestCorrelatedSpecialInRejectsUnprovedContracts(t *testing.T) {
	for _, tc := range []struct{ query, want string }{
		{"select (select o.e in (2,'x') from enum_order_t i where i.id=o.id) from enum_order_t o group by o.id,o.e", "correlated special IN comparison requires a proven numeric contract"},
		{"select (select 1 in (o.e,3) from enum_order_t i where i.id=o.id) from enum_order_t o group by o.id,o.e", "correlated special IN comparison requires a proven numeric contract"},
		{"select 2 in ((select o.e),3) from enum_order_t o group by o.e", "numeric scalar IN list needs a proven lossless shared type"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			_, err := runOneStmt(newMySQLSpecialOrderMock(), t, tc.query)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestNoFromSpecialScalarTupleInRecovery(t *testing.T) {
	for _, op := range []string{"in", "not in"} {
		t.Run(op, func(t *testing.T) {
			query := "select ((select e), id) " + op + " ((1,1),(2,2)) from enum_order_t group by e,id"
			p, err := runOneStmt(newMySQLSpecialOrderMock(), t, query)
			require.NoError(t, err)
			require.NotEmpty(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun))

			for _, wrapped := range []string{"cast((select e) as signed)", "(select e)+0", "0+(select e)"} {
				query = "select (" + wrapped + ", id) " + op + " ((1,1),(2,2)) from enum_order_t group by e,id"
				p, err = runOneStmt(newMySQLSpecialOrderMock(), t, query)
				require.NoError(t, err)
				require.NotEmpty(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun))
			}

			query = "select ((select e), id) " + op + " ((1,1)) from enum_order_t group by e,id"
			p, err = runOneStmt(newMySQLSpecialOrderMock(), t, query)
			require.NoError(t, err)
			require.NotEmpty(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun))

			query = "select ((select e), id) " + op + " (('low',1),('mid',2)) from enum_order_t group by e,id"
			p, err = runOneStmt(newMySQLSpecialOrderMock(), t, query)
			require.NoError(t, err)
			require.Empty(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun))

			query = "select ((select e), id) " + op + " ((1,1),(2,2)) from enum_order_t"
			p, err = runOneStmt(newMySQLSpecialOrderMock(), t, query)
			require.NoError(t, err)
			require.Empty(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun))

			// Each right tuple is written once and must keep its own recovery.
			query = "select (id,0) " + op + " ((1,(select e)+0),(2,0)) from enum_order_t group by e,id"
			p, err = runOneStmt(newMySQLSpecialOrderMock(), t, query)
			require.NoError(t, err)
			require.Len(t, groupedNumericFunctions(p, moEnumDisplayToIndexFun), 1)
		})
	}
}

func TestSpecialColumnDisplayPreservesCorrelationDepth(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	ctx := NewBindContext(builder, nil)
	columns := []string{"e", "s"}
	typesForColumns := []*planpb.Type{
		{Id: int32(types.T_enum), Enumvalues: "low,high"},
		{Id: int32(types.T_uint64), Enumvalues: "red,green"},
	}
	binding := NewBinding(9, 0, "", "t", 0, columns, nil, typesForColumns, false, nil)
	for _, name := range columns {
		ctx.bindingByCol[name] = binding
	}
	binder := NewProjectionBinder(builder, ctx, NewHavingBinder(builder, ctx))
	for pos, name := range columns {
		for _, depth := range []int32{0, 1, 2} {
			expr, err := binder.baseBindColRef(tree.NewUnresolvedColName(name), depth, false)
			require.NoError(t, err)
			require.NotNil(t, expr.GetF())
			value := expr.GetF().Args[1]
			if depth == 0 {
				require.NotNil(t, value.GetCol())
				require.Equal(t, int32(9), value.GetCol().RelPos)
				require.Equal(t, int32(pos), value.GetCol().ColPos)
			} else {
				require.NotNil(t, value.GetCorr())
				require.Equal(t, &planpb.CorrColRef{RelPos: 9, ColPos: int32(pos), Depth: depth}, value.GetCorr())
			}
		}
	}
}

func TestGroupedNumericCorrelatedProvenance(t *testing.T) {
	outerType := &planpb.Type{Id: int32(types.T_enum), Enumvalues: "outer,other"}
	innerType := &planpb.Type{Id: int32(types.T_enum), Enumvalues: "inner,other"}
	outer := &BindContext{binder: &ProjectionBinder{}, projectTag: 10, mysqlSpecialOrderTypes: map[int32]*planpb.Type{0: outerType}}
	inner := &BindContext{parent: outer, binder: &ProjectionBinder{}, projectTag: 20, mysqlSpecialOrderTypes: map[int32]*planpb.Type{0: innerType}}
	transparent := &BindContext{parent: inner}
	leaf := &BindContext{parent: transparent}
	corr := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{RelPos: 10, ColPos: 0, Depth: 2}}}

	require.Equal(t, outerType, leaf.mysqlSpecialNumericTypeForExpr(corr))
	recovered, changed, err := new(QueryBuilder).storedMySQLSpecialNumericExpr(context.Background(), leaf, corr)
	require.NoError(t, err)
	require.True(t, changed)
	foundCorr := false
	walkPlanExpr(recovered, func(e *planpb.Expr) {
		if got := e.GetCorr(); got != nil {
			foundCorr = true
			require.Equal(t, corr.GetCorr(), got)
		}
	})
	require.True(t, foundCorr)
	leaf.projects = []*planpb.Expr{corr}
	require.Equal(t, outerType, leaf.mysqlSpecialNumericTypeForProject(0))
	leaf.mysqlSpecialOrderTypes = map[int32]*planpb.Type{0: nil}
	require.Nil(t, leaf.mysqlSpecialNumericTypeForProject(0))

	// A name shadow or an invalid depth must not borrow another scope's domain.
	corr.GetCorr().Depth = 1
	require.Nil(t, leaf.mysqlSpecialNumericTypeForExpr(corr))
	corr.GetCorr().RelPos = 20
	require.Equal(t, innerType, leaf.mysqlSpecialNumericTypeForExpr(corr))
	corr.GetCorr().Depth = 0
	require.Nil(t, leaf.mysqlSpecialNumericTypeForExpr(corr))
	corr.GetCorr().Depth = 3
	require.Nil(t, leaf.mysqlSpecialNumericTypeForExpr(corr))
}

func TestGroupedNumericFramedEnumPlan(t *testing.T) {
	payload, encoding, err := types.EncodeEnumMembers([]string{"a,b", "c"})
	require.NoError(t, err)
	require.Equal(t, uint32(types.EnumEncodingFramed), encoding)
	mock := newMySQLSpecialOrderMock()
	mock.ctxt.tables["enum_order_t"].Cols[1].Typ.Enumvalues = payload
	mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumEncoding = encoding
	p, err := runOneStmt(mock, t, "select e+0 from enum_order_t group by e")
	require.NoError(t, err)
	found := groupedNumericFunctions(p, moEnumDisplayToIndexFun)
	require.NotEmpty(t, found)
	require.Len(t, found[0].GetF().Args, 3)
	_, overload := planfunction.DecodeOverloadID(found[0].GetF().Func.Obj)
	require.Zero(t, overload)
	require.Equal(t, encoding, found[0].Typ.EnumEncoding)
}

func TestGroupedEnumNumericExecution(t *testing.T) {
	for _, domain := range []struct {
		name      string
		members   []string
		collation uint32
	}{
		{"legacy", []string{"2", "red"}, types.EnumCollationLegacy},
		{"framed", []string{"a,b", "red"}, types.EnumCollationLegacy},
		{"binary", []string{"A", "a"}, types.EnumCollationUTF8Bin},
	} {
		t.Run(domain.name, func(t *testing.T) {
			payload, encoding, err := types.EncodeEnumMembers(domain.members)
			require.NoError(t, err)
			typ := &planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, EnumEncoding: encoding, EnumCollation: domain.collation}
			proc := testutil.NewProcess(t)
			t.Cleanup(func() { proc.Free(); require.Zero(t, proc.Mp().CurrNB()) })
			null := makePlan2NullConstExprWithType()
			null.Typ.Id = int32(types.T_varchar)
			for _, tc := range []struct {
				name    string
				display *planpb.Expr
				want    uint16
				isNull  bool
			}{
				{"zero", makePlan2StringConstExprWithType(""), 0, false},
				{"first", makePlan2StringConstExprWithType(domain.members[0]), 1, false},
				{"second", makePlan2StringConstExprWithType(domain.members[1]), 2, false},
				{"null", null, 0, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					expr, err := makeMySQLSpecialNumericValue(context.Background(), tc.display, typ)
					require.NoError(t, err)
					require.Equal(t, encoding, expr.Typ.EnumEncoding)
					raw, err := proto.Marshal(expr)
					require.NoError(t, err)
					var decoded planpb.Expr
					require.NoError(t, proto.Unmarshal(raw, &decoded))
					exec, err := colexec.NewExpressionExecutor(proc, &decoded)
					require.NoError(t, err)
					defer exec.Free()
					out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
					require.NoError(t, err)
					require.Equal(t, tc.isNull, out.GetNulls().Contains(0))
					if !tc.isNull {
						require.Equal(t, types.Enum(tc.want), vector.MustFixedColWithTypeCheck[types.Enum](out)[0])
					}
				})
			}
		})
	}
}

// A subquery may carry hidden projections after its visible result columns.
// Publishing the numeric rewrite must not index or replace those slots.
func TestGroupedNumericSubqueryKeepsHiddenProjection(t *testing.T) {
	display := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 12, 0)
	hidden := MakePlan2Int64ConstExprWithType(42)
	originalResults := []*planpb.Expr{display, hidden}
	subCtx := &BindContext{results: append([]*planpb.Expr(nil), originalResults...), mysqlSpecialOrderTypes: map[int32]*planpb.Type{0: {Id: int32(types.T_enum), Enumvalues: "low,mid"}}}
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false), false, false)
	builder.qry.Nodes = []*planpb.Node{{NodeType: planpb.Node_PROJECT, ProjectList: []*planpb.Expr{display, hidden}}}
	builder.ctxByNode = []*BindContext{subCtx}
	binder := &baseBinder{sysCtx: context.Background(), builder: builder, ctx: &BindContext{}}
	sub := &planpb.Expr{Expr: &planpb.Expr_Sub{Sub: &planpb.SubqueryRef{NodeId: 0, RowSize: 1}}}
	left := MakePlan2Int64ConstExprWithType(1)
	got, err := binder.useStoredMySQLSpecialTypesForSubqueryComparison(left, sub, "=")
	require.NoError(t, err)
	require.Same(t, left, got)
	require.NotSame(t, display, builder.qry.Nodes[0].ProjectList[0])
	require.Same(t, builder.qry.Nodes[0].ProjectList[0], subCtx.results[0])
	require.Same(t, hidden, builder.qry.Nodes[0].ProjectList[1])
	require.Same(t, hidden, subCtx.results[1])
	require.Same(t, display, originalResults[0])
}

// A single result can compare one SET by bitmap and another by label.
// The hidden sort key and the input projections must survive both choices.
func TestSubquerySetComparisonDomainsByPosition(t *testing.T) {
	setType := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "20,10,ABC"}
	raw := GetColExpr(setType, 5, 0)
	display, err := makeEnumOrSetDisplayValue(context.Background(), raw)
	require.NoError(t, err)
	number := MakePlan2Int64ConstExprWithType(1)
	text := makePlan2StringConstExprWithType("20")
	for _, tc := range []struct {
		name    string
		items   []*Expr
		visible int
	}{
		{"label first", []*Expr{text, number}, 0},
		{"label last", []*Expr{number, text}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const orderTag = 12
			original := []*Expr{GetColExpr(setType, orderTag, 2), GetColExpr(setType, orderTag, 3), number}
			subCtx := &BindContext{
				projects:                        []*Expr{display, display, raw, raw},
				results:                         append([]*Expr(nil), original...),
				mysqlSpecialRawProjectPositions: map[int32]int32{0: 2, 1: 3},
			}
			node := &planpb.Node{NodeType: planpb.Node_PROJECT, ProjectList: original}
			builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false), false, false)
			builder.qry.Nodes = []*planpb.Node{node}
			builder.ctxByNode = []*BindContext{subCtx}
			binder := &baseBinder{sysCtx: context.Background(), builder: builder, ctx: &BindContext{}}
			sub := &Expr{Expr: &planpb.Expr_Sub{Sub: &planpb.SubqueryRef{NodeId: 0, RowSize: 2}}}
			left := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: tc.items}}}
			got, err := binder.useStoredMySQLSpecialTypesForSubqueryComparison(left, sub, "=")
			require.NoError(t, err)
			require.Same(t, left, got)
			for _, slots := range [][]*Expr{node.ProjectList, subCtx.results} {
				label := slots[tc.visible]
				require.Equal(t, display.Typ.Id, label.Typ.Id)
				require.Equal(t, int32(orderTag), label.GetCol().RelPos)
				require.Equal(t, int32(tc.visible), label.GetCol().ColPos)
				require.Same(t, original[1-tc.visible], slots[1-tc.visible])
				require.Same(t, number, slots[2])
			}
			require.Equal(t, int32(tc.visible+2), original[tc.visible].GetCol().ColPos)
		})
	}
}

func TestSubqueryMaterializedSetLabel(t *testing.T) {
	domain := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "3,1,"}
	display, err := makeEnumOrSetDisplayValue(context.Background(), GetColExpr(domain, 5, 0))
	require.NoError(t, err)
	ctx := &BindContext{projects: []*Expr{display, display}}
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false), false, false)
	visible := GetColExpr(display.Typ, 12, 1)
	member, err := builder.materializedSetBitmap(visible, domain)
	require.NoError(t, err)
	label := ctx.visibleMemberResult(member, 1)
	require.NotNil(t, label)
	require.Equal(t, visible.GetCol(), label.GetCol())
	require.Equal(t, display.Typ.Id, label.Typ.Id)
	require.Nil(t, ctx.visibleMemberResult(member, 0))

	domain.Enumvalues = "1,3,"
	other, err := builder.materializedSetBitmap(visible, domain)
	require.NoError(t, err)
	require.Nil(t, ctx.visibleMemberResult(other, 1))
}

func TestReleasedEnumDefaultReplay(t *testing.T) {
	// att_default written by the v4.2.9 binary for ENUM('a',...,'j')
	// DEFAULT '010'. Its actual result on that binary is ordinal 8.
	data, err := hex.DecodeString("0a6d0a19084210013a13612c622c632c642c652c662c672c682c692c6a3a500a1c2080808080a0264213636173745f76616c75655f746f5f696e646578121f0a06083d1001201312155a13612c622c632c642c652c662c672c682c692c6a120f0a06083d1001200312055a03303130120527303130271801")
	require.NoError(t, err)
	var released planpb.Default
	require.NoError(t, released.Unmarshal(data))

	const releasedFunctionID = 306
	storedExpr := func(payload, value string, encoding int64, withTag bool) *planpb.Default {
		typ := planpb.Type{Id: int32(types.T_enum), Enumvalues: payload, EnumEncoding: uint32(encoding)}
		args := []*planpb.Expr{makePlan2StringConstExprWithType(payload), makePlan2StringConstExprWithType(value)}
		var overload int32
		if withTag {
			args = append(args, makePlan2Int64ConstExprWithType(encoding))
			overload = 1
		}
		return &planpb.Default{Expr: &planpb.Expr{Typ: typ, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "cast_value_to_index", Obj: planfunction.EncodeOverloadID(releasedFunctionID, overload)},
			Args: args,
		}}}}
	}

	for _, tc := range []struct {
		name   string
		stored *planpb.Default
		want   types.Enum
	}{
		{"4.2.9 persisted octal", &released, 8},
		{"legacy payload resembling framing", storedExpr("2#3:a,b1:c", "b1:c", 0, false), 2},
		{"released framed hexadecimal", storedExpr("2#1:a1:b", "0x2", 1, true), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := &planpb.ColDef{Name: "e", Typ: tc.stored.Expr.Typ, Default: tc.stored}
			loaded, err := getDefaultExpr(t.Context(), col)
			require.NoError(t, err)
			require.NotSame(t, tc.stored.Expr, loaded)
			require.Equal(t, tc.stored.Expr, loaded)
			proc := testutil.NewProcess(t)
			t.Cleanup(func() { proc.Free(); require.Zero(t, proc.Mp().CurrNB()) })
			exec, err := colexec.NewExpressionExecutor(proc, loaded)
			require.NoError(t, err)
			defer exec.Free()
			out, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[types.Enum](out)[0])
		})
	}
}

func TestCompoundMySQLSpecialNumericOrder(t *testing.T) {
	for _, tc := range []struct {
		query, fn string
		want      bool
	}{
		{"select e as x from enum_order_t union all select null order by x+0", moEnumDisplayToIndexFun, false},
		{"select null as x union all select s from enum_order_t order by x+0", moSetCastValueToIndexFun, false},
		{"select e from enum_order_t union all select null order by cast(e as signed)", moEnumDisplayToIndexFun, false},
		{"select e from enum_order_t union all select null order by cast(e as bit(16)) desc limit 1", moEnumDisplayToIndexFun, false},
		{"select e from enum_order_t union all select null order by cast(e as char)+0", moEnumDisplayToIndexFun, false},
		{"select e from enum_order_t union all select null order by length(e)", moEnumDisplayToIndexFun, false},
		{"select cast(e as char) as x from enum_order_t union all select null order by x+0", moEnumDisplayToIndexFun, false},
		{"select e from enum_order_t union all select e from enum_order_t order by e+0", moEnumDisplayToIndexFun, false},
		{"select e from enum_order_t union distinct select null order by e+0", moEnumDisplayToIndexFun, true},
		{"select s from enum_order_t union distinct select null order by s+0", moSetCastValueToIndexFun, true},
		// In a quantified subquery the bare NULL leaves the display as VARCHAR.
		{"select 'a' in (select s from set_empty_member_t union all select null order by s+s desc limit 1)", "concat", true},
		{"select 'same' in (select e from enum_duplicate_t union all select null order by e+e desc limit 1)", "concat", true},
		{"select 'red' in (select s from enum_order_t union all select null order by s+s desc limit 1)", "concat", true},
		{"select 'red' = any (select e from enum_order_t union all select null order by e+e desc limit 1)", "concat", true},
		{"select ('a','red') in (select a.s x,b.s y from set_empty_member_t a cross join enum_order_t b union all select null,null order by x+y desc limit 1)", "concat", true},
		{"select 'red' in (select s from enum_order_t union all select null order by s+0 desc limit 1)", moSetCastValueToIndexFun, false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			p, err := runOneStmt(newMySQLSpecialOrderMock(), t, tc.query)
			require.NoError(t, err)
			require.Equal(t, tc.want, len(groupedNumericFunctions(p, tc.fn)) > 0)
		})
	}
}

func TestCompoundOrderReusesStoredValues(t *testing.T) {
	p, err := runOneStmt(newMySQLSpecialOrderMock(), t,
		"select e,s from enum_order_t union all select null,null order by e+0,s+0,e*2")
	require.NoError(t, err)
	for _, n := range p.GetQuery().Nodes {
		if n.NodeType == planpb.Node_UNION_ALL {
			require.Len(t, n.ProjectList, 4)
			require.Equal(t, types.T_enum, types.T(n.ProjectList[2].Typ.Id))
			require.Equal(t, types.T_uint64, types.T(n.ProjectList[3].Typ.Id))
			require.Empty(t, n.ProjectList[3].Typ.Enumvalues)
			return
		}
	}
	t.Fatal("missing UNION ALL")
}
