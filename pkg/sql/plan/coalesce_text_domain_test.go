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
	"context"
	"fmt"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// mixedCoalesce is binary-typed (an IMPLICIT binary cast ties with the text
// column and binary wins) but returns n_name's text value when it is not null.
const mixedCoalesce = "coalesce(n_name, cast(n_comment as varbinary))"

func buildTextDomainPlan(t *testing.T, sql string) *planpb.Plan {
	t.Helper()
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)
	bound, err := BuildPlan(NewMockCompilerContext(false, newPlanTestProcess(t)), stmt, false, nil)
	require.NoError(t, err)
	return bound
}

func rootProjection(t *testing.T, bound *planpb.Plan) []*planpb.Expr {
	t.Helper()
	query := bound.GetQuery()
	require.NotEmpty(t, query.Steps)
	return query.Nodes[query.Steps[0]].ProjectList
}

func findConsumer(expr *planpb.Expr, name string) *planpb.Expr {
	if expr == nil {
		return nil
	}
	if funcName(expr) == name {
		return expr
	}
	for _, arg := range expr.GetF().GetArgs() {
		if found := findConsumer(arg, name); found != nil {
			return found
		}
	}
	return nil
}

func TestCoalesceTextDomainProjectedBlobSliceHexMetadata(t *testing.T) {
	const blob = "coalesce(n_name, cast(n_comment as binary))"
	const scalar = "(select " + blob + " from nation where n_nationkey = 1 limit 1)"
	project := func(source string, depth int) string {
		for i := 0; i < depth; i++ {
			source = "select x from (" + source + ") d"
		}
		return " from (" + source + ") d"
	}
	mixed := "select " + blob + " x from nation"
	binary := "select cast(n_comment as binary(20)) x from nation"
	for _, slice := range []string{"left(%s, 1)", "right(%s, 1)", "substring(%s, 1, 1)", "substr(%s, 1, 1)", "mid(%s, 1, 1)"} {
		t.Run(slice, func(t *testing.T) {
			for _, tc := range []struct {
				input, from string
				width       int32
			}{
				{scalar, "", 8},
				{"x", project(mixed, 0), 8},
				{"x", project(mixed, 7), 8},
				{"x", project(mixed, 8), 8},
				{"x", project(mixed, 12), 8},
				{"(select x" + project(mixed, 8) + " limit 1)", "", 8},
				{"cast(" + scalar + " as binary(20))", "", 2},
				{"cast(x as binary(20))", project(mixed, 8), 2},
				{"x", project(mixed+" limit 3", 0), 2},
				{"x", project(mixed+" limit 3", 8), 2},
				{"x", project(binary, 8), 2},
				{"coalesce(x, cast(X'FF' as binary))", project(mixed, 0), 8},
				{"coalesce(cast(X'FF' as binary), lower(x))", project(mixed, 8), 8},
				{"coalesce(coalesce(lower(x), cast(X'FE' as binary)), cast(X'FF' as binary))", project(mixed, 8), 8},
				{"coalesce(" + scalar + ", cast(X'FF' as binary))", "", 8},
				{"coalesce(lower(x), cast(X'FF' as binary))", project(mixed+" limit 3", 8), 2},
				{"coalesce(cast(x as binary(20)), cast(X'FF' as binary))", project(mixed, 8), 2},
				{"coalesce(x, cast(X'FF' as binary))", project(binary, 8), 2},
				{"coalesce(x, cast(uuid() as binary))", project(mixed, 0), 8},
			} {
				sql := "select hex(" + fmt.Sprintf(slice, tc.input) + ")" + tc.from
				result := rootProjection(t, buildTextDomainPlan(t, sql))[0]
				require.Equal(t, int32(types.T_varchar), result.Typ.Id, sql)
				require.Equal(t, tc.width, result.Typ.Width, sql)
			}
		})
	}
}

func TestCoalesceTextDomainSharedProjectionMemo(t *testing.T) {
	const depth = 32
	blob := types.T_blob.ToType()
	typ := makePlan2Type(&blob)
	builder := &QueryBuilder{qry: &planpb.Query{}, tag2NodeID: make(map[int32]int32)}
	binder := &baseBinder{sysCtx: t.Context(), builder: builder}
	addProject := func(value *Expr) *Expr {
		nodeID := int32(len(builder.qry.Nodes))
		tag := nodeID + 1
		builder.tag2NodeID[tag] = nodeID
		builder.qry.Nodes = append(builder.qry.Nodes, &Node{NodeType: planpb.Node_PROJECT, ProjectList: []*Expr{value}})
		return GetColExpr(typ, tag, 0)
	}
	coalesce := func(left, right *Expr) *Expr {
		expr, err := BindFuncExprImplByPlanExpr(t.Context(), "coalesce", []*Expr{left, right})
		require.NoError(t, err)
		require.Len(t, expr.GetF().Args, 2)
		return expr
	}

	physical := GetColExpr(typ, 0, 0)
	shared := physical
	for i := 0; i < depth; i++ {
		shared = addProject(coalesce(shared, DeepCopyExpr(shared)))
	}
	visiting := make(map[projectedCoalesceRef]bool)
	memo := make(map[projectedCoalesceRef]bool)
	require.False(t, binder.projectedMixedCoalesce(shared, visiting, memo))
	require.Len(t, memo, depth, "one completed result per unique projection")
	require.Empty(t, visiting)

	mixed := rootProjection(t, buildTextDomainPlan(t,
		"select coalesce(n_name, cast(n_comment as binary)) from nation"))[0]
	require.True(t, isStaticBinaryString(mixed))
	limited := addProject(mixed)
	nodeID := builder.tag2NodeID[limited.GetCol().RelPos]
	builder.qry.Nodes[nodeID].Limit = makePlan2Int64ConstExprWithType(1)
	scalar := &Expr{Typ: typ, Expr: &planpb.Expr_Sub{Sub: &planpb.SubqueryRef{
		Typ: planpb.SubqueryRef_SCALAR, NodeId: nodeID,
	}}}
	require.False(t, binder.projectedMixedCoalesce(limited, visiting, memo))
	require.True(t, binder.projectedMixedCoalesce(scalar, visiting, memo))
	require.True(t, binder.projectedMixedCoalesce(scalar, visiting, memo))
	require.False(t, binder.projectedMixedCoalesce(limited, visiting, memo))

	cycle := addProject(nil)
	builder.qry.Nodes[builder.tag2NodeID[cycle.GetCol().RelPos]].ProjectList[0] = coalesce(cycle, physical)
	require.False(t, binder.projectedMixedCoalesce(cycle, visiting, memo))
	require.Empty(t, visiting)
}

func TestCoalesceTextDomainLeavesOtherPlansUnchanged(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
	}{
		{"text coalesce", "select char_length(coalesce(n_name, n_comment)) from nation"},
		{"binary coalesce", "select char_length(coalesce(cast(n_name as varbinary), cast(n_comment as varbinary))) from nation"},
		{"non-consumer", "select hex(" + mixedCoalesce + ") from nation"},
		{"byte-wise consumer", "select locate('a', " + mixedCoalesce + ") from nation"},
		{"materialized derived table", "select char_length(x) from (select " + mixedCoalesce + " x from nation limit 3) d"},
		{"materialized blob column", "select left(x, 1) from (select coalesce(n_name, cast(n_comment as binary)) x from nation limit 3) d"},
		{"volatile argument", "select char_length(coalesce(n_name, cast(uuid() as varbinary))) from nation"},
		{"volatile blob argument", "select left(coalesce(n_name, cast(uuid() as binary)), 1) from nation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			projection := rootProjection(t, buildTextDomainPlan(t, tc.sql))
			require.Nil(t, findConsumer(projection[0], "case"), projection[0].String())
		})
	}
}

func TestConditionalBinaryLiteralCoercibility(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		binary    bool
		probe     string
	}{
		// A binary literal is COERCIBLE and loses to an IMPLICIT text column.
		{"IF binary literal", "select reverse(if(n_nationkey > 0, n_name, _binary '')) from nation", false, ""},
		{"CASE hex literal", "select reverse(case when n_nationkey > 0 then n_name else X'ff' end) from nation", false, ""},
		{"COALESCE bit literal", "select reverse(coalesce(n_name, b'01100001')) from nation", false, ""},
		{"IFNULL binary literal", "select reverse(ifnull(n_name, _binary '')) from nation", false, ""},
		// Binary wins a tie, and an explicit CAST is IMPLICIT.
		{"binary cast ties", "select reverse(if(n_nationkey > 0, n_name, cast('' as binary(4)))) from nation", true, ""},
		{"binary column ties", "select hex(" + mixedCoalesce + ") from nation", true, "hex"},
		{"literal tie", "select reverse(if(n_nationkey > 0, 'abc', _binary '')) from nation", true, ""},
		{"explicit binary collation", "select reverse(if(n_nationkey > 0, n_name, _binary '' collate `binary`)) from nation", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := tc.probe
			if probe == "" {
				probe = "reverse"
			}
			reverse := findPlanFunctionExpr(buildTextDomainPlan(t, tc.sql), probe)
			require.NotNil(t, reverse)
			require.Equal(t, tc.binary, isStaticBinaryString(reverse.GetF().Args[0]), reverse.String())
		})
	}
}

func TestStringDerivationRank(t *testing.T) {
	varchar := types.T_varchar.ToType()
	column := &planpb.Expr{Typ: makePlan2Type(&varchar), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
	param := &planpb.Expr{Typ: makePlan2Type(&varchar), Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 1}}}
	null := makePlan2NullConstExprWithType()
	number := makePlan2Int64ConstExprWithType(1)
	cast := func(source *planpb.Expr, explicit bool) *planpb.Expr {
		return &planpb.Expr{
			Typ: makePlan2Type(&varchar),
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func:               &planpb.ObjectRef{ObjName: "cast"},
				Args:               []*planpb.Expr{source, {Typ: makePlan2Type(&varchar), Expr: &planpb.Expr_T{T: &planpb.TargetType{}}}},
				SyntaxExplicitCast: explicit,
			}},
		}
	}
	lower := &planpb.Expr{
		Typ:  makePlan2Type(&varchar),
		Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "lower"}, Args: []*planpb.Expr{param}}},
	}
	explicitCollation := DeepCopyExpr(column)
	explicitCollation.Typ.CollationCoercibility, explicitCollation.Typ.CollationCoercibilitySet = 0, true

	require.Equal(t, uint32(2), stringDerivationRank(column))
	require.Equal(t, uint32(4), stringDerivationRank(param))
	require.Equal(t, uint32(0), stringDerivationRank(explicitCollation))
	require.Equal(t, uint32(2), stringDerivationRank(cast(param, true)))
	require.Equal(t, uint32(4), stringDerivationRank(cast(param, false)))
	require.Equal(t, uint32(6), stringDerivationRank(cast(null, false)))
	require.Equal(t, uint32(5), stringDerivationRank(cast(number, false)))
	require.Equal(t, uint32(2), stringDerivationRank(cast(column, false)))
	require.Equal(t, uint32(4), stringDerivationRank(lower))
}

func TestSelectedTextProjection(t *testing.T) {
	const blob = "coalesce(n_name,cast(n_comment as binary))"
	for _, tc := range []struct {
		sql       string
		randCalls int
	}{
		{"select hex(left((select " + blob + " from nation where n_nationkey=1 limit 1),1))", 0},
		{"select hex(x),hex(left(x,1)),char_length(x) from (select repeat(" + blob + ",if(rand()<0.5,0,1)) x from nation)d", 1},
	} {
		bound := buildTextDomainPlan(t, tc.sql)
		data, err := bound.Marshal()
		require.NoError(t, err)
		var decoded planpb.Plan
		require.NoError(t, decoded.Unmarshal(data))
		q := decoded.GetQuery()
		root := q.Nodes[q.Steps[0]]
		slice := root.ProjectList[tc.randCalls]
		require.Equal(t, int32(8), slice.Typ.Width)
		left := slice.GetF().Args[0]
		require.Equal(t, "left", funcName(left))
		require.Equal(t, int32(types.T_blob), left.Typ.Id)
		src := left.GetF().Args[0]
		require.NotNil(t, src.GetCol())
		mask := src.GetPreparedNumeric().GetStringDomainSource()
		require.NotNil(t, mask)
		require.Equal(t, int32(types.T_bool), mask.Typ.Id)
		require.NotNil(t, mask.GetCol())
		masks, calls := 0, 0
		var walk func(int32)
		walk = func(id int32) {
			n := q.Nodes[id]
			for j, e := range n.ProjectList {
				if findConsumer(e, "rand") != nil {
					calls++
				}
				if c := function.TextRowsSlot(e); c != nil && e.GetLit() != nil {
					masks++
					require.Less(t, int(c.ColPos), j)
					require.Equal(t, int32(types.T_bool), e.Typ.Id)
					require.NotNil(t, e.GetLit())
				}
			}
			for _, child := range n.Children {
				walk(child)
			}
		}
		walk(q.Steps[0])
		require.Equal(t, 1, masks)
		require.Equal(t, tc.randCalls, calls)
	}
}

func TestSelectedTextLinearPlans(t *testing.T) {
	for _, tc := range []struct{ name, seed, step string }{
		{"pad", "n_name", "rpad(" + mixedCoalesce + ",5,%s)"},
		{"length", "1", "char_length(left(" + mixedCoalesce + ",%s))"},
		{"reverse", mixedCoalesce, "coalesce(reverse(%s),cast(n_comment as varbinary))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expr := tc.seed
			var previous, size int
			for depth := 1; depth <= 30; depth++ {
				expr = fmt.Sprintf(tc.step, expr)
				if depth%10 != 0 {
					continue
				}
				bound := buildTextDomainPlan(t, "select "+expr+" from nation")
				root := rootProjection(t, bound)[0]
				require.Nil(t, findConsumer(root, "case"))
				next := bound.ProtoSize()
				if depth == 30 {
					require.LessOrEqual(t, next-size, size-previous+256)
				}
				previous, size = size, next
			}
		})
	}
}

func TestPreparedTextRowsRegexp(t *testing.T) {
	const sql = "prepare selected_rows from 'select hex(x),char_length(x),regexp_instr(cast(x as binary(8)),?) " +
		"from (select repeat(" + mixedCoalesce + ",if(rand()<0.5,0,1)) x from nation)d'"
	prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
	require.NoError(t, err)
	cached := prepared.GetDcl().GetPrepare().Plan
	snapshot := proto.Clone(cached)
	for _, oid := range []types.T{types.T_varbinary, types.T_varchar, types.T_varbinary} {
		value := ParamValue{Value: "a", IsBin: oid == types.T_varbinary, IsBinaryProtocol: true,
			RuntimeType: oid.ToType(), HasRuntimeType: true}
		bound, _, err := FillValuesOfParamsInPlanWithSpecialization(t.Context(), cached, []any{value})
		if oid == types.T_varchar {
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCharacterSetMismatch), "%v", err)
			continue
		}
		require.NoError(t, err)
		arg := findPlanFunctionExpr(bound, "char_length").GetF().Args[0]
		require.NotNil(t, arg.GetCol())
		require.NotNil(t, function.TextRowsSlot(arg))
		typ, _, _, err := preparedExecutionExprType(t.Context(), arg, nil)
		require.NoError(t, err)
		require.Equal(t, types.StringDomainBinary, types.StaticStringDomain(typ))
		cast := findPlanFunctionExpr(bound, "regexp_instr").GetF().Args[0]
		require.True(t, regexpBinaryCastOperand(cast))
		require.Equal(t, int32(8), regexpDeclaredStringType(cast).Width)
	}
	require.True(t, proto.Equal(snapshot, cached))
}

func TestTextRowsSlotPreservesWitness(t *testing.T) {
	cast := &Expr{Typ: Type{Id: int32(types.T_binary), Width: 8}, Expr: &planpb.Expr_F{F: &planpb.Function{
		Func: &planpb.ObjectRef{ObjName: "cast"}, SyntaxExplicitCast: true, Args: []*Expr{makePlan2StringConstExprWithType("abc")},
	}}}
	ref := GetColExpr(types.T_blob.ToType().PlanType(), 0, 0)
	witness := stringDomainSourceWitness(cast, possibleStringDomainBinary)
	ensurePreparedNumericMetadata(ref).StringDomainSource = witness
	require.True(t, regexpBinaryCastOperand(ref))
	bindTextRowsSlot(ref, 3)
	bindTextRowsSlot(ref, 3)
	data, err := ref.Marshal()
	require.NoError(t, err)
	var decoded Expr
	require.NoError(t, decoded.Unmarshal(data))
	require.Equal(t, int32(3), function.TextRowsSlot(&decoded).ColPos)
	require.True(t, proto.Equal(witness, stringDomainWitness(&decoded)))
	require.True(t, regexpBinaryCastOperand(&decoded))
	require.Equal(t, int32(8), regexpDeclaredStringType(&decoded).Width)
	typ, _, _, err := preparedExecutionExprType(t.Context(), &decoded, nil)
	require.NoError(t, err)
	require.Equal(t, types.T_binary, typ.Oid)
}

func TestTextRowsWindowPassthrough(t *testing.T) {
	proc := newPlanTestProcess(t)
	mp := proc.Mp()
	input := batch.NewWithSize(3)
	input.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2, 3}, nil, mp)
	input.Vecs[1] = testutil.MakeVarcharVector([]string{"中a", "", ""}, []uint64{1, 2}, mp)
	input.Vecs[2] = testutil.MakeVarcharVector([]string{"xy", "中a", ""}, []uint64{2}, mp)
	input.SetRowCount(3)
	t.Cleanup(func() { input.Clean(mp) })
	project := func(n *Node, in *batch.Batch) *batch.Batch {
		t.Helper()
		execs, _, err := colexec.NewProjectionExecutors(proc, n.ProjectList, nil)
		require.NoError(t, err)
		out := batch.NewWithSize(len(execs))
		out.SetRowCount(in.RowCount())
		for i, e := range execs {
			t.Cleanup(e.Free)
			out.Vecs[i], err = e.Eval(proc, []*batch.Batch{in}, nil)
			require.NoError(t, err)
		}
		return out
	}
	for _, extra := range []string{"", ",row_number() over(order by k)"} {
		sql := "select k,hex(x),char_length(x),hex(left(x,1))" + extra + " from (select n_nationkey k," + mixedCoalesce + " x from nation)d"
		q := buildTextDomainPlan(t, sql).GetQuery()
		root := q.Nodes[q.Steps[0]]
		child := q.Nodes[root.Children[0]]
		var projected *batch.Batch
		if extra == "" {
			projected = project(child, input)
		} else {
			require.Equal(t, planpb.Node_WINDOW, child.NodeType)
			rows := project(q.Nodes[child.Children[0]], input)
			// For this ordered input k is exactly ROW_NUMBER. Append it
			// where WINDOW writes its result, after all input columns.
			rows.Vecs = append(rows.Vecs, input.Vecs[0])
			projected = project(child, rows)
		}
		out := project(root, projected)
		require.Equal(t, []int64{2, 4}, vector.MustFixedColWithTypeCheck[int64](out.Vecs[2])[:2], sql)
		for i, first := range []string{"E4B8AD", "E4"} {
			require.Equal(t, "E4B8AD61", out.Vecs[1].GetStringAt(i))
			require.Equal(t, first, out.Vecs[3].GetStringAt(i))
		}
		for _, v := range out.Vecs[1:4] {
			require.True(t, v.IsNull(2))
		}
		if extra != "" {
			require.Equal(t, []int64{1, 2, 3}, vector.MustFixedColWithTypeCheck[int64](out.Vecs[4]))
		}
	}
}

func TestTextRowsWindowSpecs(t *testing.T) {
	const from = " from (select n_nationkey k," + mixedCoalesce + " x from nation)d"
	q := buildTextDomainPlan(t, "select k,hex(x),char_length(x),"+
		"max(char_length(x)) over(partition by char_length(x) order by char_length(x))"+from).GetQuery()
	root := q.Nodes[q.Steps[0]]
	win := q.Nodes[root.Children[0]]
	require.Equal(t, planpb.Node_WINDOW, win.NodeType)
	input := q.Nodes[win.Children[0]]
	spec := win.WinSpecList[0].GetW()
	for _, expr := range []*Expr{spec.WindowFunc, spec.PartitionBy[0], spec.OrderBy[0].Expr} {
		consumer := findConsumer(expr, "char_length")
		require.NotNil(t, consumer)
		slot := function.TextRowsSlot(consumer.GetF().Args[0])
		require.NotNil(t, slot)
		require.Equal(t, int32(types.T_bool), input.ProjectList[slot.ColPos].Typ.Id)
	}

	// Simple column keys enable window fusion. Both results must move
	// together when the outer CHAR_LENGTH widens the window input.
	const w = " over(partition by k order by k rows unbounded preceding)"
	q = buildTextDomainPlan(t, "select k,hex(x),char_length(x),min(k)"+w+",max(k)"+w+from).GetQuery()
	root = q.Nodes[q.Steps[0]]
	win = q.Nodes[root.Children[0]]
	require.Equal(t, planpb.Node_WINDOW, win.NodeType)
	require.Len(t, win.WinSpecList, 2)
	input = q.Nodes[win.Children[0]]
	require.Len(t, input.ProjectList, 3)
	for i := range win.WinSpecList {
		result := win.ProjectList[2+i].GetCol()
		require.Equal(t, int32(-1), result.RelPos)
		require.Equal(t, int32(len(input.ProjectList)+i), result.ColPos)
	}
}

func TestTextRowsSingletonGroup(t *testing.T) {
	for _, tc := range []struct {
		where  string
		single bool
	}{
		{"", false},
		{" where n_regionkey = 1", false},
		{" where n_nationkey = 1", true},
		{" where 1 = n_nationkey", true},
	} {
		const blob = "coalesce(n_name,cast(n_comment as binary))"
		sub := "(select " + blob + " from nation" + tc.where + " group by " + blob + ")"
		bound := buildTextDomainPlan(t, "select hex(left("+sub+",1))")
		root := rootProjection(t, bound)[0]
		q := bound.GetQuery()
		require.Equal(t, !tc.single, planSubtreeHasNodeType(q, q.Steps[0], planpb.Node_AGG), sub)
		if tc.single {
			require.NotNil(t, findConsumer(root, "coalesce"))
			require.Equal(t, int32(8), root.Typ.Width)
		} else {
			require.Nil(t, findConsumer(root, "coalesce"))
			require.Equal(t, int32(2), root.Typ.Width)
		}
	}
}

func TestTextRowsSingletonTemporalGroup(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	cols := mock.ctxt.tables["nation"].Cols
	cols[0].Typ = Type{Id: int32(types.T_datetime), Scale: 6, NotNullable: true}
	cols[3].Typ = types.New(types.T_varbinary, 16, 0).PlanType()
	const ts = "cast('2024-01-01 00:00:00' as timestamp(0))"
	const value = "coalesce(n_name,n_comment)"
	for _, predicate := range []string{"n_nationkey = " + ts, ts + " = n_nationkey"} {
		sql := "select char_length((select " + value + " from nation where " + predicate + " group by " + value + "))"
		bound, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		q := bound.GetQuery()
		require.True(t, planSubtreeHasNodeType(q, q.Steps[0], planpb.Node_AGG), sql)
	}
}

func TestScalarGroupHasSingleInputRow(t *testing.T) {
	integer := Type{Id: int32(types.T_int32), NotNullable: true}
	dt := Type{Id: int32(types.T_datetime), Scale: 6, NotNullable: true}
	raw := Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetBinary), NotNullable: true}
	folded := Type{Id: int32(types.T_varchar), Charset: uint32(types.CharsetUTF8), NotNullable: true}
	const tag = 10
	// Model the resolved operands, including comparisons that keep both
	// operands directly typed instead of introducing a cast on the column.
	eq := func(pos int32, column, peer Type, reverse bool) *Expr {
		args := []*Expr{GetColExpr(column, tag, pos), {Typ: peer, Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: pos}}}}
		if reverse {
			args[0], args[1] = args[1], args[0]
		}
		return &Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "="}, Args: args}}}
	}
	for _, tc := range []struct {
		name                 string
		stored, column, peer Type
		want                 bool
	}{
		{"same datetime precision", dt, dt, dt, true},
		{"different temporal kinds", dt, dt, Type{Id: int32(types.T_timestamp), Scale: 6}, false},
		{"different temporal precision", dt, dt, Type{Id: int32(types.T_datetime)}, false},
		{"integer and double", integer, integer, types.T_float64.ToType().PlanType(), false},
		{"raw bytes", raw, raw, raw, true},
		{"folding comparison", raw, raw, folded, false},
		{"changed key type", integer, dt, dt, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := &TableDef{TableType: catalog.SystemOrdinaryRel, Cols: []*planpb.ColDef{
				{Name: "a", Typ: integer, Default: &planpb.Default{}},
				{Name: "b", Typ: tc.stored, Default: &planpb.Default{}},
			}}
			scan := &Node{NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{tag}, TableDef: table}
			builder := &QueryBuilder{qry: &Query{Nodes: []*Node{scan}}}
			scope := &BindContext{fullGroupByInputReady: true, bindings: []*Binding{{tag: tag, nodeId: 0}}}
			parts := []string{"a", "b"}
			for _, primary := range []bool{true, false} {
				if primary {
					table.Pkey = &planpb.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: parts}
				} else {
					table.Pkey = nil
					table.Indexes = []*planpb.IndexDef{{Unique: true, TableExist: true, IndexTableName: "idx", Parts: parts}}
				}
				for _, reverse := range []bool{false, true} {
					scope.whereFilters = []*Expr{eq(1, tc.column, tc.peer, reverse)}
					require.False(t, builder.scalarGroupHasSingleInputRow(scope))
					scope.whereFilters = append(scope.whereFilters, eq(0, integer, integer, !reverse))
					require.Equal(t, tc.want, builder.scalarGroupHasSingleInputRow(scope), "primary=%t reversed=%t", primary, reverse)
				}
			}
		})
	}
}
