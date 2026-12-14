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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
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

// requireTextBranch checks a distributed consumer: a CASE whose first branch
// applies the consumer to a text-typed argument.
func requireTextBranch(t *testing.T, expr *planpb.Expr, consumer string) {
	t.Helper()
	require.Equal(t, "case", funcName(expr), expr.String())
	branch := expr.GetF().Args[1]
	found := findConsumer(branch, consumer)
	require.NotNil(t, found, branch.String())
	require.True(t, isStaticTextString(found.GetF().Args[0]), found.String())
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

func TestCoalesceTextDomainScalarRefVolatility(t *testing.T) {
	scalar := &planpb.Expr{Expr: &planpb.Expr_Sub{Sub: &planpb.SubqueryRef{Typ: planpb.SubqueryRef_SCALAR}}}
	exists := &planpb.Expr{Expr: &planpb.Expr_Sub{Sub: &planpb.SubqueryRef{Typ: planpb.SubqueryRef_EXISTS}}}
	dependent := &planpb.Expr{Expr: &planpb.Expr_Dependent{Dependent: &planpb.DependentExpr{ProgramId: 1}}}

	require.True(t, ContainsVolatileFunction(scalar))
	require.False(t, containsVolatileFunctionWithScalarRefs(scalar, false, true))
	require.True(t, containsVolatileFunctionWithScalarRefs(exists, false, true))
	require.True(t, containsVolatileFunctionWithScalarRefs(dependent, false, true))
}

func TestCoalesceTextDomainDistributesConsumers(t *testing.T) {
	for _, tc := range []struct {
		name, sql, consumer string
	}{
		{"direct", "select char_length(" + mixedCoalesce + ") from nation", "char_length"},
		{"forwarded through reverse", "select char_length(reverse(" + mixedCoalesce + ")) from nation", "char_length"},
		{"forwarded through nullif", "select char_length(nullif(" + mixedCoalesce + ", '')) from nation", "char_length"},
		{"left", "select hex(left(" + mixedCoalesce + ", 1)) from nation", "left"},
		{"lpad consumes but does not forward", "select char_length(lpad(" + mixedCoalesce + ", 3, 'z')) from nation", "lpad"},
		{"nested coalesce", "select char_length(coalesce(reverse(" + mixedCoalesce + "), '')) from nation", "char_length"},
		{"merged derived table", "select char_length(x) from (select " + mixedCoalesce + " x from nation) d", "char_length"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			projection := rootProjection(t, buildTextDomainPlan(t, tc.sql))
			expr := projection[0]
			if funcName(expr) != "case" {
				// The distributed consumer sits under a non-consumer such as HEX.
				expr = findConsumer(expr, "case")
			}
			require.NotNil(t, expr)
			requireTextBranch(t, expr, tc.consumer)
		})
	}
}

func TestCoalesceTextDomainThroughProjectColumn(t *testing.T) {
	// A flattened scalar subquery keeps its projection in its own Project, so
	// the consumer reads the value through a column of that Project.
	bound := buildTextDomainPlan(t,
		"select char_length((select "+mixedCoalesce+" from nation where n_nationkey = 1 limit 1))")
	consumer := rootProjection(t, bound)[0]
	require.Equal(t, "case", funcName(consumer), consumer.String())
	text := consumer.GetF().Args[1].GetF().Args[0]
	require.NotNil(t, text.GetCol(), text.String())
	require.True(t, isStaticTextString(text), text.String())
}

func TestCoalesceTextDomainDistributesLeftWithBlobBranch(t *testing.T) {
	bound := buildTextDomainPlan(t, "select left(coalesce(n_name, cast(n_comment as binary)), 1) from nation")
	expr := rootProjection(t, bound)[0]
	requireTextBranch(t, expr, "left")
	require.Equal(t, int32(types.T_blob), expr.Typ.Id)
	require.True(t, isStaticBinaryString(expr))

	binaryBranch := findConsumer(expr.GetF().Args[2], "left")
	require.NotNil(t, binaryBranch)
	require.True(t, isStaticBinaryString(binaryBranch.GetF().Args[0]), binaryBranch.String())
}

func TestCoalesceTextDomainDistributesLeftThroughBlobProjectColumn(t *testing.T) {
	bound := buildTextDomainPlan(t,
		"select left((select coalesce(n_name, cast(n_comment as binary)) from nation where n_nationkey = 1 limit 1), 1)")
	expr := rootProjection(t, bound)[0]
	requireTextBranch(t, expr, "left")
	require.Equal(t, int32(types.T_blob), expr.Typ.Id)

	textBranch := findConsumer(expr.GetF().Args[1], "left")
	require.NotNil(t, textBranch.GetF().Args[0].GetCol())
	binaryBranch := findConsumer(expr.GetF().Args[2], "left")
	require.NotNil(t, binaryBranch)
	require.True(t, isStaticBinaryString(binaryBranch.GetF().Args[0]), binaryBranch.String())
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
				{"coalesce(x, cast(uuid() as binary))", project(mixed, 0), 2},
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
		require.Len(t, binaryCoalesceArgs(expr), 2)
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
	require.True(t, isMixedDomainCoalesce(mixed))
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

func TestMixedDomainCoalesceRecognition(t *testing.T) {
	text := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
	binary := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varbinary)}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 1}}}
	coalesce := func(typ types.T, args ...*planpb.Expr) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(typ)},
			Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "coalesce"}, Args: args}},
		}
	}
	require.True(t, isMixedDomainCoalesce(coalesce(types.T_varbinary, text, binary)))
	require.False(t, isMixedDomainCoalesce(coalesce(types.T_varbinary, binary, binary)))
	require.False(t, isMixedDomainCoalesce(coalesce(types.T_varchar, text, text)))
	require.True(t, isMixedDomainCoalesce(coalesce(types.T_varbinary, coalesce(types.T_varbinary, text, binary), binary)))
	require.Nil(t, reachMixedDomainCoalesce(text))
	require.Nil(t, reachColumn(&planpb.Expr{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{}}}))
	require.True(t, sameValueShape(text, DeepCopyExpr(text)))
	require.False(t, sameValueShape(text, binary))
	require.False(t, sameValueShape(text, nil))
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
