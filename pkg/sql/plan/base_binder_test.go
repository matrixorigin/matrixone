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
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestBindDiagnosticCountVariables(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want types.T
	}{
		{"select @@error_count", types.T_uint64},
		{"select @@SESSION.WARNING_COUNT", types.T_uint64},
		{"select @@LOCAL.error_count", types.T_uint64},
		{"select @@error_count + @@warning_count", types.T_uint64},
		{"select @error_count", types.T_text},
		{"select @@sql_mode", types.T_text},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			binder := NewDefaultBinder(t.Context(), nil, nil, plan.Type{}, nil)
			bound, err := binder.BindExpr(ast, 0, false)
			require.NoError(t, err)
			require.Equal(t, int32(tc.want), bound.Typ.Id)
			if tc.want == types.T_uint64 && bound.GetV() != nil {
				require.True(t, bound.GetV().System)
			}
		})
	}
}

func TestSerialExtractBinaryAssignment(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select serial_extract(serial(x'4142'),0 as binary(255))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	require.True(t, valuesExprIsFuncCall(ast))
	require.True(t, valuesExprIsFuncCall(&tree.ParenExpr{Expr: ast}))
	binder := NewDefaultBinder(t.Context(), nil, nil, plan.Type{}, nil)
	bound, err := binder.BindExpr(ast, 0, false)
	require.NoError(t, err)
	target := plan.Type{Id: int32(types.T_binary), Width: 255}
	require.Equal(t, target, bound.Typ)
	assigned, err := forceAssignmentCastExpr(t.Context(), bound, target)
	require.NoError(t, err)
	require.Same(t, bound, assigned)
}

func TestStoredProcedureVariablesUseDeclaredDecimalType(t *testing.T) {
	scopes := []map[string]interface{}{{
		"p1": "10.00",
		"v1": "6.00",
	}}
	declaredType := plan.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}
	typeScopes := []map[string]plan.Type{{
		"p1": declaredType,
		"v1": declaredType,
	}}
	ctx := context.WithValue(context.Background(), defines.VarScopeKey{}, &scopes)
	ctx = context.WithValue(ctx, defines.VarScopeTypeKey{}, &typeScopes)
	ctx = context.WithValue(ctx, defines.InSp{}, true)

	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select v1 > p1", 1)
	require.NoError(t, err)
	defer stmt.Free()

	comparison := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	binder := NewDefaultBinder(ctx, nil, nil, plan.Type{}, nil)
	bound, err := binder.BindExpr(comparison, 0, false)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_bool), bound.Typ.Id)

	args := bound.GetF().Args
	require.Len(t, args, 2)
	for _, arg := range args {
		require.Equal(t, declaredType.Id, arg.Typ.Id)
		require.Equal(t, declaredType.Width, arg.Typ.Width)
		require.Equal(t, declaredType.Scale, arg.Typ.Scale)
		require.Equal(t, "cast", arg.GetF().GetFunc().GetObjName())
		require.NotNil(t, arg.GetF().Args[0].GetV())
	}
}

// TestBindFuncExprImplByPlanExpr_PowAlias tests that "pow" is correctly
// remapped to "power" (line ~1781 in base_binder.go:
// case "pow": name = "power").
func TestBindFuncExprImplByPlanExpr_PowAlias(t *testing.T) {
	ctx := context.Background()

	t.Run("pow with two int args", func(t *testing.T) {
		x := makeInt64ConstPlanExpr(2)
		y := makeInt64ConstPlanExpr(10)
		result, err := BindFuncExprImplByPlanExpr(ctx, "pow", []*plan.Expr{x, y})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f, "result should be a function")
		// "pow" is remapped to "power"
		require.Equal(t, "power", f.Func.GetObjName())
	})

	t.Run("power with two int args", func(t *testing.T) {
		x := makeInt64ConstPlanExpr(3)
		y := makeInt64ConstPlanExpr(4)
		result, err := BindFuncExprImplByPlanExpr(ctx, "power", []*plan.Expr{x, y})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f)
		require.Equal(t, "power", f.Func.GetObjName())
	})
}

func TestIsPositiveIntegerLiteral(t *testing.T) {
	tests := []struct {
		name string
		lit  *plan.Literal
		want bool
	}{
		{"int8 positive", &plan.Literal{Value: &plan.Literal_I8Val{I8Val: 1}}, true},
		{"int8 zero", &plan.Literal{Value: &plan.Literal_I8Val{I8Val: 0}}, false},
		{"int16 positive", &plan.Literal{Value: &plan.Literal_I16Val{I16Val: 1}}, true},
		{"int16 negative", &plan.Literal{Value: &plan.Literal_I16Val{I16Val: -1}}, false},
		{"int32 positive", &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 1}}, true},
		{"int32 zero", &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 0}}, false},
		{"int64 positive", &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}, true},
		{"int64 negative", &plan.Literal{Value: &plan.Literal_I64Val{I64Val: -1}}, false},
		{"uint8 positive", &plan.Literal{Value: &plan.Literal_U8Val{U8Val: 1}}, true},
		{"uint8 zero", &plan.Literal{Value: &plan.Literal_U8Val{U8Val: 0}}, false},
		{"uint16 positive", &plan.Literal{Value: &plan.Literal_U16Val{U16Val: 1}}, true},
		{"uint16 zero", &plan.Literal{Value: &plan.Literal_U16Val{U16Val: 0}}, false},
		{"uint32 positive", &plan.Literal{Value: &plan.Literal_U32Val{U32Val: 1}}, true},
		{"uint32 zero", &plan.Literal{Value: &plan.Literal_U32Val{U32Val: 0}}, false},
		{"uint64 positive", &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 1}}, true},
		{"uint64 zero", &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 0}}, false},
		{"non-integer literal", &plan.Literal{}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isPositiveIntegerLiteral(tc.lit))
		})
	}
}

func TestValidateNthValueArgsRequiresProcessAndTwoArgs(t *testing.T) {
	err := validateNthValueArgs(context.Background(), nil, nil)
	require.Error(t, err)
	require.Equal(t, moerr.ER_WRONG_ARGUMENTS, err.(*moerr.Error).MySQLCode())
}

func TestBindSQLUDFUsesStoredParserMode(t *testing.T) {
	binder := NewDefaultBinder(context.Background(), nil, nil, plan.Type{}, nil)

	t.Run("legacy UDF uses historical pipe concat mode", func(t *testing.T) {
		expr, err := bindFuncExprImplUdf(&binder.baseBinder, "legacy_pipe", &function.Udf{
			Body:     "0 || 1",
			Language: string(tree.SQL),
		}, nil, nil, 0)
		require.NoError(t, err)
		require.Equal(t, "concat", expr.GetF().GetFunc().GetObjName())
	})

	t.Run("stored empty mode keeps logical or semantics", func(t *testing.T) {
		emptyMode := ""
		expr, err := bindFuncExprImplUdf(&binder.baseBinder, "logical_or", &function.Udf{
			Body:     "0 || 1",
			Language: string(tree.SQL),
			SQLMode:  &emptyMode,
		}, nil, nil, 0)
		require.NoError(t, err)
		require.Equal(t, "or", expr.GetF().GetFunc().GetObjName())
	})
}

type sqlUdfMockCompilerContext struct {
	*MockCompilerContext
}

func (c *sqlUdfMockCompilerContext) ResolveUdf(name string, _ []*plan.Expr) (*function.Udf, error) {
	switch name {
	case "f_identity":
		return &function.Udf{Body: "$1", Language: string(tree.SQL)}, nil
	case "f_constant_query":
		return &function.Udf{Body: "select 3", Language: string(tree.SQL)}, nil
	case "f_discard":
		return &function.Udf{Body: "1", Language: string(tree.SQL)}, nil
	case "f_lookup":
		return &function.Udf{
			Body:     "select n_regionkey from nation where n_nationkey = $1",
			Language: string(tree.SQL),
		}, nil
	case "f_upper_select":
		return &function.Udf{
			Body:     "SELECT $1 + 1",
			Language: string(tree.SQL),
		}, nil
	case "f_upper_select_string":
		return &function.Udf{
			Body:     "$1 = 'SELECT'",
			Language: string(tree.SQL),
		}, nil
	case "f_keep_second":
		return &function.Udf{Body: "$2", Language: string(tree.SQL)}, nil
	case "f_ansi_quotes":
		mode := "ANSI_QUOTES"
		return &function.Udf{
			Body:     `select 1 from (select 1) as "a\" where $1 = 2`,
			Language: string(tree.SQL),
			SQLMode:  &mode,
		}, nil
	case "f_ansi":
		mode := "ANSI"
		return &function.Udf{
			Body:     `select 1 from (select 1) as "a\" where $1 = 2`,
			Language: string(tree.SQL),
			SQLMode:  &mode,
		}, nil
	case "f_executable_comment":
		return &function.Udf{
			Body:     "/*! $1 + */ 1",
			Language: string(tree.SQL),
		}, nil
	case "f_slash_comment":
		return &function.Udf{
			Body:     "select 1 // '\n + $1",
			Language: string(tree.SQL),
		}, nil
	default:
		return nil, nil
	}
}

func TestZeroScalarControlAuthorization(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	control := "mo_ctl('cn', 'GetProtocolVersion', '')"
	from := " from nation n where (select n.n_nationkey from region r " +
		"where r.r_regionkey > n.n_nationkey limit 0) is null"
	for _, tc := range []struct {
		name         string
		sql          string
		reject       bool
		keepsControl bool
	}{
		{name: "ordinary scalar", sql: "select (select " + control + " limit 0)"},
		{name: "ordinary exists", sql: "select exists(select " + control + " limit 0)"},
		{name: "live project", sql: "select (select " + control + from + " limit 0)", keepsControl: true},
		{name: "discarded project", sql: "select null + (select " + control + from + " limit 1) from nation", reject: true},
		{name: "folded call", sql: "select (select null + " + control + from + " limit 0)", reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			query, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
			if tc.reject {
				require.ErrorContains(t, err, "special source in correlated scalar LIMIT 0 wrapper")
				return
			}
			require.NoError(t, err)
			if tc.keepsControl {
				require.True(t, slices.ContainsFunc(query.Nodes, ProjectHasMoCtrl),
					"the frontend must still see the retained control function")
			}
		})
	}
}

func TestSQLUDFRejectsNestedZeroScalarRewrite(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select f_discard((select (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) from nation n union all select 1))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = NewBaseOptimizer(ctx).Optimize(stmt, false)
	require.ErrorContains(t, err, "SQL UDF with a pre-flattened correlated scalar LIMIT 0 argument",
		"the nested UNION argument must be rejected before the UDF discards its source")
}

func TestSQLUDFFoldedZeroScalarSource(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		wantErr bool
	}{
		{"identity", "select f_identity(null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0)) from nation n", false},
		{"discard", "select f_discard(null + (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0)) from nation n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			query, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
			if tc.wantErr {
				require.ErrorContains(t, err, "SQL UDF with a pre-flattened correlated scalar LIMIT 0 argument")
				return
			}
			require.NoError(t, err)
			found := false
			for _, node := range query.Nodes {
				found = found || IsZeroScalarPrivilegeCarrier(node) && node.ObjRef.GetObjName() == "region"
			}
			require.True(t, found, "identity UDF must keep the folded source for authorization")
		})
	}
}

func TestSQLIdentityUDFKeepsNestedZeroScalarRewriteSources(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select f_identity((select (select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0) from nation n limit 1))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
	require.NoError(t, err)
	foundNation, foundRegion, foundSingleJoin := false, false, false
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil {
			foundNation = foundNation || node.TableDef.GetName() == "nation"
			foundRegion = foundRegion || node.TableDef.GetName() == "region"
		}
		foundSingleJoin = foundSingleJoin || node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_SINGLE
	}
	require.True(t, foundNation, "the identity UDF must retain its wrapper table source")
	require.True(t, foundRegion, "the identity UDF must retain the inner LIMIT 0 table source")
	require.True(t, foundSingleJoin, "the nested empty scalar must keep its invocation-local single join")
}

func TestSQLIdentityUDFKeepsZeroLimitSource(t *testing.T) {
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select f_identity((select n.n_nationkey from region r where r.r_regionkey > n.n_nationkey limit 0)) from nation n", 1)
	require.NoError(t, err)
	defer stmt.Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
	require.NoError(t, err)
	foundScan, foundSingleJoin := false, false
	for _, node := range query.Nodes {
		if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef.GetName() == "region" {
			foundScan = true
		}
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_SINGLE {
			foundSingleJoin = true
		}
	}
	require.True(t, foundSingleJoin, "the identity UDF must use the correlated scalar LIMIT 0 rewrite")
	require.True(t, foundScan, "the identity UDF must retain the inner source for authorization")
}

func TestBindSQLUDFTableReadCorrelatesColumnArgument(t *testing.T) {
	stmts, err := parsers.Parse(
		context.Background(),
		dialect.MYSQL,
		"select n_nationkey, f_lookup(n_nationkey) from nation",
		1,
	)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()

	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
	built, err := BuildPlan(ctx, stmts[0], false)
	require.NoError(t, err)

	query := built.GetQuery()
	require.NotNil(t, query)
	require.True(t, queryContainsCrossRelationEquality(query), "SQL UDF parameter must bind to the outer scan column")
}

func TestBindSQLUDFRejectsDiscardedSetOperationZeroLimitSource(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL,
		"select f_keep_second((select (select o.r_regionkey from region i where i.r_regionkey > o.r_regionkey limit 0) from region o union all select 5 limit 1), n.n_nationkey) from nation n", 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()
	ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
	_, err = BuildPlan(ctx, stmts[0], false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "pre-flattened correlated scalar LIMIT 0 argument")
}

func TestBindSQLUDFArgumentMarkersFollowLexerSemantics(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{name: "ANSI_QUOTES identifier", query: "select f_ansi_quotes(2)"},
		{name: "ANSI composite mode identifier", query: "select f_ansi(2)"},
		{name: "executable comment", query: "select f_executable_comment(2)"},
		{name: "slash line comment", query: "select f_slash_comment(2)"},
		{name: "uppercase select", query: "select f_upper_select(2)"},
		{name: "uppercase select string expression", query: "select f_upper_select_string('SELECT')"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, test.query, 1)
			require.NoError(t, err)
			defer func() {
				for _, stmt := range stmts {
					stmt.Free()
				}
			}()

			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
			_, err = BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
		})
	}
}

func TestExpandSQLUdfArgumentsAvoidsIdentifierCollision(t *testing.T) {
	const userColumn = "__mo_sql_udf_1_arg_1"

	builder := &QueryBuilder{}
	bindCtx := NewBindContext(nil, nil)
	binder := NewDefaultBinder(
		context.Background(),
		builder,
		bindCtx,
		plan.Type{Id: int32(types.T_int64)},
		[]string{userColumn},
	)
	arg := makeInt64ConstPlanExpr(42)
	body := "select " + userColumn + ", $1"
	rewritten, markers := binder.expandSQLUdfArguments(body, []*plan.Expr{arg}, "")

	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, rewritten, 1)
	require.NoError(t, err)
	defer func() {
		for _, stmt := range stmts {
			stmt.Free()
		}
	}()

	selectClause := stmts[0].(*tree.Select).Select.(*tree.SelectClause)
	require.Len(t, selectClause.Exprs, 2)
	originalName := selectClause.Exprs[0].Expr.(*tree.UnresolvedName)
	argumentName := selectClause.Exprs[1].Expr.(*tree.UnresolvedName)
	require.Equal(t, userColumn, originalName.ColName())
	require.NotEqual(t, originalName.ColName(), argumentName.ColName())
	require.NotContains(t, strings.ToLower(body), strings.ToLower(argumentName.ColName()))
	require.NotContains(t, markers, originalName.ColName())
	require.Contains(t, markers, argumentName.ColName())

	restore := binder.pushSQLUdfArguments(markers)
	defer restore()
	boundOriginal, err := binder.BindExpr(originalName, 0, false)
	require.NoError(t, err)
	require.NotNil(t, boundOriginal.GetCol(), "user-authored identifier must retain normal column binding")
	boundArgument, err := binder.BindExpr(argumentName, 0, false)
	require.NoError(t, err)
	require.Equal(t, int64(42), boundArgument.GetLit().GetI64Val())
}

func TestReplaceSQLUdfArgMarkers(t *testing.T) {
	marker := func(ordinal int) string { return fmt.Sprintf("<arg%d>", ordinal) }
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "repeated parameter",
			sql:  "select $1 + $1, $2",
			want: "select <arg1> + <arg1>, <arg2>",
		},
		{
			name: "quoted text and identifiers",
			sql:  "select '$1', \"$1\", `$1`, $1",
			want: "select '$1', \"$1\", `$1`, <arg1>",
		},
		{
			name: "comments",
			sql:  "select $1 -- $2\n, $2 /* $1 */ # $1\n",
			want: "select <arg1> -- $2\n, <arg2> /* $1 */ # $1\n",
		},
		{
			name: "double minus without comment whitespace",
			sql:  "select 1--$1",
			want: "select 1--<arg1>",
		},
		{
			name: "out of range parameter",
			sql:  "select $0, $3, $1",
			want: "select $0, $3, <arg1>",
		},
		{
			name: "parameter-like identifier",
			sql:  "select $1suffix, $1",
			want: "select $1suffix, <arg1>",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, replaceSQLUdfArgMarkers(test.sql, 2, "", marker))
		})
	}
}

func TestVisitPlanExprTreeTraversesNestedExpressionSources(t *testing.T) {
	leaf := func() *plan.Expr { return &plan.Expr{Expr: &plan.Expr_T{T: &plan.TargetType{}}} }
	windowFunc, partition, order, start, end := leaf(), leaf(), leaf(), leaf(), leaf()
	child, listItem, literalSource := leaf(), leaf(), leaf()
	root := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{
		{Expr: &plan.Expr_W{W: &plan.WindowSpec{
			WindowFunc:  windowFunc,
			PartitionBy: []*plan.Expr{partition},
			OrderBy:     []*plan.OrderBySpec{{Expr: order}},
			Frame: &plan.FrameClause{
				Start: &plan.FrameBound{Val: start},
				End:   &plan.FrameBound{Val: end},
			},
		}}},
		{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{Child: child}}},
		{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{listItem}}}},
		{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Src: literalSource}}},
	}}}}
	visited := make(map[*plan.Expr]int)
	err := visitPlanExprTree(root, func(expr *plan.Expr) error {
		visited[expr]++
		return nil
	})
	require.NoError(t, err)
	for _, expr := range []*plan.Expr{root, windowFunc, partition, order, start, end, child, listItem, literalSource} {
		require.Equal(t, 1, visited[expr])
	}
	stop := fmt.Errorf("stop expression walk")
	require.ErrorIs(t, visitPlanExprTree(root, func(*plan.Expr) error { return stop }), stop)
}

func TestGroupedSelectAliasSharesAggregate(t *testing.T) {
	mock := NewMockOptimizer(false)
	mock.ctxt.mysqlCompatible = true
	p, err := runOneStmt(mock, t, `
		select n_nationkey + 1 as x, (select x + 2), (select x from region limit 1)
		from nation group by n_regionkey`)
	require.NoError(t, err)

	var aggs []*plan.Expr
	for _, node := range p.GetQuery().Nodes {
		aggs = append(aggs, node.AggList...)
	}
	require.Len(t, aggs, 1)
	require.Equal(t, "any_value", aggs[0].GetF().GetFunc().GetObjName())
}

func TestOuterSelectAliasRequiresIndependentValue(t *testing.T) {
	for _, tt := range []struct{ sql, want string }{
		{"select rand() x, (select x) from tpch.region", "outer select alias"},
		{"select (select 1) x, (select x) from tpch.region", "outer select alias"},
		{"select 1 x, (select x from tpch.region where rand() < 0.5 limit 1) from tpch.nation", "unsafe subquery input"},
		{"select n_nationkey x, (select x from tpch.region limit 1 offset nextval('1')) from tpch.nation where false", "unsafe subquery input"},
		{"select 1 x, (select x from tpch.region limit nextval('1')) from tpch.nation where false", "unsafe subquery input"},
		{"select n_nationkey+1 x, (select x from tpch.region where cast(r_name as signed)>0) from tpch.nation where false", "unsafe subquery input"},
		{"select 1 x, (select cast(r_name as signed) from tpch.region where x=1 limit 1) from tpch.nation where false", "unsafe subquery input"},
		{"select 1 x, 2 x, (select x) from tpch.region", "ambiguous"},
		{"select r_regionkey+1 x, sum((select x)) from tpch.region group by r_regionkey", "aggregate argument"},
	} {
		_, err := runOneStmt(NewMockOptimizer(true), t, tt.sql)
		require.ErrorContains(t, err, tt.want, tt.sql)
	}
}

func TestCorrelateBoundExprTraversesNestedExpressions(t *testing.T) {
	column := func(relPos, colPos int32) *plan.Expr {
		return &plan.Expr{
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: relPos, ColPos: colPos}},
		}
	}

	original := &plan.Expr{
		Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{
			nil,
			{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 1, ColPos: 2, Depth: 3}}},
			{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Src: column(2, 3)}}},
			{Expr: &plan.Expr_W{W: &plan.WindowSpec{
				WindowFunc:  column(3, 4),
				PartitionBy: []*plan.Expr{column(4, 5)},
				OrderBy: []*plan.OrderBySpec{
					nil,
					{Expr: column(5, 6)},
				},
				Frame: &plan.FrameClause{
					Start: &plan.FrameBound{Val: column(6, 7)},
					End:   &plan.FrameBound{Val: column(7, 8)},
				},
			}}},
			{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{Child: column(8, 9)}}},
			{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{column(9, 10)}}}},
		}}},
	}

	correlatedExpr, correlated := correlateBoundExpr(original, 2)
	require.True(t, correlated)
	require.NotSame(t, original, correlatedExpr)
	require.Equal(t, int32(3), original.GetF().Args[1].GetCorr().Depth, "the caller-owned expression must not be mutated")

	args := correlatedExpr.GetF().Args
	require.Nil(t, args[0])
	require.Equal(t, int32(5), args[1].GetCorr().Depth)
	require.Equal(t, int32(2), args[2].GetLit().Src.GetCorr().Depth)

	window := args[3].GetW()
	require.Equal(t, int32(2), window.WindowFunc.GetCorr().Depth)
	require.Equal(t, int32(2), window.PartitionBy[0].GetCorr().Depth)
	require.Nil(t, window.OrderBy[0])
	require.Equal(t, int32(2), window.OrderBy[1].Expr.GetCorr().Depth)
	require.Equal(t, int32(2), window.Frame.Start.Val.GetCorr().Depth)
	require.Equal(t, int32(2), window.Frame.End.Val.GetCorr().Depth)
	require.Equal(t, int32(2), args[4].GetSub().Child.GetCorr().Depth)
	require.Equal(t, int32(2), args[5].GetList().List[0].GetCorr().Depth)

	localOriginal := column(10, 11)
	localExpr, correlated := correlateBoundExpr(localOriginal, 0)
	require.False(t, correlated)
	require.NotSame(t, localOriginal, localExpr)
	require.Equal(t, int32(10), localExpr.GetCol().RelPos)
	require.Equal(t, int32(11), localExpr.GetCol().ColPos)
}

func queryContainsCrossRelationEquality(query *plan.Query) bool {
	for _, node := range query.Nodes {
		for _, exprs := range [][]*plan.Expr{
			node.ProjectList,
			node.OnList,
			node.FilterList,
			node.BlockFilterList,
		} {
			for _, expr := range exprs {
				if exprContainsCrossRelationEquality(expr) {
					return true
				}
			}
		}
	}
	return false
}

func exprContainsCrossRelationEquality(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func.GetObjName() == "=" && len(fn.Args) == 2 {
		left, right := fn.Args[0].GetCol(), fn.Args[1].GetCol()
		if left != nil && right != nil && left.RelPos != right.RelPos {
			return true
		}
	}
	for _, arg := range fn.Args {
		if exprContainsCrossRelationEquality(arg) {
			return true
		}
	}
	return false
}

func TestCombinePlanExprsBalancedHasLogarithmicDepth(t *testing.T) {
	const leafCount = 1024

	exprs := make([]*plan.Expr, leafCount)
	for i := range exprs {
		exprs[i] = &plan.Expr{
			Typ: plan.Type{
				Id:          int32(types.T_bool),
				NotNullable: true,
			},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: 0,
					ColPos: int32(i),
				},
			},
		}
	}

	combined, err := combinePlanExprsBalanced(context.Background(), "or", exprs)
	require.NoError(t, err)

	depth, leaves := planExprDepthAndLeaves(combined)
	require.Equal(t, leafCount, leaves)
	require.LessOrEqual(t, depth, 11)
}

func TestHandleTupleInBuildsBalancedTree(t *testing.T) {
	const tupleCount = 1024

	left := &plan.Expr_List{
		List: &plan.ExprList{
			List: []*plan.Expr{
				makeTupleInTestColumn(0),
				makeTupleInTestColumn(1),
			},
		},
	}
	right := &plan.ExprList{List: make([]*plan.Expr, tupleCount)}
	for i := range right.List {
		right.List[i] = &plan.Expr{
			Expr: &plan.Expr_List{
				List: &plan.ExprList{
					List: []*plan.Expr{
						MakePlan2Int64ConstExprWithType(int64(i)),
						MakePlan2Int64ConstExprWithType(int64(i + 1)),
					},
				},
			},
		}
	}

	combined, err := handleTupleIn(context.Background(), "in", left, right)
	require.NoError(t, err)

	depth, leaves := planExprDepthAndLeaves(combined)
	require.Equal(t, tupleCount*4, leaves)
	require.LessOrEqual(t, depth, 13)
}

func makeTupleInTestColumn(colPos int32) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_int64),
			NotNullable: true,
		},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: 0,
				ColPos: colPos,
			},
		},
	}
}

func planExprDepthAndLeaves(expr *plan.Expr) (int, int) {
	f := expr.GetF()
	if f == nil {
		return 1, 1
	}

	maxChildDepth := 0
	leaves := 0
	for _, arg := range f.Args {
		childDepth, childLeaves := planExprDepthAndLeaves(arg)
		maxChildDepth = max(maxChildDepth, childDepth)
		leaves += childLeaves
	}
	return maxChildDepth + 1, leaves
}

func TestBindSerialFunctionMapsExprListItems(t *testing.T) {
	ctx := context.Background()

	for _, name := range []string{function.SerialFunctionName, function.SerialFullFunctionName} {
		t.Run(name, func(t *testing.T) {
			arg := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_List{
					List: &plan.ExprList{
						List: []*plan.Expr{
							MakePlan2Int64ConstExprWithType(1),
							MakePlan2Int64ConstExprWithType(2),
						},
					},
				},
			}

			result, err := BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{arg})
			require.NoError(t, err)
			require.Same(t, arg, result)
			require.Equal(t, int32(types.T_varchar), result.Typ.Id)

			list := result.GetList()
			require.NotNil(t, list)
			require.Len(t, list.List, 2)
			for i, item := range list.List {
				f := item.GetF()
				require.NotNil(t, f)
				require.Equal(t, name, f.Func.GetObjName())
				require.Len(t, f.Args, 1)
				require.Equal(t, int64(i+1), f.Args[0].GetLit().GetI64Val())
			}
		})
	}
}

func TestBindScoreBinaryHexnumKeepsBinarySemanticsExceptNumericCast(t *testing.T) {
	binder := &baseBinder{sysCtx: context.Background()}
	hex := tree.NewNumVal("0x3132", "0x3132", false, tree.P_ScoreBinaryHexnum)

	rawExpr, err := binder.bindNumVal(hex, plan.Type{})
	require.NoError(t, err)
	require.Equal(t, "12", rawExpr.GetLit().GetSval())
	require.Equal(t, int32(types.T_varbinary), rawExpr.Typ.Id)
	require.False(t, rawExpr.GetLit().GetIsBin())

	testCases := []struct {
		name  string
		typ   plan.Type
		isBin bool
	}{
		{name: "integer numeric cast parses text", typ: plan.Type{Id: int32(types.T_uint64)}, isBin: false},
		{name: "decimal numeric cast parses text", typ: plan.Type{Id: int32(types.T_decimal128)}, isBin: false},
		{name: "float numeric cast parses text", typ: plan.Type{Id: int32(types.T_float64)}, isBin: false},
		{name: "binary cast keeps binary string type", typ: plan.Type{Id: int32(types.T_binary)}, isBin: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			castExpr, err := binder.bindNumVal(hex, tc.typ)
			require.NoError(t, err)
			castFunc := castExpr.GetF()
			require.NotNil(t, castFunc)
			require.Len(t, castFunc.Args, 2)
			require.Equal(t, "12", castFunc.Args[0].GetLit().GetSval())
			require.Equal(t, tc.isBin, castFunc.Args[0].GetLit().GetIsBin())
		})
	}

	target := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_uint64)},
		Expr: &plan.Expr_T{
			T: &plan.TargetType{},
		},
	}
	explicitCast, err := BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{rawExpr, target})
	require.NoError(t, err)
	explicitCastFunc := explicitCast.GetF()
	require.NotNil(t, explicitCastFunc)
	require.Equal(t, int32(types.T_varbinary), explicitCastFunc.Args[0].Typ.Id)
	require.False(t, explicitCastFunc.Args[0].GetLit().GetIsBin())

	plainHex := tree.NewNumVal("0x3132", "0x3132", false, tree.P_hexnum)
	plainHexExpr, err := binder.bindNumVal(plainHex, plan.Type{})
	require.NoError(t, err)
	require.True(t, plainHexExpr.GetLit().GetIsBin())

	bitOrExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "|", []*plan.Expr{rawExpr, plainHexExpr})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_varbinary), bitOrExpr.Typ.Id)

	bitCountExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "bit_count", []*plan.Expr{rawExpr})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_uint64), bitCountExpr.Typ.Id)
	require.Equal(t, int32(types.T_varbinary), bitCountExpr.GetF().Args[0].Typ.Id)
}

func TestBindScoreBinaryStringUsesBinaryStringSemantics(t *testing.T) {
	binder := &baseBinder{sysCtx: context.Background()}
	binStr := tree.NewNumVal("1", "1", false, tree.P_ScoreBinary)

	rawExpr, err := binder.bindNumVal(binStr, plan.Type{})
	require.NoError(t, err)
	require.Equal(t, "1", rawExpr.GetLit().GetSval())
	require.Equal(t, int32(types.T_varbinary), rawExpr.Typ.Id)
	require.False(t, rawExpr.GetLit().GetIsBin())

	castExpr, err := binder.bindNumVal(binStr, plan.Type{Id: int32(types.T_uint64)})
	require.NoError(t, err)
	castFunc := castExpr.GetF()
	require.NotNil(t, castFunc)
	require.Len(t, castFunc.Args, 2)
	require.Equal(t, "1", castFunc.Args[0].GetLit().GetSval())
	require.Equal(t, int32(types.T_varbinary), castFunc.Args[0].Typ.Id)
	require.False(t, castFunc.Args[0].GetLit().GetIsBin())
}

func TestBindSerialFunctionOverEmptyExprListDoesNotPanic(t *testing.T) {
	ctx := context.Background()

	for _, name := range []string{function.SerialFunctionName, function.SerialFullFunctionName} {
		t.Run(name, func(t *testing.T) {
			arg := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_List{
					List: &plan.ExprList{},
				},
			}

			result, err := BindFuncExprImplByPlanExpr(ctx, name, []*plan.Expr{arg})
			require.NoError(t, err)
			require.Same(t, arg, result)
			require.NotNil(t, result.GetList())
			require.Empty(t, result.GetList().List)
		})
	}
}

func TestBindUnaryMinusUint64MinInt64Boundary(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	whereBinder := NewWhereBinder(builder, bindCtx)

	testCases := []struct {
		name       string
		sql        string
		checkValue func(t *testing.T, expr *plan.Expr)
	}{
		{
			name: "min int64 boundary",
			sql:  "-9223372036854775808",
			checkValue: func(t *testing.T, expr *plan.Expr) {
				require.Equal(t, int32(types.T_int64), expr.Typ.Id)
				require.Equal(t, int64(math.MinInt64), expr.GetLit().GetI64Val())
			},
		},
		{
			name: "below min int64 keeps decimal",
			sql:  "-9223372036854775809",
			checkValue: func(t *testing.T, expr *plan.Expr) {
				require.Equal(t, int32(types.T_decimal128), expr.Typ.Id)
				require.NotNil(t, expr.GetLit().GetDecimal128Val())
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, "select "+tc.sql+" from bind_select", 1)
			require.NoError(t, err)

			selectStmt := stmts[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			unaryExpr, ok := selectClause.Exprs[0].Expr.(*tree.UnaryExpr)
			require.True(t, ok)

			expr, err := whereBinder.bindUnaryExpr(unaryExpr, 0, false)
			require.NoError(t, err)
			require.NotNil(t, expr.GetLit())
			tc.checkValue(t, expr)
		})
	}
}

// TestBindFuncExprImplByPlanExpr_JsonValid tests that json_valid binds
// correctly with string and json inputs.
func TestBindFuncExprImplByPlanExpr_JsonValid(t *testing.T) {
	ctx := context.Background()

	t.Run("json_valid with varchar literal", func(t *testing.T) {
		arg := makePlan2StringConstExprWithType(`{"a":1}`)
		result, err := BindFuncExprImplByPlanExpr(ctx, "json_valid", []*plan.Expr{arg})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f, "should be a function expression")
		require.Equal(t, "json_valid", f.Func.GetObjName())
		require.Equal(t, 1, len(f.Args))
		require.Equal(t, int32(types.T_bool), result.Typ.Id, "return type should be bool")
	})

	t.Run("json_valid with json column ref", func(t *testing.T) {
		arg := &plan.Expr{
			Typ: plan.Type{
				Id:          int32(types.T_json),
				NotNullable: true,
			},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{ColPos: 0, Name: "a"},
			},
		}
		result, err := BindFuncExprImplByPlanExpr(ctx, "json_valid", []*plan.Expr{arg})
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f)
		require.Equal(t, int32(types.T_bool), result.Typ.Id)
	})
}

func TestBindFuncExprImplByPlanExpr_DatetimeTimestampComparisonRemainsCrossTyped(t *testing.T) {
	datetimeColumn := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{ColPos: 0, Name: "request_at"},
		},
	}
	timestampValue, err := BindFuncExprImplByPlanExpr(context.Background(), "now", nil)
	require.NoError(t, err)

	comparison, err := BindFuncExprImplByPlanExpr(context.Background(), ">", []*plan.Expr{
		datetimeColumn,
		timestampValue,
	})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_bool), comparison.Typ.Id)
	require.Len(t, comparison.GetF().Args, 2)
	require.NotNil(t, comparison.GetF().Args[0].GetCol())
	require.Equal(t, int32(types.T_datetime), comparison.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(types.T_timestamp), comparison.GetF().Args[1].Typ.Id)
}

func TestBindFuncExprImplByPlanExpr_NonConstantTemporalComparisonUsesCommonKeyType(t *testing.T) {
	datetimeColumn := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 0, ColPos: 0, Name: "d"},
		},
	}
	timestampColumn := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_timestamp), Scale: 3},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: 1, ColPos: 0, Name: "t"},
		},
	}

	comparison, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*plan.Expr{
		datetimeColumn,
		timestampColumn,
	})
	require.NoError(t, err)
	require.Len(t, comparison.GetF().Args, 2)
	cast := comparison.GetF().Args[0].GetF()
	require.NotNil(t, cast)
	require.Equal(t, "cast", cast.Func.ObjName)
	require.Equal(t, int32(types.T_timestamp), comparison.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(6), comparison.GetF().Args[0].Typ.Scale)
	require.NotNil(t, comparison.GetF().Args[1].GetCol())
	require.Equal(t, int32(types.T_timestamp), comparison.GetF().Args[1].Typ.Id)
}

func TestBuildPlan_DatetimeTimestampComparisonIsZonemappable(t *testing.T) {
	compilerCtx := NewMockCompilerContext(true)
	compilerCtx.dbs["system"] = true
	compilerCtx.objects["statement_info"] = &plan.ObjectRef{
		SchemaName: "system",
		ObjName:    "statement_info",
	}
	compilerCtx.tables["statement_info"] = &plan.TableDef{
		Name: "statement_info",
		Cols: []*plan.ColDef{{
			Name: "request_at",
			Typ:  plan.Type{Id: int32(types.T_datetime), Scale: 6},
		}},
	}

	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select request_at from system.statement_info where request_at > date_sub(now(), interval 1 hour)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	queryPlan, err := BuildPlan(compilerCtx, stmt, false)
	require.NoError(t, err)

	var scan *plan.Node
	for _, node := range queryPlan.GetQuery().GetNodes() {
		if node.GetNodeType() == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == "statement_info" {
			scan = node
			break
		}
	}
	require.NotNil(t, scan)
	require.Len(t, scan.FilterList, 1)
	filterArgs := scan.FilterList[0].GetF().GetArgs()
	require.Len(t, filterArgs, 2)
	require.NotNil(t, filterArgs[0].GetCol())
	require.Equal(t, int32(types.T_datetime), filterArgs[0].Typ.Id)
	require.Equal(t, int32(types.T_timestamp), filterArgs[1].Typ.Id)
	require.True(t, ExprIsZonemappable(compilerCtx.GetContext(), scan.FilterList[0]))
}

func TestJSONExtractTextComparison(t *testing.T) {
	ctx := t.Context()
	doc := &Expr{Typ: Type{Id: int32(types.T_json)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0}}}
	extract, err := BindFuncExprImplByPlanExpr(ctx, "json_extract", []*Expr{doc, makePlan2StringConstExprWithType("$.a")})
	require.NoError(t, err)
	text, err := BindFuncExprImplByPlanExpr(ctx, "json_unquote", []*Expr{extract})
	require.NoError(t, err)
	num := &Expr{Typ: Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1}}}
	param := &Expr{Typ: Type{Id: int32(types.T_text)}, Expr: &plan.Expr_P{P: &plan.ParamRef{}}}
	for _, op := range []string{"=", "<>", "<", "<=", ">", ">=", "<=>"} {
		for _, pos := range []int{0, 1} {
			args := make([]*Expr, 2)
			args[pos], args[1-pos] = text, num
			cmp, err := BindFuncExprImplByPlanExpr(ctx, op, args)
			require.NoError(t, err)
			for i, key := range cmp.GetF().GetArgs() {
				require.Equal(t, int32(types.T_float64), key.Typ.Id)
				require.Equal(t, args[i], key.GetF().GetArgs()[0])
			}
			args[1-pos] = param
			cmp, err = BindFuncExprImplByPlanExpr(ctx, op, args)
			require.NoError(t, err)
			call := cmp.GetF().GetArgs()[pos].GetF()
			require.Equal(t, function.JSONNumericCompareName, call.GetFunc().GetObjName())
			require.NotNil(t, call.Args[1].GetP())
		}
	}
	// BIT is numeric for SQL text, but does not become a typed JSON number.
	bit := &Expr{Typ: Type{Id: int32(types.T_bit), Width: 64}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 2}}}
	for _, args := range [][]*Expr{{bit, text}, {text, bit}} {
		keys, err := bindJSONNumericComparison(ctx, "=", args)
		require.NoError(t, err)
		for _, key := range keys {
			require.Equal(t, int32(types.T_float64), key.Typ.Id)
		}
	}
	for _, args := range [][]*Expr{{bit, doc}, {doc, bit}} {
		keys, err := bindJSONNumericComparison(ctx, "=", args)
		require.NoError(t, err)
		require.Equal(t, args, keys)
	}
	b := &baseBinder{sysCtx: ctx}
	v := &Expr{Typ: num.Typ, Expr: &plan.Expr_V{V: &plan.VarRef{Name: "v"}}}
	str := makePlan2StringConstExprWithType("01")
	for _, op := range []string{"=", "<", "<=>"} {
		for _, args := range [][]*Expr{{text, v}, {v, text}} {
			require.NoError(t, b.bindOrdinaryVariableStringComparison(op, args))
			cmp, err := BindFuncExprImplByPlanExpr(ctx, op, args)
			require.NoError(t, err)
			for _, key := range cmp.GetF().GetArgs() {
				require.Equal(t, int32(types.T_float64), key.Typ.Id)
			}
		}
		ordinary := []*Expr{str, v}
		require.NoError(t, b.bindOrdinaryVariableStringComparison(op, ordinary))
		require.Equal(t, int32(types.T_text), ordinary[1].Typ.Id)
	}
	for _, args := range [][]*Expr{{text, str}, {str, num}, {num, str}} {
		got, err := bindJSONNumericComparison(ctx, "=", args)
		require.NoError(t, err)
		require.Equal(t, args, got)
	}
}

func TestJSONExtractTextRangeDomain(t *testing.T) {
	for _, tc := range []struct {
		subject string
		lower   string
		upper   string
	}{
		{"id", "lo", "v->>'$.x'"},
		{"id", "bin", "v->>'$.x'"},
		{"id", "v->>'$.x'", "bin"},
		{"id", "v->>'$.x'", "lo"},
		{"id", "e", "json_unquote(json_extract(v, '$.x'))"},
		{"e", "v->>'$.x'", "id"},
		{"v->>'$.x'", "id", "s"},
		{"id", "true", "(v->>'$.x')"},
		{"id", "?", "v->>'$.x'"},
		{"'9007199254740993'", "lo", "v->>'$.x'"},
		{"?", "lo", "v->>'$.x'"},
		{"lo", "v->>'$.x'", "v->>'$.x'"},
	} {
		for _, op := range []string{"between", "not between"} {
			mock := newMySQLSpecialOrderMock()
			table := mock.ctxt.tables["enum_order_t"]
			table.Cols = append(table.Cols,
				&plan.ColDef{Name: "lo", Typ: Type{Id: int32(types.T_bit), Width: 1}},
				&plan.ColDef{Name: "bin", Typ: Type{Id: int32(types.T_varbinary), Width: 8}},
			)
			sql := fmt.Sprintf("select %s %s %s and %s from enum_order_t", tc.subject, op, tc.lower, tc.upper)
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err, sql)
			p, err := BuildPlan(mock.CurrentContext(), stmt, tc.lower == "?" || tc.subject == "?")
			stmt.Free()
			require.NoError(t, err, sql)
			ranges := groupedNumericFunctions(p, function.JSONNumericCompareName)
			require.Len(t, ranges, 1, sql)
			require.Len(t, ranges[0].GetF().Args, 3, sql)
			for i, operand := range []string{tc.subject, tc.lower, tc.upper} {
				if operand == "e" || operand == "s" {
					require.Equal(t, int32(types.T_float64), ranges[0].GetF().Args[i].Typ.Id, sql)
				}
			}
			require.Empty(t, groupedNumericFunctions(p, function.JSONNumericKeyName), sql)
		}
	}
}

func TestJSONExtractTextRangeCollation(t *testing.T) {
	for _, op := range []string{"between", "not between"} {
		for _, tc := range []struct{ upper, fn string }{
			{"'a'", function.JSONNumericCompareName},
			{"'a' collate utf8mb4_general_ci", "_enum_general_ci_compare"},
			{"'a' collate utf8mb4_bin", "_collation_utf8_bin_compare"},
		} {
			sql := "select v->>'$.a' " + op + " ? and " + tc.upper + " from enum_order_t"
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err, sql)
			p, err := BuildPlan(newMySQLSpecialOrderMock().CurrentContext(), stmt, true)
			stmt.Free()
			require.NoError(t, err, sql)
			require.Len(t, groupedNumericFunctions(p, tc.fn), 1, sql)
		}
	}
}

func TestBindFuncExprImplByPlanExpr_JsonOrderingWithDynamicParam(t *testing.T) {
	ctx := context.Background()

	makeJsonExpr := func() *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_json)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{ColPos: 0, Name: "j"},
			},
		}
	}
	makeParamExpr := func(pos int32) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{
				P: &plan.ParamRef{Pos: pos},
			},
		}
	}
	// Keep the original parameter in the expression: its actual type is
	// available at execution, not at prepare time.
	for _, op := range []string{"=", "<>", "<", "<=", ">", ">=", "<=>"} {
		for _, pos := range []int{0, 1} {
			args := make([]*plan.Expr, 2)
			args[pos], args[1-pos] = makeJsonExpr(), makeParamExpr(0)
			expr, err := BindFuncExprImplByPlanExpr(ctx, op, args)
			require.NoError(t, err, op)
			require.Equal(t, int32(types.T_bool), expr.Typ.Id)
			operands := expr.GetF().GetArgs()
			require.Len(t, operands, 2)
			cmp := operands[pos].GetF()
			require.Equal(t, function.JSONNumericCompareName, cmp.GetFunc().GetObjName())
			require.Len(t, cmp.Args, 3)
			require.NotNil(t, cmp.Args[0].GetCol())
			require.Equal(t, int32(types.T_text), cmp.Args[1].Typ.Id)
			require.NotNil(t, cmp.Args[1].GetP())
			require.Equal(t, int64(0), operands[1-pos].GetLit().GetI64Val())
		}
	}

	t.Run("string literal remains rejected", func(t *testing.T) {
		_, err := BindFuncExprImplByPlanExpr(ctx, ">=", []*plan.Expr{makeJsonExpr(), makePlan2StringConstExprWithType("1")})
		require.Error(t, err)
	})
}

func TestBindNameConstConstArgs(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "string name and int value",
			sql:  "select name_const('myname', 14)",
		},
		{
			name: "numeric name and negative value",
			sql:  "select name_const(123, -456)",
		},
		{
			name: "parenthesized literals",
			sql:  "select name_const(('myname'), (14))",
		},
		{
			name: "null value",
			sql:  "select name_const('myname', null)",
		},
		{
			name: "decimal value",
			sql:  "select name_const('myname', 12.34)",
		},
		{
			name: "negative decimal value",
			sql:  "select name_const('myname', -12.34)",
		},
		{
			name: "positive signed integer value",
			sql:  "select name_const('myname', +1)",
		},
		{
			name: "positive signed decimal value",
			sql:  "select name_const('myname', +12.34)",
		},
		{
			name: "string value with backslash",
			sql:  `select name_const('myname', 'a\\b')`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, bindNameConstSelect(tc.sql))
		})
	}
}

func TestBindNameConstInvalidArgs(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "wrong arg count",
			sql:  "select name_const('myname')",
		},
		{
			name: "null name",
			sql:  "select name_const(null, 1)",
		},
		{
			name: "unary minus name",
			sql:  "select name_const(-123, -456)",
		},
		{
			name: "column name",
			sql:  "select name_const(a, 1) from t",
		},
		{
			name: "column value",
			sql:  "select name_const('myname', a) from t",
		},
		{
			name: "cast function value",
			sql:  "select name_const('myname', cast(14 as signed))",
		},
		{
			name: "decimal cast function value",
			sql:  "select name_const('myname', cast('12.34' as decimal(10,2)))",
		},
		{
			name: "cast hex name",
			sql:  "select name_const(cast(0x61 as varchar), 1)",
		},
		{
			name: "cast hex value",
			sql:  "select name_const('x', cast(0x31 as varchar))",
		},
		{
			name: "foldable function value",
			sql:  "select name_const('myname', abs(-1))",
		},
		{
			name: "non-foldable function value",
			sql:  "select name_const('myname', now())",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, bindNameConstSelect(tc.sql))
		})
	}
}

func TestBindNameConstNilProcReturnsError(t *testing.T) {
	args := []*plan.Expr{
		makePlan2StringConstExprWithType("myname"),
		makePlan2Int64ConstExprWithType(14),
	}

	require.NotPanics(t, func() {
		_, err := bindFuncExprAndConstFold(context.Background(), nil, "name_const", args)
		require.Error(t, err)
		require.Contains(t, err.Error(), "name_const")
	})
}

func TestGeneratedColBinderRejectsNameConstColumnValue(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, "select name_const('x', a)", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	funcExpr := selectClause.Exprs[0].Expr

	binder := NewGeneratedColBinder(
		context.Background(),
		[]string{"a"},
		[]plan.Type{{Id: int32(types.T_int64), Width: 64}},
	)
	_, err = binder.BindExpr(funcExpr, 0, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "NAME_CONST")
}

func TestGeneratedColBinderAcceptsNameConstUnaryPlusLiteral(t *testing.T) {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, "select name_const('x', +1)", 1)
	require.NoError(t, err)
	selectStmt := stmts[0].(*tree.Select)
	selectClause := selectStmt.Select.(*tree.SelectClause)
	funcExpr := selectClause.Exprs[0].Expr

	binder := NewGeneratedColBinder(context.Background(), nil, nil)
	_, err = binder.BindExpr(funcExpr, 0, false)
	require.NoError(t, err)
}

func bindNameConstSelect(sql string) error {
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
	if err != nil {
		return err
	}
	_, err = BuildPlan(NewMockCompilerContext(true), stmts[0], false)
	return err
}

func TestBindFuncExprImplByAstExpr_IntervalDisambiguation(t *testing.T) {
	builder, bindCtx := genBuilderAndCtx()
	whereBinder := NewWhereBinder(builder, bindCtx)

	t.Run("function style keeps interval builtin", func(t *testing.T) {
		args := []tree.Expr{
			tree.NewNumVal(int64(5), "5", false, tree.P_int64),
			tree.NewNumVal("day", "day", false, tree.P_char),
		}
		result, err := whereBinder.bindFuncExprImplByAstExpr("interval", args, 0)
		require.NoError(t, err)
		require.NotNil(t, result)

		f := result.GetF()
		require.NotNil(t, f, "interval(5, 'day') should bind to the interval builtin")
		require.Equal(t, "interval", f.Func.GetObjName())
		require.Len(t, f.Args, 2)
		require.NotEqual(t, int32(types.T_interval), result.Typ.Id)
	})

	t.Run("interval expression rewrites to interval list", func(t *testing.T) {
		args := []tree.Expr{
			tree.NewNumVal(int64(5), "5", false, tree.P_int64),
			tree.NewTimeUnitExpr("day"),
		}
		result, err := whereBinder.bindFuncExprImplByAstExpr("interval", args, 0)
		require.NoError(t, err)
		require.NotNil(t, result)

		require.Equal(t, int32(types.T_interval), result.Typ.Id)
		list := result.GetList()
		require.NotNil(t, list, "INTERVAL 5 DAY should bind as an interval expression list")
		require.Len(t, list.List, 2)
		require.Equal(t, "day", list.List[1].GetLit().GetSval())
	})
}

func TestCharUsingEnablesQueryWarnings(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		count uint32
	}{
		{"select hex(char(65,255,66 using utf8mb4))", 1},
		{"select hex(convert(char(65,255,66) using utf8mb4))", 1},
		{"select hex(char(65,255,66))", 0},
		{"select str_to_date('2024-02-31', '%Y-%m-%d')", 1},
		{"select to_date('2024-02-31', '%Y-%m-%d')", 1},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := buildSingleStmt(NewMockOptimizer(false), t, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.count, p.GetQuery().GetWarningExpressionCount())
		})
	}
}

func TestBindUnixTimestampPrecision(t *testing.T) {
	for _, oid := range []types.T{types.T_timestamp, types.T_datetime} {
		for scale := int32(0); scale <= 6; scale++ {
			t.Run(fmt.Sprintf("%s_%d", oid, scale), func(t *testing.T) {
				input := &Expr{Typ: plan.Type{Id: int32(oid), Scale: scale}}
				epoch, err := BindFuncExprImplByPlanExpr(t.Context(), "unix_timestamp", []*Expr{input})
				require.NoError(t, err)
				require.Equal(t, scale, epoch.Typ.Scale)
				call := epoch
				if scale == 0 {
					require.Equal(t, int32(types.T_int64), epoch.Typ.Id)
				} else {
					require.Equal(t, int32(types.T_decimal128), epoch.Typ.Id)
					if scale < 6 {
						require.Equal(t, "cast", epoch.GetF().GetFunc().GetObjName())
						call = epoch.GetF().Args[0]
					}
					require.EqualValues(t, 6, call.Typ.Scale)
				}
				require.Equal(t, function.EncodeOverloadID(function.UNIX_TIMESTAMP, 5), call.GetF().GetFunc().GetObj())
				require.Equal(t, int32(types.T_timestamp), call.GetF().Args[0].Typ.Id)
				roundTrip, err := BindFuncExprImplByPlanExpr(t.Context(), "from_unixtime", []*Expr{epoch})
				require.NoError(t, err)
				require.Equal(t, int32(types.T_datetime), roundTrip.Typ.Id)
				require.Equal(t, scale, roundTrip.Typ.Scale)
				if scale > 0 {
					require.Equal(t, function.EncodeOverloadID(function.FROM_UNIXTIME, 3), roundTrip.GetF().GetFunc().GetObj())
					require.Equal(t, int32(types.T_decimal256), roundTrip.GetF().Args[0].Typ.Id)
				}
			})
		}
	}
}

func TestJSONNumericJoinKeys(t *testing.T) {
	doc := GetColExpr(plan.Type{Id: int32(types.T_json)}, 1, 0)
	for _, typ := range []types.T{types.T_int64, types.T_uint64, types.T_float32, types.T_float64, types.T_decimal128} {
		num := GetColExpr(plan.Type{Id: int32(typ)}, 2, 0)
		for _, args := range [][]*Expr{{doc, num}, {num, doc}} {
			eq, err := BindFuncExprImplByPlanExpr(context.Background(), "=", args)
			require.NoError(t, err)
			// An expression spanning both tables here would force a loop join.
			for i, key := range eq.GetF().Args {
				require.Equal(t, args[i].GetCol().RelPos, key.GetF().Args[0].GetCol().RelPos)
				if typ.IsInteger() {
					require.Equal(t, int32(types.T_decimal128), key.Typ.Id)
					require.Equal(t, int32(20), key.Typ.Width)
				} else {
					require.Equal(t, function.JSONNumericKeyName, key.GetF().GetFunc().GetObjName())
					require.Equal(t, int64(typ), key.GetF().Args[1].GetLit().GetI64Val())
				}
			}
		}
	}
}

func TestSQLUDFArgumentDemand(t *testing.T) {
	const arg = "(select r_regionkey from region)"
	for _, tc := range []struct {
		name, sql string
		execute   bool
	}{
		{"expression", "select f_keep_second(" + arg + ", 1)", true},
		{"query", "select f_constant_query(" + arg + ")", true},
		{"nested", "select f_discard(f_identity(" + arg + "))", true},
		{"predicate", "select exists(select 1 from nation where f_discard(" + arg + ") = 1)", true},
		{"exists", "select exists(select f_keep_second(" + arg + ", 1) from nation)", false},
		{"exists query", "select exists(select f_constant_query(" + arg + ") from nation)", false},
		{"exists referenced", "select exists(select f_identity(" + arg + ") from nation)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ctx := &sqlUdfMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
			q, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
			require.NoError(t, err)
			require.Equal(t, tc.execute, queryHasReachableTable(q, "region"))
			if !tc.execute {
				require.True(t, slices.ContainsFunc(q.Nodes, func(n *plan.Node) bool {
					return IsZeroScalarPrivilegeCarrier(n) && n.GetObjRef().GetObjName() == "region"
				}), "discarded argument still requires SELECT on region")
			}
		})
	}
}

func TestIfNullScalarSubqueryDatetimeScale(t *testing.T) {
	const sql = "select ifnull((select cast(null as datetime(0))), cast('2024-01-02 03:04:05.123456' as datetime(6)))"
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	q, err := NewBaseOptimizer(NewMockCompilerContext(true)).Optimize(stmt, false)
	require.NoError(t, err)
	result := q.Nodes[q.Steps[0]].ProjectList[0]
	require.Equal(t, int32(types.T_datetime), result.Typ.Id)
	require.Equal(t, int32(6), result.Typ.Scale)
}

func TestIfNullScalarSubqueryTimeScale(t *testing.T) {
	for _, scale := range []int32{0, 6} {
		sql := fmt.Sprintf("select ifnull((select cast(null as time(0))), cast('03:04:05.123456' as time(%d)))", scale)
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		q, err := NewBaseOptimizer(NewMockCompilerContext(true)).Optimize(stmt, false)
		require.NoError(t, err)
		result := q.Nodes[q.Steps[0]].ProjectList[0]
		require.Equal(t, int32(types.T_time), result.Typ.Id)
		require.Equal(t, scale, result.Typ.Scale)
	}
}

func TestSQLUDFGuardParameterReset(t *testing.T) {
	b := &baseBinder{sysCtx: t.Context()}
	param := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	arg, err := BindFuncExprImplByPlanExpr(t.Context(), "abs", []*plan.Expr{makePlan2Int64ConstExprWithType(-2)})
	require.NoError(t, err)
	guarded, err := b.evaluateUnusedSQLUDFArgs([]*plan.Expr{arg, param}, map[string]*plan.Expr{"p": param}, param)
	require.NoError(t, err)
	rule := NewResetParamRefRule(t.Context(), []*plan.Expr{makePlan2StringConstExprWithType("1", true)})
	got, err := rule.ApplyExpr(guarded)
	require.NoError(t, err)
	require.Equal(t, function.SQLUDFGuardID, got.GetF().GetFunc().GetObj())
	require.True(t, sqlUDFGuardBody(got).GetLit().GetIsBin())
}

func TestJSONJoinKeyProjection(t *testing.T) {
	mock := NewMockOptimizer(false)
	for _, sql := range []string{"create table docs(j json, id int)", "create table nums(k int, z int, f float(8,2), s varchar(20), g json)"} {
		created, err := buildSingleStmt(mock, t, sql)
		require.NoError(t, err)
		registerCopyTestTable(mock, created.GetDdl().GetCreateTable().TableDef)
	}
	for _, tc := range []struct {
		sql                string
		jsonKeys, hashKeys int
	}{
		{"select count(*) from docs join nums on j->>'$.x'=k", 1, 1},
		{"select count(*) from nums join docs on k=j->>'$.x'", 1, 1},
		{"select count(*) from docs left join nums on j->>'$.x'=k", 1, 1},
		{"select k from nums left join docs on k=j->>'$.x' limit 1", 1, 1},
		{"select j,k from docs join nums on k=j->>'$.x' limit 1 offset 1", 1, 1},
		{"select count(*) from (select j from docs order by id limit 4 offset 1) d join (select k from nums limit 2) n on j->>'$.x'=k", 1, 1},
		{"select k from docs join nums on id>k and k=j->>'$.x'", 1, 1},
		{"select k from docs join nums on k=j->>'$.x' and id>z+1", 1, 1},
		{"select k from docs left join nums on id-z>1 and k=j->>'$.x'", 1, 1},
		{"select k from docs join nums on k=j->>'$.x' and id>k+rand()", 1, 1},
		{"select count(*) from docs join nums on k=j->>'$.x' where k>0 limit 1", 1, 1},
		{"select count(*) from docs join nums on k=j->>'$.x' group by k limit 1", 1, 1},
		{"select count(*) from docs join nums on k=j->>'$.x' and j->>'$.y'>0", 1, 1},
		{"select count(*) from docs join nums on k=j->>'$.x' and z=j->>'$.y'", 2, 2},
		{"select j,g from nums left join docs on j->>'$.x'=k and g->>'$.y'=id", 2, 2},
		{"select count(*) from docs join nums on k=j->>'$.x' and id%11=z%11", 1, 2},
		{"select count(*) from docs join nums on k+z=j->>'$.x'", 1, 1},
		{"select count(*) from docs join nums on j->>'$.x'=case when k%2=0 then z else k end", 1, 1},
		{"select count(*) from docs join nums on j->>'$.x'=f", 1, 1},
		{"select j from docs join nums on j->>'$.x'=coalesce(k,id)", 0, 0},
		{"select count(*) from docs join nums on j->>'$.x'=cast(s as signed)", 0, 0},
		{"select count(*) from docs join nums on j->>'$.x'=k+rand()", 0, 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			built, err := buildSingleStmt(mock, t, tc.sql)
			require.NoError(t, err)
			q := built.GetQuery()
			n := q.Nodes[q.Steps[0]]
			for len(n.Children) == 1 {
				n = q.Nodes[n.Children[0]]
			}
			require.Equal(t, plan.Node_JOIN, n.NodeType)
			var hashKeys, jsonKeys int
			for _, cond := range n.OnList {
				if HashJoinKeySide(cond) >= 0 {
					hashKeys++
				}
			}
			for _, id := range n.Children {
				for _, expr := range q.Nodes[id].ProjectList {
					if expr.GetF().GetFunc().GetObjName() == function.JSONNumericKeyName {
						jsonKeys++
					}
				}
			}
			require.Equal(t, tc.hashKeys, hashKeys)
			require.Equal(t, tc.jsonKeys, jsonKeys)
			if tc.jsonKeys > 0 {
				require.Empty(t, n.RuntimeFilterBuildList)
				require.Positive(t, q.WarningExpressionCount)
			}
		})
	}

	// A key over an already joined input must still connect the join graph.
	built, err := buildSingleStmt(mock, t, "select j from nums a join nums b on a.k=b.z join docs on j->>'$.x'=a.z")
	require.NoError(t, err)
	q := built.GetQuery()
	joins := 0
	var visit func(int32)
	visit = func(id int32) {
		n := q.Nodes[id]
		if n.NodeType == plan.Node_JOIN {
			joins++
			require.True(t, IsEquiJoin2(n.OnList))
		}
		for _, child := range n.Children {
			visit(child)
		}
	}
	visit(q.Steps[0])
	require.Equal(t, 2, joins)
}
