// Copyright 2021 - 2022 Matrix Origin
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
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/smartystreets/goconvey/convey"
)

func TestExpr_1(t *testing.T) {
	convey.Convey("selectAndStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		params := []bool{false, true}
		input := []string{"select 0 and 1 from dual;",
			"select false and 1 from dual;",
			"select false and true from dual;",
			"select 0 and true from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "and")
			for j, arg := range exprF.F.Args {
				convey.So(arg.Typ.Id, convey.ShouldEqual, types.T_bool)
				exprC, ok := arg.Expr.(*plan.Expr_Lit)
				if !ok {
					t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
				}
				constB, ok := exprC.Lit.Value.(*plan.Literal_Bval)
				if !ok {
					t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
				}
				convey.So(constB.Bval, convey.ShouldEqual, params[j])
			}
		}
	})
}

func TestExpr_2(t *testing.T) {
	convey.Convey("selectORStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		params := []bool{false, true}
		input := []string{"select 0 or 1 from dual;",
			"select false or 1 from dual;",
			"select false or true from dual;",
			"select 0 or true from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "or")
			for j, arg := range exprF.F.Args {
				convey.So(arg.Typ.Id, convey.ShouldEqual, types.T_bool)
				exprC, ok := arg.Expr.(*plan.Expr_Lit)
				if !ok {
					t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
				}
				constB, ok := exprC.Lit.Value.(*plan.Literal_Bval)
				if !ok {
					t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
				}
				convey.So(constB.Bval, convey.ShouldEqual, params[j])
			}
		}
	})
}

func TestExpr_3(t *testing.T) {
	convey.Convey("selectNotStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		params := []bool{false, false, true, true}
		input := []string{"select not 0 from dual;",
			"select not false from dual;",
			"select not 1 from dual;",
			"select not true from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "not")
			for _, arg := range exprF.F.Args {
				convey.So(arg.Typ.Id, convey.ShouldEqual, types.T_bool)
				exprC, ok := arg.Expr.(*plan.Expr_Lit)
				if !ok {
					t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
				}
				constB, ok := exprC.Lit.Value.(*plan.Literal_Bval)
				if !ok {
					t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
				}
				convey.So(constB.Bval, convey.ShouldEqual, params[i])
			}
		}
	})
}

func TestExpr_4(t *testing.T) {
	convey.Convey("selectEqualStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 = 1 from dual;",
			"select 1 = 1 from dual;",
			"select true = false from dual;",
			"select true = 1 from dual;",
			"select 0 = false from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "=")
		}
	})
}

func TestExpr_5(t *testing.T) {
	convey.Convey("selectLessStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 < 1 from dual;",
			"select 1 < 1 from dual;",
			"select 1 < 0 from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "<")
		}
	})
}

func TestExpr_6(t *testing.T) {
	convey.Convey("selectLessEqualStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 <= 1 from dual;",
			"select 1 <= 1 from dual;",
			"select 1 <= 0 from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "<=")
		}
	})
}

func TestExpr_7(t *testing.T) {
	convey.Convey("selectGreatStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 > 1 from dual;",
			"select 1 > 1 from dual;",
			"select 1 > 0 from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, ">")
		}
	})
}

func TestExpr_8(t *testing.T) {
	convey.Convey("selectGreatEqualStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 >= 1 from dual;",
			"select 1 >= 1 from dual;",
			"select 1 >= 0 from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, ">=")
		}
	})
}

func TestExpr_9(t *testing.T) {
	convey.Convey("selectGreatEqualStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 != 1 from dual;",
			"select 1 != 1 from dual;",
			"select 1 != 0 from dual;",
			"select 0 <> 1 from dual;",
			"select 1 <> 1 from dual;",
			"select 1 <> 0 from dual;"}

		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "<>")
		}
	})
}

func TestExpr_A(t *testing.T) {
	convey.Convey("selectAndStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 < 1 and 1 > 0 from dual;",
			"select 0 < 1 or 1 > 0 from dual;",
			"select not 0 < 1 from dual;"}
		name := []string{"and", "or", "not"}
		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, name[i])
			for _, arg := range exprF.F.Args {
				convey.So(arg.Typ.Id, convey.ShouldEqual, types.T_bool)
			}
		}
	})
}

func TestExpr_B(t *testing.T) {
	convey.Convey("selectAndStmt succ", t, func() {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		// var params []bool = []bool{false, false, true, true}
		input := []string{"select 0 < 1 and 1 > 0 && not false from dual;"}
		for i := 0; i < len(input); i++ {
			pl, err := runOneExprStmt(mock, t, input[i])
			if err != nil {
				t.Fatalf("%+v", err)
			}
			query, ok := pl.Plan.(*plan.Plan_Query)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "return type is not right"))
			}
			expr := query.Query.Nodes[1].ProjectList[0]
			exprF, ok := expr.Expr.(*plan.Expr_F)
			if !ok {
				t.Fatalf("%+v", moerr.NewInternalError(mock.ctxt.GetContext(), "the parse expr type is not right"))
			}
			convey.So(expr.Typ.Id, convey.ShouldEqual, types.T_bool)
			convey.So(exprF.F.Func.ObjName, convey.ShouldEqual, "and")
			for _, arg := range exprF.F.Args {
				convey.So(arg.Typ.Id, convey.ShouldEqual, types.T_bool)
			}
		}
	})
}

func TestConvertBitConstantToJSONPreservesBitType(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	pl, err := runOneExprStmt(mock, t, "select convert(cast(b'1' as bit(1)), json)")
	require.NoError(t, err)

	query := pl.GetQuery()
	require.NotNil(t, query)
	require.Len(t, query.Nodes, 2)
	require.Len(t, query.Nodes[1].ProjectList, 1)

	cast := query.Nodes[1].ProjectList[0].GetF()
	require.NotNil(t, cast)
	require.Equal(t, "cast", cast.Func.ObjName)
	require.Len(t, cast.Args, 2)
	require.Equal(t, int32(types.T_bit), cast.Args[0].Typ.Id)
	require.Equal(t, int32(1), cast.Args[0].Typ.Width)
}

func TestConstantFoldBitCastPreservesBitType(t *testing.T) {
	for _, tc := range []struct {
		name    string
		literal string
		width   int32
	}{
		{name: "bit1", literal: "b'1'", width: 1},
		{name: "bit8", literal: "b'11111111'", width: 8},
		{name: "bit9", literal: "b'100001010'", width: 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			pl, err := runOneExprStmt(mock, t, fmt.Sprintf("select convert(cast(%s as bit(%d)), json)", tc.literal, tc.width))
			require.NoError(t, err)

			cast := pl.GetQuery().Nodes[1].ProjectList[0].GetF()
			require.NotNil(t, cast)
			require.Len(t, cast.Args, 2)

			node := &plan.Node{ProjectList: []*plan.Expr{DeepCopyExpr(cast.Args[0])}}
			rule.NewConstantFold(false).Apply(node, nil, mock.CurrentContext().GetProcess())

			folded := node.ProjectList[0]
			require.Equal(t, int32(types.T_bit), folded.Typ.Id)
			require.Equal(t, tc.width, folded.Typ.Width)
			require.NotNil(t, folded.GetLit())
		})
	}
}

func TestConvertBitConstantToJSONAfterConstantFold(t *testing.T) {
	for _, tc := range []struct {
		name    string
		literal string
		width   int32
		payload string
	}{
		{name: "bit1", literal: "b'1'", width: 1, payload: `"AQ=="`},
		{name: "bit8", literal: "b'11111111'", width: 8, payload: `"/w=="`},
		{name: "bit9", literal: "b'100001010'", width: 9, payload: `"AQo="`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			pl, err := runOneExprStmt(mock, t, fmt.Sprintf("select convert(cast(%s as bit(%d)), json)", tc.literal, tc.width))
			require.NoError(t, err)

			expr := DeepCopyExpr(pl.GetQuery().Nodes[1].ProjectList[0])
			folded, err := ConstantFold(batch.EmptyForConstFoldBatch, expr, mock.CurrentContext().GetProcess(), false, true)
			require.NoError(t, err)

			vec, free, err := colexec.GetReadonlyResultFromExpression(
				mock.CurrentContext().GetProcess(), folded, []*batch.Batch{batch.EmptyForConstFoldBatch})
			require.NoError(t, err)
			defer free()
			require.Equal(t, types.T_json, vec.GetType().Oid)
			value := types.DecodeJson(vec.GetBytesAt(0))
			// Constant-fold results are stored in a vector, so BIT uses the
			// legacy-readable BLOB envelope while retaining its logical subtype.
			require.Equal(t, bytejson.TpCodeBlob, value.Type)
			require.Equal(t, "BIT", value.TYPE())
			require.Equal(t, tc.payload, value.String())
			unquoted, err := value.Unquote()
			require.NoError(t, err)
			require.Equal(t, strings.Trim(tc.payload, `"`), unquoted)
			payloadLen, ok := bytejson.BinaryJSONPayloadLen(value)
			require.True(t, ok)
			require.Equal(t, (int(tc.width)+7)/8, payloadLen)
		})
	}
}

func TestEnumToJSONQuotesDisplayValueDuringBinding(t *testing.T) {
	for _, tc := range []struct {
		name       string
		enumValues string
		nullable   bool
	}{
		{name: "text label", enumValues: "alpha,beta"},
		{name: "json-looking label", enumValues: `{"a":1},1`},
		{name: "nullable column", enumValues: "alpha,beta", nullable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			column := mock.ctxt.tables["nation"].Cols[1]
			column.Typ = plan.Type{
				Id:          int32(types.T_enum),
				Enumvalues:  tc.enumValues,
				NotNullable: !tc.nullable,
			}

			for _, sql := range []string{
				"select convert(n_name, json) from nation",
				"select cast(n_name as json) from nation",
			} {
				pl, err := runOneExprStmt(mock, t, sql)
				require.NoError(t, err, sql)

				expr := pl.GetQuery().Nodes[1].ProjectList[0]
				require.Equal(t, int32(types.T_json), expr.Typ.Id, sql)
				cast := expr.GetF()
				require.NotNil(t, cast, sql)
				require.Equal(t, "cast", cast.Func.ObjName, sql)
				require.Len(t, cast.Args, 2, sql)
				quoted := cast.Args[0].GetF()
				require.NotNil(t, quoted, sql)
				require.Equal(t, "json_quote", quoted.Func.ObjName, sql)
				require.Len(t, quoted.Args, 1, sql)
				displayValue := quoted.Args[0].GetF()
				require.NotNil(t, displayValue, sql)
				require.Equal(t, moEnumCastIndexToValueFun, displayValue.Func.ObjName, sql)
			}
		})
	}
}

func TestEnumAndSetKeepStoredValuesInExpressionContexts(t *testing.T) {
	tests := []struct {
		name        string
		typ         plan.Type
		sql         string
		wantDisplay bool
	}{
		{
			name: "enum numeric arithmetic",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name + 0 from nation",
		},
		{
			name: "enum numeric unary minus",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select -n_name from nation",
		},
		{
			name: "set bitwise unary complement",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select ~n_name from nation",
		},
		{
			name: "enum numeric comparison",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name = 1 from nation",
		},
		{
			name: "enum numeric in list",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name in (1, 2) from nation",
		},
		{
			name: "enum explicit numeric cast",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select cast(n_name as signed) from nation",
		},
		{
			name: "enum numeric function",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select abs(n_name) from nation",
		},
		{
			name: "enum numeric column comparison",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name = n_regionkey from nation",
		},
		{
			name: "enum numeric between",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name between n_regionkey and 2 from nation",
		},
		{
			name: "enum non-literal numeric in list",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name in (n_regionkey) from nation",
		},
		{
			name: "enum unary numeric comparison",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name = +1 from nation",
		},
		{
			name:        "enum mixed string and numeric in list",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select n_name in ('a', 2) from nation",
			wantDisplay: true,
		},
		{
			name:        "enum string function",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select length(n_name) from nation",
			wantDisplay: true,
		},
		{
			name:        "enum coalesce",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select coalesce(null, n_name) from nation",
			wantDisplay: true,
		},
		{
			name: "set numeric arithmetic",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select n_name + 0 from nation",
		},
		{
			name: "set bitwise operation",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select n_name & 1 from nation",
		},
		{
			name: "set explicit numeric cast",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select cast(n_name as signed) from nation",
		},
		{
			name: "set numeric function",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select abs(n_name) from nation",
		},
		{
			name: "set numeric column comparison",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select n_name = n_regionkey from nation",
		},
		{
			name: "set numeric between",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select n_name between n_regionkey and 5 from nation",
		},
		{
			name: "set non-literal numeric in list",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select n_name in (n_regionkey) from nation",
		},
		{
			name: "set unary numeric comparison",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select n_name = +1 from nation",
		},
		{
			name:        "enum string comparison",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select concat(n_name, '') = 'a' from nation",
			wantDisplay: true,
		},
		{
			name:        "set string comparison",
			typ:         plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:         "select n_name = 'x,z' from nation",
			wantDisplay: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.tables["nation"].Cols[1].Typ = tc.typ

			pl, err := runOneExprStmt(mock, t, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.wantDisplay, containsEnumOrSetDisplayValue(pl.GetQuery().Nodes[1].ProjectList[0]))
		})
	}
}

func TestEnumAndSetNumericContractsUseStoredValues(t *testing.T) {
	tests := []struct {
		name        string
		typ         plan.Type
		sql         string
		wantDisplay bool
	}{
		{
			name: "enum explicit numeric cast",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select cast(n_name as signed) from nation",
		},
		{
			name: "enum numeric function",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select abs(n_name) from nation",
		},
		{
			name: "enum numeric column comparison",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name = n_nationkey from nation",
		},
		{
			name: "enum between numeric bounds",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name between 1 and 2 from nation",
		},
		{
			name: "enum in numeric column list",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name in (n_nationkey) from nation",
		},
		{
			name: "enum comparison unary numeric literal",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select n_name = +1 from nation",
		},
		{
			name:        "enum label inside numeric cast",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select cast(concat(n_name, '0') as unsigned) from nation",
			wantDisplay: true,
		},
		{
			name:        "nested character cast",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select cast(cast(n_name as char) as signed) from nation",
			wantDisplay: true,
		},
		{
			name:        "string fallback inside numeric cast",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select cast(ifnull(n_name, 'a') as unsigned) from nation",
			wantDisplay: true,
		},
		{
			name:        "nested arithmetic reads label",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select cast(abs(concat(n_name, '0')) as unsigned) from nation",
			wantDisplay: true,
		},
		{
			name: "nested numeric cast reads ordinal",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select cast(cast((n_name) as unsigned) as decimal(10,2)) from nation",
		},
		{
			name: "double cast of a selected enum",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select cast(if(n_nationkey = 1, n_name, 1) as double) from nation",
		},
		{
			name: "decimal cast of a selected enum",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select cast(if(n_nationkey = 1, n_name, 1) as decimal(10,0)) from nation",
		},
		{
			name: "year consumes a set bitmap",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "1,9"},
			sql:  "select cast(cast(n_name as year) as unsigned) from nation",
		},
		{
			name: "year consumes an enum ordinal",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "1,9"},
			sql:  "select cast(n_name as year) from nation",
		},
		{
			name: "double cast of a nullable enum branch",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "1,9"},
			sql:  "select cast(if(n_nationkey = 1, n_name, null) as double) from nation",
		},
		{
			name: "mod consumes a selected enum ordinal",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "1,9"},
			sql:  "select cast(mod(if(n_nationkey = 1, n_name, 1), 5) as signed) from nation",
		},
		{
			name: "numeric argument of a string function",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select cast(lpad('1', n_name, '7') as unsigned) from nation",
		},
		{
			name: "numeric argument of format",
			typ:  plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:  "select cast(format(n_name, 0) as unsigned) from nation",
		},
		{
			name:        "set label inside numeric cast",
			typ:         plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b,"},
			sql:         "select cast(length(n_name) as unsigned) from nation",
			wantDisplay: true,
		},
		{
			name: "set bitmap inside modulo",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b,"},
			sql:  "select cast(concat(mod(n_name, n_name), '0') as unsigned) from nation",
		},
		{
			name:        "enum explicit string cast control",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select cast(n_name as char) from nation",
			wantDisplay: true,
		},
		{
			name:        "enum string comparison control",
			typ:         plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			sql:         "select concat(n_name, '') = 'a' from nation",
			wantDisplay: true,
		},
		{
			name: "set numeric function",
			typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:  "select abs(n_name) from nation",
		},
		{
			name:        "set string function control",
			typ:         plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			sql:         "select length(n_name) from nation",
			wantDisplay: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.tables["nation"].Cols[1].Typ = tc.typ

			pl, err := runOneExprStmt(mock, t, tc.sql)
			require.NoError(t, err)
			require.Equal(t, tc.wantDisplay, containsEnumOrSetDisplayValue(pl.GetQuery().Nodes[1].ProjectList[0]))
		})
	}
}

func TestGroupedMySQLSpecialNumericContextsRecoverStoredValues(t *testing.T) {
	tests := []struct {
		name         string
		sql          string
		functionName string
		definition   string
	}{
		{name: "grouped enum", sql: "select e + 0 from enum_order_t group by e", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "derived grouped enum", sql: "select d.e + 0 from (select e from enum_order_t group by e) d", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "cte grouped enum", sql: "with c as (select e from enum_order_t group by e) select e + 0 from c", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "having grouped enum", sql: "select e from enum_order_t group by e having e + 0 > 1", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "window over grouped enum", sql: "select e + 0, sum(e + 0) over () from enum_order_t group by e", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "grouped set", sql: "select s + 0 from enum_order_t group by s", functionName: moSetCastValueToIndexFun, definition: "red,green,blue"},
		{name: "grouped enum numeric IN", sql: "select e in (1, 2) from enum_order_t group by e", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "grouped enum numeric NOT IN", sql: "select e not in (1, 2) from enum_order_t group by e", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "grouped enum numeric IN subquery", sql: "select e in (select 1) from enum_order_t group by e", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "grouped enum numeric NOT IN subquery", sql: "select e not in (select 1) from enum_order_t group by e", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "numeric NOT IN grouped enum subquery", sql: "select 1 not in (select e from enum_order_t group by e)", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "grouped enum numeric ANY subquery", sql: "select 1 = any (select e from enum_order_t group by e)", functionName: moEnumCastValueToIndexFun, definition: "low,mid,high"},
		{name: "grouped set numeric IN", sql: "select s in (1, 3) from enum_order_t group by s", functionName: moSetCastValueToIndexFun, definition: "red,green,blue"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock(t)
			logicPlan, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)

			require.Nil(t, findPlanFunctionExpr(logicPlan, tc.functionName),
				"grouped %s should use retained storage, not reconstruct it from a label", tc.definition)
		})
	}

	t.Run("tuple IN subquery recovers each side by position", func(t *testing.T) {
		logicPlan, err := runOneStmt(newMySQLSpecialOrderMock(t), t,
			"select (e, 1) in (select 1, e from enum_order_t group by e) from enum_order_t group by e")
		require.NoError(t, err)
		require.Nil(t, findPlanFunctionExpr(logicPlan, moEnumCastValueToIndexFun),
			"both grouped ENUM inputs retain their storage values")
	})

	t.Run("row-level conversion remains raw", func(t *testing.T) {
		logicPlan, err := runOneStmt(newMySQLSpecialOrderMock(t), t,
			"select e + 0 from enum_order_t")
		require.NoError(t, err)
		require.Nil(t, findPlanFunctionExpr(logicPlan, moEnumCastValueToIndexFun))
	})

	t.Run("numeric group key remains numeric", func(t *testing.T) {
		logicPlan, err := runOneStmt(newMySQLSpecialOrderMock(t), t,
			"select e + 0 from enum_order_t group by e + 0")
		require.NoError(t, err)
		require.Nil(t, findPlanFunctionExpr(logicPlan, moEnumCastValueToIndexFun))
	})

	t.Run("explicit lexical cast clears provenance", func(t *testing.T) {
		logicPlan, err := runOneStmt(newMySQLSpecialOrderMock(t), t,
			"select cast(e as char) + 0 from enum_order_t group by e")
		require.NoError(t, err)
		require.Nil(t, findPlanFunctionExpr(logicPlan, moEnumCastValueToIndexFun))
	})

	t.Run("mixed IN list keeps display comparison", func(t *testing.T) {
		logicPlan, err := runOneStmt(newMySQLSpecialOrderMock(t), t,
			"select e in ('low', 1) from enum_order_t group by e")
		require.NoError(t, err)
		require.Nil(t, findPlanFunctionExpr(logicPlan, moEnumCastValueToIndexFun))
	})

	t.Run("empty enum label does not enable lossy recovery", func(t *testing.T) {
		mock := newMySQLSpecialOrderMock(t)
		mock.ctxt.tables["enum_duplicate_t"].Cols[0].Typ = plan.Type{
			Id: int32(types.T_enum), Enumvalues: ",a",
		}
		logicPlan, err := runOneStmt(mock, t,
			"select e + 0 from enum_duplicate_t group by e")
		require.NoError(t, err)
		require.Nil(t, findPlanFunctionExpr(logicPlan, moEnumCastValueToIndexFun))
	})

	t.Run("ENUM conversion remains on the legacy overload", func(t *testing.T) {
		legacy, err := BindFuncExprImplByPlanExpr(context.Background(), moEnumCastValueToIndexFun, []*plan.Expr{
			makePlan2StringConstExprWithType("a,b"),
			makePlan2StringConstExprWithType("a"),
		})
		require.NoError(t, err)
		_, overloadID := planfunction.DecodeOverloadID(legacy.GetF().Func.Obj)
		require.Zero(t, overloadID)

		_, err = BindFuncExprImplByPlanExpr(context.Background(), moEnumCastValueToIndexFun, []*plan.Expr{
			makePlan2StringConstExprWithType("a,b"),
			makePlan2StringConstExprWithType(""),
			makePlan2BoolConstExprWithType(true),
		})
		require.Error(t, err)
	})
}

func TestGroupedEnumRecoveryExecutesAfterPlanRoundTrip(t *testing.T) {
	proc := testutil.NewProcess(t)
	storageType := &plan.Type{
		Id: int32(types.T_enum), Enumvalues: "2,red", NotNullable: false,
	}
	nullDisplay := makePlan2NullConstExprWithType()
	nullDisplay.Typ.Id = int32(types.T_varchar)

	tests := []struct {
		name     string
		display  *plan.Expr
		want     types.Enum
		wantNull bool
	}{
		{name: "ordinal zero", display: makePlan2StringConstExprWithType(""), want: 0},
		{name: "numeric-looking label", display: makePlan2StringConstExprWithType("2"), want: 1},
		{name: "ordinary label", display: makePlan2StringConstExprWithType("red"), want: 2},
		{name: "null remains null", display: nullDisplay, wantNull: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := makeMySQLSpecialNumericValue(context.Background(), tc.display, storageType)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_enum), expr.Typ.Id)
			require.Equal(t, storageType.Enumvalues, expr.Typ.Enumvalues)
			require.Equal(t, !tc.wantNull, expr.Typ.NotNullable)

			payload, err := proto.Marshal(expr)
			require.NoError(t, err)
			var restored plan.Expr
			require.NoError(t, proto.Unmarshal(payload, &restored))
			require.True(t, proto.Equal(expr, &restored))
			requireRegisteredEnumRecoveryFunctions(t, &restored)

			executor, err := colexec.NewExpressionExecutor(proc, &restored)
			require.NoError(t, err)
			defer executor.Free()
			result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, types.T_enum, result.GetType().Oid)
			if tc.wantNull {
				require.True(t, result.GetNulls().Contains(0))
				return
			}
			require.False(t, result.GetNulls().Contains(0))
			require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[types.Enum](result)[0])
		})
	}
}

func requireRegisteredEnumRecoveryFunctions(t *testing.T, expr *plan.Expr) {
	t.Helper()
	if functionExpr := expr.GetF(); functionExpr != nil {
		name := functionExpr.Func.GetObjName()
		_, err := planfunction.GetFunctionById(context.Background(), functionExpr.Func.Obj)
		require.NoError(t, err, "serialized function ID %d (%s) must exist in the registry",
			functionExpr.Func.Obj, name)
		for _, arg := range functionExpr.Args {
			requireRegisteredEnumRecoveryFunctions(t, arg)
		}
	}
}

func TestIsBitwiseBinaryOp(t *testing.T) {
	for _, op := range []tree.BinaryOp{
		tree.BIT_XOR,
		tree.BIT_OR,
		tree.BIT_AND,
		tree.LEFT_SHIFT,
		tree.RIGHT_SHIFT,
	} {
		require.True(t, isBitwiseBinaryOp(op))
	}
	require.False(t, isBitwiseBinaryOp(tree.PLUS))
}

func containsEnumOrSetDisplayValue(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if isEnumOrSetDisplayValueExpr(expr) {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if containsEnumOrSetDisplayValue(arg) {
				return true
			}
		}
	}
	return false
}

func TestEnumDisplayValueToJSONUsesJSONQuoteInPlannerCasts(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t)).GetContext()
	displayExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: moEnumCastIndexToValueFun},
		}},
	}
	jsonType := plan.Type{Id: int32(types.T_json)}

	expr, err := makePlan2CastExpr(ctx, DeepCopyExpr(displayExpr), jsonType)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_json), expr.Typ.Id)
	require.Equal(t, "cast", expr.GetF().Func.ObjName)
	require.Equal(t, "json_quote", expr.GetF().Args[0].GetF().Func.ObjName)

	expr, err = forceAssignmentCastExpr(ctx, DeepCopyExpr(displayExpr), jsonType)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_json), expr.Typ.Id)
	require.Equal(t, "cast", expr.GetF().Func.ObjName)
	require.Equal(t, "json_quote", expr.GetF().Args[0].GetF().Func.ObjName)

	expr, err = forceCastExpr2(ctx, DeepCopyExpr(displayExpr), types.T_json.ToType(), &plan.Expr{Typ: jsonType})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_json), expr.Typ.Id)
	require.Equal(t, "cast", expr.GetF().Func.ObjName)
	require.Equal(t, "json_quote", expr.GetF().Args[0].GetF().Func.ObjName)
}

func TestRawMySQLSpecialTypeToJSONUsesDisplayValue(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t)).GetContext()
	for _, typ := range []plan.Type{
		{Id: int32(types.T_enum), Enumvalues: "a,b,"},
		{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
	} {
		raw := &plan.Expr{
			Typ: typ,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: 1,
				ColPos: 2,
				Name:   "special",
			}},
		}

		got, rewritten, err := rewriteMySQLSpecialTypeDisplayCast(
			ctx, raw, plan.Type{Id: int32(types.T_json)},
		)
		require.NoError(t, err)
		require.True(t, rewritten)
		require.Equal(t, "cast", got.GetF().Func.ObjName)
		require.Equal(t, "json_quote", got.GetF().Args[0].GetF().Func.ObjName)
		require.True(t, isEnumOrSetDisplayValueExpr(got.GetF().Args[0].GetF().Args[0]))
	}
}

func TestSetDisplayValueToJSONUsesJSONQuoteInPlannerCasts(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t)).GetContext()
	displayExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: moSetCastIndexToValueFun},
		}},
	}
	jsonType := plan.Type{Id: int32(types.T_json)}

	expr, err := makePlan2CastExpr(ctx, DeepCopyExpr(displayExpr), jsonType)
	require.NoError(t, err)
	require.Equal(t, "cast", expr.GetF().Func.ObjName)
	require.Equal(t, "json_quote", expr.GetF().Args[0].GetF().Func.ObjName)

	expr, err = forceAssignmentCastExpr(ctx, DeepCopyExpr(displayExpr), jsonType)
	require.NoError(t, err)
	require.Equal(t, "cast", expr.GetF().Func.ObjName)
	require.Equal(t, "json_quote", expr.GetF().Args[0].GetF().Func.ObjName)

	expr, err = forceCastExpr2(ctx, DeepCopyExpr(displayExpr), types.T_json.ToType(), &plan.Expr{Typ: jsonType})
	require.NoError(t, err)
	require.Equal(t, "cast", expr.GetF().Func.ObjName)
	require.Equal(t, "json_quote", expr.GetF().Args[0].GetF().Func.ObjName)
}

func TestSetDisplayValueNumericCastUsesStoredBitmap(t *testing.T) {
	raw := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: ",a"},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: 1,
			ColPos: 2,
		}},
	}
	displayExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: moSetCastIndexToValueFun},
			Args: []*plan.Expr{{}, raw},
		}},
	}

	for _, target := range []plan.Type{
		{Id: int32(types.T_int64)},
		{Id: int32(types.T_uint64)},
	} {
		got, rewritten, err := rewriteMySQLSpecialTypeDisplayCast(
			NewMockCompilerContext(true, newPlanTestProcess(t)).GetContext(), displayExpr, target,
		)
		require.NoError(t, err)
		require.False(t, rewritten)
		require.Equal(t, raw.GetCol(), got.GetCol())
		require.Empty(t, got.Typ.Enumvalues)
		require.NotSame(t, raw, got)
	}
}

func TestJSONSourceCastsAreNotSkipped(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t)).GetContext()
	jsonExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_json)},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{ColPos: 0, Name: "j"},
		},
	}

	textType := plan.Type{Id: int32(types.T_text)}
	expr, err := appendCastBeforeExpr(ctx, DeepCopyExpr(jsonExpr), textType)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_text), expr.Typ.Id)
	require.Equal(t, "cast", expr.GetF().Func.ObjName)

	blobExpr, err := makePlan2CastExpr(ctx, DeepCopyExpr(jsonExpr), plan.Type{Id: int32(types.T_blob)})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_blob), blobExpr.Typ.Id)
	require.Equal(t, "cast", blobExpr.GetF().Func.ObjName)
}

func TestJSONComparisonOperandDomains(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sql         string
		left, right types.T
	}{
		{name: "numeric", sql: "select cast('3' as json) > 1", left: types.T_json, right: types.T_int64},
		{name: "string", sql: "select cast('\"active\"' as json) = 'active'", left: types.T_varchar, right: types.T_varchar},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			pl, err := runOneExprStmt(mock, t, tc.sql)
			require.NoError(t, err)

			args := pl.GetQuery().Nodes[1].ProjectList[0].GetF().Args
			require.Len(t, args, 2)
			require.Equal(t, int32(tc.left), args[0].Typ.Id)
			require.Equal(t, int32(tc.right), args[1].Typ.Id)
		})
	}
}

func TestCoalesceLargeJSONCharacterFallbackIsLossless(t *testing.T) {
	value := strings.Repeat("x", types.MaxVarcharLen+1024)
	jsonText := `{"payload":"` + value + `"}`
	expected := `{"payload": "` + value + `"}`
	require.Greater(t, len(expected), int(types.MaxVarcharLen))

	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	pl, err := runOneExprStmt(mock, t, "select coalesce(cast('"+jsonText+"' as json), '{}', 0)")
	require.NoError(t, err)

	expr := pl.GetQuery().Nodes[1].ProjectList[0]
	require.Equal(t, int32(types.T_text), expr.Typ.Id)
	require.Zero(t, expr.Typ.Width)

	proc := testutil.NewProc(t)
	defer proc.Free()
	executor, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer executor.Free()

	result, err := executor.Eval(proc, nil, nil)
	require.NoError(t, err)
	require.False(t, result.GetNulls().Contains(0))
	got := result.GetStringAt(0)
	require.Len(t, got, len(expected))
	require.Equal(t, expected, got)
}

func TestJSONBooleanEqualityPreservesOperandTypes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sql   string
		left  types.T
		right types.T
	}{
		{name: "equal JSON left", sql: `select cast('"true"' as json) = true`, left: types.T_json, right: types.T_bool},
		{name: "not equal JSON right", sql: `select true != cast('"true"' as json)`, left: types.T_bool, right: types.T_json},
		{name: "null safe JSON left", sql: `select cast('"true"' as json) <=> true`, left: types.T_json, right: types.T_bool},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			pl, err := runOneExprStmt(mock, t, tc.sql)
			require.NoError(t, err)

			args := pl.GetQuery().Nodes[1].ProjectList[0].GetF().Args
			require.Len(t, args, 2)
			require.Equal(t, int32(tc.left), args[0].Typ.Id)
			require.Equal(t, int32(tc.right), args[1].Typ.Id)
		})
	}
}

func runOneExprStmt(opt Optimizer, t *testing.T, sql string) (*plan.Plan, error) {
	stmts, err := mysql.Parse(opt.CurrentContext().GetContext(), sql, 1)
	if err != nil {
		return nil, err
	}
	ctx := opt.CurrentContext()

	var pl *plan.Plan
	for _, ast := range stmts {
		pl, err = BuildPlan(ctx, ast, false, nil)
		if err != nil {
			return nil, err
		}
	}
	return pl, nil
}

func TestMakeTimeBinaryLiteralBindAndExecute(t *testing.T) {
	tests := []struct {
		name         string
		sql          string
		want         string
		wantNull     bool
		wantOverflow bool
	}{
		{name: "hex hour", sql: "select cast(maketime(X'0102', 0, 0) as varchar)", want: "258:00:00"},
		{name: "hex hour empty", sql: "select cast(maketime(X'', 0, 0) as varchar)", want: "00:00:00"},
		{name: "hex hour max int64", sql: "select cast(maketime(X'7FFFFFFFFFFFFFFF', 0, 0) as varchar)", wantNull: true},
		{name: "hex hour max int64 plus one", sql: "select cast(maketime(X'8000000000000000', 0, 0) as varchar)", wantOverflow: true},
		{name: "hex hour uint64 overflow", sql: "select cast(maketime(X'FFFFFFFFFFFFFFFF', 0, 0) as varchar)", wantOverflow: true},
		{name: "hex hour wider than uint64", sql: "select cast(maketime(X'FFFFFFFFFFFFFFFFFF', 0, 0) as varchar)", wantOverflow: true},
		{name: "hex hour wide leading zeros", sql: "select cast(maketime(X'000000000000000001', 0, 0) as varchar)", want: "01:00:00"},
		{name: "hex minute", sql: "select cast(maketime(12, X'01', 0) as varchar)", want: "12:01:00"},
		{name: "hex minute overflow", sql: "select cast(maketime(12, X'FFFFFFFFFFFFFFFFFF', 0) as varchar)", wantOverflow: true},
		{name: "hex minute wide leading zeros", sql: "select cast(maketime(12, X'000000000000000001', 0) as varchar)", want: "12:01:00"},
		{name: "hex second", sql: "select cast(maketime(12, 0, X'01') as varchar)", want: "12:00:01"},
		{name: "hex second wide leading zeros", sql: "select cast(maketime(12, 0, X'000000000000000001') as varchar)", want: "12:00:01"},
		{name: "hex second wide leading zero max", sql: "select cast(maketime(12, 0, X'00000000000000003B') as varchar)", want: "12:00:59"},
		{name: "hex second wider overflow", sql: "select cast(maketime(12, 0, X'010000000000000000') as varchar)", wantNull: true},
		{name: "bit second", sql: "select cast(maketime(12, 0, B'00000001') as varchar)", want: "12:00:01"},
		{name: "binary string second", sql: "select cast(maketime(12, 0, cast('01' as binary(2))) as varchar)", want: "12:00:01.000000"},
		{name: "empty string second coerces to zero", sql: "select cast(maketime(12, 34, '') as varchar)", want: "12:34:00.000000"},
		{name: "nonnumeric string second coerces to zero", sql: "select cast(maketime(12, 34, 'foo') as varchar)", want: "12:34:00.000000"},
		{name: "plain strings", sql: "select cast(maketime('12.7', '15.8', '30.9') as varchar)", want: "12:15:30.900000"},
		{name: "decimal second", sql: "select cast(maketime(12, 34, cast('56.789012' as decimal(20, 6))) as varchar)", want: "12:34:56.789012"},
		{name: "decimal minute below half", sql: "select cast(maketime(12, cast('59.49999999999999999999' as decimal(30, 20)), cast('0' as decimal(2, 1))) as varchar)", want: "12:59:00.0"},
		{name: "decimal minute at half", sql: "select cast(maketime(12, cast('58.5' as decimal(3, 1)), 0) as varchar)", want: "12:59:00"},
		{name: "decimal64 minute below half", sql: "select cast(maketime(12, cast('58.499999999999999' as decimal(17, 15)), 0) as varchar)", want: "12:58:00"},
		{name: "decimal minute rounds out of range", sql: "select maketime(12, cast('59.5' as decimal(3, 1)), 0)", wantNull: true},
		{name: "decimal hour below half", sql: "select cast(maketime(cast('12.49999999999999999999' as decimal(30, 20)), 0, 0) as varchar)", want: "12:00:00"},
		{name: "negative decimal hour at half", sql: "select cast(maketime(cast('-12.5' as decimal(3, 1)), 0, 0) as varchar)", want: "-13:00:00"},
		{name: "decimal hour positive overflow", sql: "select cast(maketime(cast('99999999999999999999999999999999999999' as decimal(38, 0)), 0, 0) as varchar)", wantOverflow: true},
		{name: "decimal hour negative overflow", sql: "select cast(maketime(cast('-99999999999999999999999999999999999999' as decimal(38, 0)), 0, 0) as varchar)", wantOverflow: true},
		{name: "decimal256 hour below half", sql: "select cast(maketime(cast('12.499999999999999999999999999999' as decimal(65, 30)), 0, 0) as varchar)", want: "12:00:00"},
		{name: "decimal256 hour at half", sql: "select cast(maketime(cast('12.500000000000000000000000000000' as decimal(65, 30)), 0, 0) as varchar)", want: "13:00:00"},
		{name: "decimal256 minute below half", sql: "select cast(maketime(12, cast('58.499999999999999999999999999999' as decimal(65, 30)), 0) as varchar)", want: "12:58:00"},
		{name: "decimal256 minute at half", sql: "select cast(maketime(12, cast('58.500000000000000000000000000000' as decimal(65, 30)), 0) as varchar)", want: "12:59:00"},
		{name: "decimal256 hour positive overflow", sql: "select cast(maketime(cast('99999999999999999999999999999999999999999999999999999999999999999' as decimal(65, 0)), 0, 0) as varchar)", wantOverflow: true},
		{name: "decimal256 hour negative overflow", sql: "select cast(maketime(cast('-99999999999999999999999999999999999999999999999999999999999999999' as decimal(65, 0)), 0, 0) as varchar)", wantOverflow: true},
		{name: "safe exponent underflow", sql: "select cast(maketime(12, 34, '1e-5000') as varchar)", want: "12:34:00.000000"},
		{name: "zero mantissa huge exponent", sql: "select cast(maketime(12, 34, '0e5000') as varchar)", want: "12:34:00.000000"},
		{name: "wide zero mantissa", sql: "select cast(maketime(12, 34, '" + strings.Repeat("0", 4097) + "') as varchar)", want: "12:34:00.000000"},
		{name: "wide leading zero second", sql: "select cast(maketime(12, 34, '" + strings.Repeat("0", 4096) + "1') as varchar)", want: "12:34:01.000000"},
		{name: "wide trailing fractional zero second", sql: "select cast(maketime(12, 34, '1." + strings.Repeat("0", 4097) + "') as varchar)", want: "12:34:01.000000"},
		{name: "wide zero padding canceled by exponent", sql: "select cast(maketime(12, 34, '0." + strings.Repeat("0", 4096) + "1e4097') as varchar)", want: "12:34:01.000000"},
		{name: "wide significant fractional second", sql: "select cast(maketime(12, 34, '1." + strings.Repeat("1", 4096) + "') as varchar)", want: "12:34:01.111111"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			pl, err := runOneExprStmt(mock, t, test.sql)
			require.NoError(t, err)

			query := pl.GetQuery()
			require.NotNil(t, query)
			expr := query.Nodes[1].ProjectList[0]
			proc := testutil.NewProc(t)
			defer proc.Free()
			executor, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()

			result, err := executor.Eval(proc, nil, nil)
			if test.wantOverflow {
				require.ErrorContains(t, err, "out of range")
				return
			}
			require.NoError(t, err)
			if test.wantNull {
				require.True(t, result.GetNulls().Contains(0))
				return
			}
			require.False(t, result.GetNulls().Contains(0))
			require.Equal(t, test.want, result.GetStringAt(0))
		})
	}
}

func TestMakeTimeExtremeExactSecondBindAndExecute(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{"exponent", "select maketime(12, 34, '1e" + strings.Repeat("9", 8192) + "')"},
		{"mantissa", "select maketime(12, 34, '" + strings.Repeat("9", 4097) + "')"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			pl, err := runOneExprStmt(mock, t, test.sql)
			require.NoError(t, err)

			expr := pl.GetQuery().Nodes[1].ProjectList[0]
			proc := testutil.NewProc(t)
			defer proc.Free()
			executor, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()
			result, err := executor.Eval(proc, nil, nil)
			require.NoError(t, err)
			require.True(t, result.GetNulls().Contains(0))
		})
	}
}

func makeTimeExpr(s string, p int32) *plan.Expr {
	dt, _ := types.ParseTime(s, 0)
	return &plan.Expr{
		Typ: plan.Type{
			Id:    int32(types.T_time),
			Scale: p,
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Timeval{
					Timeval: int64(dt),
				},
			},
		},
	}
}

func makeDateExpr(s string) *plan.Expr {
	dt, _ := types.ParseDateCast(s)
	return &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_date),
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Dateval{
					Dateval: int32(dt),
				},
			},
		},
	}
}

func makeTimestampExpr(s string, p int32, loc *time.Location) *plan.Expr {
	dt, _ := types.ParseTimestamp(loc, s, p)
	return &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_timestamp),
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Timestampval{
					Timestampval: int64(dt),
				},
			},
		},
	}
}
func makeDatetimeExpr(s string, p int32) *plan.Expr {
	dt, _ := types.ParseDatetime(s, p)
	return &plan.Expr{
		Typ: plan.Type{
			Id: int32(types.T_datetime),
		},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_Datetimeval{
					Datetimeval: int64(dt),
				},
			},
		},
	}
}

func TestTime(t *testing.T) {
	s := "12:34:56"
	e := makeTimeExpr(s, 0)
	bat := batch.NewWithSize(1)
	bat.SetRowCount(1)
	executor, err := colexec.NewExpressionExecutor(testutil.NewProc(t), e)
	require.NoError(t, err)
	r, err := executor.Eval(testutil.NewProc(t), []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, r.Length())
}

func TestDatetime(t *testing.T) {
	s := "2019-12-12 12:34:56"
	e := makeDatetimeExpr(s, 0)
	bat := batch.NewWithSize(1)
	bat.SetRowCount(1)
	executor, err := colexec.NewExpressionExecutor(testutil.NewProc(t), e)
	require.NoError(t, err)
	r, err := executor.Eval(testutil.NewProc(t), []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, r.Length())
}
func TestTimestamp(t *testing.T) {
	s := "2019-12-12 12:34:56"
	e := makeTimestampExpr(s, 0, time.Local)
	bat := batch.NewWithSize(1)
	bat.SetRowCount(1)
	executor, err := colexec.NewExpressionExecutor(testutil.NewProc(t), e)
	require.NoError(t, err)
	r, err := executor.Eval(testutil.NewProc(t), []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, r.Length())
}
func TestDate(t *testing.T) {
	s := "2019-12-12"
	e := makeDateExpr(s)
	bat := batch.NewWithSize(1)
	bat.SetRowCount(1)
	executor, err := colexec.NewExpressionExecutor(testutil.NewProc(t), e)
	require.NoError(t, err)
	r, err := executor.Eval(testutil.NewProc(t), []*batch.Batch{bat}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, r.Length())
}

func TestPreparedDynamicIntervalHasVersionedUnit(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"prepare interval_units from select date_add('2026-01-01', interval ? second)")
	require.NoError(t, err)
	preparedPlan := p.GetDcl().GetPrepare().GetPlan()
	require.NotNil(t, findPlanFunctionExpr(preparedPlan, "to_calendar_interval"))
	require.Nil(t, findPlanFunctionExpr(preparedPlan, "to_interval"))
	dateAdd := findPlanFunctionExpr(preparedPlan, "date_add")
	require.NotNil(t, dateAdd)
	require.Equal(t, int64(types.MicroSecond), dateAdd.GetF().Args[2].GetLit().GetI64Val())
	features, err := plan.RequiredRemoteExpressionFeatures(preparedPlan)
	require.NoError(t, err)
	require.True(t, features.CalendarIntervalNormalization)
	require.False(t, features.LegacyIntervalUnits)
}

// Tuple extraction restores an already stored ENUM value. Its domain must
// survive binding so INSERT does not introduce a new enum conversion.
func TestSerialExtractEnumDomain(t *testing.T) {
	for _, domain := range []string{"cold,hot,warm", ",2,1"} {
		target := &plan.Expr{Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: domain}, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
		extracted, err := BindFuncExprImplByPlanExpr(context.Background(), "serial_extract", []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
			makePlan2Int64ConstExprWithType(0), target,
		})
		require.NoError(t, err)
		require.Equal(t, int32(types.T_enum), extracted.Typ.Id)
		require.Equal(t, domain, extracted.Typ.Enumvalues)
		assigned, err := funcCastForEnumType(context.Background(), extracted, target.Typ)
		require.NoError(t, err)
		require.Same(t, extracted, assigned, "same-domain stored value must not pass through input validation")
	}
}
