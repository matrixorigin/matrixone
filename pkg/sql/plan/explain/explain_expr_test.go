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

package explain

import (
	"bytes"
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestDescribeExprEscapesNonTextBytes(t *testing.T) {
	options := NewExplainDefaultOptions()
	for _, tc := range []struct{ value, want string }{
		{"hello 世界", "'hello 世界'"},
		{string([]byte{'a', 0, '\n', 0xff}), `'a\x00\n\xff'`},
	} {
		var out bytes.Buffer
		expr := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: tc.value}}}}
		require.NoError(t, describeExpr(context.Background(), expr, options, &out))
		require.Equal(t, tc.want, out.String())
	}

	mp := mpool.MustNew(t.Name())
	values := vector.NewVec(types.T_varchar.ToType())
	defer func() { values.Free(mp); require.Zero(t, mp.CurrNB()) }()
	require.NoError(t, vector.AppendBytes(values, []byte{'u', 0, 0xff}, false, mp))
	require.NoError(t, vector.AppendBytes(values, []byte("plain"), false, mp))
	data, err := values.MarshalBinary()
	require.NoError(t, err)
	expr := &plan.Expr{Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: 2, Data: data}}}
	var out bytes.Buffer
	require.NoError(t, describeExpr(context.Background(), expr, options, &out))
	require.Equal(t, `[u\x00\xff plain]`, out.String())
}

func TestExplainSequenceGroupKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		argc int
		want string
	}{
		{"nextval", 1, "nextval('s')"},
		{"currval", 1, "currval('s')"},
		{"setval", 2, "setval(t.src__mo_cpkey_tag, '7')"},
		{"lastval", 0, "lastval()"},
	} {
		var args []*plan.Expr
		var typs []types.Type
		for _, val := range []string{"s", "7"}[:tc.argc] {
			typs = append(typs, types.T_varchar.ToType())
			args = append(args, &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: val}}}})
		}
		if tc.name == "setval" {
			args[0].Expr = &plan.Expr_Col{Col: &plan.ColRef{Name: "t.src__mo_cpkey_tag"}}
		}
		f, err := function.GetFunctionByName(t.Context(), tc.name, typs)
		require.NoError(t, err)
		call := &plan.Function{Func: &plan.ObjectRef{Obj: f.GetEncodedOverloadID(), ObjName: tc.name}, Args: args}
		var out bytes.Buffer
		require.NoError(t, funcExprExplain(t.Context(), call, nil, NewExplainDefaultOptions(), &out))
		require.Equal(t, tc.want, out.String())
	}
}

func TestDescribeAssignmentCasts(t *testing.T) {
	for _, name := range []string{"cast", "cast_assign", "cast_ignore", "cast_strict"} {
		t.Run(name, func(t *testing.T) {
			source := types.T_int64.ToType()
			target := types.T_varchar.ToType()
			f, err := function.GetFunctionByName(t.Context(), name, []types.Type{source, target})
			require.NoError(t, err)
			arg := &plan.Expr{Typ: plan.Type{Id: int32(source.Oid)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}}
			typ := plan.Type{Id: int32(target.Oid)}
			targetArg := &plan.Expr{Typ: typ, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
			call := &plan.Function{Func: &plan.ObjectRef{Obj: f.GetEncodedOverloadID(), ObjName: name}, Args: []*plan.Expr{arg, targetArg}}
			expr := &plan.Expr{Typ: typ, Expr: &plan.Expr_F{F: call}}
			var out bytes.Buffer
			require.NoError(t, describeExpr(t.Context(), expr, NewExplainDefaultOptions(), &out))
			require.Equal(t, "cast(1 AS VARCHAR)", out.String())
		})
	}
}
