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

// Package testexpr builds typed inputs for operator tests. Tests of SQL
// binding, implicit conversion or folding should use the planner instead.
package testexpr

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func Uint64(v uint64) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_uint64), NotNullable: true},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: v}}},
	}
}

func Int64(v int64) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}},
	}
}

// Func resolves an exact overload using the production registry.
func Func(t testing.TB, ctx context.Context, name string, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	expr, needsCast := Resolve(t, ctx, name, args...)
	require.False(t, needsCast, "%s needs planner-inserted casts", name)
	return expr
}

// Resolve retains the supplied operands even when the registry requests
// coercion. Only tests exercising raw executor inputs should ignore needsCast.
func Resolve(t testing.TB, ctx context.Context, name string, args ...*plan.Expr) (expr *plan.Expr, needsCast bool) {
	t.Helper()
	argTypes := make([]types.Type, len(args))
	var err error
	for i, arg := range args {
		argTypes[i], err = types.TypeFromPlan(arg.Typ)
		require.NoError(t, err)
		argTypes[i].SetNotNull(arg.Typ.NotNullable)
	}
	resolved, err := function.GetFunctionByName(ctx, name, argTypes)
	require.NoError(t, err)
	_, needsCast = resolved.ShouldDoImplicitTypeCast()
	typ := resolved.GetReturnType()
	planType := typ.PlanType()
	planType.NotNullable = typ.GetNotNull()
	return &plan.Expr{
		Typ: planType,
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: resolved.GetEncodedOverloadID(), ObjName: name},
			Args: args,
		}},
	}, needsCast
}
