// Copyright 2022 Matrix Origin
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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBoundExpressionConstructors(t *testing.T) {
	typ := Type{Id: 22, Width: 12, Scale: 3, NotNullable: true, Table: "t", Enumvalues: "a,b"}
	col := NewColExpr(typ, -1, 2, "key")
	require.Equal(t, &Expr{
		Typ:  typ,
		Expr: &Expr_Col{Col: &ColRef{RelPos: -1, ColPos: 2, Name: "key"}},
	}, col)
	other := NewColExpr(typ, -1, 2, "key")
	other.GetCol().Name = "changed"
	require.Equal(t, "key", col.GetCol().Name)

	lit := &Literal{Isnull: true}
	null := NewLiteralExpr(typ, lit)
	require.Equal(t, &Expr{Typ: typ, Expr: &Expr_Lit{Lit: lit}}, null)
	require.Same(t, lit, null.GetLit())
	require.NotSame(t, null.Expr, NewLiteralExpr(typ, lit).Expr)

	fn := &ObjectRef{Obj: 1<<32 | 3, ObjName: "f"}
	args := []*Expr{col, null}
	call := NewFuncExpr(typ, fn, args...)
	require.Equal(t, &Expr{
		Typ:  typ,
		Expr: &Expr_F{F: &Function{Func: fn, Args: []*Expr{col, null}}},
	}, call)
	require.Same(t, fn, call.GetF().Func)
	require.NotSame(t, call.GetF(), NewFuncExpr(typ, fn, args...).GetF())
	args[0] = other
	require.Same(t, other, call.GetF().Args[0])
	require.Nil(t, NewFuncExpr(typ, fn).GetF().Args)
	require.NotNil(t, NewFuncExpr(typ, fn, []*Expr{}...).GetF().Args)
}
