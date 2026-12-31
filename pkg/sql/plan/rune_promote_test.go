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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// runeColExpr is a bound column of RuneX type oid, kind CHAR or VARCHAR.
func runeColExpr(oid types.T, kind int32) *Expr {
	return &Expr{
		Typ:  plan.Type{Id: int32(oid), Width: int32(oid.RuneLen()), Scale: kind},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "c"}},
	}
}

func typedExpr(oid types.T) *Expr {
	return &Expr{Typ: plan.Type{Id: int32(oid)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "x"}}}
}

// TestPromoteRuneArguments: a RuneX argument binds as its CHAR / VARCHAR
// except in a native function, or a comparison with RuneX / string operands.
func TestPromoteRuneArguments(t *testing.T) {
	ctx := context.Background()
	r := runeColExpr(types.T_rune2, types.RuneKindChar)
	isCastTo := func(e *Expr, oid types.T, width int32) {
		require.NotNil(t, e.GetF(), e.String())
		require.Equal(t, "cast", e.GetF().Func.ObjName)
		require.Equal(t, int32(oid), e.Typ.Id)
		require.Equal(t, width, e.Typ.Width)
	}

	// a function without RuneX kernels: cast, the other argument kept
	args := []*Expr{r, typedExpr(types.T_int64)}
	out, err := promoteRuneArguments(ctx, "left", args)
	require.NoError(t, err)
	isCastTo(out[0], types.T_char, 2)
	require.Same(t, args[1], out[1])
	require.Same(t, r, args[0], "the caller's slice is not modified")

	// VARCHAR kind
	out, err = promoteRuneArguments(ctx, "concat", []*Expr{runeColExpr(types.T_rune4, types.RuneKindVarchar)})
	require.NoError(t, err)
	isCastTo(out[0], types.T_varchar, 4)

	// Rebinding an assignment promotes the source and keeps the storage target.
	target, ok := types.NewRuneType(4, true, types.CharsetUTF8)
	require.True(t, ok)
	assignment, err := forceAssignmentCastExpr(ctx, r, target.PlanType())
	require.NoError(t, err)
	name, args := funcArgs(t, assignment)
	out, err = promoteRuneArguments(ctx, name, args)
	require.NoError(t, err)
	isCastTo(out[0], types.T_char, 2)
	require.NotNil(t, out[1].GetT())
	require.Equal(t, target.PlanType(), out[1].Typ)

	// native functions keep RuneX, whatever the other operands are
	for _, name := range []string{"max", "count", "serial", "isnull"} {
		args := []*Expr{r, typedExpr(types.T_int64)}
		out, err := promoteRuneArguments(ctx, name, args)
		require.NoError(t, err)
		require.Same(t, r, out[0], name)
	}

	// comparisons keep RuneX beside RuneX, strings, NULL and string IN lists
	for _, other := range []*Expr{
		runeColExpr(types.T_rune1, types.RuneKindChar),
		typedExpr(types.T_varchar),
		typedExpr(types.T_any),
		nil,
		{Typ: plan.Type{Id: int32(types.T_tuple)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*Expr{typedExpr(types.T_char), typedExpr(types.T_varchar)}}}},
	} {
		out, err := promoteRuneArguments(ctx, "=", []*Expr{r, other})
		require.NoError(t, err)
		require.Same(t, r, out[0])
	}

	// ... and bind as a string beside a number, a temporal value, JSON or a
	// list that holds one
	for _, other := range []*Expr{
		typedExpr(types.T_int64),
		typedExpr(types.T_time),
		typedExpr(types.T_json),
		{Typ: plan.Type{Id: int32(types.T_tuple)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*Expr{typedExpr(types.T_char), typedExpr(types.T_int32)}}}},
	} {
		out, err := promoteRuneArguments(ctx, "in", []*Expr{r, other})
		require.NoError(t, err)
		isCastTo(out[0], types.T_char, 2)
	}

	// no RuneX argument: the same slice
	args = []*Expr{typedExpr(types.T_int64)}
	out, err = promoteRuneArguments(ctx, "abs", args)
	require.NoError(t, err)
	require.Equal(t, args, out)
}

// TestRuneFunctionsBindAsStrings: SQL over RuneX columns binds the functions
// that have no RuneX kernel on the CHAR / VARCHAR text, and a comparison with
// a number on the string.
func TestRuneFunctionsBindAsStrings(t *testing.T) {
	mock := newTestOptimizer(t)
	for _, sql := range []string{
		"select c1 + c3 from runes",
		"select c1 & 1 from runes",
		"select left('abcdef', c1) from runes",
		"select timestamp('2020-01-01', v1) from runes",
		"select bit_and(c3) from runes",
		"select json_arrayagg(c1) from runes",
		"select approx_count_distinct(c3) from runes",
		"select r_id from runes where c1 = 1",
		"select * from runes cross apply unnest(runes.c3, '$') u",
	} {
		mustPlan(t, mock, sql)
	}
	p := mustPlan(t, mock, "select r_id from runes where c1 = 1")
	_, args := funcArgs(t, scanFilters(t, p, "runes")[0])
	for _, a := range args {
		require.False(t, types.T(a.Typ.Id).IsRune(), a.String())
	}
}

// TestRuneCharDomainKey: the domain key of a literal compared with a RuneX
// CHAR drops trailing spaces, as for CHAR; a RuneX VARCHAR keeps them.
func TestRuneCharDomainKey(t *testing.T) {
	lit := &plan.Literal{Value: &plan.Literal_Sval{Sval: "a  "}}
	charTyp := plan.Type{Id: int32(types.T_rune1), Width: 1, Scale: types.RuneKindChar, Charset: uint32(types.CharsetUTF8)}
	got, changed := sqlEqualStringLiteral(charTyp, lit)
	require.True(t, changed)
	require.Equal(t, "a", got.GetSval())
	varTyp := charTyp
	varTyp.Scale = types.RuneKindVarchar
	_, changed = sqlEqualStringLiteral(varTyp, lit)
	require.False(t, changed)

	mock := newTestOptimizer(t)
	p := mustPlan(t, mock, "select r_id from runes where c1 = 'a' and c1 = 'a '")
	for _, f := range scanFilters(t, p, "runes") {
		require.Nil(t, f.GetLit(), "the conjunction must not fold to a constant: %s", f)
	}
}

// TestRuneConstantBytes: a RuneX constant folds to its stored bytes.
func TestRuneConstantBytes(t *testing.T) {
	mp := mpool.MustNewZero()
	typ, ok := types.NewRuneType(2, false, types.CharsetUTF8)
	require.True(t, ok)
	vec := vector.NewVec(typ, mp)
	defer vec.Free(mp)
	val, err := types.ParseValue(typ, "ab", nil)
	require.NoError(t, err)
	require.NoError(t, vector.AppendAny(vec, val, false, mp))
	got, ok := getConstantBytes(vec, false, 0)
	require.True(t, ok)
	require.Equal(t, vec.GetRawBytesAt(0), got)
	require.Len(t, got, typ.TypeSize())
}

// TestCTASColumnStorageType: a CTAS column declares the CHAR / VARCHAR its
// output stands for and is stored as the statement context stores it.
func TestCTASColumnStorageType(t *testing.T) {
	r3 := plan.Type{Id: int32(types.T_rune3), Width: 3, Scale: types.RuneKindVarchar, Charset: uint32(types.CharsetUTF8)}
	plain := ctasColumnStorageType(context.Background(), r3)
	require.Equal(t, int32(types.T_varchar), plain.Id)
	require.Equal(t, int32(3), plain.Width)

	remap := context.WithValue(context.Background(), runeRemapKey{}, true)
	stored := ctasColumnStorageType(remap, r3)
	require.Equal(t, int32(types.T_rune3), stored.Id)
	require.Equal(t, types.RuneKindVarchar, stored.Scale)

	i := plan.Type{Id: int32(types.T_int64)}
	require.Equal(t, i, ctasColumnStorageType(remap, i))
}

// TestRuneCTASFollowsGate: CREATE TABLE AS SELECT from a RuneX column stores
// RuneX only while the variable is on.
func TestRuneCTASFollowsGate(t *testing.T) {
	for _, c := range []struct {
		value any
		want  types.T
	}{{int64(1), types.T_rune1}, {int64(0), types.T_char}} {
		ctx := runeMockContext(t, c.value)
		p := buildRuneDDL(t, ctx, "create table ct as select c1 from runes")
		require.Equal(t, c.want, colTypeByName(t, p.GetDdl().GetCreateTable().GetTableDef(), "c1").Oid)
	}
}

// TestWithShortCharStorage: the context decision overrides the variable.
func TestWithShortCharStorage(t *testing.T) {
	for _, c := range []struct {
		value any
		fixed bool
		want  types.T
	}{
		{int64(0), true, types.T_rune2},
		{int64(1), false, types.T_char},
	} {
		ctx := runeMockContext(t, c.value)
		ctx.SetContext(WithShortCharStorage(ctx.GetContext(), c.fixed))
		p := buildRuneDDL(t, ctx, "create table sc (c char(2))")
		require.Equal(t, c.want, colTypeByName(t, p.GetDdl().GetCreateTable().GetTableDef(), "c").Oid)
	}
}

// TestSetOperationRuneCharCommonType: a RuneX CHAR branch is in the CHAR
// domain of a set operation.
func TestSetOperationRuneCharCommonType(t *testing.T) {
	r2 := types.Type{Oid: types.T_rune2, Width: 2, Scale: types.RuneKindChar, Charset: types.CharsetUTF8}
	got, ok := setOperationPureCharCommonType([]types.Type{r2, types.New(types.T_char, 5, 0)})
	require.True(t, ok)
	require.Equal(t, types.T_char, got.Oid)
	require.Equal(t, int32(5), got.Width)
	r2.Scale = types.RuneKindVarchar
	_, ok = setOperationPureCharCommonType([]types.Type{types.New(types.T_char, 5, 0), r2})
	require.False(t, ok)
}

// TestRuneAlterModifyToJSON: a RuneX column changes type as the CHAR /
// VARCHAR it stands for, so it may become JSON.
func TestRuneAlterModifyToJSON(t *testing.T) {
	p := buildRuneDDL(t, runeMockContext(t, int64(1)), "alter table runes modify c3 json")
	alter := p.GetDdl().GetAlterTable()
	require.NotNil(t, alter)
	require.Equal(t, types.T_json, colTypeByName(t, alter.CopyTableDef, "c3").Oid)
}
