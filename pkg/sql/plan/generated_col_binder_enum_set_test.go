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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func bindGeneratedColRootForTest(t *testing.T, proc *process.Process, cols []string, colTypes []planpb.Type, sql string, display bool) (tree.Expr, *planpb.Expr) {
	t.Helper()
	stmt, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	binder := NewGeneratedColBinder(proc.Ctx, cols, colTypes)
	if display {
		binder.enableDisplayMySQLSpecialTypes()
	}
	expr, err := binder.BindExpr(ast, 0, true)
	require.NoError(t, err)
	return ast, expr
}

func bindGeneratedColExprForTest(t *testing.T, proc *process.Process, cols []string, colTypes []planpb.Type, sql string, display bool) *planpb.Expr {
	t.Helper()
	_, expr := bindGeneratedColRootForTest(t, proc, cols, colTypes, sql, display)
	return expr
}

func generatedColEnumSetFnsForTest(expr *planpb.Expr, names ...string) []*planpb.Function {
	var found []*planpb.Function
	var walk func(*planpb.Expr)
	walk = func(e *planpb.Expr) {
		if e == nil {
			return
		}
		if fn := e.GetF(); fn != nil && fn.Func != nil {
			for _, name := range names {
				if fn.Func.ObjName == name {
					found = append(found, fn)
				}
			}
			for _, arg := range fn.Args {
				walk(arg)
			}
		}
		if list := e.GetList(); list != nil {
			for _, item := range list.List {
				walk(item)
			}
		}
	}
	walk(expr)
	return found
}

// generatedColColExprsForTest returns every raw column reference expression
// in the tree together with its declared plan type.
func generatedColColExprsForTest(expr *planpb.Expr) []*planpb.Expr {
	var found []*planpb.Expr
	var walk func(*planpb.Expr)
	walk = func(e *planpb.Expr) {
		if e == nil {
			return
		}
		if e.GetCol() != nil {
			found = append(found, e)
		}
		if fn := e.GetF(); fn != nil {
			for _, arg := range fn.Args {
				walk(arg)
			}
		}
		if list := e.GetList(); list != nil {
			for _, item := range list.List {
				walk(item)
			}
		}
	}
	walk(expr)
	return found
}

func colExprWithPlanTypeForTest(cols []*planpb.Expr, id int32, enumvalues string) *planpb.Expr {
	for _, col := range cols {
		if col.Typ.Id == id && col.Typ.Enumvalues == enumvalues {
			return col
		}
	}
	return nil
}

// CHECK and generated-column expressions must resolve ENUM/SET column
// references to their SQL-visible display labels, exactly as the ordinary
// query binder does, with the wrapper carrying the column's own declaration.
func TestGeneratedColBinderDisplayWrappingForCheckAndGeneratedColumns(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	setT := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}

	expr := bindGeneratedColExprForTest(t, proc, []string{"e"}, []planpb.Type{enumT}, "select concat(e, '') = 'a'", true)
	fns := generatedColEnumSetFnsForTest(expr, moEnumCastIndexToValueFun)
	require.Len(t, fns, 1, "exactly one display wrapper around the ENUM reference")
	require.Equal(t, enumT.Enumvalues, fns[0].Args[0].GetLit().GetSval())
	require.NotNil(t, fns[0].Args[1].GetCol())
	require.EqualValues(t, 0, fns[0].Args[1].GetCol().ColPos)
	require.Equal(t, int32(types.T_bool), expr.Typ.Id)

	exprSet := bindGeneratedColExprForTest(t, proc, []string{"s"}, []planpb.Type{setT}, "select s = 'a'", true)
	setFns := generatedColEnumSetFnsForTest(exprSet, moSetCastIndexToValueFun)
	require.Len(t, setFns, 1, "exactly one display wrapper around the SET reference")
	require.Equal(t, setT.Enumvalues, setFns[0].Args[0].GetLit().GetSval())
	require.NotNil(t, setFns[0].Args[1].GetCol())

	// two declarations keep their own member lists: the member-order
	// mismatch must compare labels, never physical storage
	e1 := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	e2 := planpb.Type{Id: int32(types.T_enum), Enumvalues: "b,a"}
	exprPair := bindGeneratedColExprForTest(t, proc, []string{"e", "f"}, []planpb.Type{e1, e2}, "select e = f", true)
	pairFns := generatedColEnumSetFnsForTest(exprPair, moEnumCastIndexToValueFun)
	require.Len(t, pairFns, 2)
	require.Equal(t, e1.Enumvalues, pairFns[0].Args[0].GetLit().GetSval())
	require.Equal(t, e2.Enumvalues, pairFns[1].Args[0].GetLit().GetSval())
}

// Callers that do not opt in (functional-index creation and rebind) keep the
// raw storage binding they already persist.
func TestGeneratedColBinderStaysRawWithoutOptIn(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}

	expr := bindGeneratedColExprForTest(t, proc, []string{"e"}, []planpb.Type{enumT}, "select e = 'a'", false)
	require.Empty(t, generatedColEnumSetFnsForTest(expr, moEnumCastIndexToValueFun, moSetCastIndexToValueFun))
	require.NotNil(t, colExprWithPlanTypeForTest(generatedColColExprsForTest(expr), int32(types.T_enum), enumT.Enumvalues))

	bare := bindGeneratedColExprForTest(t, proc, []string{"e"}, []planpb.Type{enumT}, "select e", false)
	require.Empty(t, generatedColEnumSetFnsForTest(bare, moEnumCastIndexToValueFun))
	require.NotNil(t, bare.GetCol())
}

// Numeric contexts consume the stored ordinal/bitmap, so display wrapping must
// not survive them; the raw reference feeds the arithmetic.
func TestGeneratedColBinderNumericContextBindsRawStorage(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	setT := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}

	expr := bindGeneratedColExprForTest(t, proc, []string{"e"}, []planpb.Type{enumT}, "select e + 0", true)
	require.Empty(t, generatedColEnumSetFnsForTest(expr, moEnumCastIndexToValueFun))
	require.NotNil(t, colExprWithPlanTypeForTest(generatedColColExprsForTest(expr), int32(types.T_enum), enumT.Enumvalues))

	exprSet := bindGeneratedColExprForTest(t, proc, []string{"s"}, []planpb.Type{setT}, "select s + 0", true)
	require.Empty(t, generatedColEnumSetFnsForTest(exprSet, moSetCastIndexToValueFun))
	// The numeric contract recovers the physical bitmap: storedSetBitmapExpr
	// clears the member metadata so downstream consumers treat it as an
	// ordinary uint64, exactly like an ordinary query binding.
	require.NotNil(t, colExprWithPlanTypeForTest(generatedColColExprsForTest(exprSet), int32(types.T_uint64), ""))
}

// The CHECK bare-column root unwinds to exactly the reference shape a
// non-opt-in binding produces, for ENUM and for SET: full stored-type
// identity including the SET member list. Parenthesized bare roots qualify,
// while explicitly authored conversions are left untouched.
func TestBareColumnDisplayRootToStorageRefIdentity(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	setT := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	names := []string{"e", "s"}
	colTypes := []planpb.Type{enumT, setT}

	astEnum, wrappedEnum := bindGeneratedColRootForTest(t, proc, names, colTypes, "select e", true)
	_, legacyEnum := bindGeneratedColRootForTest(t, proc, names, colTypes, "select e", false)
	rawEnum, okEnum := bareColumnDisplayRootToStorageRef(astEnum, wrappedEnum, names, colTypes)
	require.True(t, okEnum, "bare ENUM root unwinds")
	require.Equal(t, legacyEnum, rawEnum, "unwound ENUM root is the exact markerless reference")
	require.Equal(t, enumT.Enumvalues, rawEnum.Typ.Enumvalues)

	astSet, wrappedSet := bindGeneratedColRootForTest(t, proc, names, colTypes, "select s", true)
	_, legacySet := bindGeneratedColRootForTest(t, proc, names, colTypes, "select s", false)
	rawSet, okSet := bareColumnDisplayRootToStorageRef(astSet, wrappedSet, names, colTypes)
	require.True(t, okSet, "bare SET root unwinds")
	require.Equal(t, legacySet, rawSet, "unwound SET root keeps the full stored type, member list included")
	require.Equal(t, setT.Enumvalues, rawSet.Typ.Enumvalues, "SET member list is not cleared")

	astParen, wrappedParen := bindGeneratedColRootForTest(t, proc, names, colTypes, "select (e)", true)
	rawParen, okParen := bareColumnDisplayRootToStorageRef(astParen, wrappedParen, names, colTypes)
	require.True(t, okParen, "parenthesized bare ENUM root still unwinds")
	require.Equal(t, legacyEnum, rawParen)

	// an explicitly authored conversion is not a bare column root: it stays
	// exactly as it was bound
	astAuthored, boundAuthored := bindGeneratedColRootForTest(t, proc, names, colTypes, "select cast_index_to_value('a,b', e)", false)
	sameAuthored, okAuthored := bareColumnDisplayRootToStorageRef(astAuthored, boundAuthored, names, colTypes)
	require.False(t, okAuthored, "authored converter root is untouched")
	require.Equal(t, boundAuthored, sameAuthored)
}

// The determinism gate keeps its exact legacy default: binder-injected display
// wrappers pass only in the CHECK/generated-column mode, and genuinely volatile
// functions are rejected in both modes.
func TestVolatileGateScopesDisplayConversionExemption(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	setT := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	names := []string{"e", "s"}
	colTypes := []planpb.Type{enumT, setT}

	wrappedEnum := bindGeneratedColExprForTest(t, proc, names, colTypes, "select e", true)
	require.NoError(t, checkSchemaExprForVolatileFunc(proc.Ctx, wrappedEnum, true),
		"CHECK/generated-column mode accepts the binder's own wrapper")
	require.ErrorContains(t, checkExprForVolatileFunc(proc.Ctx, wrappedEnum),
		"expression of generated column cannot refer to a non-deterministic function 'cast_index_to_value'",
		"default mode is unchanged")

	wrappedSet := bindGeneratedColExprForTest(t, proc, names, colTypes, "select s = 'a'", true)
	require.NoError(t, checkSchemaExprForVolatileFunc(proc.Ctx, wrappedSet, true))

	volatile := bindGeneratedColExprForTest(t, proc, names, colTypes, "select cast(e as char) = rand()", true)
	require.ErrorContains(t, checkSchemaExprForVolatileFunc(proc.Ctx, volatile, true),
		"non-deterministic", "true volatile functions still reject in scoped mode")
	require.ErrorContains(t, checkSchemaExprForVolatileFunc(WithLegacyTableExpressionReplay(proc.Ctx), volatile, true),
		"non-deterministic", "dump replay keeps other volatile functions restricted")
	pureVolatile := bindGeneratedColExprForTest(t, proc, names, colTypes, "select 1 = rand()", false)
	require.ErrorContains(t, checkExprForVolatileFunc(proc.Ctx, pureVolatile), "non-deterministic")

	// the family is narrowed to the two display wrappers binding injects: a
	// hand-authored reverse converter stays rejected even in scoped mode
	authoredReverse := bindGeneratedColExprForTest(t, proc, names, colTypes, "select cast_value_to_index('a,b', 'b') = e", false)
	require.ErrorContains(t, checkSchemaExprForVolatileFunc(proc.Ctx, authoredReverse, true),
		"expression of generated column cannot refer to a non-deterministic function 'cast_value_to_index'")

	// an explicitly authored display converter cannot bind in the opt-in paths:
	// its column operand arrives as the injected wrapper, and no overload
	// accepts [VARCHAR VARCHAR], so the authored form keeps its own admission
	// failure and never reaches the gate's synthesized-wrapper exemption; the
	// bindable reverse converter above keeps the exact legacy gate diagnostic
	stmtAuth, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL, "select cast_index_to_value('a,b', e) = 'b'", 1)
	require.NoError(t, err)
	defer stmtAuth.Free()
	astAuth := stmtAuth.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	authBinder := NewGeneratedColBinder(proc.Ctx, names, colTypes)
	authBinder.enableDisplayMySQLSpecialTypes()
	_, err = authBinder.BindExpr(astAuth, 0, true)
	require.ErrorContains(t, err, "invalid argument function cast_index_to_value")

	// the same authored form nested under NOT fails admission identically: the
	// opted-in truth recovery only rewrites the wrapper binding itself
	// synthesizes around a raw column reference, so an authored converter is
	// never mistaken for one of those wrappers
	stmtAuthNot, err := parsers.ParseOne(proc.Ctx, dialect.MYSQL, "select not cast_index_to_value('a,b', e)", 1)
	require.NoError(t, err)
	defer stmtAuthNot.Free()
	astAuthNot := stmtAuthNot.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
	authBinderNot := NewGeneratedColBinder(proc.Ctx, names, colTypes)
	authBinderNot.enableDisplayMySQLSpecialTypes()
	_, err = authBinderNot.BindExpr(astAuthNot, 0, true)
	require.ErrorContains(t, err, "invalid argument function cast_index_to_value")
}

// Functional-index validation keeps the exact legacy default gate: explicitly
// authored converters are rejected with the legacy diagnostics and a
// supported scalar expression passes.
func TestFunctionalIndexGateKeepsLegacyConverterRejection(t *testing.T) {
	proc := testutil.NewProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "a,b"}
	setT := planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	intT := planpb.Type{Id: int32(types.T_int64)}
	names := []string{"e", "s", "v"}
	colTypes := []planpb.Type{enumT, setT, intT}

	authoredEnum := bindGeneratedColExprForTest(t, proc, names, colTypes, "select cast_index_to_value('a,b', e)", false)
	require.Len(t, generatedColEnumSetFnsForTest(authoredEnum, moEnumCastIndexToValueFun), 1,
		"an explicitly authored converter binds without opt-in")
	require.ErrorContains(t, checkExprForVolatileFunc(proc.Ctx, authoredEnum),
		"expression of generated column cannot refer to a non-deterministic function 'cast_index_to_value'")

	authoredSet := bindGeneratedColExprForTest(t, proc, names, colTypes, "select cast_index_to_set_value('a,b', s)", false)
	require.ErrorContains(t, checkExprForVolatileFunc(proc.Ctx, authoredSet),
		"expression of generated column cannot refer to a non-deterministic function 'cast_index_to_set_value'")

	authoredReverse := bindGeneratedColExprForTest(t, proc, names, colTypes, "select cast_value_to_index('a,b', 'b') = e", false)
	require.ErrorContains(t, checkExprForVolatileFunc(proc.Ctx, authoredReverse),
		"expression of generated column cannot refer to a non-deterministic function 'cast_value_to_index'")

	positive := bindGeneratedColExprForTest(t, proc, names, colTypes, "select v + 1", false)
	require.NoError(t, checkExprForVolatileFunc(proc.Ctx, positive),
		"a supported scalar functional-index expression passes the legacy gate")
}
