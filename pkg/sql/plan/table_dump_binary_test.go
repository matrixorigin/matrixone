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
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func buildTableDumpBinaryTableDef(t *testing.T, ctx CompilerContext) *planpb.TableDef {
	t.Helper()
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t(src varchar(256), g varbinary(512) generated always as (binary src) stored)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	require.NotNil(t, def)
	return def
}

func tableDumpBinaryOverloads(expr *planpb.Expr) (overloads []int32) {
	_ = planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
		fn := node.GetF()
		if fn == nil || fn.Func == nil {
			return nil
		}
		fid, overload := function.DecodeOverloadID(fn.Func.Obj)
		if fid == function.BINARY {
			overloads = append(overloads, overload)
		}
		return nil
	})
	return overloads
}

func TestTableDumpLegacyBinaryBindingVerification(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	compiler := NewMockCompilerContext(false, proc)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	fresh := buildTableDumpBinaryTableDef(t, compiler)
	freshGenerated := FindColumn(fresh.Cols, "g").GeneratedCol
	require.Equal(t, []int32{1}, tableDumpBinaryOverloads(freshGenerated.Expr))

	legacy := DeepCopyTableDef(fresh, true)
	releasedType := func(typ *planpb.Type) {
		typ.Charset = uint32(types.CharsetLegacy)
		typ.CollationVersion = 0
		typ.CollationCoercibility = 0
		typ.CollationCoercibilitySet = false
		typ.CollationMergeConflict = false
	}
	for _, col := range legacy.Cols {
		if col != nil {
			releasedType(&col.Typ)
		}
	}
	legacyGenerated := FindColumn(legacy.Cols, "g").GeneratedCol
	legacyGenerated.Expr = DeepCopyExpr(legacyGenerated.Expr)
	require.True(t, downgradeBinaryForLegacyReplayTest(legacyGenerated.Expr))
	var binaryExpr *planpb.Expr
	_ = planpb.VisitExprTree(legacyGenerated.Expr, func(node *planpb.Expr) error {
		node.Typ.Table = ""
		releasedType(&node.Typ)
		if legacyBinaryOverload(node.GetF()) {
			binaryExpr = node
		}
		return nil
	})
	require.NotNil(t, binaryExpr)
	// The released generated assignment used an ordinary cast. Build that
	// wrapper independently rather than carrying over the fresh strict cast.
	legacyType := legacyGenerated.Expr.Typ
	var err error
	legacyGenerated.Expr, err = makePlan2CastExpr(t.Context(), binaryExpr, legacyType)
	require.NoError(t, err)
	require.Equal(t, "cast", legacyGenerated.Expr.GetF().GetFunc().GetObjName())
	require.Equal(t, []int32{0}, tableDumpBinaryOverloads(legacyGenerated.Expr))

	// Pre-PR main also selected overload 0, but retained the modern charset,
	// implicit coercibility and strict generated assignment wrapper.
	modern := DeepCopyTableDef(fresh, true)
	modernGenerated := FindColumn(modern.Cols, "g").GeneratedCol
	modernGenerated.Expr = DeepCopyExpr(modernGenerated.Expr)
	require.True(t, downgradeBinaryForLegacyReplayTest(modernGenerated.Expr))
	_ = planpb.VisitExprTree(modernGenerated.Expr, func(node *planpb.Expr) error {
		if legacyBinaryOverload(node.GetF()) {
			node.Typ.CollationCoercibilitySet = true
			node.Typ.CollationCoercibility = 2
		}
		return nil
	})
	require.Equal(t, "cast_strict", modernGenerated.Expr.GetF().GetFunc().GetObjName())
	require.Equal(t, []int32{0}, tableDumpBinaryOverloads(modernGenerated.Expr))

	t.Run("fresh binding is pinned for new dumps", func(t *testing.T) {
		sensitive, err := AnalyzeTableDumpBindings(compiler, fresh, fresh)
		require.NoError(t, err)
		require.True(t, sensitive, "a new dump must record the complete current BINARY tree")
	})

	t.Run("verified release recovers v4.2 from a current target", func(t *testing.T) {
		recovered, releasedPower, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, fresh)
		require.NoError(t, err)
		require.False(t, releasedPower)
		require.NotNil(t, recovered)
		actual := FindColumn(recovered.Cols, "g").GeneratedCol.Expr
		items := tableDumpExpressions(fresh)
		require.Len(t, items, 1)
		stmt, ast, _, err := parseTableDumpExpression(t.Context(), items[0].origin, "")
		require.NoError(t, err)
		defer stmt.Free()
		expected, err := bindTableDumpExpression(compiler, fresh, items[0], ast, 0, tableDumpBindingV42Binary, &tableDumpDefaultSession{})
		require.NoError(t, err)
		require.True(t, sameTableDumpBoundExpression(actual, expected), "recovered=%v want=%v", actual, expected)
		require.Equal(t, []int32{0}, tableDumpBinaryOverloads(actual))
		require.Equal(t, "cast", actual.GetF().GetFunc().GetObjName())
		require.Equal(t, []int32{1}, tableDumpBinaryOverloads(freshGenerated.Expr), "recovery must not mutate the planned target")
	})

	t.Run("logical main hash alone rejects ambiguous current binding", func(t *testing.T) {
		// Pre-PR main already emitted LogicalSchemaHash with capped overload 0.
		recovered, _, err := RecoverTableDumpV1BindingsForEra(compiler, fresh, TableDumpV1RandomBytesCurrent)
		require.ErrorContains(t, err, "unqualified LOAD TABLE cannot verify the historical BINARY binding")
		require.ErrorContains(t, err, "WITH RELEASE")
		require.Nil(t, recovered)
	})

	t.Run("released producer era recovers the historical binding", func(t *testing.T) {
		recovered, _, err := RecoverTableDumpV1BindingsForEra(compiler, fresh, TableDumpV1RandomBytesReleased)
		require.NoError(t, err)
		require.NotNil(t, recovered)
		actual := FindColumn(recovered.Cols, "g").GeneratedCol.Expr
		require.Equal(t, []int32{0}, tableDumpBinaryOverloads(actual))
		require.Equal(t, "cast", actual.GetF().GetFunc().GetObjName())
	})

	t.Run("unqualified SQL-only recovery rejects the ambiguous current target", func(t *testing.T) {
		recovered, _, err := RecoverTableDumpV1Bindings(compiler, fresh)
		require.ErrorContains(t, err, "unqualified LOAD TABLE cannot verify the historical BINARY binding")
		require.ErrorContains(t, err, "WITH RELEASE")
		require.Nil(t, recovered)
	})

	t.Run("verified release rejects tampered current metadata", func(t *testing.T) {
		tampered := DeepCopyTableDef(fresh, true)
		FindColumn(tampered.Cols, "g").GeneratedCol.Expr.Typ.Width++
		recovered, _, err := RecoverTableDumpV1BindingsForVerifiedRelease(compiler, tampered)
		require.ErrorContains(t, err, "table dump cannot verify bound generated expression g")
		require.Nil(t, recovered)
	})

	t.Run("pre-PR main candidate preserves the complete expression", func(t *testing.T) {
		items := tableDumpExpressions(modern)
		require.Len(t, items, 1)
		stmt, ast, _, err := parseTableDumpExpression(t.Context(), items[0].origin, "")
		require.NoError(t, err)
		defer stmt.Free()
		candidate, err := bindTableDumpExpression(compiler, modern, items[0], ast, 0, tableDumpBindingLegacyBinary, &tableDumpDefaultSession{})
		require.NoError(t, err)
		require.True(t, sameTableDumpBoundExpression(items[0].expr, candidate), "want=%v candidate=%v", items[0].expr, candidate)
		v42Candidate, err := bindTableDumpExpression(compiler, modern, items[0], ast, 0, tableDumpBindingV42Binary, &tableDumpDefaultSession{})
		require.NoError(t, err)
		require.False(t, sameTableDumpBoundExpression(items[0].expr, v42Candidate), "the v4.2 shape must not authorize pre-PR main metadata")
	})

	t.Run("pre-PR main binding verifies through its historical candidate", func(t *testing.T) {
		sensitive, err := AnalyzeTableDumpBindings(compiler, modern, modern)
		require.NoError(t, err)
		require.True(t, sensitive, "the dump must pin the verified pre-PR main expression")
	})

	t.Run("historical candidate preserves the complete expression", func(t *testing.T) {
		items := tableDumpExpressions(legacy)
		require.Len(t, items, 1)
		stmt, ast, _, err := parseTableDumpExpression(t.Context(), items[0].origin, "")
		require.NoError(t, err)
		defer stmt.Free()
		candidate, err := bindTableDumpExpression(compiler, legacy, items[0], ast, 0, tableDumpBindingV42Binary, &tableDumpDefaultSession{})
		require.NoError(t, err)
		require.True(t, sameTableDumpBoundExpression(items[0].expr, candidate), "want=%v candidate=%v", items[0].expr, candidate)
		modernCandidate, err := bindTableDumpExpression(compiler, legacy, items[0], ast, 0, tableDumpBindingLegacyBinary, &tableDumpDefaultSession{})
		require.NoError(t, err)
		require.False(t, sameTableDumpBoundExpression(items[0].expr, modernCandidate), "the pre-PR main shape must not authorize v4.2 metadata")
	})

	t.Run("legacy binding verifies through its historical candidate", func(t *testing.T) {
		sensitive, err := AnalyzeTableDumpBindings(compiler, legacy, legacy)
		require.NoError(t, err)
		require.True(t, sensitive, "the dump must pin the verified legacy expression")
	})

	widened := DeepCopyTableDef(legacy, true)
	FindColumn(widened.Cols, "src").Typ.Width = 384
	legacyBinaryArgument := func(def *planpb.TableDef) *planpb.Expr {
		var argument *planpb.Expr
		_ = planpb.VisitExprTree(FindColumn(def.Cols, "g").GeneratedCol.Expr, func(node *planpb.Expr) error {
			if fn := node.GetF(); legacyBinaryOverload(fn) {
				require.Len(t, fn.Args, 1)
				argument = fn.Args[0]
			}
			return nil
		})
		require.NotNil(t, argument)
		return argument
	}
	require.Equal(t, int32(256), legacyBinaryArgument(widened).Typ.Width)

	t.Run("released INPLACE leaves a verifiable narrower legacy argument", func(t *testing.T) {
		sensitive, err := AnalyzeTableDumpBindings(compiler, widened, widened)
		require.NoError(t, err)
		require.True(t, sensitive, "the dump must pin the verified stale-width legacy expression")
	})

	for _, test := range []struct {
		name   string
		mutate func(*planpb.Expr)
	}{
		{name: "argument wider than current declaration", mutate: func(argument *planpb.Expr) {
			argument.Typ.Width = 512
		}},
		{name: "argument collation change", mutate: func(argument *planpb.Expr) {
			argument.Typ.CollationCoercibilitySet = true
			argument.Typ.CollationCoercibility = 2
		}},
	} {
		t.Run("stale argument rejects "+test.name, func(t *testing.T) {
			tampered := DeepCopyTableDef(widened, true)
			test.mutate(legacyBinaryArgument(tampered))
			_, err := AnalyzeTableDumpBindings(compiler, tampered, tampered)
			require.ErrorContains(t, err, "table dump cannot verify bound generated expression g")
		})
	}

	t.Run("tampered expression metadata is rejected", func(t *testing.T) {
		tampered := DeepCopyTableDef(legacy, true)
		expr := FindColumn(tampered.Cols, "g").GeneratedCol.Expr
		_ = planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
			if legacyBinaryOverload(node.GetF()) {
				node.Typ.Width--
			}
			return nil
		})
		_, err := AnalyzeTableDumpBindings(compiler, tampered, tampered)
		require.ErrorContains(t, err, "table dump cannot verify bound generated expression g")
	})

	t.Run("mismatched SQL origin is rejected", func(t *testing.T) {
		mismatched := DeepCopyTableDef(legacy, true)
		FindColumn(mismatched.Cols, "g").GeneratedCol.OriginString = "lower(binary src)"
		_, err := AnalyzeTableDumpBindings(compiler, mismatched, mismatched)
		require.ErrorContains(t, err, "table dump cannot verify bound generated expression g")
	})
}
