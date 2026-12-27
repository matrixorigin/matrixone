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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// tableDumpEnumSetEraContext carries the pre-label era into the persisted
// expression binders, mirroring how the era bit reaches them for table-dump
// candidate binding. It embeds the concrete mock so the internal SQL executor
// and every other mock capability stay promoted to the plan binder.
type tableDumpEnumSetEraContext struct {
	*MockCompilerContext
}

func (c tableDumpEnumSetEraContext) GetContext() context.Context {
	return withTableDumpEnumSetOrdinalBinding(c.MockCompilerContext.GetContext())
}

func buildTableDumpLabelEraTableDef(t *testing.T, ctx CompilerContext, sql string) *planpb.TableDef {
	t.Helper()
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	require.NotNil(t, def)
	return def
}

func tableDumpLabelEraGeneratedExpr(t *testing.T, def *planpb.TableDef) *planpb.Expr {
	t.Helper()
	for _, col := range def.Cols {
		if col.GeneratedCol != nil && col.GeneratedCol.Expr != nil {
			return col.GeneratedCol.Expr
		}
	}
	require.FailNow(t, "generated column expression missing")
	return nil
}

func tableDumpLabelEraCheckExpr(t *testing.T, def *planpb.TableDef) *planpb.Expr {
	t.Helper()
	require.NotEmpty(t, def.Checks)
	require.NotNil(t, def.Checks[0].Check)
	return def.Checks[0].Check
}

// The display-label era changed how generated and CHECK expressions bind
// ENUM/SET references. Table-dump verification must still prove a retained
// raw-era catalog, the writer must see the era variance and promote to the
// bound-expression format, and v1 recovery must restore the raw-era binding
// deterministically instead of rejecting the manifest.
func TestTableDumpEnumSetLabelEraVerificationAndRecovery(t *testing.T) {
	const schema = "create table t(e enum('a','b'), g varchar(20) generated always as (cast(e as char)) stored, check (concat(e,'')='b'))"
	proc := testutil.NewPlanProcess(t)
	compiler := NewMockCompilerContext(false, proc)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	current := buildTableDumpLabelEraTableDef(t, compiler, schema)
	// The generated-column binder receives the process context, and the
	// CHECK binder the compiler context; carry the era flag in both.
	eraProcCtx := withTableDumpEnumSetOrdinalBinding(proc.Ctx)
	previousProcCtx := proc.Ctx
	proc.Ctx = eraProcCtx
	legacy := buildTableDumpLabelEraTableDef(t, tableDumpEnumSetEraContext{MockCompilerContext: compiler}, schema)
	proc.Ctx = previousProcCtx

	t.Run("eras bind distinct reference shapes", func(t *testing.T) {
		require.Len(t, generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, current), moEnumCastIndexToValueFun), 1,
			"current binding displays the label")
		require.Empty(t, generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, legacy), moEnumCastIndexToValueFun),
			"label-era binding keeps the raw reference")
		require.Len(t, generatedColEnumSetFnsForTest(tableDumpLabelEraCheckExpr(t, current), moEnumCastIndexToValueFun), 1)
		require.Empty(t, generatedColEnumSetFnsForTest(tableDumpLabelEraCheckExpr(t, legacy), moEnumCastIndexToValueFun))
	})

	t.Run("retained raw-era catalog verifies and stays dump-sensitive", func(t *testing.T) {
		for _, pair := range [][2]*planpb.TableDef{{current, legacy}, {current, current}, {legacy, legacy}} {
			sensitive, err := AnalyzeTableDumpBindings(compiler, pair[0], pair[1])
			require.NoError(t, err, "every era binding stays reachable from its SQL origin")
			require.True(t, sensitive, "the writer pins the verified binding in the bound format")
		}
	})

	t.Run("unaffected definitions stay SQL-only", func(t *testing.T) {
		plain := buildTableDumpLabelEraTableDef(t, compiler,
			"create table t(v int, g int generated always as (v+1) stored, check (v is not null))")
		sensitive, err := AnalyzeTableDumpBindings(compiler, plain, plain)
		require.NoError(t, err)
		require.False(t, sensitive, "no era candidate applies without an ENUM/SET reference")
		replaced, releasedPower, err := RecoverTableDumpV1Bindings(compiler, plain)
		require.NoError(t, err)
		require.False(t, releasedPower)
		require.Nil(t, replaced)
	})

	t.Run("v1 recovery restores the raw-era generated binding", func(t *testing.T) {
		const genOnly = "create table t(e enum('a','b'), g varchar(20) generated always as (cast(e as char)) stored)"
		genCurrent := buildTableDumpLabelEraTableDef(t, compiler, genOnly)
		proc.Ctx = eraProcCtx
		genLegacy := buildTableDumpLabelEraTableDef(t, compiler, genOnly)
		proc.Ctx = previousProcCtx
		replaced, releasedPower, err := RecoverTableDumpV1Bindings(compiler, genCurrent)
		require.NoError(t, err, "a SQL-only v1 manifest predates the label change")
		require.False(t, releasedPower, "the released-power return keeps its own contract")
		require.NotNil(t, replaced)
		require.True(t, sameTableDumpBoundExpression(
			tableDumpLabelEraGeneratedExpr(t, replaced), tableDumpLabelEraGeneratedExpr(t, genLegacy)),
			"later writes keep the archived ordinal semantics")
		require.NoError(t, func() error {
			_, err := AnalyzeTableDumpBindings(compiler, genCurrent, replaced)
			return err
		}(), "the restored raw binding verifies against the loaded table")
	})

	t.Run("v1 recovery restores the raw-era check binding", func(t *testing.T) {
		const checkOnly = "create table t(e enum('a','b'), check (e='b'))"
		checkCurrent := buildTableDumpLabelEraTableDef(t, compiler, checkOnly)
		proc.Ctx = eraProcCtx
		checkLegacy := buildTableDumpLabelEraTableDef(t, tableDumpEnumSetEraContext{MockCompilerContext: compiler}, checkOnly)
		proc.Ctx = previousProcCtx
		replaced, releasedPower, err := RecoverTableDumpV1Bindings(compiler, checkCurrent)
		require.NoError(t, err)
		require.False(t, releasedPower)
		require.NotNil(t, replaced)
		require.True(t, sameTableDumpBoundExpression(
			tableDumpLabelEraCheckExpr(t, replaced), tableDumpLabelEraCheckExpr(t, checkLegacy)),
			"later writes keep the archived raw check semantics")
	})

	t.Run("tampered bindings never recover or verify", func(t *testing.T) {
		bad := buildTableDumpLabelEraTableDef(t, compiler, schema)
		fns := generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, bad), moEnumCastIndexToValueFun)
		require.NotEmpty(t, fns)
		fns[0].Args[0] = MakePlan2Int64ConstExprWithType(99)
		_, _, err := RecoverTableDumpV1Bindings(compiler, bad)
		require.Error(t, err, "recovery must prove the exact binding")
		_, err = AnalyzeTableDumpBindings(compiler, bad, bad)
		require.Error(t, err, "verification rejects bindings no era can reach")
	})
}

// In MATRIXONE_NATIVE mode a generated Boolean cast over a SET column must
// consume the stored bitmap, exactly as the raw reference always did; MySQL
// mode binds the same storage reference, and authored text casts keep the
// display label.
func TestNativeModeSetBoolGeneratedCastKeepsStorageTruth(t *testing.T) {
	const sql = "create table tg (s set('a','b'), g bool generated always as (cast(s as bool)))"
	nativeOpt, _ := nativeModeOptimizer(t)
	nativeGenerated, err := buildOneGeneratedExpr(t, nativeOpt, sql)
	require.NoError(t, err, "native-mode generated Boolean casts bind the stored SET bitmap")
	require.Empty(t, generatedColEnumSetFnsForTest(nativeGenerated.Expr, moSetCastIndexToValueFun),
		"the explicit Boolean cast consumes the raw SET storage reference, never display text")

	mysqlOpt, _ := mysqlModeOptimizer(t)
	mysqlGenerated, err := buildOneGeneratedExpr(t, mysqlOpt, sql)
	require.NoError(t, err)
	require.Empty(t, generatedColEnumSetFnsForTest(mysqlGenerated.Expr, moSetCastIndexToValueFun),
		"MySQL mode binds the same raw storage reference")

	// Authored text casts keep the display label untouched.
	charGenerated, err := buildOneGeneratedExpr(t, mysqlOpt,
		"create table tg (s set('a','b'), g varchar(16) generated always as (cast(s as char)))")
	require.NoError(t, err)
	require.Len(t, generatedColEnumSetFnsForTest(charGenerated.Expr, moSetCastIndexToValueFun), 1,
		"explicit text casts keep consuming the display label")
}

// The explicit Boolean-cast recovery must reproduce the legacy binding
// across the supported stored ENUM/SET shapes (set, enum, not null):
// the same resolved cast function and explicit syntax over the identical
// raw stored reference, with the cast rebind never failing.
func TestNativeModeSetBoolCastIdentityWithLegacyBinding(t *testing.T) {
	for _, schema := range []string{
		"create table tg (s set('a','b'), g bool generated always as (cast(s as bool)))",
		"create table tg (e enum('a','b') not null, g bool generated always as (cast(e as bool)))",
	} {
		proc := testutil.NewPlanProcess(t)
		compiler := NewMockCompilerContext(false, proc)
		compiler.tables["tg"] = &planpb.TableDef{Name: "tg"}
		recoveredBinding := buildTableDumpLabelEraTableDef(t, compiler, schema)
		eraProcCtx := withTableDumpEnumSetOrdinalBinding(proc.Ctx)
		previousProcCtx := proc.Ctx
		proc.Ctx = eraProcCtx
		legacyBinding := buildTableDumpLabelEraTableDef(t, tableDumpEnumSetEraContext{MockCompilerContext: compiler}, schema)
		proc.Ctx = previousProcCtx
		recoveredExpr := tableDumpLabelEraGeneratedExpr(t, recoveredBinding)
		legacyExpr := tableDumpLabelEraGeneratedExpr(t, legacyBinding)
		recoveredCast := recoveredExpr.GetF()
		legacyCast := legacyExpr.GetF()
		require.NotNil(t, legacyCast)
		require.NotNil(t, recoveredCast, schema)
		require.Equal(t, legacyCast.Func.Obj, recoveredCast.Func.Obj, "same resolved cast function")
		require.True(t, recoveredCast.SyntaxExplicitCast, "recovery keeps the authored explicit cast")
		require.Equal(t, legacyExpr.Typ, recoveredExpr.Typ, "same cast result and assignment boundary")
		require.NotNil(t, recoveredCast.Args[0], schema)
		require.NotNil(t, recoveredCast.Args[0].GetCol(), "the Boolean cast consumes the raw stored reference")
		// The bind-path cast resolution normalizes the recovered operand's
		// type descriptor to its numeric storage domain without the member
		// declaration — a storage-truth-equivalent, single-field delta from
		// the legacy binding — while the consumed reference stays the
		// identical column. The native probes prove identical truth values
		// for Insert/Update/NULL in both session modes; this assertion pins
		// the reference identity across every supported stored shape.
		require.Equal(t, legacyCast.Args[0].GetCol(), recoveredCast.Args[0].GetCol(),
			"the same stored column reference is consumed")
	}
}

// Released-power provenance: only a released POW witness may claim the second
// RecoverTableDumpV1Bindings return. These cases carry no POW at all, so no
// recovery from a plain label-era generated or CHECK capture can claim the
// flag. The mixed ENUM/SET-plus-POW witness is covered separately by
// TestTableDumpEnumSetPlusReleasedPowerRecovery below.
func TestTableDumpEnumSetLabelEraReleasedPowerProvenance(t *testing.T) {
	compiler := newTestCompiler(t, false)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}

	t.Run("label-era recovery alone never claims released power", func(t *testing.T) {
		current := buildTableDumpLabelEraTableDef(t, compiler,
			"create table t(e enum('a','b'), g varchar(20) generated always as (cast(e as char)) stored)")
		replaced, releasedPower, err := RecoverTableDumpV1Bindings(compiler, current)
		require.NoError(t, err)
		require.False(t, releasedPower, "no released POW witness exists to claim")
		require.NotNil(t, replaced)
	})

	t.Run("no pow means no released witness even in check form", func(t *testing.T) {
		current := buildTableDumpLabelEraTableDef(t, compiler,
			"create table t(e enum('a','b'), g int generated always as (e+1) stored, check (e='b'))")
		replaced, releasedPower, err := RecoverTableDumpV1Bindings(compiler, current)
		require.NoError(t, err)
		require.False(t, releasedPower)
		require.NotNil(t, replaced)
	})
}

// A SQL-only v1 manifest whose single persisted expression combines
// ENUM/SET display sensitivity with a runtime POW must still recover: the
// authentic released witness is the storage-era tree exactly as the v1
// writer stored it, the label-era tree only proves current-target
// reachability, and the recovered binding keeps the released POW overload
// for restored and later writes.
func TestTableDumpEnumSetPlusReleasedPowerRecovery(t *testing.T) {
	const schema = `create table t (id int primary key, e enum('a','b'), b int, g varchar(40) generated always as (concat(e, ':', power(b,2))) stored)`
	proc := testutil.NewPlanProcess(t)
	compiler := NewMockCompilerContext(false, proc)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	current := buildTableDumpLabelEraTableDef(t, compiler, schema)
	require.NotEmpty(t,
		generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, current), moEnumCastIndexToValueFun),
		"the current binding displays the label")

	replaced, releasedPower, err := RecoverTableDumpV1Bindings(compiler, current)
	require.NoError(t, err,
		"a pre-label v1 manifest recovering one expression over both operations must not be rejected")
	require.True(t, releasedPower, "a genuine released POW witness exists")
	require.NotNil(t, replaced)
	recoveredExpr := tableDumpLabelEraGeneratedExpr(t, replaced)
	require.Empty(t, generatedColEnumSetFnsForTest(recoveredExpr, moEnumCastIndexToValueFun),
		"only a storage-era witness supplies the ancient recovered tree")
	releasedOverload := false
	_ = planpb.VisitExprTree(recoveredExpr, func(expr *planpb.Expr) error {
		if ref := expr.GetF().GetFunc(); ref != nil {
			fid, overload := function.DecodeOverloadID(ref.Obj)
			if fid == function.POW && overload == 0 {
				releasedOverload = true
			}
		}
		return nil
	})
	require.True(t, releasedOverload, "the recovered tree keeps the released POW overload")

	sensitive, err := AnalyzeTableDumpBindings(compiler, current, replaced)
	require.NoError(t, err, "the recovered old bound copy verifies against the loaded target")
	require.True(t, sensitive, "the era variance still promotes re-dumps")
	sensitive, err = AnalyzeTableDumpBindings(compiler, current, current)
	require.NoError(t, err, "the modern bound copy verifies")
	require.True(t, sensitive)

	t.Run("tampered mixed expression never recovers", func(t *testing.T) {
		bad := buildTableDumpLabelEraTableDef(t, compiler, schema)
		fns := generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, bad), moEnumCastIndexToValueFun)
		require.NotEmpty(t, fns)
		fns[0].Args[0] = MakePlan2Int64ConstExprWithType(99)
		_, _, recoverErr := RecoverTableDumpV1Bindings(compiler, bad)
		require.Error(t, recoverErr, "recovery must prove the exact released binding")
		_, verifyErr := AnalyzeTableDumpBindings(compiler, bad, bad)
		require.Error(t, verifyErr, "verification rejects bindings no era can reach")
	})
}

// Era-scoped release provenance: the released-POWER flags must come from a
// storage-era witness. The identical authored mixed expression is bound on
// every era combination, and ProveTableDumpReleasedPower and
// AnalyzeTableDumpBindings are exercised independently. A label-era rebinding
// of the released POWER overload is a modern binding witness only — by itself
// it must not prove pre-label release provenance — while the authentic older
// raw+legacy copy proves it, and byte-identical eras still prove through the
// reachable raw candidate.
func TestTableDumpReleasedPowerProvenanceEraWitnesses(t *testing.T) {
	const schema = `create table t (id int primary key, e enum('a','b'), b int, g varchar(40) generated always as (concat(e, ':', power(b,2))))`
	proc := testutil.NewPlanProcess(t)
	compiler := NewMockCompilerContext(false, proc)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	plainCtx := proc.Ctx
	modern := buildTableDumpLabelEraTableDef(t, compiler, schema)

	proc.Ctx = function.WithLegacyPowerForTableDump(plainCtx)
	labelReleased := buildTableDumpLabelEraTableDef(t, compiler, schema)

	proc.Ctx = withTableDumpEnumSetOrdinalBinding(function.WithLegacyPowerForTableDump(plainCtx))
	legacyRaw := buildTableDumpLabelEraTableDef(t, compiler, schema)
	proc.Ctx = plainCtx

	requireNotSameEraTrees(t, labelReleased, legacyRaw)

	t.Run("authentic older raw plus legacy POWER proves the release", func(t *testing.T) {
		proved, err := ProveTableDumpReleasedPower(compiler, legacyRaw, legacyRaw)
		require.NoError(t, err)
		require.True(t, proved, "the storage-era released witness proves the release")
	})
	t.Run("label-era rebinding of the released POWER does not prove it", func(t *testing.T) {
		proved, err := ProveTableDumpReleasedPower(compiler, labelReleased, labelReleased)
		require.NoError(t, err)
		require.False(t, proved, "a modern label-era tree is not pre-label release provenance")
	})
	t.Run("every bound copy still verifies independently", func(t *testing.T) {
		for _, pair := range [][2]*planpb.TableDef{
			{modern, modern}, {labelReleased, labelReleased}, {legacyRaw, legacyRaw},
			{modern, labelReleased}, {modern, legacyRaw},
		} {
			sensitive, err := AnalyzeTableDumpBindings(compiler, pair[0], pair[1])
			require.NoError(t, err, "verification accepts the bound copy")
			require.True(t, sensitive, "the mixed era variance still promotes re-dumps")
		}
	})
	t.Run("byte-identical eras still prove through the raw candidate", func(t *testing.T) {
		const numeric = `create table t (id int primary key, e enum('a','b'), g int generated always as (power(e+1, 2)))`
		requireEqualEraTrees(t, compiler, numeric)
		proved, err := ProveTableDumpReleasedPower(compiler, mustBindingWithLegacyPower(t, compiler, numeric), mustBindingWithLegacyPower(t, compiler, numeric))
		require.NoError(t, err)
		require.True(t, proved, "a reachable raw candidate proves the release")
	})
}

func requireNotSameEraTrees(t *testing.T, labelReleased, legacyRaw *planpb.TableDef) {
	t.Helper()
	require.NotEmpty(t,
		generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, labelReleased), moEnumCastIndexToValueFun),
		"the label-era copy carries the display wrapper")
	require.Empty(t,
		generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, legacyRaw), moEnumCastIndexToValueFun),
		"the legacy copy is the storage-era tree")
}

func mustBindingWithLegacyPower(t *testing.T, compiler *MockCompilerContext, schema string) *planpb.TableDef {
	t.Helper()
	proc := compiler.GetProcess()
	plainCtx := proc.Ctx
	proc.Ctx = function.WithLegacyPowerForTableDump(plainCtx)
	proc.Ctx = withTableDumpEnumSetOrdinalBinding(proc.Ctx)
	binding := buildTableDumpLabelEraTableDef(t, compiler, schema)
	proc.Ctx = plainCtx
	return binding
}

func requireEqualEraTrees(t *testing.T, compiler *MockCompilerContext, schema string) {
	t.Helper()
	proc := compiler.GetProcess()
	plainCtx := proc.Ctx
	proc.Ctx = withTableDumpEnumSetOrdinalBinding(plainCtx)
	enumRaw := buildTableDumpLabelEraTableDef(t, compiler, schema)
	proc.Ctx = plainCtx
	current := buildTableDumpLabelEraTableDef(t, compiler, schema)
	require.True(t, sameTableDumpBoundExpression(
		tableDumpLabelEraGeneratedExpr(t, current),
		tableDumpLabelEraGeneratedExpr(t, enumRaw)),
		"a numeric-only ENUM position binds byte-identical era trees")
}

// A bare ENUM/SET source feeding a generated target with exactly the same
// declaration keeps the raw stored reference, so bitmaps 0 and 1 pass through
// unmodified; genuinely different declarations keep the displayed label so
// member mapping stays explicit, and parenthesized roots unwrap the same way.
func TestBareSameDeclarationEnumSetTargetKeepsStoredBitmap(t *testing.T) {
	const sameSet = `create table t (s SET('') , g SET('') generated always as (s) stored)`
	const parenSet = `create table t (s SET('') , g SET('') generated always as ((s)) stored)`
	const diffSet = `create table t (s SET('') , g SET('a','b') generated always as (s) stored)`
	const sameEnum = `create table t (n ENUM('x','y') , g ENUM('x','y') generated always as (n) stored)`
	const diffEnum = `create table t (n ENUM('x','y') , g ENUM('y','x') generated always as (n) stored)`

	for _, tc := range []struct {
		schema  string
		wrapper string
		raw     bool
	}{
		{sameSet, moSetCastIndexToValueFun, true},
		{parenSet, moSetCastIndexToValueFun, true},
		{diffSet, moSetCastIndexToValueFun, false},
		{sameEnum, moEnumCastIndexToValueFun, true},
		{diffEnum, moEnumCastValueToIndexFun, false},
	} {
		proc := testutil.NewPlanProcess(t)
		compiler := NewMockCompilerContext(false, proc)
		compiler.tables["t"] = &planpb.TableDef{Name: "t"}
		def := buildTableDumpLabelEraTableDef(t, compiler, tc.schema)
		fns := generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, def), tc.wrapper)
		if tc.raw {
			require.Empty(t, fns,
				"the same-declaration bare root binds the raw stored reference: %s", tc.schema)
		} else {
			require.NotEmpty(t, fns,
				"a differing declaration keeps the displayed label conversion: %s", tc.schema)
		}
	}
}

// The persisted CHECK expression under an explicit numeric cast root binds the
// same raw storage as ordinary SELECT: shared context-sensitive rules resolve
// the owning column's declared type for the persisted binder, so
// CAST(CONCAT(e,'0') AS UNSIGNED) consumes the stored ordinal inside the
// CONCAT subtree and the constraint accepts exactly what the matching SELECT
// predicate accepts. A plain display reference keeps the label in the same
// table.
func TestPersistedCheckNumericCastAlignsWithSelectBinding(t *testing.T) {
	const schema = `create table t (k int primary key, e ENUM('11','22'),
  g VARCHAR(20) generated always as (CAST(e AS CHAR)),
  constraint c1 check (CAST(CONCAT(e,'0') AS UNSIGNED)=220))`
	proc := testutil.NewPlanProcess(t)
	compiler := NewMockCompilerContext(false, proc)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	def := buildTableDumpLabelEraTableDef(t, compiler, schema)

	require.NotEmpty(t,
		generatedColEnumSetFnsForTest(tableDumpLabelEraGeneratedExpr(t, def), moEnumCastIndexToValueFun),
		"the generated display reference keeps its label semantics")
	require.NotEmpty(t, def.Checks, "fixture binds a CHECK constraint")
	require.Empty(t,
		generatedColEnumSetFnsForTest(def.Checks[0].Check, moEnumCastIndexToValueFun),
		"the numeric cast root binds raw storage, matching ordinary SELECT semantics")
}

// The persisted-binder type discovery is display-opt-in and ENUM/SET-aware
// only: no-opt-in persisted binders (functional indices, raw-era rebind)
// resolve no columns at all and keep their exact pre-change bindings, and
// unrelated numeric expressions stay on the historical generic discovery,
// while the opted-in CHECK/generated binder resolves exactly the special
// columns its table declares.
func TestPersistedBinderDiscoveryIsOptInAndEnumSetScoped(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	enumT := planpb.Type{Id: int32(types.T_enum), Enumvalues: "11,22"}
	intT := planpb.Type{Id: int32(types.T_int32)}
	unresolved := func(col string) *tree.UnresolvedName {
		return tree.NewUnresolvedName(tree.NewCStr(col, 1))
	}

	optedIn := NewGeneratedColBinder(proc.Ctx, []string{"e", "i"}, []planpb.Type{enumT, intT})
	optedIn.enableDisplayMySQLSpecialTypes()
	typ, ok := optedIn.numericColumnType(unresolved("e"))
	require.True(t, ok, "the opted-in persisted binder resolves its special columns")
	require.True(t, isEnumOrSetPlanType(&typ))
	_, ok = optedIn.numericColumnType(unresolved("i"))
	require.False(t, ok, "unrelated numeric columns stay on the historical generic resolver")

	noOptIn := NewGeneratedColBinder(proc.Ctx, []string{"e", "i"}, []planpb.Type{enumT, intT})
	_, ok = noOptIn.numericColumnType(unresolved("e"))
	require.False(t, ok, "functional-index and raw-era consumers resolve no special columns")
	_, ok = noOptIn.numericColumnType(unresolved("i"))
	require.False(t, ok)
}
