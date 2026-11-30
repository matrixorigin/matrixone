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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// The fixture was produced by BuildPlan at
// b1b68925d7f6fb32153e788b5285f424222e85ca, NOT by this branch's legacy
// rebind mode. It retains the original full protobuf trees for both owners.
func TestTableDumpExactBaseSpecialIntegerBindings(t *testing.T) {
	data, err := os.ReadFile("testdata/CLAUDE_special_integer_baseline.json")
	require.NoError(t, err)
	require.Equal(t, "a624286d794db4371b0a43af016d3c989a6e7420ccd5e0a4b51659688956cfd1", fmt.Sprintf("%x", sha256.Sum256(data)))
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 8)
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	ctx := divPrecisionCompilerContext{CompilerContext: compiler, increment: 4}
	for name, sql := range map[string]string{
		"format_number":    "format(a/b,2)",
		"format_precision": "format(a,b/2)",
		"format_locale":    "format(a,b/2,'en_US')",
		"makedate_year":    "makedate(a/b,1)",
		"makedate_day":     "makedate(2024,a/2)",
		"maketime_hour":    "cast(maketime(a/2,1,1.25) as varchar)",
		"maketime_minute":  "cast(maketime(1,a/2,1.25) as varchar)",
		"maketime_seconds": "cast(maketime(a/2,1,1.25) as varchar)",
	} {
		t.Run(name, func(t *testing.T) {
			var source planpb.TableDef
			require.NoError(t, proto.Unmarshal(fixtures[name], &source))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"create table t(a decimal(10,2), b decimal(10,2), g varchar(100) generated always as ("+sql+") stored, check ("+sql+" is not null))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			target := built.GetDdl().GetCreateTable().GetTableDef()
			// The fixture predates table-prefixed CHECK naming: freshly planned
			// tables name anonymous CHECKs <table>_chk_<n> while the dump
			// captured the historic __mo_chk_<n>. Name identity is irrelevant to
			// this test's division-sensitivity analysis, so align the rebuilt
			// declaration names with the persisted ones.
			for i := range target.Checks {
				if i < len(source.Checks) && source.Checks[i] != nil && target.Checks[i] != nil {
					target.Checks[i].Name = source.Checks[i].Name
				}
			}
			snapshot := proto.Clone(&source)
			_, err = AnalyzeTableDumpBindings(compiler, &source, &source)
			require.NoError(t, err)
			_, err = AnalyzeTableDumpBindings(compiler, target, &source)
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, &source))
			tampered := proto.Clone(&source).(*planpb.TableDef)
			tampered.Cols[2].GeneratedCol.Expr = &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "forged"}}}}
			_, err = AnalyzeTableDumpBindings(compiler, target, tampered)
			require.ErrorContains(t, err, "cannot verify bound generated expression")
		})
	}
}

func TestTableDumpPowerOverloads(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t(a double, b double, constraint ck check (pow(a,b) + power(a,b) > 0))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	current := built.GetDdl().GetCreateTable().GetTableDef()
	powerRefs := func(table *planpb.TableDef) []*planpb.ObjectRef {
		t.Helper()
		var refs []*planpb.ObjectRef
		require.NoError(t, planpb.VisitExprTree(table.Checks[0].Check, func(expr *planpb.Expr) error {
			if ref := expr.GetF().GetFunc(); ref != nil && ref.ObjName == "power" {
				refs = append(refs, ref)
			}
			return nil
		}))
		require.Len(t, refs, 2)
		return refs
	}
	for _, ref := range powerRefs(current) {
		require.Equal(t, function.EncodeOverloadID(149, 1), ref.Obj)
	}
	// Nullable DOUBLE operands let the fixture use the unchanged physical
	// argument and result descriptors while pinning the released identity.
	legacy := proto.Clone(current).(*planpb.TableDef)
	for _, ref := range powerRefs(legacy) {
		ref.Obj = function.EncodeOverloadID(149, 0)
	}

	for _, pair := range [][2]*planpb.TableDef{{legacy, legacy}, {current, legacy}, {current, current}} {
		sensitive, err := AnalyzeTableDumpBindings(compiler, pair[0], pair[1])
		require.NoError(t, err)
		require.True(t, sensitive, "the manifest must retain bound expressions")
	}
	sensitive, err := AnalyzeTableDumpBindings(compiler, legacy, nil)
	require.NoError(t, err)
	require.False(t, sensitive, "an SQL-only manifest can load into the released binding")
	_, err = AnalyzeTableDumpBindings(compiler, current, nil)
	require.ErrorContains(t, err, "cannot verify bound check expression")

	mixed := proto.Clone(legacy).(*planpb.TableDef)
	powerRefs(mixed)[0].Obj = function.EncodeOverloadID(149, 1)
	_, err = AnalyzeTableDumpBindings(compiler, current, mixed)
	require.ErrorContains(t, err, "cannot verify bound check expression")
}

func TestTableDumpReleasedPowerChecks(t *testing.T) {
	// CheckDef bytes from field 18 of mo_tables.extra_info on the official
	// v4.2.9 server (6c05e42f9f66). Fresh declarations use the normal binder.
	for _, tc := range []struct {
		name, columns string
		released      string
	}{
		{"root", "i int primary key, b double",
			"0a0a5f5f6d6f5f63686b5f3112d3010a02080a3acc010a0920808080802042013e128f010a02081f3a88010a0e2080808080d0124205706f77657212130a0d081f28ffffffffffffffffff012a02100112610a06081f100128013a570a0d2080808080d002420463617374123a0a0808201001200228013a2e0a0d2080808080d002420463617374120f0a06083d1001200312055a03302e35120c0a0808201001200228015a00120a0a06081f100128015a00122d0a04081f10013a250a0d2080808080d002420463617374120a0a04081710011202280012080a04081f10015a001a13504f574552286062602c20302e3529203e2030"},
		{"exp", "i int primary key, b double, p double",
			"0a0a5f5f6d6f5f63686b5f311282010a02080a3a7c0a0920808080802042013e12400a02081f3a3a0a0e2080808080d0124205706f77657212130a0d081f28ffffffffffffffffff012a02100112130a0d081f28ffffffffffffffffff012a021002122d0a04081f10013a250a0d2080808080d002420463617374120a0a04081710011202280012080a04081f10015a001a11504f57286062602c2060706029203e2030"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decode := func(encoded string) *planpb.CheckDef {
				t.Helper()
				data, err := hex.DecodeString(encoded)
				require.NoError(t, err)
				check := new(planpb.CheckDef)
				require.NoError(t, check.Unmarshal(data))
				return check
			}
			released := decode(tc.released)
			compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
			compiler.tables["t"] = &planpb.TableDef{Name: "t"}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"create table t("+tc.columns+", constraint "+released.Name+" check ("+released.OriginSql+"))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			current := built.GetDdl().GetCreateTable().GetTableDef()
			current.OriginalName = "original_table_name"
			legacy := proto.Clone(current).(*planpb.TableDef)
			legacy.Checks = []*planpb.CheckDef{released}

			sensitive, err := AnalyzeTableDumpBindings(compiler, legacy, nil)
			require.NoError(t, err)
			require.False(t, sensitive)
			_, err = AnalyzeTableDumpBindings(compiler, current, nil)
			require.ErrorContains(t, err, "cannot verify bound check expression")

			replacement, containsPower, err := RecoverTableDumpV1Bindings(compiler, current)
			require.NoError(t, err)
			require.True(t, containsPower)
			require.NotNil(t, replacement)
			require.Equal(t, current.OriginalName, replacement.OriginalName)
			require.True(t, proto.Equal(released, replacement.Checks[0]), "restore the exact published CHECK")
			require.False(t, proto.Equal(current.Checks[0], replacement.Checks[0]))
			replacement, containsPower, err = RecoverTableDumpV1Bindings(compiler, legacy)
			require.NoError(t, err)
			require.True(t, containsPower)
			require.Nil(t, replacement, "the original bound CHECK already matches")

			// LOAD can replay either complete bound payload against the same
			// declaration. Names are part of the shared schema and stay stable.
			for _, source := range []*planpb.TableDef{legacy, current} {
				sensitive, err := AnalyzeTableDumpBindings(compiler, source, source)
				require.NoError(t, err)
				require.True(t, sensitive)
				sensitive, err = AnalyzeTableDumpBindings(compiler, current, source)
				require.NoError(t, err)
				require.True(t, sensitive)
			}

			if tc.name == "root" {
				forged := proto.Clone(legacy).(*planpb.TableDef)
				pow := forged.Checks[0].Check.GetF().Args[0].GetF()
				exponent := pow.Args[1].GetF().Args[0]
				require.EqualValues(t, 2, exponent.Typ.Width)
				literal := exponent.GetF().Args[0].GetLit()
				require.Equal(t, "0.5", literal.GetSval())
				literal.Value = &planpb.Literal_Sval{Sval: "0.6"}
				_, err = AnalyzeTableDumpBindings(compiler, current, forged)
				require.ErrorContains(t, err, "cannot verify bound check expression")
			}
		})
	}
}

func TestRecoverTableDumpV1GeneratedPower(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	build := func(t *testing.T, name, declarations string) *planpb.TableDef {
		t.Helper()
		compiler.tables[name] = &planpb.TableDef{Name: name}
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table "+name+" ("+declarations+")", 1)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := BuildPlan(compiler, stmt, false, nil)
		require.NoError(t, err)
		return built.GetDdl().GetCreateTable().GetTableDef()
	}

	// The bytes are mo_columns.attr_generated from official v4.2.9 for
	// each CREATE declaration in the release's v1 archives.
	for _, tc := range []struct {
		name, declaration string
		position          int
		encoded           string
	}{
		{"gen_s", "id int primary key, b double, e double, g double generated always as (power(b,e)) stored", 3,
			"0a750a0d081f28ffffffffffffffffff013a640a0d2080808080d00242046361737412400a02081f3a3a0a0e2080808080d0124205706f77657212130a0d081f28ffffffffffffffffff012a02100112130a0d081f28ffffffffffffffffff012a02100212110a0d081f28ffffffffffffffffff015a00120b706f77657228622c2065291801"},
		{"gen_m", "id int primary key, b double, g double generated always as (pow(b,0.5)) stored", 2,
			"0ac6010a0d081f28ffffffffffffffffff013ab4010a0d2080808080d002420463617374128f010a02081f3a88010a0e2080808080d0124205706f77657212130a0d081f28ffffffffffffffffff012a02100112610a06081f100128013a570a0d2080808080d002420463617374123a0a0808201001200228013a2e0a0d2080808080d002420463617374120f0a06083d1001200312055a03302e35120c0a0808201001200228015a00120a0a06081f100128015a0012110a0d081f28ffffffffffffffffff015a00120b706f7728622c20302e35291801"},
		{"gen_v", "id int primary key, b double, e double, g double generated always as (pow(b,e)) virtual", 3,
			"0a750a0d081f28ffffffffffffffffff013a640a0d2080808080d00242046361737412400a02081f3a3a0a0e2080808080d0124205706f77657212130a0d081f28ffffffffffffffffff012a02100112130a0d081f28ffffffffffffffffff012a02100212110a0d081f28ffffffffffffffffff015a001209706f7728622c206529"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := hex.DecodeString(tc.encoded)
			require.NoError(t, err)
			var released planpb.GeneratedCol
			require.NoError(t, types.Decode(raw, &released))

			current := tableDumpDDLCatalog(build(t, tc.name, tc.declaration))
			before := proto.Clone(current)
			require.Equal(t, tc.name, current.Cols[1].Typ.Table)
			column := current.Cols[tc.position]
			require.Equal(t, "g", column.Name)
			require.Equal(t, released.OriginString, column.GeneratedCol.OriginString)
			require.Equal(t, released.IsStored, column.GeneratedCol.IsStored)
			require.False(t, tableDumpHasPower(column.GeneratedCol.Expr, true))

			replacement, containsPower, err := RecoverTableDumpV1Bindings(compiler, current)
			require.NoError(t, err)
			require.True(t, containsPower)
			require.NotNil(t, replacement)
			got := replacement.Cols[tc.position]
			require.Equal(t, "g", got.Name)
			require.True(t, proto.Equal(&released, got.GeneratedCol),
				"released generated expression differs\nwant: %s\ngot: %s", &released, got.GeneratedCol)
			require.True(t, proto.Equal(before, current), "proof must leave the catalog definition unchanged")
			sensitive, err := AnalyzeTableDumpBindings(compiler, current, replacement)
			require.NoError(t, err)
			require.True(t, sensitive)

			got.GeneratedCol.Expr = column.GeneratedCol.Expr
			require.True(t, proto.Equal(current, replacement), "restore changes only the expression")
		})
	}

	t.Run("restore generated columns and CHECK together", func(t *testing.T) {
		current := build(t, "t", "a double, b double, "+
			"s double generated always as (power(a,0.5)) stored, "+
			"v double generated always as (pow(a,b)) virtual, "+
			"ordinary double generated always as (a) stored, "+
			"constraint ck check (pow(a,b)>0)")
		current.Cols[2].GeneratedCol.XXX_unrecognized = []byte{0xa0, 0x06, 0x01}
		before := proto.Clone(current)
		require.False(t, tableDumpHasPower(current.Cols[2].GeneratedCol.Expr, true))
		require.False(t, tableDumpHasPower(current.Cols[3].GeneratedCol.Expr, true))

		replacement, containsPower, err := RecoverTableDumpV1Bindings(compiler, current)
		require.NoError(t, err)
		require.True(t, containsPower)
		require.NotNil(t, replacement)
		require.True(t, proto.Equal(before, current), "the catalog owner must remain unmodified")
		for _, i := range []int{2, 3} {
			hasPower := tableDumpHasPower(replacement.Cols[i].GeneratedCol.Expr, true)
			require.True(t, hasPower, "restore the released binding on generated column %s", current.Cols[i].Name)
		}
		require.True(t, replacement.Cols[2].GeneratedCol.IsStored)
		require.False(t, replacement.Cols[3].GeneratedCol.IsStored)
		require.True(t, tableDumpHasPower(replacement.Checks[0].Check, true))
		sensitive, err := AnalyzeTableDumpBindings(compiler, current, replacement)
		require.NoError(t, err, "the bound-payload verifier accepts the complete restored trees")
		require.True(t, sensitive)
		noChange, containsPower, err := RecoverTableDumpV1Bindings(compiler, replacement)
		require.NoError(t, err)
		require.True(t, containsPower)
		require.Nil(t, noChange, "a table with the released bindings already installed needs no replacement")

		forged := proto.Clone(replacement).(*planpb.TableDef)
		forged.Cols[2].GeneratedCol.OriginString = "power(a, 0.25)"
		_, err = AnalyzeTableDumpBindings(compiler, current, forged)
		require.ErrorContains(t, err, "expression declaration does not match target")

		// Restore the original expression fields in the copy before comparing
		// every remaining bit of the table metadata, including unknown fields.
		for _, i := range []int{2, 3} {
			replacement.Cols[i].GeneratedCol.Expr = current.Cols[i].GeneratedCol.Expr
		}
		replacement.Checks[0].Check = current.Checks[0].Check
		require.True(t, proto.Equal(current, replacement), "only the proved expression fields should change")
	})

	t.Run("reject ambiguous generated expression", func(t *testing.T) {
		current := build(t, "t", "a decimal(10,2), b decimal(10,2), "+
			"g double generated always as (power(a/b,0.5)) stored, "+
			"constraint ck check (pow(a,b)>0)")
		replacement, containsPower, err := RecoverTableDumpV1Bindings(compiler, current)
		require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
		require.False(t, containsPower)
		require.Nil(t, replacement, "a matched CHECK cannot publish a partial replacement")
	})
}

func TestRecoverTableDumpV1RejectsOtherSensitiveChecks(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	for _, tc := range []struct {
		name, declarations string
	}{
		{"without POW", "check (a/b>0)"},
		{"with POW", "constraint pw check (power(a, 0.5)>0), check (a/b>0)"},
		{"inside POW", "check (power(a/b, 0.5)>0)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"create table t(a decimal(10,2), b decimal(10,2), "+tc.declarations+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().GetTableDef()
			replacement, _, err := RecoverTableDumpV1Bindings(compiler, def)
			require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
			require.Nil(t, replacement)
		})
	}

}

func TestRecoverTableDumpV1PowerNotNullInputs(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	ctx.tables["t"] = &planpb.TableDef{Name: "t"}
	for _, tc := range []struct {
		name, declaration string
		get               func(*planpb.TableDef) *planpb.Expr
	}{
		{"check", "constraint ck check (power(b,0.5)>0)", func(d *planpb.TableDef) *planpb.Expr { return d.Checks[0].Check }},
		{"generated", "g double generated always as (power(b,0.5)) stored", func(d *planpb.TableDef) *planpb.Expr { return d.Cols[2].GeneratedCol.Expr }},
	} {
		for _, fromCatalog := range []bool{false, true} {
			name := tc.name + "/CREATE declaration"
			if fromCatalog {
				name = tc.name + "/ALTER catalog declaration"
			}
			t.Run(name, func(t *testing.T) {
				sql := "create table t (id int primary key, b double not null, " + tc.declaration + ")"
				def := tableDumpDDLCreate(t, ctx, sql)
				catalog := tableDumpDDLCatalog(def)
				if fromCatalog {
					catalog = tableDumpDDLCatalogAuthored(t, ctx, catalog, sql)
				}
				require.True(t, catalog.Cols[1].Typ.NotNullable)
				restored, releasedPower, err := RecoverTableDumpV1Bindings(ctx, catalog)
				require.NoError(t, err)
				require.True(t, releasedPower)
				require.NotNil(t, restored)
				references := tableDumpDDLReferences(t, restored, tc.get(restored), "b")
				require.NotEmpty(t, references)
				for _, ref := range references {
					require.Equal(t, fromCatalog, ref.Typ.NotNullable, "retain the witnessed binding's nullability")
				}
				require.True(t, restored.Cols[1].Typ.NotNullable, "the actual NOT NULL declaration still applies")
				require.False(t, tableDumpHasPower(tc.get(catalog), true))
				require.True(t, tableDumpHasPower(tc.get(restored), true))
			})
		}
	}
	t.Run("column-derived nullability can change the bound tree", func(t *testing.T) {
		const sql = "create table t (b double, n decimal(5,2) not null, constraint ck check (power(b,0.5)>0 and n=1.001))"
		declared := tableDumpDDLCatalog(tableDumpDDLCreate(t, ctx, sql))
		catalog := tableDumpDDLCatalogAuthored(t, ctx, declared, sql)
		require.False(t, sameProjectedBoundExpression(declared.Checks[0].Check, catalog.Checks[0].Check, boundExpressionCatalogColumnScope),
			"the catalog binding folds the out-of-scale comparison, while CREATE preserves it")
		for _, target := range []*planpb.TableDef{declared, catalog} {
			replacement, proved, err := RecoverTableDumpV1Bindings(ctx, target)
			require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
			require.False(t, proved)
			require.Nil(t, replacement)
		}
	})
}

func TestTableDumpReleasedPowerDefaults(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	ctx.tables["t"] = &planpb.TableDef{Name: "t"}
	for _, tc := range []struct {
		name, expression, encoding string
	}{
		{"constant", "power(2,3)", "0a1c0a0f081f100128ffffffffffffffffff011209510000000000002040120d28706f77657228322c203329291801"},
		{"runtime", "power(rand(),2)", "0a7d0a0f081f100128ffffffffffffffffff013a6a0a0d2080808080d00242046361737412440a04081f10013a3c0a0e2080808080d0124205706f77657212170a04081f10013a0f0a0d2080808080a013420472616e6412110a04081f1001120951000000000000004012130a0f081f100128ffffffffffffffffff015a00121228706f7765722872616e6428292c203229291801"},
		{"runtime domain", "pow(-2,0.5+0*rand())", "0ae8010a0f081f100128ffffffffffffffffff013ad4010a0d2080808080d00242046361737412ad010a04081f10013aa4010a0e2080808080d0124205706f77657212110a04081f100112095100000000000000c0127f0a0f081f100128ffffffffffffffffff013a6c0a0a2080808080a00142012b121c0a0f081f100128ffffffffffffffffff01120951000000000000e03f12400a04081f10013a380a0a2080808080c00142012a12110a04081f1001120951000000000000000012170a04081f10013a0f0a0d2080808080a013420472616e6412130a0f081f100128ffffffffffffffffff015a00121b28706f77282d322c20302e35202b2030202a2072616e64282929291801"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fresh := tableDumpDDLCatalog(tableDumpDDLCreate(t, ctx,
				"create table t (id int primary key, g double default ("+tc.expression+"))"))
			def := fresh.Cols[1].Default
			encoded, err := hex.DecodeString(tc.encoding)
			require.NoError(t, err)
			// These bytes came directly from v4.2.9 mo_columns.att_default.
			var old planpb.Default
			require.NoError(t, types.Decode(encoded, &old))
			require.Equal(t, old.OriginString, def.OriginString)
			released := proto.Clone(fresh).(*planpb.TableDef)
			released.Cols[1].Default = &old

			sensitive, err := AnalyzeTableDumpBindings(ctx, released, released)
			require.NoError(t, err, "DUMP can prove the released DEFAULT against its SQL")
			require.True(t, sensitive, "current and released bindings require a bound payload")
			oldPower, err := ProveTableDumpReleasedPower(ctx, fresh, released)
			require.NoError(t, err, "LOAD verifies the exact released bound payload")
			require.True(t, oldPower)
			oldPower, err = ProveTableDumpReleasedPower(ctx, fresh, fresh)
			require.NoError(t, err)
			require.False(t, oldPower, "a current bound payload does not prove the released fingerprint")
			restored, proved, err := RecoverTableDumpV1Bindings(ctx, fresh)
			require.NoError(t, err)
			require.True(t, proved)
			require.NotNil(t, restored)
			got := restored.Cols[1].Default
			require.True(t, proto.Equal(&old, got), "want %s\ngot %s", &old, got)
			require.False(t, tableDumpHasPower(def.Expr, true), "recovery leaves the current target immutable")

			switch tc.name {
			case "constant":
				require.Equal(t, float64(8), got.Expr.GetLit().GetDval())
				forged := proto.Clone(released).(*planpb.TableDef)
				forged.Cols[1].Default.Expr.GetLit().Value = &planpb.Literal_Dval{Dval: 9}
				oldPower, err := ProveTableDumpReleasedPower(ctx, fresh, forged)
				require.ErrorContains(t, err, "cannot verify bound default")
				require.False(t, oldPower)
				_, _, err = RecoverTableDumpV1Bindings(ctx, forged)
				require.ErrorContains(t, err, "cannot verify bound default")
			case "runtime":
				require.Nil(t, got.Expr.GetLit(), "RAND must be evaluated separately for each row")
				require.True(t, tableDumpHasPower(got.Expr, true))
			case "runtime domain":
				vec, free, err := colexec.GetReadonlyResultFromExpression(ctx.GetProcess(), def.Expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
				require.NoError(t, err)
				defer free()
				require.True(t, vec.GetNulls().Contains(0), "the current runtime default has row-local NULL")
				_, _, err = colexec.GetReadonlyResultFromExpression(ctx.GetProcess(), got.Expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%v", err)
			}
		})
	}

	t.Run("constant domain error cannot be a released default", func(t *testing.T) {
		def := tableDumpDDLCatalog(tableDumpDDLCreate(t, ctx,
			"create table t (g double default (pow(-2,0.5)))"))
		require.True(t, def.Cols[0].Default.Expr.GetLit().GetIsnull())
		sensitive, err := AnalyzeTableDumpBindings(ctx, def, def)
		require.NoError(t, err)
		require.True(t, sensitive)
		_, _, err = RecoverTableDumpV1Bindings(ctx, def)
		require.ErrorContains(t, err, "cannot verify bound default")
	})
}

func TestTableDumpLegacyTimeWidthCompatibility(t *testing.T) {
	old := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_time), Scale: 2}}
	rebound := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_time), Width: 2, Scale: 2}}
	require.True(t, sameTableDumpBoundExpression(old, rebound))
	rebound.Typ.Scale = 3
	require.False(t, sameTableDumpBoundExpression(old, rebound))
	rebound.Typ.Scale = 2
	rebound.Typ.Width = 4
	require.False(t, sameTableDumpBoundExpression(old, rebound))
}

func TestTableDumpLegacySpecialIntegerBindings(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	rt := moruntime.ServiceRuntime(compiler.GetProcess().GetService())
	old, exists := rt.GetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor, old)
		} else if value, ok := rt.GetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor); ok {
			rt.CompareAndDeleteGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor, value)
		}
	})
	rt.SetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor, defines.MORPCLatestVersion)
	for _, tc := range []struct{ name, expression, resultType string }{
		{"format numeric", "format(a/b,2)", "varchar(100)"},
		{"format precision", "format(1.125,a/b)", "varchar(100)"},
		{"format locale", "format(a/b,2,'en_US')", "varchar(100)"},
		{"makedate year", "makedate(a/b,1)", "varchar(100)"},
		{"makedate day", "makedate(2024,a/b)", "varchar(100)"},
		{"maketime hour", "cast(maketime(a/b,1,1.5) as varchar)", "varchar(100)"},
		{"maketime minute", "cast(maketime(1,a/b,1.5) as varchar)", "varchar(100)"},
		{"maketime seconds", "cast(maketime(a/b,1,2.5) as varchar)", "varchar(100)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "create table t(a decimal(10,2), b decimal(10,2), g " + tc.resultType +
				" generated always as (" + tc.expression + ") stored, check (" + tc.expression + " is not null))"
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			build := func(legacy bool) *planpb.TableDef {
				var ctx CompilerContext = compiler
				if legacy {
					ctx = tableDumpBindContext{CompilerContext: compiler, ctx: function.WithLegacySpecialConsumers(compiler.GetContext()), increment: 4}
				}
				built, buildErr := BuildPlan(ctx, stmt, false, nil)
				require.NoError(t, buildErr)
				return built.GetDdl().GetCreateTable().GetTableDef()
			}
			source, target := build(true), build(false)
			features, err := planpb.RequiredRemoteExpressionFeatures(source)
			require.NoError(t, err)
			require.False(t, features.IntegerParameterCoercion, "legacy source must not contain new private integer CASTs")
			require.False(t, proto.Equal(source.Cols[2].GeneratedCol.Expr, target.Cols[2].GeneratedCol.Expr))
			data, err := proto.Marshal(source)
			require.NoError(t, err)
			var restored planpb.TableDef
			require.NoError(t, proto.Unmarshal(data, &restored))
			snapshot := proto.Clone(&restored)
			sensitive, err := AnalyzeTableDumpBindings(compiler, &restored, &restored)
			require.NoError(t, err)
			require.True(t, sensitive)
			require.True(t, proto.Equal(snapshot, &restored))
			_, err = AnalyzeTableDumpBindings(compiler, target, &restored)
			require.NoError(t, err)
			tampered := proto.Clone(&restored).(*planpb.TableDef)
			tampered.Cols[2].GeneratedCol.Expr = &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar)}, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "forged"}}}}
			_, err = AnalyzeTableDumpBindings(compiler, target, tampered)
			require.ErrorContains(t, err, "cannot verify bound generated expression")
		})
	}
	for _, kind := range []string{"default", "on_update"} {
		t.Run(kind, func(t *testing.T) {
			call := "format(a/b,2)"
			if kind == "on_update" {
				call = "format(cast(1 as decimal(10,2))/cast(2 as decimal(10,2)),2)"
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"select "+call, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			typ := planpb.Type{Id: int32(types.T_varchar), Width: 100}
			cols := []*planpb.ColDef{
				{Name: "a", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}},
				{Name: "b", Typ: planpb.Type{Id: int32(types.T_decimal64), Width: 10, Scale: 2}},
				{Name: "g", Typ: typ},
			}
			build := func(legacy bool) *planpb.TableDef {
				ctx := compiler.GetContext()
				if legacy {
					ctx = function.WithLegacySpecialConsumers(ctx)
				}
				col := &tree.ColumnTableDef{Name: tree.NewUnresolvedColName("g")}
				def := &planpb.TableDef{Cols: []*planpb.ColDef{cols[0], cols[1], {Name: "g", Typ: typ}}}
				switch kind {
				case "default":
					col.Attributes = []tree.ColumnAttribute{&tree.AttributeDefault{Expr: ast}}
					bound, bindErr := buildDefaultExprWithColumns(ctx, col, typ, compiler.GetProcess(), def.Cols)
					require.NoError(t, bindErr)
					def.Cols[2].Default = bound
				case "on_update":
					col.Attributes = []tree.ColumnAttribute{&tree.AttributeOnUpdate{Expr: ast}}
					bound, bindErr := buildOnUpdate(ctx, col, typ, compiler.GetProcess())
					require.NoError(t, bindErr)
					def.Cols[2].OnUpdate = bound
				}
				return def
			}
			source, target := build(true), build(false)
			features, err := planpb.RequiredRemoteExpressionFeatures(source)
			require.NoError(t, err)
			require.False(t, features.IntegerParameterCoercion)
			_, err = AnalyzeTableDumpBindings(compiler, source, source)
			require.NoError(t, err)
			_, err = AnalyzeTableDumpBindings(compiler, target, source)
			require.NoError(t, err)
		})
	}
}

// These complete definitions were produced by BuildPlan at exact pre-PR
// b24d1b311555e0b6f3d56eb37f9a2e9617e9a5b7, with the entire PR Go delta
// removed through an overlay. They were not authored by compatibility mode.
func TestTableDumpExactBaseTimestampAddBindings(t *testing.T) {
	data, err := os.ReadFile("testdata/timestampadd_second_baseline.json")
	require.NoError(t, err)
	require.Equal(t, "f72b807991d70d7a8f5c78425297527c678d0220b0c158e3556b5e2017753568", fmt.Sprintf("%x", sha256.Sum256(data)))
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 2)
	// This direct, division-free tree was independently captured from the exact
	// published main binder, not synthesized by a compatibility context.
	directData, err := os.ReadFile("testdata/timestampadd_direct_baseline.json")
	require.NoError(t, err)
	require.Equal(t, "b4377672e0a97f09f81fac985143c89caf30ea08b363831bbf42faaa3d9c8f97", fmt.Sprintf("%x", sha256.Sum256(directData)))
	var direct struct {
		Source     string `json:"source"`
		DDL        string `json:"ddl"`
		Definition []byte `json:"definition"`
	}
	require.NoError(t, json.Unmarshal(directData, &direct))
	require.Equal(t, "3fc00709eccc277c175c7a09eed2605ca1aaee29", direct.Source)
	require.NotContains(t, direct.DDL, "/")
	fixtures["direct_decimal"] = direct.Definition
	proc := newPlanTestProcess(t)
	compiler := NewMockCompilerContext(false, proc)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	ctx := divPrecisionCompilerContext{CompilerContext: compiler, increment: 4}
	for name, interval := range map[string]string{"decimal_division": "a/2", "modern_format": "format(a/2,2)", "direct_decimal": "a"} {
		t.Run(name, func(t *testing.T) {
			var source planpb.TableDef
			require.NoError(t, proto.Unmarshal(fixtures[name], &source))
			expression := "timestampadd(second," + interval + ",cast('2024-01-01' as datetime(6)))"
			check := expression + " is not null"
			if name == "direct_decimal" {
				check = expression + " < cast('2024-01-01 00:01:00' as datetime(6))"
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table t(a decimal(10,2),g datetime(6) generated always as ("+expression+") stored,check ("+check+"))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			target := built.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, target.Checks, len(source.Checks))
			for i := range target.Checks {
				target.Checks[i].Name = source.Checks[i].Name
			}
			features, err := planpb.RequiredRemoteExpressionFeatures(target)
			require.NoError(t, err)
			require.True(t, features.TimestampAddSecondIntervals)
			legacyFeatures, err := planpb.RequiredRemoteExpressionFeatures(&source)
			require.NoError(t, err)
			require.False(t, legacyFeatures.TimestampAddSecondIntervals)
			if name == "direct_decimal" {
				t.Run("dump_before_protocol_promotion", func(t *testing.T) {
					setPlanTestGlobalVariable(t, proc.GetService(), moruntime.PersistedExpressionProtocolAuthoringFloor, defines.MORPCVersion118)
					sensitive, err := AnalyzeTableDumpBindings(compiler, &source, &source)
					require.NoError(t, err)
					require.True(t, sensitive, "a denied current candidate cannot prove binding independence")
				})
			}
			snapshot := proto.Clone(&source)
			for _, tc := range []struct {
				name           string
				target, source *planpb.TableDef
			}{{"dump_old", &source, &source}, {"restore_old", target, &source}, {"current", target, target}} {
				t.Run(tc.name, func(t *testing.T) {
					sensitive, err := AnalyzeTableDumpBindings(compiler, tc.target, tc.source)
					require.NoError(t, err)
					require.True(t, sensitive, "capture classification must compare complete eras even after a current match")
				})
			}
			require.True(t, proto.Equal(snapshot, &source))
			sensitive, err := AnalyzeTableDumpBindings(compiler, target, nil)
			require.NoError(t, err)
			require.True(t, sensitive, "v1 cannot disambiguate historical bindings")
			// Restored trees retain old execution; new DDL keeps fractional seconds.
			for _, tc := range []struct {
				name       string
				definition *planpb.TableDef
				want       string
			}{{"legacy_execution", &source, map[string]string{"decimal_division": "2024-01-01 00:00:02.000000", "modern_format": "2024-01-01 00:00:01.000000", "direct_decimal": "2024-01-01 00:00:02.000000"}[name]}, {"new_execution", target, "2024-01-01 00:00:01.500000"}} {
				t.Run(tc.name, func(t *testing.T) {
					input := batch.NewWithSize(1)
					defer input.Clean(proc.Mp())
					input.Vecs[0] = vector.NewVec(types.New(types.T_decimal64, 10, 2), proc.Mp())
					value := types.Decimal64(300)
					if name == "direct_decimal" {
						value = 150
					}
					require.NoError(t, vector.AppendFixed(input.Vecs[0], value, false, proc.Mp()))
					input.SetRowCount(1)
					executor, err := colexec.NewExpressionExecutor(proc, tc.definition.Cols[1].GeneratedCol.Expr)
					require.NoError(t, err)
					defer executor.Free()
					result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
					require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[types.Datetime](result, 0).String2(6))
				})
			}
			for _, change := range []string{"unit", "interval", "overload", "check"} {
				t.Run("reject_"+change, func(t *testing.T) {
					forged := proto.Clone(&source).(*planpb.TableDef)
					expr := forged.Cols[1].GeneratedCol.Expr
					if change == "check" {
						expr = forged.Checks[0].Check
					}
					var find func(*planpb.Expr) *planpb.Function
					find = func(e *planpb.Expr) *planpb.Function {
						if f := e.GetF(); f != nil {
							if f.Func.ObjName == "timestampadd" {
								return f
							}
							for _, a := range f.Args {
								if found := find(a); found != nil {
									return found
								}
							}
						}
						return nil
					}
					fn := find(expr)
					require.NotNil(t, fn)
					switch change {
					case "unit":
						fn.Args[0] = MakePlan2StringConstExprWithType("DAY")
					case "overload":
						fn.Func.Obj++
					default:
						fn.Args[1] = MakePlan2Int64ConstExprWithType(123)
					}
					_, err := AnalyzeTableDumpBindings(compiler, target, forged)
					require.ErrorContains(t, err, "cannot verify bound")
				})
			}
		})
	}
}

func TestTableDumpDirectDefaultUsesHistoricalEra(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	setPlanTestGlobalVariable(t, compiler.GetProcess().GetService(), moruntime.PersistedExpressionProtocolAuthoringFloor, int64(defines.MORPCLatestVersion))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table t(d datetime(6) default(timestampadd(second,cast(1.50 as decimal(10,2)),cast('2024-01-01' as datetime(6)))))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	current, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	legacyCtx := tableDumpBindContext{CompilerContext: compiler, ctx: function.WithLegacyTimestampAddSecond(compiler.GetContext()), increment: 4}
	legacy, err := BuildPlan(legacyCtx, stmt, false, nil)
	require.NoError(t, err)
	currentDef, legacyDef := current.GetDdl().GetCreateTable().TableDef, legacy.GetDdl().GetCreateTable().TableDef
	require.False(t, sameTableDumpBoundExpression(currentDef.Cols[0].Default.Expr, legacyDef.Cols[0].Default.Expr))
	for _, source := range []*planpb.TableDef{currentDef, legacyDef, nil} {
		sensitive, err := AnalyzeTableDumpBindings(compiler, currentDef, source)
		require.NoError(t, err)
		require.True(t, sensitive)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before := proto.Clone(currentDef)
	_, err = AnalyzeTableDumpBindings(tableDumpBindContext{CompilerContext: compiler, ctx: ctx, increment: 4}, currentDef, currentDef)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, proto.Equal(before, currentDef))
}

// Captured by the real pre-v121 binder at 0f9b9cc6c4d7d8afa19a24624f5c3aa019614eb1.
// This fixture is independent of the compatibility mode under test.
func TestTableDumpExactPreDecimalDivBindings(t *testing.T) {
	data, err := os.ReadFile("testdata/decimal_div_pre121_baseline.json")
	require.NoError(t, err)
	require.Equal(t, "441b72a7d111cad67b3a148eecd06ecd587990b87cb1f9054c2011cb60c666d9", fmt.Sprintf("%x", sha256.Sum256(data)))
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 2)
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	for name, sql := range map[string]string{
		"signed":   "create table t(a decimal(10,2), b decimal(10,2), g bigint generated always as (a div b) stored, check(a div b > 0))",
		"unsigned": "create table t(a decimal(10,2), b bigint unsigned, g bigint generated always as (a div b) stored, check(a div b > 0))",
	} {
		t.Run(name, func(t *testing.T) {
			var source planpb.TableDef
			require.NoError(t, proto.Unmarshal(fixtures[name], &source))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			target := built.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, target.Checks, len(source.Checks))
			for i := range target.Checks {
				target.Checks[i].Name = source.Checks[i].Name
			}
			oldNodes := tableDumpIntegerDivNodes(source.Cols[2].GeneratedCol.Expr)
			newNodes := tableDumpIntegerDivNodes(target.Cols[2].GeneratedCol.Expr)
			require.Len(t, oldNodes, 1)
			require.Len(t, newNodes, 1)
			_, oldOverload := function.DecodeOverloadID(oldNodes[0].GetF().Func.Obj)
			_, newOverload := function.DecodeOverloadID(newNodes[0].GetF().Func.Obj)
			require.Equal(t, int32(0), oldOverload)
			require.Equal(t, int32(types.T_int64), oldNodes[0].Typ.Id)
			require.Zero(t, oldNodes[0].Typ.Width)
			require.Positive(t, newNodes[0].Typ.Width)
			if name == "unsigned" {
				require.Equal(t, int32(function.DecimalIntegerDivUnsignedOverload), newOverload)
				require.Equal(t, int32(types.T_uint64), newNodes[0].Typ.Id)
			} else {
				require.Equal(t, int32(0), newOverload)
			}
			snapshot := proto.Clone(&source)
			sensitive, err := AnalyzeTableDumpBindings(compiler, &source, &source)
			require.NoError(t, err)
			require.True(t, sensitive)
			_, err = AnalyzeTableDumpBindings(compiler, target, &source)
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, &source))
			tampered := proto.Clone(&source).(*planpb.TableDef)
			tampered.Checks[0].Check = &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_bool)}, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Bval{Bval: true}}}}
			_, err = AnalyzeTableDumpBindings(compiler, target, tampered)
			require.ErrorContains(t, err, "cannot verify bound check expression")
		})
	}
}

func tableDumpIntegerDivNodes(expr *planpb.Expr) []*planpb.Expr {
	var result []*planpb.Expr
	var visit func(*planpb.Expr)
	visit = func(e *planpb.Expr) {
		if e == nil {
			return
		}
		if f := e.GetF(); f != nil {
			id, _ := function.DecodeOverloadID(f.Func.Obj)
			if id == function.INTEGER_DIV {
				result = append(result, e)
			}
			for _, arg := range f.Args {
				visit(arg)
			}
		}
	}
	visit(expr)
	return result
}

func TestTableDumpRejectsMixedDecimalDivEra(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t(a decimal(10,2),b bigint unsigned,check((a div b)+(a div b)>0))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	build := func(ctx CompilerContext) *planpb.TableDef {
		p, err := BuildPlan(ctx, stmt, false, nil)
		require.NoError(t, err)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}
	current := build(compiler)
	legacy := build(tableDumpBindContext{CompilerContext: compiler, ctx: function.WithLegacyDecimalIntegerDiv(compiler.GetContext()), increment: 4})
	for _, source := range []*planpb.TableDef{current, legacy} {
		_, err := AnalyzeTableDumpBindings(compiler, current, source)
		require.NoError(t, err)
	}
	oldNodes := tableDumpIntegerDivNodes(legacy.Checks[0].Check)
	require.Len(t, oldNodes, 2)
	mixed := proto.Clone(current).(*planpb.TableDef)
	newNodes := tableDumpIntegerDivNodes(mixed.Checks[0].Check)
	require.Len(t, newNodes, 2)
	require.False(t, proto.Equal(oldNodes[0], newNodes[0]))
	*newNodes[0] = *proto.Clone(oldNodes[0]).(*planpb.Expr)
	before := proto.Clone(mixed)
	_, err = AnalyzeTableDumpBindings(compiler, current, mixed)
	require.ErrorContains(t, err, "cannot verify bound check expression")
	require.True(t, proto.Equal(before, mixed))
}

func TestTableDumpDecimalDivEraComposition(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t(a decimal(10,2),b bigint unsigned,g datetime(6) generated always as(timestampadd(second,(a div b)+0.5,cast('2024-01-01' as datetime(6)))) stored)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	var target *planpb.TableDef
	for _, era := range []struct {
		name string
		ctx  context.Context
	}{
		{"current", compiler.GetContext()},
		{"before_fractional", function.WithLegacyTimestampAddSecond(compiler.GetContext())},
		{"before_div", function.WithLegacyTemporalNullability(function.WithLegacyDecimalIntegerDiv(compiler.GetContext()))},
	} {
		t.Run(era.name, func(t *testing.T) {
			ctx := tableDumpBindContext{CompilerContext: compiler, ctx: era.ctx, increment: 4}
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			source := built.GetDdl().GetCreateTable().GetTableDef()
			// Independent typed contracts: published post-8dd main retains
			// integer SECOND without function 601, but its string DATETIME
			// conversion is nullable. Pre-DIV carries the old metadata.
			casts, normalizers := 0, 0
			var inspect func(*planpb.Expr)
			inspect = func(e *planpb.Expr) {
				if f := e.GetF(); f != nil {
					fid, oid := function.DecodeOverloadID(f.Func.Obj)
					if fid == function.TIMESTAMPADD_SECOND_INTERVAL {
						normalizers++
					}
					if fid == function.TIMESTAMPADD {
						if era.name == "current" {
							require.Equal(t, "MICROSECOND", f.Args[0].GetLit().GetSval())
						} else {
							require.Equal(t, "second", f.Args[0].GetLit().GetSval())
							require.Equal(t, int32(types.T_int64), f.Args[1].Typ.Id)
						}
					}
					if fid == function.CAST && (oid == 0 || oid == 1) && len(f.Args) == 2 && types.T(f.Args[0].Typ.Id).IsMySQLString() && types.T(f.Args[1].Typ.Id) == types.T_datetime {
						casts++
						require.Equal(t, era.name == "before_div", e.Typ.NotNullable)
						require.Equal(t, e.Typ.NotNullable, f.Args[1].Typ.NotNullable)
					}
					for _, arg := range f.Args {
						inspect(arg)
					}
				}
			}
			inspect(source.Cols[2].GeneratedCol.Expr)
			require.Positive(t, casts)
			if era.name == "current" {
				require.Equal(t, 1, normalizers)
			} else {
				require.Zero(t, normalizers)
			}
			if target == nil {
				target = source
			}
			before := proto.Clone(source)
			sensitive, err := AnalyzeTableDumpBindings(compiler, target, source)
			require.NoError(t, err)
			require.True(t, sensitive)
			require.True(t, proto.Equal(before, source))
		})
	}
}

// Genuine incoming f9271d9780 bindings, before main 8dd623e7 changed nullability.
func TestTableDumpPreTemporalNullabilityBindings(t *testing.T) {
	data, err := os.ReadFile("testdata/temporal_nullability_pre8dd_baseline.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 8)
	exprs := map[string]string{"date": "date(a)", "datetime": "cast(a as datetime)", "implicit": "date_format(a,'%Y-%m-%d')", "fractional": "timestampadd(second,1.5,cast(a as datetime))", "date_constant": "date('2024-01-01')", "datetime_constant": "cast('2024-01-01' as datetime)", "implicit_constant": "date_format('2024-01-01','%Y-%m-%d')", "fractional_constant": "timestampadd(second,1.5,cast('2024-01-01' as datetime))"}
	for name, raw := range fixtures {
		t.Run(name, func(t *testing.T) {
			var source planpb.TableDef
			require.NoError(t, proto.Unmarshal(raw, &source))
			typ := "datetime"
			if name == "date" || name == "date_constant" {
				typ = "date"
			}
			if name == "implicit" || name == "implicit_constant" {
				typ = "varchar(64)"
			}
			ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table t(a varchar(32) not null,g "+typ+" generated always as ("+exprs[name]+") stored,check("+exprs[name]+" is not null))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			target := built.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, target.Checks, len(source.Checks))
			for i := range target.Checks {
				target.Checks[i].Name = source.Checks[i].Name
			}
			before := proto.Clone(target)
			_, err = AnalyzeTableDumpBindings(ctx, target, target)
			require.NoError(t, err)
			_, err = AnalyzeTableDumpBindings(ctx, target, &source)
			require.NoError(t, err)
			if len(name) > 9 && name[len(name)-9:] == "_constant" {
				require.False(t, proto.Equal(source.Cols[1].GeneratedCol.Expr, target.Cols[1].GeneratedCol.Expr))
				// Nullability is still exact provenance. A forged source-literal
				// bit is impossible under both whole binding eras.
				forged := proto.Clone(&source).(*planpb.TableDef)
				var corrupt func(*planpb.Expr) bool
				corrupt = func(expr *planpb.Expr) bool {
					if lit := expr.GetLit(); lit != nil && expr.Typ.NotNullable && types.T(expr.Typ.Id).IsMySQLString() {
						expr.Typ.NotNullable = false
						return true
					}
					if f := expr.GetF(); f != nil {
						for _, a := range f.Args {
							if corrupt(a) {
								return true
							}
						}
					}
					return false
				}
				require.True(t, corrupt(forged.Cols[1].GeneratedCol.Expr))
				_, err = AnalyzeTableDumpBindings(ctx, target, forged)
				require.ErrorContains(t, err, "cannot verify bound generated")
			}
			require.True(t, proto.Equal(before, target))
		})
	}
}

func TestTableDumpRejectsMixedTemporalNullability(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table t(g varchar(64) generated always as (concat(cast('2024-01-01' as datetime),cast('2024-02-01' as datetime))) stored)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	target := built.GetDdl().GetCreateTable().GetTableDef()
	forged := proto.Clone(target).(*planpb.TableDef)
	var casts []*planpb.Expr
	var collect func(*planpb.Expr)
	collect = func(e *planpb.Expr) {
		if f := e.GetF(); f != nil {
			fid, oid := function.DecodeOverloadID(f.Func.Obj)
			if fid == function.CAST && (oid == 0 || oid == 1) && len(f.Args) == 2 && types.T(f.Args[0].Typ.Id).IsMySQLString() && types.T(f.Args[1].Typ.Id) == types.T_datetime {
				casts = append(casts, e)
			}
			for _, a := range f.Args {
				collect(a)
			}
		}
	}
	collect(forged.Cols[0].GeneratedCol.Expr)
	require.Len(t, casts, 2)
	for _, e := range casts {
		require.False(t, e.Typ.NotNullable)
		require.False(t, e.GetF().Args[1].Typ.NotNullable)
	}
	// One complete old cast and one complete current cast cannot come from a
	// single binding epoch, even though each subtree is independently valid.
	casts[0].Typ.NotNullable = true
	casts[0].GetF().Args[1].Typ.NotNullable = true
	before := proto.Clone(forged)
	_, err = AnalyzeTableDumpBindings(ctx, target, forged)
	require.ErrorContains(t, err, "cannot verify bound generated")
	require.True(t, proto.Equal(before, forged))
}

// Captured by binding on pinned official main through a source overlay, not by
// lowering the new binary's negotiated protocol version or using its binder.
func TestTableDumpPreIncompleteTemporalStringBindings(t *testing.T) {
	data, err := os.ReadFile("testdata/incomplete_temporal_main125.json")
	require.NoError(t, err)
	var fixture struct {
		Revision     string            `json:"revision"`
		RegistryBlob string            `json:"registry_blob"`
		Tables       map[string][]byte `json:"tables"`
	}
	require.NoError(t, json.Unmarshal(data, &fixture))
	require.Equal(t, "838cc78aa1efe46693876a48c05c202979047b7b", fixture.Revision)
	require.Equal(t, "319670c77ec7d2312d7149e9b041a8813980a00a", fixture.RegistryBlob)
	require.Len(t, fixture.Tables, 4)
	for name, raw := range fixture.Tables {
		t.Run(name, func(t *testing.T) {
			pattern := "%Y-%m-%d"
			if name != "date_format" {
				pattern = "%" + strings.TrimPrefix(name, "date_format_")
			}
			var source planpb.TableDef
			require.NoError(t, proto.Unmarshal(raw, &source))
			ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table t(a varchar(32) not null,g varchar(64) generated always as (date_format(a,'"+pattern+"')) stored)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			target := built.GetDdl().GetCreateTable().GetTableDef()
			before := proto.Clone(target)
			_, err = AnalyzeTableDumpBindings(ctx, target, &source)
			require.NoError(t, err)
			forged := proto.Clone(&source).(*planpb.TableDef)
			forged.Cols[1].GeneratedCol.Expr.Typ.Width++
			_, err = AnalyzeTableDumpBindings(ctx, target, forged)
			require.ErrorContains(t, err, "cannot verify bound generated")
			require.True(t, proto.Equal(before, target), "historical verification cannot mutate current schema")
		})
	}
}

func TestTableDumpLegacyIntegerFloatDivEra(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t(a int, b int, g double generated always as (a / b) stored, check (a / 3 > 0))", 1)
	require.NoError(t, err)
	defer stmt.Free()

	build := func(ctx CompilerContext) *planpb.TableDef {
		p, buildErr := BuildPlan(ctx, stmt, false, nil)
		require.NoError(t, buildErr)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}

	current := build(compiler)
	legacy := build(tableDumpBindContext{
		CompilerContext: compiler,
		ctx:             function.WithLegacyIntegerFloatDiv(compiler.GetContext()),
		increment:       4,
	})

	// Current binding binds integer `/` to DECIMAL; legacy era binds to float64.
	require.Equal(t, int32(types.T_decimal128), current.Cols[2].GeneratedCol.Expr.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(types.T_float64), legacy.Cols[2].GeneratedCol.Expr.GetF().Args[0].Typ.Id)

	for _, source := range []*planpb.TableDef{current, legacy} {
		sensitive, analyzeErr := AnalyzeTableDumpBindings(compiler, current, source)
		require.NoError(t, analyzeErr)
		require.True(t, sensitive)
	}

	forged := proto.Clone(legacy).(*planpb.TableDef)
	forged.Cols[2].GeneratedCol.Expr.GetF().Args[0].Typ.Id = int32(types.T_float32)
	_, err = AnalyzeTableDumpBindings(compiler, current, forged)
	require.ErrorContains(t, err, "cannot verify bound generated expression")
}

func TestTableDumpLegacyFloatStringAndIntegerDivComposition(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t(a int, b int, d double default (cast('1.5' as double) + (1 / 3)))", 1)
	require.NoError(t, err)
	defer stmt.Free()

	build := func(ctx context.Context) *planpb.TableDef {
		p, buildErr := BuildPlan(tableDumpBindContext{CompilerContext: compiler, ctx: ctx, increment: 4}, stmt, false, nil)
		require.NoError(t, buildErr)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}

	current := build(compiler.GetContext())
	legacy := build(function.WithLegacyFloatStringBounds(function.WithLegacyIntegerFloatDiv(compiler.GetContext())))
	_, err = AnalyzeTableDumpBindings(compiler, current, legacy)
	require.NoError(t, err)
}

func TestTableDumpFoldedHistoricalDivisionDefault(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t(d varchar(100) default (concat("+
			"cast(1 as signed) / cast(1 as signed), cast(1 as decimal(3,2)) / cast(3 as decimal(3,0)))))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	build := func(legacy bool, increment int64) *planpb.TableDef {
		ctx := compiler.GetContext()
		if legacy {
			ctx = function.WithLegacyIntegerFloatDiv(ctx)
		}
		p, err := BuildPlan(tableDumpBindContext{CompilerContext: compiler, ctx: ctx, increment: increment}, stmt, false, nil)
		require.NoError(t, err)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}
	require.Equal(t, build(false, 0).Cols[0].Default.Expr.GetLit().GetSval(),
		build(true, 0).Cols[0].Default.Expr.GetLit().GetSval())
	current, legacy := build(false, 6), build(true, 6)
	require.Equal(t, "10.33333333", legacy.Cols[0].Default.Expr.GetLit().GetSval())
	sensitive, err := AnalyzeTableDumpBindings(compiler, current, legacy)
	require.NoError(t, err)
	require.True(t, sensitive)

	forged := proto.Clone(legacy).(*planpb.TableDef)
	forged.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Sval{Sval: "10.33333335"}
	_, err = AnalyzeTableDumpBindings(compiler, current, forged)
	require.ErrorContains(t, err, "cannot verify bound default")
}

func TestPreparedDivisionMatchesDirectOperands(t *testing.T) {
	timeValue, err := types.ParseTime("00:00:01.125", 3)
	require.NoError(t, err)
	signed := ParamValue{Value: int64(123), SourceType: types.T_int64.ToType(), HasSourceType: true}
	for _, tc := range []struct {
		name      string
		peer      string
		operand   string
		value     ParamValue
		increment int64
	}{
		{"bool", "true", "cast(123 as signed)", signed, 10},
		{"bool marker", "3", "true",
			ParamValue{Value: true, SourceType: types.T_bool.ToType(), HasSourceType: true}, 30},
		{"date marker", "3", "cast('2024-01-02' as date)",
			ParamValue{Value: types.DateFromCalendar(2024, 1, 2), SourceType: types.T_date.ToType(), HasSourceType: true}, 10},
		{"fractional time marker", "3", "cast('00:00:01.125' as time(3))",
			ParamValue{Value: timeValue, SourceType: types.New(types.T_time, 0, 3), HasSourceType: true}, 10},
		{"binary tinyint marker", "cast('00:00:01.12500' as time(5))", "cast(2 as tinyint)",
			ParamValue{Value: int8(2), RuntimeType: types.T_int8.ToType(), HasRuntimeType: true, IsBinaryProtocol: true}, 30},
		{"date", "cast('2024-01-02' as date)", "cast(123 as signed)", signed, 10},
		{"time", "cast('00:00:01.125' as time(3))", "cast(123 as signed)", signed, 10},
		{"datetime", "cast('2024-01-02 10:00:01.125' as datetime(3))", "cast(123 as signed)", signed, 30},
		{"decimal marker", "cast('00:00:01.125' as time(3))", "cast(1.25 as decimal(10,2))",
			ParamValue{Value: "1.25", SourceType: types.New(types.T_decimal64, 10, 2), HasSourceType: true}, 10},
		{"float marker", "cast('2024-01-02' as date)", "cast(123 as double)",
			ParamValue{Value: float64(123), SourceType: types.T_float64.ToType(), HasSourceType: true}, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			compiler := divPrecisionCompilerContext{
				CompilerContext: NewMockCompilerContext(false, proc), increment: tc.increment,
			}
			build := func(sql string) *planpb.Plan {
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				p, err := BuildPlan(compiler, stmt, false, nil)
				require.NoError(t, err)
				return p
			}
			eval := func(p *planpb.Plan) (types.Type, string) {
				query := p.GetQuery()
				expr := query.Nodes[query.Steps[len(query.Steps)-1]].ProjectList[0]
				result, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, expr)
				if free != nil {
					defer free()
				}
				require.NoError(t, err)
				return *result.GetType(), result.String()
			}
			for _, format := range []string{"select %s / %s", "select %[2]s / %[1]s"} {
				p := build(`prepare p from "` + fmt.Sprintf(format, "?", tc.peer) + `"`)
				bound, _, err := FillValuesOfParamsInPlanWithSpecialization(
					function.WithDivPrecisionIncrement(t.Context(), int32(tc.increment)),
					p.GetDcl().GetPrepare().Plan, []any{tc.value})
				require.NoError(t, err)
				wantType, wantValue := eval(build(fmt.Sprintf(format, tc.operand, tc.peer)))
				gotType, gotValue := eval(bound)
				require.Equal(t, wantType, gotType)
				require.Equal(t, wantValue, gotValue)
			}
		})
	}
}

func TestPreparedDivisionWithProjectedAndCastedMarkers(t *testing.T) {
	signed := ParamValue{Value: int64(123), SourceType: types.T_int64.ToType(), HasSourceType: true}
	tiny := ParamValue{Value: int8(2), RuntimeType: types.T_int8.ToType(), HasRuntimeType: true, IsBinaryProtocol: true}
	for _, tc := range []struct {
		query string
		args  []any
		types []types.Type
		width int32
	}{
		{"select (select ?) / true", []any{signed}, []types.Type{signed.SourceType}, 49},
		{"select v / true from (select ? as v) as d", []any{signed}, []types.Type{signed.SourceType}, 49},
		{"select ? / cast(? as time(5))", []any{tiny, "00:00:01.12500"},
			[]types.Type{tiny.RuntimeType, types.T_text.ToType()}, 38},
		{"select ? / ?", []any{signed, signed}, []types.Type{signed.SourceType, signed.SourceType}, 49},
	} {
		t.Run(tc.query, func(t *testing.T) {
			compiler := divPrecisionCompilerContext{
				CompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), increment: 30,
			}
			template, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "prepare p from '"+tc.query+"'", 1)
			require.NoError(t, err)
			defer template.Free()
			p, err := BuildPlan(compiler, template, false, nil)
			require.NoError(t, err)
			bound, _, err := FillValuesOfParamsInPlanWithSpecialization(
				function.WithDivPrecisionIncrement(t.Context(), 30), p.GetDcl().GetPrepare().Plan, tc.args)
			require.NoError(t, err)

			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.query, 1)
			require.NoError(t, err)
			defer stmt.Free()
			bindings := make([]PreparedSourceBinding, len(tc.types))
			for i, typ := range tc.types {
				bindings[i] = PreparedSourceBinding{Position: int32(i), Type: typ}
			}
			sourceBound, err := BuildPreparedExecutionPlan(compiler, stmt, bindings, tc.args)
			require.NoError(t, err)
			for _, plan := range []*planpb.Plan{bound, sourceBound.Plan} {
				division := findPlanFunctionExpr(plan, "/")
				require.NotNil(t, division)
				require.Equal(t, tc.width, division.Typ.Width)
				require.Equal(t, int32(30), division.Typ.Scale)
				want := types.T_decimal128
				if tc.width > 38 {
					want = types.T_decimal256
				}
				require.Equal(t, want, types.T(division.Typ.Id))
			}
		})
	}
}

func TestPreparedDivisionPreservesExplicitStringCast(t *testing.T) {
	prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"prepare p from 'select cast(? as char) / 2'")
	require.NoError(t, err)
	bound, _, err := FillValuesOfParamsInPlanWithSpecialization(t.Context(), prepared.GetDcl().GetPrepare().Plan,
		[]any{ParamValue{Value: int64(123), SourceType: types.T_int64.ToType(), HasSourceType: true}})
	require.NoError(t, err)
	division := findPlanFunctionExpr(bound, "/")
	require.NotNil(t, division)
	require.Equal(t, int32(types.T_float64), division.Typ.Id)
}

func TestPreparedExactDivisionUsesDivPrecisionIncrement(t *testing.T) {
	for _, tc := range []struct {
		sql       string
		param     ParamValue
		increment int32
		want      types.Type
	}{
		{
			sql:       "prepare p from 'select ? / 3 as q'",
			param:     ParamValue{Value: int32(1), SourceType: types.T_int32.ToType(), HasSourceType: true},
			increment: 4,
			want:      types.New(types.T_decimal128, 14, 4),
		},
		{
			sql:       "prepare p from 'select ? / 3 as q'",
			param:     ParamValue{Value: int32(1), SourceType: types.T_int32.ToType(), HasSourceType: true},
			increment: 30,
			want:      types.New(types.T_decimal256, 40, 30),
		},
		{
			sql:       "prepare p from 'select 1 / ? as q'",
			param:     ParamValue{Value: int64(3), SourceType: types.T_int64.ToType(), HasSourceType: true},
			increment: 10,
			want:      types.New(types.T_decimal128, 29, 10),
		},
		{
			sql:       "prepare p from 'select 1 / ? as q'",
			param:     ParamValue{Value: true, SourceType: types.T_bool.ToType(), HasSourceType: true},
			increment: 4,
			want:      types.New(types.T_decimal128, 23, 4),
		},
		{
			sql:       "prepare p from 'select 1 / ? as q'",
			param:     ParamValue{Value: types.DateFromCalendar(2024, 1, 2), SourceType: types.T_date.ToType(), HasSourceType: true},
			increment: 4,
			want:      types.New(types.T_decimal128, 23, 4),
		},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)

			ctx := function.WithDivPrecisionIncrement(context.Background(), tc.increment)
			bound, _, err := FillValuesOfParamsInPlanWithSpecialization(
				ctx,
				prepared.GetDcl().GetPrepare().Plan,
				[]any{tc.param},
			)
			require.NoError(t, err)
			division := findPlanFunctionExpr(bound, "/")
			require.NotNil(t, division)
			require.Equal(t, tc.want, makeTypeByPlan2Expr(division))
		})
	}

	// Explicit CAST(? AS INT) / 3 fixes the dividend type at PREPARE time and
	// honors the session's div_precision_increment.
	t.Run("prepare cast(? as int) / 3 with increment=30", func(t *testing.T) {
		proc := newPlanTestProcess(t)
		compiler := divPrecisionCompilerContext{
			CompilerContext: NewMockCompilerContext(false, proc),
			increment:       30,
		}
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "prepare p from 'select cast(? as int) / 3 as q'", 1)
		require.NoError(t, err)
		defer stmt.Free()

		prepared, err := BuildPlan(compiler, stmt, false, nil)
		require.NoError(t, err)
		division := findPlanFunctionExpr(prepared.GetDcl().GetPrepare().Plan, "/")
		require.NotNil(t, division)
		require.Equal(t, types.New(types.T_decimal256, 40, 30), makeTypeByPlan2Expr(division))
	})
}

func TestTableDumpWideGeneratedDivisionSchema(t *testing.T) {
	const generatedCount = 1500
	for _, tc := range []struct {
		name      string
		legacyDiv bool
		increment int64
	}{
		{name: "current_default_inc", legacyDiv: false, increment: 4},
		{name: "current_max_inc", legacyDiv: false, increment: 30},
		{name: "legacy_float_div", legacyDiv: true, increment: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			compiler := divPrecisionCompilerContext{
				CompilerContext: NewMockCompilerContext(false, proc),
				increment:       tc.increment,
			}
			sampleStmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "create table t(a int, g0 double generated always as (a / 2) stored) charset=utf8mb4", 1)
			require.NoError(t, err)
			defer sampleStmt.Free()

			ctx := compiler.GetContext()
			if tc.legacyDiv {
				ctx = function.WithLegacyIntegerFloatDiv(ctx)
			}
			mock := NewMockCompilerContext(false, proc)
			mock.tables["t"] = &planpb.TableDef{Name: "t"}
			sampleCompiler := divPrecisionCompilerContext{
				CompilerContext: mock,
				increment:       tc.increment,
			}
			samplePlan, err := BuildPlan(struct {
				CompilerContext
				ctx context.Context
			}{sampleCompiler, ctx}, sampleStmt, false, nil)
			require.NoError(t, err)
			sampleDef := samplePlan.GetDdl().GetCreateTable().GetTableDef()
			sampleGen := sampleDef.Cols[1]

			cols := make([]*planpb.ColDef, 0, generatedCount+1)
			cols = append(cols, proto.Clone(sampleDef.Cols[0]).(*planpb.ColDef))
			for i := 0; i < generatedCount; i++ {
				col := proto.Clone(sampleGen).(*planpb.ColDef)
				col.Name = fmt.Sprintf("g%d", i)
				col.ColId = uint64(i + 1)
				cols = append(cols, col)
			}
			def := &planpb.TableDef{Name: "t", Cols: cols}
			_, err = AnalyzeTableDumpBindings(compiler, def, def)
			require.NoError(t, err)
		})
	}
}
