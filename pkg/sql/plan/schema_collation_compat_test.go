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
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestR34SavedCollationRebind(t *testing.T) {
	// This fixture contains TableDef protobufs emitted by CREATE TABLE on
	// C20b (9c474e5268881f8df2599a0280c799f0d75bbb19), before native TEXT
	// collation overloads and native validation cast carriers were introduced.
	// The internal fixture's validation CAST IDs are remapped to the current slot.
	data, err := os.ReadFile("testdata/legacy_collation_catalog_9c474e5268.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 20)
	for _, family := range []struct {
		collation string
		fid       int32
		slot      int32
	}{
		{"utf8mb4_general_ci", function.ENUM_GENERAL_CI_COMPARE, 1},
		{"utf8mb4_bin", function.COLLATION_UTF8_BIN_COMPARE, 1},
		{"utf8mb4_unicode_ci", function.UNICODE_CI_KEY, 2},
		{"utf8mb4_0900_ai_ci", function.UCA0900_AI_CI_KEY, 2},
		{"utf8mb4_0900_as_cs", function.UCA0900_AI_CI_KEY, 5},
	} {
		for _, carrier := range []string{"TEXT", "LONGBLOB"} {
			for _, kind := range []string{"check", "generated"} {
				t.Run(family.collation+"/"+carrier+"/"+kind, func(t *testing.T) {
					mock := NewMockOptimizer(false)
					ctx := mock.CurrentContext().GetContext()
					origin := "a BETWEEN b AND 'z' COLLATE " + family.collation
					decl := "CONSTRAINT ck CHECK (" + origin + ")"
					if kind == "generated" {
						decl = "g BOOL AS (" + origin + ") STORED"
					}
					p, err := buildSingleStmt(mock, t, fmt.Sprintf("CREATE TABLE r34 (id INT PRIMARY KEY, a %s, b VARCHAR(12), %s)", carrier, decl))
					require.NoError(t, err)
					table := p.GetDdl().GetCreateTable().TableDef
					registerCopyTestTable(mock, table)
					expr := func(td *TableDef) *Expr {
						if kind == "generated" {
							return FindColumn(td.Cols, "g").GeneratedCol.Expr
						}
						return td.Checks[0].Check
					}
					call := func(root *Expr) *Expr {
						t.Helper()
						var found *Expr
						require.NoError(t, visitPlanExprTree(root, func(node *Expr) error {
							id, _ := function.DecodeOverloadID(node.GetF().GetFunc().GetObj())
							if id == family.fid {
								require.Nil(t, found)
								found = node
							}
							return nil
						}))
						require.NotNil(t, found)
						return found
					}
					alterSQL := "ALTER TABLE r34 ALGORITHM=COPY, MODIFY COLUMN b VARCHAR(20)"
					if kind == "generated" {
						// CHANGE is the COPY dependency-retype entry point for generated columns.
						alterSQL = "ALTER TABLE r34 ALGORITHM=COPY, CHANGE COLUMN b b VARCHAR(20)"
					}
					var freshRetyped *Expr
					require.True(t, t.Run("fresh_native", func(t *testing.T) {
						fresh := call(expr(table))
						require.EqualValues(t, types.T_text, fresh.GetF().Args[0].Typ.Id)
						require.NotEqual(t, function.EncodeOverloadID(family.fid, family.slot), fresh.GetF().Func.Obj)
						alter, err := buildSingleStmt(mock, t, alterSQL)
						require.NoError(t, err)
						freshRetyped = expr(alter.GetDdl().GetAlterTable().CopyTableDef)
						require.EqualValues(t, types.T_text, call(freshRetyped).GetF().Args[0].Typ.Id)
					}))

					// Use the actual producer's serialized schema, including the
					// bound legacy slot, cast target and original declaration.
					var oldTable TableDef
					key := family.collation + "/" + carrier + "/" + kind
					require.NotEmpty(t, fixtures[key])
					require.NoError(t, oldTable.Unmarshal(fixtures[key]))
					table = &oldTable
					registerCopyTestTable(mock, table)
					oldCall := call(expr(table))
					legacyID := function.EncodeOverloadID(family.fid, family.slot)
					require.Equal(t, legacyID, oldCall.GetF().Func.Obj)
					arg := oldCall.GetF().Args[0]
					castSlot := int32(0)
					if carrier == "LONGBLOB" {
						castSlot = function.CollationValidationCastOverload
					}
					require.Equal(t, function.EncodeOverloadID(function.CAST, castSlot), arg.GetF().Func.Obj)
					require.EqualValues(t, types.T_varchar, arg.Typ.Id)
					require.EqualValues(t, types.MaxVarcharLen, arg.Typ.Width)
					require.EqualValues(t, types.MaxVarcharLen, arg.GetF().Args[1].Typ.Width)
					saved := DeepCopyExpr(expr(table))

					alter, err := buildSingleStmt(mock, t, alterSQL)
					require.NoError(t, err)
					retyped := expr(alter.GetDdl().GetAlterTable().CopyTableDef)
					require.Equal(t, legacyID, call(retyped).GetF().Func.Obj)
					require.Equal(t, call(saved).GetF().Args[0], call(retyped).GetF().Args[0])
					require.EqualValues(t, 20, call(retyped).GetF().Args[1].Typ.Width)
					require.Equal(t, saved, expr(table))
					if kind == "generated" {
						stmt, spec, err := parseGeneratedColumnOrigin(ctx, origin, true)
						require.NoError(t, err)
						defer stmt.Free()
						require.True(t, generatedDeclarationMatchesBinding(ctx, extractGeneratedAttr(spec).Expr, table.Cols, 3))
					}

					proc := testutil.NewProcess(t)
					defer proc.Free()
					padding := " "
					if strings.Contains(family.collation, "0900") {
						// UCA 9.0 ignores U+0000, even in the NO PAD domain.
						padding = "\x00"
					}
					// The distinguishing final character is beyond CAST0's
					// 65535-rune width. CAST14 and fresh TEXT keep the tail.
					long := "z" + strings.Repeat(padding, types.MaxVarcharLen-1) + "y"
					for _, value := range []string{"a", "zz", long} {
						t.Run(fmt.Sprintf("runes_%d_%s", len(value), value[:1]), func(t *testing.T) {
							rows := batch.NewWithSize(3)
							defer rows.Clean(proc.Mp())
							rows.SetRowCount(1)
							rows.Vecs[1] = vector.NewVec(makeTypeByPlan2Type(table.Cols[1].Typ))
							rows.Vecs[2] = vector.NewVec(types.New(types.T_varchar, 20, 0))
							require.NoError(t, vector.AppendBytes(rows.Vecs[1], []byte(value), false, proc.Mp()))
							require.NoError(t, vector.AppendBytes(rows.Vecs[2], []byte("a"), false, proc.Mp()))
							evaluate := func(e *Expr) (bool, error) {
								ev, err := colexec.NewExpressionExecutor(proc, e)
								require.NoError(t, err)
								defer ev.Free()
								out, err := ev.Eval(proc, []*batch.Batch{rows}, nil)
								if err != nil {
									return false, err
								}
								require.False(t, out.IsNull(0))
								return vector.GetFixedAtWithTypeCheck[bool](out, 0), nil
							}
							oldValue, oldErr := evaluate(saved)
							newValue, newErr := evaluate(retyped)
							require.Equal(t, oldValue, newValue)
							require.Equal(t, fmt.Sprint(oldErr), fmt.Sprint(newErr))
							freshValue, err := evaluate(freshRetyped)
							require.NoError(t, err)
							require.Equal(t, value == "a", freshValue)
							require.NoError(t, oldErr)
							require.Equal(t, value == "a" || (value == long && carrier == "TEXT"), oldValue)
							// Check the actual materialized operand as well as the
							// terminal boolean. Ordinary CAST0 narrows by runes,
							// whereas validation CAST14 must retain all bytes.
							want := value
							if value == long && carrier == "TEXT" {
								want = value[:types.MaxVarcharLen]
							}
							assertCarrier := func(e *Expr) {
								ev, err := colexec.NewExpressionExecutor(proc, call(e).GetF().Args[0])
								require.NoError(t, err)
								defer ev.Free()
								out, err := ev.Eval(proc, []*batch.Batch{rows}, nil)
								require.NoError(t, err)
								require.Equal(t, want, out.GetStringAt(0))
							}
							assertCarrier(saved)
							assertCarrier(retyped)
						})
					}
				})
			}
		}
	}
}

func TestR34RejectIncompatibleCollationRebind(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "CREATE TABLE r34_bad (id INT PRIMARY KEY, a TEXT, b VARCHAR(12), "+
		"CONSTRAINT ck CHECK (a BETWEEN b AND 'z' COLLATE utf8mb4_general_ci))")
	require.NoError(t, err)
	table := p.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, table)
	check := table.Checks[0]
	fn := check.Check.GetF()
	target := types.T_varchar.ToType()
	fn.Args[0], err = appendCastBeforeExpr(t.Context(), fn.Args[0], makePlan2Type(&target))
	require.NoError(t, err)
	fn.Func.Obj = function.EncodeOverloadID(function.ENUM_GENERAL_CI_COMPARE, 1)
	// A numeric operand changes the lowering, so this saved declaration
	// cannot be preserved by the legacy string-carrier adaptation.
	_, err = buildSingleStmt(mock, t, "ALTER TABLE r34_bad ALGORITHM=COPY, MODIFY COLUMN b INT")
	require.ErrorContains(t, err, "changed column dependencies")
	// Slot zero is the two-argument comparison, not the ternary range
	// overload. Even a matching function ID and a legacy CAST0 cannot admit it.
	fn.Func.Obj = function.EncodeOverloadID(function.ENUM_GENERAL_CI_COMPARE, 0)
	_, err = buildSingleStmt(mock, t, "ALTER TABLE r34_bad ALGORITHM=COPY, MODIFY COLUMN b VARCHAR(20)")
	require.ErrorContains(t, err, "cannot preserve binding")
}

// A COPY retype can have a native sibling in a catalog that has already
// been upgraded. The exact old call and its changed CAST14 dependency
// must survive without imposing a VARCHAR signature on the sibling.
func TestR34MixedCollationRebind(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "CREATE TABLE r34_mixed (id INT PRIMARY KEY, a TEXT, b VARBINARY(12), c VARCHAR(12), "+
		"CONSTRAINT ck CHECK ((a BETWEEN b AND 'z' COLLATE utf8mb4_general_ci) AND "+
		"(a BETWEEN c AND 'y' COLLATE utf8mb4_general_ci)))")
	require.NoError(t, err)
	table := p.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, table)
	old, native := table.Checks[0].Check.GetF().Args[0], table.Checks[0].Check.GetF().Args[1]
	f := old.GetF()
	require.Equal(t, function.EncodeOverloadID(function.ENUM_GENERAL_CI_COMPARE, 5), f.Func.Obj)
	target := types.T_varchar.ToType()
	f.Args[0], err = appendCastBeforeExpr(t.Context(), f.Args[0], makePlan2Type(&target))
	require.NoError(t, err)
	carrier := f.Args[1]
	require.Equal(t, function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload), carrier.GetF().Func.Obj)
	carrier.Typ.Width = types.MaxVarcharLen
	carrier.GetF().Args[1].Typ.Width = types.MaxVarcharLen
	f.Func.Obj = function.EncodeOverloadID(function.ENUM_GENERAL_CI_COMPARE, 1)

	p, err = buildSingleStmt(mock, t, "ALTER TABLE r34_mixed ALGORITHM=COPY, MODIFY COLUMN b VARBINARY(20), MODIFY COLUMN c VARCHAR(20)")
	require.NoError(t, err)
	bound := p.GetDdl().GetAlterTable().CopyTableDef.Checks[0].Check.GetF().Args
	require.Equal(t, f.Func.Obj, bound[0].GetF().Func.Obj)
	require.Equal(t, f.Args[0], bound[0].GetF().Args[0])
	changedCarrier := bound[0].GetF().Args[1]
	require.EqualValues(t, types.MaxVarcharLen, changedCarrier.Typ.Width)
	require.EqualValues(t, types.MaxVarcharLen, changedCarrier.GetF().Args[1].Typ.Width)
	require.EqualValues(t, 20, changedCarrier.GetF().Args[0].Typ.Width)
	require.Equal(t, native.GetF().Func.Obj, bound[1].GetF().Func.Obj)
	require.EqualValues(t, types.T_text, bound[1].GetF().Args[0].Typ.Id)
	require.EqualValues(t, 20, bound[1].GetF().Args[1].Typ.Width)
}
