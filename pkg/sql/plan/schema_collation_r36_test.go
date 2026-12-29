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
	"sort"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestR36SavedCharacterBridge(t *testing.T) {
	data, err := os.ReadFile("testdata/legacy_collation_catalog_b2465e7c2f06_character.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	keys := make([]string, 0, len(fixtures))
	for key := range fixtures {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	require.Len(t, keys, 297)
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			var table TableDef
			require.NoError(t, table.Unmarshal(fixtures[key]))
			generated := strings.HasSuffix(key, "/generated")
			saved := DeepCopyExpr(r35SchemaExpr(&table, generated))
			mock := NewMockOptimizer(false)
			registerCopyTestTable(mock, &table)
			aType := "VARBINARY(20)"
			if types.T(FindColumn(table.Cols, "a").Typ.Id) == types.T_varchar {
				aType = "VARCHAR(20)"
			}
			modify := "MODIFY COLUMN a " + aType
			if generated {
				modify = "CHANGE COLUMN a a " + aType
			}
			if types.T(FindColumn(table.Cols, "id").Typ.Id) == types.T_varchar {
				if generated {
					modify += ", CHANGE COLUMN id id VARCHAR(20)"
				} else {
					modify += ", MODIFY COLUMN id VARCHAR(20)"
				}
			}
			if types.T(FindColumn(table.Cols, "b").Typ.Id) == types.T_varchar {
				if generated {
					modify += ", CHANGE COLUMN b b VARCHAR(20)"
				} else {
					modify += ", MODIFY COLUMN b VARCHAR(20)"
				}
			}
			alter, err := buildSingleStmt(mock, t, "ALTER TABLE r36 ALGORITHM=COPY, "+modify)
			require.NoError(t, err)
			copy := alter.GetDdl().GetAlterTable().CopyTableDef
			rebound := r35SchemaExpr(copy, generated)
			require.Equal(t, schemaExprColumnOccurrences(saved), schemaExprColumnOccurrences(rebound))
			runtimeSaved := DeepCopyExpr(saved)
			sanitizePlanExprCollations(runtimeSaved)
			require.Equal(t, r35CarrierBindings(t, runtimeSaved), r35CarrierBindings(t, rebound))
			require.False(t, hasPlannerOnlyCollationExprNode(rebound))
			require.Equal(t, saved, r35SchemaExpr(&table, generated))
			require.EqualValues(t, 20, FindColumn(copy.Cols, "a").Typ.Width)
			r35CompareRuntime(t, &table, runtimeSaved, rebound)
		})
	}
}

func r36ValidationCast(t *testing.T, root *Expr) *Expr {
	t.Helper()
	var carrier *Expr
	require.NoError(t, visitPlanExprTree(root, func(node *Expr) error {
		if node.GetF().GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload) {
			require.Nil(t, carrier)
			carrier = node
		}
		return nil
	}))
	require.NotNil(t, carrier)
	return carrier
}

func TestR36FreshCharacterBridge(t *testing.T) {
	for _, coll := range []string{"utf8mb4_general_ci", "utf8mb4_bin", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_cs"} {
		for _, typ := range []string{"VARBINARY", "BINARY"} {
			for _, input := range []string{"IF(id>0,a,1)", "COALESCE(a,1)", "CASE WHEN id>0 THEN a ELSE 1 END"} {
				for _, kind := range []string{"check", "generated"} {
					t.Run(coll+"/"+typ+"/"+input+"/"+kind, func(t *testing.T) {
						generated := kind == "generated"
						origin := input + " BETWEEN 'a' AND 'z' COLLATE " + coll
						decl := "CONSTRAINT ck CHECK (" + origin + ")"
						modify := "MODIFY COLUMN a " + typ + "(20)"
						if generated {
							decl = "g BOOL AS (" + origin + ") STORED"
							modify = "CHANGE COLUMN a a " + typ + "(20)"
						}
						mock := NewMockOptimizer(false)
						p, err := buildSingleStmt(mock, t, fmt.Sprintf("CREATE TABLE r36 (id INT PRIMARY KEY,a %s(12), %s)", typ, decl))
						require.NoError(t, err)
						table := p.GetDdl().GetCreateTable().TableDef
						registerCopyTestTable(mock, table)
						old := r35SchemaExpr(table, generated)
						validate := func(root *Expr, width int32) {
							t.Helper()
							carrier := r36ValidationCast(t, root)
							require.EqualValues(t, width, carrier.Typ.Width)
							require.EqualValues(t, width, carrier.GetF().Args[1].Typ.Width)
							bridge := carrier.GetF().Args[0]
							require.EqualValues(t, types.T_blob, bridge.Typ.Id)
							require.Equal(t, function.EncodeOverloadID(function.CAST, 0), bridge.GetF().GetFunc().GetObj())
							require.False(t, bridge.GetF().SyntaxExplicitCast)
							require.EqualValues(t, width, bridge.GetF().Args[0].Typ.Width)
						}
						validate(old, 12)
						alter, err := buildSingleStmt(mock, t, "ALTER TABLE r36 ALGORITHM=COPY, "+modify)
						require.NoError(t, err)
						rebound := r35SchemaExpr(alter.GetDdl().GetAlterTable().CopyTableDef, generated)
						validate(rebound, 20)
						require.Equal(t, schemaExprColumnOccurrences(old), schemaExprColumnOccurrences(rebound))
					})
				}
			}
		}
	}
}

func TestR36RejectIncompatibleBridge(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "CREATE TABLE r36 (id INT PRIMARY KEY,a VARBINARY(12), CONSTRAINT ck CHECK (IF(id>0,a,1) BETWEEN 'a' AND 'z' COLLATE utf8mb4_general_ci))")
	require.NoError(t, err)
	old := r36ValidationCast(t, r35SchemaExpr(p.GetDdl().GetCreateTable().TableDef, false))
	for _, tc := range []struct {
		name   string
		mutate func(*Expr)
	}{
		{"explicit", func(e *Expr) { e.GetF().SyntaxExplicitCast = true }},
		{"explicit_bridge", func(e *Expr) { e.GetF().Args[0].GetF().SyntaxExplicitCast = true }},
		{"overload", func(e *Expr) { e.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, 1) }},
		{"bridge_overload", func(e *Expr) { e.GetF().Args[0].GetF().Func.Obj = function.EncodeOverloadID(function.CAST, 1) }},
		{"charset", func(e *Expr) {
			e.Typ.EnumEncoding = uint32(types.CharsetUTF8MB4Bin)
			e.GetF().Args[1].Typ.EnumEncoding = e.Typ.EnumEncoding
		}},
		{"marker_charset", func(e *Expr) { e.GetF().Args[1].Typ.EnumEncoding = uint32(types.CharsetUTF8MB4Bin) }},
		{"target_oid", func(e *Expr) { e.Typ.Id = int32(types.T_text); e.GetF().Args[1].Typ.Id = e.Typ.Id }},
		{"width", func(e *Expr) { e.GetF().Args[1].Typ.Width = 19 }},
		{"source_width", func(e *Expr) { e.GetF().Args[0].GetF().Args[0].Typ.Width = 19 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fresh := DeepCopyExpr(old)
			fresh.Typ.Width = 20
			fresh.GetF().Args[1].Typ.Width = 20
			fresh.GetF().Args[0].GetF().Args[0].Typ.Width = 20
			tc.mutate(fresh)
			_, ok := preserveRetypedSchemaSubtree(old, fresh, []bool{false, true})
			require.False(t, ok)
		})
	}
}

// The byte-provenance walk may encounter a character expression whose stored
// collation identity is legacy. validateBinaryTextExpr still materializes its
// value in BLOB before selecting the character target width.
func TestR36LegacyDomainBridgeWidth(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "CREATE TABLE r36 (id INT PRIMARY KEY, a VARCHAR(12), b LONGTEXT, CONSTRAINT ck CHECK (CONCAT(a,0x62) = 'z'))")
	require.NoError(t, err)
	var input *Expr
	require.NoError(t, visitPlanExprTree(p.GetDdl().GetCreateTable().TableDef.Checks[0].Check, func(e *Expr) error {
		if e.GetF().GetFunc().GetObjName() == "concat" {
			input = e
		}
		return nil
	}))
	require.NotNil(t, input)
	require.EqualValues(t, types.EnumCollationLegacy, input.Typ.EnumEncoding)
	input.Typ.Width = 12
	old, err := validateBinaryTextExpr(t.Context(), input, stringCollation{identity: uint32(types.CharsetUTF8), rank: 2})
	require.NoError(t, err)
	freshInput := DeepCopyExpr(input)
	freshInput.Typ.Width = 20
	fresh, err := validateBinaryTextExpr(t.Context(), freshInput, stringCollation{identity: uint32(types.CharsetUTF8), rank: 2})
	require.NoError(t, err)
	require.EqualValues(t, types.T_blob, old.GetF().Args[0].Typ.Id)
	require.EqualValues(t, types.T_blob, fresh.GetF().Args[0].Typ.Id)
	_, ok := preserveRetypedSchemaSubtree(old, fresh, []bool{false, true, false})
	require.True(t, ok)
}

// A composed legacy-domain value can have binary descendants without itself
// being the direct binary input of the validation cast.
func TestR36LegacyCompositionProvenance(t *testing.T) {
	for _, input := range []string{"CONCAT(a,0x62)", "COALESCE(b,CONCAT(a,0x62))"} {
		for _, coll := range []string{"utf8mb4_general_ci", "utf8mb4_bin", "utf8mb4_unicode_ci"} {
			for _, op := range []string{"between", "like", "regexp_like"} {
				t.Run(input+"/"+coll+"/"+op, func(t *testing.T) {
					var predicate string
					switch op {
					case "between":
						predicate = input + " BETWEEN 'a' AND 'z' COLLATE " + coll
					case "like":
						predicate = input + " LIKE 'z%' COLLATE " + coll
					case "regexp_like":
						predicate = "REGEXP_LIKE(" + input + ",'z' COLLATE " + coll + ")"
					}
					mock := NewMockOptimizer(false)
					p, err := buildSingleStmt(mock, t, "CREATE TABLE r36 (id INT PRIMARY KEY,a VARCHAR(12),b LONGTEXT,CONSTRAINT ck CHECK ("+predicate+"))")
					require.NoError(t, err)
					root := p.GetDdl().GetCreateTable().TableDef.Checks[0].Check
					require.NoError(t, visitPlanExprTree(root, func(e *Expr) error {
						fn := e.GetF()
						if fn.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload) {
							arg := fn.Args[0]
							t.Logf("validation input OID=%d, producer=%s, IsBin=%t", arg.Typ.Id, arg.GetF().GetFunc().GetObjName(), arg.GetLit().GetIsBin())
							require.True(t, arg.GetLit().GetIsBin() || types.T(arg.Typ.Id) == types.T_binary || types.T(arg.Typ.Id) == types.T_varbinary || types.T(arg.Typ.Id) == types.T_blob)
							if arg.GetF().GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) && types.T(arg.Typ.Id) == types.T_blob {
								t.Logf("bridge input OID=%d, producer=%s, charset=%d", arg.GetF().Args[0].Typ.Id, arg.GetF().Args[0].GetF().GetFunc().GetObjName(), arg.GetF().Args[0].Typ.EnumEncoding)
							}
						}
						return nil
					}))
				})
			}
		}
	}
}
