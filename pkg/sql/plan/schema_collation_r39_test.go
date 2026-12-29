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
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func r39Fixtures(t *testing.T) map[string][]byte {
	t.Helper()
	data, err := os.ReadFile("testdata/legacy_collation_catalog_b2465e7c2f06_cast.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	return fixtures
}

func TestR39SavedValueCast(t *testing.T) {
	fixtures := r39Fixtures(t)
	keys := make([]string, 0, len(fixtures))
	for key := range fixtures {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	require.Len(t, keys, 234)
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			var table TableDef
			require.NoError(t, table.Unmarshal(fixtures[key]))
			generated := strings.HasSuffix(key, "/generated")
			saved := DeepCopyExpr(r35SchemaExpr(&table, generated))
			runtimeSaved := DeepCopyExpr(saved)
			sanitizePlanExprCollations(runtimeSaved)
			tableName := table.Name
			current := &table
			for _, width := range []string{"20", "24"} {
				mock := NewMockOptimizer(false)
				registerCopyTestTable(mock, current)
				modify := "MODIFY COLUMN a VARCHAR(" + width + ")"
				if generated {
					modify = "CHANGE COLUMN a a VARCHAR(" + width + ")"
				}
				alter, err := buildSingleStmt(mock, t, "ALTER TABLE "+tableName+" ALGORITHM=COPY, "+modify)
				if r39LegacyUncollatedBinaryRegexp(key) {
					// The producer did not apply the requested collation to
					// this binary REGEXP argument. Current binding validates it
					// in a different domain. Keep the refusal even though the
					// inner SQL cast itself corresponds.
					r39CheckUncollatedBinaryRegexp(t, &table, generated, saved)
					require.ErrorContains(t, err, "cannot preserve binding")
					require.Equal(t, saved, r35SchemaExpr(&table, generated))
					return
				}
				require.NoError(t, err, "COPY width %s", width)
				wantWidth, err := strconv.Atoi(width)
				require.NoError(t, err)
				copy := alter.GetDdl().GetAlterTable().CopyTableDef
				require.EqualValues(t, wantWidth, FindColumn(copy.Cols, "a").Typ.Width)
				rebound := r35SchemaExpr(copy, generated)
				require.Equal(t, schemaExprColumnOccurrences(saved), schemaExprColumnOccurrences(rebound))
				require.Equal(t, r35CarrierBindings(t, runtimeSaved), r35CarrierBindings(t, rebound))
				require.Equal(t, r37UnicodeLikeSubject(t, runtimeSaved), r37UnicodeLikeSubject(t, rebound))
				require.False(t, hasPlannerOnlyCollationExprNode(rebound))
				require.Equal(t, saved, r35SchemaExpr(&table, generated))
				r35CompareRuntime(t, &table, runtimeSaved, rebound)
				copy.Name = tableName
				current = copy
			}
			require.EqualValues(t, 24, FindColumn(current.Cols, "a").Typ.Width)
		})
	}
}

func r39LegacyUncollatedBinaryRegexp(key string) bool {
	parts := strings.Split(key, "/")
	if len(parts) != 4 || parts[0] != "binary" {
		return false
	}
	switch parts[2] {
	case "regexp_pattern", "regexp_substr", "regexp_replace":
		return true
	default:
		return false
	}
}

func r39CheckUncollatedBinaryRegexp(t *testing.T, table *TableDef, generated bool, saved *Expr) {
	t.Helper()
	var carrier *Expr
	require.NoError(t, visitPlanExprTree(saved, func(e *Expr) error {
		fn := e.GetF()
		if fn.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) &&
			len(fn.Args) == 2 && fn.Args[0].Typ.Id == int32(types.T_binary) &&
			e.Typ.Id == int32(types.T_varchar) {
			require.Nil(t, carrier)
			carrier = e
		}
		return nil
	}))
	require.NotNil(t, carrier)
	require.Zero(t, carrier.Typ.EnumEncoding)
	require.Zero(t, carrier.GetF().Args[1].Typ.EnumEncoding)
	retyped := DeepCopyTableDef(table, true)
	FindColumn(retyped.Cols, "a").Typ.Width = 20
	var origin string
	if generated {
		origin = FindColumn(table.Cols, "g").GeneratedCol.OriginString
	} else {
		origin = table.Checks[0].OriginSql
	}
	fresh, err := bindCheckExpr(t.Context(), retyped, origin, -1)
	require.NoError(t, err)
	validation := r36ValidationCast(t, fresh)
	require.NotZero(t, validation.Typ.EnumEncoding)
	require.Equal(t, validation.Typ.EnumEncoding, validation.GetF().Args[1].Typ.EnumEncoding)
	require.EqualValues(t, types.T_binary, validation.GetF().Args[0].Typ.Id)
}

func TestR39RejectUnprovenValueCast(t *testing.T) {
	fixtures := r39Fixtures(t)
	for _, key := range []string{"text/like_subject/check", "nested/like_subject/check"} {
		t.Run(key, func(t *testing.T) {
			var table TableDef
			require.NoError(t, table.Unmarshal(fixtures[key]))
			old := r35SchemaExpr(&table, false)
			fid, _ := function.DecodeOverloadID(old.GetF().GetFunc().GetObj())
			require.EqualValues(t, function.UNICODE_CI_LIKE, fid)
			for _, tc := range []struct {
				name   string
				mutate func(*Expr)
			}{
				{"explicit_outer", func(e *Expr) {
					inner := e.GetF().Args[0]
					outer := DeepCopyExpr(old.GetF().Args[0])
					outer.GetF().Args[0] = inner
					outer.GetF().SyntaxExplicitCast = true
					e.GetF().Args[0] = outer
				}},
				{"inner_target_oid", func(e *Expr) {
					inner := e.GetF().Args[0]
					inner.Typ.Id = int32(types.T_char)
					inner.GetF().Args[1].Typ.Id = int32(types.T_char)
				}},
				{"inner_target_width", func(e *Expr) {
					e.GetF().Args[0].GetF().Args[1].Typ.Width++
				}},
				{"nested_source_oid", func(e *Expr) {
					inner := e.GetF().Args[0].GetF().Args[0]
					inner.Typ.Id = int32(types.T_int32)
				}},
				{"inner_target_scale", func(e *Expr) {
					e.GetF().Args[0].GetF().Args[1].Typ.Scale++
				}},
				{"inner_target_charset", func(e *Expr) {
					e.GetF().Args[0].GetF().Args[1].Typ.EnumEncoding = uint32(types.CharsetBinary)
				}},
				{"inner_overload", func(e *Expr) {
					e.GetF().Args[0].GetF().Func.Obj = function.EncodeOverloadID(function.CAST_STRICT, 0)
				}},
				{"inner_explicit", func(e *Expr) {
					e.GetF().Args[0].GetF().SyntaxExplicitCast = true
				}},
				{"column_oid", func(e *Expr) {
					require.NoError(t, visitPlanExprTree(e, func(n *Expr) error {
						if n.GetCol() != nil {
							n.Typ.Id = int32(types.T_int32)
						}
						return nil
					}))
				}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					fresh := DeepCopyExpr(old)
					fresh.GetF().Args[0] = fresh.GetF().Args[0].GetF().Args[0]
					sanitizePlanExprCollations(fresh)
					fresh.GetF().Args[0].Typ.EnumEncoding = uint32(types.CharsetUTF8)
					tc.mutate(fresh)
					before := DeepCopyExpr(fresh)
					restoreLegacyCollationCall(t.Context(), old.GetF(), fresh.GetF())
					require.Equal(t, before, fresh)
					// The generic TEXT carrier must enforce the same proof.
					outer := old.GetF().Args[0]
					input := DeepCopyExpr(before.GetF().Args[0])
					input.Typ.EnumEncoding = outer.GetF().Args[0].Typ.EnumEncoding
					require.Nil(t, restoreLegacyCollationCast(outer, outer.GetF(), input))
				})
			}
		})
	}
}

// CAST_STRICT is also a value-producing cast. Exercise both restorers with
// equivalent persisted/rebound strict and ordinary cast spines.
func TestR39ValueCastRestorers(t *testing.T) {
	var table TableDef
	require.NoError(t, table.Unmarshal(r39Fixtures(t)["nested/like_subject/check"]))
	for _, tc := range []struct {
		name string
		fid  int32
	}{{"cast", function.CAST}, {"cast_strict", function.CAST_STRICT}} {
		t.Run(tc.name, func(t *testing.T) {
			saved := DeepCopyExpr(r35SchemaExpr(&table, false).GetF().Args[0])
			source := saved.GetF().Args[0]
			source.GetF().Func.Obj = function.EncodeOverloadID(tc.fid, 0)
			if tc.fid == function.CAST_STRICT {
				source.GetF().Func.ObjName = "cast_strict"
				source.GetF().SyntaxExplicitCast = true
			}
			fresh := DeepCopyExpr(source)
			fresh.GetF().Args[0].GetF().Args[0].Typ.Width = 20
			fresh.Typ.EnumEncoding = uint32(types.CharsetUTF8)
			expected := DeepCopyExpr(fresh)
			expected.Typ.EnumEncoding = source.Typ.EnumEncoding
			restored := restoreLegacyUnicodeLikeSubject(saved, saved.GetF(), fresh)
			require.NotNil(t, restored)
			require.Equal(t, expected, restored.GetF().Args[0])
			restored = restoreLegacyCollationCast(saved, saved.GetF(), expected)
			require.NotNil(t, restored)
			require.Equal(t, expected, restored.GetF().Args[0])
		})
	}
}
