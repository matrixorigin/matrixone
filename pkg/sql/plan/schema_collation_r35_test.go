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

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func r35SchemaExpr(table *TableDef, generated bool) *Expr {
	if generated {
		return FindColumn(table.Cols, "g").GeneratedCol.Expr
	}
	return table.Checks[0].Check
}

// Capture the materialized carrier, including the executable overload and
// the target marker. Ignore only the changed source column width.
func r35CarrierBindings(t *testing.T, root *Expr) []string {
	t.Helper()
	var carriers []string
	require.NoError(t, visitPlanExprTree(root, func(node *Expr) error {
		fn := node.GetF()
		fid, slot := function.DecodeOverloadID(fn.GetFunc().GetObj())
		switch fid {
		case function.ENUM_GENERAL_CI_COMPARE, function.ENUM_GENERAL_CI_KEY,
			function.COLLATION_UTF8_BIN_COMPARE, function.COLLATION_UTF8_BIN_KEY,
			function.UNICODE_CI_KEY, function.UNICODE_CI_LIKE, function.LIKE,
			function.REG_MATCH, function.REGEXP_LIKE, function.REGEXP_SUBSTR, function.REGEXP_REPLACE:
			carriers = append(carriers, fmt.Sprintf("call:%d/%d", fid, slot))
		}
		if fid != function.CAST || len(fn.Args) != 2 || fn.SyntaxExplicitCast || fn.Args[1].GetT() == nil {
			return nil
		}
		src := fn.Args[0]
		oid := types.T(src.Typ.Id)
		if oid == types.T_blob || oid == types.T_varbinary || oid == types.T_binary ||
			oid == types.T_text || src.GetLit().GetIsBin() ||
			isCharacterPlanOID(oid) && src.Typ.EnumEncoding == uint32(types.CharsetBinary) ||
			src.GetF().GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload) ||
			src.GetF().GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) {
			if node.Typ.Id == int32(types.T_varchar) || node.Typ.Id == int32(types.T_text) {
				carriers = append(carriers, fmt.Sprintf("%d:%d:%d:%d:%d:%d:%d:%d", slot, src.Typ.Id, node.Typ.Id, node.Typ.Width, node.Typ.EnumEncoding, fn.Args[1].Typ.Id, fn.Args[1].Typ.Width, fn.Args[1].Typ.EnumEncoding))
			}
		}
		return nil
	}))
	return carriers
}

func TestR35SavedBinaryCollationRebind(t *testing.T) {
	// The internal C20b fixture remaps its validation CAST IDs to the current slot.
	for _, producer := range []string{"b2465e7c2f06", "9c474e5268_nested"} {
		data, err := os.ReadFile("testdata/legacy_collation_catalog_" + producer + ".json")
		require.NoError(t, err)
		var fixtures map[string][]byte
		require.NoError(t, json.Unmarshal(data, &fixtures))
		if producer == "b2465e7c2f06" {
			require.Len(t, fixtures, 306)
		} else {
			require.Len(t, fixtures, 4)
		}
		keys := make([]string, 0, len(fixtures))
		for key := range fixtures {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			t.Run(producer+"/"+key, func(t *testing.T) {
				parts := strings.Split(key, "/")
				generated := parts[3] == "generated"
				var table TableDef
				require.NoError(t, table.Unmarshal(fixtures[key]))
				mock := NewMockOptimizer(false)
				registerCopyTestTable(mock, &table)
				saved := DeepCopyExpr(r35SchemaExpr(&table, generated))
				modify := "MODIFY COLUMN b VARCHAR(20)"
				if generated {
					modify = "CHANGE COLUMN b b VARCHAR(20)"
				}
				if parts[1] == "VARBINARY(12)" || parts[1] == "BINARY(12)" {
					typ := strings.Replace(parts[1], "12", "20", 1)
					if generated {
						modify += ", CHANGE COLUMN a a " + typ
					} else {
						modify += ", MODIFY COLUMN a " + typ
					}
				}
				alter, err := buildSingleStmt(mock, t, "ALTER TABLE r35 ALGORITHM=COPY, "+modify)
				require.NoError(t, err)
				copy := alter.GetDdl().GetAlterTable().CopyTableDef
				rebound := r35SchemaExpr(copy, generated)
				require.Equal(t, schemaExprColumnOccurrences(saved), schemaExprColumnOccurrences(rebound))
				// The pinned producer could persist planner-only Unicode
				// markers (224). Current plan publication normalizes these
				// to the released UTF-8 wire charset, including CAST targets.
				runtimeSaved := DeepCopyExpr(saved)
				sanitizePlanExprCollations(runtimeSaved)
				require.Equal(t, r35CarrierBindings(t, runtimeSaved), r35CarrierBindings(t, rebound))
				require.False(t, hasPlannerOnlyCollationExprNode(rebound))
				require.Equal(t, saved, r35SchemaExpr(&table, generated))
				require.EqualValues(t, 20, FindColumn(copy.Cols, "b").Typ.Width)
				if parts[1] == "VARBINARY(12)" || parts[1] == "BINARY(12)" {
					require.EqualValues(t, 20, FindColumn(copy.Cols, "a").Typ.Width)
				}
				r35CompareRuntime(t, &table, runtimeSaved, rebound)
			})
		}
	}
}

func r35CompareRuntime(t *testing.T, table *TableDef, old, rebound *Expr) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	values := []string{"z", "zz", "\xff"}
	if types.T(table.Cols[1].Typ.Id) == types.T_blob || types.T(table.Cols[1].Typ.Id) == types.T_text {
		values = append(values, strings.Repeat("z", types.MaxVarcharLen)+"y")
	}
	for _, value := range values {
		func() {
			rows := batch.NewWithSize(3)
			defer rows.Clean(proc.Mp())
			rows.SetRowCount(1)
			rows.Vecs[0] = vector.NewVec(makeTypeByPlan2Type(table.Cols[0].Typ))
			if rows.Vecs[0].GetType().Oid == types.T_varchar {
				require.NoError(t, vector.AppendBytes(rows.Vecs[0], []byte("122"), false, proc.Mp()))
			} else {
				require.NoError(t, vector.AppendFixed(rows.Vecs[0], int32(122), false, proc.Mp()))
			}
			rows.Vecs[1] = vector.NewVec(makeTypeByPlan2Type(table.Cols[1].Typ))
			rows.Vecs[2] = vector.NewVec(makeTypeByPlan2Type(table.Cols[2].Typ))
			require.NoError(t, vector.AppendBytes(rows.Vecs[1], []byte(value), false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(rows.Vecs[2], []byte("a"), false, proc.Mp()))
			evaluate := func(expr *Expr) string {
				ev, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer ev.Free()
				out, err := ev.Eval(proc, []*batch.Batch{rows}, nil)
				if err != nil {
					return "error:" + err.Error()
				}
				if out.IsNull(0) {
					return "null"
				}
				if out.GetType().Oid == types.T_bool {
					return fmt.Sprint(vector.GetFixedAtWithTypeCheck[bool](out, 0))
				}
				return out.GetStringAt(0)
			}
			require.Equal(t, evaluate(old), evaluate(rebound), "value length %d", len(value))
			find := func(root *Expr) *Expr {
				var carrier *Expr
				require.NoError(t, visitPlanExprTree(root, func(node *Expr) error {
					fn := node.GetF()
					fid, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
					if carrier == nil && fid == function.CAST && len(fn.Args) == 2 &&
						(node.Typ.Id == int32(types.T_varchar) || node.Typ.Id == int32(types.T_text)) {
						carrier = node
					}
					return nil
				}))
				return carrier
			}
			if c := find(old); c != nil {
				fresh := find(rebound)
				require.NotNil(t, fresh)
				require.Equal(t, evaluate(c), evaluate(fresh), "carrier length %d", len(value))
			}
		}()
	}
}

func TestR35FreshBinaryCollationRebind(t *testing.T) {
	for _, coll := range []string{"utf8mb4_general_ci", "utf8mb4_bin", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_cs"} {
		for _, typ := range []string{"VARBINARY", "BINARY"} {
			for _, kind := range []string{"check", "generated"} {
				t.Run(coll+"/"+typ+"/"+kind, func(t *testing.T) {
					generated := kind == "generated"
					origin := "a BETWEEN 'a' AND 'z' COLLATE " + coll
					decl := "CONSTRAINT ck CHECK (" + origin + ")"
					modify := "MODIFY COLUMN a " + typ + "(20)"
					if generated {
						decl = "g BOOL AS (" + origin + ") STORED"
						modify = "CHANGE COLUMN a a " + typ + "(20)"
					}
					mock := NewMockOptimizer(false)
					p, err := buildSingleStmt(mock, t, fmt.Sprintf("CREATE TABLE r35 (id INT PRIMARY KEY, a %s(12), %s)", typ, decl))
					require.NoError(t, err)
					table := p.GetDdl().GetCreateTable().TableDef
					registerCopyTestTable(mock, table)
					old := r35SchemaExpr(table, generated)
					validate := func(root *Expr, width int32) {
						t.Helper()
						found := false
						require.NoError(t, visitPlanExprTree(root, func(node *Expr) error {
							fn := node.GetF()
							if fn.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload) {
								require.False(t, found)
								found = true
								require.EqualValues(t, width, node.Typ.Width)
								require.EqualValues(t, width, fn.Args[1].Typ.Width)
								require.EqualValues(t, width, fn.Args[0].Typ.Width)
							}
							return nil
						}))
						require.True(t, found)
					}
					validate(old, 12)
					alter, err := buildSingleStmt(mock, t, "ALTER TABLE r35 ALGORITHM=COPY, "+modify)
					require.NoError(t, err)
					rebound := r35SchemaExpr(alter.GetDdl().GetAlterTable().CopyTableDef, generated)
					validate(rebound, 20)
					require.Equal(t, schemaExprColumnOccurrences(old), schemaExprColumnOccurrences(rebound))
				})
			}
		}
	}
}

func TestR35MixedBinaryCollationRebind(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "CREATE TABLE r35 (id INT PRIMARY KEY, a VARBINARY(12), CONSTRAINT ck CHECK ((a BETWEEN 'a' AND 'z' COLLATE utf8mb4_general_ci) AND (a BETWEEN 'b' AND 'y' COLLATE utf8mb4_general_ci)))")
	require.NoError(t, err)
	table := p.GetDdl().GetCreateTable().TableDef
	registerCopyTestTable(mock, table)
	args := table.Checks[0].Check.GetF().Args
	old := args[0].GetF().Args[0]
	fresh := args[1].GetF().Args[0]
	require.EqualValues(t, 12, fresh.Typ.Width)
	old.Typ.Width = types.MaxVarcharLen
	old.GetF().Args[1].Typ.Width = types.MaxVarcharLen
	p, err = buildSingleStmt(mock, t, "ALTER TABLE r35 ALGORITHM=COPY, MODIFY COLUMN a VARBINARY(20)")
	require.NoError(t, err)
	args = p.GetDdl().GetAlterTable().CopyTableDef.Checks[0].Check.GetF().Args
	for i, width := range []int32{types.MaxVarcharLen, 20} {
		carrier := args[i].GetF().Args[0]
		require.EqualValues(t, width, carrier.Typ.Width)
		require.EqualValues(t, width, carrier.GetF().Args[1].Typ.Width)
		require.EqualValues(t, 20, carrier.GetF().Args[0].Typ.Width)
	}
}

func TestR35RejectIncompatibleCarrier(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "CREATE TABLE r35 (id INT PRIMARY KEY, a VARBINARY(12), CONSTRAINT ck CHECK (a BETWEEN 'a' AND 'z' COLLATE utf8mb4_general_ci))")
	require.NoError(t, err)
	old := p.GetDdl().GetCreateTable().TableDef.Checks[0].Check.GetF().Args[0]
	require.Equal(t, function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload), old.GetF().Func.Obj)
	for _, tc := range []struct {
		name   string
		mutate func(*Expr)
	}{
		{"explicit", func(e *Expr) { e.GetF().SyntaxExplicitCast = true }},
		{"charset", func(e *Expr) {
			e.Typ.EnumEncoding = uint32(types.CharsetUTF8MB4Bin)
			e.GetF().Args[1].Typ.EnumEncoding = e.Typ.EnumEncoding
		}},
		{"overload", func(e *Expr) { e.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, 1) }},
		{"target_oid", func(e *Expr) { e.Typ.Id = int32(types.T_text); e.GetF().Args[1].Typ.Id = e.Typ.Id }},
		{"marker_charset", func(e *Expr) { e.GetF().Args[1].Typ.EnumEncoding = uint32(types.CharsetUTF8MB4Bin) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fresh := DeepCopyExpr(old)
			fresh.Typ.Width = 20
			fresh.GetF().Args[1].Typ.Width = 20
			fresh.GetF().Args[0].Typ.Width = 20
			tc.mutate(fresh)
			_, ok := preserveRetypedSchemaSubtree(old, fresh, []bool{false, true})
			require.False(t, ok)
		})
	}
	legacy := DeepCopyExpr(old)
	legacy.GetF().Func.Obj = function.EncodeOverloadID(function.CAST, 0)
	legacy.Typ.Width = types.MaxVarcharLen
	legacy.GetF().Args[1].Typ.Width = types.MaxVarcharLen
	for _, tc := range []struct {
		name   string
		mutate func(*Expr)
	}{
		{"different_source_oid", func(e *Expr) { e.GetF().Args[0].Typ.Id = int32(types.T_binary) }},
		{"explicit", func(e *Expr) { e.GetF().SyntaxExplicitCast = true }},
		{"different_charset", func(e *Expr) {
			e.Typ.EnumEncoding = uint32(types.CharsetUTF8MB4Bin)
			e.GetF().Args[1].Typ.EnumEncoding = e.Typ.EnumEncoding
		}},
	} {
		t.Run("legacy/"+tc.name, func(t *testing.T) {
			fresh := DeepCopyExpr(old)
			tc.mutate(fresh)
			require.Nil(t, restoreLegacyCollationCast(legacy, legacy.GetF(), fresh))
		})
	}
	legacy.GetF().SyntaxExplicitCast = true
	require.Nil(t, legacyCollationCast(legacy))
}
