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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestR37SavedCharacterCollation(t *testing.T) {
	data, err := os.ReadFile("testdata/legacy_collation_catalog_b2465e7c2f06_like.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	keys := make([]string, 0, len(fixtures))
	for key := range fixtures {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	require.Len(t, keys, 63)
	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			var table TableDef
			require.NoError(t, table.Unmarshal(fixtures[key]))
			generated := strings.HasSuffix(key, "/generated")
			saved := DeepCopyExpr(r35SchemaExpr(&table, generated))
			mock := NewMockOptimizer(false)
			registerCopyTestTable(mock, &table)
			column, typ := "a", "VARCHAR(20)"
			caseName := strings.TrimPrefix(key, "direct_column_collate/")
			if strings.HasPrefix(caseName, "lower_varchar/") {
				column = "b"
			}
			if strings.HasPrefix(caseName, "char_subject/") {
				typ = "CHAR(20)"
			}
			modify := "MODIFY COLUMN " + column + " " + typ
			if generated {
				modify = "CHANGE COLUMN " + column + " " + column + " " + typ
			}
			alter, err := buildSingleStmt(mock, t, "ALTER TABLE r37 ALGORITHM=COPY, "+modify)
			if strings.HasPrefix(key, "direct_column_collate/") {
				// The old schema binder ignored COLLATE on a bare column.
				// It stored ordinary LIKE; a rebind to Unicode cannot prove
				// the same evaluator. Preserve that rejection.
				require.Equal(t, "like", saved.GetF().GetFunc().GetObjName())
				require.ErrorContains(t, err, "cannot preserve binding")
				return
			}
			require.NoError(t, err)
			copy := alter.GetDdl().GetAlterTable().CopyTableDef
			rebound := r35SchemaExpr(copy, generated)
			require.Equal(t, schemaExprColumnOccurrences(saved), schemaExprColumnOccurrences(rebound))
			runtimeSaved := DeepCopyExpr(saved)
			sanitizePlanExprCollations(runtimeSaved)
			require.Equal(t, r35CarrierBindings(t, runtimeSaved), r35CarrierBindings(t, rebound))
			subject := r37UnicodeLikeSubject(t, runtimeSaved)
			if !strings.HasPrefix(key, "sweep/") {
				require.NotEmpty(t, subject)
			}
			require.Equal(t, subject, r37UnicodeLikeSubject(t, rebound))
			require.False(t, hasPlannerOnlyCollationExprNode(rebound))
			require.Equal(t, saved, r35SchemaExpr(&table, generated))
			require.EqualValues(t, 20, FindColumn(copy.Cols, column).Typ.Width)
			r35CompareRuntime(t, &table, runtimeSaved, rebound)
			if len(subject) != 0 {
				// A subsequent COPY consumes the sanitized catalog carrier.
				// Verify it survives another widening after marker 224 becomes 3.
				nextMock := NewMockOptimizer(false)
				// COPY publishes its replacement under the original name.
				copy.Name = table.Name
				registerCopyTestTable(nextMock, copy)
				next, err := buildSingleStmt(nextMock, t, "ALTER TABLE r37 ALGORITHM=COPY, "+strings.Replace(modify, "(20)", "(24)", 1))
				require.NoError(t, err)
				nextTable := next.GetDdl().GetAlterTable().CopyTableDef
				nextExpr := r35SchemaExpr(nextTable, generated)
				require.Equal(t, subject, r37UnicodeLikeSubject(t, nextExpr))
				require.Equal(t, r35CarrierBindings(t, rebound), r35CarrierBindings(t, nextExpr))
				require.EqualValues(t, 24, FindColumn(nextTable.Cols, column).Typ.Width)
			}
		})
	}
}

// Include ordinary character subject carriers, which are not binary bridges.
func r37UnicodeLikeSubject(t *testing.T, root *Expr) []int64 {
	t.Helper()
	var binding []int64
	require.NoError(t, visitPlanExprTree(root, func(e *Expr) error {
		fn := e.GetF()
		fid, slot := function.DecodeOverloadID(fn.GetFunc().GetObj())
		if fid == function.UNICODE_CI_LIKE {
			arg := fn.Args[0]
			cast := arg.GetF()
			binding = append(binding, int64(slot), int64(arg.Typ.Id), int64(arg.Typ.Width), int64(arg.Typ.EnumEncoding), cast.GetFunc().GetObj())
			if cast.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) && len(cast.Args) == 2 {
				binding = append(binding, int64(cast.Args[0].Typ.Id), int64(cast.Args[0].Typ.EnumEncoding), int64(cast.Args[1].Typ.Id), int64(cast.Args[1].Typ.Width), int64(cast.Args[1].Typ.EnumEncoding))
			}
		}
		return nil
	}))
	return binding
}

func TestR37RejectUnprovenUnicodeLikeSubject(t *testing.T) {
	data, err := os.ReadFile("testdata/legacy_collation_catalog_b2465e7c2f06_like.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	var table TableDef
	require.NoError(t, table.Unmarshal(fixtures["lower_varchar/check"]))
	var old *Expr
	require.NoError(t, visitPlanExprTree(r35SchemaExpr(&table, false), func(e *Expr) error {
		if fid, _ := function.DecodeOverloadID(e.GetF().GetFunc().GetObj()); fid == function.UNICODE_CI_LIKE {
			old = e
		}
		return nil
	}))
	require.NotNil(t, old)
	for _, tc := range []struct {
		name   string
		mutate func(saved, fresh *Expr)
	}{
		{"explicit_saved", func(saved, fresh *Expr) { saved.GetF().Args[0].GetF().SyntaxExplicitCast = true }},
		{"source_oid", func(saved, fresh *Expr) { fresh.GetF().Args[0].Typ.Id = int32(types.T_text) }},
		{"column_oid", func(saved, fresh *Expr) { fresh.GetF().Args[0].GetF().Args[0].Typ.Id = int32(types.T_char) }},
		{"source_charset", func(saved, fresh *Expr) {
			saved.GetF().Args[0].GetF().Args[0].Typ.EnumEncoding = uint32(types.CharsetBinary)
		}},
		{"rebound_charset", func(saved, fresh *Expr) { fresh.GetF().Args[0].Typ.EnumEncoding = uint32(types.CharsetUTF8MB4Bin) }},
		{"target_charset", func(saved, fresh *Expr) {
			saved.GetF().Args[0].GetF().Args[1].Typ.EnumEncoding = uint32(types.CharsetUTF8MB4Bin)
		}},
		{"target_width", func(saved, fresh *Expr) { saved.GetF().Args[0].GetF().Args[1].Typ.Width = 20 }},
		{"explicit_rebound", func(saved, fresh *Expr) {
			fresh.GetF().Args[0] = DeepCopyExpr(saved.GetF().Args[0])
			fresh.GetF().Args[0].GetF().SyntaxExplicitCast = true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved, fresh := DeepCopyExpr(old), DeepCopyExpr(old)
			fresh.GetF().Args[0] = DeepCopyExpr(saved.GetF().Args[0].GetF().Args[0])
			fresh.GetF().Args[0].Typ.EnumEncoding = uint32(types.CharsetUTF8)
			tc.mutate(saved, fresh)
			before := DeepCopyExpr(fresh)
			restoreLegacyCollationCall(t.Context(), saved.GetF(), fresh.GetF())
			require.Equal(t, before, fresh)
		})
	}
}
