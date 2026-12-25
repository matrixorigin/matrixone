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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestVarbinaryPrefixIndex_BackfillAndDuplicateCheckSQL(t *testing.T) {
	makeTable := func(colType types.T, withMap bool) *planpb.TableDef {
		td := &planpb.TableDef{
			Name: "t_bin",
			Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Cols: []*planpb.ColDef{
				{Name: "id", Typ: planpb.Type{Id: int32(types.T_int32)}},
				{Name: "k", Typ: planpb.Type{Id: int32(types.T_int32)}},
				{Name: "b", Typ: planpb.Type{Id: int32(colType)}},
			},
		}
		if withMap {
			td.Name2ColIndex = map[string]int32{"id": 0, "k": 1, "b": 2}
		}
		return td
	}

	t.Run("control_varchar_and_text_keep_substring", func(t *testing.T) {
		for _, typ := range []types.T{types.T_varchar, types.T_text} {
			td := makeTable(typ, true)
			idx := &planpb.IndexDef{
				IndexName:       "uq_b",
				IndexTableName:  "__mo_index_unique_ctrl",
				Parts:           []string{"b"},
				Unique:          true,
				IndexAlgoParams: `{"prefix_lengths":"b:4"}`,
			}
			insertSQL, err := genInsertIndexTableSql(td, idx, "db1", true)
			require.NoError(t, err)
			require.Equal(t,
				"insert into  `db1`.`__mo_index_unique_ctrl` select (substring(`b`, 1, 4)), `id` from `db1`.`t_bin` where (substring(`b`, 1, 4)) is not null;",
				insertSQL,
			)
			dupSQL, err := buildCreateUniqueIndexDuplicateCheckSQL("db1", td, idx)
			require.NoError(t, err)
			require.Equal(t,
				"SELECT substring(`b`, 1, 4) FROM `db1`.`t_bin` WHERE substring(`b`, 1, 4) IS NOT NULL GROUP BY substring(`b`, 1, 4) HAVING count(*) > 1 LIMIT 1",
				dupSQL,
			)
		}
	})

	t.Run("binary_varbinary_blob_use_index_binary_prefix", func(t *testing.T) {
		cases := []struct {
			name    string
			typ     types.T
			withMap bool
		}{
			{"varbinary_mapped", types.T_varbinary, true},
			{"binary_mapped", types.T_binary, true},
			{"blob_fallback_scan", types.T_blob, false},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				td := makeTable(tc.typ, tc.withMap)

				singleIdx := &planpb.IndexDef{
					IndexName:       "uq_b",
					IndexTableName:  "__mo_index_unique_b",
					Parts:           []string{"b"},
					Unique:          true,
					IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"b:4"}`,
				}
				insertSQL, err := genInsertIndexTableSql(td, singleIdx, "db1", true)
				require.NoError(t, err)
				require.Equal(t,
					"insert into  `db1`.`__mo_index_unique_b` select (_index_binary_prefix(`b`, 4)), `id` from `db1`.`t_bin` where (_index_binary_prefix(`b`, 4)) is not null;",
					insertSQL,
				)
				dupSQL, err := buildCreateUniqueIndexDuplicateCheckSQL("db1", td, singleIdx)
				require.NoError(t, err)
				require.Equal(t,
					"SELECT _index_binary_prefix(`b`, 4) FROM `db1`.`t_bin` WHERE _index_binary_prefix(`b`, 4) IS NOT NULL GROUP BY _index_binary_prefix(`b`, 4) HAVING count(*) > 1 LIMIT 1",
					dupSQL,
				)

				compIdx := &planpb.IndexDef{
					IndexName:       "uq_kb",
					IndexTableName:  "__mo_index_unique_kb",
					Parts:           []string{"k", "b"},
					Unique:          true,
					IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"b:4"}`,
				}
				compInsertSQL, err := genInsertIndexTableSql(td, compIdx, "db1", true)
				require.NoError(t, err)
				require.Contains(t, compInsertSQL, "serial(`k`,_index_binary_prefix(`b`, 4))")

				secIdx := &planpb.IndexDef{
					IndexName:       "idx_b",
					IndexTableName:  "__mo_index_secondary_b",
					Parts:           []string{"b", catalog.CreateAlias("id")},
					Unique:          false,
					IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"b:4"}`,
				}
				secInsertSQL, err := genInsertIndexTableSql(td, secIdx, "db1", false)
				require.NoError(t, err)
				require.Contains(t, secInsertSQL, "serial_full(_index_binary_prefix(`b`, 4),`id`)")
			})
		}
	})

	t.Run("legacy_unmarked_binary_prefix_keeps_substring", func(t *testing.T) {
		for _, typ := range []types.T{types.T_varbinary, types.T_binary, types.T_blob} {
			td := makeTable(typ, true)
			legacyIdx := &planpb.IndexDef{
				IndexName:       "uq_kb",
				IndexTableName:  "__mo_index_unique_legacy",
				Parts:           []string{"k", "b"},
				Unique:          true,
				IndexAlgoParams: `{"prefix_lengths":"b:4"}`,
			}
			insertSQL, err := genInsertIndexTableSql(td, legacyIdx, "db1", true)
			require.NoError(t, err)
			require.Contains(t, insertSQL, "substring(`b`, 1, 4)")
			require.NotContains(t, insertSQL, "_index_binary_prefix")

			dupSQL, err := buildCreateUniqueIndexDuplicateCheckSQL("db1", td, legacyIdx)
			require.NoError(t, err)
			require.Contains(t, dupSQL, "substring(`b`, 1, 4)")
			require.NotContains(t, dupSQL, "_index_binary_prefix")
		}
	})

	t.Run("unsupported_binary_prefix_encoding_fails_closed", func(t *testing.T) {
		td := makeTable(types.T_varbinary, true)
		badIdx := &planpb.IndexDef{
			IndexName:       "uq_b",
			IndexTableName:  "__mo_index_unique_bad",
			Parts:           []string{"b"},
			Unique:          true,
			IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v99","prefix_lengths":"b:4"}`,
		}
		_, err := genInsertIndexTableSql(td, badIdx, "db1", true)
		require.Error(t, err)
		_, err = buildCreateUniqueIndexDuplicateCheckSQL("db1", td, badIdx)
		require.Error(t, err)
	})

	t.Run("missing_column_and_empty_cols_fallback_to_substring", func(t *testing.T) {
		idx := &planpb.IndexDef{
			IndexName:       "uq_missing",
			IndexTableName:  "__mo_index_unique_missing",
			Parts:           []string{"missing"},
			Unique:          true,
			IndexAlgoParams: `{"binary_prefix_encoding":"bytes_v1","prefix_lengths":"missing:4"}`,
		}
		tdEmpty := &planpb.TableDef{Name: "t_bin", Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}}
		sqlStr, err := genInsertIndexTableSql(tdEmpty, idx, "db1", true)
		require.NoError(t, err)
		require.Contains(t, sqlStr, "substring(`missing`, 1, 4)")

		tdOther := &planpb.TableDef{
			Name: "t_bin",
			Cols: []*planpb.ColDef{{Name: "other", Typ: planpb.Type{Id: int32(types.T_varbinary)}}},
		}
		dupMissing, err := buildCreateUniqueIndexDuplicateCheckSQL("db1", tdOther, idx)
		require.NoError(t, err)
		require.Contains(t, dupMissing, "substring(`missing`, 1, 4)")
	})
}
