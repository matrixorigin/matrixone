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
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestUnicodeCIIndexEncoding(t *testing.T) {
	for _, tc := range []struct {
		collation string
		marked    bool
	}{
		{"utf8mb4_unicode_ci", true}, {"utf8mb4_bin", false}, {"utf8mb4_general_ci", false},
	} {
		stmt, err := mysql.ParseOne(t.Context(), "create table ci(s varchar(30) collate "+tc.collation+" unique)", 1)
		require.NoError(t, err)
		idx := &IndexDef{Unique: true, IndexTableName: "hidden", Parts: []string{"s"}}
		hidden := &ColDef{Typ: Type{Id: int32(types.T_varchar)}}
		create := &pb.CreateTable{TableDef: &TableDef{Indexes: []*IndexDef{idx}}, IndexTables: []*TableDef{{Name: "hidden", Cols: []*ColDef{hidden}}}}
		// No rewrite is inferred from a declaration on a released table.
		require.False(t, unicodeCIIndex(idx))
		require.NoError(t, markUnicodeCIIndexes(stmt.(*tree.CreateTable), create))
		require.Equal(t, tc.marked, unicodeCIIndex(idx))
		require.Equal(t, tc.marked, types.T(hidden.Typ.Id) == types.T_varbinary)
		keys, materialize, err := insertUniqueLockKeyPrefixLengths(idx, false)
		require.NoError(t, err)
		require.Equal(t, tc.marked, materialize)
		require.Equal(t, tc.marked, keys["s"] == unicodeCIWeightPart)
		stmt.Free()
	}
}

func TestUpdateMutationIndexKeyStorageEncoding(t *testing.T) {
	builder := NewQueryBuilder(pb.Query_INSERT, NewMockCompilerContext(true), false, true)
	typ := Type{Id: int32(types.T_varchar), Width: 30}
	table := &TableDef{Cols: []*ColDef{{Name: "s", Typ: typ}}, Name2ColIndex: map[string]int32{"s": 0}}
	replacement := &Expr{Typ: typ, Expr: &pb.Expr_Col{Col: &pb.ColRef{RelPos: 5, ColPos: 1}}}
	for _, test := range []struct {
		name     string
		params   string
		id       types.T
		function string
	}{
		{name: "marked Unicode weight", params: "{\"key_encoding\":\"" + unicodeCIIndexVersion + "\"}", id: types.T_varbinary, function: "_unicode_ci_key"},
		{name: "released raw text", id: types.T_varchar},
	} {
		t.Run(test.name, func(t *testing.T) {
			idx := &IndexDef{Unique: true, Parts: []string{"s"}, IndexAlgoParams: test.params}
			for _, source := range []struct {
				replacements map[int32]*Expr
				tag, pos     int32
			}{
				{nil, 3, 0},
				{map[int32]*Expr{0: replacement}, 5, 1},
			} {
				key, err := builder.buildUpdateMutationIndexKey(table, idx, 3, source.replacements)
				require.NoError(t, err)
				require.Equal(t, test.id, types.T(key.Typ.Id))
				if test.function != "" {
					fn := key.GetF()
					require.NotNil(t, fn)
					require.Equal(t, test.function, fn.Func.ObjName)
					require.Len(t, fn.Args, 1)
					key = fn.Args[0]
				}
				require.NotNil(t, key.GetCol())
				require.Equal(t, source.tag, key.GetCol().RelPos)
				require.Equal(t, source.pos, key.GetCol().ColPos)
			}
		})
	}
}

func TestBindRawTextKeys(t *testing.T) {
	raw := &IndexDef{Unique: true, Parts: []string{"tenant", "k"}}
	weighted := &IndexDef{Unique: true, Parts: []string{"k"}, IndexAlgoParams: `{"key_encoding":"` + unicodeCIIndexVersion + `"}`}
	for _, tc := range []struct {
		name  string
		table TableDef
		oid   types.T
		want  uint32
	}{
		{"primary", TableDef{Pkey: &PrimaryKeyDef{PkeyColName: "k"}}, types.T_char, types.EnumCollationLegacy},
		{"composite primary", TableDef{Pkey: &PrimaryKeyDef{Names: []string{"tenant", "k"}}}, types.T_varchar, types.EnumCollationLegacy},
		{"composite unique", TableDef{Indexes: []*IndexDef{raw}}, types.T_varchar, types.EnumCollationLegacy},
		{"ordinary index", TableDef{Indexes: []*IndexDef{{Parts: []string{"k"}}}}, types.T_varchar, types.EnumCollationGeneralCI},
		{"weight index", TableDef{Indexes: []*IndexDef{raw, weighted}}, types.T_varchar, types.EnumCollationGeneralCI},
		{"enum", TableDef{Indexes: []*IndexDef{raw}}, types.T_enum, types.EnumCollationGeneralCI},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := &ColDef{Name: "k", Typ: Type{Id: int32(tc.oid), Width: 32, EnumEncoding: types.EnumCollationGeneralCI}}
			other := &ColDef{Name: "payload", Typ: col.Typ}
			tc.table.Cols = []*ColDef{col, other}
			bound := bindRawTextKeys(&tc.table)
			require.Equal(t, tc.want, bound.Cols[0].Typ.EnumEncoding)
			require.Equal(t, types.EnumCollationGeneralCI, tc.table.Cols[0].Typ.EnumEncoding)
			require.Same(t, other, bound.Cols[1])
			if tc.want == types.EnumCollationGeneralCI {
				require.Same(t, &tc.table, bound)
			}
		})
	}
}
