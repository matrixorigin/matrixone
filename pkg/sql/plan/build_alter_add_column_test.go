// Copyright 2024 Matrix Origin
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

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestDropColumnWithIndex(t *testing.T) {
	var def TableDef
	def.Indexes = []*IndexDef{
		{IndexName: "idx",
			IndexAlgo:  "fulltext",
			TableExist: true,
			Unique:     false,
			Parts:      []string{"body", "title"},
		},
	}

	err := handleDropColumnWithIndex(context.TODO(), "body", &def)
	require.Nil(t, err)
	require.Equal(t, 1, len(def.Indexes[0].Parts))
	require.Equal(t, "title", def.Indexes[0].Parts[0])
}

func TestDropColumnPreservesIndexKeyPartOrder(t *testing.T) {
	for _, tc := range []struct {
		keyParts string
		want     string
	}{
		{keyParts: "a ASC, b DESC", want: "D"},
		{keyParts: "a DESC, b ASC", want: "A"},
	} {
		t.Run(tc.keyParts, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			p, err := runOneStmt(mock, t, "CREATE TABLE drop_order (id INT PRIMARY KEY, a INT, b INT, "+
				"KEY gone1(a DESC), UNIQUE KEY gone2(a DESC), KEY k("+tc.keyParts+"), UNIQUE KEY ku("+tc.keyParts+"))")
			require.NoError(t, err)
			def := p.GetDdl().GetCreateTable().GetTableDef()
			original := make(map[string]*IndexDef, len(def.Indexes))
			for _, index := range def.Indexes {
				original[index.IndexName] = index
			}
			require.NoError(t, handleDropColumnWithIndex(context.Background(), "a", def))
			require.ElementsMatch(t, []*IndexDef{original["k"], original["ku"]}, def.Indexes)
			require.Equal(t, []string{"b", catalog.CreateAlias("id")}, original["k"].Parts)
			require.Equal(t, []string{"b"}, original["ku"].Parts)
			for _, index := range def.Indexes {
				params, err := catalog.IndexParamsStringToMap(index.IndexAlgoParams)
				require.NoError(t, err)
				require.Equal(t, tc.want, params[catalog.IndexAlgoParamKeyPartOrder])
			}
			require.Empty(t, original["gone1"].IndexAlgoParams)
			require.Empty(t, original["gone2"].IndexAlgoParams)
		})
	}
}

func TestDropColumnThenChangePreservesSurvivingIndexPrefix(t *testing.T) {
	for _, tc := range []struct {
		keyParts string
		order    string
	}{
		{keyParts: "a(2) ASC, b(3) DESC", order: "D"},
		{keyParts: "a(2), b(3)"},
	} {
		t.Run(tc.keyParts, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "CREATE TABLE drop_prefix "+
				"(id INT PRIMARY KEY, a VARCHAR(10), b VARCHAR(10), KEY k("+tc.keyParts+"))")
			require.NoError(t, err)
			mock.ctxt.tables[source.Name] = source
			mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
			stmt, err := mysql.ParseOne(t.Context(), "ALTER TABLE drop_prefix DROP COLUMN a, CHANGE COLUMN b a VARCHAR(12)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(&mock.ctxt, stmt, false)
			require.NoError(t, err)

			alter := built.GetDdl().GetAlterTable()
			require.NotNil(t, alter)
			// The COPY executor reconstructs the index by replaying this DDL.
			replayed, err := buildTestCreateTableStmt(mock, alter.GetCreateTmpTableSql())
			require.NoError(t, err)
			for _, def := range []*TableDef{alter.GetCopyTableDef(), replayed} {
				require.Len(t, def.Indexes, 1)
				index := def.Indexes[0]
				require.Equal(t, []string{"a", catalog.CreateAlias("id")}, index.Parts)
				prefixes, err := catalog.IndexPrefixLengthsFromParamsWithError(index.IndexAlgoParams)
				require.NoError(t, err)
				require.Equal(t, map[string]int{"a": 3}, prefixes)
				params, err := catalog.IndexParamsStringToMap(index.IndexAlgoParams)
				require.NoError(t, err)
				require.Equal(t, tc.order, params[catalog.IndexAlgoParamKeyPartOrder])
			}
		})
	}
}

func TestAlterCopyPreservesTextCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock, "CREATE TABLE copy_collation (s VARCHAR(16) COLLATE utf8mb4_general_ci, "+
		"u VARCHAR(16) COLLATE utf8mb4_unicode_ci, b VARCHAR(16) COLLATE utf8mb4_bin, i VARCHAR(16))")
	require.NoError(t, err)
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}

	stmt, err := mysql.ParseOne(t.Context(), "ALTER TABLE copy_collation ADD COLUMN n INT, ALGORITHM=COPY", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(&mock.ctxt, stmt, false)
	require.NoError(t, err)
	alter := built.GetDdl().GetAlterTable()
	require.NotEmpty(t, alter.GetCreateTmpTableSql())
	replayed, err := buildTestCreateTableStmt(mock, alter.GetCreateTmpTableSql())
	require.NoError(t, err)

	const matcher = uint32(types.CharsetUTF8)
	for _, def := range []*TableDef{source, alter.GetCopyTableDef(), replayed} {
		require.Equal(t, matcher, FindColumn(def.Cols, "s").Typ.EnumEncoding)
		require.Equal(t, matcher, FindColumn(def.Cols, "u").Typ.EnumEncoding)
		require.True(t, hasExplicitUTF8MB4Bin(&FindColumn(def.Cols, "b").Typ))
		require.Empty(t, ColumnCharsetClause(&FindColumn(def.Cols, "i").Typ))
	}
}

func TestCheckGeometryKeyPartTypes(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_geometry)}

	err := checkPrimaryKeyPartType(context.Background(), typ, "g")
	require.Error(t, err)
	require.Contains(t, err.Error(), "GEOMETRY column 'g' cannot be in primary key")

	err = checkUniqueKeyPartType(context.Background(), typ, "g")
	require.Error(t, err)
	require.Contains(t, err.Error(), "GEOMETRY column 'g' cannot be in unique index")
}

// TestCheckVectorPrimaryKeyPartTypes verifies ALTER ... ADD PRIMARY KEY rejects
// every vector element type — including the narrow types (bf16/f16/int8/uint8),
// which previously slipped through admission and hit the txn duplicate checker's
// default panic on insert.
func TestCheckVectorPrimaryKeyPartTypes(t *testing.T) {
	for _, id := range []types.T{
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16,
		types.T_array_int8, types.T_array_uint8,
	} {
		require.True(t, id.IsArrayRelate(), "%s should be array-related", id)
		err := checkPrimaryKeyPartType(context.Background(), plan.Type{Id: int32(id)}, "v")
		require.Error(t, err, "type %s must be rejected in primary key", id)
		require.Contains(t, err.Error(), "VECTOR column 'v' cannot be in primary key")
	}
}

func TestCheckIndexedColumnTypeChangeGeometry(t *testing.T) {
	tableDef := &TableDef{
		Pkey: &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		Indexes: []*plan.IndexDef{
			{IndexName: "u_g", Unique: true, Parts: []string{"g"}},
			{IndexName: "idx_g", Parts: []string{"g"}},
		},
	}

	oldCol := &ColDef{Name: "g", OriginName: "g", Typ: plan.Type{Id: int32(types.T_varchar)}}
	newCol := &ColDef{Name: "g", OriginName: "g", Typ: plan.Type{Id: int32(types.T_geometry)}}

	err := checkIndexedColumnTypeChange(context.Background(), tableDef, oldCol, newCol)
	require.Error(t, err)
	require.Contains(t, err.Error(), "GEOMETRY column 'g' cannot be in unique index")

	pkOldCol := &ColDef{Name: "id", OriginName: "id", Typ: plan.Type{Id: int32(types.T_int64)}}
	pkNewCol := &ColDef{Name: "id", OriginName: "id", Typ: plan.Type{Id: int32(types.T_geometry)}}
	err = checkIndexedColumnTypeChange(context.Background(), tableDef, pkOldCol, pkNewCol)
	require.Error(t, err)
	require.Contains(t, err.Error(), "GEOMETRY column 'id' cannot be in primary key")
}
