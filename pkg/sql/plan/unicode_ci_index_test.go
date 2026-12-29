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

func TestDatabaseBinaryDefaultSurvivesAddColumn(t *testing.T) {
	for _, tc := range []struct {
		name, database, server string
		transform              int
	}{
		{"inherited", "create database tpch collate utf8mb4_bin", "utf8mb4_bin", binPadWeightPart},
		{"undeclared", "create database tpch", "utf8mb4_bin", 0},
		{"server only", "create database tpch", "utf8mb4_general_ci", 0},
		{"binary over unsupported server", "create database tpch collate utf8mb4_bin", "utf8mb4_0900_ai_ci", binPadWeightPart},
		{"general over unsupported server", "create database tpch collate utf8mb4_general_ci", "utf8mb4_0900_ai_ci", generalCIWeightPart},
		{"general over binary server", "create database tpch collate utf8mb4_general_ci", "utf8mb4_bin", generalCIWeightPart},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			mock.ctxt.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "collation_server" {
					return tc.server, nil
				}
				return (&MockCompilerContext{}).ResolveVariable(name, system, global)
			}
			mock.ctxt.GetDatabaseCreateSqlFunc = func(string, *Snapshot) (string, error) {
				return tc.database, nil
			}
			const ddl = "create table pad_cols(id int primary key, a varchar(8))"
			src, err := buildTestCreateTableStmt(mock, ddl)
			require.NoError(t, err)
			charset, unsupported, err := enumTableDefault(mock.CurrentContext(), nil)
			require.NoError(t, err)
			require.Equal(t, charset, src.DefaultCharset)
			require.Equal(t, unsupported, src.EnumUnsupportedDefault)
			src.Createsql = ddl
			registerCopyTestTable(mock, src)
			mock.ctxt.GetDatabaseCreateSqlFunc = func(string, *Snapshot) (string, error) {
				return "create database tpch collate utf8mb4_general_ci", nil
			}
			built, err := runOneStmt(mock, t, "alter table pad_cols add column b varchar(8), algorithm=copy")
			require.NoError(t, err)
			dst := built.GetDdl().GetAlterTable().CopyTableDef
			require.Equal(t, FindColumn(src.Cols, "a").Typ.Scale, FindColumn(dst.Cols, "b").Typ.Scale)
			require.Equal(t, FindColumn(src.Cols, "a").Typ.EnumEncoding, FindColumn(dst.Cols, "b").Typ.EnumEncoding)
			dst.Name = "pad_cols"
			registerCopyTestTable(mock, dst)
			built, err = runOneStmt(mock, t, "alter table pad_cols modify column a varchar(16), algorithm=copy")
			require.NoError(t, err)
			dst = built.GetDdl().GetAlterTable().CopyTableDef
			require.Equal(t, charset, dst.DefaultCharset)
			require.Equal(t, unsupported, dst.EnumUnsupportedDefault)
			dst.Name = "pad_cols"
			registerCopyTestTable(mock, dst)
			for _, name := range []string{"a", "b"} {
				require.Equal(t, FindColumn(src.Cols, "a").Typ.Scale, FindColumn(dst.Cols, name).Typ.Scale, name)
				require.Equal(t, FindColumn(src.Cols, "a").Typ.EnumEncoding, FindColumn(dst.Cols, name).Typ.EnumEncoding, name)
				index, err := runOneStmt(mock, t, "create unique index uk on pad_cols("+name+")")
				require.NoError(t, err)
				require.Equal(t, tc.transform, textWeightTransform(index.GetDdl().GetCreateIndex().GetIndex().TableDef.Indexes[0]), name)
			}
		})
	}
}

func TestModifyUniqueTextDomain(t *testing.T) {
	for _, tc := range []struct {
		name, table, source, target string
		algorithm                   pb.AlterTable_AlgorithmType
		transform                   int
	}{
		{"inherit general", " collate utf8mb4_general_ci", "", "", pb.AlterTable_INPLACE, generalCIWeightPart},
		{"keep override", " collate utf8mb4_general_ci", " collate utf8mb4_bin", " collate utf8mb4_bin", pb.AlterTable_INPLACE, binPadWeightPart},
		{"drop override", " collate utf8mb4_general_ci", " collate utf8mb4_bin", "", pb.AlterTable_COPY, generalCIWeightPart},
		{"override inherited", " collate utf8mb4_general_ci", "", " collate utf8mb4_bin", pb.AlterTable_COPY, binPadWeightPart},
		{"same storage different weights", "", " collate utf8mb4_unicode_ci", " collate utf8mb4_general_ci", pb.AlterTable_COPY, generalCIWeightPart},
		{"remove padding", "", " collate utf8mb4_bin", "", pb.AlterTable_COPY, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true)
			ddl := "create table widen(id int primary key,k varchar(8)" + tc.source + ",unique key uk(k desc))" + tc.table
			src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91502)
			src.TableDef.Createsql = ddl
			sql := "alter table widen modify k varchar(16)" + tc.target
			built, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			alter := built.GetDdl().GetAlterTable()
			require.Equal(t, tc.algorithm, alter.AlgorithmType)
			require.EqualValues(t, 16, FindColumn(alter.CopyTableDef.Cols, "k").Typ.Width)
			idx := alter.CopyTableDef.Indexes[0]
			require.Equal(t, tc.transform, textWeightTransform(idx))
			require.Contains(t, idx.IndexAlgoParams, `"key_part_order":"D"`)
			if tc.algorithm == pb.AlterTable_COPY {
				require.False(t, alter.Options.SkipIndexesCopy["uk"])
				require.False(t, alter.Options.SkipUniqueIdxDedup["uk"])
				_, err = runOneStmt(mock, t, sql+", algorithm=inplace")
				require.ErrorContains(t, err, "requires ALGORITHM=COPY")
				// A width change must not be the only reason to reject a clone.
				sameWidth, err := runOneStmt(mock, t, "alter table widen modify k varchar(8)"+tc.target)
				require.NoError(t, err)
				copyPlan := sameWidth.GetDdl().GetAlterTable()
				require.Equal(t, pb.AlterTable_COPY, copyPlan.AlgorithmType)
				require.Equal(t, tc.transform, textWeightTransform(copyPlan.CopyTableDef.Indexes[0]))
				require.False(t, copyPlan.Options.SkipIndexesCopy["uk"])
				require.False(t, copyPlan.Options.SkipUniqueIdxDedup["uk"])
			}
		})
	}
}

func TestAlterFinalUniqueDomain(t *testing.T) {
	addedIndex := func(t *testing.T, alter *pb.AlterTable) *pb.CreateTable {
		t.Helper()
		for _, action := range alter.Actions {
			if added := action.GetAddIndex(); added != nil {
				require.NotNil(t, added.IndexInfo)
				return added.IndexInfo
			}
		}
		t.Fatal("missing ADD INDEX action")
		return nil
	}
	const modify = "modify k varchar(16) collate utf8mb4_unicode_ci"
	const add = "add unique key uk(k desc)"
	const rename = "rename column k to v"
	const addRenamed = "add unique key uk(v desc)"
	for _, tc := range []struct {
		name, clauses, key string
		algorithm          pb.AlterTable_AlgorithmType
	}{
		{"add first", add + ", " + modify, "k", pb.AlterTable_INPLACE},
		{"modify first", modify + ", " + add, "k", pb.AlterTable_INPLACE},
		{"explicit copy", add + ", " + modify + ", algorithm=copy", "k", pb.AlterTable_COPY},
		{"renamed", modify + ", " + rename + ", " + addRenamed, "v", pb.AlterTable_COPY},
		{"renamed explicit copy", modify + ", " + rename + ", " + addRenamed + ", algorithm=copy", "v", pb.AlterTable_COPY},
		{"index before rename", addRenamed + ", " + modify + ", " + rename, "v", pb.AlterTable_COPY},
		{"modify new name", rename + ", modify v varchar(16) collate utf8mb4_unicode_ci, " + addRenamed, "v", pb.AlterTable_COPY},
		{"unrelated rename", modify + ", rename column other_col to v, " + add + ", algorithm=inplace", "k", pb.AlterTable_INPLACE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ddl = "create table combined(id int primary key,k varchar(8) collate utf8mb4_general_ci, other_col int)"
			mock := NewMockOptimizer(true)
			src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91503)
			src.TableDef.Createsql = ddl
			built, err := runOneStmt(mock, t, "alter table combined "+tc.clauses)
			require.NoError(t, err)
			alter := built.GetDdl().GetAlterTable()
			require.Equal(t, tc.algorithm, alter.AlgorithmType)
			info := addedIndex(t, alter)
			require.Equal(t, []string{tc.key}, info.TableDef.Indexes[0].Parts)
			require.Equal(t, unicodeCIWeightPart, textWeightTransform(info.TableDef.Indexes[0]))
			require.Contains(t, info.TableDef.Indexes[0].IndexAlgoParams, `"key_part_order":"D"`)
			require.Equal(t, types.T_varbinary, types.T(info.IndexTables[0].Cols[0].Typ.Id))
			require.EqualValues(t, 8, FindColumn(src.TableDef.Cols, "k").Typ.Width)
		})
	}

	t.Run("renamed key constraints", func(t *testing.T) {
		const ddl = "create table combined(id int primary key,k varchar(8) collate utf8mb4_general_ci)"
		mock := NewMockOptimizer(true)
		src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91506)
		src.TableDef.Createsql = ddl
		const prefix = "alter table combined " + modify + ", " + rename + ", "
		_, err := runOneStmt(mock, t, prefix+add)
		require.ErrorContains(t, err, "column 'k' is not exist")
		_, err = runOneStmt(mock, t, prefix+addRenamed+", algorithm=inplace")
		require.ErrorContains(t, err, "requires ALGORITHM=COPY")
		_, err = runOneStmt(mock, t, prefix+"add index ix(id, v), lock=none")
		require.ErrorContains(t, err, "LOCK=NONE is not supported")
	})

	t.Run("drop binary override before backfill", func(t *testing.T) {
		const ddl = "create table unpad(id int primary key,k varchar(8) collate utf8mb4_bin)"
		mock := NewMockOptimizer(true)
		src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91505)
		src.TableDef.Createsql = ddl
		built, err := runOneStmt(mock, t, "alter table unpad modify k varchar(16), add unique key uk(k), algorithm=inplace")
		require.NoError(t, err)
		alter := built.GetDdl().GetAlterTable()
		info := addedIndex(t, alter)
		require.Zero(t, textWeightTransform(info.TableDef.Indexes[0]))
		key := info.IndexTables[0].Cols[0].Typ
		require.Equal(t, types.T_varchar, types.T(key.Id))
		require.EqualValues(t, 16, key.Width)
	})

	t.Run("change and rebind", func(t *testing.T) {
		const ddl = "create table renamed(id int primary key,k varchar(8) collate utf8mb4_general_ci, unique key uk(k desc))"
		mock := NewMockOptimizer(true)
		src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91504)
		src.TableDef.Createsql = ddl
		built, err := runOneStmt(mock, t, "alter table renamed change k v varchar(8) collate utf8mb4_unicode_ci, add column g bool as (v='ss') stored")
		require.NoError(t, err)
		alter := built.GetDdl().GetAlterTable()
		idx := alter.CopyTableDef.Indexes[0]
		require.Equal(t, []string{"v"}, idx.Parts)
		require.Equal(t, unicodeCIWeightPart, textWeightTransform(idx))
		require.Contains(t, idx.IndexAlgoParams, `"key_part_order":"D"`)
		require.False(t, alter.Options.SkipIndexesCopy["uk"])
		require.False(t, alter.Options.SkipUniqueIdxDedup["uk"])
		require.Equal(t, generalCIWeightPart, textWeightTransform(src.TableDef.Indexes[0]))
	})
}

func TestUnicodeCIIndexEncoding(t *testing.T) {
	for _, tc := range []struct {
		collation string
		transform int
	}{
		{"utf8mb4_unicode_ci", unicodeCIWeightPart}, {"utf8mb4_bin", binPadWeightPart}, {"utf8mb4_general_ci", generalCIWeightPart}, {"utf8mb4_0900_ai_ci", 0},
	} {
		t.Run(tc.collation, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			columns := "(id int primary key, s varchar(30) collate " + tc.collation
			desc, err := runOneStmt(mock, t, "create table desc_ci "+columns+", unique key uk(s desc))")
			require.NoError(t, err)
			idxDesc := desc.GetDdl().GetCreateTable().TableDef.Indexes[0]
			require.Equal(t, tc.transform, textWeightTransform(idxDesc))
			require.Contains(t, idxDesc.IndexAlgoParams, "key_part_order")
			require.False(t, fullTextKeyParams(`{"key_part_order":"D","prefix_lengths":"s:4"}`))
			inline, err := runOneStmt(mock, t, "create table inline_ci "+columns+" unique)")
			require.NoError(t, err)
			ddl := "create table ci " + columns + ")"
			source, err := buildTestCreateTableStmt(mock, ddl)
			require.NoError(t, err)
			source.Createsql = ddl
			registerCopyTestTable(mock, source)
			add, err := runOneStmt(mock, t, "alter table ci add unique key uk(s)")
			require.NoError(t, err)
			actions := add.GetDdl().GetAlterTable().GetActions()
			require.Len(t, actions, 1)
			standalone, err := runOneStmt(mock, t, "create unique index uk on ci(s)")
			require.NoError(t, err)
			for _, create := range []*pb.CreateTable{
				inline.GetDdl().GetCreateTable(),
				actions[0].GetAddIndex().GetIndexInfo(),
				standalone.GetDdl().GetCreateIndex().GetIndex(),
			} {
				require.Len(t, create.GetTableDef().GetIndexes(), 1)
				require.Len(t, create.IndexTables, 1)
				idx, hidden := create.TableDef.Indexes[0], create.IndexTables[0].Cols[0]
				require.Equal(t, tc.transform == unicodeCIWeightPart, IsUnicodeCIIndex(idx))
				require.Equal(t, tc.transform != 0, types.T(hidden.Typ.Id) == types.T_varbinary)
				keys, materialize, err := insertUniqueLockKeyPrefixLengths(idx, false)
				require.NoError(t, err)
				require.Equal(t, tc.transform != 0, materialize)
				require.Equal(t, tc.transform, keys["s"])
			}
		})
	}
}

func TestUnicodeCIIndexShowReplay(t *testing.T) {
	const ddl = "create table ci_show (id int primary key, " +
		"w varchar(30) collate utf8mb4_unicode_ci, r varchar(30) collate utf8mb4_unicode_ci, " +
		"unique key uw(w), unique key ur(r)) default charset=utf8mb4 collate=utf8mb4_unicode_ci"
	mock := NewMockOptimizer(false)
	src, err := buildTestCreateTableStmt(mock, ddl)
	require.NoError(t, err)
	src.Createsql = ddl
	require.Len(t, src.Indexes, 2)
	// The same declaration can describe a surviving raw key after upgrade.
	src.Indexes[1].IndexAlgoParams = ""

	rendered, stmt, err := constructShowCreateTableSQL(mock.CurrentContext(), src, nil)
	require.NoError(t, err)
	defer stmt.Free()
	replay, err := runOneStmt(mock, t, rendered)
	require.NoError(t, err)
	dst := replay.GetDdl().GetCreateTable()
	require.Len(t, dst.IndexTables, 2)
	require.True(t, IsUnicodeCIIndex(dst.TableDef.Indexes[0]), rendered)
	require.Equal(t, types.T_varbinary, types.T(dst.IndexTables[0].Cols[0].Typ.Id))
	require.Empty(t, dst.TableDef.Indexes[1].IndexAlgoParams)
	require.Equal(t, types.T_varchar, types.T(dst.IndexTables[1].Cols[0].Typ.Id))
}

func TestUnicodeCIIndexCopyReplay(t *testing.T) {
	const ddl = "create table ci_copy (id int primary key, k varchar(40) collate utf8mb4_unicode_ci, unique key uk(k))"
	for _, tc := range []struct {
		name   string
		key    types.T
		rename string
	}{
		{"legacy", types.T_varchar, ""},
		{"weighted", types.T_varbinary, ""},
		{"renamed legacy", types.T_varchar, ", rename key uk to uk2"},
		{"renamed weighted", types.T_varbinary, ", rename key uk to uk2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true)
			src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91500)
			src.TableDef.Createsql = ddl
			if tc.key == types.T_varchar {
				// Reproduce an upgraded index with a declaration but no marker.
				src.TableDef.Indexes[0].IndexAlgoParams = ""
				src.IndexTables[0].Cols[0].Typ = src.TableDef.Cols[1].Typ
			}
			built, err := runOneStmt(mock, t, "alter table ci_copy add column note int default 7"+tc.rename+", algorithm=copy")
			require.NoError(t, err)
			alter := built.GetDdl().GetAlterTable()
			if tc.rename == "" {
				require.True(t, alter.Options.SkipIndexesCopy["uk"])
			} else {
				require.Equal(t, "uk2", alter.CopyTableDef.Indexes[0].IndexName)
			}
			stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			create.InheritedRawUniqueIndexes = AlterCopyRawUniqueIndexes(t.Context(), alter.TableDef, alter.CopyTableDef)
			replay, err := BuildPlan(mock.CurrentContext(), create, false)
			require.NoError(t, err)
			dst := replay.GetDdl().GetCreateTable()
			require.Equal(t, tc.key, types.T(dst.IndexTables[0].Cols[0].Typ.Id))
			require.Equal(t, src.TableDef.Indexes[0].IndexAlgoParams, dst.TableDef.Indexes[0].IndexAlgoParams)
			require.Equal(t, tc.key == types.T_varbinary, IsUnicodeCIIndex(dst.TableDef.Indexes[0]))
			require.Equal(t, tc.key == types.T_varchar, hasRawTextKey(dst.TableDef, "k", true))

			// A replacement key with the same logical name must be planned as new.
			alter.CopyTableDef.Indexes[0].IndexName = "uk"
			alter.CopyTableDef.Indexes[0].IndexTableName = "replacement"
			require.Empty(t, AlterCopyRawUniqueIndexes(t.Context(), alter.TableDef, alter.CopyTableDef))
		})
	}
}

func TestUnicodeCICopyClassifiesNewAndSurvivingKeys(t *testing.T) {
	const ddl = "create table ci_copy (id int primary key, k varchar(8) collate utf8mb4_unicode_ci, unique key uk(k))"
	mock := NewMockOptimizer(true)
	src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91500)
	src.TableDef.Createsql = ddl
	src.TableDef.Indexes[0].IndexAlgoParams = ""
	src.IndexTables[0].Cols[0].Typ = src.TableDef.Cols[1].Typ

	built, err := runOneStmt(mock, t, "alter table ci_copy rename key uk to old_key, "+
		"add column v varchar(8) collate utf8mb4_unicode_ci unique, "+
		"add column g bool as (v='ss') stored, algorithm=copy")
	require.NoError(t, err)
	alter := built.GetDdl().GetAlterTable()
	dst := alter.CopyTableDef
	require.Len(t, dst.Indexes, 2)
	require.Equal(t, map[string]bool{"old_key": true}, AlterCopyRawUniqueIndexes(t.Context(), alter.TableDef, dst))
	require.True(t, hasRawTextKey(dst, "k", true))
	require.True(t, hasUnicodeCIIndex(dst, "v"))
	require.Equal(t, types.T_varchar, types.T(FindColumn(dst.Cols, "v").Typ.Id))
}

func TestUnicodeCICopyPreservesLegacyComparison(t *testing.T) {
	const ddl = "create table ci_legacy (id int primary key, k varchar(40) collate utf8mb4_unicode_ci)"
	mock := NewMockOptimizer(true)
	src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91501)
	src.TableDef.Createsql = ddl
	// Older releases retained the COLLATE clause only in the CREATE SQL.
	src.TableDef.Cols[1].Typ.EnumEncoding = types.EnumCollationLegacy
	built, err := runOneStmt(mock, t, "alter table ci_legacy add column fresh varchar(40) collate utf8mb4_unicode_ci, algorithm=copy")
	require.NoError(t, err)
	alter := built.GetDdl().GetAlterTable()
	stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	create.InheritedTableDefault = AlterCopyTableDefault(alter.CopyTableDef)
	replay, err := BuildPlan(mock.CurrentContext(), create, false)
	require.NoError(t, err)
	cols := replay.GetDdl().GetCreateTable().TableDef.Cols
	require.Equal(t, types.EnumCollationLegacy, FindColumn(cols, "k").Typ.EnumEncoding)
	require.Equal(t, types.EnumCollationGeneralCI, FindColumn(cols, "fresh").Typ.EnumEncoding)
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
			bound, _ := bindTableTextColumns(t.Context(), &tc.table)
			require.Equal(t, tc.want, bound.Cols[0].Typ.EnumEncoding)
			inputs, _ := freshSchemaColumns(t.Context(), &tc.table, tc.table.Cols, nil)
			require.Equal(t, tc.want, inputs[0].Typ.EnumEncoding)
			require.Same(t, other, inputs[1])
			require.Equal(t, types.EnumCollationGeneralCI, tc.table.Cols[0].Typ.EnumEncoding)
			require.Same(t, other, bound.Cols[1])
			if tc.want == types.EnumCollationGeneralCI {
				require.Same(t, &tc.table, bound)
			}
		})
	}
}

func TestUnicodeCIComparisonBinding(t *testing.T) {
	const ddl = "create table t (weighted varchar(32), legacy varchar(32) collate utf8mb4_unicode_ci, " +
		"peer varchar(32) collate utf8mb4_unicode_ci, other varchar(32) collate utf8mb4_general_ci)"
	names := []string{"weighted", "legacy", "peer", "other"}
	table := &TableDef{Createsql: ddl, Indexes: []*IndexDef{
		{Unique: true, Parts: []string{"weighted"}, IndexAlgoParams: `{"key_encoding":"` + unicodeCIIndexVersion + `"}`},
		{Unique: true, Parts: []string{"legacy"}},
	}}
	for _, name := range names {
		table.Cols = append(table.Cols, &ColDef{Name: name, Typ: Type{Id: int32(types.T_varchar), EnumEncoding: types.EnumCollationGeneralCI}})
	}
	scan, unicodeCI := bindTableTextColumns(t.Context(), table)
	require.Equal(t, []bool{true, false, true, false}, unicodeCI)
	for i := range table.Cols {
		require.Equal(t, types.EnumCollationGeneralCI, table.Cols[i].Typ.EnumEncoding)
		want := types.EnumCollationGeneralCI
		if names[i] == "legacy" {
			want = types.EnumCollationLegacy
		}
		require.Equal(t, want, scan.Cols[i].Typ.EnumEncoding)
	}
}

func TestUnicodeCIQuantifiedOperandCopies(t *testing.T) {
	typ := Type{Id: int32(types.T_varchar), EnumEncoding: types.EnumCollationGeneralCI}
	outer := &BindContext{bindingByTag: map[int32]*Binding{
		1: {unicodeCI: []bool{true, false}},
	}}
	inner := &BindContext{parent: outer}
	general := GetColExpr(typ, 1, 0)
	unicode := GetColExpr(typ, 1, 1)
	outer.applyExplicitTextCollation(general, "utf8mb4_general_ci")
	outer.applyExplicitTextCollation(unicode, "utf8mb4_unicode_ci")
	tuple := &Expr{Expr: &pb.Expr_List{List: &pb.ExprList{List: []*Expr{general, unicode}}}}
	copied := inner.copyComparisonExpr(tuple).GetList().List
	for i, original := range tuple.GetList().List {
		for _, operand := range []*Expr{original, inner.copyComparisonExpr(original), copied[i]} {
			require.Equal(t, i == 1, inner.unicodeCIResult(operand))
			require.Equal(t, types.EnumCollationGeneralCI, operand.Typ.EnumEncoding)
			require.True(t, operand.Typ.CollationCoercibilitySet)
			require.Zero(t, operand.Typ.CollationCoercibility)
		}
	}
}
