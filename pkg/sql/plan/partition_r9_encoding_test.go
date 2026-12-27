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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR9UniqueEncoding(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	build := func(ddl string, source ...*pb.IndexDef) (*pb.CreateTable, error) {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(partitionReplayCompilerContext{CompilerContext: ctx, indexes: source}, stmt, false)
		if err != nil {
			return nil, err
		}
		return p.GetDdl().GetCreateTable(), nil
	}
	const ddl = "create table u(s varchar(16) collate utf8mb4_unicode_ci not null, v int, unique key uk(s))"
	const layout = " partition by range columns(s) (partition p0 values less than ('m'))"
	weighted, err := build(ddl)
	require.NoError(t, err)
	marked := weighted.TableDef.Indexes[0]
	require.Contains(t, marked.IndexAlgoParams, "utf8mb4_unicode_ci_v1")
	// A pre-upgrade ADD UNIQUE kept the declaration but stored raw text.
	// Construct the old key with the normal VARCHAR builder. The old and
	// new definitions must remain incompatible for already persisted data.
	legacy, err := build("create table u(s varchar(16) not null, v int, unique key UK(s))")
	require.NoError(t, err)
	raw := legacy.TableDef.Indexes[0]
	require.Empty(t, raw.IndexAlgoParams)
	_, err = catalog.FindPartitionIndex(legacy.TableDef, weighted.TableDef, raw.IndexTableName)
	require.ErrorContains(t, err, "incompatible partition index")
	for _, tc := range []struct {
		name   string
		index  *pb.IndexDef
		suffix string
		typ    types.T
		width  int32
	}{
		{"raw_child", raw, "", types.T_varchar, 16},
		{"raw_rebuild", raw, layout, types.T_varchar, 16},
		{"weighted_child", marked, "", types.T_varbinary, types.MaxVarcharLen},
		{"weighted_rebuild", marked, layout, types.T_varbinary, types.MaxVarcharLen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst, err := build(ddl+tc.suffix, tc.index)
			require.NoError(t, err)
			require.Len(t, dst.IndexTables, 1)
			idx := dst.TableDef.Indexes[0]
			require.Equal(t, tc.index.IndexName, idx.IndexName)
			require.Equal(t, tc.index.IndexAlgoParams, idx.IndexAlgoParams)
			require.Equal(t, idx.IndexTableName, dst.IndexTables[0].Name)
			key := dst.IndexTables[0].Cols[0]
			require.Equal(t, tc.typ, types.T(key.Typ.Id))
			require.Equal(t, tc.width, key.Typ.Width)
			transforms, err := indexPartTransforms(idx)
			require.NoError(t, err)
			require.Equal(t, tc.typ == types.T_varbinary, transforms["s"] == unicodeCIWeightPart)
		})
	}
	t.Run("incompatible", func(t *testing.T) {
		unknown := DeepCopyIndexDef(marked)
		unknown.IndexAlgoParams = `{"key_encoding":"unsupported"}`
		_, err := build(ddl, unknown)
		require.Error(t, err)
		_, err = build("create table u(s varchar(16), v int, unique key uk(s(3)))", raw)
		require.ErrorContains(t, err, "incompatible partition index")
	})
}

func TestPartitionDDLR10CopyIndexEncoding(t *testing.T) {
	const unicodeCI, generalCI, binary = "utf8mb4_unicode_ci", "utf8mb4_general_ci", "utf8mb4_bin"
	type copyCase struct {
		name, from, to, clause string
		legacy, weighted       bool
	}
	cases := []copyCase{
		{"add", unicodeCI, unicodeCI, "add column v int", false, true},
		{"add_legacy", unicodeCI, unicodeCI, "add column v int", true, false},
		{"rename", unicodeCI, unicodeCI, "add column v int, rename index s to uk2", false, true},
		{"rename_legacy", unicodeCI, unicodeCI, "add column v int, rename index s to uk2", true, false},
		{"replace_legacy", unicodeCI, unicodeCI, "drop column s, add column s varchar(16) collate utf8mb4_unicode_ci unique", true, true},
	}
	for _, op := range []string{"modify column s", "change column s s"} {
		for _, pair := range [][2]string{{unicodeCI, binary}, {binary, unicodeCI}, {unicodeCI, generalCI}, {generalCI, unicodeCI}} {
			from, to := pair[0], pair[1]
			cases = append(cases, copyCase{
				name: op + "/" + from + "_to_" + to, from: from, to: to,
				clause: op + " varchar(16) collate " + to + " not null", weighted: to == unicodeCI,
			})
		}
	}
	for _, kind := range []string{"plain", "partitioned"} {
		layout := ""
		if kind == "partitioned" {
			layout = " partition by hash(id) partitions 1"
		}
		for _, tc := range cases {
			t.Run(tc.name+"/"+kind, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				ctx := mock.CurrentContext()
				proc := ctx.GetProcess()
				t.Cleanup(proc.Free)
				if layout != "" {
					proc.Base.PartitionService = &partitionMetadataTestService{meta: partition.PartitionMetadata{
						TableID: 31320, TableName: "u", Method: partition.PartitionMethod_Hash,
						Description: "hash(id)", Columns: []string{"id"}, Partitions: []partition.Partition{{Name: "p0"}},
					}}
				}
				ddl := "create table u (id int primary key, s varchar(16) collate " + tc.from + " not null, unique key s(s))" + layout
				src := registerCreateTableWithIndexesForTest(t, mock, ddl, 31320)
				src.TableDef.Createsql = ddl
				if tc.legacy {
					// Simulate a pre-upgrade raw key with an explicit Unicode declaration.
					src.TableDef.Indexes[0].IndexAlgoParams = ""
					src.IndexTables[0].Cols[0].Typ = src.TableDef.Cols[1].Typ
				}
				old := DeepCopyIndexDef(src.TableDef.Indexes[0])
				built, err := runOneStmt(mock, t, "alter table u "+tc.clause+", algorithm=copy")
				require.NoError(t, err)
				alter := built.GetDdl().GetAlterTable()
				require.Len(t, alter.CopyTableDef.Indexes, 1)
				name := alter.CopyTableDef.Indexes[0].IndexName
				require.Equal(t, old, src.TableDef.Indexes[0])
				if tc.from != tc.to || tc.name == "replace_legacy" {
					require.False(t, alter.Options.SkipUniqueIdxDedup[name])
					require.False(t, alter.Options.SkipIndexesCopy[name])
				} else if name == "s" {
					require.True(t, alter.Options.SkipUniqueIdxDedup[name])
					require.Equal(t, layout == "", alter.Options.SkipIndexesCopy[name])
				} else {
					require.Equal(t, "uk2", name)
				}

				replay := func(parent *pb.CreateTable) *pb.CreateTable {
					t.Helper()
					stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
					require.NoError(t, err)
					defer stmt.Free()
					create := stmt.(*tree.CreateTable)
					collations, _ := createColumnCollations(create)
					require.Equal(t, tc.to, collations["s"])
					var compiler CompilerContext = ctx
					if parent == nil {
						create.InheritedRawUniqueIndexes = AlterCopyRawUniqueIndexes(t.Context(), alter.TableDef, alter.CopyTableDef)
						create.InheritedTableDefault = AlterCopyTableDefault(alter.CopyTableDef)
					} else {
						// Child CREATE replays the newly built parent's decision.
						opt := create.PartitionOption
						require.NotNil(t, opt)
						create.PartitionOption = nil
						defer func() { create.PartitionOption = opt }()
						compiler = partitionReplayCompilerContext{CompilerContext: ctx, indexes: parent.TableDef.Indexes}
					}
					p, err := BuildPlan(compiler, create, false)
					require.NoError(t, err)
					dst := p.GetDdl().GetCreateTable()
					require.Len(t, dst.IndexTables, 1)
					index := dst.TableDef.Indexes[0]
					require.Equal(t, name, index.IndexName)
					require.Equal(t, index.IndexTableName, dst.IndexTables[0].Name)
					key := dst.IndexTables[0].Cols[0]
					if tc.weighted {
						require.True(t, IsUnicodeCIIndex(index))
						require.Equal(t, types.T_varbinary, types.T(key.Typ.Id))
					} else {
						require.Empty(t, index.IndexAlgoParams)
						require.Equal(t, types.T_varchar, types.T(key.Typ.Id))
					}
					return dst
				}
				parent := replay(nil)
				if layout != "" {
					child := replay(parent)
					require.Equal(t, parent.TableDef.Indexes[0].IndexAlgoParams, child.TableDef.Indexes[0].IndexAlgoParams)
				}
			})
		}
	}
}

func TestPartitionDDLR10NonUnicodeReplay(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext()
	t.Cleanup(ctx.GetProcess().Free)
	const ddl = "create table u(id int primary key, s varchar(16) collate "
	const key = " not null, unique key uk(s))"
	weighted, err := runOneStmt(mock, t, ddl+"utf8mb4_unicode_ci"+key)
	require.NoError(t, err)
	parent := weighted.GetDdl().GetCreateTable().TableDef
	require.True(t, IsUnicodeCIIndex(parent.Indexes[0]))
	for _, target := range []string{"utf8mb4_bin", "utf8mb4_general_ci"} {
		for _, kind := range []string{"physical", "parent"} {
			layout := ""
			if kind == "parent" {
				layout = " partition by hash(id) partitions 1"
			}
			t.Run(target+"/"+kind, func(t *testing.T) {
				stmt, err := mysql.ParseOne(t.Context(), ddl+target+key+layout, 1)
				require.NoError(t, err)
				defer stmt.Free()
				p, err := BuildPlan(partitionReplayCompilerContext{CompilerContext: ctx, indexes: parent.Indexes}, stmt, false)
				if layout == "" {
					require.ErrorContains(t, err, "incompatible partition index")
					return
				}
				require.NoError(t, err)
				dst := p.GetDdl().GetCreateTable()
				require.Empty(t, dst.TableDef.Indexes[0].IndexAlgoParams)
				require.Equal(t, types.T_varchar, types.T(dst.IndexTables[0].Cols[0].Typ.Id))
			})
		}
	}
}
