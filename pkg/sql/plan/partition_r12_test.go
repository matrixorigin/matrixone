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
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR12IndexLifetime(t *testing.T) {
	const (
		general = "utf8mb4_general_ci"
		unicode = "utf8mb4_unicode_ci"
		uk      = ", unique key uk(s)"
		add     = "add unique key uk(s)"
		drop    = "drop index uk, "
	)
	modify := func(collation string) string {
		return "modify column s varchar(32) collate " + collation + " not null"
	}
	checkKey := func(t *testing.T, create *pb.CreateTable, collation string) {
		t.Helper()
		require.NotNil(t, create)
		require.Len(t, create.TableDef.Indexes, 1)
		require.Len(t, create.IndexTables, 1)
		idx, key := create.TableDef.Indexes[0], create.IndexTables[0].Cols[0]
		require.Equal(t, "uk", idx.IndexName)
		require.True(t, idx.Unique)
		require.Equal(t, []string{"s"}, idx.Parts)
		require.Equal(t, collation == unicode, IsUnicodeCIIndex(idx))
		if collation == unicode {
			require.Equal(t, types.T_varbinary, types.T(key.Typ.Id))
			require.EqualValues(t, types.MaxVarcharLen, key.Typ.Width)
		} else {
			require.Empty(t, idx.IndexAlgoParams)
			require.Equal(t, types.T_varchar, types.T(key.Typ.Id))
			require.EqualValues(t, 32, key.Typ.Width)
		}
	}
	for _, pair := range [][2]string{{general, unicode}, {unicode, general}} {
		from, to := pair[0], pair[1]
		change := modify(to)
		for _, tc := range []struct {
			name, initial, clauses string
			needsCopy, finalKey    bool
		}{
			{"drop_index", uk, drop + change, false, false},
			{"drop_key", ", unique key Uk(s)", "drop key UK, " + change, false, false},
			{"rename_drop", uk, "rename index UK to Uk2, drop index uk2, " + change, false, false},
			{"modify_add", "", change + ", " + add, false, true},
			{"replace", uk, drop + change + ", " + add, false, true},
			{"pending_drop", "", add + ", " + drop + change, false, false},
			{"automatic_names", "", "add index (s), add unique key (S), drop key S_2, drop key S, " + change, false, false},
			{"pending_rename_drop", "", "add unique key (s), rename index S to Uk, " + drop + change, false, false},
			{"modify_add_same", "", change + ", " + add + ", " + change, false, true},
			{"modify_add_revert", "", change + ", " + add + ", " + modify(from), true, false},
			{"add_modify", "", add + ", " + change, true, false},
			{"reused_name", uk, drop + add + ", " + change, true, false},
			{"rebound_column", ", a varchar(16) collate " + from + " not null" + uk + ", unique key ua(a)",
				drop + "rename column s to old_s, rename column a to s, " + change, true, false},
			{"surviving_unique", uk + ", unique key other_uk(s)", drop + change, true, false},
			{"surviving_composite", uk + ", unique key other_uk(id,s)", drop + change, true, false},
		} {
			for _, kind := range []string{"plain", "partitioned"} {
				t.Run(tc.name+"/"+to+"/"+kind, func(t *testing.T) {
					mock := NewMockOptimizer(false)
					ctx := mock.CurrentContext()
					proc := ctx.GetProcess()
					t.Cleanup(proc.Free)
					ddl := "create table u(id int primary key, s varchar(16) collate " + from + " not null" + tc.initial + ")"
					if kind == "partitioned" {
						ddl += " partition by hash(id) partitions 1"
						proc.Base.PartitionService = &partitionMetadataTestService{meta: partition.PartitionMetadata{
							TableID: 31320, TableName: "u", Method: partition.PartitionMethod_Hash,
							Description: "hash(id)", Columns: []string{"id"}, Partitions: []partition.Partition{{Name: "p0"}},
						}}
					}
					src := registerCreateTableWithIndexesForTest(t, mock, ddl, 31320).TableDef
					src.Createsql = ddl
					sql := "alter table u " + tc.clauses
					if tc.needsCopy {
						// ADD/DROP alone may be unsupported by COPY. Check the
						// algorithm independently from COPY option validation.
						stmt, err := mysql.ParseOne(t.Context(), sql, 1)
						require.NoError(t, err)
						defer stmt.Free()
						alter := stmt.(*tree.AlterTable)
						algorithm, err := ResolveAlterTableAlgorithm(t.Context(), alter.Options, src)
						require.NoError(t, err)
						require.Equal(t, pb.AlterTable_COPY, algorithm)
						_, err = runOneStmt(mock, t, sql+", algorithm=inplace")
						require.ErrorContains(t, err, "ALGORITHM=COPY")
						_, err = buildAlterTableInplace(alter, ctx, mock.ctxt.objects["u"], src, "tpch")
						require.Error(t, err)
						return
					}
					check := func(t *testing.T, hint string) {
						t.Helper()
						p, err := runOneStmt(mock, t, sql+hint)
						require.NoError(t, err, "%s", sql+hint)
						alter := p.GetDdl().GetAlterTable()
						require.Equal(t, pb.AlterTable_INPLACE, alter.AlgorithmType)
						target := alter.CopyTableDef
						saved := persistedReplayCreateSQL(t, target)
						require.Equal(t, saved, target.Createsql)
						collations, _ := declaredColumnCollations(t.Context(), target)
						require.Equal(t, to, collations["s"])
						replay, err := runOneStmt(mock, t, saved)
						require.NoError(t, err)
						reopened := replay.GetDdl().GetCreateTable()
						require.EqualValues(t, 32, FindColumn(reopened.TableDef.Cols, "s").Typ.Width)
						require.Equal(t, kind == "partitioned", isPartitionedTableDef(reopened.TableDef))
						if !tc.finalKey {
							require.Empty(t, reopened.TableDef.Indexes)
							return
						}
						// Check the actual ADD payload as well as the persisted
						// declaration used for later child partition replay.
						var added *pb.CreateTable
						for _, action := range alter.Actions {
							if index := action.GetAddIndex(); index != nil {
								added = index.IndexInfo
							}
						}
						checkKey(t, added, to)
						checkKey(t, reopened, to)
					}
					t.Run("default", func(t *testing.T) { check(t, "") })
					t.Run("explicit", func(t *testing.T) { check(t, ", algorithm=inplace") })
				})
			}
		}
	}
}
