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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR11ModifyCollation(t *testing.T) {
	const (
		unicodeCI = " collate utf8mb4_unicode_ci"
		generalCI = " collate utf8mb4_general_ci"
		bin       = " collate utf8mb4_bin"
		uk        = ", unique key uk(s)"
		defaultCI = " default charset=utf8mb4 collate=utf8mb4_unicode_ci"
	)
	for _, tc := range []struct {
		name, from, to, key, tableDefault string
		legacy, needsCopy                 bool
	}{
		{"general_to_unicode", generalCI, unicodeCI, uk, "", false, true},
		{"unicode_to_general", unicodeCI, generalCI, uk, "", false, true},
		{"bin_to_unicode", bin, unicodeCI, uk, "", false, true},
		{"unicode_to_bin", unicodeCI, bin, uk, "", false, true},
		{"composite", generalCI, unicodeCI, ", unique key uk(id,s)", "", false, true},
		{"inherited_to_explicit", "", unicodeCI, uk, defaultCI, false, true},
		{"explicit_to_inherited", unicodeCI, "", uk, defaultCI, false, true},
		{"bin_to_implicit", bin, "", uk, "", false, true},
		{"charset_to_implicit", " character set utf8mb4", "", uk, "", false, true},
		{"same_default", "", "", uk, defaultCI, false, false},
		{"same_general", generalCI, generalCI, uk, "", false, false},
		{"same_unicode", unicodeCI, unicodeCI, uk, "", false, false},
		{"same_bin", bin, bin, uk, "", false, false},
		{"legacy_raw", unicodeCI, unicodeCI, uk, "", true, false},
		{"unindexed", generalCI, unicodeCI, "", "", false, false},
	} {
		for _, kind := range []string{"plain", "partitioned"} {
			t.Run(tc.name+"/"+kind, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				ctx := mock.CurrentContext()
				proc := ctx.GetProcess()
				t.Cleanup(proc.Free)
				ddl := "create table u(id int primary key, s varchar(16)" + tc.from + " not null" + tc.key + ")" + tc.tableDefault
				if kind == "partitioned" {
					ddl += " partition by hash(id) partitions 1"
					proc.Base.PartitionService = &partitionMetadataTestService{meta: partition.PartitionMetadata{
						TableID: 31320, TableName: "u", Method: partition.PartitionMethod_Hash,
						Description: "hash(id)", Columns: []string{"id"}, Partitions: []partition.Partition{{Name: "p0"}},
					}}
				}
				src := registerCreateTableWithIndexesForTest(t, mock, ddl, 31320)
				src.TableDef.Createsql = ddl
				if tc.legacy {
					// A pre-upgrade UNIQUE can store raw bytes despite an explicit Unicode declaration.
					src.TableDef.Indexes[0].IndexAlgoParams = ""
					src.IndexTables[0].Cols[0].Typ = src.TableDef.Cols[1].Typ
				}
				if tc.key == "" {
					t.Run("pending_unique", func(t *testing.T) {
						// An earlier ADD in this statement can already have built a raw key.
						_, err := runOneStmt(mock, t, "alter table u add unique key uk(s), modify s varchar(16)"+unicodeCI+" not null, algorithm=inplace")
						require.ErrorContains(t, err, "ALGORITHM=COPY")
					})
				}
				for _, width := range []string{"16", "32"} {
					sql := "alter table u modify s varchar(" + width + ")" + tc.to + " not null"
					t.Run(width+"/default", func(t *testing.T) {
						p, err := runOneStmt(mock, t, sql)
						require.NoError(t, err)
						alter := p.GetDdl().GetAlterTable()
						if tc.needsCopy {
							require.Equal(t, pb.AlterTable_COPY, alter.AlgorithmType)
							if tc.key == uk {
								require.False(t, alter.Options.SkipUniqueIdxDedup["uk"])
								require.False(t, alter.Options.SkipIndexesCopy["uk"])
							}
						} else {
							require.Equal(t, pb.AlterTable_INPLACE, alter.AlgorithmType)
							require.ElementsMatch(t, src.TableDef.Indexes, alter.CopyTableDef.Indexes)
						}
					})
					t.Run(width+"/explicit", func(t *testing.T) {
						_, err := runOneStmt(mock, t, sql+", algorithm=inplace")
						if tc.needsCopy {
							require.ErrorContains(t, err, "ALGORITHM=COPY")
						} else {
							require.NoError(t, err)
						}
					})
					if tc.needsCopy {
						t.Run(width+"/guard", func(t *testing.T) {
							// Bypass algorithm selection to exercise the builder's independent check.
							stmt, err := mysql.ParseOne(t.Context(), sql, 1)
							require.NoError(t, err)
							defer stmt.Free()
							p, err := buildAlterTableInplace(stmt.(*tree.AlterTable), ctx, mock.ctxt.objects["u"], src.TableDef, "tpch")
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
							require.Nil(t, p)
						})
					}
				}
			})
		}
	}
}
