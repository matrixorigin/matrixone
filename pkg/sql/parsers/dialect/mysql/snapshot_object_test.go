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

package mysql

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestCreateSnapshotObjectInfoPreservesQuotedDots(t *testing.T) {
	tests := []struct {
		sql string
		db  string
		tbl string
	}{
		{
			sql: "create snapshot dot_table_sp for table mo_dot_scope `table.dot`",
			db:  "mo_dot_scope",
			tbl: "table.dot",
		},
		{
			sql: "create snapshot dot_db_table_sp for table `mo.dot.scope` t",
			db:  "mo.dot.scope",
			tbl: "t",
		},
		{
			sql: "create snapshot dot_pub_sp for table `mo.dot.scope` `table.dot` from acc publication pub",
			db:  "mo.dot.scope",
			tbl: "table.dot",
		},
	}

	for _, tc := range tests {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			create, ok := stmt.(*tree.CreateSnapShot)
			require.True(t, ok)
			require.Equal(t, tree.Identifier(tc.db), create.Object.DatabaseName)
			require.Equal(t, tree.Identifier(tc.tbl), create.Object.TableName)

			formatted := tree.String(stmt, dialect.MYSQL)
			reparsed, err := ParseOne(t.Context(), formatted, 1)
			require.NoError(t, err, formatted)
			roundTrip := reparsed.(*tree.CreateSnapShot)
			require.Equal(t, create.Object.DatabaseName, roundTrip.Object.DatabaseName, formatted)
			require.Equal(t, create.Object.TableName, roundTrip.Object.TableName, formatted)
		})
	}
}

func TestRecoveryTargetIdentifierCase(t *testing.T) {
	type target struct {
		db, table, account, publication, name string
	}
	cases := []struct {
		sql  string
		want target
	}{
		{"create snapshot ReCovery for database CaseDb", target{db: "CaseDb", name: "recovery"}},
		{"create snapshot ReCovery for table CaseDb TT", target{db: "CaseDb", table: "TT", name: "recovery"}},
		{"create snapshot ReCovery for database CaseDb from SrcAcct publication SrcPub", target{db: "CaseDb", account: "srcacct", publication: "srcpub", name: "recovery"}},
		{"create snapshot ReCovery for table `Case.Db` `T.T` from SrcAcct publication SrcPub", target{db: "Case.Db", table: "T.T", account: "srcacct", publication: "srcpub", name: "recovery"}},
		{"create snapshot ReCovery for account SrcAcct", target{account: "srcacct", name: "recovery"}},
		{"create pitr ReCovery for database CaseDb range 1 'h'", target{db: "CaseDb", name: "recovery"}},
		{"create pitr ReCovery for table CaseDb TT range 1 'h'", target{db: "CaseDb", table: "TT", name: "recovery"}},
		{"create pitr ReCovery for database CaseDb table TT range 1 'h'", target{db: "CaseDb", table: "TT", name: "recovery"}},
		{"restore database CaseDb{snapshot=ReCovery}", target{db: "CaseDb", name: "recovery"}},
		{"restore database SrcAcct.CaseDb{snapshot=ReCovery}", target{db: "CaseDb", account: "srcacct", name: "recovery"}},
		{"restore table CaseDb.TT{snapshot=ReCovery}", target{db: "CaseDb", table: "TT", name: "recovery"}},
		{"restore table SrcAcct.`CaseDb`.`TT`{snapshot=ReCovery}", target{db: "CaseDb", table: "TT", account: "srcacct", name: "recovery"}},
		{"restore database CaseDb from pitr ReCovery '2026-01-01 00:00:00'", target{db: "CaseDb", name: "recovery"}},
		{"restore account SrcAcct database CaseDb from pitr ReCovery '2026-01-01 00:00:00'", target{db: "CaseDb", account: "srcacct", name: "recovery"}},
		{"restore database CaseDb table TT from pitr ReCovery '2026-01-01 00:00:00'", target{db: "CaseDb", table: "TT", name: "recovery"}},
		{"restore account SrcAcct database CaseDb table TT from pitr ReCovery '2026-01-01 00:00:00'", target{db: "CaseDb", table: "TT", account: "srcacct", name: "recovery"}},
		{"show recovery_window for database CaseDb", target{db: "CaseDb"}},
		{"show recovery_window for table CaseDb TT", target{db: "CaseDb", table: "TT"}},
		{"show recovery_window for account SrcAcct", target{account: "srcacct"}},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			for _, mode := range []int64{0, 1, 2} {
				want := tc.want
				if mode != 0 {
					want.db = strings.ToLower(want.db)
					want.table = strings.ToLower(want.table)
				}

				stmt, err := ParseOne(t.Context(), tc.sql, mode)
				require.NoError(t, err, "lower_case_table_names=%d", mode)
				var got target
				switch s := stmt.(type) {
				case *tree.CreateSnapShot:
					obj := s.Object
					got = target{db: string(obj.DatabaseName), table: string(obj.TableName), account: string(obj.AccountName), publication: string(obj.PubName), name: string(s.Name)}
					switch obj.SLevel.Level {
					case tree.SNAPSHOTLEVELDATABASE:
						got.db = string(obj.ObjName)
					case tree.SNAPSHOTLEVELTABLE:
						require.Equal(t, want.db+"."+want.table, string(obj.ObjName), "lower_case_table_names=%d", mode)
					case tree.SNAPSHOTLEVELACCOUNT:
						got.account = string(obj.ObjName)
					}
					formatted := tree.StringWithOpts(s, dialect.MYSQL, tree.WithQuoteIdentifier())
					reparsed, err := ParseOne(t.Context(), formatted, mode)
					require.NoError(t, err, formatted)
					require.Equal(t, s, reparsed, formatted)
				case *tree.CreatePitr:
					got = target{db: string(s.DatabaseName), table: string(s.TableName), account: string(s.AccountName), name: string(s.Name)}
				case *tree.RestoreSnapShot:
					got = target{db: string(s.DatabaseName), table: string(s.TableName), account: string(s.AccountName), name: string(s.SnapShotName)}
					formatted := tree.StringWithOpts(s, dialect.MYSQL, tree.WithQuoteIdentifier())
					reparsed, err := ParseOne(t.Context(), formatted, mode)
					require.NoError(t, err, formatted)
					require.Equal(t, s, reparsed, formatted)
				case *tree.RestorePitr:
					got = target{db: string(s.DatabaseName), table: string(s.TableName), account: string(s.AccountName), name: string(s.Name)}
				case *tree.ShowRecoveryWindow:
					got = target{db: string(s.DatabaseName), table: string(s.TableName), account: string(s.AccountName)}
				default:
					t.Fatalf("unexpected recovery statement %T", stmt)
				}
				require.Equal(t, want, got, "lower_case_table_names=%d", mode)
			}
		})
	}
}
