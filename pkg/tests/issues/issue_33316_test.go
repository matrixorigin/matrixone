// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package issues

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue33316AlterCopyMasterKeys(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn := testutils.RequireCN(t, cluster, 0)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		const database = "issue33316_master_keys"
		resetIssue277xxDatabase(t, ctx, db, database)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, _ = db.ExecContext(cleanup, "drop database "+database)
		}()

		t.Run("first_column_with_hidden_pk", func(t *testing.T) {
			const table = database + ".hidden_pk"
			testutils.RequireExec(t, ctx, db, "create table "+table+" (a varchar(20), b varchar(20), index mi using master(a))")
			testutils.RequireExec(t, ctx, db, "insert into "+table+" values ('x','payload'),('x','payload'),('z','other')")
			const indexed = "select count(*) from " + table + " force index(mi) where a='x'"
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, indexed))
			testutils.RequireExec(t, ctx, db, "alter table "+table+" add column lead int default 7 first, algorithm=copy")
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" ignore index(mi) where a='x' and lead=7"))
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, indexed))

			testutils.RequireExec(t, ctx, db, "update "+table+" set a='y' where a='x'")
			require.Zero(t, queryIssue277xxInt(t, ctx, db, indexed))
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(mi) where a='y'"))
			testutils.RequireExec(t, ctx, db, "delete from "+table+" where a='y'")
			require.Zero(t, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(mi) where a='y'"))
			testutils.RequireExec(t, ctx, db, "insert into "+table+" (a,b) values ('x','new')")
			require.Equal(t, 1, queryIssue277xxInt(t, ctx, db, indexed))
		})

		for _, tc := range []struct{ name, alter string }{
			{"middle_column", "add column lead int default 7 after a"},
			{"drop_preceding_column", "drop column unused"},
			{"append_column", "add column lead int default 7"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := database + "." + tc.name
				testutils.RequireExec(t, ctx, db, "create table "+table+
					" (id int primary key, unused int, a varchar(20), b varchar(20), index mi using master(a,b), index stable using master(a), key ri(b))")
				testutils.RequireExec(t, ctx, db, "insert into "+table+" values (1,0,'x','p'),(2,0,'x','p'),(3,0,'x','q'),(4,0,'y','p')")
				testutils.RequireExec(t, ctx, db, "alter table "+table+" "+tc.alter+", algorithm=copy")
				const condition = " where a='x' and b='p'"
				require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" ignore index(mi,stable,ri)"+condition))
				require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(mi)"+condition))
				require.Equal(t, 3, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(stable) where a='x'"))
				require.Equal(t, 3, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(ri) where b='p'"))
			})
		}
		t.Run("partitioned", func(t *testing.T) {
			const name = "partitioned_master"
			const table = database + "." + name
			testutils.RequireExec(t, ctx, db, "create table "+table+
				" (id int, shard int, a varchar(20), b varchar(20), `dotted.col` varchar(20), primary key(id,shard)) partition by hash(id) partitions 2")
			testutils.RequireExec(t, ctx, db, "insert into "+table+" values (1,1,'x','p','match'),(2,1,'x','p','match'),(3,1,'x',null,null),(4,1,'y','p','other')")
			testutils.RequireExec(t, ctx, db, "alter table "+table+" add index mi using master(a,b), add index stable using master(a)")
			const predicate = " where a='x' and b='p'"
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(mi)"+predicate))

			testutils.RequireExec(t, ctx, db, "alter table "+table+
				" add column lead int default 7 after a, add index dotted using master(`dotted.col`), algorithm=copy")
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" ignore index(mi,stable,dotted)"+predicate))
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(mi)"+predicate))
			require.Equal(t, 3, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(stable) where a='x'"))
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, "select count(*) from "+table+" force index(dotted) where `dotted.col`='match'"))

			checkPhysicalKeys := func(queryRow func(context.Context, string, ...any) *sql.Row) {
				for _, part := range []string{"p0", "p1"} {
					leaf, hidden := issue33316PartitionIndexTables(t, ctx, queryRow, database, name, part)
					var rows, keys int
					require.NoError(t, queryRow(ctx, "select count(*) from "+leaf).Scan(&rows))
					require.Positive(t, rows, "fixture must exercise both physical partitions")
					require.NoError(t, queryRow(ctx, "select count(*) from "+hidden).Scan(&keys))
					require.Equal(t, 2*rows, keys, "one hidden entry per indexed part, including NULL")
				}
			}
			checkPhysicalKeys(db.QueryRowContext)

			const tableID = "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?"
			published := queryIssue277xxInt(t, ctx, db, tableID, database, name)
			const forced = "select count(*) from " + table + " force index(mi)" + predicate
			copyInTxn := func() *sql.Tx {
				tx, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				t.Cleanup(func() { _ = tx.Rollback() })
				testutils.RequireExec(t, ctx, tx, "alter table "+table+" add column tx_col int first, algorithm=copy")
				checkPhysicalKeys(tx.QueryRowContext)
				return tx
			}
			require.NoError(t, copyInTxn().Rollback())
			require.Equal(t, published, queryIssue277xxInt(t, ctx, db, tableID, database, name))
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, forced))

			require.NoError(t, copyInTxn().Commit())
			require.NotEqual(t, published, queryIssue277xxInt(t, ctx, db, tableID, database, name))
			require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, forced))
		})

		t.Run("partition_key_representation_changes", func(t *testing.T) {
			const name = "rerouted_master"
			const table = database + "." + name
			testutils.RequireExec(t, ctx, db, "create table "+table+
				" (id int, a varchar(20), route int) partition by key(route) partitions 4")
			testutils.RequireExec(t, ctx, db, "insert into "+table+" values (2,'x',2),(8,'x',8),(5,'y',5)")
			testutils.RequireExec(t, ctx, db, "alter table "+table+" add index mi using master(a)")

			checkPlacement := func() string {
				movedRowPartition := ""
				for _, part := range []string{"p0", "p1", "p2", "p3"} {
					leaf, hidden := issue33316PartitionIndexTables(t, ctx, db.QueryRowContext, database, name, part)
					rows := queryIssue277xxInt(t, ctx, db, "select count(*) from "+leaf)
					require.Equal(t, rows, queryIssue277xxInt(t, ctx, db, "select count(*) from "+hidden), part)
					// a keeps Seqnum 1; only the trailing route column changes.
					require.Equal(t, rows, queryIssue277xxInt(t, ctx, db,
						"select count(*) from "+leaf+" b join "+hidden+" i on b.__mo_fake_pk_col=i.__mo_index_pri_col "+
							"and i.__mo_index_idx_col=serial_full('1',b.a,b.__mo_fake_pk_col)"),
						"each base row must have its encoded key in %s", part)
					if queryIssue277xxInt(t, ctx, db, "select count(*) from "+leaf+" where id=2") == 1 {
						movedRowPartition = part
					}
				}
				require.NotEmpty(t, movedRowPartition)
				return movedRowPartition
			}
			beforePartition := checkPlacement()
			testutils.RequireExec(t, ctx, db, "alter table "+table+" modify column route varchar(20), algorithm=copy")
			require.NotEqual(t, beforePartition, checkPlacement(), "COPY must route id=2 to a different leaf")

			const predicate = " where a='x' order by id"
			want := [][3]int{{2, 2, 0}, {8, 8, 0}}
			const selectRows = "select id,cast(route as int),0 from " + table
			require.Equal(t, want, issue31401Rows(t, ctx, db, selectRows+" ignore index(mi)"+predicate))
			require.Equal(t, want, issue31401Rows(t, ctx, db, selectRows+" force index(mi)"+predicate))
		})
	})
}

func issue33316PartitionIndexTables(
	t *testing.T,
	ctx context.Context,
	queryRow func(context.Context, string, ...any) *sql.Row,
	database, table, partition string,
) (string, string) {
	t.Helper()
	var leaf, hidden string
	require.NoError(t, queryRow(ctx, `select p.partition_table_name, i.index_table_name
from mo_catalog.mo_partition_tables p
join mo_catalog.mo_tables t on p.primary_table_id=t.rel_id
join mo_catalog.mo_indexes i on i.table_id=p.partition_id
where t.reldatabase=? and t.relname=? and p.partition_name=? and i.name='mi'`,
		database, table, partition).Scan(&leaf, &hidden))
	return sqlquote.QualifiedIdent(database, leaf), sqlquote.QualifiedIdent(database, hidden)
}
