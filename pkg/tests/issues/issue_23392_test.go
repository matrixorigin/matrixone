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

package issues

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIssue23392RenameIndex(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		writer, err := cluster.GetCNService(0)
		require.NoError(t, err)
		reader, err := cluster.GetCNService(1)
		require.NoError(t, err)
		db := issue30936Open(t, cluster, writer)
		defer db.Close()
		other := issue30936Open(t, cluster, reader)
		defer other.Close()

		exec := func(t *testing.T, q string) {
			t.Helper()
			_, e := db.ExecContext(ctx, q)
			require.NoError(t, e, q)
		}
		scalar := func(t *testing.T, q string) string {
			t.Helper()
			var result string
			require.NoError(t, db.QueryRowContext(ctx, q).Scan(&result), q)
			return result
		}
		database := strings.ToLower(testutils.GetDatabaseName(t))
		table := database + ".target"
		exec(t, "create database "+database)
		defer exec(t, "drop database if exists "+database)
		exec(t, "use "+database)
		exec(t, "create table "+table+
			" (id int primary key, v int, w int, index ix_a(v,w), unique key ix_b(w), unique key spare(id,w))")
		exec(t, "insert into "+table+" values (1, 10, 20)")

		t.Run("ordinary", func(t *testing.T) {
			type indexIdentity struct {
				tableID, indexID, hiddenTableID uint64
				position                        uint32
				column                          string
			}
			readIndex := func(name string) []indexIdentity {
				t.Helper()
				query := fmt.Sprintf("select i.table_id, i.id, h.rel_id, i.ordinal_position, i.column_name, i.name "+
					"from mo_catalog.mo_indexes i join mo_catalog.mo_tables p on i.table_id = p.rel_id "+
					"join mo_catalog.mo_tables h on i.index_table_name = h.relname and p.reldatabase_id = h.reldatabase_id "+
					"where p.reldatabase = '%s' and p.relname = 'target' order by i.ordinal_position", database)
				rows, err := other.QueryContext(ctx, query)
				require.NoError(t, err)
				defer rows.Close()
				var identities []indexIdentity
				for rows.Next() {
					var index indexIdentity
					var actualName string
					require.NoError(t, rows.Scan(&index.tableID, &index.indexID, &index.hiddenTableID, &index.position, &index.column, &actualName))
					if actualName == name {
						identities = append(identities, index)
					}
				}
				require.NoError(t, rows.Err())
				return identities
			}
			readShowCreate := func() string {
				t.Helper()
				var name, ddl string
				require.NoError(t, other.QueryRowContext(ctx, "show create table "+table).Scan(&name, &ddl))
				return ddl
			}
			type ownership struct {
				creator, owner uint32
				createdTime    string
				logicalID      uint64
			}
			readOwnership := func() ownership {
				t.Helper()
				query := fmt.Sprintf("select creator, owner, cast(created_time as char), rel_logical_id "+
					"from mo_catalog.mo_tables where reldatabase = '%s' and relname = 'target'", database)
				var result ownership
				require.NoError(t, other.QueryRowContext(ctx, query).Scan(&result.creator, &result.owner, &result.createdTime, &result.logicalID))
				return result
			}
			waitForAuthCatalogReplay(t, ctx, cluster)
			originalOwner := readOwnership()
			first := readIndex("ix_a")
			second := readIndex("ix_b")
			require.GreaterOrEqual(t, len(first), 2)
			require.Len(t, second, 1)
			exec(t, "alter table "+table+
				" rename index IX_A to ix_temp, rename key ix_b to Ix_A, rename index ix_temp to Ix_B, algorithm=inplace")
			waitForAuthCatalogReplay(t, ctx, cluster)
			require.Equal(t, second, readIndex("Ix_A"))
			require.Equal(t, first, readIndex("Ix_B"))
			require.Empty(t, readIndex("ix_a"))
			require.Empty(t, readIndex("ix_temp"))
			require.Equal(t, originalOwner, readOwnership())
			require.Contains(t, readShowCreate(), "Ix_B")
			require.Contains(t, readShowCreate(), "Ix_A")

			// Exercise a failure after an earlier clause binds, then verify that
			// neither catalog nor engine constraint names changed.
			_, err := db.ExecContext(ctx, "alter table "+table+" rename index Ix_B to free_name, rename index missing to Ix_B")
			issue289RequireMySQLError(t, err, 1176)
			require.Equal(t, first, readIndex("Ix_B"))
			require.Empty(t, readIndex("free_name"))
			require.NotContains(t, readShowCreate(), "free_name")

			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, "alter table "+table+" rename index Ix_B to rollback_name")
			require.NoError(t, err)
			require.NoError(t, tx.Rollback())
			require.Equal(t, first, readIndex("Ix_B"))
			require.Empty(t, readIndex("rollback_name"))
			require.NotContains(t, readShowCreate(), "rollback_name")

			_, err = other.ExecContext(ctx, "insert into "+table+" values (2, 11, 20)")
			issue289RequireMySQLError(t, err, 1062)
		})

		t.Run("legacy TEXT", func(t *testing.T) {
			exec(t, "create table files(id int primary key, body text)")
			// Model a row persisted before TEXT assignments enforced 65,535
			// bytes. Build the secondary index normally after seeding the row.
			payload := strings.Repeat("abcde", 14000)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			row := batch.NewWithTypes([]types.Type{types.T_int32.ToType(), types.T_text.ToType()}, mp)
			defer row.Clean(mp)
			require.NoError(t, vector.AppendFixed(row.Vecs[0], int32(1), false, mp))
			require.NoError(t, vector.AppendBytes(row.Vecs[1], []byte(payload), false, mp))
			row.SetRowCount(1)
			svc := writer.RawService().(cnservice.Service)
			sys := defines.AttachAccount(ctx, 0, 0, 0)
			err := svc.GetSQLExecutor().ExecTxn(sys, func(tx executor.TxnExecutor) error {
				schema, err := svc.GetEngine().Database(sys, database, tx.Txn())
				if err != nil {
					return err
				}
				files, err := schema.Relation(sys, "files", nil)
				if err != nil {
					return err
				}
				return files.Write(sys, row, []string{"id", "body"})
			}, executor.Options{}.WithAccountID(0))
			require.NoError(t, err)
			exec(t, "create index files_documents_index on files(id)")
			defer exec(t, "set sql_mode='"+scalar(t, "select @@sql_mode")+"'")
			for _, mode := range []string{"", "STRICT_TRANS_TABLES"} {
				exec(t, "set sql_mode='"+mode+"'")
				exec(t, "alter table files rename index files_documents_index to files_documents_idx")
				require.Equal(t, payload, scalar(t, "select body from files force index(files_documents_idx) where id=1"))
				exec(t, "alter table files rename key files_documents_idx to files_documents_index, algorithm=copy")
				require.Equal(t, payload, scalar(t, "select body from files force index(files_documents_index) where id=1"))
			}
		})
		t.Run("mixed columns and keys", func(t *testing.T) {
			exec(t, "create table cols(id int primary key, a varchar(30), b int, key ix(a(3),b))")
			exec(t, "insert into cols values(1,'alpha',20)")
			exec(t, "alter table cols rename column a to label, rename key ix to label_ix, alter index label_ix invisible")
			require.Equal(t, "label:3:NO", scalar(t, "select concat(column_name,':',sub_part,':',is_visible) from information_schema.statistics where table_schema=database() and table_name='cols' and index_name='label_ix' and seq_in_index=1"))
			exec(t, "alter table cols alter index label_ix visible")
			_, err := db.ExecContext(ctx, "alter table cols add key tmp(b), rename key tmp to label_ix, algorithm=copy")
			issue289RequireMySQLError(t, err, 1061)
			exec(t, "alter table cols add column extra int, rename key label_ix to newer, add key label_ix(b), rename key label_ix to another, algorithm=copy")
			require.Equal(t, "1", scalar(t, "select id from cols force index(newer) where label='alpha'"))
			require.Equal(t, "1", scalar(t, "select id from cols force index(another) where b=20"))
		})
		t.Run("backfill in both clause orders", func(t *testing.T) {
			for table, clauses := range map[string]string{
				"add_first":     "add index a(k), rename index a to b, rename column k to v",
				"rename_first":  "rename column k to v, add index a(v), rename index a to b",
				"implicit_name": "add key(k), rename column k to v, rename key k to b, algorithm=copy",
			} {
				exec(t, "create table "+table+"(id int primary key, k int)")
				exec(t, "insert into "+table+" values(1,101)")
				exec(t, "alter table "+table+" "+clauses)
				require.Equal(t, "1", scalar(t, "select id from "+table+" force index(b) where v=101"))
			}
		})
		t.Run("reused column and key names", func(t *testing.T) {
			exec(t, "create table reused(id int primary key, x int, y int, key ix(x))")
			exec(t, "insert into reused values(1,11,21),(2,12,22)")
			exec(t, "alter table reused rename index ix to j, add unique key original(x), rename column x to xx, rename column y to x, add unique key ix(x)")
			require.Equal(t, "1", scalar(t, "select id from reused force index(ix) where x=21"))
			_, err := db.ExecContext(ctx, "insert into reused values(3,13,21)")
			issue289RequireMySQLError(t, err, 1062)
			_, err = db.ExecContext(ctx, "insert into reused values(3,11,23)")
			issue289RequireMySQLError(t, err, 1062)
			exec(t, "insert into reused values(3,13,11)")
			exec(t, "alter table reused rename key j to obsolete, drop key obsolete, drop column xx")
			require.Equal(t, "3", scalar(t, "select id from reused force index(ix) where x=11"))
		})
		t.Run("functional name reuse", func(t *testing.T) {
			exec(t, "create table expressions(id int primary key, a int, key ix((a+1)))")
			exec(t, "insert into expressions values (1,10)")
			exec(t, "alter table expressions rename key ix to renamed")
			exec(t, "alter table expressions add key ix((a+2))")
			exec(t, "drop index renamed on expressions")
			require.Equal(t, "1", scalar(t, "select id from expressions force index(ix) where a+2=12"))
			exec(t, "alter table expressions rename key ix to retired, drop key retired")
			exec(t, "insert into expressions values(2,20)")
			exec(t, "update expressions set a=a+1 where id=1")
			require.Equal(t, "31", scalar(t, "select sum(a) from expressions"))
			exec(t, "alter table expressions add key calc((a+3)), rename key calc to ex, rename column a to x")
			require.Equal(t, "1", scalar(t, "select id from expressions force index(ex) where x+3=14"))
		})
		t.Run("self references bind at declaration", func(t *testing.T) {
			exec(t, "create table refs(id int primary key, a int, b int, ca int, cb int, unique key ua(a), unique key ub(b), constraint fk_a foreign key(ca) references refs(a))")
			exec(t, "insert into refs values(1,11,21,null,null)")
			exec(t, "alter table refs rename key ua to tmp, rename key ub to ua, add constraint fk_b foreign key(cb) references refs(b), rename key ua to active_b")
			const binding = "select referenced_index_name from mo_catalog.mo_foreign_keys where db_name=database() and table_name='refs' and constraint_name="
			require.Equal(t, "tmp", scalar(t, binding+"'fk_a'"))
			require.Equal(t, "active_b", scalar(t, binding+"'fk_b'"))
			exec(t, "insert into refs values(2,12,22,11,21)")
			_, err := db.ExecContext(ctx, "insert into refs values(3,13,23,11,11)")
			issue289RequireMySQLError(t, err, 1452)
		})
		// Both keys cover x. The first FK selects a and follows it to z.
		// The second selects b in the new namespace of the same statement.
		for _, algorithm := range []string{"copy", "inplace"} {
			t.Run("self reference order "+algorithm, func(t *testing.T) {
				table := "refs_" + algorithm
				exec(t, "create table "+table+"(id int primary key, x int, y int, c1 int, c2 int, unique a(x), unique b(x,y))")
				exec(t, "alter table "+table+
					" add constraint "+table+"_first foreign key(c1) references "+table+"(x),"+
					" rename key a to z,"+
					" add constraint "+table+"_second foreign key(c2) references "+table+"(x), algorithm="+algorithm)
				binding := "select referenced_index_name from mo_catalog.mo_foreign_keys where db_name=database() and table_name='" + table + "' and constraint_name='"
				require.Equal(t, "z", scalar(t, binding+table+"_first'"))
				require.Equal(t, "b", scalar(t, binding+table+"_second'"))
			})
		}
		t.Run("pending foreign key follows column identity", func(t *testing.T) {
			exec(t, "create table fk_cols(id int primary key, x int, y int, child int, unique b(x,y))")
			exec(t, "insert into fk_cols values(1,11,21,null)")
			exec(t, "alter table fk_cols add unique a(x),"+
				" add constraint fk_cols_ref foreign key(child) references fk_cols(x),"+
				" rename key a to z, rename column x to v, rename column y to x,"+
				" add unique c(x), change child parent_id int, algorithm=copy")
			require.Equal(t, "z", scalar(t, "select referenced_index_name from mo_catalog.mo_foreign_keys"+
				" where db_name=database() and table_name='fk_cols' and constraint_name='fk_cols_ref'"))
			exec(t, "insert into fk_cols values(2,12,22,11)")
			_, err := db.ExecContext(ctx, "insert into fk_cols values(3,13,23,21)")
			issue289RequireMySQLError(t, err, 1452)
		})
		t.Run("check existing rows after inplace rename", func(t *testing.T) {
			exec(t, "create table fk_check(id int primary key, x int, child int, unique a(x))")
			exec(t, "insert into fk_check values(1,11,null),(2,12,99)")
			const ddl = "alter table fk_check add constraint fk_check_ref foreign key(child) references fk_check(x)," +
				" rename key a to z, rename column x to v, algorithm=inplace"
			_, err := db.ExecContext(ctx, ddl)
			issue289RequireMySQLError(t, err, 1452)
			exec(t, "update fk_check set child=11 where id=2")
			exec(t, ddl)
			require.Equal(t, "12", scalar(t, "select v from fk_check force index(z) where v=12"))
		})
		t.Run("bound unique", func(t *testing.T) {
			exec(t, "create table parent(id int primary key, k int, unique key pu(k))")
			exec(t, "create table child(id int primary key, k int, constraint fk foreign key(k) references parent(k))")
			exec(t, "alter table parent rename key pu to pu2, add unique key pu(id,k)")
			const binding = "select referenced_index_name from mo_catalog.mo_foreign_keys where db_name=database() and table_name='child' and constraint_name='fk'"
			require.Equal(t, "pu2", scalar(t, binding))
			exec(t, "alter table parent rename key pu2 to pu3, add column c int, algorithm=copy")
			require.Equal(t, "pu3", scalar(t, binding))
			exec(t, "insert into parent values(1,42,0)")
			exec(t, "insert into child values(1,42)")
			_, err := db.ExecContext(ctx, "insert into child values(2,99)")
			require.Error(t, err)
			_, err = db.ExecContext(ctx, "drop index pu3 on parent")
			issue289RequireMySQLError(t, err, 1553)
		})
		for _, algo := range []string{"fulltext", "fulltext2", "ivfflat", "hnsw"} {
			t.Run(algo, func(t *testing.T) {
				table := "docs_" + algo
				isText := algo == "fulltext" || algo == "fulltext2"
				exec(t, "create table "+table+"(id bigint primary key, body text, v vecf32(3) not null)")
				exec(t, "insert into "+table+" values (1,'alpha beta','[1,2,3]'),(2,'gamma delta','[4,5,6]'),(3,'beta delta','[7,8,9]')")
				if isText {
					exec(t, "set experimental_"+algo+"_index=1")
					exec(t, "create "+algo+" index prev_ix on "+table+"(body)")
				} else {
					options := " op_type 'vector_l2_ops'"
					if algo == "ivfflat" {
						exec(t, "set experimental_ivf_index=1")
						options = " lists=1" + options
					} else {
						exec(t, "set experimental_hnsw_index=1")
						options += " force_sync"
					}
					exec(t, "create index prev_ix using "+algo+" on "+table+"(v)"+options)
				}
				const cat = "select group_concat(distinct index_table_name order by index_table_name) from mo_catalog.mo_indexes where table_id in (select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='"
				lookup := cat + table + "') and name="
				backing := scalar(t, lookup+"'prev_ix'")
				require.NotEmpty(t, backing)
				tableID := "(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='" + table + "')"
				if algo == "fulltext2" {
					// Compare both generations in the same transaction so a worker
					// cannot advance the checkpoint between observations.
					tx, err := db.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer tx.Rollback()
					_, err = tx.ExecContext(ctx, "alter table "+table+" rename key prev_ix to pending_ix")
					require.NoError(t, err)
					var matching int
					require.NoError(t, tx.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_iscp_log o join mo_catalog.mo_iscp_log n "+
						"on n.account_id=o.account_id and n.table_id=o.table_id and n.watermark=o.watermark and n.create_at=o.create_at "+
						"where o.job_name='index_prev_ix' and o.drop_at is not null and n.job_name='index_pending_ix' and n.drop_at is null "+
						"and o.table_id="+tableID).Scan(&matching))
					require.Equal(t, 1, matching)
					require.NoError(t, tx.Rollback())
					require.Equal(t, backing, scalar(t, lookup+"'prev_ix'"))
					require.Equal(t, "index_prev_ix", scalar(t, "select job_name from mo_catalog.mo_iscp_log where account_id=0 and table_id="+tableID+" and drop_at is null"))
				}
				exec(t, "alter table "+table+" rename index prev_ix to new_ix")
				require.Equal(t, backing, scalar(t, lookup+"'new_ix'"))

				if algo == "fulltext2" || algo == "hnsw" {
					log := " from mo_catalog.mo_iscp_log where account_id=0 and table_id=" + tableID + " and drop_at is null"
					require.Equal(t, "0", scalar(t, "select count(*)"+log+" and job_name='index_prev_ix'"))
					require.Equal(t, "new_ix", scalar(t, "select json_extract_string(job_spec,'$.IndexName')"+log+" and job_name='index_new_ix'"))
				}
				if algo == "fulltext2" {
					exec(t, "alter table "+table+" rename key new_ix to prev_ix, rename key prev_ix to new_ix")
					require.Equal(t, "2", scalar(t, "select job_id from mo_catalog.mo_iscp_log where account_id=0 and table_id="+tableID+" and job_name='index_new_ix' and drop_at is null"))
				}
				if algo == "ivfflat" || algo == "fulltext2" {
					cron := " from mo_catalog.mo_index_update where account_id=0 and table_id=" + tableID
					require.Equal(t, "new_ix", scalar(t, "select index_name"+cron))
				}
				exec(t, "insert into "+table+" values(4,'omega','[10,11,12]')")
				if algo == "fulltext2" {
					// A forced rebuild would mask a consumer that stopped after rename.
					require.EventuallyWithT(t, func(check *assert.CollectT) {
						var count int
						err := db.QueryRowContext(ctx, "select count(*) from "+table+" where match(body) against('omega')").Scan(&count)
						assert.NoError(check, err)
						assert.Equal(check, 1, count)
					}, 30*time.Second, 250*time.Millisecond)
				} else if !isText {
					exec(t, "alter table "+table+" alter reindex new_ix "+algo+" force_sync")
				}
				q := "select id from " + table + " order by l2_distance(v,'[1,2,3]') limit 1"
				if isText {
					q = "select id from " + table + " where match(body) against('alpha')"
				}
				require.Equal(t, "1", scalar(t, q))
				if isText {
					q = "select id from " + table + " where match(body) against('omega')"
				} else {
					q = "select id from " + table + " order by l2_distance(v,'[10,11,12]') limit 1"
				}
				require.Equal(t, "4", scalar(t, q))
				exec(t, "drop index new_ix on "+table)
			})
		}
	})
}
