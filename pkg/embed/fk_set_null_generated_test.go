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

package embed

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/stretchr/testify/require"
)

func TestFKSetNullRecomputesGeneratedColumns(t *testing.T) {
	defer func() { require.NoError(t, CloseBaseClusterTests()) }()
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()

		exec := func(t *testing.T, conn *sql.Conn, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		execFail := func(t *testing.T, conn *sql.Conn, query string, wantSubstr string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.Error(t, err, query)
			if wantSubstr != "" {
				require.True(t, strings.Contains(strings.ToLower(err.Error()), strings.ToLower(wantSubstr)),
					"query %s error %q does not contain %q", query, err.Error(), wantSubstr)
			}
		}
		queryRows := func(t *testing.T, conn *sql.Conn, query string) [][]string {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			var out [][]string
			for rows.Next() {
				vals := make([]sql.NullString, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				require.NoError(t, rows.Scan(ptrs...))
				row := make([]string, len(cols))
				for i, v := range vals {
					if v.Valid {
						row[i] = v.String
					} else {
						row[i] = "NULL"
					}
				}
				out = append(out, row)
			}
			require.NoError(t, rows.Err())
			return out
		}

		const dbName = "fk_issue_33591_embed"
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec(t, conn, "DROP DATABASE IF EXISTS "+dbName)
		exec(t, conn, "CREATE DATABASE "+dbName)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			_, _ = db.ExecContext(cleanup, "DROP DATABASE IF EXISTS "+dbName)
		}()
		exec(t, conn, "USE "+dbName)
		exec(t, conn, "SET foreign_key_checks = 1")

		t.Run("ddl_mysql_8_0_46_stored_generated_fk_rules", func(t *testing.T) {
			exec(t, conn, "CREATE TABLE ddl_p(id INT PRIMARY KEY)")

			// A. Direct FK on STORED generated column -> Error 3104 for mutating update or SET NULL, allowed for DELETE CASCADE / RESTRICT.
			execFail(t, conn, "CREATE TABLE ddl_a1(id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x*10) STORED, FOREIGN KEY(g) REFERENCES ddl_p(id) ON DELETE SET NULL)", "3104")
			execFail(t, conn, "CREATE TABLE ddl_a3(id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x*10) STORED, FOREIGN KEY(g) REFERENCES ddl_p(id) ON UPDATE CASCADE)", "3104")
			execFail(t, conn, "CREATE TABLE ddl_a4(id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x*10) STORED, FOREIGN KEY(g) REFERENCES ddl_p(id) ON UPDATE SET NULL)", "3104")
			exec(t, conn, "CREATE TABLE ddl_a2(id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x*10) STORED, FOREIGN KEY(g) REFERENCES ddl_p(id) ON DELETE CASCADE)")
			exec(t, conn, "CREATE TABLE ddl_a5(id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x*10) STORED, FOREIGN KEY(g) REFERENCES ddl_p(id) ON DELETE RESTRICT)")

			// B. Ordinary base column of STORED generated column -> Error 1215 for CREATE TABLE on any mutating FK; RESTRICT allowed.
			execFail(t, conn, "CREATE TABLE ddl_b1(id INT PRIMARY KEY, pid INT, g INT GENERATED ALWAYS AS (pid*10) STORED, FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE SET NULL)", "1215")
			execFail(t, conn, "CREATE TABLE ddl_b2(id INT PRIMARY KEY, pid INT, g INT GENERATED ALWAYS AS (pid*10) STORED, FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE CASCADE)", "1215")
			execFail(t, conn, "CREATE TABLE ddl_b3(id INT PRIMARY KEY, pid INT, g INT GENERATED ALWAYS AS (pid*10) STORED, FOREIGN KEY(pid) REFERENCES ddl_p(id) ON UPDATE CASCADE)", "1215")
			execFail(t, conn, "CREATE TABLE ddl_b4(id INT PRIMARY KEY, pid INT, g INT GENERATED ALWAYS AS (pid*10) STORED, FOREIGN KEY(pid) REFERENCES ddl_p(id) ON UPDATE SET NULL)", "1215")
			exec(t, conn, "CREATE TABLE ddl_b5(id INT PRIMARY KEY, pid INT, g INT GENERATED ALWAYS AS (pid*10) STORED, FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE RESTRICT)")

			// C. ALTER TABLE ADD FK: INPLACE -> 3192 (even with fk_checks=0), COPY -> 1215.
			exec(t, conn, "CREATE TABLE ddl_c1(id INT PRIMARY KEY, pid INT, g INT GENERATED ALWAYS AS (pid*10) STORED, KEY(pid))")
			exec(t, conn, "SET foreign_key_checks = 0")
			execFail(t, conn, "ALTER TABLE ddl_c1 ADD CONSTRAINT fk_c1 FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE SET NULL", "3192")
			exec(t, conn, "SET foreign_key_checks = 1")
			execFail(t, conn, "ALTER TABLE ddl_c1 ALGORITHM=COPY, ADD CONSTRAINT fk_c1_copy FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE SET NULL", "1215")

			// D. Reverse order: FK first, then ADD STORED column -> 1215; dropping FK first allows adding STORED column.
			exec(t, conn, "CREATE TABLE ddl_d1(id INT PRIMARY KEY, pid INT, CONSTRAINT fk_d1 FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE SET NULL)")
			execFail(t, conn, "ALTER TABLE ddl_d1 ADD COLUMN g INT GENERATED ALWAYS AS (pid*10) STORED", "1215")
			exec(t, conn, "ALTER TABLE ddl_d1 DROP FOREIGN KEY fk_d1")
			exec(t, conn, "ALTER TABLE ddl_d1 ADD COLUMN g INT GENERATED ALWAYS AS (pid*10) STORED")

			// E. Transitive dependency: pid -> VIRTUAL v -> STORED s -> 1215.
			execFail(t, conn, "CREATE TABLE ddl_e1(id INT PRIMARY KEY, pid INT, v INT GENERATED ALWAYS AS (pid+1) VIRTUAL, s INT GENERATED ALWAYS AS (v*10) STORED, FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE SET NULL)", "1215")
			execFail(t, conn, "CREATE TABLE ddl_e2(id INT PRIMARY KEY, pid INT, s1 INT GENERATED ALWAYS AS (pid+1) STORED, s2 INT GENERATED ALWAYS AS (s1*10) STORED, FOREIGN KEY(pid) REFERENCES ddl_p(id) ON DELETE SET NULL)", "1215")

			// F. Parent STORED generated key referenced by another table (with RESTRICT) stays valid.
			exec(t, conn, "CREATE TABLE ddl_ps(id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x*10) STORED, UNIQUE KEY ug(g))")
			exec(t, conn, "CREATE TABLE ddl_cs(id INT PRIMARY KEY, pg INT, FOREIGN KEY(pg) REFERENCES ddl_ps(g))")
		})

		t.Run("original_issue_33591_virtual_delete_replace_rollback_restrict", func(t *testing.T) {
			exec(t, conn, "CREATE TABLE p1(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE t1(
				id INT PRIMARY KEY,
				pid INT,
				g INT GENERATED ALWAYS AS (pid * 10) VIRTUAL,
				v INT,
				CONSTRAINT fk_t1_p1 FOREIGN KEY (pid) REFERENCES p1(id) ON DELETE SET NULL
			)`)
			exec(t, conn, "CREATE TABLE t1_restrict(id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p1(id) ON DELETE RESTRICT)")
			exec(t, conn, "INSERT INTO p1 VALUES (1), (2), (3)")
			exec(t, conn, "INSERT INTO t1(id, pid, v) VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300), (4, 3, 400)")
			exec(t, conn, "INSERT INTO t1_restrict VALUES (10, 3)")

			// 1) Multi-row child ON DELETE SET NULL
			exec(t, conn, "DELETE FROM p1 WHERE id = 1")
			freshConn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer freshConn.Close()
			exec(t, freshConn, "USE "+dbName)
			require.Equal(t, [][]string{
				{"1", "NULL", "NULL", "100"},
				{"2", "NULL", "NULL", "200"},
				{"3", "2", "20", "300"},
				{"4", "3", "30", "400"},
			}, queryRows(t, freshConn, "SELECT id, pid, g, v FROM t1 ORDER BY id"))
			require.Equal(t, [][]string{
				{"1", "1"}, {"2", "1"}, {"3", "1"}, {"4", "1"},
			}, queryRows(t, freshConn, "SELECT id, (g <=> pid * 10) FROM t1 ORDER BY id"))

			// 2) Transaction ROLLBACK restores (pid, g)
			exec(t, conn, "BEGIN")
			exec(t, conn, "DELETE FROM p1 WHERE id = 2")
			require.Equal(t, [][]string{{"3", "NULL", "NULL"}}, queryRows(t, conn, "SELECT id, pid, g FROM t1 WHERE id = 3"))
			exec(t, conn, "ROLLBACK")
			require.Equal(t, [][]string{{"3", "2", "20"}}, queryRows(t, freshConn, "SELECT id, pid, g FROM t1 WHERE id = 3"))

			// 3) Sibling RESTRICT failure rolls back earlier SET NULL atomically
			execFail(t, conn, "DELETE FROM p1 WHERE id = 3", "foreign key constraint fails")
			require.Equal(t, [][]string{{"4", "3", "30"}}, queryRows(t, freshConn, "SELECT id, pid, g FROM t1 WHERE id = 4"))

			// 4) Parent REPLACE triggers ON DELETE SET NULL and recomputes VIRTUAL g
			exec(t, conn, "REPLACE INTO p1 VALUES (2)")
			require.Equal(t, [][]string{
				{"1", "NULL", "NULL", "100"},
				{"2", "NULL", "NULL", "200"},
				{"3", "NULL", "NULL", "300"},
				{"4", "3", "30", "400"},
			}, queryRows(t, freshConn, "SELECT id, pid, g, v FROM t1 ORDER BY id"))
		})

		t.Run("virtual_chained_generated_unique_index_check_notnull", func(t *testing.T) {
			exec(t, conn, "CREATE TABLE p2(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE c2(
				id INT PRIMARY KEY,
				pid INT,
				fallback INT,
				g1 INT GENERATED ALWAYS AS (COALESCE(pid, fallback)) VIRTUAL,
				g2 INT GENERATED ALWAYS AS (g1 * 2) VIRTUAL,
				UNIQUE KEY ug1 (g1),
				KEY ig2 (g2),
				CHECK (g1 >= 0),
				FOREIGN KEY (pid) REFERENCES p2(id) ON DELETE SET NULL
			)`)
			exec(t, conn, "INSERT INTO p2 VALUES (1), (2), (3), (4)")
			// Row 1: pid=1, fallback=10 -> g1: 1->10, g2: 2->20
			// Row 2: pid=2, fallback=10 -> would collide with row 1's g1=10 on DELETE id=2
			// Row 3: pid=3, fallback=-5 -> would violate CHECK(g1 >= 0) on DELETE id=3
			// Row 4: pid=4, fallback=4 -> g1 stays 4 (unchanged UNIQUE key must succeed!)
			exec(t, conn, "INSERT INTO c2(id, pid, fallback) VALUES (1, 1, 10), (2, 2, 10), (3, 3, -5), (4, 4, 4)")

			// 1) Normal recomputation updates chained VIRTUAL g1, g2 and secondary/unique indexes
			exec(t, conn, "DELETE FROM p2 WHERE id = 1")
			require.Equal(t, [][]string{{"1", "NULL", "10", "20"}}, queryRows(t, conn, "SELECT id, pid, g1, g2 FROM c2 WHERE id = 1"))
			require.Equal(t, [][]string(nil), queryRows(t, conn, "SELECT id FROM c2 FORCE INDEX (ig2) WHERE g2 = 2"))
			require.Equal(t, [][]string{{"1"}}, queryRows(t, conn, "SELECT id FROM c2 FORCE INDEX (ig2) WHERE g2 = 20"))
			require.Equal(t, [][]string{{"1"}}, queryRows(t, conn, "SELECT id FROM c2 FORCE INDEX (ug1) WHERE g1 = 10"))

			// 2) Unchanged UNIQUE generated value (4 -> 4) must succeed without false duplicate error
			exec(t, conn, "DELETE FROM p2 WHERE id = 4")
			require.Equal(t, [][]string{{"4", "NULL", "4", "8"}}, queryRows(t, conn, "SELECT id, pid, g1, g2 FROM c2 WHERE id = 4"))

			// 3) Duplicate UNIQUE generated value (g1 becomes 10, colliding with row 1) must fail and roll back
			execFail(t, conn, "DELETE FROM p2 WHERE id = 2", "Duplicate entry")
			require.Equal(t, [][]string{{"2", "2", "2", "4"}}, queryRows(t, conn, "SELECT id, pid, g1, g2 FROM c2 WHERE id = 2"))

			// 4) CHECK constraint failure on recomputed generated value must fail and roll back
			execFail(t, conn, "DELETE FROM p2 WHERE id = 3", "check constraint")
			require.Equal(t, [][]string{{"3", "3", "3", "6"}}, queryRows(t, conn, "SELECT id, pid, g1, g2 FROM c2 WHERE id = 3"))

			// 5) NOT NULL generated column becoming NULL on SET NULL must fail and roll back
			exec(t, conn, "CREATE TABLE p2nn(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE c2nn(
				id INT PRIMARY KEY,
				pid INT,
				g INT GENERATED ALWAYS AS (pid + 1) VIRTUAL NOT NULL,
				FOREIGN KEY (pid) REFERENCES p2nn(id) ON DELETE SET NULL
			)`)
			exec(t, conn, "INSERT INTO p2nn VALUES (1)")
			exec(t, conn, "INSERT INTO c2nn(id, pid) VALUES (1, 1)")
			execFail(t, conn, "DELETE FROM p2nn WHERE id = 1", "null")
			require.Equal(t, [][]string{{"1", "1", "2"}}, queryRows(t, conn, "SELECT id, pid, g FROM c2nn"))
		})

		t.Run("diamond_set_null_and_multi_fk_replace_with_unique_virtual", func(t *testing.T) {
			exec(t, conn, "CREATE TABLE dp(id INT PRIMARY KEY)")
			exec(t, conn, "CREATE TABLE da(id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES dp(id) ON DELETE CASCADE)")
			exec(t, conn, "CREATE TABLE db(id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES dp(id) ON DELETE CASCADE)")
			exec(t, conn, `CREATE TABLE dchild(
				id INT PRIMARY KEY,
				aid INT,
				bid INT,
				g INT GENERATED ALWAYS AS (COALESCE(aid, 0) * 100 + COALESCE(bid, 0)) VIRTUAL,
				UNIQUE KEY ug (g),
				FOREIGN KEY (aid) REFERENCES da(id) ON DELETE SET NULL,
				FOREIGN KEY (bid) REFERENCES db(id) ON DELETE SET NULL
			)`)
			exec(t, conn, "INSERT INTO dp VALUES (1), (2)")
			exec(t, conn, "INSERT INTO da VALUES (10, 1), (11, 2)")
			exec(t, conn, "INSERT INTO db VALUES (20, 1), (21, 2)")
			exec(t, conn, "INSERT INTO dchild(id, aid, bid) VALUES (100, 10, 20), (101, 10, 21), (102, 11, 20)")
			exec(t, conn, "DELETE FROM dp WHERE id = 1")
			require.Equal(t, [][]string{
				{"100", "NULL", "NULL", "0"},
				{"101", "NULL", "21", "21"},
				{"102", "11", "NULL", "1100"},
			}, queryRows(t, conn, "SELECT id, aid, bid, g FROM dchild ORDER BY id"))

			// Multi-FK REPLACE hitting combinedSetNull + UNIQUE(g) unchanged & true duplicate collision
			exec(t, conn, "CREATE TABLE rp2(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE rc2(
				id INT PRIMARY KEY,
				p1 INT,
				p2 INT,
				fb INT,
				g INT GENERATED ALWAYS AS (COALESCE(p1, fb) + COALESCE(p2, 0)) VIRTUAL,
				UNIQUE KEY ug (g),
				FOREIGN KEY (p1) REFERENCES rp2(id) ON DELETE SET NULL,
				FOREIGN KEY (p2) REFERENCES rp2(id) ON DELETE SET NULL
			)`)
			exec(t, conn, "INSERT INTO rp2 VALUES (1), (2)")
			exec(t, conn, "INSERT INTO rc2(id, p1, p2, fb) VALUES (1, 1, NULL, 1), (2, 2, 1, 1)")
			exec(t, conn, "REPLACE INTO rp2 VALUES (1)")
			require.Equal(t, [][]string{
				{"1", "NULL", "NULL", "1"},
				{"2", "2", "NULL", "2"},
			}, queryRows(t, conn, "SELECT id, p1, p2, g FROM rc2 ORDER BY id"))
			execFail(t, conn, "REPLACE INTO rp2 VALUES (2)", "Duplicate entry")
			require.Equal(t, [][]string{
				{"1", "NULL", "NULL", "1"},
				{"2", "2", "NULL", "2"},
			}, queryRows(t, conn, "SELECT id, p1, p2, g FROM rc2 ORDER BY id"))
		})

		t.Run("ordinary_cascade_alongside_virtual_generated_column", func(t *testing.T) {
			exec(t, conn, "CREATE TABLE mix_p(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE mix_mid(
				id INT PRIMARY KEY,
				pid INT,
				tag INT,
				g INT GENERATED ALWAYS AS (COALESCE(pid, 99) + tag) VIRTUAL,
				UNIQUE KEY up (pid, tag),
				KEY ig (g),
				FOREIGN KEY (pid) REFERENCES mix_p(id) ON DELETE SET NULL
			)`)
			exec(t, conn, `CREATE TABLE mix_leaf(
				id INT PRIMARY KEY,
				lp INT,
				ltag INT,
				lg INT GENERATED ALWAYS AS (COALESCE(lp, 50) + ltag) VIRTUAL,
				FOREIGN KEY (lp, ltag) REFERENCES mix_mid(pid, tag) ON UPDATE CASCADE
			)`)
			exec(t, conn, "INSERT INTO mix_p VALUES (1), (2)")
			exec(t, conn, "INSERT INTO mix_mid(id, pid, tag) VALUES (1, 1, 5), (2, 2, 6)")
			exec(t, conn, "INSERT INTO mix_leaf(id, lp, ltag) VALUES (10, 1, 5), (20, 2, 6)")
			exec(t, conn, "DELETE FROM mix_p WHERE id = 1")
			require.Equal(t, [][]string{
				{"1", "NULL", "5", "104"},
				{"2", "2", "6", "8"},
			}, queryRows(t, conn, "SELECT id, pid, tag, g FROM mix_mid ORDER BY id"))
			require.Equal(t, [][]string{
				{"10", "NULL", "5", "55"},
				{"20", "2", "6", "8"},
			}, queryRows(t, conn, "SELECT id, lp, ltag, lg FROM mix_leaf ORDER BY id"))
			require.Equal(t, [][]string{{"1"}}, queryRows(t, conn, "SELECT id FROM mix_mid FORCE INDEX (ig) WHERE g = 104"))

			// Symmetric REPLACE path recomputes mix_mid.g and cascaded mix_leaf.lg too
			exec(t, conn, "REPLACE INTO mix_p VALUES (2)")
			require.Equal(t, [][]string{
				{"1", "NULL", "5", "104"},
				{"2", "NULL", "6", "105"},
			}, queryRows(t, conn, "SELECT id, pid, tag, g FROM mix_mid ORDER BY id"))
			require.Equal(t, [][]string{
				{"10", "NULL", "5", "55"},
				{"20", "NULL", "6", "56"},
			}, queryRows(t, conn, "SELECT id, lp, ltag, lg FROM mix_leaf ORDER BY id"))
		})

		t.Run("preflight_review_regressions_composite_parent_outgoing_fk_forward_ddl_dual_role", func(t *testing.T) {
			// 1. Composite parent key UNIQUE(pid, g) where g is STORED depending only on x (NOT pid):
			// DELETE p(1) must still propagate pid=NULL to leaf via ON UPDATE CASCADE.
			exec(t, conn, "CREATE TABLE comp_p(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE comp_mid(
				id INT PRIMARY KEY,
				pid INT,
				x INT,
				g INT GENERATED ALWAYS AS (x * 10) STORED,
				UNIQUE KEY u_pid_g (pid, g),
				FOREIGN KEY (pid) REFERENCES comp_p(id) ON DELETE SET NULL
			)`)
			exec(t, conn, `CREATE TABLE comp_leaf(
				id INT PRIMARY KEY,
				a INT,
				b INT,
				FOREIGN KEY (a, b) REFERENCES comp_mid(pid, g) ON UPDATE CASCADE
			)`)
			exec(t, conn, "INSERT INTO comp_p VALUES (1), (2)")
			exec(t, conn, "INSERT INTO comp_mid(id, pid, x) VALUES (1, 1, 7), (2, 2, 8)")
			exec(t, conn, "INSERT INTO comp_leaf VALUES (10, 1, 70), (20, 2, 80)")
			exec(t, conn, "DELETE FROM comp_p WHERE id = 1")
			require.Equal(t, [][]string{
				{"1", "NULL", "70"},
				{"2", "2", "80"},
			}, queryRows(t, conn, "SELECT id, pid, g FROM comp_mid ORDER BY id"))
			require.Equal(t, [][]string{
				{"10", "NULL", "70"},
				{"20", "2", "80"},
			}, queryRows(t, conn, "SELECT id, a, b FROM comp_leaf ORDER BY id"))

			// 2. Outgoing FK on recomputed VIRTUAL generated column g = COALESCE(pid, 99) -> q(id):
			// Must reject and roll back atomically when q(99) is absent, and succeed when q(99) exists (DELETE & REPLACE).
			exec(t, conn, "CREATE TABLE out_p(id INT PRIMARY KEY)")
			exec(t, conn, "CREATE TABLE out_q(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE out_c(
				id INT PRIMARY KEY,
				pid INT,
				g INT GENERATED ALWAYS AS (COALESCE(pid, 99)) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES out_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES out_q(id) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO out_p VALUES (1), (2)")
			exec(t, conn, "INSERT INTO out_q VALUES (1), (2)")
			exec(t, conn, "INSERT INTO out_c(id, pid) VALUES (10, 1), (20, 2)")
			execFail(t, conn, "DELETE FROM out_p WHERE id = 1", "foreign key constraint fails")
			require.Equal(t, [][]string{{"10", "1", "1"}, {"20", "2", "2"}}, queryRows(t, conn, "SELECT id, pid, g FROM out_c ORDER BY id"))
			execFail(t, conn, "REPLACE INTO out_p VALUES (2)", "foreign key constraint fails")
			require.Equal(t, [][]string{{"10", "1", "1"}, {"20", "2", "2"}}, queryRows(t, conn, "SELECT id, pid, g FROM out_c ORDER BY id"))
			exec(t, conn, "INSERT INTO out_q VALUES (99)")
			exec(t, conn, "DELETE FROM out_p WHERE id = 1")
			exec(t, conn, "REPLACE INTO out_p VALUES (2)")
			require.Equal(t, [][]string{{"10", "NULL", "99"}, {"20", "NULL", "99"}}, queryRows(t, conn, "SELECT id, pid, g FROM out_c ORDER BY id"))

			// 3. foreign_key_checks=0 with missing parent must reject invalid child at CREATE TABLE time,
			// leaving no invalid table so creating the valid parent afterwards succeeds.
			exec(t, conn, "SET foreign_key_checks = 0")
			execFail(t, conn, "CREATE TABLE fwd_bad_base(id INT PRIMARY KEY, pid INT, g INT GENERATED ALWAYS AS (pid*10) STORED, FOREIGN KEY(pid) REFERENCES fwd_missing_p(id) ON DELETE SET NULL)", "1215")
			execFail(t, conn, "CREATE TABLE fwd_bad_gen(id INT PRIMARY KEY, x INT, g INT GENERATED ALWAYS AS (x*10) STORED, FOREIGN KEY(g) REFERENCES fwd_missing_p(id) ON UPDATE CASCADE)", "3104")
			exec(t, conn, "SET foreign_key_checks = 1")
			exec(t, conn, "CREATE TABLE fwd_missing_p(id INT PRIMARY KEY)")

			// 4. Dual-role STORED s1 -> STORED s2 rejects FOREIGN KEY(s1) ON DELETE CASCADE (1215).
			execFail(t, conn, "CREATE TABLE ddl_dual_s(id INT PRIMARY KEY, x INT, s1 INT GENERATED ALWAYS AS (x+1) STORED, s2 INT GENERATED ALWAYS AS (s1*10) STORED, FOREIGN KEY(s1) REFERENCES fwd_missing_p(id) ON DELETE CASCADE)", "1215")

			// 5. Self-referencing DELETE recomputing VIRTUAL g to the deleted parent key 99 must fail 1452 & roll back.
			exec(t, conn, `CREATE TABLE sr_c(
				id INT PRIMARY KEY,
				pid INT,
				fb INT,
				g INT GENERATED ALWAYS AS (CASE WHEN pid IS NULL THEN fb ELSE NULL END) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES sr_c(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES sr_c(id) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO sr_c(id, pid, fb) VALUES (99, NULL, NULL), (10, 99, 99)")
			execFail(t, conn, "DELETE FROM sr_c WHERE id = 99", "foreign key constraint fails")
			require.Equal(t, [][]string{
				{"10", "99", "99", "NULL"},
				{"99", "NULL", "NULL", "NULL"},
			}, queryRows(t, conn, "SELECT id, pid, fb, g FROM sr_c ORDER BY id"))
			// Positive self-ref control: pointing fb to surviving row 10 succeeds.
			exec(t, conn, "UPDATE sr_c SET fb = 10 WHERE id = 10")
			exec(t, conn, "DELETE FROM sr_c WHERE id = 99")
			require.Equal(t, [][]string{{"10", "NULL", "10", "10"}}, queryRows(t, conn, "SELECT id, pid, fb, g FROM sr_c ORDER BY id"))

			// 6. REPLACE where parent out_q(99) also undergoes sibling ON DELETE SET NULL survives and satisfies out_c.g=99.
			exec(t, conn, "CREATE TABLE rq_p(id INT PRIMARY KEY)")
			exec(t, conn, "CREATE TABLE rq_q(id INT PRIMARY KEY, owner INT, FOREIGN KEY (owner) REFERENCES rq_p(id) ON DELETE SET NULL)")
			exec(t, conn, `CREATE TABLE rq_c(
				id INT PRIMARY KEY,
				pid INT,
				g INT GENERATED ALWAYS AS (COALESCE(pid, 99)) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES rq_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES rq_q(id) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO rq_p VALUES (1)")
			exec(t, conn, "INSERT INTO rq_q VALUES (1, NULL), (99, 1)")
			exec(t, conn, "INSERT INTO rq_c(id, pid) VALUES (10, 1)")
			exec(t, conn, "REPLACE INTO rq_p VALUES (1)")
			require.Equal(t, [][]string{{"1", "NULL"}, {"99", "NULL"}}, queryRows(t, conn, "SELECT id, owner FROM rq_q ORDER BY id"))
			require.Equal(t, [][]string{{"10", "NULL", "99"}}, queryRows(t, conn, "SELECT id, pid, g FROM rq_c ORDER BY id"))

			// 6b. REPLACE where parent rq2_q(99) is deleted by a SECOND ON DELETE CASCADE edge must fail 1452 & roll back.
			exec(t, conn, "CREATE TABLE rq2_p(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE rq2_q(
				id INT PRIMARY KEY,
				pa INT,
				pb INT,
				FOREIGN KEY (pa) REFERENCES rq2_p(id) ON DELETE CASCADE,
				FOREIGN KEY (pb) REFERENCES rq2_p(id) ON DELETE CASCADE
			)`)
			exec(t, conn, `CREATE TABLE rq2_c(
				id INT PRIMARY KEY,
				pid INT,
				g INT GENERATED ALWAYS AS (COALESCE(pid, 99)) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES rq2_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES rq2_q(id) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO rq2_p VALUES (1)")
			exec(t, conn, "INSERT INTO rq2_q VALUES (1, NULL, NULL), (99, NULL, 1)")
			exec(t, conn, "INSERT INTO rq2_c(id, pid) VALUES (10, 1)")
			execFail(t, conn, "REPLACE INTO rq2_p VALUES (1)", "foreign key constraint fails")
			require.Equal(t, [][]string{{"1", "NULL", "NULL"}, {"99", "NULL", "1"}}, queryRows(t, conn, "SELECT id, pa, pb FROM rq2_q ORDER BY id"))
			require.Equal(t, [][]string{{"10", "1", "1"}}, queryRows(t, conn, "SELECT id, pid, g FROM rq2_c ORDER BY id"))

			// 7. Concurrent 2-connection shared lock test (M3): wait on lockservice
			// GetWaitingList until T2 is actually blocked by T1's shared lock on lock_q(99),
			// and verify an unrelated parent key lock_q(50) can still be deleted concurrently.
			exec(t, conn, "CREATE TABLE lock_p(id INT PRIMARY KEY)")
			exec(t, conn, "CREATE TABLE lock_q(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE lock_c(
				id INT PRIMARY KEY,
				pid INT,
				g INT GENERATED ALWAYS AS (COALESCE(pid, 99)) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES lock_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES lock_q(id) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO lock_p VALUES (1)")
			exec(t, conn, "INSERT INTO lock_q VALUES (1), (50), (99)")
			exec(t, conn, "INSERT INTO lock_c(id, pid) VALUES (10, 1)")

			conn2, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn2.Close()
			exec(t, conn2, "USE "+dbName)
			exec(t, conn2, "SET foreign_key_checks = 1")

			conn3, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn3.Close()
			exec(t, conn3, "USE "+dbName)
			exec(t, conn3, "SET foreign_key_checks = 1")

			getConnID := func(c *sql.Conn) uint32 {
				var id uint32
				require.NoError(t, c.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id))
				return id
			}
			conn1ID := getConnID(conn)
			conn2ID := getConnID(conn2)
			ls := lockservice.GetLockServiceByServiceID(cn.ServiceID())
			require.NotNil(t, ls)
			provider := cn.RawService().(interface {
				SessionMgr() *queryservice.SessionManager
			})
			lookupTxnID := func(connID uint32) uuid.UUID {
				for _, session := range provider.SessionMgr().GetAllSessions() {
					if identity, ok := session.(interface {
						GetTxnId() uuid.UUID
						GetConnectionID() uint32
					}); ok && identity.GetConnectionID() == connID {
						return identity.GetTxnId()
					}
				}
				return uuid.UUID{}
			}
			waitForLockWaiter := func(holderConnID, waiterConnID uint32, desc string) {
				t.Helper()
				require.Eventually(t, func() bool {
					hID := lookupTxnID(holderConnID)
					wID := lookupTxnID(waiterConnID)
					if hID == (uuid.UUID{}) || wID == (uuid.UUID{}) {
						return false
					}
					found, waiters, err := ls.GetWaitingList(ctx, hID[:])
					if err != nil || !found {
						return false
					}
					for _, w := range waiters {
						if bytes.Equal(w.TxnID, wID[:]) {
							return true
						}
					}
					return false
				}, 10*time.Second, 20*time.Millisecond, desc)
			}

			exec(t, conn, "BEGIN")
			exec(t, conn, "DELETE FROM lock_p WHERE id = 1")
			// Unrelated key lock_q(50) must not be blocked by point shared lock on lock_q(99).
			exec(t, conn3, "DELETE FROM lock_q WHERE id = 50")

			t2Done := make(chan error, 1)
			go func() {
				_, err := conn2.ExecContext(ctx, "DELETE FROM lock_q WHERE id = 99")
				t2Done <- err
			}()
			waitForLockWaiter(conn1ID, conn2ID, "T2 DELETE FROM lock_q(99) must wait on T1's shared lock")
			exec(t, conn, "COMMIT")
			t2Err := <-t2Done
			require.Error(t, t2Err, "T2 DELETE FROM lock_q(99) must fail after T1 commits lock_c.g=99")
			require.Contains(t, strings.ToLower(t2Err.Error()), "foreign key constraint fails")
			require.Equal(t, [][]string{{"1"}, {"99"}}, queryRows(t, conn2, "SELECT id FROM lock_q ORDER BY id"))
			require.Equal(t, [][]string{{"10", "NULL", "99"}}, queryRows(t, conn2, "SELECT id, pid, g FROM lock_c ORDER BY id"))

			// 8. H1: REPLACE cross-parent diamond CASCADE -> SET NULL with UNIQUE(g) on second branch
			// and overlapping same-row hits must keep base table and hidden UNIQUE index consistent.
			exec(t, conn, "CREATE TABLE rd_p(id INT PRIMARY KEY)")
			exec(t, conn, "CREATE TABLE rd_a(id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES rd_p(id) ON DELETE CASCADE)")
			exec(t, conn, "CREATE TABLE rd_b(id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES rd_p(id) ON DELETE CASCADE)")
			exec(t, conn, `CREATE TABLE rd_c(
				id INT PRIMARY KEY,
				aid INT,
				bid INT,
				g INT GENERATED ALWAYS AS (COALESCE(bid, 0)) VIRTUAL,
				g2 INT GENERATED ALWAYS AS (COALESCE(aid, 0) * 100 + COALESCE(bid, 0)) VIRTUAL,
				UNIQUE KEY ug (g),
				UNIQUE KEY ug2 (g2),
				FOREIGN KEY (aid) REFERENCES rd_a(id) ON DELETE SET NULL,
				FOREIGN KEY (bid) REFERENCES rd_b(id) ON DELETE SET NULL
			)`)
			exec(t, conn, "INSERT INTO rd_p VALUES (1), (2)")
			exec(t, conn, "INSERT INTO rd_a VALUES (10, 1), (11, 2)")
			exec(t, conn, "INSERT INTO rd_b VALUES (20, 1), (21, 2)")
			// Row 100 hits ONLY second branch (b->c); row 101 hits BOTH branches (a->c and b->c).
			exec(t, conn, "INSERT INTO rd_c(id, aid, bid) VALUES (100, NULL, 20), (101, 11, 21)")
			exec(t, conn, "REPLACE INTO rd_p VALUES (1)")
			require.Equal(t, [][]string{
				{"100", "NULL", "NULL", "0", "0"},
				{"101", "11", "21", "21", "1121"},
			}, queryRows(t, conn, "SELECT id, aid, bid, g, g2 FROM rd_c ORDER BY id"))
			// Prove hidden UNIQUE index ug removed old key 20 and inserted new key 0.
			require.Equal(t, [][]string{{"100"}}, queryRows(t, conn, "SELECT id FROM rd_c FORCE INDEX (ug) WHERE g = 0"))
			require.Empty(t, queryRows(t, conn, "SELECT id FROM rd_c FORCE INDEX (ug) WHERE g = 20"))
			execFail(t, conn, "INSERT INTO rd_c(id, aid, bid) VALUES (102, NULL, NULL)", "duplicate entry")
			// Overlapping diamond hit on row 101 via REPLACE INTO rd_p VALUES (2): collides with g=0 on row 100 -> rolls back!
			execFail(t, conn, "REPLACE INTO rd_p VALUES (2)", "duplicate entry")
			require.Equal(t, [][]string{
				{"100", "NULL", "NULL", "0", "0"},
				{"101", "11", "21", "21", "1121"},
			}, queryRows(t, conn, "SELECT id, aid, bid, g, g2 FROM rd_c ORDER BY id"))
			// Delete row 100 so g=0 is free, then REPLACE INTO rd_p VALUES (2) merges BOTH aid and bid -> (NULL, NULL, 0, 0).
			exec(t, conn, "DELETE FROM rd_c WHERE id = 100")
			exec(t, conn, "REPLACE INTO rd_p VALUES (2)")
			require.Equal(t, [][]string{
				{"101", "NULL", "NULL", "0", "0"},
			}, queryRows(t, conn, "SELECT id, aid, bid, g, g2 FROM rd_c ORDER BY id"))
			require.Equal(t, [][]string{{"101"}}, queryRows(t, conn, "SELECT id FROM rd_c FORCE INDEX (ug) WHERE g = 0"))
			require.Equal(t, [][]string{{"101"}}, queryRows(t, conn, "SELECT id FROM rd_c FORCE INDEX (ug2) WHERE g2 = 0"))

			// 9. H2: Prefix-key outgoing FK (Shared table lock on p) MUST NOT drop
			// root DELETE's Exclusive write lock on p.
			exec(t, conn, "CREATE TABLE pfx_p(id INT PRIMARY KEY, k INT, seq INT, UNIQUE KEY uk (k, seq))")
			exec(t, conn, `CREATE TABLE pfx_c(
				id INT PRIMARY KEY,
				pid INT,
				g INT GENERATED ALWAYS AS (CASE WHEN pid IS NULL THEN 99 ELSE NULL END) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES pfx_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES pfx_p(k) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO pfx_p VALUES (1, 10, 1), (2, 99, 1)")
			exec(t, conn, "INSERT INTO pfx_c(id, pid) VALUES (10, 1)")
			exec(t, conn, "BEGIN")
			exec(t, conn, "DELETE FROM pfx_p WHERE id = 1")
			pfxT2Done := make(chan error, 1)
			go func() {
				_, err := conn2.ExecContext(ctx, "UPDATE pfx_p SET seq = 2 WHERE id = 1")
				pfxT2Done <- err
			}()
			waitForLockWaiter(conn1ID, conn2ID, "T2 UPDATE on pfx_p(1) must block on T1's Exclusive lock")
			exec(t, conn, "COMMIT")
			require.NoError(t, <-pfxT2Done)
			require.Equal(t, [][]string{{"2", "99", "1"}}, queryRows(t, conn, "SELECT id, k, seq FROM pfx_p ORDER BY id"))
			require.Equal(t, [][]string{{"10", "NULL", "99"}}, queryRows(t, conn, "SELECT id, pid, g FROM pfx_c ORDER BY id"))

			// 10. H3: Self-referencing mixed TIME precision (TIME(3) -> TIME(0)) must match
			// surviving parent on DELETE and REPLACE, reject missing parent, while cross-table
			// mixed TIME precision still rejects.
			exec(t, conn, "CREATE TABLE tm_p(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE tm_c(
				id TIME(0) PRIMARY KEY,
				pid INT,
				fb TIME(3),
				g TIME(3) GENERATED ALWAYS AS (CASE WHEN pid IS NULL THEN fb ELSE NULL END) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES tm_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES tm_c(id) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO tm_p VALUES (1), (2)")
			exec(t, conn, "INSERT INTO tm_c(id, pid, fb) VALUES ('01:02:03', NULL, NULL), ('02:03:04', 1, '01:02:03.000'), ('03:04:05', 2, '01:02:03.000')")
			exec(t, conn, "DELETE FROM tm_p WHERE id = 1")
			require.Equal(t, [][]string{
				{"01:02:03", "NULL", "NULL", "NULL"},
				{"02:03:04", "NULL", "01:02:03.000", "01:02:03.000"},
				{"03:04:05", "2", "01:02:03.000", "NULL"},
			}, queryRows(t, conn, "SELECT id, pid, fb, g FROM tm_c ORDER BY id"))
			exec(t, conn, "REPLACE INTO tm_p VALUES (2)")
			require.Equal(t, [][]string{
				{"01:02:03", "NULL", "NULL", "NULL"},
				{"02:03:04", "NULL", "01:02:03.000", "01:02:03.000"},
				{"03:04:05", "NULL", "01:02:03.000", "01:02:03.000"},
			}, queryRows(t, conn, "SELECT id, pid, fb, g FROM tm_c ORDER BY id"))
			// Missing self-ref parent fails 1452 and rolls back.
			exec(t, conn, "INSERT INTO tm_p VALUES (3)")
			exec(t, conn, "INSERT INTO tm_c(id, pid, fb) VALUES ('04:05:06', 3, '09:09:09.000')")
			execFail(t, conn, "DELETE FROM tm_p WHERE id = 3", "foreign key constraint fails")
			require.Equal(t, [][]string{{"04:05:06", "3", "09:09:09.000", "NULL"}}, queryRows(t, conn, "SELECT id, pid, fb, g FROM tm_c WHERE id = '04:05:06'"))
			// Cross-table mixed TIME(3) -> TIME(0) still fails packed-width check.
			exec(t, conn, "CREATE TABLE tm_x_parent(id TIME(0) PRIMARY KEY)")
			exec(t, conn, "CREATE TABLE tm_x_p(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE tm_x_c(
				id INT PRIMARY KEY,
				pid INT,
				fb TIME(3),
				g TIME(3) GENERATED ALWAYS AS (CASE WHEN pid IS NULL THEN fb ELSE NULL END) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES tm_x_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g) REFERENCES tm_x_parent(id) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO tm_x_parent VALUES ('01:02:03')")
			exec(t, conn, "INSERT INTO tm_x_p VALUES (1)")
			exec(t, conn, "INSERT INTO tm_x_c(id, pid, fb) VALUES (10, 1, '01:02:03.000')")
			execFail(t, conn, "DELETE FROM tm_x_p WHERE id = 1", "foreign key constraint fails")

			// 11. H2 RC-retry: two distinct prefix-FK parent tables (rc_q1 < rc_q2).
			// T0 holds an Exclusive lock on rc_q1(2) and commits while T1 waits to
			// acquire rc_q1's pre-pipeline Shared table lock, forcing an ordinary RC
			// retry (defChanged=false) BEFORE T1 ever touches rc_q2. After retry, T1
			// MUST still acquire rc_q2's Shared table lock (allowing concurrent
			// FOR SHARE NOWAIT reads while blocking T2's DELETE on rc_q2).
			exec(t, conn, "CREATE TABLE rc_q1(id INT PRIMARY KEY, k INT, seq INT, UNIQUE KEY uk(k, seq))")
			exec(t, conn, "CREATE TABLE rc_q2(id INT PRIMARY KEY, k INT, seq INT, UNIQUE KEY uk(k, seq))")
			exec(t, conn, "CREATE TABLE rc_p(id INT PRIMARY KEY)")
			exec(t, conn, `CREATE TABLE rc_c(
				id INT PRIMARY KEY,
				pid INT,
				g1 INT GENERATED ALWAYS AS (CASE WHEN pid IS NULL THEN 99 ELSE NULL END) VIRTUAL,
				g2 INT GENERATED ALWAYS AS (CASE WHEN pid IS NULL THEN 88 ELSE NULL END) VIRTUAL,
				FOREIGN KEY (pid) REFERENCES rc_p(id) ON DELETE SET NULL,
				FOREIGN KEY (g1) REFERENCES rc_q1(k) ON DELETE RESTRICT,
				FOREIGN KEY (g2) REFERENCES rc_q2(k) ON DELETE RESTRICT
			)`)
			exec(t, conn, "INSERT INTO rc_q1 VALUES (1, 99, 1), (2, 50, 1)")
			exec(t, conn, "INSERT INTO rc_q2 VALUES (1, 88, 1)")
			exec(t, conn, "INSERT INTO rc_p VALUES (1)")
			exec(t, conn, "INSERT INTO rc_c(id, pid) VALUES (10, 1)")

			conn0, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn0.Close()
			exec(t, conn0, "USE "+dbName)
			exec(t, conn0, "SET foreign_key_checks = 1")
			conn0ID := getConnID(conn0)

			// T0 acquires Exclusive lock on rc_q1(2) before T1 starts.
			exec(t, conn0, "BEGIN")
			exec(t, conn0, "UPDATE rc_q1 SET seq = 2 WHERE id = 2")

			// Pin T1's RC snapshot before T0 commits so T0's commit triggers ErrTxnNeedRetry.
			exec(t, conn, "BEGIN")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, conn, "SELECT id FROM rc_p WHERE id = 1"))

			rcT1Done := make(chan error, 1)
			go func() {
				_, err := conn.ExecContext(ctx, "DELETE FROM rc_p WHERE id = 1")
				rcT1Done <- err
			}()
			waitForLockWaiter(conn0ID, conn1ID, "T1 DELETE FROM rc_p must wait on T0's lock on rc_q1")

			// T0 commits -> advances rc_q1 committed TS -> T1 hits RC retry before locking rc_q2.
			exec(t, conn0, "COMMIT")
			require.NoError(t, <-rcT1Done, "T1 DELETE FROM rc_p must succeed after RC retry")

			// Verify rc_q2's lock is strictly Shared (does not block FOR SHARE NOWAIT),
			// while concurrent DELETE on rc_q2(1) MUST wait on T1 and fail 1451 after T1 commits.
			exec(t, conn3, "BEGIN")
			require.Equal(t, [][]string{{"1"}}, queryRows(t, conn3, "SELECT id FROM rc_q2 WHERE id = 1 FOR SHARE NOWAIT"))
			exec(t, conn3, "COMMIT")

			rcT2Done := make(chan error, 1)
			go func() {
				_, err := conn2.ExecContext(ctx, "DELETE FROM rc_q2 WHERE id = 1")
				rcT2Done <- err
			}()
			waitForLockWaiter(conn1ID, conn2ID, "T2 DELETE FROM rc_q2(1) must wait on T1's post-retry Shared table lock")
			exec(t, conn, "COMMIT")
			rcT2Err := <-rcT2Done
			require.Error(t, rcT2Err, "T2 DELETE FROM rc_q2(1) must fail after T1 commits rc_c.g2=88")
			require.Contains(t, strings.ToLower(rcT2Err.Error()), "foreign key constraint fails")
			require.Equal(t, [][]string{{"1", "88", "1"}}, queryRows(t, conn2, "SELECT id, k, seq FROM rc_q2 ORDER BY id"))
			require.Equal(t, [][]string{{"10", "NULL", "99", "88"}}, queryRows(t, conn2, "SELECT id, pid, g1, g2 FROM rc_c ORDER BY id"))
		})
	})
}
