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
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/stretchr/testify/require"
)

// The two branch values have a correct NDV, but an even split estimate makes
// the four-row delete read the complete hidden indexes.
func TestIndexedEqualityPrunesDeleteMaintenance(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?readTimeout=30s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		cn2, err := cluster.GetCNService(1)
		require.NoError(t, err)
		db2, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?readTimeout=30s", cn2.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db2.Close()
		conn2, err := db2.Conn(ctx)
		require.NoError(t, err)
		defer conn2.Close()
		writer := cn.RawService().(cnservice.Service).GetTxnClient()
		reader := cn2.RawService().(cnservice.Service).GetTxnClient()
		waitForCN0Commit := func() {
			t.Helper()
			commitTS := writer.GetLatestCommitTS()
			require.False(t, commitTS.IsEmpty())
			applied, err := reader.WaitLogTailAppliedAt(ctx, commitTS)
			require.NoError(t, err)
			require.True(t, commitTS.Less(applied))
		}
		mustExec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err)
		}

		const table = "qa_indexed_eq_delete.records"
		mustExec("create database qa_indexed_eq_delete")
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			_, err := conn.ExecContext(cleanupCtx, "drop database qa_indexed_eq_delete")
			if err != nil {
				t.Error(err)
			}
		}()
		mustExec("create table " + table + ` (
			row_key varchar(64) primary key, workspace varchar(64) not null,
			group_key varchar(64) not null, owner_key varchar(64) not null,
			token_key varchar(64) not null,
			index idx_group(group_key), index idx_token(owner_key, token_key))`)
		// Reach the costing threshold and keep the rare keys in the last
		// primary-key-ordered block so the block bounds can distinguish them.
		mustExec("insert into " + table + `
			select lpad(cast(result as char), 8, '0'), 'workspace',
				if(result > 49996, 'rare', 'common'),
				md5(concat('case-', floor(result / 8))), md5(concat('token-', result))
			from generate_series(1, 50000) g`)
		mustExec("analyze table " + table)
		mustExec("select mo_ctl('dn','flush','" + table + "')")

		readPlan := func(queryer interface {
			QueryContext(context.Context, string, ...any) (*sql.Rows, error)
		}, statement string) string {
			t.Helper()
			rows, err := queryer.QueryContext(ctx, statement)
			require.NoError(t, err)
			defer rows.Close()
			var explain strings.Builder
			for rows.Next() {
				var line string
				require.NoError(t, rows.Scan(&line))
				explain.WriteString(line)
				explain.WriteByte('\n')
			}
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
			return explain.String()
		}
		checkIndexRows := func(text string, indexRows int) {
			t.Helper()
			hidden := regexp.MustCompile(`Table Scan on [^\n]*\.(__mo_index_secondary_[^\n ]*)[^\n]*\n[^\n]*inputRows=([0-9]+)`).FindAllStringSubmatch(text, -1)
			require.Len(t, hidden, 2, text)
			require.NotEqual(t, hidden[0][1], hidden[1][1], text)
			for _, scan := range hidden {
				require.Equal(t, fmt.Sprint(indexRows), scan[2], text)
			}
		}
		checkDelete := func(tx *sql.Tx, filter string, indexRows int) string {
			t.Helper()
			text := readPlan(tx, "explain analyze delete from "+table+filter)
			checkIndexRows(text, indexRows)
			var count int
			require.NoError(t, tx.QueryRowContext(ctx, "select count(*) from "+table+filter).Scan(&count))
			require.Zero(t, count)
			return text
		}
		run := func(conn *sql.Conn, insert, filter string, indexRows int) {
			t.Helper()
			tx, err := conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			if insert != "" {
				_, err = tx.ExecContext(ctx, insert)
				require.NoError(t, err)
			}
			checkDelete(tx, filter, indexRows)
			require.NoError(t, tx.Rollback())
		}

		const rare = " where group_key='rare' and workspace='workspace'"
		run(conn, "", rare, 4)
		// CN1 must observe the fixture committed by CN0 before exercising it.
		waitForCN0Commit()
		// A write in the transaction makes snapshot observations unavailable;
		// disabling index selection isolates the maintenance lookup itself.
		for _, endpoint := range []*sql.Conn{conn, conn2} {
			_, err := endpoint.ExecContext(ctx, "set session optimizer_hints='applyIndices=1'")
			require.NoError(t, err)
			run(endpoint, "insert into "+table+" values ('extra','workspace','common','owner','token')", rare, 4)
		}
		// Retain the opposite join order to exercise key generation before
		// the maintained indexes are built.
		for _, endpoint := range []*sql.Conn{conn, conn2} {
			_, err := endpoint.ExecContext(ctx, "set session optimizer_hints='joinOrdering=1,applyIndices=1'")
			require.NoError(t, err)
			run(endpoint, "insert into "+table+" values ('extra','workspace','common','owner','token')", rare, 4)
			run(endpoint, "insert into "+table+" values ('extra','workspace','rare','owner','token')", rare, 5)
			_, err = endpoint.ExecContext(ctx, "set session optimizer_hints='applyIndices=1'")
			require.NoError(t, err)
		}
		_, err = conn.ExecContext(ctx, "set session optimizer_hints='joinOrdering=1'")
		require.NoError(t, err)
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		indexed := " where owner_key=md5('case-6249') and token_key=md5('token-49997')"
		indexedPlan := checkDelete(tx, indexed, 1)
		require.Contains(t, indexedPlan, "Join Type: INDEX")
		require.NoError(t, tx.Rollback())

		// A prepared plan must build fresh runtime filters for each execution,
		// including after a DROP or PASS filter from an earlier execution.
		for _, endpoint := range []*sql.Conn{conn, conn2} {
			func() {
				_, err := endpoint.ExecContext(ctx, "set session optimizer_hints='joinOrdering=1,applyIndices=1'")
				require.NoError(t, err)
				statement := "delete from " + table + " where group_key=? and workspace=?"
				_, err = endpoint.ExecContext(ctx, "prepare delete_plan from 'explain analyze "+statement+"'")
				require.NoError(t, err)
				defer func() {
					cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cleanupCancel()
					_, err := endpoint.ExecContext(cleanupCtx, "deallocate prepare delete_plan")
					require.NoError(t, err)
				}()
				_, err = endpoint.ExecContext(ctx, "set @delete_group='rare', @delete_workspace='workspace'")
				require.NoError(t, err)
				func() {
					tx, err := endpoint.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer tx.Rollback()
					text := readPlan(tx, "execute delete_plan using @delete_group,@delete_workspace")
					checkIndexRows(text, 4)
					require.NoError(t, tx.Rollback())
				}()

				stmt, err := endpoint.PrepareContext(ctx, statement)
				require.NoError(t, err)
				defer stmt.Close()
				batch := func(n int) string {
					return fmt.Sprintf(`insert into %s
						select concat('prepared-', result), 'workspace', 'batch',
							concat('owner-', result), concat('token-', result)
						from generate_series(1, %d) g`, table, n)
				}
				type preparedCase struct {
					name, workspace, insert string
					group                   any
					want                    int64
				}
				cases := []preparedCase{
					{name: "rare", workspace: "workspace", group: "rare", want: 4},
					{name: "empty", workspace: "workspace", group: "absent"},
					{name: "null", workspace: "workspace"},
					{name: "other workspace", workspace: "other", group: "rare", want: 1,
						insert: "insert into " + table + " values ('other','other','rare','owner','token')"},
					{name: "64 rows", workspace: "workspace", group: "batch", insert: batch(64), want: 64},
					{name: "65 rows", workspace: "workspace", group: "batch", insert: batch(65), want: 65},
					{name: "rare after fallback", workspace: "workspace", group: "rare", want: 4},
				}
				runPrepared := func(stmt *sql.Stmt, tc preparedCase) {
					t.Helper()
					_, err := endpoint.ExecContext(ctx, "begin")
					require.NoError(t, err, tc.name)
					defer func() {
						cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
						defer cleanupCancel()
						_, err := endpoint.ExecContext(cleanupCtx, "rollback")
						require.NoError(t, err, tc.name)
					}()
					if tc.insert != "" {
						_, err = endpoint.ExecContext(ctx, tc.insert)
						require.NoError(t, err, tc.name)
					}
					result, err := stmt.ExecContext(ctx, tc.group, tc.workspace)
					require.NoError(t, err, tc.name)
					affected, err := result.RowsAffected()
					require.NoError(t, err, tc.name)
					require.Equal(t, tc.want, affected, tc.name)
					var count int
					require.NoError(t, endpoint.QueryRowContext(ctx, "select count(*) from "+table+" where group_key=? and workspace=?", tc.group, tc.workspace).Scan(&count), tc.name)
					require.Zero(t, count, tc.name)
				}
				for _, tc := range cases {
					runPrepared(stmt, tc)
				}
			}()
		}
		_, err = conn.ExecContext(ctx, "set session optimizer_hints='applyIndices=1'")
		require.NoError(t, err)
		run(conn, "", " where group_key='absent'", 0)

		// The optional filter must publish PASS when the selected rows exceed its
		// budget, preserving every matching index row.
		run(conn, "insert into "+table+` select concat('batch-', result), 'workspace', 'batch',
			concat('owner-', result), concat('token-', result) from generate_series(1, 64) g`,
			" where group_key='batch'", 64)
		run(conn, "insert into "+table+` select concat('batch-', result), 'workspace', 'batch',
			concat('owner-', result), concat('token-', result) from generate_series(1, 65) g`,
			" where group_key='batch'", 50065)
		_, err = conn.ExecContext(ctx, "set session optimizer_hints='joinOrdering=1,applyIndices=1'")
		require.NoError(t, err)
		run(conn, "", " where group_key='absent'", 0)
		run(conn, "insert into "+table+` select concat('batch-', result), 'workspace', 'batch',
			concat('owner-', result), concat('token-', result) from generate_series(1, 64) g`,
			" where group_key='batch'", 64)
		run(conn, "insert into "+table+` select concat('batch-', result), 'workspace', 'batch',
			concat('owner-', result), concat('token-', result) from generate_series(1, 65) g`,
			" where group_key='batch'", 50065)
		_, err = conn.ExecContext(ctx, "set session optimizer_hints='applyIndices=1'")
		require.NoError(t, err)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+table+rare).Scan(&count))
		require.Equal(t, 4, count)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+table+" where group_key='batch'").Scan(&count))
		require.Zero(t, count)

		// An index backfill can be the build input of another join. Its own
		// runtime-filter dependency must remain intact while filtering the probe.
		const probe = "qa_indexed_eq_delete.probe"
		mustExec("create table " + probe + " (row_key varchar(64) primary key)")
		mustExec("insert into " + probe + " select row_key from " + table + " where row_key >= '00049001'")
		mustExec("analyze table " + probe)
		mustExec("select mo_ctl('dn','flush','" + probe + "')")
		mustExec("set session optimizer_hints='joinOrdering=1'")
		query := "select s.owner_key from " + probe + " d join " + table +
			" s force index(idx_group) on s.row_key=d.row_key where s.group_key='rare'"
		indexPlan := readPlan(conn, "explain analyze "+query)
		require.Contains(t, indexPlan, "Join Type: INDEX")
		require.Contains(t, indexPlan, "Runtime Filter Probe: d.row_key")
		probeRows := regexp.MustCompile(`Table Scan on qa_indexed_eq_delete\.probe[^\n]*\n[^\n]*inputRows=([0-9]+)`).FindStringSubmatch(indexPlan)
		require.Len(t, probeRows, 2, indexPlan)
		require.Equal(t, "4", probeRows[1], indexPlan)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from ("+query+") matched").Scan(&count))
		require.Equal(t, 4, count)

		stmt, err := conn.PrepareContext(ctx, "delete from "+table+" where group_key=? and workspace=?")
		require.NoError(t, err)
		defer stmt.Close()
		result, err := stmt.ExecContext(ctx, "rare", "workspace")
		require.NoError(t, err)
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 4, affected)
		// CN1 must observe CN0's committed delete before checking the index.
		waitForCN0Commit()
		require.NoError(t, conn2.QueryRowContext(ctx, "select count(*) from "+table+" force index(idx_group) where group_key='rare'").Scan(&count))
		require.Zero(t, count)
		require.NoError(t, conn2.QueryRowContext(ctx, "select count(*) from "+table).Scan(&count))
		require.Equal(t, 49996, count)
	})
}
