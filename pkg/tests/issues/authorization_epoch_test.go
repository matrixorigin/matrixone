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
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStatementAuthorizationEpochAcrossCatalogCommit(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		// Finish session and account cleanup before releasing shared fixture admission.
		t.Run("scenario", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
			defer cancel()
			var tenantPools []*sql.DB
			open := func(index int, user string) *sql.Conn {
				t.Helper()
				cn := testutils.RequireCN(t, c, index)
				db := testutils.OpenMySQL(t, fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/?multiStatements=true", user, cn.GetServiceConfig().CN.Frontend.Port))
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				if user != "dump" {
					tenantPools = append(tenantPools, db)
				}
				conn := testutils.RequireConn(t, ctx, db)
				t.Cleanup(func() { require.NoError(t, conn.Close()) })
				return conn
			}
			root := open(0, "dump")
			testutils.RequireExec(t, ctx, root, "create account epoch_auth admin_name 'admin' identified by '111'")
			// Registered before tenant resources: close them first, keeping root alive.
			t.Cleanup(func() {
				for _, db := range tenantPools {
					assert.Zero(t, db.Stats().OpenConnections, "tenant pool still open before DROP ACCOUNT")
				}
				statement := "drop account epoch_auth"
				cleanup, stop := context.WithTimeout(context.Background(), testutils.SQLCleanupTimeout(statement))
				_, err := root.ExecContext(cleanup, statement)
				stop()
				if !assert.NoError(t, err) {
					return
				}
				verify, cancelVerify := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancelVerify()
				var remaining int
				err = root.QueryRowContext(verify, "select count(*) from mo_catalog.mo_account where account_name='epoch_auth'").Scan(&remaining)
				assert.NoError(t, err)
				assert.Zero(t, remaining)
			})
			owner := open(0, "epoch_auth#admin#accountadmin")
			for _, q := range []string{"create database app", "create table app.marker(id int)", "create table app.t(id int primary key, tenant int)", "insert into app.t values (1,1),(2,2)", "create role reader", "create user learner identified by '111' default role reader", "grant reader to learner", "grant connect on account * to reader"} {
				testutils.RequireExec(t, ctx, owner, q)
			}
			waitForAuthCatalogReplay(t, ctx, c)
			reader := open(1, "epoch_auth#learner#reader")
			if fault.EnableDomain(fault.DomainFrontend) {
				defer fault.DisableDomain(fault.DomainFrontend)
			}
			const barrier = "authorization_before_grant_read"
			const probe = "authorization-before-grant-waiters"
			require.NoError(t, fault.AddFaultPointInDomain(ctx, fault.DomainFrontend, barrier, "1:1::", "wait", 0, "", false))
			defer fault.RemoveFaultPointFromDomain(context.Background(), fault.DomainFrontend, barrier)
			require.NoError(t, fault.AddFaultPointInDomain(ctx, fault.DomainFrontend, probe, ":::", "getwaiters", 0, barrier, false))
			defer fault.RemoveFaultPointFromDomain(context.Background(), fault.DomainFrontend, probe)
			done := make(chan error, 1)
			go func() {
				rows, err := reader.QueryContext(ctx, "select id from app.t order by id")
				if rows != nil {
					defer rows.Close()
					for rows.Next() {
					}
					err2 := rows.Err()
					if err == nil {
						err = err2
					}
				}
				done <- err
			}()
			require.Eventually(t, func() bool { n, _, ok := fault.TriggerFaultInDomain(fault.DomainFrontend, probe); return ok && n == 1 }, 20*time.Second, time.Millisecond, "statement did not reach the grant-read boundary")
			// Both commits occur after A's empty rules and before its grant traversal.
			// Reading grants at the later B would incorrectly allow both unfiltered rows.
			testutils.RequireExec(t, ctx, owner, "alter role reader add rule 'select id, tenant from app.t where tenant=1' on table app.t")
			testutils.RequireExec(t, ctx, owner, "grant select on table app.t to reader")
			waitForAuthCatalogReplay(t, ctx, c)
			_, err := fault.RemoveFaultPointFromDomain(ctx, fault.DomainFrontend, barrier)
			require.NoError(t, err)
			select {
			case err := <-done:
				require.ErrorContains(t, err, "privilege")
			case <-ctx.Done():
				t.Fatal("grant read did not finish")
			}
			var id int
			require.NoError(t, reader.QueryRowContext(ctx, "select id from app.t").Scan(&id))
			require.Equal(t, 1, id, "next epoch must include B's rule and grant")
			// One packet changes principal between statements; statement two must not
			// execute under statement one's rewritten policy or membership proof.
			rows, err := reader.QueryContext(ctx, "set role public; select id from app.t")
			if rows != nil {
				defer rows.Close()
				for rows.NextResultSet() {
				}
				if err == nil {
					err = rows.Err()
				}
			}
			require.ErrorContains(t, err, "privilege")
			// Ordinary batch validation remains eager: the valid first write cannot run.
			_, err = owner.ExecContext(ctx, "insert into app.t values (3,3); select '")
			require.Error(t, err)
			var count int
			require.NoError(t, owner.QueryRowContext(ctx, "select count(*) from app.t").Scan(&count))
			require.Equal(t, 2, count)
			// Replacement BEGIN commits the preceding writer before acquiring its new
			// epoch, while the replacement transaction itself remains rollbackable.
			testutils.RequireExec(t, ctx, owner, "begin; insert into app.marker values (1); begin; insert into app.marker values (2); rollback")
			var marker int
			require.NoError(t, owner.QueryRowContext(ctx, "select count(*), min(id) from app.marker").Scan(&count, &marker))
			require.Equal(t, 1, count, "replacement BEGIN's write must roll back")
			require.Equal(t, 1, marker, "the preceding transaction must commit")
			// An implicit commit advances the real session minimum. Re-establish the
			// whole authorization/rewrite owner before creating the DDL's transaction.
			testutils.RequireExec(t, ctx, owner, "begin")
			testutils.RequireExec(t, ctx, owner, "insert into app.t values (3,3)")
			// This first batch statement replaces the epoch before its sibling base
			// is needed. The continuation must still descend from the live request.
			testutils.RequireExec(t, ctx, owner, "truncate table app.marker; insert into app.marker values (9)")
			waitForAuthCatalogReplay(t, ctx, c)
			observer := open(1, "epoch_auth#admin#accountadmin")
			require.NoError(t, observer.QueryRowContext(ctx, "select count(*) from app.t").Scan(&count))
			require.Equal(t, 3, count)
			require.NoError(t, observer.QueryRowContext(ctx, "select count(*), min(id) from app.marker").Scan(&count, &marker))
			require.Equal(t, 1, count)
			require.Equal(t, 9, marker)
			// CREATE TABLE is transactional in this repository; the implicit-commit
			// TRUNCATE/RENAME forms are excluded from prepareable_stmt. Retained
			// binary DDL must preserve the existing user transaction's data view.
			stmt := testutils.RequirePrepare(t, ctx, owner, "create table app.binary_commit(id int)")
			defer stmt.Close()
			testutils.RequireExec(t, ctx, owner, "begin")
			testutils.RequireExec(t, ctx, owner, "insert into app.t values (4,4)")
			_, err = stmt.ExecContext(ctx)
			require.NoError(t, err)
			require.NoError(t, observer.QueryRowContext(ctx, "select count(*) from app.t").Scan(&count))
			require.Equal(t, 3, count)
			testutils.RequireExec(t, ctx, owner, "commit")
			waitForAuthCatalogReplay(t, ctx, c)
			require.NoError(t, observer.QueryRowContext(ctx, "select count(*) from app.t").Scan(&count))
			require.Equal(t, 4, count)
		})
	})
}
