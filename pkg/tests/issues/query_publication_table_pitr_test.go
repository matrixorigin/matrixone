// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationTablePITRRebindsSubscriber(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		publisher, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer publisher.Close()

		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			execSQLMaybe(t, cleanup, publisher, "drop pitr if exists qp_table_pitr")
			execSQLMaybe(t, cleanup, publisher, "drop publication if exists qp_table_pitr")
			execSQLMaybe(t, cleanup, publisher, "drop database if exists qp_table_pitr")
			execSQLMaybe(t, cleanup, publisher, "drop account if exists qp_table_pitr_reader")
		}()

		execSQLRequire(t, ctx, publisher, "create account qp_table_pitr_reader admin_name 'admin' identified by '111'")
		execSQLRequire(t, ctx, publisher, "create database qp_table_pitr")
		execSQLRequire(t, ctx, publisher, "create table qp_table_pitr.orders(id int primary key, customer_id int)")
		execSQLRequire(t, ctx, publisher, "create table qp_table_pitr.customers(id int primary key, label varchar(10))")
		execSQLRequire(t, ctx, publisher, "insert into qp_table_pitr.orders values (1,10)")
		execSQLRequire(t, ctx, publisher, "insert into qp_table_pitr.customers values (10,'old peer')")
		execSQLRequire(t, ctx, publisher, "create publication qp_table_pitr database qp_table_pitr query "+
			"(select o.id as order_id, c.label from orders o join customers c on o.customer_id=c.id) account qp_table_pitr_reader")
		subscriber, err := sql.Open("mysql", fmt.Sprintf("qp_table_pitr_reader#admin#accountadmin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer subscriber.Close()
		execSQLRequire(t, ctx, subscriber, "create database qp_table_sub from sys publication qp_table_pitr")

		assertSubscription := func(order int, peer string) {
			t.Helper()
			var id int
			var label string
			require.NoError(t, subscriber.QueryRowContext(ctx,
				"select order_id, label from qp_table_sub.qp_table_pitr").Scan(&id, &label))
			require.Equal(t, order, id)
			require.Equal(t, peer, label)
		}
		assertSubscription(1, "old peer")
		oldTableID := currentRelationID(t, ctx, publisher, "qp_table_pitr", "orders")
		execSQLRequire(t, ctx, publisher, "create pitr qp_table_pitr for table qp_table_pitr orders range 1 'h'")

		restoreAt := queryPublicationPITRPoint(t, ctx)
		execSQLRequire(t, ctx, publisher, "update qp_table_pitr.orders set id=2 where id=1")
		execSQLRequire(t, ctx, publisher, "update qp_table_pitr.customers set label='new peer' where id=10")
		assertSubscription(2, "new peer")

		execSQLRequire(t, ctx, publisher, "restore database qp_table_pitr table orders from pitr qp_table_pitr '"+
			restoreAt.Format(time.DateTime)+"'")
		require.NotEqual(t, oldTableID, currentRelationID(t, ctx, publisher, "qp_table_pitr", "orders"))
		assertSubscription(1, "new peer")
	})
}

func TestQueryPublicationRecipientPITRSkipsRevokedAlias(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		publisher, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer publisher.Close()

		execSQLRequire(t, ctx, publisher, "create account qp_pitr_recipient admin_name 'admin' identified by '111'")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			execSQLMaybe(t, cleanup, publisher, "drop account if exists qp_pitr_recipient")
		}()
		execSQLRequire(t, ctx, publisher, "create database qp_pitr_publisher")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			execSQLMaybe(t, cleanup, publisher, "drop publication if exists qp_pitr_revoked")
			execSQLMaybe(t, cleanup, publisher, "drop publication if exists qp_pitr_retained")
			execSQLMaybe(t, cleanup, publisher, "drop database if exists qp_pitr_publisher")
		}()
		execSQLRequire(t, ctx, publisher, "create table qp_pitr_publisher.orders(id int primary key)")
		execSQLRequire(t, ctx, publisher, "insert into qp_pitr_publisher.orders values (7)")
		execSQLRequire(t, ctx, publisher, "create publication qp_pitr_revoked database qp_pitr_publisher "+
			"query (select id from orders) account qp_pitr_recipient")
		execSQLRequire(t, ctx, publisher, "create publication qp_pitr_retained database qp_pitr_publisher "+
			"query (select id from orders) account qp_pitr_recipient")

		subscriber, err := sql.Open("mysql", fmt.Sprintf("qp_pitr_recipient#admin#accountadmin:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer subscriber.Close()
		execSQLRequire(t, ctx, subscriber, "create database qp_pitr_local")
		execSQLRequire(t, ctx, subscriber, "create table qp_pitr_local.t(id int primary key)")
		execSQLRequire(t, ctx, subscriber, "insert into qp_pitr_local.t values (1)")
		execSQLRequire(t, ctx, subscriber, "create database qp_pitr_old_alias from sys publication qp_pitr_revoked")
		execSQLRequire(t, ctx, subscriber, "create database qp_pitr_live_alias from sys publication qp_pitr_retained")
		execSQLRequire(t, ctx, subscriber, "create view qp_pitr_local.from_revoked as select id from qp_pitr_old_alias.qp_pitr_revoked")
		execSQLRequire(t, ctx, subscriber, "create view qp_pitr_local.from_revoked_chain as select id from qp_pitr_local.from_revoked")
		execSQLRequire(t, ctx, subscriber, "create view qp_pitr_local.from_retained as select id from qp_pitr_live_alias.qp_pitr_retained")
		execSQLRequire(t, ctx, subscriber, "create pitr qp_recipient_recovery for account range 1 'h'")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			execSQLMaybe(t, cleanup, subscriber, "drop pitr if exists qp_recipient_recovery")
		}()

		restoreAt := queryPublicationPITRPoint(t, ctx)
		execSQLRequire(t, ctx, subscriber, "update qp_pitr_local.t set id = 2")
		execSQLRequire(t, ctx, subscriber, "drop database qp_pitr_live_alias")
		execSQLRequire(t, ctx, publisher, "alter publication qp_pitr_revoked account drop qp_pitr_recipient")
		execSQLRequire(t, ctx, subscriber, "restore from pitr qp_recipient_recovery '"+restoreAt.Format(time.DateTime)+"'")

		var id, aliases, views int
		require.NoError(t, subscriber.QueryRowContext(ctx, "select id from qp_pitr_local.t").Scan(&id))
		require.Equal(t, 1, id)
		require.NoError(t, subscriber.QueryRowContext(ctx, "select id from qp_pitr_live_alias.qp_pitr_retained").Scan(&id))
		require.Equal(t, 7, id)
		require.NoError(t, subscriber.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_database where datname = 'qp_pitr_old_alias'").Scan(&aliases))
		require.Zero(t, aliases)
		require.NoError(t, subscriber.QueryRowContext(ctx, "select id from qp_pitr_local.from_retained").Scan(&id))
		require.Equal(t, 7, id)
		require.NoError(t, subscriber.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_tables where reldatabase = 'qp_pitr_local' "+
				"and relname in ('from_revoked', 'from_revoked_chain')").Scan(&views))
		require.Zero(t, views)
		_, err = subscriber.ExecContext(ctx, "create database qp_pitr_old_alias from sys publication qp_pitr_revoked")
		require.ErrorContains(t, err, "is not allowed to subscribe")
	})
}

func queryPublicationPITRPoint(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	// PITR accepts whole seconds. Pick the first representable timestamp
	// after the policy committed, and keep mutations strictly after it.
	restoreAt := time.Now().Truncate(time.Second).Add(time.Second)
	timer := time.NewTimer(time.Until(restoreAt) + time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return restoreAt
}
