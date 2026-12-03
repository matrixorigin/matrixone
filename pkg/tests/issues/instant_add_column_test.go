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
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func TestRestrictedInstantAddTwoCNs(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
		defer cancel()
		open := func(idx int) *sql.Conn {
			t.Helper()
			cn, err := cluster.GetCNService(idx)
			require.NoError(t, err)
			db, err := sql.Open("mysql", issue27487DSN(cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		cn1 := open(0)
		exec := func(conn *sql.Conn, sql string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, sql)
			require.NoError(t, err, sql)
		}
		exec(cn1, "create database instant_add_pr2")
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			for _, stmt := range []string{
				"drop cdc if exists instant_add_cdc",
				"drop cdc if exists instant_add_rejected_cdc",
				"drop cdc if exists instant_add_waiting_cdc",
				"drop pitr if exists instant_add_cdc_pitr",
				"drop publication if exists instant_add_pub",
				"drop snapshot if exists instant_add_snapshot",
				"drop snapshot if exists instant_gap_snapshot",
				"drop database if exists instant_add_pr2_target",
				"drop database if exists instant_add_pr2",
				"drop account if exists instant_add_subscriber",
				"set global enable_instant_add_column=0",
			} {
				_, err := cn1.ExecContext(cleanup, stmt)
				if err != nil {
					t.Errorf("cleanup %s failed: %v", stmt, err)
				}
			}
		}()
		exec(cn1, "set global enable_instant_add_column=1")
		exec(cn1, "create table instant_add_pr2.base (a int primary key)")
		exec(cn1, "insert into instant_add_pr2.base values (1), (2)")
		exec(cn1, "select mo_ctl('dn','flush','instant_add_pr2.base')")

		readTable := func(name string) (id uint64, extra api.SchemaExtra) {
			t.Helper()
			var data []byte
			require.NoError(t, cn1.QueryRowContext(ctx,
				"select rel_id,extra_info from mo_catalog.mo_tables where account_id=0 and reldatabase='instant_add_pr2' and relname=?",
				name).Scan(&id, &data))
			require.NoError(t, extra.Unmarshal(data))
			return id, extra
		}
		objectID := func(table string) string {
			t.Helper()
			var id string
			require.NoError(t, cn1.QueryRowContext(ctx,
				"select object_name from metadata_scan('instant_add_pr2."+table+"','a') m limit 1").Scan(&id))
			require.NotEmpty(t, id)
			return id
		}
		baseObject := objectID("base")
		baseID, _ := readTable("base")
		exec(cn1, "alter table instant_add_pr2.base add column b int, algorithm=instant")
		altered, extra := readTable("base")
		require.Equal(t, baseID, altered)
		require.Equal(t, baseObject, objectID("base"))
		require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
		require.Equal(t, uint32(2), extra.NextColSeqnum)
		exec(cn1, "create snapshot instant_add_snapshot for table instant_add_pr2 base")
		exec(cn1, "alter table instant_add_pr2.base add column parent_only int, algorithm=instant")
		exec(cn1, "create table instant_add_pr2.child clone instant_add_pr2.base {snapshot='instant_add_snapshot'}")
		_, extra = readTable("child")
		require.Equal(t, baseObject, objectID("child"))
		require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
		require.Equal(t, uint32(2), extra.NextColSeqnum)
		exec(cn1, "alter table instant_add_pr2.child add column child_only int, algorithm=instant")
		var total, nonNull int
		require.NoError(t, cn1.QueryRowContext(ctx, "select count(*),count(child_only) from instant_add_pr2.child").Scan(&total, &nonNull))
		require.Equal(t, 2, total)
		require.Zero(t, nonNull)

		// Seed the persisted high-water mark that would survive a dropped
		// highest-numbered column. SQL DROP currently rebuilds the table.
		cnService, err := cluster.GetCNService(0)
		require.NoError(t, err)
		serviceRuntime := moruntime.ServiceRuntime(cnService.ServiceID())
		internal, ok := serviceRuntime.GetGlobalVariables(moruntime.InternalSQLExecutor)
		require.True(t, ok)
		result, err := internal.(executor.SQLExecutor).Exec(ctx,
			"create table instant_add_pr2.gap_source (a int primary key)",
			executor.Options{}.WithAccountID(0).WithAdjustTableExtraFunc(func(extra *api.SchemaExtra) error {
				extra.NextColSeqnum = 4
				return nil
			}))
		require.NoError(t, err)
		result.Close()
		_, extra = readTable("gap_source")
		require.Equal(t, uint32(4), extra.NextColSeqnum)
		exec(cn1, "insert into instant_add_pr2.gap_source values (11)")
		exec(cn1, "create snapshot instant_gap_snapshot for table instant_add_pr2 gap_source")
		exec(cn1, "alter table instant_add_pr2.gap_source add column parent_only int, algorithm=instant")
		exec(cn1, "create table instant_add_pr2.gap_child clone instant_add_pr2.gap_source {snapshot='instant_gap_snapshot'}")
		_, extra = readTable("gap_child")
		require.Equal(t, uint32(4), extra.NextColSeqnum)
		exec(cn1, "alter table instant_add_pr2.gap_child add column child_only int, algorithm=instant")
		_, extra = readTable("gap_child")
		require.Equal(t, uint32(5), extra.NextColSeqnum)
		checkColumnSequence := func(table, column string) {
			t.Helper()
			var seq uint32
			var encoded []byte
			require.NoError(t, cn1.QueryRowContext(ctx,
				"select attr_seqnum,att_default from mo_catalog.mo_columns where att_database='instant_add_pr2' and att_relname=? and attname=?",
				table, column).Scan(&seq, &encoded))
			require.Equal(t, uint32(4), seq)
			var def plan.Default
			require.NoError(t, types.Decode(encoded, &def))
			require.True(t, def.GetNullAbility())
			require.Nil(t, def.GetExpr())
		}
		checkColumnSequence("gap_child", "child_only")
		exec(cn1, "restore table instant_add_pr2.gap_source {snapshot='instant_gap_snapshot'}")
		_, extra = readTable("gap_source")
		require.Equal(t, uint32(4), extra.NextColSeqnum)
		exec(cn1, "alter table instant_add_pr2.gap_source add column restored_only int, algorithm=instant")
		checkColumnSequence("gap_source", "restored_only")

		cn2 := open(1)
		checkCached := func() {
			var enabled int
			require.NoError(t, cn2.QueryRowContext(ctx, "select @@global.enable_instant_add_column").Scan(&enabled))
			require.Equal(t, 1, enabled)
		}
		checkCached()
		_, err = cn2.ExecContext(ctx, "set session enable_instant_add_column=1")
		require.Error(t, err)

		for _, tc := range []struct {
			name, suffix string
		}{
			{"explicit_add", ", algorithm=instant"},
			{"implicit_add", ""},
		} {
			exec(cn1, "set global enable_instant_add_column=1")
			exec(cn1, "create table instant_add_pr2."+tc.name+" (a int primary key)")
			exec(cn1, "insert into instant_add_pr2."+tc.name+" values (10)")
			originalID, _ := readTable(tc.name)
			err := pauseInstantAdd(t, ctx, cn2, tc.name, "alter table instant_add_pr2."+tc.name+" add column b int"+tc.suffix, func() {
				exec(cn1, "set global enable_instant_add_column=0")
			})
			currentID, extra := readTable(tc.name)
			require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
			if tc.suffix != "" {
				require.ErrorContains(t, err, "disabled by enable_instant_add_column")
				require.Equal(t, originalID, currentID)
			} else {
				require.NoError(t, err)
				require.NotEqual(t, originalID, currentID, "COPY replaced the physical table")
				require.Equal(t, uint32(2), extra.NextColSeqnum)
			}
		}

		exec(cn1, "set global enable_instant_add_column=1")
		exec(cn1, "create table instant_add_pr2.writes (a int primary key, payload varchar(2048))")
		exec(cn1, "insert into instant_add_pr2.writes values (1,'remove')")
		require.NoError(t, pauseInstantAdd(t, ctx, cn2, "writes",
			"alter table instant_add_pr2.writes add b int, algorithm=instant", func() {
				exec(cn1, "insert into instant_add_pr2.writes values (2,'small')")
				exec(cn1, "update instant_add_pr2.writes set payload='updated' where a=2")
				exec(cn1, "delete from instant_add_pr2.writes where a=1")
			}))

		// More than 1 MiB of inline data takes the CN object-write path.
		const importedRows = 600
		var data strings.Builder
		payload := strings.Repeat("x", 2048)
		for key := 100; key < 100+importedRows; key++ {
			fmt.Fprintf(&data, "%d,%s\\n", key, payload)
		}
		require.NoError(t, pauseInstantAdd(t, ctx, cn2, "writes",
			"alter table instant_add_pr2.writes add c int, algorithm=instant", func() {
				result, err := cn1.ExecContext(ctx, "load data inline format='csv', data='"+data.String()+
					"' into table instant_add_pr2.writes fields terminated by ',' (a,payload)")
				require.NoError(t, err, "load data through the CN object writer")
				rows, err := result.RowsAffected()
				require.NoError(t, err)
				require.Equal(t, int64(importedRows), rows)
				var objectRows int
				require.NoError(t, cn1.QueryRowContext(ctx,
					"select coalesce(sum(m.rows_cnt),0) from metadata_scan('instant_add_pr2.writes','a') m").Scan(&objectRows))
				require.GreaterOrEqual(t, objectRows, importedRows)
			}))
		exec(cn1, "insert into instant_add_pr2.writes values (3,'new',33,44)")
		var keySum, allocatedB, allocatedC int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*),sum(a),sum(b),sum(c) from instant_add_pr2.writes").Scan(&total, &keySum, &allocatedB, &allocatedC))
		require.Equal(t, importedRows+2, total)
		require.Equal(t, (100+699)*importedRows/2+2+3, keySum)
		require.Equal(t, 33, allocatedB)
		require.Equal(t, 44, allocatedC)
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*) from instant_add_pr2.writes where a between 100 and 699 and length(payload)=2048 and b is null and c is null").Scan(&total))
		require.Equal(t, importedRows, total)
		var updated string
		require.NoError(t, cn1.QueryRowContext(ctx, "select payload from instant_add_pr2.writes where a=2").Scan(&updated))
		require.Equal(t, "updated", updated)

		exec(cn1, "set session transaction_isolation='REPEATABLE-READ'")
		exec(cn1, "create table instant_add_pr2.si_add (a int primary key)")
		exec(cn1, "insert into instant_add_pr2.si_add values (17)")
		siID, _ := readTable("si_add")
		_, err = cn1.ExecContext(ctx, "alter table instant_add_pr2.si_add add b int, algorithm=instant")
		require.ErrorContains(t, err, "requires an autocommit pessimistic RC transaction")
		rejectedID, _ := readTable("si_add")
		require.Equal(t, siID, rejectedID)
		exec(cn1, "alter table instant_add_pr2.si_add add b int")
		copiedID, siExtra := readTable("si_add")
		require.NotEqual(t, siID, copiedID)
		require.False(t, features.IsSchemaEvolved(siExtra.FeatureFlag))
		var siKey int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select a, count(b) from instant_add_pr2.si_add group by a").Scan(&siKey, &nonNull))
		require.Equal(t, 17, siKey)
		require.Zero(t, nonNull)
		exec(cn1, "set session transaction_isolation='READ-COMMITTED'")

		exec(cn1, "create account instant_add_subscriber admin_name 'admin' identified by '111'")
		exec(cn1, "create publication instant_add_pub database instant_add_pr2 table explicit_add account instant_add_subscriber")
		err = pauseInstantAdd(t, ctx, cn2, "implicit_add", "alter table instant_add_pr2.implicit_add add column c int, algorithm=instant", func() {
			exec(cn1, "alter publication instant_add_pub table explicit_add,implicit_add")
		})
		require.ErrorContains(t, err, "covered by CDC or a publication")
		_, err = cn2.ExecContext(ctx, "alter table instant_add_pr2.implicit_add add column c int, algorithm=instant")
		require.ErrorContains(t, err, "covered by CDC or a publication")
		_, extra = readTable("implicit_add")
		require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
		_, err = cn1.ExecContext(ctx, "alter publication instant_add_pub table base")
		require.ErrorContains(t, err, "cannot include schema-evolved table")
		var published string
		require.NoError(t, cn1.QueryRowContext(ctx, "select table_list from mo_catalog.mo_pubs where pub_name='instant_add_pub'").Scan(&published))
		require.Equal(t, "explicit_add,implicit_add", published)
		_, err = cn1.ExecContext(ctx, "alter publication instant_add_pub database *")
		require.ErrorContains(t, err, "publication cannot include schema-evolved table")
		exec(cn1, "create database instant_add_pr2_target")
		exec(cn1, "create table instant_add_pr2_target.explicit_add (a int primary key)")
		exec(cn1, "create table instant_add_pr2_target.implicit_add (a int primary key)")
		exec(cn1, "alter table instant_add_pr2_target.explicit_add add b int, algorithm=instant")
		_, err = cn1.ExecContext(ctx, "alter publication instant_add_pub database instant_add_pr2_target")
		require.ErrorContains(t, err, "publication cannot include schema-evolved table")
		var publicationDB string
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select database_name,table_list from mo_catalog.mo_pubs where pub_name='instant_add_pub'").Scan(&publicationDB, &published))
		require.Equal(t, "instant_add_pr2", publicationDB)
		require.Equal(t, "explicit_add,implicit_add", published)

		if waiter, ok := any(cluster).(interface {
			WaitCNStoreTaskServiceCreatedIndexed(context.Context, int)
		}); ok {
			waiter.WaitCNStoreTaskServiceCreatedIndexed(ctx, 0)
		}
		exec(cn1, "create pitr instant_add_cdc_pitr for database instant_add_pr2 range 3 'h'")
		exec(cn1, "create table instant_add_pr2.cdc_source (a int primary key)")
		exec(cn1, "create table instant_add_pr2.cdc_sink (a int primary key)")
		uri := fmt.Sprintf("mysql://dump:111@127.0.0.1:%d", cnService.GetServiceConfig().CN.Frontend.Port)
		createTask := func(task, source string) string {
			return fmt.Sprintf("create cdc %s '%s' 'matrixone' '%s' 'instant_add_pr2.%s:instant_add_pr2.cdc_sink' {'Level'='table','NoFull'='true'}",
				task, uri, uri, source)
		}
		err = pauseInstantAdd(t, ctx, cn2, "cdc_source", "alter table instant_add_pr2.cdc_source add column b int, algorithm=instant", func() {
			_, taskErr := cn1.ExecContext(ctx, createTask("instant_add_cdc", "cdc_source"))
			require.NoError(t, taskErr, "start fixture CDC task")
		})
		require.ErrorContains(t, err, "covered by CDC or a publication")
		_, err = cn2.ExecContext(ctx, "alter table instant_add_pr2.cdc_source add column b int, algorithm=instant")
		require.ErrorContains(t, err, "covered by CDC or a publication")
		_, extra = readTable("cdc_source")
		require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
		_, err = cn1.ExecContext(ctx, createTask("instant_add_rejected_cdc", "base"))
		require.ErrorContains(t, err, "CDC cannot include schema-evolved table")
		exec(cn1, "create table instant_add_pr2.cdc_wait_source (a int primary key)")
		var registry uint64
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_feature_registry' and account_id=0").Scan(&registry))
		waitingCDC := make(chan error, 1)
		require.NoError(t, pauseInstantAddAt(t, ctx, cn2, "instant-add-after-lifecycle-lock:cdc_wait_source",
			"alter table instant_add_pr2.cdc_wait_source add b int, algorithm=instant", func() {
				go func() {
					_, err := cn1.ExecContext(ctx, createTask("instant_add_waiting_cdc", "cdc_wait_source"))
					waitingCDC <- err
				}()
				require.Eventually(t, func() bool {
					return clusterHasLockWaiter(cluster, registry)
				}, 20*time.Second, 10*time.Millisecond, "CDC task transaction must wait on the ADD lifecycle lock")
			}))
		select {
		case err = <-waitingCDC:
			require.ErrorContains(t, err, "CDC cannot include schema-evolved table instant_add_pr2.cdc_wait_source")
		case <-ctx.Done():
			t.Fatal("CDC task creation did not finish after ADD committed")
		}
		_, extra = readTable("cdc_wait_source")
		require.True(t, features.IsSchemaEvolved(extra.FeatureFlag))
		var tasks int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_cdc_task where task_name in ('instant_add_cdc','instant_add_rejected_cdc','instant_add_waiting_cdc')").Scan(&tasks))
		require.Equal(t, 1, tasks)

		var tableName, ddl string
		require.NoError(t, cn1.QueryRowContext(ctx, "show create table instant_add_pr2.base").Scan(&tableName, &ddl))
		require.Contains(t, strings.ToLower(ddl), "b` int")
		exec(cn1, "alter table instant_add_pr2.base alter column b set default 99")
		exec(cn1, "insert into instant_add_pr2.base(a) values (3)")
		var key, value int
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select a from instant_add_pr2.base where b is null order by b,a limit 1").Scan(&key))
		require.Equal(t, 1, key)
		require.NoError(t, cn1.QueryRowContext(ctx,
			"select a,b from instant_add_pr2.base where b is not null order by b limit 1").Scan(&key, &value))
		require.Equal(t, 3, key)
		require.Equal(t, 99, value)
		require.NoError(t, cn1.QueryRowContext(ctx, "select count(*),count(b) from instant_add_pr2.base").Scan(&total, &nonNull))
		require.Equal(t, 3, total)
		require.Equal(t, 1, nonNull)

		for _, finish := range []string{"commit", "rollback"} {
			table := "explicit_txn_" + finish
			qualified := "instant_add_pr2." + table
			exec(cn1, "create table "+qualified+"(a int primary key)")
			originalID, _ := readTable(table)
			exec(cn1, "begin")
			exec(cn1, "insert into "+qualified+" values (1)")
			_, err := cn1.ExecContext(ctx, "alter table "+qualified+" add b int, algorithm=instant")
			require.ErrorContains(t, err, "requires an autocommit pessimistic RC transaction")
			exec(cn1, "alter table "+qualified+" add b int")
			copiedID, extra := readTable(table)
			require.NotEqual(t, originalID, copiedID)
			require.False(t, features.IsSchemaEvolved(extra.FeatureFlag))
			exec(cn1, finish)
			resultID, _ := readTable(table)
			if finish == "commit" {
				require.Equal(t, copiedID, resultID)
				require.NoError(t, cn1.QueryRowContext(ctx, "select count(*),count(b) from "+qualified).Scan(&total, &nonNull))
				require.Equal(t, 1, total)
				require.Zero(t, nonNull)
			} else {
				require.Equal(t, originalID, resultID)
				require.NoError(t, cn1.QueryRowContext(ctx, "select count(*) from "+qualified).Scan(&total))
				require.Zero(t, total)
				_, err := cn1.ExecContext(ctx, "select b from "+qualified)
				require.Error(t, err, "rolled-back COPY must leave the old schema")
			}
		}
	})
}

func pauseInstantAdd(t *testing.T, ctx context.Context, conn *sql.Conn, name, stmt string, whilePaused func()) error {
	t.Helper()
	return pauseInstantAddAt(t, ctx, conn, "instant-add-after-plan:"+name, stmt, whilePaused)
}

func pauseInstantAddAt(t *testing.T, ctx context.Context, conn *sql.Conn, point, stmt string, whilePaused func()) error {
	t.Helper()
	if fault.Enable() {
		defer fault.Disable()
	}
	waiters := point + ":waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, point, "1:1::", "wait", 0, "", false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), point) }()
	require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "getwaiters", 0, point, false))
	defer func() { _, _ = fault.RemoveFaultPoint(context.Background(), waiters) }()
	done := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(ctx, stmt)
		done <- err
	}()
	require.Eventually(t, func() bool {
		n, _, ok := fault.TriggerFault(waiters)
		return ok && n == 1
	}, 15*time.Second, 10*time.Millisecond, "ADD did not reach its INSTANT test barrier")
	whilePaused()
	_, err := fault.RemoveFaultPoint(ctx, point)
	require.NoError(t, err)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		t.Fatal("ADD failed to terminate")
		return ctx.Err()
	}
}

func TestInstantAddRespectsTenantGlobalValue(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		cn1, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn2, err := cluster.GetCNService(1)
		require.NoError(t, err)
		admin, err := sql.Open("mysql", issue27487DSN(cn1.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer admin.Close()
		const tenant = "instant_add_gate_tenant"
		_, err = admin.ExecContext(ctx, "create account "+tenant+" admin_name 'admin' identified by '111'")
		require.NoError(t, err)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			for _, stmt := range []string{
				"drop publication if exists instant_add_cross_pub",
				"drop account " + tenant,
				"set global enable_instant_add_column=0",
			} {
				_, cleanupErr := admin.ExecContext(cleanup, stmt)
				require.NoError(t, cleanupErr)
			}
		}()
		_, err = admin.ExecContext(ctx, "set global enable_instant_add_column=1")
		require.NoError(t, err)
		open := func(port int64) *sql.Conn {
			t.Helper()
			db, err := sql.Open("mysql", fmt.Sprintf("%s#admin#accountadmin:111@tcp(127.0.0.1:%d)/", tenant, port))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		first, second := open(cn1.GetServiceConfig().CN.Frontend.Port), open(cn2.GetServiceConfig().CN.Frontend.Port)
		_, err = second.ExecContext(ctx, "set global enable_instant_add_column=1")
		require.NoError(t, err)
		for _, stmt := range []string{
			"create database gate_tenant",
			"create table gate_tenant.t(a int primary key)",
		} {
			_, err = first.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		var enabled int
		require.NoError(t, second.QueryRowContext(ctx, "select @@global.enable_instant_add_column").Scan(&enabled))
		require.Equal(t, 1, enabled)
		err = pauseInstantAdd(t, ctx, second, "t", "alter table gate_tenant.t add b int, algorithm=instant", func() {
			_, err := first.ExecContext(ctx, "set global enable_instant_add_column=0")
			require.NoError(t, err)
		})
		require.ErrorContains(t, err, "disabled by enable_instant_add_column")
		require.NoError(t, admin.QueryRowContext(ctx, "select @@global.enable_instant_add_column").Scan(&enabled))
		require.Equal(t, 1, enabled, "the system account is still enabled")

		_, err = first.ExecContext(ctx, "set global enable_instant_add_column=1")
		require.NoError(t, err)
		_, err = admin.ExecContext(ctx, "create publication instant_add_cross_pub database gate_tenant table t account "+tenant)
		require.NoError(t, err)
		_, err = first.ExecContext(ctx, "alter table gate_tenant.t add b int, algorithm=instant")
		require.ErrorContains(t, err, "covered by CDC or a publication")
	})
}
