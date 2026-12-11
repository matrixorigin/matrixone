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

package embed

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/stretchr/testify/require"
)

func TestViewMetadataEndToEndAcceptance(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)

		sys := recoverySQLClient(t, cn)
		defer sys.Close()

		// V08: Fresh install defaults sys account to 0 (Compat).
		var sysVer uint64
		require.NoError(t, sys.QueryRowContext(ctx,
			"select view_metadata_version from mo_catalog.mo_account where account_id = 0").Scan(&sysVer))
		require.Equal(t, uint64(0), sysVer)

		const account = "view_meta_acc"
		_, err = sys.ExecContext(ctx, "create account "+account+" admin_name 'root' identified by '111'")
		require.NoError(t, err)
		defer func() {
			dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dropCancel()
			_, dropErr := sys.ExecContext(dropCtx, "drop account if exists "+account)
			require.NoError(t, dropErr)
		}()

		var accVer uint64
		require.NoError(t, sys.QueryRowContext(ctx,
			"select view_metadata_version from mo_catalog.mo_account where account_name = ?", account).Scan(&accVer))
		require.Equal(t, uint64(0), accVer)

		tenant := recoverySQLClientWithUser(t, cn, account+"#root")
		defer tenant.Close()

		// Non-sys admin cannot activate.
		_, err = tenant.ExecContext(ctx, "alter account "+account+" set view_metadata = 'DERIVED'")
		require.Error(t, err)

		_, err = tenant.ExecContext(ctx, "create database app")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "use app")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create table t(a int, b varchar(10))")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "insert into t values (1, 'hello')")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create view v as select a, b from t")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create view v_star as select * from t")
		require.NoError(t, err)

		// Activate DERIVED mode for tenant (and verify idempotency).
		_, err = sys.ExecContext(ctx, "alter account "+account+" set view_metadata = 'DERIVED'")
		require.NoError(t, err)
		_, err = sys.ExecContext(ctx, "alter account "+account+" set view_metadata = 'DERIVED'")
		require.NoError(t, err)
		require.NoError(t, sys.QueryRowContext(ctx,
			"select view_metadata_version from mo_catalog.mo_account where account_name = ?", account).Scan(&accVer))
		require.Equal(t, uint64(1), accVer)

		// V05: Prepare before source DDL, then ALTER TABLE MODIFY + ADD COLUMN.
		stmt, err := tenant.PrepareContext(ctx, "select a, b from v")
		require.NoError(t, err)
		defer stmt.Close()

		_, err = tenant.ExecContext(ctx, "alter table app.t modify column b varchar(50)")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "alter table app.t add column c int default 7")
		require.NoError(t, err)

		// V01: DESC / SHOW COLUMNS / I_S.COLUMNS / SELECT / PREPARE-EXECUTE all reflect varchar(50) and frozen star.
		var colType string
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select column_type from information_schema.columns where table_schema='app' and table_name='v' and column_name='b'").Scan(&colType))
		require.Equal(t, "varchar(50)", colType)

		var starCols int
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select count(*) from information_schema.columns where table_schema='app' and table_name='v_star'").Scan(&starCols))
		require.Equal(t, 2, starCols, "frozen star must not expand on source ADD COLUMN")

		rows, err := tenant.QueryContext(ctx, "desc app.v")
		require.NoError(t, err)
		defer rows.Close()
		var foundB bool
		for rows.Next() {
			var field, typ, null, key, def, extra, comment string
			var defPtr *string
			require.NoError(t, rows.Scan(&field, &typ, &null, &key, &defPtr, &extra, &comment))
			if defPtr != nil {
				def = *defPtr
			}
			_ = def
			if field == "b" {
				require.Equal(t, "varchar(50)", typ)
				foundB = true
			}
		}
		require.NoError(t, rows.Err())
		require.True(t, foundB)

		// CTAS also inherits derived type.
		_, err = tenant.ExecContext(ctx, "create table app.t_ctas as select a, b from app.v")
		require.NoError(t, err)
		var ctasType string
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select column_type from information_schema.columns where table_schema='app' and table_name='t_ctas' and column_name='b'").Scan(&ctasType))
		require.Equal(t, "varchar(50)", ctasType)

		// SHOW-only user: DESC allowed, SELECT denied, invisible views filtered in I_S.COLUMNS.
		_, err = tenant.ExecContext(ctx, "create role show_role")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "grant show tables on database app to show_role")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create user show_user identified by '111' default role show_role")
		require.NoError(t, err)
		showUser := recoverySQLClientWithUser(t, cn, account+"#show_user")
		defer showUser.Close()

		showRows, err := showUser.QueryContext(ctx, "desc app.v")
		require.NoError(t, err)
		defer showRows.Close()
		require.True(t, showRows.Next())
		require.NoError(t, showRows.Err())

		_, err = showUser.ExecContext(ctx, "select * from app.v")
		require.Error(t, err)

		// User with no privileges sees 0 rows for app.v in I_S.COLUMNS without privilege error.
		_, err = tenant.ExecContext(ctx, "create role empty_role")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create user empty_user identified by '111' default role empty_role")
		require.NoError(t, err)
		emptyUser := recoverySQLClientWithUser(t, cn, account+"#empty_user")
		defer emptyUser.Close()
		var visibleCount int
		require.NoError(t, emptyUser.QueryRowContext(ctx,
			"select count(*) from information_schema.columns where table_schema='app' and table_name='v'").Scan(&visibleCount))
		require.Equal(t, 0, visibleCount)

		// Prepared EXECUTE rebinds and serves latest data/type.
		execRows, err := stmt.QueryContext(ctx)
		require.NoError(t, err)
		defer execRows.Close()
		cols, err := execRows.ColumnTypes()
		require.NoError(t, err)
		require.Len(t, cols, 2)
		require.True(t, execRows.Next())
		var a int
		var b string
		require.NoError(t, execRows.Scan(&a, &b))
		require.Equal(t, 1, a)
		require.Equal(t, "hello", b)
		require.NoError(t, execRows.Err())
	})
}

func TestViewMetadataCrossCNAndExplicitTxnAcceptance(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn0, err := c.GetCNService(0)
		require.NoError(t, err)
		cn1, err := c.GetCNService(1)
		require.NoError(t, err)

		sys0 := recoverySQLClient(t, cn0)
		defer sys0.Close()
		sys1 := recoverySQLClient(t, cn1)
		defer sys1.Close()

		const account = "view_meta_cross_cn"
		_, err = sys0.ExecContext(ctx, "create account "+account+" admin_name 'root' identified by '111'")
		require.NoError(t, err)
		defer func() {
			dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dropCancel()
			_, dropErr := sys0.ExecContext(dropCtx, "drop account if exists "+account)
			require.NoError(t, dropErr)
		}()

		// Reject ALTER ACCOUNT ... SET VIEW_METADATA inside an explicit transaction.
		tx, err := sys0.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "alter account "+account+" set view_metadata = 'DERIVED'")
		require.Error(t, err)
		require.NoError(t, tx.Rollback())

		tenant0 := recoverySQLClientWithUser(t, cn0, account+"#root")
		defer tenant0.Close()

		_, err = tenant0.ExecContext(ctx, "create database app")
		require.NoError(t, err)
		_, err = tenant0.ExecContext(ctx, "create table app.t(a int, b varchar(10))")
		require.NoError(t, err)
		_, err = tenant0.ExecContext(ctx, "create view app.v as select a, b from app.t")
		require.NoError(t, err)
		_, err = tenant0.ExecContext(ctx, "alter table app.t modify column b varchar(30)")
		require.NoError(t, err)

		// Under Compat (0) on CN0, account version is 0 and queries succeed.
		var accID uint64
		var accVer uint64
		require.NoError(t, sys0.QueryRowContext(ctx,
			"select account_id, view_metadata_version from mo_catalog.mo_account where account_name = ?", account).Scan(&accID, &accVer))
		require.Equal(t, uint64(0), accVer)

		// Prepare an INFORMATION_SCHEMA.COLUMNS handle while still in Compat (0)
		// to verify execute-time rebuild after activation switches to Derived (1).
		compatConn, err := tenant0.Conn(ctx)
		require.NoError(t, err)
		defer compatConn.Close()
		_, err = compatConn.ExecContext(ctx, "set @compat_db = 'app'")
		require.NoError(t, err)
		_, err = compatConn.ExecContext(ctx, "set @compat_tbl = 'v'")
		require.NoError(t, err)
		_, err = compatConn.ExecContext(ctx, "set @compat_col = 'b'")
		require.NoError(t, err)
		_, err = compatConn.ExecContext(ctx, "prepare s_compat_is from 'select column_type from information_schema.columns where table_schema = ? and table_name = ? and column_name = ?'")
		require.NoError(t, err)
		defer func() { _, _ = compatConn.ExecContext(context.Background(), "deallocate prepare s_compat_is") }()

		// S5/V09: Hold an in-flight CN0 statement after it freezes its Compat
		// authorization snapshot, commit activation on CN1, then verify the
		// in-flight statement finishes in Compat while the next CN0 statement
		// immediately chooses Derived.
		enteredCompat := make(chan struct{})
		releaseCompat := make(chan struct{})
		var pauseOnce sync.Once
		var modeMu sync.Mutex
		var observedModes []frontend.ViewMetadataMode
		restoreHook := frontend.SetViewMetadataModeFreezeHookForTest(func(hookCtx context.Context, accountID uint32, mode frontend.ViewMetadataMode) {
			if accountID != uint32(accID) {
				return
			}
			modeMu.Lock()
			observedModes = append(observedModes, mode)
			modeMu.Unlock()
			if mode == frontend.ViewMetadataModeCompat {
				pauseOnce.Do(func() {
					close(enteredCompat)
					select {
					case <-releaseCompat:
					case <-hookCtx.Done():
					}
				})
			}
		})
		defer restoreHook()

		var inFlightColType string
		var inFlightErr error
		inFlightDone := make(chan struct{})
		var releaseOnce sync.Once
		releaseHeldCompat := func() {
			releaseOnce.Do(func() {
				close(releaseCompat)
			})
		}
		go func() {
			defer close(inFlightDone)
			inFlightErr = tenant0.QueryRowContext(ctx,
				"select column_type from information_schema.columns where table_schema='app' and table_name='v' and column_name='b'").Scan(&inFlightColType)
		}()
		defer func() {
			releaseHeldCompat()
			<-inFlightDone
		}()

		select {
		case <-enteredCompat:
		case <-ctx.Done():
			require.FailNow(t, "timed out waiting for in-flight statement to freeze Compat mode")
		}

		// Activate on CN1 while CN0's in-flight statement is held.
		_, err = sys1.ExecContext(ctx, "alter account "+account+" set view_metadata = 'DERIVED'")
		require.NoError(t, err)

		require.NoError(t, sys0.QueryRowContext(ctx,
			"select view_metadata_version from mo_catalog.mo_account where account_name = ?", account).Scan(&accVer))
		require.Equal(t, uint64(1), accVer)

		releaseHeldCompat()
		<-inFlightDone
		require.NoError(t, inFlightErr)
		require.Equal(t, "varchar(30)", inFlightColType)

		// Verify CN0 immediately selects Derived on the next statement and
		// Compat-prepared handle rebuilds cleanly under Derived on EXECUTE.
		var rebuiltColType string
		require.NoError(t, compatConn.QueryRowContext(ctx, "execute s_compat_is using @compat_db, @compat_tbl, @compat_col").Scan(&rebuiltColType))
		require.Equal(t, "varchar(30)", rebuiltColType)

		modeMu.Lock()
		gotModes := append([]frontend.ViewMetadataMode(nil), observedModes...)
		modeMu.Unlock()
		require.Contains(t, gotModes, frontend.ViewMetadataModeCompat)
		require.Contains(t, gotModes, frontend.ViewMetadataModeDerived)
		require.Equal(t, frontend.ViewMetadataModeCompat, gotModes[0])
		require.Equal(t, frontend.ViewMetadataModeDerived, gotModes[len(gotModes)-1])

		// Verify CN0 immediately uses the Derived S3/S4 pipeline (I_S.COLUMNS, DESC, CTAS reflect varchar(30)).
		var colType string
		require.NoError(t, tenant0.QueryRowContext(ctx,
			"select column_type from information_schema.columns where table_schema='app' and table_name='v' and column_name='b'").Scan(&colType))
		require.Equal(t, "varchar(30)", colType)

		r, err := tenant0.QueryContext(ctx, "desc app.v")
		require.NoError(t, err)
		defer r.Close()
		var foundB bool
		for r.Next() {
			var field, typ, null, key, extra, comment string
			var defPtr *string
			require.NoError(t, r.Scan(&field, &typ, &null, &key, &defPtr, &extra, &comment))
			if field == "b" {
				require.Equal(t, "varchar(30)", typ)
				foundB = true
			}
		}
		require.NoError(t, r.Err())
		require.True(t, foundB)

		_, err = tenant0.ExecContext(ctx, "create table app.t_ctas as select a, b from app.v")
		require.NoError(t, err)
		require.NoError(t, tenant0.QueryRowContext(ctx,
			"select column_type from information_schema.columns where table_schema='app' and table_name='t_ctas' and column_name='b'").Scan(&colType))
		require.Equal(t, "varchar(30)", colType)
	})
}

func TestViewMetadataDMLDDLExplainMixedAndSecurityAcceptance(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)

		sys := recoverySQLClient(t, cn)
		defer sys.Close()

		const account = "view_meta_dml_acc"
		_, err = sys.ExecContext(ctx, "create account "+account+" admin_name 'root' identified by '111'")
		require.NoError(t, err)
		defer func() {
			dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer dropCancel()
			_, dropErr := sys.ExecContext(dropCtx, "drop account if exists "+account)
			require.NoError(t, dropErr)
		}()

		tenant := recoverySQLClientWithUser(t, cn, account+"#root")
		defer tenant.Close()

		_, err = tenant.ExecContext(ctx, "create database app")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "use app")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create table app.t(a int, b varchar(10))")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "insert into app.t values (1, 'v1'), (2, 'v2')")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create view app.v1 as select a, b from app.t")
		require.NoError(t, err)

		// Activate DERIVED mode.
		_, err = sys.ExecContext(ctx, "alter account "+account+" set view_metadata = 'DERIVED'")
		require.NoError(t, err)

		// Alter base table to widen column b.
		_, err = tenant.ExecContext(ctx, "alter table app.t modify column b varchar(64)")
		require.NoError(t, err)

		// V12: raw mo_columns on the persisted view still retains varchar(10) while derived metadata serves varchar(64).
		var rawColType string
		require.NoError(t, sys.QueryRowContext(ctx,
			"select lower(mo_show_visible_bin(c.atttyp, 3)) from mo_catalog.mo_columns c join mo_catalog.mo_account a on c.account_id = a.account_id where a.account_name = ? and c.att_database = 'app' and c.att_relname = 'v1' and c.attname = 'b'",
			account).Scan(&rawColType))
		require.Equal(t, "varchar(10)", rawColType)

		// P0-1: DML (INSERT..SELECT, UPDATE, DELETE), DDL (CREATE/ALTER VIEW), EXPLAIN, and View + I_S.COLUMNS mixed query.
		_, err = tenant.ExecContext(ctx, "create table app.sink(a int, b varchar(64))")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "insert into app.sink select a, b from app.v1")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "update app.sink set b = 'updated' where a in (select a from app.v1 where a = 1)")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "delete from app.sink where a in (select a from app.v1 where a = 2)")
		require.NoError(t, err)

		_, err = tenant.ExecContext(ctx, "create view app.v2 as select a, b from app.v1")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "alter view app.v2 as select a, b from app.v1 where a >= 1")
		require.NoError(t, err)

		explainRows, err := tenant.QueryContext(ctx, "explain select a, b from app.v2")
		require.NoError(t, err)
		defer explainRows.Close()
		require.True(t, explainRows.Next())
		require.NoError(t, explainRows.Err())

		var mixedColType string
		var mixedA int
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select v.a, c.column_type from app.v2 v join information_schema.columns c on c.table_schema='app' and c.table_name='v2' and c.column_name='b' where v.a = 1").Scan(&mixedA, &mixedColType))
		require.Equal(t, 1, mixedA)
		require.Equal(t, "varchar(64)", mixedColType)

		// P1-2: I_S.VIEWS, I_S.TABLES, I_S.STATISTICS, SHOW TABLE STATUS regression under DERIVED.
		var viewCount, tableCount, statCount int
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select count(*) from information_schema.views where table_schema='app' and table_name='v2'").Scan(&viewCount))
		require.Equal(t, 1, viewCount)
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select count(*) from information_schema.tables where table_schema='app' and table_name='v2'").Scan(&tableCount))
		require.Equal(t, 1, tableCount)
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select count(*) from information_schema.statistics where table_schema='app' and table_name='v2'").Scan(&statCount))
		require.Equal(t, 0, statCount)
		statusRows, err := tenant.QueryContext(ctx, "show table status from app like 'v2'")
		require.NoError(t, err)
		defer statusRows.Close()
		require.True(t, statusRows.Next())
		require.NoError(t, statusRows.Err())

		// P0-2: DEFINER vs INVOKER nested view chain positive & negative authorization.
		_, err = tenant.ExecContext(ctx, "create role invoker_role")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create user invoker_user identified by '111' default role invoker_role")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "set view_security_type='INVOKER'")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "create view app.v_invoker as select a, b from app.t")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "set view_security_type='DEFINER'")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "grant select on view app.v2 to invoker_role")
		require.NoError(t, err)
		_, err = tenant.ExecContext(ctx, "grant select on view app.v_invoker to invoker_role")
		require.NoError(t, err)

		invoker := recoverySQLClientWithUser(t, cn, account+"#invoker_user")
		defer invoker.Close()
		// Positive: DEFINER v2 succeeds without base table grant.
		var defA int
		require.NoError(t, invoker.QueryRowContext(ctx, "select a from app.v2 where a = 1").Scan(&defA))
		require.Equal(t, 1, defA)
		// Negative: INVOKER v_invoker fails without base table app.t grant.
		_, err = invoker.ExecContext(ctx, "select a from app.v_invoker")
		require.Error(t, err)
		// Positive after base table grant, then negative after revoke.
		_, err = tenant.ExecContext(ctx, "grant select on table app.t to invoker_role")
		require.NoError(t, err)
		var invA int
		require.NoError(t, invoker.QueryRowContext(ctx, "select a from app.v_invoker where a = 1").Scan(&invA))
		require.Equal(t, 1, invA)
		_, err = tenant.ExecContext(ctx, "revoke select on table app.t from invoker_role")
		require.NoError(t, err)
		_, err = invoker.ExecContext(ctx, "select a from app.v_invoker where a = 1")
		require.Error(t, err)
	})
}

func TestViewMetadataPreparedISAndDMLAndUncommittedShowAcceptance(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)

		sysDB := recoverySQLClient(t, cn)
		defer sysDB.Close()

		const account = "view_meta_prep_is_dml_acc"
		_, err = sysDB.ExecContext(ctx, "drop account if exists "+account)
		require.NoError(t, err)
		_, err = sysDB.ExecContext(ctx, "create account "+account+" admin_name='root' identified by '111'")
		require.NoError(t, err)
		defer func() {
			dropAccCtx, cancelAcc := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancelAcc()
			_, dropErr := sysDB.ExecContext(dropAccCtx, "drop account if exists "+account)
			require.NoError(t, dropErr)
		}()

		_, err = sysDB.ExecContext(ctx, "alter account "+account+" set view_metadata = 'DERIVED'")
		require.NoError(t, err)

		tenant := recoverySQLClientWithUser(t, cn, account+"#root#accountadmin")
		defer tenant.Close()

		for _, stmt := range []string{
			"create database app",
			"create table app.t (a int, b varchar(10))",
			"insert into app.t values (1, 'x'), (2, 'y')",
			"create table app.sink (a int, b varchar(25))",
			"create view app.v as select a, b from app.t",
			"alter table app.t modify column b varchar(25), algorithm=copy",
		} {
			_, err = tenant.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}

		// 1. Prepared INFORMATION_SCHEMA.COLUMNS in DERIVED mode.
		conn, err := tenant.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		_, err = conn.ExecContext(ctx, "set @db = 'app'")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "set @tbl = 'v'")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "prepare s_is from 'select column_name, column_type from information_schema.columns where table_schema = ? and table_name = ? order by ordinal_position'")
		require.NoError(t, err)
		var cols []string
		func() {
			rows, queryErr := conn.QueryContext(ctx, "execute s_is using @db, @tbl")
			require.NoError(t, queryErr)
			defer rows.Close()
			for rows.Next() {
				var name, typ string
				require.NoError(t, rows.Scan(&name, &typ))
				cols = append(cols, name+":"+typ)
			}
			require.NoError(t, rows.Err())
		}()
		require.Equal(t, []string{"a:int", "b:varchar(25)"}, cols)
		_, err = conn.ExecContext(ctx, "deallocate prepare s_is")
		require.NoError(t, err)

		// 2. Prepared INSERT ... SELECT FROM view in DERIVED mode.
		_, err = conn.ExecContext(ctx, "set @min_a = 1")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "prepare s_ins from 'insert into app.sink select a, b from app.v where a > ?'")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "execute s_ins using @min_a")
		require.NoError(t, err)
		var sinkCount int
		var sinkB string
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*), min(b) from app.sink").Scan(&sinkCount, &sinkB))
		require.Equal(t, 1, sinkCount)
		require.Equal(t, "y", sinkB)
		_, err = conn.ExecContext(ctx, "deallocate prepare s_ins")
		require.NoError(t, err)

		// 2b. REPLACE INTO ... SELECT FROM view in DERIVED mode.
		_, err = conn.ExecContext(ctx, "replace into app.sink select a, b from app.v where a = 1")
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from app.sink").Scan(&sinkCount))
		require.Equal(t, 2, sinkCount)

		// 3. Explicit transaction CREATE VIEW followed by DESC before COMMIT (including empty schema).
		_, err = conn.ExecContext(ctx, "create database empty_app")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "begin")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "create view empty_app.v_uncommitted as select a, b from app.t")
		require.NoError(t, err)
		descRows, err := conn.QueryContext(ctx, "desc empty_app.v_uncommitted")
		require.NoError(t, err)
		defer descRows.Close()
		var descCols []string
		for descRows.Next() {
			var field, colType, null, key, def, extra, comment *string
			require.NoError(t, descRows.Scan(&field, &colType, &null, &key, &def, &extra, &comment))
			if field != nil && colType != nil {
				descCols = append(descCols, *field+":"+*colType)
			}
		}
		require.NoError(t, descRows.Err())
		require.NoError(t, descRows.Close())
		require.Equal(t, []string{"a:int", "b:varchar(25)"}, descCols)
		_, err = conn.ExecContext(ctx, "rollback")
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		require.NoError(t, tenant.Close())

		// 4. Account-level snapshot restore of a dropped DERIVED account preserves view_metadata_version = 1.
		const snapName = "snap_view_meta_acc_restore"
		_, err = sysDB.ExecContext(ctx, "drop snapshot if exists "+snapName)
		require.NoError(t, err)
		_, err = sysDB.ExecContext(ctx, "create snapshot "+snapName+" for account "+account)
		require.NoError(t, err)
		defer func() {
			dropSnapCtx, cancelSnap := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancelSnap()
			_, dropErr := sysDB.ExecContext(dropSnapCtx, "drop snapshot if exists "+snapName)
			require.NoError(t, dropErr)
		}()
		_, err = sysDB.ExecContext(ctx, "drop account "+account)
		require.NoError(t, err)
		_, err = sysDB.ExecContext(ctx, `restore account `+account+`{snapshot="`+snapName+`"}`)
		require.NoError(t, err)

		var restoredMode uint64
		require.NoError(t, sysDB.QueryRowContext(ctx,
			"select view_metadata_version from mo_catalog.mo_account where account_name = ?", account).Scan(&restoredMode))
		require.Equal(t, uint64(1), restoredMode)
	})
}
