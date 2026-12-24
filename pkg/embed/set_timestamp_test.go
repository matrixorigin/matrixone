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
	"database/sql"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSetTimestampSQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()

		var conn *sql.Conn
		require.Eventually(t, func() bool {
			var connErr error
			conn, connErr = db.Conn(ctx)
			return connErr == nil
		}, 15*time.Second, 200*time.Millisecond)
		defer conn.Close()

		exec := func(t *testing.T, q string) {
			t.Helper()
			_, execErr := conn.ExecContext(ctx, q)
			require.NoError(t, execErr, q)
		}
		resetTimestamp := func() {
			_, _ = conn.ExecContext(ctx, "set timestamp = default")
		}

		const dbName = "set_timestamp_28599"
		exec(t, "create database "+dbName)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cleanupCancel()
			_, _ = conn.ExecContext(cleanupCtx, "set timestamp = default")
			_, _ = conn.ExecContext(cleanupCtx, "drop database if exists "+dbName)
		}()
		exec(t, "use "+dbName)
		exec(t, "set time_zone = '+00:00'")

		t.Run("default_live_clock_and_global_rejection", func(t *testing.T) {
			before := time.Now().Unix()
			var tsVal, sesTsVal float64
			var floorEq, gtEpoch, microsEq int
			require.NoError(t, conn.QueryRowContext(ctx,
				"select @@timestamp, @@session.timestamp, floor(@@timestamp) = unix_timestamp(), @@timestamp > 1700000000, cast(@@timestamp as decimal(20,6)) = unix_timestamp(now(6))").
				Scan(&tsVal, &sesTsVal, &floorEq, &gtEpoch, &microsEq))
			after := time.Now().Unix()
			require.GreaterOrEqual(t, int64(tsVal), before)
			require.LessOrEqual(t, int64(tsVal), after+1)
			require.Equal(t, tsVal, sesTsVal)
			require.Equal(t, 1, floorEq)
			require.Equal(t, 1, gtEpoch)
			require.Equal(t, 1, microsEq)

			var varName, varVal string
			require.NoError(t, conn.QueryRowContext(ctx, "show variables like 'timestamp'").Scan(&varName, &varVal))
			require.Equal(t, "timestamp", varName)
			parsed, parseErr := strconv.ParseFloat(varVal, 64)
			require.NoError(t, parseErr)
			require.GreaterOrEqual(t, int64(parsed), before)
			require.LessOrEqual(t, int64(parsed), time.Now().Unix()+1)

			rows, queryErr := conn.QueryContext(ctx, "show global variables like 'timestamp'")
			require.NoError(t, queryErr)
			defer rows.Close()
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())

			_, err := conn.ExecContext(ctx, "set global timestamp = 1700000000")
			require.Error(t, err)
			var ignored string
			require.Error(t, conn.QueryRowContext(ctx, "select @@global.timestamp").Scan(&ignored))
		})

		t.Run("whole_and_fractional_clock_functions_and_sysdate", func(t *testing.T) {
			defer resetTimestamp()
			exec(t, "set timestamp = 1700000000")

			var (
				tsDec, now0, now6, curTs6, localTime6, localTs6 string
				utcTs6, curDate, curDate2, utcDate              string
				curTime, curTime2, utcTime                      string
				unixTs                                          int64
				sysdateUnix, sysdateUnix0                       float64
				sysdateYear                                     int
			)
			beforeWall := time.Now().Unix()
			require.NoError(t, conn.QueryRowContext(ctx, `
				select
					cast(@@timestamp as decimal(20,6)),
					cast(now() as char),
					cast(now(6) as char),
					cast(current_timestamp(6) as char),
					cast(localtime(6) as char),
					cast(localtimestamp(6) as char),
					cast(utc_timestamp(6) as char),
					cast(curdate() as char),
					cast(current_date() as char),
					cast(utc_date() as char),
					cast(curtime() as char),
					cast(current_time() as char),
					cast(utc_time() as char),
					unix_timestamp(),
					unix_timestamp(sysdate()),
					unix_timestamp(sysdate(0)),
					year(sysdate())
			`).Scan(
				&tsDec, &now0, &now6, &curTs6, &localTime6, &localTs6,
				&utcTs6, &curDate, &curDate2, &utcDate,
				&curTime, &curTime2, &utcTime,
				&unixTs, &sysdateUnix, &sysdateUnix0, &sysdateYear,
			))
			require.Equal(t, "1700000000.000000", tsDec)
			require.Equal(t, "2023-11-14 22:13:20", now0)
			require.Equal(t, "2023-11-14 22:13:20.000000", now6)
			require.Equal(t, "2023-11-14 22:13:20.000000", curTs6)
			require.Equal(t, "2023-11-14 22:13:20.000000", localTime6)
			require.Equal(t, "2023-11-14 22:13:20.000000", localTs6)
			require.Equal(t, "2023-11-14 22:13:20.000000", utcTs6)
			require.Equal(t, "2023-11-14", curDate)
			require.Equal(t, "2023-11-14", curDate2)
			require.Equal(t, "2023-11-14", utcDate)
			require.Equal(t, "22:13:20", curTime)
			require.Equal(t, "22:13:20", curTime2)
			require.Equal(t, "22:13:20", utcTime)
			require.Equal(t, int64(1700000000), unixTs)
			require.GreaterOrEqual(t, int64(sysdateUnix), beforeWall, "SYSDATE must stay wall-clock")
			require.GreaterOrEqual(t, int64(sysdateUnix0), beforeWall, "SYSDATE(0) must stay wall-clock")
			require.NotEqual(t, 2023, sysdateYear, "SYSDATE must stay wall-clock")

			// Session timezone shifts local date/time while UTC functions stay UTC.
			exec(t, "set time_zone = '+08:00'")
			var localDate, localTime, zUtcDate, zUtcTime, zUtcTs string
			require.NoError(t, conn.QueryRowContext(ctx,
				"select cast(curdate() as char), cast(curtime() as char), cast(utc_date() as char), cast(utc_time() as char), cast(utc_timestamp(6) as char)").
				Scan(&localDate, &localTime, &zUtcDate, &zUtcTime, &zUtcTs))
			require.Equal(t, "2023-11-15", localDate)
			require.Equal(t, "06:13:20", localTime)
			require.Equal(t, "2023-11-14", zUtcDate)
			require.Equal(t, "22:13:20", zUtcTime)
			require.Equal(t, "2023-11-14 22:13:20.000000", zUtcTs)
			exec(t, "set time_zone = '+00:00'")

			// Microsecond precision across representative binary & decimal fractions.
			exec(t, "set timestamp = 1700000000.123456")
			var fracNow, fracUtc, fracCurTime, fracUtcTime, fracVar string
			var fracUnix int64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select cast(now(6) as char), cast(utc_timestamp(6) as char), cast(curtime(6) as char), cast(utc_time(6) as char), cast(@@session.timestamp as decimal(20,6)), unix_timestamp()").
				Scan(&fracNow, &fracUtc, &fracCurTime, &fracUtcTime, &fracVar, &fracUnix))
			require.Equal(t, "2023-11-14 22:13:20.123456", fracNow)
			require.Equal(t, "2023-11-14 22:13:20.123456", fracUtc)
			require.Equal(t, "22:13:20.123456", fracCurTime)
			require.Equal(t, "22:13:20.123456", fracUtcTime)
			require.Equal(t, "1700000000.123456", fracVar)
			require.Equal(t, int64(1700000000), fracUnix)

			for _, fraction := range []string{
				"000001", "123456", "125000", "250000", "375000",
				"500000", "625000", "750000", "875000", "999999",
			} {
				exec(t, "set session timestamp = 1704067200."+fraction)
				var cfgDec, gotNow, gotCur, gotUtc string
				require.NoError(t, conn.QueryRowContext(ctx,
					"select cast(@@session.timestamp as decimal(20,6)), cast(now(6) as char), cast(current_timestamp(6) as char), cast(utc_timestamp(6) as char)").
					Scan(&cfgDec, &gotNow, &gotCur, &gotUtc))
				require.Equal(t, "1704067200."+fraction, cfgDec)
				require.Equal(t, "2024-01-01 00:00:00."+fraction, gotNow)
				require.Equal(t, gotNow, gotCur)
				require.Equal(t, gotNow, gotUtc)
			}

			// Positive tiny override rounded to epoch zero must stay frozen at epoch zero.
			exec(t, "set session timestamp = 0.0000001")
			var epochText string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(now(6) as char)").Scan(&epochText))
			require.Equal(t, "1970-01-01 00:00:00.000000", epochText)
		})

		t.Run("invalid_values_rollback_and_staged_reset_single_clock", func(t *testing.T) {
			defer resetTimestamp()
			exec(t, "set timestamp = 1704067200.125000")

			for _, bad := range []string{
				"set timestamp = -1",
				"set timestamp = -0.000001",
				"set timestamp = 'abc'",
				"set timestamp = ''",
				"set timestamp = null",
				"set timestamp = 1e30",
				"set global timestamp = 1704067200",
				"set timestamp = 1700000000, nonexistent_sysvar_28599 = 1",
			} {
				_, err := conn.ExecContext(ctx, bad)
				require.Error(t, err, bad)
			}
			var retainedNow, retainedDec string
			require.NoError(t, conn.QueryRowContext(ctx,
				"select cast(now(6) as char), cast(@@timestamp as decimal(20,6))").
				Scan(&retainedNow, &retainedDec))
			require.Equal(t, "2024-01-01 00:00:00.125000", retainedNow)
			require.Equal(t, "1704067200.125000", retainedDec)

			// Failed multi-assignment from unoverridden zero state must preserve live clock.
			exec(t, "set timestamp = 0")
			beforeFail := time.Now().Unix()
			_, err := conn.ExecContext(ctx, "set timestamp = 1700000000, nonexistent_sysvar_28599 = 1")
			require.Error(t, err)
			var liveUnix int64
			var liveEq int
			require.NoError(t, conn.QueryRowContext(ctx,
				"select unix_timestamp(), floor(@@timestamp) = unix_timestamp()").
				Scan(&liveUnix, &liveEq))
			require.GreaterOrEqual(t, liveUnix, beforeFail)
			require.Equal(t, 1, liveEq)

			// Multi-assignment SET visibility of overridden and delayed staged-reset single clock.
			var seenOverridden float64
			exec(t, "set timestamp = 1704067200.5, @seen_ts = @@timestamp")
			require.NoError(t, conn.QueryRowContext(ctx, "select @seen_ts").Scan(&seenOverridden))
			require.InDelta(t, 1704067200.5, seenOverridden, 1e-6)

			exec(t, "set timestamp = 1700000000")
			exec(t, "set timestamp = 0, @same_floor = if(sleep(2) = 0, floor(@@timestamp) = unix_timestamp(), null), @same_micros = if(sleep(1) = 0, cast(@@timestamp as decimal(20,6)) = unix_timestamp(now(6)), null)")
			var sameFloor, sameMicros int
			require.NoError(t, conn.QueryRowContext(ctx, "select @same_floor, @same_micros").Scan(&sameFloor, &sameMicros))
			require.Equal(t, 1, sameFloor, "staged reset @@timestamp and UNIX_TIMESTAMP() must share one statement clock across delay")
			require.Equal(t, 1, sameMicros, "staged reset @@timestamp and NOW(6) must match to the microsecond across delay")

			// Reset via 0, -0.0, and DEFAULT all restore wall clock for both NOW() and @@timestamp.
			for _, reset := range []string{"0", "-0.0", "default"} {
				exec(t, "set session timestamp = 1704067200.125")
				before := time.Now().Unix()
				exec(t, "set session timestamp = "+reset)
				var u int64
				var liveVar float64
				require.NoError(t, conn.QueryRowContext(ctx, "select unix_timestamp(), @@timestamp").Scan(&u, &liveVar))
				after := time.Now().Unix()
				require.GreaterOrEqual(t, u, before, reset)
				require.LessOrEqual(t, u, after, reset)
				require.GreaterOrEqual(t, int64(liveVar), before, reset)
				require.LessOrEqual(t, int64(liveVar), after+1, reset)
			}
		})

		t.Run("prepare_execute_and_plan_cache_reuse", func(t *testing.T) {
			defer resetTimestamp()

			// Binary prepared statement must track each SET TIMESTAMP change.
			exec(t, "set timestamp = 1704067200.125000")
			stmt, prepErr := conn.PrepareContext(ctx,
				"select cast(now(6) as char), cast(utc_timestamp(6) as char), unix_timestamp(), cast(@@session.timestamp as decimal(20,6))")
			require.NoError(t, prepErr)
			defer stmt.Close()

			for _, step := range []struct {
				setVal, wantNow, wantDec string
				wantUnix                 int64
			}{
				{"1704067200.125000", "2024-01-01 00:00:00.125000", "1704067200.125000", 1704067200},
				{"1704067200.625000", "2024-01-01 00:00:00.625000", "1704067200.625000", 1704067200},
				{"1700000000.123456", "2023-11-14 22:13:20.123456", "1700000000.123456", 1700000000},
			} {
				exec(t, "set timestamp = "+step.setVal)
				var gotNow, gotUtc, gotDec string
				var gotUnix int64
				require.NoError(t, stmt.QueryRowContext(ctx).Scan(&gotNow, &gotUtc, &gotUnix, &gotDec))
				require.Equal(t, step.wantNow, gotNow)
				require.Equal(t, step.wantNow, gotUtc)
				require.Equal(t, step.wantUnix, gotUnix)
				require.Equal(t, step.wantDec, gotDec)
			}

			// SQL PREPARE / EXECUTE across two SET TIMESTAMP changes and reset.
			exec(t, "prepare p_ts from 'select cast(now(6) as char), unix_timestamp(), cast(@@timestamp as decimal(20,6))'")
			defer func() { _, _ = conn.ExecContext(ctx, "deallocate prepare p_ts") }()
			for _, step := range []struct {
				setVal, wantNow, wantDec string
				wantUnix                 int64
			}{
				{"1704067200.250000", "2024-01-01 00:00:00.250000", "1704067200.250000", 1704067200},
				{"1704067260.750000", "2024-01-01 00:01:00.750000", "1704067260.750000", 1704067260},
			} {
				exec(t, "set timestamp = "+step.setVal)
				var gotNow, gotDec string
				var gotUnix int64
				require.NoError(t, conn.QueryRowContext(ctx, "execute p_ts").Scan(&gotNow, &gotUnix, &gotDec))
				require.Equal(t, step.wantNow, gotNow)
				require.Equal(t, step.wantUnix, gotUnix)
				require.Equal(t, step.wantDec, gotDec)
			}
			beforePrepReset := time.Now().Unix()
			exec(t, "set timestamp = default")
			var resetNow, resetDec string
			var resetUnix int64
			require.NoError(t, conn.QueryRowContext(ctx, "execute p_ts").Scan(&resetNow, &resetUnix, &resetDec))
			require.GreaterOrEqual(t, resetUnix, beforePrepReset)
			parsedResetDec, parseErr := strconv.ParseFloat(resetDec, 64)
			require.NoError(t, parseErr)
			require.Equal(t, resetUnix, int64(parsedResetDec))

			// Repeated identical bare @@timestamp COM_QUERY (cacheable plan) tracks updates and reset.
			const bareVarQuery = "select @@timestamp"
			for _, step := range []struct {
				setVal string
				want   float64
			}{
				{"1704067200.125000", 1704067200.125},
				{"1704067200.875000", 1704067200.875},
			} {
				exec(t, "set timestamp = "+step.setVal)
				var got float64
				require.NoError(t, conn.QueryRowContext(ctx, bareVarQuery).Scan(&got))
				require.InDelta(t, step.want, got, 1e-6)
			}
			beforeBareReset := time.Now().Unix()
			exec(t, "set timestamp = 0")
			var gotBareLive float64
			require.NoError(t, conn.QueryRowContext(ctx, bareVarQuery).Scan(&gotBareLive))
			require.GreaterOrEqual(t, int64(gotBareLive), beforeBareReset)
		})

		t.Run("default_and_on_update_current_timestamp", func(t *testing.T) {
			defer resetTimestamp()
			exec(t, "create table auto_ts(id int primary key, created_at timestamp(6) default current_timestamp(6), updated_at timestamp(6) default current_timestamp(6) on update current_timestamp(6))")

			exec(t, "set timestamp = 1704067200.125000")
			exec(t, "insert into auto_ts(id) values (1)")
			var createdAt, updatedAt string
			require.NoError(t, conn.QueryRowContext(ctx,
				"select cast(created_at as char), cast(updated_at as char) from auto_ts where id = 1").
				Scan(&createdAt, &updatedAt))
			require.Equal(t, "2024-01-01 00:00:00.125000", createdAt)
			require.Equal(t, "2024-01-01 00:00:00.125000", updatedAt)

			exec(t, "set timestamp = 1704067260.250000")
			exec(t, "update auto_ts set id = 2 where id = 1")
			require.NoError(t, conn.QueryRowContext(ctx,
				"select cast(created_at as char), cast(updated_at as char) from auto_ts where id = 2").
				Scan(&createdAt, &updatedAt))
			require.Equal(t, "2024-01-01 00:00:00.125000", createdAt)
			require.Equal(t, "2024-01-01 00:01:00.250000", updatedAt)
		})

		t.Run("stored_procedure_clock_and_nested_call", func(t *testing.T) {
			defer resetTimestamp()
			exec(t, "create procedure p_ts_check() 'begin select cast(now(6) as char), unix_timestamp(), cast(@@timestamp as decimal(20,6)); end'")
			defer func() { _, _ = conn.ExecContext(ctx, "drop procedure if exists p_ts_check") }()

			exec(t, "set timestamp = 1704067200.375000")
			var gotNow, gotDec string
			var gotUnix int64
			require.NoError(t, conn.QueryRowContext(ctx, "call p_ts_check()").Scan(&gotNow, &gotUnix, &gotDec))
			require.Equal(t, "2024-01-01 00:00:00.375000", gotNow)
			require.Equal(t, int64(1704067200), gotUnix)
			require.Equal(t, "1704067200.375000", gotDec)

			// Unoverridden CALL after delay: @@timestamp, UNIX_TIMESTAMP(), and NOW(6)
			// must all observe the body statement's single clock.
			exec(t, "create procedure p_clock() 'begin do sleep(2); select floor(@@timestamp), unix_timestamp(), floor(@@timestamp) = unix_timestamp(), cast(@@timestamp as decimal(20,6)) = unix_timestamp(now(6)); end'")
			defer func() { _, _ = conn.ExecContext(ctx, "drop procedure if exists p_clock") }()

			exec(t, "set timestamp = 0")
			beforeCall := time.Now().Unix()
			var floorTs float64
			var bodyUnix int64
			var floorEq, microsEq int
			require.NoError(t, conn.QueryRowContext(ctx, "call p_clock()").Scan(&floorTs, &bodyUnix, &floorEq, &microsEq))
			require.Equal(t, bodyUnix, int64(floorTs))
			require.Equal(t, 1, floorEq, "unoverridden procedure body @@timestamp must match UNIX_TIMESTAMP() after delay")
			require.Equal(t, 1, microsEq, "unoverridden procedure body @@timestamp must match NOW(6) microseconds after delay")
			require.GreaterOrEqual(t, bodyUnix, beforeCall+1)

			// Nested CALL + procedure scalar expressions (both unoverridden and overridden).
			exec(t, "create procedure p_inner_clock() 'begin select floor(@@timestamp) = unix_timestamp(), cast(@@timestamp as decimal(20,6)) = unix_timestamp(now(6)), cast(now(6) as char), year(sysdate()); end'")
			defer func() { _, _ = conn.ExecContext(ctx, "drop procedure if exists p_inner_clock") }()
			exec(t, "create procedure p_outer_clock() 'begin declare sp_eq int default 0; do sleep(2); set sp_eq = (floor(@@timestamp) = unix_timestamp()); set @outer_sp_eq = sp_eq; call p_inner_clock(); end'")
			defer func() { _, _ = conn.ExecContext(ctx, "drop procedure if exists p_outer_clock") }()

			exec(t, "set timestamp = 0")
			var innerFloorEq, innerMicrosEq, innerSysYear, outerSpEq int
			var innerNow string
			require.NoError(t, conn.QueryRowContext(ctx, "call p_outer_clock()").Scan(&innerFloorEq, &innerMicrosEq, &innerNow, &innerSysYear))
			require.Equal(t, 1, innerFloorEq)
			require.Equal(t, 1, innerMicrosEq)
			require.NoError(t, conn.QueryRowContext(ctx, "select @outer_sp_eq").Scan(&outerSpEq))
			require.Equal(t, 1, outerSpEq)

			exec(t, "set timestamp = 1704067200.375000")
			require.NoError(t, conn.QueryRowContext(ctx, "call p_outer_clock()").Scan(&innerFloorEq, &innerMicrosEq, &innerNow, &innerSysYear))
			require.Equal(t, 1, innerFloorEq)
			require.Equal(t, 1, innerMicrosEq)
			require.Equal(t, "2024-01-01 00:00:00.375000", innerNow)
			require.NotEqual(t, 2024, innerSysYear, "SYSDATE inside nested CALL must remain wall-clock")
			require.NoError(t, conn.QueryRowContext(ctx, "select @outer_sp_eq").Scan(&outerSpEq))
			require.Equal(t, 1, outerSpEq)
		})

		t.Run("client_multi_rhs_set_and_do_single_clock", func(t *testing.T) {
			defer resetTimestamp()

			// Ordinary client non-reset multi-RHS SET (direct, text PREPARE, and binary PREPARE).
			const clientMultiSet = "set @before_clock = unix_timestamp(), @before_micros = unix_timestamp(now(6)), @delay_clock = sleep(2), @after_clock = floor(@@timestamp), @after_micros = cast(@@timestamp as decimal(20,6)), @sys_after = unix_timestamp(sysdate())"

			checkClientMultiResult := func(label string) {
				t.Helper()
				var beforeUnix, afterUnix int64
				var eqSec, eqMicros, sysAdv, nextAdv int
				require.NoError(t, conn.QueryRowContext(ctx,
					"select @before_clock, cast(@after_clock as signed), @before_clock = @after_clock, @before_micros = @after_micros, cast(@sys_after as double) > @before_clock, unix_timestamp() > @before_clock").
					Scan(&beforeUnix, &afterUnix, &eqSec, &eqMicros, &sysAdv, &nextAdv), label)
				require.Equal(t, beforeUnix, afterUnix, label)
				require.Equal(t, 1, eqSec, label+": client multi-RHS SET must share one statement clock")
				require.Equal(t, 1, eqMicros, label+": client multi-RHS SET microseconds must match")
				require.Equal(t, 1, sysAdv, label+": SYSDATE() must remain wall-clock across SLEEP")
				require.Equal(t, 1, nextAdv, label+": next statement must refresh live wall clock")
			}

			exec(t, "set timestamp = 0")
			exec(t, clientMultiSet)
			checkClientMultiResult("direct_client_set")

			exec(t, "prepare p_client_multi_set from '"+clientMultiSet+"'")
			defer func() { _, _ = conn.ExecContext(ctx, "deallocate prepare p_client_multi_set") }()
			exec(t, "execute p_client_multi_set")
			checkClientMultiResult("sql_prepared_client_set")

			binSetStmt, prepErr := conn.PrepareContext(ctx, clientMultiSet)
			require.NoError(t, prepErr)
			defer binSetStmt.Close()
			_, err := binSetStmt.ExecContext(ctx)
			require.NoError(t, err)
			checkClientMultiResult("binary_prepared_client_set")

			// Client multi-expression DO shares one statement clock and refreshes afterward.
			exec(t, "do @do_before := unix_timestamp(), @do_micros := unix_timestamp(now(6)), sleep(2), @do_after := floor(@@timestamp), @do_after_micros := cast(@@timestamp as decimal(20,6)), @do_sys := unix_timestamp(sysdate())")
			var doEqSec, doEqMicros, doSysAdv, doNextAdv int
			require.NoError(t, conn.QueryRowContext(ctx,
				"select @do_before = @do_after, @do_micros = @do_after_micros, cast(@do_sys as double) > @do_before, unix_timestamp() > @do_before").
				Scan(&doEqSec, &doEqMicros, &doSysAdv, &doNextAdv))
			require.Equal(t, 1, doEqSec)
			require.Equal(t, 1, doEqMicros)
			require.Equal(t, 1, doSysAdv)
			require.Equal(t, 1, doNextAdv)

			// Failed multi-RHS client SET does not pin subsequent statements' clock.
			exec(t, "set @err_prev = unix_timestamp()")
			_, err = conn.ExecContext(ctx, "set @err_prev = 1, @err_delay = sleep(2), @err_bad = cast('invalid_json' as json)")
			require.Error(t, err)
			var errKept, errRefreshed int
			require.NoError(t, conn.QueryRowContext(ctx, "select @err_prev > 1700000000, unix_timestamp() > @err_prev").Scan(&errKept, &errRefreshed))
			require.Equal(t, 1, errKept)
			require.Equal(t, 1, errRefreshed)
		})

		t.Run("procedure_multi_rhs_set_and_do_single_clock", func(t *testing.T) {
			defer resetTimestamp()

			// Procedure multi-RHS SET (local + user), multi-expression DO, nested CALL,
			// override inheritance, SYSDATE wall-clock, and post-error clock refresh.
			var err error
			exec(t, "create procedure p_multi_clock() 'begin declare loc_before bigint default 0; declare loc_after bigint default 0; set loc_before = unix_timestamp(), @before_clock = unix_timestamp(), @before_micros = unix_timestamp(now(6)), @delay_clock = sleep(2), loc_after = floor(@@timestamp), @after_clock = floor(@@timestamp), @after_micros = cast(@@timestamp as decimal(20,6)), @sys_after = unix_timestamp(sysdate()); set @loc_eq = (loc_before = loc_after), @loc_user_eq = (loc_before = @before_clock); do @sp_do_before := unix_timestamp(), @sp_do_micros := unix_timestamp(now(6)), sleep(2), @sp_do_after := floor(@@timestamp), @sp_do_after_micros := cast(@@timestamp as decimal(20,6)), @sp_do_sys := unix_timestamp(sysdate()); end'")
			defer func() { _, _ = conn.ExecContext(ctx, "drop procedure if exists p_multi_clock") }()
			exec(t, "create procedure p_outer_multi_clock() 'begin do sleep(1); call p_multi_clock(); end'")
			defer func() { _, _ = conn.ExecContext(ctx, "drop procedure if exists p_outer_multi_clock") }()
			exec(t, "create procedure p_multi_fail() 'begin set @sp_fail_kept = unix_timestamp(), @sp_fail_delay = sleep(2), @sp_fail_bad = cast(''invalid_json'' as json); end'")
			defer func() { _, _ = conn.ExecContext(ctx, "drop procedure if exists p_multi_fail") }()

			verifyProcUnoverridden := func(label string) {
				t.Helper()
				var beforeUnix, afterUnix int64
				var eqSec, eqMicros, locEq, locUserEq, sysAdv int
				var doEqSec, doEqMicros, doRefreshed, doSysAdv, clientRefreshed int
				require.NoError(t, conn.QueryRowContext(ctx,
					"select @before_clock, cast(@after_clock as signed), @before_clock = @after_clock, @before_micros = @after_micros, @loc_eq, @loc_user_eq, cast(@sys_after as double) > @before_clock, @sp_do_before = @sp_do_after, @sp_do_micros = @sp_do_after_micros, @sp_do_before > @before_clock, cast(@sp_do_sys as double) > @sp_do_before, unix_timestamp() > @sp_do_before").
					Scan(&beforeUnix, &afterUnix, &eqSec, &eqMicros, &locEq, &locUserEq, &sysAdv, &doEqSec, &doEqMicros, &doRefreshed, &doSysAdv, &clientRefreshed), label)
				require.Equal(t, beforeUnix, afterUnix, label)
				require.Equal(t, 1, eqSec, label+": procedure multi-RHS SET must share one body statement clock")
				require.Equal(t, 1, eqMicros, label+": procedure multi-RHS SET microseconds must match")
				require.Equal(t, 1, locEq, label)
				require.Equal(t, 1, locUserEq, label)
				require.Equal(t, 1, sysAdv, label+": SYSDATE() must advance across SLEEP inside procedure SET")
				require.Equal(t, 1, doEqSec, label+": procedure multi-expression DO must share one body statement clock")
				require.Equal(t, 1, doEqMicros, label)
				require.Equal(t, 1, doRefreshed, label+": subsequent body statement must refresh live clock")
				require.Equal(t, 1, doSysAdv, label+": SYSDATE() must advance across SLEEP inside procedure DO")
				require.Equal(t, 1, clientRefreshed, label+": client statement after CALL must refresh live clock")
			}

			exec(t, "set timestamp = 0")
			exec(t, "call p_multi_clock()")
			verifyProcUnoverridden("direct_call_unoverridden")

			exec(t, "call p_outer_multi_clock()")
			verifyProcUnoverridden("nested_call_unoverridden")

			// Positive session override still propagates across nested CALL multi-RHS SET and DO,
			// while SYSDATE() remains live wall-clock.
			exec(t, "set timestamp = 1704067200.375000")
			exec(t, "call p_outer_multi_clock()")
			var ovBefore, ovAfter, ovDoBefore, ovDoAfter int64
			var ovEqMicros, ovDoEqMicros, ovSysWall int
			require.NoError(t, conn.QueryRowContext(ctx,
				"select @before_clock, cast(@after_clock as signed), @sp_do_before, cast(@sp_do_after as signed), @before_micros = @after_micros, @sp_do_micros = @sp_do_after_micros, cast(@sys_after as double) > 1704067200").
				Scan(&ovBefore, &ovAfter, &ovDoBefore, &ovDoAfter, &ovEqMicros, &ovDoEqMicros, &ovSysWall))
			require.Equal(t, int64(1704067200), ovBefore)
			require.Equal(t, int64(1704067200), ovAfter)
			require.Equal(t, int64(1704067200), ovDoBefore)
			require.Equal(t, int64(1704067200), ovDoAfter)
			require.Equal(t, 1, ovEqMicros)
			require.Equal(t, 1, ovDoEqMicros)
			require.Equal(t, 1, ovSysWall)

			// Failed procedure multi-RHS SET does not publish partial assignment or pin client clock.
			exec(t, "set timestamp = 0")
			exec(t, "set @sp_fail_kept = unix_timestamp()")
			_, err = conn.ExecContext(ctx, "call p_multi_fail()")
			require.Error(t, err)
			var spFailRefreshed int
			require.NoError(t, conn.QueryRowContext(ctx, "select unix_timestamp() > @sp_fail_kept").Scan(&spFailRefreshed))
			require.Equal(t, 1, spFailRefreshed)
		})

		t.Run("cross_session_isolation_concurrent", func(t *testing.T) {
			connA, err := db.Conn(ctx)
			require.NoError(t, err)
			defer connA.Close()
			connB, err := db.Conn(ctx)
			require.NoError(t, err)
			defer connB.Close()

			_, err = connA.ExecContext(ctx, "set time_zone = '+00:00'")
			require.NoError(t, err)
			_, err = connB.ExecContext(ctx, "set time_zone = '+00:00'")
			require.NoError(t, err)
			defer func() {
				_, _ = connA.ExecContext(ctx, "set timestamp = default")
				_, _ = connB.ExecContext(ctx, "set timestamp = default")
			}()

			// Setting connA does not affect connB (still live wall clock).
			before := time.Now().Unix()
			_, err = connA.ExecContext(ctx, "set timestamp = 1700000000.123456")
			require.NoError(t, err)

			var unixB int64
			var varB float64
			require.NoError(t, connB.QueryRowContext(ctx, "select unix_timestamp(), @@timestamp").Scan(&unixB, &varB))
			require.GreaterOrEqual(t, unixB, before)
			require.GreaterOrEqual(t, int64(varB), before)

			// Concurrent queries across two distinct overrides remain completely isolated.
			_, err = connB.ExecContext(ctx, "set timestamp = 1704067200.875000")
			require.NoError(t, err)

			var wg sync.WaitGroup
			errCh := make(chan error, 2)
			checkLoop := func(c *sql.Conn, wantNow string, wantUnix int64) {
				defer wg.Done()
				for i := 0; i < 8; i++ {
					var gotNow string
					var gotUnix int64
					if qErr := c.QueryRowContext(ctx, "select cast(now(6) as char), unix_timestamp()").Scan(&gotNow, &gotUnix); qErr != nil {
						errCh <- qErr
						return
					}
					if gotNow != wantNow || gotUnix != wantUnix {
						errCh <- fmt.Errorf("got (%s, %d), want (%s, %d)", gotNow, gotUnix, wantNow, wantUnix)
						return
					}
				}
			}
			wg.Add(2)
			go checkLoop(connA, "2023-11-14 22:13:20.123456", 1700000000)
			go checkLoop(connB, "2024-01-01 00:00:00.875000", 1704067200)
			wg.Wait()
			close(errCh)
			for loopErr := range errCh {
				require.NoError(t, loopErr)
			}

			// Resetting connA leaves connB frozen.
			beforeReset := time.Now().Unix()
			_, err = connA.ExecContext(ctx, "set timestamp = default")
			require.NoError(t, err)
			var unixA int64
			var nowB string
			require.NoError(t, connA.QueryRowContext(ctx, "select unix_timestamp()").Scan(&unixA))
			require.NoError(t, connB.QueryRowContext(ctx, "select cast(now(6) as char)").Scan(&nowB))
			require.GreaterOrEqual(t, unixA, beforeReset)
			require.Equal(t, "2024-01-01 00:00:00.875000", nowB)
		})
	})
}
