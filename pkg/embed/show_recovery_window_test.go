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
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPitrRecoveryWindowMatchesRestore(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		system := openRecoveryWindowDB(t, port, "dump")
		exec := func(query string) {
			t.Helper()
			_, err := system.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		point := func() time.Time {
			t.Helper()
			var value string
			require.NoError(t, system.QueryRowContext(ctx, "select now(6)").Scan(&value))
			at, err := time.Parse("2006-01-02 15:04:05.999999", value)
			require.NoError(t, err)
			return at
		}
		restore := func(what, policy string, at time.Time) error {
			_, err := system.ExecContext(ctx, fmt.Sprintf("restore %s from pitr %s '%s'",
				what, policy, at.In(time.Local).Format("2006-01-02 15:04:05.999999")))
			return err
		}
		assertID := func(table string, id int) {
			t.Helper()
			rows, err := system.QueryContext(ctx, "select id from recovery_window_34635."+table)
			require.NoError(t, err)
			defer rows.Close()
			var found []int
			for rows.Next() {
				var got int
				require.NoError(t, rows.Scan(&got))
				found = append(found, got)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []int{id}, found)
		}
		cleanup := []string{
			"drop pitr if exists recovery_window_34635_db",
			"drop pitr if exists recovery_window_34635_account",
			"drop pitr if exists recovery_window_34635_cross",
			"drop database if exists recovery_window_34635",
			"drop account if exists recovery_window_34635_other",
		}
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			for _, statement := range cleanup {
				_, err := system.ExecContext(cleanupCtx, statement)
				assert.NoError(t, err, statement)
			}
		}()
		for _, statement := range cleanup {
			exec(statement)
		}
		exec("set time_zone = '+00:00'")
		exec("create database recovery_window_34635")
		exec("create pitr recovery_window_34635_db for database recovery_window_34635 range 1 'h'")
		beforeCreate := point()
		exec("create table recovery_window_34635.after_t (id int primary key)")
		exec("insert into recovery_window_34635.after_t values (1)")
		t0 := point()
		for _, query := range recoveryWindowQueries("after_t") {
			windows := readPitrWindows(t, ctx, system, query, "sys", "after_t", "recovery_window_34635_db")
			if assert.Len(t, windows, 1, query) {
				assert.True(t, windows[0].covers(t0), query)
				assert.True(t, windows[0].start.After(beforeCreate), query)
			}
		}
		exec("insert into recovery_window_34635.after_t values (2)")
		require.NoError(t, restore("database recovery_window_34635", "recovery_window_34635_db", t0))
		assertID("after_t", 1)
		exec("drop pitr recovery_window_34635_db")
		exec("drop database recovery_window_34635")

		exec("create account recovery_window_34635_other admin_name='admin' identified by '111'")
		other := openRecoveryWindowDB(t, port, "recovery_window_34635_other#admin#accountadmin")
		for _, query := range []string{
			"create database recovery_window_34635",
			"create table recovery_window_34635.t (id int primary key)",
			"insert into recovery_window_34635.t values (99)",
			"create pitr recovery_window_34635_other_pitr for account range 1 'h'",
		} {
			_, err := other.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := other.ExecContext(cleanupCtx, "drop pitr if exists recovery_window_34635_other_pitr")
			assert.NoError(t, err)
		}()

		exec("create pitr recovery_window_34635_account for account range 1 'h'")
		exec("create database recovery_window_34635")
		exec("create table recovery_window_34635.t (id int primary key)")
		exec("insert into recovery_window_34635.t values (11)")
		tOld := point()
		time.Sleep(time.Second)
		exec("drop database recovery_window_34635")
		tGap := point()
		time.Sleep(time.Second)
		exec("create database recovery_window_34635")
		exec("create table recovery_window_34635.t (id int primary key)")
		exec("insert into recovery_window_34635.t values (22)")
		tNew := point()

		for _, query := range recoveryWindowQueries("t") {
			windows := readPitrWindows(t, ctx, system, query, "sys", "t", "recovery_window_34635_account")
			if assert.Len(t, windows, 2, query) {
				assert.True(t, windows[0].covers(tOld) && windows[0].end.Before(tGap), "%s: window %v; old %v; gap %v", query, windows[0], tOld, tGap)
				assert.True(t, windows[1].covers(tNew) && windows[1].start.After(tGap), "%s: window %v; new %v; gap %v", query, windows[1], tNew, tGap)
			}
		}
		assert.Len(t, readPitrWindows(t, ctx, other, "show recovery_window for table recovery_window_34635 t",
			"recovery_window_34635_other", "t", "recovery_window_34635_other_pitr"), 1)
		assertID("t", 22)
		err = restore("database recovery_window_34635 table t", "recovery_window_34635_account", tGap)
		assert.ErrorContains(t, err, "table 't' does not exists at timestamp")
		assertID("t", 22)
		require.NoError(t, restore("database recovery_window_34635 table t", "recovery_window_34635_account", tOld))
		assertID("t", 11)
		require.NoError(t, restore("database recovery_window_34635 table t", "recovery_window_34635_account", tNew))
		assertID("t", 22)

		exec("drop pitr recovery_window_34635_account")
		_, err = other.ExecContext(ctx, "drop pitr recovery_window_34635_other_pitr")
		require.NoError(t, err)
		exec("create pitr recovery_window_34635_cross for account recovery_window_34635_other range 1 'h' internal")
		// INTERNAL records the transaction snapshot, which can precede a
		// previous statement's NOW(6). RESTORE excludes create_time itself.
		var created int64
		require.NoError(t, system.QueryRowContext(ctx,
			"select create_time from mo_catalog.mo_pitr where pitr_name = 'recovery_window_34635_cross' and create_account = 0").Scan(&created))
		firstRecoverable := time.Unix(0, created+1)
		beforeTable := point()
		_, err = other.ExecContext(ctx, "create table recovery_window_34635.after_t (id int primary key)")
		require.NoError(t, err)
		afterTable := point()
		for db, query := range map[*sql.DB]string{
			system: "show recovery_window for account recovery_window_34635_other",
			other:  "show recovery_window for account",
		} {
			seed := readPitrWindows(t, ctx, db, query, "recovery_window_34635_other", "t", "recovery_window_34635_cross")
			if assert.Len(t, seed, 1, query) {
				assert.Equal(t, firstRecoverable, seed[0].start, query)
				assert.True(t, seed[0].covers(beforeTable), query)
			}
			replay := readPitrWindows(t, ctx, db, query, "recovery_window_34635_other", "after_t", "recovery_window_34635_cross")
			if assert.Len(t, replay, 1, query) {
				assert.True(t, replay[0].start.After(beforeTable) && replay[0].covers(afterTable), query)
			}
		}
	})
}

func TestTablePitrRecoveryWindowRetainsBoundName(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openRecoveryWindowDB(t, cn.GetServiceConfig().CN.Frontend.Port, "dump")
		exec := func(query string) {
			t.Helper()
			_, err := db.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		point := func() time.Time {
			t.Helper()
			var raw string
			require.NoError(t, db.QueryRowContext(ctx, "select now(6)").Scan(&raw))
			at, err := time.Parse("2006-01-02 15:04:05.999999", raw)
			require.NoError(t, err)
			return at
		}
		restore := func(table, policy string, at time.Time) error {
			_, err := db.ExecContext(ctx, fmt.Sprintf("restore database recovery_window_34635 table %s from pitr %s '%s'",
				table, policy, at.In(time.Local).Format("2006-01-02 15:04:05.999999")))
			return err
		}
		const tablePolicy, dbPolicy, accountPolicy = "rw34635_table", "rw34635_db", "rw34635_account"
		const truncatePolicy = "rw34635_truncate"
		cleanup := []string{
			"drop pitr if exists " + tablePolicy,
			"drop pitr if exists " + truncatePolicy,
			"drop pitr if exists " + dbPolicy,
			"drop pitr if exists " + accountPolicy,
			"drop database if exists recovery_window_34635",
		}
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			for _, statement := range cleanup {
				_, err := db.ExecContext(cleanupCtx, statement)
				assert.NoError(t, err, statement)
			}
		}()
		for _, statement := range cleanup {
			exec(statement)
		}
		exec("set time_zone = '+00:00'")
		exec("create database recovery_window_34635")
		exec("create table recovery_window_34635.t (id int primary key)")
		exec("create pitr " + tablePolicy + " for table recovery_window_34635 t range 1 'h'")
		exec("create pitr " + dbPolicy + " for database recovery_window_34635 range 1 'h'")
		exec("create pitr " + accountPolicy + " for account range 1 'h'")
		exec("insert into recovery_window_34635.t values (11)")
		beforeRename := point()
		exec("rename table recovery_window_34635.t to recovery_window_34635.u")
		exec("insert into recovery_window_34635.u values (12)")
		renamed := point()

		checkRenamed := func() {
			for _, query := range recoveryWindowQueries("u") {
				policies := readRecoveryWindowPolicies(t, ctx, db, query, "sys", "u")
				assert.NotContains(t, policies, tablePolicy, query)
				for _, policy := range []string{dbPolicy, accountPolicy} {
					if windows := policies[policy]; assert.Len(t, windows, 1, query) {
						assert.True(t, windows[0].covers(renamed) && windows[0].start.After(beforeRename), query)
					}
				}
			}
		}
		checkRenamed()

		exec("create table recovery_window_34635.t (id int primary key)")
		recreated := point()
		for _, query := range recoveryWindowQueries("t") {
			windows := readRecoveryWindowPolicies(t, ctx, db, query, "sys", "t")[tablePolicy]
			if assert.Len(t, windows, 1, query) {
				assert.True(t, windows[0].covers(beforeRename) && windows[0].end.Before(renamed), query)
				assert.False(t, windows[0].covers(recreated), "%s: replacement borrowed %v", query, windows)
			}
		}

		// Exercise physical-identity replacement on a separate bound name.
		exec("create table recovery_window_34635.truncate_target (id int primary key)")
		exec("insert into recovery_window_34635.truncate_target values (21)")
		exec("create pitr " + truncatePolicy + " for table recovery_window_34635 truncate_target range 1 'h'")
		originalWindows := readRecoveryWindowPolicies(t, ctx, db, recoveryWindowQueries("truncate_target")[2], "sys", "truncate_target")[truncatePolicy]
		require.Len(t, originalWindows, 1)
		// RESTORE takes microseconds. Round into the original policy window.
		beforeTruncate := originalWindows[0].start.Add(time.Microsecond - 1).Truncate(time.Microsecond)
		require.True(t, originalWindows[0].covers(beforeTruncate), "%v outside %v", beforeTruncate, originalWindows)
		exec("truncate table recovery_window_34635.truncate_target")
		exec("insert into recovery_window_34635.truncate_target values (22)")
		truncated := point()
		for _, query := range recoveryWindowQueries("truncate_target") {
			policies := readRecoveryWindowPolicies(t, ctx, db, query, "sys", "truncate_target")
			windows := policies[truncatePolicy]
			if assert.Len(t, windows, 1, query) {
				assert.True(t, windows[0].covers(beforeTruncate), "%s: %v outside %v", query, beforeTruncate, windows)
				assert.False(t, windows[0].covers(truncated), "%s: truncated object borrowed %v", query, windows)
			}
			for _, policy := range []string{dbPolicy, accountPolicy} {
				assert.True(t, slices.ContainsFunc(policies[policy], func(w observedRecoveryWindow) bool { return w.covers(truncated) }), "%s: %s does not cover the truncated table", query, policy)
			}
		}
		require.NoError(t, restore("truncate_target", truncatePolicy, beforeTruncate))
		var truncateID int
		require.NoError(t, db.QueryRowContext(ctx, "select id from recovery_window_34635.truncate_target").Scan(&truncateID))
		require.Equal(t, 21, truncateID)
		checkRenamed()
		require.ErrorContains(t, restore("u", tablePolicy, renamed), "is not allowed to restore table recovery_window_34635.u")
		require.NoError(t, restore("u", dbPolicy, renamed))
		var ids string
		require.NoError(t, db.QueryRowContext(ctx, "select group_concat(id order by id) from recovery_window_34635.u").Scan(&ids))
		require.Equal(t, "11,12", ids)
		require.NoError(t, restore("t", tablePolicy, beforeRename))
		require.NoError(t, db.QueryRowContext(ctx, "select group_concat(id order by id) from recovery_window_34635.t").Scan(&ids))
		require.Equal(t, "11", ids)
	})
}

func openRecoveryWindowDB(t *testing.T, port int64, user string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, port))
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func recoveryWindowQueries(table string) []string {
	return []string{
		"show recovery_window for account sys",
		"show recovery_window for database recovery_window_34635",
		"show recovery_window for table recovery_window_34635 " + table,
	}
}

type observedRecoveryWindow struct {
	start, end time.Time
}

func (w observedRecoveryWindow) covers(at time.Time) bool {
	return !at.Before(w.start) && !at.After(w.end)
}

func readPitrWindows(t *testing.T, ctx context.Context, db *sql.DB,
	query, wantAccount, wantTable, wantPolicy string,
) []observedRecoveryWindow {
	t.Helper()
	policies := readRecoveryWindowPolicies(t, ctx, db, query, wantAccount, wantTable)
	assert.Len(t, policies, 1, query)
	assert.Contains(t, policies, wantPolicy, query)
	return policies[wantPolicy]
}

func readRecoveryWindowPolicies(t *testing.T, ctx context.Context, db *sql.DB,
	query, wantAccount, wantTable string,
) map[string][]observedRecoveryWindow {
	t.Helper()
	rows, err := db.QueryContext(ctx, query)
	require.NoError(t, err, query)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"RecoveryWindowLevel", "AccountName", "DatabaseName", "TableName", "RecoveryWindows"}, columns)
	policies := make(map[string][]observedRecoveryWindow)
	var matches int
	for rows.Next() {
		var level, account, database, table, encoded string
		require.NoError(t, rows.Scan(&level, &account, &database, &table, &encoded))
		if database != "recovery_window_34635" || table != wantTable {
			continue
		}
		matches++
		assert.Equal(t, strings.Fields(query)[3], level, query)
		assert.Equal(t, wantAccount, account, query)
		var values []struct {
			Source string `json:"source"`
			Name   string `json:"source_name"`
			Start  string `json:"start_time"`
			End    string `json:"end_time"`
		}
		// The wire field currently uses single quotes around these tokens.
		require.NoError(t, json.Unmarshal([]byte(strings.ReplaceAll(encoded, "'", "\"")), &values), query)
		for _, value := range values {
			assert.Equal(t, "pitr", value.Source, query)
			start, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", value.Start, time.Local)
			require.NoError(t, err)
			end, err := time.ParseInLocation("2006-01-02 15:04:05.999999999", value.End, time.Local)
			require.NoError(t, err)
			assert.False(t, end.Before(start), query)
			policies[value.Name] = append(policies[value.Name], observedRecoveryWindow{start, end})
		}
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, 1, matches, query)
	return policies
}
