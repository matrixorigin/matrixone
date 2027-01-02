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

package cdc

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The DSN must select a disposable MySQL database with TRIGGER privileges.
func TestCDCMySQLPauseCommitTrigger(t *testing.T) {
	dsn := os.Getenv("MO_CDC_PAUSE_TEST_DSN")
	if dsn == "" {
		t.Skip("set MO_CDC_PAUSE_TEST_DSN to exercise a real MySQL trigger")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db, err := sql.Open("mysql-mo", dsn)
	require.NoError(t, err)
	defer db.Close()
	exec := func(stmt string) {
		_, err := db.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	// Each drop gets its own bounded context, independent of the setup
	// deadline, and reports failure without stopping the remaining cleanup.
	drop := func(table string) {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := db.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS "+table)
		assert.NoError(t, err, "drop %s", table)
	}
	exec("CREATE TABLE cdc_pause_ev (id INT PRIMARY KEY, rev INT) ENGINE=InnoDB")
	defer drop("cdc_pause_ev")
	exec("CREATE TABLE cdc_pause_ledger (id INT, rev INT) ENGINE=InnoDB")
	defer drop("cdc_pause_ledger")
	exec("CREATE TRIGGER cdc_pause_watch AFTER UPDATE ON cdc_pause_ev FOR EACH ROW INSERT INTO cdc_pause_ledger VALUES (NEW.id, NEW.rev)")
	exec("INSERT INTO cdc_pause_ev VALUES (6,0),(7,0),(8,0),(9,0),(10,0),(11,0),(12,0)")

	updater := NewCDCWatermarkUpdater(t.Name(), &retryableMockExecutor{}, WithCronJobInterval(time.Hour))
	require.NoError(t, updater.Start(ctx))
	defer updater.Stop()
	sinkDB, err := sql.Open("mysql-mo", dsn)
	require.NoError(t, err)
	ar := NewCdcActiveRoutine()
	target := &Executor{conn: sinkDB}
	sink := NewMysqlSinker2(target, 1, "pause", &DbTableInfo{SinkTblName: "cdc_pause_ev"}, updater, nil, ar)
	go sink.Run(ctx, ar)
	defer sink.Close()
	tm := NewTransactionManager(sink, updater, 1, "pause", "src", "ev")
	from, to := types.BuildTS(100, 0), types.BuildTS(200, 0)
	require.NoError(t, updater.UpdateWatermarkOnly(ctx, tm.watermarkKey, &from))
	require.NoError(t, updater.ForceFlush(ctx))

	apply := func(pause bool) {
		require.NoError(t, tm.BeginTransaction(ctx, from, to))
		// The BEGIN barrier gives the reader ownership of a live target
		// transaction. Model the pause racing its COMMIT deterministically.
		_, err := target.tx.ExecContext(ctx, "UPDATE cdc_pause_ev SET rev=1")
		require.NoError(t, err)
		if pause {
			updater.MarkTaskPaused("pause")
		}
		require.NoError(t, tm.CommitTransaction(ctx))
	}
	apply(true)
	require.NoError(t, updater.ForceFlush(ctx))
	updater.UnmarkTaskPaused("pause")
	resume, err := updater.GetFromCache(ctx, tm.watermarkKey)
	require.NoError(t, err)
	if resume.LT(&to) {
		apply(false)
	}
	var finalRows, events, keys int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_pause_ev WHERE rev=1").Scan(&finalRows))
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*),COUNT(DISTINCT id) FROM cdc_pause_ledger WHERE rev=1").Scan(&events, &keys))
	require.Equal(t, 7, finalRows)
	require.Equal(t, 7, keys)
	require.Equal(t, 7, events)
}
