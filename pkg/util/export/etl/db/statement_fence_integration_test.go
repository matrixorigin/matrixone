// Copyright 2022 Matrix Origin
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

package db_holder

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/stretchr/testify/require"
)

// Run against a disposable MatrixOne cluster with the transaction fence protocol
// and a DSN for its internal mo_logger user.
// The test uses unique statement IDs and removes its own rows on completion.
func TestStatementFenceIntegration(t *testing.T) {
	dsn := os.Getenv("MO_STATEMENT_FENCE_TEST_DSN")
	if dsn == "" {
		t.Skip("requires a disposable MatrixOne cluster")
	}
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(4)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, db.PingContext(ctx))
	tbl := &table.Table{Database: "system", Table: "statement_info"}
	newRow := func(t *testing.T, id string) []string {
		now := time.Now().UTC().Format("2006-01-02 15:04:05.000000")
		row := []string{id, uuid.NewString(), uuid.NewString(), "sys", "0", "fence-test", "localhost", "system", "select 1", "", "", uuid.NewString(), "CN", now, now, "1", "Success", "0", "", "{}", "0", "0", "[]", "Select", "DQL", "0", "external_sql", "0", "1", "0", "0"}
		t.Cleanup(func() {
			_, err := db.Exec("delete from system.statement_info where statement_id = ? and request_at = ?", row[0], row[13])
			require.NoError(t, err)
		})
		return row
	}
	load := func(row []string) string {
		quotes := make([]bool, len(row))
		mergeRowSize(row, quotes)
		return string(appendMergeRow([]byte(mergeLoadPrefix), row, quotes)) + "' INTO TABLE system.statement_info FIELDS TERMINATED BY ','"
	}
	count := func(t *testing.T, row []string, want int) {
		var n int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM system.statement_info WHERE statement_id = ? AND request_at = ? AND account_id = 0", row[0], row[13]).Scan(&n))
		require.Equal(t, want, n)
	}
	merge := func(ctx context.Context, row []string, next func() ([]string, error)) error {
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		return writeMergeFile(ctx, conn, tbl, row, next, 4096, 400, time.Second*10)
	}
	eof := func() ([]string, error) { return nil, nil }
	hold := func(t *testing.T, row []string) *sql.Tx {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		require.NoError(t, lockStatementBatch(ctx, tx, row, false))
		_, err = tx.ExecContext(ctx, load(row))
		require.NoError(t, err)
		return tx
	}
	fenceTableID := func(row []string) string {
		return strconv.FormatUint((1<<62)+256+uint64(statementFenceShard(row[0])), 10)
	}
	awaitBlocked := func(t *testing.T, row []string, ch <-chan error) string {
		// Observe the waiter on this shard, rather than inferring it from a
		// timeout that could expire before the competing goroutine runs.
		// mo_locks() reports the holder in txn_id and the waiter in lock_wait.
		tableID := fenceTableID(row)
		waitCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case err := <-ch:
				t.Fatalf("competing writer completed before fence release: %v", err)
			default:
			}
			var waiterID string
			err := db.QueryRowContext(waitCtx,
				"SELECT COALESCE(MIN(lock_wait), '') FROM mo_locks() l WHERE table_id = ? AND lock_wait <> ''", tableID).Scan(&waiterID)
			require.NoError(t, err)
			if waiterID != "" {
				return waiterID
			}
			select {
			case err := <-ch:
				t.Fatalf("competing writer completed before fence release: %v", err)
			case <-waitCtx.Done():
				t.Fatalf("competing writer did not wait on statement fence shard %s: %v", tableID, waitCtx.Err())
			case <-ticker.C:
			}
		}
	}
	t.Run("live commit then recovery", func(t *testing.T) {
		row := newRow(t, uuid.NewString())
		tx := hold(t, row)
		done := make(chan error, 1)
		go func() { done <- merge(ctx, row, eof) }()
		awaitBlocked(t, row, done)
		require.NoError(t, tx.Commit())
		require.NoError(t, <-done)
		count(t, row, 1)
		// Recovering again after an uncertain response must also be a no-op.
		require.NoError(t, merge(ctx, row, eof))
		count(t, row, 1)
	})
	t.Run("canceled first waiter then retry", func(t *testing.T) {
		row := newRow(t, uuid.NewString())
		tx := hold(t, row)
		waitCtx, cancelWait := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- merge(waitCtx, row, eof) }()
		waiterID := awaitBlocked(t, row, done)
		cancelWait()
		require.Error(t, <-done)

		// The failed first acquisition had no successful lock-table binding.
		// Client cancellation may return before the server removes its waiter,
		// so poll until the observed waiter leaves this shard while the holder
		// still owns the fence.
		tableID := fenceTableID(row)
		require.Eventually(t, func() bool {
			var waiters int
			err := db.QueryRowContext(ctx,
				"SELECT count(*) FROM mo_locks() l WHERE table_id = ? AND lock_wait = ?", tableID, waiterID).Scan(&waiters)
			return err == nil && waiters == 0
		}, 5*time.Second, 20*time.Millisecond)
		var holders int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT count(*) FROM mo_locks() l WHERE table_id = ? AND txn_id <> ''", tableID).Scan(&holders))
		require.NotZero(t, holders, "holder must still own the fence after the waiter is removed")

		require.NoError(t, tx.Commit())
		require.NoError(t, merge(ctx, row, eof))
		count(t, row, 1)
	})
	t.Run("lost commit response", func(t *testing.T) {
		row := newRow(t, uuid.NewString())
		cfg, err := mysql.ParseDSN(dsn)
		require.NoError(t, err)
		connector, err := mysql.NewConnector(cfg)
		require.NoError(t, err)
		// Commit the real transaction, but return a connection error to the
		// writer, as happens when the commit response is lost.
		uncertain := sql.OpenDB(lostCommitConnector{Connector: connector})
		defer uncertain.Close()
		require.ErrorIs(t, WriteStatementBatch(ctx, uncertain, row, load(row)), errLostCommitResponse)
		require.NoError(t, merge(ctx, row, eof))
		count(t, row, 1)
	})
	t.Run("concurrent CSV recoveries", func(t *testing.T) {
		row := newRow(t, uuid.NewString())
		reached, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- merge(ctx, row, func() ([]string, error) { close(reached); <-release; return nil, nil })
		}()
		defer func() {
			select {
			case <-release:
			default:
				close(release)
			}
		}()
		select {
		case <-reached:
		case err := <-done:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		live := make(chan error, 1)
		go func() { live <- merge(ctx, row, eof) }()
		awaitBlocked(t, row, live)
		close(release)
		require.NoError(t, <-done)
		require.NoError(t, <-live)
		count(t, row, 1)
	})
	t.Run("different shards proceed independently", func(t *testing.T) {
		first := newRow(t, uuid.NewString())
		id := uuid.NewString()
		for statementFenceShard(id) == statementFenceShard(first[0]) {
			id = uuid.NewString()
		}
		second := newRow(t, id)
		tx := hold(t, first)
		writeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		require.NoError(t, WriteStatementBatch(writeCtx, db, second, load(second)))
		count(t, second, 1)
		require.NoError(t, tx.Commit())
		count(t, first, 1)
	})
	t.Run("different batches sharing a shard", func(t *testing.T) {
		first := newRow(t, uuid.NewString())
		id := uuid.NewString()
		for statementFenceShard(id) != statementFenceShard(first[0]) {
			id = uuid.NewString()
		}
		second := newRow(t, id)
		tx := hold(t, first)
		done := make(chan error, 1)
		go func() { done <- merge(ctx, second, eof) }()
		awaitBlocked(t, second, done)
		require.NoError(t, tx.Commit())
		require.NoError(t, <-done)
		count(t, first, 1)
		count(t, second, 1)
	})
	t.Run("partial import rollback", func(t *testing.T) {
		first, second := newRow(t, uuid.NewString()), newRow(t, uuid.NewString())
		failure := errors.New("source failed after first chunk")
		i := 0
		require.ErrorIs(t, merge(ctx, first, func() ([]string, error) {
			i++
			if i == 1 {
				return second, nil
			}
			return nil, failure
		}), failure)
		count(t, first, 0)
		count(t, second, 0)
		i = 0
		require.NoError(t, merge(ctx, first, func() ([]string, error) {
			i++
			if i == 1 {
				return second, nil
			}
			return nil, nil
		}))
		count(t, first, 1)
		count(t, second, 1)
	})
	t.Run("cancel while waiting then retry", func(t *testing.T) {
		row := newRow(t, uuid.NewString())
		tx := hold(t, row)
		wait, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		defer stop()
		require.Error(t, merge(wait, row, eof))
		require.NoError(t, tx.Commit())
		require.NoError(t, merge(ctx, row, eof))
		count(t, row, 1)
	})
	t.Run("legacy file after old writer drained", func(t *testing.T) {
		committed, aborted := newRow(t, uuid.NewString()), newRow(t, uuid.NewString())
		// Older exporters wrote without the fence. Once all old transactions
		// are resolved, the new importer can safely recover their CSV files.
		_, err := db.ExecContext(ctx, load(committed))
		require.NoError(t, err)
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, load(aborted))
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		require.NoError(t, merge(ctx, committed, eof))
		require.NoError(t, merge(ctx, aborted, eof))
		count(t, committed, 1)
		count(t, aborted, 1)
	})
	t.Run("running and terminal rows", func(t *testing.T) {
		terminal := newRow(t, uuid.NewString())
		running := append([]string(nil), terminal...)
		running[16] = "Running"
		require.NoError(t, WriteStatementBatch(ctx, db, running, load(running)))
		require.NoError(t, WriteStatementBatch(ctx, db, terminal, load(terminal)))
		require.NoError(t, merge(ctx, terminal, eof))
		count(t, terminal, 2)
	})
}

var errLostCommitResponse = errors.New("lost commit response")

type lostCommitConnector struct{ driver.Connector }

func (c lostCommitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return lostCommitConn{Conn: conn}, nil
}

type lostCommitConn struct{ driver.Conn }

func (c lostCommitConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return lostCommitTx{Tx: tx}, nil
}

func (c lostCommitConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c lostCommitConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

type lostCommitTx struct{ driver.Tx }

func (tx lostCommitTx) Commit() error {
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	return errLostCommitResponse
}
