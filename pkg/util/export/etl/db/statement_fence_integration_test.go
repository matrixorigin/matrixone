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
	"encoding/csv"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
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
	tbl := statementTestTable()
	stub := gostub.Stub(&GetOrInitDBConn, func(bool, bool) (*sql.DB, error) { return db, nil })
	defer stub.Reset()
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
		var data strings.Builder
		writer := csv.NewWriter(&data)
		require.NoError(t, writer.Write(row))
		writer.Flush()
		require.NoError(t, writer.Error())
		escaped := strings.ReplaceAll(strings.ReplaceAll(data.String(), "\\", "\\\\"), "'", "''")
		return "LOAD DATA INLINE FORMAT='csv', DATA='" + escaped + "' INTO TABLE system.statement_info FIELDS TERMINATED BY ','"
	}
	count := func(t *testing.T, row []string, want int) {
		var n int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM system.statement_info WHERE statement_id = ? AND request_at = ? AND account_id = 0", row[0], row[13]).Scan(&n))
		require.Equal(t, want, n)
	}
	merge := func(ctx context.Context, row []string, next func() ([]string, error)) error {
		records := [][]string{row}
		for {
			row, err := next()
			if err != nil {
				return err
			}
			if row == nil {
				break
			}
			records = append(records, row)
		}
		_, err := WriteRowRecordsContext(ctx, records, tbl, 10*time.Second)
		return err
	}
	eof := func() ([]string, error) { return nil, nil }
	hold := func(t *testing.T, row []string) *sql.Tx {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		key, err := statementRecordKey(row, tbl.Columns)
		require.NoError(t, err)
		require.NoError(t, lockStatementBatch(ctx, tx, key, false))
		_, err = tx.ExecContext(ctx, load(row))
		require.NoError(t, err)
		return tx
	}
	awaitBlocked := func(t *testing.T, ch <-chan error) {
		select {
		case err := <-ch:
			t.Fatalf("competing writer completed before fence release: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
	}
	t.Run("live commit then recovery", func(t *testing.T) {
		row := newRow(t, uuid.NewString())
		tx := hold(t, row)
		done := make(chan error, 1)
		go func() { done <- merge(ctx, row, eof) }()
		awaitBlocked(t, done)
		require.NoError(t, tx.Commit())
		require.NoError(t, <-done)
		count(t, row, 1)
		// Recovering again after an uncertain response must also be a no-op.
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
		require.ErrorIs(t, WriteStatementBatch(ctx, uncertain, row, tbl.Columns, load(row)), errLostCommitResponse)
		require.NoError(t, merge(ctx, row, eof))
		count(t, row, 1)
	})
	t.Run("concurrent CSV recoveries", func(t *testing.T) {
		row := newRow(t, uuid.NewString())
		reached, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- writeStatementBatch(ctx, db, row, tbl.Columns, true, func(tx *sql.Tx) error {
				close(reached)
				<-release
				return bulkInsert(ctx, tx, [][]string{row}, tbl)
			})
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
		awaitBlocked(t, live)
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
		require.NoError(t, WriteStatementBatch(writeCtx, db, second, tbl.Columns, load(second)))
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
		awaitBlocked(t, done)
		require.NoError(t, tx.Commit())
		require.NoError(t, <-done)
		count(t, first, 1)
		count(t, second, 1)
	})
	t.Run("file transaction rollback", func(t *testing.T) {
		first, second := newRow(t, uuid.NewString()), newRow(t, uuid.NewString())
		failure := errors.New("failure after LOAD")
		require.ErrorIs(t, writeStatementBatch(ctx, db, first, tbl.Columns, true, func(tx *sql.Tx) error {
			if err := bulkInsert(ctx, tx, [][]string{first, second}, tbl); err != nil {
				return err
			}
			return failure
		}), failure)
		count(t, first, 0)
		count(t, second, 0)
		_, err := WriteRowRecordsContext(ctx, [][]string{first, second}, tbl, time.Second*10)
		require.NoError(t, err)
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
		require.NoError(t, WriteStatementBatch(ctx, db, running, tbl.Columns, load(running)))
		require.NoError(t, WriteStatementBatch(ctx, db, terminal, tbl.Columns, load(terminal)))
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
