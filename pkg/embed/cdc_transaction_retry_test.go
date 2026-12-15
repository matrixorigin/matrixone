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
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	sqlmysql "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mysql "github.com/matrixorigin/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Keep the production connector and target session; inject only a real server
// rollback followed by the typed SQL failure. No product-side test hook is needed.
type cdcAbortConnector struct {
	driver.Connector
	fault func(context.Context, driver.Conn, string) error
}

func (c cdcAbortConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &cdcAbortConn{Conn: conn, fault: c.fault}, nil
}

type cdcAbortConn struct {
	driver.Conn
	fault func(context.Context, driver.Conn, string) error
}

func (c *cdcAbortConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}
func (c *cdcAbortConn) Ping(ctx context.Context) error { return c.Conn.(driver.Pinger).Ping(ctx) }
func (c *cdcAbortConn) CheckNamedValue(v *driver.NamedValue) error {
	return c.Conn.(driver.NamedValueChecker).CheckNamedValue(v)
}
func (c *cdcAbortConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	actual := q
	for _, arg := range args {
		if arg.Name == mysql.ReuseQueryBuf {
			actual = string(arg.Value.([]byte)[5:])
		}
	}
	if err := c.fault(ctx, c.Conn, actual); err != nil {
		return nil, err
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
}

func TestCDCTransactionAbortReplaysAllRowsOnMO(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_, err = db.ExecContext(ctx, "CREATE DATABASE cdc_transaction_retry")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cleanupCancel()
			_, cleanupErr := db.ExecContext(cleanupCtx, "DROP DATABASE cdc_transaction_retry")
			require.NoError(t, cleanupErr)
		}()
		_, err = db.ExecContext(ctx, "CREATE TABLE cdc_transaction_retry.t (id INT PRIMARY KEY, v INT)")
		require.NoError(t, err)
		original := cdc.OpenDbConn
		defer func() { cdc.OpenDbConn = original }()
		for _, code := range []uint16{20701, 1213} {
			t.Run(strconv.Itoa(int(code)), func(t *testing.T) {
				_, err := db.ExecContext(ctx, "TRUNCATE TABLE cdc_transaction_retry.t")
				require.NoError(t, err)
				failed, attempts := false, 0
				cause := &mysql.MySQLError{Number: code, Message: "controlled transaction abort"}
				cdc.OpenDbConn = func(_ context.Context, user, password, ip string, port int, timeout string) (*sql.DB, error) {
					cfg := mysql.NewConfig()
					cfg.User, cfg.Passwd, cfg.Net = user, password, "tcp"
					cfg.Addr = net.JoinHostPort(ip, strconv.Itoa(port))
					cfg.MaxAllowedPacket = 64 << 20
					cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 10*time.Second, 10*time.Second, 10*time.Second
					connector, err := mysql.NewConnector(cfg)
					if err != nil {
						return nil, err
					}
					return sql.OpenDB(cdcAbortConnector{Connector: connector, fault: func(callCtx context.Context, conn driver.Conn, q string) error {
						if strings.Contains(q, "VALUES (2,20)") {
							attempts++
							if !failed {
								failed = true
								if _, err := conn.(driver.ExecerContext).ExecContext(callCtx, "ROLLBACK", nil); err != nil {
									return err
								}
								return cause
							}
						}
						return nil
					}}), nil
				}
				exec, err := cdc.NewExecutor(ctx, "dump", "111", "127.0.0.1", port, 2, time.Minute, "10s", false)
				require.NoError(t, err)
				defer func() { require.NoError(t, exec.Close()) }()
				a := []byte("     INSERT INTO cdc_transaction_retry.t VALUES (1,10)")
				b := []byte("     INSERT INTO cdc_transaction_retry.t VALUES (2,20)")
				require.NoError(t, exec.BeginTx(ctx))
				require.NoError(t, exec.ExecSQL(ctx, nil, a, true))
				err = exec.ExecSQL(ctx, nil, b, true)
				require.ErrorIs(t, err, cause)
				require.Equal(t, 1, attempts)
				retryable, classified := cdc.ClassifyRetryableError(err)
				require.True(t, classified && retryable)
				require.NoError(t, exec.RollbackTx(ctx))
				var count int
				require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc_transaction_retry.t").Scan(&count))
				require.Zero(t, count, "the server rolled back A; no B-only autocommit is allowed")
				require.NoError(t, exec.BeginTx(ctx))
				require.NoError(t, exec.ExecSQL(ctx, nil, a, true))
				require.NoError(t, exec.ExecSQL(ctx, nil, b, true))
				require.NoError(t, exec.CommitTx(ctx))
				rows, err := db.QueryContext(ctx, "SELECT id,v FROM cdc_transaction_retry.t ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				var got [][2]int
				for rows.Next() {
					var row [2]int
					require.NoError(t, rows.Scan(&row[0], &row[1]))
					got = append(got, row)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, [][2]int{{1, 10}, {2, 20}}, got)
			})
		}
	})
}

const (
	dropCDC   = "DROP CDC IF EXISTS"
	pauseCDC  = "PAUSE CDC TASK"
	resumeCDC = "RESUME CDC TASK"
)

func cdcTestWriteConflict(err error) bool {
	e, ok := err.(*sqlmysql.MySQLError)
	if !ok {
		return false
	}
	// UpdateCDCTask joins commit errors. Accept only the exact wire error,
	// never an arbitrary 1105 or a conflict joined with a rollback failure.
	return e.Number == moerr.ErrTxnWWConflict ||
		(e.Number == moerr.ER_UNKNOWN_ERROR && string(e.SQLState[:]) == moerr.MySQLDefaultSqlState &&
			e.Message == "Error 20619 (HY000): w-w conflict")
}

// The fixtures own their task names exclusively. PAUSE and RESUME already
// know the task ID and verify the resulting state and watermark separately.
func controlCDCTestTask(t *testing.T, ctx context.Context, db *sql.DB, command, name, id string) error {
	t.Helper()
	lookup := func(ctx context.Context) (id, state string, err error) {
		err = db.QueryRowContext(ctx,
			"SELECT task_id, state FROM mo_catalog.mo_cdc_task WHERE account_id=0 AND task_name=?", name,
		).Scan(&id, &state)
		return
	}
	var from string
	switch command {
	case dropCDC:
		// Cleanup can run before CREATE or after an interrupted test.
		currentID, state, err := lookup(ctx)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		id, from = currentID, state
	case resumeCDC:
		from = cdc.CDCState_Paused
	case pauseCDC:
		from = cdc.CDCState_Running
	default:
		return fmt.Errorf("unsupported CDC command %q", command)
	}

	const maxAttempts = 3
	stmt := command + " " + name
	for attempt := 1; ; attempt++ {
		_, err := db.ExecContext(ctx, stmt)
		if err == nil {
			if command != dropCDC {
				return nil
			}
			break
		}
		if !cdcTestWriteConflict(err) {
			return err
		}
		t.Logf("%s (id=%s state=%s attempt=%d): %v", stmt, id, from, attempt, err)
		currentID, state, lookupErr := lookup(ctx)
		if lookupErr == sql.ErrNoRows && command == dropCDC {
			return nil
		}
		if lookupErr != nil {
			return fmt.Errorf("checking %s after %v: %w", stmt, err, lookupErr)
		}
		if currentID != id || state != from || (command == dropCDC && from != cdc.CDCState_Running) || attempt == maxAttempts {
			return fmt.Errorf("cannot retry %s (id=%s state=%s): %w", stmt, currentID, state, err)
		}
	}

	// The initial read keeps the caller's deadline. Only a visible row
	// warrants a bounded wait for the querying CN to observe the deletion.
	currentID, state, err := lookup(ctx)
	if err == nil {
		verifyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		for err == nil {
			if currentID != id || state != from {
				return fmt.Errorf("CDC task %s changed after DROP (id=%s state=%s, now id=%s state=%s)", name, id, from, currentID, state)
			}
			select {
			case <-verifyCtx.Done():
				return fmt.Errorf("CDC task %s still present after DROP (id=%s state=%s): %w", name, currentID, state, verifyCtx.Err())
			case <-time.After(100 * time.Millisecond):
				currentID, state, err = lookup(verifyCtx)
			}
		}
	}
	if err == sql.ErrNoRows {
		return nil
	}
	return err
}

func TestDropCDCTestTaskVisibility(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		lookup := func() *sqlmock.ExpectedQuery {
			return mock.ExpectQuery("SELECT task_id, state").WithArgs("fixture")
		}
		rows := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"task_id", "state"}) }
		lookup().WillReturnRows(rows().AddRow("original", "running"))
		mock.ExpectExec("DROP CDC IF EXISTS fixture").WillReturnResult(sqlmock.NewResult(0, 1))
		// A slow first read must not consume the visibility retry budget.
		lookup().WillDelayFor(3 * time.Second).WillReturnRows(rows().AddRow("original", "running"))
		lookup().WillReturnRows(rows())
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		require.NoError(t, controlCDCTestTask(t, ctx, db, dropCDC, "fixture", ""))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestControlCDCTestTask(t *testing.T) {
	state := [5]byte{'H', 'Y', '0', '0', '0'}
	conflict := &sqlmysql.MySQLError{Number: moerr.ErrTxnWWConflict, SQLState: state, Message: "w-w conflict"}
	commit := &sqlmysql.MySQLError{Number: moerr.ER_UNKNOWN_ERROR, SQLState: state, Message: conflict.Error()}
	joined := *commit
	joined.Message += "\nrollback failed"
	other := &sqlmysql.MySQLError{Number: moerr.ER_UNKNOWN_ERROR, SQLState: state, Message: "commit failed"}
	wrapped := fmt.Errorf("commit: %w", conflict)
	type row struct{ id, state string }
	running, paused := row{"original", "running"}, row{"original", "paused"}
	gone := row{}
	for _, tc := range []struct {
		name, command string
		calls         []error
		reads         []row
		wantErr       error
	}{
		{"drop recovered", dropCDC, []error{conflict, nil}, []row{running, gone}, nil},
		{"drop commit conflict", dropCDC, []error{commit, nil}, []row{running, gone}, nil},
		{"already gone", dropCDC, []error{conflict}, []row{gone}, nil},
		{"replaced", dropCDC, []error{conflict}, []row{{"replacement", "running"}}, conflict},
		{"paused", dropCDC, []error{conflict}, []row{paused}, conflict},
		{"exhausted", dropCDC, []error{conflict, conflict, conflict}, []row{running, running, running}, conflict},
		{"pause recovered", pauseCDC, []error{conflict, nil}, []row{running}, nil},
		{"resume recovered", resumeCDC, []error{commit, nil}, []row{paused}, nil},
		{"resume replaced", resumeCDC, []error{commit}, []row{{"replacement", "paused"}}, commit},
		{"resume changed state", resumeCDC, []error{commit}, []row{running}, commit},
		{"resume missing", resumeCDC, []error{commit}, []row{gone}, sql.ErrNoRows},
		{"unrelated 1105", resumeCDC, []error{other}, nil, other},
		{"rollback failed", dropCDC, []error{&joined}, nil, &joined},
		{"unknown outcome", dropCDC, []error{wrapped}, nil, wrapped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			expectTask := func(r row) {
				rows := sqlmock.NewRows([]string{"task_id", "state"})
				if r != gone {
					rows.AddRow(r.id, r.state)
				}
				mock.ExpectQuery("SELECT task_id, state").WithArgs("fixture").WillReturnRows(rows)
			}
			if tc.command == dropCDC {
				expectTask(running)
			}
			for i, callErr := range tc.calls {
				call := mock.ExpectExec(tc.command + " fixture")
				if callErr != nil {
					call.WillReturnError(callErr)
				} else {
					call.WillReturnResult(sqlmock.NewResult(0, 1))
				}
				if i < len(tc.reads) {
					expectTask(tc.reads[i])
				}
			}
			err = controlCDCTestTask(t, t.Context(), db, tc.command, "fixture", "original")
			require.ErrorIs(t, err, tc.wantErr)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCDCBeginBusyRetriesOnMO(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()

		cleanup := func(ctx context.Context) {
			t.Helper()
			require.NoError(t, controlCDCTestTask(t, ctx, db, dropCDC, "cdc_begin_busy", ""))
			for _, stmt := range []string{
				"DROP PITR IF EXISTS cdc_busy_pitr",
				"DROP DATABASE IF EXISTS cdc_busy_src", "DROP DATABASE IF EXISTS cdc_busy_dst",
			} {
				_, err := db.ExecContext(ctx, stmt)
				require.NoError(t, err)
			}
		}
		cleanup(ctx)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			cleanup(cleanupCtx)
		}()
		exec := func(stmt string) {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err)
		}
		exec("CREATE DATABASE cdc_busy_src")
		exec("CREATE TABLE cdc_busy_src.t (id INT PRIMARY KEY, v INT)")
		exec("INSERT INTO cdc_busy_src.t VALUES (1,10),(2,20)")
		exec("CREATE PITR cdc_busy_pitr FOR DATABASE cdc_busy_src RANGE 2 'h'")

		var armed atomic.Bool
		var attempts atomic.Int32
		beforeFailure, beforeRetry := make(chan struct{}), make(chan struct{})
		fail, recoverTarget := make(chan struct{}), make(chan struct{})
		proxyPort := startCDCBeginFaultProxy(t, ctx, port, func(ctx context.Context) bool {
			if armed.Load() {
				switch attempts.Add(1) {
				case 1:
					close(beforeFailure)
					select {
					case <-fail:
						return true
					case <-ctx.Done():
					}
				case 2:
					close(beforeRetry)
					select {
					case <-recoverTarget:
					case <-ctx.Done():
					}
				}
			}
			return false
		})
		defer cancel() // Release either protocol barrier before dropping the task.
		exec(fmt.Sprintf("CREATE CDC cdc_begin_busy 'mysql://sys#dump:111@127.0.0.1:%d' 'matrixone' 'mysql://sys#dump:111@127.0.0.1:%d' 'cdc_busy_src.t:cdc_busy_dst.t' {'Level'='table'}", port, proxyPort))

		rows := func(table string) ([][2]int, error) {
			result, err := db.QueryContext(ctx, "SELECT id,v FROM "+table+" ORDER BY id")
			if err != nil {
				return nil, err
			}
			defer result.Close()
			var got [][2]int
			for result.Next() {
				var row [2]int
				if err := result.Scan(&row[0], &row[1]); err != nil {
					return nil, err
				}
				got = append(got, row)
			}
			return got, result.Err()
		}
		status := func() (watermark, state string, err error) {
			err = db.QueryRowContext(ctx, "SELECT w.watermark, t.state FROM mo_catalog.mo_cdc_watermark w JOIN mo_catalog.mo_cdc_task t ON w.account_id=t.account_id AND w.task_id=t.task_id WHERE t.task_name='cdc_begin_busy' AND w.db_name='cdc_busy_src' AND w.table_name='t'").Scan(&watermark, &state)
			return
		}
		initial := [][2]int{{1, 10}, {2, 20}}
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := rows("cdc_busy_dst.t")
			assert.NoError(c, err)
			assert.Equal(c, initial, got)
			watermark, state, err := status()
			assert.NoError(c, err)
			assert.NotEmpty(c, watermark)
			assert.Equal(c, "running", state)
		}, 30*time.Second, 50*time.Millisecond)

		// The running task has installed the updater. Flush already buffered
		// heartbeats at both barriers before comparing the durable checkpoint.
		updater := cdc.GetCDCWatermarkUpdater(cn.ServiceID(), nil)
		armed.Store(true)
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		for _, stmt := range []string{"UPDATE cdc_busy_src.t SET v=11 WHERE id=1", "DELETE FROM cdc_busy_src.t WHERE id=2", "INSERT INTO cdc_busy_src.t VALUES (3,30)"} {
			_, err := tx.ExecContext(ctx, stmt)
			require.NoError(t, err)
		}
		require.NoError(t, tx.Commit())
		select {
		case <-beforeFailure:
		case <-time.After(10 * time.Second):
			t.Fatal("CDC did not open the transaction for the new source rows")
		}
		require.NoError(t, updater.ForceFlush(ctx))
		oldWatermark, state, err := status()
		require.NoError(t, err)
		require.Equal(t, "running", state)
		close(fail)
		select {
		case <-beforeRetry:
		case <-time.After(10 * time.Second):
			current, state, err := status()
			t.Fatalf("CDC did not retry BEGIN after wire error 20508 (state=%s, watermark=%s, query error=%v)", state, current, err)
		}
		require.NoError(t, updater.ForceFlush(ctx))
		current, state, err := status()
		require.NoError(t, err)
		require.Equal(t, oldWatermark, current)
		require.Equal(t, "running", state)
		got, err := rows("cdc_busy_dst.t")
		require.NoError(t, err)
		require.Equal(t, initial, got)
		close(recoverTarget)

		sourceRows, err := rows("cdc_busy_src.t")
		require.NoError(t, err)
		require.Equal(t, [][2]int{{1, 11}, {3, 30}}, sourceRows)
		old := types.StringToTS(oldWatermark)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, err := rows("cdc_busy_dst.t")
			assert.NoError(c, err)
			assert.Equal(c, sourceRows, got)
			current, state, err := status()
			if assert.NoError(c, err) && assert.NotEmpty(c, current) {
				checkpoint := types.StringToTS(current)
				assert.True(c, old.LT(&checkpoint), "checkpoint must advance after commit")
			}
			assert.Equal(c, "running", state)
		}, 15*time.Second, 50*time.Millisecond)
	})
}

// Forward unmodified MySQL traffic except for the chosen START TRANSACTION.
// The error is sent before the target starts a transaction.
func startCDCBeginFaultProxy(t *testing.T, ctx context.Context, targetPort int, rejectBegin func(context.Context) bool) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var conns sync.WaitGroup
		defer conns.Wait()
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			conns.Go(func() {
				defer client.Close()
				stop := context.AfterFunc(ctx, func() { _ = client.Close() })
				defer stop()
				dialer := net.Dialer{}
				target, err := dialer.DialContext(ctx, "tcp", fmt.Sprintf("127.0.0.1:%d", targetPort))
				if err != nil {
					return
				}
				forwarded := make(chan struct{})
				go func() {
					defer close(forwarded)
					_, _ = io.Copy(client, target)
					_ = client.Close()
				}()
				defer func() {
					_ = target.Close()
					_ = client.Close()
					<-forwarded
				}()
				header := make([]byte, 4)
				for {
					if _, err := io.ReadFull(client, header); err != nil {
						return
					}
					length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
					payload := make([]byte, length)
					if _, err := io.ReadFull(client, payload); err != nil {
						return
					}
					if header[3] == 0 && string(payload) == "\x03START TRANSACTION" && rejectBegin(ctx) {
						packet := binary.LittleEndian.AppendUint16([]byte{0xff}, moerr.ErrAllCNServersBusy)
						packet = append(packet, "#HY000all CN servers are busy"...)
						if _, err := client.Write(append([]byte{byte(len(packet)), 0, 0, 1}, packet...)); err != nil {
							return
						}
						continue
					}
					if _, err := target.Write(append(header, payload...)); err != nil {
						return
					}
				}
			})
		}
	}()
	t.Cleanup(func() { cancel(); _ = listener.Close(); <-done })
	return listener.Addr().(*net.TCPAddr).Port
}

// TestCDCReplayPendingWatermark reproduces a sink commit that is visible
// when PAUSE suppresses publication of the corresponding checkpoint.
func TestCDCReplayPendingWatermark(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			assert.NoError(t, controlCDCTestTask(t, cleanup, db, dropCDC, "replay_gap", ""))
			for _, stmt := range []string{
				"DROP PITR IF EXISTS replay_gap_pitr",
				"DROP DATABASE IF EXISTS replay_src", "DROP DATABASE IF EXISTS replay_dst",
			} {
				_, err := db.ExecContext(cleanup, stmt)
				assert.NoError(t, err)
			}
		}()
		exec := func(stmt string) {
			t.Helper()
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err)
		}
		exec("CREATE DATABASE replay_src")
		exec("CREATE TABLE replay_src.t (id INT PRIMARY KEY)")
		exec("INSERT INTO replay_src.t VALUES (1),(2)")
		exec("CREATE PITR replay_gap_pitr FOR DATABASE replay_src RANGE 2 'h'")
		uri := fmt.Sprintf("mysql://sys#dump:111@127.0.0.1:%d", port)
		exec(fmt.Sprintf("CREATE CDC replay_gap '%s' 'matrixone' '%s' 'replay_src.t:replay_dst.t' {'Level'='table'}", uri, uri))

		var taskID string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT task_id FROM mo_catalog.mo_cdc_task WHERE task_name='replay_gap'").Scan(&taskID))
		status := func() (state, wm string, err error) {
			err = db.QueryRowContext(ctx, `SELECT t.state, w.watermark
				FROM mo_catalog.mo_cdc_task t JOIN mo_catalog.mo_cdc_watermark w
				ON w.account_id=t.account_id AND w.task_id=t.task_id
				WHERE t.task_id=? AND w.db_name='replay_src' AND w.table_name='t'`, taskID).Scan(&state, &wm)
			return
		}
		const sinkKeys = "SELECT group_concat(id ORDER BY id) FROM replay_dst.t"
		wait := func(state string, target types.TS) {
			t.Helper()
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				current, wm, err := status()
				if !assert.NoError(c, err) || !assert.NotEmpty(c, wm) {
					return
				}
				assert.Equal(c, state, current)
				checkpoint := types.StringToTS(wm)
				assert.False(c, checkpoint.IsEmpty())
				assert.True(c, checkpoint.GE(&target), "watermark %s behind %s", wm, target.ToString())
			}, 40*time.Second, 200*time.Millisecond)
		}
		keys := func(query string) string {
			t.Helper()
			var got string
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&got))
			return got
		}
		wait("running", types.TS{})
		require.Equal(t, "1,2", keys(sinkKeys))

		// Block only checkpoint publication, using the same gate as PAUSE.
		// The real reader and sink still commit the insert.
		updater := cdc.GetCDCWatermarkUpdater(cn.ServiceID(), nil)
		updater.MarkTaskPaused(taskID)
		defer updater.UnmarkTaskPaused(taskID)
		require.NoError(t, updater.ForceFlush(ctx))
		_, before, err := status()
		require.NoError(t, err)
		exec("INSERT INTO replay_src.t VALUES (3)")
		require.Eventually(t, func() bool {
			var got string
			return db.QueryRowContext(ctx, sinkKeys).Scan(&got) == nil && got == "1,2,3"
		}, 10*time.Second, 100*time.Millisecond)
		require.NoError(t, controlCDCTestTask(t, ctx, db, pauseCDC, "replay_gap", taskID))
		wait("paused", types.TS{})
		require.NoError(t, updater.ForceFlush(ctx))
		_, after, err := status()
		require.NoError(t, err)
		require.Equal(t, before, after, "the committed insert must still be pending at resume")
		require.Equal(t, "1,2,3", keys(sinkKeys))

		exec("DELETE FROM replay_src.t WHERE id IN (2,3)")
		exec("INSERT INTO replay_src.t VALUES (4),(5)")
		target := types.TimestampToTS(cn.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS())
		require.False(t, target.IsEmpty())
		require.NoError(t, controlCDCTestTask(t, ctx, db, resumeCDC, "replay_gap", taskID))
		wait("running", target)
		// Once progress is durable, a stale key is divergence, not lag.
		require.Equal(t, "1,4,5", keys("SELECT group_concat(id ORDER BY id) FROM replay_src.t"))
		require.Equal(t, "1,4,5", keys(sinkKeys))
	})
}
