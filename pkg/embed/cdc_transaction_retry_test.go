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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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

func dropCDCTestTask(ctx context.Context, db *sql.DB, name string) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, "DROP CDC IF EXISTS "+name); err != nil {
		return err
	}
	var count int
	if err = conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM mo_catalog.mo_cdc_task WHERE account_id=0 AND task_name=?", name).Scan(&count); err != nil {
		return err
	}
	if count != 0 {
		return fmt.Errorf("CDC task %s still visible immediately after DROP", name)
	}
	return nil
}

func flushCDCWatermarkForRead(t *testing.T, ctx context.Context, cn ServiceOperator, updater *cdc.CDCWatermarkUpdater) {
	t.Helper()
	// The updater can commit on a different CN. Wait for the query CN to
	// apply that commit before comparing checkpoints on either side of a retry.
	require.NoError(t, updater.ForceFlush(ctx))
	barrier, ok := cn.RawService().(cnservice.Service).GetEngine().(engine.LogtailReadBarrier)
	require.True(t, ok, "query CN must support a logtail read barrier")
	_, err := barrier.AcquireLogtailReadBarrier(ctx)
	require.NoError(t, err)
}

func waitForCDCReaderExit(ctx context.Context, monitor *cdc.ProgressMonitor, taskID string) error {
	for monitor.HasTaskStream(0, taskID) {
		select {
		case <-ctx.Done():
			return fmt.Errorf("CDC reader for %s still registered: %w", taskID, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

func TestCDCReaderExitAfterPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		monitor := cdc.NewProgressMonitor(time.Minute, time.Minute, time.Minute)
		reader := cdc.NewProgressTracker(0, "target", "src", "t")
		monitor.Register(reader)
		monitor.Register(cdc.NewProgressTracker(0, "other", "src", "t"))
		monitor.Register(cdc.NewProgressTracker(1, "target", "src", "t"))
		// PAUSE may already have reported success after its internal wait timed out.
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.ErrorIs(t, waitForCDCReaderExit(ctx, monitor, "target"), context.DeadlineExceeded)
		retry, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		time.AfterFunc(300*time.Millisecond, func() { monitor.Unregister(reader) })
		require.NoError(t, waitForCDCReaderExit(retry, monitor, "target"))
		require.False(t, monitor.HasTaskStream(0, "target"))
	})
}

func TestCDCBeginBusyRetriesOnMO(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := int(cn.GetServiceConfig().CN.Frontend.Port)
		// Leave room for setup, both protocol barriers and catch-up in
		// addition to independently bounded dispatch and initial snapshot.
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer func() { assert.NoError(t, db.Close()) }()

		// Fresh names avoid a second teardown on entry to the shared cluster.
		suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
		task := "cdc_begin_busy_" + suffix
		pitr := "cdc_busy_pitr_" + suffix
		src, dst := "cdc_busy_src_"+suffix, "cdc_busy_dst_"+suffix
		defer func() {
			start := time.Now()
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			err := dropCDCTestTask(cleanup, db, task)
			stop()
			assert.NoError(t, err, "drop CDC %s", task)
			for _, stmt := range []string{
				"DROP PITR IF EXISTS " + pitr,
				"DROP DATABASE IF EXISTS " + src,
				"DROP DATABASE IF EXISTS " + dst,
			} {
				cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
				_, err := db.ExecContext(cleanup, stmt)
				stop()
				assert.NoError(t, err, stmt)
			}
			// This source database belongs to this run only, even after the
			// task row is gone and can no longer be joined by name.
			verify, cancelVerify := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancelVerify()
			var remaining int
			err = db.QueryRowContext(verify, "SELECT COUNT(*) FROM mo_catalog.mo_cdc_watermark WHERE account_id=0 AND db_name=?", src).Scan(&remaining)
			if assert.NoError(t, err) {
				assert.Zero(t, remaining, "CDC watermarks left for %s", src)
			}
			t.Logf("CDC drops and verification took %s", time.Since(start))
		}()
		exec := func(stmt string) {
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err)
		}
		exec("CREATE DATABASE " + src)
		exec("CREATE TABLE " + src + ".t (id INT PRIMARY KEY, v INT)")
		exec("INSERT INTO " + src + ".t VALUES (1,10),(2,20)")
		exec("CREATE PITR " + pitr + " FOR DATABASE " + src + " RANGE 2 'h'")

		var armed atomic.Bool
		var attempts atomic.Int32
		beforeFailure, beforeRetry := make(chan struct{}), make(chan struct{})
		fail, recoverTarget := make(chan struct{}), make(chan struct{})
		release := make(chan struct{})
		proxyPort := startCDCBeginFaultProxy(t, ctx, port, func(ctx context.Context) bool {
			if armed.Load() {
				switch attempts.Add(1) {
				case 1:
					close(beforeFailure)
					select {
					case <-fail:
						return true
					case <-release:
					case <-ctx.Done():
					}
				case 2:
					close(beforeRetry)
					select {
					case <-recoverTarget:
					case <-release:
					case <-ctx.Done():
					}
				}
			}
			return false
		})
		exec(fmt.Sprintf("CREATE CDC %s 'mysql://sys#dump:111@127.0.0.1:%d' 'matrixone' 'mysql://sys#dump:111@127.0.0.1:%d' '%s.t:%s.t' {'Level'='table'}", task, port, proxyPort, src, dst))

		rows := func(ctx context.Context, database string) ([][2]int, error) {
			result, err := db.QueryContext(ctx, "SELECT id,v FROM "+database+".t ORDER BY id")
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
		monitor := cdc.GetObservabilityManager().GetProgressMonitor()
		var taskID string
		status := func(ctx context.Context) (watermark, state string, err error) {
			// A failed task may never publish its first watermark.
			err = db.QueryRowContext(ctx, "SELECT coalesce(w.watermark, ''), t.state, t.task_id "+
				"FROM mo_catalog.mo_cdc_task t LEFT JOIN mo_catalog.mo_cdc_watermark w "+
				"ON w.account_id=t.account_id AND w.task_id=t.task_id AND w.db_name=? AND w.table_name='t' "+
				"WHERE t.account_id=0 AND t.task_name=?", src, task).Scan(&watermark, &state, &taskID)
			return
		}
		// DROP only requests cancellation. A live reader can outlast DROP and
		// recreate its watermark when it reports the missing source table.
		// Register after CREATE so partial setup still runs the outer drops.
		defer func() {
			close(release) // Unblock either BEGIN without disconnecting the sink.
			pause, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if _, err := db.ExecContext(pause, "PAUSE CDC TASK "+task); err != nil {
				t.Errorf("pause CDC %s: %v", task, err)
				return
			}
			// PAUSE can time out joining a reader and still publish paused.
			for {
				_, state, err := status(pause)
				if err != nil || state == cdc.CDCState_Failed {
					t.Errorf("waiting for CDC %s to pause: state=%q error=%v", task, state, err)
					return
				}
				if state == cdc.CDCState_Paused {
					assert.NoError(t, waitForCDCReaderExit(pause, monitor, taskID))
					return
				}
				select {
				case <-pause.Done():
					t.Errorf("waiting for CDC %s to pause: state=%q: %v", task, state, pause.Err())
					return
				case <-time.After(500 * time.Millisecond):
				}
			}
		}()
		waitForRows := func(phase string, budget time.Duration, want [][2]int, after types.TS) {
			t.Helper()
			wait, stop := context.WithTimeout(ctx, budget)
			defer stop()
			start := time.Now()
			queries := 0
			defer func() { t.Logf("CDC %s: queries=%d elapsed=%s", phase, queries, time.Since(start)) }()
			var got [][2]int
			var rowErr error
			for delay := 50 * time.Millisecond; ; delay = min(2*delay, 500*time.Millisecond) {
				queries++
				wm, state, err := status(wait)
				require.NotEqual(t, cdc.CDCState_Failed, state, "%s: task %s failed", phase, task)
				// The initial 0-0 watermark can precede sink DDL. Wait for a
				// committed checkpoint before reading the target in either phase.
				if err == nil && state == cdc.CDCState_Running && wm != "" {
					checkpoint, parseErr := cdc.CommittedWatermark(ctx, wm)
					require.NoError(t, parseErr)
					if after.LT(&checkpoint) {
						queries++
						got, rowErr = rows(wait, dst)
						if rowErr == nil && slices.Equal(want, got) {
							return
						}
					}
				}
				select {
				case <-wait.Done():
					t.Fatalf("CDC %s: %v (state=%q watermark=%q after=%q status error=%v rows=%v want=%v row error=%v)",
						phase, wait.Err(), state, wm, after.ToString(), err, got, want, rowErr)
				case <-time.After(delay):
				}
			}
		}
		// CREATE writes "running" before daemon dispatch. Wait through both
		// daemon and table discovery scans for this task's actual reader.
		dispatch, stopDispatch := context.WithTimeout(ctx, 90*time.Second)
		defer stopDispatch()
		for {
			_, state, err := status(dispatch)
			require.NotEqual(t, cdc.CDCState_Failed, state, "dispatch: task %s failed", task)
			if err == nil && state == cdc.CDCState_Running && monitor.HasTaskStream(0, taskID) {
				break
			}
			select {
			case <-dispatch.Done():
				t.Fatalf("CDC dispatch: %v (state=%q status error=%v)", dispatch.Err(), state, err)
			case <-time.After(500 * time.Millisecond):
			}
		}
		stopDispatch()
		initial := [][2]int{{1, 10}, {2, 20}}
		waitForRows("initial snapshot", 30*time.Second, initial, types.TS{})

		updater := cdc.GetCDCWatermarkUpdater(cn.ServiceID(), nil)
		armed.Store(true)
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		for _, stmt := range []string{"UPDATE " + src + ".t SET v=11 WHERE id=1", "DELETE FROM " + src + ".t WHERE id=2", "INSERT INTO " + src + ".t VALUES (3,30)"} {
			_, err := tx.ExecContext(ctx, stmt)
			require.NoError(t, err)
		}
		require.NoError(t, tx.Commit())
		select {
		case <-beforeFailure:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Second):
			t.Fatal("CDC did not open the transaction for the new source rows")
		}
		flushCDCWatermarkForRead(t, ctx, cn, updater)
		oldWatermark, state, err := status(ctx)
		require.NoError(t, err)
		require.Equal(t, "running", state)
		require.NotEmpty(t, oldWatermark)
		close(fail)
		select {
		case <-beforeRetry:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Second):
			current, state, err := status(ctx)
			t.Fatalf("CDC did not retry BEGIN after wire error 20508 (state=%s, watermark=%s, query error=%v)", state, current, err)
		}
		flushCDCWatermarkForRead(t, ctx, cn, updater)
		current, state, err := status(ctx)
		require.NoError(t, err)
		require.Equal(t, oldWatermark, current)
		require.Equal(t, "running", state)
		got, err := rows(ctx, dst)
		require.NoError(t, err)
		require.Equal(t, initial, got)
		close(recoverTarget)

		sourceRows, err := rows(ctx, src)
		require.NoError(t, err)
		require.Equal(t, [][2]int{{1, 11}, {3, 30}}, sourceRows)
		waitForRows("commit", 15*time.Second, sourceRows, types.StringToTS(oldWatermark))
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

// TestCDCReplayPendingWatermark simulates a lost checkpoint after a real
// sink commit by restoring the last durable position while the task is paused.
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
		var taskID string
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			assert.NoError(t, dropCDCTestTask(cleanup, db, "replay_gap"))
			// DROP requests asynchronous cancellation. Keep the source alive
			// until the reader has stopped using it.
			if taskID != "" {
				assert.NoError(t, waitForCDCReaderExit(cleanup, cdc.GetObservabilityManager().GetProgressMonitor(), taskID))
			}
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
				checkpoint, parseErr := cdc.CommittedWatermark(ctx, wm)
				if !assert.NoError(c, parseErr) {
					return
				}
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

		// A graceful pause drains committed progress. Save the last durable
		// checkpoint so we can recreate the crash window after that barrier.
		updater := cdc.GetCDCWatermarkUpdater(cn.ServiceID(), nil)
		flushCDCWatermarkForRead(t, ctx, cn, updater)
		_, before, err := status()
		require.NoError(t, err)
		exec("INSERT INTO replay_src.t VALUES (3)")
		require.Eventually(t, func() bool {
			var got string
			return db.QueryRowContext(ctx, sinkKeys).Scan(&got) == nil && got == "1,2,3"
		}, 10*time.Second, 100*time.Millisecond)
		_, err = db.ExecContext(ctx, "PAUSE CDC TASK replay_gap")
		require.NoError(t, err)
		wait("paused", types.TS{})
		flushCDCWatermarkForRead(t, ctx, cn, updater)
		// The real sink committed key 3. A new execution must recover from
		// the persisted checkpoint even if the old process retains a cache.
		var oldOwner string
		require.NoError(t, db.QueryRowContext(ctx, "select reserved2 from mo_catalog.mo_cdc_task where task_id=?", taskID).Scan(&oldOwner))
		require.NotEmpty(t, oldOwner)
		stmt := fmt.Sprintf(`UPDATE mo_catalog.mo_cdc_watermark SET watermark='%s'
            WHERE account_id=0 AND task_id='%s' AND db_name='replay_src' AND table_name='t'`, before, taskID)
		res, err := cn.RawService().(cnservice.Service).GetSQLExecutor().Exec(
			defines.AttachAccountId(ctx, 0), stmt, executor.Options{}.WithWaitCommittedLogApplied())
		require.NoError(t, err)
		res.Close()
		require.Equal(t, uint64(1), res.AffectedRows)
		_, after, err := status()
		require.NoError(t, err)
		require.Equal(t, before, after, "the committed insert must still be pending at resume")
		require.Equal(t, "1,2,3", keys(sinkKeys))

		exec("DELETE FROM replay_src.t WHERE id IN (2,3)")
		exec("INSERT INTO replay_src.t VALUES (4),(5)")
		target := types.TimestampToTS(cn.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS())
		require.False(t, target.IsEmpty())
		_, err = db.ExecContext(ctx, "RESUME CDC TASK replay_gap")
		require.NoError(t, err)
		wait("running", target)
		var newOwner string
		require.NoError(t, db.QueryRowContext(ctx, "select reserved2 from mo_catalog.mo_cdc_task where task_id=?", taskID).Scan(&newOwner))
		require.NotEmpty(t, newOwner)
		require.NotEqual(t, oldOwner, newOwner)
		// Once progress is durable, a stale key is divergence, not lag.
		require.Equal(t, "1,4,5", keys("SELECT group_concat(id ORDER BY id) FROM replay_src.t"))
		require.Equal(t, "1,4,5", keys(sinkKeys))
	})
}
