// Copyright 2021-2024 Matrix Origin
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
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/testutil/clusteradmission"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type closeTrackingService struct {
	closeCount atomic.Int32
	startErr   error
	closeErr   error
}

func (s *closeTrackingService) Start() error {
	return s.startErr
}

func (s *closeTrackingService) Close() error {
	s.closeCount.Add(1)
	return s.closeErr
}

type closeTrackingFileService struct {
	closeCount atomic.Int32
}

func (s *closeTrackingFileService) Close(context.Context) {
	s.closeCount.Add(1)
}

func TestOperatorOwnsConstructedServiceBeforeStart(t *testing.T) {
	startErr := errors.New("service partially started")
	svc := &closeTrackingService{startErr: startErr}
	op := &operator{}

	err := op.startConstructedServiceLocked(svc)
	require.ErrorIs(t, err, startErr)
	require.Same(t, svc, op.reset.svc)

	require.NoError(t, op.Close())
	require.Equal(t, int32(1), svc.closeCount.Load())
	require.False(t, op.needsCleanup())
}

func TestOperatorStartRequiresCleanup(t *testing.T) {
	for _, testingMode := range []bool{false, true} {
		for _, resource := range []string{"service", "stopper", "file-service", "failed-start"} {
			t.Run(fmt.Sprintf("testing=%t/%s", testingMode, resource), func(t *testing.T) {
				op := &operator{cfg: newServiceConfig(), testing: testingMode}
				// Reaching init after cleanup is observable without starting a service.
				op.cfg.Clock.Backend = "invalid-backend"
				svc := &closeTrackingService{}
				fs := &closeTrackingFileService{}
				var failedStartStopper *stopper.Stopper
				t.Cleanup(func() { require.NoError(t, op.Close()) })
				switch resource {
				case "service":
					op.reset.svc = svc
				case "stopper":
					op.reset.stopper = stopper.NewStopper("retained-operator")
				case "file-service":
					op.reset.fs = fs
				case "failed-start":
					require.ErrorContains(t, op.Start(), "invalid-backend")
					failedStartStopper = op.reset.stopper
					require.NotNil(t, failedStartStopper)
				}
				err := op.Start()
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState), "%v", err)
				require.ErrorContains(t, err, "cleanup is incomplete")
				if resource == "failed-start" {
					require.Same(t, failedStartStopper, op.reset.stopper)
				}
				require.NoError(t, op.Close())
				if resource == "service" {
					require.Equal(t, int32(1), svc.closeCount.Load())
				}
				if resource == "file-service" {
					require.Equal(t, int32(1), fs.closeCount.Load())
				}

				err = op.Start()
				require.ErrorContains(t, err, "invalid-backend")
				require.NoError(t, op.Close())
			})
		}
	}
}

func TestUnixSocketPath(t *testing.T) {
	dataPath := filepath.Join("/tmp", strings.Repeat("d", 200))
	value := &cluster{id: 42}
	value.options.dataPath = dataPath
	require.Equal(t, filepath.Join(dataPath, "mysql3.sock"), value.unixSocketPath(3))

	value.options.testing = true
	socket := value.unixSocketPath(3)
	require.NotEmpty(t, value.socketID)
	require.Equal(t, fmt.Sprintf("/tmp/mo-test-%s-mysql3.sock", value.socketID), socket)
	require.Less(t, len(socket), 100)
	require.Equal(t, socket, value.unixSocketPath(3))
	require.NotEqual(t, socket, value.unixSocketPath(4))

	other := &cluster{id: 42}
	other.options.testing = true
	require.NotEqual(t, socket, other.unixSocketPath(3))
}

func TestUnixSocketPathPreservesNonTestingSymlinkParent(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "actual", "child")
	require.NoError(t, os.MkdirAll(target, 0755))
	require.NoError(t, os.Symlink(target, filepath.Join(root, "link")))

	dataPath := filepath.Join(root, "link") + "/../data"
	value := &cluster{}
	value.options.dataPath = dataPath
	socket := value.unixSocketPath(0)
	require.Equal(t, dataPath+"/mysql0.sock", socket)
	require.NotEqual(t, filepath.Join(dataPath, "mysql0.sock"), socket)
}

func TestUnixSocketPathAvoidsStaleFile(t *testing.T) {
	old := &cluster{id: 42}
	old.options.testing = true
	stale := old.unixSocketPath(0)
	require.NoError(t, os.WriteFile(stale, []byte("stale"), 0600))
	t.Cleanup(func() { _ = os.Remove(stale) })

	current := &cluster{id: 42}
	current.options.testing = true
	socket := current.unixSocketPath(0)
	require.NotEqual(t, stale, socket)
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	conn, err := net.Dial("unix", socket)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	require.NoError(t, listener.Close())
	_, err = os.Stat(socket)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestBasicCluster(t *testing.T) {
	c, err := StartTestCluster(
		WithCNCount(3),
		WithPreStart(
			func(svc ServiceOperator) {
				if svc.ServiceType() == metadata.ServiceType_CN {
					svc.Adjust(
						func(config *ServiceConfig) {
							config.CN.AutomaticUpgrade = true
						},
					)
				}
			},
		),
	)
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)

	validCNCanWork(t, c, 0)
	validCNCanWork(t, c, 1)
	validCNCanWork(t, c, 2)

	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	v, err := c.GetService(cn.ServiceID())
	require.NoError(t, err)
	require.Equal(t, cn, v)
}

func TestCNCloseDrainsTaskWithLiveLogtail(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	c, err := startBasicCluster(ctx, WithCNCount(1))
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)

	op, err := c.GetCNService(0)
	require.NoError(t, err)
	cn := op.RawService().(cnservice.Service)
	runner := cn.GetTaskRunner()
	require.NotNil(t, runner)
	ts, ok := cn.GetTaskService()
	require.True(t, ok)

	sqlExec := cn.GetSQLExecutor()
	txnClient := cn.GetTxnClient()
	engine := cn.GetEngine().(*disttae.Engine)
	opts := executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied()
	for _, statement := range []string{
		"create database task_drain",
		"create table task_drain.records (id int primary key)",
	} {
		res, err := sqlExec.Exec(ctx, statement, opts)
		res.Close()
		require.NoError(t, err)
	}

	entered := make(chan struct{})
	draining := make(chan struct{})
	finish := make(chan struct{})
	taskDone := make(chan error, 1)
	runner.RegisterExecutor(task.TaskCode_TestOnly, func(taskCtx context.Context, _ task.Task) error {
		// Model an admitted task with bounded transaction cleanup. The runner's
		// cancellation starts cleanup while its transaction resources stay live.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(taskCtx), 30*time.Second)
		defer cancel()

		var txn client.TxnOperator
		err := sqlExec.ExecTxn(cleanupCtx, func(tx executor.TxnExecutor) error {
			txn = tx.Txn()
			res, err := tx.Exec("insert into task_drain.records values (1)", executor.StatementOption{})
			res.Close()
			if err != nil {
				return err
			}
			close(entered)
			select {
			case <-taskCtx.Done():
				close(draining)
			case <-cleanupCtx.Done():
				return cleanupCtx.Err()
			}
			select {
			case <-finish:
			case <-cleanupCtx.Done():
				return cleanupCtx.Err()
			}

			fence, _ := cn.GetClock().Now()
			if err := txnClient.SyncLatestCommitTS(cleanupCtx, fence); err != nil {
				return fmt.Errorf("sync close-time logtail fence: %w", err)
			}
			if applied := engine.LatestLogtailAppliedTime(); applied.Less(fence) {
				return fmt.Errorf("logtail applied %v before close-time fence %v", applied, fence)
			}
			return nil
		}, opts)
		if err == nil {
			commit := txn.Txn().CommitTS
			if applied := engine.LatestLogtailAppliedTime(); commit.IsEmpty() || applied.Less(commit) {
				err = fmt.Errorf("task commit %v is missing from applied logtail %v", commit, applied)
			}
		}
		taskDone <- err
		return err
	})
	require.NoError(t, ts.CreateAsyncTask(ctx, task.TaskMetadata{
		ID:       "close-drain-task",
		Executor: task.TaskCode_TestOnly,
	}))

	select {
	case <-entered:
	case err := <-taskDone:
		t.Fatalf("task exited before opening its transaction: %v", err)
	case <-ctx.Done():
		t.Fatal("task did not open its transaction")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- op.Close() }()
	select {
	case <-draining:
	case err := <-closeDone:
		t.Fatalf("CN closed before canceling its active task: %v", err)
	case <-ctx.Done():
		t.Fatal("CN did not cancel its active task")
	}
	select {
	case err := <-closeDone:
		t.Fatalf("CN closed while the task was still draining: %v", err)
	default:
	}
	close(finish)

	select {
	case err := <-taskDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("task did not finish after draining")
	}
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("CN did not close after the task finished")
	}
}

func TestWithHAKeeperHeartbeatTimeout(t *testing.T) {
	timeout := 15 * time.Second
	clusterValue, err := NewCluster(
		WithCNCount(2),
		WithHAKeeperHeartbeatTimeout(timeout),
	)
	if clusterValue != nil {
		t.Cleanup(func() {
			require.NoError(t, clusterValue.Close())
			require.NoError(t, os.RemoveAll(clusterValue.(*cluster).options.dataPath))
		})
	}
	require.NoError(t, err)
	c := clusterValue.(*cluster)

	for _, svc := range c.services {
		cfg := svc.GetServiceConfig()
		switch svc.ServiceType() {
		case metadata.ServiceType_CN:
			require.Equal(t, timeout, cfg.CN.HAKeeper.HeatbeatTimeout.Duration)
		case metadata.ServiceType_TN:
			require.NotNil(t, cfg.TN_please_use_getTNServiceConfig)
			require.Equal(t, timeout, cfg.TN_please_use_getTNServiceConfig.HAKeeper.HeatbeatTimeout.Duration)
		}
	}
}

func TestWithDataPath(t *testing.T) {
	for _, failInit := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail-init=%t", failInit), func(t *testing.T) {
			path := t.TempDir()
			marker := filepath.Join(path, "caller-owned")
			require.NoError(t, os.WriteFile(marker, []byte("keep"), 0600))
			opts := []Option{WithDataPath(path), WithTesting()}
			if failInit {
				opts = append(opts, WithConfigs([]string{filepath.Join(path, "missing.toml")}))
			}
			c, err := NewCluster(opts...)
			if c != nil {
				t.Cleanup(func() { assert.NoError(t, c.Close()) })
			}
			if failInit {
				require.Error(t, err)
				require.Nil(t, c)
			} else {
				require.NoError(t, err)
				require.Equal(t, path, c.(*cluster).options.dataPath)
				require.FileExists(t, filepath.Join(path, "cn-0.toml"))
				indices := make([]int, len(c.(*cluster).services))
				for i, op := range c.(*cluster).services {
					indices[i] = op.Index()
				}
				require.NoError(t, c.Close())
				recreated, err := NewCluster(opts...)
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, recreated.Close()) })
				for i, op := range recreated.(*cluster).services {
					require.Equal(t, indices[i], op.Index())
				}
			}
			require.FileExists(t, marker, "cluster must not remove caller-owned data")
		})
	}
}

func TestHAKeeperHeartbeatTimeoutHonorsLegacyTNConfig(t *testing.T) {
	timeout := 15 * time.Second
	cfg := &ServiceConfig{TNCompatible: &tnservice.Config{}}

	applyHAKeeperHeartbeatTimeout(cfg, metadata.ServiceType_TN, timeout)

	require.Same(t, cfg.TNCompatible, cfg.TN_please_use_getTNServiceConfig)
	require.Equal(t, timeout, cfg.getTNServiceConfig().HAKeeper.HeatbeatTimeout.Duration)
}

func TestSingleCNCluster(t *testing.T) {
	c, err := NewCluster(WithTesting())
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)
	require.NoError(t, c.Start())
	require.Error(t, c.Start())

	validCNCanWork(t, c, 0)

	_, err = c.GetService("no")
	require.Error(t, err)

	_, err = c.GetCNService(1)
	require.Error(t, err)
}

func TestClusterCanStartNewCNServices(t *testing.T) {
	c, err := StartTestCluster(WithCNCount(3))
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)

	validCNCanWork(t, c, 0)
	validCNCanWork(t, c, 1)
	validCNCanWork(t, c, 2)

	require.NoError(t, c.StartNewCNService(1))
	operators := c.(*cluster).services
	require.Equal(t, len(operators)-1, operators[len(operators)-1].Index())
	validCNCanWork(t, c, 3)
}

func TestAddedOperatorIndexRespectsTestingMode(t *testing.T) {
	for _, testingMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("testing=%t", testingMode), func(t *testing.T) {
			opts := []Option{WithDataPath(t.TempDir())}
			if testingMode {
				opts = append(opts, WithTesting())
			}
			value, err := NewCluster(opts...)
			require.NoError(t, err)
			c := value.(*cluster)
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			from := len(c.files)
			c.files = append(c.files, c.files[from-1])
			require.NoError(t, c.createServiceOperators(from))
			want := 0
			if testingMode {
				want = from
			}
			require.Equal(t, want, c.services[len(c.services)-1].Index())
		})
	}
}

func TestMultiClusterCanWork(t *testing.T) {
	new := func() *cluster {
		value, err := StartTestCluster(WithCNCount(1))
		if value != nil {
			t.Cleanup(func() { require.NoError(t, value.Close()) })
		}
		require.NoError(t, err)
		return value.(*cluster)
	}

	first := new()
	second := new()
	require.NotEqual(t, first.ID(), second.ID())
	require.NotEqual(t, first.options.dataPath, second.options.dataPath)
	require.NotEqual(t, first.portLease.base, second.portLease.base)
	validCNCanWork(t, first, 0)
	validCNCanWork(t, second, 0)
}

func TestBaseClusterCanWorkWithNewCluster(t *testing.T) {
	RunBaseClusterTests(t,
		func(c Cluster) {
			validCNCanWork(t, c, 0)
		},
	)

	c, err := StartTestCluster(WithCNCount(1))
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)

	validCNCanWork(t, c, 0)
}

func TestBaseClusterOnlyStartOnce(t *testing.T) {
	var id1, id2 uint64
	RunBaseClusterTests(t,
		func(c Cluster) {
			id1 = c.ID()
		},
	)

	RunBaseClusterTests(t,
		func(c Cluster) {
			id2 = c.ID()
		},
	)

	require.Equal(t, id1, id2)
}

func TestRestartCN(t *testing.T) {
	t.SkipNow()
	RunBaseClusterTests(t,
		func(c Cluster) {
			svc, err := c.GetCNService(0)
			require.NoError(t, err)
			require.NoError(t, svc.Close())

			require.NoError(t, svc.Start())
			validCNCanWork(t, c, 0)
		},
	)
}

func TestRunSQLWithFrontend(t *testing.T) {
	RunBaseClusterTests(t,
		func(c Cluster) {
			cn0, err := c.GetCNService(0)
			require.NoError(t, err)

			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/",
				cn0.GetServiceConfig().CN.Frontend.Port,
			)

			db, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer db.Close()

			_, err = db.Exec("show databases")
			require.NoError(t, err)
		},
	)
}

func TestRowCountOverMySQLProtocol(t *testing.T) {
	RunBaseClusterTests(t,
		func(c Cluster) {
			cn0, err := c.GetCNService(0)
			require.NoError(t, err)

			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/",
				cn0.GetServiceConfig().CN.Frontend.Port,
			)
			db, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer db.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()

			_, err = conn.ExecContext(ctx, "drop database if exists row_count_protocol_test")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "create database row_count_protocol_test")
			require.NoError(t, err)
			defer conn.ExecContext(ctx, "drop database if exists row_count_protocol_test")
			_, err = conn.ExecContext(ctx, "use row_count_protocol_test")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "create table t (id int primary key)")
			require.NoError(t, err)

			_, err = conn.ExecContext(ctx, "insert into t values (1), (2)")
			require.NoError(t, err)
			stmt, err := conn.PrepareContext(ctx, "select row_count()")
			require.NoError(t, err)
			defer stmt.Close()

			var rowCount int64
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&rowCount))
			require.Equal(t, int64(2), rowCount)

			result, err := conn.ExecContext(ctx, "insert into t values (3)")
			require.NoError(t, err)
			affectedRows, err := result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(1), affectedRows)

			_, err = conn.ExecContext(ctx, "create procedure insert_rows() 'begin insert into t values (4), (5); end'")
			require.NoError(t, err)
			result, err = conn.ExecContext(ctx, "call insert_rows()")
			require.NoError(t, err)
			affectedRows, err = result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(2), affectedRows)
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&rowCount))
			require.Equal(t, int64(2), rowCount)

			_, err = conn.ExecContext(ctx, "create procedure caller_count() 'begin select row_count(); end'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "insert into t values (6), (7), (8), (9), (10), (11)")
			require.NoError(t, err)
			func() {
				rows, err := conn.QueryContext(ctx, "call caller_count()")
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next())
				require.NoError(t, rows.Scan(&rowCount))
				require.NoError(t, rows.Err())
				require.Equal(t, int64(6), rowCount)
			}()

			_, err = conn.ExecContext(ctx, "create procedure inner_results() 'begin select 20; select 21; end'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "create procedure outer_results() 'begin select 10; call inner_results(); select 30; end'")
			require.NoError(t, err)
			func() {
				rows, err := conn.QueryContext(ctx, "call outer_results()")
				require.NoError(t, err)
				defer rows.Close()
				var got []int64
				for {
					for rows.Next() {
						var value int64
						require.NoError(t, rows.Scan(&value))
						got = append(got, value)
					}
					require.NoError(t, rows.Err())
					if !rows.NextResultSet() {
						break
					}
				}
				require.Equal(t, []int64{10, 20, 21, 30}, got)
			}()

			_, err = conn.ExecContext(ctx, "insert into t values (1)")
			require.Error(t, err)
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&rowCount))
			require.Equal(t, int64(-1), rowCount)
		},
	)
}

func TestGetInitValue(t *testing.T) {
	var wg sync.WaitGroup
	var ports []uint64
	var lock sync.Mutex
	add := func(v uint64) {
		lock.Lock()
		defer lock.Unlock()
		ports = append(ports, v)
	}

	n := 4
	name := fmt.Sprintf("%d.port", time.Now().Nanosecond())
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			port := getInitValue(name)
			add(port)
		}()
	}

	wg.Wait()
	sort.Slice(ports, func(i, j int) bool {
		return ports[i] < ports[j]
	})
	require.Equal(t, []uint64{10000, 11000, 12000, 13000}, ports)
}

func TestGetInitValueWithEmptyNameMustPanic(t *testing.T) {
	defer func() {
		err := recover()
		require.NotNil(t, err)
	}()
	getInitValue("")
}

func TestClusterPortLeasesAreExclusive(t *testing.T) {
	first, err := acquireClusterPortLease()
	require.NoError(t, err)
	firstCluster := &cluster{
		id:            1,
		portLease:     first,
		portLeaseBase: first.base,
		portLeaseNext: first.base,
	}
	t.Cleanup(func() {
		if firstCluster.portLease != nil {
			require.NoError(t, firstCluster.releasePortLeaseLocked())
		}
	})

	second, err := acquireClusterPortLease()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.release()) })

	require.NotEqual(t, first.base, second.base)
	if first.base < second.base {
		require.GreaterOrEqual(t, second.base-first.base, portLeaseSpan)
	} else {
		require.GreaterOrEqual(t, first.base-second.base, portLeaseSpan)
	}

	firstPort, err := firstCluster.nextBasePort()
	require.NoError(t, err)
	require.Greater(t, firstPort, int(first.base))
	require.Less(t, firstPort, int(first.base+portLeaseSpan))

	require.NoError(t, firstCluster.releasePortLeaseLocked())
	contender, locked, err := tryAcquireClusterPortLease(first.base)
	require.NoError(t, err)
	if contender != nil {
		t.Cleanup(func() { require.NoError(t, contender.release()) })
	}
	require.True(t, locked)
	require.Error(t, firstCluster.ensurePortLeaseLocked())
	require.NoError(t, contender.release())
	require.NoError(t, firstCluster.ensurePortLeaseLocked())
	nextPort, err := firstCluster.nextBasePort()
	require.NoError(t, err)
	require.Equal(t, firstPort+int(basePortStep), nextPort)
	require.NoError(t, firstCluster.releasePortLeaseLocked())
}

func TestNewClusterRejectsPortRangeExhaustion(t *testing.T) {
	capacity, err := portBaseCapacity()
	require.NoError(t, err)
	maxCN := (capacity - clusterInfrastructurePortBaseCount - tnPortBaseCount) / cnPortBaseCount

	value, err := NewCluster(WithCNCount(int(maxCN + 1)))
	if value != nil {
		t.Cleanup(func() { require.NoError(t, value.Close()) })
	}
	require.Nil(t, value)
	require.ErrorContains(t, err, "exceeds embedded cluster port lease capacity")
}

func TestNextBasePortExhaustionDoesNotConsumeCapacity(t *testing.T) {
	lease := &clusterPortLease{base: minPort}
	lastValid := lease.base + portLeaseSpan - basePortStep
	lease.next.Store(lastValid)
	c := &cluster{id: 1, portLease: lease, portLeaseNext: lastValid}

	_, err := c.nextBasePort()
	require.ErrorContains(t, err, "exhausted port range")
	require.Equal(t, lastValid, lease.next.Load())
	require.Equal(t, lastValid, c.portLeaseNext)
}

func TestStartNewCNServiceRejectsCapacityWithoutMutatingTopology(t *testing.T) {
	lease := &clusterPortLease{base: minPort}
	lastValid := lease.base + portLeaseSpan - basePortStep
	lease.next.Store(lastValid)
	c := &cluster{
		id:            1,
		state:         started,
		portLease:     lease,
		portLeaseBase: lease.base,
		portLeaseNext: lastValid,
	}
	c.options.cn = 1

	err := c.StartNewCNService(1)
	require.ErrorContains(t, err, "port lease has capacity for 0")
	require.Equal(t, 1, c.options.cn)
	require.Empty(t, c.files)
	require.Empty(t, c.services)
	require.Equal(t, lastValid, lease.next.Load())
}

func TestClusterRejectsNegativeCNCounts(t *testing.T) {
	value, err := NewCluster(WithCNCount(-1))
	if value != nil {
		t.Cleanup(func() { require.NoError(t, value.Close()) })
	}
	require.Nil(t, value)
	require.ErrorContains(t, err, "CN count cannot be negative")

	c := &cluster{state: started, portLease: &clusterPortLease{base: minPort}}
	c.portLease.next.Store(minPort)
	err = c.StartNewCNService(-1)
	require.ErrorContains(t, err, "additional CN count cannot be negative")
	require.Zero(t, c.options.cn)
}

func TestClusterAdmissionCoversFullLifecycle(t *testing.T) {
	lease, err := acquireClusterPortLease()
	require.NoError(t, err)
	c := &cluster{
		state:         stopped,
		portLease:     lease,
		portLeaseBase: lease.base,
		portLeaseNext: lease.base,
	}
	c.options.testing = true
	t.Cleanup(func() {
		require.NoError(t, c.Close())
		require.Nil(t, c.testAdmission)
	})

	require.NoError(t, c.Start())
	require.NotNil(t, c.testAdmission)
}

func TestWithTestingBoundsHeartbeatRecoveryInsideStoreLiveness(t *testing.T) {
	clusterValue, err := NewCluster(WithTesting())
	if clusterValue != nil {
		t.Cleanup(func() { require.NoError(t, clusterValue.Close()) })
	}
	require.NoError(t, err)
	c := clusterValue.(*cluster)
	require.Equal(t, testHAKeeperHeartbeatTimeout, c.options.heartbeatTimeout)
	require.Less(t, c.options.heartbeatTimeout, c.options.storeTimeout)

	for _, svc := range c.services {
		cfg := svc.GetServiceConfig()
		require.Equal(t, testHAKeeperBackendReadTimeout,
			cfg.HAKeeperClient.BackendReadTimeout.Duration)
		switch svc.ServiceType() {
		case metadata.ServiceType_CN:
			require.Equal(t, testHAKeeperHeartbeatTimeout,
				cfg.CN.HAKeeper.HeatbeatTimeout.Duration)
			require.Less(t, cfg.CN.HAKeeper.HeatbeatTimeout.Duration,
				cfg.HAKeeperClient.BackendReadTimeout.Duration)
		case metadata.ServiceType_TN:
			require.Equal(t, testHAKeeperHeartbeatTimeout,
				cfg.getTNServiceConfig().HAKeeper.HeatbeatTimeout.Duration)
			require.Less(t, cfg.getTNServiceConfig().HAKeeper.HeatbeatTimeout.Duration,
				cfg.HAKeeperClient.BackendReadTimeout.Duration)
		case metadata.ServiceType_LOG:
			require.Equal(t, testHAKeeperStoreTimeout,
				cfg.LogService.HAKeeperConfig.TNStoreTimeout.Duration)
			require.Equal(t, testHAKeeperStoreTimeout,
				cfg.LogService.HAKeeperConfig.CNStoreTimeout.Duration)
			require.Less(t, cfg.HAKeeperClient.BackendReadTimeout.Duration,
				cfg.LogService.HAKeeperConfig.TNStoreTimeout.Duration)
		}
	}
}

func TestLocalClusterTiming(t *testing.T) {
	for _, tc := range []struct {
		name     string
		testing  bool
		override bool
	}{
		{"normal", false, false},
		{"local", true, false},
		{"fixture override", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := []Option{WithCNCount(1), WithDataPath(t.TempDir())}
			if tc.testing {
				opts = append(opts, WithTesting())
			}
			if tc.override {
				opts = append(opts, WithPreStart(func(s ServiceOperator) {
					s.Adjust(func(cfg *ServiceConfig) {
						cfg.LogService.RTTMillisecond = 75
					})
				}))
			}
			c, err := NewCluster(opts...)
			if c != nil {
				t.Cleanup(func() { require.NoError(t, c.Close()) })
			}
			require.NoError(t, err)
			var log ServiceOperator
			c.ForeachServices(func(s ServiceOperator) bool {
				if s.ServiceType() == metadata.ServiceType_LOG {
					log = s
					return false
				}
				return true
			})
			require.NotNil(t, log)
			cfg := log.GetServiceConfig().LogService
			require.Equal(t, tc.testing, cfg.LogDBDisablePrealloc)
			switch {
			case tc.override:
				require.Equal(t, uint64(75), cfg.RTTMillisecond)
			case tc.testing:
				require.Equal(t, uint64(100), cfg.RTTMillisecond)
				require.Equal(t, time.Second, cfg.HAKeeperCheckInterval.Duration)
			default:
				require.Equal(t, uint64(200), cfg.RTTMillisecond)
				require.Equal(t, 3*time.Second, cfg.HAKeeperCheckInterval.Duration)
			}
		})
	}
}

func TestTableFlushCheckOnlyForTestClusters(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
		want time.Duration
	}{
		{"normal", nil, 0},
		{"testing", []Option{WithTesting()}, 50 * time.Millisecond},
		{"override", []Option{WithTesting(), WithPreStart(func(s ServiceOperator) {
			if s.ServiceType() == metadata.ServiceType_TN {
				s.Adjust(func(cfg *ServiceConfig) {
					cfg.TN_please_use_getTNServiceConfig.Ckp.EarlyTableFlushCheck = 0
				})
			}
		})}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCluster(append(tc.opts, WithDataPath(t.TempDir()))...)
			if c != nil {
				t.Cleanup(func() { require.NoError(t, c.Close()) })
			}
			require.NoError(t, err)
			var found bool
			c.ForeachServices(func(s ServiceOperator) bool {
				if s.ServiceType() == metadata.ServiceType_TN {
					cfg := s.GetServiceConfig()
					require.Equal(t, tc.want, cfg.getTNServiceConfig().Ckp.EarlyTableFlushCheck)
					found = true
				}
				return true
			})
			require.True(t, found)
		})
	}
}

func TestTestingHAKeeperBackendReadTimeoutPreservesExplicitValue(t *testing.T) {
	const explicit = 7 * time.Second
	cfg := newServiceConfig()
	cfg.HAKeeperClient.BackendReadTimeout.Duration = explicit

	applyTestingHAKeeperBackendReadTimeout(&cfg)
	require.Equal(t, explicit, cfg.HAKeeperClient.BackendReadTimeout.Duration)
}

func TestWithTestingPreservesExplicitHeartbeatTimeout(t *testing.T) {
	const explicit = 7 * time.Second
	for name, options := range map[string][]Option{
		"before testing mode": {WithHAKeeperHeartbeatTimeout(explicit), WithTesting()},
		"after testing mode":  {WithTesting(), WithHAKeeperHeartbeatTimeout(explicit)},
	} {
		t.Run(name, func(t *testing.T) {
			c := new(cluster)
			for _, option := range options {
				option(c)
			}
			require.Equal(t, explicit, c.options.heartbeatTimeout)
			require.Equal(t, testHAKeeperStoreTimeout, c.options.storeTimeout)
		})
	}
}

func validCNCanWork(
	t *testing.T,
	c Cluster,
	index int,
) {
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		svc, err := c.GetCNService(index)
		if !assert.NoError(collect, err) {
			return
		}

		sql := svc.(*operator).reset.svc.(cnservice.Service).GetSQLExecutor()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		res, err := sql.Exec(
			ctx,
			"select count(1) from mo_catalog.mo_tables",
			executor.Options{},
		)
		if !assert.NoError(collect, err) {
			return
		}
		defer res.Close()

		var n int64
		res.ReadRows(
			func(rows int, cols []*vector.Vector) bool {
				n = executor.GetFixedRows[int64](cols[0])[0]
				return true
			},
		)
		assert.Positive(collect, n)
	}, 30*time.Second, 100*time.Millisecond)
}

func TestCreateDB(t *testing.T) {
	RunBaseClusterTests(t,
		func(c Cluster) {
			cn0, err := c.GetCNService(0)
			require.NoError(t, err)

			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/",
				cn0.GetServiceConfig().CN.Frontend.Port,
			)

			db, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer db.Close()

			_, err = db.Exec("create database foo")
			require.NoError(t, err)

			_, err = db.Exec("use foo")
			require.NoError(t, err)

			_, err = db.Exec("create table bar (id int)")
			require.NoError(t, err)

			_, err = db.Exec("insert into bar values (1)")
			require.NoError(t, err)

			rows, err := db.Query("select id from bar")
			require.NoError(t, err)
			require.NoError(t, rows.Err())
			defer rows.Close()

			var id int
			for rows.Next() {
				rows.Scan(&id)
				require.Equal(t, 1, id)
			}
		},
	)
}

// TestDoStartLockedErrorPaths exercises the error-handling branches in
// doStartLocked that are not reached by normal cluster startup tests.
func TestDoStartLockedErrorPaths(t *testing.T) {
	t.Run("non-CN service error returns immediately", func(t *testing.T) {
		// A non-CN operator whose state is already 'started' will return
		// an error from Start(), exercising the direct-return path at
		// cluster.go line 119-121.
		op := &operator{
			serviceType: metadata.ServiceType_LOG,
			state:       started, // forces Start() to return error
		}
		c := &cluster{
			services: []*operator{op},
		}
		err := c.doStartLocked(0)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already started")
	})

	t.Run("CN service error captured via atomic.Value", func(t *testing.T) {
		// A CN operator whose state is already 'started' will return an
		// error from Start(), exercising the goroutine error-capture path
		// at cluster.go lines 128-133 and the error-return at 138-140.
		op := &operator{
			serviceType: metadata.ServiceType_CN,
			state:       started,
		}
		c := &cluster{
			services: []*operator{op},
		}
		err := c.doStartLocked(0)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already started")
	})

	t.Run("Start propagates doStartLocked error", func(t *testing.T) {
		// Exercises the error propagation in Start() at line 107-109.
		op := &operator{
			serviceType: metadata.ServiceType_LOG,
			state:       started,
		}
		c := &cluster{
			state:    stopped,
			services: []*operator{op},
		}
		err := c.Start()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already started")
	})

	t.Run("Start rejects double start", func(t *testing.T) {
		c := &cluster{state: started}
		err := c.Start()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "embed mo cluster already started")
	})

	t.Run("happy path with no services", func(t *testing.T) {
		c := &cluster{
			state:    stopped,
			services: []*operator{},
		}
		err := c.doStartLocked(0)
		assert.NoError(t, err)
	})
}

func TestClusterStartRollbackClosesPartiallyStartedServices(t *testing.T) {
	startErr := errors.New("TN wait for HAKeeper timed out")
	portLease, err := acquireClusterPortLease()
	require.NoError(t, err)
	logService := &closeTrackingService{}
	logFS := &closeTrackingFileService{}
	tnFS := &closeTrackingFileService{}
	logStopper := stopper.NewStopper("rollback-log")
	tnStopper := stopper.NewStopper("rollback-tn")
	tnTaskStopped := make(chan struct{})
	require.NoError(t, tnStopper.RunTask(func(ctx context.Context) {
		<-ctx.Done()
		close(tnTaskStopped)
	}))

	logOp := &operator{serviceType: metadata.ServiceType_LOG}
	tnOp := &operator{serviceType: metadata.ServiceType_TN}
	cnOp := &operator{serviceType: metadata.ServiceType_CN}
	c := &cluster{
		services:      []*operator{logOp, tnOp, cnOp},
		portLease:     portLease,
		portLeaseBase: portLease.base,
		portLeaseNext: portLease.base,
	}
	c.options.testing = true
	t.Cleanup(func() {
		if c.portLease != nil {
			require.NoError(t, c.releasePortLeaseLocked())
		}
	})
	c.startFn = func(op *operator) error {
		switch op.serviceType {
		case metadata.ServiceType_LOG:
			op.state = started
			op.reset.svc = logService
			op.reset.stopper = logStopper
			op.reset.fs = logFS
			return nil
		case metadata.ServiceType_TN:
			op.reset.stopper = tnStopper
			op.reset.fs = tnFS
			return startErr
		case metadata.ServiceType_CN:
			t.Fatal("CN must not start after TN startup fails")
		default:
			t.Fatalf("unexpected service type %s", op.serviceType)
		}
		return nil
	}

	err = c.Start()
	require.ErrorIs(t, err, startErr)
	require.Equal(t, int32(1), logService.closeCount.Load())
	require.Equal(t, int32(1), logFS.closeCount.Load())
	require.Equal(t, int32(1), tnFS.closeCount.Load())
	require.Equal(t, stopped, logOp.state)
	require.Equal(t, stopped, tnOp.state)
	require.Equal(t, stopped, cnOp.state)
	require.Nil(t, c.testAdmission)
	require.Nil(t, logOp.reset.stopper)
	require.Nil(t, tnOp.reset.stopper)
	select {
	case <-tnTaskStopped:
	default:
		t.Fatal("partially initialized TN stopper was not stopped")
	}

	// Cleanup is idempotent, so a caller's deferred Close does not obscure the
	// original startup error or close an already rolled-back service twice.
	require.NoError(t, c.Close())
	require.Equal(t, int32(1), logService.closeCount.Load())
	require.Equal(t, int32(1), logFS.closeCount.Load())
	require.Equal(t, int32(1), tnFS.closeCount.Load())
}

func TestClusterCloseContinuesAfterServiceError(t *testing.T) {
	first := &closeTrackingService{}
	secondErr := errors.New("close second")
	second := &closeTrackingService{closeErr: secondErr}
	secondFS := &closeTrackingFileService{}
	firstOp := &operator{state: started}
	firstOp.reset.svc = first
	secondOp := &operator{state: started, testing: true}
	secondOp.reset.svc = second
	secondOp.reset.fs = secondFS
	c := &cluster{
		state:    started,
		services: []*operator{firstOp, secondOp},
	}
	lease, err := acquireClusterPortLease()
	require.NoError(t, err)
	c.portLease = lease
	base := lease.base
	t.Cleanup(func() {
		second.closeErr = nil
		require.NoError(t, c.Close())
	})
	admission, err := clusteradmission.Acquire(context.Background())
	require.NoError(t, err)
	c.testAdmission = admission

	err = c.Close()
	require.ErrorIs(t, err, secondErr)
	require.Equal(t, int32(1), first.closeCount.Load())
	require.Equal(t, int32(1), second.closeCount.Load())
	require.Zero(t, secondFS.closeCount.Load(), "failed service may still use its file service")
	require.Equal(t, stopped, c.state)
	require.NotNil(t, c.testAdmission)
	blocked, locked, err := tryAcquireClusterPortLease(base)
	require.NoError(t, err)
	if blocked != nil {
		t.Cleanup(func() { require.NoError(t, blocked.release()) })
	}
	require.False(t, locked, "failed Close must retain the port range")

	second.closeErr = nil
	require.NoError(t, c.Close())
	require.Equal(t, int32(1), first.closeCount.Load())
	require.Equal(t, int32(2), second.closeCount.Load())
	require.Equal(t, int32(1), secondFS.closeCount.Load())
	require.Nil(t, c.testAdmission)
	contender, locked, err := tryAcquireClusterPortLease(base)
	require.NoError(t, err)
	if contender != nil {
		t.Cleanup(func() { require.NoError(t, contender.release()) })
	}
	require.True(t, locked, "successful retry must release the port range")
	require.NoError(t, contender.release())
}

func TestNonTestingOperatorClosesFSOnServiceError(t *testing.T) {
	closeErr := errors.New("service close failed")
	fs := &closeTrackingFileService{}
	op := &operator{state: started}
	op.reset.svc = &closeTrackingService{closeErr: closeErr}
	op.reset.fs = fs
	require.ErrorIs(t, op.Close(), closeErr)
	require.Equal(t, int32(1), fs.closeCount.Load())
	require.Nil(t, op.reset.fs)
}

func TestRollbackNewServicesKeepsRunningCluster(t *testing.T) {
	existingService := &closeTrackingService{}
	existingOp := &operator{state: started}
	existingOp.reset.svc = existingService

	newStopper := stopper.NewStopper("rollback-new-cn")
	newTaskStopped := make(chan struct{})
	require.NoError(t, newStopper.RunTask(func(ctx context.Context) {
		<-ctx.Done()
		close(newTaskStopped)
	}))
	newOp := &operator{serviceType: metadata.ServiceType_CN}
	newOp.reset.stopper = newStopper

	c := &cluster{
		state:    started,
		files:    []string{"existing.toml", "new.toml"},
		services: []*operator{existingOp, newOp},
	}
	c.options.cn = 2

	require.NoError(t, c.rollbackNewServicesLocked(1, 1))
	require.Equal(t, started, c.state)
	require.Len(t, c.services, 1)
	require.Same(t, existingOp, c.services[0])
	require.Equal(t, []string{"existing.toml"}, c.files)
	require.Equal(t, 1, c.options.cn)
	require.Equal(t, int32(0), existingService.closeCount.Load())
	select {
	case <-newTaskStopped:
	default:
		t.Fatal("partially initialized new CN stopper was not stopped")
	}
}

func TestRollbackNewServicesDropsTopologyAfterCloseError(t *testing.T) {
	startErr := errors.New("start new CN")
	closeErr := errors.New("close new CN")
	newService := &closeTrackingService{closeErr: closeErr}
	clusterValue, err := NewCluster(WithCNCount(1))
	if clusterValue != nil {
		t.Cleanup(func() { require.NoError(t, clusterValue.Close()) })
	}
	require.NoError(t, err)
	c := clusterValue.(*cluster)
	c.state = started
	servicesBefore := append([]*operator(nil), c.services...)
	filesBefore := append([]string(nil), c.files...)
	c.startFn = func(op *operator) error {
		require.Equal(t, metadata.ServiceType_CN, op.serviceType)
		op.state = started
		op.reset.svc = newService
		return startErr
	}

	err = c.StartNewCNService(1)
	require.ErrorIs(t, err, startErr)
	require.ErrorIs(t, err, closeErr)
	require.Equal(t, started, c.state)
	require.Equal(t, servicesBefore, c.services)
	require.Equal(t, filesBefore, c.files)
	require.Equal(t, 1, c.options.cn)
	require.Len(t, c.pendingCleanup, 1)
	_, err = c.GetCNService(1)
	require.Error(t, err)

	err = c.StartNewCNService(1)
	require.ErrorIs(t, err, closeErr)
	require.Equal(t, servicesBefore, c.services)
	require.Equal(t, filesBefore, c.files)
	require.Equal(t, 1, c.options.cn)
	require.Len(t, c.pendingCleanup, 1)

	newService.closeErr = nil
	require.NoError(t, c.StartNewCNService(0))
	require.Empty(t, c.pendingCleanup)
	require.NoError(t, c.Close())
	require.Equal(t, int32(3), newService.closeCount.Load())
}
