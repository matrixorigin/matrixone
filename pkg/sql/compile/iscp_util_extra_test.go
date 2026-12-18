// Copyright 2024 Matrix Origin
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

package compile

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type iscpDrainTestQueryClient struct {
	mu          sync.Mutex
	serviceID   string
	requests    []*query.Request
	addresses   []string
	err         error
	errSequence []error
	sendFunc    func(context.Context, string, *query.Request) error
}

func (q *iscpDrainTestQueryClient) ServiceID() string {
	return q.serviceID
}

func (q *iscpDrainTestQueryClient) SendMessage(ctx context.Context, address string, req *query.Request) (*query.Response, error) {
	q.mu.Lock()
	q.requests = append(q.requests, req)
	q.addresses = append(q.addresses, address)
	sendFunc := q.sendFunc
	var sequenceErr error
	if len(q.errSequence) > 0 {
		sequenceErr = q.errSequence[0]
		q.errSequence = q.errSequence[1:]
	}
	err := q.err
	q.mu.Unlock()

	if sendFunc != nil {
		if err := sendFunc(ctx, address, req); err != nil {
			return nil, err
		}
	}
	if sequenceErr != nil {
		return nil, sequenceErr
	}
	if err != nil {
		return nil, err
	}
	return &query.Response{CmdMethod: req.CmdMethod}, nil
}

func (q *iscpDrainTestQueryClient) NewRequest(method query.CmdMethod) *query.Request {
	return &query.Request{CmdMethod: method}
}

func (q *iscpDrainTestQueryClient) Release(*query.Response) {}

func (q *iscpDrainTestQueryClient) Close() error {
	return nil
}

func TestCoverage_genCdcTaskJobID(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"simple index name", "idx1", "index_idx1"},
		{"empty string", "", "index_"},
		{"complex name", "my_hnsw_index_123", "index_my_hnsw_index_123"},
		{"with special chars", "idx-test.1", "index_idx-test.1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := genCdcTaskJobID(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestCoverage_getSinkerTypeFromAlgo(t *testing.T) {
	t.Run("hnsw returns IndexSync", func(t *testing.T) {
		result := getSinkerTypeFromAlgo("hnsw")
		assert.Equal(t, int8(iscp.ConsumerType_IndexSync), result)
	})

	t.Run("ivfflat returns IndexSync", func(t *testing.T) {
		result := getSinkerTypeFromAlgo("ivfflat")
		assert.Equal(t, int8(iscp.ConsumerType_IndexSync), result)
	})

	t.Run("fulltext returns IndexSync", func(t *testing.T) {
		result := getSinkerTypeFromAlgo("fulltext")
		assert.Equal(t, int8(iscp.ConsumerType_IndexSync), result)
	})

	t.Run("invalid algo panics", func(t *testing.T) {
		assert.Panics(t, func() {
			getSinkerTypeFromAlgo("invalid_algo")
		})
	})
}

func TestCoverage_checkValidIndexUpdateByIndexdef(t *testing.T) {
	t.Run("ivfflat with table exist returns true", func(t *testing.T) {
		idx := &plan.IndexDef{
			TableExist: true,
			IndexAlgo:  "ivfflat",
		}
		valid, err := checkValidIndexUpdateByIndexdef(idx)
		require.Nil(t, err)
		assert.True(t, valid)
	})

	t.Run("ivfflat without table exist returns false", func(t *testing.T) {
		idx := &plan.IndexDef{
			TableExist: false,
			IndexAlgo:  "ivfflat",
		}
		valid, err := checkValidIndexUpdateByIndexdef(idx)
		require.Nil(t, err)
		assert.False(t, valid)
	})

	t.Run("hnsw returns false", func(t *testing.T) {
		idx := &plan.IndexDef{
			TableExist: true,
			IndexAlgo:  "hnsw",
		}
		valid, err := checkValidIndexUpdateByIndexdef(idx)
		require.Nil(t, err)
		assert.False(t, valid)
	})

	t.Run("fulltext returns false", func(t *testing.T) {
		idx := &plan.IndexDef{
			TableExist: true,
			IndexAlgo:  "fulltext",
		}
		valid, err := checkValidIndexUpdateByIndexdef(idx)
		require.Nil(t, err)
		assert.False(t, valid)
	})

	t.Run("empty algo returns false", func(t *testing.T) {
		idx := &plan.IndexDef{
			TableExist: true,
			IndexAlgo:  "",
		}
		valid, err := checkValidIndexUpdateByIndexdef(idx)
		require.Nil(t, err)
		assert.False(t, valid)
	})
}

func TestCoverage_checkValidIndexCdcByIndexdef_HNSW(t *testing.T) {
	// HNSW always returns true when TableExist is true
	idx := &plan.IndexDef{
		TableExist:      true,
		IndexAlgo:       "hnsw",
		IndexAlgoParams: `{}`,
	}
	valid, err := checkValidIndexCdcByIndexdef(idx)
	require.Nil(t, err)
	assert.True(t, valid)
}

func TestCoverage_checkValidIndexCdcByIndexdef_NonExistTable(t *testing.T) {
	idx := &plan.IndexDef{
		TableExist:      false,
		IndexAlgo:       "hnsw",
		IndexAlgoParams: `{}`,
	}
	valid, err := checkValidIndexCdcByIndexdef(idx)
	require.Nil(t, err)
	assert.False(t, valid)
}

func TestCoverage_checkValidIndexCdcByIndexdef_Fulltext(t *testing.T) {
	t.Run("fulltext async true", func(t *testing.T) {
		idx := &plan.IndexDef{
			TableExist:      true,
			IndexAlgo:       "fulltext",
			IndexAlgoParams: `{"async":"true"}`,
		}
		valid, err := checkValidIndexCdcByIndexdef(idx)
		require.Nil(t, err)
		assert.True(t, valid)
	})

	t.Run("fulltext async false", func(t *testing.T) {
		idx := &plan.IndexDef{
			TableExist:      true,
			IndexAlgo:       "fulltext",
			IndexAlgoParams: `{"async":"false"}`,
		}
		valid, err := checkValidIndexCdcByIndexdef(idx)
		require.Nil(t, err)
		assert.False(t, valid)
	})
}

func TestCoverage_checkValidIndexCdcByIndexdef_RegularIndex(t *testing.T) {
	// Non-vector index should return false
	idx := &plan.IndexDef{
		TableExist: true,
		IndexAlgo:  "",
	}
	valid, err := checkValidIndexCdcByIndexdef(idx)
	require.Nil(t, err)
	assert.False(t, valid)
}

func TestCoverage_checkValidIndexCdc_NotFound(t *testing.T) {
	tbldef := &plan.TableDef{
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "a",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{}`,
			},
		},
	}
	// Looking for non-existent index name
	valid, err := checkValidIndexCdc(tbldef, "nonexistent")
	require.Nil(t, err)
	assert.False(t, valid)
}

func TestCoverage_checkValidIndexCdc_EmptyIndexes(t *testing.T) {
	tbldef := &plan.TableDef{
		Indexes: []*plan.IndexDef{},
	}
	valid, err := checkValidIndexCdc(tbldef, "a")
	require.Nil(t, err)
	assert.False(t, valid)
}

func TestCoverage_checkValidIndexCdc_MatchButInvalid(t *testing.T) {
	// Index found but it's not a valid CDC index (regular btree)
	tbldef := &plan.TableDef{
		Indexes: []*plan.IndexDef{
			{
				TableExist: true,
				IndexName:  "idx1",
				IndexAlgo:  "",
			},
		},
	}
	valid, err := checkValidIndexCdc(tbldef, "idx1")
	require.Nil(t, err)
	assert.False(t, valid)
}

func TestCoverage_CreateIndexCdcTask_SkipForPublication(t *testing.T) {
	iscpRegisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, spec *iscp.JobSpec, job *iscp.JobID, startFromNow bool) (bool, error) {
		t.Fatal("should not be called for publication table")
		return false, nil
	}
	isTableInCCPRFunc = mockIsTableInCCPRFalse
	defer func() {
		iscpRegisterJobFunc = iscp.RegisterJob
		isTableInCCPRFunc = isTableInCCPRImpl
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	// Create table def with from_publication property
	td := &plan.TableDef{
		Defs: []*plan.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{Key: "from_publication", Value: "true"},
						},
					},
				},
			},
		},
	}

	err := CreateIndexCdcTask(c, "db", "tbl", 1, "idx1", 0, true, "", td)
	require.Nil(t, err)
}

func TestCoverage_CreateIndexCdcTask_SkipForCCPR(t *testing.T) {
	registerCalled := false
	iscpRegisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, spec *iscp.JobSpec, job *iscp.JobID, startFromNow bool) (bool, error) {
		registerCalled = true
		return true, nil
	}
	isTableInCCPRFunc = func(c *Compile, tableid uint64) bool {
		return true // Table is in CCPR
	}
	defer func() {
		iscpRegisterJobFunc = iscp.RegisterJob
		isTableInCCPRFunc = isTableInCCPRImpl
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	err := CreateIndexCdcTask(c, "db", "tbl", 1, "idx1", 0, true, "", nil)
	require.Nil(t, err)
	assert.False(t, registerCalled, "register should not be called for CCPR table")
}

func TestCoverage_CreateIndexCdcTask_AlreadyExists(t *testing.T) {
	iscpRegisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, spec *iscp.JobSpec, job *iscp.JobID, startFromNow bool) (bool, error) {
		return false, nil // ok=false means already exists
	}
	isTableInCCPRFunc = mockIsTableInCCPRFalse
	defer func() {
		iscpRegisterJobFunc = iscp.RegisterJob
		isTableInCCPRFunc = isTableInCCPRImpl
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	err := CreateIndexCdcTask(c, "db", "tbl", 1, "idx1", 0, true, "", nil)
	require.Nil(t, err)
}

func TestCoverage_DropIndexCdcTask_InvalidIndex(t *testing.T) {
	iscpUnregisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, job *iscp.JobID) (bool, error) {
		t.Fatal("should not be called for invalid index")
		return false, nil
	}
	defer func() {
		iscpUnregisterJobFunc = iscp.UnregisterJob
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	// Regular (non-CDC) index
	tbldef := &plan.TableDef{
		Indexes: []*plan.IndexDef{
			{
				TableExist: true,
				IndexName:  "regular_idx",
				IndexAlgo:  "",
			},
		},
	}
	err := DropIndexCdcTask(c, tbldef, "db", "tbl", "regular_idx")
	require.Nil(t, err)
}

func TestDrainIndexCdcTaskConsumerFencesRuntimeJob(t *testing.T) {
	exec := &iscp.ISCPTaskExecutor{}
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return exec, true
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	err := DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1")

	require.NoError(t, err)
	require.True(t, exec.IsJobFenced(iscp.NewJobRuntimeKey(0, 42, "index_idx1", 7)))
}

func TestDrainIndexCdcTaskConsumerRoutesToRunnerExecutor(t *testing.T) {
	runnerExec := &iscp.ISCPTaskExecutor{}
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		if cnUUID == "runner-cn" {
			return runnerExec, true
		}
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	require.True(t, runnerExec.IsJobFenced(iscp.NewJobRuntimeKey(0, 42, "index_idx1", 7)))
}

func TestDrainIndexCdcTaskConsumerNoRunnerExecutorFailsClosed(t *testing.T) {
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.ErrorContains(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"), "cannot confirm ISCP consumer quiescence on CN runner-cn")
}

type iscpDiscoveryCluster struct {
	schedulerTestCluster
	refreshes []bool
}

func (c *iscpDiscoveryCluster) ForceRefresh(sync bool) {
	c.refreshes = append(c.refreshes, sync)
}

func TestISCPQueryAddressRefreshOnlyOnMissingRunner(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	old, exists := rt.GetGlobalVariables(moruntime.ClusterService)
	cluster := &iscpDiscoveryCluster{}
	rt.SetGlobalVariables(moruntime.ClusterService, cluster)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.ClusterService, old)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.ClusterService, cluster)
		}
	})
	addr, err := getCNQueryAddress(t.Context(), proc.GetService(), "runner")
	require.NoError(t, err)
	require.Empty(t, addr)
	require.Equal(t, []bool{false}, cluster.refreshes)
	cluster.cns = []metadata.CNService{{ServiceID: "runner", QueryAddress: "runner:18101"}}
	addr, err = getCNQueryAddress(t.Context(), proc.GetService(), "runner")
	require.NoError(t, err)
	require.Equal(t, "runner:18101", addr)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = getCNQueryAddress(ctx, proc.GetService(), "runner")
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, cluster.refreshes, 1)
}

func TestDrainIndexCdcTaskConsumerDrainsPendingRunnerBeforeHandoff(t *testing.T) {
	oldTimeout, oldInterval := iscpDrainReadyTimeout, iscpDrainRetryInterval
	iscpDrainReadyTimeout, iscpDrainRetryInterval = time.Second, time.Millisecond
	defer func() {
		iscpDrainReadyTimeout, iscpDrainRetryInterval = oldTimeout, oldInterval
	}()

	var runnerCalls, addressCalls int
	ctrl := gomock.NewController(t)
	ddlTxn := mock_frontend.NewMockTxnOperator(ctrl)
	var commitStart client.TxnEventCallback
	ddlTxn.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Times(1)
	ddlTxn.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).Times(1)
	ddlTxn.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			commitStart = cb
		},
	).Times(1)
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(ctx context.Context, _ string, txn client.TxnOperator) (string, error) {
		require.Nil(t, txn, "runner discovery must use a fresh internal transaction")
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline, "runner discovery must use the readiness context")
		runnerCalls++
		if runnerCalls == 1 {
			return "runner-a", nil
		}
		return "runner-b", nil
	}
	iscpLookupJobLogFunc = func(_ context.Context, _ string, txn client.TxnOperator, _ *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		require.Same(t, ddlTxn, txn, "job-log lookup must remain in the DDL transaction")
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(ctx context.Context, _ string, runnerCN string) (string, error) {
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline, "address discovery must use the readiness context")
		addressCalls++
		if addressCalls == 1 {
			require.Equal(t, "runner-a", runnerCN)
			return "", nil
		}
		return runnerCN + ":18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = ddlTxn
	// The task row has moved to B by the second lookup. A still has a live
	// consumer, even after its address appears and the first RPC asks to retry.
	exec := &iscp.ISCPTaskExecutor{}
	key := iscp.NewJobRuntimeKey(0, 42, "index_idx1", 7)
	consumer, cancel := context.WithCancel(t.Context())
	handle, ok := exec.RegisterRunningConsumer(key, 7, 1, cancel, nil)
	require.True(t, ok)
	exited := make(chan struct{})
	go func() {
		<-consumer.Done()
		exec.UnregisterRunningConsumer(handle)
		close(exited)
	}()
	defer func() { cancel(); <-exited }()
	attempts := 0
	qc := &iscpDrainTestQueryClient{
		serviceID: "ddl-cn",
		sendFunc: func(ctx context.Context, address string, req *query.Request) error {
			r := req.ISCPDrainConsumerRequest
			if address != "runner-a:18101" || r.RenewFenceOnly || r.RemoveFenceOnly {
				return nil
			}
			attempts++
			if attempts == 1 {
				return moerr.NewRetryForCNRollingRestart()
			}
			return exec.CancelAndDrainJobConsumer(ctx, r.AccountID, r.TableID, r.JobName, r.JobID)
		},
	}
	c.proc.Base.QueryClient = qc
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{"async":"true"}`,
		}},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	require.ErrorIs(t, consumer.Err(), context.Canceled)
	require.True(t, exec.IsJobFenced(key))
	require.Equal(t, 3, runnerCalls)
	require.Equal(t, []string{"runner-a:18101", "runner-a:18101", "runner-b:18101"}, qc.addresses)
	require.Len(t, qc.requests, 3)
	require.NotNil(t, commitStart.Func)
	require.NoError(t, commitStart.Func(context.Background(), ddlTxn, client.TxnEvent{}, nil))
}

func TestDrainIndexCdcTaskConsumerFencesRunnerChangeAfterSuccessfulDrain(t *testing.T) {
	oldTimeout := iscpDrainReadyTimeout
	iscpDrainReadyTimeout = time.Second
	defer func() {
		iscpDrainReadyTimeout = oldTimeout
	}()

	ctrl := gomock.NewController(t)
	ddlTxn := mock_frontend.NewMockTxnOperator(ctrl)
	var rollbackCleanup client.TxnEventCallback
	ddlTxn.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Times(1)
	ddlTxn.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			rollbackCleanup = cb
		},
	).Times(1)
	ddlTxn.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).Times(1)

	runners := []string{"runner-a", "runner-b", "runner-b"}
	var runnerCalls int
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(ctx context.Context, _ string, txn client.TxnOperator) (string, error) {
		require.Nil(t, txn)
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline)
		runner := runners[runnerCalls]
		runnerCalls++
		return runner, nil
	}
	iscpLookupJobLogFunc = func(_ context.Context, _ string, txn client.TxnOperator, _ *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		require.Same(t, ddlTxn, txn)
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(_ context.Context, _ string, runnerCN string) (string, error) {
		return runnerCN + ":18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = ddlTxn
	qc := &iscpDrainTestQueryClient{serviceID: "ddl-cn"}
	c.proc.Base.QueryClient = qc
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{"async":"true"}`,
		}},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	require.Equal(t, len(runners), runnerCalls)
	require.Equal(t, []string{"runner-a:18101", "runner-b:18101"}, qc.addresses)
	require.Len(t, qc.requests, 2)
	require.NotNil(t, rollbackCleanup.Func)

	require.NoError(t, rollbackCleanup.Func(
		context.Background(),
		ddlTxn,
		client.TxnEvent{CostEvent: true},
		nil,
	))
	require.Len(t, qc.addresses, 4)
	require.Equal(t, []string{"runner-a:18101", "runner-b:18101"}, qc.addresses[:2])
	require.ElementsMatch(t, []string{"runner-a:18101", "runner-b:18101"}, qc.addresses[2:])
	require.Len(t, qc.requests, 4)
	require.False(t, qc.requests[0].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.False(t, qc.requests[1].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.True(t, qc.requests[2].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.True(t, qc.requests[3].ISCPDrainConsumerRequest.RemoveFenceOnly)
}

func TestDrainIndexCdcTaskConsumerStartsLeaseBeforeSecondRunnerDrainCompletes(t *testing.T) {
	require.True(t, fault.Enable())
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(
		context.Background(),
		objectio.FJ_ISCPCancelRollbackFenceTTL,
		":::",
		"echo",
		1,
		"",
		false,
	))
	defer func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_ISCPCancelRollbackFenceTTL)
	}()

	ctrl := gomock.NewController(t)
	ddlTxn := mock_frontend.NewMockTxnOperator(ctrl)
	var commitStart client.TxnEventCallback
	ddlTxn.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Times(1)
	ddlTxn.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).Times(1)
	ddlTxn.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			commitStart = cb
		},
	).Times(1)

	runners := []string{"runner-a", "runner-b", "runner-b"}
	var runnerCalls int
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		runner := runners[runnerCalls]
		runnerCalls++
		return runner, nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(_ context.Context, _ string, runnerCN string) (string, error) {
		return runnerCN + ":18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	firstRenewed := make(chan struct{})
	var renewOnce sync.Once
	qc := &iscpDrainTestQueryClient{
		serviceID: "ddl-cn",
		sendFunc: func(ctx context.Context, address string, req *query.Request) error {
			r := req.ISCPDrainConsumerRequest
			if address == "runner-a:18101" && r.RenewFenceOnly {
				renewOnce.Do(func() {
					close(firstRenewed)
				})
				return nil
			}
			if address == "runner-b:18101" && !r.RemoveFenceOnly && !r.RenewFenceOnly {
				select {
				case <-firstRenewed:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		},
	}

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = ddlTxn
	c.proc.Base.QueryClient = qc
	outerCtx, cancel := context.WithTimeout(c.proc.Ctx, 3*time.Second)
	defer cancel()
	c.proc.Ctx = outerCtx
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{"async":"true"}`,
		}},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	require.NotNil(t, commitStart.Func)
	require.NoError(t, commitStart.Func(context.Background(), ddlTxn, client.TxnEvent{}, nil))
	require.NoError(t, outerCtx.Err())
	require.Equal(t, len(runners), runnerCalls)
}

func TestDrainIndexCdcTaskConsumerCleansFencesWhenNewRunnerDrainFails(t *testing.T) {
	oldTimeout := iscpDrainReadyTimeout
	iscpDrainReadyTimeout = time.Second
	defer func() {
		iscpDrainReadyTimeout = oldTimeout
	}()

	runners := []string{"runner-a", "runner-b"}
	var runnerCalls int
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		runner := runners[runnerCalls]
		runnerCalls++
		return runner, nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(_ context.Context, _ string, runnerCN string) (string, error) {
		return runnerCN + ":18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	drainErr := moerr.NewInternalErrorNoCtx("runner-b drain failed")
	qc := &iscpDrainTestQueryClient{
		serviceID:   "ddl-cn",
		errSequence: []error{nil, drainErr, nil, nil},
	}
	c.proc.Base.QueryClient = qc
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{"async":"true"}`,
		}},
	}

	err := DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1")
	require.ErrorContains(t, err, drainErr.Error())
	require.Equal(t, len(runners), runnerCalls)
	require.Len(t, qc.addresses, 4)
	require.Equal(t, []string{"runner-a:18101", "runner-b:18101"}, qc.addresses[:2])
	require.ElementsMatch(t, []string{"runner-a:18101", "runner-b:18101"}, qc.addresses[2:])
	require.Len(t, qc.requests, 4)
	require.False(t, qc.requests[0].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.False(t, qc.requests[1].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.True(t, qc.requests[2].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.True(t, qc.requests[3].ISCPDrainConsumerRequest.RemoveFenceOnly)
}

func TestISCPDrainTargetFenceOperationsDoNotSerializeTargets(t *testing.T) {
	tests := []struct {
		name          string
		removeOnly    bool
		renewOnly     bool
		errorContains string
		operation     func(context.Context, []iscpDrainTarget) error
	}{
		{
			name:          "remove",
			removeOnly:    true,
			errorContains: "remove ISCP fence on runner runner-a",
			operation: func(ctx context.Context, targets []iscpDrainTarget) error {
				return removeISCPDrainTargetFences(ctx, targets, 0, 42, "index_idx1", 7)
			},
		},
		{
			name:          "renew",
			renewOnly:     true,
			errorContains: "renew ISCP fence on runner runner-a",
			operation: func(ctx context.Context, targets []iscpDrainTarget) error {
				return renewISCPDrainTargetFences(ctx, targets, 0, 42, "index_idx1", 7)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			firstStarted := make(chan struct{})
			secondCompleted := make(chan struct{})
			qc := &iscpDrainTestQueryClient{
				serviceID: "ddl-cn",
				sendFunc: func(ctx context.Context, address string, req *query.Request) error {
					r := req.ISCPDrainConsumerRequest
					if r == nil || r.RemoveFenceOnly != test.removeOnly || r.RenewFenceOnly != test.renewOnly {
						return moerr.NewInternalErrorNoCtx("unexpected fence request")
					}
					switch address {
					case "runner-a:18101":
						close(firstStarted)
						<-ctx.Done()
						return ctx.Err()
					case "runner-b:18101":
						select {
						case <-firstStarted:
						case <-ctx.Done():
							return ctx.Err()
						}
						if err := ctx.Err(); err != nil {
							return err
						}
						close(secondCompleted)
						return nil
					default:
						return moerr.NewInternalErrorf(ctx, "unexpected query address %s", address)
					}
				},
			}
			targets := []iscpDrainTarget{
				{runnerCN: "runner-a", qc: qc, queryAddress: "runner-a:18101"},
				{runnerCN: "runner-b", qc: qc, queryAddress: "runner-b:18101"},
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			resultC := make(chan error, 1)
			go func() {
				resultC <- test.operation(ctx, targets)
			}()
			select {
			case <-secondCompleted:
				cancel()
			case <-ctx.Done():
				<-resultC
				require.FailNow(t, "reachable second runner was serialized behind the blocked first runner")
			}

			err := <-resultC
			require.ErrorContains(t, err, test.errorContains)
			require.Len(t, qc.requests, 2)
			require.ElementsMatch(t, []string{"runner-a:18101", "runner-b:18101"}, qc.addresses)
		})
	}
}

func TestISCPJobFenceLeaseStopCancelsAndJoinsInFlightRenew(t *testing.T) {
	require.True(t, fault.Enable())
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(
		context.Background(),
		objectio.FJ_ISCPCancelRollbackFenceTTL,
		":::",
		"echo",
		1,
		"",
		false,
	))
	defer func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_ISCPCancelRollbackFenceTTL)
	}()

	renewStarted := make(chan struct{})
	lease := startISCPJobFenceLease(func(ctx context.Context) error {
		close(renewStarted)
		<-ctx.Done()
		return ctx.Err()
	})
	select {
	case <-renewStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("lease renewal did not start")
	}

	stopped := make(chan struct{})
	go func() {
		lease.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("lease stop did not cancel and join the in-flight renewal")
	}
	lease.Stop()
}

func TestDrainIndexCdcTaskConsumerRevalidatesAfterLongDrain(t *testing.T) {
	proc := testutil.NewProcess(t)
	synctest.Test(t, func(t *testing.T) {
		oldTimeout := iscpDrainReadyTimeout
		iscpDrainReadyTimeout = 20 * time.Millisecond
		defer func() {
			iscpDrainReadyTimeout = oldTimeout
		}()

		var firstReadyDone <-chan struct{}
		var runnerCalls int
		iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
			return nil, false
		}
		iscpGetTaskRunnerFunc = func(ctx context.Context, _ string, txn client.TxnOperator) (string, error) {
			require.Nil(t, txn)
			runnerCalls++
			switch runnerCalls {
			case 1:
				firstReadyDone = ctx.Done()
			case 2:
				require.NoError(t, ctx.Err(), "post-drain owner validation must use a new readiness generation")
			default:
				require.FailNow(t, "unexpected task-runner lookup")
			}
			return "runner-a", nil
		}
		iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
			return 0, 42, 7, true, true, nil
		}
		iscpGetCNQueryAddress = func(_ context.Context, _ string, runnerCN string) (string, error) {
			return runnerCN + ":18101", nil
		}
		defer func() {
			iscpGetExecutorFunc = iscp.GetExecutorRuntime
			iscpGetTaskRunnerFunc = iscp.GetTaskRunner
			iscpLookupJobLogFunc = iscp.LookupJobLog
			iscpGetCNQueryAddress = getCNQueryAddress
		}()

		c := &Compile{}
		c.proc = proc
		outerCtx, cancel := context.WithTimeout(c.proc.Ctx, 2*time.Second)
		defer cancel()
		c.proc.Ctx = outerCtx
		qc := &iscpDrainTestQueryClient{
			serviceID: "ddl-cn",
			sendFunc: func(ctx context.Context, _ string, req *query.Request) error {
				require.False(t, req.ISCPDrainConsumerRequest.RemoveFenceOnly)
				require.False(t, req.ISCPDrainConsumerRequest.RenewFenceOnly)
				require.NotNil(t, firstReadyDone)
				select {
				case <-firstReadyDone:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		}
		c.proc.Base.QueryClient = qc
		tbldef := &plan.TableDef{
			TblId: 42,
			Indexes: []*plan.IndexDef{{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			}},
		}

		require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
		require.NoError(t, outerCtx.Err())
		require.Equal(t, 2, runnerCalls)
		require.Equal(t, []string{"runner-a:18101"}, qc.addresses)
		require.Len(t, qc.requests, 1)
	})
}

func TestDrainIndexCdcTaskConsumerBoundsRunnerDiscovery(t *testing.T) {
	proc := testutil.NewProcess(t)
	synctest.Test(t, func(t *testing.T) {
		oldTimeout := iscpDrainReadyTimeout
		iscpDrainReadyTimeout = 20 * time.Millisecond
		defer func() {
			iscpDrainReadyTimeout = oldTimeout
		}()

		iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
			return 0, 42, 7, true, true, nil
		}
		iscpGetTaskRunnerFunc = func(ctx context.Context, _ string, txn client.TxnOperator) (string, error) {
			require.Nil(t, txn)
			<-ctx.Done()
			return "", ctx.Err()
		}
		defer func() {
			iscpLookupJobLogFunc = iscp.LookupJobLog
			iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		}()

		c := &Compile{}
		c.proc = proc
		outerCtx, cancel := context.WithTimeout(c.proc.Ctx, 2*time.Second)
		defer cancel()
		c.proc.Ctx = outerCtx
		tbldef := &plan.TableDef{
			TblId: 42,
			Indexes: []*plan.IndexDef{{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			}},
		}

		err := DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1")
		require.ErrorContains(t, err, "ISCP executor on task runner <unknown> did not become ready")
		require.NoError(t, outerCtx.Err(), "readiness deadline must fire before the statement deadline")
	})
}

func TestDrainIndexCdcTaskConsumerBoundsPersistentNotReady(t *testing.T) {
	testPersistentNotReady(t, false)
}

func TestDrainIndexCdcTaskConsumerBoundsMissingAddress(t *testing.T) {
	testPersistentNotReady(t, true)
}

func testPersistentNotReady(t *testing.T, missingAddress bool) {
	proc := testutil.NewProcess(t)
	synctest.Test(t, func(t *testing.T) {
		oldTimeout, oldInterval := iscpDrainReadyTimeout, iscpDrainRetryInterval
		iscpDrainReadyTimeout, iscpDrainRetryInterval = 30*time.Millisecond, time.Millisecond
		defer func() {
			iscpDrainReadyTimeout, iscpDrainRetryInterval = oldTimeout, oldInterval
		}()

		var runnerCalls, addressCalls int
		iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
			return nil, false
		}
		iscpGetTaskRunnerFunc = func(ctx context.Context, _ string, txn client.TxnOperator) (string, error) {
			require.Nil(t, txn)
			_, hasDeadline := ctx.Deadline()
			require.True(t, hasDeadline)
			runnerCalls++
			if runnerCalls > 1 {
				return "successor", nil
			}
			return "runner-cn", nil
		}
		iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
			return 0, 42, 7, true, true, nil
		}
		iscpGetCNQueryAddress = func(ctx context.Context, _ string, runner string) (string, error) {
			addressCalls++
			if runner == "successor" {
				return "successor:18101", nil
			}
			_, hasDeadline := ctx.Deadline()
			require.True(t, hasDeadline)
			if missingAddress {
				return "", nil
			}
			return "runner-cn:18101", nil
		}
		defer func() {
			iscpGetExecutorFunc = iscp.GetExecutorRuntime
			iscpGetTaskRunnerFunc = iscp.GetTaskRunner
			iscpLookupJobLogFunc = iscp.LookupJobLog
			iscpGetCNQueryAddress = getCNQueryAddress
		}()

		c := &Compile{}
		c.proc = proc
		outerCtx, cancel := context.WithTimeout(c.proc.Ctx, 2*time.Second)
		defer cancel()
		c.proc.Ctx = outerCtx
		qc := &iscpDrainTestQueryClient{
			serviceID: "ddl-cn",
			sendFunc: func(_ context.Context, address string, req *query.Request) error {
				if address == "runner-cn:18101" && !req.ISCPDrainConsumerRequest.RemoveFenceOnly {
					return moerr.NewRetryForCNRollingRestart()
				}
				return nil
			},
		}
		c.proc.Base.QueryClient = qc
		tbldef := &plan.TableDef{
			TblId: 42,
			Indexes: []*plan.IndexDef{{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			}},
		}

		err := DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1")
		require.ErrorContains(t, err, "ISCP executor on task runner runner-cn did not become ready")
		require.NoError(t, outerCtx.Err(), "readiness deadline must fire before the statement deadline")
		require.Equal(t, 1, runnerCalls)
		require.Greater(t, addressCalls, 1)
		if missingAddress {
			require.Empty(t, qc.requests)
			return
		}
		require.NotEmpty(t, qc.requests)
		var drainRequests int
		for _, req := range qc.requests {
			if !req.ISCPDrainConsumerRequest.RemoveFenceOnly &&
				!req.ISCPDrainConsumerRequest.RenewFenceOnly {
				drainRequests++
			}
		}
		// The readiness deadline can win after the last address lookup
		// but before dispatch. All earlier lookups must have sent a drain.
		require.Greater(t, drainRequests, 1)
		require.Contains(t, []int{0, 1}, addressCalls-drainRequests)
		require.True(t, qc.requests[len(qc.requests)-1].ISCPDrainConsumerRequest.RemoveFenceOnly)
		require.Len(t, qc.addresses, len(qc.requests))
	})
}

func TestDrainIndexCdcTaskConsumerRoutesToRemoteRunnerQueryService(t *testing.T) {
	require.True(t, fault.Enable())
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(
		context.Background(),
		objectio.FJ_ISCPCancelForceRemote,
		":::",
		"return",
		0,
		"",
		false,
	))
	defer func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_ISCPCancelForceRemote)
	}()

	localExec := &iscp.ISCPTaskExecutor{}
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return localExec, true
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(context.Context, string, string) (string, error) {
		return "runner-cn:18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	qc := &iscpDrainTestQueryClient{serviceID: "ddl-cn"}
	c.proc.Base.QueryClient = qc
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	require.Len(t, qc.requests, 1)
	req := qc.requests[0]
	require.Equal(t, query.CmdMethod_ISCPDrainConsumer, req.CmdMethod)
	require.NotNil(t, req.ISCPDrainConsumerRequest)
	require.Equal(t, uint32(0), req.ISCPDrainConsumerRequest.AccountID)
	require.Equal(t, uint64(42), req.ISCPDrainConsumerRequest.TableID)
	require.Equal(t, "index_idx1", req.ISCPDrainConsumerRequest.JobName)
	require.Equal(t, uint64(7), req.ISCPDrainConsumerRequest.JobID)
	require.False(t, req.ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.False(t, localExec.IsJobFenced(iscp.NewJobRuntimeKey(0, 42, "index_idx1", 7)))
}

func TestDrainIndexCdcTaskConsumerRemoteFenceCleanupOnStatementAbort(t *testing.T) {
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(context.Context, string, string) (string, error) {
		return "runner-cn:18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	var statementCleanup client.TxnEventCallback
	var rollbackCleanup client.TxnEventCallback
	var commitStart client.TxnEventCallback
	txnOp.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			statementCleanup = cb
		},
	).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			rollbackCleanup = cb
		},
	).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			commitStart = cb
		},
	).Times(1)

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = txnOp
	qc := &iscpDrainTestQueryClient{serviceID: "ddl-cn"}
	c.proc.Base.QueryClient = qc
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	require.NotNil(t, rollbackCleanup.Func)
	require.NotNil(t, commitStart.Func)
	require.True(t, statementCleanup.StatementScoped)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, statementCleanup.Func(canceledCtx, txnOp,
		client.TxnEvent{Txn: txn.TxnMeta{Status: txn.TxnStatus_Aborted}}, nil))

	require.Len(t, qc.requests, 2)
	require.False(t, qc.requests[0].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.True(t, qc.requests[1].ISCPDrainConsumerRequest.RemoveFenceOnly)
	require.NoError(t, rollbackCleanup.Func(context.Background(), txnOp,
		client.TxnEvent{CostEvent: true}, nil))
	require.Len(t, qc.requests, 2, "old transaction callback must not remove a later fence")
}

func TestDrainIndexCdcTaskConsumerRemoteRollbackCleanupIgnoresCanceledCallerContext(t *testing.T) {
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(context.Context, string, string) (string, error) {
		return "runner-cn:18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	var rollbackCleanup client.TxnEventCallback
	var commitStart client.TxnEventCallback
	txnOp.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			rollbackCleanup = cb
		},
	).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			commitStart = cb
		},
	).Times(1)

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = txnOp
	qc := &iscpDrainTestQueryClient{serviceID: "ddl-cn"}
	c.proc.Base.QueryClient = qc
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	require.NotNil(t, commitStart.Func)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, rollbackCleanup.Func(canceledCtx, txnOp, client.TxnEvent{CostEvent: true}, nil))

	require.Len(t, qc.requests, 2)
	require.True(t, qc.requests[1].ISCPDrainConsumerRequest.RemoveFenceOnly)
}

func TestDrainIndexCdcTaskConsumerRemoteQueryFailureFailsClosed(t *testing.T) {
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(context.Context, string, string) (string, error) {
		return "runner-cn:18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.QueryClient = &iscpDrainTestQueryClient{
		serviceID: "ddl-cn",
		err:       moerr.NewInternalErrorNoCtx("remote drain failed"),
	}
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.ErrorContains(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"), "remote drain failed")
}

func TestDrainIndexCdcTaskConsumerPreservesPrimaryMoErrAfterCleanup(t *testing.T) {
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(context.Context, string, string) (string, error) {
		return "runner-cn:18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.QueryClient = &iscpDrainTestQueryClient{
		serviceID: "ddl-cn",
		errSequence: []error{
			moerr.NewBackendClosedNoCtx(),
			moerr.NewInternalErrorNoCtx("cleanup failed"),
		},
	}
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{"async":"true"}`,
		}},
	}

	err := DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendClosed),
		"best-effort cleanup must not replace or wrap the transaction-classifying error")
}

func TestDrainIndexCdcTaskConsumerBoundsRollbackCleanupLatency(t *testing.T) {
	oldCleanupTimeout := iscpFenceCleanupTimeout
	iscpFenceCleanupTimeout = 20 * time.Millisecond
	defer func() {
		iscpFenceCleanupTimeout = oldCleanupTimeout
	}()

	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(context.Context, string, string) (string, error) {
		return "runner-cn:18101", nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()

	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	var rollbackCleanup client.TxnEventCallback
	txnOp.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			rollbackCleanup = cb
		},
	).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).Times(1)

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = txnOp
	c.proc.Base.QueryClient = &iscpDrainTestQueryClient{
		serviceID: "ddl-cn",
		sendFunc: func(ctx context.Context, _ string, req *query.Request) error {
			if req.ISCPDrainConsumerRequest.RemoveFenceOnly {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		},
	}
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{"async":"true"}`,
		}},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	start := time.Now()
	require.NoError(t, rollbackCleanup.Func(
		context.Background(),
		txnOp,
		client.TxnEvent{CostEvent: true},
		nil,
	))
	require.Less(t, time.Since(start), 200*time.Millisecond,
		"blackholed fence cleanup must not inherit the 30-minute fence TTL")
}

func TestDrainIndexCdcTaskConsumerRegistersRollbackFenceCleanup(t *testing.T) {
	exec := &iscp.ISCPTaskExecutor{}
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return exec, true
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	var statementCleanup client.TxnEventCallback
	var rollbackCleanup client.TxnEventCallback
	var commitStart client.TxnEventCallback
	txnOp.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			statementCleanup = cb
		},
	).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			rollbackCleanup = cb
		},
	).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			commitStart = cb
		},
	).Times(1)

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = txnOp
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	key := iscp.NewJobRuntimeKey(0, 42, "index_idx1", 7)
	require.True(t, exec.IsJobFenced(key))
	require.True(t, statementCleanup.StatementScoped)
	require.NotNil(t, rollbackCleanup.Func)
	require.NotNil(t, commitStart.Func)

	require.NoError(t, rollbackCleanup.Func(context.Background(), txnOp, client.TxnEvent{}, nil))
	require.True(t, exec.IsJobFenced(key))
	require.NoError(t, statementCleanup.Func(context.Background(), txnOp,
		client.TxnEvent{Txn: txn.TxnMeta{Status: txn.TxnStatus_Aborted}}, nil))
	require.False(t, exec.IsJobFenced(key))
	_, ok := exec.RegisterRunningConsumer(key, 7, 1, func() {}, nil)
	require.True(t, ok)
	exec.InstallJobFence(key, time.Minute)
	// The failed statement's transaction-level callback remains attached until
	// txn close. It must not remove a newer statement's fence for the same job.
	require.NoError(t, rollbackCleanup.Func(context.Background(), txnOp,
		client.TxnEvent{CostEvent: true}, nil))
	require.True(t, exec.IsJobFenced(key))
}

func TestDrainIndexCdcTaskConsumerRenewsFenceUntilCommitStarts(t *testing.T) {
	require.True(t, fault.Enable())
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(context.Background(), objectio.FJ_ISCPCancelRollbackFenceTTL, ":::", "echo", 1, "", false))
	defer func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_ISCPCancelRollbackFenceTTL)
	}()

	exec := &iscp.ISCPTaskExecutor{}
	iscpGetExecutorFunc = func(cnUUID string) (*iscp.ISCPTaskExecutor, bool) {
		return exec, true
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	defer func() {
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	var commitStart client.TxnEventCallback
	txnOp.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any()).Times(1)
	txnOp.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any()).DoAndReturn(
		func(_ client.EventType, cb client.TxnEventCallback) {
			commitStart = cb
		},
	).Times(1)

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	c.proc.Base.TxnOperator = txnOp
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.NoError(t, DrainIndexCdcTaskConsumer(c, tbldef, "db", "tbl", "idx1"))
	key := iscp.NewJobRuntimeKey(0, 42, "index_idx1", 7)
	defer exec.RemoveJobFence(key)
	require.NotNil(t, commitStart.Func)
	require.True(t, exec.IsJobFenced(key))

	time.Sleep(1500 * time.Millisecond)
	require.True(t, exec.IsJobFenced(key))

	require.NoError(t, commitStart.Func(context.Background(), txnOp, client.TxnEvent{}, nil))
	require.Eventually(t, func() bool {
		return !exec.IsJobFenced(key)
	}, 1500*time.Millisecond, 50*time.Millisecond)
}

func TestCoverage_DropAllIndexCdcTasks_DuplicateNames(t *testing.T) {
	dropCount := 0
	iscpUnregisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, job *iscp.JobID) (bool, error) {
		dropCount++
		return true, nil
	}
	exec := &iscp.ISCPTaskExecutor{}
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return exec, true
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, uint64(dropCount), true, true, nil
	}
	defer func() {
		iscpUnregisterJobFunc = iscp.UnregisterJob
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	// Table with duplicate index names - should only drop once
	tbldef := &plan.TableDef{
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{}`,
			},
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{}`,
			},
		},
	}
	err := DropAllIndexCdcTasks(c, tbldef, "db", "tbl")
	require.Nil(t, err)
	assert.Equal(t, 1, dropCount, "duplicate index names should be deduplicated")
}

func TestDropAllIndexCdcTasksNoRunnerExecutorFailsAfterUnregister(t *testing.T) {
	dropCount := 0
	iscpUnregisterJobFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (bool, error) {
		dropCount++
		return true, nil
	}
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return nil, false
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 1, true, true, nil
	}
	defer func() {
		iscpUnregisterJobFunc = iscp.UnregisterJob
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)
	tbldef := &plan.TableDef{
		TblId: 42,
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "idx1",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}

	require.ErrorContains(t, DropAllIndexCdcTasks(c, tbldef, "db", "tbl"), "cannot confirm ISCP consumer quiescence on CN runner-cn")
	require.Equal(t, 1, dropCount)
}

func TestCoverage_DropAllIndexCdcTasks_MixedIndexes(t *testing.T) {
	dropCount := 0
	iscpUnregisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, job *iscp.JobID) (bool, error) {
		dropCount++
		return true, nil
	}
	exec := &iscp.ISCPTaskExecutor{}
	iscpGetExecutorFunc = func(string) (*iscp.ISCPTaskExecutor, bool) {
		return exec, true
	}
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return "runner-cn", nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, uint64(dropCount), true, true, nil
	}
	defer func() {
		iscpUnregisterJobFunc = iscp.UnregisterJob
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	tbldef := &plan.TableDef{
		Indexes: []*plan.IndexDef{
			{
				TableExist:      true,
				IndexName:       "hnsw_idx",
				IndexAlgo:       "hnsw",
				IndexAlgoParams: `{}`,
			},
			{
				TableExist: true,
				IndexName:  "regular_idx",
				IndexAlgo:  "",
			},
			{
				TableExist:      true,
				IndexName:       "ivf_idx",
				IndexAlgo:       "ivfflat",
				IndexAlgoParams: `{"async":"true"}`,
			},
		},
	}
	err := DropAllIndexCdcTasks(c, tbldef, "db", "tbl")
	require.Nil(t, err)
	assert.Equal(t, 2, dropCount, "should only drop hnsw and ivfflat indexes")
}

func TestCoverage_CreateAllIndexCdcTasks_DuplicateNames(t *testing.T) {
	createCount := 0
	iscpRegisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, spec *iscp.JobSpec, job *iscp.JobID, startFromNow bool) (bool, error) {
		createCount++
		return true, nil
	}
	isTableInCCPRFunc = mockIsTableInCCPRFalse
	defer func() {
		iscpRegisterJobFunc = iscp.RegisterJob
		isTableInCCPRFunc = isTableInCCPRImpl
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	indexes := []*plan.IndexDef{
		{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{}`,
		},
		{
			TableExist:      true,
			IndexName:       "idx1",
			IndexAlgo:       "hnsw",
			IndexAlgoParams: `{}`,
		},
	}
	err := CreateAllIndexCdcTasks(c, indexes, "db", "tbl", 1, false, nil)
	require.Nil(t, err)
	assert.Equal(t, 1, createCount, "duplicate index names should be deduplicated")
}

func TestCoverage_CreateAllIndexCdcTasks_NoValidIndexes(t *testing.T) {
	iscpRegisterJobFunc = func(ctx context.Context, cnUUID string, txn client.TxnOperator, spec *iscp.JobSpec, job *iscp.JobID, startFromNow bool) (bool, error) {
		t.Fatal("should not be called when no valid indexes")
		return false, nil
	}
	isTableInCCPRFunc = mockIsTableInCCPRFalse
	defer func() {
		iscpRegisterJobFunc = iscp.RegisterJob
		isTableInCCPRFunc = isTableInCCPRImpl
	}()

	c := &Compile{}
	c.proc = testutil.NewProcess(t)

	indexes := []*plan.IndexDef{
		{
			TableExist: true,
			IndexName:  "regular_idx",
			IndexAlgo:  "",
		},
	}
	err := CreateAllIndexCdcTasks(c, indexes, "db", "tbl", 1, false, nil)
	require.Nil(t, err)
}

func TestDrainIndexCdcTaskConsumerDrainsReplacementOnSameCN(t *testing.T) {
	const cn = "iscp-drain-replacement"
	key := iscp.NewJobRuntimeKey(0, 42, "index_idx1", 7)
	first, err := iscp.NewISCPTaskExecutor(t.Context(), nil, nil, cn, nil, nil)
	require.NoError(t, err)
	second, err := iscp.NewISCPTaskExecutor(t.Context(), nil, nil, cn, nil, nil)
	require.NoError(t, err)
	defer func() {
		iscp.RemoveCNJobFence(cn, key)
		iscp.UnregisterExecutorRuntime(cn, first)
		iscp.UnregisterExecutorRuntime(cn, second)
	}()
	oldInterval := iscpDrainRetryInterval
	iscpDrainRetryInterval = time.Millisecond
	defer func() {
		iscpDrainRetryInterval = oldInterval
		iscpGetExecutorFunc = iscp.GetExecutorRuntime
		iscpGetTaskRunnerFunc = iscp.GetTaskRunner
		iscpLookupJobLogFunc = iscp.LookupJobLog
		iscpGetCNQueryAddress = getCNQueryAddress
	}()
	iscpGetTaskRunnerFunc = func(context.Context, string, client.TxnOperator) (string, error) {
		return cn, nil
	}
	iscpLookupJobLogFunc = func(context.Context, string, client.TxnOperator, *iscp.JobID) (uint32, uint64, uint64, bool, bool, error) {
		return 0, 42, 7, true, true, nil
	}
	iscpGetCNQueryAddress = func(context.Context, string, string) (string, error) {
		iscp.RegisterExecutorRuntime(cn, first)
		return "", nil
	}
	consumer, cancel := context.WithCancel(t.Context())
	defer cancel()
	replaced := false
	iscpGetExecutorFunc = func(id string) (*iscp.ISCPTaskExecutor, bool) {
		captured, ok := iscp.GetExecutorRuntime(id)
		if captured == first && !replaced {
			// After the address miss, the lookup finds E1, but E2 takes the
			// same claim and admits a consumer before the caller uses E1.
			replaced = true
			iscp.UnregisterExecutorRuntime(cn, first)
			iscp.RegisterExecutorRuntime(cn, second)
			h, admitted := second.RegisterRunningConsumer(key, 7, 1, cancel, nil)
			require.True(t, admitted)
			exited := make(chan struct{})
			go func() {
				defer close(exited)
				<-consumer.Done()
				second.UnregisterRunningConsumer(h)
			}()
			t.Cleanup(func() { cancel(); <-exited })
		}
		return captured, ok
	}

	proc := testutil.NewProcess(t)
	op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
	var closed client.TxnEventCallback
	op.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).Do(func(_ client.EventType, cb client.TxnEventCallback) { closed = cb })
	op.EXPECT().AppendEventCallback(client.RollbackEvent, gomock.Any())
	op.EXPECT().AppendEventCallback(client.CommitEvent, gomock.Any())
	proc.Base.TxnOperator = op
	qc := &iscpDrainTestQueryClient{}
	proc.Base.QueryClient = qc
	tbl := &plan.TableDef{TblId: 42, Indexes: []*plan.IndexDef{{
		TableExist: true, IndexName: "idx1", IndexAlgo: "hnsw", IndexAlgoParams: `{"async":"true"}`,
	}}}
	require.NoError(t, DrainIndexCdcTaskConsumer(&Compile{proc: proc}, tbl, "db", "tbl", "idx1"))
	require.True(t, replaced)
	require.Empty(t, qc.requests)
	require.ErrorIs(t, consumer.Err(), context.Canceled)
	require.True(t, second.IsJobFenced(key))
	require.True(t, first.RenewJobFence(key, time.Minute))
	require.NoError(t, closed.Func(t.Context(), op, client.TxnEvent{Txn: txn.TxnMeta{Status: txn.TxnStatus_Aborted}}, nil))
	require.False(t, second.IsJobFenced(key))
	require.False(t, iscp.RenewCNJobFence(cn, key, time.Minute))
	h, admitted := second.RegisterRunningConsumer(key, 7, 2, func() {}, nil)
	require.True(t, admitted)
	second.UnregisterRunningConsumer(h)
}
