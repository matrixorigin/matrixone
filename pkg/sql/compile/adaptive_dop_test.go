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

package compile

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/external"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergecte"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestAdaptiveBudgetFormula(t *testing.T) {
	for _, tc := range []struct {
		ncpu   int
		active int64
		want   int32
	}{
		{1, 0, 0}, {1, 1, 0}, {1, 14, 0},
		{4, 0, 0}, {4, 1, 0}, {4, 2, 2}, {4, 3, 2}, {4, 5, 1}, {4, 100, 1},
		{14, 0, 0}, {14, 1, 0}, {14, 2, 7}, {14, 3, 5}, {14, 5, 3}, {14, 7, 2}, {14, 10, 2}, {14, 14, 1}, {14, 100, 1},
	} {
		require.Equal(t, tc.want, adaptiveBudget(tc.ncpu, tc.active), tc)
	}
}

func TestEffectiveNCPUKeepsPhysicalCapacityImmutable(t *testing.T) {
	c, _ := newAdaptiveCompile(t, "")
	c.ncpu = 14
	require.EqualValues(t, 14, c.effectiveNCPU())
	c.queryNCPU = 3
	require.EqualValues(t, 3, c.effectiveNCPU())
	require.Equal(t, 14, c.ncpu)
	c.releaseAdaptiveDOPSlot()
	require.Zero(t, c.queryNCPU)
	require.Equal(t, 14, c.ncpu)
}

func adaptiveService(t *testing.T) (string, *moruntime.QueryConcurrencyTracker) {
	t.Helper()
	service := "adaptive-" + uuid.NewString()
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, zap.NewNop())
	moruntime.SetupServiceBasedRuntime(service, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(service, rt) })
	tracker := moruntime.RegisterQueryConcurrencyTracker(service)
	require.NotNil(t, tracker)
	t.Cleanup(func() { require.Zero(t, tracker.Active()) })
	return service, tracker
}

// The returned cleanup also allows assertions after the pooled object is gone.
func newAdaptiveCompile(t *testing.T, service string) (*Compile, func()) {
	t.Helper()
	lockSvc := mock_lock.NewMockLockService(gomock.NewController(t))
	lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
	proc := testutil.NewProcess(t)
	proc.Base.LockService = lockSvc
	e := &schedulerTestEngine{nodes: engine.Nodes{{Id: service, Addr: "local:6001", Mcpu: 4}}}
	c := NewCompile("local:6001", "db", "select 1", "", "", e, proc, nil, false, nil, time.Now())
	c.ncpu = 4
	release := sync.OnceFunc(func() {
		c.SetIsPrepare(false) // no prepared statement cache owns test compiles
		c.Release()
	})
	t.Cleanup(release)
	return c, release
}

func adaptivePlan(maxDop int32, heavy bool) *planpb.Plan {
	stats := &planpb.Stats{Outcnt: 100, Rowsize: 128, BlockNum: 64}
	if heavy {
		stats.BlockNum = 513
		stats.Cost = 240001
	}
	q := &planpb.Query{StmtType: planpb.Query_SELECT, Steps: []int32{0}, Nodes: []*planpb.Node{{
		NodeId: 0, NodeType: planpb.Node_VALUE_SCAN, Stats: stats,
		ProjectList: []*planpb.Expr{plan2.MakePlan2Int64ConstExprWithType(1)},
	}}, MaxDop: int64(maxDop)}
	return &planpb.Plan{Plan: &planpb.Plan_Query{Query: q}}
}

func TestAdaptiveCompileAdmissionKeepsMarkerAndPhysicalNCPU(t *testing.T) {
	service, tracker := adaptiveService(t)
	c, release := newAdaptiveCompile(t, service)
	proc := c.proc
	previous := context.WithValue(t.Context(), struct{}{}, "previous")
	proc.ReplaceTopCtx(previous)
	p := adaptivePlan(0, false)
	require.NoError(t, c.Compile(previous, p, nil))
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.execType)
	require.Equal(t, 4, c.ncpu)
	require.Zero(t, c.queryNCPU)
	require.EqualValues(t, 4, c.effectiveNCPU())
	require.EqualValues(t, 4, p.GetQuery().Nodes[0].Stats.Dop)
	marker := moruntime.QueryConcurrencyMarkerFromContext(proc.GetTopContext())
	require.NotNil(t, marker)
	decorated := c.adaptivePreviousTop
	require.EqualValues(t, 1, tracker.Active())
	release()
	require.Zero(t, tracker.Active())
	require.False(t, marker.Active.Load())
	require.Nil(t, moruntime.QueryConcurrencyMarkerFromContext(proc.GetTopContext()))
	require.Same(t, decorated, proc.GetTopContext())
}

func TestAdaptiveCompileReducesDOPAndLocalFanouts(t *testing.T) {
	for _, slots := range []int64{2, 5, 10} {
		t.Run(fmt.Sprintf("active-%d", slots), func(t *testing.T) {
			service, tracker := adaptiveService(t)
			c, release := newAdaptiveCompile(t, service)
			for i := int64(1); i < slots; i++ {
				tracker.Acquire()
				defer tracker.Release()
			}
			p := adaptivePlan(0, false)
			require.NoError(t, c.Compile(t.Context(), p, nil))
			want := adaptiveBudget(4, slots)
			require.Equal(t, want, c.queryNCPU)
			require.Equal(t, want, c.effectiveNCPU())
			require.Equal(t, want, p.GetQuery().Nodes[0].Stats.Dop)
			require.Equal(t, 4, c.ncpu)
			require.Len(t, c.getHiveFileFanoutNodes(&planpb.Node{}, &tree.ExternParam{}, 10), int(want))
			materialized := &planpb.Node{Stats: &planpb.Stats{Outcnt: 8 * 8192, Dop: 8}}
			require.Equal(t, int(want), c.materializedScanWorkers(materialized, 0))
			release()
			require.Equal(t, slots-1, tracker.Active())
		})
	}
}

func TestAdaptiveScheduledWorkers(t *testing.T) {
	for _, tc := range []struct {
		name           string
		exec           plan2.ExecType
		maxDop         int32
		workers, files int
	}{
		{"idle", plan2.ExecTypeAP_ONECN, 0, 4, 4},
		{"busy", plan2.ExecTypeAP_ONECN, 0, 2, 2},
		{"explicit-one", plan2.ExecTypeAP_ONECN, 1, 4, 1},
		{"explicit-two", plan2.ExecTypeAP_ONECN, 2, 4, 2},
		{"multi", plan2.ExecTypeAP_MULTICN, 0, 4, 4},
		{"tp", plan2.ExecTypeTP, 0, 1, 1},
		{"unregistered", plan2.ExecTypeAP_ONECN, 0, 4, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, tracker := adaptiveService(t)
			if tc.name == "unregistered" {
				service = uuid.NewString()
			}
			if tc.name != "idle" {
				tracker.Acquire()
				defer tracker.Release()
			}
			c, release := newAdaptiveCompile(t, service)
			p := adaptivePlan(tc.maxDop, tc.exec == plan2.ExecTypeAP_MULTICN)
			if tc.exec == plan2.ExecTypeTP {
				p.GetQuery().Nodes[0].Stats.BlockNum = 0
			}
			require.NoError(t, c.Compile(t.Context(), p, nil))
			require.Equal(t, tc.exec, c.execType)
			if tc.maxDop > 0 {
				require.Equal(t, tc.maxDop, p.GetQuery().Nodes[0].Stats.Dop)
			}
			if tc.name == "busy" {
				require.EqualValues(t, 2, tracker.Active())
				require.EqualValues(t, 2, c.queryNCPU)
			} else {
				require.EqualValues(t, 1, tracker.Active())
				require.Zero(t, c.queryNCPU)
				require.EqualValues(t, 4, c.effectiveNCPU())
			}
			physical := 4
			if tc.exec == plan2.ExecTypeTP {
				physical = 1
			}
			require.Equal(t, physical, getEngineNode(c).Mcpu)
			require.Equal(t, 4, c.ncpu)
			require.Len(t, c.queryPlacement.Workers, 1)
			require.Equal(t, physical, c.queryPlacement.Workers[0].Mcpu)
			n := &planpb.Node{TableDef: &planpb.TableDef{}, ExternScan: &planpb.ExternScan{Type: int32(planpb.ExternType_LOAD)}}
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{ScanType: tree.S3}}
			for _, nodes := range []engine.Nodes{c.cnList, c.queryWorkerStageNodes(), c.externalScanStageNodes(n, param)} {
				require.Len(t, nodes, 1)
				require.Equal(t, c.addr, nodes[0].Addr)
				require.Equal(t, tc.workers, nodes[0].Mcpu)
			}
			hive := c.getHiveFileFanoutNodes(n, param, 10)
			require.Len(t, hive, tc.files)
			require.Equal(t, c.cnList[0].Id, hive[0].Id)
			require.Equal(t, tc.files, c.parquetLoadFileFanoutDOP(n, param))
			// Local LOAD readers also respect the explicit file fanout cap.
			checkAdaptiveByteRanges(t, c, n, tc.files)
			checkAdaptiveSeries(t, c, tc.workers)
			if tc.name == "busy" {
				// Re-materialize from uncapped input to catch a missing stage cap.
				c.cnList[0].Mcpu = 4
				require.Equal(t, 2, c.externalScanStageNodes(n, param)[0].Mcpu)
				require.Equal(t, 4, c.cnList[0].Mcpu)
				c.cnList[0].Mcpu = 1
				require.Equal(t, 1, c.queryWorkerStageNodes()[0].Mcpu)
			}
			require.Equal(t, physical, c.queryPlacement.Workers[0].Mcpu)
			release()
			if tc.name == "idle" {
				require.Zero(t, tracker.Active())
			} else {
				require.EqualValues(t, 1, tracker.Active())
			}
		})
	}
}

func checkAdaptiveByteRanges(t *testing.T, c *Compile, node *planpb.Node, workers int) {
	t.Helper()
	// Only the last 64 bytes are input. The sparse prefix qualifies the
	// file for four workers without a threshold override or a large fixture.
	const size = int64(colexec.WriteS3Threshold) * 4
	const start = size - 64
	path := filepath.Join(t.TempDir(), "ranges.csv")
	f, err := os.Create(path)
	require.NoError(t, err)
	_, writeErr := f.WriteAt([]byte(strings.Repeat("1\n", 32)), start)
	require.NoError(t, f.Close())
	require.NoError(t, writeErr)
	param := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{Filepath: path, FileStartOff: start, Format: tree.CSV, ScanType: tree.INFILE, CompressType: tree.NOCOMPRESS, Tail: &tree.TailParameter{}},
		ExParam:      tree.ExParam{Ctx: fileservice.WithSQLFileAccess(c.proc.Ctx, "sys", "moadmin"), Parallel: true, ExternType: int32(planpb.ExternType_LOAD)},
	}
	ss, err := c.compileExternScanParallelReadWrite(node, param, []string{path}, []int64{size}, false, -1)
	require.NoError(t, err)
	defer ReleaseScopes(ss)
	require.Len(t, ss, 1)
	require.Equal(t, workers, ss[0].NodeInfo.Mcpu)
	offsets := ss[0].RootOp.(*external.External).Es.FileOffsetTotal[0].Offset
	require.Len(t, offsets, 2*workers)
	require.Equal(t, start, offsets[0])
	require.EqualValues(t, -1, offsets[len(offsets)-1])
	for i := 2; i < len(offsets); i += 2 {
		require.Equal(t, offsets[i-1], offsets[i])
		require.Greater(t, offsets[i], offsets[i-2])
	}
}

func checkAdaptiveSeries(t *testing.T, c *Compile, workers int) {
	t.Helper()
	n := &planpb.Node{NodeType: planpb.Node_FUNCTION_SCAN, Stats: &planpb.Stats{Cost: 800000},
		TableDef: &planpb.TableDef{TblFunc: &planpb.TableFunction{Name: "generate_series"},
			Cols: []*planpb.ColDef{{Name: "result", Typ: types.T_int64.ToType().PlanType()}}},
		TblFuncExprList: []*planpb.Expr{plan2.MakePlan2Int64ConstExprWithType(800000)}}
	require.Equal(t, workers, c.getTableFunctionParallelSize(n, c.cnList[0].Mcpu))
	ss, err := c.compileTableFunction(n, nil)
	require.NoError(t, err)
	defer ReleaseScopes(ss)
	require.Len(t, ss, 1)
	require.Equal(t, workers, ss[0].NodeInfo.Mcpu)
	if workers > 1 {
		require.Len(t, ss[0].RootOp.(*table_function.TableFunction).OffsetTotal, workers)
	}
}

func TestAdaptiveTrackerIsolation(t *testing.T) {
	service, tracker := adaptiveService(t)
	tracker.Acquire()
	defer tracker.Release()
	parent, closeParent := newAdaptiveCompile(t, service)
	require.NoError(t, parent.Compile(t.Context(), adaptivePlan(0, false), nil))
	ctx := parent.proc.GetTopContext()
	marker := moruntime.QueryConcurrencyMarkerFromContext(ctx)
	require.NotNil(t, marker)
	require.EqualValues(t, 2, tracker.Active())
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("no-runtime-marked-%t", marked), func(t *testing.T) {
			c, release := newAdaptiveCompile(t, uuid.NewString())
			top := t.Context()
			if marked {
				top = ctx
			}
			require.Nil(t, moruntime.ServiceRuntime(c.proc.GetService()))
			p := adaptivePlan(0, false)
			require.NoError(t, c.Compile(top, p, nil))
			require.Equal(t, plan2.ExecTypeAP_ONECN, c.execType)
			require.Nil(t, c.adaptiveMarker)
			require.Zero(t, c.queryNCPU)
			require.EqualValues(t, 4, c.effectiveNCPU())
			require.EqualValues(t, 4, p.GetQuery().Nodes[0].Stats.Dop)
			release()
			require.True(t, marker.Active.Load())
			require.EqualValues(t, 2, tracker.Active())
		})
	}

	checkLocal := func(t *testing.T, local string, other *moruntime.QueryConcurrencyTracker) {
		t.Helper()
		c, release := newAdaptiveCompile(t, local)
		require.Zero(t, other.Active())
		require.NoError(t, c.Compile(ctx, adaptivePlan(0, false), nil))
		require.EqualValues(t, 1, other.Active())
		require.EqualValues(t, 2, tracker.Active())
		require.EqualValues(t, 4, c.effectiveNCPU())
		require.Zero(t, c.queryNCPU)
		own := moruntime.QueryConcurrencyMarkerFromContext(c.proc.GetTopContext())
		require.NotNil(t, own)
		require.Same(t, other, own.Tracker)
		release()
		require.False(t, own.Active.Load())
		require.Zero(t, other.Active())
		require.True(t, marker.Active.Load())
		require.EqualValues(t, 2, tracker.Active())
	}
	t.Run("cross-CN", func(t *testing.T) {
		local, other := adaptiveService(t)
		checkLocal(t, local, other)
	})
	t.Run("replacement", func(t *testing.T) {
		rt := moruntime.ServiceRuntime(service)
		other := moruntime.NewQueryConcurrencyTracker()
		rt.SetGlobalVariables(moruntime.CNQueryConcurrencyTracker, other)
		defer rt.SetGlobalVariables(moruntime.CNQueryConcurrencyTracker, tracker)
		checkLocal(t, service, other)
	})
	closeParent()
	require.False(t, marker.Active.Load())
	require.EqualValues(t, 1, tracker.Active())
	child, release := newAdaptiveCompile(t, service)
	require.NoError(t, child.Compile(ctx, adaptivePlan(0, false), nil))
	require.EqualValues(t, 2, tracker.Active(), "an inactive marker must not suppress admission")
	release()
	require.EqualValues(t, 1, tracker.Active())
}

type adaptiveDDLWorkspace struct{ Ws }

func (*adaptiveDDLWorkspace) GetHaveDDL() bool { return true }

func TestAdaptiveClassification(t *testing.T) {
	service, _ := adaptiveService(t)
	c, _ := newAdaptiveCompile(t, service)
	q := adaptivePlan(0, true).GetQuery()
	require.Equal(t, plan2.ExecTypeAP_MULTICN, c.classifyQueryExecType(q))
	n := q.Nodes[0]
	n.NodeType = planpb.Node_TABLE_SCAN
	n.IndexScanInfo.IsIndexScan, n.IndexScanInfo.RequiresCapturedExecution = true, true
	require.True(t, plan2.HasCapturedExecutionIndexScans(q))
	require.Equal(t, plan2.ExecTypeAP_MULTICN, plan2.GetExecType(q, false, false))
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.classifyQueryExecType(q))
	n.Stats = &planpb.Stats{}
	require.Equal(t, plan2.ExecTypeTP, c.classifyQueryExecType(q))

	q = adaptivePlan(0, true).GetQuery()
	q.Nodes[0].NodeType = planpb.Node_VECTOR_QUERY_TOP
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.classifyQueryExecType(q))
	q = adaptivePlan(0, true).GetQuery()
	q.Nodes[0].ProjectList = []*planpb.Expr{sequenceExprForCompileTest(function.NEXTVAL)}
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.classifyQueryExecType(q))
	q = adaptivePlan(0, false).GetQuery()
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.classifyQueryExecType(q))
	c.SetIsPrepare(true)
	require.Equal(t, plan2.ExecTypeTP, c.classifyQueryExecType(q))
	c.SetIsPrepare(false)

	q = adaptivePlan(0, true).GetQuery()
	original := c.proc.Ctx
	c.proc.Ctx = executor.WithLocalExecution(original)
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.classifyQueryExecType(q))
	c.proc.Ctx = original
	tx := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
	tx.EXPECT().GetWorkspace().Return(&adaptiveDDLWorkspace{}).AnyTimes()
	c.proc.Base.TxnOperator = tx
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.classifyQueryExecType(q))
}

func TestAdaptiveDDLDispatch(t *testing.T) {
	for _, show := range []bool{false, true} {
		t.Run(fmt.Sprintf("show-%t", show), func(t *testing.T) {
			service, tracker := adaptiveService(t)
			c, release := newAdaptiveCompile(t, service)
			ddl := &planpb.DataDefinition{DdlType: planpb.DataDefinition_CREATE_DATABASE, Query: adaptivePlan(0, false).GetQuery()}
			if show {
				ddl.DdlType = planpb.DataDefinition_SHOW_DATABASES
			}
			p := &planpb.Plan{Plan: &planpb.Plan_Ddl{Ddl: ddl}}
			require.NoError(t, c.Compile(t.Context(), p, nil))
			if show {
				require.Equal(t, plan2.ExecTypeAP_ONECN, c.execType)
				require.EqualValues(t, 4, ddl.Query.Nodes[0].Stats.Dop)
				require.EqualValues(t, 1, tracker.Active())
			} else {
				require.Nil(t, c.adaptiveMarker)
				require.Zero(t, tracker.Active())
			}
			release()
			require.Zero(t, tracker.Active())
		})
	}
}

func TestAdaptiveCompilePrepareErrorReleases(t *testing.T) {
	service, tracker := adaptiveService(t)
	c, _ := newAdaptiveCompile(t, service)
	c.SetIsPrepare(true)
	p := adaptivePlan(0, false)
	p.GetQuery().Nodes[0].Stats.BlockNum = 129
	require.ErrorIs(t, c.Compile(t.Context(), p, nil), cantCompileForPrepareErr)
	require.Equal(t, plan2.ExecTypeAP_ONECN, c.execType)
	require.Zero(t, tracker.Active())
	require.Zero(t, c.queryNCPU)
	require.Nil(t, moruntime.QueryConcurrencyMarkerFromContext(c.proc.GetTopContext()))
}

func TestAdaptiveNestedAndInternalCompileDeduplicate(t *testing.T) {
	for _, tp := range []bool{false, true} {
		t.Run(fmt.Sprintf("tp-parent-%t", tp), func(t *testing.T) {
			service, tracker := adaptiveService(t)
			parent, release := newAdaptiveCompile(t, service)
			p := adaptivePlan(0, false)
			if tp {
				p.GetQuery().Nodes[0].Stats.BlockNum = 0
			}
			require.NoError(t, parent.Compile(t.Context(), p, nil))
			parent.InitPipelineContextToExecuteQuery()
			child, releaseChild := newAdaptiveCompile(t, service)
			child.isInternal = true
			exec := &databaseDefaultsExecutor{exec: func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
				return executor.Result{}, child.Compile(ctx, adaptivePlan(0, false), nil)
			}}
			rt := moruntime.ServiceRuntime(service)
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
			defer rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, exec)
			_, err := parent.runSqlWithResult("select 1", NoAccountId)
			require.NoError(t, err)
			require.EqualValues(t, 1, tracker.Active())
			require.NotNil(t, child.adaptiveMarker)
			if !tp {
				require.Same(t, parent.adaptiveMarker, child.adaptiveMarker)
				require.Nil(t, child.adaptiveWrappedCtx)
			}
			releaseChild()
			if tp {
				require.Zero(t, tracker.Active())
			} else {
				require.EqualValues(t, 1, tracker.Active())
				require.True(t, parent.adaptiveMarker.Active.Load())
			}
			release()
			require.Zero(t, tracker.Active())
		})
	}
}

func TestAdaptiveRetryCompile(t *testing.T) {
	service, tracker := adaptiveService(t)
	parent, release := newAdaptiveCompile(t, service)
	require.NoError(t, parent.Compile(t.Context(), adaptivePlan(0, false), nil))
	marker := parent.adaptiveMarker
	child, err := parent.buildRetryCompile(false, false, nil)
	require.NoError(t, err)
	closeChild := sync.OnceFunc(child.Release)
	defer closeChild()
	require.Same(t, marker, child.adaptiveMarker)
	require.Nil(t, child.adaptiveWrappedCtx)
	require.EqualValues(t, 1, tracker.Active())
	closeChild()
	require.True(t, marker.Active.Load())
	require.EqualValues(t, 1, tracker.Active())
	release()
	require.False(t, marker.Active.Load())
	require.Zero(t, tracker.Active())
}

func TestAdaptiveReplacementContext(t *testing.T) {
	service, tracker := adaptiveService(t)
	c, release := newAdaptiveCompile(t, service)
	require.NoError(t, c.Compile(t.Context(), adaptivePlan(0, false), nil))
	proc, marker := c.proc, c.adaptiveMarker
	require.True(t, marker.Active.Load())
	replacement := context.WithValue(t.Context(), struct{}{}, "new owner")
	proc.ReplaceTopCtx(replacement)
	release()
	require.Same(t, replacement, proc.GetTopContext())
	require.False(t, marker.Active.Load())
	require.Zero(t, tracker.Active())
}

func TestAdaptiveLifecycleResetAndDoCompileRelease(t *testing.T) {
	service, tracker := adaptiveService(t)
	c, _ := newAdaptiveCompile(t, service)
	require.NoError(t, c.Compile(t.Context(), adaptivePlan(0, false), nil))
	marker := c.adaptiveMarker
	require.EqualValues(t, 1, tracker.Active())
	require.ErrorIs(t, c.Reset(c.proc, time.Now(), nil, "retry"), cantCompileForPrepareErr)
	require.Zero(t, tracker.Active())
	require.False(t, marker.Active.Load())
	require.Zero(t, c.queryNCPU)

	// Prepared objects remain cached after doCompileRelease. The fixture
	// returns this one to the pool after the assertions.
	c.SetIsPrepare(true)
	c.admitAdaptiveDOP(c.proc.GetTopContext(), adaptivePlan(0, false).GetQuery(), plan2.ExecTypeAP_ONECN)
	marker = c.adaptiveMarker
	require.EqualValues(t, 1, tracker.Active())
	doCompileRelease(c)
	require.Zero(t, tracker.Active())
	require.False(t, marker.Active.Load())
}

func TestAdaptiveConcurrentSlotCleanup(t *testing.T) {
	service, tracker := adaptiveService(t)
	c, _ := newAdaptiveCompile(t, service)
	tracker.Acquire()
	defer tracker.Release()
	require.NoError(t, c.Compile(t.Context(), adaptivePlan(0, false), nil))
	marker := c.adaptiveMarker
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(c.releaseAdaptiveDOPSlot)
	}
	wg.Wait()
	require.EqualValues(t, 1, tracker.Active())
	require.False(t, marker.Active.Load())
	require.Zero(t, c.queryNCPU)
	require.Nil(t, moruntime.QueryConcurrencyMarkerFromContext(c.proc.GetTopContext()))
}

func TestAdaptiveCompileConcurrentBalance(t *testing.T) {
	service, tracker := adaptiveService(t)
	const workers = 8
	type observation struct {
		err         error
		budget, dop int32
	}
	ready := make(chan observation, workers)
	finish := make(chan struct{})
	var wg sync.WaitGroup
	join := sync.OnceFunc(func() { close(finish); wg.Wait() })
	defer join()
	for range workers {
		c, release := newAdaptiveCompile(t, service)
		wg.Go(func() {
			defer release()
			p := adaptivePlan(0, false)
			err := c.Compile(t.Context(), p, nil)
			ready <- observation{err, c.effectiveNCPU(), p.GetQuery().Nodes[0].Stats.Dop}
			<-finish
		})
	}
	minimum := int32(4)
	for range workers {
		got := <-ready
		require.NoError(t, got.err)
		require.Equal(t, got.budget, got.dop)
		require.Positive(t, got.budget)
		minimum = min(minimum, got.budget)
	}
	require.EqualValues(t, workers, tracker.Active())
	// Earlier compiles may have finished planning before later admissions.
	// The last admission necessarily saw all eight live slots.
	require.EqualValues(t, 1, minimum)
	join()
	require.Zero(t, tracker.Active())
}

func TestAdaptiveRunReleasesAdmission(t *testing.T) {
	service, tracker := adaptiveService(t)
	c, release := newAdaptiveCompile(t, service)
	require.NoError(t, c.Compile(t.Context(), adaptivePlan(0, false), func(*batch.Batch, *perfcounter.CounterSet) error { return nil }))
	require.EqualValues(t, 1, tracker.Active())
	_, err := c.Run(0)
	require.NoError(t, err)
	require.Zero(t, tracker.Active())
	require.Zero(t, c.queryNCPU)
	release()
	require.Zero(t, tracker.Active())
}

// Leave input capacity, spill space, NDV and plan DOP high enough for four
// owners. Only the execution budget should distinguish these cases.
func TestAdaptiveLocalOperators(t *testing.T) {
	for _, budget := range []int32{0, 2, 1} {
		t.Run(fmt.Sprintf("budget-%d", budget), func(t *testing.T) {
			c, _ := newAdaptiveCompile(t, "")
			c.execType, c.queryNCPU = plan2.ExecTypeAP_ONECN, budget
			c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
			c.pn = adaptivePlan(0, false)
			c.initAnalyzeModule(c.pn.GetQuery())
			setOwnedSetMembershipTestBudget(t, c, 4<<30)
			want := int(budget)
			if budget == 0 {
				want = 4
			}
			typ := types.T_int64.ToType().PlanType()
			key := plan2.GetColExpr(typ, 0, 0)
			key.Ndv = 1000
			cols := []*planpb.Expr{key}
			union := &planpb.Node{NodeType: planpb.Node_UNION, Stats: &planpb.Stats{Dop: 8}, ProjectList: cols, SpillMem: 512 << 20}
			dop := max(1, c.parallelUnionDistinct(union, false).owners)
			require.Equal(t, want, dop)

			nodes := parallelUnionProjectionTestNodes(t, c)
			order := &planpb.OrderBySpec{Expr: nodes[2].ProjectList[0]}
			rank := &planpb.Node{Children: []int32{3}, PartitionTopNWithTies: true, PartitionByCount: 1,
				Limit: plan2.MakePlan2Uint64ConstExprWithType(2), OrderBy: []*planpb.OrderBySpec{order, order}}
			require.Equal(t, want > 1, c.unionBatchRank(0, rank, nodes, false) != nil)

			fn, err := plan2.BindFuncExprImplByPlanExpr(c.proc.Ctx, "sum", cols)
			require.NoError(t, err)
			window := &planpb.Node{NodeType: planpb.Node_WINDOW, SpillMem: 512 << 20,
				WinSpecList: []*planpb.Expr{{Expr: &planpb.Expr_W{W: &planpb.WindowSpec{
					Name: "sum", WindowFunc: fn, PartitionBy: cols, OrderBy: []*planpb.OrderBySpec{{Expr: key}},
				}}}}}
			source := newDistinctSetTestScope(c)
			defer source.release()
			source.NodeInfo.Addr = c.addr
			part := partition.NewArgument()
			part.OrderBySpecs = []*planpb.OrderBySpec{{Expr: key}}
			source.setRootOperator(part)
			require.Equal(t, want, c.parallelPartitionWindow(window, []*Scope{source}))

			scan := func() *planpb.Node {
				return &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{{Typ: typ}}},
					ProjectList: cols, Stats: &planpb.Stats{Rowsize: 8}}
			}
			set := &planpb.Node{NodeType: planpb.Node_INTERSECT_ALL, Children: []int32{0, 1}, Stats: &planpb.Stats{Cost: 400000}, ProjectList: cols}
			q := c.pn.GetQuery()
			q.Nodes, q.Steps = []*planpb.Node{scan(), scan(), set}, []int32{2}
			inputs := newDistinctSetTestScopes(c, 2)
			for _, s := range inputs {
				s.NodeInfo.Addr = c.addr
			}
			result, err := c.tryCompileOwnedSetMembership(2, set, inputs[:1], inputs[1:])
			if result == nil {
				defer ReleaseScopes(inputs)
			} else {
				defer ReleaseScopes(result)
				defer result[0].FreeOperator(c)
			}
			require.NoError(t, err)
			if want == 1 {
				require.Nil(t, result)
			} else {
				require.Len(t, result, 1)
				require.Len(t, result[0].PreScopes, want)
			}

		})
	}
}

// Both final-group paths use the same owner admission cap. Keep the input
// lanes and memory large enough that only the per-query CPU budget limits
// the split; no rows need to be materialized.
func TestAdaptivePartitionFinalOwners(t *testing.T) {
	for _, tc := range []struct {
		name     string
		spillMem int64
		merge    bool
	}{
		{name: "distinct-explicit", spillMem: 512 << 20},
		{name: "distinct-auto"},
		{name: "merge-auto", merge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, budget := range []int32{0, 2, 1} {
				t.Run(fmt.Sprintf("budget-%d", budget), func(t *testing.T) {
					c, _ := newAdaptiveCompile(t, "")
					c.execType, c.queryNCPU = plan2.ExecTypeAP_ONECN, budget
					c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 4}}
					c.pn = adaptivePlan(0, false)
					setOwnedSetMembershipTestBudget(t, c, 8<<30)
					want := int(budget)
					if budget == 0 {
						want = 4
					}

					key := plan2.GetColExpr(types.T_int64.ToType().PlanType(), 0, 0)
					key.Ndv = 1 << 20
					cols := []*planpb.Expr{key}
					child := &planpb.Node{ProjectList: cols}
					agg := &planpb.Node{NodeType: planpb.Node_AGG, Children: []int32{0}, GroupBy: cols,
						Stats: &planpb.Stats{Outcnt: 24_000_000, HashmapStats: &planpb.HashMapStats{}}, SpillMem: tc.spillMem}
					q := c.pn.GetQuery()
					q.Nodes, q.Steps = []*planpb.Node{child, agg}, []int32{1}
					c.initAnalyzeModule(q)

					var aggs []aggexec.AggFuncExecExpression
					if tc.merge {
						aggs = []aggexec.AggFuncExecExpression{
							aggexec.MakeAggFunctionExpression(aggexec.AggIdOfCountColumn, false, cols, nil),
						}
					}
					partials := newDistinctSetTestScopes(c, 4)
					var final *Scope
					t.Cleanup(func() {
						if final != nil {
							final.FreeOperator(c)
							final.release()
						} else {
							for _, s := range partials {
								s.FreeOperator(c)
							}
							ReleaseScopes(partials)
						}
					})
					for _, s := range partials {
						s.NodeInfo.Addr = c.addr
						g := group.NewArgument()
						g.GroupBy, g.Aggs = cols, aggs
						s.setRootOperator(g)
					}
					if tc.merge {
						final = c.tryPartitionFinalMerge(agg, child, partials, aggs, false, int32(group.H8), false)
					} else {
						final = c.tryPartitionFinalDistinct(agg, child, partials)
					}
					if want == 1 {
						require.Nil(t, final)
						for _, s := range partials {
							require.False(t, s.IsEnd)
							require.IsType(t, &group.Group{}, s.RootOp)
						}
					} else {
						require.NotNil(t, final)
						require.Len(t, final.PreScopes, want)
						if tc.merge {
							require.Len(t, final.PreScopes[0].PreScopes, want)
						}
					}
					require.Equal(t, 4, c.ncpu)
					require.Equal(t, 4, c.cnList[0].Mcpu)
				})
			}
		})
	}
}

func TestAdaptiveRecursiveCTEDedupWorkers(t *testing.T) {
	for _, tc := range []struct {
		budget int32
		maxDop int32
		want   int
	}{
		{want: 4},
		{budget: 2, want: 2},
		{budget: 1, want: 1},
		{maxDop: 2, want: 2},
	} {
		t.Run(fmt.Sprintf("budget-%d-max-dop-%d", tc.budget, tc.maxDop), func(t *testing.T) {
			c, _ := newAdaptiveCompile(t, "")
			c.execType, c.queryNCPU = plan2.ExecTypeAP_ONECN, tc.budget
			c.pn = adaptivePlan(tc.maxDop, false)
			const cteIdx = 2
			node := &planpb.Node{NodeType: planpb.Node_RECURSIVE_CTE, SourceStep: []int32{0, 1},
				RecursiveUnionDistinct: true, RecursiveDedupKey: []int32{0}}
			q := c.pn.GetQuery()
			q.Nodes = []*planpb.Node{{NodeType: planpb.Node_SINK}, {NodeType: planpb.Node_SINK, RecursiveSink: true}, node}
			q.Steps = []int32{0, 1, cteIdx}
			c.initAnalyzeModule(q)
			require.NoError(t, c.compileSinkScan(q, cteIdx))
			scopes, err := c.compileRecursiveCte(node, cteIdx)
			require.NoError(t, err)
			t.Cleanup(func() { ReleaseScopes(scopes) })
			require.Len(t, scopes, 1)
			op, ok := scopes[0].RootOp.(*mergecte.MergeCTE)
			require.True(t, ok)
			require.True(t, op.Distinct)
			require.Equal(t, []int32{0}, op.DedupKeys)
			require.Equal(t, tc.want, op.Workers)
			require.Equal(t, 4, c.ncpu)
		})
	}
}

type adaptiveSiriusBackend struct {
	embeddedAdmissionRecorder
	prepare func(context.Context)
}

func (b *adaptiveSiriusBackend) Prepare(ctx context.Context, request SiriusPrepareRequest) (SiriusExecution, error) {
	b.prepare(ctx)
	return b.embeddedAdmissionRecorder.Prepare(ctx, request)
}

func TestAdaptiveSiriusAdmission(t *testing.T) {
	for _, path := range []string{"idle", "busy", "release", "error", "panic", "direct-error"} {
		t.Run(path, func(t *testing.T) {
			service, tracker := adaptiveService(t)
			c, release := newAdaptiveCompile(t, service)
			want := 4
			if path == "busy" {
				tracker.Acquire()
				defer tracker.Release()
				want = 2
			}
			tx := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
			tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
			tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			tx.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			tx.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()
			c.proc.Base.TxnOperator = tx
			c.stmt, c.TxnOffset = &tree.Select{}, 3
			typ := types.T_int64.ToType().PlanType()
			def := &planpb.TableDef{DbId: 7, TblId: 42, Name: "t", Version: 3,
				Cols: []*planpb.ColDef{{Name: "n", ColId: 11, Seqnum: 5, Typ: typ}}}
			p := adaptivePlan(0, false)
			q := p.GetQuery()
			q.Headings = []string{"n"}
			n := q.Nodes[0]
			n.NodeType, n.TableDef = planpb.Node_TABLE_SCAN, def
			n.ObjRef = &planpb.ObjectRef{Obj: 42, ObjName: "t", SchemaName: "db"}
			n.ProjectList = []*planpb.Expr{plan2.GetColExpr(typ, 0, 0)}
			// BuildReaders rejects any other count or statement offset.
			relation := &siriusSpecRelation{readerPathCaptureRelation: &readerPathCaptureRelation{rangesData: readutil.BuildEmptyRelData()},
				definition: def, readers: make([]engine.Reader, want)}
			for i := range relation.readers {
				relation.readers[i] = &siriusCountingReader{}
			}
			c.e = &readerPathCaptureEngine{database: &readerPathCaptureDatabase{relation: relation}}
			rejection := moerr.NewInternalErrorNoCtx("adaptive Sirius prepare rejected")
			var marker *moruntime.QueryConcurrencyMarker
			var live int64
			backend := &adaptiveSiriusBackend{prepare: func(ctx context.Context) {
				live = tracker.Active()
				marker = moruntime.QueryConcurrencyMarkerFromContext(ctx)
				require.Same(t, c.proc.GetTopContext(), ctx)
				require.Same(t, c.e, ctx.Value(defines.EngineKey{}))
				if path == "panic" {
					panic(rejection)
				}
			}}
			if path == "error" || path == "direct-error" {
				backend.err = rejection
			}
			cleaned := false
			backend.execution = &siriusExecutionStub{
				run: func(ctx context.Context, _ *mpool.MPool, _ *perfcounter.CounterSet, _ func(*batch.Batch, *perfcounter.CounterSet) error) error {
					return backend.request.Reads[0].Producer(ctx, &siriusBatchRecorder{})
				},
				cleanup: func(context.Context, bool) error { cleaned = true; return nil },
			}
			rt := moruntime.ServiceRuntime(service)
			runtime := &SiriusRuntime{Engine: backend, CleanupTimeout: time.Second}
			rt.SetGlobalVariables(SiriusRuntimeKey, runtime)
			defer rt.CompareAndDeleteGlobalVariables(SiriusRuntimeKey, runtime)
			before := tracker.Active()
			ctx := WithSiriusOffload(defines.AttachAccountId(t.Context(), 7))
			var err error
			if path == "direct-error" {
				// No outer Compile defer can mask a direct admission leak.
				var offloaded bool
				offloaded, err = c.tryCompileSiriusRead(context.WithValue(ctx, defines.EngineKey{}, c.e), p)
				require.False(t, offloaded)
			} else {
				err = c.Compile(ctx, p, nil)
			}
			require.Equal(t, before+1, live)
			require.NotNil(t, marker)
			require.Same(t, tracker, marker.Tracker)
			if backend.err != nil || path == "panic" {
				if path == "panic" {
					// Recovery copies the original error and appends a stack to its detail.
					var recovered *moerr.Error
					require.ErrorAs(t, err, &recovered)
					require.NotEmpty(t, recovered.Detail())
					require.EqualError(t, err, rejection.Error()+": "+recovered.Detail())
					require.Equal(t, rejection.ErrorCode(), recovered.ErrorCode())
				} else {
					require.ErrorIs(t, err, rejection)
				}
				require.Nil(t, c.siriusRead)
				require.Zero(t, tracker.Active())
				require.False(t, marker.Active.Load())
				require.Zero(t, c.queryNCPU)
				return
			}
			require.NoError(t, err)
			require.Same(t, marker, c.adaptiveMarker)
			require.True(t, marker.Active.Load())
			require.Len(t, backend.request.Reads, 1)
			require.EqualValues(t, want, c.effectiveNCPU())
			require.Equal(t, 4, c.ncpu)
			require.Equal(t, before+1, tracker.Active())
			if path != "release" {
				_, err = c.Run(0)
				require.NoError(t, err)
				require.Equal(t, 1, relation.buildReadersCalls)
				require.True(t, cleaned)
				require.Equal(t, before, tracker.Active())
				require.False(t, marker.Active.Load())
			}
			release()
			require.True(t, cleaned)
			require.Equal(t, before, tracker.Active())
			require.False(t, marker.Active.Load())
		})
	}
}
