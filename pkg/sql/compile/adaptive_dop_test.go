package compile

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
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
	c := &Compile{ncpu: 14}
	require.EqualValues(t, 14, c.effectiveNCPU())
	c.queryNCPU = 3
	require.EqualValues(t, 3, c.effectiveNCPU())
	require.Equal(t, 14, c.ncpu)
	c.releaseAdaptiveDOPSlot()
	require.Zero(t, c.queryNCPU)
	require.Equal(t, 14, c.ncpu)
}

func newAdaptiveCompile(t *testing.T, service string) (*Compile, *moruntime.QueryConcurrencyTracker) {
	t.Helper()
	ctrl := gomock.NewController(t)
	lockSvc := mock_lock.NewMockLockService(ctrl)
	lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
	proc := testutil.NewProcess(t)
	proc.Base.LockService = lockSvc
	rt := moruntime.ServiceRuntime(service)
	if rt == nil {
		rt = moruntime.NewRuntime(metadata.ServiceType_CN, service, zap.NewNop())
		moruntime.SetupServiceBasedRuntime(service, rt)
		t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(service, rt) })
	}
	tracker := moruntime.RegisterQueryConcurrencyTracker(service)
	require.NotNil(t, tracker)
	e := &schedulerTestEngine{nodes: engine.Nodes{{Id: service, Addr: "local:6001", Mcpu: 4}}}
	c := NewCompile("local:6001", "db", "select 1", "", "", e, proc, nil, false, nil, time.Now())
	c.ncpu = 4
	return c, tracker
}

func adaptivePlan(maxDop int32, heavy bool) *planpb.Plan {
	stats := &planpb.Stats{Outcnt: 100, Rowsize: 128, BlockNum: 33}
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

func compileAdaptivePlan(t *testing.T, c *Compile, p *planpb.Plan, top context.Context) error {
	t.Helper()
	c.pn = p
	return c.Compile(top, p, nil)
}

func TestAdaptiveCompileAdmissionKeepsMarkerAndPhysicalNCPU(t *testing.T) {
	c, tracker := newAdaptiveCompile(t, "adaptive-"+uuid.NewString())
	proc := c.proc
	previous := context.WithValue(context.Background(), struct{}{}, "previous")
	proc.ReplaceTopCtx(previous)
	p := adaptivePlan(0, false)
	require.NoError(t, compileAdaptivePlan(t, c, p, previous))
	require.Equal(t, 4, c.ncpu)
	require.Equal(t, int32(4), c.effectiveNCPU())
	require.Equal(t, int32(4), p.GetQuery().Nodes[0].Stats.Dop)
	marker := moruntime.QueryConcurrencyMarkerFromContext(proc.GetTopContext())
	require.NotNil(t, marker, "Compile must preserve the marker after top-context decoration")
	decorated := c.adaptivePreviousTop
	require.EqualValues(t, 1, tracker.Active())
	c.Release()
	require.Zero(t, tracker.Active())
	require.False(t, marker.Active.Load())
	require.Nil(t, moruntime.QueryConcurrencyMarkerFromContext(proc.GetTopContext()))
	require.Same(t, decorated, proc.GetTopContext())
}

func TestAdaptiveCompileReducesDOPAndLocalFanouts(t *testing.T) {
	for _, slots := range []int64{2, 5, 10} {
		t.Run(fmt.Sprintf("active-%d", slots), func(t *testing.T) {
			c, tracker := newAdaptiveCompile(t, "adaptive-"+uuid.NewString())
			for i := int64(1); i < slots; i++ {
				tracker.Acquire()
			}
			p := adaptivePlan(0, false)
			require.NoError(t, compileAdaptivePlan(t, c, p, context.Background()))
			want := adaptiveBudget(4, slots)
			require.Equal(t, want, c.queryNCPU)
			require.Equal(t, want, c.effectiveNCPU())
			require.Equal(t, want, p.GetQuery().Nodes[0].Stats.Dop)
			require.Equal(t, 4, c.ncpu)
			fanout := c.getHiveFileFanoutNodes(&planpb.Node{}, &tree.ExternParam{}, 10)
			require.Equal(t, int(want), len(fanout))
			c.anal = &AnalyzeModule{qry: c.pn.GetQuery()}
			materialized := &planpb.Node{Stats: &planpb.Stats{Outcnt: 2 * 8192, Dop: want}}
			require.Equal(t, int(want), c.materializedScanWorkers(materialized, 0))
			spec := siriusReaderSpec{physicalNCPU: int32(c.ncpu), queryNCPU: c.queryNCPU, ncpu: int(c.effectiveNCPU())}
			require.Equal(t, want, spec.queryNCPU)
			c.Release()
			require.EqualValues(t, slots-1, tracker.Active())
		})
	}
}

func TestAdaptiveExplicitMaxDopDoesNotAcquire(t *testing.T) {
	service := "adaptive-" + uuid.NewString()
	parent, tracker := newAdaptiveCompile(t, service)
	require.NoError(t, compileAdaptivePlan(t, parent, adaptivePlan(0, false), context.Background()))
	require.EqualValues(t, 1, tracker.Active())
	for _, maxDop := range []int32{1, 2} {
		t.Run(fmt.Sprintf("max-dop-%d", maxDop), func(t *testing.T) {
			c, _ := newAdaptiveCompile(t, service)
			p := adaptivePlan(maxDop, false)
			require.NoError(t, compileAdaptivePlan(t, c, p, context.Background()))
			require.Zero(t, c.queryNCPU)
			require.EqualValues(t, 1, tracker.Active())
			require.Equal(t, maxDop, p.GetQuery().Nodes[0].Stats.Dop)
			c.Release()
		})
	}
	parent.Release()
	require.Zero(t, tracker.Active())
}

func TestAdaptiveCompileExecTypeAndNilRuntimeAreUnperturbed(t *testing.T) {
	for _, tc := range []struct {
		name           string
		heavy, runtime bool
	}{
		{name: "tp", runtime: true}, {name: "ap-multicn", heavy: true, runtime: true}, {name: "nil-runtime"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := "adaptive-" + uuid.NewString()
			var c *Compile
			var tracker *moruntime.QueryConcurrencyTracker
			if tc.runtime {
				c, tracker = newAdaptiveCompile(t, service)
			} else {
				ctrl := gomock.NewController(t)
				ls := mock_lock.NewMockLockService(ctrl)
				ls.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: service}).AnyTimes()
				proc := testutil.NewProcess(t)
				proc.Base.LockService = ls
				c = NewCompile("local:6001", "db", "select 1", "", "", &schedulerTestEngine{nodes: engine.Nodes{{Addr: "local:6001", Mcpu: 4}}}, proc, nil, false, nil, time.Now())
				c.ncpu = 4
			}
			p := adaptivePlan(0, tc.heavy)
			if !tc.heavy {
				p.GetQuery().Nodes[0].Stats.BlockNum = 0
			}
			require.NoError(t, compileAdaptivePlan(t, c, p, context.Background()))
			if tc.heavy {
				require.Equal(t, plan2.ExecTypeAP_MULTICN, c.execType)
			} else {
				require.Equal(t, plan2.ExecTypeTP, c.execType)
			}
			require.Zero(t, c.queryNCPU)
			require.Equal(t, int32(4), c.effectiveNCPU())
			if tracker != nil {
				require.Zero(t, tracker.Active())
			}
			c.Release()
		})
	}
}

func TestAdaptiveCompileErrorAndPanicRelease(t *testing.T) {
	for _, tc := range []struct {
		name  string
		panic bool
	}{{name: "error"}, {name: "recovered-panic", panic: true}} {
		t.Run(tc.name, func(t *testing.T) {
			c, tracker := newAdaptiveCompile(t, "adaptive-"+uuid.NewString())
			p := adaptivePlan(0, false)
			if tc.panic {
				p.GetQuery().Nodes[0] = &planpb.Node{NodeId: 0, NodeType: planpb.Node_PROJECT, Stats: &planpb.Stats{BlockNum: 33, Rowsize: 128}}
			} else {
				c.SetIsPrepare(true)
				p.GetQuery().Nodes[0].Stats.BlockNum = 129
			}
			err := compileAdaptivePlan(t, c, p, context.Background())
			require.Error(t, err)
			require.Zero(t, tracker.Active())
			require.Zero(t, c.queryNCPU)
			require.Nil(t, moruntime.QueryConcurrencyMarkerFromContext(c.proc.GetTopContext()))
			if c.isPrepare {
				c.clear()
			}
		})
	}
}

func TestAdaptiveNestedAndInternalCompileDeduplicate(t *testing.T) {
	service := "adaptive-" + uuid.NewString()
	parent, tracker := newAdaptiveCompile(t, service)
	parentProc := parent.proc
	previous := context.WithValue(context.Background(), struct{}{}, "parent")
	parent.proc.ReplaceTopCtx(previous)
	require.NoError(t, compileAdaptivePlan(t, parent, adaptivePlan(0, false), previous))
	require.EqualValues(t, 1, tracker.Active())
	parentDecorated := parent.adaptivePreviousTop
	child, childTracker := newAdaptiveCompile(t, service)
	child.proc.ReplaceTopCtx(parent.proc.GetTopContext())
	require.Same(t, tracker, childTracker)
	require.NoError(t, compileAdaptivePlan(t, child, adaptivePlan(0, false), parent.proc.GetTopContext()))
	require.EqualValues(t, 1, tracker.Active())
	require.Zero(t, child.queryNCPU)
	require.Equal(t, int32(4), child.effectiveNCPU())
	child.Release()
	require.EqualValues(t, 1, tracker.Active())
	parent.Release()
	require.Zero(t, tracker.Active())
	require.Nil(t, moruntime.QueryConcurrencyMarkerFromContext(parentProc.GetTopContext()))
	require.Same(t, parentDecorated, parentProc.GetTopContext())
	tp, tpTracker := newAdaptiveCompile(t, service)
	tpPlan := adaptivePlan(0, false)
	tpPlan.GetQuery().Nodes[0].Stats.BlockNum = 0
	require.NoError(t, compileAdaptivePlan(t, tp, tpPlan, context.Background()))
	require.Zero(t, tpTracker.Active())
	internal, _ := newAdaptiveCompile(t, service)
	internal.proc.ReplaceTopCtx(tp.proc.GetTopContext())
	require.NoError(t, compileAdaptivePlan(t, internal, adaptivePlan(0, false), tp.proc.GetTopContext()))
	require.EqualValues(t, 1, tpTracker.Active())
	internal.Release()
	require.Zero(t, tpTracker.Active())
	tp.Release()
}

func TestAdaptiveLifecycleResetAndDoCompileRelease(t *testing.T) {
	service := "adaptive-" + uuid.NewString()
	c, tracker := newAdaptiveCompile(t, service)
	c.execType = plan2.ExecTypeAP_ONECN
	c.pn = adaptivePlan(0, false)
	c.admitAdaptiveDOP(c.proc.GetTopContext(), adaptivePlan(0, false).GetQuery(), plan2.ExecTypeAP_ONECN)
	marker := c.adaptiveMarker
	require.EqualValues(t, 1, tracker.Active())
	require.Error(t, c.Reset(c.proc, time.Now(), nil, "retry"))
	require.Zero(t, tracker.Active())
	require.False(t, marker.Active.Load())
	require.Zero(t, c.queryNCPU)
	c2, tracker2 := newAdaptiveCompile(t, service+"-release")
	c2.admitAdaptiveDOP(c2.proc.GetTopContext(), adaptivePlan(0, false).GetQuery(), plan2.ExecTypeAP_ONECN)
	marker2 := c2.adaptiveMarker
	doCompileRelease(c2)
	require.Zero(t, tracker2.Active())
	require.False(t, marker2.Active.Load())
}

func TestAdaptiveCompileConcurrentBalance(t *testing.T) {
	service := "adaptive-" + uuid.NewString()
	_, tracker := newAdaptiveCompile(t, service)
	const workers = 8
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, _ := newAdaptiveCompile(t, service)
			p := adaptivePlan(0, false)
			require.NoError(t, compileAdaptivePlan(t, c, p, context.Background()))
			require.LessOrEqual(t, p.GetQuery().Nodes[0].Stats.Dop, int32(4))
			c.Release()
		}()
	}
	wg.Wait()
	require.Zero(t, tracker.Active())
}

func TestAdaptiveSiriusDeclineReleasesAdmission(t *testing.T) {
	service := "adaptive-" + uuid.NewString()
	c, tracker := newAdaptiveCompile(t, service)
	proc := c.proc
	ctrl := gomock.NewController(t)
	tx := mock_frontend.NewMockTxnOperator(ctrl)
	tx.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	tx.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	proc.Base.TxnOperator = tx
	backend := &siriusAdmissionBackend{accepting: true}
	rt := moruntime.ServiceRuntime(service)
	runtime := &SiriusRuntime{Engine: backend, CleanupTimeout: time.Second}
	rt.SetGlobalVariables(SiriusRuntimeKey, runtime)
	t.Cleanup(func() { rt.CompareAndDeleteGlobalVariables(SiriusRuntimeKey, runtime) })
	c.stmt = &tree.Select{}
	query := adaptivePlan(0, false)
	query.GetQuery().Headings = []string{"n"}
	query.GetQuery().Nodes[0].NodeType = planpb.Node_TABLE_SCAN
	query.GetQuery().Nodes[0].ObjRef = &planpb.ObjectRef{Obj: 42, ObjName: "t", SchemaName: "db"}
	query.GetQuery().Nodes[0].TableDef = &planpb.TableDef{DbId: 7, TblId: 42, Name: "t", Cols: []*planpb.ColDef{{Name: "n", ColId: 11, Typ: planpb.Type{Id: 11}}}}
	offloaded, err := c.tryCompileSiriusRead(WithSiriusOffload(context.Background()), query)
	require.False(t, offloaded)
	require.Error(t, err)
	require.Zero(t, tracker.Active())
	require.Zero(t, c.queryNCPU)
}

func TestAdaptiveRunReleasesAdmission(t *testing.T) {
	c, tracker := newAdaptiveCompile(t, "adaptive-"+uuid.NewString())
	p := adaptivePlan(0, false)
	c.pn = p
	require.NoError(t, c.Compile(context.Background(), p, func(*batch.Batch, *perfcounter.CounterSet) error { return nil }))
	require.EqualValues(t, 1, tracker.Active())
	_, err := c.Run(0)
	require.NoError(t, err)
	require.Zero(t, tracker.Active())
	require.Zero(t, c.queryNCPU)
}
