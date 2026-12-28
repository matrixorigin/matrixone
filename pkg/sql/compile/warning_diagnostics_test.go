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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type blockingWarningSession struct {
	entered chan struct{}
	resume  chan struct{}
	budget  *process.WarningDiagnosticBudget
}

func (*blockingWarningSession) GetTempTable(string, string) (string, bool) { return "", false }
func (*blockingWarningSession) AddTempTable(string, string, string)        {}
func (*blockingWarningSession) RemoveTempTable(string, string)             {}
func (*blockingWarningSession) RemoveTempTableByRealName(string, string)   {}
func (*blockingWarningSession) GetSqlModeNoAutoValueOnZero() (bool, bool)  { return false, false }
func (s *blockingWarningSession) NewWarningDiagnosticBatch() *process.WarningDiagnosticBatch {
	close(s.entered)
	<-s.resume
	return process.NewWarningDiagnosticBatch(2, true, s.budget)
}
func (*blockingWarningSession) PublishWarningDiagnosticBatch(b *process.WarningDiagnosticBatch) {
	b.Discard()
}

func TestWarningBatchDoesNotReopenAfterAttemptCloses(t *testing.T) {
	proc := testutil.NewProcess(t)
	sink := &blockingWarningSession{entered: make(chan struct{}), resume: make(chan struct{}), budget: process.NewWarningDiagnosticBudget(4096)}
	proc.Session = sink
	c := &Compile{proc: proc}
	result := make(chan *process.WarningDiagnosticBatch, 1)
	go func() { result <- c.ensureWarningBatch() }()
	<-sink.entered
	c.finishWarnings(false)
	close(sink.resume)
	require.Nil(t, <-result)
	require.Nil(t, c.ensureWarningBatch(), "late producers cannot create a new generation")
	require.Zero(t, sink.budget.Used())
}

func TestWarningNestedAttemptTransfersOwnership(t *testing.T) {
	proc := testutil.NewProcess(t)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(parent)
	c := &Compile{proc: proc}
	child := c.ensureWarningBatch()
	require.NotNil(t, child)
	c.bindWarningBatch(child)
	child.AddWarning(1265, func() string { return "invalid" })
	c.finishWarnings(true)
	c.restoreWarningBindings()
	require.Same(t, parent, proc.GetWarningDiagnosticBatch())
	total, records, owner, charge, _ := parent.Take()
	require.EqualValues(t, 1, total)
	require.Equal(t, []process.WarningDiagnostic{{Level: "Warning", Code: 1265, Message: "invalid"}}, records)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

func TestRemoteWarningsBoundedAndMergedOnce(t *testing.T) {
	message := strings.Repeat("\\\"", 600)
	envelope := remoteTerminalEnvelope{WarningTotal: 4, WarningRecords: []process.WarningDiagnostic{
		{Level: "Warning", Code: 1265, Message: message},
		{Level: "Warning", Code: 1265, Message: message},
	}}
	base, err := marshalRemoteTerminalWithWarnings(remoteTerminalEnvelope{WarningTotal: 4}, 1<<20)
	require.NoError(t, err)
	encoded, err := marshalRemoteTerminalWithWarnings(envelope, len(base)+len(message)*2+100)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), len(base)+len(message)*2+100)
	var decoded remoteTerminalEnvelope
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.EqualValues(t, 4, decoded.WarningTotal)
	require.Len(t, decoded.WarningRecords, 1)

	budget := process.NewWarningDiagnosticBudget(4096)
	target := process.NewWarningDiagnosticBatch(10, true, budget)
	sender := &messageSenderOnClient{warningBatch: target}
	require.NoError(t, sender.dealRemoteTerminal(encoded, true))
	require.NoError(t, sender.dealRemoteTerminal(encoded, true))
	total, records, owner, charge, _ := target.Take()
	require.EqualValues(t, 4, total)
	require.Len(t, records, 1)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

func TestWarningRetryDiscardsOldGeneration(t *testing.T) {
	proc := testutil.NewProcess(t)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(10, true, budget)
	proc.SetWarningDiagnosticBatch(parent)
	first := &Compile{proc: proc}
	old := first.ensureWarningBatch()
	first.bindWarningBatch(old)
	old.AddWarning(1265, func() string { return "rolled back" })
	first.finishWarnings(false)
	old.AddWarning(1265, func() string { t.Fatal("late producer was not sealed"); return "" })
	first.restoreWarningBindings()

	second := &Compile{proc: proc}
	current := second.ensureWarningBatch()
	second.bindWarningBatch(current)
	current.AddWarning(1265, func() string { return "committed" })
	second.finishWarnings(true)
	second.restoreWarningBindings()
	total, records, owner, charge, _ := parent.Take()
	require.EqualValues(t, 1, total)
	require.Equal(t, "committed", records[0].Message)
	owner.Release(charge)
	require.Zero(t, budget.Used())
}

func TestWarningBatchGenerationSurvivesCompileReuse(t *testing.T) {
	proc := newIssue27261Process(t)
	sink := &blockingWarningSession{entered: make(chan struct{}), resume: make(chan struct{}), budget: process.NewWarningDiagnosticBudget(4096)}
	proc.Session = sink
	c := allocateNewCompile(proc)
	result := make(chan *process.WarningDiagnosticBatch, 1)
	go func() { result <- c.ensureWarningBatch() }()
	<-sink.entered

	pool := &singleCompilePool{}
	c.releaseToPool(pool)
	next := allocateNewCompileFromPool(newIssue27261Process(t), pool)
	defer next.Release()
	require.Same(t, c, next)
	close(sink.resume)
	require.Nil(t, <-result, "old batch cannot attach to a reused Compile")
	require.Nil(t, next.warningBatch.Load())
	require.Zero(t, sink.budget.Used())
}

func TestGroupConcatWritePolicy(t *testing.T) {
	for _, tc := range []struct {
		stmt   tree.Statement
		ignore bool
	}{
		{&tree.Insert{}, false},
		{&tree.Insert{OnDuplicateUpdate: tree.UpdateExprs{nil}}, true},
		{&tree.Update{}, false},
		{&tree.Update{Ignore: true}, true},
		{&tree.Replace{}, false},
		{&tree.Delete{}, false},
		{&tree.Delete{Ignore: true}, true},
	} {
		proc := testutil.NewProcess(t)
		c := &Compile{stmt: tc.stmt, proc: proc}
		BindStatementRuntimeProfile(proc, tc.stmt)
		for _, mode := range []string{"", "STRICT_TRANS_TABLES", "STRICT_ALL_TABLES", "TRADITIONAL"} {
			proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return mode, nil })
			wantStrict := mode != "" && !tc.ignore
			require.Equal(t, wantStrict, proc.StrictDataWrite())
			require.Equal(t, !wantStrict, c.needsWriteWarnings())
		}
		proc.Free()
	}

	// CTAS population enforces strict write policy without classifying as an
	// ordinary INSERT/DML for legacy 4.2-dev division-by-zero checks.
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("CreateTableAsSelect", "", false)
	c := &Compile{stmt: &tree.Insert{}, proc: proc}
	for _, mode := range []string{"", "STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO"} {
		proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return mode, nil })
		wantStrict := mode != ""
		require.True(t, proc.IsDataWrite())
		require.Equal(t, wantStrict, proc.StrictDataWrite())
		require.Equal(t, !wantStrict, c.needsWriteWarnings())
	}
}

func TestIgnoreWarningAttemptFailureDiscardsDiagnostics(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(64, false, budget)
	defer parent.Discard()
	proc.SetWarningDiagnosticBatch(parent)
	c := &Compile{proc: proc}
	child := c.ensureWarningBatch()
	require.NotNil(t, child)
	c.bindWarningBatch(child)
	child.AddWarning(3819, func() string { return "old" })
	c.finishRunWarnings(false)
	c.restoreWarningBindings()
	child.AddWarning(1062, func() string { return "late" })
	require.False(t, parent.Warned())
	require.Zero(t, budget.Used())
	c2 := &Compile{proc: proc}
	retry := c2.ensureWarningBatch()
	require.NotNil(t, retry)
	c2.bindWarningBatch(retry)
	retry.AddWarning(1062, func() string { return "current" })
	c2.finishRunWarnings(true)
	c2.restoreWarningBindings()
	total, records, owner, charge, _ := parent.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 1, total)
	require.Equal(t, "current", records[0].Message)
}

func TestIgnoreCheckProtocolPlacement(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	proc := c.proc
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	rt := runtime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	fn, err := function.GetFunctionByName(proc.Ctx, "_check_constraint_assert", []types.Type{types.T_bool.ToType(), types.T_varchar.ToType(), types.T_bool.ToType()})
	require.NoError(t, err)
	node := &plan.Node{FilterList: []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID()}}}}}}
	scope := newShuffleGroupInputScope(t, 2)
	old, found := rt.GetGlobalVariables(runtime.ClusterService)
	cluster := &schedulerTestCluster{cns: []metadata.CNService{{ServiceID: "worker", PipelineServiceAddress: scope.NodeInfo.Addr, QueryAddress: "worker:6002"}}}
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	defer func() {
		if found {
			rt.SetGlobalVariables(runtime.ClusterService, old)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.ClusterService, cluster)
		}
	}()
	proc.Base.QueryClient = &warningVersionClient{version: 15}
	rt.SetGlobalVariables(runtime.MOProtocolVersion, int64(15))
	wireScope := &Scope{Proc: proc, RootOp: constructRestrict(node, node.FilterList)}
	_, err = encodeScope(wireScope)
	require.NoError(t, err)
	require.Same(t, scope, c.ensureCoordinatorOnlyFunctions(node, []*Scope{scope})[0])
	rt.SetGlobalVariables(runtime.MOProtocolVersion, int64(14))
	_, err = encodeScope(wireScope)
	require.ErrorContains(t, err, "MORPC protocol version 15")
	merged := c.ensureCoordinatorOnlyFunctions(node, []*Scope{scope})
	require.Len(t, merged, 1)
	require.NotSame(t, scope, merged[0])
	require.Equal(t, Merge, merged[0].Magic)
	require.Same(t, scope, merged[0].PreScopes[0])
	strict, err := function.GetFunctionByName(proc.Ctx, "_check_constraint_assert", []types.Type{types.T_bool.ToType(), types.T_varchar.ToType()})
	require.NoError(t, err)
	node.FilterList[0].GetF().Func.Obj = strict.GetEncodedOverloadID()
	wireScope.RootOp = constructRestrict(node, node.FilterList)
	_, err = encodeScope(wireScope)
	require.NoError(t, err)
}

type warningVersionClient struct {
	fakeQueryClient
	version int64
}

func (c *warningVersionClient) SendMessage(_ context.Context, _ string, _ *query.Request) (*query.Response, error) {
	return &query.Response{GetProtocolVersion: &query.GetProtocolVersionResponse{Version: c.version}}, nil
}

func TestIgnoreWarningMixedProtocol(t *testing.T) {
	c := newCompileForShuffleGroupTest(t)
	proc := c.proc
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	rt := runtime.ServiceRuntime(proc.GetService())
	old, found := rt.GetGlobalVariables(runtime.ClusterService)
	cluster := &schedulerTestCluster{cns: []metadata.CNService{{ServiceID: "worker", PipelineServiceAddress: "worker:6001", QueryAddress: "worker:6002"}}}
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	defer func() {
		if found {
			rt.SetGlobalVariables(runtime.ClusterService, old)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.ClusterService, cluster)
		}
	}()
	rt.SetGlobalVariables(runtime.MOProtocolVersion, int64(15))
	defer rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	qc := &warningVersionClient{version: 14}
	proc.Base.QueryClient = qc
	// Overload 1 is the explicit IGNORE assertion on R2.
	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: int64(function.CHECK_CONSTRAINT_ASSERT)<<32 | 1}}}}
	node := &plan.Node{FilterList: []*plan.Expr{expr}}
	scope := newShuffleGroupInputScope(t, 2)
	scope.NodeInfo = engine.Node{Id: "worker", Addr: "worker:6001", Mcpu: 2}
	c.cnList = engine.Nodes{scope.NodeInfo}
	t.Run("placement", func(t *testing.T) {
		merged := c.ensureCoordinatorOnlyFunctions(node, []*Scope{scope})
		require.NotSame(t, scope, merged[0])
	})
	for i, ins := range []*pipeline.Instruction{
		{TableScan: &pipeline.TableScan{FilterExprs: []*plan.Expr{expr}}},
		{HashJoin: &pipeline.HashJoin{DuplicateWarningName: "uk"}},
		{DedupJoin: &pipeline.DedupJoin{OnDuplicateAction: plan.Node_IGNORE}},
		{HashBuild: &pipeline.HashBuild{IsDedup: true, OnDuplicateAction: plan.Node_IGNORE}},
		{HashJoin: &pipeline.HashJoin{NonEqCond: expr}},
		{ExternalScan: &pipeline.ExternalScan{Filter: expr}},
		{LoopJoin: &pipeline.LoopJoin{NonEqCond: expr}},
		{RuntimeFilters: []*plan.Expr{expr}},
		{Filters: []*plan.Expr{expr}},
		{ProjectList: []*plan.Expr{expr}},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			p := &pipeline.Pipeline{Children: []*pipeline.Pipeline{{InstructionList: []*pipeline.Instruction{ins}}}}
			qc.version = 14
			require.ErrorContains(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p), "MORPC protocol version 15")
			qc.version = 15
			require.NoError(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p))
		})
	}
	qc.version = 15
	require.Same(t, scope, c.ensureCoordinatorOnlyFunctions(node, []*Scope{scope})[0])
	t.Run("unknown_target", func(t *testing.T) {
		p := &pipeline.Pipeline{Node: &pipeline.NodeInfo{Addr: "unregistered:6001"}, DataSource: &pipeline.Source{Expr: expr}}
		require.ErrorContains(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p), "MORPC protocol version 15")
		p.Node.Addr = "worker:6001"
		require.NoError(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p))
		qc.version = 14
		require.ErrorContains(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p), "MORPC protocol version 15")
	})
}

func TestIgnoreHashJoinWarningRoundTrip(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := runtime.ServiceRuntime(proc.GetService())
	old, found := rt.GetGlobalVariables(runtime.ClusterService)
	cluster := &schedulerTestCluster{cns: []metadata.CNService{{ServiceID: "worker", PipelineServiceAddress: "worker:6001", QueryAddress: "worker:6002"}}}
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	defer func() {
		if found {
			rt.SetGlobalVariables(runtime.ClusterService, old)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.ClusterService, cluster)
		}
	}()
	proc.Base.QueryClient = &warningVersionClient{version: 15}
	arg := hashjoin.NewArgument()
	defer arg.Release()
	arg.JoinType = plan.Node_ANTI
	col := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
	arg.EqConds = [][]*plan.Expr{{col}, {col}}
	arg.LeftTypes = []types.Type{types.T_int32.ToType()}
	arg.RightTypes = []types.Type{types.T_int32.ToType()}
	arg.DuplicateWarningName = "uk"
	arg.DuplicateWarningTypes = []plan.Type{{Id: int32(types.T_int32)}}
	clone := dupOperatorWithContext(arg, 0, 1, newOperatorDupContext()).(*hashjoin.HashJoin)
	defer clone.Release()
	require.Equal(t, arg.DuplicateWarningName, clone.DuplicateWarningName)
	require.Equal(t, arg.DuplicateWarningTypes, clone.DuplicateWarningTypes)
	data, err := encodeScope(&Scope{Proc: proc, NodeInfo: engine.Node{Addr: "worker:6001"}, RootOp: clone})
	require.NoError(t, err)
	decoded, err := decodeScope(data, proc, true, nil)
	require.NoError(t, err)
	restored := decoded.RootOp.(*hashjoin.HashJoin)
	defer decoded.release()
	require.Equal(t, arg.DuplicateWarningName, restored.DuplicateWarningName)
	require.Equal(t, arg.DuplicateWarningTypes, restored.DuplicateWarningTypes)
}

func TestIgnoreJoinMixedProtocolPlacement(t *testing.T) {
	local := engine.Node{Id: "coordinator", Addr: "local:6001", Mcpu: 2}
	worker := engine.Node{Id: "worker", Addr: "worker:6001", Mcpu: 2}
	for _, joinType := range []plan.Node_JoinType{plan.Node_ANTI, plan.Node_DEDUP} {
		t.Run(joinType.String(), func(t *testing.T) {
			c := newCompileForShuffleJoinTest(t, engine.Nodes{worker})
			c.addr = local.Addr
			rt := runtime.ServiceRuntime(c.proc.GetService())
			old, found := rt.GetGlobalVariables(runtime.ClusterService)
			cluster := &schedulerTestCluster{cns: []metadata.CNService{{ServiceID: worker.Id, PipelineServiceAddress: worker.Addr, QueryAddress: "worker:6002"}}}
			rt.SetGlobalVariables(runtime.ClusterService, cluster)
			defer func() {
				if found {
					rt.SetGlobalVariables(runtime.ClusterService, old)
				} else {
					rt.CompareAndDeleteGlobalVariables(runtime.ClusterService, cluster)
				}
			}()
			c.proc.Base.QueryClient = &warningVersionClient{version: 14}
			c.proc.SetStmtProfile(&process.StmtProfile{})
			c.proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
			node := newShuffleJoinTestNode(2)
			node.JoinType = joinType
			node.DedupColName = "uk"
			node.DedupColTypes = []plan.Type{{Id: int32(types.T_int64)}}
			node.OnDuplicateAction = plan.Node_IGNORE
			node.Stats.HashmapStats.Shuffle = joinType == plan.Node_ANTI
			col := node.OnList[0].GetF().Args[0]
			left := &plan.Node{Stats: &plan.Stats{Dop: 2}, ProjectList: []*plan.Expr{col}}
			right := &plan.Node{Stats: &plan.Stats{Dop: 2}, ProjectList: []*plan.Expr{col}}
			probe := newShuffleJoinTestScope(t, worker, 2)
			build := newShuffleJoinTestScope(t, worker, 2)
			result := c.compileJoin(node, left, right, []*Scope{probe}, []*Scope{build})
			for _, root := range result {
				defer root.release()
			}
			require.False(t, node.Stats.HashmapStats.Shuffle)
			require.Len(t, result, 1)
			require.True(t, sameExecutionAddr(result[0].NodeInfo.Addr, local.Addr))
		})
	}
}

func TestIgnoreWarningLateRemoteTerminalAfterRetry(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	budget := process.NewWarningDiagnosticBudget(4096)
	parent := process.NewWarningDiagnosticBatch(64, false, budget)
	defer parent.Discard()
	proc.SetWarningDiagnosticBatch(parent)
	first := &Compile{proc: proc}
	old := first.ensureWarningBatch()
	require.NotNil(t, old)
	first.bindWarningBatch(old)
	sender := &messageSenderOnClient{warningBatch: old}
	encoded, err := json.Marshal(remoteTerminalEnvelope{WarningTotal: 1, WarningRecords: []process.WarningDiagnostic{{Level: "Warning", Code: 3819, Message: "old worker"}}})
	require.NoError(t, err)
	ready, proceed, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		close(ready)
		<-proceed
		finished <- sender.dealRemoteTerminal(encoded, true)
	}()
	<-ready
	first.finishRunWarnings(false)
	first.restoreWarningBindings()
	second := &Compile{proc: proc}
	current := second.ensureWarningBatch()
	second.bindWarningBatch(current)
	current.AddWarning(1062, func() string { return "retry worker" })
	close(proceed)
	require.NoError(t, <-finished)
	second.finishRunWarnings(true)
	second.restoreWarningBindings()
	total, records, owner, charge, _ := parent.Take()
	defer owner.Release(charge)
	require.EqualValues(t, 1, total)
	require.Equal(t, []process.WarningDiagnostic{{Level: "Warning", Code: 1062, Message: "retry worker"}}, records)
}

type targetedWarningVersionClient struct {
	fakeQueryClient
	versions map[string]int64
	calls    []string
}

func (c *targetedWarningVersionClient) SendMessage(_ context.Context, address string, _ *query.Request) (*query.Response, error) {
	c.calls = append(c.calls, address)
	version, ok := c.versions[address]
	if !ok {
		return nil, moerr.NewBackendCannotConnectNoCtx()
	}
	return &query.Response{GetProtocolVersion: &query.GetProtocolVersionResponse{Version: version}}, nil
}

func TestIgnoreWarningTargetedProtocol(t *testing.T) {
	local := engine.Node{Id: "coordinator", Addr: "local:6001", Mcpu: 2}
	c := newCompileForShuffleJoinTest(t, engine.Nodes{local})
	proc := c.proc
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
	rt := runtime.ServiceRuntime(proc.GetService())
	old, found := rt.GetGlobalVariables(runtime.ClusterService)
	oldVersion, _ := rt.GetGlobalVariables(runtime.MOProtocolVersion)
	cluster := &schedulerTestCluster{cns: []metadata.CNService{
		{ServiceID: "unreachable", PipelineServiceAddress: "unreachable:6001", QueryAddress: "unreachable:6002"},
		{ServiceID: "unrelated", PipelineServiceAddress: "unrelated:6001", QueryAddress: "unrelated:6002", WorkState: metadata.WorkState_Draining},
		{ServiceID: "worker", PipelineServiceAddress: "worker:6001", QueryAddress: "worker:6002"},
		{ServiceID: "child", PipelineServiceAddress: "child:6001", QueryAddress: "child:6002"},
	}}
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	rt.SetGlobalVariables(runtime.MOProtocolVersion, int64(15))
	defer func() {
		rt.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
		if found {
			rt.SetGlobalVariables(runtime.ClusterService, old)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.ClusterService, cluster)
		}
	}()
	qc := &targetedWarningVersionClient{versions: map[string]int64{"worker:6002": 15, "child:6002": 15, "unrelated:6002": 14}}
	proc.Base.QueryClient = qc
	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: int64(function.CHECK_CONSTRAINT_ASSERT)<<32 | 1}}}}
	t.Run("local_filter", func(t *testing.T) {
		qc.calls = nil
		scope := newShuffleJoinTestScope(t, local, 2)
		node := &plan.Node{FilterList: []*plan.Expr{expr}}
		result := c.ensureCoordinatorOnlyFunctions(node, []*Scope{scope})
		for _, root := range result {
			defer root.release()
		}
		require.Empty(t, qc.calls)
		require.Same(t, scope, result[0])
		require.Equal(t, 2, result[0].NodeInfo.Mcpu)
	})
	t.Run("local_join", func(t *testing.T) {
		qc.calls = nil
		node := newShuffleJoinTestNode(2)
		node.JoinType = plan.Node_ANTI
		node.DedupColName = "uk"
		node.DedupColTypes = []plan.Type{{Id: int32(types.T_int64)}}
		node.OnDuplicateAction = plan.Node_IGNORE
		col := node.OnList[0].GetF().Args[0]
		left := &plan.Node{Stats: &plan.Stats{Dop: 2}, ProjectList: []*plan.Expr{col}}
		right := &plan.Node{Stats: &plan.Stats{Dop: 2}, ProjectList: []*plan.Expr{col}}
		probe := newShuffleJoinTestScope(t, local, 2)
		build := newShuffleJoinTestScope(t, local, 2)
		result := c.compileJoin(node, left, right, []*Scope{probe}, []*Scope{build})
		for _, root := range result {
			defer root.release()
		}
		require.Empty(t, qc.calls)
		require.True(t, node.Stats.HashmapStats.Shuffle)
		require.Len(t, result, 1)
		require.Equal(t, 2, result[0].NodeInfo.Mcpu)
	})
	t.Run("targeted", func(t *testing.T) {
		qc.calls = nil
		require.True(t, supportsRemoteIgnoreWarnings(proc, "worker:6001"))
		require.Equal(t, []string{"worker:6002"}, qc.calls)
		require.False(t, supportsRemoteIgnoreWarnings(proc, "unrelated:6001"))
		require.False(t, supportsRemoteIgnoreWarnings(proc, "unreachable:6001"))
		require.False(t, supportsRemoteIgnoreWarnings(proc, "missing:6001"))
	})
	t.Run("nested_pipeline", func(t *testing.T) {
		qc.calls = nil
		p := &pipeline.Pipeline{
			Node: &pipeline.NodeInfo{Addr: "worker:6001"},
			Children: []*pipeline.Pipeline{{Children: []*pipeline.Pipeline{{
				Node:       &pipeline.NodeInfo{Addr: "child:6001"},
				DataSource: &pipeline.Source{Expr: expr},
			}}}},
		}
		require.NoError(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p))
		require.Equal(t, []string{"worker:6002", "child:6002"}, qc.calls)
		qc.versions["child:6002"] = 14
		defer func() { qc.versions["child:6002"] = 15 }()
		require.Error(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p))
		p.Children[0].Children[0].Node.Addr = "missing:6001"
		require.Error(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p))
	})
	t.Run("nested_missing_target", func(t *testing.T) {
		// With every advertised CN compatible, a missing nested address
		// must still fail closed even when the root address is known.
		qc.versions["unrelated:6002"] = 15
		qc.versions["unreachable:6002"] = 15
		defer func() {
			qc.versions["unrelated:6002"] = 14
			delete(qc.versions, "unreachable:6002")
		}()
		p := &pipeline.Pipeline{
			Node: &pipeline.NodeInfo{Addr: "worker:6001"},
			Children: []*pipeline.Pipeline{{Children: []*pipeline.Pipeline{{
				Node:       &pipeline.NodeInfo{Addr: "missing:6001"},
				DataSource: &pipeline.Source{Expr: expr},
			}}}},
		}
		require.Error(t, validateRemoteIgnoreCheckPipelineProtocol(proc, p))
	})
	t.Run("nil_context", func(t *testing.T) {
		qc.calls = nil
		parent := proc.Ctx
		proc.Ctx = nil
		defer func() { proc.Ctx = parent }()
		require.NotPanics(t, func() {
			require.True(t, supportsRemoteIgnoreWarnings(proc, "worker:6001"))
		})
		require.Equal(t, []string{"worker:6002"}, qc.calls)
	})
}
