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
	"math"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

type checkedSourceCanonical struct {
	engine.Relation
	handle engine.Relation
}

func (c checkedSourceCanonical) NewRelationHandle() engine.Relation { return c.handle }

type rejectingPublishedRanges struct {
	engine.RelData
	err error
}

func (r rejectingPublishedRanges) AttachTombstones(engine.Tombstoner) error { return r.err }

func TestPublishedViewSourceReaderIdentity(t *testing.T) {
	for _, tc := range []struct {
		name       string
		remote     bool
		cn         int32
		historical bool
		failure    string
	}{
		{name: "coordinator", cn: 1},
		{name: "coordinator historical", cn: 1, historical: true},
		{name: "worker singleton", remote: true, cn: 1},
		{name: "worker historical", remote: true, cn: 2, historical: true},
		{name: "worker blocks", remote: true, cn: 2},
		{name: "worker block tombstone attachment fails", remote: true, cn: 2, failure: "tombstones"},
		{name: "worker logical ID change", remote: true, cn: 2, failure: "logical"},
		{name: "worker timestamp drift", remote: true, cn: 2, failure: "ts"},
		{name: "lock to init version change", cn: 1, failure: "version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			defer proc.Free()
			tx := mock.NewMockTxnOperator(ctrl)
			proc.Base.TxnOperator = tx
			ts := timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 9}
			tx.EXPECT().Txn().Return(txn.TxnMeta{ID: []byte("D"), SnapshotTS: ts}).AnyTimes()
			tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			tx.EXPECT().GetWorkspace().Return(mock.NewMockWorkspace(ctrl)).AnyTimes()
			proc.ReplaceTopCtx(defines.AttachAccountId(proc.GetTopContext(), 4))
			eng := mock.NewMockEngine(ctrl)
			c := &Compile{proc: proc, e: eng, execType: plan2.ExecTypeTP}
			def := &plan.TableDef{DbId: 8, DbName: "source", TblId: 11, LogicalId: 12, Name: "target", TableType: catalog.SystemOrdinaryRel}
			n := &plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: def, ObjRef: &plan.ObjectRef{Obj: 11, ObjName: "target", SchemaName: "source", SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 23}}}
			scanTxn, scanTS := tx, ts
			if tc.historical {
				scanTS.LogicalTime--
				n.ScanSnapshot = &plan.Snapshot{TS: &scanTS}
				// A different scan already selected a clone. Neither scheduling
				// nor readers should use it or overwrite it.
				if tc.remote {
					// A distributed scan must not create a shared clone while
					// collecting tombstones for its worker.
					defer func() { require.Nil(t, proc.GetCloneTxnOperator()) }()
				} else {
					unrelated := mock.NewMockTxnOperator(ctrl)
					proc.SetCloneTxnOperator(unrelated)
					defer func() { require.Same(t, unrelated, proc.GetCloneTxnOperator()) }()
				}
				scanTxn = mock.NewMockTxnOperator(ctrl)
				scanTxn.EXPECT().Txn().Return(txn.TxnMeta{ID: []byte("D"), SnapshotTS: scanTS}).AnyTimes()
				scanTxn.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
				scanTxn.EXPECT().GetWorkspace().Return(mock.NewMockWorkspace(ctrl)).AnyTimes()
				opens := 2 // scheduling and initialization; local ranges reuse the handle
				if tc.remote {
					opens++
				}
				tx.EXPECT().CloneSnapshotOp(scanTS).Return(scanTxn).Times(opens)
			}
			s := newScope(Remote)
			defer s.release()
			s.Proc = proc.NewNoContextChildProc(0)
			s.Proc.BuildPipelineContext(proc.Base.GetContextBase().BuildQueryCtx(proc.GetTopContext()))
			s.DataSource = &Source{node: n}
			s.NodeInfo = engine.Node{CNCNT: tc.cn, Mcpu: 1, Data: readutil.BuildEmptyRelData()}
			var deletedBlock types.Blockid
			if tc.remote && !tc.historical {
				tombstones := readutil.NewEmptyTombstoneData()
				require.NoError(t, tombstones.AppendInMemory(types.NewRowid(&deletedBlock, 1)))
				require.NoError(t, s.NodeInfo.Data.AttachTombstones(tombstones))
			}
			if tc.remote && tc.cn == 1 {
				// A worker-local count would ignore the supplied workspace delete.
				n.AggList = []*plan.Expr{zmAggFuncExpr("starcount", zmAggConstExpr(), 0)}
				s.setRootOperator(constructTableScan(n))
				s.setRootOperator(group.NewArgument())
				s.setRootOperator(group.NewArgumentMergeGroup())
			}
			checkTenant := func(ctx context.Context) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, uint32(23), account)
			}
			opened := func(actual *plan.TableDef) *mock.MockRelation {
				db, handle := mock.NewMockDatabase(ctrl), mock.NewMockRelation(ctrl)
				eng.EXPECT().Database(gomock.Any(), "source", scanTxn).DoAndReturn(func(ctx context.Context, _ string, _ client.TxnOperator) (engine.Database, error) {
					checkTenant(ctx)
					return db, nil
				})
				db.EXPECT().GetDatabaseId(gomock.Any()).Return("8")
				// The canonical relation has no methods usable for identity or IO.
				db.EXPECT().Relation(gomock.Any(), "target", proc).Return(checkedSourceCanonical{handle: handle}, nil)
				handle.EXPECT().GetDBID(gomock.Any()).Return(uint64(8)).AnyTimes()
				handle.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()
				handle.EXPECT().GetTableDef(gomock.Any()).Return(actual).AnyTimes()
				return handle
			}
			// Scheduling checks a different handle and precedes source initialization.
			scheduled := opened(def)
			if tc.remote && tc.historical {
				c.addr = "local:6001"
				c.cnList = engine.Nodes{{Addr: c.addr, Mcpu: 1}, {Addr: "worker:6001", Mcpu: 1}}
				n.Stats = &plan.Stats{BlockNum: int32(plan2.BlockThresholdForOneCN + 1)}
				tombstones := readutil.NewEmptyTombstoneData()
				scheduled.EXPECT().CollectTombstones(gomock.Any(), c.TxnOffset, engine.TombstoneCollectPolicy(engine.Policy_CollectAllTombstones)).Do(
					func(ctx context.Context, _ int, _ engine.TombstoneCollectPolicy) { checkTenant(ctx) },
				).Return(tombstones, nil)
				nodes, err := c.generateNodes(n)
				require.NoError(t, err)
				require.Len(t, nodes, 2)
				require.Equal(t, "worker:6001", nodes[1].Addr)
				require.Same(t, tombstones, nodes[1].Data.GetTombstones())
				s.NodeInfo = nodes[1]
			} else {
				_, _, _, err := c.handleDbRelContext(n, false)
				require.NoError(t, err)
			}
			active := *def
			if tc.failure == "version" {
				active.Version++
			}
			handle := opened(&active)
			err := c.compileTableScanDataSource(s)
			if tc.failure == "version" {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				return
			}
			require.NoError(t, err)
			run := s
			if tc.remote {
				if tc.failure == "ts" {
					s.DataSource.Timestamp.LogicalTime++
				}
				wire, err := encodeScope(s)
				require.NoError(t, err)
				run, err = decodeScope(wire, proc, true, eng)
				require.NoError(t, err)
				defer run.release()
				run.Proc.BuildPipelineContext(proc.Base.GetContextBase().BuildQueryCtx(proc.GetTopContext()))
				require.Equal(t, uint32(23), uint32(run.DataSource.AccountId.TenantId))
				workerDef := *def
				if tc.failure == "logical" {
					workerDef.LogicalId++
				}
				if tc.failure != "ts" {
					handle = opened(&workerDef)
				}
			}
			// The runtime hint is not the checked identity. Both local and
			// worker readers must use the publisher already used for Ranges.
			run.DataSource.AccountId = &plan.PubInfo{TenantId: 4}
			if tc.failure == "logical" || tc.failure == "ts" {
				_, err = run.buildReaders(c)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
				return
			}
			var ranges engine.RelData = readutil.BuildEmptyRelData()
			if tc.failure == "tombstones" {
				ranges = rejectingPublishedRanges{RelData: ranges, err: moerr.NewInternalErrorNoCtx("cannot apply coordinator tombstones")}
			}
			handle.EXPECT().Ranges(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ engine.RangesParam) (engine.RelData, error) {
				checkTenant(ctx)
				return ranges, nil
			})
			if rejected, ok := ranges.(rejectingPublishedRanges); ok {
				shipped := run.NodeInfo.Data
				_, err = run.buildReaders(c)
				require.ErrorIs(t, err, rejected.err)
				require.Same(t, shipped, run.NodeInfo.Data)
				return
			}
			stop := moerr.NewInternalErrorNoCtx("reader fixture reached")
			if tc.remote && tc.cn > 1 {
				eng.EXPECT().BuildBlockReaders(gomock.Any(), proc, scanTS, nil, def, ranges, 1, gomock.Any()).Do(func(ctx context.Context, _ any, _ timestamp.Timestamp, _ *plan.Expr, _ *plan.TableDef, data engine.RelData, _ int, _ ...engine.FilterHint) {
					checkTenant(ctx)
					if !tc.historical {
						tombstones := data.GetTombstones()
						require.NotNil(t, tombstones)
						require.Equal(t, []int64{0, 2}, tombstones.ApplyInMemTombstones(&deletedBlock, []int64{0, 1, 2}, nil))
					}
				}).Return(nil, stop)
			} else {
				handle.EXPECT().BuildReaders(gomock.Any(), proc, nil, ranges, 1, 0, false, engine.TombstoneApplyPolicy(engine.Policy_CheckAll), gomock.Any()).Do(func(ctx context.Context, _ any, _ *plan.Expr, data engine.RelData, _, _ int, _ bool, _ engine.TombstoneApplyPolicy, _ engine.FilterHint) {
					checkTenant(ctx)
					if tc.remote {
						tombstones := data.GetTombstones()
						require.NotNil(t, tombstones)
						require.Equal(t, []int64{0, 2}, tombstones.ApplyInMemTombstones(&deletedBlock, []int64{0, 1, 2}, nil))
					}
				}).Return(nil, stop)
			}
			_, err = run.buildReaders(c)
			require.ErrorIs(t, err, stop)
			require.False(t, run.StarCountOnly)
		})
	}
}

func TestPublishedViewRemoteFragmentAdmission(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Ctx = defines.AttachAccountId(proc.Ctx, 4)
	proc.Base.SessionInfo.TimeZone = time.UTC
	ctrl := gomock.NewController(t)
	tx := mock.NewMockTxnOperator(ctrl)
	proc.Base.TxnOperator = tx
	current := timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 9}
	meta := txn.TxnMeta{ID: []byte("D"), SnapshotTS: current}
	tx.EXPECT().Txn().Return(meta).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(mock.NewMockWorkspace(ctrl)).AnyTimes()
	c := &Compile{proc: proc, publishedView: &publishedViewExecution{txnID: "D", snapshot: current}}
	def := &plan.TableDef{DbId: 8, DbName: "source", TblId: 11, LogicalId: 12, Name: "target", TableType: catalog.SystemOrdinaryRel}
	n := &plan.Node{NodeType: plan.Node_TABLE_SCAN, TableDef: def, ObjRef: &plan.ObjectRef{Obj: 11, ObjName: "target", SchemaName: "source", PubInfo: &plan.PubInfo{TenantId: 23}}}
	older := timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 8}
	historical := *n
	historical.ScanSnapshot = &plan.Snapshot{TS: &older}
	live := &Source{node: n, TableDef: def, Timestamp: current}
	fragment := &Scope{Proc: proc, ScopeAnalyzer: NewScopeAnalyzer(), PreScopes: []*Scope{
		{Proc: proc, DataSource: &Source{node: &historical, TableDef: def, Timestamp: older}},
		{Proc: proc, PreScopes: []*Scope{{Proc: proc, DataSource: live}}},
	}}
	require.NoError(t, fragment.checkPublishedFragment(proc.Ctx, current))
	for _, failure := range []string{"timestamp", "definition"} {
		t.Run(failure, func(t *testing.T) {
			saved := *live
			t.Cleanup(func() { *live = saved })
			if failure == "timestamp" {
				live.Timestamp = older
			} else {
				other := *def
				other.Version++
				live.TableDef = &other
			}
			// No stream can be opened for invalid initialized child metadata.
			sender, err := fragment.remoteRun(c)
			require.Nil(t, sender)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
		})
	}
	t.Run("wire snapshot", func(t *testing.T) {
		tx.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{Txn: meta}, nil)
		_, _, data, _, err := prepareRemoteRunSendingData("", fragment, proc, nil, uuid.Nil, c.publishedView)
		require.NoError(t, err)
		var info pipeline.ProcessInfo
		require.NoError(t, info.Unmarshal(data))
		require.Equal(t, meta, info.Snapshot.Txn)
	})
	for _, failure := range []string{"wire timestamp", "wire transaction"} {
		t.Run(failure, func(t *testing.T) {
			// The live transaction and all scan metadata still match D, but the
			// actual snapshot supplied by the transaction codec no longer does.
			wireMeta := meta
			if failure == "wire timestamp" {
				wireMeta.SnapshotTS.LogicalTime++
			} else {
				wireMeta.ID = []byte("other")
			}
			tx.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{Txn: wireMeta}, nil)
			sender, err := fragment.remoteRun(c)
			require.Nil(t, sender)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)

			// Ordinary statements still ship their own transaction snapshot.
			tx.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{Txn: wireMeta}, nil)
			_, _, data, _, err := prepareRemoteRunSendingData("", fragment, proc, nil, uuid.Nil, nil)
			require.NoError(t, err)
			var info pipeline.ProcessInfo
			require.NoError(t, info.Unmarshal(data))
			require.Equal(t, wireMeta, info.Snapshot.Txn)
		})
	}
}

func TestPublishedViewEffectiveScanSnapshot(t *testing.T) {
	current := timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 9}
	older := timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 8}
	wrongClone := timestamp.Timestamp{PhysicalTime: 123, LogicalTime: 7}
	node := &plan.Node{}
	require.True(t, matchesPublishedScanSnapshot(node, current, current))
	require.False(t, matchesPublishedScanSnapshot(node, current, older))
	node.ScanSnapshot = &plan.Snapshot{TS: &older}
	require.True(t, matchesPublishedScanSnapshot(node, current, older))
	require.False(t, matchesPublishedScanSnapshot(node, current, wrongClone))
}

func TestPublishedViewCompileStream(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := plan.Type{Id: int32(types.T_int64)}
	slot := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{2, 3}, Nodes: []*plan.Node{
		{NodeType: plan.Node_VALUE_SCAN},
		{NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: []*plan.Expr{slot}},
		{NodeType: plan.Node_SINK, Children: []int32{1}, ProjectList: []*plan.Expr{slot}, ExtraOptions: plan2.PublishedViewStreamOption},
		{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, ExtraOptions: plan2.PublishedViewStreamOption},
	}}
	reqs := []plan2.PublishedViewBindingRequirement{{Parent: -1, Node: -1, Step: 0, Consumer: 3, Kind: catalog.SystemViewRel, Output: []plan.Type{typ}}}
	_, err := plan2.ValidatePublishedViewStreams(proc.Ctx, q, nil)
	require.ErrorContains(t, err, "missing its statement requirements")
	streams, err := plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.NoError(t, err)
	c := &Compile{proc: proc, publishedView: &publishedViewExecution{streams: streams}}
	c.initAnalyzeModule(q)
	defer c.anal.release()
	compiled, err := c.compilePlanScope(1, 3, q.Nodes)
	require.NoError(t, err)
	defer ReleaseScopes(compiled)
	require.Len(t, compiled, 1)
	parent := compiled[0]
	require.IsType(t, &merge.Merge{}, parent.RootOp)
	require.Len(t, parent.PreScopes, 1)
	child := parent.PreScopes[0]
	send := child.RootOp.(*connector.Connector)
	scan := send.GetChildren(0).(*value_scan.ValueScan)
	require.Len(t, scan.ProjectList, 1)

	q.Nodes = append(q.Nodes, &plan.Node{NodeType: plan.Node_JOIN, Children: []int32{3, 3}})
	q.Steps[1] = 4
	_, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.Error(t, err, "shared producer must fail validation")
	q.Nodes[4] = &plan.Node{NodeType: plan.Node_VALUE_SCAN}
	streams, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.NoError(t, err)
	require.Empty(t, streams.LiveConsumers, "dead producer must not start")

	q.Nodes[4].Children = []int32{3}
	q.Nodes[4].NodeType = plan.Node_PROJECT
	const tag = 18
	q.Nodes[0].RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: tag}}
	q.Nodes[1].RuntimeFilterBuildList = []*plan.RuntimeFilterSpec{{Tag: tag}}
	_, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.NoError(t, err, "step-local pair must remain legal")
	q.Nodes[4].SendMsgList = []plan.MsgHeader{{MsgTag: tag, MsgType: int32(message.MsgTopValue)}}
	_, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.Error(t, err, "the message board routes the outer sender by numeric tag, regardless of kind")
	q.Nodes[4].SendMsgList[0].MsgTag++
	_, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.NoError(t, err, "a distinct tag in the outer step must remain legal")
	q.Nodes[1].RuntimeFilterBuildList = nil
	_, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.Error(t, err, "a live definition probe must not wait on a pruned sender")

	// A sibling with a literal zero limit still appears in the logical DAG,
	// but compilePlanScope does not build its operators or its children.
	q.Nodes[1].Children = []int32{5}
	q.Nodes = append(q.Nodes,
		&plan.Node{NodeType: plan.Node_JOIN, Children: []int32{0, 6}},
		&plan.Node{NodeType: plan.Node_VALUE_SCAN, RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{{Tag: tag}}},
	)
	_, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.NoError(t, err)
	q.Nodes[6].Limit = &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 0}}}}
	_, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.Error(t, err, "a literal LIMIT 0 cannot provide a live sender")
	q.Nodes[3].Limit = q.Nodes[6].Limit
	streams, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
	require.NoError(t, err)
	require.Empty(t, streams.LiveConsumers, "a literal LIMIT 0 consumer must not start the producer")
	c.publishedView.streams = streams
	pruned, err := c.compilePlanScope(1, 3, q.Nodes)
	require.NoError(t, err)
	defer ReleaseScopes(pruned)
	require.Len(t, pruned, 1)
	require.Empty(t, pruned[0].PreScopes)
}

// nestedPublishedViewPlan uses distinct column order at each layer so dropping
// a boundary projection is observable even when all columns have the same type.
func nestedPublishedViewPlan(depth int) (*plan.Query, []plan2.PublishedViewBindingRequirement) {
	typ := plan.Type{Id: int32(types.T_int64)}
	slot := func(pos int32) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	q := &plan.Query{StmtType: plan.Query_SELECT, Nodes: []*plan.Node{{NodeType: plan.Node_VALUE_SCAN}}}
	reqs := make([]plan2.PublishedViewBindingRequirement, depth)
	for i := range depth {
		project := int32(len(q.Nodes))
		sink, scan := project+1, project+2
		first, second := int32(0), int32(1)
		if i > 0 {
			first, second = second, first
		}
		q.Nodes = append(q.Nodes,
			&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{project - 1}, ProjectList: []*plan.Expr{slot(first), slot(second)}},
			&plan.Node{NodeType: plan.Node_SINK, Children: []int32{project}, ProjectList: []*plan.Expr{slot(0), slot(1)}, ExtraOptions: plan2.PublishedViewStreamOption},
			&plan.Node{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{int32(i)}, ProjectList: []*plan.Expr{slot(0), slot(1)}, ExtraOptions: plan2.PublishedViewStreamOption},
		)
		q.Steps = append(q.Steps, sink)
		parent := depth - i - 2
		reqs[parent+1] = plan2.PublishedViewBindingRequirement{
			Parent: int32(parent), Node: -1, Step: int32(i), Consumer: scan,
			Kind: catalog.SystemViewRel, Output: []plan.Type{typ, typ},
		}
	}
	q.Steps = append(q.Steps, int32(len(q.Nodes)-1))
	return q, reqs
}

func TestPublishedViewReusesCoordinatorMerge(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(*plan.Node)
		wantEdges int
	}{
		{name: "three layers", wantEdges: 1},
		{name: "filter", change: func(n *plan.Node) {
			n.FilterList = []*plan.Expr{plan2.MakePlan2BoolConstExprWithType(true)}
		}, wantEdges: 2},
		{name: "computed output", change: func(n *plan.Node) {
			n.ProjectList[0] = plan2.MakePlan2Int64ConstExprWithType(1)
		}, wantEdges: 2},
		{name: "limit", change: func(n *plan.Node) {
			n.Limit = plan2.MakePlan2Uint64ConstExprWithType(1)
		}, wantEdges: 2},
		{name: "message", change: func(n *plan.Node) {
			n.SendMsgList = []plan.MsgHeader{{MsgTag: 42, MsgType: int32(message.MsgTopValue)}}
		}, wantEdges: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			q, reqs := nestedPublishedViewPlan(3)
			if tc.change != nil {
				tc.change(q.Nodes[4])
			}
			streams, err := plan2.ValidatePublishedViewStreams(proc.Ctx, q, reqs)
			require.NoError(t, err)
			c := &Compile{proc: proc, publishedView: &publishedViewExecution{streams: streams}}
			c.initAnalyzeModule(q)
			defer c.anal.release()
			scopes, err := c.compilePlanScope(3, 9, q.Nodes)
			require.NoError(t, err)
			defer ReleaseScopes(scopes)
			require.Len(t, scopes, 1)
			scope := scopes[0]
			if tc.change == nil {
				// Project and scan operators retain their own analysis node and
				// see the same slot positions as in the original pipelines.
				op := scope.RootOp
				for _, id := range []int{9, 7, 6, 4, 3} {
					p, ok := op.(*projection.Projection)
					require.True(t, ok, "expected projection for node %d, got %T", id, op)
					require.Equal(t, id, p.GetIdx())
					require.Equal(t, q.Nodes[id].ProjectList, p.ProjectList)
					op = p.GetChildren(0)
				}
				require.IsType(t, &merge.Merge{}, op)
				require.Equal(t, 3, op.GetOperatorBase().GetIdx())
			}
			var edges int
			for len(scope.PreScopes) != 0 {
				require.Len(t, scope.PreScopes, 1)
				scope = scope.PreScopes[0]
				require.IsType(t, &connector.Connector{}, scope.RootOp)
				edges++
			}
			require.Equal(t, tc.wantEdges, edges)
		})
	}
}

func TestPublishedViewScanPlacementEstimates(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	ctl := gomock.NewController(t)
	tx := mock.NewMockTxnOperator(ctl)
	proc.Base.TxnOperator = tx
	meta := txn.TxnMeta{ID: []byte("D"), SnapshotTS: timestamp.Timestamp{PhysicalTime: 44}}
	tx.EXPECT().Txn().DoAndReturn(func() txn.TxnMeta { return meta }).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(mock.NewMockWorkspace(ctl)).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	proc.ReplaceTopCtx(defines.AttachAccountId(proc.GetTopContext(), 4))
	eng := mock.NewMockEngine(ctl)
	typ := plan.Type{Id: int32(types.T_int64)}
	slot := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	n := &plan.Node{NodeType: plan.Node_TABLE_SCAN, Stats: plan2.DefaultStats(),
		ObjRef:   &plan.ObjectRef{Obj: 11, ObjName: "t", SchemaName: "src", SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 23}},
		TableDef: &plan.TableDef{DbId: 8, DbName: "src", TblId: 11, LogicalId: 12, Name: "t", TableType: catalog.SystemOrdinaryRel}}
	q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{2, 3}, Nodes: []*plan.Node{
		n,
		{NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: []*plan.Expr{slot}, Stats: plan2.DefaultStats()},
		{NodeType: plan.Node_SINK, Children: []int32{1}, ProjectList: []*plan.Expr{slot}, ExtraOptions: plan2.PublishedViewStreamOption, Stats: plan2.DefaultStats()},
		{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, ExtraOptions: plan2.PublishedViewStreamOption, Stats: plan2.DefaultStats()},
	}}
	bound := &plan2.PublishedViewBindingPlan{Plan: &plan.Plan{Plan: &plan.Plan_Query{Query: q}}, Requirements: []plan2.PublishedViewBindingRequirement{
		{Parent: -1, Node: -1, Step: 0, Consumer: 3, Kind: catalog.SystemViewRel, Output: []plan.Type{typ}},
		{Parent: 0, Node: 0, Step: -1, Consumer: -1, Kind: catalog.SystemOrdinaryRel, Alias: "sub", Database: "src", Name: "t", Publisher: 23, DatabaseID: 8, TableID: 11, LogicalID: 12},
	}}
	c := &Compile{proc: proc, e: eng}
	_, err := c.sizePublishedViewScans(q) // no authorized handoff, no stats lookup
	require.NoError(t, err)
	require.NoError(t, c.SetAuthorizedPublishedViewExecution(bound, meta.ID, meta.SnapshotTS))
	streams, err := plan2.ValidatePublishedViewStreams(proc.Ctx, q, bound.Requirements)
	require.NoError(t, err)
	require.Equal(t, []int32{0}, streams.LiveScans)
	c.publishedView.streams = streams
	meta.SnapshotTS.LogicalTime++
	_, err = c.sizePublishedViewScans(q)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
	meta.SnapshotTS.LogicalTime--
	key := statsinfo.StatsInfoKey{AccId: 23, DatabaseID: 8, TableID: 11, DbName: "src", TableName: "t"}
	eng.EXPECT().Stats(gomock.Any(), key, false).Return(nil)
	_, err = c.sizePublishedViewScans(q)
	require.NoError(t, err)
	require.Equal(t, plan2.ExecTypeTP, plan2.GetExecType(q, false, false))
	eng.EXPECT().Stats(gomock.Any(), key, false).DoAndReturn(func(ctx context.Context, _ statsinfo.StatsInfoKey, _ bool) *statsinfo.StatsInfo {
		account, err := defines.GetAccountId(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 23, account)
		return &statsinfo.StatsInfo{BlockNumber: 600, TableCnt: 2_000_000}
	})
	_, err = c.sizePublishedViewScans(q)
	require.NoError(t, err)
	require.Equal(t, plan2.ExecTypeAP_MULTICN, plan2.GetExecType(q, false, false))
	require.Equal(t, plan2.DefaultStats(), q.Nodes[3].Stats, "placement must not resize the visible consumer")

	q.Nodes[3].Limit = &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: 0}}}}
	c.publishedView.streams, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, bound.Requirements)
	require.NoError(t, err)
	require.Empty(t, c.publishedView.streams.LiveScans)
	_, err = c.sizePublishedViewScans(q)
	require.NoError(t, err)

	counted, err := plan2.ValidatePublishedViewStreamsWithFoundRows(proc.Ctx, q, bound.Requirements, q.Nodes[3])
	require.NoError(t, err)
	require.Equal(t, []int32{0}, counted.LiveScans)
	require.Equal(t, streams.LiveConsumers, counted.LiveConsumers)
}

type publishedViewObjectStatsHandle struct {
	engine.Relation
	visit func(context.Context, timestamp.Timestamp, int, func(objectio.ObjectStats) bool) bool
}

func (h publishedViewObjectStatsHandle) VisitLocalDataObjectStats(
	ctx context.Context, snapshot timestamp.Timestamp, limit int, visit func(objectio.ObjectStats) bool,
) bool {
	return h.visit(ctx, snapshot, limit, visit)
}

func TestPublishedViewBlockRangePlacement(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		blocks int64
		exec   plan2.ExecType
		reads  int
	}{
		{"incl boundary", 512, plan2.ExecTypeAP_ONECN, 1},
		{"strict bound", 1, plan2.ExecTypeAP_ONECN, 1},
		{"513 blocks", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"wide bound", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"no cached metadata", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"no zonemap", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"bad object rows", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"stats row mismatch", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"stats block mismatch", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"stats object mismatch", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"object budget", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"low cost", 0, plan2.ExecTypeAP_ONECN, 0},
		{"block filter disabled", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"workspace write", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"older scan", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"snapshot transaction", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"changed table identity", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"exclude current CN", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"forced multi CN", 0, plan2.ExecTypeAP_MULTICN, 0},
		{"another large scan", 0, plan2.ExecTypeAP_MULTICN, 1},
		{"two narrow scans", 512, plan2.ExecTypeAP_ONECN, 2},
		{"two narrow and another large scan", 0, plan2.ExecTypeAP_MULTICN, 2},
		{"vector query stays local", 512, plan2.ExecTypeAP_ONECN, 1},
		{"transaction DDL stays local", 512, plan2.ExecTypeAP_ONECN, 1},
		{"cancelled", 0, plan2.ExecTypeAP_MULTICN, 1},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			ctx, cancel := context.WithCancel(proc.Ctx)
			proc.Ctx = ctx
			defer cancel()
			ctl := gomock.NewController(t)
			tx := mock.NewMockTxnOperator(ctl)
			ws := mock.NewMockWorkspace(ctl)
			proc.Base.TxnOperator = tx
			meta := txn.TxnMeta{ID: []byte("D"), SnapshotTS: timestamp.Timestamp{PhysicalTime: 44}}
			tx.EXPECT().Txn().Return(meta).AnyTimes()
			tx.EXPECT().GetWorkspace().Return(ws).AnyTimes()
			tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			tx.EXPECT().IsSnapOp().Return(tc.mode == "snapshot transaction").AnyTimes()
			ws.EXPECT().Readonly().Return(tc.mode != "workspace write").AnyTimes()
			ws.EXPECT().GetHaveDDL().Return(tc.mode == "transaction DDL stays local").AnyTimes()
			eng := mock.NewMockEngine(ctl)
			typ := plan.Type{Id: int32(types.T_int64), Scale: -1}
			def := &plan.TableDef{DbId: 8, DbName: "src", TblId: 11, LogicalId: 12, Name: "t", TableType: catalog.SystemOrdinaryRel,
				Cols: []*plan.ColDef{{Name: "k", Typ: typ, Primary: true}}, Name2ColIndex: map[string]int32{"k": 0},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "k", Names: []string{"k"}},
			}
			slot := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "t.k", TblName: "t"}}}
			op, boundValue, leftBlocks := "<=", int64(10), uint32(512)
			switch tc.mode {
			case "strict bound":
				op = "<"
			case "wide bound":
				boundValue = 50
			case "513 blocks":
				leftBlocks++
			}
			predicate, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, op, []*plan.Expr{slot, plan2.MakePlan2Int64ConstExprWithType(boundValue)})
			require.NoError(t, err)
			n := &plan.Node{NodeType: plan.Node_TABLE_SCAN, Stats: plan2.DefaultStats(), TableDef: def, BlockFilterList: []*plan.Expr{predicate},
				ObjRef: &plan.ObjectRef{Obj: 11, ObjName: "t", SchemaName: "src", SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 23}},
			}
			q := &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{2, 3}, Nodes: []*plan.Node{
				n,
				{NodeType: plan.Node_PROJECT, Children: []int32{0}, ProjectList: []*plan.Expr{slot}, Stats: plan2.DefaultStats()},
				{NodeType: plan.Node_SINK, Children: []int32{1}, ProjectList: []*plan.Expr{slot}, ExtraOptions: plan2.PublishedViewStreamOption, Stats: plan2.DefaultStats()},
				{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, ExtraOptions: plan2.PublishedViewStreamOption, Stats: plan2.DefaultStats()},
			}}
			switch tc.mode {
			case "another large scan", "two narrow and another large scan", "vector query stays local", "transaction DDL stays local":
				q.Steps[1] = 5
				q.Nodes = append(q.Nodes,
					&plan.Node{NodeType: plan.Node_TABLE_SCAN, Stats: &plan.Stats{BlockNum: 600, Cost: 10_000_000}},
					&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{3, 4}, Stats: plan2.DefaultStats()},
				)
			}
			bound := &plan2.PublishedViewBindingPlan{Plan: &plan.Plan{Plan: &plan.Plan_Query{Query: q}}, Requirements: []plan2.PublishedViewBindingRequirement{
				{Parent: -1, Node: -1, Step: 0, Consumer: 3, Kind: catalog.SystemViewRel, Output: []plan.Type{typ}},
				{Parent: 0, Node: 0, Step: -1, Consumer: -1, Kind: catalog.SystemOrdinaryRel, Alias: "sub", Database: "src", Name: "t", Publisher: 23, DatabaseID: 8, TableID: 11, LogicalID: 12},
			}}
			if tc.mode == "vector query stays local" {
				root := int32(len(q.Nodes))
				q.Nodes = append(q.Nodes, &plan.Node{NodeType: plan.Node_VECTOR_QUERY_TOP, Children: []int32{q.Steps[1]}, Stats: plan2.DefaultStats()})
				q.Steps[1] = root
			}
			scans := []*plan.Node{n}
			if tc.mode == "two narrow scans" || tc.mode == "two narrow and another large scan" {
				second := plan2.DeepCopyNode(n)
				secondID := int32(len(q.Nodes))
				q.Nodes = append(q.Nodes, second, &plan.Node{
					NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, secondID}, ProjectList: []*plan.Expr{slot}, Stats: plan2.DefaultStats(),
				})
				q.Nodes[1].Children = []int32{secondID + 1}
				secondRequirement := bound.Requirements[1]
				secondRequirement.Node = secondID
				bound.Requirements = append(bound.Requirements, secondRequirement)
				scans = append(scans, second)
			}
			c := &Compile{proc: proc, e: eng}
			require.NoError(t, c.SetAuthorizedPublishedViewExecution(bound, meta.ID, meta.SnapshotTS))
			c.publishedView.streams, err = plan2.ValidatePublishedViewStreams(proc.Ctx, q, bound.Requirements)
			require.NoError(t, err)
			const tableRows = 1024 * objectio.BlockMaxRows
			info := &statsinfo.StatsInfo{
				BlockNumber: 1024, AccurateObjectNumber: 2, TableCnt: tableRows,
				// Column statistics only sampled the second, nonmatching object.
				MinValMap: map[string]float64{"k": 20}, MaxValMap: map[string]float64{"k": 30},
			}
			actual := *def
			switch tc.mode {
			case "stats row mismatch":
				info.TableCnt++
			case "stats block mismatch":
				info.BlockNumber++
			case "stats object mismatch":
				info.AccurateObjectNumber++
			case "object budget":
				info.AccurateObjectNumber = publishedViewPlacementObjectLimit + 1
			case "low cost":
				info.TableCnt = 100
			case "block filter disabled":
				n.BlockFilterList = nil
			case "older scan":
				old := meta.SnapshotTS.Prev()
				n.ScanSnapshot = &plan.Snapshot{TS: &old}
			case "changed table identity":
				actual.Version++
			case "exclude current CN":
				c.querySchedulingIntent.CurrentCNPolicy = schedule.CurrentCNExcluded
			case "forced multi CN":
				old := plan2.GetForceScanOnMultiCN()
				plan2.SetForceScanOnMultiCN(true)
				defer plan2.SetForceScanOnMultiCN(old)
			}
			eng.EXPECT().Stats(gomock.Any(), gomock.Any(), false).Return(info).Times(len(scans))
			db := mock.NewMockDatabase(ctl)
			rel := mock.NewMockRelation(ctl)
			eng.EXPECT().Database(gomock.Any(), "src", tx).Return(db, nil).AnyTimes()
			db.EXPECT().GetDatabaseId(gomock.Any()).Return("8").AnyTimes()
			rel.EXPECT().GetDBID(gomock.Any()).Return(uint64(8)).AnyTimes()
			rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(11)).AnyTimes()
			rel.EXPECT().GetTableDef(gomock.Any()).Return(&actual).AnyTimes()
			reads := 0
			handle := publishedViewObjectStatsHandle{Relation: rel,
				visit: func(ctx context.Context, snapshot timestamp.Timestamp, limit int, visit func(objectio.ObjectStats) bool) bool {
					reads++
					account, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.EqualValues(t, 23, account)
					require.Equal(t, meta.SnapshotTS, snapshot)
					require.GreaterOrEqual(t, limit, 2)
					first := publishedViewPlacementObject(t, 1, leftBlocks, 10, 19)
					switch tc.mode {
					case "no cached metadata":
						return false
					case "no zonemap":
						require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(&first, index.NewZM(types.T_int64, 0)))
					case "bad object rows":
						require.NoError(t, objectio.SetObjectStatsRowCnt(&first, 1))
					case "cancelled":
						cancel()
						return false
					}
					return visit(first) && visit(publishedViewPlacementObject(t, 2, 1024-leftBlocks, 20, 30))
				},
			}
			db.EXPECT().Relation(gomock.Any(), "t", proc).Return(checkedSourceCanonical{handle: handle}, nil).AnyTimes()
			c.pn = bound.Plan
			// Stop at the real scheduling entry point, before creating scans
			// or consulting cluster discovery. Observe the estimates there.
			c.querySchedulingIntent.WorkerSet.Mode = schedule.WorkerSetMode(255)
			var scheduledBlocks []int32
			defer SetQueryScheduleObserverForTesting(proc.GetService(), func(QueryScheduleObservation) {
				for _, scan := range scans {
					scheduledBlocks = append(scheduledBlocks, scan.Stats.BlockNum)
				}
			})()
			_, err = c.compileQuery(q)
			if tc.mode == "cancelled" {
				require.ErrorIs(t, err, context.Canceled)
				require.Empty(t, scheduledBlocks)
			} else {
				require.ErrorContains(t, err, schedule.ReasonInvalidWorkerSetPolicy)
				require.Len(t, scheduledBlocks, len(scans))
				require.Equal(t, tc.exec, c.execType)
			}
			require.Equal(t, tc.reads, reads)
			wantBlocks := tc.blocks
			if wantBlocks == 0 {
				wantBlocks = info.BlockNumber
			}
			for _, blocks := range scheduledBlocks {
				require.EqualValues(t, wantBlocks, blocks, "block estimate at scheduler entry")
			}
			for _, scan := range scans {
				require.EqualValues(t, wantBlocks, scan.Stats.BlockNum)
				require.Equal(t, info.TableCnt, scan.Stats.Cost)
			}
			if tc.mode != "block filter disabled" {
				require.Same(t, predicate, n.BlockFilterList[0])
			}
		})
	}
}

func TestPublishedViewPlacementIntegerBounds(t *testing.T) {
	for _, tc := range []struct {
		oid     types.T
		literal *plan.Literal
		value   any
	}{
		{types.T_int8, &plan.Literal{Value: &plan.Literal_I8Val{I8Val: math.MinInt8}}, int8(math.MinInt8)},
		{types.T_int16, &plan.Literal{Value: &plan.Literal_I16Val{I16Val: math.MinInt16}}, int16(math.MinInt16)},
		{types.T_int32, &plan.Literal{Value: &plan.Literal_I32Val{I32Val: math.MinInt32}}, int32(math.MinInt32)},
		{types.T_int64, &plan.Literal{Value: &plan.Literal_I64Val{I64Val: math.MinInt64}}, int64(math.MinInt64)},
		{types.T_uint8, &plan.Literal{Value: &plan.Literal_U8Val{U8Val: math.MaxUint8}}, uint8(math.MaxUint8)},
		{types.T_uint16, &plan.Literal{Value: &plan.Literal_U16Val{U16Val: math.MaxUint16}}, uint16(math.MaxUint16)},
		{types.T_uint32, &plan.Literal{Value: &plan.Literal_U32Val{U32Val: math.MaxUint32}}, uint32(math.MaxUint32)},
		{types.T_uint64, &plan.Literal{Value: &plan.Literal_U64Val{U64Val: math.MaxUint64}}, uint64(math.MaxUint64)},
	} {
		t.Run(tc.oid.String(), func(t *testing.T) {
			zm := index.NewZM(tc.oid, 0)
			require.NoError(t, zm.Update(tc.value))
			bound := publishedViewPlacementInteger(tc.literal, tc.oid)
			require.NotEmpty(t, bound)
			require.True(t, publishedViewPlacementObjectMatches(zm, "=", 0, bound))
			for _, op := range []string{"<=", ">="} {
				for columnIndex := range 2 {
					require.True(t, publishedViewPlacementObjectMatches(zm, op, columnIndex, bound))
				}
			}
			for _, op := range []string{"<", ">"} {
				for columnIndex := range 2 {
					require.False(t, publishedViewPlacementObjectMatches(zm, op, columnIndex, bound))
				}
			}
			require.Nil(t, publishedViewPlacementInteger(tc.literal, types.T_float64))
		})
	}
	require.Nil(t, publishedViewPlacementInteger(&plan.Literal{Value: &plan.Literal_I8Val{I8Val: 128}}, types.T_int8))
	require.Nil(t, publishedViewPlacementInteger(&plan.Literal{Value: &plan.Literal_I16Val{I16Val: 32768}}, types.T_int16))
	require.Nil(t, publishedViewPlacementInteger(&plan.Literal{Value: &plan.Literal_U8Val{U8Val: 256}}, types.T_uint8))
	require.Nil(t, publishedViewPlacementInteger(&plan.Literal{Value: &plan.Literal_U16Val{U16Val: 65536}}, types.T_uint16))
	zm := index.NewZM(types.T_uint64, 0)
	require.NoError(t, zm.Update(uint64(math.MaxUint64)))
	below := publishedViewPlacementInteger(&plan.Literal{Value: &plan.Literal_U64Val{U64Val: math.MaxUint64 - 1}}, types.T_uint64)
	require.False(t, publishedViewPlacementObjectMatches(zm, "<=", 0, below))
	require.True(t, publishedViewPlacementObjectMatches(zm, "<", 1, below))
}

func publishedViewPlacementObject(t *testing.T, id byte, blocks uint32, lo, hi int64) objectio.ObjectStats {
	t.Helper()
	stats := objectio.NewObjectStatsWithObjectID(&objectio.ObjectId{id}, false, true, false)
	// A persisted BIGINT zonemap encodes the display scale -1 as 63.
	zm := index.NewZM(types.T_int64, 63)
	index.UpdateZMAny(zm, lo)
	index.UpdateZMAny(zm, hi)
	require.NoError(t, objectio.SetObjectStatsSortKeyZoneMap(stats, zm))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, blocks))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, blocks*objectio.BlockMaxRows))
	return *stats
}

func TestPublishedViewExecutionGeneration(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	ctl := gomock.NewController(t)
	tx := mock.NewMockTxnOperator(ctl)
	proc.Base.TxnOperator = tx
	meta := txn.TxnMeta{ID: []byte("binding D"), SnapshotTS: timestamp.Timestamp{PhysicalTime: 44, LogicalTime: 1}}
	tx.EXPECT().Txn().DoAndReturn(func() txn.TxnMeta { return meta }).AnyTimes()
	tx.EXPECT().GetWorkspace().Return(mock.NewMockWorkspace(ctl)).AnyTimes()
	tx.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}}
	bound := &plan2.PublishedViewBindingPlan{Plan: p, Requirements: []plan2.PublishedViewBindingRequirement{{}}}
	c := &Compile{proc: proc}
	require.Error(t, c.SetAuthorizedPublishedViewExecution(bound, meta.ID, timestamp.Timestamp{PhysicalTime: 44}))
	require.NoError(t, c.SetAuthorizedPublishedViewExecution(bound, meta.ID, meta.SnapshotTS))
	require.False(t, c.canRetry(moerr.NewTxnNeedRetry(proc.Ctx)))
	require.False(t, c.canRetry(moerr.NewTxnNeedRetryWithDefChanged(proc.Ctx)))
	require.Error(t, c.Reset(proc, time.Time{}, nil, ""))
	c.publishedView.ready = true
	meta.SnapshotTS.LogicalTime++
	_, err := c.Run(0)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	meta.SnapshotTS.LogicalTime--
	_, err = c.Run(0)
	require.ErrorContains(t, err, "single use")

	// A snapshot mismatch before building scopes also retires the handoff.
	other := &Compile{proc: proc}
	require.NoError(t, other.SetAuthorizedPublishedViewExecution(bound, meta.ID, meta.SnapshotTS))
	meta.SnapshotTS.LogicalTime++
	err = other.Compile(proc.Ctx, p, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	meta.SnapshotTS.LogicalTime--
	require.ErrorContains(t, other.Compile(proc.Ctx, p, nil), "cannot compile another plan")
	_, err = other.Run(0)
	require.ErrorContains(t, err, "single use")
}

type publishedRetryWorkspace struct {
	Ws
	rollbacks, increments int
}

func (w *publishedRetryWorkspace) RollbackLastStatement(context.Context) error {
	w.rollbacks++
	return nil
}

func (w *publishedRetryWorkspace) IncrStatementID(context.Context, bool) error {
	w.increments++
	return nil
}

func TestPublishedViewRunDoesNotReplay(t *testing.T) {
	for _, defChanged := range []bool{false, true} {
		name := "need retry"
		if defChanged {
			name = "definition changed"
		}
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				name      string
				protected bool
			}{{"protected", true}, {"ordinary", false}} {
				t.Run(tc.name, func(t *testing.T) {
					proc := testutil.NewProcess(t)
					defer proc.Free()
					ws := new(publishedRetryWorkspace)
					ctrl := gomock.NewController(t)
					meta := txn.TxnMeta{ID: []byte("binding D"), SnapshotTS: timestamp.Timestamp{PhysicalTime: 44, LogicalTime: 1}, Isolation: txn.TxnIsolation_RC}
					// Use the standard compiler fixture for transaction admission and
					// add a specific expectation for the captured binding metadata.
					txnCli, op := newTestTxnClientAndOpWithIsolation(ctrl, txn.TxnIsolation_RC, ws)
					proc.Base.TxnClient, proc.Base.TxnOperator = txnCli, publishedRetryTxn{op, meta}
					ctx := proc.GetTopContext()
					stmts, err := mysql.Parse(ctx, "select 11", 1)
					require.NoError(t, err)
					defer stmts[0].Free()
					cc := plan2.NewEmptyCompilerContext()
					cc.SetContext(ctx)
					q, err := plan2.NewPrepareOptimizer(cc).Optimize(stmts[0], false)
					require.NoError(t, err)
					p := &plan.Plan{Plan: &plan.Plan_Query{Query: q}}
					eng := mock.NewMockEngine(ctrl)
					eng.EXPECT().Nodes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(engine.Nodes{{Addr: "local", Mcpu: 1}}, nil).AnyTimes()
					eng.EXPECT().GetMessageCenter().Return(nil).AnyTimes()
					c := NewCompile("local", "test", "select 11", "", "", eng, proc, stmts[0], false, nil, time.Now())
					defer c.Release()
					if tc.protected {
						root := q.Steps[0]
						typ := q.Nodes[root].ProjectList[0].Typ
						slot := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
						proj := int32(len(q.Nodes))
						q.Nodes = append(q.Nodes,
							&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{root}, ProjectList: []*plan.Expr{slot}, Stats: &plan.Stats{Outcnt: 1}},
							&plan.Node{NodeType: plan.Node_SINK, Children: []int32{proj}, ProjectList: []*plan.Expr{slot}, ExtraOptions: plan2.PublishedViewStreamOption, Stats: &plan.Stats{Outcnt: 1}},
							&plan.Node{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}, ProjectList: []*plan.Expr{slot}, ExtraOptions: plan2.PublishedViewStreamOption, Stats: &plan.Stats{Outcnt: 1}},
						)
						q.Steps = []int32{proj + 1, proj + 2}
						bound := &plan2.PublishedViewBindingPlan{Plan: p, Requirements: []plan2.PublishedViewBindingRequirement{{Parent: -1, Node: -1, Step: 0, Consumer: proj + 2, Kind: catalog.SystemViewRel, Output: []plan.Type{typ}}}}
						require.NoError(t, c.SetAuthorizedPublishedViewExecution(bound, meta.ID, meta.SnapshotTS))
					}
					calls, rebuilds := 0, 0
					c.SetBuildPlanFunc(func(context.Context) (*plan.Plan, error) {
						rebuilds++
						return p, nil
					})
					wantErr := moerr.NewTxnNeedRetry(ctx)
					if defChanged {
						wantErr = moerr.NewTxnNeedRetryWithDefChanged(ctx)
					}
					var values []int64
					require.NoError(t, c.Compile(ctx, p, func(b *batch.Batch, _ *perfcounter.CounterSet) error {
						if b == nil {
							return nil
						}
						calls++
						values = append(values, vector.MustFixedColNoTypeCheck[int64](b.Vecs[0])[:b.RowCount()]...)
						if calls == 1 {
							return wantErr
						}
						return nil
					}))
					if tc.protected {
						require.Len(t, c.scopes, 1, "producer cannot also be a top-level root")
					}
					_, err = c.Run(0)
					if tc.protected {
						require.True(t, moerr.IsMoErrCode(err, wantErr.ErrorCode()), "%v", err)
						require.Equal(t, []int64{11}, values)
						require.Equal(t, 1, calls)
						require.Zero(t, ws.rollbacks)
						require.Zero(t, ws.increments)
						require.Zero(t, rebuilds)
						return
					}
					require.NoError(t, err)
					require.Equal(t, []int64{11, 11}, values)
					require.Equal(t, 2, calls)
					require.Equal(t, 1, ws.rollbacks)
					require.Equal(t, 1, ws.increments)
					if defChanged {
						require.Equal(t, 1, rebuilds)
					} else {
						require.Zero(t, rebuilds)
					}
				})
			}
		})
	}
}

type publishedRetryTxn struct {
	client.TxnOperator
	meta txn.TxnMeta
}

func (t publishedRetryTxn) Txn() txn.TxnMeta { return t.meta }

func (t publishedRetryTxn) TryEnterRunSqlWithTokenAndSQL(cancel context.CancelFunc, sql string) (uint64, error) {
	return t.TxnOperator.(interface {
		TryEnterRunSqlWithTokenAndSQL(context.CancelFunc, string) (uint64, error)
	}).TryEnterRunSqlWithTokenAndSQL(cancel, sql)
}
