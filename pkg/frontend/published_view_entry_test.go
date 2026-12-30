// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type pvBindingRelation struct{ pvTestRel }

func (*pvBindingRelation) Stats(context.Context, bool) (*statsinfo.StatsInfo, error) {
	return nil, nil
}

func TestPublishedViewForegroundOrdinaryBinding(t *testing.T) {
	ses, dummy, _, exec := newPreparedExecuteEnv(t, 313)
	defer dummy.Close()
	const account = uint32(47)
	exec.reqCtx = defines.AttachAccountId(exec.reqCtx, account)
	exec.input = &UserInput{}
	ses.SetTenantInfo(&TenantInfo{Tenant: "fixture", TenantID: account})
	ses.SetAccountId(sysAccountID)

	txn := &pvTestTxn{ts: timestamp.Timestamp{PhysicalTime: 12}}
	exec.proc.Base.TxnOperator = txn
	col := func(name string, typ types.T) *plan.ColDef {
		return &plan.ColDef{Name: name, Typ: plan.Type{Id: int32(typ), Width: int32(typ.FixedLength())}}
	}
	dbRel := &pvBindingRelation{pvTestRel{def: &plan.TableDef{TblId: 9, DbName: catalog.MO_CATALOG,
		Name: catalog.MO_DATABASE, TableType: catalog.SystemOrdinaryRel,
		Cols: []*plan.ColDef{col("account_id", types.T_uint32), col("datname", types.T_varchar)}}}}
	local := &pvBindingRelation{pvTestRel{def: &plan.TableDef{TblId: 10, DbName: "fixture", Name: "t", TableType: catalog.SystemOrdinaryRel,
		Cols: []*plan.ColDef{col("k", types.T_int64)}}}}
	storage := &pvTestEngine{open: func(ctx context.Context, db string, op TxnOperator) (engine.Database, error) {
		require.Same(t, txn, op)
		return &pvTestDB{open: func(_ context.Context, table string) (engine.Relation, error) {
			switch {
			case db == catalog.MO_CATALOG && table == catalog.MO_DATABASE:
				return dbRel, nil
			case db == "fixture" && table == "t":
				return local, nil
			default:
				return nil, moerr.NewNoSuchTable(ctx, db, table)
			}
		}}, nil
	}}
	ses.txnHandler.storage, ses.txnHandler.txnOp = storage, txn
	pu := getPu(ses.GetService())
	oldStorage := pu.StorageEngine
	pu.StorageEngine = storage
	t.Cleanup(func() { pu.StorageEngine = oldStorage })

	stmt, err := mysql.ParseOne(exec.reqCtx, "select datname from mo_catalog.mo_database", 1)
	require.NoError(t, err)
	defer stmt.Free()
	ctx, _ := publishedViewSelectEntry(exec, ses, stmt)
	require.Nil(t, ctx, "a named session without client request provenance is not admitted")
	require.Nil(t, ses.GetTxnCompileCtx().PublishedViewExplainBinding(stmt.(*tree.Select)))
	exec.clientSQLRequest = true
	ctx, _ = publishedViewSelectEntry(exec, ses, stmt)
	require.NotNil(t, ctx, "exercise the new foreground branch")
	previousStmt := exec.stmt
	exec.stmt = tree.NewPrepareStmt("pv_explain", tree.NewExplainStmt(stmt, "text"))
	require.NotNil(t, ctx.PublishedViewExplainBinding(stmt.(*tree.Select)), "admit the inner SELECT when the current statement is PREPARE")
	exec.stmt = previousStmt
	locked := &tree.Select{HasLockingRead: true}
	require.Nil(t, ctx.PublishedViewExplainBinding(locked), "do not admit a locking SELECT")
	var first []*plan.Expr
	for i := range 2 {
		cw := &TxnComputationWrapper{ses: ses, proc: exec.proc, stmt: stmt, protocolVersion: -1}
		exec.cw = cw
		if i == 1 {
			// No sample is available in this fixture. Reuse a plan that saw
			// the same absence, then simulate invalidation of an older sample.
			cached := &plan.Plan{}
			cw.plan = cached
			cw.indexStats = []indexPrefixDependency{{}}
			require.NoError(t, cw.bindStatementPlan(exec, true))
			require.Same(t, cached, cw.plan)
			require.EqualValues(t, -1, cw.protocolVersion)
			cw.publishedView = &publishedViewAttempt{bound: &plan2.PublishedViewBindingPlan{Plan: cached}, authorized: true}
			cw.indexStats[0].version.Revision = 1
		}
		require.NoError(t, cw.bindStatementPlan(exec, true))
		require.Nil(t, cw.publishedView)
		require.Empty(t, cw.indexStats)
		require.Equal(t, currentProtocolVersion(exec.proc), cw.protocolVersion)
		var filters []*plan.Expr
		for _, n := range cw.plan.GetQuery().Nodes {
			if n.GetNodeType() == plan.Node_TABLE_SCAN {
				filters = n.FilterList
			}
		}
		require.NotEmpty(t, filters)
		require.Contains(t, filters[0].String(), "47")
		if i == 0 {
			first = filters
		} else {
			require.Equal(t, first, filters)
		}
	}

	// A fresh normal build and its definition-change retry both start a new
	// dependency generation, even if the wrapper already collected samples.
	exec.clientSQLRequest = false
	ordinary := &TxnComputationWrapper{ses: ses, proc: exec.proc, stmt: stmt}
	exec.cw = ordinary
	ordinary.indexStats = []indexPrefixDependency{{}}
	require.NoError(t, ordinary.bindStatementPlan(exec, true))
	require.Empty(t, ordinary.indexStats)
	require.Equal(t, currentProtocolVersion(exec.proc), ordinary.protocolVersion)
	ordinary.indexStats = []indexPrefixDependency{{}}
	ordinary.protocolVersion = -1
	retryPlan, err := buildPlanForCompileRetry(exec.reqCtx, ses, ctx, stmt, false, nil)
	require.NoError(t, err)
	require.NotSame(t, ordinary.plan, retryPlan)
	require.Empty(t, ordinary.indexStats)
	require.Equal(t, currentProtocolVersion(exec.proc), ordinary.protocolVersion)
	exec.clientSQLRequest = true

	paramSQL, err := mysql.ParseOne(exec.reqCtx, "select k as n from fixture.t where k = ?", 1)
	require.NoError(t, err)
	defer paramSQL.Free()
	prepare := tree.NewPrepareStmt("ordinary", paramSQL)
	legacyPlan, err := buildPlan(exec.reqCtx, ses, ctx, prepare)
	require.NoError(t, err)
	legacyReads := local.reads
	require.Positive(t, legacyReads)
	gotPlan, attempt, checkedPublic, err := tryBuildPublishedViewPrepare(exec, ses, prepare)
	require.NoError(t, err)
	require.Nil(t, attempt)
	require.False(t, checkedPublic)
	require.Equal(t, legacyReads, local.reads-legacyReads)
	want, got := legacyPlan.GetDcl().GetPrepare(), gotPlan.GetDcl().GetPrepare()
	require.Len(t, got.ParamTypes, 1)
	require.Equal(t, want.ParamTypes, got.ParamTypes)
	require.Equal(t, want.Plan.GetQuery().Headings, got.Plan.GetQuery().Headings)
	require.Equal(t, plan2.GetResultColumnsFromPlan(want.Plan), plan2.GetResultColumnsFromPlan(got.Plan))
}

func TestPublishedViewExplainExecuteDoesNotRebind(t *testing.T) {
	for _, recheckPublic := range []bool{false, true} {
		ses, handle, cw, exec := newPreparedExecuteEnv(t, 314)
		t.Cleanup(handle.Close)
		exec.clientSQLRequest = true
		handle.rebindPublishedView = !recheckPublic
		handle.recheckPublishedView = recheckPublic
		// Any attempt to reach rebuild's engine/catalog work fails this test.
		exec.proc.Base.SessionInfo.StorageEngine = nil
		tcc := ses.GetTxnCompileCtx()
		tcc.tcw = cw
		_, _, err := tcc.InitExecuteStmtParam(&plan.Execute{Name: handle.Name})
		require.ErrorContains(t, err, "outside client EXECUTE")
		require.Nil(t, cw.publishedView)
		require.Nil(t, exec.prepareStmt)
	}
}

func TestPublishedViewPlanBuildAccounting(t *testing.T) {
	stats := statistic.NewStatsInfo()
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{
		reqCtx: statistic.ContextWithStatsInfo(context.Background(), stats),
		proc:   &process.Process{Base: &process.BaseProcess{}},
	}}
	func() {
		finish := beginStatementPlanBuild(tcc, nil)
		defer finish(context.Canceled)

		counter, ok := tcc.GetContext().Value(perfcounter.BuildPlanMarkKey{}).(*perfcounter.CounterSet)
		require.True(t, ok)
		require.False(t, stats.PlanStage.PlanStartTime.IsZero())
		counter.FileService.S3.Get.Add(2)
	}()
	require.EqualValues(t, 2, stats.PlanStage.BuildPlanS3Request.Get)
}

func TestPublishedViewStatementRequirements(t *testing.T) {
	const hidden, listed = "hidden_base", "listed_base"
	def := &plan.TableDef{TblId: 3, DbId: 2, LogicalId: 3, DbName: "src", Name: hidden, TableType: catalog.SystemOrdinaryRel}
	ref := &plan.ObjectRef{Obj: 3, SchemaName: "src", ObjName: hidden, SubscriptionName: "sub", PubInfo: &plan.PubInfo{TenantId: 20}}
	q := &plan.Query{
		Nodes: []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN, ObjRef: ref, TableDef: def},
			{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "local", ObjName: hidden}, OriginViews: []string{"local.local_v"}},
			{NodeType: plan.Node_TABLE_SCAN, QueryPublicationRef: 1, ObjRef: &plan.ObjectRef{SchemaName: "query_src", ObjName: "query_base", PubInfo: &plan.PubInfo{TenantId: 30}}},
		},
		QueryPublicationReferences: []*plan.QueryPublicationReference{{
			SubscriptionName: "query_sub", SubscriptionId: 7, PublicationName: "export", PublisherId: 30, DefinitionId: "frozen",
		}},
	}
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: q}}
	requirements := []plan2.PublishedViewBindingRequirement{
		{Node: 0, Alias: "sub", Publisher: 20, Database: "src", Name: hidden, TableID: 3, LogicalID: 3, DatabaseID: 2, Kind: catalog.SystemOrdinaryRel},
		{Node: 2, Alias: "sub", Name: listed, Named: true, Kind: catalog.SystemOrdinaryRel}, // pruned by optimization
	}
	tips, _ := extractPrivilegeTipsWithPublishedViews(p, requirements)
	require.Len(t, tips, 3)
	require.Equal(t, "query_sub", tips[0].databaseName)
	require.Equal(t, "export", tips[0].tableName)
	require.True(t, tips[0].queryPublication)
	require.Equal(t, "sub", tips[1].databaseName)
	require.Equal(t, listed, tips[1].tableName)
	require.Equal(t, "local", tips[2].databaseName)
	require.Equal(t, hidden, tips[2].tableName)
	require.Equal(t, []string{"local.local_v"}, tips[2].originViews)

	attempt := &publishedViewAttempt{bound: &plan2.PublishedViewBindingPlan{Plan: p, Requirements: requirements}}
	_, err := attempt.authorize(context.Background(), nil, &tree.Select{}, &plan.Plan{})
	require.Error(t, err, "a different plan cannot consume the statement's checks")
}

func TestPublishedViewNoPlanCompileOrResultReuse(t *testing.T) {
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{
		{NodeType: plan.Node_SINK, ExtraOptions: plan2.PublishedViewStreamOption},
	}}}}
	require.False(t, checkNodeCanCache(p))
	require.False(t, shouldCachePrepareCompile(p))
	p.GetQuery().Nodes[0].ExtraOptions = ""
	require.True(t, checkNodeCanCache(p))
	require.True(t, shouldCachePrepareCompile(p))

	// The result persistence gate runs before consulting session settings or files.
	wrapper := &TxnComputationWrapper{publishedView: &publishedViewAttempt{}}
	require.NoError(t, saveQueryResult2(&ExecCtx{cw: wrapper}, nil, nil))
	wrapper.Clear()
	require.Nil(t, wrapper.publishedView)
}
