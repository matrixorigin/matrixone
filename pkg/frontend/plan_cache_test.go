// Copyright 2021 Matrix Origin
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

package frontend

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

type trackedStatement struct {
	freed int
}

func (s *trackedStatement) String() string           { return "" }
func (s *trackedStatement) Format(*tree.FmtCtx)      {}
func (s *trackedStatement) GetStatementType() string { return "" }
func (s *trackedStatement) GetQueryType() string     { return "" }
func (s *trackedStatement) StmtKind() tree.StmtKind  { return 0 }
func (s *trackedStatement) Free()                    { s.freed++ }

func (pc *planCache) isCached(sql string) bool {
	return pc != nil && pc.cachePool[sql] != nil
}

func (ses *Session) cacheTestPlan(sql string, stmts []tree.Statement, plans []*plan.Plan) {
	version := currentProtocolVersion(ses.proc)
	cws := make([]ComputationWrapper, len(stmts))
	for i, stmt := range stmts {
		cws[i] = &TxnComputationWrapper{stmt: stmt, plan: plans[i], protocolVersion: version}
	}
	ses.cacheExecutedPlans(sql, cws, version)
	for _, cw := range cws {
		cw.Free()
	}
}

func testPlanCacheEntry(sql string, stmts []tree.Statement, plans []*plan.Plan) *cachedPlan {
	entry := &cachedPlan{sql: sql, protocolVersion: currentProtocolVersion(nil), statements: make([]cachedStatement, len(stmts))}
	for i, stmt := range stmts {
		entry.statements[i] = cachedStatement{stmt: stmt, plan: plans[i]}
	}
	return entry
}

func setUserDefinedVarForTest(ses *Session, name string, value any, sql string, isBin bool, kind vector.PrepareParamKind, collation uint8) error {
	typ := userVariableValueType(value, kind, isBin, types.Type{})
	if kind.IsString() {
		typ.Charset = collation
	}
	return ses.setUserDefinedVarWithType(name, value, sql, typ)
}

func TestPlanCacheUserVariableTypeDependencies(t *testing.T) {
	ses := &Session{
		planCache:       newPlanCache(4),
		userDefinedVars: make(map[string]*UserDefinedVar),
	}
	t.Cleanup(ses.cleanCache)
	set := func(name string, value any, kind vector.PrepareParamKind, collation uint8) {
		t.Helper()
		require.NoError(t, setUserDefinedVarForTest(ses, name, value, "", false, kind, collation))
	}
	set("value", "a", vector.PrepareParamNone, types.CharsetUTF8)

	cw := &TxnComputationWrapper{stmt: &trackedStatement{}, plan: &plan.Plan{}, protocolVersion: currentProtocolVersion(nil)}
	tcc := &TxnCompilerContext{execCtx: &ExecCtx{reqCtx: t.Context(), ses: ses, cw: cw}}
	kind, collation, tracked, err := tcc.ResolveUserVariableType("VaLuE")
	require.NoError(t, err)
	require.True(t, tracked)
	require.Equal(t, vector.PrepareParamNone, kind)
	require.Equal(t, uint8(types.CharsetUTF8), collation)
	_, _, tracked, err = tcc.ResolveUserVariableType("value")
	require.NoError(t, err)
	require.True(t, tracked)
	require.Len(t, cw.userVarTypes, 1)

	ses.cacheExecutedPlans("variable", []ComputationWrapper{cw}, cw.protocolVersion)
	cw.Free()
	ses.cacheTestPlan("unrelated", []tree.Statement{&trackedStatement{}}, []*plan.Plan{{}})
	cached := ses.getCachedPlan("variable")
	require.NotNil(t, cached)
	probe := &TxnComputationWrapper{ses: ses, userVarTypes: cached.statements[0].userVarTypes}
	set("value", "b", vector.PrepareParamNone, types.CharsetUTF8)
	set("other", int64(1), vector.PrepareParamInteger, 0)
	require.Same(t, cached, ses.getCachedPlan("variable"), "value and unrelated assignments must preserve a reusable plan")
	require.False(t, probe.sessionPlanDependenciesChanged())
	set("value", "b", vector.PrepareParamNone, types.CharsetUTF8MB4Bin)
	require.True(t, probe.sessionPlanDependenciesChanged(), "a changed collation must rebind this plan")
	newPlan := &plan.Plan{}
	variable, err := ses.GetUserDefinedVar("value")
	require.NoError(t, err)
	rebuilt := &TxnComputationWrapper{
		stmt: cached.statements[0].stmt, stmtBorrowed: true, plan: newPlan, protocolVersion: cached.protocolVersion,
		userVarTypes: []userVariableTypeDependency{{name: "value", valueType: variable.Type, exists: true}},
	}
	ses.cacheExecutedPlans("variable", []ComputationWrapper{rebuilt}, rebuilt.protocolVersion)
	require.Same(t, newPlan, ses.getCachedPlan("variable").statements[0].plan)
	probe.userVarTypes = ses.getCachedPlan("variable").statements[0].userVarTypes
	require.False(t, probe.sessionPlanDependenciesChanged())
	set("value", int64(1), vector.PrepareParamInteger, 0)
	require.True(t, probe.sessionPlanDependenciesChanged(), "a changed value kind must rebind this plan")
	require.NotNil(t, ses.getCachedPlan("unrelated"))

	missingCW := &TxnComputationWrapper{stmt: &trackedStatement{}, plan: &plan.Plan{}, protocolVersion: currentProtocolVersion(nil)}
	tcc.execCtx.cw = missingCW
	kind, _, tracked, err = tcc.ResolveUserVariableType("later")
	require.NoError(t, err)
	require.Equal(t, vector.PrepareParamNone, kind)
	require.True(t, tracked)
	ses.cacheExecutedPlans("missing", []ComputationWrapper{missingCW}, missingCW.protocolVersion)
	missingCW.Free()
	missing := ses.getCachedPlan("missing")
	require.NotNil(t, missing)
	probe.userVarTypes = missing.statements[0].userVarTypes
	require.False(t, probe.sessionPlanDependenciesChanged())
	set("later", int64(1), vector.PrepareParamInteger, 0)
	require.True(t, probe.sessionPlanDependenciesChanged(), "defining an absent variable must rebind the plan")

	ses.sesSysVars = &SystemVariables{mp: map[string]interface{}{"collation_connection": "utf8mb4_general_ci"}}
	connectionCW := &TxnComputationWrapper{ses: ses}
	tcc.execCtx.cw = connectionCW
	identity, tracked, err := tcc.ResolveConnectionCollation()
	require.NoError(t, err)
	require.True(t, tracked)
	require.Equal(t, uint8(types.CharsetUTF8), identity)
	require.False(t, connectionCW.sessionPlanDependenciesChanged())
	ses.sesSysVars.Set("collation_connection", "utf8mb4_bin")
	require.True(t, connectionCW.sessionPlanDependenciesChanged(), "a later statement must see a changed connection collation")
	require.NotNil(t, ses.getCachedPlan("unrelated"))
}

func TestCachedPlanTracksUserVariableType(t *testing.T) {
	ses, prepared, _, exec := newPreparedExecuteEnv(t, 951)
	defer prepared.Close()
	stmt, err := mysql.ParseOne(exec.reqCtx, "select @value='a' from generate_series(1,1) g", 1)
	require.NoError(t, err)
	cw := InitTxnComputationWrapper(ses, stmt, exec.proc)
	defer cw.Free()
	exec.cw, exec.input = cw, &UserInput{}
	require.NoError(t, ses.SetSessionSysVar(exec.reqCtx, "collation_connection", "utf8mb4_general_ci"))
	require.NoError(t, setUserDefinedVarForTest(ses, "value", "a", "", false, vector.PrepareParamNone, types.CharsetUTF8))

	require.NoError(t, cw.bindStatementPlan(exec, true))
	first := cw.plan
	require.True(t, checkNodeCanCache(first))
	require.Len(t, cw.userVarTypes, 1)
	require.False(t, cw.hasConnectionCollation)
	ses.cacheExecutedPlans("test", []ComputationWrapper{cw}, cw.protocolVersion)
	defer ses.cleanCache()
	require.Same(t, first, ses.getCachedPlan("test").statements[0].plan)
	require.NoError(t, setUserDefinedVarForTest(ses, "value", "b", "", false, vector.PrepareParamNone, types.CharsetUTF8))
	require.NoError(t, cw.bindStatementPlan(exec, true))
	require.Same(t, first, cw.plan, "changing only the value must reuse the plan")

	require.NoError(t, setUserDefinedVarForTest(ses, "value", "b", "", true, vector.PrepareParamBinaryString, types.CharsetBinary))
	require.NoError(t, cw.bindStatementPlan(exec, true))
	require.NotSame(t, first, cw.plan, "a new value type must rebind the plan")
	first = cw.plan
	require.NoError(t, ses.SetSessionSysVar(exec.reqCtx, "collation_connection", "utf8mb4_bin"))
	require.NoError(t, cw.bindStatementPlan(exec, true))
	require.Same(t, first, cw.plan, "an unrelated collation change must not rebind the plan")
}

func TestSessionPlanDependenciesConcurrentAssignments(t *testing.T) {
	ses := &Session{userDefinedVars: make(map[string]*UserDefinedVar)}
	require.NoError(t, setUserDefinedVarForTest(ses, "value", "a", "", false, vector.PrepareParamNone, types.CharsetUTF8))
	variable, err := ses.GetUserDefinedVar("value")
	require.NoError(t, err)
	cw := &TxnComputationWrapper{ses: ses, userVarTypes: []userVariableTypeDependency{{
		name: "value", valueType: variable.Type, exists: true,
	}}}
	var wg sync.WaitGroup
	errs := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			kind, collation := vector.PrepareParamNone, types.CharsetUTF8
			if i%2 == 0 {
				kind, collation = vector.PrepareParamBinaryString, types.CharsetBinary
			}
			if err := setUserDefinedVarForTest(ses, "value", "a", "", false, kind, collation); err != nil {
				errs <- err
				return
			}
		}
	}()
	for i := 0; i < 1000; i++ {
		_ = cw.sessionPlanDependenciesChanged()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, setUserDefinedVarForTest(ses, "value", "a", "", false, vector.PrepareParamNone, types.CharsetUTF8))
	require.False(t, cw.sessionPlanDependenciesChanged())
}

func Test_BasicGet(t *testing.T) {
	pc := newPlanCache(5)

	pc.cache(&cachedPlan{sql: "abc"})
	require.True(t, pc.isCached("abc"))
	require.Equal(t, pc.get("abc").sql, "abc")

	pc.cache(&cachedPlan{sql: "abcd"})
	require.True(t, pc.isCached("abcd"))
	require.Equal(t, pc.get("abcd").sql, "abcd")

	require.False(t, pc.isCached("abcde"))
}

func TestSessionForeignKeyChecksInvalidatesParentDeletePlans(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	defer ses.Close()

	deleteNode := func(refChildren ...uint64) *plan.Node {
		return &plan.Node{
			NodeType:  pbplan.Node_DELETE,
			DeleteCtx: &pbplan.DeleteCtx{TableDef: &plan.TableDef{RefChildTbls: refChildren}},
		}
	}
	deleteQuery := func(nodes ...*plan.Node) *plan.Plan {
		return &plan.Plan{Plan: &pbplan.Plan_Query{Query: &plan.Query{
			StmtType: pbplan.Query_DELETE,
			Nodes:    nodes,
		}}}
	}
	parent, plain := deleteQuery(deleteNode(), deleteNode(2)), deleteQuery(deleteNode())
	input := &UserInput{sql: "delete from plain; delete from parent"}
	input.genHash()
	hash := input.getHash()
	cachedParent, cachedPlain := &trackedStatement{}, &trackedStatement{}
	ses.cacheTestPlan(hash, []tree.Statement{&trackedStatement{}, cachedParent}, []*plan.Plan{plain, parent})
	ses.cacheTestPlan("plain", []tree.Statement{cachedPlain}, []*plan.Plan{plain})
	prepare := func(name string, p *plan.Plan) *PrepareStmt {
		stmt := &PrepareStmt{Name: name, PreparePlan: &plan.Plan{Plan: &pbplan.Plan_Dcl{Dcl: &pbplan.DataControl{
			Control: &pbplan.DataControl_Prepare{Prepare: &pbplan.Prepare{Plan: p}},
		}}}}
		require.NoError(t, ses.SetPrepareStmt(ctx, name, stmt))
		return stmt
	}
	preparedParent, preparedPlain := prepare("parent", parent), prepare("plain", plain)
	modern := prepare("modern", deleteQuery(&plan.Node{
		NodeType: pbplan.Node_MULTI_UPDATE,
		UpdateCtxList: []*pbplan.UpdateCtx{{
			TableDef:   &plan.TableDef{RefChildTbls: []uint64{2}},
			DeleteCols: []pbplan.ColRef{{ColPos: 1}, {ColPos: 0}},
		}},
	}))

	require.NoError(t, ses.SetSessionSysVar(ctx, "FOREIGN_KEY_CHECKS", "ON"))
	require.Error(t, ses.SetSessionSysVar(ctx, "foreign_key_checks", "invalid"))
	require.False(t, preparedParent.needsRebuild)
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses, input: input}
	wrappers, err := GetComputationWrapper(execCtx, "", "", nil, ses.GetProc(), ses)
	require.NoError(t, err)
	require.Len(t, wrappers, 2)
	require.Same(t, cachedParent, wrappers[1].GetAst())

	require.NoError(t, ses.SetSessionSysVar(ctx, "foreign_key_checks", 0))
	require.True(t, preparedParent.needsRebuild)
	require.True(t, modern.needsRebuild)
	require.False(t, preparedPlain.needsRebuild)
	require.True(t, ses.planCache.isCached(hash), "the request must not republish its borrowed ASTs")
	require.True(t, ses.planCache.isCached("plain"))
	for _, wrapper := range wrappers {
		wrapper.Free()
	}
	require.Zero(t, cachedParent.freed)
	require.Nil(t, ses.getCachedPlan(hash))
	require.Equal(t, 1, cachedParent.freed)
	require.Zero(t, cachedPlain.freed)
}

func TestPlanCacheRefreshRespectsProtocolAndSampleLifetime(t *testing.T) {
	ses := &Session{planCache: newPlanCache(2)}
	ast := &trackedStatement{}
	old, fresh := &plan.Plan{}, &plan.Plan{}
	cw := &TxnComputationWrapper{stmt: ast, plan: old, protocolVersion: 13, indexStats: []indexPrefixDependency{{}}}
	cws := []ComputationWrapper{cw}
	ses.cacheExecutedPlans("point", cws, 13)
	require.True(t, cw.stmtBorrowed)
	slot := &ses.planCache.get("point").statements[0]
	cw.plan = &plan.Plan{Plan: &pbplan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{{NotCacheable: true}}}}}
	ses.cacheExecutedPlans("point", cws, 13)
	require.Same(t, old, slot.plan)
	cw.plan = fresh
	ses.cacheExecutedPlans("point", cws, 14)
	require.Same(t, old, slot.plan)
	ses.cacheExecutedPlans("point", cws, 13)
	require.Same(t, fresh, slot.plan)
	cw.Free()
	require.Zero(t, ast.freed)
	ses.planCache.clean()
	require.Equal(t, 1, ast.freed)
}

func TestSchemaInvalidationRetiresOnlyTheStaleSQL(t *testing.T) {
	for _, outcome := range []string{"aborted", "executed"} {
		t.Run(outcome, func(t *testing.T) {
			ses := &Session{planCache: newPlanCache(2)}
			old, fresh, unrelated := &trackedStatement{}, &trackedStatement{}, &trackedStatement{}
			version := currentProtocolVersion(nil)
			cw := &TxnComputationWrapper{stmt: old, plan: &plan.Plan{}, protocolVersion: version}
			request := []ComputationWrapper{cw}
			ses.cacheExecutedPlans("target", request, version)
			ses.cacheTestPlan("other", []tree.Statement{unrelated}, []*plan.Plan{{}})

			ses.invalidateCachedPlan("target")
			cw.ResetPlanAndStmt(fresh)
			require.Zero(t, old.freed, "the executing request can still refer to the old AST")
			var rebuilt *plan.Plan
			if outcome == "executed" {
				rebuilt = &plan.Plan{}
				cw.plan = rebuilt
				ses.cacheExecutedPlans("target", request, version)
			}
			cw.Free()
			cached := ses.getCachedPlan("target")
			if rebuilt == nil {
				require.Nil(t, cached)
			} else {
				require.NotNil(t, cached)
				require.Same(t, rebuilt, cached.statements[0].plan)
				require.Zero(t, fresh.freed)
			}
			require.Equal(t, 1, old.freed)
			require.Same(t, unrelated, ses.getCachedPlan("other").statements[0].stmt)
			ses.cleanCache()
			require.Equal(t, 1, fresh.freed)
		})
	}
}

func Test_LRU(t *testing.T) {
	pc := newPlanCache(3)

	pc.cache(&cachedPlan{sql: "1"})
	pc.cache(&cachedPlan{sql: "2"})
	pc.cache(&cachedPlan{sql: "3"})
	require.True(t, pc.isCached("1"))
	require.True(t, pc.isCached("2"))
	require.True(t, pc.isCached("3"))

	pc.cache(&cachedPlan{sql: "4"})
	require.True(t, pc.isCached("4"))
	require.False(t, pc.isCached("1"))

	require.Equal(t, pc.get("2").sql, "2")
	pc.cache(&cachedPlan{sql: "5"})
	require.True(t, pc.isCached("5"))
	require.True(t, pc.isCached("4"))
	require.True(t, pc.isCached("2"))
	require.False(t, pc.isCached("3"))
}

func Test_DuplicateKeyReplacesCachedPlan(t *testing.T) {
	pc := newPlanCache(2)
	oldStmt := &trackedStatement{}
	newStmt := &trackedStatement{}
	oldPlan := &plan.Plan{}
	newPlan := &plan.Plan{}

	pc.cache(testPlanCacheEntry("A", []tree.Statement{oldStmt}, []*plan.Plan{oldPlan}))
	pc.cache(testPlanCacheEntry("A", []tree.Statement{newStmt}, []*plan.Plan{newPlan}))
	invalidStmt := &trackedStatement{}
	(&Session{planCache: pc}).cacheTestPlan("A", []tree.Statement{invalidStmt}, []*plan.Plan{nil})
	pc.cache(&cachedPlan{sql: "B"})

	require.True(t, pc.isCached("A"))
	require.True(t, pc.isCached("B"))
	require.Len(t, pc.cachePool, 2)
	require.Equal(t, 2, pc.lruList.Len())
	require.Equal(t, 1, oldStmt.freed)
	require.Zero(t, newStmt.freed)
	require.Equal(t, 1, invalidStmt.freed)
	require.Same(t, newStmt, pc.get("A").statements[0].stmt)
	require.Same(t, newPlan, pc.get("A").statements[0].plan)

	pc.clean()
	require.Equal(t, 1, oldStmt.freed)
	require.Equal(t, 1, newStmt.freed)
}

func Test_DuplicateKeyRefreshesLRU(t *testing.T) {
	pc := newPlanCache(2)
	firstA := &trackedStatement{}
	secondA := &trackedStatement{}
	b := &trackedStatement{}
	c := &trackedStatement{}

	pc.cache(testPlanCacheEntry("A", []tree.Statement{firstA}, []*plan.Plan{{}}))
	pc.cache(testPlanCacheEntry("B", []tree.Statement{b}, []*plan.Plan{{}}))
	pc.cache(testPlanCacheEntry("A", []tree.Statement{secondA}, []*plan.Plan{{}}))
	pc.cache(testPlanCacheEntry("C", []tree.Statement{c}, []*plan.Plan{{}}))

	require.True(t, pc.isCached("A"))
	require.False(t, pc.isCached("B"))
	require.True(t, pc.isCached("C"))
	require.Len(t, pc.cachePool, 2)
	require.Equal(t, 2, pc.lruList.Len())
	require.Equal(t, 1, firstA.freed)
	require.Equal(t, 1, b.freed)
	require.Zero(t, secondA.freed)
	require.Zero(t, c.freed)

	pc.clean()
	require.Equal(t, 1, secondA.freed)
	require.Equal(t, 1, c.freed)
}

func Test_CleanCache(t *testing.T) {
	pc := newPlanCache(3)

	pc.cache(&cachedPlan{sql: "1"})
	pc.cache(&cachedPlan{sql: "2"})
	pc.cache(&cachedPlan{sql: "3"})
	pc.cache(&cachedPlan{sql: "4"})
	require.False(t, pc.isCached("1"))
	require.True(t, pc.isCached("2"))
	require.True(t, pc.isCached("3"))
	require.True(t, pc.isCached("4"))

	pc.clean()

	require.Nil(t, pc.get("1"))
	require.Nil(t, pc.get("2"))
	require.Nil(t, pc.get("3"))
	require.Nil(t, pc.get("4"))
	require.False(t, pc.isCached("1"))
	require.False(t, pc.isCached("2"))
	require.False(t, pc.isCached("3"))
	require.False(t, pc.isCached("3"))

	pc.cache(&cachedPlan{sql: "1"})
	pc.cache(&cachedPlan{sql: "2"})
	pc.cache(&cachedPlan{sql: "3"})
	pc.cache(&cachedPlan{sql: "4"})
	require.False(t, pc.isCached("1"))
	require.True(t, pc.isCached("2"))
	require.True(t, pc.isCached("3"))
	require.True(t, pc.isCached("4"))
	require.Nil(t, pc.get("1"))
	require.NotNil(t, pc.get("2"))
	require.NotNil(t, pc.get("3"))
	require.NotNil(t, pc.get("4"))
}

func Test_CleanCacheRemovesEntriesAndFreesStatements(t *testing.T) {
	pc := newPlanCache(3)
	entries := []struct {
		sql  string
		stmt *trackedStatement
	}{
		{sql: "1", stmt: &trackedStatement{}},
		{sql: "2", stmt: &trackedStatement{}},
		{sql: "3", stmt: &trackedStatement{}},
	}

	for _, entry := range entries {
		pc.cache(testPlanCacheEntry(entry.sql, []tree.Statement{entry.stmt}, []*plan.Plan{{}}))
	}

	lruList := pc.lruList
	pc.clean()

	require.Zero(t, lruList.Len())
	require.Nil(t, pc.lruList)
	require.Nil(t, pc.cachePool)
	for _, entry := range entries {
		require.Equal(t, 1, entry.stmt.freed)
	}

	pc.clean()
}

func TestSessionReleasePlanCache(t *testing.T) {
	pc := newPlanCache(2)
	first := &trackedStatement{}
	second := &trackedStatement{}
	pc.cache(testPlanCacheEntry("1", []tree.Statement{first, second}, []*plan.Plan{{}, {}}))
	lruList := pc.lruList

	ses := &Session{planCache: pc}
	ses.releasePlanCache()

	require.Zero(t, lruList.Len())
	require.Nil(t, pc.lruList)
	require.Nil(t, pc.cachePool)
	require.Equal(t, 1, first.freed)
	require.Equal(t, 1, second.freed)
}

func TestFreeStmtsSkipsNil(t *testing.T) {
	good := &trackedStatement{}
	cp := &cachedPlan{statements: []cachedStatement{{}, {stmt: good}, {}}}

	cp.freeStmts()

	require.Equal(t, 1, good.freed)
	require.Nil(t, cp.statements)
}

func Test_CleanOnEmptyCache(t *testing.T) {
	pc := newPlanCache(3)
	require.NotPanics(t, func() { pc.clean() })
	require.Nil(t, pc.lruList)
	require.Nil(t, pc.cachePool)

	pc2 := newPlanCache(3)
	pc2.cache(&cachedPlan{sql: "1"})
	pc2.clean()
	require.NotPanics(t, func() { pc2.clean() }) // idempotent
	require.Nil(t, pc2.lruList)
	require.Nil(t, pc2.cachePool)
}

func Test_SessionAccessorsWithNilPlanCache(t *testing.T) {
	ses := &Session{planCache: nil}

	require.NotPanics(t, func() {
		ses.cacheTestPlan("x", []tree.Statement{&trackedStatement{}}, []*plan.Plan{{}})
	})
	require.Nil(t, ses.getCachedPlan("x"))
	require.False(t, ses.planCache.isCached("x"))
	require.NotPanics(t, func() { ses.cleanCache() })
	require.NotPanics(t, func() { ses.releasePlanCache() })
}

func TestSessionSQLModePresenceChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	stmt := &trackedStatement{}
	ses.cacheTestPlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.planCache.isCached("cached-sql"))

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	require.True(t, ses.planCache.isCached("cached-sql"))
	require.Zero(t, stmt.freed)

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,ONLY_FULL_GROUP_BY"))
	require.False(t, ses.planCache.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cacheTestPlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "SQL_MODE", "STRICT_TRANS_TABLES,MATRIXONE_NATIVE"))
	require.False(t, ses.planCache.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)
}

func TestSessionNoUnsignedSubtractionChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	stmt := &trackedStatement{}
	ses.cacheTestPlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.planCache.isCached("cached-sql"))

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,NO_UNSIGNED_SUBTRACTION"))
	require.False(t, ses.planCache.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cacheTestPlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	require.False(t, ses.planCache.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)
}

func TestSessionOptimizerHintsChangeKeepsPreparedHandleAndClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "optimizer_hints", "applyIndices=1"))
	prepared := &PrepareStmt{Name: "hinted"}
	require.NoError(t, ses.SetPrepareStmt(ctx, "hinted", prepared))
	require.Equal(t, "applyIndices=1", prepared.optimizerHints)
	stmt := &trackedStatement{}
	ses.cacheTestPlan("cached-hint", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "optimizer_hints", "applyIndices=1"))
	require.True(t, ses.planCache.isCached("cached-hint"))
	require.NoError(t, ses.SetSessionSysVar(ctx, "optimizer_hints", ""))
	require.False(t, ses.planCache.isCached("cached-hint"))
	require.Equal(t, 1, stmt.freed)
	stillPrepared, err := ses.GetPrepareStmt(ctx, "hinted")
	require.NoError(t, err)
	require.Same(t, prepared, stillPrepared)
	require.NotEqual(t, prepared.optimizerHints, "") // EXECUTE must rebuild this generation.
}

// Text UPDATE plans fix the change-count projection when planned, so an
// effective mode change must drop them. Prepared handles keep their mode.
func TestSessionUpdateChangedRowsChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_update_changed_rows", int64(0)))
	prepared := &PrepareStmt{Name: "counted"}
	require.NoError(t, ses.SetPrepareStmt(ctx, "counted", prepared))

	for _, step := range []struct {
		value   int64
		cleared bool
	}{
		{0, false}, // unchanged control
		{1, true},  // off -> on
		{1, false}, // unchanged control
		{0, true},  // on -> off
	} {
		stmt := &trackedStatement{}
		ses.cacheTestPlan("cached-update", []tree.Statement{stmt}, []*plan.Plan{{}})
		require.NoError(t, ses.SetSessionSysVar(ctx, "mo_update_changed_rows", step.value))
		require.Equal(t, !step.cleared, ses.planCache.isCached("cached-update"), "value=%d", step.value)
		if step.cleared {
			require.Equal(t, 1, stmt.freed)
		} else {
			ses.cleanCache()
		}
	}
	stillPrepared, err := ses.GetPrepareStmt(ctx, "counted")
	require.NoError(t, err)
	require.Same(t, prepared, stillPrepared)
}

func TestSessionProtocolVersionChangeInvalidatesPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	rt := moruntime.ServiceRuntime("")
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)

	for _, test := range []struct {
		name string
		from int64
		to   int64
	}{
		{name: "existing upgrade", from: defines.MORPCVersion4, to: defines.MORPCVersion5},
		{name: "existing rollback", from: defines.MORPCVersion5, to: defines.MORPCVersion4},
		{name: "upgrade", from: defines.MORPCVersion7, to: defines.MORPCVersion8},
		{name: "rollback", from: defines.MORPCVersion8, to: defines.MORPCVersion7},
	} {
		t.Run(test.name, func(t *testing.T) {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.from)
			ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
			stmt := &trackedStatement{}
			ses.cacheTestPlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
			require.NotNil(t, ses.getCachedPlan("cached-sql"))

			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.to)
			require.Nil(t, ses.getCachedPlan("cached-sql"))
			require.False(t, ses.planCache.isCached("cached-sql"))
			require.Equal(t, 1, stmt.freed)
		})
	}
}

func TestSessionSQLModePresenceMatcherUsesExactToken(t *testing.T) {
	has, ok := sqlModeHasMatrixOneNativeValue("STRICT_TRANS_TABLES, MATRIXONE_NATIVE")
	require.True(t, ok)
	require.True(t, has)

	has, ok = sqlModeHasMatrixOneNativeValue("STRICT_TRANS_TABLES, MATRIXONE_NATIVE_EXTRA")
	require.True(t, ok)
	require.False(t, has)

	has, ok = sqlModeHasOnlyFullGroupByValue("STRICT_TRANS_TABLES, ONLY_FULL_GROUP_BY")
	require.True(t, ok)
	require.True(t, has)

	has, ok = sqlModeHasOnlyFullGroupByValue("STRICT_TRANS_TABLES, ONLY_FULL_GROUP_BY_EXTRA")
	require.True(t, ok)
	require.False(t, has)

	has, ok = sqlModeHasOnlyFullGroupByValue(123)
	require.False(t, ok)
	require.False(t, has)

	var nilSes *Session
	require.False(t, nilSes.sqlModeHasOnlyFullGroupBy())
	require.True(t, (&Session{}).sqlModeHasOnlyFullGroupBy())
}

func TestJSONMergePlanIsNeverReusedFromPlanCache(t *testing.T) {
	pc := newPlanCache(2)
	stmt := &trackedStatement{}
	input := &UserInput{sql: "select json_merge('[1]', '[2]')"}
	input.genHash()
	ses := &Session{planCache: pc}
	ses.cacheTestPlan(input.getHash(), []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.planCache.isCached(input.getHash()))

	require.Nil(t, cachedPlanForInput(ses, input))
	require.False(t, ses.planCache.isCached(input.getHash()))
	require.Equal(t, 1, stmt.freed)

	// Empty key and nil planCache must be no-ops.
	ses.removeCachedPlan("")
	(&Session{}).removeCachedPlan(input.getHash())
}
