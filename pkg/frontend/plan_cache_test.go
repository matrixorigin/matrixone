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
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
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

func Test_BasicGet(t *testing.T) {
	pc := newPlanCache(5)

	pc.cache("abc", nil, nil)
	require.True(t, pc.isCached("abc"))
	require.Equal(t, pc.get("abc").sql, "abc")

	pc.cache("abcd", nil, nil)
	require.True(t, pc.isCached("abcd"))
	require.Equal(t, pc.get("abcd").sql, "abcd")

	require.False(t, pc.isCached("abcde"))
}

func TestGraphPlanCache(t *testing.T) {
	query := &pbplan.Query{
		StmtType: pbplan.Query_SELECT,
		GraphAccesses: []*pbplan.GraphAccess{
			{DatabaseName: "db", RelationName: "g"},
			{DatabaseName: "db", RelationName: "v"},
		},
		CatalogDependencies: []*pbplan.ObjectRef{
			{SchemaName: "db", ObjName: "g", Db: 1, Obj: 2},
			{SchemaName: "db", ObjName: "v", Db: 1, Obj: 3, Server: 4},
			{SchemaName: "db", ObjName: "unused", Db: 1, Obj: 5, Server: 6},
		},
	}
	p := &pbplan.Plan{Plan: &pbplan.Plan_Query{Query: query}}
	require.True(t, checkNodeCanCache(p))
	require.False(t, preparedLogicalPlanReusable(&tree.Select{}, p))
	require.False(t, planReuse(false, p, preparedPhysicalCompile).reusable)
	for name, change := range map[string]func(*pbplan.Query){
		"write":          func(q *pbplan.Query) { q.StmtType = pbplan.Query_INSERT },
		"rewrite":        func(q *pbplan.Query) { q.HasTableRewrite = true },
		"view":           func(q *pbplan.Query) { q.GraphAccesses[0].ViewPath = []*pbplan.ViewStep{{}} },
		"other database": func(q *pbplan.Query) { q.GraphAccesses[0].DatabaseName = "other" },
		"missing ID":     func(q *pbplan.Query) { q.CatalogDependencies[2].Obj = 0 },
		"snapshot":       func(q *pbplan.Query) { q.CatalogDependencies[2].Snapshot = &pbplan.Snapshot{} },
		"subscription":   func(q *pbplan.Query) { q.CatalogDependencies[0].SubscriptionName = "sub" },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := plan.DeepCopyPlan(p)
			change(candidate.GetQuery())
			require.False(t, checkNodeCanCache(candidate))
		})
	}

	pc := newPlanCache(1)
	defer pc.clean()
	pc.cache("sql", []tree.Statement{&trackedStatement{}}, []*pbplan.Plan{p})
	hit := pc.get("sql")
	require.NotNil(t, hit)
	require.Same(t, p, hit.plans[0])
	defs := map[string]*pbplan.TableDef{
		"g":      {DbId: 1, TblId: 2, TableType: catalog.SystemGraphRel},
		"v":      {DbId: 1, TblId: 3, Version: 4},
		"unused": {DbId: 1, TblId: 5, Version: 6},
	}
	changed := func() bool {
		stale, err := checkModify(hit.plans[0], func(db, name string, _ *plan.Snapshot, _ *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
			return &plan.ObjectRef{SchemaName: db, ObjName: name}, defs[name], nil
		})
		require.NoError(t, err)
		return stale
	}
	require.False(t, changed())
	defs["unused"].Version++
	require.True(t, changed())
	defs["unused"].Version--
	defs["g"].TblId++
	require.True(t, changed())
	delete(defs, "g")
	require.True(t, changed())

	// Incomplete evidence must also prevent publishing a retry generation.
	incomplete := plan.DeepCopyPlan(p)
	incomplete.GetQuery().CatalogDependencies = incomplete.GetQuery().CatalogDependencies[1:]
	require.False(t, checkNodeCanCache(incomplete))
	require.False(t, pc.updatePlanGeneration("sql", 0, p, incomplete, timestamp.Timestamp{}, planStatsDependencies{}))
	require.False(t, pc.isCached("sql"))
}

func Test_LRU(t *testing.T) {
	pc := newPlanCache(3)

	pc.cache("1", nil, nil)
	pc.cache("2", nil, nil)
	pc.cache("3", nil, nil)
	require.True(t, pc.isCached("1"))
	require.True(t, pc.isCached("2"))
	require.True(t, pc.isCached("3"))

	pc.cache("4", nil, nil)
	require.True(t, pc.isCached("4"))
	require.False(t, pc.isCached("1"))

	require.Equal(t, pc.get("2").sql, "2")
	pc.cache("5", nil, nil)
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

	pc.cache("A", []tree.Statement{oldStmt}, []*plan.Plan{oldPlan})
	pc.cache("A", []tree.Statement{newStmt}, []*plan.Plan{newPlan})
	invalidStmt := &trackedStatement{}
	pc.cache("A", []tree.Statement{invalidStmt}, []*plan.Plan{nil})
	pc.cache("B", nil, nil)

	require.True(t, pc.isCached("A"))
	require.True(t, pc.isCached("B"))
	require.Len(t, pc.cachePool, 2)
	require.Equal(t, 2, pc.lruList.Len())
	require.Equal(t, 1, oldStmt.freed)
	require.Zero(t, newStmt.freed)
	require.Equal(t, 1, invalidStmt.freed)
	require.Same(t, newStmt, pc.get("A").stmts[0])
	require.Same(t, newPlan, pc.get("A").plans[0])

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

	pc.cache("A", []tree.Statement{firstA}, []*plan.Plan{{}})
	pc.cache("B", []tree.Statement{b}, []*plan.Plan{{}})
	pc.cache("A", []tree.Statement{secondA}, []*plan.Plan{{}})
	pc.cache("C", []tree.Statement{c}, []*plan.Plan{{}})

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

func TestPlanCacheUpdatesPlanAndSnapshotAsOneGeneration(t *testing.T) {
	pc := newPlanCache(1)
	firstStmt := &trackedStatement{}
	secondStmt := &trackedStatement{}
	firstPlan := &plan.Plan{}
	oldPlan := &plan.Plan{}
	newPlan := &plan.Plan{}
	firstTS := timestamp.Timestamp{PhysicalTime: 10}
	oldTS := timestamp.Timestamp{PhysicalTime: 20}
	newTS := timestamp.Timestamp{PhysicalTime: 30}
	firstStats := optimizerStatsTableKey{accountID: 1, tableID: 10}
	secondStats := optimizerStatsTableKey{accountID: 2, tableID: 20}
	rebuiltStats := optimizerStatsTableKey{accountID: 2, tableID: 21}
	pc.cacheWithPlanSnapshotsAndStatsVersions(
		"sql",
		[]tree.Statement{firstStmt, secondStmt},
		[]*plan.Plan{firstPlan, oldPlan},
		[]timestamp.Timestamp{firstTS, oldTS},
		[]planStatsDependencies{
			{versions: map[optimizerStatsTableKey]uint64{firstStats: 1}, domains: []plan.JoinDomainDependency{{}}},
			{versions: map[optimizerStatsTableKey]uint64{secondStats: 2}, domains: []plan.JoinDomainDependency{{}}},
		},
	)

	require.False(t, pc.updatePlanGeneration("sql", 1, firstPlan, newPlan, newTS, planStatsDependencies{}))
	require.False(t, pc.updatePlanGeneration(
		"sql", 1, oldPlan, newPlan, newTS,
		planStatsDependencies{versions: map[optimizerStatsTableKey]uint64{firstStats: 3}}),
		"a replacement cannot combine two versions of one dependency")
	require.True(t, pc.updatePlanGeneration(
		"sql", 1, oldPlan, newPlan, newTS,
		planStatsDependencies{versions: map[optimizerStatsTableKey]uint64{rebuiltStats: 3}}))
	cached := pc.get("sql")
	require.Same(t, firstPlan, cached.plans[0])
	require.Equal(t, firstTS, cached.planSnapshotTS[0])
	require.Same(t, newPlan, cached.plans[1])
	require.Equal(t, newTS, cached.planSnapshotTS[1])
	require.Equal(t, map[optimizerStatsTableKey]uint64{
		firstStats:   1,
		rebuiltStats: 3,
	}, cached.statsVersions)
	require.Len(t, cached.planStatsVersions[0].domains, 1)
	require.Empty(t, cached.planStatsVersions[1].domains, "the replacement owns only its own observations")
	require.Equal(t, map[optimizerStatsTableKey]uint64{firstStats: 1}, cached.planStatsVersions[0].versions)
	require.Equal(t, map[optimizerStatsTableKey]uint64{rebuiltStats: 3}, cached.planStatsVersions[1].versions)

	pc.invalidatePlanGeneration("sql", 1, oldPlan)
	require.True(t, pc.isCached("sql"), "an obsolete generation cannot invalidate its replacement")
	pc.invalidatePlanGeneration("sql", 1, newPlan)
	require.False(t, pc.isCached("sql"))
	require.Zero(t, firstStmt.freed)
	require.Zero(t, secondStmt.freed)
	require.Nil(t, pc.get("sql"))
	require.Equal(t, 1, firstStmt.freed)
	require.Equal(t, 1, secondStmt.freed)
}

func Test_CleanCache(t *testing.T) {
	pc := newPlanCache(3)

	pc.cache("1", nil, nil)
	pc.cache("2", nil, nil)
	pc.cache("3", nil, nil)
	pc.cache("4", nil, nil)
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

	pc.cache("1", nil, nil)
	pc.cache("2", nil, nil)
	pc.cache("3", nil, nil)
	pc.cache("4", nil, nil)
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
		pc.cache(entry.sql, []tree.Statement{entry.stmt}, []*plan.Plan{{}})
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
	pc.cache("1", []tree.Statement{first, second}, []*plan.Plan{{}, {}})
	lruList := pc.lruList

	ses := &Session{planCache: pc}
	ses.releasePlanCache()

	require.Zero(t, lruList.Len())
	require.Nil(t, pc.lruList)
	require.Nil(t, pc.cachePool)
	require.Equal(t, 1, first.freed)
	require.Equal(t, 1, second.freed)
}

func TestSessionUserVariableAssignmentClearsPlanCache(t *testing.T) {
	pc := newPlanCache(2)
	stmt := &trackedStatement{}
	pc.cache("select @v + 0", []tree.Statement{stmt}, []*plan.Plan{{}})

	ses := &Session{
		planCache:       pc,
		userDefinedVars: make(map[string]*UserDefinedVar),
	}
	require.True(t, ses.isCached("select @v + 0"))
	require.NoError(t, ses.SetUserDefinedVar("v", int64(1), "set @v = 1"))
	require.False(t, ses.isCached("select @v + 0"))
	require.Equal(t, 1, stmt.freed)
}

func TestSelectIntoPlanIsNeverReusedFromPlanCache(t *testing.T) {
	pc := newPlanCache(2)
	stmt := &tree.Select{IntoVars: []*tree.VarExpr{{Name: "v"}}}
	pc.cache("select 1 into @v", []tree.Statement{stmt}, []*plan.Plan{{}})

	ses := &Session{planCache: pc}
	input := &UserInput{sql: "select 1 into @v"}
	input.genHash()

	// A cached SELECT-INTO plan is stale by definition: its user-variable
	// references were bound before the assignment executed.  The lookup must
	// discard it so the next execution is rebound against the new type.
	require.Nil(t, cachedPlanForInput(ses, input))
	require.False(t, ses.isCached(input.getHash()))
}

func TestJSONMergePlanIsNeverReusedFromPlanCache(t *testing.T) {
	pc := newPlanCache(2)
	stmt := &trackedStatement{}
	input := &UserInput{sql: "select json_merge('[1]', '[2]')"}
	input.genHash()
	pc.cache(input.getHash(), []tree.Statement{stmt}, []*plan.Plan{{}})

	ses := &Session{planCache: pc}
	require.Nil(t, cachedPlanForInput(ses, input))
	require.False(t, ses.isCached(input.getHash()))
	require.Equal(t, 1, stmt.freed)
}

func TestFreeStmtsSkipsNil(t *testing.T) {
	good := &trackedStatement{}
	stmts := []tree.Statement{nil, good, nil}

	freeStmts(stmts)

	require.Equal(t, 1, good.freed)
	require.Nil(t, stmts[1])
}

func Test_CleanOnEmptyCache(t *testing.T) {
	pc := newPlanCache(3)
	require.NotPanics(t, func() { pc.clean() })
	require.Nil(t, pc.lruList)
	require.Nil(t, pc.cachePool)

	pc2 := newPlanCache(3)
	pc2.cache("1", nil, nil)
	pc2.clean()
	require.NotPanics(t, func() { pc2.clean() }) // idempotent
	require.Nil(t, pc2.lruList)
	require.Nil(t, pc2.cachePool)
}

func Test_SessionAccessorsWithNilPlanCache(t *testing.T) {
	ses := &Session{planCache: nil}

	require.NotPanics(t, func() {
		ses.cachePlan("x", []tree.Statement{&trackedStatement{}}, []*plan.Plan{{}})
	})
	require.Nil(t, ses.getCachedPlan("x"))
	require.False(t, ses.isCached("x"))
	require.NotPanics(t, func() { ses.cleanCache() })
	require.NotPanics(t, func() { ses.releasePlanCache() })
}

func TestMergeOptimizerStatsVersionsRejectsMixedGenerations(t *testing.T) {
	first := optimizerStatsTableKey{accountID: 7, tableID: 1}
	second := optimizerStatsTableKey{accountID: 8, tableID: 1}
	versions := map[optimizerStatsTableKey]uint64{first: 10}
	require.True(t, mergeOptimizerStatsVersions(versions,
		map[optimizerStatsTableKey]uint64{first: 10, second: 20}))
	require.Equal(t, map[optimizerStatsTableKey]uint64{first: 10, second: 20}, versions)
	require.False(t, mergeOptimizerStatsVersions(versions,
		map[optimizerStatsTableKey]uint64{first: 11}))
	require.Equal(t, uint64(10), versions[first])
}

func TestSessionReportsStaleStatsWithoutFreeingBorrowedCachedAST(t *testing.T) {
	const service = "stale-stats-borrowed-ast"
	InitServerLevelVars(service)
	t.Cleanup(func() { serverVarsMap.Delete(service) })

	key := optimizerStatsTableKey{accountID: 7, tableID: 11}
	stmt := &trackedStatement{}
	ses := &Session{
		feSessionImpl: feSessionImpl{service: service},
		planCache:     newPlanCache(1),
	}
	ses.cachePlanWithStatsVersions(
		"cached", []tree.Statement{stmt}, []*plan.Plan{{}},
		map[optimizerStatsTableKey]uint64{key: 0})
	require.True(t, ses.isCached("cached"))

	advanceOptimizerStatsVersion(service, key)
	require.False(t, ses.isCached("cached"))
	require.Zero(t, stmt.freed, "an executing wrapper may still borrow this AST")

	require.Nil(t, ses.getCachedPlan("cached"))
	require.Equal(t, 1, stmt.freed)
}

var optimizerStatsVersionsCurrentSink bool

func BenchmarkOptimizerStatsVersionsCurrent(b *testing.B) {
	const (
		service   = "optimizer-stats-version-benchmark"
		accountID = uint32(7)
	)
	InitServerLevelVars(service)
	b.Cleanup(func() { serverVarsMap.Delete(service) })

	for _, tc := range []struct {
		name       string
		dependency int
	}{
		{name: "no-dependency", dependency: 0},
		{name: "one-table", dependency: 1},
		{name: "four-tables", dependency: 4},
		{name: "sixteen-tables", dependency: 16},
	} {
		b.Run(tc.name, func(b *testing.B) {
			versions := make(map[optimizerStatsTableKey]uint64, tc.dependency)
			for tableID := 1; tableID <= tc.dependency; tableID++ {
				versions[optimizerStatsTableKey{
					accountID: accountID,
					tableID:   uint64(tableID),
				}] = 0
			}
			b.ReportAllocs()
			for b.Loop() {
				optimizerStatsVersionsCurrentSink = optimizerStatsVersionsCurrent(service, versions)
			}
		})
	}
}

func TestSessionRemoveCachedPlanOnlyEvictsTarget(t *testing.T) {
	ses := &Session{planCache: newPlanCache(2)}
	first := &trackedStatement{}
	second := &trackedStatement{}
	ses.cachePlan("first", []tree.Statement{first}, []*plan.Plan{{}})
	ses.cachePlan("second", []tree.Statement{second}, []*plan.Plan{{}})

	ses.removeCachedPlan("first")
	require.False(t, ses.isCached("first"))
	require.True(t, ses.isCached("second"))
	require.Equal(t, 1, first.freed)
	require.Zero(t, second.freed)

	require.NotPanics(t, func() { ses.removeCachedPlan("first") })
	require.NotPanics(t, func() { ses.removeCachedPlan("") })
}

func TestSessionSQLModePresenceChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	stmt := &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.isCached("cached-sql"))
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	require.True(t, ses.isCached("cached-sql"))
	require.Zero(t, stmt.freed)

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,ONLY_FULL_GROUP_BY"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "SQL_MODE", "STRICT_TRANS_TABLES,MATRIXONE_NATIVE"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	// ENABLE_BOOL_SUMAVG shapes the plan of sum/avg over BOOL at bind time, so
	// enabling and disabling it must evict exactly like the two tokens above.
	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,MATRIXONE_NATIVE,ENABLE_BOOL_SUMAVG"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "MATRIXONE_NATIVE,ENABLE_BOOL_SUMAVG,STRICT_TRANS_TABLES"))
	require.True(t, ses.isCached("cached-sql"), "reordering the same tokens keeps the cache")
	require.Zero(t, stmt.freed)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,MATRIXONE_NATIVE"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "HIGH_NOT_PRECEDENCE"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	for _, mode := range []string{
		"ANSI_QUOTES",
		"PIPES_AS_CONCAT",
		"NO_BACKSLASH_ESCAPES",
		"REAL_AS_FLOAT",
		"NO_UNSIGNED_SUBTRACTION",
		"TIME_TRUNCATE_FRACTIONAL",
	} {
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
		stmt = &trackedStatement{}
		ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,"+mode))
		require.False(t, ses.isCached("cached-sql"), mode)
		require.Equal(t, 1, stmt.freed, mode)
	}

	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,MATRIXONE_NATIVE,IGNORE_SPACE"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,MATRIXONE_NATIVE"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ANSI"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	require.False(t, ses.isCached("cached-sql"))
	require.Equal(t, 1, stmt.freed)
}

func TestSessionOptimizerHintsChangeInvalidatesPlans(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "optimizer_hints", "applyIndices=1"))
	prepared := &PrepareStmt{}
	ses.prepareStmts["hinted"] = prepared
	stmt := &trackedStatement{}
	ses.cachePlan("cached-hint", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "optimizer_hints", "applyIndices=1"))
	require.True(t, ses.isCached("cached-hint"))
	require.Zero(t, stmt.freed)
	require.False(t, prepared.needsRebuild)
	require.NoError(t, ses.SetSessionSysVar(ctx, "optimizer_hints", ""))
	require.False(t, ses.isCached("cached-hint"))
	require.Equal(t, 1, stmt.freed)
	require.True(t, prepared.needsRebuild)
}

func TestSessionPlanDependenciesInvalidatePreparedAndCachedPlans(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	for _, tc := range []struct {
		name string
		a, b interface{}
	}{
		{"lc_time_names", "en_US", "fr_FR"},
		{"time_zone", "+00:00", "+08:00"},
		{"mo_pk_check_by_cn", int8(0), int8(1)},
		{"explicit_defaults_for_timestamp", int64(1), int64(0)},
		{"sql_mode", "STRICT_TRANS_TABLES", "STRICT_TRANS_TABLES,TIME_TRUNCATE_FRACTIONAL"},
		{"sql_mode", "", "STRICT_TRANS_TABLES"},
		{"fulltext2_search_df_cutoff", float64(0), float64(0.7)},
		{"fulltext2_search_df_cutoff", float64(0.7), float64(0)},
		{"fulltext2_threads_search", int64(0), int64(4)},
		{"fulltext_bloom_filter_pushdown", int8(0), int8(1)},
		{"fulltext_bloom_filter_pushdown", int8(1), int8(0)},
		// Spill thresholds are resolved while building the plan and copied
		// into Node.SpillMem, which join/aggregate/sort operators consume as
		// their run-time SpillThreshold. A changed SESSION value must evict
		// cached plans and prepared generations; the row/byte boundary at
		// 100000 is exercised on both sides.
		{"join_spill_mem", int64(1048576), int64(2)},
		{"join_spill_mem", int64(2), int64(1073741824)},
		{"agg_spill_mem", int64(0), int64(100000)},
		{"agg_spill_mem", int64(100000), int64(100001)},
		{"sort_spill_mem", int64(0), int64(1)},
		// max_dop is copied into Query.MaxDop, which caps the number of
		// threads the compiled plan uses.
		{"max_dop", int64(0), int64(1)},
		{"max_dop", int64(1), int64(10)},
	} {
		t.Run(fmt.Sprintf("%s/%v", tc.name, tc.b), func(t *testing.T) {
			ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
			require.NoError(t, ses.SetSessionSysVar(ctx, tc.name, tc.a))
			prepared := &PrepareStmt{}
			ses.prepareStmts["temporal"] = prepared
			for _, value := range []interface{}{tc.b, tc.a} {
				prepared.needsRebuild = false // represent a freshly installed plan
				stmt := &trackedStatement{}
				ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
				require.NoError(t, ses.SetSessionSysVar(ctx, tc.name, value))
				require.False(t, ses.isCached("cached-sql"))
				require.Equal(t, 1, stmt.freed)
				require.True(t, prepared.needsRebuild)
				prepared.needsRebuild = false
				stmt = &trackedStatement{}
				ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
				require.NoError(t, ses.SetSessionSysVar(ctx, tc.name, value))
				require.True(t, ses.isCached("cached-sql"), "unchanged SET retains warm plans")
				require.Zero(t, stmt.freed)
				require.False(t, prepared.needsRebuild)
				require.Error(t, ses.SetSessionSysVar(ctx, tc.name, "invalid"))
				require.True(t, ses.isCached("cached-sql"), "failed SET preserves the installed plan")
				require.Zero(t, stmt.freed)
				require.False(t, prepared.needsRebuild)
			}
			ses.cleanCache()
		})
	}
}

func TestSessionDivPrecisionIncrementChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "div_precision_increment", int64(4)))
	stmt := &trackedStatement{}
	ses.cachePlan("select decimal_a / decimal_b", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.isCached("select decimal_a / decimal_b"))

	require.NoError(t, ses.SetSessionSysVar(ctx, "DIV_PRECISION_INCREMENT", int64(4)))
	require.True(t, ses.isCached("select decimal_a / decimal_b"))
	require.Zero(t, stmt.freed)

	require.NoError(t, ses.SetSessionSysVar(ctx, "div_precision_increment", int64(10)))
	require.False(t, ses.isCached("select decimal_a / decimal_b"))
	require.Equal(t, 1, stmt.freed)
}

func TestSessionForeignKeyChecksInvalidatesParentDeletePlans(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)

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
	cachedParent, cachedPlain := &trackedStatement{}, &trackedStatement{}
	ses.cachePlan("parent", []tree.Statement{&trackedStatement{}, cachedParent}, []*plan.Plan{plain, parent})
	ses.cachePlan("plain", []tree.Statement{cachedPlain}, []*plan.Plan{plain})
	prepare := func(name string, p *plan.Plan) *PrepareStmt {
		stmt := &PrepareStmt{Name: name, PreparePlan: &plan.Plan{Plan: &pbplan.Plan_Dcl{Dcl: &pbplan.DataControl{
			Control: &pbplan.DataControl_Prepare{Prepare: &pbplan.Prepare{Plan: p}},
		}}}}
		require.NoError(t, ses.SetPrepareStmt(ctx, name, stmt))
		return stmt
	}
	preparedParent, preparedPlain := prepare("parent", parent), prepare("plain", plain)

	// Equivalent and invalid SETs leave both warmed generations eligible.
	require.NoError(t, ses.SetSessionSysVar(ctx, "FOREIGN_KEY_CHECKS", "ON"))
	require.Error(t, ses.SetSessionSysVar(ctx, "foreign_key_checks", "invalid"))
	require.True(t, ses.isCached("parent"))
	require.False(t, preparedParent.needsRebuild)

	require.NoError(t, ses.SetSessionSysVar(ctx, "foreign_key_checks", 0))
	require.True(t, preparedParent.needsRebuild)
	require.False(t, preparedPlain.needsRebuild)
	require.False(t, ses.isCached("parent"))
	require.True(t, ses.isCached("plain"))
	require.Zero(t, cachedParent.freed, "SET must leave borrowed ASTs alive")
	require.Nil(t, ses.getCachedPlan("parent"))
	require.Equal(t, 1, cachedParent.freed)
	require.Zero(t, cachedPlain.freed)
}

func TestSessionRollupAlgorithmChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	stmt := &trackedStatement{}
	ses.cachePlan("cached-rollup", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.isCached("cached-rollup"))

	// Re-setting COST does not change the physical-plan contract.
	require.NoError(t, ses.SetSessionSysVar(ctx, "rollup_algorithm", "COST"))
	require.True(t, ses.isCached("cached-rollup"))
	require.Zero(t, stmt.freed)

	require.NoError(t, ses.SetSessionSysVar(ctx, "rollup_algorithm", "SORT"))
	require.False(t, ses.isCached("cached-rollup"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-rollup", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "ROLLUP_ALGORITHM", "HASH"))
	require.False(t, ses.isCached("cached-rollup"))
	require.Equal(t, 1, stmt.freed)
}

func TestSessionRollupAlgorithmChangeInvalidatesPreparedPlanGeneration(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	prepared := &PrepareStmt{Name: "rollup-prepared"}
	require.NoError(t, ses.SetPrepareStmt(ctx, prepared.Name, prepared))

	require.NoError(t, ses.SetSessionSysVar(ctx, "rollup_algorithm", "SORT"))
	require.True(t, prepared.needsRebuild)

	prepared.needsRebuild = false
	require.NoError(t, ses.SetSessionSysVar(ctx, "rollup_algorithm", "SORT"))
	require.False(t, prepared.needsRebuild)

	require.NoError(t, ses.SetSessionSysVar(ctx, "rollup_algorithm", "HASH"))
	require.True(t, prepared.needsRebuild)
	require.True(t, ses.RemovePrepareStmt(prepared.Name))
}

func TestSessionWindowPartitionAlgorithmChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	stmt := &trackedStatement{}
	ses.cachePlan("cached-window", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.isCached("cached-window"))

	// Re-setting the SORT default does not change the physical-plan contract.
	require.NoError(t, ses.SetSessionSysVar(ctx, "window_partition_algorithm", "SORT"))
	require.True(t, ses.isCached("cached-window"))
	require.Zero(t, stmt.freed)

	require.NoError(t, ses.SetSessionSysVar(ctx, "window_partition_algorithm", "COST"))
	require.False(t, ses.isCached("cached-window"))
	require.Equal(t, 1, stmt.freed)

	stmt = &trackedStatement{}
	ses.cachePlan("cached-window", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "WINDOW_PARTITION_ALGORITHM", "HASH"))
	require.False(t, ses.isCached("cached-window"))
	require.Equal(t, 1, stmt.freed)
}

func TestSessionWindowPartitionAlgorithmChangeInvalidatesPreparedPlanGeneration(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	prepared := &PrepareStmt{Name: "window-prepared"}
	require.NoError(t, ses.SetPrepareStmt(ctx, prepared.Name, prepared))

	// A mode change must preserve the prepared handle while forcing EXECUTE to
	// rebuild the logical/physical plan under the new session value.
	require.NoError(t, ses.SetSessionSysVar(ctx, "window_partition_algorithm", "COST"))
	require.True(t, prepared.needsRebuild)

	prepared.needsRebuild = false
	require.NoError(t, ses.SetSessionSysVar(ctx, "window_partition_algorithm", "SORT"))
	require.True(t, prepared.needsRebuild)

	prepared.needsRebuild = false
	require.NoError(t, ses.SetSessionSysVar(ctx, "window_partition_algorithm", "SORT"))
	require.False(t, prepared.needsRebuild)

	require.True(t, ses.RemovePrepareStmt(prepared.Name))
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
		{name: "numeric prefix upgrade", from: defines.MORPCVersion25, to: defines.MORPCVersion30},
		{name: "numeric prefix rollback", from: defines.MORPCVersion30, to: defines.MORPCVersion25},
	} {
		t.Run(test.name, func(t *testing.T) {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.from)
			ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
			stmt := &trackedStatement{}
			ses.cachePlan("cached-sql", []tree.Statement{stmt}, []*plan.Plan{{}})
			require.NotNil(t, ses.getCachedPlan("cached-sql"))

			rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.to)
			require.Nil(t, ses.getCachedPlan("cached-sql"))
			require.False(t, ses.isCached("cached-sql"))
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

	has, ok = sqlModeHasEnableBoolSumAvgValue("STRICT_TRANS_TABLES, ENABLE_BOOL_SUMAVG")
	require.True(t, ok)
	require.True(t, has)

	has, ok = sqlModeHasEnableBoolSumAvgValue("STRICT_TRANS_TABLES, ENABLE_BOOL_SUMAVG_EXTRA")
	require.True(t, ok)
	require.False(t, has)

	_, ok = sqlModeHasEnableBoolSumAvgValue(int64(0))
	require.False(t, ok)
}

func TestSessionSQLModeHighNotPrecedenceHelpers(t *testing.T) {
	has, ok := sqlModeHasHighNotPrecedenceValue("STRICT_TRANS_TABLES,HIGH_NOT_PRECEDENCE")
	require.True(t, ok)
	require.True(t, has)

	has, ok = sqlModeHasHighNotPrecedenceValue("STRICT_TRANS_TABLES,HIGH_NOT_PRECEDENCE_EXTRA")
	require.True(t, ok)
	require.False(t, has)

	_, ok = sqlModeHasHighNotPrecedenceValue(int64(0))
	require.False(t, ok)

	flags, ok := sqlModeParserFlagsValue("ANSI_QUOTES,HIGH_NOT_PRECEDENCE")
	require.True(t, ok)
	require.Equal(t, mysqlparser.SQLModeFlags(mysqlparser.SQLModeANSIQuotes|mysqlparser.SQLModeHighNotPrecedence), flags)

	_, ok = sqlModeParserFlagsValue(int64(0))
	require.False(t, ok)

	var nilSession *Session
	require.False(t, nilSession.sqlModeHasHighNotPrecedence())
	require.Zero(t, nilSession.sqlModeParserFlags())
}

func TestSessionVectorModeChangeClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))
	for _, name := range []string{"enable_vector_auto_mode_by_default", "enable_vector_prefilter_by_default"} {
		t.Run(name, func(t *testing.T) {
			ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
			t.Cleanup(ses.cleanCache)
			require.NoError(t, ses.SetSessionSysVar(ctx, name, int64(0)))
			prepared := &PrepareStmt{}
			ses.prepareStmts["vector-prepare"] = prepared
			off := &trackedStatement{}
			ses.cachePlan("vector-sql", []tree.Statement{off}, []*plan.Plan{{}})
			require.NoError(t, ses.SetSessionSysVar(ctx, strings.ToUpper(name), "off"))
			require.Error(t, ses.SetSessionSysVar(ctx, name, "invalid"))
			require.True(t, ses.isCached("vector-sql"))
			require.Zero(t, off.freed)
			require.False(t, prepared.needsRebuild)
			require.NoError(t, ses.SetSessionSysVar(ctx, name, int64(1)))
			require.False(t, ses.isCached("vector-sql"))
			require.Equal(t, 1, off.freed)
			require.True(t, prepared.needsRebuild)
			require.Same(t, prepared, ses.prepareStmts["vector-prepare"])
			prepared.needsRebuild = false // Simulate the existing successful EXECUTE rebuild.
			on := &trackedStatement{}
			ses.cachePlan("vector-sql", []tree.Statement{on}, []*plan.Plan{{}})
			require.NoError(t, ses.SetSessionSysVar(ctx, name, "on"))
			require.True(t, ses.isCached("vector-sql"))
			require.Zero(t, on.freed)
			require.False(t, prepared.needsRebuild)
			require.NoError(t, ses.SetSessionSysVar(ctx, name, int64(0)))
			require.False(t, ses.isCached("vector-sql"))
			require.Equal(t, 1, on.freed)
			require.True(t, prepared.needsRebuild)
			require.Same(t, prepared, ses.prepareStmts["vector-prepare"])
			require.Equal(t, 1, off.freed)
		})
	}
}

func TestPlanCacheMalformedGenerationRejected(t *testing.T) {
	pc := newPlanCache(1)
	defer pc.clean()
	old := &pbplan.Plan{Plan: &pbplan.Plan_Query{Query: &pbplan.Query{}}}
	pc.cache("q", []tree.Statement{&trackedStatement{}}, []*pbplan.Plan{old})
	malformed := &pbplan.Plan{Plan: (*pbplan.Plan_Query)(nil)}
	require.False(t, pc.updatePlanGeneration("q", 0, old, malformed, timestamp.Timestamp{}, planStatsDependencies{}))
	require.Same(t, old, pc.get("q").plans[0])
	require.False(t, pc.get("q").invalid)
}

func TestPlanCacheRejectsExecutionDependentAccess(t *testing.T) {
	for _, tc := range []struct {
		name      string
		query     *pbplan.Query
		cacheable bool
	}{
		{"ordinary", &pbplan.Query{StmtType: pbplan.Query_SELECT}, true},
		{"temporal base", &pbplan.Query{StmtType: pbplan.Query_SELECT, ExecutionDependentAccess: true, Nodes: []*pbplan.Node{{NodeType: pbplan.Node_TABLE_SCAN, TableDef: &pbplan.TableDef{Name: "events"}}}}, false},
		{"temporal index", &pbplan.Query{StmtType: pbplan.Query_SELECT, ExecutionDependentAccess: true, Nodes: []*pbplan.Node{{NodeType: pbplan.Node_TABLE_SCAN, TableDef: &pbplan.TableDef{Name: "__mo_index_secondary_events"}}}}, false},
		{"missing query", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pc := newPlanCache(1)
			stmt := &trackedStatement{}
			p := &pbplan.Plan{Plan: &pbplan.Plan_Query{Query: tc.query}}
			pc.cache("query", []tree.Statement{stmt}, []*pbplan.Plan{p})
			require.Equal(t, tc.cacheable, pc.isCached("query"))
			if tc.cacheable {
				require.Zero(t, stmt.freed)
			} else {
				require.Equal(t, 1, stmt.freed)
			}
			pc.clean()
			require.Equal(t, 1, stmt.freed, "the LRU owns each transferred AST exactly once")
		})
	}
}

func TestPlanCacheRejectsExecutionDependentReplacement(t *testing.T) {
	pc := newPlanCache(1)
	stmt := &trackedStatement{}
	old := &pbplan.Plan{Plan: &pbplan.Plan_Query{Query: &pbplan.Query{StmtType: pbplan.Query_SELECT}}}
	pc.cache("query", []tree.Statement{stmt}, []*pbplan.Plan{old})
	cached := pc.get("query")
	snapshot := cached.planSnapshotTS[0]
	marked := &pbplan.Plan{Plan: &pbplan.Plan_Query{Query: &pbplan.Query{StmtType: pbplan.Query_SELECT, ExecutionDependentAccess: true}}}
	require.False(t, pc.updatePlanGeneration("query", 0, old, marked, timestamp.Timestamp{PhysicalTime: 42}, planStatsDependencies{}))
	require.True(t, cached.invalid)
	require.Same(t, old, cached.plans[0])
	require.Equal(t, snapshot, cached.planSnapshotTS[0])
	require.Zero(t, stmt.freed, "an executing wrapper may still borrow the invalidated AST")
	pc.clean()
	require.Equal(t, 1, stmt.freed)
}

func TestCachedLookupCancellationPreservesGeneration(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.SetCmd(COM_QUERY)
	input := &UserInput{sql: "select 1"}
	input.genHash()
	stmt := &trackedStatement{}
	p := &pbplan.Plan{Plan: &pbplan.Plan_Query{Query: &pbplan.Query{StmtType: pbplan.Query_SELECT}}}
	ses.cachePlan(input.getHash(), []tree.Statement{stmt}, []*pbplan.Plan{p})
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := fmt.Errorf("cancelled before cached lookup")
	cancel(cause)
	ec := &ExecCtx{reqCtx: ctx, ses: ses, proc: ses.GetProc(), input: input}
	cws, err := GetComputationWrapper(ec, "", "root", nil, ses.GetProc(), ses)
	require.Same(t, cause, err)
	require.Empty(t, cws)
	require.True(t, ses.isCached(input.getHash()))
	require.Zero(t, stmt.freed)
}
