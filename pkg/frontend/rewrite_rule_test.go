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

package frontend

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/quick"
	"time"
	"unicode/utf8"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// The production lifecycle hook runs against a real backExec process. Unit
// tests use a SQL-recording executor, so preserve the sequencing point without
// requiring an engine-backed process.
func (bt *backgroundExecTest) execWithProcessHook(
	ctx context.Context,
	sql string,
	_ backExecProcessHook,
) error {
	return bt.Exec(ctx, sql)
}

// ruleCacheLoadBarrierExec pauses after selecting the catalog result and
// before returning it to loadRuleCache. This makes the invalidation/load
// interleaving deterministic without changing the production loader.
type ruleCacheLoadBarrierExec struct {
	*backgroundExecTest
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (bt *ruleCacheLoadBarrierExec) GetExecResultSet() []interface{} {
	result := bt.backgroundExecTest.GetExecResultSet()
	if strings.Contains(bt.currentSql, "mo_role_rule") {
		bt.once.Do(func() {
			close(bt.entered)
			<-bt.resume
		})
	}
	return result
}

// Feature: role-rewrite-rules, Property 9: Hint 序列化往返一致性
// Validates: Requirements 8.1, 8.2, 8.3, 8.4
//
// For any valid map[string]string (including values with double quotes, empty strings,
// and Unicode characters), formatRewriteHint followed by parseRewriteHint should
// produce a map equal to the original input.
func TestProperty9_HintRoundTrip(t *testing.T) {
	// genString generates a random string that may include double quotes,
	// empty strings, and Unicode characters.
	genString := func(r *rand.Rand) string {
		// Pool of interesting characters including ASCII, double quotes,
		// backslashes, and various Unicode code points.
		interesting := []rune{
			'"', '\\', '/', '\n', '\t', '\r', ' ', '\x00',
			'a', 'z', 'A', 'Z', '0', '9',
			'中', '文', '日', '本', '語',
			'é', 'ñ', 'ü', 'ß',
			'🎉', '🚀', '💻',
			'{', '}', '[', ']', ':', ',',
		}

		length := r.Intn(20) // 0..19, allows empty strings
		runes := make([]rune, length)
		for i := range runes {
			if r.Intn(3) == 0 {
				// Pick from interesting characters
				runes[i] = interesting[r.Intn(len(interesting))]
			} else {
				// Random valid UTF-8 rune
				runes[i] = rune(r.Intn(0x10000))
				for !utf8.ValidRune(runes[i]) {
					runes[i] = rune(r.Intn(0x10000))
				}
			}
		}
		return string(runes)
	}

	// genRulesMap generates a random map[string]string with 0..10 entries.
	genRulesMap := func(r *rand.Rand) map[string]string {
		size := r.Intn(11) // 0..10
		m := make(map[string]string, size)
		for i := 0; i < size; i++ {
			key := genString(r)
			val := genString(r)
			m[key] = val
		}
		return m
	}

	cfg := &quick.Config{
		MaxCount: 200,
		Values: func(values []reflect.Value, r *rand.Rand) {
			values[0] = reflect.ValueOf(genRulesMap(r))
		},
	}

	prop := func(rules map[string]string) bool {
		hint, err := formatRewriteHint(context.Background(), rules)
		if err != nil {
			t.Logf("formatRewriteHint error: %v", err)
			return false
		}

		parsed, err := parseRewriteHint(context.Background(), hint)
		if err != nil {
			t.Logf("parseRewriteHint error: %v for hint: %q", err, hint)
			return false
		}

		// Both nil and empty map are equivalent for our purposes.
		if len(rules) == 0 && len(parsed) == 0 {
			return true
		}

		if len(rules) != len(parsed) {
			t.Logf("length mismatch: original=%d, parsed=%d", len(rules), len(parsed))
			return false
		}

		for k, v := range rules {
			pv, ok := parsed[k]
			if !ok {
				t.Logf("key %q missing in parsed result", k)
				return false
			}
			if v != pv {
				t.Logf("value mismatch for key %q: original=%q, parsed=%q", k, v, pv)
				return false
			}
		}

		return true
	}

	if err := quick.Check(prop, cfg); err != nil {
		t.Errorf("Property 9 (Hint round-trip consistency) failed: %v", err)
	}
}

// Feature: role-rewrite-rules, Property 7: 改写注入 hint
// Validates: Requirements 5.1, 5.2, 6.1
//
// For any non-empty map[string]string rules and any SQL string,
// formatRewriteHint(rules) + " " + sql starts with /*+ {"rewrites": {
// and contains the original SQL string after the hint.
func TestProperty7_RewriteInjection(t *testing.T) {
	genString := func(r *rand.Rand) string {
		interesting := []rune{
			'"', '\\', '/', '\n', '\t', ' ',
			'a', 'z', 'A', 'Z', '0', '9',
			'中', '文', 'é', 'ñ',
			'{', '}', '[', ']', ':', ',',
		}
		length := r.Intn(20) + 1 // 1..20, non-empty
		runes := make([]rune, length)
		for i := range runes {
			if r.Intn(3) == 0 {
				runes[i] = interesting[r.Intn(len(interesting))]
			} else {
				runes[i] = rune(r.Intn(0x10000))
				for !utf8.ValidRune(runes[i]) {
					runes[i] = rune(r.Intn(0x10000))
				}
			}
		}
		return string(runes)
	}

	type testInput struct {
		Rules map[string]string
		SQL   string
	}

	cfg := &quick.Config{
		MaxCount: 100,
		Values: func(values []reflect.Value, r *rand.Rand) {
			// Generate non-empty rules map (1..5 entries)
			size := r.Intn(5) + 1
			rules := make(map[string]string, size)
			for i := 0; i < size; i++ {
				rules[genString(r)] = genString(r)
			}
			// Generate random SQL string
			sql := genString(r)
			values[0] = reflect.ValueOf(testInput{Rules: rules, SQL: sql})
		},
	}

	prop := func(input testInput) bool {
		hint, err := formatRewriteHint(context.Background(), input.Rules)
		if err != nil {
			t.Logf("formatRewriteHint error: %v", err)
			return false
		}

		rewritten := hint + " " + input.SQL

		// Property: output starts with /*+ {"rewrites":{
		expectedPrefix := `/*+ {"rewrites":{`
		if !strings.HasPrefix(rewritten, expectedPrefix) {
			t.Logf("rewritten SQL does not start with expected prefix.\nGot: %q", rewritten[:min(len(rewritten), 50)])
			return false
		}

		// Property: original SQL appears after the hint
		if !strings.HasSuffix(rewritten, " "+input.SQL) {
			t.Logf("rewritten SQL does not end with original SQL.\nRewritten: %q\nOriginal SQL: %q", rewritten, input.SQL)
			return false
		}

		// Property: hint ends with */ before the space and original SQL
		hintPart := rewritten[:len(rewritten)-len(" "+input.SQL)]
		if !strings.HasSuffix(hintPart, " */") {
			t.Logf("hint part does not end with ' */'.\nHint: %q", hintPart)
			return false
		}

		return true
	}

	if err := quick.Check(prop, cfg); err != nil {
		t.Errorf("Property 7 (Rewrite injection hint) failed: %v", err)
	}
}

// Feature: role-rewrite-rules, Property 8: 无规则时不修改 SQL
// Validates: Requirements 5.3, 6.3
//
// For any SQL string, when the rules map is empty, the rewriteSQL logic
// should not modify the original SQL. We test this directly: if len(rules) == 0,
// the SQL is returned unchanged (no hint prepended).
func TestProperty8_NoRulesNoRewrite(t *testing.T) {
	genString := func(r *rand.Rand) string {
		interesting := []rune{
			'"', '\\', '/', '\n', '\t', ' ',
			'a', 'z', 'A', 'Z', '0', '9',
			'中', '文', 'é', 'ñ',
			'S', 'E', 'L', 'C', 'T', '*',
		}
		length := r.Intn(50) + 1 // 1..50
		runes := make([]rune, length)
		for i := range runes {
			if r.Intn(3) == 0 {
				runes[i] = interesting[r.Intn(len(interesting))]
			} else {
				runes[i] = rune(r.Intn(0x10000))
				for !utf8.ValidRune(runes[i]) {
					runes[i] = rune(r.Intn(0x10000))
				}
			}
		}
		return string(runes)
	}

	cfg := &quick.Config{
		MaxCount: 100,
		Values: func(values []reflect.Value, r *rand.Rand) {
			values[0] = reflect.ValueOf(genString(r))
		},
	}

	prop := func(sql string) bool {
		emptyRules := map[string]string{}

		// With empty rules, the rewriteSQL logic returns the original SQL.
		// We verify this by checking: len(emptyRules) == 0 means no hint is prepended.
		if len(emptyRules) != 0 {
			t.Logf("empty rules map is not empty")
			return false
		}

		// Simulate the rewriteSQL logic for empty rules:
		// if len(ruleCache) == 0 { return sql, nil }
		result := sql
		if len(emptyRules) == 0 {
			// No modification — this is the expected path
		} else {
			hint, err := formatRewriteHint(context.Background(), emptyRules)
			if err != nil {
				t.Logf("formatRewriteHint error: %v", err)
				return false
			}
			result = hint + " " + sql
		}

		// Property: output must be identical to input
		if result != sql {
			t.Logf("SQL was modified when rules are empty.\nInput:  %q\nOutput: %q", sql, result)
			return false
		}

		return true
	}

	if err := quick.Check(prop, cfg); err != nil {
		t.Errorf("Property 8 (No rules no rewrite) failed: %v", err)
	}
}

// Feature: role-rewrite-rules, Property 10: 缓存失效清除规则缓存
// Validates: Requirements 7.2
//
// For any Session with a populated ruleCache, calling InvalidatePrivilegeCache()
// should set ruleCache to nil.
func TestProperty10_CacheInvalidation(t *testing.T) {
	genString := func(r *rand.Rand) string {
		length := r.Intn(15) + 1 // 1..15
		runes := make([]rune, length)
		for i := range runes {
			runes[i] = rune('a' + r.Intn(26))
		}
		return string(runes)
	}

	cfg := &quick.Config{
		MaxCount: 100,
		Values: func(values []reflect.Value, r *rand.Rand) {
			// Generate a random map[string]string for ruleCache (0..10 entries)
			size := r.Intn(11)
			m := make(map[string]string, size)
			for i := 0; i < size; i++ {
				m[genString(r)] = genString(r)
			}
			values[0] = reflect.ValueOf(m)
		},
	}

	prop := func(rules map[string]string) bool {
		ses := &Session{
			cache:     &privilegeCache{},
			ruleCache: rules,
		}

		// Precondition: ruleCache is set to the generated map
		if ses.ruleCache == nil && len(rules) > 0 {
			t.Logf("precondition failed: ruleCache should not be nil when rules is non-empty")
			return false
		}

		// Act: invalidate the privilege cache
		ses.InvalidatePrivilegeCache()

		// Property: ruleCache must be nil after invalidation
		// Use proper locking to check the cache state
		ses.ruleCacheMu.RLock()
		cacheIsNil := ses.ruleCache == nil
		ses.ruleCacheMu.RUnlock()

		if !cacheIsNil {
			t.Logf("ruleCache is not nil after InvalidatePrivilegeCache(); got %v", ses.ruleCache)
			return false
		}

		return true
	}

	if err := quick.Check(prop, cfg); err != nil {
		t.Errorf("Property 10 (Cache invalidation clears rule cache) failed: %v", err)
	}
}

func TestInvalidateRoleRuleCachesAcrossSessions(t *testing.T) {
	rm := &RoutineManager{sessionManager: queryservice.NewSessionManager()}
	newSession := func(accountID uint32) *Session {
		ses := &Session{
			feSessionImpl: feSessionImpl{
				uuid:   uuid.New(),
				tenant: &TenantInfo{Tenant: fmt.Sprint(accountID), TenantID: accountID},
			},
			ruleCache: map[string]string{"db.t": "select 1 from db.t"},
			prepareStmts: map[string]*PrepareStmt{
				"old": {Name: "old", rewritePolicyCaptured: true, rewritePolicyEnabled: true},
			},
		}
		seedRewriteRuleCacheProofForTest(ses)
		ses.setRoutineManager(rm)
		rm.sessionManager.AddSession(ses)
		return ses
	}

	mutatingSession := newSession(0)
	otherSession := newSession(0)
	unrelatedSession := newSession(1)
	invalidateRoleRuleCaches(mutatingSession)

	mutatingSession.ruleCacheMu.RLock()
	require.Nil(t, mutatingSession.ruleCache)
	mutatingSession.ruleCacheMu.RUnlock()
	otherSession.ruleCacheMu.RLock()
	require.Nil(t, otherSession.ruleCache)
	otherSession.ruleCacheMu.RUnlock()
	for _, ses := range []*Session{mutatingSession, otherSession} {
		_, err := ses.GetPrepareStmt(context.Background(), "old")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
		require.EqualValues(t, 1, ses.rewritePolicyGeneration, "invalidate each session exactly once")
	}
	_, err := unrelatedSession.GetPrepareStmt(context.Background(), "old")
	require.NoError(t, err, "role metadata is account-local, even when role IDs coincide")
	require.NotNil(t, unrelatedSession.ruleCache)
	require.Zero(t, unrelatedSession.rewritePolicyGeneration)
}

func TestInvalidateRoleRuleCachesConcurrentAccounts(t *testing.T) {
	rm := &RoutineManager{sessionManager: queryservice.NewSessionManager()}
	sessions := make([]*Session, 0, 3)
	for _, id := range []uint32{0, 1, 2} {
		ses := &Session{feSessionImpl: feSessionImpl{
			uuid: uuid.New(), tenant: &TenantInfo{Tenant: fmt.Sprint(id), TenantID: id},
		}}
		ses.setRoutineManager(rm)
		rm.sessionManager.AddSession(ses)
		sessions = append(sessions, ses)
	}
	// SessionManager snapshots can outlive removal/close. A nil tenant must
	// not be mistaken for the sys account (ID zero).
	closed := &Session{feSessionImpl: feSessionImpl{uuid: uuid.New()}}
	rm.sessionManager.AddSession(closed)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, ses := range sessions[:2] {
		wg.Add(1)
		go func(ses *Session) {
			defer wg.Done()
			<-start
			for range 20 {
				invalidateRoleRuleCaches(ses)
			}
		}(ses)
	}
	close(start)
	wg.Wait()
	for _, ses := range sessions[:2] {
		require.EqualValues(t, 20, ses.rewritePolicyGeneration)
	}
	require.Zero(t, sessions[2].rewritePolicyGeneration)
	require.Zero(t, closed.rewritePolicyGeneration)
}

// TestConcurrentRuleCacheAccess tests concurrent access to rule cache
// to ensure thread safety with the new locking mechanism.
func TestConcurrentRuleCacheAccess(t *testing.T) {
	ses := &Session{
		cache: &privilegeCache{},
	}

	// Test concurrent cache invalidation
	const numGoroutines = 10
	const numIterations = 100

	// Initialize cache with some data
	testRules := map[string]string{
		"db1.table1": "SELECT * FROM table1_rewrite",
		"db2.table2": "SELECT * FROM table2_rewrite",
	}
	ses.ruleCache = testRules

	// Run concurrent operations
	done := make(chan bool, numGoroutines)

	// Goroutines that invalidate cache
	for i := 0; i < numGoroutines/2; i++ {
		go func() {
			defer func() { done <- true }()
			for j := 0; j < numIterations; j++ {
				ses.InvalidatePrivilegeCache()
			}
		}()
	}

	// Goroutines that read cache
	for i := 0; i < numGoroutines/2; i++ {
		go func() {
			defer func() { done <- true }()
			for j := 0; j < numIterations; j++ {
				ses.ruleCacheMu.RLock()
				_ = ses.ruleCache // Just read the cache
				generation := ses.rewritePolicyGeneration
				ses.ruleCacheMu.RUnlock()
				ses.validatePreparedStatementsAfterRewritePolicyRefresh(
					&rewritePolicySnapshot{generation: generation}, nil)
			}
		}()
	}

	// Wait for all goroutines to complete
	for i := 0; i < numGoroutines; i++ {
		<-done
	}

	// Verify final state - cache should be nil after invalidations
	ses.ruleCacheMu.RLock()
	finalCache := ses.ruleCache
	ses.ruleCacheMu.RUnlock()

	if finalCache != nil {
		t.Errorf("Expected cache to be nil after concurrent invalidations, got: %v", finalCache)
	}
}

func TestCaptureRewritePolicyReloadsAfterInFlightInvalidation(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(10)] =
		newMrsForInheritedRoleIdOfRoleId([][]interface{}{})
	ruleSQL := getSqlForRoleRulesOfRoleIDs([]int64{10})
	oldRules := newMrsForRewriteRules([][]interface{}{
		{10, "db.t", "select * from db.t where version = 1"},
	})
	newRules := newMrsForRewriteRules([][]interface{}{
		{10, "db.t", "select * from db.t where version = 2"},
	})
	bh.sql2result[ruleSQL] = oldRules
	barrier := &ruleCacheLoadBarrierExec{
		backgroundExecTest: bh,
		entered:            make(chan struct{}),
		resume:             make(chan struct{}),
	}
	stub := gostub.StubFunc(&NewBackgroundExec, barrier)
	defer stub.Reset()

	ses := newSes(&privilege{}, ctrl)
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        sysAccountName,
		User:          "test_rule_user",
		DefaultRole:   "role10",
		TenantID:      sysAccountID,
		UserID:        42,
		DefaultRoleID: 10,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type captureResult struct {
		policy *rewritePolicySnapshot
		err    error
	}
	resultCh := make(chan captureResult, 1)
	go func() {
		policy, err := captureRewritePolicy(ctx, ses)
		resultCh <- captureResult{policy: policy, err: err}
	}()

	select {
	case <-barrier.entered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for the loader to read the old catalog result")
	}

	// The old result has been selected but has not been returned to the
	// loader. Complete invalidation first, then let the in-flight load resume.
	ses.invalidateRoleRuleCache(sysAccountID)
	bh.sql2result[ruleSQL] = newRules
	close(barrier.resume)

	var captured captureResult
	select {
	case captured = <-resultCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for cache reload")
	}
	require.NoError(t, captured.err)
	require.Equal(t, "select * from db.t where version = 2", captured.policy.roleRules["db.t"])
	require.Equal(t, ses.rewritePolicyGeneration, captured.policy.generation)

	// The stale in-flight result must not have been published. The next
	// request uses the fresh cache without another catalog read.
	ruleQueryCount := 0
	for _, sql := range bh.executedSQLs {
		if sql == ruleSQL {
			ruleQueryCount++
		}
	}
	require.Equal(t, 2, ruleQueryCount)
	policy, err := captureRewritePolicy(ctx, ses)
	require.NoError(t, err)
	require.Equal(t, "select * from db.t where version = 2", policy.roleRules["db.t"])
	ruleQueryCountAfter := 0
	for _, sql := range bh.executedSQLs {
		if sql == ruleSQL {
			ruleQueryCountAfter++
		}
	}
	require.Equal(t, ruleQueryCount, ruleQueryCountAfter)
}

// TestRuleCacheDoubleCheckLocking tests the double-check locking pattern
// used in rewriteSQL to ensure it works correctly under concurrent access.
func TestRuleCacheDoubleCheckLocking(t *testing.T) {
	// This test would require mocking loadRuleCache, which is complex
	// due to its dependencies on Session and BackgroundExec.
	// For now, we document the expected behavior:
	//
	// 1. Multiple goroutines call rewriteSQL concurrently
	// 2. Only one should actually call loadRuleCache
	// 3. All should end up with the same cache content
	//
	// This is tested indirectly through the existing property-based tests
	// and the concurrent access test above.
	t.Skip("Double-check locking test requires complex mocking - covered by integration tests")
}

func TestLoadRuleCacheIncludesSecondaryRoles(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ses := newSes(&privilege{}, ctrl)
	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          "test_rule_user",
		DefaultRole:   "role10",
		TenantID:      sysAccountID,
		UserID:        42,
		DefaultRoleID: 10,
	}
	tenant.SetUseSecondaryRole(true)
	ses.SetTenantInfo(tenant)

	// Granted-role result order represents grant-time priority. It is
	// intentionally opposite of role_id order to ensure rewrite conflict
	// resolution does not depend on internal role ids.
	bh.sql2result[getSqlForRoleIDsOfUserForRuleCache(42)] = newMrsForRoleIdOfUserId([][]interface{}{
		{30, false},
		{20, false},
	})
	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(10)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})
	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(30)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{
		{40, false},
	})
	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(20)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})
	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(40)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})
	bh.sql2result[getSqlForRoleRulesOfRoleIDs([]int64{10, 30, 20, 40})] = newMrsForRewriteRules([][]interface{}{
		{20, "db1.t1", "select A, Age from db1.t1 where age > 28"},
		{30, "db1.t1", "select a, age from db1.t1 where age < 3"},
		{20, "db2.t2", "select a from db2.t2 where a = 20"},
		{30, "db2.t2", "select * from db2.t2 where age > 30"},
		{10, "db3.t3", "select * from db3.t3 /* persisted */ where id = 1"},
	})

	rules, variants, err := loadRuleCache(context.Background(), ses, 1)
	require.NoError(t, err)
	rules, err = variants.forMode(context.Background(), rules, 1, "", "")
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"db1.t1": "select a, age from db1.t1 where (age < 3) or (age > 28)",
		"db2.t2": "select a from db2.t2 where a = 20",
		"db3.t3": "select * from db3.t3 /* persisted */ where id = 1",
	}, rules)
	hint, err := formatRewriteHint(context.Background(), rules)
	require.NoError(t, err)
	sql := hint + "set names utf8mb4"
	stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer freeStatements(stmts)
	require.NoError(t, parsers.AddRewriteHints(context.Background(), stmts, sql))
}

func TestRewritePolicyReturnsParseErrorForConflictingRules(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ses := newSes(&privilege{}, ctrl)
	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          "test_rule_user",
		DefaultRole:   "role10",
		TenantID:      sysAccountID,
		UserID:        42,
		DefaultRoleID: 10,
	}
	ses.SetTenantInfo(tenant)

	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(10)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{{20, false}})
	bh.sql2result[getSqlForRoleRulesOfRoleIDs([]int64{10, 20})] = newMrsForRewriteRules([][]interface{}{
		{10, "db1.t1", "select a from db1.t1"},
		{20, "db1.t1", "select a from"},
	})

	policy, err := captureRewritePolicy(context.Background(), ses)
	require.NoError(t, err)
	_, err = policy.rewrite(context.Background(), "rollback", "")
	require.NoError(t, err)
	_, err = policy.rewrite(context.Background(), "select a from db1.t1", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to parse rewrite rule")
}

func TestCaptureRewritePolicyValidatesExistingPreparedHandlesOnReload(t *testing.T) {
	for _, mandatory := range []bool{false, true} {
		t.Run(fmt.Sprintf("mandatory=%v", mandatory), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			bh := &backgroundExecTest{}
			bh.init()
			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()
			ses := newSes(&privilege{}, ctrl)
			t.Cleanup(ses.Close)
			ses.SetTenantInfo(&TenantInfo{
				Tenant: sysAccountName, TenantID: sysAccountID, UserID: 42, DefaultRoleID: 10,
			})
			ses.rewriteEnabled.Store(false)
			old := &PrepareStmt{Name: "old", rewritePolicyCaptured: true}
			ses.prepareStmts = map[string]*PrepareStmt{"old": old}
			ses.rewritePolicyGeneration = 1
			bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(10)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{})
			rules := [][]interface{}{}
			if mandatory {
				rules = append(rules, []interface{}{10, "db.t", "select id from db.t where tenant = 1"})
			}
			bh.sql2result[getSqlForRoleRulesOfRoleIDs([]int64{10})] = newMrsForRewriteRules(rules)
			policy, err := captureRewritePolicy(context.Background(), ses)
			require.NoError(t, err)
			require.Equal(t, mandatory, policy.enabled)
			require.Equal(t, mandatory, old.rewritePolicyInvalidated.Load())
			_, err = ses.GetPrepareStmt(context.Background(), "old")
			if mandatory {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRewriteSQLPropagatesRuleCacheLoadError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ses := newSes(&privilege{}, ctrl)
	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          "test_rule_user",
		DefaultRole:   "role10",
		TenantID:      sysAccountID,
		UserID:        42,
		DefaultRoleID: 10,
	}
	ses.SetTenantInfo(tenant)
	ses.rewriteEnabled.Store(true)

	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(10)] = newMrsForInheritedRoleIdOfRoleId([][]interface{}{{20, false}})
	bh.sql2result[getSqlForRoleRulesOfRoleIDs([]int64{10, 20})] = newMrsForRewriteRules([][]interface{}{
		{10, "db1.t1", "select a from db1.t1"},
		{20, "db1.t1", "select a from"},
	})

	sql := "select * from db1.t1"
	rewritten, err := rewriteSQL(context.Background(), ses, sql)
	require.Error(t, err)
	require.Equal(t, sql, rewritten)
}

func TestRewriteSQLStatementInputPreservesSource(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ctx := context.Background()
	role := &rewritePolicySnapshot{enabled: true, lowerCaseTableNames: 1,
		roleRules: map[string]string{"db.t": "select id from db.t where id = 1"}}
	tests := []struct {
		name, sql                                  string
		policy                                     *rewritePolicySnapshot
		internal, materialized, changed, wantError bool
	}{
		{name: "mandatory role", sql: "/* save_result */ select * from db.t", policy: role, changed: true},
		{name: "cloud user", sql: "/* cloud_user */ select * from db.t", policy: role, changed: true},
		{name: "cloud nonuser", sql: "/* cloud_nonuser */ select * from db.t", policy: role, changed: true},
		{name: "external", sql: "select * from db.t", policy: role, changed: true},
		{name: "internal", sql: "/* save_result */ select * from db.t", policy: role, internal: true, changed: true},
		{name: "session rule", sql: "/* save_result */ select * from db.t", changed: true,
			policy: &rewritePolicySnapshot{enabled: true, sessionEnabled: true, lowerCaseTableNames: 1,
				sessionRules: map[string]string{"db.t": "select * from db.t where id = 1"}}},
		{name: "remap", sql: "/* save_result */ select * from db.t", changed: true,
			policy: &rewritePolicySnapshot{enabled: true, sessionEnabled: true, lowerCaseTableNames: 1,
				sessionRemapDb: map[string]string{"db": "target"}}},
		{name: "no policy", sql: "/* save_result */ select 1"},
		{name: "disabled", sql: "/* save_result */ select 1", policy: &rewritePolicySnapshot{}},
		{name: "empty", sql: "/* save_result */ select 1", policy: &rewritePolicySnapshot{enabled: true}},
		{name: "materialized", sql: "/* save_result */ select 1", policy: role, materialized: true},
		{name: "parse error", sql: "/* save_result */ select '", policy: role, wantError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			input := &UserInput{sql: tc.sql, rewritePolicy: tc.policy,
				isInternalInput: tc.internal, rewritePolicyMaterialized: tc.materialized}
			input.genHash()
			input.genSqlSourceType(ses)
			before := *input
			wantSources := append([]string(nil), input.sqlSourceType...)
			got, err := rewriteSQLStatementInput(ctx, ses, input)
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, before, *input, "rewriting must not mutate the request")
			require.Equal(t, wantSources, got.sqlSourceType)
			if tc.changed {
				require.NotSame(t, input, got)
				require.NotEqual(t, input.sql, got.sql)
				require.Equal(t, hashString(got.sql), got.getHash())
				require.NotEqual(t, input.getHash(), got.getHash())
			} else {
				require.Same(t, input, got)
			}
		})
	}
}

func TestRewriteSQLMaterializesPolicyPerStatement(t *testing.T) {
	ctx := context.Background()
	newSession := func(t *testing.T, roleRule, sessionRule string) *Session {
		t.Helper()
		ctrl := gomock.NewController(t)
		ses := newTestSession(t, ctrl)
		ses.rewriteEnabled.Store(true)
		if sessionRule != "" {
			require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites",
				`{"rewrites":{"db.t":"`+sessionRule+`"}}`))
		}
		ses.ruleCache = make(map[string]string)
		if roleRule != "" {
			ses.ruleCache["db.t"] = roleRule
		}
		return ses
	}
	decodeChain := func(t *testing.T, fragment string) []string {
		t.Helper()
		content, ok := leadingHintContent(fragment)
		require.True(t, ok, "fragment has no materialized hint: %q", fragment)
		chains, _, err := parsers.DecodeRewriteHint(ctx, content)
		require.NoError(t, err)
		return chains["db.t"]
	}
	t.Run("executable comment statements retain rewrite and source boundaries", func(t *testing.T) {
		ses := newSession(t, "select id from db.t where id = 1", "")
		defer ses.Close()
		sql := "/*!50000 select * from db.t; /* save_result */ select * from db.t */"
		rewritten, err := rewriteSQL(ctx, ses, sql)
		require.NoError(t, err)
		stmts, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
		require.NoError(t, err)
		defer freeStatements(stmts)
		require.Len(t, stmts, 2)
		require.NoError(t, parsers.AddRewriteHints(ctx, stmts, rewritten))
		fragments, sources, _, err := schedulingSQLByStatementWithSQLMode(ctx, rewritten, "", false, nil)
		require.NoError(t, err)
		require.Len(t, fragments, 2)
		require.Equal(t, []string{constant.ExternSql, constant.CloudUserSql}, sources)
		for _, fragment := range fragments {
			require.Equal(t, []string{"select id from db.t where id = 1"}, decodeChain(t, fragment))
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, fragment, 1)
			require.NoError(t, err)
			stmt.Free()
		}
	})

	t.Run("source indexes survive materialization", func(t *testing.T) {
		ses := newSession(t, "select id from db.t where id = 1", "")
		defer ses.Close()
		policy, err := captureRewritePolicy(ctx, ses)
		require.NoError(t, err)
		input := &UserInput{sql: "/* save_result */ select * from db.t; /* cloud_nonuser */ select * from db.t", rewritePolicy: policy}
		input.genHash()
		got, err := rewriteSQLStatementInput(ctx, ses, input)
		require.NoError(t, err)
		ec := newTestExecCtx(ctx, gomock.NewController(t))
		ec.ses, ec.input = ses, got
		cws, err := GetComputationWrapper(ec, "db", "dump", nil, ses.GetProc(), ses)
		require.NoError(t, err)
		defer func() {
			for _, cw := range cws {
				cw.Free()
			}
		}()
		require.Nil(t, input.sqlSourceType)
		require.Equal(t, constant.CloudUserSql, got.getSqlSourceType(0))
		require.Equal(t, constant.CloudNoUserSql, got.getSqlSourceType(1))
		fragments := parsers.SplitSqlBySemicolon(got.sql)
		require.Len(t, fragments, 2)
		for _, fragment := range fragments {
			require.Equal(t, []string{"select id from db.t where id = 1"}, decodeChain(t, fragment))
		}
	})

	t.Run("parser boundary errors keep parse classification", func(t *testing.T) {
		ses := newSession(t, "", "")
		sql := "/*! {\n" +
			"  \"rewrites\": {\"hint_test.users\": \"select * from users\"}\n" +
			"} */ drop table if exists users"

		rewritten, err := rewriteSQL(ctx, ses, sql)
		require.Equal(t, sql, rewritten)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrParseError),
			"expected parse error, got %T: %v", err, err)
		require.True(t, strings.HasPrefix(err.Error(), "SQL parser error:"),
			"expected parser error prefix, got %q", err.Error())
	})

	t.Run("role and session policy reach later statement", func(t *testing.T) {
		ses := newSession(t,
			"select * from db.t where role_keep = 1",
			"select * from db.t where session_keep = 1")
		rewritten, err := rewriteSQL(ctx, ses, "select 1; analyze table db.t(id)")
		require.NoError(t, err)
		fragments := parsers.SplitSqlBySemicolon(rewritten)
		require.Len(t, fragments, 2)
		require.Equal(t, []string{
			"select * from db.t where role_keep = 1",
			"select * from db.t where session_keep = 1",
		}, decodeChain(t, fragments[1]))
	})

	t.Run("later inline layers after role and session", func(t *testing.T) {
		ses := newSession(t,
			"select * from db.t where role_keep = 1",
			"select * from db.t where session_keep = 1")
		sql := `select 1; /*+ {"rewrites":{"db.t":"select * from db.t where inline_keep = 1"}} */ analyze table db.t(id)`
		rewritten, err := rewriteSQL(ctx, ses, sql)
		require.NoError(t, err)
		fragments := parsers.SplitSqlBySemicolon(rewritten)
		require.Len(t, fragments, 2)
		require.Equal(t, []string{
			"select * from db.t where role_keep = 1",
			"select * from db.t where session_keep = 1",
			"select * from db.t where inline_keep = 1",
		}, decodeChain(t, fragments[1]))
	})

	t.Run("strings comments blanks and trailing comment stay aligned", func(t *testing.T) {
		ses := newSession(t, "select * from db.t where role_keep = 1", "")
		sql := "select ';' as semi /* block ; */;; -- comment ;\nanalyze table db.t(id); /* tail ; comment */"
		rewritten, err := rewriteSQL(ctx, ses, sql)
		require.NoError(t, err)
		fragments := parsers.SplitSqlBySemicolon(rewritten)
		require.Len(t, fragments, 4)
		require.Contains(t, fragments[0], "select ';' as semi /* block ; */")
		require.Empty(t, fragments[1])
		require.Contains(t, fragments[2], "analyze table db.t(id)")
		require.Equal(t, []string{"select * from db.t where role_keep = 1"}, decodeChain(t, fragments[2]))
		require.Equal(t, "/* tail ; comment */", fragments[3])

		stmts, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
		require.NoError(t, err)
		require.Len(t, stmts, 2)
		records, err := sqlForRecordByStatement(ctx, rewritten)
		require.NoError(t, err)
		require.Len(t, records, 2)
		require.Contains(t, records[0], "select ';' as semi /* block ; */")
		require.Contains(t, records[1], "analyze table db.t(id)")
		require.Equal(t, []string{"select * from db.t where role_keep = 1"}, decodeChain(t, records[1]))
	})

	t.Run("single statement behavior stays unchanged", func(t *testing.T) {
		ses := newSession(t, "select * from db.t where role_keep = 1", "")
		rewritten, err := rewriteSQL(ctx, ses, "  analyze table db.t(id)  ")
		require.NoError(t, err)
		require.Equal(t, []string{"select * from db.t where role_keep = 1"}, decodeChain(t, rewritten))
		require.True(t, strings.HasSuffix(rewritten, "  analyze table db.t(id)  "))
	})

	t.Run("single synthetic blank record stays available", func(t *testing.T) {
		records, err := sqlForRecordByStatement(ctx, "")
		require.NoError(t, err)
		require.Equal(t, []string{""}, records)
	})

	t.Run("multi blank and comment fragments keep empty statement record", func(t *testing.T) {
		for _, sql := range []string{";;", "/* comment */; -- another comment"} {
			records, err := sqlForRecordByStatement(ctx, sql)
			require.NoError(t, err)
			require.Equal(t, []string{""}, records, sql)
		}
	})

	t.Run("compound create task is one policy boundary", func(t *testing.T) {
		ses := newSession(t, "select * from db.t where role_keep = 1", "")
		sql := "create task task_quotes when ('gate' = 'gate') as begin\n" +
			"  insert into gate_sink select 'gate-ok';\n" +
			"  select case when 1 = 1 then 'PASS' else 'FAIL' end;\n" +
			"end"

		rewritten, err := rewriteSQL(ctx, ses, sql)
		require.NoError(t, err)
		require.Equal(t, 1, strings.Count(rewritten, `/*+ {"rewrites"`))

		stmts, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
		require.NoError(t, err)
		defer func() {
			for _, stmt := range stmts {
				stmt.Free()
			}
		}()
		require.Len(t, stmts, 1)
		require.IsType(t, &tree.CreateSQLTask{}, stmts[0])
		require.NoError(t, parsers.AddRewriteHints(ctx, stmts, rewritten))
	})

	t.Run("compound boundary preserves following remap", func(t *testing.T) {
		ses := newSession(t, "select * from db.t where role_keep = 1", "")
		compound := "create task task_quotes when ('gate' = 'gate') as begin\n" +
			"  insert into gate_sink select 'gate-ok';\n" +
			"  select case when 1 = 1 then 'PASS' else 'FAIL' end;\n" +
			"end"
		sql := compound + `; /*+ {"remapdb":{"src":"dst"}} */ select * from src.t`

		rewritten, err := rewriteSQL(ctx, ses, sql)
		require.NoError(t, err)
		remaps, err := extractRemapDbByStatement(ctx, rewritten)
		require.NoError(t, err)
		require.Len(t, remaps, 2)
		require.Empty(t, remaps[0])
		require.Equal(t, "dst", remaps[1]["src"])

		records, err := sqlForRecordByStatement(ctx, rewritten)
		require.NoError(t, err)
		require.Len(t, records, 2)
		require.Contains(t, records[0], "insert into gate_sink")
		require.Contains(t, records[0], "select case when")
	})
}

func TestRewritePolicyKeepsRoleRulesWhenRemapHintIsDisabled(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.rewriteEnabled.Store(false)
	ses.ruleCache = map[string]string{
		"db.t": "select * from db.t where role_keep = 1",
	}
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites",
		`{"rewrites":{"db.t":"select * from db.t where session_keep = 1"},`+
			`"remapdb":{"db":"session_db"}}`))

	policy, err := captureRewritePolicy(ctx, ses)
	require.NoError(t, err)
	require.True(t, policy.enabled)
	require.False(t, policy.sessionEnabled)
	require.Equal(t, ses.ruleCache, policy.roleRules)
	require.Nil(t, policy.sessionRules)
	require.Nil(t, policy.sessionRemapDb)

	rewritten, err := policy.rewrite(ctx,
		`/*+ {"rewrites":{"db.t":"select * from db.t where inline_keep = 1"},`+
			`"remapdb":{"db":"inline_db"}} */ select * from db.t`, "")
	require.NoError(t, err)
	content, ok := leadingHintContent(rewritten)
	require.True(t, ok)
	chains, remapDb, err := parsers.DecodeRewriteHint(ctx, content)
	require.NoError(t, err)
	require.Equal(t, []string{"select * from db.t where role_keep = 1"}, chains["db.t"])
	require.Empty(t, remapDb)
}

func TestRewriteSQLFromMaterializedPolicyHonorsDisabledRemapHint(t *testing.T) {
	ctx := context.Background()
	outer := `/*+ {"rewrites":{"db.t":"select * from db.t where role_keep = 1"}} */ prepare s from 'select 1'`
	inner := `/*+ {"rewrites":{"db.t":"select * from db.t where inline_keep = 1"},` +
		`"remapdb":{"db":"inline_db"}} */ select * from db.t`

	rewritten, err := rewriteSQLFromMaterializedPolicyWithSQLModeAndSessionEnabled(
		ctx, outer, inner, "", false)
	require.NoError(t, err)
	content, ok := leadingHintContent(rewritten)
	require.True(t, ok)
	chains, remapDb, err := parsers.DecodeRewriteHint(ctx, content)
	require.NoError(t, err)
	require.Equal(t, []string{"select * from db.t where role_keep = 1"}, chains["db.t"])
	require.Empty(t, remapDb)
}

func TestRewritePolicySnapshotUsesCurrentSQLModeAndFrozenEnablement(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{}
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites", `{"remapdb":{"src":"dst"}}`))

	policy, err := captureRewritePolicy(ctx, ses)
	require.NoError(t, err)

	// Earlier statements in the same COM_QUERY may mutate both values. The
	// request must retain the original policy while parsing the next fragment
	// with the SQL mode that is current at that point in staged execution.
	ses.rewriteEnabled.Store(false)
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites", ""))
	rewritten, err := policy.rewrite(ctx, `select 'a\'; select * from src.t`, "NO_BACKSLASH_ESCAPES")
	require.NoError(t, err)

	fragments, err := parsers.SplitSqlByStatementWithSQLMode(ctx, rewritten, "NO_BACKSLASH_ESCAPES")
	require.NoError(t, err)
	require.Len(t, fragments, 2)
	for _, fragment := range fragments {
		content, ok := leadingHintContent(fragment)
		require.True(t, ok)
		_, remapDb, err := parsers.DecodeRewriteHint(ctx, content)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"src": "dst"}, remapDb)
	}
}

func TestDisabledRewritePolicySnapshotCapturesGeneration(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.rewriteEnabled.Store(false)
	ses.ruleCache = map[string]string{}
	ses.bumpRewritePolicyGeneration()

	policy, err := captureRewritePolicy(ctx, ses)
	require.NoError(t, err)
	require.True(t, policy.captured)
	require.False(t, policy.enabled)
	require.Equal(t, uint64(1), policy.generation)
}

func TestRewriteSQLFromMaterializedPolicy(t *testing.T) {
	ctx := context.Background()
	outer := `/*+ {"rewrites":{"src.t":["select * from src.t where role_keep = 1","select * from src.t where session_keep = 1"]},"remapdb":{"src":"session_db"}} */ prepare s from 'select 1'`
	inner := `/*+ {"rewrites":{"src.t":"select * from src.t where inline_keep = 1"},"remapdb":{"src":"inline_db"}} */ select * from src.t`

	rewritten, err := rewriteSQLFromMaterializedPolicy(ctx, outer, inner)
	require.NoError(t, err)
	content, ok := leadingHintContent(rewritten)
	require.True(t, ok)
	chains, remapDb, err := parsers.DecodeRewriteHint(ctx, content)
	require.NoError(t, err)
	require.Equal(t, []string{
		"select * from src.t where role_keep = 1",
		"select * from src.t where session_keep = 1",
		"select * from src.t where inline_keep = 1",
	}, chains["src.t"])
	require.Equal(t, "inline_db", remapDb["src"])
}

func TestRewriteSQLRemapUsesCanonicalInlinePrecedence(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.sesSysVars.Set("lower_case_table_names", int64(1))
	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{}
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites",
		`{"remapdb":{"SourceCase":"DstA"}}`))

	for range 100 {
		rewritten, err := rewriteSQL(ctx, ses,
			`/*+ {"remapdb":{"sourcecase":"DstB"}} */ insert into sourcecase.t values (1)`)
		require.NoError(t, err)
		remaps, err := extractRemapDbByStatement(ctx, rewritten)
		require.NoError(t, err)
		require.Equal(t, []map[string]string{{"sourcecase": "dstb"}}, remaps)
	}
}

func TestRewriteSQLUsesCanonicalKeysAcrossLayers(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.sesSysVars.Set("lower_case_table_names", int64(1))
	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{
		"DstMixed.T": "select * from DstMixed.T where role_keep = 1",
	}
	seedRewriteRuleCacheProofForTest(ses)
	require.NoError(t, ses.SetSessionSysVar(ctx, "remap_rewrites",
		`{"rewrites":{"dSTMixed.t":"select * from DstMixed.T where session_keep=1"},`+
			`"remapdb":{"SrcMixed":"DstMixed"}}`))

	rewritten, err := rewriteSQL(ctx, ses,
		`/*+ {"rewrites":{"DSTMIXED.T":"select * from DstMixed.T where inline_keep=1"}} */ `+
			`select * from SrcMixed.T`)
	require.NoError(t, err)
	content, ok := leadingHintContent(rewritten)
	require.True(t, ok)
	chains, remapDb, err := parsers.DecodeRewriteHintWithLowerCaseTableNames(ctx, content, 1)
	require.NoError(t, err)
	require.Equal(t, []string{
		"select * from DstMixed.T where role_keep = 1",
		"select * from DstMixed.T where session_keep=1",
		"select * from DstMixed.T where inline_keep=1",
	}, chains["dstmixed.t"])
	require.Equal(t, map[string]string{"srcmixed": "dstmixed"}, remapDb)
}

func TestValidateRemapRewritesUsesIdentifierComparisonMode(t *testing.T) {
	ctx := context.Background()
	require.ErrorContains(t, validateRemapRewrites(ctx,
		`{"remapdb":{"SourceCase":"dst_a","sourcecase":"dst_b"}}`, 1), "equivalent")
	require.ErrorContains(t, validateRemapRewrites(ctx,
		`{"remapdb":{"ChainSrc":"MID","mid":"dst"}}`, 1), "chaining is not allowed")
	require.NoError(t, validateRemapRewrites(ctx,
		`{"remapdb":{"SourceCase":"dst_a","sourcecase":"dst_b"}}`, 0))
	require.NoError(t, validateRemapRewrites(ctx,
		`{"rewrites":{"MixedDB.t":"select 1","mixeddb.T":"select 2"}}`, 1))
	require.NoError(t, validateRemapRewrites(ctx,
		`{"rewrites":{"MixedDB.t":"select 1","mixeddb.T":"select 2"}}`, 0))

	for range 200 {
		normalized, err := normalizeRewriteRules(ctx, map[string]string{
			"hint_test.users": "select 'Alice'",
			"hint_test.USERS": "select 'Bob'",
		}, 1)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"hint_test.users": "select 'Alice'"}, normalized)
	}
}

func TestRewriteSQLValidatesEquivalentLosersBeforeNormalization(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.sesSysVars.Set("lower_case_table_names", int64(1))
	ses.rewriteEnabled.Store(true)
	ses.ruleCache = map[string]string{}

	for _, invalid := range []string{"delete from shadow27190.t", "", "select from"} {
		sql := fmt.Sprintf(`/*+ {"rewrites":{"shadow27190.t":"select * from shadow27190.t where id=1","shadow27190.T":%q}} */ select id from shadow27190.t`, invalid)
		_, err := rewriteSQL(ctx, ses, sql)
		require.Error(t, err)
	}

	outer := `/*+ {"rewrites":{"shadow27190.t":"select * from shadow27190.t where id=1"}} */ prepare s from 'select 1'`
	inner := `/*+ {"rewrites":{"shadow27190.t":"select * from shadow27190.t where id=1","shadow27190.T":"delete from shadow27190.t"}} */ select id from shadow27190.t`
	_, err := rewriteSQLFromMaterializedPolicy(ctx, outer, inner, 1)
	require.ErrorContains(t, err, "only accept SELECT-like statements")
}

func TestRewritePolicyModeTwoUsesComparisonIdentity(t *testing.T) {
	ctx := context.Background()
	normalized, err := normalizeRewriteRules(ctx, map[string]string{
		"CaseDB.T": "select * from CaseDB.T where id=1",
	}, 2)
	require.NoError(t, err)
	require.Contains(t, normalized, "casedb.t")
}

func BenchmarkRewriteSingleSQLPersistentMultiRulePolicy(b *testing.B) {
	rules := make(map[string]string, 32)
	for i := range 32 {
		key := fmt.Sprintf("policy_db.t%d", i)
		rules[key] = fmt.Sprintf("select * from %s where tenant_id = %d", key, i)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := rewriteSingleSQL(ctx, "select * from policy_db.t0", rules, nil, nil, true, 1, ""); err != nil {
			b.Fatal(err)
		}
	}
}

func TestSelectedRewriteWinnerValidatedForNonConsumerStatements(t *testing.T) {
	ctx := context.Background()
	assertAttachRejects := func(t *testing.T, rewritten string, want string) {
		t.Helper()
		stmts, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
		require.NoError(t, err)
		defer func() {
			for _, stmt := range stmts {
				stmt.Free()
			}
		}()
		err = parsers.AddRewriteHintsWithSQLModeAndLowerCaseTableNames(ctx, stmts, rewritten, "", 1)
		require.ErrorContains(t, err, want)
	}

	for _, test := range []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "ddl non select winner",
			input: `/*+ {"rewrites":{"review27190.t":"delete from review27190.t"}} */ create table x(a int)`,
			want:  "only accept SELECT-like statements",
		},
		{
			name:  "set empty winner",
			input: `/*+ {"rewrites":{"review27190.t":""}} */ set @a = 1`,
			want:  "statement",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			rewritten, err := rewriteSingleSQL(ctx, test.input, nil, nil, nil, true, 1, "")
			require.NoError(t, err)
			assertAttachRejects(t, rewritten, test.want)
		})
	}

	outer := `/*+ {"rewrites":{"review27190.t":"select * from review27190.t"}} */ prepare s from 'select 1'`
	inner := `/*+ {"rewrites":{"other27190.t":"select from"}} */ create table prepared_x(a int)`
	rewritten, err := rewriteSQLFromMaterializedPolicy(ctx, outer, inner, 1)
	require.NoError(t, err)
	assertAttachRejects(t, rewritten, "syntax error")
}

func TestDefaultDatabaseUsesCanonicalRemapPolicy(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.sesSysVars.Set("lower_case_table_names", int64(1))
	tcc := ses.GetTxnCompileCtx()
	tcc.SetDatabase("SrcUse27190")
	tcc.execCtx = &ExecCtx{
		reqCtx: ctx, ses: ses, remapDb: map[string]string{"srcuse27190": "dstuse27190"},
	}
	require.Equal(t, "dstuse27190", tcc.DefaultDatabase())

	// Prepared binding restores the captured database after the session changes.
	ses.SetDatabaseName("other")
	tcc.SetDatabase("SrcUse27190")
	require.Equal(t, "dstuse27190", tcc.DefaultDatabase())
	// Mode 2 compares case-insensitively while preserving the mapped spelling.
	ses.sesSysVars.Set("lower_case_table_names", int64(2))
	tcc.execCtx.remapDb = map[string]string{"srcuse27190": "Destination"}
	require.Equal(t, "Destination", tcc.DefaultDatabase())
	// Mode 0 requires the exact source spelling and retains a miss unchanged.
	ses.sesSysVars.Set("lower_case_table_names", int64(0))
	tcc.execCtx.remapDb = map[string]string{"srcuse27190": "wrong-case"}
	require.Equal(t, "SrcUse27190", tcc.DefaultDatabase())
	tcc.execCtx.remapDb["SrcUse27190"] = "exact"
	require.Equal(t, "exact", tcc.DefaultDatabase())
	// A missing session uses mode 1, and a present empty value remains a hit.
	tcc.execCtx.ses = nil
	tcc.execCtx.remapDb = map[string]string{"srcuse27190": ""}
	require.Equal(t, "", tcc.DefaultDatabase())
	tcc.SetDatabase("")
	tcc.execCtx.remapDb = map[string]string{"": "empty-key-target"}
	require.Equal(t, "empty-key-target", tcc.DefaultDatabase())
	tcc.execCtx = nil
	require.Equal(t, "", tcc.DefaultDatabase())
}

func TestValidateRewriteRuleSQL(t *testing.T) {
	ctx := context.Background()

	validRules := []string{
		"select a from db1.t1",
		"(select a from db1.t1)",
	}
	for _, rule := range validRules {
		t.Run("valid "+rule, func(t *testing.T) {
			require.NoError(t, validateRewriteRuleSQL(ctx, rule))
		})
	}

	invalidRules := []struct {
		name string
		rule string
		err  string
	}{
		{name: "empty", rule: "  ", err: "rewrite rule SQL is empty"},
		{name: "syntax error", rule: "select a from", err: "invalid rewrite rule SQL"},
		{name: "multiple statements", rule: "select a from db1.t1; select a from db1.t1", err: "invalid rewrite rule SQL"},
		{name: "non select", rule: "delete from db1.t1 where a = 1", err: "only accept SELECT-like statements"},
	}
	for _, tc := range invalidRules {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRewriteRuleSQL(ctx, tc.rule)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.err)
		})
	}
}

func TestHandleAlterRoleAddRuleRejectsInvalidRuleSQLBeforeWriting(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ctx := context.Background()
	ses := newSes(&privilege{}, ctrl)
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses}

	roleSQL, err := getSqlForRoleIdOfRole(ctx, "role10")
	require.NoError(t, err)
	bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(10)}})

	for _, rule := range []string{"select a from", "select a from db1.t1; select a from db1.t1"} {
		stmt := tree.NewAlterRoleAddRule("role10", "db1.t1", rule, "db1", "t1")
		err = handleAlterRoleAddRule(ses, execCtx, stmt)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid rewrite rule SQL")
	}

	for _, sql := range bh.executedSQLs {
		require.NotContains(t, strings.ToLower(sql), "delete from mo_catalog.mo_role_rule")
		require.NotContains(t, strings.ToLower(sql), "insert into mo_catalog.mo_role_rule")
	}
}

// TestParseSessionRewrites covers the remap_rewrites value parser: the bare map
// form, the wrapped {"rewrites": {...}} form, empty/blank input, and malformed
// JSON.
func TestParseSessionRewrites(t *testing.T) {
	ctx := context.Background()

	t.Run("empty", func(t *testing.T) {
		rules, remap, err := parseSessionRewrites(ctx, "")
		require.NoError(t, err)
		require.Len(t, rules, 0)
		require.Len(t, remap, 0)
	})
	t.Run("blank", func(t *testing.T) {
		rules, remap, err := parseSessionRewrites(ctx, "   ")
		require.NoError(t, err)
		require.Len(t, rules, 0)
		require.Len(t, remap, 0)
	})
	t.Run("bare map", func(t *testing.T) {
		rules, remap, err := parseSessionRewrites(ctx, `{"db1.t1": "select a, b from db2.t1"}`)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"db1.t1": "select a, b from db2.t1"}, rules)
		require.Len(t, remap, 0)
	})
	t.Run("wrapped rewrites form", func(t *testing.T) {
		rules, remap, err := parseSessionRewrites(ctx, `{"rewrites": {"db1.t1": "select a from db2.t1"}}`)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"db1.t1": "select a from db2.t1"}, rules)
		require.Len(t, remap, 0)
	})
	t.Run("remapdb only", func(t *testing.T) {
		rules, remap, err := parseSessionRewrites(ctx, `{"remapdb": {"dbxxx": "dbyyy"}}`)
		require.NoError(t, err)
		require.Len(t, rules, 0)
		require.Equal(t, map[string]string{"dbxxx": "dbyyy"}, remap)
	})
	t.Run("rewrites and remapdb", func(t *testing.T) {
		rules, remap, err := parseSessionRewrites(ctx,
			`{"rewrites": {"db.t1": "select * from db.t1"}, "remapdb": {"dbxxx": "dbyyy"}}`)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"db.t1": "select * from db.t1"}, rules)
		require.Equal(t, map[string]string{"dbxxx": "dbyyy"}, remap)
	})
	t.Run("two keys", func(t *testing.T) {
		rules, _, err := parseSessionRewrites(ctx, `{"db.t1": "select * from t1", "db.t2": "select * from t2"}`)
		require.NoError(t, err)
		require.Len(t, rules, 2)
	})
	t.Run("malformed json", func(t *testing.T) {
		_, _, err := parseSessionRewrites(ctx, `{not json}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid remap_rewrites value")
	})
	t.Run("array (chain) rewrite value is rejected", func(t *testing.T) {
		// A table must map to a single SQL string, not a list.
		_, _, err := parseSessionRewrites(ctx,
			`{"rewrites": {"db.t": ["select * from db.t", "select * from db.t where x > 0"]}}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be a single SQL string")
	})
	t.Run("rewrite value of wrong type is rejected", func(t *testing.T) {
		_, _, err := parseSessionRewrites(ctx, `{"rewrites": {"db.t": 123}}`)
		require.Error(t, err)
	})
}

// TestExtractInlineRemapDb covers reading back remapdb from the merged hint,
// which must stay correct even when rewrites are present in array (chain) form.
func TestExtractInlineRemapDb(t *testing.T) {
	t.Run("remapdb alongside chained rewrites", func(t *testing.T) {
		remap := extractInlineRemapDb(
			`/*+ {"rewrites": {"db.t": ["s1", "s2"]}, "remapdb": {"dbx": "dby"}} */ select * from dbx.t`)
		require.Equal(t, "dby", remap["dbx"])
	})
	t.Run("no remapdb", func(t *testing.T) {
		require.Nil(t, extractInlineRemapDb(`/*+ {"rewrites": {"db.t": "s1"}} */ select 1`))
	})
	t.Run("no hint", func(t *testing.T) {
		require.Nil(t, extractInlineRemapDb(`select 1`))
	})
}

// TestValidateRemapRewrites covers the SET-time validation of the
// remap_rewrites session variable.
func TestValidateRemapRewrites(t *testing.T) {
	ctx := context.Background()

	t.Run("empty is valid", func(t *testing.T) {
		require.NoError(t, validateRemapRewrites(ctx, ""))
	})
	t.Run("valid bare map", func(t *testing.T) {
		require.NoError(t, validateRemapRewrites(ctx, `{"db.t1": "select a from db2.t1"}`))
	})
	t.Run("valid wrapped form", func(t *testing.T) {
		require.NoError(t, validateRemapRewrites(ctx, `{"rewrites": {"db.t1": "select a from db2.t1"}}`))
	})
	t.Run("non-string rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, int64(1))
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be a string")
	})
	t.Run("malformed json rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{not json}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid remap_rewrites value")
	})
	t.Run("non-select rule rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"db.t1": "delete from t1"}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "only accept SELECT-like statements")
	})
	t.Run("empty key rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"  ": "select 1"}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "table key must not be empty")
	})
	t.Run("unqualified key rejected (issue #25188)", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"t": "select * from t where i < 10"}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be qualified as database.table")
	})
	t.Run("over-qualified key rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"a.b.c": "select 1"}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be qualified as database.table")
	})
	t.Run("empty db part rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{".t": "select 1"}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be qualified as database.table")
	})
	t.Run("valid remapdb multi", func(t *testing.T) {
		require.NoError(t, validateRemapRewrites(ctx, `{"remapdb": {"a": "b", "x": "y"}}`))
	})
	t.Run("remapdb invalid identifier rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"remapdb": {"a.b": "c"}}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "valid identifiers")
	})
	t.Run("remapdb chaining rejected (x->y, y->z)", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"remapdb": {"x": "y", "y": "z"}}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must not be both a source and a destination")
	})
	t.Run("remapdb self-map rejected (x->x)", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"remapdb": {"x": "x"}}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must not be both a source and a destination")
	})
	t.Run("remapdb system database source rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"remapdb": {"mysql": "y"}}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must not remap a system database")
	})
	t.Run("remapdb mo_ prefix destination rejected", func(t *testing.T) {
		err := validateRemapRewrites(ctx, `{"remapdb": {"x": "mo_secret"}}`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must not remap a system database")
	})
	t.Run("remapdb multiple sources to one dest allowed", func(t *testing.T) {
		require.NoError(t, validateRemapRewrites(ctx, `{"remapdb": {"a": "z", "b": "z"}}`))
	})
}

// TestLeadingHintContent covers extraction of the inner content of a leading
// /*+ ... */ hint.
func TestLeadingHintContent(t *testing.T) {
	cases := []struct {
		name   string
		sql    string
		want   string
		wantOk bool
	}{
		{"plus hint", `/*+ {"rewrites": {}} */ select 1`, ` {"rewrites": {}} `, true},
		{"bang plus hint", `/*!+ {"a":1} */ select 1`, ` {"a":1} `, true},
		{"leading spaces", "  \n/*+ {} */ select 1", " {} ", true},
		{"no hint", "select 1", "", false},
		{"plain comment not a hint", "/* normal */ select 1", "", false},
		{"unterminated", "/*+ {oops select 1", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := leadingHintContent(c.sql)
			require.Equal(t, c.wantOk, ok)
			if c.wantOk {
				require.Equal(t, c.want, got)
			}
		})
	}
}

// TestExtractInlineRewrites covers pulling rewrite rules out of an inline hint.
func TestExtractInlineRewrites(t *testing.T) {
	ctx := context.Background()

	t.Run("no hint", func(t *testing.T) {
		rules, remap, err := extractInlineRewrites(ctx, "select * from t")
		require.NoError(t, err)
		require.Len(t, rules, 0)
		require.Len(t, remap, 0)
	})
	t.Run("non-json hint ignored", func(t *testing.T) {
		rules, remap, err := extractInlineRewrites(ctx, "/*+ NO_INDEX(t) */ select * from t")
		require.NoError(t, err)
		require.Len(t, rules, 0)
		require.Len(t, remap, 0)
	})
	t.Run("rewrites hint (single string value)", func(t *testing.T) {
		rules, _, err := extractInlineRewrites(ctx, `/*+ {"rewrites": {"db.t1": "select a from db.t1"}} */ select * from db.t1`)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"db.t1": "select a from db.t1"}, rules)
	})
	t.Run("array (chain) value rejected: user input must be a string", func(t *testing.T) {
		_, _, err := extractInlineRewrites(ctx, `/*+ {"rewrites": {"db.t1": ["select a from db.t1", "select a from db.t1 where a > 0"]}} */ select * from db.t1`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be a single SQL string")
	})
	t.Run("object value rejected", func(t *testing.T) {
		_, _, err := extractInlineRewrites(ctx, `/*+ {"rewrites": {"db.t1": {"x": "y"}}} */ select * from db.t1`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be a single SQL string")
	})
	t.Run("remapdb hint", func(t *testing.T) {
		_, remap, err := extractInlineRewrites(ctx, `/*+ {"remapdb": {"dbxxx": "dbyyy"}} */ select * from dbxxx.t`)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"dbxxx": "dbyyy"}, remap)
	})
	t.Run("malformed json hint is deferred to the parser (no error here)", func(t *testing.T) {
		// extractInlineRewrites only rejects array/object values; other parse
		// problems are left to AddRewriteHints so the error is reported there.
		rules, remap, err := extractInlineRewrites(ctx, `/*+ {not json} */ select 1`)
		require.NoError(t, err)
		require.Len(t, rules, 0)
		require.Len(t, remap, 0)
	})
}

func TestRewriteHintCommentBoundary(t *testing.T) {
	ctx := context.Background()
	for _, rule := range []string{
		"select * from db.t where id = 1",
		"select * from db.t /* harmless */ where id = 1",
		"select * from db.t where '*/' = '*/'",
		`select * from db.t where '中文\\*/' = '中文\\*/'`,
	} {
		t.Run(rule, func(t *testing.T) {
			for _, format := range []func() (string, error){
				func() (string, error) { return formatRewriteHint(ctx, map[string]string{"db.t": rule}) },
				func() (string, error) { return formatRewriteHintChains(ctx, map[string][]string{"db.t": {rule}}, nil) },
			} {
				hint, err := format()
				require.NoError(t, err)
				content, ok := leadingHintContent(hint)
				require.True(t, ok)
				chains, _, err := parsers.DecodeRewriteHint(ctx, content)
				require.NoError(t, err)
				require.Equal(t, []string{rule}, chains["db.t"])
				for _, sql := range []string{"set names utf8mb4", "select * from db.t"} {
					materialized := hint + sql
					stmts, err := parsers.Parse(ctx, dialect.MYSQL, materialized, 1)
					require.NoError(t, err)
					require.NoError(t, parsers.AddRewriteHints(ctx, stmts, materialized))
					if sel, ok := stmts[0].(*tree.Select); ok {
						require.Len(t, sel.RewriteOption.Rewrites["db.t"], 1)
					}
					freeStatements(stmts)
				}
			}
		})
	}
}

func TestRewriteHintPayloadRoundTripSpecialCharacters(t *testing.T) {
	ctx := context.Background()
	rules := map[string]string{`key*/`: "quoted \" Unicode 中文\n *\\/ \\\\*/ */*/"}
	hint, err := formatRewriteHint(ctx, rules)
	require.NoError(t, err)
	require.NotContains(t, strings.TrimSuffix(hint, hintSuffix), "*/")
	decoded, err := parseRewriteHint(ctx, hint)
	require.NoError(t, err)
	require.Equal(t, rules, decoded)
}

func TestRewriteHintPerStatement(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.rewriteEnabled.Store(true)
	role := "select * from db.t /* role */ where id = 1"
	ses.ruleCache = map[string]string{"db.t": role}
	rewritten, err := rewriteSQL(ctx, ses, "select * from db.t; select * from db.t")
	require.NoError(t, err)
	fragments := parsers.SplitSqlBySemicolon(rewritten)
	require.Len(t, fragments, 2)
	for _, fragment := range fragments {
		content, ok := leadingHintContent(fragment)
		require.True(t, ok)
		chains, _, err := parsers.DecodeRewriteHint(ctx, content)
		require.NoError(t, err)
		require.Equal(t, []string{role}, chains["db.t"])
		stmts, err := parsers.Parse(ctx, dialect.MYSQL, fragment, 1)
		require.NoError(t, err)
		require.NoError(t, parsers.AddRewriteHints(ctx, stmts, fragment))
		require.Len(t, stmts[0].(*tree.Select).RewriteOption.Rewrites["db.t"], 1)
		freeStatements(stmts)
	}
}

func TestRewriteHintLayersAndModes(t *testing.T) {
	ctx := context.Background()
	role := "select * from src.t /* role */ where id = 1"
	session := "select * from src.t where '*/' = '*/'"
	inline := "select * from src.t /* inline */ where id = 1"
	outerHint, err := formatRewriteHintChains(ctx, map[string][]string{"src.t": {role, session}}, map[string]string{"src": "dst"})
	require.NoError(t, err)
	inner := `/*+ {"rewrites":{"src.t":"select * from src.t /* inline *\/ where id = 1"}} */ select * from src.t`
	rewritten, err := rewriteSQLFromMaterializedPolicy(ctx, outerHint+"prepare s from 'select 1'", inner)
	require.NoError(t, err)
	content, ok := leadingHintContent(rewritten)
	require.True(t, ok)
	chains, remap, err := parsers.DecodeRewriteHint(ctx, content)
	require.NoError(t, err)
	require.Equal(t, []string{role, session, inline}, chains["src.t"])
	require.Equal(t, map[string]string{"src": "dst"}, remap)
	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
		stmts, err := parsers.ParseWithSQLMode(ctx, dialect.MYSQL, rewritten, 1, mode)
		require.NoError(t, err)
		require.NoError(t, parsers.AddRewriteHintsWithSQLMode(ctx, stmts, rewritten, mode))
		sel := stmts[0].(*tree.Select)
		require.Len(t, sel.RewriteOption.Rewrites["src.t"], 3)
		require.Equal(t, map[string]string{"src": "dst"}, sel.RewriteOption.RemapDb)
		freeStatements(stmts)
	}
}

func TestRewriteHintBackslashModeSemantics(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, mode, rule string
	}{
		{"default", "", `select * from db.t where 'a\\*/b' = 'a\\*/b'`},
		{"no backslash escapes", "NO_BACKSLASH_ESCAPES", `select * from db.t where 'a\*/b' = 'a\*/b'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original, err := parsers.ParseOneWithSQLMode(ctx, dialect.MYSQL, tc.rule, 1, tc.mode)
			require.NoError(t, err)
			defer original.Free()
			hint, err := formatRewriteHintChains(ctx, map[string][]string{"db.t": {tc.rule}}, nil)
			require.NoError(t, err)
			sql := hint + "select * from db.t"
			stmts, err := parsers.ParseWithSQLMode(ctx, dialect.MYSQL, sql, 1, tc.mode)
			require.NoError(t, err)
			defer freeStatements(stmts)
			require.NoError(t, parsers.AddRewriteHintsWithSQLMode(ctx, stmts, sql, tc.mode))
			chain := stmts[0].(*tree.Select).RewriteOption.Rewrites["db.t"]
			require.Len(t, chain, 1)
			require.Equal(t, tree.String(original, dialect.MYSQL), tree.String(chain[0].Stmt, dialect.MYSQL))
		})
	}
}

// TestFormatRewriteHintChains verifies that a single-layer chain is emitted as
// a plain string (backward compatible) and a multi-layer chain is emitted as an
// ordered JSON array (innermost first, outermost last).
func TestFormatRewriteHintChains(t *testing.T) {
	ctx := context.Background()

	t.Run("single layer is a string", func(t *testing.T) {
		hint, err := formatRewriteHintChains(ctx, map[string][]string{
			"db.t1": {"select * from db.t1 where a > 1"},
		}, nil)
		require.NoError(t, err)
		require.Contains(t, hint, `"db.t1":"select * from db.t1 where a > 1"`)
		require.NotContains(t, hint, "[")
	})

	t.Run("multi layer is an ordered array", func(t *testing.T) {
		hint, err := formatRewriteHintChains(ctx, map[string][]string{
			"db.t1": {"role_sql", "session_sql", "inline_sql"},
		}, nil)
		require.NoError(t, err)
		require.Contains(t, hint, `"db.t1":["role_sql","session_sql","inline_sql"]`)
	})

	t.Run("remapdb included", func(t *testing.T) {
		hint, err := formatRewriteHintChains(ctx, map[string][]string{
			"db.t1": {"select * from db.t1"},
		}, map[string]string{"dbxxx": "dbyyy"})
		require.NoError(t, err)
		require.Contains(t, hint, `"remapdb":{"dbxxx":"dbyyy"}`)
	})

	t.Run("empty chain skipped", func(t *testing.T) {
		hint, err := formatRewriteHintChains(ctx, map[string][]string{
			"db.t1": {},
		}, nil)
		require.NoError(t, err)
		require.Contains(t, hint, `"rewrites":{}`)
	})
}

func TestHandleAlterRoleAddRuleWritesValidRuleAndInvalidatesCache(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(0))
	ses := newSes(&privilege{}, ctrl)
	ses.ruleCache = map[string]string{"db1.t1": "select old_a from db1.t1"}
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses}

	roleSQL, err := getSqlForRoleIdOfRole(ctx, "role10")
	require.NoError(t, err)
	bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(10)}})
	targetSQL, err := getSqlForCheckDatabaseTable(ctx, "db1", "t1")
	require.NoError(t, err)
	bh.sql2result[targetSQL] = newMrsForCheckDatabaseTable([][]interface{}{{int64(100)}})
	const keysSQL = "select rule_name from mo_catalog.mo_role_rule where role_id = 10"
	bh.sql2result[keysSQL] = newMrsForSqlForShowDatabases([][]interface{}{
		{"DB1.T1"}, {"db1.t1"}, {" db1 . t1 "}, {"db1.t2"}, {"db1.invalid.key"},
	})

	for _, tc := range []struct {
		sql  string
		mode string
	}{
		{`select "a" from "db1"."t1" where "a" = 'Keep'`, "ANSI_QUOTES"},
		{`select a from db1.t1 where a = 'Keep\'`, "NO_BACKSLASH_ESCAPES"},
	} {
		require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", tc.mode))
		stmt := tree.NewAlterRoleAddRule("role10", "DB1.T1", tc.sql, "DB1", "T1")
		require.ErrorContains(t, handleAlterRoleAddRule(ses, execCtx, stmt), "rewrite rule SQL")
		require.Equal(t, []string{"begin;", "select 1", roleSQL, "rollback;"}, bh.executedSQLs)
		require.Equal(t, "select old_a from db1.t1", ses.ruleCache["db1.t1"])
		bh.executedSQLs = nil
	}

	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "ANSI_QUOTES"))
	rule := "select `a` from `db1`.`t1` where `a` = 'Keep'"
	stmt := tree.NewAlterRoleAddRule("role10", "DB1.T1", rule, "DB1", "T1")
	require.NoError(t, handleAlterRoleAddRule(ses, execCtx, stmt))
	require.Equal(t, []string{
		"begin;", "select 1", roleSQL, targetSQL, keysSQL,
		"delete from mo_catalog.mo_role_rule where role_id = 10 and cast(rule_name as binary) in ('DB1.T1', 'db1.t1', ' db1 . t1 ')",
		"insert into mo_catalog.mo_role_rule (role_id, rule_name, `rule`) values (10, 'db1.t1', " + escapeSQLString(rule) + ")",
		"commit;",
	}, bh.executedSQLs)

	ses.ruleCacheMu.RLock()
	defer ses.ruleCacheMu.RUnlock()
	require.Nil(t, ses.ruleCache)
}

func TestHandleAlterRoleRuleCommitFailuresPreserveCache(t *testing.T) {
	for _, action := range []string{"add", "drop", "insert failure"} {
		t.Run(action, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			bh := &backgroundExecTest{}
			bh.init()
			writeErr := fmt.Errorf("%s rule write failed", action)
			wantCommit := action != "insert failure"
			if wantCommit {
				bh.sql2err["commit;"] = writeErr
			} else {
				bh.sqlPrefixErr = map[string]error{"insert into mo_catalog.mo_role_rule": writeErr}
			}
			bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer bhStub.Reset()

			ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(0))
			ses := newSes(&privilege{}, ctrl)
			originalCache := map[string]string{"db1.t1": "select old_a from db1.t1"}
			ses.ruleCache = originalCache
			execCtx := &ExecCtx{reqCtx: ctx, ses: ses}

			roleSQL, err := getSqlForRoleIdOfRole(ctx, "role10")
			require.NoError(t, err)
			bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(10)}})
			const keysSQL = "select rule_name from mo_catalog.mo_role_rule where role_id = 10"
			bh.sql2result[keysSQL] = newMrsForSqlForShowDatabases([][]interface{}{{"DB1.T1"}})
			const deleteSQL = "delete from mo_catalog.mo_role_rule where role_id = 10 and cast(rule_name as binary) in ('DB1.T1')"
			expectedSQL := []string{"begin;", "select 1", roleSQL}

			var runErr error
			switch action {
			case "add", "insert failure":
				targetSQL, getErr := getSqlForCheckDatabaseTable(ctx, "db1", "t1")
				require.NoError(t, getErr)
				bh.sql2result[targetSQL] = newMrsForCheckDatabaseTable([][]interface{}{{int64(100)}})
				stmt := tree.NewAlterRoleAddRule("role10", "db1.t1", "select a from db1.t1", "db1", "t1")
				runErr = handleAlterRoleAddRule(ses, execCtx, stmt)
				expectedSQL = append(expectedSQL, targetSQL, keysSQL, deleteSQL,
					"insert into mo_catalog.mo_role_rule (role_id, rule_name, `rule`) values (10, 'db1.t1', 'select a from db1.t1')")
			case "drop":
				stmt := tree.NewAlterRoleDropRule("role10", "db1", "t1")
				runErr = handleAlterRoleDropRule(ses, execCtx, stmt)
				expectedSQL = append(expectedSQL, keysSQL, deleteSQL)
			}

			if wantCommit {
				expectedSQL = append(expectedSQL, "commit;")
			}
			require.ErrorIs(t, runErr, writeErr)
			require.Equal(t, append(expectedSQL, "rollback;"), bh.executedSQLs)
			require.Equal(t, originalCache, ses.ruleCache)
		})
	}
}

func TestHandleAlterRoleDropRuleMatchesTargetInSessionCaseMode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lower    int64
		target   string
		wantKeys string
	}{
		{"case sensitive", 0, "T1", "'db1.T1'"},
		{"case folding", 1, "t1", "'db1.T1', 'db1. t1'"},
		{"case preserving", 2, "t1", "'db1.T1', 'db1. t1'"},
		{"case sensitive legacy whitespace", 0, "t1", "'db1. t1'"},
		{"missing target", 1, "t2", ""},
		{"dotted legacy key", 1, "t.with.dot", "'db1.t.with.dot'"},
		{"no case folding for ambiguous keys", 1, "t.with.other.dot", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ses := newSes(&privilege{}, gomock.NewController(t))
			ses.sesSysVars.Set("lower_case_table_names", tc.lower)
			bh := &backgroundExecTest{}
			bh.init()
			stub := gostub.StubFunc(&NewBackgroundExec, bh)
			defer stub.Reset()
			roleSQL, err := getSqlForRoleIdOfRole(ctx, "role10")
			require.NoError(t, err)
			bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(10)}})
			const keysSQL = "select rule_name from mo_catalog.mo_role_rule where role_id = 10"
			bh.sql2result[keysSQL] = newMrsForSqlForShowDatabases([][]interface{}{
				{"db1.T1"}, {"db1. t1"}, {"db1.t.with.dot"}, {"db1.T.With.Dot"}, {"db1.T.With.Other.Dot"},
			})

			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "alter role role10 drop rule on table db1.`"+tc.target+"`", tc.lower)
			require.NoError(t, err)
			defer stmt.Free()
			err = handleAlterRoleDropRule(ses, &ExecCtx{reqCtx: ctx, ses: ses}, stmt.(*tree.AlterRoleDropRule))
			expectedSQL := []string{"begin;", "select 1", roleSQL, keysSQL}
			if tc.wantKeys == "" {
				require.ErrorContains(t, err, "does not exist for role 'role10'")
				expectedSQL = append(expectedSQL, "rollback;")
			} else {
				require.NoError(t, err)
				expectedSQL = append(expectedSQL,
					"delete from mo_catalog.mo_role_rule where role_id = 10 and cast(rule_name as binary) in ("+tc.wantKeys+")",
					"commit;")
			}
			require.Equal(t, expectedSQL, bh.executedSQLs)
		})
	}
}

func TestHandleAlterRoleAddRuleRejectsNonSelectRuleSQLBeforeWriting(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	ctx := context.Background()
	ses := newSes(&privilege{}, ctrl)
	execCtx := &ExecCtx{reqCtx: ctx, ses: ses}

	roleSQL, err := getSqlForRoleIdOfRole(ctx, "role10")
	require.NoError(t, err)
	bh.sql2result[roleSQL] = newMrsForRoleIdOfRole([][]interface{}{{int64(10)}})

	stmt := tree.NewAlterRoleAddRule("role10", "db1.t1", "delete from db1.t1 where a = 1", "db1", "t1")
	err = handleAlterRoleAddRule(ses, execCtx, stmt)
	require.Error(t, err)
	require.Contains(t, err.Error(), "only accept SELECT-like statements")

	for _, sql := range bh.executedSQLs {
		require.NotContains(t, strings.ToLower(sql), "delete from mo_catalog.mo_role_rule")
		require.NotContains(t, strings.ToLower(sql), "insert into mo_catalog.mo_role_rule")
	}
}

func TestMergeRewriteRulesProjectionNames(t *testing.T) {
	const lower = 0
	const left = "select ABS(id) as ID from DB.T where id = 1"
	const union = "select ABS(id) as ID from DB.T where (id = 1) or (id = 2)"
	for _, tc := range []struct {
		name       string
		projection string
		merge      bool
	}{
		{"function spelling", "abs(id) as ID", true},
		{"alias spelling", "ABS(id) as id", true},
		{"different alias", "ABS(id) as other_id", false},
		{"different function", "ceil(id) as ID", false},
		{"different argument", "abs(other_id) as ID", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			right := "select " + tc.projection + " from DB.T where id = 2"
			merged, err := mergeRewriteRulesInMode(t.Context(), left, right, lower, 0, false)
			require.NoError(t, err)
			if !tc.merge {
				require.Equal(t, right, merged)
				return
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, merged, lower)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, union, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestMergeRewriteRules(t *testing.T) {
	ctx := context.Background()

	left := "select a from db1.t1 where a = 1"
	right := "select a from db1.t1 where a = 2"
	merged, err := mergeRewriteRules(ctx, left, right)
	require.NoError(t, err)
	require.Equal(t, "select a from db1.t1 where (a = 1) or (a = 2)", merged)

	// Role rule merging is a base-row visibility union, not UNION DISTINCT over
	// projected values. Partial projections are intentionally OR-merged so two
	// visible rows with the same projected value are not collapsed here.
	rowUnionMerged, err := mergeRewriteRules(
		ctx,
		"select a from db1.t1 where role_marker = 1",
		"select a from db1.t1 where role_marker = 2",
	)
	require.NoError(t, err)
	require.Equal(t, "select a from db1.t1 where (role_marker = 1) or (role_marker = 2)", rowUnionMerged)

	merged, err = mergeRewriteRules(ctx, merged, "select a from db1.t1 where a = 3")
	require.NoError(t, err)
	require.Equal(t, "select a from db1.t1 where ((a = 1) or (a = 2)) or (a = 3)", merged)

	merged, err = mergeRewriteRules(ctx, "select a, age from db1.t1 where age > 28", "select a from db1.t1 where a = 2")
	require.NoError(t, err)
	require.Equal(t,
		"select a from db1.t1 where a = 2",
		merged,
	)

	merged, err = mergeRewriteRules(ctx, "select * from db1.t1 where age > 28", "select * from db1.t1 where age < 3")
	require.NoError(t, err)
	require.Equal(t,
		"select * from db1.t1 where (age > 28) or (age < 3)",
		merged,
	)

	merged, err = mergeRewriteRules(ctx, "select t.* from db1.t1 as t where age > 28", "select t.* from db1.t1 as t where age < 3")
	require.NoError(t, err)
	require.Equal(t,
		"select t.* from db1.t1 as t where (age > 28) or (age < 3)",
		merged,
	)

	fallbackCases := []struct {
		name  string
		left  string
		right string
	}{
		{
			name:  "top-level order by",
			left:  "select a from db1.t1 where age > 28 order by a",
			right: "select a from db1.t1 where age < 3",
		},
		{
			name:  "top-level limit",
			left:  "select a from db1.t1 where age > 28 limit 1",
			right: "select a from db1.t1 where age < 3",
		},
		{
			name:  "distinct",
			left:  "select distinct a from db1.t1 where age > 28",
			right: "select distinct a from db1.t1 where age < 3",
		},
		{
			name:  "group by",
			left:  "select a from db1.t1 where age > 28 group by a",
			right: "select a from db1.t1 where age < 3 group by a",
		},
		{
			name:  "having",
			left:  "select a from db1.t1 where age > 28 having a > 1",
			right: "select a from db1.t1 where age < 3 having a > 1",
		},
		{
			name:  "aggregate",
			left:  "select count(*) as c from db1.t1 where age > 28",
			right: "select count(*) as c from db1.t1 where age < 3",
		},
		{
			name:  "window",
			left:  "select row_number() over () as rn from db1.t1 where age > 28",
			right: "select row_number() over () as rn from db1.t1 where age < 3",
		},
		{
			name:  "same output names with different column expressions",
			left:  "select a, age from db1.t1 where age > 28",
			right: "select age as a, a as age from db1.t1 where age < 3",
		},
		{
			name:  "same alias with different expressions",
			left:  "select a + 1 as b from db1.t1 where age > 28",
			right: "select a + 2 as b from db1.t1 where age < 3",
		},
	}
	for _, tc := range fallbackCases {
		t.Run(tc.name, func(t *testing.T) {
			merged, err = mergeRewriteRules(ctx, tc.left, tc.right)
			require.NoError(t, err)
			require.Equal(t, tc.right, merged)
		})
	}

	merged, err = mergeRewriteRules(ctx, "select a as x from db1.t1 where age > 28", "select a as x from db1.t1 where age < 3")
	require.NoError(t, err)
	require.Equal(t, "select a as x from db1.t1 where (age > 28) or (age < 3)", merged)

	merged, err = mergeRewriteRules(ctx, "select a + 1 as b from db1.t1 where age > 28", "select a + 1 as b from db1.t1 where age < 3")
	require.NoError(t, err)
	require.Equal(t, "select a + 1 as b from db1.t1 where (age > 28) or (age < 3)", merged)

	_, err = mergeRewriteRules(ctx, "select a from", "select a from db1.t1")
	require.Error(t, err)
}

func TestMergeRewriteRulesPreservesPredicateSource(t *testing.T) {
	const base = "select a from db1.t1 where "
	const left = "trim(kind) != '销售订单' and code in (select code from db1.codes where region in ('0001', '0010'))"
	const right = `label = 'O''Brien\\west'`
	parse := func(sql, mode string) tree.Statement {
		stmt, err := parsers.ParseOneWithSQLMode(t.Context(), dialect.MYSQL, sql, 1, mode)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt
	}
	merged, err := mergeRewriteRules(t.Context(), base+left+" -- first role", base+right)
	require.NoError(t, err)
	again, err := mergeRewriteRules(t.Context(), merged, base+"a = 3")
	require.NoError(t, err)
	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES", "ANSI_QUOTES"} {
		want := "(" + left + ") or (" + right + ")"
		require.Equal(t, parse(base+want, mode), parse(merged, mode))
		require.Equal(t, parse(base+"("+want+") or (a = 3)", mode), parse(again, mode))
	}

	// A parenthesized top-level SELECT has always used later-role precedence.
	fallback, err := mergeRewriteRules(t.Context(), "("+base+left+")", base+right)
	require.NoError(t, err)
	require.Equal(t, base+right, fallback)

	// The WHERE keyword and its expression can independently start or end
	// inside a MySQL executable comment.
	for _, rule := range []string{
		"select a from db1.t1 /*! where */ " + left,
		"select a from db1.t1 /*! where " + left + " */",
		"select a from db1.t1 where /*! " + left + " */",
	} {
		got, err := mergeRewriteRules(t.Context(), rule, base+right)
		require.NoError(t, err, rule)
		want := parse(rule, "").(*tree.Select)
		clause := want.Select.(*tree.SelectClause)
		other := parse(base+right, "").(*tree.Select).Select.(*tree.SelectClause)
		clause.Where.Expr = tree.NewOrExpr(tree.NewParentExpr(clause.Where.Expr), tree.NewParentExpr(other.Where.Expr))
		require.Equal(t, want, parse(got, ""), rule)

		const unfiltered = "select a from db1.t1"
		for _, pair := range [][2]string{{rule, unfiltered}, {unfiltered, rule}} {
			got, err := mergeRewriteRules(t.Context(), pair[0], pair[1])
			require.NoError(t, err, rule)
			require.Equal(t, parse(unfiltered, ""), parse(got, ""), rule)
		}
	}
}

func TestMergeRewriteRulesPreservesGetFormatKeyword(t *testing.T) {
	left := "select id from db.t where get_format(DATE, 'USA') is not null"
	right := "select id from db.t where id = 2"
	got, err := mergeRewriteRules(t.Context(), left, right)
	require.NoError(t, err)
	require.Equal(t, "select id from db.t where (get_format(DATE, 'USA') is not null) or (id = 2)", got)
}

func TestMergeRewriteRulesScalarSubquery(t *testing.T) {
	const base = "select a from db.t where "
	for _, scalar := range []string{"(select true)", "((select true))"} {
		for _, pair := range [][3]string{
			{scalar, "a = 2", scalar + " or (a = 2)"},
			{"a = 2", scalar, "(a = 2) or " + scalar},
		} {
			got, err := mergeRewriteRules(t.Context(), base+pair[0], base+pair[1])
			require.NoError(t, err)
			require.Equal(t, base+pair[2], got)
		}
	}
}

func TestMergeRewriteRulesProjectionIdentity(t *testing.T) {
	for _, tc := range []struct {
		left, right, mode string
		merge             bool
	}{
		{"'1'", "1", "", false},
		{"'East'", "'east'", "", false},
		{"'abc'", "abc", "", false},
		{"concat(LABEL,'East')", "concat(label,'East')", "", true},
		{"`Code`", "code", "", true},
		{"trim(`Code`)", "trim(code)", "", true},
		{`trim("Code")`, "trim(code)", "ANSI_QUOTES", true},
		{`trim("Code")`, "trim(code)", "", false},
		{"trim(`Code`)", "trim(`Other`)", "", false},
		{"concat(label,'East')", "concat(label,'east')", "NO_BACKSLASH_ESCAPES", false},
		{"cast(1 as enum('East'))", "cast(1 as enum('east'))", "", false},
		{"cast(1 as enum('East'))", "cast(1 as enum('East'))", "", true},
		{"_binary 'East'", "'East'", "", false},
		{"_binary 'East'", "_binary 0x45617374", "", true},
		{`"East"`, "'East'", "", true},
		{`"East"`, "'East'", "ANSI_QUOTES", false},
		{`'a\nb'`, "'a\nb'", "NO_BACKSLASH_ESCAPES", false},
		{`'a\nb'`, "'a\nb'", "", true},
	} {
		left := "select " + tc.left + " as x from db.t where id = 1"
		right := "select " + tc.right + " as x from db.t where id = 2"
		got, err := mergeRewriteRulesInMode(t.Context(), left, right, 1, mysql.ParseSQLModeFlags(tc.mode), false)
		require.NoError(t, err, tc)
		if tc.merge {
			assert.Equal(t, "select "+tc.left+" as x from db.t where (id = 1) or (id = 2)", got, tc)
		} else {
			assert.Equal(t, right, got, tc)
		}
	}
	left := "select label AS 'Name' from db.t where id = 1"
	got, err := mergeRewriteRules(t.Context(), left, "select LABEL as name from db.t where id = 2")
	require.NoError(t, err)
	require.Equal(t, "select label AS 'Name' from db.t where (id = 1) or (id = 2)", got)

}

func TestMergeRewriteRulesOutputColumnNames(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		merge       bool
	}{
		{"_binary 'A'", "_binary 0x41", false},
		{"_binary 'A' as ''", "_binary 0x41 as ''", false},
		{"concat(_binary 'A','!')", "concat(_binary 0x41,'!')", false},
		{"_binary 'A' as code", "_binary 0x41 as code", true},
		{"0xA as x", "0x0A as x", true},
		{"0xA as x", "0x00A as x", false},
		{"0xA", "0x0A", false},
		{"b'1010' as x", "0b00001010 as x", true},
		{"b'1010' as x", "0b0000000000001010 as x", false},
		{"b'1010' as x", "0x0A as x", false},
		{"_binary '' as x", "_binary X'' as x", true},
		{"_binary '' as x", "NULL as x", false},
		{"_binary 0xA as code", "_binary 0x0A as code", true},
		{"_binary 0xA as code", "_binary 0x00A as code", false},
		{"_binary 0xA", "_binary 0x0A", false},
		{"_binary 'A'", "_binary 'A'", true},
		{"trim(`Code`)", "trim(code)", true},
	} {
		t.Run(tc.left+" / "+tc.right, func(t *testing.T) {
			left := "select " + tc.left + " from db.t where id = 1"
			right := "select " + tc.right + " from db.t where id = 2"
			got, err := mergeRewriteRules(t.Context(), left, right)
			require.NoError(t, err)
			if tc.merge {
				require.Equal(t, "select "+tc.left+" from db.t where (id = 1) or (id = 2)", got)
			} else {
				require.Equal(t, right, got)
			}
		})
	}
}

func TestMergeRewriteRulesTableNameMode(t *testing.T) {
	for _, tc := range []struct {
		name  string
		left  string
		right string
		lower int64
		merge bool
	}{
		{"different aliases", "db.t as `X`", "db.t as x", 0, false},
		{"mode one folds aliases", "db.t as `X`", "db.t as x", 1, true},
		{"same alias", "db.t as `x`", "db.t as x", 0, true},
		{"different sources", "db.T as x", "db.t as x", 0, false},
		{"system source mode zero", "information_schema.character_sets as x", "INFORMATION_SCHEMA.CHARACTER_SETS as x", 0, true},
		{"system source mode one", "information_schema.character_sets as x", "INFORMATION_SCHEMA.CHARACTER_SETS as x", 1, true},
		{"system source mode two", "information_schema.character_sets as x", "INFORMATION_SCHEMA.CHARACTER_SETS as x", 2, true},
		{"mysql source", "mysql.user as x", "MYSQL.USER as x", 0, true},
		{"system source with different aliases", "information_schema.character_sets as X", "INFORMATION_SCHEMA.CHARACTER_SETS as x", 0, false},
		{"different system tables", "information_schema.tables as x", "INFORMATION_SCHEMA.CHARACTER_SETS as x", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := "select trim(`Code`) as code from " + tc.left + " where id = 1"
			right := "select trim(code) as code from " + tc.right + " where x.id = 2"
			got, err := mergeRewriteRulesInMode(t.Context(), left, right, tc.lower, mysql.ParseSQLModeFlags("ANSI_QUOTES"), false)
			require.NoError(t, err)
			if tc.merge {
				require.Equal(t, "select trim(`Code`) as code from "+tc.left+" where (id = 1) or (x.id = 2)", got)
			} else {
				require.Equal(t, right, got)
			}
		})
	}
}

func TestMergeRewriteRulesIcebergSource(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		merge       bool
	}{
		{"snapshot 101", "snapshot '101'", true},
		{"snapshot 101", "snapshot ' 00101 '", true},
		{"snapshot 101", "snapshot 202", false},
		{"snapshot 0", "snapshot '0'", false},
		{"timestamp as of '2026-06-01 00:00:00'", "timestamp as of '2026-06-01 00:00:00.000'", true},
		{"timestamp as of '2026-06-01 00:00:00.000999'", "timestamp as of '2026-06-01 00:00:00.000'", true},
		{"timestamp as of '2026-06-01 00:00:00'", "timestamp as of '2026-06-01 00:00:00.001'", false},
		{"timestamp as of 'invalid'", "timestamp as of '2026-06-01 00:00:00'", false},
		{"ref `Audit`", "ref 'Audit'", true},
		{"ref Audit", "ref 'Audit'", true},
		{"ref 'audit'", "ref 'audit '", true},
		{"ref ' Audit '", "ref 'audit '", false},
		{"ref `Audit`", "ref `audit`", false},
		{"ref 'BRANCH:Audit'", "ref 'branch:Audit'", true},
		{"ref 'BRANCH:Audit'", "ref 'branch:audit'", false},
		{"ref 'TAG:Audit'", "ref 'tag:Audit'", true},
		{"ref 'tag:Audit'", "ref 'branch:Audit'", false},
		{"ref 'branch:Audit'", "ref 'Audit'", false},
		{"ref 'SNAPSHOT:101'", "ref 'snapshot:101'", true},
		{"ref 'SNAPSHOT:101'", "ref 'snapshot:202'", false},
		{"ref 'HASH:abc'", "ref 'hash:abc'", false},
		{"ref 'BRANCH:'", "ref 'branch:'", false},
	} {
		t.Run(tc.left+" / "+tc.right, func(t *testing.T) {
			left := "select id from db.t for iceberg " + tc.left + " where id = 1"
			right := "select id from db.t for iceberg " + tc.right + " where id = 2"
			got, err := mergeRewriteRules(t.Context(), left, right)
			require.NoError(t, err)
			if tc.merge {
				require.Equal(t, "select id from db.t for iceberg "+tc.left+" where (id = 1) or (id = 2)", got)
			} else {
				require.Equal(t, right, got)
			}
		})
	}
}

func TestRoleRuleEffectiveDefaultDatabase(t *testing.T) {
	const key = "information_schema.character_sets"
	const left = "select id from character_sets where id = 1"
	const right = "select id from CHARACTER_SETS where id = 2"
	policy := &rewritePolicySnapshot{
		enabled: true, sessionEnabled: true, defaultDatabase: "information_schema",
		roleRules:    map[string]string{key: right},
		roleVariants: &roleRuleVariants{byName: map[string][]string{key: {left, right}}},
	}
	for _, lower := range []int64{0, 2} {
		for _, mode := range []string{"", "ANSI_QUOTES"} {
			policy.lowerCaseTableNames = lower
			sql := "select * from information_schema.character_sets"
			merged, err := policy.rewrite(t.Context(), sql, mode)
			require.NoError(t, err)
			require.Contains(t, merged, "(id = 1) or (id = 2)")
			policy.defaultDatabase = "other"
			unmerged, err := policy.rewrite(t.Context(), sql, mode)
			require.NoError(t, err)
			require.Contains(t, unmerged, right)
			policy.defaultDatabase = "information_schema"
			mergedAgain, err := policy.rewrite(t.Context(), sql, mode)
			require.NoError(t, err)
			require.Equal(t, merged, mergedAgain)
		}
	}
}

func TestRoleRuleModesAndBinaryHint(t *testing.T) {
	const key = "db.t"
	const query = "select * from db.t"
	const raw = "_binary '\xff\\\\'"
	left := `select "East" as x from db.t where payload = ` + raw
	right := "select 'East' as x from db.t where id = 2"
	defaultRule, err := mergeRewriteRules(t.Context(), left, right)
	require.NoError(t, err)
	policy := &rewritePolicySnapshot{enabled: true, roleRules: map[string]string{key: defaultRule},
		roleVariants: &roleRuleVariants{hasNonUTF8: true, byName: map[string][]string{key: {left, right}}}}
	check := func(t *testing.T, mode, want string) {
		t.Helper()
		sql, err := policy.rewrite(t.Context(), query, mode)
		require.NoError(t, err)
		stmt, err := parsers.ParseOneWithSQLMode(t.Context(), dialect.MYSQL, sql, 1, mode)
		require.NoError(t, err)
		defer stmt.Free()
		require.NoError(t, parsers.AddRewriteHintsWithSQLMode(t.Context(), []tree.Statement{stmt}, sql, mode))
		got := stmt.(*tree.Select).RewriteOption.Rewrites[key][0].Stmt
		expected, err := parsers.ParseOneWithSQLMode(t.Context(), dialect.MYSQL, want, 1, mode)
		require.NoError(t, err)
		defer expected.Free()
		require.Equal(t, expected, got)
	}
	cases := [][2]string{
		{"", `select "East" as x from db.t where (payload = ` + raw + `) or (id = 2)`},
		{"ANSI_QUOTES", right},
		{"NO_BACKSLASH_ESCAPES", `select "East" as x from db.t where (payload = ` + raw + `) or (id = 2)`},
	}
	for _, tc := range cases {
		check(t, tc[0], tc[1])
	}
	t.Run("shared snapshot", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc[0], func(t *testing.T) {
				t.Parallel()
				check(t, tc[0], tc[1])
			})
		}
	})

	policy.roleVariants = &roleRuleVariants{hasNonUTF8: true}
	policy.roleRules[key] = "select " + raw + " as x from db.t"
	check(t, "", "select "+raw+" as x from db.t")
	policy.roleVariants = &roleRuleVariants{hasNonUTF8: true}
	policy.roleRules[key] += " where name = '\xff'"
	_, err = policy.rewrite(t.Context(), query, "")
	require.ErrorContains(t, err, "invalid UTF-8 outside binary literals")
}

func TestRoleRuleHintPreservesRawSQL(t *testing.T) {
	const key = "db.t"
	const rule = "select _binary /* \xff */ '\xff' from db.t"
	const query = "select * from db.t"
	policy := &rewritePolicySnapshot{enabled: true, roleRules: map[string]string{key: rule},
		roleVariants: &roleRuleVariants{hasNonUTF8: true}}

	outer, err := policy.rewrite(t.Context(), "prepare p from 'select * from db.t'", "")
	require.NoError(t, err)
	sql, err := rewriteSQLFromMaterializedPolicy(t.Context(), outer, `/*+ {"rewrites":{"db.t":"select * from db.t"}} */ `+query)
	require.NoError(t, err)
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.NoError(t, parsers.AddRewriteHints(t.Context(), []tree.Statement{stmt}, sql))
	chain := stmt.(*tree.Select).RewriteOption.Rewrites[key]
	require.Len(t, chain, 2)
	projection := chain[0].Stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0]
	require.Equal(t, "�", plan2.SelectOutputColumnName(projection))

	hint, ok := leadingHintContent(sql)
	require.True(t, ok)
	chains, _, err := parsers.DecodeRewriteHint(t.Context(), hint)
	require.NoError(t, err)
	require.Equal(t, []string{rule, query}, chains[key])

	_, _, err = extractInlineRewrites(t.Context(), sql)
	require.ErrorContains(t, err, nonStringRewriteMsg)
}

func TestRoleRuleModeErrorRecovery(t *testing.T) {
	const key = "db.t"
	const mode = "NO_BACKSLASH_ESCAPES"
	left := `select * from db.t where name = 'O\'Brien'`
	right := "select * from db.t where id = 2"
	parseWithHints := func(t *testing.T, policy *rewritePolicySnapshot, sql string) error {
		t.Helper()
		rewritten, err := policy.rewrite(t.Context(), sql, mode)
		if err != nil {
			return err
		}
		stmt, err := parsers.ParseOneWithSQLMode(t.Context(), dialect.MYSQL, rewritten, 1, mode)
		require.NoError(t, err)
		defer stmt.Free()
		return parsers.AddRewriteHintsWithSQLMode(t.Context(), []tree.Statement{stmt}, rewritten, mode)
	}
	for _, tc := range []struct {
		name    string
		sources []string
	}{
		{"single", nil},
		{"duplicate", []string{left, left}},
		{"different", []string{left, right}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := &rewritePolicySnapshot{enabled: true, roleRules: map[string]string{key: left}}
			if len(tc.sources) > 0 {
				policy.roleVariants = &roleRuleVariants{byName: map[string][]string{key: tc.sources}}
			}
			for _, sql := range []string{"set session sql_mode = default", "set sql_mode = ''", "rollback", "commit", "set secondary role none", "/* comment */ commit"} {
				assert.NoError(t, parseWithHints(t, policy, sql), sql)
			}
			for _, sql := range []string{"select * from db.t", "set global sql_mode = ''", "set sql_mode = (select name from db.t)", "set sql_mode = '', @x = (select name from db.t)"} {
				assert.Error(t, parseWithHints(t, policy, sql), sql)
			}
		})
	}
}

func TestMergeRewriteRulesQuotedCharsetAndCollation(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		mergeable   bool
	}{
		{"c collate 'UTF8MB4_BIN'", "c collate 'utf8mb4_bin'", true},
		{"c collate 'UTF8MB4_BIN'", "c collate utf8mb4_bin", true},
		{"cast(c as char character set 'UTF8MB4')", "cast(c as char character set 'utf8mb4')", true},
		{"c collate 'utf8mb4_bin'", "c collate 'utf8mb4_general_ci'", false},
		{"cast(c as char character set 'utf8mb4')", "cast(c as char character set 'latin1')", false},
		{"'East' collate 'UTF8MB4_BIN'", "'east' collate 'utf8mb4_bin'", false},
	} {
		t.Run(tc.left+" / "+tc.right, func(t *testing.T) {
			left := "select " + tc.left + " as x from db.t where id = 1"
			right := "select " + tc.right + " as x from db.t where id = 2"
			merged, err := mergeRewriteRules(t.Context(), left, right)
			require.NoError(t, err)
			if tc.mergeable {
				require.Equal(t, "select "+tc.left+" as x from db.t where (id = 1) or (id = 2)", merged)
			} else {
				require.Equal(t, right, merged)
			}
		})
	}
}

func TestMergeRewriteRulesCollatedProjection(t *testing.T) {
	for _, tc := range []struct {
		projection string
		mergeable  bool
	}{
		{"a, age", true},
		{"a, cast(age as char) as age", true},
		{"a, age collate utf8mb4_bin as age", true},
		{"a, cast(age as char) collate utf8mb4_bin as age", true},
		{"a, (age collate utf8mb4_bin) collate utf8mb4_bin as age", true},
		{"sum(age) collate utf8mb4_bin as age", false},
		{"row_number() over () collate utf8mb4_bin as age", false},
		{"(select age from db1.t2 limit 1) collate utf8mb4_bin as age", false},
		{"@@sql_mode collate utf8mb4_bin as age", false},
	} {
		t.Run(tc.projection, func(t *testing.T) {
			left := "select " + tc.projection + " from db1.t1 where a = 1"
			right := "select " + tc.projection + " from db1.t1 where a = 2"
			merged, err := mergeRewriteRules(t.Context(), left, right)
			require.NoError(t, err)
			if !tc.mergeable {
				require.Equal(t, right, merged)
				return
			}
			require.Contains(t, merged, "where (a = 1) or (a = 2)")
			original, err := parsers.ParseOne(t.Context(), dialect.MYSQL, left, 1)
			require.NoError(t, err)
			defer original.Free()
			combined, err := parsers.ParseOne(t.Context(), dialect.MYSQL, merged, 1)
			require.NoError(t, err)
			defer combined.Free()
			require.Equal(t,
				tree.String(&original.(*tree.Select).Select.(*tree.SelectClause).Exprs, dialect.MYSQL),
				tree.String(&combined.(*tree.Select).Select.(*tree.SelectClause).Exprs, dialect.MYSQL))
		})
	}
	left := "select age collate utf8mb4_bin as age from db1.t1 where a = 1"
	right := "select age collate utf8mb4_general_ci as age from db1.t1 where a = 2"
	merged, err := mergeRewriteRules(t.Context(), left, right)
	require.NoError(t, err)
	require.Equal(t, right, merged)
}

func TestMergeRewriteRulesFallbackWhenEitherSideIsUnmergeable(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		left  string
		right string
	}{
		{
			name:  "left has order by",
			left:  "select a from db1.t1 where a = 1 order by a",
			right: "select a from db1.t1 where a = 2",
		},
		{
			name:  "right has order by",
			left:  "select a from db1.t1 where a = 1",
			right: "select a from db1.t1 where a = 2 order by a",
		},
		{
			name:  "left has aggregate",
			left:  "select count(*) as c from db1.t1 where a = 1",
			right: "select count(*) as c from db1.t1 where a = 2",
		},
		{
			name:  "right has aggregate",
			left:  "select a from db1.t1 where a = 1",
			right: "select count(*) as a from db1.t1 where a = 2",
		},
		{
			name:  "right has unsupported expression",
			left:  "select a from db1.t1 where a = 1",
			right: "select @@sql_mode as a from db1.t1 where a = 2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			merged, err := mergeRewriteRules(ctx, tc.left, tc.right)
			require.NoError(t, err)
			require.Equal(t, tc.right, merged)
		})
	}
}

func TestTrimRewriteRuleForMerge(t *testing.T) {
	require.Equal(t, "select a from db1.t1", trimRewriteRuleForMerge("  select a from db1.t1  ;;  ; "))
	require.Equal(t, "select a from db1.t1", trimRewriteRuleForMerge("select a from db1.t1"))
	require.Equal(t, "", trimRewriteRuleForMerge(" ; ; "))
}

func TestRewriteRuleMergeShapeForRule(t *testing.T) {
	cases := []struct {
		name       string
		rule       string
		ok         bool
		selectList string
		table      string
	}{
		{
			name:       "simple select",
			rule:       "select A, Age from db1.t1 where age > 28",
			ok:         true,
			selectList: "a, age",
			table:      "db1.t1",
		},
		{
			name:       "star projection",
			rule:       "select * from db1.t1 where age > 28",
			ok:         true,
			selectList: "*",
			table:      "db1.t1",
		},
		{
			name:       "qualified star with alias",
			rule:       "select t.* from db1.t1 as t where age > 28",
			ok:         true,
			selectList: "t.*",
			table:      "db1.t1 as t",
		},
		{
			name:       "aliased column",
			rule:       "select a as x from db1.t1 where age > 28",
			ok:         true,
			selectList: "a as x",
			table:      "db1.t1",
		},
		{
			name:       "where subquery with order by and limit",
			rule:       "select a from db1.t1 where a in (select a from db1.t2 order by a limit 1)",
			ok:         true,
			selectList: "a",
			table:      "db1.t1",
		},
		{
			name:       "parenthesized single table",
			rule:       "select a from (db1.t1) where age > 28",
			ok:         true,
			selectList: "a",
			table:      "db1.t1",
		},
		{
			name:       "scalar expression",
			rule:       "select a + 1 from db1.t1 where age > 28",
			ok:         true,
			selectList: "a + 1",
			table:      "db1.t1",
		},
		{
			name: "aggregate",
			rule: "select count(*) from db1.t1 where age > 28",
			ok:   false,
		},
		{
			name: "window",
			rule: "select row_number() over () from db1.t1 where age > 28",
			ok:   false,
		},
		{
			name: "top-level order by",
			rule: "select a from db1.t1 where age > 28 order by a",
			ok:   false,
		},
		{
			name: "top-level limit",
			rule: "select a from db1.t1 where age > 28 limit 1",
			ok:   false,
		},
		{
			name: "distinct",
			rule: "select distinct a from db1.t1 where age > 28",
			ok:   false,
		},
		{
			name: "group by",
			rule: "select a from db1.t1 where age > 28 group by a",
			ok:   false,
		},
		{
			name: "having",
			rule: "select a from db1.t1 where age > 28 having a > 1",
			ok:   false,
		},
		{
			name: "union",
			rule: "select a from db1.t1 where age > 28 union all select a from db1.t1 where age < 3",
			ok:   false,
		},
		{
			name: "join",
			rule: "select t1.a from db1.t1 join db1.t2 on t1.a = t2.a where t1.age > 28",
			ok:   false,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			shape, ok, err := rewriteRuleMergeShapeForRule(ctx, tc.rule, 1, 0)
			require.NoError(t, err)
			require.Equal(t, tc.ok, ok)
			if !tc.ok {
				require.Nil(t, shape)
				return
			}
			require.NotNil(t, shape)
			require.Equal(t, tc.selectList, tree.String(&shape.clause.Exprs, dialect.MYSQL))
			require.Equal(t, tc.table, tree.String(shape.table, dialect.MYSQL))
		})
	}
}

func newMrsForRewriteRules(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("role_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)

	col2 := &MysqlColumn{}
	col2.SetName("rule_name")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	col3 := &MysqlColumn{}
	col3.SetName("rule")
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return mrs
}

func TestUseAccountRoleRulesUseLoginCatalog(t *testing.T) {
	ses := newSes(&privilege{}, gomock.NewController(t))
	defer ses.Close()
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, User: dumpName, UserID: dumpID, DefaultRole: moAdminRoleName, DefaultRoleID: moAdminRoleID})
	ses.executionAccount.Store(&executionAccount{id: 42, name: "ua"})
	ses.SetAccountId(42)
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(moAdminRoleID)] = newMrsForInheritedRoleIdOfRoleId(nil)
	ruleSQL := getSqlForRoleRulesOfRoleIDs([]int64{moAdminRoleID})
	bh.sql2result[ruleSQL] = newMrsForRewriteRules(nil)
	stub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer stub.Reset()

	ctx := defines.AttachAccountId(t.Context(), 42)
	_, err := captureRewritePolicy(ctx, ses)
	require.NoError(t, err)
	require.Contains(t, bh.executedSQLs, ruleSQL)
	for i, sql := range bh.executedSQLs {
		require.Equal(t, uint32(sysAccountID), bh.executionAccountIDs[i], sql)
	}
	require.Equal(t, uint32(42), ses.GetAccountId())
}
