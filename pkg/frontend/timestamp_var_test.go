// Copyright 2026 Matrix Origin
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
	"bytes"
	"context"
	"encoding/gob"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestTimestampSystemVariableRegistrationAndDomain(t *testing.T) {
	def, ok := gSysVarsDefs["timestamp"]
	require.True(t, ok, "timestamp system variable must be registered")
	require.Equal(t, "timestamp", def.Name)
	require.Equal(t, ScopeSession, def.Scope)
	require.True(t, def.Dynamic)
	require.False(t, def.SetVarHintApplies)
	require.Equal(t, float64(0), def.Default)

	maximum := float64(math.MaxInt64) / 1e9
	for _, valid := range []any{
		float64(0),
		math.Copysign(0, -1),
		math.SmallestNonzeroFloat64,
		int64(1700000000),
		uint64(1700000000),
		float32(1700000000),
		1700000000.123456,
		"1704067200.125000",
		maximum,
	} {
		got, err := def.Type.Convert(valid)
		require.NoErrorf(t, err, "valid value %#v should convert", valid)
		f, ok := got.(float64)
		require.True(t, ok)
		if f == 0 {
			require.False(t, math.Signbit(f), "zero must be normalized to +0.0")
		}
	}

	for _, invalid := range []any{
		float64(-1),
		-0.000001,
		int64(-1),
		math.NaN(),
		math.Inf(-1),
		math.Inf(1),
		math.Nextafter(maximum, math.Inf(1)),
		"abc",
		"",
		"NaN",
		"Inf",
		"-Inf",
		nil,
	} {
		_, err := def.Type.Convert(invalid)
		require.Errorf(t, err, "invalid value %#v must fail conversion", invalid)
	}
}

func TestTimestampSessionAndGlobalScope(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ses1, _ := newScalarSQLTestSession(t, 701)
	ses2, _ := newScalarSQLTestSession(t, 702)

	// Default value surfaces live wall-clock seconds, never 0.
	before := float64(time.Now().UnixMicro()) / 1e6
	val, err := ses1.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	after := float64(time.Now().UnixMicro()) / 1e6
	live, ok := val.(float64)
	require.True(t, ok)
	require.GreaterOrEqual(t, live, before-1)
	require.LessOrEqual(t, live, after+1)

	// GLOBAL scope must be rejected for both read and write.
	_, err = ses1.GetGlobalSysVar("timestamp")
	require.Error(t, err)
	require.Error(t, ses1.SetGlobalSysVar(ctx, "timestamp", 1700000000))

	// Session override is isolated per session.
	require.NoError(t, ses1.SetSessionSysVar(ctx, "timestamp", 1704067200.125))
	val1, err := ses1.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	require.Equal(t, 1704067200.125, val1)

	val2, err := ses2.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	live2, ok := val2.(float64)
	require.True(t, ok)
	require.GreaterOrEqual(t, live2, before-1)

	// Invalid SET preserves existing override.
	require.Error(t, ses1.SetSessionSysVar(ctx, "timestamp", -1))
	val1, err = ses1.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	require.Equal(t, 1704067200.125, val1)

	// Staged multi-assignment SET overlay: overridden value vs reset to 0.
	tcc := ses1.GetTxnCompileCtx()
	ec := &ExecCtx{
		reqCtx: ctx,
		ses:    ses1,
		proc:   ses1.GetProc(),
		setVariables: &setVariableOverlay{
			session: map[string]any{"timestamp": 1700000000.123456},
			global:  map[string]any{},
		},
	}
	tcc.SetExecCtx(ec)
	resolved, err := tcc.ResolveVariable("timestamp", true, false)
	require.NoError(t, err)
	require.Equal(t, 1700000000.123456, resolved)

	ec.setVariables.session["timestamp"] = float64(0)
	beforeReset := float64(time.Now().UnixMicro()) / 1e6
	ec.proc.Base.UnixTime = time.Now().UnixNano()
	resolved, err = tcc.ResolveVariable("timestamp", true, false)
	require.NoError(t, err)
	afterReset := float64(time.Now().UnixMicro()) / 1e6
	resolvedLive, ok := resolved.(float64)
	require.True(t, ok)
	require.GreaterOrEqual(t, resolvedLive, beforeReset-1)
	require.LessOrEqual(t, resolvedLive, afterReset+1)

	_, err = tcc.ResolveVariable("timestamp", true, true)
	require.Error(t, err)

	// Resetting to 0 immediately restores live clock even if proc held an old override.
	ses1.proc.Base.UnixTime = 1704067200125000000
	require.NoError(t, ses1.SetSessionSysVar(ctx, "timestamp", float64(0)))
	val1, err = ses1.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	restored, ok := val1.(float64)
	require.True(t, ok)
	require.GreaterOrEqual(t, restored, beforeReset-1)
	require.LessOrEqual(t, restored, float64(time.Now().UnixMicro())/1e6+1)

	// Background sessions only forward timestamp when executing a stored procedure.
	require.NoError(t, ses1.SetSessionSysVar(ctx, "timestamp", 1704067200.625))
	internalBack := &backSession{feSessionImpl: feSessionImpl{upstream: ses1}}
	gotInternal, err := internalBack.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	require.Nil(t, gotInternal)

	procBack := &backSession{
		feSessionImpl: feSessionImpl{upstream: ses1},
		procedure:     &procedureExecutionScope{},
	}
	gotProc, err := procBack.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	require.Equal(t, 1704067200.625, gotProc)

	nestedProcBack := &backSession{
		parentBackSession: internalBack,
		procedure:         &procedureExecutionScope{},
	}
	gotNested, err := nestedProcBack.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	require.Equal(t, 1704067200.625, gotNested)
}

func TestTimestampSingleStatementClockInStagedResetAndBackExec(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ses, _ := newScalarSQLTestSession(t, 706)
	ses.SetTenantInfo(getDefaultAccount())

	// (a) Staged reset to 0 must bind @@timestamp to the latched statement clock,
	// not resample wall time on each variable lookup.
	require.NoError(t, ses.SetSessionSysVar(ctx, "timestamp", 1700000000.0))
	latched := int64(1750000123456789000)
	ses.proc.Base.UnixTime = latched
	ec := &ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		proc:   ses.GetProc(),
		setVariables: &setVariableOverlay{
			session: map[string]any{"timestamp": float64(0)},
			global:  map[string]any{},
		},
	}
	tcc := ses.GetTxnCompileCtx()
	tcc.SetExecCtx(ec)

	first, err := tcc.ResolveVariable("timestamp", true, false)
	require.NoError(t, err)
	time.Sleep(10 * time.Millisecond)
	second, err := tcc.ResolveVariable("timestamp", true, false)
	require.NoError(t, err)
	wantLatched := float64(latched/int64(time.Microsecond)) / 1e6
	require.Equal(t, wantLatched, first)
	require.Equal(t, first, second)

	// Without a latched statement proc, staged reset falls back cleanly to live clock.
	ecNoProc := &ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		setVariables: &setVariableOverlay{
			session: map[string]any{"timestamp": float64(0)},
			global:  map[string]any{},
		},
	}
	tcc.SetExecCtx(ecNoProc)
	ses.proc.Base.UnixTime = 0
	beforeLive := float64(time.Now().UnixMicro()) / 1e6
	liveFallback, err := tcc.ResolveVariable("timestamp", true, false)
	require.NoError(t, err)
	require.GreaterOrEqual(t, liveFallback.(float64), beforeLive-1)

	// (b) Unoverridden procedure backSession must read its own active statement
	// proc clock rather than the earlier caller session clock.
	require.NoError(t, ses.SetSessionSysVar(ctx, "timestamp", float64(0)))
	ses.proc.Base.UnixTime = 1750000000111111000 // older caller CALL clock
	getPu(ses.GetService()).StorageEngine = ses.GetTxnHandler().GetStorage()
	be := ses.GetBackgroundExec(ctx).(*backExec)
	defer be.Close()
	be.backSes.procedure = &procedureExecutionScope{}
	bodyProc := &process.Process{Base: &process.BaseProcess{UnixTime: 1750000005987654000}} // 5s later body statement clock
	bodyExecCtx := &ExecCtx{reqCtx: ctx, ses: be.backSes, proc: bodyProc}
	be.backSes.GetTxnCompileCtx().SetExecCtx(bodyExecCtx)

	gotBody, err := be.backSes.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	require.Equal(t, float64(bodyProc.Base.UnixTime/int64(time.Microsecond))/1e6, gotBody)

	// If no body proc is attached yet, procedure getter still falls back cleanly.
	orphanProcBack := &backSession{
		feSessionImpl: feSessionImpl{upstream: ses},
		procedure:     &procedureExecutionScope{},
	}
	gotOrphan, err := orphanProcBack.GetSessionSysVar("timestamp")
	require.NoError(t, err)
	require.Equal(t, float64(ses.proc.Base.UnixTime/int64(time.Microsecond))/1e6, gotOrphan)
}

func TestTimestampShowVariablesAndDoComQueryClock(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	ses, _ := newScalarSQLTestSession(t, 703)
	ses.SetTenantInfo(getDefaultAccount())

	runQuery := func(sqlText string) error {
		ec := &ExecCtx{reqCtx: ctx, ses: ses}
		defer ec.Close()
		return doComQuery(ses, ec, &UserInput{sql: sqlText})
	}

	// Fractional overrides publish exact microsecond-aligned UnixTime on proc.
	for _, tc := range []struct {
		sql  string
		want int64
	}{
		{"set timestamp = 1700000000", 1700000000000000000},
		{"set session timestamp = 1700000000.123456", 1700000000123456000},
		{"set @@timestamp = 1704067200.125000", 1704067200125000000},
		{"set @@session.timestamp = 1704067200.999999", 1704067200999999000},
		{"set timestamp = 0.0000001", 0},
	} {
		require.NoError(t, runQuery(tc.sql), tc.sql)
		require.NoError(t, runQuery("select 1"), tc.sql)
		require.Equal(t, tc.want, ses.proc.Base.UnixTime, tc.sql)
	}

	// Rejected SET keeps prior override intact.
	require.NoError(t, runQuery("set timestamp = 1704067200.125000"))
	require.Error(t, runQuery("set timestamp = -1"))
	require.Error(t, runQuery("set global timestamp = 1704067200"))
	require.NoError(t, runQuery("select 1"))
	require.Equal(t, int64(1704067200125000000), ses.proc.Base.UnixTime)

	// SHOW SESSION VARIABLES LIKE 'timestamp' exposes the override; GLOBAL omits it.
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "show variables like 'timestamp'", 1)
	require.NoError(t, err)
	ses.SetMysqlResultSet(&MysqlResultSet{})
	ec := &ExecCtx{reqCtx: ctx, ses: ses, proc: ses.GetProc()}
	require.NoError(t, handleShowVariables(ses, ec, stmt.(*tree.ShowVariables)))
	mrs := ses.GetMysqlResultSet()
	require.Len(t, mrs.Data, 1)
	require.Equal(t, "timestamp", mrs.Data[0][0])
	require.Equal(t, 1704067200.125, mrs.Data[0][1])

	stmtGlobal, err := parsers.ParseOne(ctx, dialect.MYSQL, "show global variables like 'timestamp'", 1)
	require.NoError(t, err)
	sysVarStubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
	defer sysVarStubs.Reset()
	ses.SetMysqlResultSet(&MysqlResultSet{})
	require.NoError(t, handleShowVariables(ses, ec, stmtGlobal.(*tree.ShowVariables)))
	require.Empty(t, ses.GetMysqlResultSet().Data)

	// Resetting via 0 and DEFAULT restores live wall clock.
	for _, resetSQL := range []string{"set timestamp = 0", "set timestamp = default"} {
		require.NoError(t, runQuery("set timestamp = 1704067200.125000"))
		before := time.Now().UnixNano()
		require.NoError(t, runQuery(resetSQL), resetSQL)
		require.NoError(t, runQuery("select 1"), resetSQL)
		after := time.Now().UnixNano()
		require.GreaterOrEqual(t, ses.proc.Base.UnixTime, before, resetSQL)
		require.LessOrEqual(t, ses.proc.Base.UnixTime, after, resetSQL)
	}
}

func TestTimestampProxyMigrationPreservesEvaluatedState(t *testing.T) {
	stubSeededRoleRuleCache(t)
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)

	newMigSession := func(t *testing.T, id uint32) (*Session, *testConn) {
		t.Helper()
		ses, wire := newScalarSQLTestSession(t, id)
		ses.ruleCache = &roleRuleCache{}
		return ses, wire
	}

	exportFrom := func(t *testing.T, src *Session) *query.MigrateConnFromResponse {
		t.Helper()
		src.SetTenantInfo(getDefaultAccount())
		defer src.SetTenantInfo(nil)
		rt := &Routine{mc: newMigrateController()}
		rt.setSession(src)
		exported := &query.MigrateConnFromResponse{}
		require.NoError(t, rt.migrateConnectionFromWithContext(ctx, &query.MigrateConnFromRequest{
			UserDefinedVarsSupported: true,
		}, exported))
		return exported
	}

	migrateInto := func(t *testing.T, dst *Session, id uint32, exported *query.MigrateConnFromResponse, setStmts []string) error {
		t.Helper()
		dst.SetTenantInfo(getDefaultAccount())
		defer dst.SetTenantInfo(nil)
		req := &query.MigrateConnToRequest{
			ConnID:          id,
			RoleState:       exported.RoleState,
			UserDefinedVars: exported.UserDefinedVars,
			PrepareStmts:    exported.PrepareStmts,
			SetVarStmts:     setStmts,
		}
		data, err := req.Marshal()
		require.NoError(t, err)
		decoded := &query.MigrateConnToRequest{}
		require.NoError(t, decoded.Unmarshal(data))
		return Migrate(ctx, dst, decoded)
	}

	t.Run("literal_override_and_mixed_version_fail_closed", func(t *testing.T) {
		src, srcWire := newMigSession(t, 710)
		scalarSQL(t, src, srcWire, "set time_zone = '+00:00'")
		scalarSQL(t, src, srcWire, "set session timestamp = 1704067200.125")

		// Old proxy without snapshot support must refuse transfer while an override is active.
		_, err := exportMigrationSnapshot(src, false)
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())

		exported := exportFrom(t, src)
		// An older destination CN decoding raw gob directly must reject the prefixed override snapshot.
		var legacySnapshot migrationSnapshot
		require.Error(t, gob.NewDecoder(bytes.NewReader(exported.UserDefinedVars)).Decode(&legacySnapshot))

		dst, dstWire := newMigSession(t, 711)
		require.NoError(t, migrateInto(t, dst, 711, exported, []string{
			"set time_zone = '+00:00'",
			"set session timestamp = 1704067200.125",
		}))
		val, err := dst.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		require.Equal(t, 1704067200.125, val)
		requireScalarText(t, scalarSQL(t, dst, dstWire, "select cast(now(6) as char)"), "2024-01-01 00:00:00.125000")
	})

	t.Run("self_reference_from_unoverridden_clock_preserves_source_instant", func(t *testing.T) {
		src, srcWire := newMigSession(t, 712)
		scalarSQL(t, src, srcWire, "set timestamp = 0")
		scalarSQL(t, src, srcWire, "set timestamp = @@session.timestamp")
		frozenAny, err := src.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		frozen := frozenAny.(float64)
		require.Greater(t, frozen, float64(1700000000))

		exported := exportFrom(t, src)
		// Wait across a full wall-clock second so replaying @@session.timestamp on
		// destination would observe a different second than the frozen source clock.
		time.Sleep(1100 * time.Millisecond)

		dst, dstWire := newMigSession(t, 713)
		require.NoError(t, migrateInto(t, dst, 713, exported, []string{
			"set timestamp = 0",
			"set timestamp = @@session.timestamp",
		}))
		gotAny, err := dst.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		require.Equal(t, frozen, gotAny)
		requireScalarText(t, scalarSQL(t, dst, dstWire, "select unix_timestamp()"), strconv.FormatInt(int64(frozen), 10))

		// Without a snapshot, replaying non-deterministic @@session.timestamp must fail closed.
		dstNoSnap, _ := newMigSession(t, 714)
		dstNoSnap.SetTenantInfo(getDefaultAccount())
		defer dstNoSnap.SetTenantInfo(nil)
		err = Migrate(ctx, dstNoSnap, &query.MigrateConnToRequest{
			ConnID:      714,
			RoleState:   exported.RoleState,
			SetVarStmts: []string{"set timestamp = @@session.timestamp"},
		})
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	})

	t.Run("prepared_set_after_deallocate_and_multi_stmt_set", func(t *testing.T) {
		// Prepared SET followed by DEALLOCATE leaves proxy SetVarStmts empty.
		src, srcWire := newMigSession(t, 715)
		scalarSQL(t, src, srcWire, "set time_zone = '+00:00'")
		scalarSQL(t, src, srcWire, "prepare set_clock from 'set timestamp = 1700000000.125'")
		scalarSQL(t, src, srcWire, "execute set_clock")
		scalarSQL(t, src, srcWire, "deallocate prepare set_clock")
		exported := exportFrom(t, src)

		dst, dstWire := newMigSession(t, 716)
		require.NoError(t, migrateInto(t, dst, 716, exported, []string{"set time_zone = '+00:00'"}))
		val, err := dst.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		require.Equal(t, 1700000000.125, val)
		requireScalarText(t, scalarSQL(t, dst, dstWire, "select cast(now(6) as char)"), "2023-11-14 22:13:20.125000")

		// Multi-statement COM_QUERY with SET timestamp is also excluded from proxy journal.
		srcMulti, srcMultiWire := newMigSession(t, 717)
		srcMulti.GetResponser().SetU32(CAPABILITY, CLIENT_PROTOCOL_41|CLIENT_MULTI_STATEMENTS)
		scalarSQL(t, srcMulti, srcMultiWire, "set time_zone = '+00:00'")
		scalarSQL(t, srcMulti, srcMultiWire, "set timestamp = 1700000000.25; select 1")
		exportedMulti := exportFrom(t, srcMulti)

		dstMulti, dstMultiWire := newMigSession(t, 718)
		require.NoError(t, migrateInto(t, dstMulti, 718, exportedMulti, []string{"set time_zone = '+00:00'"}))
		requireScalarText(t, scalarSQL(t, dstMulti, dstMultiWire, "select cast(now(6) as char)"), "2023-11-14 22:13:20.250000")
	})

	t.Run("reset_zero_and_default_restore_live_clock", func(t *testing.T) {
		for idx, resetSQL := range []string{"set timestamp = 0", "set timestamp = default"} {
			src, srcWire := newMigSession(t, 720+uint32(idx*2))
			scalarSQL(t, src, srcWire, "set timestamp = 1700000000.5")
			scalarSQL(t, src, srcWire, resetSQL)

			// Unoverridden snapshot stays plain gob compatible with older destinations.
			payload, err := exportMigrationSnapshot(src, true)
			require.NoError(t, err)
			var plain migrationSnapshot
			require.NoError(t, gob.NewDecoder(bytes.NewReader(payload)).Decode(&plain))

			exported := exportFrom(t, src)
			dst, dstWire := newMigSession(t, 721+uint32(idx*2))
			// Even if destination previously held an override, snapshot resets it to live clock.
			require.NoError(t, dst.SetSessionSysVar(ctx, "timestamp", 1700000000.5))
			require.NoError(t, migrateInto(t, dst, 721+uint32(idx*2), exported, []string{
				"set timestamp = 1700000000.5",
				resetSQL,
			}))
			before := time.Now().Unix()
			packets := scalarSQL(t, dst, dstWire, "select unix_timestamp()")
			require.Len(t, packets, 5)
			gotUnix, parseErr := strconv.ParseInt(string(packets[3][1:]), 10, 64)
			require.NoError(t, parseErr)
			require.GreaterOrEqual(t, gotUnix, before, resetSQL)
		}

		// Without a snapshot, SET timestamp = DEFAULT must still fail closed.
		srcDef, _ := newMigSession(t, 726)
		srcDef.SetTenantInfo(getDefaultAccount())
		role := migrationRoleState(srcDef)
		srcDef.SetTenantInfo(nil)
		dstDef, _ := newMigSession(t, 727)
		dstDef.SetTenantInfo(getDefaultAccount())
		defer dstDef.SetTenantInfo(nil)
		err := Migrate(ctx, dstDef, &query.MigrateConnToRequest{
			ConnID:      727,
			RoleState:   role,
			SetVarStmts: []string{"set timestamp = default"},
		})
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	})

	t.Run("mixed_assignments_and_repeated_computed_set", func(t *testing.T) {
		src, srcWire := newMigSession(t, 730)
		scalarSQL(t, src, srcWire, "set time_zone = '+00:00', timestamp = @@session.timestamp")
		time.Sleep(1100 * time.Millisecond)
		// Second identical computed SET (deduplicated by proxy to one entry).
		scalarSQL(t, src, srcWire, "set timestamp = 0")
		scalarSQL(t, src, srcWire, "set time_zone = '+00:00', timestamp = @@session.timestamp")
		secondFrozenAny, err := src.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		secondFrozen := secondFrozenAny.(float64)

		exported := exportFrom(t, src)
		time.Sleep(1100 * time.Millisecond)

		dst, _ := newMigSession(t, 731)
		require.NoError(t, migrateInto(t, dst, 731, exported, []string{
			"set time_zone = '+00:00', timestamp = @@session.timestamp",
		}))
		tz, err := dst.GetSessionSysVar("time_zone")
		require.NoError(t, err)
		require.Equal(t, "+00:00", tz)
		gotTS, err := dst.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		require.Equal(t, secondFrozen, gotTS)

		// Another sysvar whose RHS reads @@session.timestamp must fail closed.
		dstBad, _ := newMigSession(t, 732)
		err = migrateInto(t, dstBad, 732, exported, []string{
			"set timestamp = 1700000000, optimizer_hints = concat('t=', @@session.timestamp)",
		})
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
	})

	t.Run("coexists_with_session_and_implicit_transaction_isolation", func(t *testing.T) {
		// Explicit session isolation + read-only access mode + active timestamp override.
		srcExplicit, srcExplicitWire := newMigSession(t, 740)
		scalarSQL(t, srcExplicit, srcExplicitWire, "set time_zone = '+00:00'")
		scalarSQL(t, srcExplicit, srcExplicitWire, "set session transaction isolation level read committed")
		scalarSQL(t, srcExplicit, srcExplicitWire, "set session transaction read only")
		scalarSQL(t, srcExplicit, srcExplicitWire, "set session timestamp = 1704067200.25")

		// Pending one-shot isolation blocks snapshot export even when timestamp is also active.
		scalarSQL(t, srcExplicit, srcExplicitWire, "set transaction isolation level repeatable read")
		_, err := exportMigrationSnapshot(srcExplicit, true)
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
		// Clearing pending one-shot via session-level assignment re-enables snapshot export.
		scalarSQL(t, srcExplicit, srcExplicitWire, "set session transaction isolation level read committed")

		exportedExplicit := exportFrom(t, srcExplicit)
		var legacySnapshot migrationSnapshot
		require.Error(t, gob.NewDecoder(bytes.NewReader(exportedExplicit.UserDefinedVars)).Decode(&legacySnapshot))

		dstExplicit, dstExplicitWire := newMigSession(t, 741)
		require.NoError(t, dstExplicit.SetSessionSysVar(ctx, "transaction_isolation", "REPEATABLE-READ"))
		dstExplicit.isolationExplicit.Store(false)
		require.NoError(t, migrateInto(t, dstExplicit, 741, exportedExplicit, []string{
			"set time_zone = '+00:00'",
			"set session timestamp = 1704067200.25",
		}))
		iso, err := dstExplicit.GetSessionSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, "READ-COMMITTED", iso)
		require.True(t, dstExplicit.isolationExplicit.Load())
		ro, err := dstExplicit.GetSessionSysVar("transaction_read_only")
		require.NoError(t, err)
		require.Equal(t, int64(1), ro)
		tsVal, err := dstExplicit.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		require.Equal(t, 1704067200.25, tsVal)
		requireScalarText(t, scalarSQL(t, dstExplicit, dstExplicitWire, "select cast(now(6) as char)"), "2024-01-01 00:00:00.250000")

		// Implicit session isolation + active timestamp override preserves implicit flag and timestamp.
		srcImplicit, srcImplicitWire := newMigSession(t, 742)
		require.NoError(t, srcImplicit.SetSessionSysVar(ctx, "transaction_isolation", "REPEATABLE-READ"))
		srcImplicit.isolationExplicit.Store(false)
		scalarSQL(t, srcImplicit, srcImplicitWire, "set session timestamp = 1704067200.5")
		exportedImplicit := exportFrom(t, srcImplicit)

		dstImplicit, _ := newMigSession(t, 743)
		require.NoError(t, dstImplicit.SetSessionSysVar(ctx, "transaction_isolation", "READ-COMMITTED"))
		dstImplicit.isolationExplicit.Store(false)
		require.NoError(t, migrateInto(t, dstImplicit, 743, exportedImplicit, []string{
			"set session timestamp = 1704067200.5",
		}))
		iso, err = dstImplicit.GetSessionSysVar("transaction_isolation")
		require.NoError(t, err)
		require.Equal(t, "REPEATABLE-READ", iso)
		require.False(t, dstImplicit.isolationExplicit.Load())
		tsVal, err = dstImplicit.GetSessionSysVar("timestamp")
		require.NoError(t, err)
		require.Equal(t, 1704067200.5, tsVal)

		// Explicit session isolation + reset timestamp stays plain gob and restores live clock.
		srcReset, srcResetWire := newMigSession(t, 744)
		scalarSQL(t, srcReset, srcResetWire, "set session transaction isolation level read committed")
		scalarSQL(t, srcReset, srcResetWire, "set session timestamp = 1704067200.5")
		scalarSQL(t, srcReset, srcResetWire, "set session timestamp = 0")
		plainPayload, err := exportMigrationSnapshot(srcReset, true)
		require.NoError(t, err)
		var decodedPlain migrationSnapshot
		require.NoError(t, gob.NewDecoder(bytes.NewReader(plainPayload)).Decode(&decodedPlain))
		require.Equal(t, "READ-COMMITTED", decodedPlain.SessionIsolation)
		require.Zero(t, decodedPlain.TimestampOverride)
	})
}

func TestTimestampMultiExpressionStatementSingleClock(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)

	t.Run("client_non_reset_multi_rhs_set_direct_and_prepared", func(t *testing.T) {
		const multiSetSQL = "set @before_clock = unix_timestamp(), @before_micros = unix_timestamp(now(6)), @delay_clock = sleep(2), @after_clock = floor(@@timestamp), @after_micros = cast(@@timestamp as decimal(20,6)), @sys_after = unix_timestamp(sysdate())"
		for _, protocol := range []string{"text", "sql_prepare", "binary_prepare"} {
			t.Run(protocol, func(t *testing.T) {
				ses, wire := newScalarSQLTestSession(t, 734)
				scalarSQL(t, ses, wire, "set timestamp = 0")
				require.NoError(t, runStagedSet(t, ses, wire, protocol, multiSetSQL))
				requireScalarText(t, scalarSQL(t, ses, wire, "select (@before_clock = @after_clock) and (@before_micros = @after_micros) and (cast(@sys_after as double) > @before_clock) and (unix_timestamp() > @before_clock)"), "1")

				// Error mid-SET discards overlay and next statement observes a refreshed live clock.
				scalarSQL(t, ses, wire, "set @err_prev = unix_timestamp()")
				require.Error(t, runStagedSet(t, ses, wire, protocol, "set @err_prev = 1, @err_delay = sleep(2), @err_bad = cast('invalid_json' as json)"))
				requireScalarText(t, scalarSQL(t, ses, wire, "select (@err_prev > 1700000000) and (unix_timestamp() > @err_prev)"), "1")
			})
		}
	})

	t.Run("client_multi_expression_do_single_clock", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 735)
		scalarSQL(t, ses, wire, "set timestamp = 0")
		scalarSQL(t, ses, wire, "do @do_before := unix_timestamp(), @do_micros := unix_timestamp(now(6)), sleep(2), @do_after := floor(@@timestamp), @do_after_micros := cast(@@timestamp as decimal(20,6)), @do_sys := unix_timestamp(sysdate())")
		requireScalarText(t, scalarSQL(t, ses, wire, "select (@do_before = @do_after) and (@do_micros = @do_after_micros) and (cast(@do_sys as double) > @do_before) and (unix_timestamp() > @do_before)"), "1")
	})

	t.Run("procedure_multi_rhs_set_and_do_single_clock", func(t *testing.T) {
		ses, wire := newScalarSQLTestSession(t, 736)
		scalarSQL(t, ses, wire, "set timestamp = 0")
		ses.SetTenantInfo(getDefaultAccount())
		defer ses.SetTenantInfo(nil)

		getPu(ses.GetService()).StorageEngine = ses.GetTxnHandler().GetStorage()
		be := ses.GetBackgroundExec(ctx).(*backExec)
		defer be.Close()
		be.backSes.procedure = &procedureExecutionScope{diagnostics: ses}

		callerStale := int64(1750000000111000000)
		ses.proc.Base.UnixTime = callerStale
		ses.GetTxnCompileCtx().SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses, proc: ses.proc})

		scopes := []map[string]interface{}{{"loc_before": int64(0), "loc_after": int64(0)}}
		typeScopes := []map[string]plan.Type{{
			"loc_before": {Id: int32(types.T_int64)},
			"loc_after":  {Id: int32(types.T_int64)},
		}}
		interp := &Interpreter{
			ctx:          ctx,
			ses:          ses,
			bh:           be,
			varScope:     &scopes,
			varTypeScope: &typeScopes,
			procedure:    be.backSes.procedure,
			fmtctx:       tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true)),
		}

		// Multi-RHS procedure SET with both local and user targets shares one body-statement clock.
		setStmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
			"set loc_before = unix_timestamp(), @sp_before = unix_timestamp(), @sp_before_micros = unix_timestamp(now(6)), @sp_delay = sleep(2), loc_after = floor(@@timestamp), @sp_after = floor(@@timestamp), @sp_after_micros = cast(@@timestamp as decimal(20,6)), @sp_sys = unix_timestamp(sysdate())", 1)
		require.NoError(t, err)
		defer setStmt.Free()
		status, err := interp.interpret(setStmt)
		require.NoError(t, err)
		require.Equal(t, SpOk, status)
		require.Equal(t, callerStale, ses.proc.Base.UnixTime, "caller CALL clock must be restored after procedure SET")
		require.Equal(t, scopes[0]["loc_before"], scopes[0]["loc_after"])
		require.Greater(t, scopes[0]["loc_before"].(int64), int64(1750000000))

		// Multi-expression procedure DO shares one refreshed body-statement clock and restores caller clock.
		doStmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
			"do @sp_do_before := unix_timestamp(), @sp_do_micros := unix_timestamp(now(6)), sleep(2), @sp_do_after := floor(@@timestamp), @sp_do_after_micros := cast(@@timestamp as decimal(20,6)), @sp_do_sys := unix_timestamp(sysdate())", 1)
		require.NoError(t, err)
		defer doStmt.Free()
		status, err = interp.interpret(doStmt)
		require.NoError(t, err)
		require.Equal(t, SpOk, status)
		require.Equal(t, callerStale, ses.proc.Base.UnixTime, "caller CALL clock must be restored after procedure DO")

		// Failed multi-RHS procedure SET still restores caller clock and does not leak partial user vars.
		failStmt, err := parsers.ParseOne(ctx, dialect.MYSQL,
			"set @sp_fail = unix_timestamp(), @sp_bad = cast('invalid_json' as json)", 1)
		require.NoError(t, err)
		defer failStmt.Free()
		status, err = interp.interpret(failStmt)
		require.Error(t, err)
		require.Equal(t, SpNotOk, status)
		require.Equal(t, callerStale, ses.proc.Base.UnixTime, "caller CALL clock must be restored on procedure SET error")
		_, err = ses.GetUserDefinedVar("sp_fail")
		require.Error(t, err)

		ses.SetTenantInfo(nil)
		requireScalarText(t, scalarSQL(t, ses, wire,
			"select (@sp_before = @sp_after) and (@sp_before_micros = @sp_after_micros) and (cast(@sp_sys as double) > @sp_before) and (@sp_do_before = @sp_do_after) and (@sp_do_micros = @sp_do_after_micros) and (@sp_do_before > @sp_before) and (cast(@sp_do_sys as double) > @sp_do_before) and (@sp_fail is null) and (unix_timestamp() > @sp_do_before)"), "1")
	})
}
