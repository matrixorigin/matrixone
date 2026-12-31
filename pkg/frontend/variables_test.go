// Copyright 2022 Matrix Origin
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
	"fmt"
	"testing"

	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestSystemVariableDefinitions(t *testing.T) {
	for name, def := range gSysVarsDefs {
		require.Equal(t, name, def.GetName())
		_, err := def.Type.Convert(def.Default)
		require.NoError(t, err, "default for %s", name)
	}

	for _, tc := range []struct {
		name          string
		scope         Scope
		dynamic, hint bool
		want          any
	}{
		{"port", ScopeGlobal, false, false, int64(6001)},
		{"event_scheduler", ScopeGlobal, true, false, "DISABLED"},
		{"lock_wait_timeout", ScopeBoth, true, true, defaultLockWaitTimeoutSeconds},
		{"group_concat_max_len", ScopeBoth, true, true, int64(1024)},
		{"sql_select_limit", ScopeBoth, true, false, ^uint64(0)},
		{"long_query_time", ScopeBoth, true, false, float64(10)},
		{"time_zone", ScopeBoth, true, true, "SYSTEM"},
		{"query_max_workers", ScopeSession, true, true, int64(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def, ok := gSysVarsDefs[tc.name]
			require.True(t, ok)
			require.Equal(t, tc.scope, def.Scope)
			require.Equal(t, tc.dynamic, def.Dynamic)
			require.Equal(t, tc.hint, def.SetVarHintApplies)
			require.Equal(t, tc.want, def.Default)
			got, err := def.Type.Convert(def.Default)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestSystemVariableTypeNames(t *testing.T) {
	for _, name := range []string{"keep_files_on_create", "transferred"} {
		require.Equal(t, InitSystemVariableBoolType(name), gSysVarsDefs[name].Type)
	}
	for _, name := range []string{"query_alloc_block_size", "table_open_cache"} {
		typ, ok := gSysVarsDefs[name].Type.(SystemVariableIntType)
		require.True(t, ok, name)
		require.Equal(t, name, typ.name)
	}
	const shared = "shared_memory_base_name"
	require.Equal(t, InitSystemVariableStringType(shared), gSysVarsDefs[shared].Type)
}

func TestInnoDBLockWaitTimeoutAlias(t *testing.T) {
	ctx := context.Background()
	const native = "lock_wait_timeout"
	const alias = "innodb_lock_wait_timeout"
	var ses Session
	def := gSysVarsDefs[native]
	def.Name = alias
	require.Equal(t, def, gSysVarsDefs[alias])
	value, err := ses.GetSessionSysVar(alias)
	require.NoError(t, err)
	require.Equal(t, defaultLockWaitTimeoutSeconds, value)

	ses.gSysVars = &SystemVariables{mp: map[string]interface{}{native: int64(7)}}
	ses.sesSysVars = ses.gSysVars.Clone()
	require.NoError(t, ses.SetSessionSysVar(ctx, "InnoDB_LOCK_WAIT_TIMEOUT", int64(1)))
	value, err = ses.GetSessionSysVar(native)
	require.NoError(t, err)
	require.Equal(t, int64(1), value)
	value, err = ses.GetGlobalSysVar(alias)
	require.NoError(t, err)
	require.Equal(t, int64(7), value)

	require.NoError(t, ses.SetSessionSysVar(ctx, native, int64(31536000)))
	for _, invalid := range []interface{}{int64(0), int64(31536001), "bad", nil} {
		require.Error(t, ses.SetSessionSysVar(ctx, alias, invalid))
	}
	value, err = ses.GetSessionSysVar(alias)
	require.NoError(t, err)
	require.Equal(t, int64(31536000), value)
}

func preserveRuntimeFilterLimit(t *testing.T, rt runtime.Runtime, name string) {
	t.Helper()
	old, existed := rt.GetGlobalVariables(name)
	t.Cleanup(func() {
		if existed {
			rt.SetGlobalVariables(name, old)
		} else if value, ok := rt.GetGlobalVariables(name); ok {
			rt.CompareAndDeleteGlobalVariables(name, value)
		}
	})
}

func TestMigrationPublishesRuntimeFiltersOnlyOnSuccess(t *testing.T) {
	stubSeededRoleRuleCache(t)
	dst, _ := newScalarSQLTestSession(t, 62)
	dst.SetTenantInfo(getDefaultAccount())
	dst.ruleCache = &roleRuleCache{}
	rt := runtime.ServiceRuntime(dst.GetService())
	for _, name := range []string{"runtime_filter_limit_in", "runtime_filter_limit_bloom_filter"} {
		preserveRuntimeFilterLimit(t, rt, name)
		rt.SetGlobalVariables(name, int64(9))
		check := func(want int64) {
			t.Helper()
			got, ok := rt.GetGlobalVariables(name)
			require.True(t, ok)
			require.Equal(t, want, got, name)
		}
		set := "set " + name + "=17"
		req := &query.MigrateConnToRequest{ConnID: 62, RoleState: migrationRoleState(dst),
			SetVarStmts: []string{set, "set lock_wait_timeout=default"}}
		require.ErrorIs(t, Migrate(t.Context(), dst, req), moerr.GetOkExpectedNotSafeToStartTransfer())
		check(9)
		// A later failure outside the SET journal must also discard pending changes.
		req.SetVarStmts = []string{set}
		req.PrepareStmts = []*query.PrepareStmt{{Name: "p", SQL: "select ("}}
		require.Error(t, Migrate(t.Context(), dst, req))
		check(9)
		req.PrepareStmts = nil
		req.SetVarStmts = []string{set, "set " + name + "=true"}
		require.NoError(t, Migrate(t.Context(), dst, req))
		check(1)
	}
}

func TestSetPublishesConvertedRuntimeFilterLimits(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 53)
	rt := runtime.ServiceRuntime(ses.GetService())
	for _, name := range []string{"runtime_filter_limit_in", "runtime_filter_limit_bloom_filter"} {
		preserveRuntimeFilterLimit(t, rt, name)
		scalarSQL(t, ses, wire, "set session "+name+" = TRUE")
		value, ok := rt.GetGlobalVariables(name)
		require.True(t, ok)
		require.Equal(t, int64(1), value, name)

		// Neither a rejected assignment nor a same-named user variable may
		// replace a limit read by the planner on every connection.
		_, err := scalarSQLRequest(t, ses, wire, COM_QUERY, []byte("set session "+name+" = FALSE"))
		require.Error(t, err)
		scalarSQL(t, ses, wire, "set @"+name+" = 'user'")
		value, ok = rt.GetGlobalVariables(name)
		require.True(t, ok)
		require.Equal(t, int64(1), value, name)
	}
	require.Equal(t, int32(1), plan.GetInFilterCardLimit(ses.GetService()))

	scalarSQL(t, ses, wire, "set session disable_agg_statement = '1'")
	require.True(t, ses.disableAgg)
	scalarSQL(t, ses, wire, "set @disable_agg_statement = 0")
	require.True(t, ses.disableAgg)

	// A GLOBAL assignment must publish the converted global value even
	// when this session has a different override.
	ses.SetTenantInfo(getDefaultAccount())
	stubGlobalSysVarPersistence(t, sysVarSet{"runtime_filter_limit_in", int64(17)})
	require.NoError(t, execTestSetVar(t, ses, "set global runtime_filter_limit_in = '17'"))
	require.Equal(t, int32(17), plan.GetInFilterCardLimit(ses.GetService()))
	require.Equal(t, int64(1), ses.GetSessionSysVars().Get("runtime_filter_limit_in"))
}

func TestSetNumericBooleanAndDefault(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 54)
	for _, tc := range []struct {
		name             string
		one, zero, reset any
	}{
		{"sql_safe_updates", int64(1), int64(0), int64(0)},
		{"sql_select_limit", uint64(1), uint64(0), ^uint64(0)},
		{"long_query_time", float64(1), float64(0), float64(10)},
		{"autocommit", int8(1), int8(0), int8(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, input := range []struct {
				sql  string
				want any
			}{{"TRUE", tc.one}, {"FALSE", tc.zero}, {"DEFAULT", tc.reset}} {
				scalarSQL(t, ses, wire, "set session "+tc.name+" = "+input.sql)
				got, err := ses.GetSessionSysVar(tc.name)
				require.NoError(t, err)
				require.Equal(t, input.want, got, input.sql)
			}
		})
	}
	for _, typ := range []SystemVariableType{
		InitSystemVariableIntType("i", 2, 3, false),
		InitSystemVariableUintType("u", 2, 3),
		InitSystemVariableDoubleType("d", 2, 3),
	} {
		for _, v := range []bool{true, false} {
			_, err := typ.Convert(v)
			require.Error(t, err, "%s: %t is outside [2,3]", typ, v)
		}
	}
}

func TestCTEMaxMemoryBytesDefinition(t *testing.T) {
	sv, ok := gSysVarsDefs["cte_max_memory_bytes"]
	assert.True(t, ok)
	assert.Equal(t, ScopeBoth, sv.Scope)
	assert.True(t, sv.Dynamic)
	assert.False(t, sv.SetVarHintApplies)
	assert.Equal(t, int64(1073741824), sv.Default)

	converted, err := sv.Type.Convert(int64(0))
	assert.NoError(t, err)
	assert.Equal(t, int64(0), converted)
	converted, err = sv.Type.Convert(int64(1099511627776))
	assert.NoError(t, err)
	assert.Equal(t, int64(1099511627776), converted)
	_, err = sv.Type.Convert(int64(-1))
	assert.Error(t, err)
	_, err = sv.Type.Convert(int64(1099511627777))
	assert.Error(t, err)
}

func TestScope(t *testing.T) {
	require.Equal(t, "GLOBAL", ScopeGlobal.String())
	require.Equal(t, "SESSION", ScopeSession.String())
	require.Equal(t, "GLOBAL, SESSION", ScopeBoth.String())
	require.Equal(t, "UNKNOWN_SYSTEM_SCOPE", Scope(-1).String())
}

func TestSystemVariable(t *testing.T) {
	for _, tc := range []struct {
		typ   SystemVariableType
		name  string
		oid   types.T
		mysql defines.MysqlType
		zero  any
	}{
		{SystemVariableBoolType{}, "BOOL", types.T_bool, defines.MYSQL_TYPE_BOOL, int8(0)},
		{SystemVariableIntType{}, "INT", types.T_int64, defines.MYSQL_TYPE_LONGLONG, int64(0)},
		{SystemVariableUintType{}, "UINT", types.T_uint64, defines.MYSQL_TYPE_LONGLONG, uint64(0)},
		{SystemVariableDoubleType{}, "DOUBLE", types.T_float64, defines.MYSQL_TYPE_DOUBLE, float64(0)},
		{SystemVariableEnumType{}, "ENUM", types.T_varchar, defines.MYSQL_TYPE_VARCHAR, ""},
		{InitSystemVariableSetType("modes", "A", "B"), "SET('A','B')", types.T_any, defines.MYSQL_TYPE_SET, ""},
		{SystemVariableStringType{}, "STRING", types.T_varchar, defines.MYSQL_TYPE_VARCHAR, ""},
		{SystemVariableNullType{}, "NULL", types.T_any, defines.MYSQL_TYPE_NULL, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.name, tc.typ.String())
			require.Equal(t, tc.oid, tc.typ.Type())
			require.Equal(t, tc.mysql, tc.typ.MysqlType())
			require.Equal(t, tc.zero, tc.typ.Zero())
		})
	}

	nt := SystemVariableNullType{}
	value, err := nt.Convert(nil)
	require.NoError(t, err)
	require.Nil(t, value)
	_, err = nt.Convert("string")
	require.Error(t, err)
}

func Test_valueIsBoolTrue(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value any
		want  bool
	}{
		{"bool/true", true, true},
		{"bool/false", false, false},
		{"int/1", 1, true},
		{"int/0", 0, false},
		{"int8/1", int8(1), true},
		{"int8/0", int8(0), false},
		{"int16/1", int16(1), true},
		{"int16/0", int16(0), false},
		{"int32/1", int32(1), true},
		{"int32/0", int32(0), false},
		{"int64/1", int64(1), true},
		{"int64/0", int64(0), false},
		{"uint/1", uint(1), true},
		{"uint/0", uint(0), false},
		{"uint16/1", uint16(1), true},
		{"uint16/0", uint16(0), false},
		{"uint32/1", uint32(1), true},
		{"uint32/0", uint32(0), false},
		{"uint64/1", uint64(1), true},
		{"uint64/0", uint64(0), false},
		{"string/on", "ON", true},
		{"string/off", "OFF", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := valueIsBoolTrue(tc.value)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	// IsTrue accepts uint8 directly. The conversion used by valueIsBoolTrue rejects it.
	for _, v := range []uint8{0, 1} {
		t.Run(fmt.Sprintf("uint8/%d", v), func(t *testing.T) {
			require.Equal(t, v == 1, SystemVariableBoolType{}.IsTrue(v))
			_, err := valueIsBoolTrue(v)
			require.ErrorIs(t, err, errorConvertToBoolFailed)
		})
	}
	for _, v := range []any{2, -1, 1.5, "invalid"} {
		_, err := valueIsBoolTrue(v)
		require.ErrorIs(t, err, errorConvertToBoolFailed, "input %v", v)
	}
}

// TestRollbackTxnOnErrorVarDefinition pins the definition of the switch that
// changes when a transaction survives a failed statement. Its default is the
// MySQL behaviour (statement-only rollback), and it has to be settable per
// session and globally, at runtime, for an application to opt in.
func TestRollbackTxnOnErrorVarDefinition(t *testing.T) {
	convey.Convey("mo_rollback_txn_on_error defaults to MySQL behaviour", t, func() {
		sv, ok := gSysVarsDefs["mo_rollback_txn_on_error"]
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(sv.Default, convey.ShouldEqual, int8(0))
		convey.So(sv.Scope, convey.ShouldEqual, ScopeBoth)
		convey.So(sv.Dynamic, convey.ShouldBeTrue)

		// the default must convert, or a fresh session cannot start
		got, err := sv.Type.Convert(sv.Default)
		convey.So(err, convey.ShouldBeNil)
		convey.So(got, convey.ShouldEqual, int8(0))

		// the spellings an application actually writes
		for _, on := range []any{1, int64(1), "on", "ON", "true"} {
			got, err = sv.Type.Convert(on)
			convey.So(err, convey.ShouldBeNil)
			convey.So(got, convey.ShouldEqual, int8(1))
		}
		for _, off := range []any{0, int64(0), "off", "false"} {
			got, err = sv.Type.Convert(off)
			convey.So(err, convey.ShouldBeNil)
			convey.So(got, convey.ShouldEqual, int8(0))
		}

		// and a value that is not a boolean is rejected rather than coerced
		// to "on", which would silently discard transactions
		_, err = sv.Type.Convert("sometimes")
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestTaskLeaseSnapshotSysVarIsSessionOnly(t *testing.T) {
	sv, ok := gSysVarsDefs[defines.TaskLeaseSnapshotSysVar]
	assert.True(t, ok)
	assert.Equal(t, ScopeSession, sv.Scope)
	assert.True(t, sv.Dynamic)
	assert.False(t, sv.SetVarHintApplies)
	assert.Equal(t, int8(0), sv.Default)
	value, err := sv.Type.Convert("1")
	assert.NoError(t, err)
	assert.Equal(t, int8(1), value)
}

// MySQL 8.0 declares information_schema_stats_expiry in both global and
// session scopes, and mysqldump issues
// `SET SESSION information_schema_stats_expiry=0` unconditionally against any
// server that reports 8.0.x. Declaring the variable global-only makes that
// statement fail with "the system variable is global" and aborts the dump.
// The variable is a pure compatibility stub here (nothing reads it), so the
// whole contract is: accept the session-scope assignment and remember it for
// the rest of the session, without touching the global value.
func TestInformationSchemaStatsExpirySessionScope(t *testing.T) {
	def, ok := gSysVarsDefs["information_schema_stats_expiry"]
	assert.True(t, ok)
	assert.Equal(t, ScopeBoth, def.Scope,
		"mysqldump sets information_schema_stats_expiry at session scope")
	assert.True(t, def.Dynamic)
	assert.Equal(t, int64(86400), def.Default)

	// the statement mysqldump actually sends
	ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	assert.NoError(t, ses.SetSessionSysVar(context.Background(),
		"information_schema_stats_expiry", int64(0)))
	got, err := ses.GetSessionSysVar("information_schema_stats_expiry")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), got)

	// the assignment is session-local: a fresh session still sees the default
	fresh := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	got, err = fresh.GetSessionSysVar("information_schema_stats_expiry")
	assert.NoError(t, err)
	assert.Equal(t, int64(86400), got)
}

func TestSessionMaxAllowedPacketUpdatesReader(t *testing.T) {
	ctx := context.Background()
	conn := &Conn{}
	conn.allowedPacketSize.Store(4096)
	ses := &Session{}
	protocol := &MysqlProtocolImpl{tcpConn: conn}
	ses.respr = NewMysqlResp(protocol)
	assert.NoError(t, ses.SetSessionSysVar(ctx, "max_allowed_packet", int64(8192)))
	assert.Equal(t, int64(8192), conn.allowedPacketSize.Load())
	value, err := ses.GetSessionSysVar("max_allowed_packet")
	assert.NoError(t, err)
	assert.Equal(t, int64(8192), value)

	assert.Error(t, ses.SetSessionSysVar(ctx, "max_allowed_packet", "invalid"))
	assert.Equal(t, int64(8192), conn.allowedPacketSize.Load())

	fresh := &Session{}
	protocol.Reset(fresh)
	limit, err := fresh.GetSessionSysVar("max_allowed_packet")
	assert.NoError(t, err)
	assert.Equal(t, limit, conn.allowedPacketSize.Load())
}
