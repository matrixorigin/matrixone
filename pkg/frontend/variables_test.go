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
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestEventSchedulerDefaultDisabled(t *testing.T) {
	convey.Convey("event_scheduler default should be DISABLED", t, func() {
		sv, ok := gSysVarsDefs["event_scheduler"]
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(sv.Default, convey.ShouldEqual, "DISABLED")
		// DISABLED must be a valid enum value so the default is convertible.
		got, err := sv.Type.Convert(sv.Default)
		convey.So(err, convey.ShouldBeNil)
		convey.So(got, convey.ShouldEqual, "DISABLED")
	})
}

func TestLockWaitTimeoutDefaultIsBounded(t *testing.T) {
	convey.Convey("lock_wait_timeout default should fail fast", t, func() {
		sv, ok := gSysVarsDefs["lock_wait_timeout"]
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(sv.Default, convey.ShouldEqual, defaultLockWaitTimeoutSeconds)

		got, err := sv.Type.Convert(sv.Default)
		convey.So(err, convey.ShouldBeNil)
		convey.So(got, convey.ShouldEqual, defaultLockWaitTimeoutSeconds)
	})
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

func TestGroupConcatMaxLenDefault(t *testing.T) {
	convey.Convey("group_concat_max_len should use the MySQL default", t, func() {
		sv, ok := gSysVarsDefs["group_concat_max_len"]
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(sv.Default, convey.ShouldEqual, int64(1024))

		got, err := sv.Type.Convert(sv.Default)
		convey.So(err, convey.ShouldBeNil)
		convey.So(got, convey.ShouldEqual, int64(1024))
	})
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
	convey.Convey("test scope", t, func() {
		wanted := make(map[Scope]string)
		for i := ScopeGlobal; i <= ScopeBoth; i++ {
			wanted[i] = i.String()
		}

		convey.So(wanted[ScopeBoth], convey.ShouldEqual, ScopeBoth.String())
	})
}

func TestSystemVariable(t *testing.T) {
	convey.Convey("all", t, func() {
		bt := SystemVariableBoolType{}
		it := SystemVariableIntType{}
		ut := SystemVariableUintType{}
		dt := SystemVariableDoubleType{}
		et := SystemVariableEnumType{}
		sett := SystemVariableSetType{}
		st := SystemVariableStringType{}
		nt := SystemVariableNullType{}
		svs := []SystemVariableType{
			bt,
			it,
			ut,
			dt,
			et,
			sett,
			st,
			nt,
		}

		for _, sv := range svs {
			_ = fmt.Sprintln(sv.String(), sv.Type(), sv.MysqlType(), sv.Zero())
		}

		btrt, err := nt.Convert(nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(btrt, convey.ShouldBeNil)

		_, err = nt.Convert("string")
		convey.So(err, convey.ShouldNotBeNil)

		_, err = bt.Convert(0)
		convey.So(err, convey.ShouldBeNil)

		_, err = bt.Convert(1)
		convey.So(err, convey.ShouldBeNil)

	})
}

func Test_valueIsBoolTrue(t *testing.T) {
	type args struct {
		value interface{}
	}
	dumpWantErr := func(t assert.TestingT, err error, msgAndArgs ...interface{}) bool {
		return false
	}
	tests := []struct {
		name    string
		args    args
		want    bool
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "bool/true",
			args: args{
				value: true,
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "bool/false",
			args: args{
				value: false,
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "int/1",
			args: args{
				value: 1,
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "int/0",
			args: args{
				value: 0,
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "int8/1",
			args: args{
				value: int8(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "int8/0",
			args: args{
				value: int8(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "int16/1",
			args: args{
				value: int16(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "int16/0",
			args: args{
				value: int16(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "int32/1",
			args: args{
				value: int32(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "int32/0",
			args: args{
				value: int32(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "int64/1",
			args: args{
				value: int64(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "int64/0",
			args: args{
				value: int64(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "uint8/1",
			args: args{
				value: uint8(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "uint8/0",
			args: args{
				value: uint8(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "uint16/1",
			args: args{
				value: uint16(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "uint16/0",
			args: args{
				value: uint16(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "uint32/1",
			args: args{
				value: uint32(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "uint32/0",
			args: args{
				value: uint32(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "uint64/1",
			args: args{
				value: uint64(1),
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "uint64/0",
			args: args{
				value: uint64(0),
			},
			want:    false,
			wantErr: dumpWantErr,
		},
		{
			name: "string/on",
			args: args{
				value: "ON",
			},
			want:    true,
			wantErr: dumpWantErr,
		},
		{
			name: "string/off",
			args: args{
				value: "OFF",
			},
			want:    false,
			wantErr: dumpWantErr,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := valueIsBoolTrue(tt.args.value)
			if !tt.wantErr(t, err, fmt.Sprintf("valueIsBoolTrue(%v)", tt.args.value)) {
				return
			}
			assert.Equalf(t, tt.want, got, "valueIsBoolTrue(%v)", tt.args.value)
		})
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
