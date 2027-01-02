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
	"math"
	"runtime"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/smartystreets/goconvey/convey"
)

func TestVersionCompileVariables(t *testing.T) {
	for _, tc := range []struct{ goos, goarch, machine, system string }{
		{"linux", "amd64", "x86_64", "Linux"},
		{"linux", "arm64", "aarch64", "Linux"},
		{"darwin", "amd64", "x86_64", "Darwin"},
		{"darwin", "arm64", "arm64", "Darwin"},
		{"other", "otherarch", "otherarch", "other"},
	} {
		machine, system := mysqlCompileTarget(tc.goos, tc.goarch)
		require.Equal(t, tc.machine, machine)
		require.Equal(t, tc.system, system)
	}

	machine, system := mysqlCompileTarget(runtime.GOOS, runtime.GOARCH)
	for name, want := range map[string]string{
		"version_compile_machine": machine,
		"version_compile_os":      system,
	} {
		sv, ok := gSysVarsDefs[name]
		require.True(t, ok, name)
		require.Equal(t, ScopeGlobal, sv.Scope, name)
		require.False(t, sv.Dynamic, name)
		require.False(t, sv.SetVarHintApplies, name)
		require.IsType(t, SystemVariableStringType{}, sv.Type, name)
		require.NotEmpty(t, want, name)
		require.Equal(t, want, sv.Default, name)
	}
}

func TestRollupAlgorithmVariable(t *testing.T) {
	sv, ok := gSysVarsDefs["rollup_algorithm"]
	assert.True(t, ok)
	assert.Equal(t, ScopeSession, sv.Scope)
	assert.True(t, sv.Dynamic)
	assert.False(t, sv.SetVarHintApplies)
	assert.Equal(t, "COST", sv.Default)

	for _, value := range []string{"cost", "sort", "hash"} {
		converted, err := sv.Type.Convert(value)
		assert.NoError(t, err)
		assert.Equal(t, strings.ToUpper(value), converted)
	}
	_, err := sv.Type.Convert("invalid")
	assert.Error(t, err)
}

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

func TestRemovedSidecarVariable(t *testing.T) {
	ses := &Session{}
	ctx := context.Background()
	for _, name := range []string{"sidecar_url", "SIDECAR_URL"} {
		t.Run(name, func(t *testing.T) {
			assert.NotContains(t, gSysVarsDefs, name)
			_, err := ses.GetSessionSysVar(name)
			assert.ErrorContains(t, err, errorSystemVariableDoesNotExist())
			_, err = ses.GetGlobalSysVar(name)
			assert.ErrorContains(t, err, errorSystemVariableDoesNotExist())
			assert.ErrorContains(t, ses.SetSessionSysVar(ctx, name, "http://unused"), errorSystemVariableDoesNotExist())
			assert.ErrorContains(t, ses.SetGlobalSysVar(ctx, name, "http://unused"), errorSystemVariableDoesNotExist())
		})
	}
}

func TestWindowPartitionAlgorithmVariable(t *testing.T) {
	sv, ok := gSysVarsDefs["window_partition_algorithm"]
	assert.True(t, ok)
	assert.Equal(t, ScopeSession, sv.Scope)
	assert.True(t, sv.Dynamic)
	assert.False(t, sv.SetVarHintApplies)
	assert.Equal(t, "SORT", sv.Default)

	for _, value := range []string{"cost", "sort", "hash"} {
		converted, err := sv.Type.Convert(value)
		assert.NoError(t, err)
		assert.Equal(t, strings.ToUpper(value), converted)
	}
	_, err := sv.Type.Convert("invalid")
	assert.Error(t, err)
}

func TestSystemVariableSetTypeBits2String(t *testing.T) {
	svst := setValues("ANSI", "TRADITIONAL", "ONLY_FULL_GROUP_BY")

	tests := []struct {
		name string
		bits uint64
		want string
	}{
		{name: "first member", bits: 1, want: "ANSI"},
		{name: "first and second members", bits: 3, want: "ANSI,TRADITIONAL"},
		{name: "non-first member", bits: 2, want: "TRADITIONAL"},
		{name: "non-adjacent members", bits: 5, want: "ANSI,ONLY_FULL_GROUP_BY"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svst.bits2string(tt.bits)
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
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
	native, ok := gSysVarsDefs["lock_wait_timeout"]
	require.True(t, ok)
	alias, ok := gSysVarsDefs["innodb_lock_wait_timeout"]
	require.True(t, ok)
	assert.Equal(t, native, alias)
	assert.Equal(t, "lock_wait_timeout", canonicalSystemVariableName("InnoDB_LOCK_WAIT_TIMEOUT"))

	ses := &Session{}
	for _, name := range []string{"lock_wait_timeout", "INNODB_LOCK_WAIT_TIMEOUT"} {
		got, err := ses.GetSessionSysVar(name)
		assert.NoError(t, err)
		assert.Equal(t, defaultLockWaitTimeoutSeconds, got)
		got, err = ses.GetGlobalSysVar(name)
		assert.NoError(t, err)
		assert.Equal(t, defaultLockWaitTimeoutSeconds, got)
	}
	global := &SystemVariables{mp: map[string]interface{}{"lock_wait_timeout": int64(7)}}
	ses.gSysVars, ses.sesSysVars = global, global
	other := &Session{}
	other.sesSysVars = global.Clone()
	for _, value := range []int64{1, 31536000, 2} {
		assert.NoError(t, ses.SetSessionSysVar(ctx, "INNODB_LOCK_WAIT_TIMEOUT", value))
		for _, name := range []string{"lock_wait_timeout", "innodb_lock_wait_timeout"} {
			got, err := ses.GetSessionSysVar(name)
			assert.NoError(t, err)
			assert.Equal(t, value, got)
		}
	}
	for _, value := range []interface{}{int64(0), int64(31536001), "bad", nil} {
		assert.Error(t, ses.SetSessionSysVar(ctx, "innodb_lock_wait_timeout", value))
		got, err := ses.GetSessionSysVar("lock_wait_timeout")
		assert.NoError(t, err)
		assert.Equal(t, int64(2), got)
	}
	assert.NoError(t, ses.SetSessionSysVar(ctx, "lock_wait_timeout", int64(3)))
	got, err := ses.GetSessionSysVar("innodb_lock_wait_timeout")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), got)
	assert.Equal(t, int64(7), global.Get("innodb_lock_wait_timeout"))
	got, err = other.GetSessionSysVar("innodb_lock_wait_timeout")
	assert.NoError(t, err)
	assert.Equal(t, int64(7), got)
	_, err = ses.GetSessionSysVar("unknown_lock_wait_timeout")
	assert.Error(t, err)
}

func TestGroupConcatMaxLenDefault(t *testing.T) {
	convey.Convey("group_concat_max_len should use the MySQL default", t, func() {
		sv, ok := gSysVarsDefs["group_concat_max_len"]
		convey.So(ok, convey.ShouldBeTrue)
		convey.So(sv.Default, convey.ShouldEqual, uint64(1024))
		_, isUint := sv.Type.(SystemVariableUintType)
		convey.So(isUint, convey.ShouldBeTrue)

		got, err := sv.Type.Convert(sv.Default)
		convey.So(err, convey.ShouldBeNil)
		convey.So(got, convey.ShouldEqual, uint64(1024))
	})
}

func TestDiagnosticCountSystemVariables(t *testing.T) {
	for _, name := range []string{warningCountSystemVariable, errorCountSystemVariable} {
		sv, ok := gSysVarsDefs[name]
		assert.True(t, ok)
		assert.Equal(t, ScopeSession, sv.Scope)
		assert.False(t, sv.Dynamic)
		assert.False(t, sv.SetVarHintApplies)
		assert.Equal(t, uint64(0), sv.Default)
		assert.Equal(t, types.T_uint64, sv.Type.Type())
	}

	ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
	ses.appendWarningDiagnostic(1292, "warning")
	ses.appendErrorDiagnostic(1064, "error")

	warningCount, err := ses.GetSessionSysVar("WARNING_COUNT")
	assert.NoError(t, err)
	assert.Equal(t, uint64(2), warningCount)
	errorCount, err := ses.GetSessionSysVar("error_count")
	assert.NoError(t, err)
	assert.Equal(t, uint64(1), errorCount)

	_, err = ses.GetGlobalSysVar(warningCountSystemVariable)
	assert.Error(t, err)
	err = ses.SetSessionSysVar(context.Background(), warningCountSystemVariable, uint64(0))
	assert.Error(t, err)
}

func TestGroupConcatMaxLenAssignmentBounds(t *testing.T) {
	tests := []struct {
		name         string
		value        interface{}
		want         uint64
		wantWarning  bool
		warningValue string
	}{
		{name: "zero", value: int64(0), want: 4, wantWarning: true, warningValue: "0"},
		{name: "one", value: int64(1), want: 4, wantWarning: true, warningValue: "1"},
		{name: "three", value: int64(3), want: 4, wantWarning: true, warningValue: "3"},
		{name: "minimum", value: int64(4), want: 4},
		{name: "int64 maximum", value: int64(math.MaxInt64), want: uint64(math.MaxInt64)},
		{name: "above int64 maximum", value: uint64(math.MaxInt64) + 1, want: uint64(math.MaxInt64) + 1},
		{name: "uint64 maximum", value: uint64(math.MaxUint64), want: uint64(math.MaxUint64)},
		{name: "negative one", value: int64(-1), want: 4, wantWarning: true, warningValue: "-1"},
		{name: "default", value: uint64(1024), want: 1024},
		{name: "numeric string", value: "5", want: 5},
		{name: "signed numeric string at minimum", value: "+4", want: 4},
		{name: "signed numeric string at int64 maximum", value: "+9223372036854775807", want: uint64(math.MaxInt64)},
		{name: "signed numeric string at uint64 maximum", value: "+18446744073709551615", want: uint64(math.MaxUint64)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
			err := ses.SetSessionSysVar(context.Background(), groupConcatMaxLenVariable, tt.value)
			assert.NoError(t, err)

			got, err := ses.GetSessionSysVar(groupConcatMaxLenVariable)
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)

			info := ses.diagnosticsSnapshot()
			if tt.wantWarning {
				assert.Equal(t, []uint16{moerr.ER_TRUNCATED_WRONG_VALUE}, info.codes)
				assert.Equal(t,
					[]string{groupConcatMaxLenTruncationWarning(tt.warningValue)}, info.msgs)
			} else {
				assert.Empty(t, info.codes)
			}
		})
	}
}

func TestNormalizeGroupConcatMaxLenValue(t *testing.T) {
	tests := []struct {
		name         string
		value        interface{}
		want         interface{}
		wasTruncated bool
	}{
		{name: "int below minimum", value: int(3), want: uint64(4), wasTruncated: true},
		{name: "int at minimum", value: int(4), want: int(4)},
		{name: "uint below minimum", value: uint(3), want: uint64(4), wasTruncated: true},
		{name: "uint at minimum", value: uint(4), want: uint(4)},
		{name: "int8 below minimum", value: int8(3), want: uint64(4), wasTruncated: true},
		{name: "int8 at minimum", value: int8(4), want: int8(4)},
		{name: "uint8 below minimum", value: uint8(3), want: uint64(4), wasTruncated: true},
		{name: "uint8 at minimum", value: uint8(4), want: uint8(4)},
		{name: "int16 below minimum", value: int16(3), want: uint64(4), wasTruncated: true},
		{name: "int16 at minimum", value: int16(4), want: int16(4)},
		{name: "uint16 below minimum", value: uint16(3), want: uint64(4), wasTruncated: true},
		{name: "uint16 at minimum", value: uint16(4), want: uint16(4)},
		{name: "int32 below minimum", value: int32(3), want: uint64(4), wasTruncated: true},
		{name: "int32 at minimum", value: int32(4), want: int32(4)},
		{name: "uint32 below minimum", value: uint32(3), want: uint64(4), wasTruncated: true},
		{name: "uint32 at minimum", value: uint32(4), want: uint32(4)},
		{name: "int64 below minimum", value: int64(3), want: uint64(4), wasTruncated: true},
		{name: "int64 at minimum", value: int64(4), want: int64(4)},
		{name: "uint64 below minimum", value: uint64(3), want: uint64(4), wasTruncated: true},
		{name: "uint64 at minimum", value: uint64(4), want: uint64(4)},
		{name: "float32 below minimum", value: float32(3), want: uint64(4), wasTruncated: true},
		{name: "float32 at minimum", value: float32(4), want: float32(4)},
		{name: "float32 fractional", value: float32(3.5), want: float32(3.5)},
		{name: "float64 below minimum", value: float64(3), want: uint64(4), wasTruncated: true},
		{name: "float64 at minimum", value: float64(4), want: float64(4)},
		{name: "float64 fractional", value: float64(3.5), want: float64(3.5)},
		{name: "unsigned string below minimum", value: "3", want: uint64(4), wasTruncated: true},
		{name: "unsigned string", value: "5", want: uint64(5)},
		{name: "signed string at minimum", value: "+4", want: uint64(4)},
		{name: "signed string above minimum", value: "+5", want: uint64(5)},
		{name: "signed string at uint64 maximum", value: "+18446744073709551615", want: uint64(math.MaxUint64)},
		{name: "signed string below minimum", value: "-1", want: uint64(4), wasTruncated: true},
		{name: "invalid string", value: "invalid", want: "invalid"},
		{name: "overflow string", value: "18446744073709551616", want: "18446744073709551616"},
		{name: "signed overflow string", value: "+18446744073709551616", want: "+18446744073709551616"},
		{name: "unsupported type", value: true, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, wasTruncated := normalizeGroupConcatMaxLenValue(tt.value)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wasTruncated, wasTruncated)
		})
	}
}

func TestGroupConcatMaxLenFailedAssignmentKeepsPreviousValue(t *testing.T) {
	for _, value := range []string{
		"invalid",
		"18446744073709551616",
		"+18446744073709551616",
	} {
		t.Run(value, func(t *testing.T) {
			ses := &Session{errInfo: &errInfo{maxCnt: MoDefaultErrorCount}}
			assert.NoError(t, ses.SetSessionSysVar(context.Background(), groupConcatMaxLenVariable, int64(1024)))

			err := ses.SetSessionSysVar(context.Background(), groupConcatMaxLenVariable, value)
			assert.Error(t, err)
			got, getErr := ses.GetSessionSysVar(groupConcatMaxLenVariable)
			assert.NoError(t, getErr)
			assert.Equal(t, uint64(1024), got)
			assert.Empty(t, ses.diagnosticsSnapshot().codes)
		})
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

func TestExperimentalParquetLoadParallelVariables(t *testing.T) {
	gate, ok := gSysVarsDefs["experimental_parquet_load_parallel"]
	assert.True(t, ok)
	assert.Equal(t, ScopeSession, gate.Scope)
	assert.True(t, gate.Dynamic)
	assert.Equal(t, int8(0), gate.Default)

	minSize, ok := gSysVarsDefs["experimental_parquet_load_parallel_min_size"]
	assert.True(t, ok)
	assert.Equal(t, ScopeSession, minSize.Scope)
	assert.True(t, minSize.Dynamic)
	assert.Equal(t, int64(128*1024*1024), minSize.Default)

	converted, err := minSize.Type.Convert(int64(1))
	assert.NoError(t, err)
	assert.Equal(t, int64(1), converted)
	_, err = minSize.Type.Convert(int64(128*1024*1024 + 1))
	assert.Error(t, err)
}

func TestCollationServerMatchesImplicitTableDefault(t *testing.T) {
	sv, ok := gSysVarsDefs["collation_server"]
	assert.True(t, ok)
	assert.Equal(t, "utf8mb4_general_ci", sv.Default)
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

func TestSystemVariableLocaleType(t *testing.T) {
	typ := SystemVariableLocaleType{}
	assert.Equal(t, "STRING", typ.String())
	assert.Equal(t, types.T_varchar, typ.Type())
	assert.Equal(t, "en_US", typ.Zero())

	got, err := typ.Convert(nil)
	assert.NoError(t, err)
	assert.Equal(t, "en_US", got)
	got, err = typ.ConvertFromString(" fr_fr ")
	assert.NoError(t, err)
	assert.Equal(t, "fr_FR", got)
	for _, locale := range function.TemporalLocaleNames() {
		got, err = typ.ConvertFromString(locale)
		assert.NoError(t, err, locale)
		assert.Equal(t, locale, got)
	}
	_, err = typ.Convert(1)
	assert.Error(t, err)
	_, err = typ.ConvertFromString("xx_XX")
	assert.Error(t, err)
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

// The index cache governor holds ONE cap per tenant, not one per index, and that is only sound
// while the caps are global-scope. If either variable ever became session-settable, two sessions
// of the same tenant could load indexes under different caps, the tenant's budget would no longer
// be a single number over the sum of its entries, and the governor would have to capture the cap
// per load instead -- see tenantCacheLimits and acctLimits in pkg/vectorindex/cache.
//
// So this is not a restatement of the definition: it is the tripwire on the assumption a
// different package makes about it.
func TestIndexCacheSizeVariablesStayGlobalScope(t *testing.T) {
	for _, name := range []string{"max_index_cache_size", "max_gpu_index_cache_size"} {
		def, ok := gSysVarsDefs[name]
		assert.True(t, ok, "%s must exist: the governor reads it", name)
		assert.Equal(t, ScopeGlobal, def.Scope,
			"%s is global-scope by contract; making it session-settable requires the index cache "+
				"governor to capture the cap per load", name)
		assert.True(t, def.Dynamic,
			"%s must stay dynamic: a cache budget an operator can only change by restarting "+
				"every CN is not usable during the memory pressure that prompts the change", name)
	}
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

func TestLocalCSVWorkersVariable(t *testing.T) {
	sv, ok := gSysVarsDefs["local_csv_workers"]
	assert.True(t, ok)
	assert.Equal(t, ScopeSession, sv.Scope)
	assert.Equal(t, int64(0), sv.Default)
	assert.True(t, sv.Dynamic)
	assert.False(t, sv.SetVarHintApplies)
	for _, value := range []int64{0, 1, 2, 16} {
		got, err := sv.Type.Convert(value)
		assert.NoError(t, err)
		assert.Equal(t, value, got)
	}
	for _, value := range []any{int64(-1), int64(17), "invalid"} {
		_, err := sv.Type.Convert(value)
		assert.Error(t, err)
	}
}
