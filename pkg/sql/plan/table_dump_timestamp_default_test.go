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

package plan

import (
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestTableDumpTimestampDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		legacy    bool
		changeTZ  bool
		createTZ  int
		capture   bool
	}{
		{name: "implicit_precision_6", sql: "create table t(a timestamp(6))", legacy: true},
		{name: "implicit_precision_0", sql: "create table t(a timestamp)", legacy: true},
		{name: "explicit_current", sql: "create table t(a timestamp(6) default current_timestamp(6))"},
		{name: "literal_same_zone", sql: "create table t(a timestamp default '2024-01-01 00:00:00')", capture: true},
		{name: "literal_changed_zone", sql: "create table t(a timestamp default '2024-01-01 00:00:00')", changeTZ: true, capture: true},
		{name: "fractional_quarter_hour", sql: "create table t(a timestamp(6) default '2024-01-01 00:00:00.123456')", createTZ: 5*3600 + 45*60, capture: true},
		{name: "positive_limit", sql: "create table t(a timestamp default '2024-01-01 00:00:00')", createTZ: 14 * 3600, capture: true},
		{name: "negative_limit", sql: "create table t(a timestamp default '2024-01-01 00:00:00')", createTZ: -(13*3600 + 59*60), capture: true},
		{name: "epoch_boundary", sql: "create table t(a timestamp default '1970-01-01 00:00:01')", changeTZ: true, capture: true},
		{name: "utc_probe_below_epoch", sql: "create table t(a timestamp default '1969-12-31 23:00:01')", createTZ: -3600, capture: true},
		{name: "null", sql: "create table t(a timestamp default null)", changeTZ: true},
		{name: "zero", sql: "create table t(a timestamp default '0000-00-00 00:00:00')", changeTZ: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			proc := testutil.NewPlanProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			if tc.createTZ != 0 {
				proc.GetSessionInfo().TimeZone = time.FixedZone("creation", tc.createTZ)
			}
			compiler := NewMockCompilerContext(false, proc)
			compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				switch name {
				case "explicit_defaults_for_timestamp":
					return !tc.legacy, nil
				case "div_precision_increment":
					return int64(4), nil
				default:
					return "", nil
				}
			}
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().TableDef
			before := proto.Clone(def)
			if tc.changeTZ || tc.createTZ != 0 {
				proc.GetSessionInfo().TimeZone = time.FixedZone("backup", 8*3600)
			}
			backupTZ := proc.GetSessionInfo().TimeZone
			warnings := &process.WarningProbe{}
			proc.WarningSink = warnings
			// The reading session's explicit-default policy must not prevent
			// reproduction of catalog expressions authored under legacy policy.
			compiler.ResolveVariableFunc = nil
			sensitive, err := AnalyzeTableDumpBindings(compiler, def, def)
			require.NoError(t, err, fmt.Sprintf("definition: %s", def.Cols[0]))
			if tc.capture {
				require.True(t, sensitive, "same-zone DUMP must retain a witness for cross-zone LOAD")
			}
			require.True(t, proto.Equal(before, def), "verification must not rewrite catalog trees")
			require.Same(t, backupTZ, proc.GetSessionInfo().TimeZone, "verification must not change the session time zone")
			require.Same(t, proc, compiler.GetProcess())
			require.Same(t, warnings, proc.WarningSink)
			require.False(t, warnings.Warned())
			require.NotNil(t, def.Cols[0].Default.Expr)
			if tc.legacy {
				require.NotNil(t, def.Cols[0].OnUpdate.Expr)
				for _, kind := range []string{"default", "on_update"} {
					forged := proto.Clone(def).(*planpb.TableDef)
					expr := forged.Cols[0].Default.Expr
					if kind == "on_update" {
						expr = forged.Cols[0].OnUpdate.Expr
					}
					for expr.GetF().Func.ObjName != "current_timestamp" {
						expr = expr.GetF().Args[0]
					}
					require.Equal(t, int64(def.Cols[0].Typ.Scale), expr.GetF().Args[0].GetLit().GetI64Val())
					expr.GetF().Args[0].GetLit().Value = &planpb.Literal_I64Val{I64Val: 3}
					_, err = AnalyzeTableDumpBindings(compiler, def, forged)
					require.ErrorContains(t, err, "cannot verify bound "+kind)
				}
			}
			if tc.capture {
				for _, mutation := range []string{"microsecond", "impossible_offset", "overflow", "type"} {
					t.Run("reject_"+mutation, func(t *testing.T) {
						forged := proto.Clone(def).(*planpb.TableDef)
						expr := forged.Cols[0].Default.Expr
						stamp := expr.GetLit().GetTimestampval()
						switch mutation {
						case "microsecond":
							stamp++
						case "impossible_offset":
							stamp += 48 * 3600 * 1_000_000
						case "overflow":
							stamp = math.MinInt64
						case "type":
							expr.Typ.Scale++
						}
						expr.GetLit().Value = &planpb.Literal_Timestampval{Timestampval: stamp}
						_, err = AnalyzeTableDumpBindings(compiler, def, forged)
						require.ErrorContains(t, err, "cannot verify bound default")
						require.Same(t, backupTZ, proc.GetSessionInfo().TimeZone)
						require.False(t, warnings.Warned())
					})
				}
			}
		})
	}
}

func TestTableDumpRejectsExpressionsForEmptyTarget(t *testing.T) {
	compiler := newTestCompiler(t, false)
	target := &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "a"}}}
	supplied := proto.Clone(target).(*planpb.TableDef)
	supplied.Cols[0].Default = &planpb.Default{OriginString: "1", Expr: makePlan2Int64ConstExprWithType(1)}
	_, err := AnalyzeTableDumpBindings(compiler, target, supplied)
	require.ErrorContains(t, err, "expression count does not match")
}

func TestTableDumpCaptureStillVerifiesEveryDefault(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	compiler := NewMockCompilerContext(false, proc)
	def := tableDumpDDLCreate(t, compiler, "create table t(a datetime default (from_unixtime(1704067200)), b int default (1+1))")

	// The first DEFAULT already requires capture. One current binding per
	// expression must suffice, but the second still needs its own match.
	limit := 0
	for _, item := range tableDumpExpressions(def) {
		stmt, _, visit, err := parseTableDumpExpression(t.Context(), item.origin, tableDumpParserModes()[0])
		require.NoError(t, err)
		limit += visit.nodes
		stmt.Free()
	}
	for _, supplied := range []*planpb.TableDef{nil, def} {
		capture, err := analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, supplied, limit)
		require.NoError(t, err)
		require.True(t, capture)
	}
	forged := proto.Clone(def).(*planpb.TableDef)
	require.True(t, tamperTableDumpDefaultValue(tableDumpDDLColumn(t, forged, "b").Default.Expr))
	_, err := AnalyzeTableDumpBindings(compiler, def, forged)
	require.ErrorContains(t, err, "cannot verify bound default expression b")
}

func TestTableDumpDefaultTimeZones(t *testing.T) {
	for _, tc := range []struct {
		name, declaration, creationZone string
		capture                         bool
	}{
		{"datetime_expression", "datetime default (from_unixtime(1704067200))", "UTC", true},
		{"varchar_expression", "varchar(64) default (from_unixtime(1704067200,'%Y-%m-%d %H:%i:%s'))", "UTC", true},
		{"named_timezone", "timestamp default '1971-01-01 00:00:00'", "Africa/Monrovia", true},
		{"numeric_expression", "int default (hour(from_unixtime(1704067200)))", "Pacific/Chatham", true},
		// The saved overload generation and the current one have distinct bound trees.
		{"unfolded_unix_timestamp", "bigint default (unix_timestamp('1971-01-01 00:00:00'))", "Africa/Monrovia", true},
		{"dst_expression", "varchar(64) default (concat(from_unixtime(1704067200,'%H'),':',from_unixtime(1719792000,'%H')))", "America/New_York", true},
		{"uuid_datetime", "uuid default (uuid(cast('2024-01-01 00:00:00' as datetime)))", "Africa/Monrovia", true},
		{"datetime_literal", "datetime default '2024-01-01 00:00:00'", "UTC", false},
		{"ordinary_arithmetic", "int default (1+1)", "UTC", false},
		{"ordinary_text", "varchar(64) default 'literal'", "UTC", false},
		{"ordinary_string_function", "varchar(64) default (concat('a','b'))", "UTC", false},
		{"literal_null", "timestamp default null", "UTC", false},
		{"literal_zero", "timestamp default '0000-00-00 00:00:00'", "UTC", false},
		{"nullable_utc", "int default (if(hour(from_unixtime(1704067200))=0,null,1))", "UTC", true},
		{"nullable_east", "int default (if(hour(from_unixtime(1704067200))=0,null,1))", "Asia/Shanghai", true},
		{"zero_result", "timestamp default (if(hour(from_unixtime(1704067200))=0,'0000-00-00 00:00:00','2024-01-01 00:00:00'))", "UTC", true},
		{"backup_overflow", "tinyint default (hour(from_unixtime(1704067200))+120)", "UTC", true},
		{"budget_control", "varchar(64) default (from_unixtime(cast(1704067200 as decimal(20,6))+cast(1 as decimal(20,6))/cast(3 as decimal(20,6)),'%Y'))", "UTC", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			proc := testutil.NewPlanProcess(t)
			location, err := time.LoadLocation(tc.creationZone)
			require.NoError(t, err)
			proc.GetSessionInfo().TimeZone = location
			compiler := NewMockCompilerContext(false, proc)
			compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				if name == "div_precision_increment" {
					return int64(4), nil
				}
				if name == "explicit_defaults_for_timestamp" {
					return true, nil
				}
				return "", nil
			}
			stmt, err := mysql.ParseOne(t.Context(), "create table t(a "+tc.declaration+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().TableDef
			before := proto.Clone(def)
			backupZones := []*time.Location{time.FixedZone("backup", 8*3600), location}
			if location != time.UTC {
				backupZones = append(backupZones, time.UTC)
			}
			for _, backupZone := range backupZones {
				proc.GetSessionInfo().TimeZone = backupZone
				warnings := &process.WarningProbe{}
				proc.WarningSink = warnings
				sensitive, err := AnalyzeTableDumpBindings(compiler, def, def)
				require.NoError(t, err)
				require.Equal(t, tc.capture, sensitive, "same-zone capture must protect a subsequent cross-zone LOAD")
				require.True(t, proto.Equal(before, def))
				require.Same(t, backupZone, proc.GetSessionInfo().TimeZone)
				require.False(t, warnings.Warned())
			}
			if tc.name == "budget_control" {
				forged := proto.Clone(def).(*planpb.TableDef)
				require.True(t, tamperTableDumpDefaultValue(forged.Cols[0].Default.Expr))
				forgedBefore := proto.Clone(forged)
				zone := proc.GetSessionInfo().TimeZone
				warnings := &process.WarningProbe{}
				proc.WarningSink = warnings
				candidateVisitLimit := tableDumpSessionSearchTestVisitLimit(t, def.Cols[0].Default.OriginString, function.TemporalLocaleNameForProcess(proc))
				started := time.Now()
				_, err := analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, forged, candidateVisitLimit)
				require.ErrorContains(t, err, "expression binding exceeds limit")
				t.Logf("unmatched division/timezone search stopped at %d AST visits after %s", candidateVisitLimit, time.Since(started))
				require.True(t, proto.Equal(before, def))
				require.True(t, proto.Equal(forgedBefore, forged))
				require.Same(t, zone, proc.GetSessionInfo().TimeZone)
				require.False(t, warnings.Warned())
				return
			}
			if tc.capture {
				for _, mutation := range []string{"value", "type"} {
					t.Run("reject_"+mutation, func(t *testing.T) {
						forged := proto.Clone(def).(*planpb.TableDef)
						expr := forged.Cols[0].Default.Expr
						if mutation == "type" {
							expr.Typ.Scale++
						} else {
							require.True(t, tamperTableDumpDefaultValue(expr))
						}
						zone := proc.GetSessionInfo().TimeZone
						var err error
						if mutation == "type" && tc.name == "dst_expression" {
							stmt, _, visit, parseErr := parseTableDumpExpression(t.Context(), def.Cols[0].Default.OriginString, tableDumpParserModes()[0])
							require.NoError(t, parseErr)
							defer stmt.Free()
							require.False(t, visit.hasDivision)
							// Current and pre-temporal-nullability binds exactly exhaust
							// the cheap phase. A timezone bind would exceed this limit.
							limit := 2 * visit.nodes
							_, err = analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, forged, limit)
						} else {
							_, err = AnalyzeTableDumpBindings(compiler, def, forged)
						}
						require.ErrorContains(t, err, "cannot verify bound default")
						require.Same(t, zone, proc.GetSessionInfo().TimeZone)
						require.True(t, proto.Equal(before, def))
					})
				}
			}
			if tc.name == "ordinary_arithmetic" {
				stmt, _, visit, err := parseTableDumpExpression(t.Context(), def.Cols[0].Default.OriginString, tableDumpParserModes()[0])
				require.NoError(t, err)
				defer stmt.Free()
				require.Greater(t, visit.nodes, 0)
				// Ordinary arithmetic has current and pre-temporal-nullability
				// candidates. The exact shared visit budget admits both; one less
				// visit rejects the second candidate.
				exactLimit := 2 * visit.nodes
				_, err = analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, def, exactLimit)
				require.NoError(t, err)
				_, err = analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, def, exactLimit-1)
				require.ErrorContains(t, err, "expression binding exceeds limit")
			}
			if tc.name == "dst_expression" {
				// Cancel while an unmatched origin is being rebound, rather than
				// cancelling before Analyze enters its timezone witness search.
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				bindingCtx := &tableDumpCancellingContext{Context: ctx, cancel: cancel}
				compiler.SetContext(bindingCtx)
				proc.GetSessionInfo().TimeZone = time.UTC
				// A valid default may find its witness before cancellation.
				// Force the same impossible value already rejected above so the
				// search reaches its cancellation checkpoint on every host.
				forged := proto.Clone(def).(*planpb.TableDef)
				require.True(t, tamperTableDumpDefaultValue(forged.Cols[0].Default.Expr))
				forgedBefore := proto.Clone(forged)
				_, err := AnalyzeTableDumpBindings(compiler, def, forged)
				require.ErrorIs(t, err, context.Canceled)
				require.True(t, proto.Equal(before, def))
				require.True(t, proto.Equal(forgedBefore, forged))
				require.GreaterOrEqual(t, bindingCtx.calls.Load(), int32(8))
				require.Same(t, time.UTC, proc.GetSessionInfo().TimeZone)
			}
		})
	}
}

func tamperTableDumpDefaultValue(expr *planpb.Expr) bool {
	if literal := expr.GetLit(); literal != nil {
		if literal.Isnull {
			literal.Isnull = false
			literal.Value = &planpb.Literal_I32Val{I32Val: 777}
			return true
		}
		switch value := literal.Value.(type) {
		case *planpb.Literal_Datetimeval:
			value.Datetimeval++
		case *planpb.Literal_Timestampval:
			value.Timestampval++
		case *planpb.Literal_Sval:
			value.Sval = "unreachable formatted default"
		case *planpb.Literal_I8Val:
			value.I8Val = -128
		case *planpb.Literal_I32Val:
			value.I32Val = 777
		case *planpb.Literal_I64Val:
			value.I64Val = 777
		default:
			return false
		}
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if tamperTableDumpDefaultValue(arg) {
				return true
			}
		}
	}
	return false
}

type tableDumpCancellingContext struct {
	context.Context
	cancel context.CancelFunc
	calls  atomic.Int32
}

func (c *tableDumpCancellingContext) Err() error {
	if c.calls.Add(1) == 8 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestTableDumpDefaultLocales(t *testing.T) {
	for _, tc := range []struct {
		name, declaration, locale, zone string
		capture                         bool
	}{
		{"monthname", "varchar(64) default (monthname('2024-01-01'))", "en_US", "UTC", true},
		{"date_format", "varchar(64) default (date_format('2024-01-01','%M'))", "en_US", "UTC", true},
		{"dayname", "varchar(64) default (dayname('2024-01-01'))", "ja_JP", "UTC", true},
		{"mixed", "varchar(64) default (date_format(from_unixtime(1704067200),'%M %H'))", "fr_FR", "America/New_York", true},
		{"german", "varchar(64) default (monthname('2024-01-01'))", "de_DE", "UTC", true},
		{"localized_verbs", "varchar(64) default (date_format('2024-02-05','%M/%b/%W/%a'))", "fr_FR", "UTC", true},
		{"budget", "varchar(64) default (date_format(from_unixtime(cast(1704067200 as decimal(20,6))+cast(1 as decimal(20,6))/cast(3 as decimal(20,6))),'%M'))", "fr_FR", "America/New_York", true},
		{"nullable", "int default (if(monthname('2024-01-01')='January',null,1))", "en_US", "UTC", true},
		{"overflow", "tinyint default (if(monthname('2024-01-01')='January',120,128))", "en_US", "UTC", true},
		{"literal", "varchar(64) default 'January'", "en_US", "UTC", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			proc := testutil.NewPlanProcess(t)
			zone, err := time.LoadLocation(tc.zone)
			require.NoError(t, err)
			proc.GetSessionInfo().TimeZone = zone
			locale := tc.locale
			// The resolver takes precedence over a conflicting session snapshot.
			proc.GetSessionInfo().LCTimeNames = "ja_JP"
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
				if name == "lc_time_names" {
					return locale, nil
				}
				return "", nil
			})
			compiler := NewMockCompilerContext(false, proc)
			compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				switch name {
				case "div_precision_increment":
					return int64(4), nil
				case "explicit_defaults_for_timestamp":
					return true, nil
				case "lc_time_names":
					return locale, nil
				}
				return "", nil
			}
			stmt, err := mysql.ParseOne(t.Context(), "create table t(a "+tc.declaration+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().TableDef
			before := proto.Clone(def)
			for _, readingLocale := range []string{tc.locale, "de_DE"} {
				locale = readingLocale
				// The resolver takes precedence over a conflicting session snapshot.
				proc.GetSessionInfo().LCTimeNames = "ja_JP"
				proc.GetSessionInfo().TimeZone = time.UTC
				warnings := &process.WarningProbe{}
				proc.WarningSink = warnings
				capture, err := AnalyzeTableDumpBindings(compiler, def, def)
				require.NoError(t, err)
				require.Equal(t, tc.capture, capture)
				require.Equal(t, "ja_JP", proc.GetSessionInfo().LCTimeNames)
				resolved, err := proc.GetResolveVariableFunc()("lc_time_names", true, false)
				require.NoError(t, err)
				require.Equal(t, locale, resolved)
				require.Same(t, time.UTC, proc.GetSessionInfo().TimeZone)
				require.False(t, warnings.Warned())
				require.True(t, proto.Equal(before, def))
			}
			if tc.capture {
				forged := proto.Clone(def).(*planpb.TableDef)
				require.True(t, tamperTableDumpDefaultValue(forged.Cols[0].Default.Expr))
				forgedBefore := proto.Clone(forged)
				if tc.name == "mixed" {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					bindingCtx := &tableDumpCancellingContext{Context: ctx, cancel: cancel}
					compiler.SetContext(bindingCtx)
					_, err := AnalyzeTableDumpBindings(compiler, def, forged)
					require.ErrorIs(t, err, context.Canceled)
					require.GreaterOrEqual(t, bindingCtx.calls.Load(), int32(8))
					compiler.SetContext(t.Context())
				}
				warnings := &process.WarningProbe{}
				proc.WarningSink = warnings
				if tc.name == "budget" {
					candidateVisitLimit := tableDumpSessionSearchTestVisitLimit(t, def.Cols[0].Default.OriginString, function.TemporalLocaleNameForProcess(proc))
					_, err := analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, forged, candidateVisitLimit)
					require.ErrorContains(t, err, "expression binding exceeds limit")
				} else {
					_, err := AnalyzeTableDumpBindings(compiler, def, forged)
					require.ErrorContains(t, err, "cannot verify bound default")
				}
				require.True(t, proto.Equal(forgedBefore, forged))
				require.True(t, proto.Equal(before, def))
				require.Equal(t, "ja_JP", proc.GetSessionInfo().LCTimeNames)
				require.Same(t, time.UTC, proc.GetSessionInfo().TimeZone)
				require.False(t, warnings.Warned())
			}
		})
	}
}

func TestTableDumpHistoricalJapaneseMonthAbbrev(t *testing.T) {
	for _, tc := range []struct {
		name, declaration, currentValue, oldValue, forgedValue, readingLocale string
		increment, creationZoneSeconds, readingZoneSeconds                    int64
	}{
		{"constant", "varchar(64) default (date_format('2024-03-01','%b'))", " 3月", "3月", "4月", "ja_JP", 4, 0, 0},
		{"division_and_zone", "varchar(200) default (concat(cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', date_format(from_unixtime(1709251200),'%b')))", "0.3333: 3月", "0.3333:3月", "0.3333:4月", "de_DE", 4, 0, 0},
		{"cross_zone", "varchar(200) default (concat(cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', date_format(from_unixtime(1709251200),'%b')))", "0: 3月", "0:3月", "0:4月", "ja_JP", 0, 0, -8 * 3600},
		{"non_utc_creation", "varchar(200) default (concat(cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', date_format(from_unixtime(1709251200),'%b %Y-%m-%d %H:%i:%s')))", "0: 3月 2024-03-01 09:00:00", "0:3月 2024-03-01 09:00:00", "0:4月 2024-03-01 09:00:00", "en_US", 0, 9 * 3600, 0},
		{"non_utc_creation_precision_4", "varchar(200) default (concat(cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', date_format(from_unixtime(1709251200),'%b %Y-%m-%d %H:%i:%s')))", "0.3333: 3月 2024-03-01 09:00:00", "0.3333:3月 2024-03-01 09:00:00", "0.3333:4月 2024-03-01 09:00:00", "en_US", 4, 9 * 3600, 0},
		{"half_hour_creation", "varchar(200) default (concat(cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', date_format(from_unixtime(1709251200),'%b %Y-%m-%d %H:%i:%s')))", "0: 3月 2024-03-01 05:30:00", "0:3月 2024-03-01 05:30:00", "0:4月 2024-03-01 05:30:00", "en_US", 0, 5*3600 + 30*60, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			if tc.creationZoneSeconds != 0 {
				proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", int(tc.creationZoneSeconds))
			}
			proc.GetSessionInfo().LCTimeNames = "ja_JP"
			locale := "ja_JP"
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
				if name == "lc_time_names" {
					return locale, nil
				}
				return "", nil
			})
			compiler := NewMockCompilerContext(false, proc)
			compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				switch name {
				case "lc_time_names":
					return locale, nil
				case "div_precision_increment":
					return tc.increment, nil
				case "explicit_defaults_for_timestamp":
					return true, nil
				}
				return "", nil
			}
			stmt, err := mysql.ParseOne(t.Context(), "create table legacy_ja(a "+tc.declaration+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			current := built.GetDdl().GetCreateTable().GetTableDef()
			require.Equal(t, tc.currentValue, current.Cols[0].Default.Expr.GetLit().GetSval())

			// Before this locale correction, ja_JP %b emitted the same month
			// without the leading space. Serialize the complete metadata tree.
			legacy := proto.Clone(current).(*planpb.TableDef)
			legacy.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Sval{Sval: tc.oldValue}
			encoded, err := proto.Marshal(legacy)
			require.NoError(t, err)
			var persisted planpb.TableDef
			require.NoError(t, proto.Unmarshal(encoded, &persisted))
			before := proto.Clone(&persisted)
			locale = tc.readingLocale
			proc.GetSessionInfo().LCTimeNames = locale
			readingZone := time.UTC
			if tc.readingZoneSeconds != 0 {
				readingZone = time.FixedZone("reading zone", int(tc.readingZoneSeconds))
			}
			proc.GetSessionInfo().TimeZone = readingZone
			sensitive, err := AnalyzeTableDumpBindings(compiler, &persisted, &persisted)
			require.NoError(t, err)
			require.True(t, sensitive)
			// Exercise both failure modes. The constant can exhaust all locales;
			// the composite also searches precision, binding era and timezone.
			// Require its real half-hour witness to fit the same bounded search
			// as the forgery, so a budget too small for either cannot pass.
			switch tc.name {
			case "constant":
				_, err = AnalyzeTableDumpBindings(compiler, current, current)
				require.NoError(t, err)
				forged := proto.Clone(&persisted).(*planpb.TableDef)
				forged.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Sval{Sval: tc.forgedValue}
				_, err = AnalyzeTableDumpBindings(compiler, current, forged)
				require.ErrorContains(t, err, "cannot verify bound default")
			case "half_hour_creation":
				limit := tableDumpMaxCandidateVisits
				if testing.Short() {
					// Bound repeated failed rebindings in the race lane. The full
					// test retains the production search budget.
					limit /= 10
				}
				sensitive, err = analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, current, &persisted, limit)
				require.NoError(t, err)
				require.True(t, sensitive)
				forged := proto.Clone(&persisted).(*planpb.TableDef)
				forged.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Sval{Sval: tc.forgedValue}
				_, err = analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, current, forged, limit)
				require.ErrorContains(t, err, "expression binding exceeds limit")
			}
			require.True(t, proto.Equal(before, &persisted))
			require.Equal(t, locale, proc.GetSessionInfo().LCTimeNames)
			require.Same(t, readingZone, proc.GetSessionInfo().TimeZone)
		})
	}
}

func TestTableDumpCurrentMonthAbbrevNonUTCCreation(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 9*3600)
	proc.GetSessionInfo().LCTimeNames = "en_US"
	compiler := NewMockCompilerContext(false, proc)
	compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		switch name {
		case "lc_time_names":
			return "en_US", nil
		case "div_precision_increment":
			return int64(0), nil
		case "explicit_defaults_for_timestamp":
			return true, nil
		}
		return "", nil
	}
	stmt, err := mysql.ParseOne(t.Context(), "create table t(a varchar(200) default (concat("+
		"cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', "+
		"date_format(from_unixtime(1709251200),'%b %Y-%m-%d %H:%i:%s'))))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	require.Equal(t, "0:Mar 2024-03-01 09:00:00", def.Cols[0].Default.Expr.GetLit().GetSval())
	proc.GetSessionInfo().TimeZone = time.UTC
	for _, readingLocale := range []string{"en_US", "de_DE"} {
		t.Run(readingLocale, func(t *testing.T) {
			proc.GetSessionInfo().LCTimeNames = readingLocale
			_, err = AnalyzeTableDumpBindings(compiler, def, def)
			require.NoError(t, err)
		})
	}
}

func TestTableDumpCurrentMonthAbbrevLargeExpressionNearZoneBoundary(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 13*3600+47*60)
	proc.GetSessionInfo().LCTimeNames = "en_US"
	compiler := NewMockCompilerContext(false, proc)
	compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		switch name {
		case "lc_time_names":
			return "en_US", nil
		case "div_precision_increment":
			return int64(0), nil
		case "explicit_defaults_for_timestamp":
			return true, nil
		}
		return "", nil
	}
	defaultSQL := "concat('Donnerstag:', date_format(from_unixtime(1709251200), '%b %Y-%m-%d %H:%i')" +
		strings.Repeat(", 'x'", 290) + ")"
	stmt, err := mysql.ParseOne(t.Context(), "create table t(a varchar(2048) default ("+defaultSQL+"))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	require.Contains(t, def.Cols[0].Default.Expr.GetLit().GetSval(), "Mar 2024-03-01 13:47")
	before := proto.Clone(def)
	proc.GetSessionInfo().TimeZone = time.UTC
	_, err = AnalyzeTableDumpBindings(compiler, def, def)
	require.NoError(t, err)
	require.True(t, proto.Equal(before, def))
}

func TestTableDumpHistoricalJapaneseLargeExpressionNonHourZone(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 13*3600+47*60)
	proc.GetSessionInfo().LCTimeNames = "ja_JP"
	compiler := NewMockCompilerContext(false, proc)
	compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		switch name {
		case "lc_time_names":
			return proc.GetSessionInfo().LCTimeNames, nil
		case "div_precision_increment":
			return int64(0), nil
		case "explicit_defaults_for_timestamp":
			return true, nil
		}
		return "", nil
	}
	defaultSQL := "concat(date_format(from_unixtime(1709251200), '%b %Y-%m-%d %H:%i')" +
		strings.Repeat(", 'x'", 80) + ")"
	stmt, err := mysql.ParseOne(t.Context(), "create table t(a varchar(2048) default ("+defaultSQL+"))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	legacy := proto.Clone(built.GetDdl().GetCreateTable().GetTableDef()).(*planpb.TableDef)
	value := legacy.Cols[0].Default.Expr.GetLit().GetSval()
	require.Contains(t, value, " 3月 2024-03-01 13:47")
	legacy.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Sval{Sval: strings.Replace(value, " 3月", "3月", 1)}
	before := proto.Clone(legacy)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.GetSessionInfo().LCTimeNames = "en_US"
	_, err = AnalyzeTableDumpBindings(compiler, legacy, legacy)
	require.NoError(t, err)
	require.True(t, proto.Equal(before, legacy))
}

func TestTableDumpGermanDefaultNearZoneBoundaryWithinBudget(t *testing.T) {
	for _, verb := range []string{"%M", "%b"} {
		t.Run(verb, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 13*3600+47*60)
			proc.GetSessionInfo().LCTimeNames = "de_DE"
			compiler := NewMockCompilerContext(false, proc)
			compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				switch name {
				case "lc_time_names":
					return "de_DE", nil
				case "div_precision_increment":
					return int64(0), nil
				case "explicit_defaults_for_timestamp":
					return true, nil
				}
				return "", nil
			}
			defaultSQL := "concat(date_format(from_unixtime(1709251200), '" + verb + " %Y-%m-%d %H:%i')" +
				strings.Repeat(", 'x'", 180) + ")"
			stmt, err := mysql.ParseOne(t.Context(), "create table t(a varchar(2048) default ("+defaultSQL+"))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().GetTableDef()
			before := proto.Clone(def)
			proc.GetSessionInfo().TimeZone = time.UTC
			proc.GetSessionInfo().LCTimeNames = "en_US"
			_, err = AnalyzeTableDumpBindings(compiler, def, def)
			require.NoError(t, err)
			require.True(t, proto.Equal(before, def))
		})
	}
}

func TestTableDumpGermanMonthLengthRanksLocaleWithinBudget(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 13*3600+47*60)
	proc.GetSessionInfo().LCTimeNames = "de_DE"
	compiler := NewMockCompilerContext(false, proc)
	compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		switch name {
		case "lc_time_names":
			return proc.GetSessionInfo().LCTimeNames, nil
		case "div_precision_increment":
			return int64(0), nil
		case "explicit_defaults_for_timestamp":
			return true, nil
		}
		return "", nil
	}
	defaultSQL := "concat(length(date_format(from_unixtime(1706745600), '%M')), ':', " +
		"date_format(from_unixtime(1706745600), '%Y-%m-%d %H:%i')" +
		strings.Repeat(", 'x'", 120) + ")"
	stmt, err := mysql.ParseOne(t.Context(), "create table t(a varchar(2048) default ("+defaultSQL+"))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	require.Contains(t, def.Cols[0].Default.Expr.GetLit().GetSval(), "7:2024-02-01 13:47")
	before := proto.Clone(def)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.GetSessionInfo().LCTimeNames = "en_US"
	_, err = AnalyzeTableDumpBindings(compiler, def, def)
	require.NoError(t, err)
	require.True(t, proto.Equal(before, def))
}

func TestTableDumpConditionalLocaleDefaultFindsMinuteOffset(t *testing.T) {
	for _, tc := range []struct {
		name, format, want string
		literalCount       int
	}{
		{"iso", "%Y-%m-%d %H:%i", "7:2024-02-01 13:47", 120},
		{"numeric-non-iso", "%m/%d/%Y %H:%i", "7:02/01/2024 13:47", 180},
		{"reordered-non-iso", "%H:%i %d.%m.%Y", "7:13:47 01.02.2024", 180},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 13*3600+47*60)
			proc.GetSessionInfo().LCTimeNames = "de_DE"
			compiler := NewMockCompilerContext(false, proc)
			compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				switch name {
				case "lc_time_names":
					return proc.GetSessionInfo().LCTimeNames, nil
				case "div_precision_increment":
					return int64(0), nil
				case "explicit_defaults_for_timestamp":
					return true, nil
				}
				return "", nil
			}
			defaultSQL := "concat(if(minute(from_unixtime(1706745600))=47, " +
				"length(date_format(from_unixtime(1706745600), '%M')), 0), ':', " +
				"date_format(from_unixtime(1706745600), '" + tc.format + "')" +
				strings.Repeat(", 'x'", tc.literalCount) + ")"
			stmt, err := mysql.ParseOne(t.Context(), "create table t(a varchar(2048) default ("+defaultSQL+"))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().GetTableDef()
			require.Contains(t, def.Cols[0].Default.Expr.GetLit().GetSval(), tc.want)
			before := proto.Clone(def)
			proc.GetSessionInfo().TimeZone = time.UTC
			proc.GetSessionInfo().LCTimeNames = "en_US"
			_, err = AnalyzeTableDumpBindings(compiler, def, def)
			require.NoError(t, err)
			require.True(t, proto.Equal(before, def))
		})
	}
}

func TestTableDumpSharedTimezoneWitnessAcrossDefaults(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().LCTimeNames = "en_US"
	compiler := NewMockCompilerContext(false, proc)
	compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		switch name {
		case "lc_time_names":
			return "en_US", nil
		case "div_precision_increment":
			return int64(0), nil
		case "explicit_defaults_for_timestamp":
			return true, nil
		}
		return "", nil
	}
	// Reuse the creation session across both repeated and distinct
	// expressions. Even a column with a shared witness needs a full match.
	for _, tc := range []struct {
		name        string
		count, step int
	}{
		{"repeated", 8, 0},
		{"distinct", 3, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 5*3600+30*60)
			columns := make([]string, tc.count)
			for i := range columns {
				columns[i] = fmt.Sprintf("c%d varchar(200) default (concat("+
					"cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', "+
					"date_format(from_unixtime(%d),'%%b %%Y-%%m-%%d %%H:%%i:%%s')))", i, 1709251200+i*tc.step*3600)
			}
			stmt, err := mysql.ParseOne(t.Context(), "create table t("+strings.Join(columns, ",")+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().GetTableDef()
			for i := range columns {
				want := fmt.Sprintf("0:Mar 2024-03-01 %02d:30:00", 5+i*tc.step)
				require.Equal(t, want, def.Cols[i].Default.Expr.GetLit().GetSval())
			}

			// Keep the same bounded search for genuine and tampered payloads.
			// The historical Japanese case exercises the full rejection budget.
			const visitLimit = 100_000
			before := proto.Clone(def)
			proc.GetSessionInfo().TimeZone = time.UTC
			for _, supplied := range []*planpb.TableDef{nil, def} {
				capture, err := analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, supplied, visitLimit)
				require.NoError(t, err)
				require.True(t, capture)
			}
			forged := proto.Clone(def).(*planpb.TableDef)
			forged.Cols[tc.count-1].Default.Expr.GetLit().Value = &planpb.Literal_Sval{Sval: "0:Mar 2024-03-01 25:30:00"}
			_, err = analyzeTableDumpBindingsWithCandidateVisitLimit(compiler, def, forged, visitLimit)
			require.ErrorContains(t, err, "expression binding exceeds limit")
			require.True(t, proto.Equal(before, def))
		})
	}
}

func TestTableDumpHistoricalJapaneseSharedTimezoneWitness(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	proc.GetSessionInfo().TimeZone = time.FixedZone("creation zone", 5*3600+30*60)
	proc.GetSessionInfo().LCTimeNames = "ja_JP"
	compiler := NewMockCompilerContext(false, proc)
	compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		switch name {
		case "lc_time_names":
			return proc.GetSessionInfo().LCTimeNames, nil
		case "div_precision_increment":
			return int64(0), nil
		case "explicit_defaults_for_timestamp":
			return true, nil
		}
		return "", nil
	}
	columns := make([]string, 8)
	for i := range columns {
		columns[i] = fmt.Sprintf("c%d varchar(200) default (concat("+
			"cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', "+
			"date_format(from_unixtime(%d),'%%b %%Y-%%m-%%d %%H:%%i:%%s')))", i, 1709251200+i*3600)
	}
	stmt, err := mysql.ParseOne(t.Context(), "create table t("+strings.Join(columns, ",")+")", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	current := built.GetDdl().GetCreateTable().GetTableDef()
	legacy := proto.Clone(current).(*planpb.TableDef)
	for i := range columns {
		currentValue := fmt.Sprintf("0: 3月 2024-03-01 %02d:30:00", 5+i)
		require.Equal(t, currentValue, current.Cols[i].Default.Expr.GetLit().GetSval())
		legacy.Cols[i].Default.Expr.GetLit().Value = &planpb.Literal_Sval{
			Sval: strings.Replace(currentValue, " 3月", "3月", 1),
		}
	}
	encoded, err := proto.Marshal(legacy)
	require.NoError(t, err)
	var persisted planpb.TableDef
	require.NoError(t, proto.Unmarshal(encoded, &persisted))
	before := proto.Clone(&persisted)
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.GetSessionInfo().LCTimeNames = "en_US"
	for _, target := range []*planpb.TableDef{&persisted, current} {
		sensitive, err := AnalyzeTableDumpBindings(compiler, target, &persisted)
		require.NoError(t, err)
		require.True(t, sensitive)
	}
	require.True(t, proto.Equal(before, &persisted))
	require.Same(t, time.UTC, proc.GetSessionInfo().TimeZone)
	require.Equal(t, "en_US", proc.GetSessionInfo().LCTimeNames)
}

func TestTableDumpCurrentMonthAbbrevNamedZoneRules(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	creationZone, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	proc.GetSessionInfo().TimeZone = creationZone
	proc.GetSessionInfo().LCTimeNames = "en_US"
	compiler := NewMockCompilerContext(false, proc)
	compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		switch name {
		case "lc_time_names":
			return "en_US", nil
		case "div_precision_increment":
			return int64(0), nil
		case "explicit_defaults_for_timestamp":
			return true, nil
		}
		return "", nil
	}
	stmt, err := mysql.ParseOne(t.Context(), "create table t(a varchar(200) default (concat("+
		"cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', "+
		"date_format(from_unixtime(1704067200),'%Y-%m-%d %H:%i'), '|', "+
		"date_format(from_unixtime(1722470400),'%Y-%m-%d %H:%i %b'))))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	require.Equal(t, "0:2023-12-31 19:00|2024-07-31 20:00 Jul", def.Cols[0].Default.Expr.GetLit().GetSval())
	proc.GetSessionInfo().TimeZone = time.UTC
	_, err = AnalyzeTableDumpBindings(compiler, def, def)
	require.NoError(t, err)
}

const tableDumpSessionSearchTestTimezoneBindings = 8

func tableDumpSessionSearchTestVisitLimit(t *testing.T, origin, baseLocale string) int {
	t.Helper()
	stmt, _, visit, err := parseTableDumpExpression(t.Context(), origin, tableDumpParserModes()[0])
	require.NoError(t, err)
	defer stmt.Free()
	require.Greater(t, visit.nodes, 0)
	require.True(t, visit.hasDivision)
	require.False(t, visit.hasIntegerDivision)
	require.False(t, visit.hasSpecial)
	require.False(t, visit.hasTimestampAdd)
	locales := function.TemporalLocaleNames()
	require.NotEmpty(t, locales)
	// These expressions have 31 precision values and two binding eras. Budget
	// one bind for every precision/era and alternate locale pair, then leave
	// eight timezone witnesses before the shared limit rejects the next bind.
	const precisionEraBindings = 31 * 2
	alternateLocaleBindings := len(locales)
	for _, locale := range locales {
		if locale == baseLocale {
			alternateLocaleBindings--
			break
		}
	}
	maxLocaleBindings := precisionEraBindings * alternateLocaleBindings
	preTimezoneBindings := precisionEraBindings + maxLocaleBindings
	return visit.nodes * (preTimezoneBindings + tableDumpSessionSearchTestTimezoneBindings)
}

func TestTableDumpCheapPrecisionCandidatesBeforeSessions(t *testing.T) {
	const expression = "concat(cast(cast(1 as decimal(10,0))/cast(3 as decimal(10,0)) as char), ':', date_format(from_unixtime(1704067200),'%M'))"
	for _, tc := range []struct {
		name      string
		increment int64
		columns   int
	}{{"precision10", 10, 1}, {"three_precision4", 4, 3}} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewPlanProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			proc.GetSessionInfo().LCTimeNames = "en_US"
			compiler := NewMockCompilerContext(false, proc)
			compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				switch name {
				case "div_precision_increment":
					return tc.increment, nil
				case "lc_time_names":
					return "en_US", nil
				case "explicit_defaults_for_timestamp":
					return true, nil
				}
				return "", nil
			}
			sql := "create table t("
			for i := 0; i < tc.columns; i++ {
				if i > 0 {
					sql += ","
				}
				sql += fmt.Sprintf("a%d varchar(200) default (%s)", i, expression)
			}
			stmt, err := mysql.ParseOne(t.Context(), sql+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().GetTableDef()
			before := proto.Clone(def)
			for _, readingLocale := range []string{"en_US", "de_DE"} {
				proc.GetSessionInfo().LCTimeNames = readingLocale
				proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
					if name == "lc_time_names" {
						return readingLocale, nil
					}
					return "", nil
				})
				for _, supplied := range []*planpb.TableDef{nil, def} {
					capture, err := AnalyzeTableDumpBindings(compiler, def, supplied)
					require.NoError(t, err)
					require.True(t, capture)
				}
				require.Equal(t, readingLocale, proc.GetSessionInfo().LCTimeNames)
			}
			require.True(t, proto.Equal(before, def))
			require.Same(t, time.UTC, proc.GetSessionInfo().TimeZone)
			require.Equal(t, "de_DE", proc.GetSessionInfo().LCTimeNames)
		})
	}
}

func TestTableDumpZeroTemporalDefaultsAcrossSQLModes(t *testing.T) {
	for _, typ := range []string{"date", "datetime", "timestamp"} {
		zero := "'0000-00-00 00:00:00'"
		if typ == "date" {
			zero = "'0000-00-00'"
		}
		for _, origin := range []string{zero, "0", "(0)"} {
			t.Run(typ+"/"+origin, func(t *testing.T) {
				t.Parallel()
				proc := testutil.NewPlanProcess(t)
				proc.GetSessionInfo().TimeZone = time.UTC
				mode := ""
				proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
					if name == "sql_mode" {
						return mode, nil
					}
					return "", nil
				})
				compiler := NewMockCompilerContext(false, proc)
				compiler.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
					switch name {
					case "sql_mode":
						return mode, nil
					case "div_precision_increment":
						return int64(4), nil
					case "explicit_defaults_for_timestamp":
						return true, nil
					}
					return "", nil
				}
				stmt, err := mysql.ParseOne(t.Context(), "create table t(a "+typ+" default "+origin+")", 1)
				require.NoError(t, err)
				defer stmt.Free()
				built, err := BuildPlan(compiler, stmt, false, nil)
				require.NoError(t, err)
				def := built.GetDdl().GetCreateTable().GetTableDef()
				before := proto.Clone(def)
				mode = "STRICT_TRANS_TABLES,NO_ZERO_DATE"
				proc.GetSessionInfo().SqlMode = mode
				_, err = BuildPlan(compiler, stmt, false, nil)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault))
				warnings := &process.WarningProbe{}
				proc.WarningSink = warnings
				for _, supplied := range []*planpb.TableDef{nil, def} {
					_, err = AnalyzeTableDumpBindings(compiler, def, supplied)
					require.NoError(t, err)
				}
				for _, kind := range []string{"value", "type"} {
					t.Run(kind, func(t *testing.T) {
						forged := proto.Clone(def).(*planpb.TableDef)
						if kind == "value" {
							switch typ {
							case "date":
								forged.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Dateval{Dateval: 1}
							case "datetime":
								forged.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Datetimeval{Datetimeval: 1}
							case "timestamp":
								forged.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Timestampval{Timestampval: 1}
							}
						} else {
							forged.Cols[0].Default.Expr.Typ.Id = int32(types.T_int64)
						}
						_, err := AnalyzeTableDumpBindings(compiler, def, forged)
						require.ErrorContains(t, err, "cannot verify bound default")
					})
				}
				require.Equal(t, mode, proc.GetSessionInfo().SqlMode)
				resolved, err := proc.GetResolveVariableFunc()("sql_mode", true, false)
				require.NoError(t, err)
				require.Equal(t, mode, resolved)
				require.False(t, warnings.Warned())
				require.True(t, proto.Equal(before, def))
				_, err = BuildPlan(compiler, stmt, false, nil)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault))
			})
		}
	}
}

// Captured by the genuine 129d977 binder before main b233ff1 normalized DEFAULT 0.
func TestTableDumpPreZeroTemporalDefault(t *testing.T) {
	data, err := os.ReadFile("testdata/temporal_zero_pre_b233_baseline.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 2)
	for origin, raw := range fixtures {
		t.Run(origin, func(t *testing.T) {
			t.Parallel()
			var source planpb.TableDef
			require.NoError(t, proto.Unmarshal(raw, &source))
			require.Equal(t, int64(62135596800000000), source.Cols[0].Default.Expr.GetLit().GetTimestampval())
			proc := testutil.NewPlanProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			ctx := NewMockCompilerContext(false, proc)
			ctx.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				if name == "explicit_defaults_for_timestamp" {
					return true, nil
				}
				if name == "div_precision_increment" {
					return int64(4), nil
				}
				return "", nil
			}
			stmt, err := mysql.ParseOne(t.Context(), "create table t(a timestamp default "+origin+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			current, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			target := current.GetDdl().GetCreateTable().GetTableDef()
			require.Equal(t, int64(types.ZeroTimestamp), target.Cols[0].Default.Expr.GetLit().GetTimestampval())
			require.False(t, proto.Equal(target.Cols[0].Default.Expr, source.Cols[0].Default.Expr))
			before := proto.Clone(target)
			for _, supplied := range []*planpb.TableDef{nil, target, &source} {
				sensitive, err := AnalyzeTableDumpBindings(ctx, target, supplied)
				require.NoError(t, err)
				require.True(t, sensitive)
			}
			for _, kind := range []string{"value", "type"} {
				forged := proto.Clone(&source).(*planpb.TableDef)
				if kind == "value" {
					forged.Cols[0].Default.Expr.GetLit().Value = &planpb.Literal_Timestampval{Timestampval: 62135596800000001}
				} else {
					forged.Cols[0].Default.Expr.Typ.Scale++
				}
				_, err := AnalyzeTableDumpBindings(ctx, target, forged)
				require.ErrorContains(t, err, "cannot verify bound default")
			}
			require.True(t, proto.Equal(before, target))
		})
	}
}
