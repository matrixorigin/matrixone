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
	"container/list"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	cvey "github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func init() {
	testutil.SetupAutoIncrService("")
}

func TestCollectOuterSubqueriesCollate(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want []string
	}{
		{"scalar", "select (select 'first') collate utf8mb4_bin", []string{"(select 'first')"}},
		{"argument order", "select concat((select 'first') collate utf8mb4_bin, (select 'second') collate utf8mb4_bin)", []string{"(select 'first')", "(select 'second')"}},
		{"cast wrapper", "select cast((select 'first') as char) collate utf8mb4_bin", []string{"(select 'first')"}},
		{"outer subquery only", "select (select (select 'inner') collate utf8mb4_bin) collate utf8mb4_bin", []string{"(select ((select 'inner')) collate utf8mb4_bin)"}},
		{"literal", "select 'literal' collate utf8mb4_bin", []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := parsers.Parse(context.Background(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			defer stmts[0].Free()
			expr := stmts[0].(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			var subqueries []*tree.Subquery
			tree.CollectOuterSubqueries(expr, &subqueries)
			got := make([]string, len(subqueries))
			for i, subquery := range subqueries {
				got[i] = tree.StringWithOpts(subquery, dialect.MYSQL, tree.WithSingleQuoteString())
			}
			require.Equal(t, tc.want, got)
		})
	}
}

type accountingMysqlWriter struct {
	testMysqlWriter
	bytes         int64
	packets       int64
	calls         int
	outputTracker *responseOutputWaitTracker
}

func TestLogStatementStringStatusErrorAccounting(t *testing.T) {
	const service = "test-statement-status-error-accounting"
	InitServerLevelVars(service)
	setPu(service, config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "nil error"},
		{name: "direct EOF", err: io.EOF},
		{name: "wrapped EOF", err: fmt.Errorf("client stream closed: %w", io.EOF)},
		{name: "unexpected EOF", err: io.ErrUnexpectedEOF},
		{name: "ordinary error", err: errors.New("statement failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := &accountingMysqlWriter{}
			ses := NewSession(context.Background(), service, writer, nil)
			defer ses.Close()

			require.NotPanics(t, func() {
				logStatementStringStatus(
					context.Background(), ses, "select 1", fail, tc.err)
			})
			require.Equal(t, 1, writer.calls,
				"error logging must not skip statement accounting")
		})
	}
}

func (w *accountingMysqlWriter) CalculateOutTrafficBytes(reset bool) (int64, int64) {
	w.calls++
	bytes, packets := w.bytes, w.packets
	if reset {
		w.bytes = 0
		w.packets = 0
	}
	return bytes, packets
}

func (w *accountingMysqlWriter) setResponseOutputWaitTracker(tracker *responseOutputWaitTracker) {
	w.outputTracker = tracker
}

func TestFailedStatementSealsAfterTerminalResponse(t *testing.T) {
	provider := motrace.GetTracerProvider()
	wasEnabled := provider.IsEnable()
	provider.SetEnable(true)
	defer provider.SetEnable(wasEnabled)

	ctx := context.Background()
	writer := &accountingMysqlWriter{}
	ses := &Session{feSessionImpl: feSessionImpl{respr: NewMysqlResp(writer)}}
	root := resource.NewRoot(resource.ConnExternal)
	ctx = resource.ContextWithRoot(ctx, root)
	statsInfo := statistic.NewStatsInfo()
	statsInfo.ParseStage.ParseDuration = 7 * time.Nanosecond
	ctx = statistic.ContextWithStatsInfo(ctx, statsInfo)
	require.True(t, root.MergeExecution(resource.ExecutionSummary{
		Usage:        resource.Usage{ExclusiveActiveNS: 10},
		AttemptCount: 1,
	}))
	stmt := motrace.NewStatementInfo()
	stmt.RequestAt = time.Now()
	stmt.SetResourceRoot(root)
	memoryPool := mpool.MustNew("statement-resource-test")
	defer mpool.DeleteMPool(memoryPool)
	retained, allocErr := memoryPool.Alloc(32, true)
	require.NoError(t, allocErr)
	defer memoryPool.Free(retained)
	stmt.SetResourceMemoryPoolEpoch(memoryPool, memoryPool.StartResourcePeakEpoch())
	allocation, allocErr := memoryPool.Alloc(64, true)
	require.NoError(t, allocErr)
	memoryPool.Free(allocation)
	ses.SetTStmt(stmt)

	writer.bytes = 99
	writer.packets = 9
	ses.beginResponseAccounting()
	require.Equal(t, 1, writer.calls)
	require.NotNil(t, writer.outputTracker)
	writer.outputTracker.totalNS.Add(13)
	execErr := moerr.NewInternalErrorNoCtx("failed")
	require.True(t, ses.deferStatementCompletion(execErr))
	require.Same(t, stmt, ses.GetStmtInfo())

	writer.bytes = 17
	writer.packets = 1
	ses.finishResponseAccounting(ctx, execErr, true)
	require.Nil(t, ses.GetStmtInfo())
	require.Equal(t, 2, writer.calls)
	require.Nil(t, writer.outputTracker)
	summary := root.PreResponseSummary()
	require.Equal(t, uint64(17), summary.Usage.ExclusiveActiveNS)
	require.Equal(t, uint64(17), summary.Usage.ClientEgressBytes)
	require.Equal(t, uint64(1), summary.OutputPacketCount)
	require.Equal(t, uint64(13), summary.Usage.WaitNS[resource.WaitOutput])
	require.Equal(t, uint64(96), summary.Memory.MaxDomainPeakLiveBytes)
	require.Zero(t, summary.MissingMemoryDomainCount)
	withoutCU := statistic.FromResourceSummary(summary, 0)
	cuCfg := config.NewOBCUConfig()
	cuCfg.SetDefaultValues()
	projected := statistic.FromResourceSummary(
		summary,
		motrace.CalculateCUWithCfg(withoutCU, int64(stmt.Duration), cuCfg),
	)
	var persisted statistic.StatsArray
	require.NoError(t, json.Unmarshal(projected.ToJsonString(), &persisted))
	require.Equal(t, float64(statistic.StatsArrayVersion6), persisted.GetVersion())
	require.Equal(t, float64(17), persisted.GetTimeConsumed())
	require.Equal(t, float64(96), persisted.GetMemorySize())
	require.Equal(t, float64(17), persisted.GetOutTrafficBytes())
	require.Equal(t, float64(1), persisted.GetOutPacketCount())
	require.Equal(t, float64(1), persisted.GetAttemptCount())
	require.Zero(t, persisted.GetQualityFlags())
	require.GreaterOrEqual(t, persisted.GetCU(), float64(0))
}

func TestStatementlessRequestConsumesResponseCounters(t *testing.T) {
	writer := &accountingMysqlWriter{bytes: 23, packets: 2}
	ses := &Session{feSessionImpl: feSessionImpl{respr: NewMysqlResp(writer)}}

	ses.beginResponseAccounting()
	require.Equal(t, 1, writer.calls)
	writer.bytes = 7
	writer.packets = 1
	ses.finishResponseAccounting(context.Background(), nil, false)

	require.Equal(t, 2, writer.calls)
	require.Nil(t, writer.outputTracker)
	require.Zero(t, writer.bytes)
	require.Zero(t, writer.packets)
}

func TestResponseOutputCounterRotatesAcrossStatements(t *testing.T) {
	writer := &accountingMysqlWriter{}
	ses := &Session{feSessionImpl: feSessionImpl{respr: NewMysqlResp(writer)}}
	ses.beginResponseAccounting()

	first := writer.outputTracker
	require.NotNil(t, first)
	first.totalNS.Add(11)
	first.operatorNS.Add(3)
	firstRoot := resource.NewRoot(resource.ConnExternal)
	var operatorUsage resource.Usage
	operatorUsage.WaitNS[resource.WaitOutput] = 3
	require.True(t, firstRoot.MergeExecution(resource.ExecutionSummary{Usage: operatorUsage}))
	firstCtx := resource.ContextWithRoot(context.Background(), firstRoot)
	finishStatementAccounting(firstCtx, ses, nil)
	require.Equal(t, uint64(11), firstRoot.PreResponseSummary().Usage.WaitNS[resource.WaitOutput])

	second := writer.outputTracker
	require.NotNil(t, second)
	require.NotSame(t, first, second)
	second.totalNS.Add(17)
	secondRoot := resource.NewRoot(resource.ConnExternal)
	secondCtx := resource.ContextWithRoot(context.Background(), secondRoot)
	ses.finishResponseAccounting(secondCtx, nil, false)
	require.Equal(t, uint64(17), secondRoot.PreResponseSummary().Usage.WaitNS[resource.WaitOutput])
	require.Nil(t, writer.outputTracker)
}

func TestDerivedStatementLeavesParentResponseAccountingOpen(t *testing.T) {
	writer := &accountingMysqlWriter{bytes: 23, packets: 2}
	ses := &Session{feSessionImpl: feSessionImpl{respr: NewMysqlResp(writer)}}
	ses.ReplaceDerivedStmt(true)

	ctx := resource.ContextWithRoot(context.Background(), resource.NewRoot(resource.ConnExternal))
	finishStatementAccounting(ctx, ses, nil)

	require.Zero(t, writer.calls)
	require.Equal(t, int64(23), writer.bytes)
	require.Equal(t, int64(2), writer.packets)
}

type testColumnWithoutDecimalScale struct {
	ColumnImpl
	signed bool
}

func (c *testColumnWithoutDecimalScale) SetSigned(signed bool) {
	c.signed = signed
}

func (c *testColumnWithoutDecimalScale) IsSigned() bool {
	return c.signed
}

func Test_PathExists(t *testing.T) {
	cases := [...]struct {
		path   string
		exist  bool
		isfile bool
		noerr  bool
	}{
		{"test/file", true, true, true},
		{"test/file-no", false, false, false},
		//{"test/dir",true,false,true},
		{"test/dir-no", false, false, false},
		{"testx", false, false, false},
	}

	for _, c := range cases {
		exist, isfile, err := PathExists(c.path)
		require.True(t, (err == nil) == c.noerr)
		require.True(t, exist == c.exist)
		require.True(t, isfile == c.isfile)
	}
}

func Test_Max(t *testing.T) {
	cvey.Convey("max", t, func() {
		cvey.So(Max(10, 9), cvey.ShouldEqual, 10)
		cvey.So(Max(9, 10), cvey.ShouldEqual, 10)
	})
}

func Test_routineid(t *testing.T) {
	cvey.Convey("rtid", t, func() {
		x := GetRoutineId()
		cvey.So(x, cvey.ShouldBeGreaterThanOrEqualTo, 0)
	})
}

func Test_substringFromBegin(t *testing.T) {
	cvey.Convey("ssfb", t, func() {
		cvey.So(commonutil.Abbreviate("abcdef", 3), cvey.ShouldEqual, "abc...")
	})
}

func TestWildcardMatchEscapes(t *testing.T) {
	for _, tc := range []struct {
		pattern, target string
		want            bool
	}{
		{`max\_allowed\_packet`, "max_allowed_packet", true},
		{`utf8mb4\_bin`, "utf8mb4xbin", false},
		{`%\_packet`, "max_allowed_packet", true},
		{`%4\_bin`, "utf8mb4_bin", true},
		{`%4\_bin`, "utf8mb4xbin", false},
		{`%\%%`, "100% full", true},
		{`%\%%`, "100 full", false},
		{`a\\_`, `a\b`, true},
		{`a\\_`, "ab", false},
		{`a\`, `a\`, true},
		{`a\`, "a", false},
		{`a_b`, "axb", true},
		{`a%b`, "axxb", true},
	} {
		require.Equal(t, tc.want, WildcardMatch(tc.pattern, tc.target), "pattern %q, target %q", tc.pattern, tc.target)
	}
}

func TestWildcardMatch(t *testing.T) {
	//sort by string

	patterns := []string{
		"%",
		"%%%%%%%%a%%%%%%%%b%%%%%%%%b%%%%%%%%",
		"%%%%%%%%a%%%%%%%%b%%%%%%%%c%%%%%%%%",
		"%%%a%b%c%%%",
		"%.%",
		"%.zi%",
		"%.zi_",
		"%.zip",
		"%12%12%",
		"%12%23",
		"%Abac%",
		"%SIP%",
		"%_",
		"%_%_%",
		"%_%_%.zip",
		"%_%_.zip",
		"%_.zip",
		"%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%",
		"%a%b%ba%ca%a%aa%aaa%fa%ga%b%",
		"%a%b%ba%ca%a%x%aaa%fa%ga%b%",
		"%a%b%ba%ca%aaaa%fa%ga%ggg%b%",
		"%a%b%ba%ca%aaaa%fa%ga%gggg%b%",
		"%aa%",
		"%aa_",
		"%aabbaa%a%",
		"%ab%cd%",
		"%abac%",
		"%ccd",
		"%issip%PI",
		"%issip%ss%",
		"%oWn%",
		"%sip%",
		"%zi%",
		"%zi_",
		"%zip",
		"._",
		"XY%Z%XYz",
		"_",
		"_%",
		"_%%_%&_",
		"_%%_%_",
		"_%%_c_",
		"_%%_d_",
		"_%._%",
		"_%_",
		"_%_.zip",
		"_%b%_%d%_",
		"_.",
		"_._",
		"_.zip",
		"_LaH",
		"_Lah",
		"__",
		"_a",
		"_a%__",
		"_a_",
		"_aa%",
		"_b%__",
		"a%",
		"a%_%_",
		"a%_%_%.zip",
		"a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%",
		"a%a%a%a%a%a%aa%aaa%a%a%b",
		"a%aar",
		"a%b",
		"a%zz%",
		"a12b",
		"a_",
		"ab%_%xy",
		"ab%cd%xy",
		"abc",
		"abc%abc%abc%abc%abc",
		"abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%",
		"abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%",
		"abc%abc%abc%abc%abc%abc%abc%abc%abc%abc%abcd",
		"bL_h",
		"bLaH",
		"bLa_",
		"bLah",
		"mi%Sip%",
		"mi%sip%",
		"xxx%zzy%f",
		"xxxx%zzy%f",
		"xxxx%zzy%fffff",
		"xy%xyz",
		"xy%z%xyz",
	}

	targets := []string{
		"%",
		"%%%%%%%%a%%%%%%%%b%%%%%%%%c%%%%%%%%",
		"%abc%",
		".a",
		".a.",
		".a.a",
		".a.aa",
		".a.b",
		".a.bcd",
		".aa.",
		".ab",
		".ab.ab.ab.cd.cd.",
		".ab.cd.ab.cd.abcd.",
		".axb.cxd.ab.cd.abcd.",
		".axb.cxd.ab.cd.abcd.xy",
		".axb.cyd.ab.cyd.axbcd.",
		".zip",
		"A12b12",
		"XYXYXYZYXYz",
		"a",
		"a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%a%",
		"a%abab",
		"a%ar",
		"a%r",
		"a.",
		"a.a",
		"a.a.zip",
		"a.a.zippo",
		"a.ab.ab.ab.cd.cd.xy",
		"a.b",
		"a.bcd",
		"a.zip",
		"a12B12",
		"a12b12",
		"aAazz",
		"aa",
		"aa.",
		"aa.a",
		"aa.ba.ba",
		"aaa",
		"aaaa.zip",
		"aaaaaaaaaaaaaaaa",
		"aaaaaaaaaaaaaaaaa",
		"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab",
		"aaabbaabbaab",
		"aaazz",
		"aannn",
		"ab",
		"ab.",
		"ab.ab.cd.ab.cd.abcdxy.",
		"ab.axb.cd.xyab.cyd.axbcd.",
		"ab.axb.cd.xyab.cyd.axbcd.xy",
		"ab.xy",
		"abAbac",
		"abababababababababababababababababababaacacacacacacacadaeafagahaiajakalaaaaaaaaaaaaaaaaaffafagaagggagaaaaaaaab",
		"ababac",
		"abanabnabncd",
		"abanabnabncdef",
		"abancda.bnxyabncdefxy",
		"abancdabnxyabncdef",
		"abancdabnxyabncdefxy",
		"abc",
		"abc%abcd%abcd%abc%abcd",
		"abc%abcd%abcd%abc%abcd%abcd%abc%abcd%abc%abc%abcd",
		"abc%abcd%abcde%abcdef%abcdefg%abcdefgh%abcdefghi%abcdefghij%abcdefghijk%abcdefghijkl%abcdefghijklm%abcdefghijklmn",
		"abcccd",
		"abcd",
		"abcde",
		"abcdx_y",
		"abxy",
		"ax",
		"bLaH",
		"bLaaa",
		"bLah",
		"baa.",
		"caa.ba.ba",
		"miSsissippi",
		"missisSIPpi",
		"mississipPI",
		"mississipissippi",
		"mississippi",
		"oWn",
		"xa",
		"xaab",
		"xab",
		"xab_anabnabncd_xy",
		"xxa",
		"xxab",
		"xxxx%zzzzzzzzy%f",
		"xxxxzzzzzzzzyf",
		"xyxyxyxyz",
		"xyxyxyzyxyz",
		"xyz.bcd",
		"zip"}

	want := map[int][]int{
		0:  {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93},
		1:  {11, 12, 13, 14, 15, 21, 28, 38, 44, 49, 50, 51, 53, 54, 55, 56, 57, 58, 59, 60, 62, 63, 64, 75, 85},
		2:  {1, 2, 8, 11, 12, 13, 14, 15, 28, 30, 49, 50, 51, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 85},
		3:  {1, 2, 8, 11, 12, 13, 14, 15, 28, 30, 49, 50, 51, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 85},
		4:  {3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 24, 25, 26, 27, 28, 29, 30, 31, 36, 37, 38, 40, 48, 49, 50, 51, 52, 58, 74, 75, 92},
		5:  {16, 26, 27, 31, 40},
		6:  {16, 26, 31, 40},
		7:  {16, 26, 31, 40},
		8:  {17, 32, 33},
		9:  {},
		10: {53},
		11: {77},
		12: {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93},
		13: {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93},
		14: {26, 40},
		15: {26, 40},
		16: {26, 31, 40},
		17: {20, 42, 43, 54},
		18: {54},
		19: {},
		20: {54},
		21: {},
		22: {6, 9, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 54, 72, 74, 75, 83},
		23: {9, 36, 39, 41, 42, 43, 44, 54, 72, 74, 83},
		24: {44},
		25: {11, 12, 13, 14, 15, 28, 49, 50, 51, 56, 57, 58, 59, 60, 62, 63, 64, 65, 66, 67, 68, 85},
		26: {55},
		27: {65},
		28: {78},
		29: {79},
		30: {81},
		31: {76, 78, 79, 80},
		32: {16, 26, 27, 31, 40, 93},
		33: {16, 26, 31, 40, 93},
		34: {16, 26, 31, 40, 93},
		35: {3},
		36: {18},
		37: {0, 19},
		38: {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93},
		39: {},
		40: {1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21, 22, 23, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93},
		41: {2, 8, 30, 56, 62, 63, 65, 66, 92},
		42: {11, 12, 13, 15, 50, 67},
		43: {5, 6, 7, 8, 11, 12, 13, 14, 15, 25, 26, 27, 28, 29, 30, 31, 37, 38, 40, 49, 50, 51, 52, 58, 75, 92},
		44: {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93},
		45: {26, 40},
		46: {11, 12, 13, 14, 15, 28, 49, 50, 51, 54, 57, 58, 59, 60, 62, 63, 64, 67, 68, 85},
		47: {24},
		48: {25, 29},
		49: {31},
		50: {71},
		51: {73},
		52: {3, 24, 35, 47, 70, 82},
		53: {3, 35, 82},
		54: {2, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 37, 38, 40, 41, 42, 43, 44, 45, 46, 74, 75, 83, 85},
		55: {4, 10, 36, 39, 84},
		56: {9, 39, 40, 41, 42, 43, 44, 45, 74, 75, 83},
		57: {49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 62, 63, 64, 65, 66, 67, 68, 69},
		58: {19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70},
		59: {20, 21, 22, 23, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69},
		60: {26, 40},
		61: {20, 42, 43, 54},
		62: {43, 54},
		63: {},
		64: {21, 29, 43, 44, 47, 54},
		65: {34, 45},
		66: {},
		67: {24, 35, 47, 70},
		68: {51, 52, 58, 60},
		69: {51, 58, 60},
		70: {61},
		71: {},
		72: {64},
		73: {},
		74: {63},
		75: {73},
		76: {71},
		77: {71, 73},
		78: {73},
		79: {},
		80: {76, 78, 79, 80},
		81: {88, 89},
		82: {88, 89},
		83: {},
		84: {90, 91},
		85: {91},
	}

	cvey.Convey("", t, func() {
		for i := 0; i < len(patterns); i++ {
			for j := 0; j < len(targets); j++ {

				//fmt.Println(pat[i], str[j])
				ret := WildcardMatch(patterns[i], targets[j])
				resArr := want[i]
				idx := sort.SearchInts(resArr, j)
				if idx >= len(resArr) || resArr[idx] != j {
					cvey.So(ret, cvey.ShouldBeFalse)
				} else {
					cvey.So(ret, cvey.ShouldBeTrue)
				}
			}
		}
	})
}

func TestGetSimpleExprValue(t *testing.T) {
	ctx := context.TODO()
	cvey.Convey("", t, func() {
		type args struct {
			sql     string
			wantErr bool
			want    interface{}
		}

		kases := []args{
			{"set @@x=1", false, 1},
			{"set @@x=-1", false, -1},
			{fmt.Sprintf("set @@x=%d", math.MaxInt64), false, math.MaxInt64},
			{fmt.Sprintf("set @@x=%d", -math.MaxInt64), false, -math.MaxInt64},
			{"set @@x=true", false, true},
			{"set @@x=false", false, false},
			{"set @@x=on", false, "on"},
			{"set @@x=off", false, "off"},
			{"set @@x=abc", false, "abc"},
			{"set @@x=null", false, nil},
			{"set @@x=-null", false, nil},
			{"set @@x=-x", true, nil},
		}

		ses := newTestSession(t)
		//ses := NewSession(&FakeProtocol{}, testutil.NewProc().Mp(), config.NewParameterUnit(nil, mock_frontend.NewMockEngine(ctrl), mock_frontend.NewMockTxnClient(ctrl), nil), GSysVariables, false, nil, nil)
		ec := &ExecCtx{reqCtx: ctx}
		ec.proc = testutil.NewProc(t)
		ec.ses = ses
		ses.txnCompileCtx.execCtx = ec
		for _, kase := range kases {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, kase.sql, 1)
			cvey.So(err, cvey.ShouldBeNil)

			sv, ok := stmt.(*tree.SetVar)
			cvey.So(ok, cvey.ShouldBeTrue)
			value, err := GetSimpleExprValue(ctx, sv.Assignments[0].Value, ses)
			if kase.wantErr {
				cvey.So(err, cvey.ShouldNotBeNil)
			} else {
				cvey.So(err, cvey.ShouldBeNil)
				cvey.So(value, cvey.ShouldEqual, kase.want)
			}
		}

	})

	cvey.Convey("", t, func() {
		type args struct {
			sql     string
			wantErr bool
			want    interface{}
		}

		dec1, _, _ := types.Parse64("1.0")
		dec2, _, _ := types.Parse64("-1.0")
		dec3, _, _ := types.Parse64("-1.2345670")

		kases := []args{
			{"set @@x=1.0", false, fmt.Sprintf("%v", dec1.Format(1))},
			{"set @@x=-1.0", false, fmt.Sprintf("%v", dec2.Format(1))},
			{"set @@x=-1.2345670", false, fmt.Sprintf("%v", dec3.Format(7))},
		}

		ses := newTestSession(t)
		//ses := NewSession(&FakeProtocol{}, testutil.NewProc().Mp(), config.NewParameterUnit(nil, mock_frontend.NewMockEngine(ctrl), mock_frontend.NewMockTxnClient(ctrl), nil), GSysVariables, false, nil, nil)
		ec := &ExecCtx{reqCtx: ctx}
		ec.proc = testutil.NewProc(t)
		ec.ses = ses
		ses.txnCompileCtx.execCtx = ec
		for _, kase := range kases {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, kase.sql, 1)
			cvey.So(err, cvey.ShouldBeNil)

			sv, ok := stmt.(*tree.SetVar)
			cvey.So(ok, cvey.ShouldBeTrue)
			value, err := GetSimpleExprValue(ctx, sv.Assignments[0].Value, ses)
			if kase.wantErr {
				cvey.So(err, cvey.ShouldNotBeNil)
			} else {
				cvey.So(err, cvey.ShouldBeNil)
				cvey.So(value, cvey.ShouldResemble, kase.want)
			}
		}

	})
}

func TestUserInputPreparedExpressionIsExplicit(t *testing.T) {
	ordinary := &UserInput{stmt: &tree.Select{}}
	prepared := &UserInput{
		stmt:                 &tree.Select{},
		isInternalInput:      true,
		isSetExpression:      true,
		isPreparedExpression: true,
	}
	direct := &UserInput{
		stmt:            &tree.Select{},
		isInternalInput: true,
		isSetExpression: true,
	}

	require.False(t, ordinary.isPreparedExpr())
	require.True(t, prepared.isPreparedExpr())
	require.True(t, ordinary.canUsePlanCache())
	require.False(t, direct.canUsePlanCache())
	require.False(t, prepared.canUsePlanCache())
}

func TestBindSetVariableResultExprUsesPreparedModeForDecimalParam(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	stmt, err := parsers.ParseOne(
		ctx, dialect.MYSQL, "select cast(? as decimal(10, 2)) from dual", 1)
	require.NoError(t, err)
	selectStmt := stmt.(*tree.Select)
	expr := selectStmt.Select.(*tree.SelectClause).Exprs[0].Expr

	_, err = plan.BindSetVariableResultType(expr, plan.NewEmptyCompilerContext(testutil.NewPlanProcess(t)), false)
	require.ErrorContains(t, err, "only prepare statement can use ? expr")

	bound, err := plan.BindSetVariableResultType(expr, plan.NewEmptyCompilerContext(testutil.NewPlanProcess(t)), true)
	require.NoError(t, err)
	require.NotNil(t, bound)
}

func TestGetExprValue(t *testing.T) {
	ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
	catalog.SetupDefines("")
	cvey.Convey("", t, func() {
		type args struct {
			sql     string
			wantErr bool
			want    interface{}
		}

		// dec1280, _, err := types.Parse128("-9223372036854775808")
		// assert.NoError(t, err)

		// dec1281, _, err := types.Parse128("99999999999999999999999999999999999999")
		// assert.NoError(t, err)

		// dec1282, _, err := types.Parse128("-99999999999999999999999999999999999999")
		// assert.NoError(t, err)

		// dec1283, _, err := types.Parse128("9223372036854775807")
		// assert.NoError(t, err)

		kases := []args{
			{"set @@x=1", false, 1},
			{"set @@x=-1", false, -1},
			{fmt.Sprintf("set @@x=%d", math.MaxInt64), false, math.MaxInt64},
			{fmt.Sprintf("set @@x=%d", -math.MaxInt64), false, -math.MaxInt64},
			{"set @@x=true", false, true},
			{"set @@x=false", false, false},
			{"set @@x=on", false, "on"},
			{"set @@x=off", false, "off"},
			{"set @@x=abc", false, "abc"},
			{"set @@x=null", false, nil},
			{"set @@x=-null", false, nil},
			{"set @@x=-x", true, nil},
			{"set @@x=(select -t.b from t)", true, nil},
			{"set @@x=(select 1)", false, 1},
			{"set @@x=(select -1)", false, -1},
			{fmt.Sprintf("set @@x=(select %d)", math.MaxInt64), false, math.MaxInt64},
			{fmt.Sprintf("set @@x=(select %d)", -math.MaxInt64), false, -math.MaxInt64},
			{"set @@x=(select true)", false, true},
			{"set @@x=(select false)", false, false},
			{"set @@x=(select 'on')", false, "on"},
			{"set @@x=(select 'off')", false, "off"},
			{"set @@x=(select 'abc')", false, "abc"},
			{"set @@x=(select null)", false, nil},
			{"set @@x=(select -null)", false, nil},
			{"set @@x=(select true != false)", false, true},
			{"set @@x=(select true = false)", false, false},
			{"set @@x=(" +
				"select true = (" +
				"				select 1 = (select 0 + (" +
				"											select (select 1 + (select 2 - 0))" +
				"										)" +
				"							)" +
				"				)" +
				")", false, false},
			{"set @@x=(" +
				"			(select (3 < 4))" +
				" = " +
				"			(select (1 > 4))" +
				"		)", false, false},
			{"set @@x=(select 127)", false, 127},
			{"set @@x=(select -128)", false, -128},
			{"set @@x=(select -2147483648)", false, -2147483648},
			{"set @@x=(select -9223372036854775808)", false, int64(-9223372036854775808)},
			{"set @@x=(select 18446744073709551615)", false, uint64(math.MaxUint64)},
			{"set @@x=(select 1.1754943508222875e-38)", false, float32(1.1754943508222875e-38)},
			{"set @@x=(select 3.4028234663852886e+38)", false, float32(3.4028234663852886e+38)},
			{"set @@x=(select  2.2250738585072014e-308)", false, float64(2.2250738585072014e-308)},
			{"set @@x=(select  1.7976931348623157e+308)", false, float64(1.7976931348623157e+308)},
			{"set @@x=(select cast(9223372036854775807 as decimal))", false, "9999999999"},
			{"set @@x=(select cast(9223372036854775807 as decimal(38,0)))", false, "9223372036854775807"},
			{"set @@x=(select cast(99999999999999999999999999999999999999 as decimal(38,0)))", false, "99999999999999999999999999999999999999"},
			{"set @@x=(select cast(-99999999999999999999999999999999999999 as decimal(38,0)))", false, "-99999999999999999999999999999999999999"},
			{"set @@x=(select cast('{\"a\":1,\"b\":2}' as json))", false, "{\"a\": 1, \"b\": 2}"},
			{"set @@x=(select cast('00000000-0000-0000-0000-000000000000' as uuid))", false, "00000000-0000-0000-0000-000000000000"},
			{"set @@x=(select cast('00:00:00' as time))", false, "00:00:00"},
			{"set @@x=(select cast('1000-01-01 00:00:00' as datetime))", false, "1000-01-01 00:00:00"},
			{"set @@x=(select cast('1970-01-01 00:00:00' as timestamp))", false, "1970-01-01 00:00:00"},
			{"set @@x=(select 1 into outfile './test.csv')", false, 1}, //!!!NOTE: there is no file './test.csv'.
			{"set @@x=(((select true = false)))", false, false},
		}
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		db := mock_frontend.NewMockDatabase(ctrl)
		db.EXPECT().Relations(ctx).Return([]string{"t"}, nil).AnyTimes()
		db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()

		table := mock_frontend.NewMockRelation(ctrl)
		table.EXPECT().GetTableID(gomock.Any()).Return(uint64(0xABC)).AnyTimes()
		db.EXPECT().Relation(gomock.Any(), "t", nil).Return(table, moerr.NewInternalErrorNoCtx("no such table")).AnyTimes()
		defs := []engine.TableDef{
			&engine.AttributeDef{Attr: engine.Attribute{Name: "a", Type: types.T_char.ToType()}},
			&engine.AttributeDef{Attr: engine.Attribute{Name: "b", Type: types.T_int32.ToType()}},
		}

		table.EXPECT().TableDefs(gomock.Any()).Return(defs, nil).AnyTimes()
		table.EXPECT().GetEngineType().Return(engine.Disttae).AnyTimes()

		table.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(readutil.BuildEmptyRelData(), nil).AnyTimes()
		//table.EXPECT().NewReader(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, moerr.NewInvalidInputNoCtx("new reader failed")).AnyTimes()

		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(db, nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		eng.EXPECT().Nodes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

		ws := mock_frontend.NewMockWorkspace(ctrl)
		ws.EXPECT().IncrStatementID(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		ws.EXPECT().IncrSQLCount().AnyTimes()
		ws.EXPECT().GetSQLCount().AnyTimes()
		ws.EXPECT().StartStatement().AnyTimes()
		ws.EXPECT().EndStatement().AnyTimes()
		ws.EXPECT().GetSnapshotWriteOffset().Return(0).AnyTimes()
		ws.EXPECT().UpdateSnapshotWriteOffset().AnyTimes()
		ws.EXPECT().Adjust(gomock.Any()).AnyTimes()
		ws.EXPECT().CloneSnapshotWS().AnyTimes()
		ws.EXPECT().BindTxnOp(gomock.Any()).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(ws).AnyTimes()
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()

		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().GetWaitActiveCost().Return(time.Duration(0)).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv := &config.FrontendParameters{
			SessionTimeout: toml.Duration{Duration: 10 * time.Second},
		}

		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		setPu("", pu)
		ses := NewSession(ctx, "", &testMysqlWriter{}, testutil.NewProc(t).Mp())
		ses.SetDatabaseName("db")
		ec := &ExecCtx{reqCtx: ctx}
		ec.proc = testutil.NewProc(t)
		ec.ses = ses
		ses.txnCompileCtx.execCtx = ec
		for _, kase := range kases {
			fmt.Println("++++>", kase.sql)
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, kase.sql, 1)
			cvey.So(err, cvey.ShouldBeNil)

			sv, ok := stmt.(*tree.SetVar)
			cvey.So(ok, cvey.ShouldBeTrue)
			value, err := getExprValue(sv.Assignments[0].Value, ses, ec)
			if kase.wantErr {
				cvey.So(err, cvey.ShouldNotBeNil)
			} else {
				cvey.So(err, cvey.ShouldBeNil)
				switch ret := value.(type) {
				case *plan.Expr:
					if types.T(ret.GetTyp().Id) == types.T_decimal64 {
						cvey.So(ret.GetLit().GetDecimal64Val().GetA(), cvey.ShouldEqual, kase.want)
					} else if types.T(ret.GetTyp().Id) == types.T_decimal128 {
						temp := kase.want.(types.Decimal128)
						cvey.So(uint64(ret.GetLit().GetDecimal128Val().GetA()), cvey.ShouldEqual, temp.B0_63)
						cvey.So(uint64(ret.GetLit().GetDecimal128Val().GetB()), cvey.ShouldEqual, temp.B64_127)
					} else {
						panic(fmt.Sprintf("unknown expr type %v", ret.GetTyp()))
					}
				default:
					cvey.So(value, cvey.ShouldEqual, kase.want)
				}
			}
			// Evaluating a SET expression runs a synthetic SELECT.  It must
			// not leave the compiler context pointing at the closed temporary
			// execution context, because the next statement in the packet
			// reuses it for planning.
			cvey.So(ses.txnCompileCtx.execCtx, cvey.ShouldEqual, ec)
		}

		// A SET value read back from the synthetic SELECT's result is a
		// column of that result and never a binary literal, even when the
		// expression is a bare hex/bit literal or a binary user variable.
		ec.proc.SetResolveVariableIsBinFunc(ses.txnCompileCtx.ResolveVariableIsBin)
		cvey.So(setUserDefinedVarWithIsBin(ses, "bin_src", []byte("A"), "set @bin_src = 0x41", true), cvey.ShouldBeNil)
		for _, sql := range []string{
			"set @x=0x41", "set @x=X'41'", "set @x=b'01000001'", "set @x=(0x41)",
			"set @x=concat(0x41)", "set @x=(select 0x41)", "set @x=@bin_src",
		} {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
			cvey.So(err, cvey.ShouldBeNil)
			isBin := true
			value, err := getExprValue(stmt.(*tree.SetVar).Assignments[0].Value, ses, ec, &isBin)
			cvey.So(err, cvey.ShouldBeNil)
			cvey.So(value, cvey.ShouldNotBeNil)
			cvey.So(isBin, cvey.ShouldBeFalse)
		}

		// The next statement in the same packet must still be able to plan
		// through the session compiler context after SET evaluation.
		nextStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select 1", 1)
		cvey.So(err, cvey.ShouldBeNil)
		_, err = buildPlanWithPrepareMode(ctx, ses, ses.txnCompileCtx, nextStmt, false, nil, nil)
		cvey.So(err, cvey.ShouldBeNil)

	})

	cvey.Convey("", t, func() {
		type args struct {
			sql     string
			wantErr bool
			want    interface{}
		}

		// dec1, _, _ := types.Parse64("1.0")
		// dec2, _, _ := types.Parse64("-1.0")
		// dec3, _, _ := types.Parse64("-1.2345670")

		kases := []args{
			{"set @@x=1.0", false, "1.0"},
			{"set @@x=-1.0", false, "-1.0"},
			{"set @@x=-1.2345670", false, "-1.2345670"},
		}
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		db := mock_frontend.NewMockDatabase(ctrl)
		db.EXPECT().Relations(ctx).Return([]string{"t"}, nil).AnyTimes()

		table := mock_frontend.NewMockRelation(ctrl)
		db.EXPECT().Relation(ctx, "t", nil).Return(table, nil).AnyTimes()
		defs := []engine.TableDef{
			&engine.AttributeDef{Attr: engine.Attribute{Name: "a", Type: types.T_char.ToType()}},
			&engine.AttributeDef{Attr: engine.Attribute{Name: "b", Type: types.T_int32.ToType()}},
		}

		table.EXPECT().TableDefs(ctx).Return(defs, nil).AnyTimes()
		eng.EXPECT().Database(ctx, gomock.Any(), nil).Return(db, nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		eng.EXPECT().Nodes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

		ws := mock_frontend.NewMockWorkspace(ctrl)
		ws.EXPECT().IncrStatementID(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		ws.EXPECT().StartStatement().AnyTimes()
		ws.EXPECT().EndStatement().AnyTimes()
		ws.EXPECT().GetSnapshotWriteOffset().Return(0).AnyTimes()
		ws.EXPECT().UpdateSnapshotWriteOffset().AnyTimes()
		ws.EXPECT().Adjust(uint64(0)).AnyTimes()
		ws.EXPECT().IncrSQLCount().AnyTimes()
		ws.EXPECT().GetSQLCount().AnyTimes()
		ws.EXPECT().CloneSnapshotWS().AnyTimes()
		ws.EXPECT().BindTxnOp(gomock.Any()).AnyTimes()

		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(ws).AnyTimes()
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()

		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().GetWaitActiveCost().Return(time.Duration(0)).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		sv := &config.FrontendParameters{
			SessionTimeout: toml.Duration{Duration: 5 * time.Minute},
		}

		pu := config.NewParameterUnit(sv, eng, txnClient, nil)
		setPu("", pu)
		ses := NewSession(ctx, "", &testMysqlWriter{}, testutil.NewProc(t).Mp())
		ec := &ExecCtx{reqCtx: ctx}
		ec.reqCtx = ctx
		ses.txnCompileCtx.execCtx = ec
		for _, kase := range kases {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, kase.sql, 1)
			cvey.So(err, cvey.ShouldBeNil)

			sv, ok := stmt.(*tree.SetVar)
			cvey.So(ok, cvey.ShouldBeTrue)
			value, err := getExprValue(sv.Assignments[0].Value, ses, ec)
			if kase.wantErr {
				cvey.So(err, cvey.ShouldNotBeNil)
			} else {
				cvey.So(err, cvey.ShouldBeNil)
				cvey.So(value, cvey.ShouldResemble, kase.want)
			}
		}

	})
}

var _ error = &testError{}

type testError struct {
	s string
}

func (t testError) Error() string {
	return t.s
}

func TestRewriteError(t *testing.T) {
	type args struct {
		err      error
		username string
	}

	tests := []struct {
		name  string
		args  args
		want  uint16
		want1 string
		want2 string
	}{
		{
			name:  "deadlock retains MySQL retry identity",
			args:  args{err: moerr.NewDeadLockDetectedNoCtx()},
			want:  1213,
			want1: "40001",
			want2: "deadlock detected",
		},
		{
			name: "t1",
			args: args{
				err: &testError{s: "non moerr"},
			},
			want:  moerr.ER_INTERNAL_ERROR,
			want1: "HY000",
			want2: "non moerr",
		},
		{
			name:  "t2",
			args:  args{},
			want:  moerr.ER_INTERNAL_ERROR,
			want1: "",
			want2: "",
		},
		{
			name: "t3",
			args: args{
				err:      moerr.NewInternalErrorNoCtx("check password failed"),
				username: "abc",
			},
			want:  moerr.ER_ACCESS_DENIED_ERROR,
			want1: "28000",
			want2: "Access denied for user abc. internal error: check password failed",
		},
		{
			name: "t4",
			args: args{
				err:      moerr.NewInternalErrorNoCtx("suspended"),
				username: "abc",
			},
			want:  moerr.ER_ACCESS_DENIED_ERROR,
			want1: "28000",
			want2: "Access denied for user abc. internal error: suspended",
		},
		{
			name: "t5",
			args: args{
				err:      moerr.NewInternalErrorNoCtx("suspended"),
				username: "abc",
			},
			want:  moerr.ER_ACCESS_DENIED_ERROR,
			want1: "28000",
			want2: "Access denied for user abc. internal error: suspended",
		},
		{
			name: "t6",
			args: args{
				err:      moerr.NewInternalErrorNoCtx("source address     is not authorized"),
				username: "abc",
			},
			want:  moerr.ER_ACCESS_DENIED_ERROR,
			want1: "28000",
			want2: "Access denied for user abc. internal error: source address     is not authorized",
		},
		{
			name: "t7",
			args: args{
				err:      moerr.NewInternalErrorNoCtx("xxxx"),
				username: "abc",
			},
			want:  moerr.ErrInternal,
			want1: "HY000",
			want2: "internal error: xxxx",
		},
		{
			name: "canonical catalog rejection",
			args: args{
				err:      markAuthenticationRejected(moerr.NewInternalErrorNoCtx("there is no user dump")),
				username: "tenant:dump",
			},
			want:  moerr.ER_ACCESS_DENIED_ERROR,
			want1: "28000",
			want2: "Access denied for user tenant:dump. internal error: there is no user dump",
		},
		{
			name: "t8",
			args: args{
				err:      moerr.NewBadDBNoCtx("yyy"),
				username: "abc",
			},
			want: moerr.ER_BAD_DB_ERROR,
			// MySQL pairs ER_BAD_DB_ERROR with SQLSTATE 42000
			want1: "42000",
			want2: "Unknown database yyy",
		},
		{
			name:  "wrapped warning is not a client error code",
			args:  args{err: fmt.Errorf("login: %w", moerr.NewWarn(context.Background(), "notice"))},
			want:  moerr.ER_INTERNAL_ERROR,
			want1: "HY000",
			want2: "login: warning: notice",
		},
		{
			name: "wrapped stream closed retains 20503",
			args: args{
				err:      fmt.Errorf("barrier failed: %w", moerr.NewStreamClosedNoCtx()),
				username: "abc",
			},
			want:  moerr.ErrStreamClosed,
			want1: "HY000",
			want2: "barrier failed: rpc stream closed",
		},
		{
			name: "joined stream closed retains 20503",
			args: args{
				err:      errors.Join(context.DeadlineExceeded, moerr.NewStreamClosedNoCtx()),
				username: "abc",
			},
			want:  moerr.ErrStreamClosed,
			want1: "HY000",
			want2: errors.Join(context.DeadlineExceeded, moerr.NewStreamClosedNoCtx()).Error(),
		},
		{
			name: "wrapped bad db retains 1049",
			args: args{
				err:      fmt.Errorf("login db: %w", moerr.NewBadDBNoCtx("missing")),
				username: "abc",
			},
			want:  moerr.ER_BAD_DB_ERROR,
			want1: "42000",
			want2: "login db: Unknown database missing",
		},
		{
			name: "pre-auth unavailable stream closed preserves 20503",
			args: args{
				err:      markAuthenticationPreAuthUnavailable(context.Background(), moerr.NewStreamClosedNoCtx()),
				username: "abc",
			},
			want:  moerr.ErrStreamClosed,
			want1: "HY000",
			want2: "rpc stream closed",
		},
		{
			name: "pre-auth unavailable deadline maps to 20506",
			args: args{
				err:      markAuthenticationPreAuthUnavailable(context.Background(), context.DeadlineExceeded),
				username: "abc",
			},
			want:  moerr.ErrServiceUnavailable,
			want1: "HY000",
			want2: context.DeadlineExceeded.Error(),
		},
		{
			name: "pre-auth unavailable with suspended substring is not misclassified as 1045",
			args: args{
				err:      markAuthenticationPreAuthUnavailable(context.Background(), moerr.NewInternalErrorNoCtx("upstream transport suspended")),
				username: "abc",
			},
			want:  moerr.ErrInternal,
			want1: "HY000",
			want2: "internal error: upstream transport suspended",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, got1, got2 := RewriteError(tt.args.err, tt.args.username)
			assert.Equalf(t, tt.want, got, "RewriteError(%v, %v)", tt.args.err, tt.args.username)
			assert.Equalf(t, tt.want1, got1, "RewriteError(%v, %v)", tt.args.err, tt.args.username)
			assert.Equalf(t, tt.want2, got2, "RewriteError(%v, %v)", tt.args.err, tt.args.username)
		})
	}
}

func Test_makeExecuteSql(t *testing.T) {
	type args struct {
		ses  *Session
		stmt tree.Statement
	}

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	txnClient := mock_frontend.NewMockTxnClient(ctrl)

	sv := &config.FrontendParameters{
		SessionTimeout: toml.Duration{Duration: 5 * time.Minute},
	}
	ctx := context.TODO()
	pu := config.NewParameterUnit(sv, eng, txnClient, nil)
	setPu("", pu)
	ses1 := NewSession(ctx, "", &testMysqlWriter{}, testutil.NewProc(t).Mp())

	ses1.SetUserDefinedVar("var2", "val2", "set var2 = val2")
	ses1.SetUserDefinedVar("var3", "val3", "set var3 = val3")
	ses1.SetPrepareStmt(ctx, "st2", &PrepareStmt{
		Name: "st2",
		Sql:  "prepare st2 select * from t where a = ?",
	})
	ses1.SetPrepareStmt(ctx, "st3", &PrepareStmt{
		Name: "st3",
		Sql:  "prepare st3 select * from t where a = ? and b = ?",
	})

	mp, err := mpool.NewMPool("ut_pool", 0, mpool.NoFixed)
	if err != nil {
		assert.NoError(t, err)
	}
	defer mpool.DeleteMPool(mp)

	testProc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	params1 := vector.NewVec(types.T_text.ToType(), mp)
	defer params1.Free(testProc.GetMPool())
	for i := 0; i < 3; i++ {
		err = vector.AppendBytes(params1, []byte{}, false, testProc.GetMPool())
		assert.NoError(t, err)
	}

	util.SetAnyToStringVector(testProc, "aVal", params1, 0)
	util.SetAnyToStringVector(testProc, "NULL", params1, 1)
	util.SetAnyToStringVector(testProc, "bVal", params1, 2)

	ses1.SetPrepareStmt(ctx, "st4", &PrepareStmt{
		Name:     "st4",
		Sql:      "prepare st4 select * from t where a = ? and b = ?",
		params:   params1,
		paramsMP: mp,
	})

	ses1.SetPrepareStmt(ctx, "st5", nil)

	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "t1",
			args: args{},
			want: "",
		},
		{
			name: "t2",
			args: args{
				ses:  &Session{},
				stmt: &tree.SetVar{},
			},
			want: "",
		},
		{
			name: "t3",
			args: args{
				ses: ses1,
				stmt: &tree.Execute{
					Name: "st1",
				},
			},
			want: "",
		},
		{
			name: "t4-no variables - no params",
			args: args{
				ses: ses1,
				stmt: &tree.Execute{
					Name: "st2",
				},
			},
			want: "prepare st2 select * from t where a = ? ;",
		},
		{
			name: "t5 - variables",
			args: args{
				ses: ses1,
				stmt: &tree.Execute{
					Name: "st3",
					Variables: []*tree.VarExpr{
						{
							Name: "var2",
						},
						{
							Name: "var-none",
						},
						{
							Name: "var3",
						},
					},
				},
			},
			want: "prepare st3 select * from t where a = ? and b = ? ; set var2 = val2 ;  ; set var3 = val3",
		},
		{
			name: "t6 - params",
			args: args{
				ses: ses1,
				stmt: &tree.Execute{
					Name: "st4",
				},
			},
			want: "prepare st4 select * from t where a = ? and b = ? ; aVal ; NULL ; bVal",
		},
		{
			name: "t7 - params is nil",
			args: args{
				ses: ses1,
				stmt: &tree.Execute{
					Name: "st5",
				},
			},
			want: "",
		},
	}
	require.NoError(t, ses1.SetPrepareStmt(ctx, "empty_sql", &PrepareStmt{Name: "empty_sql"}))
	// Independent oracle: complete known diagnostic followed by a valid prefix.
	abbreviate := func(full string, limit int) string {
		if limit == 0 || limit < -1 {
			return ""
		}
		if limit == -1 || len(full) <= limit {
			return full
		}
		end := limit
		for !utf8.ValidString(full[:end]) {
			end--
		}
		return full[:end] + "..."
	}
	limits := func(full string) []int {
		result := []int{-2, -1}
		for limit := 0; limit <= len(full)+1; limit++ {
			result = append(result, limit)
		}
		return result
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const env = "execute test"
			full := env
			if tt.want != "" {
				full += " // " + tt.want
				if strings.HasSuffix(tt.want, " ;") {
					full += " "
				}
			}
			for _, limit := range limits(full) {
				got := makeExecuteSql(ctx, tt.args.ses, tt.args.stmt, false, "", env, limit)
				require.Equal(t, abbreviate(full, limit), got, "limit=%d", limit)
			}
		})
	}
	for _, env := range []string{"", "你😀"} {
		full := env + " //  ; "
		for _, limit := range limits(full) {
			require.Equal(t, abbreviate(full, limit), makeExecuteSql(ctx, ses1, &tree.Select{}, true, "empty_sql", env, limit))
		}
	}
	t.Run("malformed EXECUTE USING text", func(t *testing.T) {
		const rawSQL = "select /* \xff */ ?"
		const rawVariable = "set @value = '你\xe4\xbd'"
		require.NoError(t, ses1.SetPrepareStmt(ctx, "malformed_sql", &PrepareStmt{Name: "malformed_sql", Sql: rawSQL}))
		ses1.SetUserDefinedVar("malformed_value", "unused", rawVariable)
		stmt := &tree.Execute{Name: "malformed_sql", Variables: []*tree.VarExpr{{Name: "malformed_value"}}}
		const full = "execute ? // select /* ? */ ? ; set @value = '你??'"
		for _, limit := range limits(full) {
			got := makeExecuteSql(ctx, ses1, stmt, false, "", "execute \xff", limit)
			require.Equal(t, abbreviate(full, limit), got, "limit=%d", limit)
			require.True(t, utf8.ValidString(got))
		}
		prepared, err := ses1.GetPrepareStmt(ctx, "malformed_sql")
		require.NoError(t, err)
		require.Equal(t, rawSQL, prepared.Sql)
		value, err := ses1.GetUserDefinedVar("malformed_value")
		require.NoError(t, err)
		require.Equal(t, rawVariable, value.Sql)
	})

	for _, tc := range []struct{ name, value, want string }{
		{"binary", "\xff\xfe", "x'fffe'"},
		{"partial two", "\xc2", "x'c2'"},
		{"partial three", "\xe4\xbd", "x'e4bd'"},
		{"partial four", "\xf0\x9f\x98", "x'f09f98'"},
		{"invalid last", "你😀\xff", "x'e4bda0f09f9880ff'"},
		{"NUL", "a\x00b", "x'610062'"},
		{"control", "\x01\x1b\x7f", "x'011b7f'"},
		{"text", "你😀�", "你😀�"},
		{"whitespace and punctuation", "'\\\t\n\r", "'\\\t\n\r"},
		{"numeric", "-123.5", "-123.5"},
		{"empty", "", ""},
		{"text NULL", "NULL", "NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := vector.NewVec(types.T_text.ToType(), mp)
			prepared := &PrepareStmt{Name: "binary_diagnostic", Sql: "select ?, ?, ?", params: params, paramsMP: mp}
			t.Cleanup(func() { prepared.params = nil; params.Free(mp) })
			for _, value := range []string{tc.value, "", "42"} {
				require.NoError(t, vector.AppendBytes(params, []byte(value), false, mp))
			}
			params.GetNulls().Add(1)
			require.NoError(t, ses1.SetPrepareStmt(ctx, prepared.Name, prepared))
			full := "execute binary_diagnostic // select ?, ?, ? ; " + tc.want + " ; NULL ; 42"
			for _, limit := range limits(full) {
				got := makeExecuteSql(ctx, ses1, &tree.Select{}, true, prepared.Name, "execute binary_diagnostic", limit)
				require.Equal(t, abbreviate(full, limit), got, "limit=%d", limit)
				require.True(t, utf8.ValidString(got))
			}
			require.Equal(t, tc.value, params.GetStringAt(0))
			require.True(t, params.GetNulls().Contains(1))
			require.Equal(t, "42", params.GetStringAt(2))
			if strings.HasPrefix(tc.want, "x'") {
				decoded, err := hex.DecodeString(tc.want[2 : len(tc.want)-1])
				require.NoError(t, err)
				require.Equal(t, []byte(tc.value), decoded)
			} else {
				var retained bool
				allocs := testing.AllocsPerRun(10, func() { retained = isTextExecuteParam(tc.value) })
				require.True(t, retained)
				require.Zero(t, allocs)
			}
		})
	}

}

func Test_getVariableValue(t *testing.T) {
	type args struct {
		varDefault interface{}
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{name: "0.1", args: args{varDefault: 0.1}, want: "0.100000"},
		{name: "0.000001", args: args{varDefault: 0.000001}, want: "0.000001"},
		{name: "0.0000009", args: args{varDefault: 0.0000009}, want: "9.000000e-07"},
		{name: "7.43e-14", args: args{varDefault: 7.43e-14}, want: "7.430000e-14"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getVariableValue(tt.args.varDefault)
			assert.Equalf(t, tt.want, got, "getVariableValue(%v)", tt.args.varDefault)
		})
	}
}

var _ error = &testErr{}

type testErr struct {
}

func (t testErr) Error() string {
	return "test"
}

func Test_isErrorRollbackWholeTxn(t *testing.T) {
	assert.Equal(t, false, isErrorRollbackWholeTxn(nil))
	assert.Equal(t, false, isErrorRollbackWholeTxn(&testError{}))
	// MySQL's default (innodb_rollback_on_timeout=OFF) scopes an expired lock
	// wait to the failing statement only; the transaction stays open, so the
	// local and remote lock-wait-timeout codes are NOT whole-transaction fatal.
	assert.Equal(t, false, isErrorRollbackWholeTxn(moerr.NewLockWaitTimeoutNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewRetryForCNRollingRestart()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewDeadLockDetectedNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewLockTableBindChangedNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewLockTableNotFoundNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewDeadlockCheckBusyNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewLockConflictNoCtx()))
	assert.Equal(t, false, isErrorRollbackWholeTxn(moerr.NewRemoteLockWaitTimeoutNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewTxnUnknown(context.Background(), "test")))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewBackendClosedNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewNoAvailableBackendNoCtx()))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewBackendCannotConnectNoCtx("test")))
	assert.Equal(t, true, isErrorRollbackWholeTxn(moerr.NewTxnWriteConflictNoCtx("test")))
}

func TestNewErrorRollbackWholeTxnCoversEveryCode(t *testing.T) {
	for code := range errCodeRollbackWholeTxn {
		err := newErrorRollbackWholeTxn(code)
		require.True(t, isErrorRollbackWholeTxn(err), "error code %d", code)
		moErr, ok := err.(*moerr.Error)
		require.True(t, ok, "error code %d returned %T", code, err)
		require.Equal(t, code, moErr.ErrorCode())
	}
}

func TestUserInput_getSqlSourceType(t *testing.T) {
	type fields struct {
		sql           string
		stmt          tree.Statement
		sqlSourceType []string
	}
	type args struct {
		i int
	}
	tests := []struct {
		name   string
		fields fields
		args   args
		want   string
	}{
		{
			name: "t1",
			fields: fields{
				sql:           "select * from t1",
				sqlSourceType: nil,
			},
			args: args{
				i: 0,
			},
			want: "external_sql",
		},
		{
			name: "t2",
			fields: fields{
				sql:           "select * from t1",
				sqlSourceType: nil,
			},
			args: args{
				i: 1,
			},
			want: "external_sql",
		},
		{
			name: "t3",
			fields: fields{
				sql: "select * from t1",
				sqlSourceType: []string{
					"a",
					"b",
					"c",
				},
			},
			args: args{
				i: 2,
			},
			want: "c",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ui := &UserInput{
				sql:           tt.fields.sql,
				stmt:          tt.fields.stmt,
				sqlSourceType: tt.fields.sqlSourceType,
			}
			assert.Equalf(t, tt.want, ui.getSqlSourceType(tt.args.i), "getSqlSourceType(%v)", tt.args.i)
		})
	}
}

func TestTopsort(t *testing.T) {
	cvey.Convey("create graph", t, func() {
		g := toposort{next: make(map[string][]string)}
		g.addVertex("0")
		g.addVertex("1")
		g.addVertex("2")
		g.addVertex("3")
		g.addVertex("4")
		g.addVertex("5")
		g.addEdge("0", "2")
		g.addEdge("1", "2")
		g.addEdge("2", "3")
		g.addEdge("3", "4")
		g.addEdge("3", "5")

		ans, err := g.sort()
		cvey.So(err, cvey.ShouldBeNil)

		sort.StringSlice(ans[:2]).Sort()
		cvey.So(ans[:2], cvey.ShouldResemble, []string{"0", "1"})
		cvey.So(ans[2], cvey.ShouldResemble, "2")
		cvey.So(ans[3], cvey.ShouldResemble, "3")
		sort.StringSlice(ans[4:]).Sort()
		cvey.So(ans[4:], cvey.ShouldResemble, []string{"4", "5"})
	})

	cvey.Convey("create graph", t, func() {
		g := toposort{next: make(map[string][]string)}
		g.addVertex("0")
		g.addVertex("1")
		g.addVertex("2")

		// can be in any order
		_, err := g.sort()
		cvey.So(err, cvey.ShouldBeNil)
	})

	cvey.Convey("create graph", t, func() {
		g := toposort{next: make(map[string][]string)}
		g.addVertex("0")
		g.addVertex("1")
		g.addVertex("2")
		g.addEdge("0", "1")
		g.addEdge("1", "2")
		g.addEdge("2", "0")

		// has a cycle
		_, err := g.sort()
		cvey.So(err, cvey.ShouldNotBeNil)
	})
}

func TestNormalizeViewDependencyKeyForRestoreTopology(t *testing.T) {
	snapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 7},
	}
	key, err := plan.FormatViewDependencyKey(
		"db",
		"source_view",
		snapshot,
	)
	require.NoError(t, err)

	normalized, err := normalizeViewDependencyKey(key)
	require.NoError(t, err)
	require.Equal(t, genKey("db", "source_view"), normalized)

	ordinary := genKey("db", "view@snapshot=x")
	normalized, err = normalizeViewDependencyKey(ordinary)
	require.NoError(t, err)
	require.Equal(t, ordinary, normalized)

	key, err = plan.FormatViewDependencyKey("db#part", "view#part", nil)
	require.NoError(t, err)
	normalized, err = normalizeViewDependencyKey(key)
	require.NoError(t, err)
	require.Equal(t, genKey("db#part", "view#part"), normalized)
}

func TestFrontendTextWireResultColumns(t *testing.T) {
	for _, wireType := range []defines.MysqlType{
		defines.MYSQL_TYPE_TINY_BLOB, defines.MYSQL_TYPE_BLOB,
		defines.MYSQL_TYPE_MEDIUM_BLOB, defines.MYSQL_TYPE_LONG_BLOB,
	} {
		column := &MysqlColumn{}
		column.SetName("text_result")
		column.SetColumnType(wireType)
		column.SetCharset(charsetVarchar)
		result, columnTypes, names, err := mysqlColDef2PlanResultColDef([]Column{column})
		require.NoError(t, err)
		require.Equal(t, int32(types.T_text), result.ResultCols[0].Typ.Id)
		require.Equal(t, types.T_text, columnTypes[0].Oid)
		require.Equal(t, []string{"text_result"}, names)
		require.Equal(t, wireType, column.ColumnType(), "conversion must not mutate wire metadata")

		column.SetCharset(charsetBinary)
		result, columnTypes, _, err = mysqlColDef2PlanResultColDef([]Column{column})
		require.NoError(t, err)
		require.Equal(t, int32(types.T_blob), result.ResultCols[0].Typ.Id)
		require.Equal(t, types.T_blob, columnTypes[0].Oid)
		require.Equal(t, wireType, column.ColumnType())
	}
}

func Test_mysqlColDef2PlanResultColDefSavedDiff(t *testing.T) {
	for _, typ := range []types.Type{
		types.T_json.ToType(), types.New(types.T_bit, 9, 0), types.T_bit.ToType(),
		types.T_blob.ToType(), types.New(types.T_blob, types.MaxTinyTextLen, 0),
		types.New(types.T_blob, types.MaxStringSize, 0), types.New(types.T_blob, types.MaxMediumTextLen, 0),
		types.New(types.T_blob, types.MaxLongTextLen, 0),
	} {
		t.Run(fmt.Sprintf("%s(%d)", typ.Oid, typ.Width), func(t *testing.T) {
			col := new(MysqlColumn)
			require.NoError(t, setMysqlColumnTypeInfo(context.Background(), typ, col))
			defs, typs, _, err := mysqlColDef2PlanResultColDef([]Column{col})
			require.NoError(t, err)
			require.Equal(t, typ.Oid, typs[0].Oid)
			require.Equal(t, typ.Width, typs[0].Width)
			require.Equal(t, int32(typ.Oid), defs.ResultCols[0].Typ.Id)
			require.Equal(t, typ.Width, defs.ResultCols[0].Typ.Width)
		})
	}
	for _, width := range []uint32{0, types.MaxBitLen + 1} {
		col := new(MysqlColumn)
		col.SetColumnType(defines.MYSQL_TYPE_BIT)
		col.SetLength(width)
		_, _, _, err := mysqlColDef2PlanResultColDef([]Column{col})
		require.Error(t, err)
	}
}

func Test_convertRowsIntoBatchSavedDiff(t *testing.T) {
	pool := mpool.MustNewZero()
	defer mpool.DeleteMPool(pool)
	cols := make([]Column, 0, 3)
	for _, typ := range []types.Type{types.T_json.ToType(), types.T_bit.ToType(), types.T_blob.ToType()} {
		col := new(MysqlColumn)
		require.NoError(t, setMysqlColumnTypeInfo(context.Background(), typ, col))
		cols = append(cols, col)
	}
	doc, err := types.ParseStringToByteJson(`{"a":[1,true,null,"中文"]}`)
	require.NoError(t, err)
	raw := []byte{0, 0xff, 0x80, 0}
	rows := [][]any{
		{doc, uint64(math.MaxUint64), raw},
		{nil, nil, nil},
		{[]byte("null"), uint64(0), []byte{}},
		{`"text"`, uint64(1), "bytes"},
	}
	data, _, err := convertRowsIntoBatch(pool, cols, rows)
	require.NoError(t, err)
	defer data.Clean(pool)
	for i, typ := range []types.T{types.T_json, types.T_bit, types.T_blob} {
		v := data.Vecs[i]
		require.Equal(t, typ, v.GetType().Oid)
		for j := range rows {
			require.Equal(t, j == 1, v.GetNulls().Contains(uint64(j)))
		}
	}
	require.Equal(t, doc, types.DecodeJson(data.Vecs[0].GetBytesAt(0)))
	require.Equal(t, "null", types.DecodeJson(data.Vecs[0].GetBytesAt(2)).String())
	require.Equal(t, `"text"`, types.DecodeJson(data.Vecs[0].GetBytesAt(3)).String())
	require.Equal(t, uint64(math.MaxUint64), vector.GetFixedAtNoTypeCheck[uint64](data.Vecs[1], 0))
	require.Zero(t, vector.GetFixedAtNoTypeCheck[uint64](data.Vecs[1], 2))
	require.Equal(t, raw, data.Vecs[2].GetBytesAt(0))
	require.Empty(t, data.Vecs[2].GetBytesAt(2))
	require.Equal(t, []byte("bytes"), data.Vecs[2].GetBytesAt(3))
}

func Test_convertRowsIntoBatchSavedDiffErrors(t *testing.T) {
	pool := mpool.MustNewZero()
	defer mpool.DeleteMPool(pool)
	for _, tc := range []struct {
		typ types.Type
		bad any
	}{
		{types.T_json.ToType(), []byte("{")},
		{types.T_json.ToType(), true},
		{types.New(types.T_bit, 9, 0), uint64(512)},
		{types.T_bit.ToType(), int64(-1)},
		{types.T_blob.ToType(), 42},
	} {
		col := new(MysqlColumn)
		require.NoError(t, setMysqlColumnTypeInfo(context.Background(), tc.typ, col))
		before := pool.CurrNB()
		data, defs, err := convertRowsIntoBatch(pool, []Column{col}, [][]any{{nil}, {tc.bad}})
		require.Error(t, err)
		require.Nil(t, data)
		require.Nil(t, defs)
		require.Equal(t, before, pool.CurrNB())
	}
}

func Test_convertRowsIntoBatch(t *testing.T) {
	colMysqlTyps := []defines.MysqlType{
		defines.MYSQL_TYPE_VAR_STRING,
		defines.MYSQL_TYPE_LONG,
		defines.MYSQL_TYPE_LONGLONG,
		defines.MYSQL_TYPE_DOUBLE,
		defines.MYSQL_TYPE_FLOAT,
		defines.MYSQL_TYPE_DATE,
		defines.MYSQL_TYPE_TIME,
		defines.MYSQL_TYPE_DATETIME,
		defines.MYSQL_TYPE_TIMESTAMP,
		defines.MYSQL_TYPE_ENUM,
		defines.MYSQL_TYPE_TINY,
		defines.MYSQL_TYPE_SHORT,
		defines.MYSQL_TYPE_YEAR,
		defines.MYSQL_TYPE_VARCHAR,
		defines.MYSQL_TYPE_TEXT,
	}
	colNames := make([]string, len(colMysqlTyps))
	mrs := &MysqlResultSet{}
	cnt := 5
	for colIdx, mysqlTyp := range colMysqlTyps {
		col := new(MysqlColumn)
		col.SetColumnType(mysqlTyp)
		col.SetName(colNames[colIdx])
		mrs.AddColumn(col)
	}

	for i := 0; i < cnt; i++ {
		row := make([]any, len(mrs.Columns))
		mrs.AddRow(row)
		for j := 0; j < len(mrs.Columns); j++ {
			switch mrs.Columns[j].ColumnType() {
			case defines.MYSQL_TYPE_VARCHAR:
				row[j] = "def"
			case defines.MYSQL_TYPE_VAR_STRING:
				row[j] = "abc"
			case defines.MYSQL_TYPE_SHORT:
				row[j] = int16(math.MaxInt16)
			case defines.MYSQL_TYPE_YEAR:
				row[j] = types.MoYear(2024)
			case defines.MYSQL_TYPE_LONG:
				row[j] = int32(math.MaxInt32)
			case defines.MYSQL_TYPE_LONGLONG:
				row[j] = int64(math.MaxInt64)
			case defines.MYSQL_TYPE_DOUBLE:
				row[j] = float64(math.MaxFloat64)
			case defines.MYSQL_TYPE_FLOAT:
				row[j] = float32(math.MaxFloat32)
			case defines.MYSQL_TYPE_DATE:
				row[j] = types.Date(0)
			case defines.MYSQL_TYPE_TIME:
				row[j] = types.Time(0)
			case defines.MYSQL_TYPE_DATETIME:
				row[j] = types.Datetime(0)
			case defines.MYSQL_TYPE_TIMESTAMP:
				row[j] = types.Timestamp(0)
			case defines.MYSQL_TYPE_ENUM:
				row[j] = types.Enum(1)
			case defines.MYSQL_TYPE_TEXT:
				if j%2 == 0 {
					row[j] = "abc"
				} else {
					row[j] = int16(math.MaxInt16)
				}
			case defines.MYSQL_TYPE_TINY:
				row[j] = int8(math.MaxInt8)

			default:
				assert.True(t, false)
			}
		}
	}

	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)
	data, pColDefs, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
	assert.NoError(t, err)
	assert.Equal(t, len(mrs.Columns), len(pColDefs.ResultCols))
	assert.NotNil(t, data)
	assert.Equal(t, len(data.Vecs), len(mrs.Columns))

	ses := &Session{}
	ses.SetTimeZone(time.UTC)
	for i := 0; i < cnt; i++ {
		row := make([]any, len(data.Vecs))
		for j := 0; j < len(data.Vecs); j++ {
			err = extractRowFromVector(context.TODO(), ses, data.Vecs[j], j, row, i, false)
			assert.NoError(t, err)
			switch data.Vecs[j].GetType().Oid {
			case types.T_varchar:
				row[j] = string(row[j].([]uint8))
			case types.T_date:
				assert.Equal(t, mrs.Data[i][j].(types.Date), row[j])
				continue
			case types.T_time:
				assert.Equal(t, mrs.Data[i][j].(types.Time).String(), row[j])
				continue
			case types.T_datetime:
				assert.Equal(t, mrs.Data[i][j].(types.Datetime).String(), row[j])
				continue
			case types.T_timestamp:
				assert.Equal(t, mrs.Data[i][j].(types.Timestamp).String2(time.UTC, 0), row[j])
				continue
			case types.T_enum:
				assert.Equal(t, mrs.Data[i][j].(types.Enum), row[j])
				continue
			case types.T_year:
				assert.Equal(t, mrs.Data[i][j].(types.MoYear), row[j])
				continue
			case types.T_text:
				if j%2 == 0 {
					row[j] = string(row[j].([]uint8))
				} else {
					row[j] = int16(math.MaxInt16)
				}
			}
			assert.Equal(t, mrs.Data[i][j], row[j])
		}

	}
}

func TestGetValueFromVectorPreservesTemporalScale(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)

	clock, err := types.ParseTime("00:00:02.654321", 6)
	require.NoError(t, err)
	datetime, err := types.ParseDatetime("2024-01-02 03:04:05.654321", 6)
	require.NoError(t, err)

	for _, tc := range []struct {
		name  string
		typ   types.Type
		value any
		want  string
	}{
		{name: "time", typ: types.T_time.ToTypeWithScale(6), value: clock, want: clock.String2(6)},
		{name: "datetime", typ: types.New(types.T_datetime, 0, 6), value: datetime, want: datetime.String2(6)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vec := vector.NewVec(tc.typ, mp)
			t.Cleanup(func() { vec.Free(mp) })
			switch value := tc.value.(type) {
			case types.Time:
				require.NoError(t, vector.AppendFixed[types.Time](vec, value, false, mp))
			case types.Datetime:
				require.NoError(t, vector.AppendFixed[types.Datetime](vec, value, false, mp))
			}
			got, err := getValueFromVector(context.Background(), vec, nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func Test_convertRowsIntoBatchDecimal(t *testing.T) {
	cases := []struct {
		name      string
		mysqlType defines.MysqlType
		length    uint32
		signed    bool
		width     int32
		scale     int32
		value     any
		oid       types.T
		want      string
	}{
		{
			name:      "signed decimal64 max precision string",
			mysqlType: defines.MYSQL_TYPE_DECIMAL,
			length:    20,
			signed:    true,
			width:     18,
			scale:     2,
			value:     "15.00",
			oid:       types.T_decimal64,
			want:      "15.00",
		},
		{
			name:      "signed newdecimal decimal128 bytes",
			mysqlType: defines.MYSQL_TYPE_NEWDECIMAL,
			length:    22,
			signed:    true,
			width:     20,
			scale:     3,
			value:     []byte("12345678901234567.125"),
			oid:       types.T_decimal128,
			want:      "12345678901234567.125",
		},
		{
			name:      "signed decimal256 string",
			mysqlType: defines.MYSQL_TYPE_DECIMAL,
			length:    52,
			signed:    true,
			width:     50,
			scale:     4,
			value:     "1234567890123456789012345678901234567890.1234",
			oid:       types.T_decimal256,
			want:      "1234567890123456789012345678901234567890.1234",
		},
		{
			name:      "signed scale zero decimal128 from mysql display length",
			mysqlType: defines.MYSQL_TYPE_NEWDECIMAL,
			length:    20,
			signed:    true,
			width:     19,
			scale:     0,
			value:     "1234567890123456789",
			oid:       types.T_decimal128,
			want:      "1234567890123456789",
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			mrs := &MysqlResultSet{}
			col := new(MysqlColumn)
			col.SetName("d")
			col.SetColumnType(tt.mysqlType)
			col.SetSigned(tt.signed)
			col.SetLength(tt.length)
			col.SetDecimal(tt.scale)
			mrs.AddColumn(col)
			mrs.AddRow([]any{tt.value})
			mrs.AddRow([]any{nil})

			pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
			require.NoError(t, err)
			data, pColDefs, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
			require.NoError(t, err)
			require.NotNil(t, data)
			defer data.Clean(pool)

			require.Len(t, pColDefs.ResultCols, 1)
			require.Equal(t, int32(tt.oid), pColDefs.ResultCols[0].Typ.Id)
			require.Equal(t, tt.width, pColDefs.ResultCols[0].Typ.Width)
			require.Equal(t, tt.scale, pColDefs.ResultCols[0].Typ.Scale)
			require.Equal(t, tt.oid, data.Vecs[0].GetType().Oid)
			require.Equal(t, tt.width, data.Vecs[0].GetType().Width)
			require.Equal(t, tt.scale, data.Vecs[0].GetType().Scale)
			require.True(t, data.Vecs[0].GetNulls().Contains(1))

			switch tt.oid {
			case types.T_decimal64:
				got := vector.GetFixedAtNoTypeCheck[types.Decimal64](data.Vecs[0], 0)
				require.Equal(t, tt.want, got.Format(tt.scale))
			case types.T_decimal128:
				got := vector.GetFixedAtNoTypeCheck[types.Decimal128](data.Vecs[0], 0)
				require.Equal(t, tt.want, got.Format(tt.scale))
			case types.T_decimal256:
				got := vector.GetFixedAtNoTypeCheck[types.Decimal256](data.Vecs[0], 0)
				require.Equal(t, tt.want, got.Format(tt.scale))
			default:
				t.Fatalf("unexpected decimal type %s", tt.oid)
			}
		})
	}
}

func Test_decimalRowValueHelpers(t *testing.T) {
	typ64 := types.New(types.T_decimal64, 10, 2)
	dec64, err := types.ParseDecimal64("12.34", typ64.Width, typ64.Scale)
	require.NoError(t, err)
	got64, err := getDecimal64FromRowValue(dec64, typ64)
	require.NoError(t, err)
	require.Equal(t, dec64, got64)
	got64, err = getDecimal64FromRowValue([]byte("56.78"), typ64)
	require.NoError(t, err)
	require.Equal(t, "56.78", got64.Format(typ64.Scale))
	_, err = getDecimal64FromRowValue("invalid", typ64)
	require.Error(t, err)
	_, err = getDecimal64FromRowValue(int64(1), typ64)
	require.Error(t, err)

	typ128 := types.New(types.T_decimal128, 20, 3)
	dec128, err := types.ParseDecimal128("12345678901234567.125", typ128.Width, typ128.Scale)
	require.NoError(t, err)
	got128, err := getDecimal128FromRowValue(dec128, typ128)
	require.NoError(t, err)
	require.Equal(t, dec128, got128)
	got128, err = getDecimal128FromRowValue("12345678901234567.125", typ128)
	require.NoError(t, err)
	require.Equal(t, "12345678901234567.125", got128.Format(typ128.Scale))
	_, err = getDecimal128FromRowValue("invalid", typ128)
	require.Error(t, err)
	_, err = getDecimal128FromRowValue(int64(1), typ128)
	require.Error(t, err)

	typ256 := types.New(types.T_decimal256, 50, 4)
	dec256, err := types.ParseDecimal256("1234567890123456789012345678901234567890.1234", typ256.Width, typ256.Scale)
	require.NoError(t, err)
	got256, err := getDecimal256FromRowValue(dec256, typ256)
	require.NoError(t, err)
	require.Equal(t, dec256, got256)
	got256, err = getDecimal256FromRowValue([]byte("1234567890123456789012345678901234567890.1234"), typ256)
	require.NoError(t, err)
	require.Equal(t, "1234567890123456789012345678901234567890.1234", got256.Format(typ256.Scale))
	_, err = getDecimal256FromRowValue("invalid", typ256)
	require.Error(t, err)
	_, err = getDecimal256FromRowValue(int64(1), typ256)
	require.Error(t, err)
}

func Test_mysqlDecimalColTypeMissingPrecision(t *testing.T) {
	col := new(MysqlColumn)
	col.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
	col.SetLength(0)

	_, err := mysqlDecimalColType(col)
	require.Error(t, err)
}

func Test_mysqlDecimalColTypeRequiresScaleMetadata(t *testing.T) {
	col := new(testColumnWithoutDecimalScale)
	col.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
	col.SetLength(12)

	_, err := mysqlDecimalColType(col)
	require.Error(t, err)
}

func Test_mysqlDecimalColTypePrecisionBoundary(t *testing.T) {
	cases := []struct {
		name   string
		length uint32
		signed bool
		width  int32
		scale  int32
		want   types.T
	}{
		{name: "signed decimal64 below boundary", length: 17, signed: true, width: 16, scale: 0, want: types.T_decimal64},
		{name: "signed decimal64 precision 18 scale 0", length: 19, signed: true, width: 18, scale: 0, want: types.T_decimal64},
		{name: "signed decimal128 precision 19 scale 0", length: 20, signed: true, width: 19, scale: 0, want: types.T_decimal128},
		{name: "unsigned decimal64 precision 18 scale 3", length: 19, signed: false, width: 18, scale: 3, want: types.T_decimal64},
		{name: "unsigned decimal128 precision 19 scale 0", length: 19, signed: false, width: 19, scale: 0, want: types.T_decimal128},
		{name: "signed decimal128 max precision", length: 40, signed: true, width: 38, scale: 3, want: types.T_decimal128},
		{name: "signed decimal256 precision 39", length: 41, signed: true, width: 39, scale: 1, want: types.T_decimal256},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			col := new(MysqlColumn)
			col.SetColumnType(defines.MYSQL_TYPE_NEWDECIMAL)
			col.SetSigned(tt.signed)
			col.SetLength(tt.length)
			col.SetDecimal(tt.scale)

			got, err := mysqlDecimalColType(col)
			require.NoError(t, err)
			require.Equal(t, tt.want, got.Oid)
			require.Equal(t, tt.width, got.Width)
			require.Equal(t, tt.scale, got.Scale)
		})
	}
}

func Test_mysqlDecimalColTypeInvalidScalePrecision(t *testing.T) {
	col := new(MysqlColumn)
	col.SetColumnType(defines.MYSQL_TYPE_NEWDECIMAL)
	col.SetLength(3)
	col.SetDecimal(2)

	_, err := mysqlDecimalColType(col)
	require.Error(t, err)
}

func Test_setMysqlColumnTypeMetadataDecimalLength(t *testing.T) {
	cases := []struct {
		name   string
		typ    types.Type
		signed bool
		length uint32
	}{
		{
			name:   "signed scale zero",
			typ:    types.New(types.T_decimal128, 19, 0),
			signed: true,
			length: 20,
		},
		{
			name:   "signed fractional",
			typ:    types.New(types.T_decimal128, 20, 3),
			signed: true,
			length: 22,
		},
		{
			name:   "unsigned fractional",
			typ:    types.New(types.T_decimal128, 20, 3),
			signed: false,
			length: 21,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			col := new(MysqlColumn)
			col.SetSigned(tt.signed)

			setMysqlColumnTypeMetadata(col, tt.typ)

			require.Equal(t, tt.length, col.Length())
			require.Equal(t, uint8(tt.typ.Scale), col.Decimal())
		})
	}
}

func TestTinyIntResultMetadata(t *testing.T) {
	for _, tc := range []struct {
		width  int32
		length uint32
	}{{0, 8}, {1, 1}, {8, 8}} {
		col := new(MysqlColumn)
		require.NoError(t, setMysqlColumnTypeInfo(t.Context(), types.New(types.T_int8, tc.width, -1), col))
		require.Equal(t, defines.MYSQL_TYPE_TINY, col.ColumnType())
		require.True(t, col.IsSigned())
		require.Equal(t, tc.length, col.Length())
	}
}

func Test_setMysqlColumnTypeMetadataMediumIntLength(t *testing.T) {
	for _, tc := range []struct {
		name   string
		typ    types.Type
		signed bool
		length uint32
	}{
		{name: "signed", typ: types.New(types.T_int32, 24, -1), signed: true, length: 9},
		{name: "unsigned", typ: types.New(types.T_uint32, 24, -1), signed: false, length: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := new(MysqlColumn)
			col.SetSigned(tc.signed)
			setMysqlColumnTypeMetadata(col, tc.typ)

			require.Equal(t, tc.length, col.Length())
			require.Zero(t, col.Decimal())
		})
	}
}

func TestColDef2MysqlColumnStringMetadata(t *testing.T) {
	cases := []struct {
		name      string
		typ       types.Type
		mysqlType defines.MysqlType
		charset   uint16
		length    uint32
		flags     uint16
	}{
		{
			name:      "varchar length is encoded in utf8mb4 bytes",
			typ:       types.New(types.T_varchar, 128, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   uint16(Utf8mb4CollationID),
			length:    512,
		},
		{
			name:      "char length is encoded in utf8mb4 bytes",
			typ:       types.New(types.T_char, 128, 0),
			mysqlType: defines.MYSQL_TYPE_STRING,
			charset:   uint16(Utf8mb4CollationID),
			length:    512,
		},
		{
			name:      "maximum varchar length is encoded in utf8mb4 bytes",
			typ:       types.New(types.T_varchar, types.MaxVarcharLen, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   uint16(Utf8mb4CollationID),
			length:    types.MaxVarcharLen * 4,
		},
		{
			name:      "legacy varchar length stays encoded in utf8mb3 bytes",
			typ:       types.NewWithCharset(types.T_varchar, 128, 0, types.CharsetLegacy),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   charsetVarchar,
			length:    384,
		},
		{
			name:      "utf8mb4 bin varchar length is encoded in utf8mb4 bytes",
			typ:       types.NewWithCharset(types.T_varchar, 128, 0, types.CharsetUTF8MB4Bin),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   uint16(utf8mb4BinCollationID),
			length:    512,
			flags:     uint16(defines.BINARY_FLAG),
		},
		{
			name:      "opaque binary varchar length stays in bytes",
			typ:       types.NewWithCharset(types.T_varchar, 128, 0, types.CharsetBinary),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   charsetBinary,
			length:    128,
			flags:     uint16(defines.BINARY_FLAG),
		},
		{
			name:      "varbinary length stays in bytes",
			typ:       types.New(types.T_varbinary, 128, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   charsetBinary,
			length:    128,
			flags:     uint16(defines.BINARY_FLAG),
		},
		{
			name:      "binary length stays in bytes",
			typ:       types.New(types.T_binary, 128, 0),
			mysqlType: defines.MYSQL_TYPE_STRING,
			charset:   charsetBinary,
			length:    128,
			flags:     uint16(defines.BINARY_FLAG),
		},
		{
			name:      "unknown varchar width stays unbounded",
			typ:       types.New(types.T_varchar, -1, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   uint16(Utf8mb4CollationID),
			length:    math.MaxUint32,
		},
		{
			name:      "unspecified varchar width stays unbounded",
			typ:       types.New(types.T_varchar, 0, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   uint16(Utf8mb4CollationID),
			length:    math.MaxUint32,
		},
		{
			name:      "varchar byte length saturates instead of wrapping",
			typ:       types.New(types.T_varchar, math.MaxInt32, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   uint16(Utf8mb4CollationID),
			length:    math.MaxUint32,
		},
		{
			name:      "unknown varbinary width stays unbounded",
			typ:       types.New(types.T_varbinary, -1, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   charsetBinary,
			length:    math.MaxUint32,
			flags:     uint16(defines.BINARY_FLAG),
		},
		{
			name:      "zero varbinary width stays zero",
			typ:       types.New(types.T_varbinary, 0, 0),
			mysqlType: defines.MYSQL_TYPE_VAR_STRING,
			charset:   charsetBinary,
			length:    0,
			flags:     uint16(defines.BINARY_FLAG),
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			col, err := colDef2MysqlColumn(context.Background(), &plan2.ColDef{
				Name: "c",
				Typ: plan2.Type{
					Id:      int32(tt.typ.Oid),
					Width:   tt.typ.Width,
					Scale:   tt.typ.Scale,
					Charset: uint32(tt.typ.Charset),
				},
			})
			require.NoError(t, err)
			require.Equal(t, tt.mysqlType, col.ColumnType())
			require.Equal(t, tt.charset, col.Charset())
			require.Equal(t, tt.length, col.Length())
			require.Equal(t, tt.flags, col.Flag())

			proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
			packet := proto.makeColumnDefinition41Payload(col, int(COM_QUERY))
			pos := HeaderOffset
			for range 6 {
				_, next, ok := proto.readStringLenEnc(packet, pos)
				require.True(t, ok)
				pos = next
			}
			fixedLength, next, ok := proto.io.ReadUint8(packet, pos)
			require.True(t, ok)
			require.Equal(t, uint8(0x0c), fixedLength)
			packetCharset, next, ok := proto.io.ReadUint16(packet, next)
			require.True(t, ok)
			require.Equal(t, tt.charset, packetCharset)
			packetLength, next, ok := proto.io.ReadUint32(packet, next)
			require.True(t, ok)
			require.Equal(t, tt.length, packetLength)
			packetType, next, ok := proto.io.ReadUint8(packet, next)
			require.True(t, ok)
			require.Equal(t, uint8(tt.mysqlType), packetType)
			packetFlags, _, ok := proto.io.ReadUint16(packet, next)
			require.True(t, ok)
			require.Equal(t, tt.flags, packetFlags)
		})
	}
}

func TestJdbcResultMetadataForTextTemporalAndYear(t *testing.T) {
	cases := []struct {
		name      string
		typ       types.Type
		mysqlType defines.MysqlType
		length    uint32
	}{
		{name: "tinytext", typ: types.New(types.T_text, types.MaxTinyTextLen, 0), mysqlType: defines.MYSQL_TYPE_TINY_BLOB, length: types.MaxTinyTextLen},
		{name: "text", typ: types.New(types.T_text, 0, 0), mysqlType: defines.MYSQL_TYPE_BLOB, length: types.MaxStringSize},
		{name: "mediumtext", typ: types.New(types.T_text, types.MaxMediumTextLen, 0), mysqlType: defines.MYSQL_TYPE_MEDIUM_BLOB, length: types.MaxMediumTextLen},
		{name: "longtext", typ: types.New(types.T_text, types.MaxLongTextLen, 0), mysqlType: defines.MYSQL_TYPE_LONG_BLOB, length: types.MaxLongTextLen},
		{name: "date", typ: types.New(types.T_date, 0, 0), mysqlType: defines.MYSQL_TYPE_DATE, length: 10},
		{name: "time", typ: types.New(types.T_time, 0, 0), mysqlType: defines.MYSQL_TYPE_TIME, length: 10},
		{name: "time(6)", typ: types.New(types.T_time, 0, 6), mysqlType: defines.MYSQL_TYPE_TIME, length: 17},
		{name: "datetime", typ: types.New(types.T_datetime, 0, 0), mysqlType: defines.MYSQL_TYPE_DATETIME, length: 19},
		{name: "datetime(6)", typ: types.New(types.T_datetime, 0, 6), mysqlType: defines.MYSQL_TYPE_DATETIME, length: 26},
		{name: "timestamp", typ: types.New(types.T_timestamp, 0, 0), mysqlType: defines.MYSQL_TYPE_TIMESTAMP, length: 19},
		{name: "timestamp(6)", typ: types.New(types.T_timestamp, 0, 6), mysqlType: defines.MYSQL_TYPE_TIMESTAMP, length: 26},
		{name: "year", typ: types.New(types.T_year, 4, 0), mysqlType: defines.MYSQL_TYPE_YEAR, length: 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col, err := colDef2MysqlColumn(context.Background(), &plan2.ColDef{
				Name: "c",
				Typ: plan2.Type{
					Id:    int32(tc.typ.Oid),
					Width: tc.typ.Width,
					Scale: tc.typ.Scale,
				},
			})
			require.NoError(t, err)
			require.Equal(t, tc.mysqlType, col.ColumnType())
			require.Equal(t, tc.length, col.Length())
			if tc.typ.Oid == types.T_text {
				require.Equal(t, uint16(defines.BLOB_FLAG), col.Flag()&uint16(defines.BLOB_FLAG))
				require.Equal(t, uint16(charsetVarchar), col.Charset())
			}
		})
	}
}

func TestResultColumnMetadataDistinguishesBlobFromText(t *testing.T) {
	mock := plan.NewMockOptimizer(testutil.NewPlanProcess(t))
	queryPlan, err := buildSingleSql(mock, t,
		"select partition_info, aes_encrypt(rel_createsql, 'key'), rel_createsql, relname from mo_catalog.mo_tables")
	require.NoError(t, err)

	columns := plan.GetResultColumnsFromPlan(queryPlan)
	require.Len(t, columns, 4)

	want := []struct {
		name      string
		oid       types.T
		mysqlType defines.MysqlType
		charset   uint16
		blobFlags uint16
		length    uint32
		checkLen  bool
	}{
		{
			name:      "partition_info",
			oid:       types.T_blob,
			mysqlType: defines.MYSQL_TYPE_BLOB,
			charset:   charsetBinary,
			blobFlags: uint16(defines.BLOB_FLAG | defines.BINARY_FLAG),
			length:    math.MaxUint16,
			checkLen:  true,
		},
		{
			name:      "aes_encrypt(rel_createsql, key)",
			oid:       types.T_blob,
			mysqlType: defines.MYSQL_TYPE_BLOB,
			charset:   charsetBinary,
			blobFlags: uint16(defines.BLOB_FLAG | defines.BINARY_FLAG),
			length:    math.MaxUint32,
			checkLen:  true,
		},
		{
			name:      "rel_createsql",
			oid:       types.T_text,
			mysqlType: defines.MYSQL_TYPE_BLOB,
			charset:   charsetVarchar,
			blobFlags: uint16(defines.BLOB_FLAG),
		},
		{name: "relname", oid: types.T_varchar, mysqlType: defines.MYSQL_TYPE_VAR_STRING, charset: charsetVarchar},
	}

	proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
	for i, expected := range want {
		column := columns[i]
		require.Equal(t, expected.name, column.Name)
		require.Equal(t, int32(expected.oid), column.Typ.Id)

		mysqlColumn, err := colDef2MysqlColumn(context.Background(), column)
		require.NoError(t, err)
		require.Equal(t, expected.mysqlType, mysqlColumn.ColumnType())
		require.Equal(t, expected.charset, mysqlColumn.Charset())
		blobFlagMask := uint16(defines.BLOB_FLAG | defines.BINARY_FLAG)
		require.Equal(t, expected.blobFlags, mysqlColumn.Flag()&blobFlagMask)
		if expected.checkLen {
			require.Equal(t, expected.length, mysqlColumn.Length())
		}

		packet := proto.makeColumnDefinition41Payload(mysqlColumn, int(COM_QUERY))
		pos := HeaderOffset
		for range 6 {
			_, next, ok := proto.readStringLenEnc(packet, pos)
			require.True(t, ok)
			pos = next
		}
		_, pos, ok := proto.io.ReadUint8(packet, pos)
		require.True(t, ok)
		packetCharset, pos, ok := proto.io.ReadUint16(packet, pos)
		require.True(t, ok)
		require.Equal(t, expected.charset, packetCharset)
		packetLength, pos, ok := proto.io.ReadUint32(packet, pos)
		require.True(t, ok)
		if expected.checkLen {
			require.Equal(t, expected.length, packetLength)
		}
		packetType, pos, ok := proto.io.ReadUint8(packet, pos)
		require.True(t, ok)
		require.Equal(t, uint8(expected.mysqlType), packetType)
		packetFlags, _, ok := proto.io.ReadUint16(packet, pos)
		require.True(t, ok)
		require.Equal(t, expected.blobFlags, packetFlags&blobFlagMask)
	}
}

func TestMysqlBlobMetadataPreservesKnownAndUnknownBounds(t *testing.T) {
	for _, tc := range []struct {
		name      string
		width     int32
		length    uint32
		mysqlType defines.MysqlType
	}{
		{name: "unknown expression bound", width: 0, length: math.MaxUint32, mysqlType: defines.MYSQL_TYPE_BLOB},
		{name: "tiny", width: types.MaxTinyTextLen, length: types.MaxTinyTextLen, mysqlType: defines.MYSQL_TYPE_TINY_BLOB},
		{name: "blob", width: types.MaxStringSize, length: types.MaxStringSize, mysqlType: defines.MYSQL_TYPE_BLOB},
		{name: "medium", width: types.MaxMediumTextLen, length: types.MaxMediumTextLen, mysqlType: defines.MYSQL_TYPE_MEDIUM_BLOB},
		{name: "long", width: types.MaxLongTextLen, length: types.MaxLongTextLen, mysqlType: defines.MYSQL_TYPE_LONG_BLOB},
		{name: "N plus one", width: math.MaxUint16 + 1, length: math.MaxUint16 + 1, mysqlType: defines.MYSQL_TYPE_MEDIUM_BLOB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := new(MysqlColumn)
			require.NoError(t, setMysqlColumnTypeInfo(
				context.Background(), types.New(types.T_blob, tc.width, 0), col))
			require.Equal(t, tc.mysqlType, col.ColumnType())
			require.Equal(t, uint16(charsetBinary), col.Charset())
			require.Equal(t, tc.length, col.Length())
			require.Equal(t, uint16(defines.BLOB_FLAG|defines.BINARY_FLAG), col.Flag())
		})
	}
}

func TestMysqlMediumIntProtocolMetadata(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  types.Type
		sign bool
	}{
		{name: "signed", typ: types.New(types.T_int32, 24, -1), sign: true},
		{name: "unsigned", typ: types.New(types.T_uint32, 24, -1), sign: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := new(MysqlColumn)
			require.NoError(t, setMysqlColumnTypeInfo(context.Background(), tc.typ, col))
			require.Equal(t, defines.MYSQL_TYPE_INT24, col.ColumnType())
			require.Equal(t, tc.sign, col.IsSigned())
			require.Zero(t, col.Decimal())
		})
	}
}

func TestColDef2MysqlColumnConstraintFlags(t *testing.T) {
	for _, tc := range []struct {
		name string
		col  *plan2.ColDef
		want uint16
	}{
		{
			name: "primary and auto increment",
			col: &plan2.ColDef{
				Name: "id",
				Typ: plan2.Type{
					Id:          int32(types.T_int32),
					NotNullable: true,
					AutoIncr:    true,
				},
				NotNull: true,
				Primary: true,
			},
			want: uint16(defines.NOT_NULL_FLAG | defines.PRI_KEY_FLAG | defines.AUTO_INCREMENT_FLAG),
		},
		{
			name: "unique",
			col: &plan2.ColDef{
				Name:    "uk",
				Typ:     plan2.Type{Id: int32(types.T_int32), NotNullable: true},
				NotNull: true,
				Unique:  true,
			},
			want: uint16(defines.NOT_NULL_FLAG | defines.UNIQUE_KEY_FLAG),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, err := colDef2MysqlColumn(context.Background(), tc.col)
			require.NoError(t, err)
			require.Equal(t, tc.want, col.Flag())

			proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
			packet := proto.makeColumnDefinition41Payload(col, int(COM_QUERY))
			pos := HeaderOffset
			for range 6 {
				_, next, ok := proto.readStringLenEnc(packet, pos)
				require.True(t, ok)
				pos = next
			}
			_, pos, ok := proto.io.ReadUint8(packet, pos)
			require.True(t, ok)
			flagsPos := pos + 2 + 4 + 1
			flags, _, ok := proto.io.ReadUint16(packet, flagsPos)
			require.True(t, ok)
			require.Equal(t, tc.want, flags)
		})
	}
}

func TestColDef2MysqlColumnOriginMetadata(t *testing.T) {
	col, err := colDef2MysqlColumn(context.Background(), &plan2.ColDef{
		Name:          "display_name",
		OriginName:    "source_name",
		TblName:       "table_alias",
		OriginTblName: "source_table",
		DbName:        "source_db",
		Typ:           plan2.Type{Id: int32(types.T_int32)},
	})
	require.NoError(t, err)
	require.Equal(t, "source_db", col.Schema())
	require.Equal(t, "table_alias", col.Table())
	require.Equal(t, "source_table", col.OrgTable())
	require.Equal(t, "display_name", col.Name())
	require.Equal(t, "source_name", col.OrgName())

	proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
	packet := proto.makeColumnDefinition41Payload(col, int(COM_QUERY))
	pos := HeaderOffset
	fields := make([]string, 0, 6)
	for range 6 {
		field, next, ok := proto.readStringLenEnc(packet, pos)
		require.True(t, ok)
		fields = append(fields, string(field))
		pos = next
	}
	require.Equal(t, []string{
		"def", "source_db", "table_alias", "source_table", "display_name", "source_name",
	}, fields)

	legacy, err := colDef2MysqlColumn(context.Background(), &plan2.ColDef{
		Name:    "name",
		TblName: "table",
		Typ:     plan2.Type{Id: int32(types.T_int32)},
	})
	require.NoError(t, err)
	require.Equal(t, "table", legacy.Table())
	require.Equal(t, "table", legacy.OrgTable())
}

func TestComputedBooleanResultUsesNumericWireMetadata(t *testing.T) {
	computed, err := colDef2MysqlColumn(context.Background(), &plan2.ColDef{
		Name:             "predicate",
		Typ:              plan2.Type{Id: int32(types.T_bool)},
		ResultColumnKind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED,
	})
	require.NoError(t, err)
	require.Equal(t, defines.MYSQL_TYPE_BOOL, computed.ColumnType())
	require.Equal(t, uint32(8), computed.Length())

	proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
	packet := proto.makeColumnDefinition41Payload(computed, int(COM_QUERY))
	pos := HeaderOffset
	for range 6 {
		_, next, ok := proto.readStringLenEnc(packet, pos)
		require.True(t, ok)
		pos = next
	}
	_, pos, ok := proto.io.ReadUint8(packet, pos)
	require.True(t, ok)
	charset, pos, ok := proto.io.ReadUint16(packet, pos)
	require.True(t, ok)
	require.Equal(t, uint16(charsetBinary), charset)
	length, pos, ok := proto.io.ReadUint32(packet, pos)
	require.True(t, ok)
	require.Equal(t, uint32(8), length)
	typ, _, ok := proto.io.ReadUint8(packet, pos)
	require.True(t, ok)
	require.Equal(t, uint8(defines.MYSQL_TYPE_TINY), typ)

	native, err := colDef2MysqlColumn(context.Background(), &plan2.ColDef{
		Name:             "flag",
		Typ:              plan2.Type{Id: int32(types.T_bool)},
		ResultColumnKind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_STORED,
	})
	require.NoError(t, err)
	require.Equal(t, defines.MYSQL_TYPE_BOOL, native.ColumnType())
	require.Equal(t, uint32(boolColumnLength), native.Length())
	packet = proto.makeColumnDefinition41Payload(native, int(COM_QUERY))
	pos = HeaderOffset
	for range 6 {
		_, next, ok := proto.readStringLenEnc(packet, pos)
		require.True(t, ok)
		pos = next
	}
	_, pos, ok = proto.io.ReadUint8(packet, pos)
	require.True(t, ok)
	_, pos, ok = proto.io.ReadUint16(packet, pos)
	require.True(t, ok)
	length, pos, ok = proto.io.ReadUint32(packet, pos)
	require.True(t, ok)
	require.Equal(t, uint32(boolColumnLength), length)
	typ, _, ok = proto.io.ReadUint8(packet, pos)
	require.True(t, ok)
	require.Equal(t, uint8(defines.MYSQL_TYPE_TINY), typ)
}

func TestAggregateBooleanResultUsesNumericWireMetadata(t *testing.T) {
	mock := plan.NewMockOptimizer(testutil.NewPlanProcess(t))
	for _, sql := range []string{
		"select min(n_nationkey is null) as p from nation",
		"select max(n_nationkey is null) as p from nation",
	} {
		t.Run(sql, func(t *testing.T) {
			queryPlan, err := buildSingleSql(mock, t, sql)
			require.NoError(t, err)
			columns := plan.GetResultColumnsFromPlan(queryPlan)
			require.Len(t, columns, 1)
			require.Equal(t, plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED, columns[0].ResultColumnKind)

			column, err := colDef2MysqlColumn(context.Background(), columns[0])
			require.NoError(t, err)
			require.Equal(t, defines.MYSQL_TYPE_BOOL, column.ColumnType())
			require.Equal(t, uint32(8), column.Length())
		})
	}
}

func TestWindowBooleanResultUsesNumericWireMetadata(t *testing.T) {
	mock := plan.NewMockOptimizer(testutil.NewPlanProcess(t))
	for _, tc := range []struct {
		name   string
		sql    string
		kind   plan2.ResultColumnKind
		length uint32
	}{
		{
			name:   "computed predicate window",
			sql:    "select max(n_nationkey is null) over () as p from nation",
			kind:   plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED,
			length: 8,
		},
		{
			name:   "computed predicate window under distinct",
			sql:    "select distinct max(n_nationkey is null) over () as p from nation",
			kind:   plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED,
			length: 8,
		},
		{
			name:   "computed min predicate window",
			sql:    "select min(n_nationkey is null) over () as p from nation",
			kind:   plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED,
			length: 8,
		},
		{
			name:   "computed first predicate window",
			sql:    "select first_value(n_nationkey is null) over (order by n_nationkey) as p from nation",
			kind:   plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED,
			length: 8,
		},
		{
			name:   "aggregate over native boolean window",
			sql:    "select max(with_grant_option) over () as p from mo_catalog.mo_role_privs",
			kind:   plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED,
			length: 8,
		},
		{
			name:   "native boolean window",
			sql:    "select first_value(with_grant_option) over () as p from mo_catalog.mo_role_privs",
			kind:   plan2.ResultColumnKind_RESULT_COLUMN_KIND_STORED,
			length: boolColumnLength,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queryPlan, err := buildSingleSql(mock, t, tc.sql)
			require.NoError(t, err)
			columns := plan.GetResultColumnsFromPlan(queryPlan)
			require.Len(t, columns, 1)
			require.Equal(t, tc.kind, columns[0].ResultColumnKind)

			column, err := colDef2MysqlColumn(context.Background(), columns[0])
			require.NoError(t, err)
			require.Equal(t, defines.MYSQL_TYPE_BOOL, column.ColumnType())
			require.Equal(t, tc.length, column.Length())
		})
	}
}

func TestWindowBooleanResultKeepsStoredBooleanSiblingWireMetadata(t *testing.T) {
	mock := plan.NewMockOptimizer(testutil.NewPlanProcess(t))
	queryPlan, err := buildSingleSql(mock, t,
		"select with_grant_option, max(with_grant_option is null) over () as p from mo_catalog.mo_role_privs")
	require.NoError(t, err)
	columns := plan.GetResultColumnsFromPlan(queryPlan)
	require.Len(t, columns, 2)

	stored, err := colDef2MysqlColumn(context.Background(), columns[0])
	require.NoError(t, err)
	require.Equal(t, defines.MYSQL_TYPE_BOOL, stored.ColumnType())
	require.Equal(t, uint32(boolColumnLength), stored.Length())

	computed, err := colDef2MysqlColumn(context.Background(), columns[1])
	require.NoError(t, err)
	require.Equal(t, defines.MYSQL_TYPE_BOOL, computed.ColumnType())
	require.Equal(t, uint32(8), computed.Length())
}

func TestStackedWindowBooleanResultsKeepWireMetadata(t *testing.T) {
	mock := plan.NewMockOptimizer(testutil.NewPlanProcess(t))
	queryPlan, err := buildSingleSql(mock, t,
		"select first_value(with_grant_option) over (order by role_id), "+
			"max(with_grant_option is null) over (), "+
			"first_value(with_grant_option is null) over (order by role_id desc) "+
			"from mo_catalog.mo_role_privs")
	require.NoError(t, err)
	columns := plan.GetResultColumnsFromPlan(queryPlan)
	require.Len(t, columns, 3)

	for i, want := range []struct {
		kind   plan2.ResultColumnKind
		length uint32
	}{
		{kind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_STORED, length: boolColumnLength},
		{kind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED, length: 8},
		{kind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED, length: 8},
	} {
		require.Equal(t, want.kind, columns[i].ResultColumnKind)
		column, err := colDef2MysqlColumn(context.Background(), columns[i])
		require.NoError(t, err)
		require.Equal(t, defines.MYSQL_TYPE_BOOL, column.ColumnType())
		require.Equal(t, want.length, column.Length())
	}
}

func TestStackedWindowBooleanResultsKeepMixedOutputOrder(t *testing.T) {
	mock := plan.NewMockOptimizer(testutil.NewPlanProcess(t))
	for _, tc := range []struct {
		name string
		sql  string
		want []struct {
			kind   plan2.ResultColumnKind
			length uint32
		}
	}{
		{
			name: "stored then computed",
			sql: "select first_value(with_grant_option) over (order by role_id), " +
				"first_value(role_id is null) over (order by role_id desc) " +
				"from mo_catalog.mo_role_privs",
			want: []struct {
				kind   plan2.ResultColumnKind
				length uint32
			}{
				{kind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_STORED, length: boolColumnLength},
				{kind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED, length: 8},
			},
		},
		{
			name: "computed then stored",
			sql: "select first_value(role_id is null) over (order by role_id desc), " +
				"first_value(with_grant_option) over (order by role_id) " +
				"from mo_catalog.mo_role_privs",
			want: []struct {
				kind   plan2.ResultColumnKind
				length uint32
			}{
				{kind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED, length: 8},
				{kind: plan2.ResultColumnKind_RESULT_COLUMN_KIND_STORED, length: boolColumnLength},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queryPlan, err := buildSingleSql(mock, t, tc.sql)
			require.NoError(t, err)
			columns := plan.GetResultColumnsFromPlan(queryPlan)
			require.Len(t, columns, len(tc.want))
			for i, want := range tc.want {
				require.Equal(t, want.kind, columns[i].ResultColumnKind)
				column, err := colDef2MysqlColumn(context.Background(), columns[i])
				require.NoError(t, err)
				require.Equal(t, defines.MYSQL_TYPE_BOOL, column.ColumnType())
				require.Equal(t, want.length, column.Length())
			}
		})
	}
}

func TestJoinedBooleanResultsKeepWireMetadata(t *testing.T) {
	mock := plan.NewMockOptimizer(testutil.NewPlanProcess(t))
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "distinct cross join",
			sql: "select a.v, b.v from " +
				"(select distinct with_grant_option v from mo_catalog.mo_role_privs) a cross join " +
				"(select distinct role_id is null v from mo_catalog.mo_role_privs) b",
		},
		{
			name: "grouped left join",
			sql: "select a.v, b.v from " +
				"(select with_grant_option v from mo_catalog.mo_role_privs group by with_grant_option) a left join " +
				"(select role_id is null v from mo_catalog.mo_role_privs group by role_id is null) b on a.v = b.v",
		},
		{
			name: "outer distinct right join",
			sql: "select distinct a.v, b.v from " +
				"(select distinct with_grant_option v from mo_catalog.mo_role_privs) a right join " +
				"(select distinct role_id is null v from mo_catalog.mo_role_privs) b on a.v = b.v",
		},
	} {
		for _, reordered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reordered_%t", tc.name, reordered), func(t *testing.T) {
				sql := tc.sql
				lengths := []uint32{boolColumnLength, 8}
				if reordered {
					sql = strings.Replace(sql, "a.v, b.v", "b.v, a.v", 1)
					lengths = []uint32{8, boolColumnLength}
				}
				queryPlan, err := buildSingleSql(mock, t, sql)
				require.NoError(t, err)
				columns := plan.GetResultColumnsFromPlan(queryPlan)
				require.Len(t, columns, 2)
				proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
				for i, colDef := range columns {
					column, err := colDef2MysqlColumn(t.Context(), colDef)
					require.NoError(t, err)
					for _, cmd := range []int{int(COM_QUERY), int(COM_STMT_PREPARE)} {
						packet := proto.makeColumnDefinition41Payload(column, cmd)
						pos := HeaderOffset
						for range 6 {
							_, next, ok := proto.readStringLenEnc(packet, pos)
							require.True(t, ok)
							pos = next
						}
						_, pos, ok := proto.io.ReadUint8(packet, pos)
						require.True(t, ok)
						_, pos, ok = proto.io.ReadUint16(packet, pos)
						require.True(t, ok)
						length, pos, ok := proto.io.ReadUint32(packet, pos)
						require.True(t, ok)
						require.Equal(t, lengths[i], length, "column %d, command %d", i, cmd)
						typ, _, ok := proto.io.ReadUint8(packet, pos)
						require.True(t, ok)
						require.Equal(t, uint8(defines.MYSQL_TYPE_TINY), typ)
					}
				}
			})
		}
	}
}

func Test_setMysqlColumnTypeMetadataFloatingPointDecimals(t *testing.T) {
	cases := []struct {
		name     string
		typ      types.Type
		decimals uint8
	}{
		{
			name:     "float without display scale",
			typ:      types.New(types.T_float32, 0, -1),
			decimals: mysqlDecimalNotSpecified,
		},
		{
			name:     "double without display scale",
			typ:      types.New(types.T_float64, 0, -1),
			decimals: mysqlDecimalNotSpecified,
		},
		{
			name:     "computed double without display width",
			typ:      types.T_float64.ToType(),
			decimals: mysqlDecimalNotSpecified,
		},
		{
			name:     "float with explicit zero display scale",
			typ:      types.New(types.T_float32, 6, 0),
			decimals: 0,
		},
		{
			name:     "double with explicit display scale",
			typ:      types.New(types.T_float64, 8, 3),
			decimals: 3,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			col := new(MysqlColumn)

			setMysqlColumnTypeMetadata(col, tt.typ)

			require.Equal(t, tt.decimals, col.Decimal())
		})
	}
}

func Test_setMysqlColumnTypeInfoPreservesTextCollation(t *testing.T) {
	testCases := []struct {
		name        string
		typ         types.Type
		wantCharset uint16
	}{
		{
			name:        "varchar utf8mb4_bin",
			typ:         types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetUTF8MB4Bin),
			wantCharset: uint16(utf8mb4BinCollationID),
		},
		{
			name:        "char utf8mb4_bin",
			typ:         types.NewWithCharset(types.T_char, 32, 0, types.CharsetUTF8MB4Bin),
			wantCharset: uint16(utf8mb4BinCollationID),
		},
		{
			name:        "text utf8mb4_bin",
			typ:         types.NewWithCharset(types.T_text, 32, 0, types.CharsetUTF8MB4Bin),
			wantCharset: uint16(utf8mb4BinCollationID),
		},
		{
			name:        "packed binary varchar",
			typ:         types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetBinary),
			wantCharset: charsetBinary,
		},
		{
			name:        "varbinary",
			typ:         types.New(types.T_varbinary, 32, 0),
			wantCharset: charsetBinary,
		},
		{
			name:        "binary",
			typ:         types.New(types.T_binary, 32, 0),
			wantCharset: charsetBinary,
		},
		{
			name:        "varchar utf8mb4 general ci",
			typ:         types.New(types.T_varchar, 32, 0),
			wantCharset: uint16(Utf8mb4CollationID),
		},
		{
			name:        "char utf8mb4 general ci",
			typ:         types.New(types.T_char, 32, 0),
			wantCharset: uint16(Utf8mb4CollationID),
		},
		{
			name:        "text utf8mb4 general ci",
			typ:         types.New(types.T_text, 32, 0),
			wantCharset: uint16(Utf8mb4CollationID),
		},
		{
			name:        "legacy varchar",
			typ:         types.NewWithCharset(types.T_varchar, 32, 0, types.CharsetLegacy),
			wantCharset: charsetVarchar,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			col := new(MysqlColumn)
			require.NoError(t, setMysqlColumnTypeInfo(context.Background(), tc.typ, col))
			require.Equal(t, tc.wantCharset, col.Charset())
		})
	}
}

func Test_convertRowsIntoBatchError(t *testing.T) {
	colMysqlTyps := []defines.MysqlType{
		defines.MYSQL_TYPE_TIMESTAMP,
	}
	colNames := make([]string, len(colMysqlTyps))
	mrs := &MysqlResultSet{}
	cnt := 5
	for colIdx, mysqlTyp := range colMysqlTyps {
		col := new(MysqlColumn)
		col.SetColumnType(mysqlTyp)
		col.SetName(colNames[colIdx])
		mrs.AddColumn(col)
	}

	for i := 0; i < cnt; i++ {
		row := make([]any, len(mrs.Columns))
		mrs.AddRow(row)
		for j := 0; j < len(mrs.Columns); j++ {
			switch mrs.Columns[j].ColumnType() {
			case defines.MYSQL_TYPE_TIMESTAMP:
				row[j] = int64(0)
			default:
				assert.True(t, false)
			}
		}
	}

	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)
	_, _, err = convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
	assert.Error(t, err)
}

func Test_mysqlColDef2PlanResultColDefIntegerSignedness(t *testing.T) {
	// Saved-result metadata must round-trip wire integer signedness so an
	// unsigned count column saves into an unsigned destination type (issue
	// #31498) instead of forcing values through a signed destination.
	cases := []struct {
		mysqlType defines.MysqlType
		signed    bool
		wantOid   types.T
	}{
		{defines.MYSQL_TYPE_TINY, true, types.T_int8},
		{defines.MYSQL_TYPE_TINY, false, types.T_uint8},
		{defines.MYSQL_TYPE_SHORT, true, types.T_int16},
		{defines.MYSQL_TYPE_SHORT, false, types.T_uint16},
		{defines.MYSQL_TYPE_LONG, true, types.T_int32},
		{defines.MYSQL_TYPE_LONG, false, types.T_uint32},
		{defines.MYSQL_TYPE_LONGLONG, true, types.T_int64},
		{defines.MYSQL_TYPE_LONGLONG, false, types.T_uint64},
	}
	for _, c := range cases {
		column := new(MysqlColumn)
		column.SetColumnType(c.mysqlType)
		column.SetSigned(c.signed)
		pCols, oids, _, err := mysqlColDef2PlanResultColDef([]Column{column})
		require.NoError(t, err)
		require.Equal(t, c.wantOid, oids[0].Oid)
		require.Equal(t, int32(c.wantOid), pCols.ResultCols[0].Typ.Id)
	}
}

func Test_convertRowsIntoBatchUnsignedRoundTrip(t *testing.T) {
	// The SHOW COUNT(*) WARNINGS/ERRORS column publishes uint64 values with
	// unsigned LONGLONG metadata. Saving must keep unsigned metadata and must
	// not truncate counts above MaxInt64 (issue #31498).
	column := new(MysqlColumn)
	column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	column.SetSigned(false)
	column.SetName("@@session.warning_count")
	mrs := &MysqlResultSet{}
	mrs.AddColumn(column)
	values := []uint64{0, 1, math.MaxInt64, uint64(math.MaxInt64) + 1, math.MaxUint64}
	for _, v := range values {
		mrs.AddRow([]any{v})
	}
	mrs.AddRow([]any{nil}) // NULL rows must keep the unsigned metadata intact.

	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)
	data, pColDefs, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
	assert.NoError(t, err)
	assert.NotNil(t, data)
	assert.Equal(t, int32(types.T_uint64), pColDefs.ResultCols[0].Typ.Id)
	vec := data.Vecs[0]
	assert.Equal(t, types.T_uint64, vec.GetType().Oid)
	assert.Equal(t, len(values)+1, vec.Length())
	assert.Equal(t, values, vector.MustFixedColWithTypeCheck[uint64](vec)[:len(values)])
	assert.True(t, vec.GetNulls().Contains(uint64(len(values))))

	// Nonnegative int64 row values also save for narrower unsigned metadata.
	tinyCol := new(MysqlColumn)
	tinyCol.SetColumnType(defines.MYSQL_TYPE_TINY)
	tinyCol.SetSigned(false)
	tinyCol.SetName("tiny_unsigned")
	tiny := &MysqlResultSet{}
	tiny.AddColumn(tinyCol)
	tiny.AddRow([]any{int64(7)})
	tinyData, tinyDefs, err := convertRowsIntoBatch(pool, tiny.Columns, tiny.Data)
	assert.NoError(t, err)
	assert.Equal(t, int32(types.T_uint8), tinyDefs.ResultCols[0].Typ.Id)
	assert.Equal(t, []uint8{7}, vector.MustFixedColWithTypeCheck[uint8](tinyData.Vecs[0]))
}

func Test_convertRowsIntoBatchVarStringBytesAndBinaryType(t *testing.T) {
	// Engine-extracted VARCHAR/TEXT/VARBINARY cells arrive as []byte, and the
	// diff path also publishes VARBINARY columns as VAR_STRING with the binary
	// charset. Saving must keep the exact bytes and the binary type instead of
	// rendering []byte as a Go numeric list (issue #31535).
	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)

	textCol := new(MysqlColumn)
	textCol.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	textCol.SetName("v")
	textCol.SetCharset(charsetVarchar)

	binCol := new(MysqlColumn)
	binCol.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	binCol.SetName("bin")
	binCol.SetCharset(charsetBinary)

	mrs := &MysqlResultSet{}
	mrs.AddColumn(textCol)
	mrs.AddColumn(binCol)
	mrs.AddRow([]any{[]byte("中文"), []byte{0xFF, 0x00, 0x0A}})
	mrs.AddRow([]any{"plain", []byte{}})
	mrs.AddRow([]any{nil, nil})
	// Counterexample: NULL, empty string and embedded NUL must stay distinct.
	mrs.AddRow([]any{[]byte{0x00, 0x31}, []byte{0x00, 0x31}})

	data, pColDefs, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
	assert.NoError(t, err)
	assert.NotNil(t, data)
	assert.Equal(t, int32(types.T_varchar), pColDefs.ResultCols[0].Typ.Id)
	assert.Equal(t, int32(types.T_varbinary), pColDefs.ResultCols[1].Typ.Id)

	textVec := data.Vecs[0]
	assert.Equal(t, types.T_varchar, textVec.GetType().Oid)
	require.Equal(t, []byte("中文"), (textVec.GetBytesAt(0)))
	require.Equal(t, []byte("plain"), (textVec.GetBytesAt(1)))
	assert.True(t, textVec.GetNulls().Contains(2))
	require.Equal(t, []byte{0x00, 0x31}, (textVec.GetBytesAt(3)))

	binVec := data.Vecs[1]
	assert.Equal(t, types.T_varbinary, binVec.GetType().Oid)
	require.Equal(t, []byte{0xFF, 0x00, 0x0A}, (binVec.GetBytesAt(0)))
	require.Empty(t, (binVec.GetBytesAt(1)))
	assert.True(t, binVec.GetNulls().Contains(2))
	require.Equal(t, []byte{0x00, 0x31}, (binVec.GetBytesAt(3)))
}

func Test_convertRowsIntoBatchVectorTextPresentation(t *testing.T) {
	// VECF32 cells published under VARCHAR metadata must save the same
	// "[2, 2]" display text the client sees, not the Go "%v" form "[2 2]"
	// (issue #31535 comment case).
	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)

	vecCol := new(MysqlColumn)
	vecCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	vecCol.SetName("vec")
	vecCol.SetCharset(charsetVarchar)

	textCol := new(MysqlColumn)
	textCol.SetColumnType(defines.MYSQL_TYPE_TEXT)
	textCol.SetName("t")
	textCol.SetCharset(charsetVarchar)

	mrs := &MysqlResultSet{}
	mrs.AddColumn(vecCol)
	mrs.AddColumn(textCol)
	mrs.AddRow([]any{[]float32{2, 2}, []byte("bytes text")})
	mrs.AddRow([]any{[]float64{1.5, 2.5}, nil})

	data, _, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
	assert.NoError(t, err)
	require.Equal(t, []byte("[2, 2]"), (data.Vecs[0].GetBytesAt(0)))
	require.Equal(t, []byte("[1.5, 2.5]"), (data.Vecs[0].GetBytesAt(1)))
	require.Equal(t, []byte("bytes text"), (data.Vecs[1].GetBytesAt(0)))
	assert.True(t, data.Vecs[1].GetNulls().Contains(1))
}

func Test_convertRowsIntoBatchBlockScaledAndNarrowVectorText(t *testing.T) {
	// BF16/Float16/int8 vector cells and a block-scaled (vecf8) cell published
	// under VARCHAR metadata must save the same text the client-visible result
	// presents; an unparseable block-scaled cell keeps the pre-fix "%v"
	// rendering instead of failing the saved result (issue #31535).
	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)

	vecCol := new(MysqlColumn)
	vecCol.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	vecCol.SetName("v")
	vecCol.SetCharset(charsetVarchar)

	mrs := &MysqlResultSet{}
	mrs.AddColumn(vecCol)
	// Counterexample: fmt.Sprintf("%v") would render these as Go numeric
	// lists such as "[16384 48640]".
	mrs.AddRow([]any{[]types.BF16{types.BF16FromFloat32(2), types.BF16FromFloat32(-0.5)}})
	mrs.AddRow([]any{[]types.Float16{types.Float16FromFloat32(1.5), types.Float16FromFloat32(0.25)}})
	mrs.AddRow([]any{[]int8{3, -7}})

	cell, cellErr := types.StringToBlockScaled(types.BlockScaledMXFP8, "[1, 2]")
	require.NoError(t, cellErr)
	blockScaled := types.BlockScaledValue{Oid: types.T_array_float8, Cell: cell}
	mrs.AddRow([]any{blockScaled})
	corruptCell := types.BlockScaledValue{Oid: types.T_array_float8, Cell: []byte{}}
	mrs.AddRow([]any{corruptCell})

	data, _, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
	assert.NoError(t, err)
	require.NotNil(t, data)
	require.Equal(t, 5, int(data.Vecs[0].Length()))

	require.Equal(t, []byte("[2, -0.5]"), (data.Vecs[0].GetBytesAt(0)))
	require.Equal(t, []byte("[1.5, 0.25]"), (data.Vecs[0].GetBytesAt(1)))
	require.Equal(t, []byte("[3, -7]"), (data.Vecs[0].GetBytesAt(2)))

	// The client-visible presentation is the oracle for the block-scaled
	// cell: the saved bytes must equal MysqlResultSet.GetString for it.
	clientText, clientErr := mrs.GetString(context.TODO(), 3, 0)
	require.NoError(t, clientErr)
	require.Equal(t, []byte(clientText), (data.Vecs[0].GetBytesAt(3)))

	// A cell that cannot be parsed keeps the pre-fix "%v" presentation
	// instead of failing the whole saved result: BlockScaledValue implements
	// fmt.Stringer through BlockScaledToJSON, whose text for a corrupt cell
	// is "", so fmt.Sprintf("%v") saves the same empty text as before this fix.
	require.Empty(t, (data.Vecs[0].GetBytesAt(4)))
}

func Test_convertRowsIntoBatchUnsignedRejections(t *testing.T) {
	// Values that cannot be represented exactly must fail fast instead of
	// panicking, wrapping sign, or truncating (issue #31498).
	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	assert.NoError(t, err)
	run := func(mysqlType defines.MysqlType, value any) error {
		column := new(MysqlColumn)
		column.SetColumnType(mysqlType)
		column.SetSigned(false)
		mrs := &MysqlResultSet{}
		mrs.AddColumn(column)
		mrs.AddRow([]any{value})
		_, _, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
		return err
	}
	// Negative signed values fail instead of wrapping around.
	assert.Error(t, run(defines.MYSQL_TYPE_LONGLONG, int64(-1)))
	// Out-of-range values fail instead of truncating to the wire width.
	assert.Error(t, run(defines.MYSQL_TYPE_TINY, uint64(math.MaxUint8)+1))
	assert.Error(t, run(defines.MYSQL_TYPE_SHORT, uint64(math.MaxUint16)+1))
	assert.Error(t, run(defines.MYSQL_TYPE_LONG, uint64(math.MaxUint32)+1))
	// Foreign value types surface a clean error rather than a panic.
	assert.Error(t, run(defines.MYSQL_TYPE_LONGLONG, "7"))
}

func Test_issue3482(t *testing.T) {
	s := issue3482SqlPrefix + " "
	ui := UserInput{sql: s}
	assert.True(t, ui.isIssue3482Sql())
}

func Test_xxx(t *testing.T) {
	list.New()
}

func Test_isLegal(t *testing.T) {
	type args struct {
		name string
	}
	trueNames := []string{
		"abc",
		"0b",
		"0b0a1fg",
		"123",
		"b'00011011'",
		"b\\\\a9''", //b\\a9''
		"\\0",       //\0
		"\\\\'",     //\\'
		"\\Z",       //\Z
		"/000/",
	}

	type kase struct {
		name string
		args args
		want bool
	}

	tests := make([]kase, 0, len(trueNames))
	for i, name := range trueNames {
		tests = append(tests, kase{
			name: fmt.Sprintf("t%d", i),
			args: args{
				name: name,
			},
			want: true,
		})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, accountNameIsLegal(tt.args.name), "accountNameIsLegal(%v)", tt.args.name)
			_, _, dbErr := CDCParseTableInfo(context.Background(), tt.args.name, cdc.CDCPitrGranularity_DB)
			assert.Equalf(t, tt.want, dbErr == nil, "dbNameIsLegal(%v)", tt.args.name)
			_, _, tableErr := CDCParseTableInfo(context.Background(), "*."+tt.args.name, cdc.CDCPitrGranularity_Table)
			assert.Equalf(t, tt.want, tableErr == nil, "tableNameIsLegal(%v)", tt.args.name)
		})
	}
}

func Test_parser(t *testing.T) {
	sql := "select db_name, table_name, constraint_name, column_name, refer_column_name, on_delete, on_update from `mo_catalog`.`mo_foreign_keys` where refer_db_name = `test` and refer_table_name = `b'00011011'`  and (db_name != `test` or db_name = `test` and table_name != `b'00011011'`) order by db_name, table_name, constraint_name;"
	x, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	assert.NoError(t, err)
	fmt.Println(x)

}

func Test_replaceStr(t *testing.T) {
	type args struct {
		s     string
		start int
		end   int
		s2    string
	}
	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "t1",
			args: args{
				s:     "mysql://root:111@127.0.0.1:6001",
				start: 13,
				end:   16,
				s2:    "******",
			},
			want: "mysql://root:******@127.0.0.1:6001",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, replaceStr(tt.args.s, tt.args.start, tt.args.end, tt.args.s2), "replaceStr(%v, %v, %v, %v)", tt.args.s, tt.args.start, tt.args.end, tt.args.s2)
		})
	}
}

func Test_islegal(t *testing.T) {
	assert.False(t, isLegal("", []string{}))
	assert.False(t, isLegal("abc", []string{}))
}

func Test_accountNameIsLegal(t *testing.T) {
	assert.False(t, accountNameIsLegal(",."))
	_, _, dbErr := CDCParseTableInfo(context.Background(), ",.", cdc.CDCPitrGranularity_DB)
	assert.Error(t, dbErr)
	_, _, tableErr := CDCParseTableInfo(context.Background(), "*.,.", cdc.CDCPitrGranularity_Table)
	assert.Error(t, tableErr)
}

func Test_replaceStr2(t *testing.T) {
	assert.Equal(t, replaceStr("", 1, 0, "a"), "")
	assert.Equal(t, replaceStr("abc", 0, 4, "a"), "abc")
}

func Test_BuildTableDefFromMoColumns(t *testing.T) {
	convey.Convey("BuildTableDefFromMoColumns fail", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t)
		defer ses.Close()

		bh := newBackgroundExecTest()

		bhStub := gostub.StubFunc(&NewShareTxnBackgroundExec, bh)
		defer bhStub.Reset()

		pu := newTestParameterUnit()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(0))

		rm, err := NewRoutineManager(ctx, "")
		assert.Nil(t, err)
		ses.rm = rm

		tenant := GetBackgroundTenant()
		ses.SetTenantInfo(tenant)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		timeStamp, _ := timestamp.ParseTimestamp("2021-01-01 00:00:00")
		txnOperator.EXPECT().SnapshotTS().Return(timeStamp).AnyTimes()

		// process.
		ses.proc = testutil.NewProc(t)
		ses.proc.Base.TxnOperator = txnOperator

		sql, err := getTableColumnDefSql(uint64(tenant.TenantID), "db1", "t1")
		assert.Nil(t, err)

		typ := new(types.Type)
		typBytes, err := typ.Marshal()
		assert.Nil(t, err)

		def := new(plan2.Default)
		defBytes, err := types.Encode(def)
		assert.Nil(t, err)

		mrs := newMrsForTableColumnDef([][]interface{}{
			{
				"abc",
				string(typBytes),
				10,
				nil,
				string(defBytes),
				nil,
				1,
			},
		})
		bh.sql2result[sql] = mrs

		actual, err := buildTableDefFromMoColumns(ctx, uint64(tenant.TenantID), "db1", "t1", ses)
		convey.So(err, convey.ShouldBeNil)
		convey.So(len(actual.Cols), convey.ShouldEqual, 1)
		convey.So(actual.TblId, convey.ShouldEqual, 100)
		convey.So(actual.Version, convey.ShouldEqual, 3)
		convey.So(actual.DbId, convey.ShouldEqual, 10)

		// A View must be rebound, even if its persisted type blob is invalid.
		bh.sql2result[sql] = newMrsForTableColumnDef([][]interface{}{{
			"old", "invalid type", 1, 0, "invalid default", 0, 0, catalog.SystemViewRel,
		}})
		actual, err = buildTableDefFromMoColumns(ctx, uint64(tenant.TenantID), "db1", "t1", ses)
		convey.So(err, convey.ShouldBeNil)
		convey.So(actual.TableType, convey.ShouldEqual, catalog.SystemViewRel)
		convey.So(len(actual.Cols), convey.ShouldEqual, 0)
	})
}

func newMrsForTableColumnDef(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := resultColumn("attname", defines.MYSQL_TYPE_VARCHAR)

	col2 := resultColumn("atttyp", defines.MYSQL_TYPE_VARCHAR)

	col3 := resultColumn("attnum", defines.MYSQL_TYPE_LONGLONG)

	col4 := resultColumn("attnotnull", defines.MYSQL_TYPE_LONGLONG)

	col5 := resultColumn("att_default", defines.MYSQL_TYPE_VARCHAR)

	col6 := resultColumn("att_is_auto_increment", defines.MYSQL_TYPE_LONGLONG)

	col7 := resultColumn("att_is_hidden", defines.MYSQL_TYPE_LONGLONG)

	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)
	mrs.AddColumn(col5)
	mrs.AddColumn(col6)
	mrs.AddColumn(col7)
	mrs.AddColumn(resultColumn("relkind", defines.MYSQL_TYPE_VARCHAR))
	for _, name := range []string{"rel_id", "rel_version", "reldatabase_id"} {
		mrs.AddColumn(resultColumn(name, defines.MYSQL_TYPE_LONGLONG))
	}

	for _, row := range rows {
		if len(row) == 7 {
			row = append(row, catalog.SystemOrdinaryRel)
		}
		if len(row) == 8 {
			row = append(row, uint64(100), uint32(3), uint64(10))
		}
		mrs.AddRow(row)
	}

	return mrs
}

func Test_getTableColumnDefSql(t *testing.T) {
	tests := []struct {
		name      string
		accountId uint64
		dbName    string
		tableName string
		want      string
		wantErr   bool
	}{
		{
			name:      "1",
			accountId: 1,
			dbName:    "db1",
			tableName: "tbl1",
			want:      fmt.Sprintf(getTableColumnDefFormat, 1, "'db1'", "'tbl1'"),
			wantErr:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := getTableColumnDefSql(tt.accountId, tt.dbName, tt.tableName)
			if (err != nil) != tt.wantErr {
				t.Errorf("getTableColumnDefSql() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("getTableColumnDefSql() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_extractTableDefColumns(t *testing.T) {

	// name type error
	convey.Convey("extractTableDefColumns fail", t, func() {

		var newTestExecResult = func() ExecResult {
			typ := new(types.Type)
			typByte, _ := typ.Marshal()

			def := new(plan2.Default)

			result := newMrsForPasswordOfUser([][]interface{}{{
				def,
				typByte,
				uint64(1),
				uint8(1),
				def.String(),
				uint8(0),
				uint8(0),
				uint8(0),
			}})
			return result
		}

		ctx := context.Background()
		er := newTestExecResult()
		_, err := extractTableDefColumns([]ExecResult{er}, ctx, "test", "test")
		assert.NotNil(t, err)
	})

	// typ error
	convey.Convey("extractTableDefColumns fail", t, func() {

		var newTestExecResult = func() ExecResult {

			def := new(plan2.Default)

			result := newMrsForPasswordOfUser([][]interface{}{{
				"id",
				def,
				uint64(1),
				uint8(1),
				def.String(),
				uint8(0),
				uint8(0),
				uint8(0),
			}})
			return result
		}

		ctx := context.Background()
		er := newTestExecResult()
		_, err := extractTableDefColumns([]ExecResult{er}, ctx, "test", "test")
		assert.NotNil(t, err)
	})

	// colId error
	convey.Convey("extractTableDefColumns fail", t, func() {

		var newTestExecResult = func() ExecResult {
			typ := new(types.Type)
			typByte, _ := typ.Marshal()

			def := new(plan2.Default)

			result := newMrsForPasswordOfUser([][]interface{}{{
				"id",
				typByte,
				def,
				uint8(1),
				def.String(),
				uint8(0),
				uint8(0),
				uint8(0),
			}})
			return result
		}

		ctx := context.Background()
		er := newTestExecResult()
		_, err := extractTableDefColumns([]ExecResult{er}, ctx, "test", "test")
		assert.NotNil(t, err)
	})

	// default error
	convey.Convey("extractTableDefColumns fail", t, func() {

		var newTestExecResult = func() ExecResult {
			typ := new(types.Type)
			typByte, _ := typ.Marshal()

			def := new(plan2.Default)

			result := newMrsForPasswordOfUser([][]interface{}{{
				"id",
				typByte,
				uint64(1),
				uint8(1),
				def.String(),
				uint8(0),
				uint8(0),
				uint8(0),
			}})
			return result
		}

		ctx := context.Background()
		er := newTestExecResult()
		_, err := extractTableDefColumns([]ExecResult{er}, ctx, "test", "test")
		assert.NotNil(t, err)
	})
}

// Test_parseCmdGetSnapshotTs_GoodPath tests the good path of parseCmdGetSnapshotTs
func Test_parseCmdGetSnapshotTs_GoodPath(t *testing.T) {
	ctx := context.Background()

	convey.Convey("parseCmdGetSnapshotTs good path", t, func() {
		// Test valid command
		sql := makeGetSnapshotTsSql("test_snapshot", "pub_account", "test_pub")
		cmd, err := parseCmdGetSnapshotTs(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.snapshotName, convey.ShouldEqual, "test_snapshot")
		convey.So(cmd.accountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
	})

	convey.Convey("parseCmdGetSnapshotTs invalid format", t, func() {
		// Test invalid command - wrong prefix
		_, err := parseCmdGetSnapshotTs(ctx, "SELECT * FROM table")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "not the GET_SNAPSHOT_TS command")

		// Test invalid command - missing parameters
		_, err = parseCmdGetSnapshotTs(ctx, cmdGetSnapshotTsSql+" snapshot_only")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid")
	})
}

// Test_parseCmdGetDatabases_GoodPath tests the good path of parseCmdGetDatabases
func Test_parseCmdGetDatabases_GoodPath(t *testing.T) {
	ctx := context.Background()

	convey.Convey("parseCmdGetDatabases good path", t, func() {
		// Test valid command
		sql := makeGetDatabasesSql("test_snapshot", "pub_account", "test_pub", "database", "test_db", "-")
		cmd, err := parseCmdGetDatabases(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.snapshotName, convey.ShouldEqual, "test_snapshot")
		convey.So(cmd.accountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
		convey.So(cmd.level, convey.ShouldEqual, "database")
		convey.So(cmd.dbName, convey.ShouldEqual, "test_db")
		convey.So(cmd.tableName, convey.ShouldEqual, "-")
	})

	convey.Convey("parseCmdGetDatabases invalid format", t, func() {
		// Test invalid command - wrong prefix
		_, err := parseCmdGetDatabases(ctx, "SELECT * FROM table")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "not the GET_DATABASES command")

		// Test invalid command - missing parameters
		_, err = parseCmdGetDatabases(ctx, cmdGetDatabasesSql+" snapshot_only account pub")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid")
	})
}

// Test_parseCmdGetMoIndexes_GoodPath tests the good path of parseCmdGetMoIndexes
func Test_parseCmdGetMoIndexes_GoodPath(t *testing.T) {
	ctx := context.Background()

	convey.Convey("parseCmdGetMoIndexes good path", t, func() {
		// Test valid command
		sql := makeGetMoIndexesSql(12345, "pub_account", "test_pub", "test_snapshot")
		cmd, err := parseCmdGetMoIndexes(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.tableId, convey.ShouldEqual, uint64(12345))
		convey.So(cmd.subscriptionAccountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
		convey.So(cmd.snapshotName, convey.ShouldEqual, "test_snapshot")
	})

	convey.Convey("parseCmdGetMoIndexes invalid format", t, func() {
		// Test invalid command - wrong prefix
		_, err := parseCmdGetMoIndexes(ctx, "SELECT * FROM table")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "not the GET_MO_INDEXES command")

		// Test invalid command - invalid tableId
		_, err = parseCmdGetMoIndexes(ctx, cmdGetMoIndexesSql+" not_a_number pub_account test_pub snapshot")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid tableId")

		// Test invalid command - missing parameters
		_, err = parseCmdGetMoIndexes(ctx, cmdGetMoIndexesSql+" 12345")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid")
	})
}

// Test_parseCmdGetDdl_GoodPath tests the good path of parseCmdGetDdl
func Test_parseCmdGetDdl_GoodPath(t *testing.T) {
	ctx := context.Background()

	convey.Convey("parseCmdGetDdl good path", t, func() {
		// Test valid command
		sql := makeGetDdlSql("test_snapshot", "pub_account", "test_pub", "table", "test_db", "test_table")
		cmd, err := parseCmdGetDdl(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.snapshotName, convey.ShouldEqual, "test_snapshot")
		convey.So(cmd.subscriptionAccountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
		convey.So(cmd.level, convey.ShouldEqual, "table")
		convey.So(cmd.dbName, convey.ShouldEqual, "test_db")
		convey.So(cmd.tableName, convey.ShouldEqual, "test_table")
	})

	convey.Convey("parseCmdGetDdl invalid format", t, func() {
		// Test invalid command - wrong prefix
		_, err := parseCmdGetDdl(ctx, "SELECT * FROM table")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "not the GET_DDL command")

		// Test invalid command - missing parameters
		_, err = parseCmdGetDdl(ctx, cmdGetDdlSql+" snapshot account pub")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid")
	})
}

// Test_parseCmdGetObject_GoodPath tests the good path of parseCmdGetObject
func Test_parseCmdGetObject_GoodPath(t *testing.T) {
	ctx := context.Background()

	convey.Convey("parseCmdGetObject good path", t, func() {
		// Test valid command
		sql := makeGetObjectSql("pub_account", "test_pub", "object_name.dat", 5)
		cmd, err := parseCmdGetObject(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.subscriptionAccountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
		convey.So(cmd.objectName, convey.ShouldEqual, "object_name.dat")
		convey.So(cmd.chunkIndex, convey.ShouldEqual, int64(5))
	})

	convey.Convey("parseCmdGetObject invalid format", t, func() {
		// Test invalid command - wrong prefix
		_, err := parseCmdGetObject(ctx, "SELECT * FROM table")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "not the GET_OBJECT command")

		// Test invalid command - invalid chunkIndex
		_, err = parseCmdGetObject(ctx, cmdGetObjectSql+" pub_account test_pub object_name not_a_number")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid chunkIndex")

		// Test invalid command - missing parameters
		_, err = parseCmdGetObject(ctx, cmdGetObjectSql+" pub_account")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid")
	})
}

// Test_parseCmdObjectList_GoodPath tests the good path of parseCmdObjectList
func Test_parseCmdObjectList_GoodPath(t *testing.T) {
	ctx := context.Background()

	convey.Convey("parseCmdObjectList good path - with against snapshot", t, func() {
		// Test valid command with against snapshot
		sql := makeObjectListSql("test_snapshot", "against_snapshot", "pub_account", "test_pub")
		cmd, err := parseCmdObjectList(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.snapshotName, convey.ShouldEqual, "test_snapshot")
		convey.So(cmd.againstSnapshotName, convey.ShouldEqual, "against_snapshot")
		convey.So(cmd.subscriptionAccountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
	})

	convey.Convey("parseCmdObjectList good path - without against snapshot", t, func() {
		// Test valid command without against snapshot (using "-")
		sql := makeObjectListSql("test_snapshot", "-", "pub_account", "test_pub")
		cmd, err := parseCmdObjectList(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.snapshotName, convey.ShouldEqual, "test_snapshot")
		convey.So(cmd.againstSnapshotName, convey.ShouldEqual, "") // "-" should be converted to empty string
		convey.So(cmd.subscriptionAccountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
	})

	convey.Convey("parseCmdObjectList invalid format", t, func() {
		// Test invalid command - wrong prefix
		_, err := parseCmdObjectList(ctx, "SELECT * FROM table")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "not the OBJECT_LIST command")

		// Test invalid command - missing parameters
		_, err = parseCmdObjectList(ctx, cmdObjectListSql+" snapshot_only")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid")
	})
}

// Test_parseCmdCheckSnapshotFlushed_GoodPath tests the good path of parseCmdCheckSnapshotFlushed
func Test_parseCmdCheckSnapshotFlushed_GoodPath(t *testing.T) {
	ctx := context.Background()

	convey.Convey("parseCmdCheckSnapshotFlushed good path", t, func() {
		// Test valid command
		sql := makeCheckSnapshotFlushedSql("test_snapshot", "pub_account", "test_pub")
		cmd, err := parseCmdCheckSnapshotFlushed(ctx, sql)
		convey.So(err, convey.ShouldBeNil)
		convey.So(cmd, convey.ShouldNotBeNil)
		convey.So(cmd.snapshotName, convey.ShouldEqual, "test_snapshot")
		convey.So(cmd.subscriptionAccountName, convey.ShouldEqual, "pub_account")
		convey.So(cmd.publicationName, convey.ShouldEqual, "test_pub")
	})

	convey.Convey("parseCmdCheckSnapshotFlushed invalid format", t, func() {
		// Test invalid command - wrong prefix
		_, err := parseCmdCheckSnapshotFlushed(ctx, "SELECT * FROM table")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "not the CHECK_SNAPSHOT_FLUSHED command")

		// Test invalid command - missing parameters
		_, err = parseCmdCheckSnapshotFlushed(ctx, cmdCheckSnapshotFlushedSql+" snapshot_only")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "invalid")
	})
}

// TestLowPrecFloatFrontendPaths covers the frontend value paths for the scalar
// low-precision float types (#20567): getValueFromVector (const scalar), the legacy
// extractRowFromVector row path, and convertEngineTypeToMysqlType (presented as FLOAT).
func TestLowPrecFloatFrontendPaths(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	ctx := context.Background()

	cases := []struct {
		oid types.T
		app func(*vector.Vector, float32)
	}{
		{types.T_bf16, func(v *vector.Vector, f float32) { vector.AppendFixed(v, types.BF16FromFloat32(f), false, mp) }},
		{types.T_float16, func(v *vector.Vector, f float32) { vector.AppendFixed(v, types.Float16FromFloat32(f), false, mp) }},
		{types.T_float8, func(v *vector.Vector, f float32) { vector.AppendFixed(v, types.Float8FromFloat32(f), false, mp) }},
		{types.T_float4, func(v *vector.Vector, f float32) { vector.AppendFixed(v, types.Float4FromFloat32(f), false, mp) }},
	}

	for _, c := range cases {
		t.Run(c.oid.String(), func(t *testing.T) {
			// convertEngineTypeToMysqlType -> FLOAT.
			col := &MysqlColumn{}
			require.NoError(t, convertEngineTypeToMysqlType(ctx, c.oid, col))
			require.Equal(t, defines.MYSQL_TYPE_FLOAT, col.ColumnType())

			// getValueFromVector widens a const scalar to float32.
			cv := vector.NewVec(c.oid.ToType(), mp)
			defer cv.Free(mp)
			c.app(cv, 1.5)
			got, err := getValueFromVector(ctx, cv, nil, nil)
			require.NoError(t, err)
			require.Equal(t, float32(1.5), got)

			// extractRowFromVector (legacy any-row path) yields float32.
			rv := vector.NewVec(c.oid.ToType(), mp)
			defer rv.Free(mp)
			c.app(rv, -2.0)
			row := make([]any, 1)
			require.NoError(t, extractRowFromVector(ctx, nil, rv, 0, row, 0, false))
			require.Equal(t, float32(-2.0), row[0])
		})
	}
}

func BenchmarkMakeExecuteSqlDiscardedPreparedSQL(b *testing.B) {
	for _, size := range []int{16, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			prepared := &PrepareStmt{Sql: "select '" + strings.Repeat("x", size) + "'"}
			ses := &Session{prepareStmts: map[string]*PrepareStmt{"audit": prepared}}
			stmt := &tree.Select{}
			b.ReportAllocs()
			for b.Loop() {
				if got := makeExecuteSql(b.Context(), ses, stmt, true, "audit", "execute audit", 4); got != "exec..." {
					b.Fatalf("unexpected diagnostic: %q", got)
				}
			}
		})
	}
}

// A column that fails to convert must not leak the vectors and null bitmaps
// already built for earlier columns.
func Test_convertRowsIntoBatchFreesPartialBatchOnError(t *testing.T) {
	mrs := &MysqlResultSet{}
	text := new(MysqlColumn)
	text.SetName("s")
	text.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	text.SetLength(64)
	mrs.AddColumn(text)
	dec := new(MysqlColumn)
	dec.SetName("d")
	dec.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
	dec.SetSigned(true)
	dec.SetLength(20)
	dec.SetDecimal(2)
	mrs.AddColumn(dec)
	mrs.AddRow([]any{"a value long enough to live in the area", "1.00"})
	mrs.AddRow([]any{nil, "not a decimal"})

	pool, err := mpool.NewMPool("test", 0, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(pool)
	data, pColDefs, err := convertRowsIntoBatch(pool, mrs.Columns, mrs.Data)
	require.Error(t, err)
	require.Nil(t, data)
	require.Nil(t, pColDefs)
	require.Zero(t, pool.CurrNB())
}

func TestConvertRowsIntoBatchNullAtPoolCapacity(t *testing.T) {
	col := new(MysqlColumn)
	col.SetName("v")
	col.SetColumnType(defines.MYSQL_TYPE_TINY)
	col.SetSigned(true)

	for _, tc := range []struct {
		name      string
		value     any
		remaining int
		wantError bool
	}{
		{name: "null fits without a copy", remaining: 16},
		{name: "non-null needs only data", value: int8(7), remaining: 8},
		{name: "null cannot fit", remaining: 8, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const capacity = 1 << 20
			pool, err := mpool.NewMPool(t.Name(), capacity, mpool.NoFixed)
			require.NoError(t, err)
			defer mpool.DeleteMPool(pool)
			filler, err := pool.Alloc(capacity-tc.remaining, true)
			require.NoError(t, err)
			defer pool.Free(filler)
			before := pool.CurrNB()

			data, defs, err := convertRowsIntoBatch(pool, []Column{col}, [][]any{{tc.value}})
			if tc.wantError {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity), "%v", err)
				require.Nil(t, data)
				require.Nil(t, defs)
			} else {
				require.NoError(t, err)
				require.NotNil(t, defs)
				require.Equal(t, 1, data.RowCount())
				require.Equal(t, tc.value == nil, data.Vecs[0].GetNulls().Contains(0))
				if tc.value != nil {
					require.Equal(t, tc.value, vector.GetFixedAtNoTypeCheck[int8](data.Vecs[0], 0))
				}
				data.Clean(pool)
			}
			require.Equal(t, before, pool.CurrNB())
		})
	}
}

func TestConvertRowsIntoBatchDistinguishesNullAndEmptyBytes(t *testing.T) {
	col := new(MysqlColumn)
	col.SetName("v")
	col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col.SetLength(64)
	pool := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(pool)

	data, _, err := convertRowsIntoBatch(pool, []Column{col}, [][]any{{""}, {nil}, {"last"}})
	require.NoError(t, err)
	defer data.Clean(pool)
	vec := data.Vecs[0]
	require.False(t, vec.GetNulls().Contains(0))
	require.Empty(t, vec.GetBytesAt(0))
	require.True(t, vec.GetNulls().Contains(1))
	require.False(t, vec.GetNulls().Contains(2))
	require.Equal(t, []byte("last"), vec.GetBytesAt(2))
}

func TestConvertRowsIntoBatchNullWordGrowth(t *testing.T) {
	col := new(MysqlColumn)
	col.SetName("v")
	col.SetColumnType(defines.MYSQL_TYPE_TINY)
	col.SetSigned(true)
	cols := []Column{col}
	rows := make([][]any, 257)
	for i := range rows {
		rows[i] = []any{int8(7)}
	}

	// Measure the data-only peak, so the constrained pool has room for
	// the data and exactly one bitmap word during the largest data growth.
	dataPeak := func() int64 {
		pool := mpool.MustNewZeroNoFixed()
		defer mpool.DeleteMPool(pool)
		data, _, err := convertRowsIntoBatch(pool, cols, rows)
		require.NoError(t, err)
		defer data.Clean(pool)
		return pool.Stats().HighWaterMark.Load()
	}()
	rows[0][0] = nil
	t.Run("early null only needs one word", func(t *testing.T) {
		const capacity = 1 << 20
		const bitmapWordBytes = 8
		pool, err := mpool.NewMPool(t.Name(), capacity, mpool.NoFixed)
		require.NoError(t, err)
		defer mpool.DeleteMPool(pool)
		filler, err := pool.Alloc(capacity-int(dataPeak)-bitmapWordBytes, true)
		require.NoError(t, err)
		defer pool.Free(filler)
		before := pool.CurrNB()

		data, _, err := convertRowsIntoBatch(pool, cols, rows)
		require.NoError(t, err)
		func() {
			defer data.Clean(pool)
			mask := data.Vecs[0].GetNulls().GetBitmap()
			require.Equal(t, 1, mask.CapWords())
			require.True(t, mask.Contains(0))
			require.False(t, mask.Contains(uint64(len(rows)-1)))
		}()
		// A late NULL needs more words. The allocation error must clean
		// the partially filled vector.
		rows[len(rows)-1][0] = nil
		defer func() { rows[len(rows)-1][0] = int8(7) }()
		data, defs, err := convertRowsIntoBatch(pool, cols, rows)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity), "%v", err)
		require.Nil(t, data)
		require.Nil(t, defs)
		require.Equal(t, before, pool.CurrNB())
	})

	t.Run("nulls cross word boundaries", func(t *testing.T) {
		for _, i := range []int{63, 64, 129, len(rows) - 1} {
			rows[i][0] = nil
		}
		pool := mpool.MustNewZeroNoFixed()
		defer mpool.DeleteMPool(pool)
		data, _, err := convertRowsIntoBatch(pool, cols, rows)
		require.NoError(t, err)
		defer data.Clean(pool)
		require.Equal(t, len(rows), data.RowCount())
		vec := data.Vecs[0]
		getNulls := vec.GetNulls()
		for i, row := range rows {
			require.Equal(t, row[0] == nil, getNulls.Contains(uint64(i)), "row %d", i)
			if row[0] != nil {
				require.Equal(t, int8(7), vector.GetFixedAtNoTypeCheck[int8](vec, i))
			}
		}
	})
}
