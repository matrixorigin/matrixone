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

package function

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type findInSetProbeContext struct {
	context.Context
	checks int
	failAt int
}

func (c *findInSetProbeContext) Err() error {
	c.checks++
	if c.failAt > 0 && c.checks >= c.failAt {
		return context.Canceled
	}
	return c.Context.Err()
}

func TestFindInSetConstantListBuildsOnlyAfterExtraScanWork(t *testing.T) {
	text := types.T_varchar.ToType()
	list := strings.Repeat("a,", 1500) + "target"
	for _, tc := range []struct {
		name    string
		needles []string
		nulls   []bool
		want    []uint64
		checks  int
	}{
		{name: "single first-member hit", needles: []string{"a"}, want: []uint64{1}},
		{name: "all null", needles: []string{"", ""}, nulls: []bool{true, true}, want: []uint64{0, 0}},
		{name: "many first-member hits", needles: make([]string, 1100), want: make([]uint64, 1100)},
		{name: "no index after last non-null row", needles: []string{"target", ""},
			nulls: []bool{false, true}, want: []uint64{1501, 0}, checks: 1},
		{name: "mixed late and early rows", needles: []string{"target", "", "a", "missing", "TARGET"},
			nulls: []bool{false, true, false, false, false}, want: []uint64{1501, 0, 1, 0, 1501}, checks: 3},
		{name: "repeated late hits reuse index", needles: []string{"target", "target", "target", "target", "target"},
			want: []uint64{1501, 1501, 1501, 1501, 1501}, checks: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "many first-member hits" {
				for i := range tc.needles {
					tc.needles[i], tc.want[i] = "a", 1
				}
			}
			proc := testutil.NewProcess(t)
			probe := &findInSetProbeContext{Context: proc.Ctx}
			proc.Ctx = probe
			caseData := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(text, tc.needles, tc.nulls),
				NewFunctionTestConstInput(text, []string{list}, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, tc.want, tc.nulls), FindInSet)
			ok, info := caseData.RunAndFree()
			require.True(t, ok, info)
			// A long streaming scan and index construction each check context at
			// the 1024th member; early hits and NULL rows do neither.
			require.Equal(t, tc.checks, probe.checks)
		})
	}
}

// Inspect the cache used by the real evaluation kernel: short-list scans
// never reach the cancellation checkpoint, so context-check counts cannot
// distinguish a full scan on every row from indexed lookups.
func TestFindInSetShortConstantListAdmission(t *testing.T) {
	members := make([]string, 512)
	for i := range members {
		members[i] = fmt.Sprintf("item%03d", i)
	}
	shortList := strings.Join(members, ",")
	wideMembers := append([]string(nil), members...)
	wideMembers[1] = strings.Repeat("x", 1<<20)
	wideList := strings.Join(wideMembers, ",")
	secondMembers := append([]string(nil), members...)
	secondMembers[2] = strings.Repeat("x", 1<<20)
	secondList := strings.Join(secondMembers, ",")
	pricingMembers := make([]string, 4096)
	for i := range pricingMembers {
		pricingMembers[i] = fmt.Sprintf("item%03d", i)
	}
	pricingMembers[2] = strings.Repeat("x", 1<<20)
	pricingList := strings.Join(pricingMembers, ",")
	for _, tc := range []struct {
		name    string
		list    string
		needles []string
		want    []uint64
		rows    int
		indexed bool
		binary  bool
		nulls   []bool
	}{
		{"alternating final two members", shortList, []string{members[510], members[511]}, []uint64{511, 512}, 8, true, false, nil},
		{"penultimate member without terminal hits", shortList, []string{members[510]}, []uint64{511}, 8, true, false, nil},
		{"first-member hits", shortList, []string{members[0]}, []uint64{1}, 1025, false, false, nil},
		{"two prefix hits before long tail", strings.Repeat("a,", 1024) + "target," + strings.Repeat("b,", 100000) + "last", []string{"target"}, []uint64{1025}, 2, false, false, nil},
		{"last row early hit after paid scans", wideList, []string{members[511], members[511], members[511], members[0]}, []uint64{512, 512, 512, 1}, 4, false, true, nil},
		{"early hit before paid scans", wideList, []string{members[0], members[511], members[511], members[511]}, []uint64{1, 512, 512, 512}, 4, false, true, nil},
		{"last usable row before null tail", wideList, []string{members[511], members[511], members[511], members[0], "", ""}, []uint64{512, 512, 512, 1, 0, 0}, 6, false, true, []bool{false, false, false, false, true, true}},
		{"partial scans do not price on last usable row", wideList, []string{members[510], members[510], members[510], members[0]}, []uint64{511, 511, 511, 1}, 4, false, true, nil},
		{"last row late hit", wideList, []string{members[511]}, []uint64{512}, 4, false, true, nil},
		{"paid scans before two cheap hits", wideList, []string{members[511], members[511], members[511], members[0], members[0]}, []uint64{512, 512, 512, 1, 1}, 5, false, true, nil},
		{"two cheap hits before paid scans", wideList, []string{members[0], members[0], members[511], members[511], members[511]}, []uint64{1, 1, 512, 512, 512}, 5, false, true, nil},
		{"partial scans before two cheap hits", wideList, []string{members[510], members[510], members[510], members[0], members[0]}, []uint64{511, 511, 511, 1, 1}, 5, false, true, nil},
		{"folded first hits after paid scans", wideList, []string{members[511], members[511], members[511], strings.ToUpper(members[0]), strings.ToUpper(members[0])}, []uint64{512, 512, 512, 1, 1}, 5, false, false, nil},
		{"paid scans before two second-member hits", secondList, []string{members[511], members[511], members[511], members[1], members[1]}, []uint64{512, 512, 512, 2, 2}, 5, false, true, nil},
		{"two second-member hits before paid scans", secondList, []string{members[1], members[1], members[511], members[511], members[511]}, []uint64{2, 2, 512, 512, 512}, 5, false, true, nil},
		{"pricing-only before two second-member hits", pricingList, []string{members[511], members[511], members[511], members[1], members[1]}, []uint64{512, 512, 512, 2, 2}, 5, false, true, nil},
		{"two second-member hits before partial scans", pricingList, []string{members[1], members[1], members[511], members[511], members[511]}, []uint64{2, 2, 512, 512, 512}, 5, false, true, nil},
		{"second-member list late hits build and reuse", secondList, []string{members[511]}, []uint64{512}, 5, true, true, nil},
		{"repeated late hits build and reuse", wideList, []string{members[511]}, []uint64{512}, 5, true, true, nil},
		{"reuse after null gap", wideList, []string{members[511], members[511], members[511], members[511], "", members[511]}, []uint64{512, 512, 512, 512, 0, 512}, 6, true, true, []bool{false, false, false, false, true, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			needles, want := make([]string, tc.rows), make([]uint64, tc.rows)
			for i := range needles {
				needles[i] = tc.needles[i%len(tc.needles)]
				want[i] = tc.want[i%len(tc.want)]
			}
			proc := testutil.NewProcess(t)
			var state findInSetConstantListState
			evaluate := func(inputs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
				state = findInSetConstantListState{workThreshold: 1024}
				return findInSetResultWithState(inputs, result, proc, length, func(v uint64) uint64 { return v }, &state)
			}
			text := types.T_varchar.ToType()
			if tc.binary {
				text.Charset = types.CharsetLegacy
			}
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(text, needles, tc.nulls),
				NewFunctionTestConstInput(text, []string{tc.list}, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, want, tc.nulls), evaluate)
			ok, info := fc.RunAndFree()
			require.True(t, ok, info)
			if tc.indexed {
				require.NotNil(t, state.indexed, "repeated useful short-list scans must construct the index")
				require.Equal(t, uint64(511), state.indexed.exact[members[510]])
				require.Equal(t, uint64(512), state.indexed.exact[members[511]])
			} else {
				require.Nil(t, state.indexed, "cheap hits must not pay for index setup")
				require.Zero(t, state.pricedBytes, "cheap probes must not read a list tail just to price an unused index")
			}
		})
	}
}

func TestFindInSetSmallMixedBatchDoesNotIndexLargeList(t *testing.T) {
	text := types.T_varchar.ToType()
	list := strings.Repeat("a,", 1024) + "target," + strings.Repeat("b,", 8974) + "last"
	proc := testutil.NewProcess(t)
	probe := &findInSetProbeContext{Context: proc.Ctx}
	proc.Ctx = probe
	test := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(text, []string{"target", "a"}, nil),
		NewFunctionTestConstInput(text, []string{list}, nil),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1025, 1}, nil), FindInSet)
	ok, info := test.RunAndFree()
	require.True(t, ok, info)
	require.Equal(t, 1, probe.checks, "must not scan the entire list to build an index")
}

func TestFindInSetDeferredIndexHonorsCancellation(t *testing.T) {
	text := types.T_varchar.ToType()
	proc := testutil.NewProcess(t)
	probe := &findInSetProbeContext{Context: proc.Ctx, failAt: 2}
	proc.Ctx = probe
	list := strings.Repeat("a,", 1500) + "target"
	caseData := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(text, []string{"target", "target"}, nil),
		NewFunctionTestConstInput(text, []string{list}, nil),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1501, 1501}, nil), FindInSet)
	defer caseData.Free()
	_, err := caseData.DebugRun()
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, probe.checks)
}

func TestFindInSetDeferredIndexLookaheadHonorsCancellation(t *testing.T) {
	text := types.T_varchar.ToType()
	proc := testutil.NewProcess(t)
	probe := &findInSetProbeContext{Context: proc.Ctx, failAt: 4}
	proc.Ctx = probe
	needles, nulls, want := make([]string, 1100), make([]bool, 1100), make([]uint64, 1100)
	needles[0], want[0] = "target", 1501
	needles[1], want[1] = "target", 1501
	needles[2], want[2] = "target", 1501
	for i := 3; i < len(nulls); i++ {
		nulls[i] = true
	}
	caseData := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(text, needles, nulls),
		NewFunctionTestConstInput(text, []string{strings.Repeat("a,", 1500) + "target"}, nil),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, want, nulls), FindInSet)
	defer caseData.Free()
	_, err := caseData.DebugRun()
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 4, probe.checks)
}

func TestFindInSetDeferredIndexKeepsEarlierFoldedPosition(t *testing.T) {
	text := types.T_varchar.ToType()
	for _, tc := range []struct {
		name    string
		charset uint8
		want    []uint64
		checks  int
	}{
		{"unicode", types.CharsetUTF8MB4UnicodeCI, []uint64{1501, 1501, 1501, 1501, 1501, 1501, 1501, 1501}, 5},
		{"general", text.Charset, []uint64{1501, 1501, 1501, 1501, 1501, 1501, 1501, 1501}, 5},
		{"legacy binary", types.CharsetLegacy, []uint64{1501, 1502, 1501, 1502, 1501, 1502, 1501, 1502}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listType := text
			listType.Charset = tc.charset
			proc := testutil.NewProcess(t)
			probe := &findInSetProbeContext{Context: proc.Ctx}
			proc.Ctx = probe
			list := strings.Repeat("x,", 1500) + "A,a"
			caseData := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(text, []string{"A", "a", "A", "a", "A", "a", "A", "a"}, nil),
				NewFunctionTestConstInput(listType, []string{list}, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, tc.want, nil), FindInSet)
			ok, info := caseData.RunAndFree()
			require.True(t, ok, info)
			// Folded matches stop on A before the final member. A byte-wise
			// hit on the terminal a learns the size without the size probe.
			require.Equal(t, tc.checks, probe.checks, "completed hits avoid redundant size learning")
			require.Less(t, probe.checks, len(tc.want), "later rows must reuse the index instead of scanning every row")
		})
	}
}

func TestFindInSetBoundaryHitDoesNotReadListTail(t *testing.T) {
	text := types.T_varchar.ToType()
	// The needle sits immediately after the first cancellation checkpoint,
	// in front of a ~200KB tail. Counting the list's members reads that
	// tail; a batch whose first row already hits there must not pay for it.
	list := strings.Repeat("a,", 1024) + "target," + strings.Repeat("b,", 100000) + "last"
	for _, tc := range []struct {
		name    string
		needles []string
		want    []uint64
		checks  int
	}{
		{name: "first-row boundary hit never reads the tail", needles: []string{"target"},
			want: []uint64{1025}, checks: 1},
		{name: "two boundary hits never read the tail", needles: []string{"target", "target"},
			want: []uint64{1025, 1025}, checks: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			probe := &findInSetProbeContext{Context: proc.Ctx}
			proc.Ctx = probe
			caseData := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(text, tc.needles, nil),
				NewFunctionTestConstInput(text, []string{list}, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, tc.want, nil), FindInSet)
			ok, info := caseData.RunAndFree()
			require.True(t, ok, info)
			// Each row needs one checkpoint. Repeated prefix hits do not
			// justify reading the untouched tail to price an index.
			require.Equal(t, tc.checks, probe.checks)
		})
	}
}

func TestFindInSetMissLearnsThresholdWithoutRereadingList(t *testing.T) {
	text := types.T_varchar.ToType()
	// 2100 distinct 36-byte members (~78KB, so a whole-list member count
	// makes a whole-list pricing pass substantial). A completed miss has
	// already visited every member, so the threshold it teaches must be
	// learned without reading the list again.
	member := func(i int) string {
		return fmt.Sprintf("member%06daaaaaaaaaaaaaaaaaaaaaaaa", i)
	}
	var list strings.Builder
	for i := 0; i < 2100; i++ {
		if i > 0 {
			list.WriteByte(',')
		}
		list.WriteString(member(i))
	}
	needles := []string{"zzz-missing", member(2099), member(2099), member(2099)}
	proc := testutil.NewProcess(t)
	probe := &findInSetProbeContext{Context: proc.Ctx}
	proc.Ctx = probe
	var state findInSetConstantListState
	evaluate := func(inputs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
		state = findInSetConstantListState{workThreshold: 1024}
		return findInSetResultWithState(inputs, result, proc, length, func(v uint64) uint64 { return v }, &state)
	}
	caseData := NewFunctionTestCase(proc, []FunctionTestInput{
		NewFunctionTestInput(text, needles, nil),
		NewFunctionTestConstInput(text, []string{list.String()}, nil),
	}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{0, 2100, 2100, 2100}, nil), evaluate)
	ok, info := caseData.RunAndFree()
	require.True(t, ok, info)
	// Two complete scans (four checkpoints), then enough current-row
	// work to justify promotion (two), plus index construction (two).
	require.Equal(t, 8, probe.checks)
	require.NotNil(t, state.indexed)
	require.Zero(t, state.pricedBytes, "a completed miss must teach the member count without rereading the list")
}

func BenchmarkFindInSetConstantListAdaptive(b *testing.B) {
	var list strings.Builder
	for i := range 10000 {
		if i != 0 {
			list.WriteByte(',')
		}
		list.WriteString("item")
		list.WriteString(strconv.Itoa(i))
	}
	for _, tc := range []struct {
		name     string
		rows     int
		needle   string
		position uint64
	}{
		{"one early hit", 1, "item0", 1},
		{"many early hits", 128, "item0", 1},
		{"many late hits", 128, "item9999", 10000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			needles, want := make([]string, tc.rows), make([]uint64, tc.rows)
			for i := range needles {
				needles[i], want[i] = tc.needle, tc.position
			}
			proc := testutil.NewProcess(b)
			text := types.T_varchar.ToType()
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(text, needles, nil),
				NewFunctionTestConstInput(text, []string{list.String()}, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, want, nil), FindInSet)
			defer fc.Free()
			fc.Benchmark(b)
		})
	}
}

func TestFindInSetConstantListIndex(t *testing.T) {
	text := types.T_varchar.ToType()
	for _, test := range []struct {
		name         string
		list         string
		needles      []string
		needleNulls  []bool
		want         []uint64
		wantNulls    []bool
		constantNull bool
	}{
		{name: "duplicate members keep first position", list: "a,b,a", needles: []string{"a", "b", "c"}, want: []uint64{1, 2, 0}},
		{name: "empty members keep first position", list: "a,,b,", needles: []string{"", "a", "b", "x"}, want: []uint64{2, 1, 3, 0}},
		{name: "empty list has no members", list: "", needles: []string{"", "a"}, want: []uint64{0, 0}},
		{name: "separator creates empty members", list: ",", needles: []string{"", "a"}, want: []uint64{1, 0}},
		{name: "backslash is literal", list: `a\b,c`, needles: []string{`a\b`, "a", "c"}, want: []uint64{1, 0, 2}},
		{name: "null needle", list: "a,b", needles: []string{"a", "", "b"}, needleNulls: []bool{false, true, false}, want: []uint64{1, 0, 2}, wantNulls: []bool{false, true, false}},
		{name: "null constant list", needles: []string{"a", "b"}, want: []uint64{0, 0}, wantNulls: []bool{true, true}, constantNull: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			listInput := NewFunctionTestConstInput(text, []string{test.list}, nil)
			if test.constantNull {
				listInput = NewFunctionTestConstInput(text, []string{""}, []bool{true})
			}
			caseData := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(text, test.needles, test.needleNulls),
					listInput,
				},
				NewFunctionTestResult(types.T_uint64.ToType(), false, test.want, test.wantNulls),
				FindInSet,
			)
			succeed, info := caseData.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestFindInSetConstantListCollationPosition(t *testing.T) {
	text := types.T_varchar.ToType()
	unicodeText := types.T_varchar.ToType()
	unicodeText.Charset = types.CharsetUTF8MB4UnicodeCI
	legacyText := types.T_varchar.ToType()
	legacyText.Charset = types.CharsetLegacy

	for _, test := range []struct {
		name     string
		listType types.Type
		list     string
		needles  []string
		want     []uint64
	}{
		{name: "general ci earlier fold wins over later exact", listType: text, list: "A,a", needles: []string{"a", "A"}, want: []uint64{1, 1}},
		{name: "unicode ci earlier fold wins over later exact", listType: unicodeText, list: "A,a", needles: []string{"a", "A"}, want: []uint64{1, 1}},
		{name: "unicode ci trailing spaces stay significant", listType: unicodeText, list: "a ,a", needles: []string{"a", "a "}, want: []uint64{2, 1}},
		{name: "legacy byte comparison stays case sensitive", listType: legacyText, list: "a,A", needles: []string{"A", "a"}, want: []uint64{2, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			caseData := NewFunctionTestCase(
				proc,
				[]FunctionTestInput{
					NewFunctionTestInput(text, test.needles, nil),
					NewFunctionTestConstInput(test.listType, []string{test.list}, nil),
				},
				NewFunctionTestResult(types.T_uint64.ToType(), false, test.want, nil),
				FindInSet,
			)
			succeed, info := caseData.RunAndFree()
			require.True(t, succeed, info)
		})
	}
}

func TestFindInSetDynamicListAfterConstantIndex(t *testing.T) {
	text := types.T_varchar.ToType()
	proc := testutil.NewProcess(t)
	caseData := NewFunctionTestCase(
		proc,
		[]FunctionTestInput{
			NewFunctionTestInput(text, []string{"a", "y", "z", ""}, nil),
			NewFunctionTestInput(text, []string{"a,b", "x,y", "a,b", ""}, nil),
		},
		NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{1, 2, 0, 0}, nil),
		FindInSet,
	)
	succeed, info := caseData.RunAndFree()
	require.True(t, succeed, info)
}

func TestFindInSetCompletedHitLearnsThresholdWithoutRereading(t *testing.T) {
	members := make([]string, 1025)
	for i := range members {
		members[i] = fmt.Sprintf("member%d", i)
	}
	members[1] = strings.Repeat("x", 1<<20)
	list := strings.Join(members, ",")
	for _, tc := range []struct {
		name    string
		needles []string
		want    []uint64
	}{
		{"late then early", []string{members[1024], members[0]}, []uint64{1025, 1}},
		{"early then late", []string{members[0], members[1024]}, []uint64{1, 1025}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			probe := &findInSetProbeContext{Context: proc.Ctx}
			proc.Ctx = probe
			text := types.T_varchar.ToType()
			fc := NewFunctionTestCase(proc, []FunctionTestInput{
				NewFunctionTestInput(text, tc.needles, nil),
				NewFunctionTestConstInput(text, []string{list}, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, tc.want, nil), FindInSet)
			ok, info := fc.RunAndFree()
			require.True(t, ok, info)
			// The only check is at member 1,024. A redundant size probe over
			// the 1 MiB list adds checks at each 64 KiB chunk boundary.
			require.Equal(t, 1, probe.checks, "a complete hit already knows the member count")
		})
	}
}
