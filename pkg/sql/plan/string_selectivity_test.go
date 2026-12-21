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

package plan

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	analyzestats "github.com/matrixorigin/matrixone/pkg/statistics/analyze"
	"github.com/stretchr/testify/require"
)

// stringColumn estimates WHERE predicates on a column v of its values. With
// sampled, the statistics have the values of ANALYZE, otherwise only their
// minimum and maximum, and with boundaries also a histogram.
type stringColumn struct {
	values  []string
	nulls   int
	sampled bool
	// blocks marks the sample as one of the blocks; skew keeps only the values
	// of its first tenth in it, as blocks that hold ranges of the column would.
	blocks, skew bool
	overlap      float64 // of the histogram, or negative without one
	typ          planpb.Type
}

func (c stringColumn) builder(t *testing.T) (*QueryBuilder, *pb.StatsInfo) {
	t.Helper()
	col := &planpb.ColDef{Name: "v", Typ: c.typ, Seqnum: 3}
	table := &planpb.TableDef{TblId: 7, Name: "t", Version: 5, Cols: []*planpb.ColDef{col}}
	sorted := slices.Clone(c.values)
	slices.Sort(sorted)
	rows := float64(len(sorted) + c.nulls)
	stats := NewStatsInfo()
	stats.TableCnt, stats.AccurateObjectNumber, stats.ApproxObjectNumber = rows, 1, 1
	stats.DataTypeMap["v"], stats.NullCntMap["v"] = uint64(c.typ.Id), uint64(c.nulls)
	stats.NdvMap["v"] = float64(len(slices.Compact(slices.Clone(sorted))))
	stats.MinValMap["v"] = float64(stringPrefix64([]byte(sorted[0])))
	stats.MaxValMap["v"] = float64(stringPrefix64([]byte(sorted[len(sorted)-1])))
	if c.overlap >= 0 {
		h := &pb.ShuffleRange{IsStrType: true, Overlap: c.overlap}
		for i := 1; i < 100; i++ {
			h.StringResult = append(h.StringResult, stringPrefix64([]byte(sorted[i*len(sorted)/100])))
		}
		// ANALYZE keeps no histogram with a repeated boundary.
		if len(slices.Compact(slices.Clone(h.StringResult))) == len(h.StringResult) {
			stats.ShuffleRangeMap["v"] = h
		}
	}
	if c.sampled {
		d := &pb.ByteRangeDistribution{Version: analyzestats.ByteRangeVersion, TypeId: uint32(c.typ.Id), TableVersion: 5, ColumnSeqnum: 3,
			PopulationRows: uint64(rows) * 10, SampleRows: uint64(rows), BlockSample: c.blocks}
		kept := sorted
		if c.skew {
			kept = sorted[:len(sorted)/10]
			d.SampleRows = uint64(len(kept))
		}
		for _, v := range kept {
			d.Values = append(d.Values, []byte(v))
		}
		stats.ByteRangeMap = map[string]*pb.ByteRangeDistribution{"v": d}
	}
	cache := NewStatsCache()
	cache.Set(7, stats)
	ctx := &recursiveStepContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)), cache: cache}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	builder.tag2Table[1] = table
	return builder, stats
}

func (c stringColumn) selectivity(t *testing.T, predicate string) float64 {
	t.Helper()
	c.typ = planpb.Type{Id: int32(types.T_varchar), Width: 64}
	builder, stats := c.builder(t)
	predicates := strings.Split(predicate, " and ")
	exprs := make([]*planpb.Expr, 0, len(predicates))
	for _, p := range predicates {
		op, literals, _ := strings.Cut(p, " ")
		args := []*planpb.Expr{{Typ: c.typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1, ColPos: 0, Name: "v"}}}}
		for _, literal := range strings.Split(literals, "..") {
			args = append(args, makePlan2StringConstExprWithType(literal))
		}
		expr, err := BindFuncExprImplByPlanExpr(context.Background(), op, DeepCopyExprList(args))
		require.NoError(t, err)
		// Binding can wrap the arguments in casts, which a real plan folds.
		copy(expr.GetF().Args, args)
		exprs = append(exprs, expr)
	}
	expr := exprs[0]
	for _, next := range exprs[1:] {
		var err error
		expr, err = BindFuncExprImplByPlanExpr(context.Background(), "and", []*planpb.Expr{expr, next})
		require.NoError(t, err)
	}
	return estimateExprSelectivity(expr, builder, stats)
}

func numberedNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("n%d", i+1)
	}
	return names
}

// With the sample of ANALYZE the estimate is the fraction in the sample.
func TestStringSelectivityFromSample(t *testing.T) {
	names := numberedNames(2000)
	count := func(match func(v string) bool) float64 {
		n := 0
		for _, v := range names {
			if match(v) {
				n++
			}
		}
		return float64(n) / 2500
	}
	column := stringColumn{values: names, nulls: 500, sampled: true, overlap: -1}
	for predicate, want := range map[string]float64{
		"> n5":              count(func(v string) bool { return v > "n5" }),
		">= n5":             count(func(v string) bool { return v >= "n5" }),
		"< n3":              count(func(v string) bool { return v < "n3" }),
		"<= n3":             count(func(v string) bool { return v <= "n3" }),
		"between n4..n6":    count(func(v string) bool { return v >= "n4" && v <= "n6" }),
		">= n12 and < n13":  count(func(v string) bool { return v >= "n12" && v < "n13" }),
		"> n1 and <= n10":   count(func(v string) bool { return v > "n1" && v <= "n10" }),
		"like n12%":         count(func(v string) bool { return strings.HasPrefix(v, "n12") }),
		"like n1%":          count(func(v string) bool { return strings.HasPrefix(v, "n1") }),
		"like n12%9":        count(func(v string) bool { return strings.HasPrefix(v, "n12") }), // at most those with the prefix
		"like n%9":          defaultLikeSelectivity,
		"like %9":           defaultLikeSelectivity,
		"like n12":          1.0 / 2000,
		"like x%":           0.5 / 2500, // fewer than the sample can show
		"> z":               0.5 / 2500,
		"between n6..n4":    0.5 / 2500,
		">= n and <= n9999": 0.8,
	} {
		t.Run(predicate, func(t *testing.T) { require.InDelta(t, want, column.selectivity(t, predicate), 1e-6) })
	}
}

// A repeated value counts as often as it is there, however few values there are.
func TestStringSelectivityOfFewValues(t *testing.T) {
	values := make([]string, 0, 600)
	for i := range 600 {
		values = append(values, []string{"ECONOMY", "LARGE", "MEDIUM", "PROMO", "SMALL", "STANDARD"}[i%6]+" TIN")
	}
	sampled := stringColumn{values: values, sampled: true, overlap: -1}
	require.InDelta(t, 1.0/6, sampled.selectivity(t, "like PROMO%"), 1e-6)
	require.InDelta(t, 1.0/3, sampled.selectivity(t, "> PROMO TIN"), 1e-6)
	// Without the sample nothing shows that a sixth has the prefix. The histogram
	// of overlapping blocks must not make it look rare.
	// Values that differ in their first 8 bytes give the histogram distinct
	// boundaries.
	distinct := make([]string, len(values))
	for i, v := range values {
		distinct[i] = fmt.Sprintf("%.5s%03d", v, i)
	}
	for _, blind := range []stringColumn{
		{values: values, overlap: -1},
		{values: distinct, overlap: 0.9},
	} {
		if blind.overlap >= 0 {
			_, stats := blind.builder(t)
			require.NotNil(t, stats.ShuffleRangeMap["v"])
		}
		require.Equal(t, defaultLikeSelectivity, blind.selectivity(t, "like PROMO%"))
		require.GreaterOrEqual(t, blind.selectivity(t, "> PROMO TIN"), minStringPositionSelectivity)
	}
}

// Without the sample, only the position of a bound between the minimum and the
// maximum is known, and what lies outside of them.
func TestStringSelectivityFromMinMax(t *testing.T) {
	column := stringColumn{values: numberedNames(9999), nulls: 1111, overlap: -1}
	for predicate, want := range map[string][2]float64{
		">= n1":            {0.85, 0.9}, // all but the NULLs
		"> n5":             {0.4, 0.6},
		"< n3":             {0.1, 0.3},
		"> n99":            {0.08, 0.1}, // no less than the floor, without the NULLs
		"< a":              {0, 0.001},
		"> z":              {0, 0.001},
		"like x%":          {0, 0.001},
		"between x..y":     {0, 0.001},
		"like n123%":       {defaultLikeSelectivity, defaultLikeSelectivity},
		">= n12 and < n13": {0.05, 0.2}, // both apart, as before
	} {
		t.Run(predicate, func(t *testing.T) {
			got := column.selectivity(t, predicate)
			require.GreaterOrEqual(t, got, want[0])
			require.LessOrEqual(t, got, want[1])
		})
	}
	// The minimum and the maximum keep the same 6 bytes, prefix. A bound with
	// that prefix may be anywhere among the values, so it keeps the guess.
	split := stringColumn{values: twoPrefixes(), overlap: -1}
	require.Equal(t, defaultStringRangeSelectivity, split.selectivity(t, "< prefix5"))
	require.Equal(t, defaultLikeSelectivity, split.selectivity(t, "like prefix1%"))
	require.Equal(t, defaultStringRangeSelectivity, split.selectivity(t, "> prefix99"))
	require.Equal(t, defaultStringRangeSelectivity, split.selectivity(t, "< prefix5 and < prefix6"), "one interval")
	split.nulls = 990000
	require.InDelta(t, defaultLikeSelectivity/100, split.selectivity(t, "like prefix1%"), 1e-9, "of the values")
	split.nulls = 0
	// No value is lower than the minimum, so [a, b) is empty.
	edge := stringColumn{values: []string{"b", "z"}, nulls: 198, overlap: -1}
	require.InDelta(t, minStringRangeSelectivity/100, edge.selectivity(t, "like a%"), 1e-12)
	require.InDelta(t, minStringRangeSelectivity/100, edge.selectivity(t, "< b"), 1e-12)
	require.Greater(t, edge.selectivity(t, "<= b"), minStringRangeSelectivity/100)
	require.Equal(t, minStringRangeSelectivity, split.selectivity(t, "> prefixa"), "above the maximum")
	require.Equal(t, minStringRangeSelectivity, split.selectivity(t, "< prefix"), "below the minimum")
}

// twoPrefixes has as many values prefix1 as prefix9.
func twoPrefixes() []string {
	values := make([]string, 10000)
	for i := range values {
		values[i] = []string{"prefix1", "prefix9"}[i%2]
	}
	return values
}

func TestStringSelectivityFromHistogram(t *testing.T) {
	// The minimum and the maximum keep the same 6 bytes, the histogram all 8.
	split := make([]string, 0, 10000)
	for _, prefix := range []string{"prefix1", "prefix9"} {
		for _, last := range "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmn" {
			for range 100 {
				split = append(split, prefix+string(last))
			}
		}
	}
	histogram := stringColumn{values: split, overlap: 0.1}
	require.InDelta(t, 0.5, histogram.selectivity(t, "< prefix5"), 0.02)
	require.InDelta(t, 0.5, histogram.selectivity(t, "like prefix1%"), 0.02)
	require.InDelta(t, 0.36, histogram.selectivity(t, "< prefix1a"), 0.02) // 36 of the 100 values
	column := stringColumn{values: numberedNames(9999), overlap: 0.1}
	require.InDelta(t, 0.555, column.selectivity(t, "> n5"), 0.02)
	require.InDelta(t, 0.111, column.selectivity(t, "like n2%"), 0.02)
	require.InDelta(t, 0.111, column.selectivity(t, ">= n2 and < n3"), 0.02)
	require.Equal(t, minStringRangeSelectivity, column.selectivity(t, "like n1234%"), "narrower than the steps")
}

// A sample of the blocks counts where the histogram cannot tell, and the
// histogram where it can: there the sampled blocks may hold only some ranges.
func TestStringSelectivityFromBlockSample(t *testing.T) {
	names := numberedNames(9999)
	clustered := stringColumn{values: names, sampled: true, blocks: true, skew: true, overlap: 0.1}
	require.InDelta(t, 0.555, clustered.selectivity(t, "> n5"), 0.02)
	require.InDelta(t, 0.111, clustered.selectivity(t, "like n2%"), 0.02)
	// The same skewed sample, if it were uniform, would be believed.
	uniform := clustered
	uniform.blocks = false
	require.Less(t, uniform.selectivity(t, "> n5"), 0.01)
	for _, overlap := range []float64{0.9, -1} {
		scattered := stringColumn{values: names, sampled: true, blocks: true, overlap: overlap}
		require.InDelta(t, 1111.0/9999, scattered.selectivity(t, "like n2%"), 1e-6)
		require.InDelta(t, 111.0/9999, scattered.selectivity(t, "like n12%"), 1e-6)
	}
}

// sampleOf returns what ANALYZE keeps of the values, from a sample of more rows.
func sampleOf(t *testing.T, values []string) *pb.ByteRangeDistribution {
	sampler := analyzestats.NewByteRangeSampler(len(values))
	for i, v := range values {
		var id types.Rowid
		id[0], id[1] = byte(i), byte(i>>8)
		require.NoError(t, sampler.Observe(analyzestats.ByteRangePriority([32]byte{}, id), id[:], []byte(v), false))
	}
	d := sampler.Distribution(uint64(len(values)) * 10)
	require.NotNil(t, d)
	return d
}

// The sample keeps 64 bytes of a value. Where a kept value equals a bound of 64
// bytes or more, it may stand for values on either side of the bound: the guess
// counts there, within what the sample shows. Elsewhere the sample counts.
func TestSampledIntervalOfCutValues(t *testing.T) {
	p64 := strings.Repeat("p", analyzestats.ByteRangeValueBytes)
	long := make([]string, 2048)
	for i := range long {
		long[i] = fmt.Sprintf("%sx%d", p64, i)
	}
	d := sampleOf(t, long)
	for _, v := range d.Values {
		require.Equal(t, p64, string(v), "the sample keeps only the prefix")
	}
	bound := func(value string, inclusive bool) stringBound {
		return stringBound{set: true, inclusive: inclusive, value: []byte(value)}
	}
	all := float64(len(long)) / float64(d.SampleRows)
	const guess = 0.15
	for _, c := range []struct {
		name         string
		lower, upper stringBound
		want         float64
	}{
		// Every value is longer than p64.
		{"> p64, ambiguous", bound(p64, false), stringBound{}, guess},
		{">= p64, decided", bound(p64, true), stringBound{}, all},
		{"< p64, decided", stringBound{}, bound(p64, false), 0.5 / float64(d.SampleRows)},
		{"<= p64, ambiguous", stringBound{}, bound(p64, true), guess},
		// LIKE p64% and LIKE p64x%: a prefix of 64 bytes decides, one of 65 not.
		{"like 64-byte prefix", bound(p64, true), bound(p64[:63]+"q", false), all},
		{"like 65-byte prefix", bound(p64+"x", true), bound(p64+"y", false), guess},
		{"> 65 bytes", bound(p64+"x", false), stringBound{}, guess},
		// Bounds that differ within the first 64 bytes decide.
		{"> shorter", bound("p", false), stringBound{}, all},
		{"< other 64 bytes", stringBound{}, bound(strings.Repeat("q", 64), false), all},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.InDelta(t, c.want, sampledInterval(d, c.lower, c.upper, guess), 1e-9)
		})
	}

	// The guess stays within what the sample shows: half the values are p64
	// itself and below any longer bound, the other half are ambiguous.
	mixed := append(make([]string, 0, 2048), long[:1024]...)
	for range 1024 {
		mixed = append(mixed, "o"+p64[1:])
	}
	d = sampleOf(t, mixed)
	half := 1024 / float64(d.SampleRows)
	require.InDelta(t, half, sampledInterval(d, bound(p64, false), stringBound{}, 0.9), 1e-9, "at most the ambiguous half")
	require.InDelta(t, 0.1, sampledInterval(d, bound(p64, false), stringBound{}, 0.1), 1e-9)

	// Values shorter than 64 bytes are kept whole: strict bounds decide.
	short := sampleOf(t, numberedNames(2000))
	require.InDelta(t, 111.0/2000, sampledInterval(short, bound("n2", false), bound("n3", false), guess), 1e-9)
	require.InDelta(t, 1.0/2000, sampledInterval(short, bound("n1999", true), bound("n1999", true), guess), 1e-9)
}

// Only strings that compare in byte order can use their byte prefixes.
func TestStringStatsOfOtherColumns(t *testing.T) {
	for _, tc := range []struct {
		typ  planpb.Type
		want bool
	}{
		{planpb.Type{Id: int32(types.T_varchar), Width: 64}, true},
		{planpb.Type{Id: int32(types.T_char), Width: 64}, true},
		{planpb.Type{Id: int32(types.T_varchar), Width: 64, Charset: uint32(types.CharsetUTF8MB4UnicodeCI)}, false},
		{planpb.Type{Id: int32(types.T_int64)}, false},
	} {

		builder, _ := stringColumn{values: numberedNames(10), overlap: -1, typ: tc.typ}.builder(t)
		_, ok := builder.stringStatsOf(&planpb.ColRef{RelPos: 1, ColPos: 0, Name: "v"})
		require.Equal(t, tc.want, ok, tc.typ.String())
	}
}

func TestInterpolateString(t *testing.T) {
	at := func(value, low, high string) float64 {
		return interpolateString([]byte(value), []byte(low), []byte(high))
	}
	require.Zero(t, at("a", "b", "c"))
	require.Equal(t, 1.0, at("d", "b", "c"))
	require.InDelta(t, 0.5, at("n5", "n1", "n9"), 0.01)
	require.InDelta(t, 0.5, at("m", "a", "z"), 0.05)
	require.InDelta(t, 0.33, at("1994-0", "1992-0", "1998-0"), 0.02)
	// The order of positions is the order of the strings.
	names := numberedNames(3000)
	slices.Sort(names)
	last := 0.0
	for _, v := range names {
		p := at(v, names[0], names[len(names)-1])
		require.GreaterOrEqual(t, p, last, v)
		last = p
	}
	require.Equal(t, []byte("n12345"), storedStringPrefix(float64(stringPrefix64([]byte("n1234567")))))
	require.Equal(t, 0, bytes.Compare(storedStringPrefix(float64(stringPrefix64([]byte("n1")))), []byte("n1")))
}
