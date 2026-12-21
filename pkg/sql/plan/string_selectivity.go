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
	"encoding/binary"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	analyzestats "github.com/matrixorigin/matrixone/pkg/statistics/analyze"
)

const (
	// defaultLikeSelectivity is the guess for a pattern that nothing is known about.
	defaultLikeSelectivity = 0.2
	// defaultStringRangeSelectivity is the guess for a range that nothing is
	// known about, as for any column without a minimum and maximum.
	defaultStringRangeSelectivity = 0.1
	// minStringRangeSelectivity keeps an interval that the statistics cannot
	// resolve, because it is narrower than their steps, from being taken for empty.
	minStringRangeSelectivity = 0.0005
	// minStringPositionSelectivity is the same for a one-sided range if the
	// position of its bound is only interpolated. Such a position can be off by a
	// tenth of the rows and more.
	minStringPositionSelectivity = 0.1
	// maxStringHistogramOverlap is the overlap of the blocks' key ranges up to
	// which the histogram shows where the rows are. With more overlap it spreads
	// them evenly between the minimum and the maximum, and a narrow interval such
	// as LIKE 'PROMO%' over a few hundred distinct values looks empty.
	maxStringHistogramOverlap = 0.3
)

// stringBound is one end of an interval of strings in byte order.
type stringBound struct {
	set, inclusive bool
	value          []byte
}

// stringStats finds the position of a string among the values of a column.
type stringStats struct {
	table *plan.TableDef
	col   *plan.ColDef
	stats *pb.StatsInfo
}

// stringStatsOf returns the statistics of a string column whose values compare
// in byte order.
func (builder *QueryBuilder) stringStatsOf(col *plan.ColRef) (stringStats, bool) {
	w := builder.getStatsInfoByCol(col)
	if w == nil || w.GetStats() == nil {
		return stringStats{}, false
	}
	table := builder.tag2Table[col.RelPos]
	if table == nil || int(col.ColPos) >= len(table.Cols) {
		return stringStats{}, false
	}
	def := table.Cols[col.ColPos]
	if !types.T(def.Typ.Id).IsMySQLString() || types.IsUnicodeCollation(uint8(def.Typ.Charset)) {
		return stringStats{}, false
	}
	return stringStats{table: table, col: def, stats: w.GetStats()}, true
}

// interval estimates the fraction of all rows whose value is in an interval.
// guess is used where the sample cannot tell, within what the sample shows.
func (s stringStats) interval(lower, upper stringBound, guess float64) (float64, bool) {
	d := s.sample()
	position, resolves := s.position()
	// Values from a sample of the blocks come together where blocks hold ranges
	// of the column. There the histogram, which covers all blocks, shows more.
	if d != nil && (!d.BlockSample || position == nil || !resolves) {
		return sampledInterval(d, lower, upper, guess), true
	}
	if position == nil {
		return 0, false
	}
	from, to, outside, known := 0.0, 1.0, false, true
	if lower.set {
		var side int
		from, side, known = position(lower.value)
		outside = side == aboveAll
	}
	if upper.set {
		at, side, ok := position(upper.value)
		empty := side == belowAll || side == atMinimum && !upper.inclusive
		to, outside, known = at, outside || empty, known && ok
	}
	least := minStringRangeSelectivity
	if !outside && !known {
		return guess * s.notNull(), true
	}
	if !outside && !resolves && lower.set && upper.set {
		return 0, false
	}
	if !outside && !resolves {
		least = minStringPositionSelectivity
	}
	return max(to-from, least) * s.notNull(), true
}

func (s stringStats) notNull() float64 {
	nulls := float64(s.stats.NullCntMap[s.col.Name])
	if s.stats.TableCnt <= 0 || nulls > s.stats.TableCnt {
		return 1
	}
	return 1 - nulls/s.stats.TableCnt
}

// sample returns the values that ANALYZE sampled, if they describe the column as
// it is now.
func (s stringStats) sample() *pb.ByteRangeDistribution {
	d := s.stats.ByteRangeMap[s.col.Name]
	if !byteRangeDescribes(d, s.table, s.col) || d.SampleRows == 0 || uint64(len(d.Values)) > d.SampleRows {
		return nil
	}
	return d
}

func sampledInterval(d *pb.ByteRangeDistribution, lower, upper stringBound, guess float64) float64 {
	// The sample keeps the first ByteRangeValueBytes bytes of a value. A kept
	// value of that length equal to a bound cut to that length may stand for a
	// longer value on either side of the bound, unless the bound is that long
	// and its own value counts as in the interval for a lower bound and out of
	// it for an upper one. edges returns where the values equal to the cut bound
	// begin and end, and whether they are ambiguous.
	edges := func(bound stringBound, through bool) (begin, end int, ambiguous bool) {
		value := bound.value[:min(len(bound.value), analyzestats.ByteRangeValueBytes)]
		begin, _ = slices.BinarySearchFunc(d.Values, value, bytes.Compare)
		end = begin
		for end < len(d.Values) && bytes.Equal(d.Values[end], value) {
			end++
		}
		cut := len(value) == analyzestats.ByteRangeValueBytes
		return begin, end, end > begin && cut && (through || len(bound.value) > len(value))
	}
	// [fromIn, toIn) counts the ambiguous values as in the interval, [fromOut,
	// toOut) as out of it.
	fromIn, fromOut, toIn, toOut := 0, 0, len(d.Values), len(d.Values)
	if lower.set {
		begin, end, ambiguous := edges(lower, !lower.inclusive)
		switch {
		case ambiguous:
			fromIn, fromOut = begin, end
		case lower.inclusive:
			fromIn, fromOut = begin, begin
		default:
			fromIn, fromOut = end, end
		}
	}
	if upper.set {
		begin, end, ambiguous := edges(upper, upper.inclusive)
		switch {
		case ambiguous:
			toIn, toOut = end, begin
		case upper.inclusive:
			toIn, toOut = end, end
		default:
			toIn, toOut = begin, begin
		}
	}
	rows := float64(d.SampleRows)
	least, most := float64(max(toOut-fromOut, 0)), float64(max(toIn-fromIn, 0))
	if least < most {
		return min(max(guess, least/rows), most/rows)
	}
	if least == 0 && !d.CompleteSample {
		least = 0.5 // fewer than the sample can show
	}
	return least / rows
}

// Where a string is provably among the values of a column.
const (
	belowAll  = -2 // lower than every value
	atMinimum = -1 // no higher than every value
	inside    = 0
	aboveAll  = 1 // higher than every value
)

// position returns a function that estimates the fraction of the values that are
// not NULL and lower than a string, and its side. known is false if the
// statistics cannot place the string at all. resolves reports whether the
// difference of two positions is meaningful, too, or only a position itself.
func (s stringStats) position() (position func(value []byte) (at float64, side int, known bool), resolves bool) {
	minValue, hasMin := s.stats.MinValMap[s.col.Name]
	maxValue, hasMax := s.stats.MaxValMap[s.col.Name]
	if !hasMin || !hasMax || !(minValue > 0) || !(minValue < maxValue) || maxValue >= math.MaxUint64 {
		return nil, false
	}
	low, high := storedStringPrefix(minValue), storedStringPrefix(maxValue)
	between := func(value []byte) (float64, bool) {
		// A string with the kept prefix of the minimum or the maximum may be
		// anywhere among the values with that prefix.
		cut := value[:min(len(value), storedStringPrefixBytes)]
		known := !bytes.Equal(cut, low) && !bytes.Equal(cut, high)
		return interpolateString(cut, low, high), known
	}
	if h := s.stats.ShuffleRangeMap[s.col.Name]; h != nil && len(h.StringResult) > 0 {
		resolves = h.Overlap <= maxStringHistogramOverlap
		between = func(value []byte) (float64, bool) {
			i, _ := slices.BinarySearch(h.StringResult, stringPrefix64(value))
			return float64(i) / float64(len(h.StringResult)+1), true
		}
	}
	return func(value []byte) (float64, int, bool) {
		// The minimum and the maximum are the first 8 bytes of a value as a
		// float64. Rounding keeps their order, so a string whose first 8 bytes
		// round to a lower or higher number is lower or higher than all values.
		switch prefix := float64(stringPrefix64(value)); {
		case prefix < minValue:
			return 0, belowAll, true
		case prefix > maxValue:
			return 1, aboveAll, true
		case bytes.Equal(value, low):
			// The minimum begins with the string.
			return 0, atMinimum, true
		}
		at, known := between(value)
		return at, inside, known
	}, resolves
}

func stringPrefix64(value []byte) uint64 {
	var prefix [8]byte
	copy(prefix[:], value)
	return binary.BigEndian.Uint64(prefix[:])
}

// storedStringPrefixBytes is the length of the string prefix that the minimum and
// the maximum of a column, which are float64, keep exactly.
const storedStringPrefixBytes = 6

func storedStringPrefix(stored float64) []byte {
	var prefix [8]byte
	binary.BigEndian.PutUint64(prefix[:], uint64(stored))
	return bytes.TrimRight(prefix[:storedStringPrefixBytes], "\x00")
}

// interpolateString places a string between two others. It reads what follows
// their common prefix as the digits of a number, over the characters that such
// strings are likely to have: bytes are far from evenly used.
func interpolateString(value, low, high []byte) float64 {
	if bytes.Compare(value, low) <= 0 {
		return 0
	}
	if bytes.Compare(value, high) >= 0 {
		return 1
	}
	common := 0
	for common < len(low) && common < len(high) && low[common] == high[common] {
		common++
	}
	value, low, high = value[min(common, len(value)):], low[common:], high[common:]
	first, last := byte(255), byte(0)
	widen := func(from, to byte) { first, last = min(first, from), max(last, to) }
	for _, s := range [][]byte{value, low, high} {
		for _, c := range s {
			switch {
			case c >= '0' && c <= '9':
				widen('0', '9')
			case c >= 'a' && c <= 'z':
				widen('a', 'z')
			case c >= 'A' && c <= 'Z':
				widen('A', 'Z')
			default:
				widen(c, c)
			}
		}
	}
	if first > last {
		return 0
	}
	base := float64(last-first) + 2 // the end of a string comes before every character
	number := func(s []byte) float64 {
		n, unit := 0.0, 1.0
		for _, c := range s {
			unit /= base
			n += float64(c-first+1) * unit
		}
		return n
	}
	from, to := number(low), number(high)
	if !(from < to) {
		return 0
	}
	return min(max((number(value)-from)/(to-from), 0), 1)
}

// stringRangeBounds collects the interval of the range predicates on one string
// column, which all have to hold.
func stringRangeBounds(exprs []*plan.Expr) (lower, upper stringBound, ok bool) {
	literal := func(expr *plan.Expr) ([]byte, bool) {
		lit := expr.GetLit()
		if lit == nil || lit.Isnull {
			return nil, false
		}
		value, isString := lit.Value.(*plan.Literal_Sval)
		if !isString {
			return nil, false
		}
		return []byte(value.Sval), true
	}
	tighten := func(bound *stringBound, value []byte, inclusive bool, sign int) {
		c := sign * bytes.Compare(value, bound.value)
		if !bound.set || c > 0 {
			*bound = stringBound{set: true, inclusive: inclusive, value: value}
		} else if c == 0 {
			bound.inclusive = bound.inclusive && inclusive
		}
	}
	for _, expr := range exprs {
		fn := expr.GetF()
		if fn == nil || len(fn.Args) < 2 {
			return lower, upper, false
		}
		value, isString := literal(fn.Args[1])
		if !isString {
			return lower, upper, false
		}
		switch fn.Func.ObjName {
		case ">", ">=":
			tighten(&lower, value, fn.Func.ObjName == ">=", 1)
		case "<", "<=":
			tighten(&upper, value, fn.Func.ObjName == "<=", -1)
		case "between":
			if len(fn.Args) != 3 {
				return lower, upper, false
			}
			high, isString := literal(fn.Args[2])
			if !isString {
				return lower, upper, false
			}
			tighten(&lower, value, true, 1)
			tighten(&upper, high, true, -1)
		default:
			return lower, upper, false
		}
	}
	return lower, upper, true
}

// estimateStringRangeSelectivity estimates range predicates on one string
// column together.
func (builder *QueryBuilder) estimateStringRangeSelectivity(exprs []*plan.Expr, col *plan.ColRef) (float64, bool) {
	s, ok := builder.stringStatsOf(col)
	if !ok {
		return 0, false
	}
	lower, upper, ok := stringRangeBounds(exprs)
	if !ok {
		return 0, false
	}
	return s.interval(lower, upper, defaultStringRangeSelectivity)
}

// estimateLikeSelectivity estimates LIKE with a literal pattern. What follows
// the first wildcard can only select fewer of the rows with the prefix before it.
func (builder *QueryBuilder) estimateLikeSelectivity(expr *plan.Expr) float64 {
	fn := expr.GetF()
	if builder == nil || len(fn.Args) != 2 || fn.Args[0].GetCol() == nil {
		return defaultLikeSelectivity
	}
	lit := fn.Args[1].GetLit()
	if lit == nil || lit.Isnull {
		return defaultLikeSelectivity
	}
	pattern, isString := lit.Value.(*plan.Literal_Sval)
	if !isString {
		return defaultLikeSelectivity
	}
	prefix, wildcard, _, pure := likeLiteralPrefix(pattern.Sval)
	if !wildcard {
		if ndv := getExprNdv(expr, builder); ndv > 0 {
			return safeSelectivityRatio(1, ndv)
		}
		return defaultLikeSelectivity
	}
	upper, finite := stringPrefixSuccessor(prefix, true)
	if !finite {
		return defaultLikeSelectivity
	}
	s, ok := builder.stringStatsOf(fn.Args[0].GetCol())
	if !ok {
		return defaultLikeSelectivity
	}
	sel, ok := s.interval(stringBound{set: true, inclusive: true, value: []byte(prefix)}, stringBound{set: true, value: []byte(upper)}, defaultLikeSelectivity)
	if !ok || !pure && sel > defaultLikeSelectivity {
		return defaultLikeSelectivity
	}
	return sel
}
