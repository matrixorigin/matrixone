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
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var likeSweepTestType = types.NewWithCharset(types.T_varchar, 65535, 0, types.CharsetUTF8)

type likeTestFn func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error

func newLikeSweepColumn(t testing.TB, proc *process.Process, rows []string, isNull func(i int) bool) *vector.Vector {
	col := vector.NewVec(likeSweepTestType, proc.Mp())
	t.Cleanup(func() { col.Free(proc.Mp()) })
	for i, row := range rows {
		require.NoError(t, vector.AppendBytes(col, []byte(row), isNull != nil && isNull(i), proc.Mp()))
	}
	return col
}

// likeAnswers returns the answer of every row: "0", "1" or "NULL".
func likeAnswers(t testing.TB, proc *process.Process, fn likeTestFn, col *vector.Vector, pattern string) []string {
	rows := col.Length()
	pat, err := vector.NewConstBytes(likeSweepTestType, []byte(pattern), rows, proc.Mp())
	require.NoError(t, err)
	defer pat.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
	defer result.Free()
	require.NoError(t, result.PreExtendAndReset(rows))
	// The buffer of a result is reused, so it can hold old answers.
	for i, old := 0, vector.MustFixedColNoTypeCheck[bool](result.GetResultVector()); i < len(old); i++ {
		old[i] = true
	}
	require.NoError(t, fn([]*vector.Vector{col, pat}, result, proc, rows))
	values := vector.MustFixedColNoTypeCheck[bool](result.GetResultVector())
	answers := make([]string, rows)
	for i := range answers {
		answers[i] = "0"
		if result.GetResultVector().GetNulls().Contains(uint64(i)) {
			answers[i] = "NULL"
		} else if values[i] {
			answers[i] = "1"
		}
	}
	return answers
}

func likeSweepRandomRows(rng *rand.Rand, n, nonASCIIEvery int) []string {
	words := []string{"special", "requests", "SPECIAL", "Requests", "specia", "equests", "s", "l", "sl", "sxxxxxl",
		"furiously", "carefully final", "pinto beans", ".", "ssssss", "aaaaaaaaaaaaaaab", strings.Repeat("a", 40)}
	other := []string{"spécial", "ſpecial", "requêsts", "ß", "中文", "\xff", "\xe4", "K", "é"}
	rows := make([]string, n)
	for i := range rows {
		var b strings.Builder
		for range rng.Intn(12) {
			if nonASCIIEvery > 0 && rng.Intn(6*nonASCIIEvery) == 0 {
				b.WriteString(other[rng.Intn(len(other))])
			}
			b.WriteString(words[rng.Intn(len(words))])
			b.WriteString(" "[:rng.Intn(2)])
		}
		rows[i] = b.String()
	}
	return rows
}

// likeFoldedAnswers searches the segments of '%segment%...%' one after the other
// in each folded row.
func likeFoldedAnswers(col *vector.Vector, pattern string, fold likeFoldMode) []string {
	segments := strings.Split(string(likeFoldValue(fold, []byte(pattern))), "%")
	answers := make([]string, col.Length())
	for i := range answers {
		if col.GetNulls().Contains(uint64(i)) {
			answers[i] = "NULL"
			continue
		}
		row := string(likeFoldValue(fold, col.GetBytesAt(i)))
		answers[i] = "1"
		for _, segment := range segments {
			_, rest, ok := strings.Cut(row, segment)
			if !ok {
				answers[i] = "0"
				break
			}
			row = rest
		}
	}
	return answers
}

// Rows in every order and layout, against a search in each folded row.
func TestLikeSweepAgainstFoldedRows(t *testing.T) {
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	rng := rand.New(rand.NewSource(1))
	long := strings.Repeat("slyly final packages sleep. ", 1500)
	columns := map[string]*vector.Vector{}
	for name, rows := range map[string][]string{
		"ASCII":               likeSweepRandomRows(rng, 2000, 0),
		"a few non-ASCII":     likeSweepRandomRows(rng, 2000, 100),
		"many non-ASCII":      likeSweepRandomRows(rng, 2000, 2),
		"smallest batch":      likeSweepRandomRows(rng, likeSweepMinRows, 20),
		"under a batch":       likeSweepRandomRows(rng, likeSweepMinRows-1, 20),
		"runs above the size": slices.Repeat([]string{long, long + "special", "special" + long + "requests", long + "spécial requests" + long, "x"}, 16),
		"overlapping parts":   slices.Repeat([]string{"xxxxxxxxxxxxxxxxxxxxxxxxxxxab", "xxxxxxxxxxxxxxxxxxxxxxxxxxxabb", "xxxxxxxxxxxxxxxxxxxxxxxxxxx", "xxxxxxxxxxxxxxxxxxxxxxxxxxx", "xxxxxxxxxxxxxxxxxxxxxxxxxxx"}, 60),
		"one run, Chinese":    slices.Repeat([]string{"这是一个没有匹配的中文句子", "这是一个中文句子 special requests"}, 60),
		"short and Chinese":   slices.Repeat([]string{"short", "special", "这是一个中文句子 special requests"}, 100),
		"false candidates":    slices.Repeat([]string{strings.Repeat("spxcial ", 9), strings.Repeat("spxcial ", 9) + "special requests"}, 100),
		"repeated letters":    slices.Repeat([]string{strings.Repeat("a", 300), strings.Repeat("a", 100) + "b", strings.Repeat("a", 90) + "é", strings.Repeat("a", 60) + "b" + strings.Repeat("a", 60)}, 100),
	} {
		columns[name] = newLikeSweepColumn(t, proc, rows, nil)
		columns[name+", NULLs"] = newLikeSweepColumn(t, proc, rows, func(i int) bool { return i%5 == 3 })
		// Rows that become NULL keep their bytes in the area.
		set := newLikeSweepColumn(t, proc, rows, nil)
		for i := 1; i < len(rows); i += 3 {
			set.GetNulls().Add(uint64(i))
		}
		columns[name+", set to NULL"] = set
		columns[name+", all NULL"] = newLikeSweepColumn(t, proc, rows, func(int) bool { return true })

		shuffled := newLikeSweepColumn(t, proc, rows, nil)
		col, _ := vector.MustVarlenaRawData(shuffled)
		rng.Shuffle(len(col), func(i, j int) { col[i], col[j] = col[j], col[i] })
		columns[name+", shuffled"] = shuffled

		repeated := newLikeSweepColumn(t, proc, rows, nil)
		col, _ = vector.MustVarlenaRawData(repeated)
		for i := 7; i < len(col); i += 7 {
			col[i] = col[i-1]
		}
		columns[name+", repeated rows"] = repeated

		filtered := newLikeSweepColumn(t, proc, rows, nil)
		var kept []int64
		for i := range rows {
			if i%40 < 25 {
				kept = append(kept, int64(i))
			}
		}
		require.NoError(t, filtered.ShrinkByRows(kept, proc.Mp()))
		columns[name+", filtered"] = filtered
	}
	patterns := []string{
		"%special%", "%special%requests%", "%requests%special%", "%s%", "%s%l%", "%sl%", "%ab%b%", "% %", "%.%", "%sp%ec%ia%l%",
		"%special%%requests%", "%%special%s%", "%carefully final%", "%sxxxxxl%", "%aaaaaaaaaaaaaaab%", "%a%b%", "%k%", "%ſpecial%",
		"%" + strings.Repeat("a", 30) + "b" + strings.Repeat("a", 30) + "%", "%aaaaabaaaaaaaaa%",
	}
	for name, col := range columns {
		for _, pattern := range patterns {
			for _, tc := range []struct {
				name string
				fold likeFoldMode
				fn   likeTestFn
			}{{"LIKE", likeFoldGeneralCI, op.likeFn}, {"ILIKE", likeFoldILike, op.iLikeFn}} {
				want := likeFoldedAnswers(col, pattern, tc.fold)
				got := likeAnswers(t, proc, tc.fn, col, pattern)
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("%s, %s %q, row %d %q: got %s, want %s", name, tc.name, pattern, i, col.GetBytesAt(i), got[i], want[i])
					}
				}
			}
		}
	}
}

// The last starts of a run are not swept. They can lie in several rows, after a
// row that is answered, and at every distance from the run's start. NULL rows
// inside the run have bytes elsewhere in the area.
func TestLikeSweepEndOfRun(t *testing.T) {
	proc := newLikeTestProcess(t)
	op := newOpBuiltInRegexp()
	segment := strings.Repeat("ab", 14)
	other := strings.Repeat("x", 27)
	for pad := range 16 {
		for _, end := range [][]string{{segment}, {segment, segment}, {segment, other, segment}, {segment + other, segment}, {segment, other}, {other + "ab", segment[2:] + "xx"}} {
			rows := append(slices.Repeat([]string{other}, 40), other+strings.Repeat("y", pad))
			rows = append(append(rows, "", "short"), end...)
			isNull := func(i int) bool { return rows[i] == "" }
			col := newLikeSweepColumn(t, proc, rows, isNull)
			varlenas, _ := vector.MustVarlenaRawData(col)
			for i := range rows {
				if isNull(i) {
					varlenas[i] = varlenas[len(rows)-1]
				}
			}
			for _, pattern := range []string{"%" + segment + "%", "%abab%", "%ab%x%", "%short%"} {
				require.Equal(t, likeFoldedAnswers(col, pattern, likeFoldGeneralCI), likeAnswers(t, proc, op.likeFn, col, pattern), "pad %d, end %q, %q", pad, end, pattern)
			}
		}
	}
}

func sweepForTest(t *testing.T, rows []string, segments ...string) *likeSweep {
	proc := newLikeTestProcess(t)
	col, area := vector.MustVarlenaRawData(newLikeSweepColumn(t, proc, rows, nil))
	w := &likeSweep{fold: likeRowFolder(likeFoldGeneralCI), col: col, area: area, out: make([]bool, len(rows))}
	for _, s := range segments {
		w.subpats = append(w.subpats, []byte(s))
	}
	var ok bool
	w.segments, ok = asciiSegments(w.subpats, likeFoldGeneralCI)
	require.True(t, ok)
	return w
}

// The sweep leaves the rest of a batch on which it does not pay to the row
// search, and answers every other batch to the end.
func TestLikeSweepEndsWhenItDoesNotPay(t *testing.T) {
	const n = 8000
	const comment = "carefully final deposits detect slyly special requests"
	same := func(row string) func(int) string { return func(int) string { return row } }
	every := func(k int, row string) func(int) string {
		return func(i int) string {
			if i%k == 0 {
				return row
			}
			return comment
		}
	}
	for _, tc := range []struct {
		name     string
		row      func(i int) string
		segments []string
		ends     bool
	}{
		{"ASCII", same(comment), []string{"GREEN"}, false},
		{"the segment in every row", same(comment), []string{"SPECIAL"}, false},
		{"two segments in every row", same(comment), []string{"SPECIAL", "REQUESTS"}, true},
		{"one row in 100 is not ASCII", every(100, comment+"é"), []string{"GREEN"}, false},
		{"one row in 4 is not ASCII", every(4, comment+"é"), []string{"GREEN"}, true},
		{"Chinese", same("这是一个没有任何匹配的中文句子"), []string{"GREEN"}, true},
		{"one row in 10 is short", every(10, "short"), []string{"GREEN"}, false},
		{"short rows", same("short"), []string{"GREEN"}, true},
		{"false candidates", same(strings.Repeat("a", 100)), []string{strings.Repeat("A", 20) + "B" + strings.Repeat("A", 40)}, true},
	} {
		rows := make([]string, n)
		for i := range rows {
			rows[i] = tc.row(i)
		}
		answered, err := sweepForTest(t, rows, tc.segments...).batch(context.Background())
		require.NoError(t, err, tc.name)
		if tc.ends {
			require.Less(t, answered, 200, tc.name)
		} else {
			require.Equal(t, n, answered, tc.name)
		}
	}
}

// skipClean stops no later than the first candidate or non-ASCII byte, wherever
// it is, and only for one in the 16 starts it returns or at the end.
func TestLikeSweepSkipClean(t *testing.T) {
	for _, needle := range []string{"S", "AB", "SPECIAL", strings.Repeat("LONG", 10)} {
		s, ok := newASCIISegment([]byte(needle), true)
		require.True(t, ok)
		for size := range 120 {
			area := []byte(strings.Repeat("x", size))
			for from := range size {
				i := skipClean(area, from, &s)
				require.True(t, i == from || (i-from)%16 == 0 && i <= size, "size %d from %d: %d", size, from, i)
			}
			for at := range size {
				for _, put := range []string{strings.ToLower(needle), "\x80", "\xff"} {
					if at+len(put) > size {
						continue
					}
					marked := slices.Clone(area)
					copy(marked[at:], put)
					require.LessOrEqual(t, skipClean(marked, 0, &s), at, "size %d, %q at %d", size, put, at)
				}
			}
		}
	}
}

func TestLikeSweepCanceled(t *testing.T) {
	w := sweepForTest(t, slices.Repeat([]string{"carefully final deposits detect slyly"}, 300), "SPECIAL")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := w.batch(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func BenchmarkLikeSweep(b *testing.B) {
	const n = 8192
	comments := []string{
		"furiously special foxes haggle furiously blithely ironic deposits",
		"slyly final packages sleep. carefully express requests nag",
		"special pinto beans use quickly furiously regular theodolites",
		"silent deposits sleep slyly. bold, silent sheaves wake",
		"blithely even accounts are", "pending foxes wake", "quickly regular ideas above the ironic instructions",
	}
	proc := newLikeTestProcess(b)
	op := newOpBuiltInRegexp()
	for _, bc := range []struct {
		name string
		row  func(i int) string
	}{
		{"ASCII", func(i int) string { return comments[i%len(comments)] }},
		{"one row in 100 not ASCII", func(i int) string { return comments[i%len(comments)] + "éa"[2*min(i%100, 1):] }},
		{"Chinese", func(int) string { return "这是一个没有任何匹配的中文句子，用来测试处理速度" }},
	} {
		rows := make([]string, n)
		for i := range rows {
			rows[i] = bc.row(i)
		}
		col := newLikeSweepColumn(b, proc, rows, nil)
		pat, err := vector.NewConstBytes(likeSweepTestType, []byte("%special%requests%"), n, proc.Mp())
		require.NoError(b, err)
		result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
		b.Run(bc.name, func(b *testing.B) {
			for b.Loop() {
				if err := result.PreExtendAndReset(n); err != nil {
					b.Fatal(err)
				}
				if err := op.likeFn([]*vector.Vector{col, pat}, result, proc, n); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/row")
		})
		result.Free()
		pat.Free(proc.Mp())
	}
}
