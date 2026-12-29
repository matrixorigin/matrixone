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

package fulltext2

import (
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func nestedParens(depth int, inner string, balanced bool) string {
	var b strings.Builder
	b.Grow(depth*2 + len(inner))
	for range depth {
		b.WriteByte('(')
	}
	b.WriteString(inner)
	if balanced {
		for range depth {
			b.WriteByte(')')
		}
	}
	return b.String()
}

func TestBooleanParserLimits(t *testing.T) {
	tok := tokenizer.NewSimpleTokenizer()

	t.Run("nesting_depth_boundary_balanced_and_unclosed", func(t *testing.T) {
		for _, balanced := range []bool{true, false} {
			ok63 := nestedParens(MaxBooleanNestingDepth-1, "alpha", balanced)
			ok64 := nestedParens(MaxBooleanNestingDepth, "alpha", balanced)
			bad65 := nestedParens(MaxBooleanNestingDepth+1, "alpha", balanced)

			require.NoError(t, ValidateBooleanPattern(ok63))
			require.NoError(t, ValidateBooleanPattern(ok64))
			_, err := ParseBoolean([]byte(ok64), tok)
			require.NoError(t, err)
			_, err = buildBooleanQuery(ok64, ParserDefault)
			require.NoError(t, err)

			err = ValidateBooleanPattern(bad65)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

			_, err = ParseBoolean([]byte(bad65), tok)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

			_, err = buildBooleanQuery(bad65, ParserDefault)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

			eligible, err := IsConjunctiveTermQuery([]byte(bad65), ParserDefault)
			require.False(t, eligible)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
		}
	})

	t.Run("massive_unclosed_parens_does_not_stack_overflow", func(t *testing.T) {
		huge := strings.Repeat("(", 1_000_000)
		err := ValidateBooleanPattern(huge)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		_, err = ParseBoolean([]byte(huge), tok)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		eligible, err := IsConjunctiveTermQuery([]byte(huge), ParserDefault)
		require.False(t, eligible)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
	})

	t.Run("clause_count_boundary_flat_and_groups", func(t *testing.T) {
		okFlat := strings.TrimSpace(strings.Repeat("a ", MaxBooleanClauses))
		badFlat := strings.TrimSpace(strings.Repeat("a ", MaxBooleanClauses+1))
		require.NoError(t, ValidateBooleanPattern(okFlat))
		err := ValidateBooleanPattern(badFlat)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		// Empty groups also count toward MaxBooleanClauses.
		okGroups := strings.Repeat("()", MaxBooleanClauses)
		badGroups := strings.Repeat("()", MaxBooleanClauses+1)
		require.NoError(t, ValidateBooleanPattern(okGroups))
		err = ValidateBooleanPattern(badGroups)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
	})

	t.Run("pattern_bytes_boundary", func(t *testing.T) {
		exact := strings.Repeat(" ", MaxBooleanPatternBytes-1) + "a"
		over := strings.Repeat(" ", MaxBooleanPatternBytes) + "a"
		require.Len(t, exact, MaxBooleanPatternBytes)
		require.Len(t, over, MaxBooleanPatternBytes+1)

		require.NoError(t, ValidateBooleanPattern(exact))
		err := ValidateBooleanPattern(over)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
	})

	t.Run("quoted_and_bareword_parens_preserved", func(t *testing.T) {
		quoted := `"` + strings.Repeat("(", MaxBooleanNestingDepth+20) + `alpha"`
		require.NoError(t, ValidateBooleanPattern(quoted))
		bare := "alpha" + strings.Repeat("(", MaxBooleanNestingDepth+20)
		require.NoError(t, ValidateBooleanPattern(bare))
	})

	t.Run("phrase_slots_boundary_boolean_nl_vs_bm25", func(t *testing.T) {
		okWords := strings.TrimSpace(strings.Repeat("w ", MaxPhraseSlots))
		badWords := strings.TrimSpace(strings.Repeat("w ", MaxPhraseSlots+1))

		// Quoted BOOLEAN phrase.
		_, err := ParseBoolean([]byte(`"`+okWords+`"`), tok)
		require.NoError(t, err)
		_, err = ParseBoolean([]byte(`"`+badWords+`"`), tok)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		_, err = buildBooleanQuery(`"`+okWords+`"`, ParserDefault)
		require.NoError(t, err)
		_, err = buildBooleanQuery(`"`+badWords+`"`, ParserDefault)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		// Index SearchQuery / StreamQuery / SearchText in NL mode.
		seg := buildDAATTestSegment(t, ParserDefault, []daatTestDoc{{1, "w", nil}})
		idx := NewIndex([]*Segment{seg}, nil)
		_, err = idx.SearchQuery([]byte(okWords), false, ParserDefault, BM25, 5, nil)
		require.NoError(t, err)
		_, err = idx.SearchQuery([]byte(badWords), false, ParserDefault, BM25, 5, nil)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		err = idx.StreamQuery([]byte(badWords), false, ParserDefault, BM25, nil, false, func(*vectorindex.SearchOutput) error { return nil })
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		_, err = idx.SearchText([]byte(badWords), tok, BM25, 5, nil)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		// BM25 bag-of-words is NOT a positional phrase and must still accept >512 words.
		_, err = idx.SearchBagOfWords([]byte(badWords), ParserDefault, BM25, 5, nil, 0)
		require.NoError(t, err)
	})
}

func TestBooleanLimitsEnforcedOnEmptyIndex(t *testing.T) {
	emptyIdx := NewIndex(nil, nil)
	badDepth := nestedParens(MaxBooleanNestingDepth+1, "alpha", true)
	badPhrase := strings.TrimSpace(strings.Repeat("w ", MaxPhraseSlots+1))

	// Direct Index APIs reject before globalN == 0 / k == 0 early returns.
	_, err := emptyIdx.SearchQuery([]byte(badDepth), true, ParserDefault, BM25, 0, nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

	err = emptyIdx.StreamQuery([]byte(badDepth), true, ParserDefault, BM25, nil, false, func(*vectorindex.SearchOutput) error { return nil })
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

	_, err = emptyIdx.SearchQuery([]byte(badPhrase), false, ParserDefault, BM25, 0, nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

	// Fulltext2Search (Search and SearchInto) rejects before NumDocs() == 0 early return.
	proc := newSearchProc(t)
	s := NewFulltext2Search(TableConfig{IndexTable: "__empty", Parser: ParserDefault})
	s.idx = emptyIdx
	s.loaded = true

	_, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte(badDepth), Boolean: true}, vectorindex.RuntimeConfig{Limit: 10})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

	err = s.SearchInto(proc, Fulltext2Query{Pattern: []byte(badDepth), Boolean: true}, vectorindex.RuntimeConfig{Limit: 10}, &vectorindex.SearchOutput{})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

	_, _, err = s.Search(proc, Fulltext2Query{Pattern: []byte(badPhrase), Boolean: false}, vectorindex.RuntimeConfig{Limit: 10})
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
}

func TestEvalPresenceAndLosslessGroupFlatteningParity(t *testing.T) {
	const numDocs = 256
	docs := make([]daatTestDoc, numDocs)
	vocab := []string{"alpha", "alpine", "beta", "gamma", "delta", "epsilon", "zeta", "eta"}
	for i := range docs {
		docs[i] = daatTestDoc{
			pk:   int64(i),
			text: fmt.Sprintf("%s %s %s", vocab[i%len(vocab)], vocab[(i*3)%len(vocab)], vocab[(i*5+1)%len(vocab)]),
		}
	}
	built := buildDAATTestSegment(t, ParserDefault, docs)
	loaded := loadDAATTestSegment(t, built)

	// Build a depth-32 nested multi-child unweighted group, a deep weighted single-child
	// chain, and a mixed weighted/unweighted group, plus nested MUST-NOT groups/prefixes.
	term := func(w string, weight float32) clause {
		return clause{kind: clauseTerm, terms: []string{w}, weight: weight}
	}
	deepUnweighted := term("alpha", 1.0)
	for d := 0; d < 32; d++ {
		w := vocab[d%len(vocab)]
		wt := float32(1.0)
		if d%5 == 0 {
			wt = weightGreater
		}
		deepUnweighted = clause{
			kind:     clauseGroup,
			weight:   1.0,
			children: []clause{deepUnweighted, term(w, wt)},
		}
	}
	deepSingleWeighted := term("beta", 1.0)
	for d := 0; d < 16; d++ {
		wt := float32(weightGreater)
		if d%2 == 1 {
			wt = weightLess
		}
		deepSingleWeighted = clause{
			kind:     clauseGroup,
			weight:   wt,
			children: []clause{deepSingleWeighted},
		}
	}
	mixedGroup := clause{
		kind:   clauseGroup,
		weight: 1.0,
		children: []clause{
			deepUnweighted,
			{kind: clauseGroup, weight: weightLess, children: []clause{term("gamma", 1.0), term("delta", weightGreater)}},
			deepSingleWeighted,
		},
	}

	for _, seg := range []*Segment{built, loaded} {
		idx := NewIndex([]*Segment{seg}, nil)
		gs := idx.newGlobalStats()
		for _, algo := range []ScoreAlgo{BM25, TfIdf} {
			for _, grp := range []clause{deepUnweighted, deepSingleWeighted, mixedGroup} {
				for _, scored := range []bool{false, true} {
					want, err := seg.evalClause(grp, algo, gs.avgdl(seg), gs, scored)
					require.NoError(t, err)
					got := make(map[int64]float32, len(want))
					require.NoError(t, seg.evalClauseInto(grp, algo, gs.avgdl(seg), gs, scored, func(ord int64, sc float32) {
						_, dup := got[ord]
						require.False(t, dup, "evalClauseInto must emit each doc at most once")
						got[ord] = sc
					}))
					require.Equal(t, len(want), len(got))
					for ord, sc := range want {
						gotScore, ok := got[ord]
						require.True(t, ok, "missing ord=%d", ord)
						if scored {
							require.Equal(t, math.Float32bits(sc), math.Float32bits(gotScore), "bit-identical score mismatch for ord=%d", ord)
						}
					}
				}
			}

			// Verify MUST-NOT nested group + prefix via evalPresenceInto matches evalClause oracle.
			mustNotGroup := clause{
				kind:   clauseGroup,
				weight: 1.0,
				children: []clause{
					{kind: clausePrefix, terms: []string{"alp"}, weight: 1.0},
					{kind: clauseGroup, weight: 1.0, children: []clause{term("delta", 1.0), term("zeta", 1.0)}},
				},
			}
			wantExcl, err := seg.evalClause(mustNotGroup, algo, gs.avgdl(seg), gs, false)
			require.NoError(t, err)
			gotExcl := newDocBitset(seg.numDocs())
			require.NoError(t, seg.evalPresenceInto(mustNotGroup, gs, gotExcl))
			gotCount := 0
			gotExcl.forEach(func(ord int) {
				gotCount++
				_, ok := wantExcl[int64(ord)]
				require.True(t, ok, "unexpected excluded ord %d", ord)
			})
			require.Equal(t, len(wantExcl), gotCount)
		}
	}

	// Verify flattening collapses depth-32 unweighted group to O(1) maxScratch and
	// evalPresenceInto allocates zero maxScratch buffers.
	// On a 65,536-doc segment, one maxScratch is 65536*4 + 1024*8 = 264 KiB; 32
	// simultaneous maxScratch buffers would exceed 8.4 MiB from a cold pool.
	const bigDocs = 65536
	bigList := make([]daatTestDoc, bigDocs)
	for i := range bigList {
		bigList[i] = daatTestDoc{pk: int64(i), text: vocab[i%len(vocab)]}
	}
	bigSeg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, bigList))
	bigIdx := NewIndex([]*Segment{bigSeg}, nil)
	bigGS := bigIdx.newGlobalStats()
	// Prime dfCache before measuring scratch memory.
	for _, w := range vocab {
		_ = bigGS.df(w)
	}

	// Drain sync.Pool via GC, then run depth-32 unweighted group once.
	runtime.GC()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, bigSeg.evalClauseInto(deepUnweighted, BM25, bigGS.avgdl(bigSeg), bigGS, true, func(int64, float32) {}))
	runtime.ReadMemStats(&after)
	flatBytes := after.TotalAlloc - before.TotalAlloc
	require.Less(t, flatBytes, uint64(512<<10),
		"depth-32 flattened group allocated %d bytes; expected ~1 maxScratch (~264 KiB), not O(depth) (~8.4 MiB)", flatBytes)

	// Drain sync.Pool via GC, then run MUST-NOT nested group via evalPresenceInto.
	mustNot := newDocBitset(bigSeg.numDocs())
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	require.NoError(t, bigSeg.evalPresenceInto(deepUnweighted, bigGS, mustNot))
	runtime.ReadMemStats(&after)
	presenceBytes := after.TotalAlloc - before.TotalAlloc
	require.Less(t, presenceBytes, uint64(64<<10),
		"evalPresenceInto allocated %d bytes; expected zero maxScratch (~264 KiB each)", presenceBytes)
}

const booleanBoundedStackChildEnv = "MO_TEST_FT2_BOOLEAN_BOUNDED_STACK_CHILD"

// TestBooleanDeepNestingBoundedStackSubprocess runs a 10M-'(' BOOLEAN payload inside a
// child process with an 8 MiB Go stack cap (modeled on pkg/sql/plan/recursive_reentry_test.go)
// so any regression to unbounded recursion crashes only the child instead of the test runner.
func TestBooleanDeepNestingBoundedStackSubprocess(t *testing.T) {
	if os.Getenv(booleanBoundedStackChildEnv) == "1" {
		debug.SetMaxStack(8 << 20)
		huge := strings.Repeat("(", 10_000_000)
		tok := tokenizer.NewSimpleTokenizer()

		err := ValidateBooleanPattern(huge)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		_, err = ParseBoolean([]byte(huge), tok)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		_, err = buildBooleanQuery(huge, ParserDefault)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)

		eligible, err := IsConjunctiveTermQuery([]byte(huge), ParserDefault)
		require.False(t, eligible)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
		return
	}

	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(exe, "-test.run=^TestBooleanDeepNestingBoundedStackSubprocess$")
	cmd.Env = append(os.Environ(), booleanBoundedStackChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "bounded-stack child failed:\n%s", string(out))
}
