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
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

// The reference records every public query path's rows and float32 score bits as
// produced by the code that wrote it, and checks the current code against it:
// - a ranked query with no limit and every stream must match the record exactly;
// - a ranked query with limit k must return min(k, matches) rows, the rows scoring above
//   its k-th score must be exactly the recorded rows above that score, and the rows at
//   the k-th score must be recorded rows with the same bits;
// - every result must be the same at 1 and 4 search threads.
// The record is kept outside the repository. Write it with the code to compare against,
// then check the current code:
//   go test -run TestReference ./pkg/fulltext2/ -reference-dir=DIR -update-reference
//   go test -run TestReference ./pkg/fulltext2/ -reference-dir=DIR
// Without -reference-dir the test is skipped.

var (
	referenceDir    = flag.String("reference-dir", "", "directory of the reference record")
	updateReference = flag.Bool("update-reference", false, "write the reference record")
)

const refAll = 1 << 20

var refLimits = []int{1, 7, 25}

type refRow struct {
	key  string
	bits uint32
}

func (r refRow) String() string { return fmt.Sprintf("%s %08x", r.key, r.bits) }

type refQuery struct {
	name    string
	kind    string // nl, bool, bow, json
	pattern string
	cutoff  float64
	filter  string // "", "pk", "include", "range"
}

type refLayout struct {
	name    string
	parser  string
	hashed  bool // record a digest per query instead of its rows
	build   func(t *testing.T) *Index
	queries []refQuery
}

// --- corpora -------------------------------------------------------------------

// refWord draws a word from a skewed 60-word vocabulary, a 40-term prefix family
// ("pre..."), and a 1200-term family ("wz...") that is wider than the 1024-term limit.
func refWord(r *rand.Rand) string {
	switch x := r.IntN(100); {
	case x < 70:
		// skewed: low ids are common
		f := r.Float64()
		return fmt.Sprintf("w%d", int(60*f*f))
	case x < 85:
		return fmt.Sprintf("pre%c%c", 'a'+rune(r.IntN(5)), 'a'+rune(r.IntN(8)))
	default:
		return fmt.Sprintf("wz%04d", r.IntN(1200))
	}
}

func refText(r *rand.Rand, pk int64) string {
	n := 4 + r.IntN(24)
	w := make([]string, n)
	for i := range w {
		w[i] = refWord(r)
	}
	switch pk % 50 {
	case 7: // a term repeated past the stored tf cap
		for i := 0; i < 300; i++ {
			w = append(w, "rep")
		}
	case 8:
		w = append(w, "rep", "rep", "w1", "w2")
	case 9: // exact and prefix phrase slots in sequence
		w = append(w, "w2", "preab", "w3", "w4", "w5")
	}
	return strings.Join(w, " ")
}

// refInclude is the INCLUDE value: NULL for every 11th pk.
func refInclude(pk int64) any {
	if pk%11 == 0 {
		return nil
	}
	return pk * 7
}

func refSegment(t *testing.T, id string, pkType types.T, seed uint64, pks []int64, opts ...BuildOpt) *Segment {
	t.Helper()
	tokenize, err := CdcTokenizer(ParserDefault)
	require.NoError(t, err)
	opts = append(opts, WithIncludeTypes([]int32{int32(types.T_int64)}))
	b := NewBuilder(id, int32(pkType), opts...)
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	for _, pk := range pks {
		var key any = pk
		if pkType == types.T_varchar {
			key = fmt.Sprintf("k%05d", pk)
		}
		wps, err := tokenize(refText(r, pk))
		require.NoError(t, err)
		b.SetDoc(key, wps, []any{refInclude(pk)})
	}
	seg, err := b.Finish()
	require.NoError(t, err)
	return seg
}

func refLoad(t *testing.T, seg *Segment) *Segment {
	t.Helper()
	blob, err := seg.Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize(seg.Id, bytes.NewReader(blob))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, loaded.dict.Close()) })
	return loaded
}

func refRange(lo, hi int64) []int64 {
	out := make([]int64, 0, hi-lo)
	for i := lo; i < hi; i++ {
		out = append(out, i)
	}
	return out
}

// refMultiIndex has five segments over pks 0..399: build-side and loaded segments,
// a newer segment superseding pks 0..29, a same-recency duplicate of pks 300..309
// (the first segment in index order wins), deletes of pks 100..119 (newer) and of
// pks 120..124 at the same recency as their segment (no effect).
func refMultiIndex(t *testing.T, pkType types.T, opts ...BuildOpt) *Index {
	s0 := refSegment(t, "m0", pkType, 1, refRange(0, 100), opts...)
	s1 := refLoad(t, refSegment(t, "m1", pkType, 2, refRange(100, 200), opts...))
	s2 := refSegment(t, "m2", pkType, 3, refRange(200, 310), opts...)
	s3 := refLoad(t, refSegment(t, "m3", pkType, 4, refRange(300, 400), opts...))
	s4 := refLoad(t, refSegment(t, "m4", pkType, 5, refRange(0, 30), opts...))
	s0.Recency, s1.Recency, s2.Recency, s3.Recency, s4.Recency = 1, 2, 3, 3, 9
	key := func(pk int64) any {
		if pkType == types.T_varchar {
			return fmt.Sprintf("k%05d", pk)
		}
		return pk
	}
	deletes := map[any]int64{}
	for pk := int64(100); pk < 120; pk++ {
		deletes[key(pk)] = 5
	}
	for pk := int64(120); pk < 125; pk++ {
		deletes[key(pk)] = 2
	}
	return NewIndex([]*Segment{s0, s1, s2, s3, s4}, deletes)
}

func refJSONIndex(t *testing.T) *Index {
	t.Helper()
	opt := JSONTermOptions{IncludeKeys: true}
	r := rand.New(rand.NewPCG(7, 0x5eed))
	build := func(id string, lo, hi int64) *Segment {
		docs := make([]TokenizedDoc, 0, hi-lo)
		for pk := lo; pk < hi; pk++ {
			js := fmt.Sprintf(`{"color":"c%d","n":%d,"tag":"t%d"}`, r.IntN(6), r.IntN(50), r.IntN(3))
			bj, err := bytejson.ParseFromString(js)
			require.NoError(t, err)
			terms := JSONTupleTerms(bj, opt)
			pos := make([]int32, len(terms))
			for i := range terms {
				pos[i] = int32(i)
			}
			docs = append(docs, TokenizedDoc{Pk: pk, Terms: terms, Positions: pos})
		}
		seg, err := BuildSegmentFromTokenized(id, int32(types.T_int64), docs)
		require.NoError(t, err)
		return seg
	}
	a := build("j0", 0, 120)
	b := refLoad(t, build("j1", 100, 200))
	a.Recency, b.Recency = 1, 2
	return NewIndex([]*Segment{a, b}, map[any]int64{int64(150): 3})
}

// refLargeIndex has a loaded segment of 6000 docs and a build-side one of 2000, so
// common terms span many 128-doc blocks and WAND skips whole blocks.
func refLargeIndex(t *testing.T) *Index {
	a := refLoad(t, refSegment(t, "L0", types.T_int64, 21, refRange(0, 6000)))
	b := refSegment(t, "L1", types.T_int64, 22, refRange(5000, 7000))
	a.Recency, b.Recency = 1, 2
	deletes := map[any]int64{}
	for pk := int64(100); pk < 200; pk++ {
		deletes[pk] = 3
	}
	return NewIndex([]*Segment{a, b}, deletes)
}

// --- queries -------------------------------------------------------------------

func refLargeQueries() []refQuery {
	return []refQuery{
		{name: "nl w1 w2", kind: "nl", pattern: "w1 w2"},
		{name: "bool w1 w2 w3", kind: "bool", pattern: "w1 w2 w3"},
		{name: "bool w5 w9 w20 w40", kind: "bool", pattern: "w5 w9 w20 w40"},
		{name: "bool w0 w45 rep", kind: "bool", pattern: "w0 w45 rep"},
		{name: "bool +w1 +w2", kind: "bool", pattern: "+w1 +w2"},
		{name: "bool +w0 +w7 +w30", kind: "bool", pattern: "+w0 +w7 +w30"},
		{name: "bool +w1 w2", kind: "bool", pattern: "+w1 w2"},
		{name: "bow cutoff", kind: "bow", pattern: "w0 w1 w2 w30", cutoff: 0.2},
	}
}

func refTextQueries(pkFilter bool) []refQuery {
	nl := []string{"w1", "w1 w2", "w3 w4 w5", "rep", "rep rep", "nomatch", "w1 nomatch"}
	boolean := []string{
		"w1 w2 w3", "+w1 +w2", "+w1 w2", "+w1 -w2", "+w1 ~w2", "w1 ~w2", "~w1",
		"pre*", "+pre* w3", "+w3 -pre*", "wz*", "+w1 wz*", "+w1 -wz*",
		"+(w1 w2) w3", "+w1 +(>w2 <w3)", ">w1 <w2", "+(~w1 w2)", "+w1 +w1",
		`"w1 w2"`, `+"w1 w2" w3`, `+"w2 prea*"`, `"rep rep"`, `+"rep"`, "+w1 -(w2 w3)",
		"w1 >pre*", "+w1 <pre*", "+w1 ~pre*", "+w2 >wz*", "+(pre* w5) w1",
	}
	var qs []refQuery
	for _, p := range nl {
		qs = append(qs, refQuery{name: "nl " + p, kind: "nl", pattern: p})
	}
	for _, p := range boolean {
		qs = append(qs, refQuery{name: "bool " + p, kind: "bool", pattern: p})
	}
	qs = append(qs,
		refQuery{name: "bow", kind: "bow", pattern: "w1 w2 w3 w9"},
		refQuery{name: "bow cutoff", kind: "bow", pattern: "w0 w1 w2 w30", cutoff: 0.2},
		refQuery{name: "bool include filter", kind: "bool", pattern: "+w1 w4", filter: "include"},
		refQuery{name: "nl include filter", kind: "nl", pattern: "w1 w2", filter: "include"},
		refQuery{name: "bool score range", kind: "bool", pattern: "w1 w2 w3", filter: "range"},
	)
	if pkFilter {
		// integer pks only: a non-integer pk filter is a randomly seeded bloom whose false
		// positives differ per build and are removed downstream by the SQL join
		qs = append(qs, refQuery{name: "bool pk filter", kind: "bool", pattern: "w1 w2 w3", filter: "pk"})
	}
	return qs
}

func refJSONQueries() []refQuery {
	_, hi := JSONNumericTermBounds("n")
	return []refQuery{
		{name: "json term", kind: "json", pattern: EncodeJSONProbePayload([]string{JSONStringTerm("color", "c1")}, nil)},
		{name: "json terms", kind: "json", pattern: EncodeJSONProbePayload([]string{JSONStringTerm("color", "c1"), JSONStringTerm("tag", "t2")}, nil)},
		{name: "json range", kind: "json", pattern: EncodeJSONProbePayload(nil, [][2]string{{JSONFloatTerm("n", 40), hi}})},
		{name: "json overlap", kind: "json", pattern: EncodeJSONProbePayload([]string{JSONFloatTerm("n", 45)}, [][2]string{{JSONFloatTerm("n", 40), hi}})},
	}
}

func refLayouts() []refLayout {
	text := refTextQueries(true)
	return []refLayout{
		{name: "one", parser: ParserDefault, queries: text, build: func(t *testing.T) *Index {
			return NewIndex([]*Segment{refSegment(t, "o", types.T_int64, 11, refRange(0, 300))}, nil)
		}},
		{name: "multi", parser: ParserDefault, queries: text, build: func(t *testing.T) *Index {
			return refMultiIndex(t, types.T_int64)
		}},
		{name: "varchar", parser: ParserDefault, queries: refTextQueries(false), build: func(t *testing.T) *Index {
			return refMultiIndex(t, types.T_varchar)
		}},
		{name: "posfree", parser: ParserDefault, queries: text, build: func(t *testing.T) *Index {
			return refMultiIndex(t, types.T_int64, WithPositionFree())
		}},
		{name: "json", parser: ParserJSON, queries: refJSONQueries(), build: refJSONIndex},
		{name: "large", parser: ParserDefault, hashed: true, queries: refLargeQueries(), build: refLargeIndex},
	}
}

// --- running -------------------------------------------------------------------

func refFilter(t *testing.T, idx *Index, kind string) *prefilter {
	switch kind {
	case "":
		return nil
	case "range":
		return &prefilter{scoreRange: &ScoreRange{Min: 1, HasMin: true, MinInclusive: true}}
	case "include":
		return &prefilter{include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{700}}}}
	case "pk":
		mp := mpool.MustNewZero()
		keys := vector.NewVec(types.T_int64.ToType(), mp)
		for pk := int64(0); pk < 400; pk += 3 {
			require.NoError(t, vector.AppendFixed(keys, pk, false, mp))
		}
		defer keys.Free(mp)
		encoded, err := docfilter.Build(keys)
		require.NoError(t, err)
		f, err := docfilter.New(encoded)
		require.NoError(t, err)
		t.Cleanup(f.Free)
		return &prefilter{docFilter: f}
	}
	t.Fatalf("unknown filter %q", kind)
	return nil
}

func refKey(pk any, include []any) string {
	s := fmt.Sprintf("%v", pk)
	if len(include) > 0 {
		s += fmt.Sprintf("|%v", include[0])
	}
	return s
}

func refRanked(t *testing.T, idx *Index, l refLayout, q refQuery, algo ScoreAlgo, k int) []refRow {
	t.Helper()
	f := refFilter(t, idx, q.filter)
	var res []Result
	var err error
	switch q.kind {
	case "nl", "bool":
		res, err = idx.SearchQuery([]byte(q.pattern), q.kind == "bool", l.parser, algo, k, f)
	case "bow":
		res, err = idx.SearchBagOfWords([]byte(q.pattern), l.parser, algo, k, f, q.cutoff)
	case "json":
		res, err = idx.SearchJSONProbe([]byte(q.pattern), algo, k, f)
	}
	require.NoError(t, err)
	if f != nil && f.scoreRange != nil {
		// the wrapper (runTopK) applies a score range after the top-k
		kept := res[:0]
		for _, r := range res {
			if f.scoreRange.contains(r.Score) {
				kept = append(kept, r)
			}
		}
		res = kept
	}
	rows := make([]refRow, len(res))
	for i, r := range res {
		rows[i] = refRow{refKey(r.Pk, r.Include), math.Float32bits(r.Score)}
	}
	return rows
}

func refStream(t *testing.T, idx *Index, l refLayout, q refQuery, algo ScoreAlgo) []refRow {
	t.Helper()
	f := refFilter(t, idx, q.filter)
	varchar := idx.pkType() == int32(types.T_varchar)
	rows := []refRow{}
	emit := func(o *vectorindex.SearchOutput) error {
		off := 0
		for i := 0; i < o.Keys.N; i++ {
			var key string
			if varchar {
				n := int(binary.LittleEndian.Uint32(o.Keys.Data[off:]))
				key = string(o.Keys.Data[off+4 : off+4+n])
				off += 4 + n
			} else {
				key = fmt.Sprintf("%d", int64(binary.LittleEndian.Uint64(o.Keys.Data[i*8:])))
			}
			if len(o.Include) > 0 {
				c := o.Include[0]
				if c.Nulls != nil && c.Nulls[i] {
					key += "|<nil>"
				} else {
					key += fmt.Sprintf("|%d", int64(binary.LittleEndian.Uint64(c.Data[i*8:])))
				}
			}
			rows = append(rows, refRow{key, math.Float32bits(o.Dists[i])})
		}
		PutColumnBuffer(o.Keys)
		return nil
	}
	var err error
	switch q.kind {
	case "nl", "bool":
		err = idx.StreamQuery([]byte(q.pattern), q.kind == "bool", l.parser, algo, f, true, emit)
	case "bow":
		err = idx.StreamBagOfWords([]byte(q.pattern), l.parser, algo, f, true, emit, q.cutoff)
	case "json":
		err = idx.StreamJSONProbe([]byte(q.pattern), algo, f, true, emit)
	}
	require.NoError(t, err)
	sortRows(rows)
	return rows
}

func sortRows(rows []refRow) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].key != rows[j].key {
			return rows[i].key < rows[j].key
		}
		return rows[i].bits < rows[j].bits
	})
}

// checkLimited applies the limit-k rule against the recorded unlimited rows.
func checkLimited(t *testing.T, name string, all, got []refRow, k int) {
	t.Helper()
	want := min(k, len(all))
	require.Len(t, got, want, name)
	if want == 0 {
		return
	}
	score := func(b uint32) float32 { return math.Float32frombits(b) }
	kth := score(got[0].bits)
	for _, r := range got {
		kth = min(kth, score(r.bits))
	}
	recorded := map[string]uint32{}
	var above []refRow
	for _, r := range all {
		recorded[r.key] = r.bits
		if score(r.bits) > kth {
			above = append(above, r)
		}
	}
	var gotAbove []refRow
	for _, r := range got {
		bits, ok := recorded[r.key]
		require.True(t, ok, "%s: row %s not recorded", name, r)
		require.Equal(t, bits, r.bits, "%s: row %s score bits", name, r.key)
		if score(r.bits) > kth {
			gotAbove = append(gotAbove, r)
		}
	}
	sortRows(above)
	sortRows(gotAbove)
	require.Equal(t, above, gotAbove, "%s: rows above the k-th score", name)
}

// --- record file -----------------------------------------------------------------

func refPath(layout string) string {
	return filepath.Join(*referenceDir, layout+".txt.gz")
}

func writeRef(t *testing.T, layout string, rec map[string][]refRow, order []string) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	w := bufio.NewWriter(zw)
	for _, name := range order {
		fmt.Fprintf(w, "# %s\n", name)
		for _, r := range rec[name] {
			fmt.Fprintf(w, "%s\n", r)
		}
	}
	require.NoError(t, w.Flush())
	require.NoError(t, zw.Close())
	require.NoError(t, os.MkdirAll(filepath.Dir(refPath(layout)), 0o755))
	require.NoError(t, os.WriteFile(refPath(layout), buf.Bytes(), 0o644))
}

func readRef(t *testing.T, layout string) map[string][]refRow {
	f, err := os.Open(refPath(layout))
	require.NoError(t, err, "missing reference; run with -update-reference")
	defer f.Close()
	zr, err := gzip.NewReader(f)
	require.NoError(t, err)
	rec := map[string][]refRow{}
	var cur string
	sc := bufio.NewScanner(zr)
	for sc.Scan() {
		line := sc.Text()
		if name, ok := strings.CutPrefix(line, "# "); ok {
			cur = name
			rec[cur] = []refRow{}
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		var bits uint32
		_, err := fmt.Sscanf(line[i+1:], "%08x", &bits)
		require.NoError(t, err)
		rec[cur] = append(rec[cur], refRow{line[:i], bits})
	}
	require.NoError(t, sc.Err())
	return rec
}

// refDigest stands for a query's rows in a hashed layout.
func refDigest(rows []refRow) []refRow {
	h := sha256.New()
	for _, r := range rows {
		fmt.Fprintf(h, "%s\n", r)
	}
	return []refRow{{fmt.Sprintf("sha256:%x/rows:%d", h.Sum(nil)[:12], len(rows)), 0}}
}

// --- test ---------------------------------------------------------------------------

func TestReference(t *testing.T) { runReference(t) }

// TestReferenceDirectoryCursor runs the reference with every loaded term read
// through the directory cursor instead of the pooled block table.
func TestReferenceDirectoryCursor(t *testing.T) {
	if *updateReference {
		t.Skip("records are written by TestReference")
	}
	old := wandTableBlocks
	wandTableBlocks = 0
	defer func() { wandTableBlocks = old }()
	runReference(t)
}

func runReference(t *testing.T) {
	if *referenceDir == "" {
		t.Skip("no -reference-dir")
	}
	algos := []struct {
		name string
		algo ScoreAlgo
	}{{"tfidf", TfIdf}, {"bm25", BM25}}
	for _, l := range refLayouts() {
		t.Run(l.name, func(t *testing.T) {
			idx := l.build(t)
			got := map[string][]refRow{}
			var order []string
			for _, q := range l.queries {
				for _, a := range algos {
					ranked := fmt.Sprintf("%s / %s / ranked", q.name, a.name)
					stream := fmt.Sprintf("%s / %s / stream", q.name, a.name)
					order = append(order, ranked, stream)
					for _, threads := range []int{1, 4} {
						idx.threadsSearch = threads
						rows := refRanked(t, idx, l, q, a.algo, refAll)
						sortRows(rows)
						s := refStream(t, idx, l, q, a.algo)
						if threads == 1 {
							got[ranked], got[stream] = rows, s
							continue
						}
						require.Equal(t, got[ranked], rows, "%s at %d threads", ranked, threads)
						require.Equal(t, got[stream], s, "%s at %d threads", stream, threads)
					}
				}
			}
			recorded := got
			if l.hashed {
				recorded = map[string][]refRow{}
				for name, rows := range got {
					recorded[name] = refDigest(rows)
				}
			}
			if *updateReference {
				writeRef(t, l.name, recorded, order)
				return
			}
			rec := readRef(t, l.name)
			for _, name := range order {
				require.Equal(t, rec[name], recorded[name], name)
			}
			// got now equals the record, so limited results are checked against it
			for _, q := range l.queries {
				for _, a := range algos {
					all := got[fmt.Sprintf("%s / %s / ranked", q.name, a.name)]
					for _, threads := range []int{1, 4} {
						idx.threadsSearch = threads
						for _, k := range refLimits {
							name := fmt.Sprintf("%s / %s / k=%d / %d threads", q.name, a.name, k, threads)
							checkLimited(t, name, all, refRanked(t, idx, l, q, a.algo, k), k)
						}
						if q.kind != "json" {
							require.Empty(t, refRanked(t, idx, l, q, a.algo, 0), "%s k=0", q.name)
						}
					}
				}
			}
		})
	}
}
