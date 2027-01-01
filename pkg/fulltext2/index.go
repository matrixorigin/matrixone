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
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"hash/maphash"
	"iter"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/blevesearch/vellum"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fulltext2/tokenfilter"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
)

// Index is a queryable fulltext v2 index made of several loaded segments — a
// tag=0 base plus tag=1 CDC tail deltas (§4) — with per-pk liveness and a delete
// set. It resolves the two things a lone Segment cannot:
//
//   - GLOBAL stats: N and avgDocLen span all segments (a term's idf and BM25's
//     length norm must be global, not per-segment), computed once at construction.
//   - Liveness: the same pk may land in several segments (UPDATE / reinsert / a
//     stale base copy); only the highest-Recency copy is live, and a delete at
//     recency d kills older copies and any base copy at the same positive recency.
//     Dead copies never appear in results or contribute to a phrase's document frequency.
type Index struct {
	trace    *queryTrace
	segments []*Segment

	globalN         int64
	globalAvgDocLen float64
	// liveOrd[si] is a per-segment ord-indexed liveness bitmap (built once in resolve),
	// so every liveness check — isLive (phrase), livenessMembership (boolean/stream), and
	// ReconstructLiveDocs (compact) — is an O(1) bitmap index, allocation-free, with no
	// per-candidate keyOf + map lookup. A fully-live segment keeps liveOrd[si]==nil ("all
	// live" fast path), so an append-only index costs ZERO resident liveness heap. It is
	// the SOLE resident liveness structure: the pk->loc map that resolve() builds to
	// derive it is local and discarded (it was O(live docs) of Go heap — the dominant
	// load-time floor). Mirrors bm25's ComputeLiveness []Membership.
	liveOrd []docBitset

	// threadsSearch is the degree of parallelism for multi-segment searches, from the
	// query's fulltext2_threads_search. The cached index keeps 0; each query searches
	// a copy that carries its own value (Fulltext2Search.queryIndex). 0 means use
	// GOMAXPROCS (vectorindex.GetConcurrency). Any value yields identical results.
	threadsSearch int
	// streamDone is the query's RuntimeConfig.EmitDone, set on the same per-query copy.
	streamDone <-chan struct{}

	// tokenFilters is the token_filter analyzer chain (currently "stop"), baked here
	// once at Load from the index's TableConfig. It is applied ONLY on the BM25
	// bag-of-words query path (SearchBagOfWords/StreamBagOfWords) so the query strips
	// the SAME tokens the build/CDC paths stripped; NL/boolean are rejected at plan
	// time for a token_filter index. Empty ⇒ no filtering. Read-only during search.
	tokenFilters []tokenfilter.TokenFilter
}

type docLoc struct {
	si  int
	ord int64
}

// NewIndex builds an index over the given loaded segments (each carrying its
// Recency) and delete set, computing global stats and the liveness map. deletes
// maps normalizeKey(pk) to the recency at/after which older copies are dead; it may
// be nil. The index does not keep it.
func NewIndex(segments []*Segment, deletes map[any]int64) *Index {
	idx := &Index{segments: segments}
	idx.resolve(deletes)
	return idx
}

// uniquePKs proves that no ord can shadow another. Store only fingerprints
// at half occupancy, not the PK, recency and location of every document.
// An unreadable PK, a duplicate or even a hash collision falls back to resolve.
func (s *Segment) uniquePKs() bool {
	if s.N != int64(len(s.docLen)) || s.N > math.MaxInt/2 {
		return false
	}
	seed := maphash.MakeSeed()
	slots := make([]uint64, 2*s.numDocs())
	for ord := range s.N {
		key, ok := s.pkKey(ord)
		if !ok {
			return false
		}
		h := maphash.String(seed, key)
		if h == 0 {
			return false // reserved for an empty slot
		}
		i := int(h % uint64(len(slots)))
		for slots[i] != 0 {
			if slots[i] == h {
				return false
			}
			i++
			if i == len(slots) {
				i = 0
			}
		}
		slots[i] = h
	}
	return true
}

// resolve computes the live copy of each pk (highest Recency, not delete-shadowed),
// then the global doc count + average document length; each segment's AvgDocLen is
// set to the global value (§4) so BM25 length-normalizes consistently.
func (idx *Index) resolve(deleteSet map[any]int64) {
	if len(idx.segments) == 1 && len(deleteSet) == 0 && idx.segments[0].uniquePKs() {
		seg := idx.segments[0]
		idx.liveOrd = []docBitset{nil}
		idx.globalN = seg.N
		idx.globalAvgDocLen = meanDocLen(seg.docLen)
		seg.AvgDocLen = idx.globalAvgDocLen
		return
	}
	type best struct {
		rec int64
		loc docLoc
	}
	total := 0
	for _, seg := range idx.segments {
		total += seg.numDocs()
	}
	// Keys are the pk's canonical encoded bytes: a loaded segment's key is a view of
	// its docmap (valid while the segment is), so no pk is boxed or copied. The map
	// lives only for this call.
	top := make(map[string]best, total)
	// Every pk whose stored bytes cannot be read is one identity, as its nil boxed key
	// was; no delete names it.
	var unreadable best
	hasUnreadable := false
	for si, seg := range idx.segments {
		nd := seg.numDocs()
		for ord := 0; ord < nd; ord++ {
			cand := best{seg.Recency, docLoc{si, int64(ord)}}
			key, ok := seg.pkKey(int64(ord))
			if !ok {
				if !hasUnreadable || cand.rec > unreadable.rec {
					unreadable, hasUnreadable = cand, true
				}
				continue
			}
			if cur, ok := top[key]; !ok || cand.rec > cur.rec ||
				(cand.rec == cur.rec && cand.rec > 0 && !seg.isStoredBase && idx.segments[cur.loc.si].isStoredBase) {
				top[key] = cand
			}
		}
	}
	var deletes map[string]int64
	if len(deleteSet) > 0 && len(idx.segments) > 0 {
		pkType := idx.segments[0].PkType
		want := pkGoType(pkType)
		deletes = make(map[string]int64, len(deleteSet))
		for k, rec := range deleteSet {
			if !pkValueFits(pkType, want, k) {
				continue // a key of another type names no pk of this index
			}
			if b, err := encodePk(pkType, canonicalPk(pkType, k)); err == nil {
				deletes[string(b)] = rec
			}
		}
	}

	// Per-segment liveness bitmap (mirrors bm25's ComputeLiveness): set each live copy's
	// bit, then keep the bitmap only for a segment with a dead ord. A fully-live segment
	// keeps liveOrd[si]==nil (the common single-base / append-only case). Every query
	// and compact liveness check then indexes this O(1) instead of a pk lookup.
	idx.liveOrd = make([]docBitset, len(idx.segments))
	for si, seg := range idx.segments {
		idx.liveOrd[si] = newDocBitset(seg.numDocs())
	}
	liveCount := make([]int, len(idx.segments))
	var sumDocLen int64
	markLive := func(b best) {
		idx.liveOrd[b.loc.si].set(int(b.loc.ord))
		liveCount[b.loc.si]++
		idx.globalN++
		sumDocLen += int64(idx.segments[b.loc.si].docLen[b.loc.ord])
	}
	for key, b := range top {
		if d, ok := deletes[key]; ok &&
			(b.rec < d || (b.rec == d && d > 0 && idx.segments[b.loc.si].isStoredBase)) {
			continue // shadowed by a later or concurrent tail delete
		}
		markLive(b)
	}
	if hasUnreadable {
		markLive(unreadable)
	}
	if idx.globalN > 0 {
		idx.globalAvgDocLen = float64(sumDocLen) / float64(idx.globalN)
	}
	for si, seg := range idx.segments {
		seg.AvgDocLen = idx.globalAvgDocLen
		if liveCount[si] == seg.numDocs() {
			idx.liveOrd[si] = nil
		}
	}
}

// includeTypes returns the index's INCLUDE column types (types.T per column), read from the
// first segment that carries them — all segments of an index share one INCLUDE schema.
// nil when the index has no INCLUDE columns.
func (idx *Index) includeTypes() []int32 {
	for _, s := range idx.segments {
		if len(s.includeTypes) > 0 {
			return s.includeTypes
		}
	}
	return nil
}

// pkType returns the index's primary-key type (types.T), used to type-bind an inline pk
// predicate. All segments share the pk type; 0 when the index has no segments.
func (idx *Index) pkType() int32 {
	if len(idx.segments) > 0 {
		return idx.segments[0].PkType
	}
	return 0
}

// isLive reports whether (si, ord) is the live copy of its pk, via the per-segment
// liveness bitmap (nil => the segment is fully live). Same semantics as
// livenessMembership; no pk key or map lookup needed.
func (idx *Index) isLive(si int, ord int64) bool {
	return idx.liveOrd[si].live(ord)
}

// liveTermDF returns the number of live documents in segment si that contain p.
// A nil liveness bitmap proves that the segment is fully live, so its raw posting
// count is exact without touching compressed blocks. Dirty loaded segments decode
// one docID block at a time and never materialize the full posting list.
func (idx *Index) liveTermDF(si int, p *termPostings) int {
	df, _ := idx.liveTermDFUntil(si, p, nil)
	return df
}

func (idx *Index) liveTermDFUntil(si int, p *termPostings, stop func() bool) (int, bool) {
	live := idx.liveOrd[si]
	if live == nil {
		return p.df(), true
	}

	df := 0
	if p.docIDs != nil {
		for _, ord := range p.docIDs {
			if stop != nil && stop() {
				return 0, false
			}
			if live.live(ord) {
				df++
			}
		}
		return df, true
	}

	var docs [BlockSize]int64
	for b := 0; b < p.nblk(); b++ {
		if stop != nil && stop() {
			return 0, false
		}
		n := p.fillBlockDocs(b, docs[:])
		for _, ord := range docs[:n] {
			if live.live(ord) {
				df++
			}
		}
	}
	return df, true
}

// stopFn returns a thread-safe cancellation predicate when this query-local Index
// carries a streamDone channel, or nil when cancellation is not wired.
func (idx *Index) stopFn() func() bool {
	if idx == nil || idx.streamDone == nil {
		return nil
	}
	done := idx.streamDone
	return func() bool {
		return streamCanceled(done)
	}
}

// newPollStop returns a single-goroutine cancellation predicate for done that
// polls immediately on the first call and every 64 calls thereafter, latching
// true once cancelled. Callers MUST NOT share the returned closure across
// concurrent goroutines, and MUST check streamCanceled(done) after the walk
// completes so a cancellation in the final <64 iterations cannot leak partial
// results.
func newPollStop(done <-chan struct{}) func() bool {
	if done == nil {
		return nil
	}
	var calls uint32
	var canceled bool
	return func() bool {
		if canceled {
			return true
		}
		if calls&63 == 0 {
			if streamCanceled(done) {
				canceled = true
				return true
			}
		}
		calls++
		return false
	}
}

// SearchPhrase runs an NL phrase query across all segments and returns the
// global top-k (score desc; equal scores are order-unspecified). A single term is the
// degenerate one-term phrase. Scoring uses global N + global avgDocLen, and the
// phrase's document frequency is the number of LIVE documents that match (dead
// and delete-shadowed copies are excluded), so idf is exact.
func (idx *Index) SearchPhrase(slots []phraseSlot, algo ScoreAlgo, k int, filter *prefilter) []Result {
	res, _ := idx.searchPhrase(slots, algo, k, filter)
	return res
}

func (idx *Index) searchPhrase(slots []phraseSlot, algo ScoreAlgo, k int, filter *prefilter) ([]Result, error) {
	if streamCanceled(idx.streamDone) {
		return nil, errStreamStopped
	}
	idx.trace.path("phrase", "")
	if k <= 0 || idx.globalN == 0 || len(slots) == 0 {
		return nil, nil
	}
	top := idx.collectPhraseTopK(slots, algo, k, filter)
	if streamCanceled(idx.streamDone) {
		return nil, errStreamStopped
	}
	// Preserve index NL rounding, also used by streamPhrase.
	return top.results(idx.segments, idx.globalN, func(idf2, factor float64) float32 {
		return float32(factor) * float32(idf2)
	}), nil
}

// SearchText tokenizes query with tok and runs an NL exact-phrase search across
// the index.
func (idx *Index) SearchText(query []byte, tok tokenizer.Tokenizer, algo ScoreAlgo, k int, filter *prefilter) ([]Result, error) {
	slots := tokenizePhraseSlots(tok, query)
	if len(slots) > MaxPhraseSlots {
		return nil, errPhraseTooLong(len(slots))
	}
	return idx.SearchPhrase(slots, algo, k, filter), nil
}

const (
	prefixDFInlineCap  = 16
	prefixDFChunkShift = 12
	prefixDFChunkSize  = 1 << prefixDFChunkShift // 4096 uint32s = 16 KiB per full chunk
	prefixDFChunkMask  = prefixDFChunkSize - 1
)

// prefixDFVec stores one segment's aligned global live DF values. The first
// prefixDFInlineCap entries live inline (zero extra allocations for small
// segments); larger scans spill into fixed 16 KiB chunks to avoid multi-megabyte
// slice-doubling churn on broad multi-segment prefix scans.
type prefixDFVec struct {
	inline [prefixDFInlineCap]uint32
	chunks [][]uint32
	n      int
}

func (v *prefixDFVec) append(df uint32) {
	if v.n < prefixDFInlineCap {
		v.inline[v.n] = df
		v.n++
		return
	}
	if len(v.chunks) == 0 {
		first := make([]uint32, 1, 64)
		first[0] = df
		v.chunks = [][]uint32{first}
		v.n++
		return
	}
	last := len(v.chunks) - 1
	if len(v.chunks[last]) < prefixDFChunkSize {
		v.chunks[last] = append(v.chunks[last], df)
		v.n++
		return
	}
	next := make([]uint32, 1, prefixDFChunkSize)
	next[0] = df
	v.chunks = append(v.chunks, next)
	v.n++
}

func (v *prefixDFVec) len() int {
	if v == nil {
		return 0
	}
	return v.n
}

func (v *prefixDFVec) at(i int) uint32 {
	if i < prefixDFInlineCap {
		return v.inline[i]
	}
	j := i - prefixDFInlineCap
	return v.chunks[j>>prefixDFChunkShift][j&prefixDFChunkMask]
}

// resolveFrom replaces dense term IDs stored in [from, v.n) with their
// accumulated global live DF values in-place. Returns false if any DF
// overflows uint32.
func (v *prefixDFVec) resolveFrom(from int, globalDFByID []int64) bool {
	if from >= v.n {
		return true
	}
	inlineEnd := min(v.n, prefixDFInlineCap)
	for i := from; i < inlineEnd; i++ {
		df := globalDFByID[v.inline[i]]
		if df < 0 || uint64(df) > math.MaxUint32 {
			return false
		}
		v.inline[i] = uint32(df)
	}
	if v.n <= prefixDFInlineCap {
		return true
	}
	chunkStart := max(0, from-prefixDFInlineCap)
	ci := chunkStart >> prefixDFChunkShift
	off := chunkStart & prefixDFChunkMask
	for ; ci < len(v.chunks); ci++ {
		chunk := v.chunks[ci]
		for j := off; j < len(chunk); j++ {
			df := globalDFByID[chunk[j]]
			if df < 0 || uint64(df) > math.MaxUint32 {
				return false
			}
			chunk[j] = uint32(df)
		}
		off = 0
	}
	return true
}

// prefixDFEntry stores per-segment global live DF vectors for one query-owned prefix
// string, built once by an S-way ordered merge across all segments' prefix streams.
// Storing only uint32 counts aligned with each segment's dictionary order avoids
// retaining expanded key bytes (e.g. up to 128 KiB json_value leaves), avoids
// hashing/map overhead, and keeps global DF computation O(1) per dictionary entry
// across all segments regardless of prefix cardinality.
type prefixDFEntry struct {
	mu       sync.Mutex
	ready    atomic.Bool
	startKey string // immutable inclusive lower bound of merged range; always starts with prefix
	segs     []*Segment
	dfs      []prefixDFVec
}

func (e *prefixDFEntry) dfsFor(seg *Segment) (*prefixDFVec, bool) {
	for i, s := range e.segs {
		if s == seg {
			return &e.dfs[i], true
		}
	}
	return nil, false
}

// globalStats carries the corpus-global scoring inputs (N, average doc length, and
// per-term document frequency) so a boolean query scores every segment on the SAME
// scale. Without it each segment used its LOCAL N/df, so appending a CDC tail shifted
// a doc's score and could drop a globally-top-k doc at the merge. df is summed across
// segments (like bm25's gdf) and memoized per query; it is built fresh per query. The
// parallel multi-segment search shares one gs across worker goroutines, so the df caches
// are guarded by mu (below) and minScore is atomic.
type globalStats struct {
	n         int64
	avgDocLen float64
	idx       *Index
	stop      func() bool
	// DAAT and NL phrase streaming can opt in to parallel phrase DF. DAAT
	// shares thread and position budgets with its outer scans. The initiating
	// worker releases its scratch on a cache miss before the DF walk starts.

	parallelPhraseDF bool
	hasPrefixDFs     atomic.Bool
	prefixDFWorkers  int // admitted positional prefix scans with a serial outer walk
	phraseDFLimit    int // shared stream ceiling, zero for ranked queries
	phraseDFReserved int
	phraseDFSlots    int
	// mu guards dfCache/prefixDFs/phraseDfCache/longDFCache/longInMemDFCache. The serial
	// search path never contends; the parallel multi-segment search (SearchBoolean with
	// threadsSearch) shares ONE gs across worker goroutines, so every cache read/write is
	// taken under mu. Each df/phraseDf is still computed at most once (the lock is held
	// across the compute). Lock ordering: prefixDFEntry.mu may acquire gs.mu on cleanup,
	// never vice versa.
	mu        sync.Mutex
	dfCache   map[string]int
	prefixDFs map[string]*prefixDFEntry
	// phraseDfCache memoizes only the corpus-global phrase COUNT per phrase (an int),
	// never the per-segment hit slices — see phraseDf. Retaining the slices would defeat
	// the no-LIMIT streaming O(one segment) bound: a low-selectivity phrase over many
	// capacity-sized segments would hold O(global matching corpus) before the first
	// segment could finish emitting.
	phraseDfCache map[string]int
	// minScore is the shared global minimum competitive score (BM25 k-th-best floor),
	// as float32 bits, seeded -Inf. Each segment's WAND raises it to its local k-th best
	// (raise); every segment reads it (floor) as an extra pruning floor so a strong
	// segment lets weaker ones skip globally-uncompetitive docs. It is a results-neutral
	// pruning hint — the block-skip against it is STRICT, so no doc that could tie the
	// global k-th is ever dropped and the merged top-k is identical with or without it
	// (and across worker counts). Atomic because the parallel search shares one gs.
	minScore atomic.Uint32

	// Narrow long-term (> maxTermBytes) prefix DF caches, placed after hot short-term
	// fields so short-term scans keep identical cache-line layout. Guarded by mu
	// (longDFEntries and hasLongDFDigest are also read lock-free via atomics).
	longDFCache      map[[32]byte]int
	longInMemDFCache map[string]int
	longDFEntries    atomic.Int32
	hasLongDFDigest  atomic.Bool
}

func (idx *Index) newGlobalStats() *globalStats {
	gs := &globalStats{n: idx.globalN, avgDocLen: idx.globalAvgDocLen, idx: idx,
		stop:    idx.stopFn(),
		dfCache: make(map[string]int), phraseDfCache: make(map[string]int)}
	gs.minScore.Store(math.Float32bits(float32(math.Inf(-1))))
	return gs
}

func (gs *globalStats) stopFn() func() bool {
	if gs == nil {
		return nil
	}
	return gs.stop
}

func (gs *globalStats) stopped() bool {
	return gs != nil && gs.stop != nil && gs.stop()
}

// floor returns the shared global minimum competitive score, or -Inf when gs is nil
// (a direct single-segment query) or no segment heap has filled yet.
func (gs *globalStats) floor() float32 {
	if gs == nil {
		return float32(math.Inf(-1))
	}
	return math.Float32frombits(gs.minScore.Load())
}

// raise publishes a segment's local k-th-best score to the shared floor, keeping the
// running maximum. Concurrency-safe (CAS loop); a no-op when gs is nil or v does not
// exceed the current floor.
func (gs *globalStats) raise(v float32) {
	if gs == nil {
		return
	}
	for {
		old := gs.minScore.Load()
		if v <= math.Float32frombits(old) {
			return
		}
		if gs.minScore.CompareAndSwap(old, math.Float32bits(v)) {
			return
		}
	}
}

// phraseHits returns seg's matchPhrase hits WITHOUT retaining them across segments: the
// caller (evalClause) uses the slice transiently to score one segment and drops it, so
// only O(one segment) of phrase hits is live at a time. phraseDf recomputes-and-discards
// its own cross-segment scan for the same reason; the two intentionally do NOT share a
// cache (that sharing is what broke the streaming memory bound). The doubled matchPhrase
// work is the accepted cost of bounded memory on the no-LIMIT streaming path.
func (gs *globalStats) phraseHits(seg *Segment, slots []phraseSlot) []docTf {
	return seg.matchPhrase(slots)
}

// df returns term's corpus-global LIVE document frequency: only ords not superseded by a
// newer copy (recency) or a tombstone are counted. df feeds idf against the LIVE globalN, so
// counting dead PHYSICAL copies (an UPDATE leaves the old copy in a lower-recency segment
// until MERGE reclaims it) would inflate df past N and make a dirty base+tail rank a query
// DIFFERENTLY from the identical corpus after compaction. Dirty segments stream one posting
// block at a time while fully-live segments use raw df directly; the result is memoized so the
// scan is paid once per query term.
func (gs *globalStats) df(term string) int {
	d, _ := gs.dfUntil(term, gs.stopFn())
	return d
}

// sumLiveDF computes term's corpus-global live document frequency across all segments.
// Caller holds gs.mu.
func (gs *globalStats) sumLiveDF(term string, stop func() bool) (int, bool) {
	d := 0
	for si, seg := range gs.idx.segments {
		if stop != nil && stop() {
			return 0, false
		}
		if seg.dict != nil {
			if gs.idx.liveOrd[si] == nil {
				// Fully-live loaded segments only need the raw DF header, without
				// allocating metadata or visiting any posting blocks.
				df, _ := seg.lookupLoadedDF(term)
				d += df
				continue
			}
			df, ok := gs.idx.liveLoadedDF(si, seg, term, stop)
			if !ok {
				return 0, false
			}
			d += df
			continue
		}
		df, ok := gs.idx.liveSinglePhraseDF(si, seg, term, stop)
		if !ok {
			return 0, false
		}
		d += df
	}
	if stop != nil && stop() {
		return 0, false
	}
	return d, true
}

func (gs *globalStats) dfUntil(term string, stop func() bool) (int, bool) {
	if stop == nil {
		stop = gs.stopFn()
	}
	gs.mu.Lock()
	defer gs.mu.Unlock()
	if stop != nil && stop() {
		return 0, false
	}
	if d, ok := gs.dfCache[term]; ok {
		return d, true
	}
	d, ok := gs.sumLiveDF(term, stop)
	if !ok {
		return 0, false
	}
	if gs.dfCache == nil {
		gs.dfCache = make(map[string]int)
	}
	gs.dfCache[term] = d
	return d, true
}

// idfFor is the term's idf² under the global corpus stats, or the segment-local stats
// when gs is nil (a direct Segment query / single-segment test, where local == global).
func (gs *globalStats) idfFor(seg *Segment, term string, pl *termPostings) float64 {
	if gs == nil {
		return idfSquared(seg.N, pl.df())
	}
	return idfSquared(gs.n, gs.df(term))
}

// maxLongPrefixDFCacheEntries bounds the narrow-scan long-term (> maxTermBytes)
// prefix DF caches per query. Loaded segments key by SHA-256 [32]byte digest
// (zero raw leaf bytes retained); in-memory segments reuse zero-copy string
// headers already owned by Segment.sortedTerms. Exceeding either the per-segment
// long-term merge threshold or this cap switches to the S-way ordered merge.
const maxLongPrefixDFCacheEntries = 4096

// dfBytes is df for a term held as bytes. Keys <= maxTermBytes share dfCache
// (zero-copy map lookup on hit). Longer keys (> maxTermBytes) reuse any
// explicit-term entry already in dfCache and otherwise memoize in the bounded
// SHA-256 digest cache (longDFCache) without pinning raw long dictionary strings
// in globalStats. Broad prefix expansions switch to prefixDFsForSegment (S-way
// ordered merge) once a segment exceeds the merge threshold or the bounded cache
// fills.
func (gs *globalStats) dfBytes(term []byte) int {
	if gs.stop != nil && gs.stop() {
		return 0
	}
	if len(term) > maxTermBytes {
		return gs.dfLongBytes(term)
	}
	gs.mu.Lock()
	d, ok := gs.dfCache[string(term)]
	gs.mu.Unlock()
	if ok {
		return d
	}
	return gs.dfBytesSlow(term)
}

func (gs *globalStats) dfBytesSlow(term []byte) int {
	stop := gs.stop
	if stop != nil && stop() {
		return 0
	}
	gs.mu.Lock()
	if stop != nil && stop() {
		gs.mu.Unlock()
		return 0
	}
	if d, ok := gs.dfCache[string(term)]; ok {
		gs.mu.Unlock()
		return d
	}
	key := string(term)
	d, ok := gs.sumLiveDF(key, stop)
	if !ok {
		gs.mu.Unlock()
		return 0
	}
	if gs.dfCache == nil {
		gs.dfCache = make(map[string]int)
	}
	gs.dfCache[key] = d
	gs.mu.Unlock()
	return d
}

// dfLongBytes computes and memoizes live DF for a loaded-segment long term
// (> maxTermBytes) keyed by its SHA-256 digest (computed outside gs.mu), so
// narrow long-term prefix scans avoid both repeated S-segment walks and a
// redundant vellum FSTIterator pass without retaining raw leaf strings.
func (gs *globalStats) dfLongBytes(term []byte) int {
	stop := gs.stop
	if stop != nil && stop() {
		return 0
	}
	digest := sha256.Sum256(term)
	gs.mu.Lock()
	defer gs.mu.Unlock()
	if stop != nil && stop() {
		return 0
	}
	if d, ok := gs.longDFCache[digest]; ok {
		return d
	}
	if d, ok := gs.dfCache[string(term)]; ok {
		return d
	}
	if d, ok := gs.longInMemDFCache[string(term)]; ok {
		return d
	}
	key := string(term)
	d, ok := gs.sumLiveDF(key, stop)
	if !ok {
		return 0
	}
	if gs.longDFEntries.Load() < maxLongPrefixDFCacheEntries {
		if gs.longDFCache == nil {
			gs.longDFCache = make(map[[32]byte]int)
		}
		gs.longDFCache[digest] = d
		gs.longDFEntries.Add(1)
		gs.hasLongDFDigest.Store(true)
	}
	return d
}

// dfLongString computes and memoizes live DF for a long (> maxTermBytes) term
// already held as an immutable Go string in an in-memory segment's sortedTerms,
// avoiding both heap copies and SHA-256 hashing unless a loaded segment has
// already populated longDFCache. Callers must enforce stop checks around the call.
func (gs *globalStats) dfLongString(term string) int {
	gs.mu.Lock()
	if d, ok := gs.longInMemDFCache[term]; ok {
		gs.mu.Unlock()
		return d
	}
	if d, ok := gs.dfCache[term]; ok {
		gs.mu.Unlock()
		return d
	}
	gs.mu.Unlock()
	return gs.dfLongStringSlow(term)
}

func (gs *globalStats) dfLongStringSlow(term string) int {
	stop := gs.stop
	if stop != nil && stop() {
		return 0
	}
	var (
		digest    [32]byte
		hasDigest bool
	)
	if gs.hasLongDFDigest.Load() {
		digest = sha256.Sum256(util.UnsafeStringToBytes(term))
		hasDigest = true
	}
	gs.mu.Lock()
	defer gs.mu.Unlock()
	if stop != nil && stop() {
		return 0
	}
	if d, ok := gs.longInMemDFCache[term]; ok {
		return d
	}
	if d, ok := gs.dfCache[term]; ok {
		return d
	}
	if hasDigest {
		if d, ok := gs.longDFCache[digest]; ok {
			if gs.longDFEntries.Load() < maxLongPrefixDFCacheEntries {
				if gs.longInMemDFCache == nil {
					gs.longInMemDFCache = make(map[string]int)
				}
				gs.longInMemDFCache[term] = d
				gs.longDFEntries.Add(1)
			}
			return d
		}
	}
	d, ok := gs.sumLiveDF(term, stop)
	if !ok {
		return 0
	}
	if gs.longDFEntries.Load() < maxLongPrefixDFCacheEntries {
		if gs.longInMemDFCache == nil {
			gs.longInMemDFCache = make(map[string]int)
		}
		gs.longInMemDFCache[term] = d
		gs.longDFEntries.Add(1)
	}
	return d
}

// evictLongInMemPrefix drops in-memory long-term map headers covered by a
// published full-prefix S-way merge. Caller must NOT hold entry.mu or gs.mu.
func (gs *globalStats) evictLongInMemPrefix(prefix string) {
	gs.mu.Lock()
	if len(gs.longInMemDFCache) > 0 {
		var removed int32
		for k := range gs.longInMemDFCache {
			if strings.HasPrefix(k, prefix) {
				delete(gs.longInMemDFCache, k)
				removed++
			}
		}
		if len(gs.longInMemDFCache) == 0 {
			gs.longInMemDFCache = nil
		}
		if removed > 0 {
			gs.longDFEntries.Add(-removed)
		}
	}
	gs.mu.Unlock()
}

// dfShortString is dfBytes for a short (<= maxTermBytes) term already held as
// a Go string (from an in-memory segment's sortedTerms), avoiding a heap string
// copy on dfCache miss. Callers must enforce stop checks around the call.
func (gs *globalStats) dfShortString(term string) int {
	gs.mu.Lock()
	d, ok := gs.dfCache[term]
	gs.mu.Unlock()
	if ok {
		return d
	}
	return gs.dfShortStringSlow(term)
}

func (gs *globalStats) dfShortStringSlow(term string) int {
	stop := gs.stop
	if stop != nil && stop() {
		return 0
	}
	gs.mu.Lock()
	if stop != nil && stop() {
		gs.mu.Unlock()
		return 0
	}
	if d, ok := gs.dfCache[term]; ok {
		gs.mu.Unlock()
		return d
	}
	d, ok := gs.sumLiveDF(term, stop)
	if !ok {
		gs.mu.Unlock()
		return 0
	}
	if gs.dfCache == nil {
		gs.dfCache = make(map[string]int)
	}
	gs.dfCache[term] = d
	gs.mu.Unlock()
	return d
}

// readyPrefixDFsForSegment returns already-computed per-segment prefix DFs and
// their inclusive startKey without triggering a merge.
func (gs *globalStats) readyPrefixDFsForSegment(prefix string, seg *Segment) (*prefixDFVec, string, bool) {
	gs.mu.Lock()
	entry := gs.prefixDFs[prefix]
	gs.mu.Unlock()
	if entry == nil || !entry.ready.Load() {
		return nil, "", false
	}
	dfs, ok := entry.dfsFor(seg)
	return dfs, entry.startKey, ok
}

// prefixDFsForSegment returns the precomputed global live DF slice aligned 1-to-1
// with seg's dictionary-order scan for prefix starting at the returned startKey.
// The first caller for prefix precomputes global live DFs across all
// gs.idx.segments from [startKey, prefixSuccessor(prefix)) and caches only the
// per-segment uint32 DF slices keyed by the query-owned prefix string. When
// simultaneous loaded-segment FSTIterator key capacity fits within
// maxPrefixMergeIterKeyBytes, it runs a zero-hash S-way ordered merge; larger
// key×segment combinations switch to a sequential single-reused-FSTIterator scan
// so peak heap stays O(1 iterator) independent of segment count. If a subsequent
// segment encounters a long term or exceeds the merge threshold before an
// existing entry's startKey, requesting startKey == prefix upgrades once to a
// full-prefix entry without mutating any already-published entry. Returns
// ok=false, err=nil when seg is outside gs.idx.segments or a DF exceeds uint32.
func (gs *globalStats) prefixDFsForSegment(prefix, startKey string, hintKeyLen int, seg *Segment, stop func() bool) (*prefixDFVec, string, bool, error) {
	if stop == nil {
		stop = gs.stopFn()
	}
	if stop != nil && stop() {
		return nil, "", false, errStreamStopped
	}
	gs.mu.Lock()
	entry := gs.prefixDFs[prefix]
	if entry == nil || (startKey == prefix && entry.startKey != prefix) {
		if gs.idx == nil || !slices.Contains(gs.idx.segments, seg) {
			gs.mu.Unlock()
			return nil, "", false, nil
		}
		entry = &prefixDFEntry{startKey: startKey}
		if gs.prefixDFs == nil {
			gs.prefixDFs = make(map[string]*prefixDFEntry)
		}
		gs.prefixDFs[prefix] = entry
	}
	gs.mu.Unlock()

	entry.mu.Lock()
	if stop != nil && stop() {
		if !entry.ready.Load() {
			gs.dropUnfinishedPrefixDF(prefix, entry)
		}
		entry.mu.Unlock()
		return nil, "", false, errStreamStopped
	}
	if entry.ready.Load() {
		dfs, ok := entry.dfsFor(seg)
		entry.mu.Unlock()
		return dfs, entry.startKey, ok, nil
	}
	if gs.idx == nil || !slices.Contains(gs.idx.segments, seg) {
		gs.dropUnfinishedPrefixDF(prefix, entry)
		entry.mu.Unlock()
		return nil, "", false, nil
	}
	segs, dfs, ok, err := gs.computePrefixDFs(prefix, entry.startKey, hintKeyLen, stop)
	if err != nil || !ok {
		gs.dropUnfinishedPrefixDF(prefix, entry)
		entry.mu.Unlock()
		return nil, "", false, err
	}
	entry.segs = segs
	entry.dfs = dfs
	entry.ready.Store(true)
	gs.hasPrefixDFs.Store(true)
	segDFs, found := entry.dfsFor(seg)
	entry.mu.Unlock()
	if entry.startKey == prefix && gs.longDFEntries.Load() > 0 {
		gs.evictLongInMemPrefix(prefix)
	}
	return segDFs, entry.startKey, found, nil
}

// dropUnfinishedPrefixDF removes an aborted prefixDFEntry so cancellation leaves
// gs.prefixDFs clean. Caller holds entry.mu (lock order: entry.mu -> gs.mu).
func (gs *globalStats) dropUnfinishedPrefixDF(prefix string, entry *prefixDFEntry) {
	gs.mu.Lock()
	if gs.prefixDFs[prefix] == entry {
		delete(gs.prefixDFs, prefix)
	}
	gs.mu.Unlock()
}

type prefixMergeCursor struct {
	si        int
	seg       *Segment
	pooled    *pooledPrefixIter
	it        *vellum.FSTIterator
	maxKeyCap int
	iterErr   error
	terms     []string
	pos       int
	key       []byte
	off       uint64
	tp        *termPostings
}

func (c *prefixMergeCursor) advance() (bool, error) {
	if c.it != nil {
		err := c.it.Next()
		if err == vellum.ErrIteratorDone {
			return false, nil
		}
		if err != nil {
			c.iterErr = err
			return false, err
		}
		c.key, c.off = c.it.Current()
		if cap(c.key) > c.maxKeyCap {
			c.maxKeyCap = cap(c.key)
		}
		return true, nil
	}
	for c.pos < len(c.terms) {
		term := c.terms[c.pos]
		c.pos++
		if tp, ok := c.seg.terms[term]; ok {
			c.key = util.UnsafeStringToBytes(term)
			c.tp = tp
			return true, nil
		}
	}
	return false, nil
}

func prefixCursorLess(a, b *prefixMergeCursor, prefixLen int) bool {
	return bytes.Compare(a.key[prefixLen:], b.key[prefixLen:]) < 0
}

func siftDownPrefixCursors(h []*prefixMergeCursor, i, prefixLen int) {
	n := len(h)
	for {
		left := 2*i + 1
		if left >= n {
			return
		}
		smallest := left
		if right := left + 1; right < n && prefixCursorLess(h[right], h[left], prefixLen) {
			smallest = right
		}
		if !prefixCursorLess(h[smallest], h[i], prefixLen) {
			return
		}
		h[i], h[smallest] = h[smallest], h[i]
		i = smallest
	}
}

func (idx *Index) liveLoadedDirDF(si int, seg *Segment, directory termDirectoryReader, stop func() bool, docs *[BlockSize]int64) (int, bool) {
	live := idx.liveOrd[si]
	if live == nil {
		return directory.df, true
	}
	df := 0
	rem := directory.df
	for range directory.blockCount {
		if stop != nil && stop() {
			return 0, false
		}
		block, ok := directory.next()
		if !ok {
			break
		}
		want := min(BlockSize, rem)
		n := decodeBlockDocs(block.docs, block.prevDoc, docs[:want])
		seg.trace.visit(n, 0)
		for i := 0; i < n; i++ {
			if stop != nil && stop() {
				return 0, false
			}
			ord := docs[i]
			if ord >= 0 && ord < seg.N && live.live(ord) {
				df++
			}
		}
		rem -= want
	}
	return df, true
}

func (idx *Index) hasLoadedSegment() bool {
	for _, seg := range idx.segments {
		if seg.dict != nil {
			return true
		}
	}
	return false
}

func (idx *Index) liveLoadedDF(si int, seg *Segment, term string, stop func() bool) (int, bool) {
	off, found, err := seg.dict.get(term)
	if err != nil || !found {
		return 0, true
	}
	var dirtyDocs [BlockSize]int64
	return idx.liveLoadedDFAt(si, seg, off, stop, &dirtyDocs)
}

func (idx *Index) liveLoadedDFAt(si int, seg *Segment, off uint64, stop func() bool, docs *[BlockSize]int64) (int, bool) {
	directory, ok := seg.validatedPhraseDirectoryAt(off)
	if !ok {
		return 0, true
	}
	return idx.liveLoadedDirDF(si, seg, directory, stop, docs)
}

func (gs *globalStats) cursorLiveDF(c *prefixMergeCursor, stop func() bool, dirtyDocs *[BlockSize]int64) (int, bool) {
	if c.it != nil {
		if gs.idx.liveOrd[c.si] == nil {
			df, _ := c.seg.termDFAt(c.off)
			return df, true
		}
		return gs.idx.liveLoadedDFAt(c.si, c.seg, c.off, stop, dirtyDocs)
	}
	return gs.idx.liveTermDFUntil(c.si, c.tp, stop)
}

// maxPrefixMergeIterKeyBytes caps the total key-buffer capacity held across
// simultaneously open loaded-segment vellum.FSTIterators during S-way prefix
// DF merging. Each key byte in an FSTIterator allocates ~250 bytes of vellum
// state/stack memory (~32 MiB per iterator for 128 KiB json_value leaves), so
// opening S iterators simultaneously spikes O(S * keyLen) heap. Keeping
// simultaneous loaded iterators under 16 KiB caps S-way iterator heap to ~4 MiB
// while preserving zero-hash S-way merges for short and 128B broad scans; larger
// key×segment combinations switch to computePrefixDFsSequentialInto, which
// reuses a single FSTIterator one segment at a time.
const maxPrefixMergeIterKeyBytes = 16 << 10

func (c *prefixMergeCursor) release() {
	if c.pooled != nil {
		c.seg.dict.releasePrefixIter(c.pooled, c.maxKeyCap, c.iterErr)
		c.pooled = nil
	}
	c.it = nil
	c.key = nil
}

func detachLargestIter(cursors []prefixMergeCursor) *vellum.FSTIterator {
	best := -1
	for i := range cursors {
		if cursors[i].it != nil && (best < 0 || cursors[i].maxKeyCap > cursors[best].maxKeyCap) {
			best = i
		}
	}
	if best < 0 {
		return nil
	}
	it := cursors[best].it
	cursors[best].it = nil
	cursors[best].pooled = nil
	cursors[best].key = nil
	return it
}

func (gs *globalStats) computePrefixDFs(prefix, startKey string, hintKeyLen int, stop func() bool) ([]*Segment, []prefixDFVec, bool, error) {
	if stop != nil && stop() {
		return nil, nil, false, errStreamStopped
	}
	segs := gs.idx.segments
	nseg := len(segs)
	dfs := make([]prefixDFVec, nseg)

	loadedSegs := 0
	for _, seg := range segs {
		if seg.dict != nil {
			loadedSegs++
		}
	}
	if loadedSegs > 1 && hintKeyLen > maxPrefixMergeIterKeyBytes/loadedSegs {
		return gs.computePrefixDFsSequentialInto(prefix, startKey, dfs, nil, stop)
	}

	cursors := make([]prefixMergeCursor, nseg)
	usedCursors := 0
	releaseCursors := func() {
		for i := 0; i < usedCursors; i++ {
			cursors[i].release()
		}
		usedCursors = 0
	}
	defer releaseCursors()

	h := make([]*prefixMergeCursor, 0, nseg)
	loadedSeen := 0
	openLoadedCursors := 0
	openLoadedKeyBytes := 0
	for si, seg := range segs {
		if stop != nil && stop() {
			return nil, nil, false, errStreamStopped
		}
		if seg.dict != nil {
			loadedSeen++
			p, ok, err := seg.dict.acquirePrefixFromIter(startKey, prefix)
			if err != nil {
				return nil, nil, false, err
			}
			if !ok {
				continue
			}
			term, off := p.it.Current()
			keyCap := max(len(startKey), cap(term))
			c := &cursors[usedCursors]
			usedCursors++
			*c = prefixMergeCursor{
				si:        si,
				seg:       seg,
				pooled:    p,
				it:        p.it,
				maxKeyCap: keyCap,
				key:       term,
				off:       off,
			}
			openLoadedCursors++
			openLoadedKeyBytes += keyCap
			if (openLoadedCursors > 1 || loadedSeen < loadedSegs) && openLoadedKeyBytes > maxPrefixMergeIterKeyBytes {
				reuseIter := detachLargestIter(cursors[:usedCursors])
				releaseCursors()
				return gs.computePrefixDFsSequentialInto(prefix, startKey, dfs, reuseIter, stop)
			}
			h = append(h, c)
			continue
		}
		terms := seg.prefixRangeFrom(startKey, prefix)
		c := &cursors[usedCursors]
		*c = prefixMergeCursor{si: si, seg: seg, terms: terms}
		ok, _ := c.advance()
		if !ok {
			continue
		}
		usedCursors++
		h = append(h, c)
	}

	prefixLen := len(prefix)
	for i := len(h)/2 - 1; i >= 0; i-- {
		siftDownPrefixCursors(h, i, prefixLen)
	}

	var (
		scratchBuf [128]byte
		dirtyDocs  [BlockSize]int64
	)
	scratchKey := scratchBuf[:0]
	tiedSegs := make([]int, 0, len(h))
	for len(h) > 1 {
		if stop != nil && stop() {
			return nil, nil, false, errStreamStopped
		}
		scratchKey = append(scratchKey[:0], h[0].key[prefixLen:]...)
		tiedSegs = tiedSegs[:0]
		var globalDF int64
		for len(h) > 0 && bytes.Equal(h[0].key[prefixLen:], scratchKey) {
			c := h[0]
			df, ok := gs.cursorLiveDF(c, stop, &dirtyDocs)
			if !ok {
				return nil, nil, false, errStreamStopped
			}
			globalDF += int64(df)
			tiedSegs = append(tiedSegs, c.si)
			prevCap := c.maxKeyCap
			wasLoaded := c.it != nil
			more, err := c.advance()
			if err != nil {
				return nil, nil, false, err
			}
			if more {
				if wasLoaded && c.maxKeyCap > prevCap {
					openLoadedKeyBytes += c.maxKeyCap - prevCap
				}
				siftDownPrefixCursors(h, 0, prefixLen)
				if openLoadedCursors > 1 && openLoadedKeyBytes > maxPrefixMergeIterKeyBytes {
					// Budget tripped mid-merge before appending tiedSegs for scratchKey:
					// dfs[si] holds exact global DFs for [startKey, prefix+scratchKey).
					// Hand off [prefix+scratchKey, prefixSucc) to sequential scan.
					resumeKey := prefix + string(scratchKey)
					reuseIter := detachLargestIter(cursors[:usedCursors])
					releaseCursors()
					return gs.computePrefixDFsSequentialInto(prefix, resumeKey, dfs, reuseIter, stop)
				}
			} else {
				if wasLoaded {
					openLoadedKeyBytes -= prevCap
					openLoadedCursors--
				}
				c.release()
				last := len(h) - 1
				h[0] = h[last]
				h[last] = nil
				h = h[:last]
				if len(h) > 0 {
					siftDownPrefixCursors(h, 0, prefixLen)
				}
			}
		}
		if globalDF < 0 || uint64(globalDF) > math.MaxUint32 {
			return nil, nil, false, nil
		}
		df32 := uint32(globalDF)
		for _, si := range tiedSegs {
			dfs[si].append(df32)
		}
	}
	if len(h) == 1 {
		c := h[0]
		for {
			if stop != nil && stop() {
				return nil, nil, false, errStreamStopped
			}
			df, ok := gs.cursorLiveDF(c, stop, &dirtyDocs)
			if !ok {
				return nil, nil, false, errStreamStopped
			}
			if df < 0 || uint64(df) > math.MaxUint32 {
				return nil, nil, false, nil
			}
			dfs[c.si].append(uint32(df))
			more, err := c.advance()
			if err != nil {
				return nil, nil, false, err
			}
			if !more {
				c.release()
				break
			}
		}
	}
	if stop != nil && stop() {
		return nil, nil, false, errStreamStopped
	}
	return segs, dfs, true, nil
}

// computePrefixDFsSequentialInto computes global live DFs for [startKey, prefixSucc)
// across all gs.idx.segments while holding at most ONE vellum.FSTIterator at a time,
// reusing that single iterator's preallocated state stack across loaded segments via
// Reset (and discarding it on return). Each segment's matching terms are appended to
// dfs[si] as dense term IDs indexed by SHA-256 suffix digest, then resolved in-place
// to uint32 global DFs once all segments finish.
func (gs *globalStats) computePrefixDFsSequentialInto(
	prefix, startKey string,
	dfs []prefixDFVec,
	reuseIter *vellum.FSTIterator,
	stop func() bool,
) ([]*Segment, []prefixDFVec, bool, error) {
	if stop != nil && stop() {
		return nil, nil, false, errStreamStopped
	}
	segs := gs.idx.segments
	nseg := len(segs)
	baseLen := make([]int, nseg)
	for si := range dfs {
		baseLen[si] = dfs[si].len()
	}

	prefixLen := len(prefix)
	startBuf := []byte(startKey)
	endBuf := prefixSuccessor(util.UnsafeStringToBytes(prefix))

	var globalDFByID []int64
	{
		termIDByDigest := make(map[[32]byte]uint32)
		var dirtyDocs [BlockSize]int64
		it := reuseIter

		recordTerm := func(si int, key []byte, df int) bool {
			digest := sha256.Sum256(key[prefixLen:])
			id, ok := termIDByDigest[digest]
			if !ok {
				if uint64(len(globalDFByID)) > math.MaxUint32 {
					return false
				}
				id = uint32(len(globalDFByID))
				termIDByDigest[digest] = id
				globalDFByID = append(globalDFByID, int64(df))
			} else {
				globalDFByID[id] += int64(df)
			}
			dfs[si].append(id)
			return true
		}

		for si, seg := range segs {
			if stop != nil && stop() {
				return nil, nil, false, errStreamStopped
			}
			if seg.dict != nil {
				if it == nil {
					it = new(vellum.FSTIterator)
				}
				err := it.Reset(seg.dict.fst, startBuf, endBuf, nil)
				if err == vellum.ErrIteratorDone {
					continue
				}
				if err != nil {
					return nil, nil, false, err
				}
				for {
					if stop != nil && stop() {
						return nil, nil, false, errStreamStopped
					}
					term, off := it.Current()
					var (
						df int
						ok bool
					)
					if gs.idx.liveOrd[si] == nil {
						df, _ = seg.termDFAt(off)
						ok = true
					} else {
						df, ok = gs.idx.liveLoadedDFAt(si, seg, off, stop, &dirtyDocs)
					}
					if !ok {
						return nil, nil, false, errStreamStopped
					}
					if !recordTerm(si, term, df) {
						return nil, nil, false, nil
					}
					err = it.Next()
					if err == vellum.ErrIteratorDone {
						break
					}
					if err != nil {
						return nil, nil, false, err
					}
				}
				continue
			}
			for _, term := range seg.prefixRangeFrom(startKey, prefix) {
				if stop != nil && stop() {
					return nil, nil, false, errStreamStopped
				}
				tp, ok := seg.terms[term]
				if !ok {
					continue
				}
				df, liveOK := gs.idx.liveTermDFUntil(si, tp, stop)
				if !liveOK {
					return nil, nil, false, errStreamStopped
				}
				if !recordTerm(si, util.UnsafeStringToBytes(term), df) {
					return nil, nil, false, nil
				}
			}
		}
	}

	for si := range dfs {
		if stop != nil && stop() {
			return nil, nil, false, errStreamStopped
		}
		if !dfs[si].resolveFrom(baseLen[si], globalDFByID) {
			return nil, nil, false, nil
		}
	}
	if stop != nil && stop() {
		return nil, nil, false, errStreamStopped
	}
	return segs, dfs, true, nil
}

// idfForDF is idfFor for a caller that holds only the term's segment df.
func (gs *globalStats) idfForDF(seg *Segment, term string, df int) float64 {
	if gs == nil {
		return idfSquared(seg.N, df)
	}
	return idfSquared(gs.n, gs.df(term))
}

// liveSinglePhraseDF uses term document frequencies for one exact slot. Dirty
// loaded segments can count live postings from the encoded directory without
// allocating a directory or decoding positional payloads.
func (idx *Index) liveSinglePhraseDF(si int, seg *Segment, term string, stop func() bool) (int, bool) {
	if seg.dict == nil {
		if p := seg.terms[term]; p != nil {
			return idx.liveTermDFUntil(si, p, stop)
		}
		return 0, true
	}
	if idx.liveOrd[si] == nil {
		directory, ok := seg.validatedPhraseDirectory(term)
		if !ok {
			return 0, true
		}
		return directory.df, true
	}
	c := seg.newPhraseCursor(term)
	if c == nil {
		return 0, true
	}
	defer releasePhraseCursors([]*phraseCursor{c})
	df := 0
	for !c.atEnd() {
		if stop != nil && stop() {
			return 0, false
		}
		ord := c.doc()
		if ord != math.MaxInt64 && idx.isLive(si, ord) {
			df++
		}
		c.idx++
	}
	return df, true
}

// phraseDf memoizes the corpus-global LIVE document count for a phrase.
// The count excludes superseded ordinals.
func (gs *globalStats) phraseDf(slots []phraseSlot) int {
	d, _ := gs.phraseDfUntil(slots, gs.stopFn())
	return d
}

func (gs *globalStats) phraseDfUntil(slots []phraseSlot, stop func() bool) (int, bool) {
	return gs.phraseDfWithScratch(slots, stop, nil)
}

// scratch, when present, belongs to the DAAT scan requesting this count.
func (gs *globalStats) phraseDfWithScratch(slots []phraseSlot, stop func() bool, scratch *daatPositionScratch) (int, bool) {
	var streamDone <-chan struct{}
	if stop == nil && gs.idx != nil && gs.idx.streamDone != nil {
		streamDone = gs.idx.streamDone
	}
	gs.mu.Lock()
	defer gs.mu.Unlock()
	if (stop != nil && stop()) || streamCanceled(streamDone) {
		return 0, false
	}
	key := slotsKey(slots)
	if d, ok := gs.phraseDfCache[key]; ok {
		return d, true
	}
	var aborted atomic.Bool
	if stop != nil {
		// Remember cancellation observed by any inner walk, including a
		// walk that stopped midway through a segment.
		check := stop
		stop = func() bool {
			if aborted.Load() {
				return true
			}
			if check() {
				aborted.Store(true)
				return true
			}
			return false
		}
	}
	idx := gs.idx
	singleExact := len(slots) == 1 && !slots[0].star
	countSegment := func(si int) int {
		segStop := stop
		if segStop == nil && streamDone != nil {
			var calls uint32
			segStop = func() bool {
				if aborted.Load() {
					return true
				}
				if calls&63 == 0 {
					if streamCanceled(streamDone) {
						aborted.Store(true)
						return true
					}
				}
				calls++
				return false
			}
		}
		if segStop != nil && segStop() {
			return 0
		}
		seg := idx.segments[si]
		if isLonePrefixPhrase(slots) {
			if segStop == nil {
				return seg.singlePrefixPhraseDF(slots[0].term, idx.liveOrd[si])
			}
			count := 0
			seg.visitPhraseUntil(slots, segStop, func(ord int64, _ int) {
				if idx.isLive(si, ord) {
					count++
				}
			})
			return count
		}
		if singleExact {
			df, _ := idx.liveSinglePhraseDF(si, seg, slots[0].term, segStop)
			return df
		}

		count := 0
		seg.visitPhraseUntil(slots, segStop, func(ord int64, _ int) {
			if idx.isLive(si, ord) {
				count++
			}
		})
		return count
	}
	workers := 1
	if gs.prefixDFWorkers > 0 && len(slots) > 1 && !exactPhraseSlots(slots) {
		workers = gs.prefixDFWorkers
	} else if gs.parallelPhraseDF {
		if gs.phraseDFReserved == 0 {
			workers = idx.phraseDFWorkers(slots)
		} else if len(slots) > 1 && exactPhraseSlots(slots) {
			workers = min(idx.phraseWorkers(slots), idx.positionWorkers(gs.phraseDFSlots))
		}
		// Apply the stream ceiling before reserving a thread and position
		// buffers for each peer. The initiating scan can count inline.
		if gs.phraseDFLimit > 0 {
			workers = min(workers, gs.phraseDFLimit)
		}
		workers = max(1, workers-gs.phraseDFReserved)
	}
	if scratch != nil && !singleExact {
		scratch.close()
	}
	d := 0
	if workers <= 1 {
		for si := range idx.segments {
			if (stop != nil && stop()) || aborted.Load() || streamCanceled(streamDone) {
				return 0, false
			}
			d += countSegment(si)
		}
	} else {
		counts := make([]int, workers)
		fanOutSegments(len(idx.segments), workers, func(w, si int) { counts[w] += countSegment(si) })
		for _, count := range counts {
			d += count
		}
	}
	// Publish only after every segment completed without cancellation.
	if (stop != nil && stop()) || aborted.Load() || streamCanceled(streamDone) {
		return 0, false
	}
	gs.phraseDfCache[key] = d
	return d, true
}

// phraseIdfFor is a phrase clause's idf² under the global corpus stats (global N +
// cross-segment phrase df), or the segment-local stats when gs is nil — so a phrase
// clause ranks consistently across a base + CDC tail, like the term/prefix clauses.
func (gs *globalStats) phraseIdfFor(seg *Segment, slots []phraseSlot, localHits int) float64 {
	if gs == nil {
		return idfSquared(seg.N, localHits)
	}
	return idfSquared(gs.n, gs.phraseDf(slots))
}

// avgdl is the global average doc length, or the segment's own when gs is nil.
func (gs *globalStats) avgdl(seg *Segment) float64 {
	if gs == nil {
		return seg.avgDocLenOrMean()
	}
	return gs.avgDocLen
}

// wandPrepass computes the segment visit order and, when active, per-segment query
// score ceilings for the WAND pre-pass. With the pre-pass off, the query not a pure
// disjunction of terms, or a single segment, it returns the natural index order and a
// nil ceiling slice (no reordering, no whole-segment skip — behaviour unchanged). On a
// disjunctive (bag-of-words) query with the pre-pass on, it computes each segment's
// ceiling (queryCeilingWAND, dict lookups only) and orders segments by ceiling
// descending so the strongest segment raises the shared floor first; the returned
// ceilings then drive the whole-segment skip in the search loop. Reordering never
// changes results (the merge is order-independent) and the skip is strict, so the
// top-k is identical with the pre-pass on or off.
// ceilPrepassMinSegPerWorker is the segments-per-worker threshold at or above which the
// ceiling pass fans out instead of running serially. The ceiling pass is nseg dict
// lookups (no posting walk), so serially it is a small fraction of the search it orders
// and skips — and at a few segments per worker, goroutine-launch overhead costs more
// than the lookups save. A segment sweep (wiki_en_3f, 12 cores) showed the serial pass
// only became a measurable tax at 8 segments per worker (96 segments), so that is the
// crossover; below it serial wins.
const ceilPrepassMinSegPerWorker = 8

type fanOutOpt struct {
	n       int
	capture bool
	onPanic func(any) any
}

// fanOut visits segments in order (or 0..opt.n-1 when order is nil) using at
// most workers goroutines. Each callback receives a stable worker ID in
// [0, workers). All visits are attempted even after a panic, and the first
// panic is re-raised on the caller unless capture is set.
func fanOut(order []int, workers int, visit func(worker, si int), opts ...fanOutOpt) any {
	n := len(order)
	capture := false
	var onPanic func(any) any
	if len(opts) != 0 {
		if order == nil {
			n = opts[0].n
		}
		capture = opts[0].capture
		onPanic = opts[0].onPanic
	}
	if workers <= 0 || n <= 0 {
		return nil
	}
	var once sync.Once
	var panicked any
	run := func(worker, i int) {
		defer func() {
			if r := recover(); r != nil {
				if onPanic != nil {
					r = onPanic(r)
				}
				once.Do(func() { panicked = r })
			}
		}()
		si := i
		if order != nil {
			si = order[i]
		}
		visit(worker, si)
	}
	if workers == 1 || n == 1 {
		for i := range n {
			run(0, i)
		}
	} else {
		var next atomic.Int64
		var wg sync.WaitGroup
		walk := func(worker int) {
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				run(worker, i)
			}
		}
		// A nested phrase count already owns the initiating scan's worker.
		// Reuse it so a waiting caller never adds an extra search goroutine.
		for worker := 1; worker < min(workers, n); worker++ {
			wg.Go(func() { walk(worker) })
		}
		walk(0)
		wg.Wait()
	}
	if capture {
		return panicked
	}
	if panicked != nil {
		panic(panicked)
	}
	return nil
}

// RunRecovered executes fn within fulltext2's approved panic-capture boundary
// (fanOut) and converts any recovered panic into a moerr error while the live
// panic stack is still intact. Used by background streaming/probe producer
// goroutines so panics return as query errors instead of crashing the CN.
func RunRecovered(ctx context.Context, label string, fn func() error) (err error) {
	if r := fanOut(nil, 1, func(_, _ int) {
		err = fn()
	}, fanOutOpt{
		n:       1,
		capture: true,
		onPanic: func(v any) any {
			perr := moerr.ConvertPanicError(ctx, v)
			logutil.Errorf("[fulltext2] %s panicked: %v", label, perr)
			return perr
		},
	}); r != nil {
		if perr, ok := r.(error); ok {
			return perr
		}
		return moerr.ConvertPanicError(ctx, r)
	}
	return err
}

// fanOutSegments claims ordinals 0..nseg-1 using at most workers goroutines.
func fanOutSegments(nseg, workers int, fn func(worker, si int)) {
	fanOut(nil, workers, fn, fanOutOpt{n: nseg})
}

func (idx *Index) wandPrepass(q BoolQuery, algo ScoreAlgo, gs *globalStats, workers int) (order []int, ceil []float32) {
	nseg := len(idx.segments)
	order = make([]int, nseg)
	for i := range order {
		order[i] = i
	}
	clauses, ok := disjunctiveTerms(q)
	// The pre-pass is unconditional (like the shared floor — no toggle), but only pays off
	// when an earlier segment's floor is established before a later one is searched:
	// serial (workers==1), or a multi-wave fan-out (nseg > workers) where later segments
	// wait on the semaphore. It applies only to the disjunctive (BM25 bag-of-words) shape.
	// Otherwise — a single parallel wave (nseg <= workers, the common post-MERGE steady
	// state of ~cores segments, where every segment starts together with floor=-Inf so no
	// whole-segment skip can fire), a non-disjunctive query, or a lone segment — it is a
	// no-op (natural order, nil ceilings) and the always-on block-level floor does the work.
	if !ok || nseg <= 1 || (workers > 1 && nseg <= workers) {
		return order, nil
	}
	stop := gs.stopFn()
	ceil = make([]float32, nseg)
	computeCeil := func(si int) {
		if stop != nil && stop() {
			return
		}
		seg := idx.segments[si]
		ceil[si] = seg.queryCeilingWAND(clauses, algo, gs, gs.avgdl(seg))
	}
	// Serial unless there are enough segments per worker to amortize goroutine overhead;
	// then fan out over the same worker budget as the search. Each worker writes ONLY its
	// own ceil[si]; gs.df is mutex-guarded and segment lookups are read-only.
	if workers <= 1 || nseg < ceilPrepassMinSegPerWorker*workers {
		for si := range idx.segments {
			if stop != nil && stop() {
				return order, nil
			}
			computeCeil(si)
		}
	} else {
		fanOut(order, workers, func(_, si int) { computeCeil(si) })
		if stop != nil && stop() {
			return order, nil
		}
	}
	sort.SliceStable(order, func(a, b int) bool { return ceil[order[a]] > ceil[order[b]] })
	return order, ceil
}

// highDFKept returns clauses with ranked high-df terms removed: a single-term clause whose
// global df/N reaches cutoff is dropped. It returns the input UNCHANGED when the cutoff is
// off (<=0 or >1), when there is at most one clause, when nothing crosses the cutoff, or
// when no kept clause can match (every kept term has df 0 — never empty the query). Only
// atomic terms are considered; phrase/prefix/group clauses are always kept. gs.df memoizes
// the df lookups, so the later idf pass reuses them. A dropped term matches nearly every
// doc with idf≈0, so removing it cannot displace a top-k doc that matches any surviving
// term; a doc matching only dropped terms scored ≈0 and was never competitive.
// Returns ok=false when cancelled via gs.stop.
func (idx *Index) highDFKept(clauses []clause, gs *globalStats, cutoff float64) ([]clause, bool) {
	stop := gs.stopFn()
	if stop != nil && stop() {
		return nil, false
	}
	if cutoff <= 0 || cutoff > 1 || gs.n <= 0 || len(clauses) <= 1 {
		return clauses, true
	}
	thresh := cutoff * float64(gs.n)
	kept := make([]clause, 0, len(clauses))
	matchable := 0
	for _, c := range clauses {
		if stop != nil && stop() {
			return nil, false
		}
		if c.kind != clauseTerm {
			kept = append(kept, c)
			matchable++
			continue
		}
		df, ok := gs.dfUntil(c.terms[0], stop)
		if !ok {
			return nil, false
		}
		if float64(df) >= thresh {
			continue
		}
		kept = append(kept, c)
		if df > 0 {
			matchable++
		}
	}
	if matchable == 0 || len(kept) == len(clauses) {
		return clauses, true
	}
	return kept, true
}

// SearchBoolean runs a parsed boolean-mode query across the index and returns the
// global top-k (score desc; equal scores are order-unspecified). Each segment is scored on the
// GLOBAL corpus stats (globalStats), and its walk admits only the LIVE copy of a pk
// (liveness ANDed into the WHERE prefilter). The query-wide DAAT heap and the
// merged per-segment collectors therefore rank only live documents, even across
// a base + CDC tail. All clause types (term, prefix, phrase, and the disjunctive WAND
// path) score on global stats — a phrase clause uses the cross-segment phrase df.
func (idx *Index) SearchBoolean(q BoolQuery, algo ScoreAlgo, k int, filter *prefilter) ([]Result, error) {
	if streamCanceled(idx.streamDone) {
		return nil, errStreamStopped
	}
	if k <= 0 || idx.globalN == 0 {
		return nil, nil
	}
	c, singlePhrase := singleTopKPhrase(q)
	if singlePhrase && c.canDeferPhraseIDF() {
		idx.trace.path("phrase", "")
		top := idx.collectPhraseTopK(c.phrase, algo, k, filter)
		if streamCanceled(idx.streamDone) {
			return nil, errStreamStopped
		}
		return top.booleanResults(idx.segments, idx.globalN, c.weight), nil
	}
	prefixesFit := idx.admitsPrefixCursors(q)
	if prefixesFit && pureSinglePrefixMust(q) {
		idx.trace.path("prefix_must", "")
		return idx.searchSinglePrefixMust(q, algo, k, filter)
	}
	gs := idx.newGlobalStats()
	stop := gs.stopFn()
	// Ranked bag-of-words high-df cutoff (fulltext2_search_df_cutoff, carried on the query):
	// drop pure-disjunction SHOULD terms whose global df reaches the cutoff before the WAND
	// search. No-op (q.dfCutoff==0) for every non-bag-of-words shape.
	clauses, disjunctive := disjunctiveTerms(q)
	if disjunctive {
		var ok bool
		q.should, ok = idx.highDFKept(clauses, gs, q.dfCutoff)
		if !ok {
			return nil, errStreamStopped
		}
	}
	_, conjunctive := conjunctiveTerms(q)
	if prefixesFit && !singlePhrase && !conjunctive && !disjunctive && isDAATBoolean(q) && positionalPrefixesFit(q, idx.segments, idx.streamDone) {
		if streamCanceled(idx.streamDone) {
			return nil, errStreamStopped
		}
		idx.trace.path("daat", "")
		return idx.searchBooleanDAAT(q, algo, k, filter, gs)
	}
	if streamCanceled(idx.streamDone) {
		return nil, errStreamStopped
	}

	if idx.trace != nil {
		switch {
		case singlePhrase:
			idx.trace.path("phrase", "")
		case conjunctive:
			idx.trace.path("conjunction", "")
		case disjunctive:
			idx.trace.path("wand", "")
		case !prefixesFit:
			idx.trace.path("dense", "prefix_budget")
		default:
			idx.trace.path("dense", "daat_ineligible")
		}
	}
	nseg := len(idx.segments)
	// Segments are searched on threadsSearch workers. Each worker collects into its own
	// heap of k candidates keyed by (segment, ordinal) across every segment it claims,
	// so the heaps hold workers×k entries, not segments×k. The shared state is gs: its
	// df caches are mutex-guarded, and its minScore floor is an atomic results-neutral
	// pruning hint, raised only from a full heap. Liveness is applied inside each walk,
	// so every candidate is the one live copy of its pk; PK and INCLUDE values are
	// decoded only for the final k.
	workers := int(vectorindex.GetConcurrency(int64(idx.threadsSearch)))
	workers = max(1, min(workers, nseg))
	// Keep the dense evaluator and the non-deferred single-phrase path serial.
	if !conjunctive && !disjunctive {
		workers = 1
	}
	heaps := make([]*topKHeap, workers)
	scratch := make([]segScratch, workers)
	errs := make([]error, workers)
	// order is the segment visit order; ceil[si] (when non-nil) is seg si's query-score
	// ceiling. With the WAND pre-pass on a disjunctive (bag-of-words) query, segments are
	// visited highest-ceiling first so the shared floor climbs fastest, and a segment
	// whose ceiling is below the floor is skipped whole (its docs cannot enter the top-k).
	order, ceil := idx.wandPrepass(q, algo, gs, workers)
	if streamCanceled(idx.streamDone) {
		return nil, errStreamStopped
	}
	searchSeg := func(w, si int) {
		if errs[w] != nil {
			return
		}
		if stop != nil && stop() {
			errs[w] = errStreamStopped
			return
		}
		if ceil != nil && ceil[si] < gs.floor() {
			return // whole-segment skip: ceiling below the global floor → no top-k doc here
		}
		if heaps[w] == nil {
			heaps[w] = newTopKHeap(k, idx.globalN)
		}
		seg := idx.segments[si]
		ws := &scratch[w]
		ws.live = livenessMembership{idx: idx, si: si}
		allow := andAllow(mkAllow(seg, filter), &ws.live)
		errs[w] = seg.searchBooleanInto(q, algo, k, allow, gs, heaps[w], si, ws)
	}
	if workers <= 1 {
		for _, si := range order {
			searchSeg(0, si)
			if errs[0] != nil {
				break
			}
		}
	} else {
		fanOut(order, workers, searchSeg)
	}
	for _, e := range errs {
		if e != nil {
			return nil, e
		}
	}
	if streamCanceled(idx.streamDone) {
		return nil, errStreamStopped
	}
	return idx.mergeTopK(heaps, k), nil
}

// mergeTopK selects the k best candidates from the worker heaps and decodes only
// those, in descending score order; equal scores are ordered by (segment, ordinal).
func (idx *Index) mergeTopK(heaps []*topKHeap, k int) []Result {
	n := 0
	for _, h := range heaps {
		if h != nil {
			n += h.Len()
		}
	}
	if n == 0 {
		return nil
	}
	final := heaps[0]
	if len(heaps) > 1 {
		final = newTopKHeap(k, int64(n))
		for _, h := range heaps {
			if h != nil {
				for i, key := range h.keys {
					final.Push(key, h.dists[i])
				}
			}
		}
	}
	if final == nil {
		return nil
	}
	type hit struct {
		key  int64
		dist float32
	}
	hits := make([]hit, final.Len())
	for i, key := range final.keys {
		hits[i] = hit{key, final.dists[i]}
	}
	slices.SortFunc(hits, func(a, b hit) int {
		if a.dist != b.dist {
			return cmp.Compare(a.dist, b.dist)
		}
		return cmp.Compare(a.key, b.key)
	})
	out := make([]Result, len(hits))
	for i, h := range hits {
		si, ord := splitSegKey(h.key)
		seg := idx.segments[si]
		out[i] = Result{Pk: seg.pk(ord), Score: -h.dist, Include: seg.decodeInclude(ord)}
	}
	return out
}

const concurrentPrefixSlots = 16

func (idx *Index) phraseWorkers(slots []phraseSlot) int {
	if isLonePrefixPhrase(slots) {
		return idx.prefixMustWorkers(1)
	}
	workers := min(len(idx.segments), int(vectorindex.GetConcurrency(int64(idx.threadsSearch))))
	prefixSlots := 0
	for _, slot := range slots {
		if slot.star {
			prefixSlots++
		}
	}
	if prefixSlots != 0 {
		// Bound concurrent prefix scratch across segments. A query with more
		// prefix slots than the budget still runs, one segment at a time.
		workers = min(workers, max(1, concurrentPrefixSlots/prefixSlots))
	}
	return workers
}

// phraseDFWorkers bounds scratch growth in the ranked phrase count pass.
// Single exact slots are cheap to count serially. Positional prefix phrases
// retain the serial path, while lone prefixes only need document cursors.
func (idx *Index) phraseDFWorkers(slots []phraseSlot) int {
	if isLonePrefixPhrase(slots) {
		return idx.prefixMustWorkers(1)
	}
	if len(slots) <= 1 || !exactPhraseSlots(slots) {
		return 1
	}
	return max(1, min(idx.phraseWorkers(slots), idx.positionWorkers(len(slots))))
}

func (idx *Index) daatWorkers(q BoolQuery) int {
	workers := max(1, min(len(idx.segments), int(vectorindex.GetConcurrency(int64(idx.threadsSearch)))))
	if workers == 1 {
		return 1
	}
	prefixCount := lonePrefixWidth(q)
	if prefixCount > 0 {
		workers = min(workers, idx.prefixMustWorkers(prefixCount))
	}
	slots := daatPhraseSlots(q)
	if slots == 0 {
		return workers
	}
	if limit, mixed := positionalPrefixWorkers(q); mixed {
		workers = min(workers, max(1, limit))
	}
	return min(workers, idx.positionWorkers(slots))
}

func daatPhraseSlots(q BoolQuery) int {
	var slots int
	for _, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			if c.kind == clausePhrase {
				slots = max(slots, len(c.phrase))
			}
		}
	}
	return slots
}

// positionWorkers bounds concurrent exact phrase walks, including one-slot
// phrases that decode positions for uncapped TF. Each slot can decode up to a
// document's token count (enforced by the loaded cursor), and each encoded
// position also takes at least one byte. Allow 1.5x growth of int32 buffers and
// repeated terms across slots. A single oversized walk can always proceed.
func (idx *Index) positionWorkers(slots int) int {
	const maxConcurrentSlots = 32
	const positionBudget = 4 << 20
	maxTokens := 1
	for _, seg := range idx.segments {
		tokens := int(seg.maxDocLenOrScan())
		if seg.dict != nil {
			tokens = min(tokens, len(seg.positions))
		}
		maxTokens = max(maxTokens, tokens)
	}
	return max(1, min(maxConcurrentSlots/slots, positionBudget/6/slots/maxTokens))
}

func (idx *Index) collectPhraseTopK(slots []phraseSlot, algo ScoreAlgo, k int, filter *prefilter) *phraseTopK {
	top := &phraseTopK{k: int(min(int64(k), idx.globalN)), algo: algo, avg: idx.globalAvgDocLen}
	done := idx.streamDone
	if streamCanceled(done) {
		return top
	}
	workers := idx.phraseWorkers(slots)
	if workers <= 1 {
		segStop := newPollStop(done)
		for si := range idx.segments {
			if streamCanceled(done) {
				return top
			}
			idx.collectPhraseSegment(top, si, slots, filter, segStop, top.offer)
		}
		return top
	}
	idx.collectPhraseParallel(top, workers, func(_ int, si int, state *phraseWorker) {
		if streamCanceled(done) {
			return
		}
		idx.collectPhraseSegment(&state.local, si, slots, filter, newPollStop(done), state.offer)
	})
	return top
}

func (idx *Index) collectPhraseParallel(top *phraseTopK, workers int, collect func(w, si int, state *phraseWorker)) {
	// Keep one query-wide heap. Small per-worker batches amortize locking and
	// keep the combined staging space at most max(k, workers) candidates.
	const maxBatchSize = 64
	batchSize := min(maxBatchSize, max(1, top.k/workers))
	var heapMu sync.Mutex
	merge := func(batch []phraseCandidate) float64 {
		heapMu.Lock()
		defer heapMu.Unlock()
		for _, hit := range batch {
			top.offer(hit)
		}
		if len(top.hits) < top.k {
			return math.Inf(-1)
		}
		return top.hits[0].rawFactor
	}

	order := make([]int, len(idx.segments))
	for si := range order {
		order[si] = si
	}
	states := make([]phraseWorker, workers)
	for w := range states {
		states[w] = phraseWorker{
			local: *top,
			batch: make([]phraseCandidate, 0, batchSize),
			floor: math.Inf(-1),
			merge: merge,
		}
	}
	fanOut(order, workers, func(w, si int) {
		collect(w, si, &states[w])
	})
	for w := range states {
		state := &states[w]
		if len(state.batch) != 0 {
			merge(state.batch)
		}
		top.df += state.local.df
	}
}

type phraseWorker struct {
	local phraseTopK
	batch []phraseCandidate
	floor float64
	merge func([]phraseCandidate) float64
}

func (w *phraseWorker) offer(hit phraseCandidate) {
	// The shared floor can only rise after the heap fills, so an earlier
	// floor remains safe to use between batches.
	if hit.rawFactor <= w.floor {
		return
	}
	w.batch = append(w.batch, hit)
	if len(w.batch) == cap(w.batch) {
		w.floor = w.merge(w.batch)
		w.batch = w.batch[:0]
	}
}

func (idx *Index) collectPhraseSegment(top *phraseTopK, si int, slots []phraseSlot, filter *prefilter, stop func() bool, offer func(phraseCandidate)) {
	seg := idx.segments[si]
	top.collectUntil(seg, si, slots, func(ord int64) bool {
		return idx.isLive(si, ord)
	}, mkAllow(seg, filter), stop, offer)
}

func (gs *globalStats) streamDAATWorkers(q BoolQuery) int {
	idx := gs.idx
	gs.phraseDFLimit = idx.streamWorkers()
	workers := min(gs.phraseDFLimit, idx.daatWorkers(q))
	_, mixed := positionalPrefixWorkers(q)
	gs.parallelPhraseDF = !mixed
	gs.phraseDFReserved = workers - 1
	gs.phraseDFSlots = daatPhraseSlots(q)
	return workers
}

// streamBoolean emits live, WHERE-admitted matches in bounded batches.
func (idx *Index) streamBoolean(q BoolQuery, algo ScoreAlgo, filter *prefilter, sink *streamSink) error {
	if idx.globalN == 0 {
		return nil
	}
	gs := idx.newGlobalStats()
	if isDAATBoolean(q) && idx.admitsPrefixCursors(q) && positionalPrefixesFit(q, idx.segments, idx.streamDone) {
		idx.trace.path("stream_daat", "")
		workers := gs.streamDAATWorkers(q)
		return idx.streamSegments(sink, workers, func(s *streamSink, si int) {
			seg := idx.segments[si]
			allow := idx.daatAllow(si, filter)
			seg.scanBooleanDAATIn(q, algo, allow, gs, s.done, &s.daat, func(ord int64, score float32) {
				s.pushPk(seg, ord, score)
			})
			// Deliver small segments promptly so the consumer can stop before
			// scanning the entire index just to fill its first batch.
			if !s.sent && !s.done() {
				s.flush()
			}
		})
	}
	if streamCanceled(idx.streamDone) {
		return errStreamStopped
	}
	// Unadmitted prefixes, groups and score adjustments use the dense evaluator.
	// Its scratch is O(segment N), so keep that path serial.
	idx.trace.path("stream_dense", "daat_ineligible")
	defer func() {
		PutColumnBuffer(sink.keys)
		sink.keys = nil
	}()
	done := idx.streamDone
	gs.stop = func() bool {
		return sink.done() || streamCanceled(done)
	}
	for si, seg := range idx.segments {
		if gs.stop() {
			break
		}
		allow := andAllow(mkAllow(seg, filter), &livenessMembership{idx: idx, si: si})
		err := seg.evalBoolean(q, algo, allow, gs, func(ord int, score float32) {
			sink.pushPk(seg, int64(ord), score)
		})
		if sink.err != nil {
			return sink.err
		}
		if err != nil {
			return err
		}
	}
	if !streamCanceled(done) && !sink.stopped {
		sink.flush()
	}
	if sink.err != nil {
		return sink.err
	}
	if streamCanceled(done) {
		return errStreamStopped
	}
	return nil
}

// SearchBooleanText tokenizes+parses query in boolean mode with tok, then
// evaluates it across the index — the convenience entry mirroring
// MATCH(col) AGAINST('query' IN BOOLEAN MODE) with a fixed tokenizer.
func (idx *Index) SearchBooleanText(query []byte, tok tokenizer.Tokenizer, algo ScoreAlgo, k int) ([]Result, error) {
	q, err := ParseBoolean(query, tok)
	if err != nil {
		return nil, err
	}
	return idx.SearchBoolean(q, algo, k, nil) // convenience entry: no WHERE prefilter
}

// ReconstructLiveDocs yields each LIVE document as (pk, ordered terms) from the
// positional postings across all loaded segments — the input to a MERGE compaction
// that folds base + tail into a fresh dead-doc-free base WITHOUT re-tokenizing the
// source. Per-doc term order is recovered from token positions.
//
// Reconstruction is done ONE SEGMENT AT A TIME: a live doc's postings live entirely
// within its own (live) segment, so `buckets` only ever holds the CURRENT segment's
// live docs and is freed before the next — peak Go heap is O(one segment's postings)
// (≤ max_index_capacity), NOT O(the whole live corpus). This matters because MERGE
// (CompactSegments) is deliberately exempt from checkBaseLoadBudget, so an all-at-once
// reconstruction would OOM-kill the CN on exactly the operation meant to reclaim it.
// Docs are yielded in load-order across segments, pk-sorted WITHIN each segment (so the
// output is still deterministic; the fresh base's per-segment doc grouping differs but
// its contents and the resulting query answers do not). On a posting-decode error the
// iterator yields once with a non-nil error and stops.
func (idx *Index) ReconstructLiveDocs(positionFree bool) iter.Seq2[TokenizedDoc, error] {
	return func(yield func(TokenizedDoc, error) bool) {
		type posTerm struct {
			pos  int32
			term string
		}
		for si, seg := range idx.segments {
			live := idx.liveOrd[si]
			nd := seg.numDocs()
			// Bucket ONLY this segment's live ords (keyed by ord, unique within the segment).
			buckets := make(map[int64][]posTerm)
			for ord := 0; ord < nd; ord++ {
				if live.live(int64(ord)) {
					buckets[int64(ord)] = nil
				}
			}
			if len(buckets) == 0 {
				continue
			}
			err := seg.forEachPosting(func(term string, tp *termPostings) {
				docs := tp.materializeDocIDs() // docIDs (block-compressed on load)
				if positionFree {
					// A position-free segment has no positions: reconstruct each doc's terms
					// from tf — emit the term tf times with a synthetic ascending position.
					// Order is irrelevant (the position-free rebuild drops positions again),
					// but tf is preserved so BM25 ranking is unchanged.
					tfs := tp.materializeTfs()
					for i, ord := range docs {
						if _, ok := buckets[ord]; !ok {
							continue
						}
						for t := int32(0); t < int32(tfs[i]); t++ {
							buckets[ord] = append(buckets[ord], posTerm{t, term})
						}
					}
					return
				}
				mat := tp.materializePositions() // decode this term's positions once
				for i, ord := range docs {
					if _, ok := buckets[ord]; !ok {
						continue
					}
					for _, pos := range mat[i] {
						buckets[ord] = append(buckets[ord], posTerm{pos, term})
					}
				}
			})
			if err != nil {
				yield(TokenizedDoc{}, err)
				return
			}

			// Yield this segment's live docs pk-sorted (sortKey computed once each).
			type keyed struct {
				sk  string
				ord int64
			}
			keys := make([]keyed, 0, len(buckets))
			for ord := range buckets {
				keys = append(keys, keyed{sortKey(normalizeKey(seg.pk(ord))), ord})
			}
			sort.Slice(keys, func(i, j int) bool { return keys[i].sk < keys[j].sk })
			for _, kd := range keys {
				pl := buckets[kd.ord]
				sort.SliceStable(pl, func(i, j int) bool { return pl[i].pos < pl[j].pos })
				terms := make([]string, len(pl))
				positions := make([]int32, len(pl))
				for i, pt := range pl {
					terms[i] = pt.term
					positions[i] = pt.pos // byte position, carried through MERGE
				}
				buckets[kd.ord] = nil // copied out — let GC reclaim it
				// Carry the source doc's INCLUDE values through MERGE so the rebuilt base
				// keeps them (a compaction that dropped them would break covering/prefilter).
				var include []any
				if nIncl := seg.nIncludeCols(); nIncl > 0 {
					include = make([]any, nIncl)
					for c := 0; c < nIncl; c++ {
						v, isNull, ierr := seg.includeVal(kd.ord, c)
						if ierr != nil {
							yield(TokenizedDoc{}, ierr)
							return
						}
						if !isNull {
							include[c] = v
						}
					}
				}
				if !yield(TokenizedDoc{Pk: seg.pk(kd.ord), Terms: terms, Positions: positions, Include: include}, nil) {
					return
				}
			}
			// buckets goes out of scope → freed before the next segment.
		}
	}
}

// NumDocs returns the number of live documents in the index.
func (idx *Index) NumDocs() int64 { return idx.globalN }

// Free releases the off-heap posting buffers of every segment the index owns.
// Called on cache eviction (Fulltext2Search.Destroy) and by single-shot loaders
// (compact) once done. Build-side segments free nothing (no-op).
func (idx *Index) Free() {
	if idx != nil {
		freeSegs(idx.segments)
	}
}

// normalizeKey converts a pk to a comparable map key ([]byte -> string) and is the
// key for every pk-keyed map (liveness, deletes, dedup). Keying by the pk VALUE (not
// its String()) makes it INJECTIVE for every comparable pk type via Go == : a
// microsecond-precision DATETIME/TIME/TIMESTAMP (whose String() truncates to whole
// seconds), a raw uuid ([16]byte), a decimal128 struct — all key by their exact value
// and can never collide, so no distinct live document is dropped. Mirrors bm25's
// normalizeKey exactly (the complete port; a %v/String() key was lossy).
func normalizeKey(pk any) any {
	if b, ok := pk.([]byte); ok {
		return string(b)
	}
	return pk
}

// sortKey is a deterministic INJECTIVE string projection of a pk, used to order
// equal-score results (and MERGE output) reproducibly — never as a map key. The
// temporal types are keyed by their underlying int64 because %v/String() truncates
// them to whole seconds, which would make two equal-score DATETIME(6) rows sharing a
// second sort nondeterministically at a LIMIT boundary; every other scalar pk has an
// injective %v (int/decimal exact, uuid canonical, date a distinct day).
func sortKey(pk any) string {
	switch v := pk.(type) {
	case []byte:
		return string(v)
	case string:
		return v
	case types.Datetime:
		return strconv.FormatInt(int64(v), 10)
	case types.Time:
		return strconv.FormatInt(int64(v), 10)
	case types.Timestamp:
		return strconv.FormatInt(int64(v), 10)
	default:
		return fmt.Sprintf("%v", v)
	}
}
