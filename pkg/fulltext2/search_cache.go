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
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fulltext2/tokenfilter"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cachegen"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// Fulltext2Query is the query payload passed through VectorIndexCache.Search to a
// Fulltext2Search: the raw MATCH pattern, whether it is boolean mode, and the
// relevance formula (BM25/TF-IDF, resolved per query from the ft2_relevancy_algorithm
// session var). The parser is a fixed property of the index (carried in cfg), so it
// is NOT part of the per-query payload — the same cached index serves every query.
type Fulltext2Query struct {
	Pattern []byte
	Boolean bool
	// BagOfWords is IN BM25 MODE: ranked bag-of-words retrieval (each token an OR
	// term, no positional phrase), so it works on a POSITION_FREE index. Takes
	// precedence over Boolean.
	BagOfWords bool
	// JSONProbe is the json index probe: Pattern is a binary probe payload
	// (exact terms + inclusive term ranges), NOT text. Takes precedence over
	// BagOfWords and Boolean — the payload must never reach a pattern parser.
	JSONProbe bool
	Algo      ScoreAlgo
	// Filter is the optional docfilter membership — the WHERE-clause prefilter pushed
	// down as a runtime filter, borrowed for the search and applied INSIDE it so a
	// pushed LIMIT bounds the filtered set. nil = none.
	Filter docfilter.MembershipFilter
	// ScoreRange is the optional pushed-down relevance interval from a
	// `MATCH(...) <op> const` predicate. Applied inside the search so out-of-range rows
	// never cross into the join above. nil = no bound.
	ScoreRange *ScoreRange
	// IncludePredsJSON is the optional pushed-down predicate set on INCLUDE columns
	// (IncludePredicateSpec JSON), evaluated in Go against the stored per-doc INCLUDE
	// values INSIDE the search — so a WHERE on an INCLUDE column needs no second base scan.
	// nil = none. ANDed with Filter.
	IncludePredsJSON []byte
}

// Fulltext2Search adapts a loaded fulltext2 Index to veccache.VectorIndexSearchIf so
// the positional index shares the VectorIndexCache (load-once, RW-shared, TTL
// eviction) with bm25 and the vector plugins, keyed by its storage table name.
// Before this, fulltext2 search reloaded the whole index (LoadAllBases +
// LoadTailSegments + NewIndex) on EVERY query — ~1s per query at 50K vs bm25's ~3ms.
// A loaded base segment's postings (docID/tf blocks + positions) are views into a
// shared read-only mmap, not the Go heap — reclaimable OS page cache, not GC-scanned;
// Destroy munmaps them (block-postings format, storage.go/segment.go).
type Fulltext2Search struct {
	cfg    TableConfig
	idx    *Index
	loaded bool

	// Generation captured at Load (same txn snapshot as the loaded data) for the cache's
	// cross-CN freshness check (IsStale, called off the housekeeping goroutine without
	// holding VectorIndexSearch.Mutex): loadedTs = MAX(metadata.timestamp) (REBUILD/MERGE),
	// loadedTail = MAX(tag=1 CdcTail chunk_id) (CDC append). cnUUID/accountID are the
	// durable handles to re-query in the background. genMu synchronizes concurrent IsStale
	// reads against Load/Destroy resets.
	genMu              sync.RWMutex
	cnUUID             string
	accountID          uint32
	loadedTs           int64
	loadedTail         int64
	genValid           bool
	diagnosticSnapshot bool

	// buildTS is MAX(metadata.build_ts) over the loaded generation (base + cdc_tail):
	// the greatest source-table commit this index reflects. Captured at Load so it
	// matches exactly the generation this object searches. 0 = unknown (pre-migration
	// index or read error), which callers must treat as "not current".
	buildTS int64

	// preloadNdoc is the base doc count read by Preload, so GetIndexSize can report what the
	// following Load will cost before any base is mapped, and so Load can run the heap-budget
	// check without repeating the aggregate. Superseded by the loaded segments once Load
	// succeeds. preloaded distinguishes "Preload ran and counted zero docs" from "Preload
	// never ran" -- a caller may reach Load directly.
	preloadNdoc int64
	// reservedAhead is what the governor says other in-flight loads have promised. Set
	// between Preload and Load via SetReservedAhead; see checkTailLoadBudget.
	reservedAhead int64
	// preloadTailBytes is the peak the CDC tail costs to load. See tailPeakBytes.
	preloadTailBytes int64
	// preloadBytes is the on-disk size of the bases Load will map. See baseDocCountAndBytes.
	preloadBytes int64
	preloaded    bool

	// baseSegs / tailSegs are the tag=0 base and tag=1 cdc_tail segment counts captured at
	// Load. A generation with neither serves no docs (see EmptyGeneration).
	baseSegs int
	tailSegs int
}

// queryIndex returns a copy of the loaded index that searches with this query's
// fulltext2_threads_search (rt.NThreads; 0 = GOMAXPROCS). The copy shares the
// loaded segments.
func (s *Fulltext2Search) queryIndex(rt vectorindex.RuntimeConfig) *Index {
	idx := *s.idx
	idx.threadsSearch = int(rt.NThreads)
	idx.streamDone = rt.EmitDone
	return &idx
}

func resolveEmitDone(proc *sqlexec.SqlProcess, rt vectorindex.RuntimeConfig) vectorindex.RuntimeConfig {
	if rt.EmitDone == nil && proc != nil && (proc.Proc != nil || proc.SqlCtx != nil) {
		if ctx := proc.GetContext(); ctx != nil {
			rt.EmitDone = ctx.Done()
		}
	}
	return rt
}

var _ veccache.VectorIndexSearchIf = (*Fulltext2Search)(nil)

// NewFulltext2Search returns an unloaded search handle; the cache calls Load before
// the first Search.
func NewFulltext2Search(cfg TableConfig) *Fulltext2Search {
	return &Fulltext2Search{cfg: cfg}
}

// EvictIdleCache drops the live cached index for indexTable IF no search is in
// flight, so the next query reloads the just-appended cdc_tail generation. A busy
// entry is left warm (RemoveIdle returns false) and refreshes at a later idle
// moment or via the IsStale sweep. Called after a CDC tail flush commits, this
// bounds the stale window an incremental INSERT/UPDATE/DELETE would otherwise show
// until the ~10-minute housekeeping sweep (#30401), without the reader thrash a
// forced evict on every flush would cause. It evicts only the local CN's entry, so
// it gives read-your-writes on the CN that hosts the CDC consumer (the single-CN
// standalone case); a different querying CN still converges via the IsStale sweep.
func EvictIdleCache(indexTable string) bool {
	return veccache.Cache.RemoveIdle(indexTable, "cdc")
}

// Load reads the index from the chunk store: the tag=0 base sub-indexes plus the
// tag=1 CdcTail delta frames (+ delete set), assembled into a queryable Index with
// global stats and per-pk liveness. An index created on an empty table has no tag=0
// base, so segs may hold only tail segments (or be empty → a loaded, doc-less index).
// Preload counts the docs across every tag=0 base -- the quantity the heap cost is derived
// from -- without loading or mapping any of them, so the cache can reclaim room for this index
// before Load claims it.
func (s *Fulltext2Search) Preload(sqlproc *sqlexec.SqlProcess) error {
	ndoc, bytes, err := baseDocCountAndBytes(sqlproc, s.cfg)
	if err != nil {
		return err
	}
	// The CDC tail is loaded too, and it is pure Go heap. An index with only a tail counts
	// ZERO base docs, so without this the arrival publishes (0,0), makeRoom takes its
	// "nothing to account for" exit BEFORE registering a reservation, and the load is
	// invisible to admission entirely. Counting the chunks is cheap enough to do here; see
	// tailPeakBytes.
	tail, _, err := tailPeakBytes(sqlproc, s.cfg)
	if err != nil {
		return err
	}
	s.preloadNdoc, s.preloadBytes, s.preloadTailBytes, s.preloaded = ndoc, bytes, tail, true
	return nil
}

func (s *Fulltext2Search) Load(sqlproc *sqlexec.SqlProcess) error {
	// Reset generation metadata on reload/reuse so a failed capture never inherits a
	// prior load's generation. Diagnostic snapshot readers pre-populate verified
	// generation fields before Load and return early below.
	if !s.diagnosticSnapshot {
		s.genMu.Lock()
		s.cnUUID = ""
		s.accountID = 0
		s.loadedTs = 0
		s.loadedTail = 0
		s.genValid = false
		s.buildTS = 0
		s.genMu.Unlock()
	}
	// Fail fast on the QUERY path if the bases' per-doc metadata won't fit the heap
	// budget, rather than OOM-killing the CN (which takes down every query on the node).
	// This guard is on Load, NOT LoadAllBases, so CompactSegments (MERGE) — the remedy —
	// stays exempt and can still load the bases to reclaim dead docs.
	// Reuse Preload's count when it ran: checkBaseLoadBudget would otherwise repeat the
	// SUM(nrow) aggregate that Preload already paid for, on every cache miss.
	if s.preloaded {
		if err := checkBaseLoadBudgetFor(sqlproc, s.cfg, s.preloadNdoc); err != nil {
			return err
		}
	} else if err := checkBaseLoadBudget(sqlproc, s.cfg); err != nil {
		return err
	}
	bases, err := LoadAllBases(sqlproc, s.cfg)
	if err != nil {
		return err
	}
	ownedSegs := bases
	handedOff := false
	defer func() {
		if !handedOff {
			freeSegs(ownedSegs)
		}
	}()
	tails, deletes, err := LoadTailSegmentsWithin(sqlproc, s.cfg, s.reservedAhead)
	if err != nil {
		return err
	}
	ownedSegs = append(bases, tails...)
	// Bake the token_filter chain from the index's config BEFORE transferring ownership
	// to s.idx so a filter build error or panic frees ownedSegs cleanly without double-free.
	filters, ferr := tokenfilter.Build(s.cfg.TokenFilters)
	if ferr != nil {
		return ferr
	}
	s.idx = NewIndex(ownedSegs, deletes)
	s.idx.tokenFilters = filters
	s.loaded = true
	s.baseSegs = len(bases)
	s.tailSegs = len(tails)
	handedOff = true
	if s.diagnosticSnapshot {
		return nil
	}

	// Capture the base-table coverage of exactly what was just loaded, in the same
	// txn/snapshot as the data, so a reader (the json-probe operator) can bind its
	// table_changes tail to the exact generation this object searched.
	buildTS := MaxBuildTS(sqlproc, s.cfg, false /* base + cdc_tail */)

	// Capture the generation + durable handles for IsStale. Same txn as the load, so the
	// captured generation matches the loaded snapshot exactly. On any capture failure genValid
	// stays false and IsStale reports the entry as uncheckable-hence-stale (evict + reload to
	// retry capture) rather than pinning it in cache forever — see IsStale.
	cnUUID := sqlproc.GetService()
	var (
		accountID  uint32
		loadedTs   int64
		loadedTail int64
		genValid   bool
	)
	if acc, e := sqlproc.GetAccountID(); e == nil {
		if ts, tail, e2 := LoadGeneration(sqlproc, s.cfg); e2 == nil {
			accountID, loadedTs, loadedTail, genValid = acc, ts, tail, true
		}
	}
	s.genMu.Lock()
	s.buildTS = buildTS
	s.cnUUID = cnUUID
	s.accountID = accountID
	s.loadedTs = loadedTs
	s.loadedTail = loadedTail
	s.genValid = genValid
	s.genMu.Unlock()
	return nil
}

// EmptyGeneration reports a loaded generation with NO tag=0 base AND NO tag=1 cdc_tail: the
// transient copy-alter init window (hidden tables created empty, before the REINDEX FORCE_SYNC
// builds the base) or an index on an empty table. The cache declines to retain such a
// generation so the next query reloads and picks up the base once it appears, instead of
// pinning a doc-less generation -- which returns false-negative MATCH -- until the housekeeping
// sweep. A base- or tail-bearing generation has data worth serving and is cached normally.
func (s *Fulltext2Search) EmptyGeneration() bool {
	return s.loaded && s.baseSegs == 0 && s.tailSegs == 0
}

// GetIndexSize reports the Go-heap cost of the index. Before Load it reports what the load is
// about to cost, with the same per-doc peak checkBaseLoadBudget admits it by
// (estBytesPerDocLoad). After Load it charges each segment's resident tables and any
// in-memory archive it views (residentBytes), plus the liveness bitsets. Base posting blocks
// are excluded from the heap figure for the same reason they are excluded from the gate: they
// are views into a read-only mmap -- reclaimable OS page cache, not heap. Nothing here is
// device resident, so the device figure is 0.
// GetIndexSize charges the heap PLUS the file this entry maps.
//
// The mapping is not shared between cache entries: LoadFromStorage spills to a fresh LOCAL file
// per load and mmaps it whole, so a second named-snapshot key of the same index maps its own
// copy. Reporting only the heap made a multi-megabyte mapping look like a few hundred bytes, and
// N generations could pin N files while the governor saw almost nothing. Same shape as hnsw:
// rows x per-row heap, plus the mapped file.
func (s *Fulltext2Search) GetIndexSize() (hostBytes, deviceBytes int64) {
	if !s.loaded || s.idx == nil {
		// Between Preload and Load: report what Load is about to cost, mapping included.
		return s.preloadNdoc*estBytesPerDocLoad + max(s.preloadBytes, 0) + max(s.preloadTailBytes, 0), 0
	}
	var host int64
	for _, seg := range s.idx.segments {
		if seg == nil {
			continue
		}
		host += seg.residentBytes() + int64(len(seg.mmapData))
	}
	for _, live := range s.idx.liveOrd {
		host += 8 * int64(len(live))
	}
	return host, 0
}

// BuildTS returns the greatest source-table commit this loaded generation reflects
// (MAX(metadata.build_ts) over base + cdc_tail), captured at Load. 0 = unknown.
func (s *Fulltext2Search) BuildTS() int64 {
	s.genMu.RLock()
	ts := s.buildTS
	s.genMu.RUnlock()
	return ts
}

// IsStale reports whether the underlying index has changed since this entry was loaded, by
// comparing the load-time generation to the current one (a REBUILD/MERGE bumps the metadata
// timestamp; a CDC append bumps the tag=1 tail chunk_id). Run on the cache housekeeping
// goroutine (NOT the search path), so it opens its own short auto-commit txn via the durable
// cnUUID/accountID captured at load.
//
// On a query ERROR, IsStale honors the VectorIndexCache StaleChecker contract:
// transient execution/RPC/catalog/timeout failures return (false, err) so a brief
// outage cannot trigger a CN-wide reload storm. Only when ctx is still live and
// cachegen.IsIndexRelationGone confirms the hidden table is gone (ErrNoSuchTable,
// unwrapped through errors.Join) does it return (true, err) to reclaim the dead entry.
// No captured generation (capture failed at load, or no service to re-query) ⇒ (true, nil):
// the entry cannot self-check freshness, so evict it to force a reload that retries capture
// rather than pinning a hot entry in cache indefinitely.
func (s *Fulltext2Search) IsStale() (bool, error) {
	s.genMu.RLock()
	genValid := s.genValid
	cnUUID := s.cnUUID
	accountID := s.accountID
	loadedTs := s.loadedTs
	loadedTail := s.loadedTail
	s.genMu.RUnlock()
	if !genValid || cnUUID == "" {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	ts, tail, err := QueryGeneration(ctx, cnUUID, accountID, s.cfg)
	if err != nil {
		if cachegen.IsIndexRelationGone(ctx, err) {
			return true, err
		}
		return false, err
	}
	stale := ts != loadedTs || tail != loadedTail
	logutil.Debugf("[ft2-isstale] index=%s loadedGen=(ts=%d,tail=%d) curGen=(ts=%d,tail=%d) stale=%v",
		s.cfg.IndexTable, loadedTs, loadedTail, ts, tail, stale)
	return stale, nil
}

// prepare validates the query, resolves the top-k bound, and builds the WHERE prefilter,
// shared by Search and SearchInto. free is ALWAYS non-nil and must be deferred by the caller
// even on error (it frees the C-backed docfilter created here, so it never outlives the
// query — the cached Index is shared, so the filter must be per-query local). empty=true means
// a loaded but doc-less index (matches nothing) — the caller returns an empty result.
func (s *Fulltext2Search) prepare(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (q Fulltext2Query, k int, pf *prefilter, free func(), empty bool, err error) {
	free = func() {}
	if !s.loaded || s.idx == nil {
		err = moerr.NewInternalError(proc.GetContext(), "fulltext2 index not loaded")
		return
	}
	var ok bool
	if q, ok = query.(Fulltext2Query); !ok {
		err = moerr.NewInternalError(proc.GetContext(), "fulltext2 search: invalid query payload")
		return
	}
	if s.idx.NumDocs() == 0 {
		// Validate BOOLEAN / NL phrase limits before the empty-index early return so
		// invalid inputs fail identically on empty and non-empty indexes.
		parser := normalizeParser(s.cfg.Parser)
		if q.Boolean {
			if _, err = buildBooleanQuery(string(q.Pattern), parser); err != nil {
				return
			}
		} else if !q.BagOfWords && !q.JSONProbe {
			var slots []phraseSlot
			if slots, err = phraseSlots(string(q.Pattern), parser); err != nil {
				return
			}
			if len(slots) > MaxPhraseSlots {
				err = errPhraseTooLong(len(slots))
				return
			}
		}
		if streamCanceled(rt.EmitDone) {
			err = translateStopErr(proc, errStreamStopped)
			return
		}
		if proc != nil && (proc.Proc != nil || proc.SqlCtx != nil) {
			if ctx := proc.GetContext(); ctx != nil {
				if cerr := ctx.Err(); cerr != nil {
					err = cerr
					return
				}
			}
		}
		empty = true
		return
	}
	// rt.Limit is uint; 0 means "no pushed LIMIT" and values past MaxInt32 fall back to
	// unbounded (all live docs) rather than silently clamping to MaxInt32 and truncating
	// deep-pagination results.
	if rt.Limit == 0 || rt.Limit > uint(math.MaxInt32) {
		n := s.idx.NumDocs()
		if n > int64(math.MaxInt) {
			k = math.MaxInt
		} else {
			k = int(n)
		}
	} else {
		k = int(rt.Limit)
	}
	if q.Filter != nil || len(q.IncludePredsJSON) > 0 || q.ScoreRange != nil {
		pf = &prefilter{scoreRange: q.ScoreRange}
		if q.Filter != nil {
			filter := docfilter.TryShare(q.Filter)
			if filter == nil {
				err = moerr.NewInvalidStateNoCtx("fulltext2 membership filter was released")
				return
			}
			free = filter.Free // freed via the caller's defer, incl. the error paths below
			pf.docFilter = filter
		}
		if len(q.IncludePredsJSON) > 0 {
			var preds []compiledIncludePred
			if preds, err = compileIncludePredicates(q.IncludePredsJSON, s.idx.includeTypes(), s.idx.pkType()); err != nil {
				return
			}
			pf.include = preds
		}
	}
	return
}

// runTopK dispatches the bounded top-k search (ranked bag-of-words vs positional query).
// dfCutoff is the per-query high-df term cutoff (fulltext2_search_df_cutoff), applied only
// on the ranked bag-of-words path.
func (s *Fulltext2Search) runTopK(q Fulltext2Query, k int, pf *prefilter, rt vectorindex.RuntimeConfig) ([]Result, error) {
	var (
		res []Result
		err error
	)
	idx := s.queryIndex(rt)
	if queryTraceEnabled {
		idx.startTrace(rt, k)
		defer func() { idx.trace.finish(len(res)) }()
	}
	if q.JSONProbe {
		res, err = idx.SearchJSONProbe(q.Pattern, q.Algo, k, pf)
	} else if q.BagOfWords {
		res, err = idx.SearchBagOfWords(q.Pattern, s.cfg.Parser, q.Algo, k, pf, rt.SearchDFCutoff)
	} else {
		res, err = idx.SearchQuery(q.Pattern, q.Boolean, s.cfg.Parser, q.Algo, k, pf)
	}
	if err != nil || pf == nil || pf.scoreRange == nil {
		return res, err
	}
	// Drop out-of-range results. This runs AFTER the top-k heap, so it can only be combined
	// with a pushed LIMIT when the range has no upper bound: the k highest scores are then
	// exactly the k highest in range. The planner enforces that -- it refuses to push a
	// candidate LIMIT whenever it lifts a score predicate (see the limitExpr gate in
	// applyJoinFullTextIndices) -- so k here is the whole result set.
	kept := res[:0]
	for _, r := range res {
		if pf.scoreRange.contains(r.Score) {
			kept = append(kept, r)
		}
	}
	res = kept
	return res, nil
}

// translateStopErr maps the engine's internal errStreamStopped sentinel back to the
// caller's real cancellation/timeout reason (e.g. context.DeadlineExceeded vs
// context.Canceled) at the Fulltext2Search boundary.
func translateStopErr(proc *sqlexec.SqlProcess, err error) error {
	if !errors.Is(err, errStreamStopped) {
		return err
	}
	if proc != nil && (proc.Proc != nil || proc.SqlCtx != nil) {
		if ctx := proc.GetContext(); ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
		}
	}
	return context.Canceled
}

// Search runs the WAND positional query (NL exact-phrase or boolean) and returns
// ([]any pks of the source type, []float64 scores). The covered LIMIT path is served by the
// box-free SearchInto instead; this []any form is the streaming (Emit) path and the legacy
// non-covered return.
func (s *Fulltext2Search) Search(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	rt = resolveEmitDone(proc, rt)
	q, k, pf, free, empty, err := s.prepare(proc, query, rt)
	defer free()
	if err != nil {
		return nil, nil, err
	}
	if empty {
		return []any{}, []float64{}, nil
	}

	// No-LIMIT streaming path: when the caller passes an Emit callback (the TVF does this
	// only for a query with no pushed LIMIT), yield every matching doc in bounded batches —
	// no top-K heap, no materialization. Results are handed off through Emit, so return empty
	// keys/distances (mirrors bm25). wantInclude tells the stream to carry each doc's INCLUDE
	// values (segment order) through Emit's 3rd arg.
	if rt.Emit != nil {
		wantInclude := len(rt.RequestedIncludeColumns) > 0
		idx := s.queryIndex(rt)
		var serr error
		if queryTraceEnabled {
			idx.startTrace(rt, 0)
			rows := 0
			defer func() { idx.trace.finish(rows) }()
			emit := rt.Emit
			rt.Emit = func(out *vectorindex.SearchOutput) error {
				n := out.Keys.N // emit can return the buffer to the pool
				if err := emit(out); err != nil {
					return err
				}
				rows += n
				return nil
			}
		}
		if q.JSONProbe {
			idx.trace.path("stream_json", "")
			serr = idx.StreamJSONProbe(q.Pattern, q.Algo, pf, wantInclude, rt.Emit)
		} else if q.BagOfWords {
			serr = idx.StreamBagOfWords(q.Pattern, s.cfg.Parser, q.Algo, pf, wantInclude, rt.Emit, rt.SearchDFCutoff)
		} else {
			serr = idx.StreamQuery(q.Pattern, q.Boolean, s.cfg.Parser, q.Algo, pf, wantInclude, rt.Emit)
		}
		if serr != nil {
			return nil, nil, translateStopErr(proc, serr)
		}
		return []any{}, []float64{}, nil
	}

	results, err := s.runTopK(q, k, pf, rt)
	if err != nil {
		return nil, nil, translateStopErr(proc, err)
	}
	keysOut := make([]any, len(results))
	dist := make([]float64, len(results))
	for i, r := range results {
		keysOut[i] = r.Pk
		dist[i] = float64(r.Score)
	}
	return keysOut, dist, nil
}

func clearIncludeBuffers(out *vectorindex.SearchOutput) {
	if out == nil {
		return
	}
	for _, col := range out.Include {
		if col != nil {
			col.Reset()
		}
	}
	out.Include = out.Include[:0]
}

func clearSearchOutput(out *vectorindex.SearchOutput) {
	if out == nil {
		return
	}
	if out.Keys != nil {
		out.Keys.Reset()
	}
	out.Dists = out.Dists[:0]
	clearIncludeBuffers(out)
}

// SearchInto is the box-free LIMIT-path twin of Search: it fills the caller-owned out
// SearchOutput (pk column, scores, covered INCLUDE columns) instead of returning boxed []any
// keys — so a warm query allocates nothing for its results (the TVF pools out and Resets it
// per query). out.Keys is the pk in ColumnBuffer form (box-free for every pk type), out.Dists
// the float32 scores, out.Include one nullable buffer per FULL index INCLUDE column (populated
// only when rt.RequestedIncludeColumns is set; the TVF projects what it needs by segPos).
func (s *Fulltext2Search) SearchInto(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, out *vectorindex.SearchOutput) error {
	if out == nil {
		return moerr.NewInternalError(proc.GetContext(), "fulltext2 SearchInto: nil out")
	}
	succeeded := false
	defer func() {
		if !succeeded {
			clearSearchOutput(out)
		}
	}()
	rt = resolveEmitDone(proc, rt)
	q, k, pf, free, empty, err := s.prepare(proc, query, rt)
	defer free()
	if err != nil {
		return err
	}
	// Reset the caller-owned buffers (reused across queries → alloc-free after warmup).
	pkType := s.idx.pkType()
	if out.Keys == nil {
		out.Keys = &vectorindex.ColumnBuffer{}
	} else {
		out.Keys.Reset()
	}
	out.Keys.Type = types.T(pkType)
	out.Dists = out.Dists[:0]
	if empty {
		clearIncludeBuffers(out)
		succeeded = true
		return nil
	}

	results, err := s.runTopK(q, k, pf, rt)
	if err != nil {
		return translateStopErr(proc, err)
	}
	// pk column (box-free re-encode of each already-materialized boxed pk) + scores.
	w, fixed := fixedPkByteWidth(pkType)
	if !fixed {
		w = 0
	}
	for i := range results {
		appendAnyPk(out.Keys, w, results[i].Pk)
		out.Dists = append(out.Dists, results[i].Score)
	}
	if err := s.fillInclude(rt, results, out); err != nil {
		return err
	}
	succeeded = true
	return nil
}

// fillInclude populates out.Include with one nullable ColumnBuffer per FULL index INCLUDE
// column (segment order), covering the whole result set — so a covered LIMIT query reads its
// projected INCLUDE columns straight from the index (no base-table JOIN, no map[string][]any,
// no per-row reflection append). The TVF maps its requested output columns to segment
// positions (by includeOut.segPos), exactly as the streaming consumer does. No-op (empties
// out.Include) when no include columns were requested. The buffers are REUSED across queries
// (Reset in place) so includes are alloc-free after warmup, like out.Keys/out.Dists.
//
// Source note: this re-encodes each result's already-materialized boxed Include value — the
// top-k's per-winner decodeInclude boxing (O(limit), bounded) is retained; what this removes
// is the transport map + the reflection AppendAny.
func (s *Fulltext2Search) fillInclude(rt vectorindex.RuntimeConfig, results []Result, out *vectorindex.SearchOutput) error {
	if len(rt.RequestedIncludeColumns) == 0 {
		clearIncludeBuffers(out)
		return nil
	}
	it := s.idx.includeTypes()
	if cap(out.Include) < len(it) {
		out.Include = make([]*vectorindex.ColumnBuffer, len(it))
	} else {
		out.Include = out.Include[:len(it)]
	}
	for c := range it {
		if out.Include[c] == nil {
			out.Include[c] = &vectorindex.ColumnBuffer{}
		} else {
			out.Include[c].Reset()
		}
		out.Include[c].Type = types.T(it[c])
	}
	for r := range results {
		inc := results[r].Include
		for c := range out.Include {
			var v any
			if c < len(inc) {
				v = inc[c]
			}
			if err := appendAnyInclude(out.Include[c], v); err != nil {
				return err
			}
		}
	}
	return nil
}

// SearchFloat32 is unsupported (fulltext scores are float64; the vector float32
// fast-path does not apply).
func (s *Fulltext2Search) SearchFloat32(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	return moerr.NewInternalError(proc.GetContext(), "fulltext2 search: SearchFloat32 not supported")
}

// Destroy munmaps the loaded index's base segments (their posting blocks + positions
// are views into those mappings), then drops it. The cache holds the write lock
// around this, so no search is in flight.
func (s *Fulltext2Search) Destroy() {
	if s.idx != nil {
		s.idx.Free()
	}
	s.idx = nil
	s.loaded = false
	if !s.diagnosticSnapshot {
		s.genMu.Lock()
		s.cnUUID = ""
		s.accountID = 0
		s.loadedTs = 0
		s.loadedTail = 0
		s.genValid = false
		s.buildTS = 0
		s.genMu.Unlock()
	}
}

// SetReservedAhead receives what the governor has already promised to loads ahead of this one,
// between Preload and Load. The tail budget subtracts it, so two concurrent loads cannot spend
// the same free memory twice. Implements the cache's reservationAware interface.
func (s *Fulltext2Search) SetReservedAhead(n int64) { s.reservedAhead = n }

// Tracing is opt-in at process start. Never log terms, keys or INCLUDE data.
// The dispatcher sets the path before fan-out. Workers share only the atomic
// counters, which count actual work (including repeated scans for DF).
var queryTraceEnabled = os.Getenv("MO_FULLTEXT2_QUERY_TRACE") == "1"

type queryTrace struct {
	start                            time.Time
	searchPath, fallback             string
	limit, segments                  int
	baseJoinRows                     *int
	prefix, docs, skipped, positions atomic.Int64
}

// startTrace runs on the per-query index copy. Its segment views borrow the
// cached index's storage under the cache read lock and must never be freed.
func (idx *Index) startTrace(rt vectorindex.RuntimeConfig, k int) {
	tr := &queryTrace{start: time.Now(), searchPath: "empty", segments: len(idx.segments)}
	if rt.Limit != 0 {
		tr.limit = k
	}
	// INCLUDE projection is covering. Otherwise the downstream join count
	// is unknown here (null), and must come from EXPLAIN ANALYZE.
	if len(rt.RequestedIncludeColumns) > 0 {
		tr.baseJoinRows = new(int)
	}
	idx.trace = tr
	segments := make([]*Segment, len(idx.segments))
	for i, seg := range idx.segments {
		view := *seg
		view.trace = tr
		segments[i] = &view
	}
	idx.segments = segments
}

func (tr *queryTrace) path(name, reason string) {
	if tr != nil {
		tr.searchPath, tr.fallback = name, reason
	}
}

func (tr *queryTrace) expanded() {
	if tr != nil {
		tr.prefix.Add(1)
	}
}

// Count posting IDs actually decoded or read into a block, not result rows.
func (tr *queryTrace) visit(n, skipped int) {
	if tr != nil {
		if n > 0 {
			tr.docs.Add(int64(n))
		}
		if skipped > 0 {
			tr.skipped.Add(int64(skipped))
		}
	}
}

func (tr *queryTrace) decoded(n int) {
	if tr != nil {
		tr.positions.Add(int64(n))
	}
}

func (tr *queryTrace) finish(rows int) {
	data, err := json.Marshal(map[string]any{
		"search_path": tr.searchPath, "candidate_limit": tr.limit,
		"segment_count": tr.segments, "prefix_expansions": tr.prefix.Load(),
		"posting_docs_visited": tr.docs.Load(), "blocks_skipped": tr.skipped.Load(),
		"position_bytes_decoded": tr.positions.Load(), "fallback_reason": tr.fallback,
		"base_join_rows": tr.baseJoinRows, "output_rows": rows,
		"elapsed_us": time.Since(tr.start).Microseconds(),
	})
	if err == nil {
		logutil.Infof("[ft2-query] %s", data)
	}
}
