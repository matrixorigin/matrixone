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
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
)

// streamBatch is the max rows a streamSink buffers before flushing to emit
// (matches bm25's streamBatch).
const streamBatch = 8192

// maxStreamWorkers caps the segment workers of a no-LIMIT stream.
const maxStreamWorkers = 8

var errStreamStopped = moerr.NewInternalErrorNoCtx("fulltext2 stream stopped")

// streamSink batches (pk, score) results into a TYPED, box-free vectorindex.ColumnBuffer
// and flushes to emit in bounded chunks, so a no-LIMIT query returns every matching doc
// WITHOUT materializing them all and WITHOUT boxing a pk per doc. On an emit error it
// records it and stops (the walk checks stopped and bails).
type streamSink struct {
	emit   func(out *vectorindex.SearchOutput) error
	keys   *vectorindex.ColumnBuffer // pooled; nil until the first push after a flush
	pkType types.T
	scores []float32
	// includeCols is COLUMN-MAJOR: one nullable ColumnBuffer per FULL index INCLUDE column
	// (segment-include order), each covering the whole batch — the box-free analogue of the
	// old per-row [][]any. nil until the first push after a flush; len == len(includeTypes)
	// when wantInclude. Not pooled (per-batch, potentially varied types); the consumer copies
	// each out via AppendColumnBuffer and drops it.
	includeCols  []*vectorindex.ColumnBuffer
	includeTypes []int32 // FULL index INCLUDE column types (drives includeCols alloc)
	fixedW       int     // fixed pk width; 0 ⇒ varlena
	err          error
	stopped      bool
	sent         bool
	wantInclude  bool // covered fast path: also carry each doc's INCLUDE values through emit
	// scoreRange drops a scored doc outside the pushed relevance interval before it is
	// batched, so out-of-range rows never leave the TVF. nil ⇒ keep everything.
	scoreRange *ScoreRange
	// halt signals cancellation or a peer's failure to every active sink.
	halt *atomic.Bool
	// scratch is the walk's reusable per-segment state; each worker sink has its own.
	scratch segScratch
	daat    daatScanScratch
}

// done reports whether the walk feeding this sink should stop.
func (s *streamSink) done() bool {
	return s.stopped || (s.halt != nil && s.halt.Load())
}

// fail records a non-emit decode error and stops all workers on this stream.
func (s *streamSink) fail(err error) {
	if s.err == nil {
		s.err = err
	}
	s.stopped = true
	if s.halt != nil {
		s.halt.Store(true)
	}
}

// fork returns a sink with s's output settings that hands its batches to emit.
func (s *streamSink) fork(emit func(out *vectorindex.SearchOutput) error, halt *atomic.Bool) *streamSink {
	return &streamSink{emit: emit, pkType: s.pkType, fixedW: s.fixedW, wantInclude: s.wantInclude,
		includeTypes: s.includeTypes, scoreRange: s.scoreRange, halt: halt}
}

// newStreamSink resolves the index's pk type (all segments share it). The batch buffer
// itself is fetched from the pool lazily on the first push. Callers create it only after
// the globalN==0 early-out, so segments is non-empty. wantInclude turns on the covered
// fast path: each pushed doc also carries its INCLUDE values (box-free) through emit.
func newStreamSink(idx *Index, wantInclude bool, filter *prefilter, emit func(out *vectorindex.SearchOutput) error) *streamSink {
	pkType := idx.segments[0].PkType
	w, fixed := fixedPkByteWidth(pkType)
	if !fixed {
		w = 0
	}
	s := &streamSink{emit: emit, pkType: types.T(pkType), fixedW: w, wantInclude: wantInclude}
	if filter != nil {
		s.scoreRange = filter.scoreRange
	}
	if wantInclude {
		s.includeTypes = idx.segments[0].includeTypes
	}
	return s
}

// ensure lazily fetches a pooled batch buffer of the sink's pk type, and (when the covered
// path is on) allocates one typed, nullable ColumnBuffer per FULL INCLUDE column.
func (s *streamSink) ensure() {
	if s.keys == nil {
		s.keys = GetColumnBuffer(s.pkType)
	}
	if s.wantInclude && s.includeCols == nil {
		s.includeCols = make([]*vectorindex.ColumnBuffer, len(s.includeTypes))
		for c, t := range s.includeTypes {
			s.includeCols[c] = &vectorindex.ColumnBuffer{Type: types.T(t)}
		}
	}
}

// appendIncludes appends doc (seg, ord)'s INCLUDE values to the per-column buffers box-free.
// On a malformed segment it records the error and stops the sink so no torn batch is emitted.
func (s *streamSink) appendIncludes(seg *Segment, ord int64) {
	for c := range s.includeCols {
		if err := seg.appendIncludeTo(s.includeCols[c], c, ord); err != nil {
			s.err = err
			s.stopped = true
			return
		}
	}
}

// pushPk appends the pk at (seg, ord) to the typed batch WITHOUT boxing, decoding it
// straight from the segment docmap into ColumnBuffer.Data.
func (s *streamSink) pushPk(seg *Segment, ord int64, score float32) {
	if s.stopped || !s.scoreRange.contains(score) {
		return
	}
	s.ensure()
	seg.appendPkTo(s.keys, s.fixedW, ord)
	s.scores = append(s.scores, score)
	if s.wantInclude {
		s.appendIncludes(seg, ord)
		if s.stopped {
			return
		}
	}
	if s.keys.N >= streamBatch {
		s.flush()
	}
}

func (s *streamSink) flush() {
	if s.stopped || s.keys == nil || s.keys.N == 0 {
		return
	}
	// Detach before calling emit. On success or panic, emit owns Keys. On a
	// returned error, ownership stays here and the buffer goes back to the pool.
	out := &vectorindex.SearchOutput{Keys: s.keys, Dists: s.scores, Include: s.includeCols}
	s.keys, s.scores, s.includeCols = nil, nil, nil
	if e := s.emit(out); e != nil {
		s.err = e
		s.stopped = true
		PutColumnBuffer(out.Keys)
		return
	}
	s.sent = true
}

// appendPkTo decodes the pk at ord from seg's docmap into k.Data with no boxing: a
// fixed-width pk contributes its width bytes; a varlena pk its [u32 len][content] entry.
func (s *Segment) appendPkTo(k *vectorindex.ColumnBuffer, fixedW int, ord int64) {
	if s.pks != nil { // build-side segment: re-encode the already-boxed value
		appendAnyPk(k, fixedW, s.pks[ord])
		return
	}
	off := int(s.pkOffsets[ord])
	l := int(binary.LittleEndian.Uint32(s.pkRaw[off:]))
	if fixedW > 0 {
		k.Data = append(k.Data, s.pkRaw[off+4:off+4+fixedW]...) // width bytes, no len prefix
	} else {
		k.Data = append(k.Data, s.pkRaw[off:off+4+l]...) // [u32 len][content] verbatim
	}
	k.N++
}

// streamWAND does a heap-free document-at-a-time OR merge over one segment: it visits
// every matching doc in ord order, scores it (over the SHOULD terms present, on the
// GLOBAL corpus stats), and pushes it to the sink — no top-K heap, no WAND pruning,
// no full-result materialization. allow (liveness ∧ WHERE prefilter) drops
// non-admissible docs. The no-LIMIT case wants every match; ranking is done by the
// upstream ORDER BY score node. Mirrors bm25's streamInto.
func (s *Segment) streamWAND(clauses []clause, algo ScoreAlgo, gs *globalStats, allow Membership, sink *streamSink) {
	if sink.done() {
		return
	}
	avgDocLen := gs.avgdl(s)
	iters, err := s.buildWandIters(clauses, algo, gs, avgDocLen, &sink.scratch)
	if err != nil {
		sink.fail(err)
		return
	}
	defer releaseWandIters(iters) // recycle the per-cursor block buffers
	if len(iters) == 0 || sink.done() {
		return
	}
	for !sink.done() {
		minDoc := int64(math.MaxInt64)
		for _, it := range iters {
			if d := it.doc(); d < minDoc {
				minDoc = d
			}
		}
		if minDoc == math.MaxInt64 {
			break // all cursors exhausted
		}
		if allowed(allow, minDoc) {
			var score float32
			for _, it := range iters {
				if it.doc() == minDoc {
					// tf-aware, same as searchWAND / evalClause (fulltext2 keeps real tf).
					tf := it.tf()
					if it.err != nil {
						sink.fail(it.err)
						return
					}
					score += it.weight * s.scoreTerm(algo, float64(tf), it.idf2, minDoc, avgDocLen)
				}
			}
			sink.pushPk(s, minDoc, score)
		}
		for _, it := range iters {
			if it.doc() == minDoc {
				it.idx++
				it.refresh() // keep the cached doc() in sync with idx
				if it.err != nil {
					sink.fail(it.err)
					return
				}
			}
		}
	}
	for _, it := range iters {
		if it.err != nil {
			sink.fail(it.err)
			return
		}
	}
}

// StreamQuery answers a no-LIMIT MATCH by streaming every matching (pk, score) to emit
// in bounded batches instead of materializing the whole result set (the ranking is
// done by the upstream ORDER BY score node). Every shape streams ONE SEGMENT AT A TIME
// with peak Go heap O(one segment), never O(globalN): a pure disjunction of single terms
// (the ranked-retrieval shape) streams heap-free via streamWAND; an NL phrase via
// streamPhrase; and a full boolean with MUST/MUST-NOT/mixed-phrase via streamBoolean
// (DAAT for eligible clauses and a serial dense evaluator for the rest).
// All routes deliver bounded batches. Emit owns Keys on success or panic,
// and leaves it to the producer to recycle when returning an error.
func (idx *Index) StreamQuery(pattern []byte, boolean bool, parser string, algo ScoreAlgo, filter *prefilter, wantInclude bool, emit func(out *vectorindex.SearchOutput) error) error {
	p := normalizeParser(parser)

	// Resolve the query the same way SearchQuery does, before empty-index early return
	// so invalid BOOLEAN/phrase inputs fail consistently on empty and non-empty indexes.
	var q BoolQuery
	var haveQ bool
	var nlSlots []phraseSlot
	pat := string(pattern)
	if boolean {
		var err error
		if q, err = buildBooleanQuery(pat, p); err != nil {
			return err
		}
		haveQ = true
	} else {
		var err error
		nlSlots, err = phraseSlots(pat, p)
		if err != nil {
			return err
		}
		if len(nlSlots) > MaxPhraseSlots {
			return errPhraseTooLong(len(nlSlots))
		}
	}
	if streamCanceled(idx.streamDone) {
		return errStreamStopped
	}
	if idx.globalN == 0 {
		return nil
	}
	sink := newStreamSink(idx, wantInclude, filter, emit)

	if haveQ {
		if terms, ok := disjunctiveTerms(q); ok {
			return idx.streamDisjunction(terms, algo, filter, sink, 0) // boolean/NL mode: no high-df cutoff
		}
	} else {
		// NL mode = exact positional phrase. Stream it ONE SEGMENT AT A TIME (peak =
		// one segment's phrase matches, freed before the next) instead of the old
		// SearchQuery(globalN) fallback, whose bounded top-K sized to globalN
		// materialized the whole live corpus for a low-selectivity phrase.
		return idx.streamPhrase(nlSlots, algo, filter, sink)
	}

	// Boolean conjunctions and mixed clauses stream their admitted matches.
	// SQL's ORDER BY node owns any requested result ordering.
	return idx.streamBoolean(q, algo, filter, sink)
}

// streamPhrase emits every live phrase match (pk, score) through sink WITHOUT a global
// top-K heap or a globalN result slice — the streaming analogue of SearchPhrase for the
// no-LIMIT NL path. A phrase has ONE idf² (a positive constant, so it does not change
// rank but does set the absolute score to match the LIMIT path), which needs the total
// live df, so this makes two cheap passes: pass 1 counts the live phrase df; pass 2
// scores + streams. Peak Go heap is O(one segment's matchPhrase hits) (freed before the
// next segment), NOT O(globalN). Mirrors SearchPhrase's scoring (partial × idf²) exactly.
func (idx *Index) streamPhrase(slots []phraseSlot, algo ScoreAlgo, filter *prefilter, sink *streamSink) error {
	idx.trace.path("stream_phrase", "")
	if idx.globalN == 0 || len(slots) == 0 {
		return nil
	}
	// Pass 1: distinct live phrase df (filter-independent, matching SearchPhrase's df).
	gs := idx.newGlobalStats()
	gs.parallelPhraseDF = true
	gs.phraseDFLimit = idx.streamWorkers()
	df, ok := gs.phraseDfUntil(slots, idx.stopFn())
	if !ok {
		return errStreamStopped
	}
	if df == 0 {
		return nil
	}
	idf2 := float32(idfSquared(idx.globalN, df))

	// Pass 2: score + stream each live, WHERE-admitted match.
	workers := min(gs.phraseDFLimit, idx.phraseWorkers(slots))
	return idx.streamSegments(sink, workers, func(s *streamSink, si int) {
		seg := idx.segments[si]
		allow := mkAllow(seg, filter)
		seg.visitPhraseUntil(slots, s.done, func(ord int64, tf int) {
			if !idx.isLive(si, ord) || !allowed(allow, ord) {
				return
			}
			partial := seg.scoreTerm(algo, float64(tf), 1.0, ord, idx.globalAvgDocLen)
			s.pushPk(seg, ord, partial*idf2)
		})
	})
}

// StreamBagOfWords is the no-LIMIT IN BM25 MODE path: it tokenizes the pattern into a
// pure disjunction of its tokens (bm25-style bag-of-words) and streams the ranked hits
// heap-free via streamWAND — the position-free analogue of StreamQuery's disjunctive
// branch, but a CJK run is tokenized to OR terms instead of a positional phrase, so it
// works on a POSITION_FREE index.
func (idx *Index) StreamBagOfWords(pattern []byte, parser string, algo ScoreAlgo, filter *prefilter, wantInclude bool, emit func(out *vectorindex.SearchOutput) error, dfCutoff float64) error {
	if streamCanceled(idx.streamDone) {
		return errStreamStopped
	}
	if idx.globalN == 0 {
		return nil
	}
	q, err := buildBagOfWordsQuery(string(pattern), normalizeParser(parser), idx.tokenFilters...)
	if err != nil {
		return err
	}
	if streamCanceled(idx.streamDone) {
		return errStreamStopped
	}
	terms, ok := disjunctiveTerms(q)
	if !ok {
		return nil // no resolvable tokens → nothing to stream
	}
	// Same high-df cutoff as the top-k path, so a query behaves identically with or without
	// a pushed LIMIT (streamDisjunction applies it under the gs it creates — no extra pass).
	return idx.streamDisjunction(terms, algo, filter, newStreamSink(idx, wantInclude, filter, emit), dfCutoff)
}

// streamDisjunction streams a pure OR of terms heap-free across all segments (global
// corpus stats + per-segment liveness), pushing every (pk, score) into sink and
// flushing at the end. Shared by StreamQuery's boolean disjunctive branch and
// StreamBagOfWords' IN BM25 MODE path — a change to the disjunctive walk lands once.
func (idx *Index) streamDisjunction(terms []clause, algo ScoreAlgo, filter *prefilter, sink *streamSink, dfCutoff float64) error {
	idx.trace.path("stream_disjunction", "")
	gs := idx.newGlobalStats()
	var ok bool
	terms, ok = idx.highDFKept(terms, gs, dfCutoff) // no-op when dfCutoff==0 (the boolean-mode caller)
	if !ok {
		return errStreamStopped
	}
	return idx.streamSegments(sink, idx.streamWorkers(), func(s *streamSink, si int) {
		seg := idx.segments[si]
		allow := andAllow(mkAllow(seg, filter), &livenessMembership{idx: idx, si: si})
		seg.streamWAND(terms, algo, gs, allow, s)
	})
}

// streamWorkers is the worker count of a no-LIMIT stream: fulltext2_threads_search,
// at most maxStreamWorkers and the segment count.
func (idx *Index) streamWorkers() int {
	workers := int(vectorindex.GetConcurrency(int64(idx.threadsSearch)))
	return max(1, min(workers, maxStreamWorkers, len(idx.segments)))
}

// streamSegments runs visit over every segment and flushes the results to sink's emit.
// With one worker it runs on the calling goroutine. With more, the workers run on the
// calling goroutine's fanOut, each filling its own sink and sending full batches over a
// channel of at most workers batches to one consumer goroutine, the only one that calls
// emit; a slow consumer blocks the workers. An emit or worker error stops every worker;
// a worker panic is re-raised by fanOut after the consumer has stopped.
func (idx *Index) streamSegments(sink *streamSink, workers int, visit func(s *streamSink, si int)) error {
	serial := workers <= 1 || len(idx.segments) <= 1
	var halt atomic.Bool
	var stop chan struct{}
	var stopOnce sync.Once
	stopAll := func() {
		stopOnce.Do(func() {
			halt.Store(true)
			if stop != nil {
				close(stop)
			}
		})
	}
	if idx.streamDone != nil {
		if streamCanceled(idx.streamDone) {
			return errStreamStopped
		}
		if !serial {
			stop = make(chan struct{})
		}
		finished := make(chan struct{})
		defer close(finished)
		go func() {
			select {
			case <-idx.streamDone:
				stopAll()
			case <-finished:
			}
		}()
	} else if !serial {
		stop = make(chan struct{})
	}

	if serial {
		if idx.streamDone != nil {
			sink.halt = &halt
		}
		defer func() {
			PutColumnBuffer(sink.keys)
			sink.keys = nil
		}()
		for si := range idx.segments {
			if sink.done() {
				break
			}
			visit(sink, si)
			if sink.err != nil {
				return sink.err
			}
		}
		if !streamCanceled(idx.streamDone) {
			sink.flush()
		}
		if sink.err != nil {
			return sink.err
		}
		if streamCanceled(idx.streamDone) {
			return errStreamStopped
		}
		return nil
	}

	batches := make(chan *vectorindex.SearchOutput, workers)
	send := func(out *vectorindex.SearchOutput) error {
		select {
		case batches <- out:
			return nil
		case <-stop:
			return errStreamStopped
		}
	}
	sinks := make([]*streamSink, workers)
	for w := range sinks {
		sinks[w] = sink.fork(send, &halt)
	}
	var emitErr error
	var emitPanic any
	consumed := make(chan struct{})
	go func() {
		defer close(consumed)
		emitPanic = fanOut(nil, 1, func(_, _ int) {
			for out := range batches {
				if emitErr != nil || streamCanceled(idx.streamDone) {
					PutColumnBuffer(out.Keys)
					continue
				}
				if e := sink.emit(out); e != nil {
					emitErr = e
					PutColumnBuffer(out.Keys)
					stopAll()
				}
			}
		}, fanOutOpt{n: 1, capture: true})
		if emitPanic != nil {
			stopAll()
			// Emit may have already recycled the batch it received.
			// The queue still owns every batch that never reached emit.
			for out := range batches {
				PutColumnBuffer(out.Keys)
			}
		}
	}()
	func() {
		defer func() {
			close(batches)
			<-consumed
			for _, s := range sinks { // a worker stopped before its final flush
				PutColumnBuffer(s.keys)
				s.keys = nil
			}
		}()
		fanOutSegments(len(idx.segments), workers, func(w, si int) {
			s := sinks[w]
			if s.done() {
				return
			}
			visit(s, si)
			if s.err != nil {
				stopAll()
			}
		})
		for _, s := range sinks {
			if s.done() {
				break
			}
			s.flush()
		}
	}()

	if emitPanic != nil {
		panic(emitPanic)
	}
	if emitErr != nil {
		return emitErr
	}
	for _, s := range sinks {
		if s.err != nil && s.err != errStreamStopped {
			return s.err
		}
	}
	if streamCanceled(idx.streamDone) {
		return errStreamStopped
	}
	return nil
}

func streamCanceled(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}
