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
	"cmp"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func TestDAATParallelDenseParity(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		for _, loaded := range []bool{false, true} {
			t.Run(fmt.Sprintf("dirty=%t/loaded=%t", dirty, loaded), func(t *testing.T) {
				const parser = ParserNgram
				segments := make([]*Segment, 8)
				for si := range segments {
					base := int64(16 * si)
					docs := []daatTestDoc{
						{base, "a b alpha beta gamma 机器学习 深度学习 共和国 中国人", base},
						{base + 1, "a b alpha beta gamma 机器学习 深度学习 共和国 中国人", base + 1},
						{base + 2, "a b c alpha gamma beta 机器学习 非深度学 共和国", nil},
						{base + 3, "a b a b alpha beta gamma beta gamma 机器学习 机器学习 深度学习 共和国 中国人", base + 3},
						{base + 4, "a c alpha missing 深度学习 中国人", base + 4},
						{base + 5, "unrelated", nil},
					}
					if dirty && si != 0 {
						docs[0] = daatTestDoc{0, "a b alpha beta gamma 机器学习 深度学习 共和国 中国人", base}
					}
					seg := buildDAATTestSegment(t, parser, docs)
					if loaded {
						seg = loadDAATTestSegment(t, seg)
					}
					seg.Recency = int64(si)
					segments[si] = seg
				}
				var deletes map[any]int64
				if dirty {
					deletes = map[any]int64{int64(1): 9, int64(19): 9, int64(0): 6}
				}
				idx := NewIndex(segments, deletes)
				for _, pattern := range []string{
					"+a +b -c", "+a b -c", "a b -c", "+a +b",
					"+共和国 +中国人", "+机器学习 +深度学习", `+alpha +"beta gamma"`,
					"+a +a", "+a a", "+a +absent", `+a "missing phrase" -"b c" -unrelated`,
				} {
					t.Run(pattern, func(t *testing.T) {
						q := parseDAATTestQuery(t, pattern, parser, true)
						_, conjunctive := conjunctiveTerms(q)
						for _, algo := range []ScoreAlgo{BM25, TfIdf} {
							for _, filtered := range []bool{false, true} {
								var filter *prefilter
								if filtered {
									filter = &prefilter{include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{2}}}}
								}
								all := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, filter)
								if pattern == "+a +absent" {
									require.Empty(t, all)
								} else {
									require.Greater(t, len(all), 3)
								}
								const k = 3
								var serial []Result
								for _, threads := range []int{1, 2, 4, 8} {
									idx.threadsSearch = threads
									got, err := idx.SearchQuery([]byte(pattern), true, parser, algo, k, filter)
									require.NoError(t, err)
									requireExactPhraseTopK(t, got, all, k)
									if threads == 1 {
										serial = got
									} else if !conjunctive {
										require.Equal(t, serial, got, "ranked DAAT ties must be deterministic")
									}
									if algo == TfIdf && pattern == "+a +b -c" && !filtered && !dirty {
										require.Equal(t, []any{int64(3), int64(19), int64(35)}, pkslice(got))
									}
								}
								if filtered && len(all) != 0 {
									// Exercise an inclusive FLOAT boundary, with better-scoring
									// rows dropped when the fixture has more than one score.
									filter.scoreRange = &ScoreRange{Max: all[len(all)-1].Score, HasMax: true, MaxInclusive: true}
									all = slices.DeleteFunc(all, func(r Result) bool { return !filter.scoreRange.contains(r.Score) })
								}
								for _, threads := range []int{1, 2, 4, 8} {
									idx.threadsSearch = threads
									var got []Result
									err := idx.StreamQuery([]byte(pattern), true, parser, algo, filter, true, func(o *vectorindex.SearchOutput) error {
										inc := o.Include[0]
										for i := range o.Keys.N {
											var value any
											if inc.Nulls == nil || !inc.Nulls[i] {
												value = types.DecodeInt64(inc.Data[i*8:])
											}
											got = append(got, Result{Pk: types.DecodeInt64(o.Keys.Data[i*8:]), Score: o.Dists[i], Include: []any{value}})
										}
										PutColumnBuffer(o.Keys)
										return nil
									})
									require.NoError(t, err)
									slices.SortFunc(got, func(a, b Result) int {
										return cmp.Compare(b.Score, a.Score)
									})
									assertDAATResults(t, all, got)
									if filter != nil && filter.scoreRange != nil {
										search := NewFulltext2Search(TableConfig{Parser: parser})
										search.idx = idx
										ranked, err := search.runTopK(Fulltext2Query{
											Pattern: []byte(pattern), Boolean: true, Algo: algo,
										}, math.MaxInt32, filter, vectorindex.RuntimeConfig{NThreads: uint(threads)})
										require.NoError(t, err)
										assertDAATResults(t, all, ranked)
									}
								}
							}
						}
					})
				}
			})
		}
	}
}

func TestDAATWorkers(t *testing.T) {
	segments := make([]*Segment, 8)
	for si := range segments {
		segments[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{{int64(si), "alpha beta", nil}}))
		require.EqualValues(t, 2, segments[si].maxDocLen)
	}
	idx := NewIndex(segments, nil)
	idx.threadsSearch = 8
	terms := parseDAATTestQuery(t, "+alpha +beta -gamma", ParserDefault, true)
	phrase := parseDAATTestQuery(t, `+alpha +"alpha beta"`, ParserDefault, true)
	wide := BoolQuery{mustNot: []clause{{kind: clausePhrase, phrase: make([]phraseSlot, 10)}}}
	require.Equal(t, 8, idx.daatWorkers(terms))
	require.Equal(t, 8, idx.daatWorkers(phrase))
	require.Equal(t, 8, idx.phraseDFWorkers(phrase.must[1].phrase))
	require.Equal(t, 3, idx.daatWorkers(wide))
	// Synthetic segments exercise the fallback independently of build/load.
	idx.segments[0] = &Segment{docLen: []int32{2, 262145}}
	require.Equal(t, 8, idx.daatWorkers(terms))
	require.Equal(t, 1, idx.daatWorkers(phrase))
	idx.segments[0] = &Segment{docLen: []int32{1 << 20}}
	single := parseDAATTestQuery(t, `+alpha "beta"`, ParserDefault, true)
	require.Equal(t, 1, idx.daatWorkers(single))
}

func TestDAATParallelQueryWideTopK(t *testing.T) {
	const nseg, docs, k = 8, 4096, 2048
	idx := loadedBooleanPhraseCorpus(t, nseg, docs)
	idx.threadsSearch = nseg
	const pattern = `+alpha "alpha beta"`
	q := parseDAATTestQuery(t, pattern, ParserDefault, true)
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{}, nseg)
		release := make(chan struct{})
		filter := &prefilter{docFilter: daatHeapProbeFilter{probe: func(pk []byte) {
			// Each segment has already offered over k hits at this point.
			if types.DecodeInt64(pk)%docs == docs-2 {
				entered <- struct{}{}
				<-release
			}
		}}}
		var before, during runtime.MemStats
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&before)
		var got []Result
		var err error
		go func() { got, err = idx.SearchQuery([]byte(pattern), true, ParserDefault, BM25, k, filter) }()
		synctest.Wait()
		active := len(entered)
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&during)
		close(release)
		synctest.Wait()
		require.Equal(t, nseg, active)
		retained := int64(during.HeapAlloc) - int64(before.HeapAlloc)
		t.Logf("active segments = %d, live heap growth = %d bytes", active, retained)
		require.Less(t, retained, int64(384<<10))
		require.NoError(t, err)
		requireExactPhraseTopK(t, got, denseDAATIndexResults(t, idx, q, BM25, math.MaxInt32, nil), k)
	})
}

func TestDAATCanceledDFDoesNotPublish(t *testing.T) {
	const n = 1024
	docs := make([]daatTestDoc, n)
	for i := range docs {
		docs[i] = daatTestDoc{int64(i), "alpha beta", nil}
	}
	built := buildDAATTestSegment(t, ParserDefault, docs)
	for _, seg := range []*Segment{built, loadDAATTestSegment(t, built)} {
		idx := NewIndex([]*Segment{seg, {}}, map[any]int64{int64(0): 1})
		gs := idx.newGlobalStats()
		gs.parallelPhraseDF = true
		idx.threadsSearch = 2
		makeStop := func() func() bool {
			var checks atomic.Int32
			return func() bool { return checks.Add(1) >= 16 }
		}
		d, ok := gs.dfUntil("alpha", makeStop())
		require.False(t, ok)
		require.Zero(t, d)
		require.Empty(t, gs.dfCache)
		require.Equal(t, n-1, gs.df("alpha"))

		for _, text := range []string{"alpha", "alpha beta"} {
			slots, err := phraseSlots(text, ParserDefault)
			require.NoError(t, err)
			d, ok := gs.phraseDfUntil(slots, makeStop())
			require.False(t, ok)
			require.Zero(t, d)
			require.NotContains(t, gs.phraseDfCache, slotsKey(slots))
			require.Equal(t, n-1, gs.phraseDf(slots))
		}
	}
}

func TestDAATStreamStopsWithinNoHitPhrase(t *testing.T) {
	const n = 8192
	docs := make([]daatTestDoc, n)
	for i := range docs {
		docs[i] = daatTestDoc{int64(i), "alpha gap beta", nil}
	}
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, docs))
	idx := NewIndex([]*Segment{seg}, nil)
	synctest.Test(t, func(t *testing.T) {
		cancel, visited, proceed := make(chan struct{}), make(chan struct{}), make(chan struct{})
		idx.streamDone = cancel
		probes := 0
		filter := &prefilter{docFilter: daatHeapProbeFilter{probe: func([]byte) {
			probes++
			if probes == 50 {
				close(visited)
				<-proceed
			}
		}}}
		var err error
		var emitted int
		go func() {
			err = idx.StreamQuery([]byte(`+"alpha beta"`), true, ParserDefault, BM25, filter, false, func(o *vectorindex.SearchOutput) error {
				emitted += o.Keys.N
				PutColumnBuffer(o.Keys)
				return nil
			})
		}()
		<-visited
		close(cancel)
		synctest.Wait()
		close(proceed)
		synctest.Wait()
		require.ErrorIs(t, err, errStreamStopped)
		require.Equal(t, 50, probes, "position scan continued after cancellation")
		require.Zero(t, emitted, "emitted a phrase hit across a gap")
	})
}

func TestDAATStreamPhraseFollowerExhaustion(t *testing.T) {
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
		{1, "beta", nil}, {2, "beta", nil}, {3, "alpha", nil},
	}))
	idx := NewIndex([]*Segment{seg}, nil)
	q := parseDAATTestQuery(t, `+"alpha beta"`, ParserDefault, true)
	checks, hits := 0, 0
	seg.scanBooleanDAATUntil(q, BM25, nil, idx.newGlobalStats(), func() bool {
		checks++
		return checks == 10
	}, func(int64, float32) { hits++ })
	require.Zero(t, hits)
	require.Less(t, checks, 10, "the walk kept checking an exhausted follower")
}

func TestDAATStreamEmitError(t *testing.T) {
	boom := errors.New("consumer failed")
	for _, n := range []int{1, 2 * streamBatch} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			segs := make([]*Segment, 4)
			for si := range segs {
				docs := make([]daatTestDoc, n)
				for i := range docs {
					docs[i] = daatTestDoc{int64(si*n + i), "alpha beta", nil}
				}
				segs[si] = buildDAATTestSegment(t, ParserDefault, docs)
			}
			idx := NewIndex(segs, nil)
			for _, threads := range []int{1, 4} {
				idx.threadsSearch = threads
				var sizes []int
				err := idx.StreamQuery([]byte("+alpha +beta"), true, ParserDefault, BM25, nil, false, func(o *vectorindex.SearchOutput) error {
					sizes = append(sizes, o.Keys.N)
					if n > 1 && len(sizes) == 1 {
						PutColumnBuffer(o.Keys)
						return nil
					}
					return boom // the producer still owns the buffer
				})
				require.ErrorIs(t, err, boom)
				require.Len(t, sizes, min(n, 2))
				for _, size := range sizes {
					require.Equal(t, min(n, streamBatch), size)
				}
			}
		})
	}
}

func TestDAATBoundedPositionDecode(t *testing.T) {
	// The first posting claims more positions than any document has tokens.
	// The following posting remains readable without growing a large buffer.
	positions, tail := decodeDocPositionsBounded([]byte{4, 0, 1, 1, 1, 1, 7}, nil, 2)
	require.Nil(t, positions)
	require.Equal(t, []byte{1, 7}, tail)
	positions, tail = decodeDocPositionsBounded(tail, positions, 2)
	require.Equal(t, []int32{7}, positions)
	require.Empty(t, tail)
}

func TestDAATIntersectionStopsWithoutHits(t *testing.T) {
	const n = 4096
	even, odd := make([]int64, n), make([]int64, n)
	for i := range n {
		even[i], odd[i] = int64(2*i), int64(2*i+1)
	}
	driver := &daatPostingIter{flat: &termPostings{docIDs: even}, ord: -1}
	follower := &daatPostingIter{flat: &termPostings{docIDs: odd}, ord: -1}
	driver.skipTo(0)
	checks := 0
	var hits []int64
	intersectDAAT([]daatIter{driver, follower}, nil, func() bool {
		checks++
		return checks == 100
	}, func(ord int64) { hits = append(hits, ord) })
	require.Empty(t, hits)
	require.Equal(t, 100, checks)
	require.EqualValues(t, 198, driver.doc())
}

func TestDAATStreamBackpressureAndCancellation(t *testing.T) {
	const workers = 2
	// No segment can finish while the first emit and the queue are blocked.
	const n = (workers + 2) * streamBatch
	segs := make([]*Segment, workers)
	for si := range segs {
		docs := make([]daatTestDoc, n)
		for i := range docs {
			docs[i] = daatTestDoc{int64(si*n + i), "alpha beta", nil}
		}
		segs[si] = buildDAATTestSegment(t, ParserDefault, docs)
	}
	idx := NewIndex(segs, nil)
	idx.threadsSearch = workers
	synctest.Test(t, func(t *testing.T) {
		cancel, entered, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		start := make(chan struct{})
		scans := make(chan struct{}, workers)
		idx.streamDone = cancel
		var probes atomic.Int64
		filter := &prefilter{docFilter: daatHeapProbeFilter{probe: func(pk []byte) {
			if types.DecodeInt64(pk)%n == 0 {
				// Both workers must claim their segment before either scan
				// can enqueue a batch.
				scans <- struct{}{}
				<-start
			}
			probes.Add(1)
		}}}
		calls := 0
		var err error
		go func() {
			err = idx.StreamQuery([]byte("+alpha +beta"), true, ParserDefault, BM25, filter, false, func(o *vectorindex.SearchOutput) error {
				calls++
				if calls == 1 {
					close(entered)
					<-release
				}
				PutColumnBuffer(o.Keys)
				return nil
			})
		}()
		synctest.Wait()
		active := len(scans)
		close(start)
		<-entered
		synctest.Wait()
		parked := probes.Load()
		close(cancel)
		synctest.Wait()
		close(release)
		synctest.Wait()
		// One batch in emit, workers queued batches, and workers blocked sends.
		require.Equal(t, workers, active)
		require.EqualValues(t, (2*workers+1)*streamBatch, parked)
		require.Equal(t, parked, probes.Load())
		require.Equal(t, 1, calls)
		require.ErrorIs(t, err, errStreamStopped)
	})
}

func TestDAATParallelPresenceDoesNotComputeIDF(t *testing.T) {
	const nseg = 4
	segs := make([]*Segment, nseg)
	for si := range segs {
		base := int64(si * 3)
		segs[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
			{base, "alpha optional phrase veto term excluded", base},
			{base + 1, "alpha admitted", base + 1},
			{base + 2, "optional phrase", base + 2},
		}))
	}
	idx := NewIndex(segs, nil)
	idx.threadsSearch = nseg
	q := parseDAATTestQuery(t, `+alpha "optional phrase" -"veto term" -excluded`, ParserDefault, true)
	require.Equal(t, nseg, idx.daatWorkers(q))
	gs := idx.newGlobalStats()
	got, err := idx.searchBooleanDAAT(q, BM25, nseg, nil, gs)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1), int64(4), int64(7), int64(10)}, pkslice(got))
	require.Equal(t, map[string]int{"alpha": 2 * nseg}, gs.dfCache)
	require.Empty(t, gs.phraseDfCache)
}

func TestStreamParallelConsumerPanicIsRaised(t *testing.T) {
	const workers, n = 2, 4 * streamBatch
	segments := make([]*Segment, workers)
	for si := range segments {
		docs := make([]daatTestDoc, n)
		for i := range docs {
			docs[i] = daatTestDoc{int64(si*n + i), "alpha beta", nil}
		}
		segments[si] = buildDAATTestSegment(t, ParserDefault, docs)
	}
	idx := NewIndex(segments, nil)
	pattern := []byte("+alpha +beta")
	boom := errors.New("emit panic")
	for _, threads := range []int{1, workers} {
		t.Run(fmt.Sprint(threads), func(t *testing.T) {
			idx.threadsSearch = threads
			synctest.Test(t, func(t *testing.T) {
				entered, fail := make(chan struct{}), make(chan struct{})
				var probes atomic.Int64
				filter := &prefilter{docFilter: daatHeapProbeFilter{
					probe: func([]byte) { probes.Add(1) },
				}}
				var recovered any
				var calls int
				go func() {
					defer func() { recovered = recover() }()
					_ = idx.StreamQuery(pattern, true, ParserDefault, BM25, filter, false, func(o *vectorindex.SearchOutput) error {
						defer PutColumnBuffer(o.Keys)
						calls++
						close(entered)
						<-fail
						panic(boom)
					})
				}()
				<-entered
				synctest.Wait()
				parked := probes.Load()
				close(fail)
				synctest.Wait()
				require.Same(t, boom, recovered)
				require.Equal(t, 1, calls)
				// The parallel consumer holds one batch with two queued
				// batches and two blocked sends. Serial holds only one.
				batches := 1
				if threads > 1 {
					batches += 2 * workers
				}
				require.EqualValues(t, batches*streamBatch, parked)
				require.Equal(t, parked, probes.Load())

				got, emit := collectStream(t)
				require.NoError(t, idx.StreamQuery(pattern, true, ParserDefault, BM25, nil, false, emit))
				require.Len(t, got, workers*n)
			})
		})
	}
}

func TestDAATStreamCoalescesAfterFirstBatch(t *testing.T) {
	segments := make([]*Segment, 6)
	for si := range segments {
		segments[si] = buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
			{int64(si), "alpha beta", nil},
		})
	}
	idx := NewIndex(segments, nil)
	for _, threads := range []int{1, 2} {
		idx.threadsSearch = threads
		var sizes []int
		err := idx.StreamQuery([]byte("+alpha +beta"), true, ParserDefault, BM25, nil, false, func(o *vectorindex.SearchOutput) error {
			sizes = append(sizes, o.Keys.N)
			PutColumnBuffer(o.Keys)
			return nil
		})
		require.NoError(t, err)
		require.NotEmpty(t, sizes)
		require.Equal(t, 1, sizes[0])
		require.LessOrEqual(t, len(sizes), 2*threads)
		total := 0
		for _, size := range sizes {
			total += size
		}
		require.Equal(t, len(segments), total)
	}
}

func TestDAATSyntheticLoadedDocLenFallback(t *testing.T) {
	seg := loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
		{1, "alpha beta alpha beta", nil},
	}))
	slots, err := phraseSlots("alpha beta", ParserDefault)
	require.NoError(t, err)
	want := seg.matchPhrase(slots)
	require.Equal(t, []docTf{{ord: 0, tf: 2}}, want)
	seg.maxDocLen = 0
	require.Equal(t, want, seg.matchPhrase(slots))
}

func TestDAATOuterAndPhraseDFScratchBudget(t *testing.T) {
	checkDAATPhraseDFBudget(t, 8, 4, 8, false, "")
}

func TestDAATOuterAndPhraseDFThreadBudget(t *testing.T) {
	checkDAATPhraseDFBudget(t, 2, 2, 2, false, "")
	checkDAATPhraseDFBudget(t, 9, 5, 2, false, " +北京 +上海 +南京")
}

func TestDAATStreamPhraseDFThreadBudget(t *testing.T) {
	checkDAATPhraseDFBudget(t, 9, 8, 2, true, "")
	// Three prefix cursors limit the outer scans to five. Four DF walks fit.
	checkDAATPhraseDFBudget(t, 9, 5, 2, true, " +北京 +上海 +南京")
}

// Only a walk running on the initiating scan has phraseDfWithScratch
// on its stack. Counting it once avoids relying on process-wide goroutine counts.
func onPhraseDFCaller() bool {
	var pcs [32]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(1, pcs[:])])
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, ".phraseDfWithScratch") {
			return true
		}
		if !more {
			return false
		}
	}
}

func checkDAATPhraseDFBudget(t *testing.T, nseg, workers, wideSlots int, stream bool, prefixes string) {
	t.Helper()
	segments := make([]*Segment, nseg)
	for si := range segments {
		segments[si] = loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, []daatTestDoc{
			{int64(2 * si), strings.Repeat("hot ", 100+si) + "narrow pair 北京市 上海市 南京市", nil},
			{int64(2*si + 1), "unrelated", nil},
		}))
	}
	idx := NewIndex(segments, nil)
	idx.threadsSearch = nseg
	if !stream && prefixes != "" {
		idx.threadsSearch = 8
	}
	pattern := `+"` + strings.TrimSpace(strings.Repeat("hot ", wideSlots)) + `" +"narrow pair"` + prefixes
	q := parseDAATTestQuery(t, pattern, ParserDefault, true)
	require.Equal(t, idx.threadsSearch, idx.phraseDFWorkers(q.must[1].phrase))
	gs := idx.newGlobalStats()
	if stream {
		require.Equal(t, workers, gs.streamDAATWorkers(q))
	} else {
		require.Equal(t, workers, idx.daatWorkers(q))
		gs.parallelPhraseDF = true
		gs.phraseDFReserved = workers - 1
		gs.phraseDFSlots = daatPhraseSlots(q)
	}

	synctest.Test(t, func(t *testing.T) {
		outer, count := make(chan struct{}), make(chan struct{})
		parked := make(chan struct{}, nseg)
		var checks atomic.Int32
		var inline atomic.Bool
		scratch := make([]daatPositionScratch, workers)
		var df int
		var ok bool
		for w := range workers {
			go func() {
				work := &scratch[w]
				defer work.close()
				it := segments[w].newDAATPhraseIter(q.must[0].phrase, work, nil)
				defer it.close()
				it.skipTo(0)
				if w == 0 {
					<-count
					df, ok = gs.phraseDfWithScratch(q.must[1].phrase, func() bool {
						if checks.Add(1) > 1 {
							select {
							case <-outer:
							default:
								if onPhraseDFCaller() {
									inline.Store(true)
								}
								parked <- struct{}{}
								<-outer
							}
						}
						return false
					}, work)
				} else {
					<-outer
				}
			}()
		}
		activeSlots := func() int {
			n := 0
			for w := range scratch {
				for _, slot := range scratch[w].slots {
					if slot != nil {
						n++
					}
				}
			}
			return n
		}
		synctest.Wait()
		before := activeSlots()
		close(count)
		synctest.Wait()
		during, inner := activeSlots(), len(parked)
		live := workers + inner
		if inline.Load() {
			live--
		}
		close(outer)
		synctest.Wait()
		require.Equal(t, workers*wideSlots, before)
		require.Equal(t, (workers-1)*wideSlots, during)
		require.LessOrEqual(t, live, min(idx.threadsSearch, 8))
		if stream || prefixes != "" {
			require.Equal(t, 8, workers-1+inner)
		} else {
			require.Equal(t, 1, inner)
		}
		require.LessOrEqual(t, during+2*inner, 32)
		require.True(t, ok)
		require.Equal(t, nseg, df)
	})

	for _, algo := range []ScoreAlgo{BM25, TfIdf} {
		want := denseDAATIndexResults(t, idx, q, algo, math.MaxInt32, nil)
		if stream {
			stop := errors.New("stop stream")
			calls := 0
			err := idx.StreamQuery([]byte(pattern), true, ParserDefault, algo, nil, false, func(*vectorindex.SearchOutput) error {
				calls++
				return stop
			})
			require.ErrorIs(t, err, stop)
			require.Equal(t, 1, calls)
			got, emit := collectStream(t)
			require.NoError(t, idx.StreamQuery([]byte(pattern), true, ParserDefault, algo, nil, false, emit))
			require.Len(t, want, nseg)
			require.Len(t, got, nseg)
			for _, hit := range want {
				require.Contains(t, got, hit.Pk)
				require.Equal(t, hit.Score, got[hit.Pk.(int64)])
			}
			continue
		}
		got, err := idx.SearchBoolean(q, algo, math.MaxInt32, nil)
		require.NoError(t, err)
		require.Len(t, got, nseg)
		assertDAATResults(t, want, got)
	}
}
