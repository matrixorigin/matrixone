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
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

var streamVocab = []string{"red", "green", "blue", "fox", "dog", "cat", "sun"}

func streamDocWords(i int) []string {
	v := streamVocab
	w := []string{v[i%7], v[(i+1)%7], v[(i+2)%7], v[(i*3)%7]}
	for j := 0; j < i%4; j++ {
		w = append(w, v[(i+j)%7])
	}
	return w
}

// buildStreamIndex has six segments over pks 0..179. The newest segment re-inserts
// pks 0..19 with other words, superseding their first copies, and pks 30..39 are deleted.
func buildStreamIndex(t *testing.T) *Index {
	t.Helper()
	var segs []*Segment
	for s := 0; s < 5; s++ {
		b := NewBuilder("stream", int32(types.T_int64))
		for i := s * 36; i < (s+1)*36; i++ {
			feed(t, b, int64(i), streamDocWords(i)...)
		}
		seg, err := b.Finish()
		require.NoError(t, err)
		seg.Recency = int64(s + 1)
		segs = append(segs, seg)
	}
	b := NewBuilder("stream", int32(types.T_int64))
	for i := 0; i < 20; i++ {
		feed(t, b, int64(i), streamDocWords(i+3)...)
	}
	seg, err := b.Finish()
	require.NoError(t, err)
	seg.Recency = 10
	segs = append(segs, seg)
	deletes := map[any]int64{}
	for i := 30; i < 40; i++ {
		deletes[int64(i)] = 20
	}
	return NewIndex(segs, deletes)
}

// collectStream decodes every streamed int64 pk and fails on a pk emitted twice.
func collectStream(t *testing.T) (map[int64]float32, func(o *vectorindex.SearchOutput) error) {
	got := map[int64]float32{}
	return got, func(o *vectorindex.SearchOutput) error {
		for i := 0; i < o.Keys.N; i++ {
			pk := int64(binary.LittleEndian.Uint64(o.Keys.Data[i*8:]))
			if _, dup := got[pk]; dup {
				t.Errorf("pk %d streamed twice", pk)
			}
			got[pk] = o.Dists[i]
		}
		PutColumnBuffer(o.Keys)
		return nil
	}
}

func TestStreamParallelMatchesSerial(t *testing.T) {
	idx := buildStreamIndex(t)
	queries := []struct {
		name    string
		pattern string
		boolean bool
		bow     bool
	}{
		{"nl phrase", "red green", false, false},
		{"nl three-word phrase", "green blue fox", false, false},
		{"nl term", "fox", false, false},
		{"boolean or", "red cat sun", true, false},
		{"bag of words", "dog blue", false, true},
	}
	run := func(threads int, pattern string, boolean, bow bool) map[int64]float32 {
		idx.threadsSearch = threads
		got, emit := collectStream(t)
		var err error
		if bow {
			err = idx.StreamBagOfWords([]byte(pattern), ParserDefault, BM25, nil, false, emit, 0)
		} else {
			err = idx.StreamQuery([]byte(pattern), boolean, ParserDefault, BM25, nil, false, emit)
		}
		require.NoError(t, err)
		return got
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			want := run(1, q.pattern, q.boolean, q.bow)
			require.NotEmpty(t, want)
			for pk := int64(30); pk < 40; pk++ {
				require.NotContains(t, want, pk, "deleted pk streamed")
			}
			for _, threads := range []int{2, 3, 8} {
				require.Equal(t, want, run(threads, q.pattern, q.boolean, q.bow), "threads=%d", threads)
			}
		})
	}
}

// The consumer fails while every worker is still inside its first segment: the error stops
// them mid-segment, no later segment is visited and emit is not called again.
func TestStreamParallelEmitErrorStopsWorkers(t *testing.T) {
	idx := buildStreamIndex(t)
	const workers = 4
	perSeg := 50 * streamBatch
	boom := errors.New("consumer closed")
	var calls atomic.Int32
	emit := func(o *vectorindex.SearchOutput) error {
		calls.Add(1)
		return boom
	}
	var visits, pushed atomic.Int64
	err := idx.streamSegments(newStreamSink(idx, false, nil, emit), workers, func(s *streamSink, si int) {
		visits.Add(1)
		for i := 0; i < perSeg && !s.done(); i++ {
			s.pushPk(idx.segments[si], 0, 1)
			pushed.Add(1)
		}
	})
	require.ErrorIs(t, err, boom)
	require.Equal(t, int32(1), calls.Load(), "emit is not called after it fails")
	// Before the first emit fails, the workers fill at most the queue, the batch being
	// emitted and one batch each.
	// No segment is finished, so a worker that went on to another one would exceed this.
	require.LessOrEqual(t, visits.Load(), int64(workers), "a worker went on to another segment")
	require.LessOrEqual(t, pushed.Load(), int64((2*workers+2)*streamBatch))
}

// Closing the consumer's done channel stops a walk that has not filled a batch yet, on one
// worker and on several: the stream returns errStreamStopped, emits nothing and visits no
// further segment.
func TestStreamCancelStopsSparseWalk(t *testing.T) {
	for _, workers := range []int{1, 4} {
		idx := buildStreamIndex(t)
		done := make(chan struct{})
		idx.streamDone = done
		var calls atomic.Int32
		emit := func(o *vectorindex.SearchOutput) error {
			calls.Add(1)
			PutColumnBuffer(o.Keys)
			return nil
		}
		var abort atomic.Bool
		t.Cleanup(func() { abort.Store(true) })
		started := make(chan struct{}, len(idx.segments))
		var visits atomic.Int64
		errc := make(chan error, 1)
		go func() {
			errc <- idx.streamSegments(newStreamSink(idx, false, nil, emit), workers, func(s *streamSink, si int) {
				visits.Add(1)
				started <- struct{}{}
				for i := 0; !s.done() && !abort.Load(); i++ {
					if i < 5 {
						s.pushPk(idx.segments[si], 0, 1)
					}
					runtime.Gosched()
				}
			})
		}()
		for range workers {
			<-started
		}
		close(done)
		select {
		case err := <-errc:
			require.ErrorIs(t, err, errStreamStopped, "workers=%d", workers)
		case <-time.After(10 * time.Second):
			t.Fatalf("workers=%d: the walk did not stop", workers)
		}
		require.Zero(t, calls.Load(), "workers=%d", workers)
		require.Equal(t, int64(workers), visits.Load(), "workers=%d", workers)
	}
}

func TestStreamParallelWorkerPanicIsRaised(t *testing.T) {
	idx := buildStreamIndex(t)
	_, emit := collectStream(t)
	require.PanicsWithValue(t, "segment walk failed", func() {
		_ = idx.streamSegments(newStreamSink(idx, false, nil, emit), 4, func(s *streamSink, si int) {
			if si == 3 {
				panic("segment walk failed")
			}
			s.pushPk(idx.segments[si], 0, 1)
		})
	})
}

func TestStreamParallelSlowConsumerBlocksWorkers(t *testing.T) {
	idx := buildStreamIndex(t)
	const workers = 3
	perSeg := 3 * streamBatch
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	var pushed, emitted atomic.Int64
	emit := func(o *vectorindex.SearchOutput) error {
		<-release
		emitted.Add(int64(o.Keys.N))
		PutColumnBuffer(o.Keys)
		return nil
	}
	errc := make(chan error, 1)
	go func() {
		errc <- idx.streamSegments(newStreamSink(idx, false, nil, emit), workers, func(s *streamSink, si int) {
			for i := 0; i < perSeg && !s.done(); i++ {
				s.pushPk(idx.segments[si], 0, 1)
				pushed.Add(1)
			}
		})
	}()
	// With emit blocked, the workers stop at one batch in emit, a full queue and one batch
	// each blocked in its send: every worker is then inside the push that filled its batch.
	blocked := int64((2*workers+1)*streamBatch - workers)
	require.Eventually(t, func() bool { return pushed.Load() >= blocked }, 10*time.Second, time.Millisecond)
	require.Equal(t, blocked, pushed.Load(), "workers kept producing while the consumer was blocked")
	unblock()
	require.NoError(t, <-errc)
	require.Equal(t, int64(len(idx.segments)*perSeg), emitted.Load())
}

func TestQueryIndexUsesPerQueryThreads(t *testing.T) {
	idx := buildStreamIndex(t)
	s := &Fulltext2Search{idx: idx, loaded: true}
	for _, n := range []uint{1, 3, 8} {
		q := s.queryIndex(vectorindex.RuntimeConfig{NThreads: n})
		require.Equal(t, int(n), q.threadsSearch)
		require.Equal(t, min(int(n), maxStreamWorkers, len(idx.segments)), q.streamWorkers())
		require.Same(t, idx.segments[0], q.segments[0])
		require.Equal(t, 0, idx.threadsSearch, "the cached index is not changed")
	}
}

// TestStreamParallelIncludeAndFilter streams with the covered INCLUDE values and a WHERE
// prefilter on the INCLUDE column: every thread count returns the same rows, scores and
// INCLUDE values as the serial stream, and only rows that pass the filter.
func TestStreamParallelIncludeAndFilter(t *testing.T) {
	var segs []*Segment
	for s := 0; s < 6; s++ {
		var docs []daatTestDoc
		for i := s * 30; i < (s+1)*30; i++ {
			text := ""
			for j, w := range streamDocWords(i) {
				if j > 0 {
					text += " "
				}
				text += w
			}
			docs = append(docs, daatTestDoc{int64(i), text, int64(i % 10)})
		}
		segs = append(segs, loadDAATTestSegment(t, buildDAATTestSegment(t, ParserDefault, docs)))
	}
	idx := NewIndex(segs, nil)
	filter := &prefilter{include: []compiledIncludePred{{col: 0, kind: incGe, ints: []int64{4}}}}
	type row struct {
		score   float32
		include int64
	}
	run := func(threads int, pattern string, boolean, bow bool) map[int64]row {
		idx.threadsSearch = threads
		got := map[int64]row{}
		emit := func(o *vectorindex.SearchOutput) error {
			require.Len(t, o.Include, 1)
			for i := 0; i < o.Keys.N; i++ {
				pk := int64(binary.LittleEndian.Uint64(o.Keys.Data[i*8:]))
				if _, dup := got[pk]; dup {
					t.Errorf("pk %d streamed twice", pk)
				}
				got[pk] = row{o.Dists[i], int64(binary.LittleEndian.Uint64(o.Include[0].Data[i*8:]))}
			}
			PutColumnBuffer(o.Keys)
			return nil
		}
		var err error
		if bow {
			err = idx.StreamBagOfWords([]byte(pattern), ParserDefault, BM25, filter, true, emit, 0)
		} else {
			err = idx.StreamQuery([]byte(pattern), boolean, ParserDefault, BM25, filter, true, emit)
		}
		require.NoError(t, err)
		return got
	}
	for _, q := range []struct {
		pattern      string
		boolean, bow bool
	}{{"red green", false, false}, {"fox", false, false}, {"red cat sun", true, false}, {"dog blue", false, true}} {
		want := run(1, q.pattern, q.boolean, q.bow)
		require.NotEmpty(t, want, q.pattern)
		for pk, r := range want {
			require.Equal(t, pk%10, r.include, "pk %d", pk)
			require.GreaterOrEqual(t, r.include, int64(4), "pk %d fails the filter", pk)
		}
		for _, threads := range []int{2, 4, 8} {
			require.Equal(t, want, run(threads, q.pattern, q.boolean, q.bow), "%s threads=%d", q.pattern, threads)
		}
	}
}

// TestVisitPhraseUntilStopsTheWalk: once stop returns true, the phrase walk visits no
// further document, on the build-side single-term path, the single-cursor path and the
// multi-cursor path.
func TestVisitPhraseUntilStopsTheWalk(t *testing.T) {
	b := NewBuilder("stop", int32(types.T_int64))
	for i := 0; i < 200; i++ {
		feed(t, b, int64(i), "red", "green", "red", "green")
	}
	built, err := b.Finish()
	require.NoError(t, err)
	b = NewBuilder("stop", int32(types.T_int64))
	for i := 0; i < 200; i++ {
		feed(t, b, int64(i), "red", "green", "red", "green")
	}
	loaded := loadedSeg(t, b)
	for _, tc := range []struct {
		name  string
		seg   *Segment
		slots string
	}{
		{"build-side term", built, "red"},
		{"loaded term", loaded, "red"},
		{"loaded phrase", loaded, "red green"},
		{"build-side phrase", built, "red green"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slots, err := phraseSlots(tc.slots, ParserDefault)
			require.NoError(t, err)
			all := 0
			tc.seg.visitPhrase(slots, func(int64, int) { all++ })
			require.Equal(t, 200, all)
			visits, stopped := 0, false
			tc.seg.visitPhraseUntil(slots, func() bool { return stopped }, func(int64, int) {
				visits++
				stopped = true
			})
			require.Equal(t, 1, visits, "the walk continued after stop")
		})
	}
}

// TestStreamSegmentsReturnsWorkerBuffers: when one worker stops with a Go runtime error,
// the batch buffers the other workers still hold go back to the pool.
func TestStreamSegmentsReturnsWorkerBuffers(t *testing.T) {
	for _, tc := range []struct {
		name        string
		workers     int
		interrupted bool
	}{
		{name: "complete", workers: 2},
		{name: "serial", workers: 1, interrupted: true},
		{name: "interrupted", workers: 2, interrupted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := buildStreamIndex(t)
			idx := NewIndex(base.segments[:2], nil)
			seen := make(chan *streamSink, 1)
			second := make(chan struct{})
			_, emit := collectStream(t)
			var raised any
			func() {
				defer func() { raised = recover() }()
				_ = idx.streamSegments(newStreamSink(idx, false, nil, emit), tc.workers, func(s *streamSink, si int) {
					if si == 1 {
						s.pushPk(idx.segments[si], 0, 1)
						seen <- s
						close(second)
						return
					}
					if tc.workers > 1 {
						<-second
					}
					if tc.interrupted {
						panic("worker failed")
					}
				})
			}()
			if tc.interrupted {
				require.NotNil(t, raised)
			} else {
				require.Nil(t, raised)
			}
			held := 0
			close(seen)
			for s := range seen {
				if s.keys != nil {
					held++
					PutColumnBuffer(s.keys)
					s.keys = nil
				}
			}
			require.Zero(t, held, "worker buffers were not returned")
		})
	}
}
