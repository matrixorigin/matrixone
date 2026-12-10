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
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// TestConcurrentSearchQuery is the concurrency contract behind Fulltext2Search /
// VectorIndexCache: a single loaded Index is shared (RW-locked) across concurrent
// queries, so SearchQuery must be pure-read — no mutation of segments, the FST, the
// loaded posting slices, or the liveness maps. It builds a loaded (serialized ->
// deserialized, i.e. FST + materialized `loaded` path) Index and hammers it from
// many goroutines with NL-phrase, boolean, and prefix queries at once, asserting
// every goroutine gets the SAME result as a single-threaded baseline. Run under
// -race, a shared write on the query path trips the detector.
func TestConcurrentSearchQuery(t *testing.T) {
	// A loaded multi-segment Index (base + a tail delta) so liveness/global-stats and
	// both the FST get() and the prefix Iterator() paths are exercised concurrently.
	bb := NewBuilder("base", int32(types.T_int64))
	feed(t, bb, int64(0), "quick", "brown", "fox")
	feed(t, bb, int64(1), "quick", "brown", "dog")
	feed(t, bb, int64(2), "lazy", "fox", "sleeps")
	base := loadedSeg(t, bb)
	base.Recency = 0

	tb := NewBuilder("tail", int32(types.T_int64))
	feed(t, tb, int64(3), "brown", "bear", "lazy")
	feed(t, tb, int64(4), "quick", "quick", "fox")
	tail := loadedSeg(t, tb)
	tail.Recency = 1

	segments := []*Segment{base, tail}
	for i := int64(5); len(segments) < 8; i++ {
		b := NewBuilder(fmt.Sprintf("tail-%d", i), int32(types.T_int64))
		feed(t, b, i, "quick", "brown", "fox")
		segments = append(segments, loadedSeg(t, b))
	}
	serial := NewIndex(segments, nil)
	serial.threadsSearch = 1
	parallel := *serial
	parallel.threadsSearch = 8

	type query struct {
		pattern string
		boolean bool
	}
	queries := []query{
		{"quick brown fox", false}, // NL exact phrase (FST get)
		{`+"quick brown"`, true},   // Boolean required exact phrase
		{`"quick brown"`, true},    // Boolean optional exact phrase
		{"fox", false},             // single term
		{"+quick +fox", true},      // boolean AND
		{"+quick -fox", true},      // boolean AND-NOT
		{"quic*", true},            // boolean prefix (FST Iterator)
		{"lazy", false},            // term hitting both segments
	}

	baseline := make([]map[any]uint32, len(queries))
	for i, q := range queries {
		res, err := serial.SearchQuery([]byte(q.pattern), q.boolean, ParserDefault, BM25, 100, nil)
		require.NoError(t, err, "baseline %q", q.pattern)
		m := make(map[any]uint32, len(res))
		for _, r := range res {
			m[r.Pk] = math.Float32bits(r.Score)
		}
		baseline[i] = m
	}

	const goroutines, iters = 24, 200
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				q := queries[it%len(queries)]
				res, err := parallel.SearchQuery([]byte(q.pattern), q.boolean, ParserDefault, BM25, 100, nil)
				if err != nil {
					errCh <- fmt.Errorf("query %q: %w", q.pattern, err)
					return
				}
				want := baseline[it%len(queries)]
				if len(res) != len(want) {
					errCh <- fmt.Errorf("query %q: got %d hits, want %d", q.pattern, len(res), len(want))
					return
				}
				for _, r := range res {
					if bits, ok := want[r.Pk]; !ok || bits != math.Float32bits(r.Score) {
						errCh <- fmt.Errorf("query %q: unexpected pk or score %v %g", q.pattern, r.Pk, r.Score)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
