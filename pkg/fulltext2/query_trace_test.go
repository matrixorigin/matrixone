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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func TestQueryTracePaths(t *testing.T) {
	s := loadedSearch(t)
	defer s.Destroy()
	for _, tc := range []struct {
		pattern, path   string
		boolean, stream bool
	}{
		{"quick brown", "phrase", false, false},
		{"quick fox", "wand", true, false},
		{"+quick +brown", "conjunction", true, false},
		{"qui*", "dense", true, false},
		{"+quick -fox", "daat", true, false},
		{"quick fox", "stream_disjunction", true, true},
		{"quick brown", "stream_phrase", false, true},
		{"+quick -fox", "stream_daat", true, true},
	} {
		t.Run(tc.path, func(t *testing.T) {
			rt := vectorindex.RuntimeConfig{Limit: 1000}
			idx := s.queryIndex(rt)
			idx.startTrace(rt, 1000)
			tr := idx.trace
			if tc.stream {
				require.NoError(t, idx.StreamQuery([]byte(tc.pattern), tc.boolean, ParserDefault, BM25, nil, false, func(out *vectorindex.SearchOutput) error {
					PutColumnBuffer(out.Keys)
					return nil
				}))
			} else {
				query := func(index *Index) []Result {
					got, err := index.SearchQuery([]byte(tc.pattern), tc.boolean, ParserDefault, BM25, 1000, nil)
					require.NoError(t, err)
					require.NotEmpty(t, got)
					return got
				}
				require.Equal(t, query(s.idx), query(idx))
			}
			require.Equal(t, tc.path, tr.searchPath)
			require.Equal(t, 1000, tr.limit)
			require.Nil(t, tr.baseJoinRows)
			require.Positive(t, tr.docs.Load())
			if tc.pattern == "qui*" {
				require.Positive(t, tr.prefix.Load())
				require.Equal(t, "daat_ineligible", tr.fallback)
			}
			if tc.pattern == "quick brown" {
				require.Positive(t, tr.positions.Load())
			}
			require.Nil(t, s.idx.segments[0].trace)
		})
	}
}

func TestQueryTraceIsolation(t *testing.T) {
	const waitTimeout = 5 * time.Second

	s := loadedSearch(t)
	workerDone := make(chan struct{})
	workerErr := make(chan error, 1)
	var workerStarted, workerJoined bool
	// Cleanup owns bounded worker join before destroying shared segment storage.
	t.Cleanup(func() {
		if workerStarted && !workerJoined {
			select {
			case <-workerDone:
				workerJoined = true
			case <-time.After(waitTimeout):
				t.Errorf("background query worker did not exit during cleanup")
			}
		}
		if !workerStarted || workerJoined {
			s.Destroy()
		}
	})

	tail := NewBuilder("tail", s.idx.segments[0].PkType)
	feed(t, tail, int64(4), "quick", "fox")
	s.idx = NewIndex([]*Segment{s.idx.segments[0], loadedSeg(t, tail)}, nil)
	rt := vectorindex.RuntimeConfig{NThreads: 2}
	a, b := s.queryIndex(rt), s.queryIndex(rt)
	a.startTrace(rt, 0)
	b.startTrace(rt, 0)

	workerStarted = true
	go func() {
		defer close(workerDone)
		_, err := a.SearchQuery([]byte("fox"), true, ParserDefault, BM25, 2, nil)
		workerErr <- err
	}()
	_, errB := b.SearchQuery([]byte("qui*"), true, ParserDefault, TfIdf, 2, nil)
	var errA error
	select {
	case <-workerDone:
		workerJoined = true
		errA = <-workerErr
	case <-time.After(waitTimeout):
		t.Fatal("background query did not finish before timeout")
	}
	require.NoError(t, errB)
	require.NoError(t, errA)
	require.Zero(t, a.trace.prefix.Load())
	require.Equal(t, int64(2), b.trace.prefix.Load())
	require.Equal(t, 2, a.trace.segments)
	require.Equal(t, int64(3), a.trace.docs.Load())
	require.Nil(t, s.idx.segments[0].trace)
	require.Nil(t, s.idx.segments[1].trace)
}

func TestQueryTraceSkip(t *testing.T) {
	s := loadedSearch(t)
	defer s.Destroy()
	rt := vectorindex.RuntimeConfig{RequestedIncludeColumns: []string{"tag"}}
	idx := s.queryIndex(rt)
	idx.startTrace(rt, 42)
	require.Zero(t, idx.trace.limit)
	require.Zero(t, *idx.trace.baseJoinRows)
	src := idx.segments[0].sourceOf(makeLiveDFPostings(4*BlockSize, true))
	it := newWandIterBuf(src, nil)
	defer releaseWandIters([]*wandIter{it})
	it.skipTo(3 * BlockSize)
	require.Equal(t, int64(2), idx.trace.skipped.Load())
	require.Equal(t, int64(2*BlockSize), idx.trace.docs.Load())
}
