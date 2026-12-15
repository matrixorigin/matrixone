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
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
)

// BenchmarkQueryMemory measures time and allocation per query while one dimension
// varies at a time: documents per segment, segment count, k and workers.
// Term frequencies are fixed fractions of each segment: hi in every doc, mid in 10%,
// lo in 1%; "mid lo" is also an adjacent phrase in 1% of docs.

type benchShape struct {
	docsPerSeg int
	segments   int
}

var (
	benchIdxMu sync.Mutex
	benchIdx   = map[benchShape]*Index{}
)

func benchIndex(b *testing.B, sh benchShape) *Index {
	benchIdxMu.Lock()
	defer benchIdxMu.Unlock()
	if idx, ok := benchIdx[sh]; ok {
		return idx
	}
	segs := make([]*Segment, sh.segments)
	for s := range segs {
		r := rand.New(rand.NewPCG(uint64(s), 1))
		bd := NewBuilder(fmt.Sprintf("b%d", s), int32(types.T_int64))
		for d := 0; d < sh.docsPerSeg; d++ {
			pk := int64(s*sh.docsPerSeg + d)
			words := []string{"hi"}
			if d%10 == 0 {
				words = append(words, "mid")
			}
			if d%100 == 0 {
				words = append(words, "mid", "lo")
			}
			for range 12 {
				words = append(words, fmt.Sprintf("f%d", r.IntN(5000)))
			}
			words = append(words, fmt.Sprintf("pf%03d", r.IntN(100)))
			pos := int32(0)
			for _, w := range words {
				if err := bd.Add(w, pos, pk); err != nil {
					b.Fatal(err)
				}
				pos += int32(len(w)) + 1
			}
		}
		seg, err := bd.Finish()
		if err != nil {
			b.Fatal(err)
		}
		blob, err := seg.Serialize()
		if err != nil {
			b.Fatal(err)
		}
		loaded, err := Deserialize(seg.Id, bytes.NewReader(blob))
		if err != nil {
			b.Fatal(err)
		}
		loaded.Recency = int64(s + 1)
		segs[s] = loaded
	}
	idx := NewIndex(segs, nil)
	benchIdx[sh] = idx
	return idx
}

type benchQuery struct {
	name    string
	pattern string
	boolean bool
	stream  bool
}

var benchQueries = []benchQuery{
	{"or", "mid lo", true, false},
	{"and", "+mid +lo", true, false},
	{"adjust", "+mid ~lo", true, false},
	{"prefix", "+mid pf0*", true, false},
	{"phrase", "mid lo", false, false},
	{"stream_or", "mid lo", true, true},
	{"stream_phrase", "mid lo", false, true},
}

func BenchmarkQueryMemory(b *testing.B) {
	type dim struct {
		shape   benchShape
		k       int
		workers int
	}
	dims := make([]dim, 0, 7)
	for _, d := range []int{2000, 20000, 200000} { // documents per segment
		dims = append(dims, dim{benchShape{d, 1}, 10, 1})
	}
	for _, s := range []int{16, 128} { // segment count
		dims = append(dims, dim{benchShape{2000, s}, 10, 1})
	}
	dims = append(dims,
		dim{benchShape{2000, 128}, 1000, 1}, // k
		dim{benchShape{2000, 128}, 10, 8},   // workers
	)
	for _, d := range dims {
		for _, q := range benchQueries {
			if q.stream && d.k != 10 {
				continue
			}
			name := fmt.Sprintf("%s/docs=%d/segs=%d/k=%d/w=%d", q.name, d.shape.docsPerSeg, d.shape.segments, d.k, d.workers)
			b.Run(name, func(b *testing.B) {
				idx := benchIndex(b, d.shape)
				idx.threadsSearch = d.workers
				emit := func(o *vectorindex.SearchOutput) error {
					PutColumnBuffer(o.Keys)
					return nil
				}
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					var err error
					if q.stream {
						err = idx.StreamQuery([]byte(q.pattern), q.boolean, ParserDefault, BM25, nil, false, emit)
					} else {
						_, err = idx.SearchQuery([]byte(q.pattern), q.boolean, ParserDefault, BM25, d.k, nil)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkLoadIndex measures resolving liveness and global statistics over loaded
// segments, with 1% of the pks deleted.
func BenchmarkLoadIndex(b *testing.B) {
	for _, sh := range []benchShape{{2000, 128}, {200000, 1}} {
		b.Run(fmt.Sprintf("docs=%d/segs=%d", sh.docsPerSeg, sh.segments), func(b *testing.B) {
			segs := benchIndex(b, sh).segments
			deletes := map[any]int64{}
			for pk := int64(0); pk < int64(sh.docsPerSeg*sh.segments); pk += 100 {
				deletes[pk] = int64(sh.segments + 1)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				NewIndex(segs, deletes)
			}
		})
	}
}
