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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func BenchmarkBooleanConjunctiveLoaded(b *testing.B) {
	bb := NewBuilder("and-bench", int32(types.T_int64))
	for i := 0; i < 50000; i++ {
		words := []string{"alpha"}
		if i%2 == 0 {
			words = append(words, "beta", "beta")
		}
		if i%10 == 0 {
			words = append(words, "gamma", "gamma", "gamma")
		}
		if i%97 == 0 {
			words = append(words, "delta")
		}
		pos := int32(0)
		for _, word := range words {
			if err := bb.Add(word, pos, int64(i)); err != nil {
				b.Fatal(err)
			}
			pos += int32(len(word) + 1)
		}
	}
	seg, err := bb.Finish()
	if err != nil {
		b.Fatal(err)
	}
	blob, err := seg.Serialize()
	if err != nil {
		b.Fatal(err)
	}
	loaded, err := Deserialize("and-bench", bytes.NewReader(blob))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = loaded.dict.Close() })
	idx := NewIndex([]*Segment{loaded}, nil)
	for _, tc := range []struct{ name, pattern string }{
		{"must", "+alpha +beta +gamma"},
		{"mixed", "+alpha +beta gamma"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			pattern := []byte(tc.pattern)
			search := func() {
				hits, err := idx.SearchQuery(pattern, true, ParserDefault, BM25, 10, nil)
				if err != nil || len(hits) != 10 {
					b.Errorf("got %d hits, err=%v", len(hits), err)
				}
			}
			search()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					search()
				}
			})
		})
	}
}
