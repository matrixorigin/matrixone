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

// Parsing benchmarks over generated corpora, to compare pkg/util/json
// backends (run with each backend's build tag). The text is written here, not
// by the backend under test, so every backend parses the same bytes.

package bytejson

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"strconv"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// corpusRunes mixes ASCII with characters that need escaping or are multi-byte.
var corpusRunes = []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789     _-./:" +
	"éüñ中文字😀\"\\\n\t")

func corpusString(r *rand.Rand, n int) string {
	b := make([]rune, n)
	for i := range b {
		if r.Intn(8) == 0 {
			b[i] = corpusRunes[r.Intn(len(corpusRunes))]
		} else {
			b[i] = corpusRunes[r.Intn(62)]
		}
	}
	return string(b)
}

// corpusAppendString writes s as a JSON string.
func corpusAppendString(b []byte, s string) []byte {
	b = append(b, '"')
	for _, c := range []byte(s) {
		switch {
		case c == '"' || c == '\\':
			b = append(b, '\\', c)
		case c == '\n':
			b = append(b, '\\', 'n')
		case c == '\t':
			b = append(b, '\\', 't')
		case c < 0x20:
			b = fmt.Appendf(b, `\u%04x`, c)
		default:
			b = append(b, c)
		}
	}
	return append(b, '"')
}

// appendSmallDoc writes an object like a JSON column value, 150 to 600 bytes.
func appendSmallDoc(b []byte, r *rand.Rand, id int) []byte {
	b = append(b, `{"id":`...)
	b = strconv.AppendInt(b, int64(id), 10)
	b = append(b, `,"name":`...)
	b = corpusAppendString(b, corpusString(r, 5+r.Intn(20)))
	b = append(b, `,"active":`...)
	b = strconv.AppendBool(b, r.Intn(2) == 0)
	b = append(b, `,"score":`...)
	b = strconv.AppendFloat(b, r.NormFloat64()*1000, 'g', -1, 64)
	b = append(b, `,"tags":[`...)
	for i := range r.Intn(6) {
		if i > 0 {
			b = append(b, ',')
		}
		b = corpusAppendString(b, corpusString(r, 3+r.Intn(10)))
	}
	b = append(b, `],"address":{"city":`...)
	b = corpusAppendString(b, corpusString(r, 4+r.Intn(12)))
	b = append(b, `,"zip":`...)
	b = strconv.AppendInt(b, int64(10000+r.Intn(89999)), 10)
	b = append(b, `,"geo":[`...)
	b = strconv.AppendFloat(b, r.Float64()*180-90, 'f', 6, 64)
	b = append(b, ',')
	b = strconv.AppendFloat(b, r.Float64()*360-180, 'f', 6, 64)
	b = append(b, `]}`...)
	if r.Intn(3) == 0 {
		b = append(b, `,"note":null`...)
	}
	if r.Intn(2) == 0 {
		b = append(b, `,"bio":`...)
		b = corpusAppendString(b, corpusString(r, 20+r.Intn(200)))
	}
	return append(b, '}')
}

func bigArray(r *rand.Rand, size int, elem func([]byte) []byte) []byte {
	b := []byte{'['}
	for len(b) < size {
		if len(b) > 1 {
			b = append(b, ',')
		}
		b = elem(b)
	}
	return append(b, ']')
}

type corpus struct {
	name string
	docs [][]byte
	size int
}

var corpora = sync.OnceValue(func() []corpus {
	r := rand.New(rand.NewSource(1))
	small := corpus{name: "small10k"}
	for i := range 10000 {
		small.docs = append(small.docs, appendSmallDoc(nil, r, i))
	}
	id := 0
	objects := func(b []byte) []byte { id++; return appendSmallDoc(b, r, id) }
	numbers := func(b []byte) []byte {
		b = append(b, '[')
		for i := range 128 {
			if i > 0 {
				b = append(b, ',')
			}
			b = strconv.AppendFloat(b, float64(float32(r.NormFloat64())), 'g', -1, 32)
		}
		return append(b, ']')
	}
	text := func(b []byte) []byte { return corpusAppendString(b, corpusString(r, 100+r.Intn(2000))) }
	cs := []corpus{
		small,
		{name: "objects1MB", docs: [][]byte{bigArray(r, 1<<20, objects)}},
		{name: "objects10MB", docs: [][]byte{bigArray(r, 10<<20, objects)}},
		{name: "numbers1MB", docs: [][]byte{bigArray(r, 1<<20, numbers)}},
		{name: "text1MB", docs: [][]byte{bigArray(r, 1<<20, text)}},
	}
	for i := range cs {
		for _, d := range cs[i].docs {
			cs[i].size += len(d)
		}
	}
	return cs
})

func BenchmarkCorpus(b *testing.B) {
	for _, c := range corpora() {
		b.Run(c.name+"/ParseByteJson", func(b *testing.B) {
			b.SetBytes(int64(c.size))
			for b.Loop() {
				for _, d := range c.docs {
					if _, err := ParseFromByteSlice(d); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
		b.Run(c.name+"/UnmarshalAny", func(b *testing.B) {
			b.SetBytes(int64(c.size))
			for b.Loop() {
				for _, d := range c.docs {
					var x any
					if err := json.Unmarshal(d, &x); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
		b.Run(c.name+"/Valid", func(b *testing.B) {
			b.SetBytes(int64(c.size))
			for b.Loop() {
				for _, d := range c.docs {
					if !json.Valid(d) {
						b.Fatal("invalid")
					}
				}
			}
		})
		b.Run(c.name+"/Tokenize", func(b *testing.B) {
			b.SetBytes(int64(c.size))
			tz := json.NewTokenizer(nil)
			for b.Loop() {
				for _, d := range c.docs {
					tz.Reset(d)
					for tz.Next() {
					}
					if tz.Err() != nil {
						b.Fatal(tz.Err())
					}
				}
			}
		})
	}
}

// jsonlCorpus is 20000 lines, each a JSON array of 3 to 30 strings.
var jsonlCorpus = sync.OnceValues(func() ([]byte, [][]byte) {
	r := rand.New(rand.NewSource(2))
	var all []byte
	lines := make([][]byte, 0, 20000)
	n := 0
	for range 20000 {
		start := len(all)
		all = append(all, '[')
		for i := range 3 + r.Intn(28) {
			if i > 0 {
				all = append(all, ',')
			}
			all = corpusAppendString(all, corpusString(r, r.Intn(40)))
			n++
		}
		all = append(all, ']')
		lines = append(lines, all[start:len(all):len(all)])
		all = append(all, '\n')
	}
	jsonlStrings = n
	return all, lines
})

var jsonlStrings int

func BenchmarkJSONLStringArrays(b *testing.B) {
	jsonlCorpus, jsonlLines := jsonlCorpus()
	b.Run("UnmarshalLine", func(b *testing.B) {
		b.SetBytes(int64(len(jsonlCorpus)))
		for b.Loop() {
			n := 0
			for _, line := range jsonlLines {
				var row []string
				if err := json.Unmarshal(line, &row); err != nil {
					b.Fatal(err)
				}
				n += len(row)
			}
			if n != jsonlStrings {
				b.Fatal(n, jsonlStrings)
			}
		}
	})
	b.Run("DecoderStream", func(b *testing.B) {
		b.SetBytes(int64(len(jsonlCorpus)))
		for b.Loop() {
			d := json.NewDecoder(bytes.NewReader(jsonlCorpus))
			n := 0
			for {
				var row []string
				if err := d.Decode(&row); err == io.EOF {
					break
				} else if err != nil {
					b.Fatal(err)
				}
				n += len(row)
			}
			if n != jsonlStrings {
				b.Fatal(n, jsonlStrings)
			}
		}
	})
	b.Run("TokenizerLine", func(b *testing.B) {
		b.SetBytes(int64(len(jsonlCorpus)))
		tz := json.NewTokenizer(nil)
		var row []string
		for b.Loop() {
			n := 0
			for _, line := range jsonlLines {
				row = row[:0]
				tz.Reset(line)
				for tz.Next() {
					if tz.Kind() == json.KindString {
						row = append(row, string(tz.String()))
					}
				}
				if tz.Err() != nil {
					b.Fatal(tz.Err())
				}
				n += len(row)
			}
			if n != jsonlStrings {
				b.Fatal(n, jsonlStrings)
			}
		}
	})
}
