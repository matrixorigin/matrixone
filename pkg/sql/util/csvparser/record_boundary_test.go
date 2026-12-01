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

package csvparser

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func boundaryConfig(escape string) CSVConfig {
	return CSVConfig{FieldsTerminatedBy: ",", FieldsEnclosedBy: "\"", FieldsEscapedBy: escape, LinesTerminatedBy: "\n", UnescapedQuote: true, Null: []string{`\N`}}
}

type boundaryShortReader struct {
	r     io.Reader
	step  int
	calls int
}

func (r *boundaryShortReader) Read(p []byte) (int, error) {
	r.calls++
	n := 1 + (r.calls % r.step)
	return r.r.Read(p[:min(n, len(p))])
}

// Compare every successful raw boundary and terminal error class, not just the
// count. The full parser is the independent semantic oracle for this prototype.
func compareBoundaryScans(t testing.TB, data []byte, escape string, blockSize int64, short int) {
	t.Helper()
	cfg := boundaryConfig(escape)
	makeReader := func() io.Reader {
		r := io.Reader(bytes.NewReader(data))
		if short > 0 {
			r = &boundaryShortReader{r: r, step: short}
		}
		return r
	}
	full, err := NewCSVParser(&cfg, makeReader(), blockSize, false)
	require.NoError(t, err)
	light, err := NewCSVParser(&cfg, makeReader(), blockSize, false)
	require.NoError(t, err)
	require.True(t, light.SupportsBoundaryScan())
	for i := 0; i <= len(data)+1; i++ {
		want, got := full.ScanRecord(), light.ScanRecordBoundary()
		if want != nil || got != nil {
			require.Equal(t, want == nil, got == nil, "input=%q escape=%q block=%d", data, escape, blockSize)
			require.Equal(t, errors.Is(want, io.EOF), errors.Is(got, io.EOF), "input=%q", data)
			require.Equal(t, IsSyntaxError(want), IsSyntaxError(got), "input=%q", data)
			if IsSyntaxError(want) {
				require.Equal(t, want, got, "input=%q", data)
			}
			if want == io.EOF {
				require.Equal(t, full.Pos(), light.Pos(), "EOF input=%q", data)
			}
			return
		}
		require.Equal(t, full.Pos(), light.Pos(), "record=%d input=%q escape=%q block=%d", i, data, escape, blockSize)
	}
	t.Fatal("scanner failed to terminate")
}

var boundarySeeds = []string{
	"", "\n\n", "\r\n\r\n", "\r", "\r\r\n", " \n\t\n", "a,b,\nlast,end", ",\n,", ",\r\n", "a\r,b\n",
	"\"\"\n", "\"a\"", "\"a\"\"b\",c\n", "a\"b,c\n", " \"x\ny\",z\n", "\"a\"x\ny\",z\n",
	"\"a\"\r,other\n", "\"a\"\r", "\"a\"\rtext\n", "\"a\"\r\"\n", "\"a\"\r\\n",
	"x\\\ny,z\n", "x\\,y,z\n", "\"x\\\"y\",z\n", "x\\\r\ny,z\n", "x\\\\,y\n",
	"\\N,NULL,\"NULL\",\"\\N\"\n", "\\", "\"\\", "\"unterminated", "\"a\"\"", "\"a\"\n\"b",
	"\ufeff\"a\",b\n\ufeff\"c\",d\n", "\ufeff\n", "\xff\xfea,b\n", "\xef\xbb", "\n\r\n\"x\nq\",r\r\nlast",
}

func TestRecordBoundaryDifferential(t *testing.T) {
	for _, escape := range []string{"\\", ""} {
		for _, data := range boundarySeeds {
			for _, size := range []int64{1, 2, 7, 64 * 1024} {
				for _, short := range []int{0, 1, 2, 7} {
					compareBoundaryScans(t, []byte(data), escape, size, short)
				}
			}
		}
	}
	// Deterministic small grammar stress includes malformed records, unlike a
	// generator that emits only valid quoted fields and misses permissive grammar.
	rng := rand.New(rand.NewSource(31727))
	alphabet := []byte("ab,\"\\\n\r ")
	for i := 0; i < 10000; i++ {
		data := make([]byte, rng.Intn(96))
		for j := range data {
			data[j] = alphabet[rng.Intn(len(alphabet))]
		}
		escape := "\\"
		if i%2 == 0 {
			escape = ""
		}
		compareBoundaryScans(t, data, escape, int64(1+i%7), 1+i%5)
	}
}

func TestRecordBoundaryAdmission(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*CSVConfig)
	}{
		{"multi separator", func(c *CSVConfig) { c.FieldsTerminatedBy = "||" }},
		{"nonascii separator", func(c *CSVConfig) { c.FieldsTerminatedBy = "分" }},
		{"collision quote", func(c *CSVConfig) { c.FieldsTerminatedBy = "\"" }},
		{"collision escape", func(c *CSVConfig) { c.FieldsTerminatedBy = "\\" }},
		{"nondefault quote", func(c *CSVConfig) { c.FieldsEnclosedBy = "'" }},
		{"custom escape", func(c *CSVConfig) { c.FieldsEscapedBy = "!" }},
		{"custom lines", func(c *CSVConfig) { c.LinesTerminatedBy = "@@" }},
		{"implicit lines", func(c *CSVConfig) { c.LinesTerminatedBy = "" }},
		{"prefix", func(c *CSVConfig) { c.LinesStartingBy = "row:" }},
		{"comments", func(c *CSVConfig) { c.Comment = "#" }},
		{"empty records", func(c *CSVConfig) { c.AllowEmptyLine = true }},
		{"whitespace", func(c *CSVConfig) { c.SkipWhitespaceRecords = true }},
		{"strict quote", func(c *CSVConfig) { c.UnescapedQuote = false }},
		{"header", func(c *CSVConfig) { c.Header = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := boundaryConfig("\\")
			tc.change(&cfg)
			// Some colliding configurations are rejected by the authoritative parser
			// constructor. They cannot reach the lightweight admission boundary.
			p, err := NewCSVParser(&cfg, strings.NewReader(""), 64, false)
			if err == nil {
				require.False(t, p.SupportsBoundaryScan())
			}
		})
	}
	cfg := boundaryConfig("")
	cfg.LinesTerminatedBy = "\r\n"
	p, err := NewCSVParser(&cfg, strings.NewReader(""), 64, false)
	require.NoError(t, err)
	require.True(t, p.SupportsBoundaryScan())
	p, err = NewCSVParser(&cfg, strings.NewReader(""), 64, true)
	require.NoError(t, err)
	require.False(t, p.SupportsBoundaryScan())
}

type boundaryFailReader struct{ err error }

func (r boundaryFailReader) Read([]byte) (int, error) { return 0, r.err }
func TestRecordBoundaryReaderError(t *testing.T) {
	sentinel := errors.New("input failed")
	cfg := boundaryConfig("\\")
	for _, prefix := range []string{"", "abc,", `"quoted`, "\\"} {
		p, err := NewCSVParser(&cfg, io.MultiReader(strings.NewReader(prefix), boundaryFailReader{sentinel}), 1, false)
		require.NoError(t, err)
		require.ErrorIs(t, p.ScanRecordBoundary(), sentinel)
	}
}

func FuzzRecordBoundary(f *testing.F) {
	for _, s := range boundarySeeds {
		f.Add([]byte(s), uint8(1))
	}
	f.Fuzz(func(t *testing.T, data []byte, variant uint8) {
		if len(data) > 4096 {
			t.Skip()
		}
		escape := "\\"
		if variant&1 == 0 {
			escape = ""
		}
		compareBoundaryScans(t, data, escape, int64(1+variant%11), 1+int(variant%7))
	})
}

// Reset starts a new stream, so ordinary full parsing must still build fields
// and physical-line metadata after the boundary-only stream is discarded.
func TestRecordBoundaryResetToRead(t *testing.T) {
	cfg := boundaryConfig("\\")
	p, err := NewCSVParser(&cfg, strings.NewReader("a,b\n"), 64, false)
	require.NoError(t, err)
	require.NoError(t, p.ScanRecordBoundary())
	input := "\ufeff\"a\nb\",c\n"
	p.Reset(strings.NewReader(input))
	fresh, err := NewCSVParser(&cfg, strings.NewReader(input), 64, false)
	require.NoError(t, err)
	want, err := fresh.Read(nil)
	require.NoError(t, err)
	got, err := p.Read(nil)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, fresh.Pos(), p.Pos())
	require.Equal(t, fresh.lineNo, p.lineNo)
	require.Equal(t, fresh.recordStartLine, p.recordStartLine)
}
