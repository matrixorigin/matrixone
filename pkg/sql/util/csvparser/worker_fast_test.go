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
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func cloneWorkerFields(row []Field) []Field {
	out := append([]Field(nil), row...)
	for i := range out {
		out[i].Val = strings.Clone(out[i].Val)
	}
	return out
}

func compareWorkerReads(t testing.TB, data []byte, cfg CSVConfig, size int64, short int) {
	t.Helper()
	reader := func() io.Reader {
		r := io.Reader(bytes.NewReader(data))
		if short > 0 {
			r = &boundaryShortReader{r: r, step: short}
		}
		return r
	}
	full, err := NewCSVParser(&cfg, reader(), size, cfg.Header)
	require.NoError(t, err)
	fast, err := NewCSVParser(&cfg, reader(), size, cfg.Header)
	require.NoError(t, err)
	fast.SetWorkerFastPath(true)
	var a, b []Field
	for i := 0; i <= len(data)+1; i++ {
		var ea, eb error
		a, ea = full.Read(a)
		want := cloneWorkerFields(a)
		b, eb = fast.Read(b)
		require.Equal(t, ea == nil, eb == nil, "input=%q cfg=%+v block=%d", data, cfg, size)
		require.Equal(t, errors.Is(ea, io.EOF), errors.Is(eb, io.EOF), "input=%q", data)
		require.Equal(t, IsSyntaxError(ea), IsSyntaxError(eb), "input=%q", data)
		if ea != nil {
			if IsSyntaxError(ea) {
				require.Equal(t, ea, eb, "input=%q", data)
			}
			return
		}
		require.Equal(t, want, cloneWorkerFields(b), "row=%d input=%q cfg=%+v block=%d", i, data, cfg, size)
		require.Equal(t, full.Pos(), fast.Pos(), "input=%q", data)
		require.Equal(t, full.RecordLine(), fast.RecordLine(), "input=%q", data)
		require.Equal(t, full.lineNo, fast.lineNo, "input=%q", data)
	}
	t.Fatal("read failed to terminate")
}

func workerConfig(variant int) CSVConfig {
	c := boundaryConfig("\\")
	switch variant {
	case 1:
		c.FieldsEscapedBy = ""
	case 2:
		c.Null = []string{"", "NULL", "x", `\N`}
	case 3:
		c.NotNull = true
	case 4:
		c.QuotedNullIsText = true
	case 5:
		c.TrimLastSep = true
	case 6:
		c.FieldsTerminatedBy = "||"
	case 7:
		c.Comment = "#"
	case 8:
		c.LinesStartingBy = "row:"
	case 9:
		c.Header = true
	case 10:
		c.FieldsEscapedBy = "!"
		c.Null = []string{"!N"}
	case 11:
		c.AllowEmptyLine = true
	case 12:
		c.SkipWhitespaceRecords = true
	case 13:
		c.UnescapedQuote = false
	}
	return c
}

func TestWorkerFastDifferential(t *testing.T) {
	seeds := append(append([]string{}, boundarySeeds...), "a,b,,\nNULL,\\N,\\\\N,\"NULL\",\"\\N\"\n", "#comment\na,b\nrow:c,d\n", "a,b\n\"c\nd\",e\nx,y\nq,r\r\nlast,end", "x||NULL||||z\n")
	for variant := 0; variant < 14; variant++ {
		for _, s := range seeds {
			for _, size := range []int64{1, 2, 7, 64 * 1024} {
				compareWorkerReads(t, []byte(s), workerConfig(variant), size, 1+variant%3)
			}
		}
	}
	rng := rand.New(rand.NewSource(3172703))
	alphabet := []byte("ab,\"\\\n\r NULL")
	for i := 0; i < 10000; i++ {
		data := make([]byte, rng.Intn(96))
		for j := range data {
			data[j] = alphabet[rng.Intn(len(alphabet))]
		}
		compareWorkerReads(t, data, workerConfig(i%6), int64(1+i%19), 1+i%5)
	}
}

func TestWorkerFastAdmissionResetAndErrors(t *testing.T) {
	cfg := boundaryConfig("\\")
	p, err := NewCSVParser(&cfg, strings.NewReader("\nhello,,NULL,world\n"), 64, false)
	require.NoError(t, err)
	p.SetWorkerFastPath(true)
	row, err := p.Read(nil)
	require.NoError(t, err)
	require.True(t, p.workerPlain)
	require.Nil(t, p.recordBuffer, "ordinary row must avoid materialization scratch")
	require.Equal(t, []Field{{Val: "hello"}, {Val: ""}, {Val: "NULL", IsNull: true}, {Val: "world"}}, row)
	require.Equal(t, int64(2), p.RecordLine())
	p.Reset(strings.NewReader("\ufeffnext,\\N\n"))
	require.True(t, p.workerFast)
	row, err = p.Read(row)
	require.NoError(t, err)
	require.Equal(t, []Field{{Val: "next"}, {Val: `\N`, IsNull: true}}, row)
	p.SetWorkerFastPath(false)
	require.False(t, p.workerPlain)
	for variant := 5; variant < 14; variant++ {
		cfg := workerConfig(variant)
		p, err := NewCSVParser(&cfg, strings.NewReader(""), 64, cfg.Header)
		require.NoError(t, err)
		p.SetWorkerFastPath(true)
		require.False(t, p.workerPlain, "variant=%d", variant)
	}
	sentinel := errors.New("source failed")
	for _, s := range []string{"", "a,b\n", "plain", `"quoted`, "\\"} {
		p, err := NewCSVParser(&cfg, io.MultiReader(strings.NewReader(s), boundaryFailReader{sentinel}), 1, false)
		require.NoError(t, err)
		p.SetWorkerFastPath(true)
		for {
			_, err = p.Read(nil)
			if err != nil {
				break
			}
		}
		require.ErrorIs(t, err, sentinel)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg.Context = ctx
	p, err = NewCSVParser(&cfg, strings.NewReader("a,b\n"), 64, false)
	require.NoError(t, err)
	p.SetWorkerFastPath(true)
	_, err = p.Read(nil)
	require.ErrorIs(t, err, context.Canceled)
}

func FuzzWorkerFastRead(f *testing.F) {
	for _, s := range boundarySeeds {
		f.Add([]byte(s), uint8(0))
	}
	f.Fuzz(func(t *testing.T, data []byte, v uint8) {
		if len(data) > 4096 {
			t.Skip()
		}
		compareWorkerReads(t, data, workerConfig(int(v)%14), int64(1+v%23), 1+int(v%7))
	})
}

// Bounded ordinary-row sample from the same benchmark file, plus a quoted and
// escaped control that must retain the authoritative parser path.
func BenchmarkWorkerCSVRead(b *testing.B) {
	path := os.Getenv("MO_LOCAL_CSV_FRAME_FILE")
	if path == "" {
		b.Skip("set MO_LOCAL_CSV_FRAME_FILE")
	}
	f, err := os.Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 8<<20))
	if err != nil {
		b.Fatal(err)
	}
	end := bytes.LastIndexByte(data, '\n')
	if end < 0 {
		b.Fatal("no complete row")
	}
	data = data[:end+1]
	quoted := bytes.Repeat([]byte("\"a\\nb\"|\"x\"\"y\"|NULL|\\N|last\n"), 16384)
	for _, fixture := range []struct {
		name string
		data []byte
	}{{"file-prefix", data}, {"quoted-escape", quoted}} {
		for _, fast := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/fast=%v", fixture.name, fast), func(b *testing.B) {
				cfg := boundaryConfig("\\")
				cfg.FieldsTerminatedBy = "|"
				p, err := NewCSVParser(&cfg, bytes.NewReader(nil), ReadBlockSize, false)
				if err != nil {
					b.Fatal(err)
				}
				p.SetWorkerFastPath(fast)
				var row []Field
				var expectedRows, expectedBytes int64
				// Independent legacy oracle before timing.
				oracle, err := NewCSVParser(&cfg, bytes.NewReader(fixture.data), ReadBlockSize, false)
				if err != nil {
					b.Fatal(err)
				}
				for {
					r, e := oracle.Read(row)
					row = r
					if e == io.EOF {
						break
					}
					if e != nil {
						b.Fatal(e)
					}
					expectedRows++
					for _, v := range r {
						expectedBytes += int64(len(v.Val))
						if v.IsNull {
							expectedBytes++
						}
					}
				}
				b.ReportAllocs()
				b.SetBytes(int64(len(fixture.data)))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					p.Reset(bytes.NewReader(fixture.data))
					var rows, checksum int64
					for {
						r, e := p.Read(row)
						row = r
						if e == io.EOF {
							break
						}
						if e != nil {
							b.Fatal(e)
						}
						rows++
						for _, v := range r {
							checksum += int64(len(v.Val))
							if v.IsNull {
								checksum++
							}
						}
					}
					if rows != expectedRows || checksum != expectedBytes {
						b.Fatal("decoded checksum mismatch")
					}
				}
			})
		}
	}
}

func TestBoundedWorkerRecordWeightAndStorage(t *testing.T) {
	require.LessOrEqual(t, reflect.TypeFor[Field]().Size(), uintptr(32))
	require.LessOrEqual(t, reflect.TypeFor[int]().Size(), uintptr(8))
	for _, input := range []string{"a,b\n", ",,,\n", "\"ab\",c\n", "a\\nb,c\n", "ab,c\r\n"} {
		for limit := int64(1); limit <= int64(len(input)+1); limit++ {
			cfg := CSVConfig{FieldsTerminatedBy: ",", FieldsEnclosedBy: "\"", FieldsEscapedBy: "\\", LinesTerminatedBy: "\n", UnescapedQuote: true, MaxRecordSize: limit}
			serial, err := NewCSVParser(&cfg, strings.NewReader(input), 4, false)
			require.NoError(t, err)
			worker, err := NewCSVParser(&cfg, strings.NewReader(""), 4, false)
			require.NoError(t, err)
			worker.SetWorkerFastPath(true)
			require.NoError(t, worker.ResetBoundedChunk([]byte(input), len(input)))
			want, wantErr := serial.Read(nil)
			got, gotErr := worker.Read(nil)
			if wantErr != nil {
				require.Error(t, gotErr)
			} else {
				require.NoError(t, gotErr)
				require.Equal(t, want, got)
			}
			require.LessOrEqual(t, cap(worker.recordBuffer), len(input)+1)
			require.LessOrEqual(t, cap(worker.fieldIndexes), len(input)+1)
			require.LessOrEqual(t, cap(worker.fieldIsQuoted), len(input)+1)
		}
	}
	input := strings.Repeat(",", (1<<20)-2) + "x\n"
	cfg := CSVConfig{FieldsTerminatedBy: ",", FieldsEnclosedBy: "\"", LinesTerminatedBy: "\n", UnescapedQuote: true}
	worker, err := NewCSVParser(&cfg, strings.NewReader(""), ReadBlockSize, false)
	require.NoError(t, err)
	worker.SetWorkerFastPath(true)
	require.NoError(t, worker.ResetBoundedChunk([]byte(input), len(input)))
	row, err := worker.Read(nil)
	require.NoError(t, err)
	require.Len(t, row, len(input)-1)
	require.Equal(t, "x", row[len(row)-1].Val)
	require.LessOrEqual(t, cap(row), len(input)+1)
}

func TestResetBoundedChunkRejectsInvalidInput(t *testing.T) {
	cfg := boundaryConfig("\\")
	parser, err := NewCSVParser(&cfg, strings.NewReader(""), 4, false)
	require.NoError(t, err)
	chunk := []byte("a,b\n")

	require.True(t, moerr.IsMoErrCode(parser.ResetBoundedChunk(chunk, 0), moerr.ErrInternal))
	require.True(t, moerr.IsMoErrCode(parser.ResetBoundedChunk(chunk, len(chunk)-1), moerr.ErrInternal))
	require.NoError(t, parser.ResetBoundedChunk(chunk, len(chunk)))
	require.True(t, moerr.IsMoErrCode(parser.ResetBoundedChunk(nil, len(chunk)+1), moerr.ErrInternal))

	fields, err := parser.Read(nil)
	require.NoError(t, err)
	require.Len(t, fields, 2)
	require.Equal(t, "a", fields[0].Val)
	require.Equal(t, "b", fields[1].Val)
}

func TestBoundedWorkerResetClearsHiddenFieldReferences(t *testing.T) {
	cfg := boundaryConfig("\\")
	p, err := NewCSVParser(&cfg, strings.NewReader(""), 4, false)
	require.NoError(t, err)
	p.SetWorkerFastPath(true)
	input := []byte("a\\tb,c\\td,e\\tf\nx\n")
	require.NoError(t, p.ResetBoundedChunk(input, 128))
	p.LastRow, err = p.Read(p.LastRow)
	require.NoError(t, err)
	require.Len(t, p.LastRow, 3)
	p.LastRow, err = p.Read(p.LastRow)
	require.NoError(t, err)
	require.Len(t, p.LastRow, 1)
	backing := p.LastRow[:cap(p.LastRow)]
	require.NoError(t, p.ResetBoundedChunk([]byte("new\n"), 128))
	for _, field := range backing {
		require.Equal(t, Field{}, field)
	}
}
