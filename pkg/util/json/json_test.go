// Copyright 2022 Matrix Origin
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

// These tests state the contract every backend keeps; run them with each
// backend's build tag.

package json

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type v struct {
	X int `json:"x"`
}

func TestMustMarshal(t *testing.T) {
	assert.Equal(t, `{"x":1}`, string(MustMarshal(&v{X: 1})))
}

var prettyV = `{
  "x": 1
}
`

func TestMustPretty(t *testing.T) {
	assert.Equal(t, prettyV, string(Pretty(&v{X: 1})))
}

func TestUnmarshal(t *testing.T) {
	var v any
	var va []any

	s := `["a", "b", "c"]`
	MustUnmarshal([]byte(s), &v)
	assert.Equal(t, []any{"a", "b", "c"}, v)

	MustUnmarshal([]byte(s), &va)
	assert.Equal(t, []any{"a", "b", "c"}, va)

	s2 := `"a"`
	MustUnmarshal([]byte(s2), &v)
	assert.Equal(t, "a", v)

	assert.Panics(t, func() { MustUnmarshal([]byte(s2), &va) })
	assert.Error(t, Unmarshal([]byte(`{"x":1} x`), &v))
	assert.Error(t, Unmarshal([]byte(`{"x":1`), &v))
}

func TestMarshalMatchesEncodingJSON(t *testing.T) {
	out, err := Marshal(map[string]any{"b": "<&>", "a": []int{1, 2}, "c": nil})
	require.NoError(t, err)
	assert.Equal(t, `{"a":[1,2],"b":"\u003c\u0026\u003e","c":null}`, string(out))

	out, err = MarshalIndent(&v{X: 1}, "", "  ")
	require.NoError(t, err)
	assert.Equal(t, "{\n  \"x\": 1\n}", string(out))

	var n struct {
		N Number          `json:"n"`
		R RawMessage      `json:"r"`
		M map[string]bool `json:"m"`
	}
	require.NoError(t, Unmarshal([]byte(`{"n":1.50,"r":{"a" : [1]},"m":{"t":true}}`), &n))
	assert.Equal(t, Number("1.50"), n.N)
	assert.Equal(t, `{"a" : [1]}`, string(n.R))
	assert.Equal(t, map[string]bool{"t": true}, n.M)

	var buf bytes.Buffer
	require.NoError(t, Compact(&buf, []byte(`{ "a" : [ 1 , 2 ] }`)))
	assert.Equal(t, `{"a":[1,2]}`, buf.String())
	buf.Reset()
	require.NoError(t, Indent(&buf, []byte(`{"a":1}`), "", " "))
	assert.Equal(t, "{\n \"a\": 1\n}", buf.String())
}

func TestValid(t *testing.T) {
	for _, s := range []string{`{}`, ` [1, "a", null, true, {"b": -0.5e3}] `, `"\u00e9"`, `0`} {
		assert.True(t, Valid([]byte(s)), s)
	}
	for _, s := range []string{``, `{`, `[1,]`, `{"a" 1}`, `01`, `1.`, `"\x"`, `{} {}`, `nul`, "\"\x01\""} {
		assert.False(t, Valid([]byte(s)), s)
	}
}

func TestMaxDepth(t *testing.T) {
	nest := func(n int) []byte {
		return []byte(` ` + strings.Repeat(`[{"a":`, n/2) + strings.Repeat("[", n%2) + `"]}"` +
			strings.Repeat("]", n%2) + strings.Repeat("}]", n/2))
	}
	ok := nest(MaxDepth)
	assert.True(t, Valid(ok))
	var x any
	require.NoError(t, Unmarshal(ok, &x))
	require.NoError(t, UnmarshalStrict(ok, &x))
	require.NoError(t, NewDecoder(bytes.NewReader(ok)).Decode(&x))

	// Too deep, and far too deep to recurse into: an error, not a crash.
	for _, n := range []int{MaxDepth + 1, 1_000_000} {
		deep := nest(n)
		assert.False(t, Valid(deep), n)
		assert.Error(t, Unmarshal(deep, &x), n)
		assert.Error(t, UnmarshalStrict(deep, &x), n)
		assert.Error(t, NewDecoder(bytes.NewReader(deep)).Decode(&x), n)
		var r recorder
		assert.Error(t, Walk(deep, &r), n)
	}
}

func TestUnmarshalStrict(t *testing.T) {
	var x v
	require.NoError(t, UnmarshalStrict([]byte(` {"x":2} `), &x))
	assert.Equal(t, 2, x.X)
	assert.Error(t, UnmarshalStrict([]byte(`{"x":1,"y":2}`), &x))
	assert.Error(t, UnmarshalStrict([]byte(`{"x":1} {}`), &x))
	assert.Error(t, UnmarshalStrict([]byte(`{"x":1`), &x))
}

func TestGet(t *testing.T) {
	doc := []byte(`{"s":"a\"b","n":42,"ns":"-7","f":1.5,"b":true,"z":null,"o":{"x":1},"a":[1]}`)
	get := func(key string) Value {
		val, err := Get(doc, key)
		require.NoError(t, err, key)
		return val
	}

	s, err := get("s").StrictString()
	require.NoError(t, err)
	assert.Equal(t, `a"b`, s)
	_, err = get("n").StrictString()
	assert.Error(t, err)

	for key, want := range map[string]string{"s": `a"b`, "n": "42", "f": "1.5", "b": "true", "z": "null"} {
		s, err := get(key).String()
		require.NoError(t, err, key)
		assert.Equal(t, want, s, key)
	}
	_, err = get("o").String()
	assert.Error(t, err)

	i, err := get("n").Int64()
	require.NoError(t, err)
	assert.Equal(t, int64(42), i)
	i, err = get("ns").Int64()
	require.NoError(t, err)
	assert.Equal(t, int64(-7), i)
	_, err = get("f").Int64()
	assert.Error(t, err)
	assert.Equal(t, `{"x":1}`, get("o").Raw())

	_, err = Get(doc, "missing")
	assert.True(t, errors.Is(err, ErrNotExist))
	_, err = Get([]byte(`null`), "s")
	assert.True(t, errors.Is(err, ErrNotExist))
	_, err = Get([]byte(`[1]`), "s")
	assert.Error(t, err)
	assert.False(t, errors.Is(err, ErrNotExist))
	_, err = Get([]byte(`{"s":`), "s")
	assert.Error(t, err)

	// The last of repeated keys; the whole text is checked; only top-level keys
	// match, escaped or not; an object or array value is its text.
	val, err := Get([]byte(`{"k":1, "k" : 2}`), "k")
	require.NoError(t, err)
	assert.Equal(t, "2", val.Raw())
	_, err = Get([]byte(`{"k":1, "x":tru}`), "k")
	assert.Error(t, err)
	_, err = Get([]byte(`{"k":1} {}`), "k")
	assert.Error(t, err)
	_, err = Get([]byte(`{"o":{"k":1}, "a":[{"k":2}]}`), "k")
	assert.True(t, errors.Is(err, ErrNotExist))
	val, err = Get([]byte(`{"\u006b":"v"}`), "k")
	require.NoError(t, err)
	assert.Equal(t, `"v"`, val.Raw())
	val, err = Get([]byte(`{"o" :	{"k": [1, {"z":null}]} , "n":0}`), "o")
	require.NoError(t, err)
	assert.Equal(t, `{"k": [1, {"z":null}]}`, val.Raw())
	val, err = Get([]byte(`{"a":[1,2]}`), "a")
	require.NoError(t, err)
	assert.Equal(t, `[1,2]`, val.Raw())
	for _, s := range []string{`"s"`, `1`, `true`, ``, `nul`} {
		_, err = Get([]byte(s), "s")
		assert.Error(t, err, s)
		assert.False(t, errors.Is(err, ErrNotExist), s)
	}
}

type recorder struct {
	events []string
	stopAt int
}

func (r *recorder) add(e string) error {
	r.events = append(r.events, e)
	if len(r.events) == r.stopAt {
		return errStop
	}
	return nil
}

var errStop = errors.New("stop")

func (r *recorder) OnNull() error              { return r.add("null") }
func (r *recorder) OnBool(b bool) error        { return r.add(fmt.Sprint(b)) }
func (r *recorder) OnString(s string) error    { return r.add("s:" + s) }
func (r *recorder) OnNumber(n Number) error    { return r.add("n:" + string(n)) }
func (r *recorder) OnObjectBegin() error       { return r.add("{") }
func (r *recorder) OnObjectKey(k string) error { return r.add("k:" + k) }
func (r *recorder) OnObjectEnd() error         { return r.add("}") }
func (r *recorder) OnArrayBegin() error        { return r.add("[") }
func (r *recorder) OnArrayEnd() error          { return r.add("]") }

func TestWalk(t *testing.T) {
	r := &recorder{}
	require.NoError(t, Walk([]byte(` {"a":[1,-2.50e3,"x\ny",true,false,null,{}],"b\u00e9":{"c":[]}} `), r))
	assert.Equal(t, []string{"{", "k:a", "[", "n:1", "n:-2.50e3", "s:x\ny", "true", "false", "null", "{", "}", "]",
		"k:bé", "{", "k:c", "[", "]", "}", "}"}, r.events)

	r = &recorder{}
	assert.Error(t, Walk([]byte(`{"a":[1,]}`), r))
	assert.Empty(t, r.events)

	r = &recorder{stopAt: 3}
	assert.Equal(t, errStop, Walk([]byte(`[1,2,3]`), r))
	assert.Len(t, r.events, 3)
}

type token struct {
	delim byte
	kind  Kind
	key   bool
	depth int
	text  string
}

func tokens(t *testing.T, s string) ([]token, error) {
	tz := NewTokenizer([]byte(s))
	var out []token
	for tz.Next() {
		tok := token{delim: tz.Delim(), kind: tz.Kind(), key: tz.IsKey(), depth: tz.Depth()}
		switch tok.kind {
		case KindString:
			tok.text = string(tz.String())
		case KindNum, KindNull:
			tok.text = string(tz.Raw())
		case KindBool:
			tok.text = fmt.Sprint(tz.Bool())
		}
		out = append(out, tok)
		require.Less(t, len(out), 100)
	}
	return out, tz.Err()
}

func TestTokenizer(t *testing.T) {
	got, err := tokens(t, ` {"a" : [1, "x\"y"], "b":{"c":true}, "d":null} `)
	require.NoError(t, err)
	assert.Equal(t, []token{
		{delim: '{', kind: KindObject},
		{kind: KindString, key: true, depth: 1, text: "a"},
		{delim: '[', kind: KindArray, depth: 1},
		{kind: KindNum, depth: 2, text: "1"},
		{kind: KindString, depth: 2, text: `x"y`},
		{delim: ']', depth: 1},
		{kind: KindString, key: true, depth: 1, text: "b"},
		{delim: '{', kind: KindObject, depth: 1},
		{kind: KindString, key: true, depth: 2, text: "c"},
		{kind: KindBool, depth: 2, text: "true"},
		{delim: '}', depth: 1},
		{kind: KindString, key: true, depth: 1, text: "d"},
		{kind: KindNull, depth: 1, text: "null"},
		{delim: '}'},
	}, got)

	// Invalid UTF-8 reads as U+FFFD for each bad byte, as encoding/json does.
	got, err = tokens(t, "[\"a\xff\xfeb\", \"\\u00e9\xc3\"]")
	require.NoError(t, err)
	assert.Equal(t, "a\ufffd\ufffdb", got[1].text)
	assert.Equal(t, "é\ufffd", got[2].text)
	var std []string
	require.NoError(t, Unmarshal([]byte("[\"a\xff\xfeb\", \"\\u00e9\xc3\"]"), &std))
	assert.Equal(t, []string{got[1].text, got[2].text}, std)

	got, err = tokens(t, `-1.5e-3`)
	require.NoError(t, err)
	assert.Equal(t, []token{{kind: KindNum, text: "-1.5e-3"}}, got)

	// A text that ends inside its value.
	for _, s := range []string{``, `[`, `{"a":`, `{"a"`, `[1,`, `"abc`} {
		_, err := tokens(t, s)
		assert.Equal(t, io.ErrUnexpectedEOF, err, s)
	}
	// Any invalid text is an error by the time Next returns false.
	for _, s := range []string{`[01]`, `{"a":-}`, `{"a":1.}`, `{"a":1e+}`, `{"a":"\u012G"}`, `{"a":"\h"}`, "[\"\x01\"]", `[nul]`, `[tru]`} {
		_, err := tokens(t, s)
		assert.Error(t, err, s)
	}
	// A wrong token sequence.
	for _, s := range []string{`[1 2]`, `{"a" 1}`, `{"a":1 "b":2}`, `{1:2}`, `[1,]`, `{"a":1,}`, `{} {}`, `]`,
		`[}`, `{]`, `{"a":}`, `[:]`, `,`, `1 2`} {
		_, err := tokens(t, s)
		assert.Error(t, err, s)
		assert.NotEqual(t, io.ErrUnexpectedEOF, err, s)
	}

	tz := NewTokenizer([]byte(`[1]`))
	require.True(t, tz.Next())
	assert.Equal(t, 2, tz.Remaining())
	tz.Reset([]byte(`true`))
	require.True(t, tz.Next())
	assert.True(t, tz.Bool())
	assert.False(t, tz.Next())
	assert.NoError(t, tz.Err())
}

func TestDecoderStream(t *testing.T) {
	const in = ` {"x":1} [2, 3] "s" 4 true null {"x":5}`
	for name, r := range map[string]func() io.Reader{
		"whole":   func() io.Reader { return strings.NewReader(in) },
		"onebyte": func() io.Reader { return iotest.OneByteReader(strings.NewReader(in)) },
	} {
		d := NewDecoder(r())
		var got []any
		for {
			var x any
			err := d.Decode(&x)
			if err == io.EOF {
				break
			}
			require.NoError(t, err, name)
			got = append(got, x)
		}
		assert.Equal(t, []any{map[string]any{"x": 1.0}, []any{2.0, 3.0}, "s", 4.0, true, nil, map[string]any{"x": 5.0}}, got, name)
		assert.Equal(t, int64(len(in)), d.InputOffset(), name)
	}

	d := NewDecoder(iotest.OneByteReader(strings.NewReader(`{"x":1} {"x"`)))
	var x v
	require.NoError(t, d.Decode(&x))
	assert.Equal(t, io.ErrUnexpectedEOF, d.Decode(&x))

	d = NewDecoder(strings.NewReader(`{"x":1} {"x":1,"y":2}`))
	d.DisallowUnknownFields()
	require.NoError(t, d.Decode(&x))
	assert.Error(t, d.Decode(&x))

	d = NewDecoder(strings.NewReader(`{"n":12345678901234567890} rest`))
	d.UseNumber()
	var m map[string]any
	require.NoError(t, d.Decode(&m))
	assert.Equal(t, Number("12345678901234567890"), m["n"])
	rest, _ := io.ReadAll(d.Buffered())
	assert.Equal(t, " rest", string(rest))
	assert.Error(t, d.Decode(&m))
}

func TestDecoderToken(t *testing.T) {
	const in = `{"rows":[{"x":1},{"x":2}],"n":1.5,"t":[true,null,"s"]}`
	d := NewDecoder(iotest.OneByteReader(strings.NewReader(in)))
	d.UseNumber()
	var got []any
	next := func() Token {
		tok, err := d.Token()
		require.NoError(t, err)
		got = append(got, tok)
		return tok
	}
	assert.Equal(t, Delim('{'), next())
	assert.Equal(t, "rows", next())
	assert.Equal(t, Delim('['), next())
	var xs []int
	for d.More() {
		var x v
		require.NoError(t, d.Decode(&x))
		xs = append(xs, x.X)
	}
	assert.Equal(t, []int{1, 2}, xs)
	assert.Equal(t, Delim(']'), next())
	for len(got) < 13 {
		next()
	}
	assert.Equal(t, []any{Delim('{'), "rows", Delim('['), Delim(']'),
		"n", Number("1.5"), "t", Delim('['), true, nil, "s", Delim(']'), Delim('}')}, got)
	_, err := d.Token()
	assert.Equal(t, io.EOF, err)

	for _, s := range []string{`[1 2]`, `{"a" 1}`, `{"a":1,]`, `[,1]`} {
		d := NewDecoder(strings.NewReader(s))
		var err error
		for i := 0; i < 10 && err == nil; i++ {
			_, err = d.Token()
		}
		assert.Error(t, err, s)
		assert.NotEqual(t, io.EOF, err, s)
	}
}

func TestEncoder(t *testing.T) {
	var buf bytes.Buffer
	e := NewEncoder(&buf)
	require.NoError(t, e.Encode(map[string]string{"a": "<"}))
	e.SetEscapeHTML(false)
	require.NoError(t, e.Encode(map[string]string{"a": "<"}))
	e.SetIndent("", " ")
	require.NoError(t, e.Encode(&v{X: 1}))
	assert.Equal(t, "{\"a\":\"\\u003c\"}\n{\"a\":\"<\"}\n{\n \"x\": 1\n}\n", buf.String())
}

func TestRunJQOnString(t *testing.T) {
	res, err := RunJQOnString(`.x`, `{"x":1}`)
	assert.NoError(t, err)
	assert.Equal(t, 1.0, res)

	res, err = RunJQOnString(`.[]`, `[1,2]`)
	assert.NoError(t, err)
	assert.Equal(t, []any{1.0, 2.0}, res)

	_, err = RunJQOnString(`.x`, `{"x":`)
	assert.Error(t, err)
}

type benchRow struct {
	ID    int64             `json:"id"`
	Name  string            `json:"name"`
	Score float64           `json:"score"`
	Tags  []string          `json:"tags"`
	Attrs map[string]string `json:"attrs"`
}

var benchDoc = func() []byte {
	rows := make([]benchRow, 200)
	for i := range rows {
		rows[i] = benchRow{ID: int64(i), Name: fmt.Sprintf("row \"%d\"", i), Score: float64(i) / 7,
			Tags: []string{"a", "b", "c"}, Attrs: map[string]string{"k": "v", "é": "ü"}}
	}
	return MustMarshal(rows)
}()

func BenchmarkMarshal(b *testing.B) {
	var rows []benchRow
	MustUnmarshal(benchDoc, &rows)
	b.SetBytes(int64(len(benchDoc)))
	for b.Loop() {
		if _, err := Marshal(rows); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUnmarshal(b *testing.B) {
	b.SetBytes(int64(len(benchDoc)))
	for b.Loop() {
		var rows []benchRow
		if err := Unmarshal(benchDoc, &rows); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUnmarshalAny(b *testing.B) {
	b.SetBytes(int64(len(benchDoc)))
	for b.Loop() {
		var x any
		if err := Unmarshal(benchDoc, &x); err != nil {
			b.Fatal(err)
		}
	}
}

// benchDeep is 1000 nested arrays, where a decoder that rescans each level
// goes quadratic.
var benchDeep = []byte(strings.Repeat("[", 1000) + "1" + strings.Repeat("]", 1000))

func BenchmarkUnmarshalDeep(b *testing.B) {
	b.SetBytes(int64(len(benchDeep)))
	for b.Loop() {
		var x any
		if err := Unmarshal(benchDeep, &x); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValid(b *testing.B) {
	b.SetBytes(int64(len(benchDoc)))
	for b.Loop() {
		if !Valid(benchDoc) {
			b.Fatal("invalid")
		}
	}
}

func BenchmarkTokenizer(b *testing.B) {
	b.SetBytes(int64(len(benchDoc)))
	tz := NewTokenizer(nil)
	for b.Loop() {
		tz.Reset(benchDoc)
		for tz.Next() {
		}
		if tz.Err() != nil {
			b.Fatal(tz.Err())
		}
	}
}

// benchParams is like the index algo params Get reads.
var benchParams = []byte(`{"lists":"100","op_type":"vector_l2_ops","quantization":"","included_columns":"a,b,c",` +
	`"async":"true","auto_update":"false","day":"7","hour":"3","kmeans_train_percent":"10","version":"2"}`)

func BenchmarkGet(b *testing.B) {
	b.SetBytes(int64(len(benchParams)))
	for b.Loop() {
		v, err := Get(benchParams, "version")
		if err != nil {
			b.Fatal(err)
		}
		if s, _ := v.StrictString(); s != "2" {
			b.Fatal(s)
		}
	}
}

type countVisitor struct{ n int }

func (c *countVisitor) OnNull() error            { c.n++; return nil }
func (c *countVisitor) OnBool(bool) error        { c.n++; return nil }
func (c *countVisitor) OnString(string) error    { c.n++; return nil }
func (c *countVisitor) OnNumber(Number) error    { c.n++; return nil }
func (c *countVisitor) OnObjectBegin() error     { c.n++; return nil }
func (c *countVisitor) OnObjectKey(string) error { c.n++; return nil }
func (c *countVisitor) OnObjectEnd() error       { c.n++; return nil }
func (c *countVisitor) OnArrayBegin() error      { c.n++; return nil }
func (c *countVisitor) OnArrayEnd() error        { c.n++; return nil }

func BenchmarkWalk(b *testing.B) {
	b.SetBytes(int64(len(benchDoc)))
	for b.Loop() {
		var c countVisitor
		if err := Walk(benchDoc, &c); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecoderStream(b *testing.B) {
	var rows []benchRow
	MustUnmarshal(benchDoc, &rows)
	var lines bytes.Buffer
	e := NewEncoder(&lines)
	for _, r := range rows {
		if err := e.Encode(r); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(int64(lines.Len()))
	for b.Loop() {
		d := NewDecoder(bytes.NewReader(lines.Bytes()))
		for {
			var r benchRow
			if err := d.Decode(&r); err == io.EOF {
				break
			} else if err != nil {
				b.Fatal(err)
			}
		}
	}
}
