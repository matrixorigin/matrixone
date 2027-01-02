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

package table_function

import (
	"bufio"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var jsonlColTypes = map[string]types.T{
	plan2.ParseJsonlTypeBool:      types.T_bool,
	plan2.ParseJsonlTypeInt32:     types.T_int32,
	plan2.ParseJsonlTypeInt64:     types.T_int64,
	plan2.ParseJsonlTypeFloat32:   types.T_float32,
	plan2.ParseJsonlTypeFloat64:   types.T_float64,
	plan2.ParseJsonlTypeString:    types.T_varchar,
	plan2.ParseJsonlTypeTimestamp: types.T_timestamp,
}

// parseJsonlArg is parse_jsonl_data(data) with the columns cols ("name:type")
// in format, returning attrs, which default to every column.
func parseJsonlArg(t testing.TB, format string, cols []string, attrs []string, data string) *TableFunction {
	opts := plan2.ParseJsonlOptions{Format: format}
	for _, c := range cols {
		name, typ, _ := strings.Cut(c, ":")
		opts.Cols = append(opts.Cols, plan2.ParseJsonlOptionsCol{Name: name, Type: typ})
	}
	if attrs == nil {
		for _, c := range opts.Cols {
			attrs = append(attrs, c.Name)
		}
	}
	var rets []*plan.ColDef
	for _, a := range attrs {
		for _, c := range opts.Cols {
			if c.Name == a {
				typ := jsonlColTypes[c.Type]
				rets = append(rets, &plan.ColDef{Name: a, Typ: plan.Type{Id: int32(typ), Width: 65535}})
			}
		}
	}
	params, err := json.Marshal(opts)
	require.NoError(t, err)
	return &TableFunction{
		Attrs:    attrs,
		Rets:     rets,
		Args:     []*plan.Expr{constStrExpr(data)},
		Params:   params,
		FuncName: "parse_jsonl_data",
		IsSingle: true,
	}
}

// runParseJsonl returns the rows parse_jsonl produces, each value formatted
// by its vector, "null" for NULL.
func runParseJsonl(t testing.TB, proc *process.Process, arg *TableFunction) ([][]string, error) {
	retSchema := make([]types.Type, len(arg.Rets))
	for i := range arg.Rets {
		typ := arg.Rets[i].Typ
		retSchema[i] = types.New(types.T(typ.Id), typ.Width, typ.Scale)
	}
	arg.ctr.retSchema = retSchema
	st, err := parseJsonlDataPrepare(proc, arg)
	if err != nil {
		return nil, err
	}
	defer st.free(arg, proc, false, nil)
	for i := range arg.ctr.executorsForArgs {
		arg.ctr.argVecs[i], err = arg.ctr.executorsForArgs[i].Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
	}
	defer func() {
		for _, e := range arg.ctr.executorsForArgs {
			e.Free()
		}
	}()
	if err = st.start(arg, proc, 0, nil); err != nil {
		return nil, err
	}
	var rows [][]string
	for {
		res, err := st.call(arg, proc)
		if err != nil {
			return rows, err
		}
		if res.Status == vm.ExecStop || res.Batch == nil {
			return rows, nil
		}
		bat := res.Batch
		for r := range bat.RowCount() {
			row := make([]string, len(bat.Vecs))
			for c, vec := range bat.Vecs {
				row[c] = jsonlCell(vec, r)
			}
			rows = append(rows, row)
		}
	}
}

func jsonlCell(vec *vector.Vector, r int) string {
	if vec.IsNull(uint64(r)) {
		return "null"
	}
	switch vec.GetType().Oid {
	case types.T_bool:
		return fmt.Sprint(vector.GetFixedAtNoTypeCheck[bool](vec, r))
	case types.T_int32:
		return fmt.Sprint(vector.GetFixedAtNoTypeCheck[int32](vec, r))
	case types.T_int64:
		return fmt.Sprint(vector.GetFixedAtNoTypeCheck[int64](vec, r))
	case types.T_float32:
		return fmt.Sprint(vector.GetFixedAtNoTypeCheck[float32](vec, r))
	case types.T_float64:
		return fmt.Sprint(vector.GetFixedAtNoTypeCheck[float64](vec, r))
	case types.T_timestamp:
		return fmt.Sprint(int64(vector.GetFixedAtNoTypeCheck[types.Timestamp](vec, r)))
	default:
		return vec.GetStringAt(r)
	}
}

func newJsonlProc(t testing.TB) *process.Process {
	return testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
}

func TestParseJsonlArray(t *testing.T) {
	proc := newJsonlProc(t)
	rows, err := runParseJsonl(t, proc, parseJsonlArg(t, plan2.ParseJsonlFormatArray,
		[]string{"a:int32", "b:int64", "c:float32", "d:float64", "e:bool"},
		nil, "[1, 2, 3, 4, true]\n[1.9,-2.9,0.5,1e300,false]\n  [null, 5]\n[]\n"))
	require.NoError(t, err)
	require.Equal(t, [][]string{
		{"1", "2", "3", "4", "true"},
		{"1", "-2", "0.5", "1e+300", "false"},
		{"null", "5", "null", "null", "null"},
		{"null", "null", "null", "null", "null"},
	}, rows)

	ts, err := types.ParseTimestamp(time.Local, "2020-12-30 11:22:33", 6)
	require.NoError(t, err)
	rows, err = runParseJsonl(t, proc, parseJsonlArg(t, plan2.ParseJsonlFormatArray,
		[]string{"t:timestamp"}, nil, `["2020-12-30 11:22:33"] [null]`))
	require.NoError(t, err)
	require.Equal(t, [][]string{{fmt.Sprint(int64(ts))}, {"null"}}, rows)
}

type jsonlTrackedReader struct {
	io.Reader
	closed bool
}

func (r *jsonlTrackedReader) Close() error {
	r.closed = true
	return nil
}

func TestParseJsonlNullSourceLifecycle(t *testing.T) {
	for _, fromData := range []bool{true, false} {
		for _, format := range []string{plan2.ParseJsonlFormatArray, plan2.ParseJsonlFormatObject, plan2.ParseJsonlFormatLine} {
			t.Run(fmt.Sprintf("data=%v/%s", fromData, format), func(t *testing.T) {
				proc := newJsonlProc(t)
				proc.Base.SessionInfo.Account = "sys"
				proc.Base.SessionInfo.Role = "moadmin"
				text := "[7]"
				if format == plan2.ParseJsonlFormatObject {
					text = `{"a":7}`
				}
				cols := []string{"a:int64"}
				if format == plan2.ParseJsonlFormatLine {
					cols = []string{"a:string"}
				}
				arg := parseJsonlArg(t, format, cols, nil, text)
				arg.ctr.retSchema = []types.Type{jsonlColTypes[strings.Split(cols[0], ":")[1]].ToType()}
				state, err := parseJsonlPrepare(fromData, proc, arg)
				require.NoError(t, err)
				st := state.(*parseJsonlState)
				defer st.free(arg, proc, false, nil)
				defer func() {
					for _, e := range arg.ctr.executorsForArgs {
						e.Free()
					}
				}()
				if !fromData {
					file := filepath.Join(t.TempDir(), "rows.jsonl")
					require.NoError(t, os.WriteFile(file, []byte(text), 0600))
					text = file
				}
				v := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
				defer v.Free(proc.Mp())
				for _, null := range []bool{true, false, true, false} {
					require.NoError(t, vector.AppendBytes(v, []byte(text), null, proc.Mp()))
				}
				arg.ctr.argVecs[0] = v
				for row := 0; row < 4; row++ {
					require.NoError(t, st.start(arg, proc, row, nil))
					result, err := st.call(arg, proc)
					require.NoError(t, err)
					if row%2 == 0 {
						require.Equal(t, vm.ExecStop, result.Status)
						require.Nil(t, result.Batch)
					} else {
						require.Equal(t, 1, result.Batch.RowCount())
						if format != plan2.ParseJsonlFormatLine {
							require.Equal(t, "7", jsonlCell(result.Batch.Vecs[0], 0))
						}
					}
				}
				// A new outer row and a reset must release the previous source.
				require.NoError(t, st.reader.Close())
				tracked := &jsonlTrackedReader{Reader: strings.NewReader("")}
				st.reader = tracked
				require.NoError(t, st.start(arg, proc, 0, nil))
				require.True(t, tracked.closed)
				constant, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(text), 4, proc.Mp())
				require.NoError(t, err)
				defer constant.Free(proc.Mp())
				arg.ctr.argVecs[0] = constant
				require.NoError(t, st.start(arg, proc, 3, nil))
				result, err := st.call(arg, proc)
				require.NoError(t, err)
				require.Equal(t, 1, result.Batch.RowCount())
				for _, typ := range []types.T{types.T_varchar, types.T_any} {
					null := vector.NewConstNull(typ.ToType(), 4, proc.Mp())
					arg.ctr.argVecs[0] = null
					require.NoError(t, st.start(arg, proc, 3, nil))
					result, err = st.call(arg, proc)
					require.NoError(t, err)
					require.Equal(t, vm.ExecStop, result.Status)
					require.Nil(t, result.Batch)
					null.Free(proc.Mp())
				}
				tracked = &jsonlTrackedReader{Reader: strings.NewReader("")}
				st.reader = tracked
				st.reset(arg, proc)
				require.True(t, tracked.closed)
			})
		}
	}
}

// A string column holds the value's JSON text as json.Marshal writes the
// decoded value; that is the oracle.
func TestParseJsonlStringColumn(t *testing.T) {
	values := []string{
		`"abc"`, `"a\"b\\c"`, `"<a & b>"`, `"tab\there\nnl"`, `"é中😀"`, `"é "`, `"😀"`, `""`,
		`1`, `-0`, `0`, `1.50`, `1e2`, `-1.25e-7`, `123456789012345`, `12345678901234567890`, `0.1`,
		`true`, `false`, `{"foo":2,"bar":"zoo"}`, `[1, "a", null, {"z":1,"a":[]}]`, `{}`, `[]`,
	}
	line := "[" + strings.Join(values, ",") + "]"
	cols := make([]string, 0, len(values))
	for i := range values {
		cols = append(cols, fmt.Sprintf("c%d:string", i))
	}
	rows, err := runParseJsonl(t, newJsonlProc(t), parseJsonlArg(t, plan2.ParseJsonlFormatArray, cols, nil, line))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	for i, v := range values {
		var x any
		require.NoError(t, json.Unmarshal([]byte(v), &x))
		want, err := json.Marshal(x)
		require.NoError(t, err)
		require.Equal(t, string(want), rows[0][i], v)
	}
}

func TestParseJsonlObject(t *testing.T) {
	rows, err := runParseJsonl(t, newJsonlProc(t), parseJsonlArg(t, plan2.ParseJsonlFormatObject,
		[]string{"x:int32", "y:float64", "z:string"}, nil,
		`{"x":1, "z":"zzz", "y":3.14}
{"x":2, "z":"zzz"}
{"x":3, "zzz":"z", "nested":{"z":"no"}, "arr":[{"x":9}]}
{"y":2.7183, "zzz":666}
{"x":1, "x":7, "z":{"b":1,"a":[2]}}
`))
	require.NoError(t, err)
	require.Equal(t, [][]string{
		{"1", "3.14", `"zzz"`},
		{"2", "null", `"zzz"`},
		{"3", "null", "null"},
		{"null", "2.7183", "null"},
		{"7", "null", `{"a":[2],"b":1}`},
	}, rows)
}

// The batch holds the requested columns in their order, whatever the length
// of a line.
func TestParseJsonlProjection(t *testing.T) {
	rows, err := runParseJsonl(t, newJsonlProc(t), parseJsonlArg(t, plan2.ParseJsonlFormatArray,
		[]string{"a:int64", "b:string", "c:int64"}, []string{"c", "a"}, "[1]\n[1, \"x\", 3]\n"))
	require.NoError(t, err)
	require.Equal(t, [][]string{{"null", "1"}, {"3", "1"}}, rows)
}

func TestParseJsonlErrors(t *testing.T) {
	for _, tc := range []struct {
		format string
		cols   []string
		data   string
		err    string
	}{
		{plan2.ParseJsonlFormatArray, []string{"a:bool", "b:int32"}, "[true, 1]\nfalse, 2\n", "not a JSON array"},
		{plan2.ParseJsonlFormatObject, []string{"a:bool"}, `{"a":true} [1]`, "not a JSON object"},
		{plan2.ParseJsonlFormatArray, []string{"a:bool"}, `[1]`, "invalid bool value"},
		{plan2.ParseJsonlFormatArray, []string{"a:bool"}, `[true, 1]`, "too many columns"},
		{plan2.ParseJsonlFormatArray, []string{"a:int32"}, `["1"]`, "invalid number value"},
		{plan2.ParseJsonlFormatArray, []string{"a:float64"}, `[1e400]`, "invalid number value"},
		{plan2.ParseJsonlFormatArray, []string{"a:int64"}, `[[1]]`, "invalid number value"},
		{plan2.ParseJsonlFormatArray, []string{"a:timestamp"}, `[20201230]`, "invalid string value"},
		{plan2.ParseJsonlFormatArray, []string{"a:timestamp"}, `["not a time"]`, ""},
		{plan2.ParseJsonlFormatArray, []string{"a:string"}, `["x"`, ""},
		{plan2.ParseJsonlFormatArray, []string{"a:string"}, `[1e400]`, ""},
	} {
		_, err := runParseJsonl(t, newJsonlProc(t), parseJsonlArg(t, tc.format, tc.cols, nil, tc.data))
		require.Error(t, err, tc.data)
		require.ErrorContains(t, err, tc.err, tc.data)
	}
}

// genJsonlStringArrays is lines of JSON arrays of 3 to ncols strings.
func genJsonlStringArrays(lines, ncols int) string {
	r := rand.New(rand.NewSource(1))
	var sb strings.Builder
	for range lines {
		sb.WriteByte('[')
		for i := range 3 + r.Intn(ncols-2) {
			if i > 0 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "%q", strings.Repeat(string(rune('a'+r.Intn(26))), r.Intn(30)))
		}
		sb.WriteString("]\n")
	}
	return sb.String()
}

func TestParseJsonlManyLines(t *testing.T) {
	const lines = 20000
	cols := make([]string, 30)
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d:string", i)
	}
	rows, err := runParseJsonl(t, newJsonlProc(t), parseJsonlArg(t, plan2.ParseJsonlFormatArray, cols, nil, genJsonlStringArrays(lines, 30)))
	require.NoError(t, err)
	require.Len(t, rows, lines)
}

func BenchmarkParseJsonl(b *testing.B) {
	strCols := make([]string, 30)
	for i := range strCols {
		strCols[i] = fmt.Sprintf("c%d:string", i)
	}
	strData := genJsonlStringArrays(20000, 30)

	r := rand.New(rand.NewSource(2))
	var typed strings.Builder
	for i := range 20000 {
		fmt.Fprintf(&typed, `[%d, %d, %g, %v, "name %d", "2020-12-30 11:22:%02d"]`+"\n",
			r.Int31(), r.Int63(), r.NormFloat64()*1e3, r.Intn(2) == 0, i, i%60)
	}
	typedCols := []string{"a:int32", "b:int64", "c:float64", "d:bool", "e:string", "f:timestamp"}

	var objects strings.Builder
	for i := range 20000 {
		fmt.Fprintf(&objects, `{"id": %d, "name": "user %d", "score": %g, "active": %v, "extra": {"k": [1, 2, 3]}}`+"\n",
			i, i, r.NormFloat64(), i%3 == 0)
	}
	objectCols := []string{"id:int64", "name:string", "score:float64", "active:bool"}

	for _, bc := range []struct {
		name, format string
		cols         []string
		data         string
	}{
		{"StringArrays", plan2.ParseJsonlFormatArray, strCols, strData},
		{"TypedArrays", plan2.ParseJsonlFormatArray, typedCols, typed.String()},
		{"Objects", plan2.ParseJsonlFormatObject, objectCols, objects.String()},
	} {
		b.Run(bc.name, func(b *testing.B) {
			proc := newJsonlProc(b)
			b.SetBytes(int64(len(bc.data)))
			for b.Loop() {
				arg := parseJsonlArg(b, bc.format, bc.cols, nil, bc.data)
				if _, err := runParseJsonlBench(proc, arg); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// runParseJsonlBench is runParseJsonl without reading the batches back.
func runParseJsonlBench(proc *process.Process, arg *TableFunction) (int, error) {
	retSchema := make([]types.Type, len(arg.Rets))
	for i := range arg.Rets {
		typ := arg.Rets[i].Typ
		retSchema[i] = types.New(types.T(typ.Id), typ.Width, typ.Scale)
	}
	arg.ctr.retSchema = retSchema
	st, err := parseJsonlDataPrepare(proc, arg)
	if err != nil {
		return 0, err
	}
	defer st.free(arg, proc, false, nil)
	for i := range arg.ctr.executorsForArgs {
		if arg.ctr.argVecs[i], err = arg.ctr.executorsForArgs[i].Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil); err != nil {
			return 0, err
		}
	}
	defer func() {
		for _, e := range arg.ctr.executorsForArgs {
			e.Free()
		}
	}()
	if err = st.start(arg, proc, 0, nil); err != nil {
		return 0, err
	}
	n := 0
	for {
		res, err := st.call(arg, proc)
		if err != nil {
			return n, err
		}
		if res.Status == vm.ExecStop || res.Batch == nil {
			return n, nil
		}
		n += res.Batch.RowCount()
	}
}

func TestParseJsonlLineBoundaries(t *testing.T) {
	proc := newJsonlProc(t)
	long := strings.Repeat("x", 80<<10)
	data := strings.Repeat("a\r\n", 8191) + long + "\n\nlast"
	rows, err := runParseJsonl(t, proc, parseJsonlArg(t, plan2.ParseJsonlFormatLine, []string{"a:string"}, nil, data))
	require.NoError(t, err)
	require.Len(t, rows, 8194)
	require.Equal(t, [][]string{{"a"}, {long}, {""}, {"last"}}, rows[8190:])
}

func TestParseJsonlLineReadFailure(t *testing.T) {
	proc := newJsonlProc(t)
	reader := &jsonlTrackedReader{Reader: io.MultiReader(strings.NewReader("valid\npartial"), iotest.ErrReader(io.ErrUnexpectedEOF))}
	st := parseJsonlState{
		reader:  reader,
		scanner: bufio.NewScanner(reader),
		batch:   batch.NewWithTypes([]types.Type{types.T_varchar.ToType()}, proc.Mp()),
	}
	st.opts.Format = plan2.ParseJsonlFormatLine
	defer st.free(nil, proc, false, nil)
	res, err := st.call(nil, proc)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, res.Batch)
}

func TestParseJsonlLineAllocationFailure(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	reader := io.NopCloser(strings.NewReader("line\n"))
	st := parseJsonlState{
		reader:  reader,
		scanner: bufio.NewScanner(reader),
		batch:   batch.NewWithTypes([]types.Type{types.T_varchar.ToType()}, mp),
	}
	st.opts.Format = plan2.ParseJsonlFormatLine
	defer st.free(nil, proc, false, nil)
	held, err := mp.Alloc(1<<20-int(mp.CurrNB()), true)
	require.NoError(t, err)
	defer mp.Free(held)
	result, err := st.call(nil, proc)
	require.Error(t, err)
	require.Nil(t, result.Batch)
}
