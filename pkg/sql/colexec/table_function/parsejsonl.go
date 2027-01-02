// Copyright 2022 - 2025 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_function

import (
	"bufio"
	"bytes"
	"io"
	"strconv"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type parseJsonlState struct {
	reader   io.ReadCloser
	dec      *json.Decoder
	scanner  *bufio.Scanner
	batch    *batch.Batch
	fromData bool
	opts     plan.ParseJsonlOptions
	appender []jsonlAppender
	// colIdx maps a column name to its index in opts.Cols, for the object
	// format.
	colIdx map[string]int
	// outCols maps a batch vector to the column in opts.Cols it holds, -1 for
	// none.
	outCols []int

	// Each line is read as JSON text into raw, then tokenized into row, a
	// value per column of opts.Cols, and appended to the batch: no Go value
	// is built for a line.
	raw json.RawMessage
	tz  *json.Tokenizer
	row []jsonlValue
}

// jsonlValue is one column's value in the current line.
type jsonlValue struct {
	set bool
	// kind is the token's kind; KindObject stands for an object or array.
	kind json.Kind
	// text is the unescaped string, the text of a number, true, false or
	// null, or the JSON text of an object or array. It points into the line,
	// or the tokenizer, and is valid until the next line.
	text []byte
}

type jsonlAppender func(proc *process.Process, vec *vector.Vector, v *jsonlValue) error

func parseJsonlDataPrepare(proc *process.Process, tblArg *TableFunction) (tvfState, error) {
	return parseJsonlPrepare(true, proc, tblArg)
}

func parseJsonlFilePrepare(proc *process.Process, tblArg *TableFunction) (tvfState, error) {
	return parseJsonlPrepare(false, proc, tblArg)
}

func parseJsonlPrepare(fromData bool, proc *process.Process, tblArg *TableFunction) (tvfState, error) {
	// parse the options
	var st parseJsonlState
	st.fromData = fromData
	if err := json.Unmarshal(tblArg.Params, &st.opts); err != nil {
		return nil, err
	}

	st.appender = make([]jsonlAppender, len(st.opts.Cols))
	st.colIdx = make(map[string]int, len(st.opts.Cols))
	for i, col := range st.opts.Cols {
		st.colIdx[col.Name] = i
		switch col.Type {
		case plan.ParseJsonlTypeBool:
			st.appender[i] = typedAppend_bool
		case plan.ParseJsonlTypeInt32:
			st.appender[i] = typedAppend_int32
		case plan.ParseJsonlTypeInt64:
			st.appender[i] = typedAppend_int64
		case plan.ParseJsonlTypeFloat32:
			st.appender[i] = typedAppend_float32
		case plan.ParseJsonlTypeFloat64:
			st.appender[i] = typedAppend_float64
		case plan.ParseJsonlTypeString:
			st.appender[i] = typedAppend_string
		case plan.ParseJsonlTypeTimestamp:
			st.appender[i] = typedAppend_timestamp
		default:
			// Should never reach here.
			return nil, moerr.NewInternalError(proc.Ctx, "invalid type")
		}
	}

	st.outCols = make([]int, len(tblArg.Attrs))
	for i, att := range tblArg.Attrs {
		st.outCols[i] = -1
		for j, col := range st.opts.Cols {
			if col.Name == att {
				st.outCols[i] = j
				break
			}
		}
	}
	st.tz = json.NewTokenizer(nil)
	st.row = make([]jsonlValue, len(st.opts.Cols))

	var err error
	tblArg.ctr.executorsForArgs, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, tblArg.Args)
	if err != nil {
		return nil, err
	}
	tblArg.ctr.argVecs = make([]*vector.Vector, len(tblArg.Args))

	return &st, nil
}

func (st *parseJsonlState) start(tf *TableFunction, proc *process.Process, nthRow int, analyzer process.Analyzer) error {
	// Each APPLY row owns its source, including rows whose source is NULL.
	st.closeReader()
	// get the first parameter, which is the data source.
	// 2nd parameter is opitonal, and must be constant, and
	// it has been processed during query compilation.
	//
	var err error
	var dataSrcStr string
	dataSrc := tf.ctr.argVecs[0]
	if dataSrc.IsNull(uint64(nthRow)) {
		return nil
	}

	if dataSrc.GetType().Oid == types.T_varchar || dataSrc.GetType().Oid == types.T_text {
		dataSrcStr = dataSrc.GetStringAt(nthRow)
	} else {
		return moerr.NewInvalidInput(proc.Ctx, "data source must be varchar or text")
	}

	// Now open the reader.
	st.reader, err = crt.GetIOReadCloserSimple(proc, st.fromData, dataSrcStr)
	if err != nil {
		return err
	}

	// Only uncompress the file if it's not from data,
	if !st.fromData {
		src := st.reader
		st.reader, err = crt.GetUnCompressReader(proc, tree.AUTO, dataSrcStr, src)
		if err != nil {
			src.Close()
			return err
		}
		if st.reader == nil {
			// An empty compressed file: nothing to decode, like the CSV reader.
			src.Close()
			st.reader = io.NopCloser(bytes.NewReader(nil))
		}
	}

	if st.opts.Format == plan.ParseJsonlFormatLine {
		st.scanner = bufio.NewScanner(st.reader)
		// Allow a full payload followed by CRLF. Scanner grows on demand.
		st.scanner.Buffer(nil, types.MaxBlobLen+2)
	} else {
		st.dec = json.NewDecoder(st.reader)
	}

	if st.batch == nil {
		st.batch = tf.createResultBatch(proc.Mp())
	} else {
		st.batch.CleanOnlyData()
	}

	return nil
}

func (st *parseJsonlState) end(tf *TableFunction, proc *process.Process) error {
	return nil
}

func (st *parseJsonlState) reset(tf *TableFunction, proc *process.Process) {
	st.closeReader()
	if st.batch != nil {
		st.batch.CleanOnlyData()
	}
}

func (st *parseJsonlState) free(tf *TableFunction, proc *process.Process, pipelineFailed bool, err error) {
	if st.batch != nil {
		st.batch.Clean(proc.Mp())
	}
	st.closeReader()
}

func (st *parseJsonlState) closeReader() {
	st.scanner = nil
	st.dec = nil
	if st.reader != nil {
		st.reader.Close()
		st.reader = nil
	}
}

func (st *parseJsonlState) call(tf *TableFunction, proc *process.Process) (vm.CallResult, error) {
	if st.reader == nil {
		return vm.CallResult{Status: vm.ExecStop}, nil
	}
	st.batch.CleanOnlyData()
	var cnt int

	switch st.opts.Format {
	case plan.ParseJsonlFormatLine:
		vec, mp := st.batch.Vecs[0], proc.Mp()
		// Stop at a record boundary so a batch of wide lines is bounded
		// by one payload budget plus at most one more record.
		size := 0
		for cnt < colexec.DefaultBatchSize && size < types.MaxBlobLen && st.scanner.Scan() {
			line := st.scanner.Bytes()
			if len(line) > types.MaxBlobLen {
				return vm.CallResult{}, moerr.NewInvalidInputf(proc.Ctx, "jsonl line exceeds %d bytes", types.MaxBlobLen)
			}
			if err := vector.AppendBytes(vec, line, false, mp); err != nil {
				return vm.CallResult{}, err
			}
			size += len(line)
			cnt++
		}
		if err := st.scanner.Err(); err != nil {
			return vm.CallResult{}, err
		}
	case plan.ParseJsonlFormatArray, plan.ParseJsonlFormatObject:
		for cnt < 8192 {
			err := st.dec.Decode(&st.raw)
			if err == io.EOF {
				break
			}
			if err != nil {
				return vm.CallResult{}, err
			}
			if st.opts.Format == plan.ParseJsonlFormatArray {
				err = st.readArray(proc)
			} else {
				err = st.readObject(proc)
			}
			if err != nil {
				return vm.CallResult{}, err
			}
			for col, origCol := range st.outCols {
				if origCol < 0 {
					continue
				}
				if err := st.appender[origCol](proc, st.batch.Vecs[col], &st.row[origCol]); err != nil {
					return vm.CallResult{}, err
				}
			}
			cnt++
		}
	default:
		return vm.CallResult{}, moerr.NewInternalError(proc.Ctx, "invalid format")
	}

	if cnt == 0 {
		return vm.CallResult{Status: vm.ExecStop}, nil
	}
	st.batch.SetRowCount(cnt)
	return vm.CallResult{Status: vm.ExecNext, Batch: st.batch}, nil
}

// readArray reads st.raw, a line in the array format, into st.row: element i
// is the value of column i.
func (st *parseJsonlState) readArray(proc *process.Process) error {
	clear(st.row)
	tz := st.tz
	tz.Reset(st.raw)
	if !tz.Next() || tz.Delim() != '[' {
		return moerr.NewInvalidInputf(proc.Ctx, "jsonl line is not a JSON array: %s", st.raw)
	}
	for i := 0; tz.Next(); i++ {
		if tz.Delim() == ']' && tz.Depth() == 0 {
			return nil
		}
		if i >= len(st.row) {
			return moerr.NewInvalidInput(proc.Ctx, "too many columns in the jsonl file")
		}
		st.readValue(&st.row[i])
	}
	return tz.Err()
}

// readObject reads st.raw, a line in the object format, into st.row: the
// value of a key is the value of the column of that name. Other keys are
// ignored; of repeated keys, the last counts.
func (st *parseJsonlState) readObject(proc *process.Process) error {
	clear(st.row)
	tz := st.tz
	tz.Reset(st.raw)
	if !tz.Next() || tz.Delim() != '{' {
		return moerr.NewInvalidInputf(proc.Ctx, "jsonl line is not a JSON object: %s", st.raw)
	}
	var skip jsonlValue
	for tz.Next() {
		if tz.Delim() == '}' && tz.Depth() == 0 {
			return nil
		}
		v := &skip
		if i, ok := st.colIdx[string(tz.String())]; ok {
			v = &st.row[i]
		}
		if !tz.Next() {
			break
		}
		st.readValue(v)
	}
	return tz.Err()
}

// readValue reads the value at the tokenizer, skipping the whole of an
// object or array, into v.
func (st *parseJsonlState) readValue(v *jsonlValue) {
	tz := st.tz
	v.set = true
	switch tz.Delim() {
	case '{', '[':
		start := len(st.raw) - tz.Remaining() - 1
		depth := tz.Depth()
		for tz.Next() {
			if d := tz.Delim(); (d == '}' || d == ']') && tz.Depth() == depth {
				break
			}
		}
		v.kind = json.KindObject
		v.text = st.raw[start : len(st.raw)-tz.Remaining()]
	default:
		v.kind = tz.Kind()
		if v.kind == json.KindString {
			v.text = tz.String()
		} else {
			v.text = tz.Raw()
		}
	}
}

// isNull reports whether the column has no value in the line, or null.
func (v *jsonlValue) isNull() bool {
	return !v.set || v.kind == json.KindNull
}

// typed appenders.
func typedAppend_bool(proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	if v.isNull() {
		return vector.AppendFixed(vec, false, true, proc.Mp())
	}
	if v.kind != json.KindBool {
		return moerr.NewInvalidInput(proc.Ctx, "invalid bool value")
	}
	return vector.AppendFixed(vec, v.text[0] == 't', false, proc.Mp())
}

// typedAppend_T reads a JSON number as a float64 and converts it to T.
func typedAppend_T[T int32 | int64 | float32 | float64](proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	if v.isNull() {
		return vector.AppendFixed[T](vec, 0, true, proc.Mp())
	}
	if v.kind != json.KindNum {
		return moerr.NewInvalidInput(proc.Ctx, "invalid number value")
	}
	f, err := strconv.ParseFloat(util.UnsafeBytesToString(v.text), 64)
	if err != nil {
		return moerr.NewInvalidInputf(proc.Ctx, "invalid number value %s", v.text)
	}
	return vector.AppendFixed(vec, T(f), false, proc.Mp())
}

func typedAppend_int32(proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	return typedAppend_T[int32](proc, vec, v)
}
func typedAppend_int64(proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	return typedAppend_T[int64](proc, vec, v)
}
func typedAppend_float32(proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	return typedAppend_T[float32](proc, vec, v)
}

func typedAppend_float64(proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	return typedAppend_T[float64](proc, vec, v)
}

// typedAppend_string appends the value's JSON text as json.Marshal writes the
// decoded value: a string quoted, a number as a float64, an object with its
// keys sorted.
func typedAppend_string(proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	if v.isNull() {
		return vector.AppendBytes(vec, nil, true, proc.Mp())
	}
	var s []byte
	var err error
	switch v.kind {
	case json.KindBool:
		s = v.text
	case json.KindString:
		if plainJSONString(v.text) {
			s = make([]byte, 0, len(v.text)+2)
			s = append(append(append(s, '"'), v.text...), '"')
		} else {
			s, err = json.Marshal(string(v.text))
		}
	case json.KindNum:
		if plainJSONInteger(v.text) {
			s = v.text
		} else {
			var f float64
			if f, err = strconv.ParseFloat(util.UnsafeBytesToString(v.text), 64); err == nil {
				s, err = json.Marshal(f)
			}
		}
	default:
		var x any
		if err = json.Unmarshal(v.text, &x); err == nil {
			s, err = json.Marshal(x)
		}
	}
	if err != nil {
		return err
	}
	return vector.AppendBytes(vec, s, false, proc.Mp())
}

// plainJSONString reports whether json.Marshal writes s quoted and otherwise
// as is: printable ASCII without a quote, backslash or HTML-escaped byte.
func plainJSONString(s []byte) bool {
	for _, c := range s {
		if c < 0x20 || c > 0x7e || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return false
		}
	}
	return true
}

// plainJSONInteger reports whether a JSON number is an integer json.Marshal
// writes as is once read as a float64: at most 15 digits, so exact.
func plainJSONInteger(n []byte) bool {
	d := n
	if len(d) > 0 && d[0] == '-' {
		d = d[1:]
	}
	if len(d) == 0 || len(d) > 15 || (d[0] == '0' && len(n) > 1) {
		return false
	}
	for _, c := range d {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func typedAppend_timestamp(proc *process.Process, vec *vector.Vector, v *jsonlValue) error {
	if v.isNull() {
		return vector.AppendFixed[types.Timestamp](vec, -1, true, proc.Mp())
	}
	if v.kind != json.KindString {
		return moerr.NewInvalidInput(proc.Ctx, "invalid string value")
	}

	// TODO: for now, use local timezone to parse the timestamp
	// timezone support will need to wait until we have a timestamptz type.
	ts, err := types.ParseTimestamp(time.Local, string(v.text), 6)
	if err != nil {
		return err
	}
	return vector.AppendFixed(vec, ts, false, proc.Mp())
}
