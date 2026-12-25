// Copyright 2026 Matrix Origin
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
	"encoding/json"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/jsontable"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// jsonTableColumn is a bound COLUMNS entry. pos is the index of an output
// column in a row; nested entries have pos -1 and children.
type jsonTableColumn struct {
	spec     jsontable.Column
	path     bytejson.Path
	pos      int
	children []*jsonTableColumn
	// fallback values of DEFAULT ... ON EMPTY / ON ERROR.
	onEmpty jsontable.Value
	onError jsontable.Value
}

// jsonTableFrame walks the matches of one path level for one parent value.
type jsonTableFrame struct {
	matches   []bytejson.ByteJson
	next      int
	columns   []*jsonTableColumn
	inherited []jsontable.Value
	// state of the current match
	active   bool
	value    bytejson.ByteJson
	row      []jsontable.Value
	child    int
	produced bool
}

type jsonTableState struct {
	root        bytejson.Path
	columns     []*jsonTableColumn
	columnCount int
	// output[i] is the row position of tf.Attrs[i].
	output []int
	loc    *time.Location
	frames []*jsonTableFrame
	batch  *batch.Batch
}

func jsonTablePrepare(proc *process.Process, tf *TableFunction) (tvfState, error) {
	var spec jsontable.Spec
	if err := json.Unmarshal(tf.Params, &spec); err != nil {
		return nil, err
	}
	if len(tf.Args) != 1 {
		return nil, moerr.NewInvalidInput(proc.Ctx, "JSON_TABLE requires one document argument")
	}
	st := &jsonTableState{}
	if proc.GetSessionInfo() != nil {
		st.loc = proc.GetSessionInfo().TimeZone
	}
	var err error
	if st.root, err = types.ParseStringToPath(spec.RootPath); err != nil {
		return nil, err
	}
	byName := make(map[string]*jsonTableColumn)
	var bind func([]jsontable.Column) ([]*jsonTableColumn, error)
	bind = func(specs []jsontable.Column) ([]*jsonTableColumn, error) {
		out := make([]*jsonTableColumn, 0, len(specs))
		for _, spec := range specs {
			column := &jsonTableColumn{spec: spec, pos: -1}
			if spec.Kind != jsontable.KindOrdinality {
				if column.path, err = types.ParseStringToPath(spec.Path); err != nil {
					return nil, err
				}
			}
			switch spec.Kind {
			case jsontable.KindNested:
				if column.children, err = bind(spec.Children); err != nil {
					return nil, err
				}
			case jsontable.KindPath:
				if column.onEmpty, err = jsonTableFallback(proc, spec, spec.OnEmpty); err != nil {
					return nil, err
				}
				if column.onError, err = jsonTableFallback(proc, spec, spec.OnError); err != nil {
					return nil, err
				}
				fallthrough
			case jsontable.KindExists, jsontable.KindOrdinality:
				column.pos = st.columnCount
				st.columnCount++
				byName[spec.Name] = column
			default:
				return nil, moerr.NewInvalidInputf(proc.Ctx, "unknown JSON_TABLE column kind %q", spec.Kind)
			}
			out = append(out, column)
		}
		return out, nil
	}
	if st.columns, err = bind(spec.Columns); err != nil {
		return nil, err
	}
	st.output = make([]int, len(tf.Attrs))
	for i, name := range tf.Attrs {
		column, ok := byName[strings.ToLower(name)]
		if !ok {
			return nil, moerr.NewInvalidInputf(proc.Ctx, "unknown JSON_TABLE column '%s'", name)
		}
		st.output[i] = column.pos
	}
	if tf.ctr.executorsForArgs, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, tf.Args); err != nil {
		return nil, err
	}
	tf.ctr.argVecs = make([]*vector.Vector, len(tf.Args))
	return st, nil
}

func jsonTableFallback(proc *process.Process, spec jsontable.Column, response jsontable.Response) (jsontable.Value, error) {
	if response.Action != jsontable.ActionDefault {
		return jsontable.NullValue, nil
	}
	return jsontable.ConvertDefault(proc.Ctx, response.Default, spec.OriginName, spec.Type, timeZone(proc))
}

func timeZone(proc *process.Process) *time.Location {
	if proc.GetSessionInfo() != nil {
		return proc.GetSessionInfo().TimeZone
	}
	return nil
}

func (st *jsonTableState) reset(tf *TableFunction, proc *process.Process) {
	st.frames = nil
	if st.batch != nil {
		st.batch.CleanOnlyData()
	}
}

func (st *jsonTableState) free(tf *TableFunction, proc *process.Process, pipelineFailed bool, err error) {
	st.frames = nil
	if st.batch != nil {
		st.batch.Clean(proc.Mp())
		st.batch = nil
	}
}

func (st *jsonTableState) end(tf *TableFunction, proc *process.Process) error {
	st.frames = nil
	return nil
}

func (st *jsonTableState) start(tf *TableFunction, proc *process.Process, nthRow int, analyzer process.Analyzer) error {
	st.frames = nil
	source := tf.ctr.argVecs[0]
	if source.IsConstNull() || source.IsNull(uint64(nthRow)) {
		return nil
	}
	var (
		document bytejson.ByteJson
		err      error
	)
	switch source.GetType().Oid {
	case types.T_json:
		document = types.DecodeJson(source.GetBytesAt(nthRow))
	case types.T_char, types.T_varchar, types.T_text:
		if document, err = types.ParseSliceToByteJson(source.GetBytesAt(nthRow)); err != nil {
			return moerr.NewInvalidJSONTextInParam(proc.Ctx, 1, "json_table")
		}
	default:
		return moerr.NewInvalidInputf(proc.Ctx, "JSON_TABLE document must be JSON or a character string, got %s", source.GetType().String())
	}
	inherited := make([]jsontable.Value, st.columnCount)
	for i := range inherited {
		inherited[i] = jsontable.NullValue
	}
	st.frames = append(st.frames, &jsonTableFrame{
		matches:   document.QueryAll(&st.root),
		columns:   st.columns,
		inherited: inherited,
	})
	return nil
}

// columnValue computes a PATH, EXISTS or ORDINALITY column for one match.
func (st *jsonTableState) columnValue(proc *process.Process, column *jsonTableColumn, value bytejson.ByteJson, ordinal int) (jsontable.Value, error) {
	switch column.spec.Kind {
	case jsontable.KindOrdinality:
		return jsontable.Value{V: int64(ordinal)}, nil
	case jsontable.KindExists:
		converted, failure := jsontable.ExistsValue(value.PathExists(&column.path), column.spec.Type, st.loc)
		if failure != jsontable.NoFailure {
			// MySQL returns NULL when the flag does not fit the column.
			return jsontable.NullValue, nil
		}
		return converted, nil
	}
	matches := value.QueryAll(&column.path)
	if len(matches) == 0 {
		switch column.spec.OnEmpty.Action {
		case jsontable.ActionError:
			return jsontable.NullValue, jsontable.MissingError(proc.Ctx, column.spec.OriginName)
		case jsontable.ActionDefault:
			return column.onEmpty, nil
		}
		return jsontable.NullValue, nil
	}
	converted, failure := jsontable.Convert(matches, column.spec.Type, st.loc)
	if failure == jsontable.NoFailure {
		return converted, nil
	}
	switch column.spec.OnError.Action {
	case jsontable.ActionError:
		return jsontable.NullValue, jsontable.FailureError(proc.Ctx, failure, column.spec.OriginName, column.spec.Type)
	case jsontable.ActionDefault:
		return column.onError, nil
	}
	return jsontable.NullValue, nil
}

// nextRow returns the next output row, or nil when the document is done.
//
// Rows follow MySQL: each match of a path level is joined with the rows of
// its NESTED PATH children. Sibling NESTED PATHs are not joined with each
// other; their rows follow one another, with the other sibling's columns
// NULL. A match none of whose children produce a row is returned once with
// all nested columns NULL.
func (st *jsonTableState) nextRow(proc *process.Process) ([]jsontable.Value, error) {
	for len(st.frames) > 0 {
		frame := st.frames[len(st.frames)-1]
		if !frame.active {
			if frame.next >= len(frame.matches) {
				st.frames = st.frames[:len(st.frames)-1]
				continue
			}
			frame.value = frame.matches[frame.next]
			frame.next++
			frame.row = append(make([]jsontable.Value, 0, len(frame.inherited)), frame.inherited...)
			for _, column := range frame.columns {
				if column.pos < 0 {
					continue
				}
				value, err := st.columnValue(proc, column, frame.value, frame.next)
				if err != nil {
					return nil, err
				}
				frame.row[column.pos] = value
			}
			frame.active, frame.child, frame.produced = true, 0, false
		}
		var child *jsonTableFrame
		for child == nil && frame.child < len(frame.columns) {
			column := frame.columns[frame.child]
			frame.child++
			if column.spec.Kind != jsontable.KindNested {
				continue
			}
			if matches := frame.value.QueryAll(&column.path); len(matches) > 0 {
				child = &jsonTableFrame{matches: matches, columns: column.children, inherited: frame.row}
			}
		}
		if child != nil {
			st.frames = append(st.frames, child)
			continue
		}
		frame.active = false
		if frame.produced {
			continue
		}
		for _, ancestor := range st.frames[:len(st.frames)-1] {
			ancestor.produced = true
		}
		return frame.row, nil
	}
	return nil, nil
}

func (st *jsonTableState) call(tf *TableFunction, proc *process.Process) (vm.CallResult, error) {
	if st.batch == nil {
		st.batch = tf.createResultBatch()
	}
	st.batch.CleanOnlyData()
	rows := 0
	for rows < colexec.DefaultBatchSize {
		if err := proc.Ctx.Err(); err != nil {
			return vm.CancelResult, err
		}
		row, err := st.nextRow(proc)
		if err != nil {
			return vm.CancelResult, err
		}
		if row == nil {
			break
		}
		for i, pos := range st.output {
			if err = appendJSONTableValue(st.batch.Vecs[i], row[pos], proc.Mp()); err != nil {
				return vm.CancelResult, err
			}
		}
		rows++
	}
	if rows == 0 {
		return vm.CancelResult, nil
	}
	st.batch.SetRowCount(rows)
	return vm.CallResult{Status: vm.ExecNext, Batch: st.batch}, nil
}

func appendJSONTableValue(vec *vector.Vector, value jsontable.Value, mp *mpool.MPool) error {
	typ := vec.GetType()
	if value.Null {
		return vector.AppendNull(vec, mp)
	}
	switch typ.Oid {
	case types.T_char, types.T_varchar, types.T_text, types.T_binary, types.T_varbinary, types.T_blob, types.T_json:
		return vector.AppendBytes(vec, value.V.([]byte), false, mp)
	}
	return vector.AppendAny(vec, value.V, false, mp)
}
