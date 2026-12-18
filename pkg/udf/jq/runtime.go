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

package jq

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
)

func init() { registry.Register(Runtime{}) }

// Runtime is the in-process runtime of jq functions.
type Runtime struct{}

var _ registry.Runtime = Runtime{}

func (Runtime) Language() string { return udf.LanguageJq }

func (Runtime) Validate(ctx context.Context, def registry.Definition) error {
	if err := udf.CheckScriptTypes("jq", TypeSupported, def.ArgTypes, def.ReturnTypes); err != nil {
		return err
	}
	body, err := DecodeBody(def.Body)
	if err != nil {
		return err
	}
	_, err = compile(ctx, body)
	return err
}

func (Runtime) Fingerprint(body, argTypes, returnType string) (string, error) {
	return Fingerprint(body, argTypes, returnType)
}

func (Runtime) Bind(ctx context.Context, def registry.Definition) (registry.Callable, error) {
	body, err := DecodeBody(def.Body)
	if err != nil {
		return nil, err
	}
	if len(body.ArgNames) != len(def.ArgTypes) {
		return nil, moerr.NewInternalErrorf(ctx, "jq function has %d arguments, called with %d", len(body.ArgNames), len(def.ArgTypes))
	}
	r, err := compile(ctx, body)
	if err != nil {
		return nil, err
	}
	return &callable{routine: r, vector: body.Mode == udf.ModeVector, values: len(def.ReturnTypes)}, nil
}

// callable is a compiled jq function. A SCALAR program runs once per row; a
// VECTOR one once per batch.
type callable struct {
	routine *routine
	vector  bool
	// values is the number of values a call returns.
	values int
	// The VECTOR program's input, reused across the batches of a statement
	// once the results of the previous one are read: per argument, its
	// column; per row, the array of its arguments.
	columns [][]any
	rows    [][]any
	input   []any
}

func (c *callable) Call(ctx context.Context, in []*vector.Vector, rows int, out []vector.FunctionResultWrapper) error {
	emit, err := c.emitter(ctx, out)
	if err != nil {
		return err
	}
	if c.vector {
		return c.callVector(ctx, in, rows, emit)
	}
	readers := make([]argReader, len(in))
	for i, arg := range in {
		if readers[i], err = newArgReader(ctx, arg); err != nil {
			return err
		}
	}
	for row := uint64(0); row < uint64(rows); row++ {
		// A fresh slice per row: it is the program's input, which the
		// result may contain.
		values := make([]any, len(readers))
		for i, read := range readers {
			if values[i], err = read(row); err != nil {
				return err
			}
		}
		value, err := c.routine.run(ctx, values)
		if err != nil {
			return err
		}
		if err = emit(value); err != nil {
			return err
		}
	}
	return nil
}

// emitter writes one row's result: the value of a single-value function, or
// the array of N values (null: all NULL) of a multi-value one. A nil out is
// a value the call site does not use.
func (c *callable) emitter(ctx context.Context, out []vector.FunctionResultWrapper) (resultWriter, error) {
	writes := make([]resultWriter, len(out))
	for i, result := range out {
		if result == nil {
			writes[i] = func(any) error { return nil }
			continue
		}
		write, err := newResultWriter(ctx, result)
		if err != nil {
			return nil, err
		}
		writes[i] = write
	}
	if c.values == 1 {
		return writes[0], nil
	}
	return func(value any) error {
		if value == nil {
			// null is a row whose values are all NULL.
			for _, write := range writes {
				if err := write(nil); err != nil {
					return err
				}
			}
			return nil
		}
		values, ok := value.([]any)
		if !ok {
			return moerr.NewInvalidInputf(ctx, "jq function returned %s, expected an array of %d values", jqTypeName(value), len(writes))
		}
		if len(values) != len(writes) {
			return moerr.NewInvalidInputf(ctx, "jq function returned %d values, expected %d", len(values), len(writes))
		}
		for i, write := range writes {
			if err := write(values[i]); err != nil {
				return err
			}
		}
		return nil
	}, nil
}

// callVector runs a VECTOR program once: . and $ARGS are the array of the
// rows, each the array of its arguments; $name is an argument's column. It
// must emit one array of rows results.
func (c *callable) callVector(ctx context.Context, in []*vector.Vector, rows int, emit resultWriter) error {
	if len(c.columns) != len(in) {
		c.columns = make([][]any, len(in))
	}
	// The results are written by the time it returns: drop this batch's
	// values, so that the reused arrays keep none of them alive.
	defer func() {
		for _, column := range c.columns {
			clear(column)
		}
		for _, row := range c.rows {
			clear(row)
		}
	}()
	for i, arg := range in {
		column, err := udf.ScriptColumn(arg, rows, nil, func(v *vector.Vector) (func(uint64) (any, error), error) {
			read, err := newArgReader(ctx, v)
			return func(row uint64) (any, error) { return read(row) }, err
		}, c.columns[i])
		if err != nil {
			return err
		}
		c.columns[i] = column
	}
	if cap(c.rows) < rows {
		c.rows = make([][]any, rows)
		c.input = make([]any, rows)
	}
	c.rows, c.input = c.rows[:rows], c.input[:rows]
	for r := range c.rows {
		row := c.rows[r][:0]
		for _, column := range c.columns {
			row = append(row, column[r])
		}
		c.rows[r] = row
		c.input[r] = row
	}
	columns := make([]any, len(c.columns))
	for i, column := range c.columns {
		columns[i] = column
	}
	value, err := c.routine.runWith(ctx, c.input, columns)
	if err != nil {
		return err
	}
	results, ok := value.([]any)
	if !ok || len(results) != rows {
		if ok {
			return moerr.NewInvalidInputf(ctx, "jq function returned %d results for %d rows", len(results), rows)
		}
		return moerr.NewInvalidInputf(ctx, "jq function returned %s, expected an array of %d results", jqTypeName(value), rows)
	}
	for _, result := range results {
		if err := emit(result); err != nil {
			return err
		}
	}
	return nil
}

// Reset drops the VECTOR input arrays; the compiled program is kept.
func (c *callable) Reset() { c.Free() }

func (c *callable) Free() {
	c.columns, c.rows, c.input = nil, nil, nil
}

// RetainedBytes is the VECTOR input arrays the instance reuses: interface
// values of 16 bytes and slice headers of 24.
func (c *callable) RetainedBytes() uint64 {
	n := uint64(cap(c.input))*16 + uint64(cap(c.rows))*24
	for _, column := range c.columns {
		n += uint64(cap(column)) * 16
	}
	for _, row := range c.rows[:cap(c.rows)] {
		n += uint64(cap(row)) * 16
	}
	return n
}
