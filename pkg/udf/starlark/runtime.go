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

package starlark

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
	sl "go.starlark.net/starlark"
)

func init() { registry.Register(Runtime{}) }

// Runtime is the in-process runtime of Starlark functions.
type Runtime struct{}

var _ registry.Runtime = Runtime{}

func (Runtime) Language() string { return udf.LanguageStarlark }

// handlerArgs is the number of arguments the handler of body takes: the row
// count first in VECTOR mode.
func handlerArgs(body Body, nargs int) int {
	if body.Mode == udf.ModeVector {
		return nargs + 1
	}
	return nargs
}

func (Runtime) Validate(ctx context.Context, def registry.Definition) error {
	if err := udf.CheckScriptTypes("Starlark", TypeSupported, def.ArgTypes, def.ReturnTypes); err != nil {
		return err
	}
	body, err := DecodeBody(def.Body)
	if err != nil {
		return err
	}
	_, err = compile(ctx, body, handlerArgs(body, len(def.ArgTypes)))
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
	r, err := compile(ctx, body, handlerArgs(body, len(def.ArgTypes)))
	if err != nil {
		return nil, err
	}
	return &callable{routine: r, vector: body.Mode == udf.ModeVector, values: len(def.ReturnTypes)}, nil
}

// callable is a compiled Starlark function. Its globals are frozen.
type callable struct {
	routine *routine
	vector  bool
	// values is the number of values a call returns.
	values int
	// columns are the VECTOR handler's argument lists, reused across the
	// batches of a statement once the results of the previous one are read.
	columns [][]sl.Value
}

func (c *callable) Call(ctx context.Context, in []*vector.Vector, rows int, out []vector.FunctionResultWrapper) error {
	writes := make([]resultWriter, len(out))
	for i, result := range out {
		if result == nil {
			writes[i] = func(sl.Value) error { return nil }
			continue
		}
		write, err := newResultWriter(ctx, c.routine.handler, result)
		if err != nil {
			return err
		}
		writes[i] = write
	}
	if c.vector {
		return c.callVector(ctx, in, rows, writes)
	}
	emit := writes[0]
	if c.values > 1 {
		emit = c.multiEmitter(ctx, writes)
	}
	readers := make([]argReader, len(in))
	for i, arg := range in {
		reader, err := newArgReader(arg)
		if err != nil {
			return err
		}
		readers[i] = reader
	}
	// One tuple serves every row: a Starlark function copies its arguments
	// into its locals (and its *args into a tuple of its own) and does not
	// modify them.
	tuple := make(sl.Tuple, len(readers))
	_, err := runThread(ctx, func(thread *sl.Thread) (struct{}, error) {
		for row := uint64(0); row < uint64(rows); row++ {
			for i, read := range readers {
				tuple[i] = read(row)
			}
			value, err := sl.Call(thread, c.routine.fn, tuple, nil)
			if err != nil {
				return struct{}{}, evalError(ctx, c.routine.handler, err)
			}
			if err = emit(value); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	return err
}

// multiEmitter writes a row of a multi-value function: a tuple or list of N
// values, or None for a row whose values are all NULL.
func (c *callable) multiEmitter(ctx context.Context, writes []resultWriter) resultWriter {
	handler := c.routine.handler
	return func(value sl.Value) error {
		if value == sl.None {
			for _, write := range writes {
				if err := write(sl.None); err != nil {
					return err
				}
			}
			return nil
		}
		values, ok := sequence(value)
		if !ok {
			return moerr.NewInvalidInputf(ctx, "Starlark function %s returned %s, expected a tuple of %d values", handler, value.Type(), len(writes))
		}
		if values.Len() != len(writes) {
			return moerr.NewInvalidInputf(ctx, "Starlark function %s returned %d values, expected %d", handler, values.Len(), len(writes))
		}
		for i, write := range writes {
			if err := write(values.Index(i)); err != nil {
				return err
			}
		}
		return nil
	}
}

// sequence is value as a tuple or list.
func sequence(value sl.Value) (sl.Indexable, bool) {
	switch v := value.(type) {
	case sl.Tuple:
		return v, true
	case *sl.List:
		return v, true
	}
	return nil, false
}

// callVector calls a VECTOR handler once: main(n, a, b, ...) with a frozen
// list of n values per argument. It returns a list or tuple of n values; a
// multi-value function, a tuple of N such sequences.
func (c *callable) callVector(ctx context.Context, in []*vector.Vector, rows int, writes []resultWriter) error {
	handler := c.routine.handler
	if len(c.columns) != len(in) {
		c.columns = make([][]sl.Value, len(in))
	}
	// The results are written by the time it returns: drop this batch's
	// values, so that the reused lists keep none of them alive.
	defer func() {
		for _, column := range c.columns {
			clear(column)
		}
	}()
	args := make(sl.Tuple, len(in)+1)
	args[0] = sl.MakeInt(rows)
	for i, arg := range in {
		column, err := udf.ScriptColumn(arg, rows, sl.Value(sl.None), func(v *vector.Vector) (func(uint64) (sl.Value, error), error) {
			read, err := newArgReader(v)
			if err != nil {
				return nil, err
			}
			return func(row uint64) (sl.Value, error) { return read(row), nil }, nil
		}, c.columns[i])
		if err != nil {
			return err
		}
		c.columns[i] = column
		list := sl.NewList(column)
		list.Freeze()
		args[i+1] = list
	}
	value, err := runThread(ctx, func(thread *sl.Thread) (sl.Value, error) {
		value, err := sl.Call(thread, c.routine.fn, args, nil)
		if err != nil {
			return nil, evalError(ctx, handler, err)
		}
		return value, nil
	})
	if err != nil {
		return err
	}
	columns := []sl.Value{value}
	if c.values > 1 {
		values, ok := value.(sl.Tuple)
		if !ok || values.Len() != len(writes) {
			return moerr.NewInvalidInputf(ctx, "Starlark function %s returned %s, expected a tuple of %d sequences", handler, value.Type(), len(writes))
		}
		columns = values
	}
	for i, column := range columns {
		results, ok := sequence(column)
		if !ok {
			return moerr.NewInvalidInputf(ctx, "Starlark function %s returned %s, expected a list or tuple of %d values", handler, column.Type(), rows)
		}
		if results.Len() != rows {
			return moerr.NewInvalidInputf(ctx, "Starlark function %s returned %d values for %d rows", handler, results.Len(), rows)
		}
		for row := 0; row < rows; row++ {
			if err := writes[i](results.Index(row)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Reset drops the VECTOR argument lists; the compiled body is kept.
func (c *callable) Reset() { c.columns = nil }

func (c *callable) Free() { c.columns = nil }

// RetainedBytes is the VECTOR argument lists the instance reuses: interface
// values of 16 bytes.
func (c *callable) RetainedBytes() uint64 {
	var n uint64
	for _, column := range c.columns {
		n += uint64(cap(column)) * 16
	}
	return n
}
