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

// Package registry is where in-process UDF runtimes register: a runtime is
// chosen by a function's language, and a new execution environment is one
// registered Runtime (docs/rfcs/20261215_xcall_remote_runtime.md, sections 1
// and 8).
package registry

import (
	"context"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// Definition is a function's catalog revision, as its runtime reads it.
type Definition struct {
	Language string
	// Body is the catalog body.
	Body string
	// ArgTypes are the declared argument types.
	ArgTypes []types.Type
	// ReturnTypes are the types of the values a call returns: one, or N for
	// a function declared RETURNS (t1, ..., tN).
	ReturnTypes []types.Type
}

// Runtime is a UDF execution environment.
type Runtime interface {
	Language() string
	// Validate checks a definition at CREATE FUNCTION: the body, as its
	// first call will, and the argument and return types the language
	// exchanges.
	Validate(ctx context.Context, def Definition) error
	// Fingerprint is the integrity key of a catalog revision: its body,
	// stored argument types and return type, as the catalog stores them.
	Fingerprint(body, argTypes, returnType string) (string, error)
	// Bind compiles def for one function instance, which the evaluator
	// keeps across batches and statements.
	Bind(ctx context.Context, def Definition) (Callable, error)
}

// Callable is a bound function instance of an in-process runtime. One
// goroutine uses it at a time.
type Callable interface {
	// Call evaluates rows rows. in are the evaluator's own argument vectors,
	// read as they are (a DICT or CONST argument too) and never modified.
	// out has one result per returned value, each reset for rows rows; a nil
	// one is a value the call site does not use, which Call need not
	// produce.
	Call(ctx context.Context, in []*vector.Vector, rows int, out []vector.FunctionResultWrapper) error
	// Reset is called at statement end; the instance keeps what it compiled.
	Reset()
	// Free releases everything the instance holds. It may be called twice.
	Free()
	// RetainedBytes is the memory the instance holds outside the mpool.
	RetainedBytes() uint64
}

// Hints are how the evaluator may run the calls of a definition.
type Hints struct {
	// NullRows: the calls of a RETURNS NULL ON NULL INPUT definition answer
	// NULL for a row with a NULL argument themselves, so the evaluator passes
	// those rows on instead of taking them out first.
	NullRows bool
	// Output: the definition's callables are Outputters.
	Output bool
}

// Hinted is a Runtime with Hints for some definitions; a runtime without
// them has none.
type Hinted interface {
	Hints(def Definition) Hints
}

// Outputter is a Callable whose single result can be read without a copy.
type Outputter interface {
	// Output evaluates rows rows and returns the result: a read-only vector,
	// valid until the next Call, Output, Reset or Free.
	Output(ctx context.Context, in []*vector.Vector, rows int) (*vector.Vector, error)
}

// runtimes is written only by Register, from package init functions.
var runtimes = map[string]Runtime{}

// Register makes r the runtime of its language. It is called from an init
// function; a second runtime of a language is a programming error.
func Register(r Runtime) {
	if _, ok := runtimes[r.Language()]; ok {
		panic(fmt.Sprintf("xcall registry: runtime of language %q registered twice", r.Language()))
	}
	runtimes[r.Language()] = r
}

// Lookup is the runtime of language.
func Lookup(language string) (Runtime, bool) {
	r, ok := runtimes[language]
	return r, ok
}
