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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// validate compiles source, run as the body's top level, for a handler of
// nargs arguments.
func validate(ctx context.Context, t *testing.T, source string, nargs int) error {
	t.Helper()
	_, err := compile(ctx, NewBody("", source), nargs)
	return err
}

func TestCompile(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		source string
		nargs  int
		ok     bool
	}{
		{"def main(a, b): return a", 2, true},
		{"def main(a, b=1): return a", 1, true},
		{"def main(*args): return len(args)", 3, true},
		{"def main(a, *args, k=1): return a", 2, true},
		{"main = lambda a: a", 1, true},
		// A builtin's arity cannot be checked at CREATE.
		{"main = len", 1, false},
		{"main = jq", 2, false},
		{"def main(a, b): return a", 1, false},
		{"def main(a): return a", 2, false},
		{"def main(a, *, k): return a", 1, false},
		{"def other(a): return a", 1, false},
		{"main = 1", 1, false},
		{"def main(a) return a", 1, false},
		{"x = 1 // 0\ndef main(a): return a", 1, false},
	} {
		err := validate(ctx, t, c.source, c.nargs)
		if c.ok {
			require.NoError(t, err, c.source)
		} else {
			require.Error(t, err, c.source)
		}
	}

	// A top level that never ends stops when the statement is canceled.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := validate(ctx, t, "while True:\n    pass", 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// So does a jq program, which runs outside the interpreter's own checks.
	jqCtx, jqCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer jqCancel()
	start := time.Now()
	err = validate(jqCtx, t, "x = jq('last(range(1e18))', '')\ndef main(): return x", 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 10*time.Second)
}
