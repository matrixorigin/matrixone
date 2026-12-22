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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRoutineRun(t *testing.T) {
	ctx := context.Background()
	// With no arguments the input is the empty array.
	routine, err := compile(ctx, NewBody(". == []", nil))
	require.NoError(t, err)
	v, err := routine.run(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, true, v)
	// $ENV is empty: the program cannot see the server's environment.
	routine, err = compile(ctx, NewBody("$ENV | length", nil))
	require.NoError(t, err)
	v, err = routine.run(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 0, v)
}

func TestJqRoutineCancel(t *testing.T) {
	routine, err := compile(context.Background(), NewBody("last(range(1e18))", nil))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = routine.run(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 10*time.Second)
}
