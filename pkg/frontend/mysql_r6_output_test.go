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

package frontend

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func TestMySQLRoutineR6OutputPublication(t *testing.T) {
	t.Run("first_publication", func(t *testing.T) {
		client := &Session{}
		scope := &procedureExecutionScope{diagnostics: client}
		in := &Interpreter{procedure: scope}
		require.NotPanics(t, func() {
			require.NoError(t, in.withProcedureOutputs(false, func() error {
				scope.outputs.user["s"] = &UserDefinedVar{Value: uint64(1)}
				return nil
			}))
		})
		got, err := client.GetUserDefinedVar("s")
		require.NoError(t, err)
		require.Equal(t, uint64(1), got.Value)
	})

	t.Run("atomic_batch", func(t *testing.T) {
		old := &UserDefinedVar{Value: uint64(0)}
		next := &UserDefinedVar{Value: uint64(3), Type: types.T_uint64.ToType(), SetMembers: ",a"}
		client := &Session{userDefinedVars: map[string]*UserDefinedVar{"x": old, "y": old}}
		scope := &procedureExecutionScope{diagnostics: client}
		in := &Interpreter{procedure: scope}
		snapshot := func() (*UserDefinedVar, *UserDefinedVar) {
			client.mu.Lock()
			defer client.mu.Unlock()
			return client.userDefinedVars["x"], client.userDefinedVars["y"]
		}
		staged, commit, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			done <- in.withProcedureOutputs(false, func() error {
				scope.outputs.user["x"], scope.outputs.user["y"] = next, next
				close(staged)
				<-commit
				return nil
			})
		}()
		<-staged
		beforeX, beforeY := snapshot()
		close(commit)
		// A reader holding the session lock can see either batch, never a mix.
		mixed := false
		for range 32 {
			x, y := snapshot()
			mixed = mixed || x != y
		}
		require.NoError(t, <-done)
		require.Same(t, old, beforeX)
		require.Same(t, old, beforeY)
		require.False(t, mixed)
		x, y := snapshot()
		require.Same(t, next, x)
		require.Same(t, next, y)
	})

	t.Run("starlark_display", func(t *testing.T) {
		value := &UserDefinedVar{Value: uint64(3), Type: types.T_uint64.ToType(), SetMembers: ",a"}
		scope := &procedureExecutionScope{outputs: &setVariableOverlay{user: map[string]*UserDefinedVar{"s": value}}}
		in := &Interpreter{ctx: t.Context(), procedure: scope}
		si := &starlarkInterpreter{interp: in}
		require.Equal(t, "a", si.llmGetVar("s", ""))
		require.Equal(t, uint64(3), value.Value)
		value.Value = uint64(4)
		_, err := in.starlarkUserVar("s")
		require.ErrorContains(t, err, "overflow set boundary")
		value.Value = nil
		got, err := in.starlarkUserVar("s")
		require.NoError(t, err)
		require.Nil(t, got.Value)
	})
}
