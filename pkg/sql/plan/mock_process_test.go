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

package plan

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestMockCompilerContextTableIDs(t *testing.T) {
	ctx := NewMockCompilerContext(false)
	require.Len(t, ctx.id2name, len(ctx.tables), "shadowed tables must not retain lookup IDs")
	for name, table := range ctx.tables {
		if !catalog.IsSystemTableByName(name) {
			require.Greater(t, table.TblId, uint64(catalog.MO_RESERVED_MAX), name)
		}
		ref, resolved, err := ctx.ResolveById(table.TblId, nil)
		require.NoError(t, err)
		require.NotNil(t, resolved, name)
		require.Equal(t, name, resolved.Name)
		require.NotNil(t, ref, name)
		require.Equal(t, int64(table.TblId), ref.Obj, name)
	}
}

func TestMockCompilerContextReusesProcess(t *testing.T) {
	tests := []struct {
		name string
		ctx  *MockCompilerContext
	}{
		{name: "constructor", ctx: NewMockCompilerContext(false)},
		{name: "literal", ctx: &MockCompilerContext{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertMockCompilerContextReusesProcess(t, test.ctx)
		})
	}
}

func TestCopiedMockCompilerContextReusesProcess(t *testing.T) {
	original := NewEmptyCompilerContext()
	copied := *original

	proc := original.GetProcess()
	cleanupMockProcess(t, proc)
	require.Same(t, proc, copied.GetProcess())
	copiedAfterInit := *original
	require.Same(t, proc, copiedAfterInit.GetProcess())
}

func TestMockCompilerContextProcessIsolationAndOverride(t *testing.T) {
	first, second := NewEmptyCompilerContext(), NewEmptyCompilerContext()
	firstProc, secondProc := first.GetProcess(), second.GetProcess()
	cleanupMockProcess(t, firstProc)
	cleanupMockProcess(t, secondProc)
	require.NotSame(t, firstProc, secondProc)
	replacement := &process.Process{}
	first.GetProcessFunc = func() *process.Process { return replacement }
	require.Same(t, replacement, first.GetProcess())
}

func assertMockCompilerContextReusesProcess(t *testing.T, ctx *MockCompilerContext) {
	const workers = 16

	results := make(chan *process.Process, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- ctx.GetProcess()
		}()
	}
	wg.Wait()
	close(results)

	first := ctx.GetProcess()
	cleanupMockProcess(t, first)
	for result := range results {
		require.Same(t, first, result)
	}
}

func cleanupMockProcess(t *testing.T, proc *process.Process) {
	t.Helper()
	t.Cleanup(func() {
		proc.Free()
		proc.GetFileService().Close(context.Background())
		mpool.DeleteMPool(proc.GetMPool())
	})
}
