// Copyright 2021 Matrix Origin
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

package jobs

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/stretchr/testify/require"
)

// Block Write after observing cancellation until the test lets the backend return.
type drainingFileService struct {
	fileservice.FileService
	entered, canceled, finish chan struct{}
}

func (fs *drainingFileService) Write(ctx context.Context, v fileservice.IOVector) error {
	fs.entered <- struct{}{}
	<-ctx.Done()
	fs.canceled <- struct{}{}
	<-fs.finish
	return ctx.Err()
}

func TestAbortSnapshotWrites(t *testing.T) {
	base, err := fileservice.NewMemoryFS("draining", fileservice.CacheConfig{}, nil)
	require.NoError(t, err)
	fs := &drainingFileService{base, make(chan struct{}, 2), make(chan struct{}, 2), make(chan struct{})}
	finish := sync.OnceFunc(func() { close(fs.finish) })
	defer finish()
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	await := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	newTask := func() *flushObjTask {
		table := catalog.MockStaloneTableEntry(42, catalog.MockSchema(1, 0))
		meta := catalog.NewStandaloneObject(table, types.TS{}, false)
		bat := containers.MockBatch([]types.Type{types.T_int32.ToType()}, 3, 0, nil)
		return NewFlushObjTask(tasks.WaitableCtx, 0, []uint16{0}, fs, meta, bat, "test")
	}
	a, b, pending := newTask(), newTask(), newTask()
	result := make(chan error, 2)
	go func() { result <- a.Execute(ctx) }()
	go func() { result <- b.Execute(ctx) }()
	await(fs.entered)
	await(fs.entered)
	done := make(chan struct{})
	go func() {
		abortSnapshotWrites([]*flushObjTask{a, nil}, []*flushObjTask{pending, b})
		close(done)
	}()
	await(fs.canceled)
	await(fs.canceled)
	select {
	case <-done:
		t.Fatal("abort returned before both writes drained")
	default:
	}
	finish()
	await(done)
	require.ErrorIs(t, <-result, context.Canceled)
	require.ErrorIs(t, <-result, context.Canceled)
	require.NoError(t, pending.Execute(ctx))
	require.Empty(t, fs.entered)
}

// Exercise both orderings of Execute taking ownership and abort retiring the batch.
func TestSnapshotWriteStartDuringAbort(t *testing.T) {
	fs, err := fileservice.NewMemoryFS("start-race", fileservice.CacheConfig{}, nil)
	require.NoError(t, err)
	for i := 0; i < 50; i++ {
		table := catalog.MockStaloneTableEntry(42, catalog.MockSchema(1, 0))
		meta := catalog.NewStandaloneObject(table, types.TS{}, false)
		bat := containers.MockBatch([]types.Type{types.T_int32.ToType()}, 3, 0, nil)
		task := NewFlushObjTask(tasks.WaitableCtx, 0, []uint16{0}, fs, meta, bat, "start-race")
		start := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			<-start
			result <- task.Execute(context.Background())
		}()
		close(start)
		abortSnapshotWrites([]*flushObjTask{task})
		if err := <-result; err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}
		require.Nil(t, task.data)
	}
}
