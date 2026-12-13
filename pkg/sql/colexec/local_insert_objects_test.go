// Copyright 2022 Matrix Origin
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

package colexec

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/stretchr/testify/require"
)

type blockedObjectDelete struct {
	fileservice.FileService
	blocked string
	cancel  context.CancelFunc
	deleted []string
}

func (f *blockedObjectDelete) Delete(ctx context.Context, paths ...string) error {
	if paths[0] == f.blocked {
		f.cancel()
		return ctx.Err()
	}
	f.deleted = append(f.deleted, paths...)
	return nil
}

func TestLocalInsertObjectsTimeoutDoesNotStarveOtherDeletes(t *testing.T) {
	ctx := t.Context()
	const blocked = "retained/object-name"
	healthy := objectio.MockObjectName()
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	fs := &blockedObjectDelete{blocked: blocked, cancel: cancel}
	registry := NewLocalInsertObjectRegistry(ctx, fs, 2)
	// Start with the timed-out delete first and exercise the collector directly.
	registry.garbage.PushBack(blocked)
	registry.garbage.PushBack(healthy.String())
	registry.used = registry.garbage.Len()
	require.Equal(t, 2, registry.collect(attempt))
	nextAttempt, nextCancel := context.WithCancel(ctx)
	defer nextCancel()
	fs.cancel = nextCancel
	require.Equal(t, 1, registry.collect(nextAttempt))
	require.Equal(t, []string{healthy.String()}, fs.deleted)
	require.Equal(t, 1, registry.used)
	require.Equal(t, blocked, registry.garbage.Front().Value)
}

type interruptedObjectDelete struct {
	fileservice.FileService
	started chan struct{}
	retried []string
}

func (f *interruptedObjectDelete) Delete(ctx context.Context, paths ...string) error {
	select {
	case <-f.started:
		f.retried = append(f.retried, paths...)
		return nil
	default:
		close(f.started)
		<-ctx.Done()
		return ctx.Err()
	}
}

func TestLocalInsertObjectsShutdownRetriesInterruptedDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fs := &interruptedObjectDelete{started: make(chan struct{})}
	r := NewLocalInsertObjectRegistry(ctx, fs, 1)
	const name = "pending/object_00007"
	r.RetainUnpublishedObjects([]string{name})
	select {
	case <-fs.started:
	case <-ctx.Done():
		t.Fatal("cleanup worker did not start")
	}
	require.Error(t, r.CheckCleanupCapacity())
	require.NoError(t, r.Close(ctx))
	require.NoError(t, r.Close(ctx))
	require.Error(t, r.CheckCleanupCapacity())
	require.Equal(t, []string{name}, fs.retried)
}
