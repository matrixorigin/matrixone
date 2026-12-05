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

package txnentries

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	iops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/ops/base"
	ops "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks/worker"
	"github.com/stretchr/testify/require"
)

type cleanupReservationScheduler struct {
	*tasks.BaseScheduler
	tasks.TaskScheduler
}

func (s *cleanupReservationScheduler) ScheduleScopedFn(
	ctx *tasks.Context,
	taskType tasks.TaskType,
	scope *common.ID,
	fn func() error,
) (tasks.Task, error) {
	task := tasks.NewScopedFnTask(ctx, taskType, scope, fn)
	return task, s.BaseScheduler.Schedule(task)
}

func (s *cleanupReservationScheduler) Start() { s.BaseScheduler.Start() }
func (s *cleanupReservationScheduler) Stop()  { s.BaseScheduler.Stop() }
func (s *cleanupReservationScheduler) Schedule(t tasks.Task) error {
	return s.BaseScheduler.Schedule(t)
}

type nonClosingScopedDispatcher struct {
	*tasks.BaseScopedDispatcher
}

func (nonClosingScopedDispatcher) Close() error { return nil }

type blockingDeleteFS struct {
	fileservice.FileService
	target  string
	started chan<- struct{}
	release <-chan struct{}
}

func (fs *blockingDeleteFS) Delete(ctx context.Context, filePaths ...string) error {
	if len(filePaths) == 1 && filePaths[0] == fs.target {
		fs.started <- struct{}{}
		select {
		case <-fs.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fs.FileService.Delete(ctx, filePaths...)
}

func TestMergeRollbackWithReservationDoesNotBlockCaller(t *testing.T) {
	ctx := context.Background()
	baseFS, name, _ := writeCleanupTestFile(t, ctx)
	deleteStarted := make(chan struct{}, 1)
	releaseCleanup := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCleanup) }) }
	defer release()
	fs := &blockingDeleteFS{
		FileService: baseFS,
		target:      name,
		started:     deleteStarted,
		release:     releaseCleanup,
	}

	handler := tasks.NewBaseEventHandler(ctx, "io-full")
	handler.OpC = make(chan iops.IOp, 1)
	handler.State.Store(ops.RUNNING)
	require.True(t, handler.SendOp(tasks.NewFnTask(&tasks.Context{}, tasks.MockTask, func() error { return nil })))
	dispatcher := &nonClosingScopedDispatcher{BaseScopedDispatcher: tasks.NewBaseScopedDispatcher(nil)}
	dispatcher.AddHandle(handler)
	scheduler := &cleanupReservationScheduler{BaseScheduler: tasks.NewBaseScheduler(ctx, "scheduler")}
	scheduler.RegisterDispatcher(tasks.IOTask, dispatcher)
	scheduler.Start()
	defer scheduler.Stop()

	var reservations []*tasks.CancellationReservation
	for {
		reservation := scheduler.ReserveCancellation()
		if reservation == nil {
			break
		}
		reservations = append(reservations, reservation)
	}
	require.NotEmpty(t, reservations)
	defer func() {
		for _, reservation := range reservations {
			reservation.Release()
		}
	}()

	slowStarted := make(chan struct{}, len(reservations)-1)
	slowCleanup := func() error {
		slowStarted <- struct{}{}
		<-releaseCleanup
		return nil
	}
	for i := 1; i < len(reservations); i++ {
		_, err := scheduler.ScheduleScopedFn(&tasks.Context{
			CancelCB:          slowCleanup,
			CancelReservation: reservations[i],
		}, tasks.IOTask, nil, slowCleanup)
		require.NoError(t, err)
	}
	for i := 1; i < len(reservations); i++ {
		select {
		case <-slowStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("background cleanup did not start")
		}
	}

	rt := &dbutils.Runtime{Fs: fs, Scheduler: scheduler}
	rollbackDone := make(chan error, 1)
	go func() {
		rollbackDone <- scheduleMergeOutputCleanup(rt, []string{name}, reservations[0])
	}()
	select {
	case <-deleteStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("rollback deletion did not start")
	}
	select {
	case err := <-rollbackDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("rollback caller blocked behind slow file deletion")
	}

	release()
	scheduler.Stop()
	_, err := fs.StatFile(ctx, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "stat error: %v", err)
}
