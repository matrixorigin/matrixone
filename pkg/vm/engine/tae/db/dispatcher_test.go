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

package db

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

func TestDispatcherScopeConflicts(t *testing.T) {
	dispatcher := newAsyncJobDispatcher()
	defer dispatcher.Close()
	newTask := func(scopes ...model.ID) tasks.MScopedTask {
		return tasks.NewMultiScopedFnTask(nil, tasks.DataCompactionTask, scopes, func() error { return nil })
	}
	// start is TryDispatch without a handler, so a task runs until finish.
	start := func(task tasks.MScopedTask) error {
		if err := dispatcher.checkConflictLocked(task.Scopes()); err != nil {
			return err
		}
		dispatcher.addScopesLocked(task.Scopes())
		return nil
	}
	finish := dispatcher.OnExecDone

	segment := objectio.NewSegmentid()
	block1, block2 := objectio.NewBlockid(segment, 1, 0), objectio.NewBlockid(segment, 1, 1)
	table1, table2 := model.ID{TableID: 1}, model.ID{TableID: 2}
	inTable1 := model.ID{TableID: 1, BlockID: *block1}
	other := model.ID{TableID: 1, BlockID: *block2}

	blockTask := newTask(inTable1, table2)
	require.NoError(t, start(blockTask))
	require.ErrorIs(t, start(newTask(inTable1)), tasks.ErrScheduleScopeConflict)
	require.ErrorIs(t, start(newTask(table1)), tasks.ErrScheduleScopeConflict, "the whole table")
	require.ErrorIs(t, start(newTask(model.ID{TableID: 3}, table2)), tasks.ErrScheduleScopeConflict, "the second scope")
	otherTask := newTask(other)
	require.NoError(t, start(otherTask), "another block")
	require.NoError(t, start(newTask(model.ID{TableID: 3})), "a denied task must leave nothing")

	finish(blockTask)
	require.NoError(t, start(newTask(table2)))
	require.ErrorIs(t, start(newTask(table1)), tasks.ErrScheduleScopeConflict, "the other block is still busy")
	finish(otherTask)
	require.NotContains(t, dispatcher.actives, uint64(1))
	require.NoError(t, start(newTask(table1)))
}

// Small flushes run although large ones keep all their workers busy, and more of
// them at the same time.
func TestSmallFlushesHaveTheirOwnWorkers(t *testing.T) {
	const workers = 2
	s := newTaskScheduler(&DB{Opts: &options.Options{Ctx: t.Context()}}, workers, 1)
	defer s.Stop()
	release := make(chan struct{})
	defer close(release)
	start := func(table uint64, taskType tasks.TaskType) <-chan struct{} {
		started := make(chan struct{})
		require.NoError(t, s.Schedule(tasks.NewMultiScopedFnTask(nil, taskType, []model.ID{{TableID: table}}, func() error {
			close(started)
			<-release
			return nil
		})))
		return started
	}
	waitFor := func(started <-chan struct{}) {
		select {
		case <-started:
		case <-time.After(time.Minute):
			require.FailNow(t, "the flush did not start")
		}
	}
	for table := range uint64(workers) {
		waitFor(start(table, tasks.FlushTableTailTask))
	}
	for table := range uint64(4 * workers) {
		waitFor(start(100+table, tasks.FlushSmallTableTailTask))
	}
	blocked := tasks.NewMultiScopedFnTask(nil, tasks.FlushTableTailTask, []model.ID{{TableID: 100}}, func() error { return nil })
	require.ErrorIs(t, s.Schedule(blocked), tasks.ErrScheduleScopeConflict, "both kinds have the same scopes")
}
