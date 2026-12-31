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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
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
