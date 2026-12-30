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

package merge

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
)

type unloadTestTable struct {
	catalog.MergeTable
	idle, unloaded bool
}

func (t *unloadTestTable) SetMergeIdle(idle bool) { t.idle = idle }
func (t *unloadTestTable) Pin() bool              { return !t.unloaded && t.MergeTable.Pin() }

func TestSchedulerFollowsUnloadedTables(t *testing.T) {
	newTable := func() *unloadTestTable {
		return &unloadTestTable{MergeTable: newObjectOpsTestTable(1, 1001)}
	}
	table := newTable()
	sched := newObjectOpsTestScheduler(table)
	supp := sched.supps[1001]
	check := func() {
		sched.drainCatalogRequests()
		sched.drainPendingObjectOps()
		sched.doSched(sched.generation.Load(), supp.todo)
	}
	requireRemoved := func() {
		require.Empty(t, sched.supps)
		require.Empty(t, sched.pendingOneShots)
		require.Zero(t, sched.pq.Len())
	}

	// A table is idle after a check, until something changes.
	require.False(t, table.idle)
	check()
	require.True(t, table.idle)
	sched.OnCreateNonAppendObject(table)
	require.False(t, table.idle)
	check()
	require.True(t, table.idle)

	// A table with work that only the scheduler knows is not idle.
	sched.handleSwitch(MMsgSwitch{On: false, Table: table})
	require.False(t, table.idle)
	check()
	require.False(t, table.idle)
	sched.handleSwitch(MMsgSwitch{On: true, Table: table})
	supp.mergingTaskCnt.Add(1)
	check()
	require.False(t, table.idle)
	supp.mergingTaskCnt.Add(-1)
	check()
	require.True(t, table.idle)

	// The catalog can ask for a check now.
	now := sched.clock.Now()
	require.True(t, supp.todo.readyAt.After(now))
	sched.OnTableNeedsCheck(table)
	sched.drainCatalogRequests()
	require.Equal(t, now, supp.todo.readyAt)

	// Its settings are there again when it is opened again. A late message of
	// the old entry does not remove the new one.
	trigger := NewMMsgTaskTrigger(table).WithVacuumCheck(DefaultVacuumOpts)
	sched.handleConfig(MMsgConfig{ID: 1001, Trigger: trigger, CommitTS: types.BuildTS(5, 0)})
	settings := trigger.settings()
	require.Equal(t, settings, supp.baseTrigger)
	check()
	// The settings do not keep the entry in memory.
	require.Nil(t, supp.baseTrigger.table)
	require.Nil(t, sched.configs[1001].Trigger.table)
	require.Nil(t, sched.defaultTrigger.table)
	sched.OnTableNeedsCheck(table)
	sched.OnUnloadTable(table)
	sched.drainCatalogRequests()
	requireRemoved()
	opened := newTable()
	sched.handleAddTable(opened)
	supp = sched.supps[1001]
	require.Equal(t, settings, supp.baseTrigger)
	sched.OnUnloadTable(table)
	sched.drainCatalogRequests()
	require.Same(t, supp, sched.supps[1001])

	// Settings can change while the table is not open, also out of order.
	sched.OnUnloadTable(opened)
	sched.drainCatalogRequests()
	requireRemoved()
	sched.handleConfig(MMsgConfig{ID: 1001, CommitTS: types.BuildTS(4, 0)})
	require.Equal(t, settings, sched.configs[1001].Trigger)
	sched.handleConfig(MMsgConfig{ID: 1001, CommitTS: types.BuildTS(6, 0)})
	sched.handleConfig(MMsgConfig{ID: 1001, Trigger: trigger, CommitTS: types.BuildTS(5, 0)})
	opened = newTable()
	sched.handleAddTable(opened)
	supp = sched.supps[1001]
	require.Nil(t, supp.baseTrigger)

	// A check that is faster than the message.
	opened.unloaded = true
	check()
	requireRemoved()
}

func TestUnloadedTableInRunningScheduler(t *testing.T) {
	table := &unloadTestTable{MergeTable: newObjectOpsTestTable(1, 1001)}
	sched := newObjectOpsTestScheduler(table)
	sched.Start()
	defer sched.Stop()
	sched.OnUnloadTable(table)
	require.Eventually(t, func() bool {
		return requireQuery(t, sched, table).NotExists
	}, 10*time.Second, time.Millisecond)
}
