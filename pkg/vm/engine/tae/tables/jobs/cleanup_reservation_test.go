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

package jobs

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/stretchr/testify/require"
)

type cleanupReserverScheduler struct {
	tasks.TaskScheduler
	*tasks.BaseScheduler
}

func (s cleanupReserverScheduler) Start() { s.BaseScheduler.Start() }
func (s cleanupReserverScheduler) Stop()  { s.BaseScheduler.Stop() }
func (s cleanupReserverScheduler) Schedule(task tasks.Task) error {
	return s.BaseScheduler.Schedule(task)
}

func fillCleanupReservations(t *testing.T) (*dbutils.Runtime, func()) {
	scheduler := tasks.NewBaseScheduler(context.Background(), "full-cleanup")
	var reservations []*tasks.CancellationReservation
	for {
		reservation := scheduler.ReserveCancellation()
		if reservation == nil {
			break
		}
		reservations = append(reservations, reservation)
	}
	require.NotEmpty(t, reservations)
	release := func() {
		for _, reservation := range reservations {
			reservation.Release()
		}
	}
	return &dbutils.Runtime{Scheduler: cleanupReserverScheduler{BaseScheduler: scheduler}}, release
}

func TestMergeTaskRejectsBeforeOutputWhenCleanupCapacityFull(t *testing.T) {
	rt, release := fillCleanupReservations(t)
	defer release()
	task := &mergeObjectsTask{rt: rt}
	require.ErrorIs(t, task.Execute(context.Background()), tasks.ErrSchedule)
	require.Empty(t, task.createdOutputNames)
}

func TestFlushTaskRejectsBeforeOutputWhenCleanupCapacityFull(t *testing.T) {
	rt, release := fillCleanupReservations(t)
	defer release()
	task := &flushTableTailTask{rt: rt}
	require.ErrorIs(t, task.Execute(context.Background()), tasks.ErrSchedule)
	require.Empty(t, task.createdMergedObjectName)
	require.Empty(t, task.createdMergedTombstoneName)
}
