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
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
)

func reserveTaskCleanup(rt *dbutils.Runtime) (*tasks.CancellationReservation, error) {
	reserver, ok := rt.Scheduler.(tasks.CancellationReserver)
	if !ok {
		return nil, nil
	}
	reservation := reserver.ReserveCancellation()
	if reservation == nil {
		return nil, tasks.ErrSchedule
	}
	return reservation, nil
}
