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
	"fmt"
	"time"
)

func (rm *RoutineManager) statisticsText(now time.Time) string {
	var uptime int64
	var threads int
	var questions uint64
	if rm != nil {
		if !rm.startedAt.IsZero() {
			uptime = max(0, int64(now.Sub(rm.startedAt)/time.Second))
		}
		threads = rm.clientCount()
		questions = rm.questions.Load()
	}

	var rate float64
	if uptime > 0 {
		rate = float64(questions) / float64(uptime)
	}
	// MatrixOne has no MySQL table-cache counters. Keep those fields numeric
	// so mysqladmin and mysqlnd can parse the same single-packet layout.
	return fmt.Sprintf("Uptime: %d  Threads: %d  Questions: %d  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: %.3f",
		uptime, threads, questions, rate)
}
