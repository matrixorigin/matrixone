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
	"sync/atomic"
	"time"
)

// frontendStartTime is when this CN's frontend package was initialized. It is
// the reference point for the Uptime reported by COM_STATISTICS.
var frontendStartTime = time.Now()

// frontendQuestions counts the client statements executed by this CN
// (COM_QUERY, COM_INIT_DB, COM_FIELD_LIST and every native COM_STMT_EXECUTE;
// a native COM_STMT_PREPARE is not counted), mirroring MySQL's global
// Questions status counter for COM_STATISTICS.
var frontendQuestions atomic.Uint64

// formatComStatistics renders the COM_STATISTICS reply in the layout MySQL
// uses (sql/sql_parse.cc), so clients such as mysqli::stat() and
// `mysqladmin status` can parse Uptime, Threads and Questions.
func formatComStatistics(uptime time.Duration, threads int, questions uint64) string {
	seconds := uint64(uptime / time.Second)
	if seconds == 0 {
		seconds = 1
	}
	qpsMilli := questions * 1000 / seconds
	return fmt.Sprintf("Uptime: %d  Threads: %d  Questions: %d  Slow queries: 0  Opens: 0  Flush tables: 0  Open tables: 0  Queries per second avg: %d.%03d",
		seconds, threads, questions, qpsMilli/1000, qpsMilli%1000)
}

// comStatisticsText builds the statistics line for the session's CN.
func comStatisticsText(ses *Session) string {
	threads := 0
	if ses != nil {
		if rm := ses.getRoutineManager(); rm != nil {
			threads = rm.clientCount()
		}
	}
	if threads == 0 {
		// The caller itself is connected.
		threads = 1
	}
	return formatComStatistics(time.Since(frontendStartTime), threads, frontendQuestions.Load())
}
