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

package v2

var (
	QueryScheduleDecisionCounter = sqlMetrics.counterVec(
		"query_schedule_decision_total", "Total number of query scheduling decisions.",
		"exec_type", "current_cn_policy", "reason", "result",
	)

	QueryScheduleWorkerHistogram = sqlMetrics.histogramVec(
		"query_schedule_workers", "Worker counts observed at each query scheduling stage.",
		[]float64{0, 1, 2, 4, 8, 16, 32, 64, 128, 256}, "kind",
	)

	QueryScheduleDroppedWorkerCounter = sqlMetrics.counterVec(
		"query_schedule_dropped_workers_total", "Total number of query workers dropped by scheduling reason.",
		"reason",
	)

	QueryScheduleSelectedWorkerFailureCounter = sqlMetrics.counterVec(
		"query_schedule_selected_worker_failures_total", "Total number of selected workers rejected by final route validation.",
		"reason",
	)

	ScanScheduleDecisionCounter = sqlMetrics.counterVec(
		"scan_schedule_decision_total", "Total number of scan scheduling decisions.",
		"reason", "query_reason", "local_only", "has_stats", "force_single", "force_one_cn",
	)

	ScanScheduleInputHistogram = sqlMetrics.histogramVec(
		"scan_schedule_input", "Inputs and worker counts observed for scan scheduling decisions.",
		[]float64{0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 4096, 16384}, "kind",
	)
)

func initScheduleMetrics() {
	registry.MustRegister(QueryScheduleDecisionCounter)
	registry.MustRegister(QueryScheduleWorkerHistogram)
	registry.MustRegister(QueryScheduleDroppedWorkerCounter)
	registry.MustRegister(QueryScheduleSelectedWorkerFailureCounter)
	registry.MustRegister(ScanScheduleDecisionCounter)
	registry.MustRegister(ScanScheduleInputHistogram)
}
