// Copyright 2021 - 2024 Matrix Origin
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

const statsMetrics subsystem = "stats"

var (
	statsTriggerCounter         = statsMetrics.counterVec("trigger_count", "Total count of stats trigger.", "type")
	StatsTriggerForcedCounter   = statsTriggerCounter.WithLabelValues("forced")
	StatsTriggerUnforcedCounter = statsTriggerCounter.WithLabelValues("unforced")
	StatsTriggerConsumeCounter  = statsTriggerCounter.WithLabelValues("consume")

	StatsTriggerQueueSizeGauge = statsMetrics.gauge("trigger_queue_size", "Size of stats trigger queue size.")

	StatsUpdateDurationHistogram = statsMetrics.histogram(
		"update_duration_seconds", "Histogram of stats update duration.",
		getDurationBuckets(),
	)

	StatsUpdateBlockCounter = statsMetrics.counter("update_block_count", "Total number of stats update block count.")
)
