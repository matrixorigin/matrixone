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

const mongodbMetrics subsystem = "mongodb"

var (
	MongoDBScanDocumentsCounter   = mongodbMetrics.counter("scan_documents_total", "MongoDB documents converted by MongoScan.")
	MongoDBScanRawBytesCounter    = mongodbMetrics.counter("scan_raw_bytes_total", "Raw BSON bytes converted by MongoScan.")
	MongoDBConversionErrorCounter = mongodbMetrics.counter(
		"conversion_errors_total", "BSON values mapped to NULL by MongoDB try_null conversion.",
	)
	MongoDBCursorEventCounter = mongodbMetrics.counterVec(
		"cursor_events_total", "MongoDB cursor lifecycle outcomes without source-identifying labels.",
		"event",
	)
	MongoDBPhaseDurationHistogram = mongodbMetrics.histogramVec(
		"phase_duration_seconds", "MongoDB source wait and BSON decode/vector append time.",
		getDurationBuckets(), "phase",
	)
	MongoDBDriverCommandCounter = mongodbMetrics.counterVec(
		"driver_commands_total", "MongoDB driver command attempts and outcomes with bounded command labels.",
		"command", "outcome",
	)
	MongoDBDriverCommandDurationHistogram = mongodbMetrics.histogramVec(
		"driver_command_duration_seconds", "MongoDB driver command duration without namespace, endpoint, or query labels.",
		getDurationBuckets(), "command", "outcome",
	)
	MongoDBRetryableFindCounter = mongodbMetrics.counter(
		"retryable_find_failures_total", "Find command attempts that failed with a retryable network error.",
	)
	MongoDBPoolEventCounter = mongodbMetrics.counterVec(
		"pool_events_total", "MongoDB driver connection-pool events with bounded labels.",
		"event", "reason",
	)
	MongoDBPoolEventDurationHistogram = mongodbMetrics.histogramVec(
		"pool_event_duration_seconds", "MongoDB connection-pool checkout and connection event duration.",
		getDurationBuckets(), "event",
	)
	MongoDBPoolCheckedOutGauge = mongodbMetrics.gauge(
		"pool_checked_out_connections", "MongoDB driver connections currently checked out across CN-local clients.",
	)
	MongoDBSelectedServerRoleCounter = mongodbMetrics.counterVec(
		"selected_server_roles_total", "MongoDB commands by selected server role; endpoint identity is never exported.",
		"role",
	)
	MongoDBServerHeartbeatDurationHistogram = mongodbMetrics.histogramVec(
		"server_heartbeat_duration_seconds", "MongoDB server heartbeat duration and outcome without endpoint labels.",
		getDurationBuckets(), "outcome",
	)
)
