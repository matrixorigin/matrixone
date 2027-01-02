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

const sqlMetrics subsystem = "sql"

var UpdatePlannerRouteCounter = sqlMetrics.counterVec(
	"update_planner_route_total", "Total number of UPDATE planner routing decisions.",
	"planner", "reason", "result",
)

func initSQLMetrics() {
	registry.MustRegister(UpdatePlannerRouteCounter)
}
