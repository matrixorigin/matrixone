// Copyright 2021-2024 Matrix Origin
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

package dashboard

import (
	"github.com/K-Phoen/grabana/dashboard"
)

func (c *DashboardCreator) initShardingDashboard() (string, []dashboard.Option) {
	return "Sharding Metrics", []dashboard.Option{
		c.initShardingOverviewRow(),
		c.initShardingScheduleRow(),
	}
}

func (c *DashboardCreator) initShardingOverviewRow() dashboard.Option {
	return dashboard.Row(
		"Replica Overview",
		c.withMultiGraph("Replica Count", 6,
			[]series{{`sum(` + c.getMetricWithFilter("mo_sharding_replica_count", ``) + `)`, "replicas"}}),

		c.withMultiGraph("Replica Reads", 6,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_replica_read_total", `type="local"`) + `[$interval]))`, "local-read"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_replica_read_total", `type="remote"`) + `[$interval]))`, "remote-read"},
			}),
	)
}

func (c *DashboardCreator) initShardingScheduleRow() dashboard.Option {
	return dashboard.Row(
		"Schedule Overview",
		c.withMultiGraph("TN Schedule", 6,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="allocate"`) + `[$interval]))`, "allocate"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="re-allocate"`) + `[$interval]))`, "re-allocate"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="balance"`) + `[$interval]))`, "balance"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="skip-no-cn"`) + `[$interval]))`, "skip-no-cn"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="skip-freeze-cn"`) + `[$interval]))`, "skip-freeze-cn"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="apply-add"`) + `[$interval]))`, "apply-add"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="apply-delete"`) + `[$interval]))`, "apply-delete"},
				{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_replica_total", `type="apply-delete-all"`) + `[$interval]))`, "apply-delete-all"},
			}),

		c.withMultiGraph("Freeze CN", 6,
			[]series{{`sum(rate(` + c.getMetricWithFilter("mo_sharding_schedule_freeze_cn_count", ``) + `[$interval]))`, "freeze-cn-count"}}),
	)
}
