// Copyright 2023 Matrix Origin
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
	"github.com/K-Phoen/grabana/axis"
	"github.com/K-Phoen/grabana/dashboard"
)

func (c *DashboardCreator) initProxyDashboard() (string, []dashboard.Option) {
	return "Proxy Metrics", []dashboard.Option{
		c.initProxyConnectionRow(),
		c.initProxyHealthRow(),
		c.initProxyHandshakeRow(),
		c.initProxyTransferDurationRow(),
		c.initProxyTransferCounterRow(),
		c.initProxyOthersRow(),
	}
}

func (c *DashboardCreator) initProxyConnectionRow() dashboard.Option {
	return dashboard.Row(
		"Proxy Connection",
		c.withMultiGraph("Connect Counter", 4,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type="accepted"`) + `[$interval]))`, "accepted"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type=~"current|closed"`) + `[$interval]))`, "closed"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type="success"`) + `[$interval]))`, "success"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type="route-fail"`) + `[$interval]))`, "route-fail"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type="common-fail"`) + `[$interval]))`, "common-fail"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type="retry"`) + `[$interval]))`, "retry"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type="select"`) + `[$interval]))`, "select"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connect_counter", `type="reject"`) + `[$interval]))`, "reject"},
			},
		),
		c.withGraph("Current Connections", 4,
			`sum(`+c.getMetricWithFilter("mo_proxy_connections_current", "")+`)`,
			"current",
			axis.Min(0)),
		c.withMultiGraph("Disconnect Counter", 4,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_disconnect_counter", `type="server"`) + `[$interval]))`, "server"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_disconnect_counter", `type="client"`) + `[$interval]))`, "client"},
			},
		),
	)
}

func (c *DashboardCreator) initProxyTransferDurationRow() dashboard.Option {
	return dashboard.Row(
		"Connection transfer duration",
		c.getHistogram("connection transfer duration",
			c.getMetricWithFilter(`mo_proxy_connection_transfer_duration_seconds_bucket`, ``),
			standardPercentiles(), 12, axis.Unit("s"), axis.Min(0)),
	)
}

func (c *DashboardCreator) initProxyHealthRow() dashboard.Option {
	return dashboard.Row(
		"Proxy CN Health",
		c.withGraph("CN Health Events", 6,
			`sum(rate(`+c.getMetricWithFilter("mo_proxy_cn_health_total", "")+`[$interval])) by (event)`,
			"{{ event }}",
			axis.Min(0)),
		c.withGraph("All CN Busy", 6,
			`sum(rate(`+c.getMetricWithFilter("mo_proxy_connect_counter", `type="cn-all-busy"`)+`[$interval])) by (`+c.by+`)`,
			"{{ "+c.by+" }}",
			axis.Min(0)),
	)
}

func (c *DashboardCreator) initProxyHandshakeRow() dashboard.Option {
	return dashboard.Row(
		"Proxy Backend Handshake",
		c.withGraph("P95 Handshake Duration", 6,
			`histogram_quantile(0.95, sum(rate(`+c.getMetricWithFilter("mo_proxy_backend_handshake_duration_seconds_bucket", "")+`[$interval])) by (le, result))`,
			"{{ result }}",
			axis.Unit("s"), axis.Min(0)),
		c.withGraph("In-flight Handshakes", 6,
			`sum(`+c.getMetricWithFilter("mo_proxy_backend_handshake_inflight", "")+`)`,
			"in-flight",
			axis.Min(0)),
	)
}

func (c *DashboardCreator) initProxyTransferCounterRow() dashboard.Option {
	return dashboard.Row(
		"Proxy Transfer",
		c.withMultiGraph("Connection Transfer Counter", 6,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connection_transfer_counter", `type="success"`) + `[$interval]))`, "success"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connection_transfer_counter", `type="fail"`) + `[$interval]))`, "fail"},
				{`sum(rate(` + c.getMetricWithFilter("mo_proxy_connection_transfer_counter", `type="abort"`) + `[$interval]))`, "abort"},
			},
		),
		c.withGraph("Backend Server Drain Counter", 6,
			`sum(rate(`+c.getMetricWithFilter("mo_proxy_drain_counter", ``)+`[$interval]))`,
			""),
	)
}

func (c *DashboardCreator) initProxyOthersRow() dashboard.Option {
	return dashboard.Row(
		"Proxy Others State",
		c.withGraph("Available Backend Server Num", 3,
			`sum(rate(`+c.getMetricWithFilter("mo_proxy_available_backend_server_num", "")+`[$interval]))`,
			""),
		c.withGraph("Transfer Queue Size", 3,
			`sum(rate(`+c.getMetricWithFilter("mo_proxy_transfer_queue_size", "")+`[$interval]))`,
			""),
		c.withGraph("Connections Need To Transfer", 3,
			`sum(rate(`+c.getMetricWithFilter("mo_proxy_connections_need_to_transfer", "")+`[$interval]))`,
			""),
		c.withGraph("Connections In Transfer Intent State", 3,
			`sum(rate(`+c.getMetricWithFilter("mo_proxy_connections_transfer_intent", "")+`[$interval]))`,
			""),
	)
}
