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

func (c *DashboardCreator) initFrontendDashboard() (string, []dashboard.Option) {
	return "Frontend Metrics", []dashboard.Option{
		c.initFrontendAcceptConnectionDuration(),
		c.initFrontendRoutineAndRequestCount(),
		c.initFrontendResolveDuration(),
		c.initFrontendCreateAccount(),
		c.initFrontendPubSubDuration(),
		c.initFrontendSQLLength(),
		// Note: CDC metrics moved to CDC dashboard,
	}
}

func (c *DashboardCreator) initFrontendAcceptConnectionDuration() dashboard.Option {
	return dashboard.Row(
		"Accept Connection Duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="created"`), "created"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="establish"`), "establish"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="upgradeTLS"`), "upgradeTLS"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="authenticate"`), "authenticate"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="check-tenant"`), "check-tenant"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="check-user"`), "check-user"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="check-role"`), "check-role"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="check-dbname"`), "check-dbname"},
				{c.getMetricWithFilter(`mo_frontend_accept_connection_duration_bucket`, `label="init-global-sys-var"`), "init-global-sys-var"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initFrontendRoutineAndRequestCount() dashboard.Option {
	return dashboard.Row(
		"Routine and request count",
		c.withMultiGraph("Routine Count", 6,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter(`mo_frontend_routine_count`, `label="created"`) + `[$interval]))`, "created"},
				{`sum(rate(` + c.getMetricWithFilter(`mo_frontend_routine_count`, `label="close"`) + `[$interval]))`, "close"},
			}),
		c.withMultiGraph("Request Count", 6,
			[]series{
				{`sum(rate(` + c.getMetricWithFilter(`mo_frontend_request_count`, `label="start-handle"`) + `[$interval]))`, "start-handle"},
				{`sum(rate(` + c.getMetricWithFilter(`mo_frontend_request_count`, `label="end-handle"`) + `[$interval]))`, "end-handle"},
			}),
	)
}

func (c *DashboardCreator) initFrontendResolveDuration() dashboard.Option {
	return dashboard.Row(
		"Resolve Duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="total-resolve"`), "total-resolve"},
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="ensure-database"`), "ensure-database"},
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="get-sub-meta"`), "get-sub-meta"},
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="check-sub-valid"`), "check-sub-valid"},
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="get-relation"`), "get-relation"},
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="open-db"`), "open-db"},
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="open-table"`), "open-table"},
				{c.getMetricWithFilter(`mo_frontend_resolve_duration_bucket`, `label="get-tmp-table"`), "get-tmp-table"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initFrontendCreateAccount() dashboard.Option {
	return dashboard.Row(
		"Create account Duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="total-create"`), "total-create"},
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="step1"`), "step1"},
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="step2"`), "step2"},
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="create-tables-in-mo-catalog"`), "create-tables-in-mo-catalog"},
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="exec-ddl1"`), "exec-ddl1"},
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="init-data1"`), "init-data1"},
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="create-tables-in-system"`), "create-tables-in-system"},
				{c.getMetricWithFilter(`mo_frontend_create_account_duration_bucket`, `label="create-tables-in-info-schema"`), "create-tables-in-info-schema"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initFrontendPubSubDuration() dashboard.Option {
	return dashboard.Row(
		"Pub Sub Duration",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_frontend_pub_sub_duration_bucket`, `label="create-pub"`), "create-pub"},
				{c.getMetricWithFilter(`mo_frontend_pub_sub_duration_bucket`, `label="alter-pub"`), "alter-pub"},
				{c.getMetricWithFilter(`mo_frontend_pub_sub_duration_bucket`, `label="drop-pub"`), "drop-pub"},
				{c.getMetricWithFilter(`mo_frontend_pub_sub_duration_bucket`, `label="show-pub"`), "show-pub"},
				{c.getMetricWithFilter(`mo_frontend_pub_sub_duration_bucket`, `label="show-sub"`), "show-sub"},
			},
			standardPercentiles(), 3, axis.Unit("s"), axis.Min(0))...,
	)
}

func (c *DashboardCreator) initFrontendSQLLength() dashboard.Option {
	return dashboard.Row(
		"Input SQL Length",
		c.getMultiHistogram(
			[]series{
				{c.getMetricWithFilter(`mo_frontend_input_sql_length_bucket`, `label="total-sql-length"`), "total-sql-length"},
				{c.getMetricWithFilter(`mo_frontend_input_sql_length_bucket`, `label="load-data-inline-sql-length"`), "load-data-inline-sql-length"},
				{c.getMetricWithFilter(`mo_frontend_input_sql_length_bucket`, `label="other-sql-length"`), "other-sql-length"},
			},
			standardPercentiles(), 3, axis.Unit("bytes"), axis.Min(0))...,
	)
}

// Note: CDC metrics have been moved to CDC dashboard (initCDCDashboard)
