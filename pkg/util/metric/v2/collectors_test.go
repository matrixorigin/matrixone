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

package v2

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestSubsystemMetricFamilies(t *testing.T) {
	const s subsystem = "query"
	// Use a different declaration and exposition order for the two labels.
	calls := s.counterVec("calls_total", "Queries.", "route", "kind")
	calls.WithLabelValues("local", "select").Inc()
	require.NoError(t, testutil.CollectAndCompare(calls, strings.NewReader(`
# HELP mo_query_calls_total Queries.
# TYPE mo_query_calls_total counter
mo_query_calls_total{kind="select",route="local"} 1
`)))
	queued := s.gauge("queued", "Queued queries.")
	queued.Set(2)
	require.NoError(t, testutil.CollectAndCompare(queued, strings.NewReader(`
# HELP mo_query_queued Queued queries.
# TYPE mo_query_queued gauge
mo_query_queued 2
`)))
	size := s.histogramVec("rows", "Rows.", []float64{1, 8}, "kind")
	size.WithLabelValues("select").Observe(8)
	require.NoError(t, testutil.CollectAndCompare(size, strings.NewReader(`
# HELP mo_query_rows Rows.
# TYPE mo_query_rows histogram
mo_query_rows_bucket{kind="select",le="1"} 0
mo_query_rows_bucket{kind="select",le="8"} 1
mo_query_rows_bucket{kind="select",le="+Inf"} 1
mo_query_rows_sum{kind="select"} 8
mo_query_rows_count{kind="select"} 1
`)))
}
