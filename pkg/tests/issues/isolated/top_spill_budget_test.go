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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestTopLargeLimitWithUnavailableSpillSQL(t *testing.T) {
	// The spill budget is a startup-only setting, so this test owns its CN.
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithPreStart(func(service embed.ServiceOperator) {
		if service.ServiceType() == metadata.ServiceType_CN {
			service.Adjust(func(config *embed.ServiceConfig) {
				config.CN.Frontend.ProcessLimitationSpillSize = 1
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	for _, statement := range []string{
		"create database top_spill_budget",
		"use top_spill_budget",
		"create table samples (run_id int, metric_key varchar(16), sample_time bigint, step int, val double)",
		"insert into samples values (1,'loss',1000,0,1.0),(1,'loss',1001,1,0.5),(1,'loss',1002,2,0.33),(1,'loss',1003,3,0.25),(1,'loss',1004,4,0.2)",
	} {
		_, err = conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	for _, limit := range []int{16384, 16385, 25001} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			rows, err := conn.QueryContext(ctx, fmt.Sprintf("select step, val from samples where run_id=1 and metric_key='loss' order by sample_time, step, val limit %d", limit))
			require.NoError(t, err)
			defer rows.Close()
			var steps []int
			var values []float64
			for rows.Next() {
				var step int
				var value float64
				require.NoError(t, rows.Scan(&step, &value))
				steps = append(steps, step)
				values = append(values, value)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []int{0, 1, 2, 3, 4}, steps)
			require.Equal(t, []float64{1, 0.5, 0.33, 0.25, 0.2}, values)
		})
	}
	var one int
	require.NoError(t, conn.QueryRowContext(ctx, "select 1").Scan(&one))
	require.Equal(t, 1, one)
}
