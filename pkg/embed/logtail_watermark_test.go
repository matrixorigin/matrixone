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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestTenantReadsLocalLogtailApplyWatermark(t *testing.T) {
	cluster, err := StartTestCluster(WithCNCount(1), WithDataPath(t.TempDir()), WithPreStart(func(service ServiceOperator) {
		if service.ServiceType() == metadata.ServiceType_CN {
			service.Adjust(func(config *ServiceConfig) {
				config.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", config.CN.Frontend.Port)
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	port := cn.GetServiceConfig().CN.Frontend.Port
	admin, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	_, err = admin.ExecContext(ctx, "create account logtail_watermark_test admin_name 'admin' identified by 'watermark-test'")
	require.NoError(t, err)

	tenant, err := sql.Open("mysql", fmt.Sprintf("logtail_watermark_test#admin#accountadmin:watermark-test@tcp(127.0.0.1:%d)/", port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tenant.Close()) })
	require.NoError(t, tenant.PingContext(ctx))

	watermark := cn.RawService().(cnservice.Service).GetEngine().(engine.LogtailAdmissionWatermark)
	before, err := watermark.LatestLogtailAdmissionTime(ctx)
	require.NoError(t, err)
	var value string
	require.NoError(t, tenant.QueryRowContext(ctx, "select mo_logtail_applied_time()").Scan(&value))
	after, err := watermark.LatestLogtailAdmissionTime(ctx)
	require.NoError(t, err)
	applied, err := timestamp.ParseTimestamp(value)
	require.NoError(t, err)
	require.False(t, applied.IsEmpty())
	require.True(t, applied.GreaterEq(before))
	require.True(t, after.GreaterEq(applied))
}
