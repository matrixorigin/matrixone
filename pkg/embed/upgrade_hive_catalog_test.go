// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embed

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_10"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_7"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_8"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_9"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// Start with the previous catalog version and remove the Hive table that this
// binary creates on bootstrap. Reuse the same TN storage across restarts.
func TestHiveCatalogUpgradeFromV409(t *testing.T) {
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	prior := append(columns46ShapeChain(), v4_0_7.Handler, v4_0_8.Handler, v4_0_9.Handler)
	c := newColumnsUpgradeCluster(t, t.Context(), prior)
	start, cleanup := newRecoveryClusterStarterWithBudget(t.Context(), c.Start, time.Now, 5*time.Minute)
	t.Cleanup(cleanup)
	ctx, err := start()
	require.NoError(t, err)
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	source, _ := readRecoveryCatalog(t, ctx, cn, v4_0_9.Handler.Metadata())
	require.Equal(t, versions.StateReady, source.State)
	db := recoverySQLClient(t, cn)
	defer db.Close() // closed below, before the restart
	_, err = db.ExecContext(ctx, "create account hive_upgrade_test admin_name 'root' identified by '111'")
	require.NoError(t, err)
	var account uint32
	require.NoError(t, db.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='hive_upgrade_test'").Scan(&account))
	require.NoError(t, db.Close())
	exec := cn.RawService().(cnservice.Service).GetSQLExecutor()
	accounts := []uint32{0, account}
	for _, id := range accounts {
		opts := executor.Options{}.WithDatabase(catalog.MO_CATALOG).WithAccountID(id).WithWaitCommittedLogApplied()
		result, err := exec.Exec(ctx, "drop table mo_catalog.mo_hive_catalogs", opts)
		require.NoError(t, err)
		result.Close()
	}
	require.NoError(t, c.Stop())
	setRecoveryCNHandles(c, append(prior, v4_0_10.Handler), true)
	var routeID uint64
	for generation := 0; generation < 2; generation++ {
		ctx, err = start()
		require.NoError(t, err)
		cn, err = c.GetCNService(0)
		require.NoError(t, err)
		// SQL opens before all accounts are upgraded. A login upgrades its account.
		for _, user := range []string{"dump", "hive_upgrade_test#root"} {
			func() {
				db := recoverySQLClientWithUser(t, cn, user)
				defer func() { require.NoError(t, db.Close()) }()
				var n int
				require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_hive_catalogs").Scan(&n))
				require.Zero(t, n)
			}()
		}
		target, steps := readRecoveryCatalog(t, ctx, cn, v4_0_10.Handler.Metadata())
		for target.State != versions.StateReady {
			select {
			case <-ctx.Done():
				require.FailNow(t, "the accounts are not upgraded", "%v", ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
			target, steps = readRecoveryCatalog(t, ctx, cn, v4_0_10.Handler.Metadata())
		}
		require.Equal(t, versions.StateReady, target.State)
		require.Len(t, steps, 1)
		require.Equal(t, source.Version, steps[0].FromVersion)
		require.Equal(t, target.Version, steps[0].ToVersion)
		require.Equal(t, versions.StateReady, steps[0].State)
		if generation == 0 {
			routeID = steps[0].ID
		} else {
			require.Equal(t, routeID, steps[0].ID)
		}
		require.NoError(t, c.Stop())
	}
}
