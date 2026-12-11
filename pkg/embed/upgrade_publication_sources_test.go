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
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_7"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestV407PublicationSourceUpgrade(t *testing.T) {
	// This test rebuilds the system mo_pubs table; never use a shared fixture.
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	c := newColumnsUpgradeCluster(t, t.Context(), columns46ShapeChain())
	start, cleanup := newRecoveryClusterStarterWithBudget(t.Context(), c.Start, time.Now, 5*time.Minute)
	t.Cleanup(cleanup)
	ctx, err := start()
	require.NoError(t, err)
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	opts := executor.Options{}.WithDatabase(catalog.MO_CATALOG).WithAccountID(0).WithWaitCommittedLogApplied()
	const publicationDatabaseIndexEntry = 12
	entryPage := func(ctx context.Context, cn ServiceOperator) (bool, error) {
		var more bool
		err := cn.RawService().(cnservice.Service).GetSQLExecutor().ExecTxn(ctx, func(tx executor.TxnExecutor) error {
			var err error
			more, err = v4_0_7.Handler.UpgradeClusterEntryPage(ctx, publicationDatabaseIndexEntry,
				tx, versions.DefaultCatalogUpgradeObjectBytes)
			return err
		}, opts)
		return more, err
	}

	var owner uint32
	func() {
		sys := recoverySQLClient(t, cn)
		defer sys.Close()
		_, err := sys.ExecContext(ctx, "create account src_owner admin_name 'root' identified by '111'")
		require.NoError(t, err)
		require.NoError(t, sys.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='src_owner'").Scan(&owner))
		require.NotZero(t, owner)
		tenant := recoverySQLClientWithUser(t, cn, "src_owner#root")
		defer tenant.Close()
		_, err = tenant.ExecContext(ctx, "create database pub_source")
		require.NoError(t, err)
		_, err = sys.ExecContext(ctx, "create database pub_source")
		require.NoError(t, err)

		exec := func(query string) {
			t.Helper()
			res, err := cn.RawService().(cnservice.Service).GetSQLExecutor().Exec(ctx, query, opts)
			require.NoError(t, err, query)
			res.Close()
		}
		exec("alter table mo_catalog.mo_pubs drop column extra")
		exec("drop index idx_mo_pubs_database_id on mo_catalog.mo_pubs")
		exec("insert into mo_catalog.mo_pubs (account_id, pub_name, database_name, database_id, account_list) " +
			"select 0, case when account_id=0 then 'local_pub' else 'foreign_pub' end, datname, dat_id, 'all' " +
			"from mo_catalog.mo_database where datname='pub_source'")
		exec("insert into mo_catalog.mo_pubs (account_id, pub_name, database_name, database_id) values (0, 'account_pub', '*', 0)")
		more, err := entryPage(ctx, cn)
		require.NoError(t, err)
		require.True(t, more, "committed DDL alone does not complete the entry")
		exec(`update mo_catalog.mo_pubs set extra='{"future":{"keep":[1,true]},"source_account_id":"0"}' where pub_name='foreign_pub'`)
		exec("update mo_catalog.mo_pubs set database_name='stale_name' where pub_name='local_pub'")
		_, err = entryPage(ctx, cn)
		require.ErrorContains(t, err, "missing or stale database binding")
		exec("update mo_catalog.mo_pubs set database_name='pub_source' where pub_name='local_pub'")
	}()

	// Retry via the actual stopped-upgrade route, after the DDL was committed.
	require.NoError(t, c.Stop())
	setRecoveryCNHandles(c, append(columns46ShapeChain(), v4_0_7.Handler), true)
	ctx, err = start()
	require.NoError(t, err)
	cn, err = c.GetCNService(0)
	require.NoError(t, err)
	requireColumnsUpgradeComplete(t, ctx, cn)
	sys := recoverySQLClient(t, cn)
	defer sys.Close()
	var indexes int
	require.NoError(t, sys.QueryRowContext(ctx, "select count(distinct i.id) from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on i.table_id=t.rel_id where t.account_id=0 and t.reldatabase='mo_catalog' and t.relname='mo_pubs' and i.name='idx_mo_pubs_database_id' and i.column_name='database_id'").Scan(&indexes))
	require.Equal(t, 1, indexes)
	for name, want := range map[string]string{
		"local_pub":   `{"source_account_id":0}`,
		"foreign_pub": fmt.Sprintf(`{"source_account_id":%d,"future":{"keep":[1,true]}}`, owner),
	} {
		var got string
		require.NoError(t, sys.QueryRowContext(ctx, "select extra from mo_catalog.mo_pubs where pub_name=?", name).Scan(&got))
		require.JSONEq(t, want, got)
	}
	var wildcardNull bool
	require.NoError(t, sys.QueryRowContext(ctx, "select extra is null from mo_catalog.mo_pubs where pub_name='account_pub'").Scan(&wildcardNull))
	require.True(t, wildcardNull)
	more, err := entryPage(ctx, cn)
	require.NoError(t, err)
	require.False(t, more, "a completed backfill must not rewrite publications")
}
