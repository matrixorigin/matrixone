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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/stretchr/testify/require"
)

func TestIcebergSQLEngineEmbeddedDDLAndRedaction(t *testing.T) {
	t.Setenv("MO_ICEBERG_ALLOW_PLAIN_HTTP", "")
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		db := openIcebergTestDB(t, c)
		defer db.Close()

		suffix := time.Now().UnixNano()
		catalogName := fmt.Sprintf("icecat_%d", suffix)
		badCatalogName := fmt.Sprintf("bad_http_%d", suffix)
		databaseName := fmt.Sprintf("iceberg_it_%d", suffix)
		tableName := fmt.Sprintf("gold_orders_%d", suffix)

		mustExec(t, db, fmt.Sprintf("create database %s", databaseName))
		defer db.Exec(fmt.Sprintf("drop database if exists %s", databaseName))
		defer db.Exec(fmt.Sprintf("drop iceberg catalog if exists %s", catalogName))

		_, err := db.Exec(fmt.Sprintf(
			"create iceberg catalog %s with ('type'='rest','uri'='http://127.0.0.1:65530/iceberg','warehouse'='s3://warehouse/bad','auth_mode'='none')",
			badCatalogName,
		))
		require.Error(t, err)
		require.Contains(t, err.Error(), "ICEBERG_CONFIG_INVALID")
		var badCatalogCount int
		require.NoError(t, db.QueryRow(fmt.Sprintf(
			"select count(*) from mo_catalog.mo_iceberg_catalogs where name = '%s'",
			badCatalogName,
		)).Scan(&badCatalogCount))
		require.Zero(t, badCatalogCount)

		mustExec(t, db, fmt.Sprintf(
			"create iceberg catalog %s with ('type'='rest','uri'='https://catalog.example/v1','warehouse'='s3://warehouse/gold','token_secret'='secret://catalog/token')",
			catalogName,
		))
		require.True(t, queryContains(t, db, "show iceberg catalogs", catalogName))

		_, err = db.Exec(fmt.Sprintf(
			"alter iceberg catalog %s set ('uri'='http://127.0.0.1:65530/iceberg')",
			catalogName,
		))
		require.Error(t, err)
		require.Contains(t, err.Error(), "ICEBERG_CONFIG_INVALID")
		require.True(t, queryContains(t, db, "show iceberg catalogs", "https://catalog.example/v1"))

		mustExec(t, db, fmt.Sprintf(
			"alter iceberg catalog %s set ('type'='iceberg-go','uri'='http://127.0.0.1:65530/iceberg')",
			catalogName,
		))
		mustExec(t, db, fmt.Sprintf(
			"alter iceberg catalog %s set ('uri'='http://127.0.0.1:65531/iceberg')",
			catalogName,
		))
		_, err = db.Exec(fmt.Sprintf(
			"alter iceberg catalog %s set ('type'='rest')",
			catalogName,
		))
		require.Error(t, err)
		require.Contains(t, err.Error(), "ICEBERG_CONFIG_INVALID")
		require.True(t, queryContains(t, db, "show iceberg catalogs", "iceberg-go"))

		mustExec(t, db, fmt.Sprintf(
			"alter iceberg catalog %s set ('type'='rest','uri'='https://catalog.example/v1')",
			catalogName,
		))

		mustExec(t, db, fmt.Sprintf(
			"alter iceberg catalog %s set ('uri'='https://catalog2.example/v1','token_secret'='secret://catalog/token2')",
			catalogName,
		))
		require.True(t, queryContains(t, db, "show iceberg catalogs", "https://catalog2.example/v1"))
		require.False(t, queryContains(t, db, "show iceberg catalogs", "catalog/token2"))

		mustExec(t, db, fmt.Sprintf(
			"create external table %s.%s (id int) engine = iceberg with ('catalog'='%s','namespace'='sales','table'='orders','ref'='main','read_mode'='append_only','write_mode'='read_only')",
			databaseName, tableName, catalogName,
		))
		defer db.Exec(fmt.Sprintf("drop table if exists %s.%s", databaseName, tableName))

		require.True(t, queryContains(t, db, fmt.Sprintf("show iceberg namespaces from %s", catalogName), "sales"))
		require.True(t, queryContains(t, db, fmt.Sprintf("show iceberg tables from %s.sales", catalogName), "orders"))

		createSQL := showCreateTable(t, db, databaseName, tableName)
		require.Contains(t, createSQL, "ENGINE = ICEBERG")
		require.Contains(t, createSQL, "\"catalog\" = '"+catalogName+"'")
		require.Contains(t, createSQL, "\"namespace\" = 'sales'")
		require.Contains(t, createSQL, "\"table\" = 'orders'")
		require.NotContains(t, createSQL, "secret://")

		mustExec(t, db, fmt.Sprintf("drop table %s.%s", databaseName, tableName))
		mustExec(t, db, fmt.Sprintf("drop iceberg catalog %s", catalogName))
	})
}

func TestIcebergSQLEngineEmbeddedDropCatalogPublishJobs(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		db := openIcebergTestDB(t, c)
		defer db.Close()

		const catalogName = "iceberg_drop_publish_jobs"
		const dropCatalog = "drop iceberg catalog " + catalogName
		mustExec(t, db, "create iceberg catalog "+catalogName+" with ('uri'='https://catalog.example/v1')")
		defer func() {
			_, err := db.Exec("drop iceberg catalog if exists " + catalogName)
			require.NoError(t, err)
		}()

		const catalogQuery = "select catalog_id from mo_catalog.mo_iceberg_catalogs where account_id = 0 and name = '" + catalogName + "'"
		var catalogID uint64
		require.NoError(t, db.QueryRow(catalogQuery).Scan(&catalogID))
		require.NotZero(t, catalogID)
		// Only fixture setup uses the embedded internal executor. DROP and
		// all assertions use the ordinary MySQL connection.
		fixture := &embeddedIcebergFixture{}
		jobs := fmt.Sprintf(" from mo_catalog.mo_iceberg_publish_jobs where account_id = 0 and target_catalog_id = %d", catalogID)
		defer execEmbeddedIcebergSystemSQL(t, c, fixture, "delete"+jobs)
		execEmbeddedIcebergSystemSQL(t, c, fixture, fmt.Sprintf(
			"insert into mo_catalog.mo_iceberg_publish_jobs (job_id, account_id, target_catalog_id, target_namespace, target_table, status) values ('drop-catalog-committed', 0, %d, 'sales', 'orders', 'committed')",
			catalogID))

		for _, status := range []string{"running", "unknown"} {
			execEmbeddedIcebergSystemSQL(t, c, fixture, fmt.Sprintf(
				"insert into mo_catalog.mo_iceberg_publish_jobs (job_id, account_id, target_catalog_id, target_namespace, target_table, status) values ('drop-catalog-active', 0, %d, 'sales', 'orders', '%s')",
				catalogID, status))
			_, err := db.Exec(dropCatalog)
			require.ErrorContains(t, err, "still has dependent metadata: publish jobs")
			var keptID uint64
			require.NoError(t, db.QueryRow(catalogQuery).Scan(&keptID))
			require.Equal(t, catalogID, keptID)
			var keptStatus string
			require.NoError(t, db.QueryRow("select status"+jobs+" and job_id = 'drop-catalog-active'").Scan(&keptStatus))
			require.Equal(t, status, keptStatus)
			execEmbeddedIcebergSystemSQL(t, c, fixture, "delete"+jobs+" and job_id = 'drop-catalog-active'")
		}

		mustExec(t, db, dropCatalog)
		var droppedID uint64
		require.ErrorIs(t, db.QueryRow(catalogQuery).Scan(&droppedID), sql.ErrNoRows)
		var keptStatus string
		require.NoError(t, db.QueryRow("select status"+jobs).Scan(&keptStatus))
		require.Equal(t, "committed", keptStatus)
	})
}

func TestIcebergSQLEngineEmbeddedRestoresLegacyPublishJobs(t *testing.T) {
	// Restoring sys requires a clean catalog and must not affect the shared
	// fixture used by the other Iceberg SQL cases.
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	c, err := startBasicCluster(1, basicClusterSetupTracer(t, 1))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	db := openIcebergRootTestDB(t, c)
	defer db.Close()

	const jobs = "mo_catalog.mo_iceberg_publish_jobs"
	const catalogName = "restored_publish_catalog"
	const snapshotName = "before_publish_admission"
	fixture := &embeddedIcebergFixture{}
	execEmbeddedIcebergSystemSQL(t, c, fixture, "alter table "+jobs+" drop column admission_token")
	mustExec(t, db, "create snapshot "+snapshotName+" for account")
	defer db.Exec("drop snapshot if exists " + snapshotName)
	execEmbeddedIcebergSystemSQL(t, c, fixture, "alter table "+jobs+" add column admission_token varchar(36)")

	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	dao := sqliceberg.NewDAO(sqliceberg.InternalSQLExecutorAdapter{
		Executor: cn.(*operator).reset.svc.(cnservice.Service).GetSQLExecutor(),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for attempt := 0; attempt < 2; attempt++ {
		mustExec(t, db, `restore account sys{snapshot="`+snapshotName+`"}`)
		mustExec(t, db, "create iceberg catalog "+catalogName+" with ('uri'='https://catalog.example/v1')")
		job := model.PublishJob{JobID: "reused-publish-id", TargetNamespace: "sales", TargetTable: "orders", Status: "running"}
		require.NoError(t, db.QueryRow("select catalog_id from mo_catalog.mo_iceberg_catalogs where account_id = 0 and name = ?", catalogName).Scan(&job.TargetCatalogID))

		previousToken, err := dao.AdmitPublishJob(ctx, job)
		require.NoError(t, err)
		require.NoError(t, dao.RemoveRunningPublishJob(ctx, job, previousToken))
		token, err := dao.AdmitPublishJob(ctx, job)
		require.NoError(t, err)
		require.NotEqual(t, previousToken, token)

		terminal := job
		terminal.Status = "committed"
		terminal.CommitID = "restored-commit"
		require.Error(t, dao.FinishPublishJob(ctx, terminal, previousToken))
		require.NoError(t, dao.RemoveRunningPublishJob(ctx, job, previousToken))
		_, err = db.Exec("drop iceberg catalog " + catalogName)
		require.ErrorContains(t, err, "still has dependent metadata: publish jobs")

		require.NoError(t, dao.FinishPublishJob(ctx, terminal, token))
		require.NoError(t, dao.FinishPublishJob(ctx, terminal, token))
		var status, commitID, storedToken string
		var version uint64
		require.NoError(t, db.QueryRow("select status, commit_id, admission_token, version from "+jobs+" where account_id = 0 and job_id = ?", job.JobID).Scan(&status, &commitID, &storedToken, &version))
		require.Equal(t, terminal.Status, status)
		require.Equal(t, terminal.CommitID, commitID)
		require.Equal(t, token, storedToken)
		require.EqualValues(t, 2, version)
		mustExec(t, db, "drop iceberg catalog "+catalogName)
	}
}

func TestIcebergSQLEngineEmbeddedRejectsInlineCatalogSecret(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		db := openIcebergTestDB(t, c)
		defer db.Close()

		_, err := db.Exec("create iceberg catalog bad_inline_secret with ('type'='rest','uri'='https://catalog.example/v1','token_secret'='Bearer raw-token')")
		require.Error(t, err)
		require.Contains(t, err.Error(), "secret://")
		require.NotContains(t, err.Error(), "raw-token")
	})
}

func openIcebergTestDB(t *testing.T, c Cluster) *sql.DB {
	t.Helper()
	cn0, err := c.GetCNService(0)
	require.NoError(t, err)
	dsn := fmt.Sprintf("sys#root#moadmin:111@tcp(127.0.0.1:%d)/", cn0.GetServiceConfig().CN.Frontend.Port)
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	require.NoError(t, db.PingContext(ctx))
	return db
}

func mustExec(t *testing.T, db *sql.DB, stmt string) {
	t.Helper()
	_, err := db.Exec(stmt)
	require.NoError(t, err, stmt)
}

func queryContains(t *testing.T, db *sql.DB, query, needle string) bool {
	t.Helper()
	rows, err := db.Query(query)
	require.NoError(t, err, query)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	values := make([]sql.NullString, len(columns))
	scan := make([]any, len(columns))
	for i := range values {
		scan[i] = &values[i]
	}
	for rows.Next() {
		require.NoError(t, rows.Scan(scan...))
		for _, value := range values {
			if value.Valid && strings.Contains(value.String, needle) {
				return true
			}
		}
	}
	require.NoError(t, rows.Err())
	return false
}

func showCreateTable(t *testing.T, db *sql.DB, databaseName, tableName string) string {
	t.Helper()
	rows, err := db.Query(fmt.Sprintf("show create table %s.%s", databaseName, tableName))
	require.NoError(t, err)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	values := make([]sql.NullString, len(columns))
	scan := make([]any, len(columns))
	for i := range values {
		scan[i] = &values[i]
	}
	require.True(t, rows.Next())
	require.NoError(t, rows.Scan(scan...))
	require.NoError(t, rows.Err())
	for _, value := range values {
		if value.Valid && strings.Contains(value.String, "CREATE EXTERNAL TABLE") {
			return value.String
		}
	}
	t.Fatalf("SHOW CREATE TABLE did not return create SQL: %+v", values)
	return ""
}
