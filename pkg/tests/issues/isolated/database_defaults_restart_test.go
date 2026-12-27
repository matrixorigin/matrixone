// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

// Own every service: close/reopen reloads the same durable data and must never
// stop the package's shared fixture. No session caches survive the restart.
func TestDatabaseDefaultsDurableRestart(t *testing.T) {
	cluster, err := embed.StartTestCluster(
		embed.WithCNCount(1),
		embed.WithTestAdmissionContext(t.Context()),
		embed.WithPreStart(func(service embed.ServiceOperator) {
			if service.ServiceType() == metadata.ServiceType_CN {
				service.Adjust(func(cfg *embed.ServiceConfig) { cfg.CN.Frontend.SkipCheckUser = false })
			}
		}),
	)
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)

	// Stop releases admission, so Start may queue behind other clusters.
	// Keep the connection and SQL deadline local to each running cluster.
	withDB := func(run func(*testing.T, context.Context, *sql.DB)) {
		t.Helper()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer func() { require.NoError(t, db.Close()) }()
		db.SetMaxOpenConns(1)

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		require.NoError(t, waitSystemBootstrap(ctx, db))
		run(t, ctx, db)
	}

	withDB(seedDatabaseDefaults)
	require.NoError(t, cluster.Stop())
	require.NoError(t, cluster.Start())
	withDB(verifyDatabaseDefaultsAfterRestart)
}

func seedDatabaseDefaults(t *testing.T, ctx context.Context, db *sql.DB) {
	execSQLRequire(t, ctx, db, "create database c03_durable collate utf8mb4_bin")
	execSQLRequire(t, ctx, db, "create table c03_durable.defaults(v varchar(8))")
	execSQLRequire(t, ctx, db, "alter table c03_durable.defaults default collate=utf8mb4_general_ci")
	execSQLRequire(t, ctx, db, "create table c03_durable.converted(id int primary key, v varchar(8), index iv(v)) collate=utf8mb4_bin")
	execSQLRequire(t, ctx, db, "insert into c03_durable.converted values (1,'ß'),(2,'ss')")
	execSQLRequire(t, ctx, db, "alter table c03_durable.converted convert to character set utf8mb4 collate utf8mb4_unicode_ci")
	execSQLRequire(t, ctx, db, "alter database c03_durable collate utf8mb4_unicode_ci")
	execSQLRequire(t, ctx, db, "set div_precision_increment=10")
	execSQLRequire(t, ctx, db, "create table c03_durable.expressions(v varchar(8),a decimal(10,2),b decimal(10,2),g varchar(64) generated always as(concat(v,a/b)) stored) collate utf8mb4_bin")
	execSQLRequire(t, ctx, db, "insert into c03_durable.expressions(v,a,b) values('x',1,3)")
	execSQLRequire(t, ctx, db, "create table c03_durable.parents(id int primary key)")
	execSQLRequire(t, ctx, db, "insert into c03_durable.parents values (1)")
	execSQLRequire(t, ctx, db, "create table c03_durable.catalog_keys(a int, b int, parent_id int, amount decimal(10,2) default 1.25, primary key(a,b), key idx_parent(parent_id), constraint fk_catalog_parent foreign key(parent_id) references c03_durable.parents(id))")
	execSQLRequire(t, ctx, db, "insert into c03_durable.catalog_keys(a,b,parent_id) values (1,2,1)")
	execSQLRequire(t, ctx, db, "set div_precision_increment=0")
	execSQLRequire(t, ctx, db, "alter table c03_durable.expressions convert to character set utf8mb4 collate utf8mb4_unicode_ci")
}

func verifyDatabaseDefaultsAfterRestart(t *testing.T, ctx context.Context, db *sql.DB) {
	execSQLRequire(t, ctx, db, "use c03_durable")
	var charset, rule string
	require.NoError(t, db.QueryRowContext(ctx, "select @@character_set_database,@@collation_database").Scan(&charset, &rule))
	require.Equal(t, "utf8mb4", charset)
	require.Equal(t, "utf8mb4_unicode_ci", rule)
	execSQLRequire(t, ctx, db, "create table inherited(v varchar(8))")
	execSQLRequire(t, ctx, db, "alter table defaults add column added varchar(8)")
	for column, expected := range map[string]string{"v": "utf8mb4_bin", "added": "utf8mb4_general_ci"} {
		require.NoError(t, db.QueryRowContext(ctx, "select collation_name from information_schema.columns where table_schema='c03_durable' and table_name='defaults' and column_name=?", column).Scan(&rule))
		require.Equal(t, expected, rule)
	}
	require.NoError(t, db.QueryRowContext(ctx, "select collation_name from information_schema.columns where table_schema='c03_durable' and table_name='inherited' and column_name='v'").Scan(&rule))
	require.Equal(t, "utf8mb4_unicode_ci", rule)
	var count int
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from converted force index(iv) where v='ss'").Scan(&count))
	require.Equal(t, 2, count)
	execSQLRequire(t, ctx, db, "set div_precision_increment=0")
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from expressions where g='x0.333333333333'").Scan(&count))
	require.Equal(t, 1, count, "the converted catalog expression and existing row must survive restart")
	execSQLRequire(t, ctx, db, "insert into expressions(v,a,b) values('x',1,3)")
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from expressions where g='x0.333333333333'").Scan(&count))
	require.Equal(t, 2, count, "future writes must use the persisted arithmetic after restart")
	var amount string
	require.NoError(t, db.QueryRowContext(ctx, "select cast(amount as char) from catalog_keys force index(idx_parent) where parent_id=1 and a=1 and b=2").Scan(&amount))
	require.Equal(t, "1.25", amount)
	_, err := db.ExecContext(ctx, "insert into catalog_keys(a,b,parent_id) values (1,2,1)")
	require.Error(t, err, "composite primary key must still reject duplicates")
	_, err = db.ExecContext(ctx, "insert into catalog_keys(a,b,parent_id) values (2,3,999)")
	require.Error(t, err, "foreign key must still reject missing parents")
	execSQLRequire(t, ctx, db, "insert into catalog_keys(a,b,parent_id) values (2,3,1)")
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from catalog_keys where amount=1.25").Scan(&count))
	require.Equal(t, 2, count)
	execSQLRequire(t, ctx, db, "drop database c03_durable")
}
