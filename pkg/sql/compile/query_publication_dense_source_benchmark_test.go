//go:build integration

// Copyright 2021 Matrix Origin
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

package compile_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/stretchr/testify/require"
)

// BenchmarkQueryPublicationDenseSource times a frontend ALTER TABLE COPY and
// its commit on one CN in pessimistic RC. Both tables are empty, and the same
// database contains all publications during both measurements. Each publication
// is granted to one recipient and filters the shared source with a distinct ID.
//
// Dependency SQL counts cover the source-prefix read and definition reads and
// writes submitted to the internal executor. They include repeated submissions
// if the outer statement retries. Lock metrics cover actual mo_pubs lock-service
// calls inside those definition reads and writes. The conflict count is the
// number of successful calls that report a conflict, and conflict-lock-ns/op
// sums their elapsed acquisition time, including execution inside the lock
// service. No concurrent SQL is scheduled by this benchmark. Publication setup,
// verification and inverse DDL run outside the timed region.
func BenchmarkQueryPublicationDenseSource(b *testing.B) {
	cluster, err := embed.StartTestCluster(
		embed.WithCNCount(1),
		embed.WithDataPath(b.TempDir()),
		embed.WithPreStart(func(service embed.ServiceOperator) {
			if service.ServiceType() == metadata.ServiceType_CN {
				service.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.Txn.Mode = txn.TxnMode_Pessimistic.String()
					cfg.CN.Txn.Isolation = txn.TxnIsolation_RC.String()
				})
			}
		}),
	)
	if cluster != nil {
		b.Cleanup(func() { require.NoError(b, cluster.Close()) })
	}
	require.NoError(b, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(b, err)
	dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
	db, err := sql.Open("mysql", dsn)
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, db.Close()) })
	ctx, cancel := context.WithTimeout(b.Context(), 10*time.Minute)
	defer cancel()

	exec := func(b *testing.B, statement string) {
		b.Helper()
		_, err := db.ExecContext(ctx, statement)
		require.NoError(b, err, statement)
	}
	exec(b, "create account dense_source_reader admin_name 'admin' identified by '111'")
	var publicationTableID uint64
	require.NoError(b, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_pubs' and account_id=0").Scan(&publicationTableID))
	rt := runtime.ServiceRuntime(cn.ServiceID())
	backend := cn.RawService().(cnservice.Service).GetSQLExecutor()

	for _, size := range []int{128, 512} {
		b.Run(fmt.Sprintf("publications=%d", size), func(b *testing.B) {
			database := fmt.Sprintf("dense_source_%d", size)
			shared := database + ".shared_source"
			control := database + ".control_source"
			exec(b, "create database "+database)
			for _, table := range []string{shared, control} {
				exec(b, "create table "+table+" (id int primary key, amount int)")
			}
			for i := range size {
				exec(b, fmt.Sprintf("create publication bench_%d_%04d database %s query (select id, amount from shared_source where id=%d) account dense_source_reader", size, i, database, i))
			}

			var databaseID uint64
			require.NoError(b, db.QueryRowContext(ctx, "select dat_id from mo_catalog.mo_database where datname=? and account_id=0", database).Scan(&databaseID))
			probe := compile.NewQueryPublicationDenseSourceProbe(b, backend, databaseID, publicationTableID)
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, probe)
			defer rt.SetGlobalVariables(runtime.InternalSQLExecutor, backend)

			for _, workload := range []struct {
				name  string
				table string
				dense bool
			}{
				{name: "control", table: control},
				{name: "shared", table: shared, dense: true},
			} {
				b.Run(workload.name, func(b *testing.B) {
					add := "alter table " + workload.table + " add column bench_prefix int first, algorithm=copy"
					drop := "alter table " + workload.table + " drop column bench_prefix, algorithm=copy"
					var sourceReads, definitionReads, definitionWrites, lockCalls, conflicts, conflictNS uint64
					validated := false
					for b.Loop() {
						sample := probe.Start()
						exec(b, add)
						probe.Stop()
						b.StopTimer()
						sourceReads += sample.SourceReads.Load()
						definitionReads += sample.DefinitionReads.Load()
						definitionWrites += sample.DefinitionWrites.Load()
						lockCalls += sample.LockCalls.Load()
						conflicts += sample.ConflictingLockCalls.Load()
						conflictNS += sample.ConflictingLockNS.Load()
						if !validated {
							require.NotZero(b, sample.SourceReads.Load())
							if workload.dense {
								require.NotZero(b, sample.DefinitionReads.Load())
								require.NotZero(b, sample.DefinitionWrites.Load())
								require.NotZero(b, sample.LockCalls.Load())
								verifyDensePublicationSource(b, ctx, db, database, size)
							} else {
								require.Zero(b, sample.DefinitionReads.Load())
								require.Zero(b, sample.DefinitionWrites.Load())
							}
							validated = true
						}
						exec(b, drop)
						b.StartTimer()
					}
					iterations := float64(b.N)
					b.ReportMetric(float64(sourceReads)/iterations, "source-reads/op")
					b.ReportMetric(float64(definitionReads)/iterations, "definition-reads/op")
					b.ReportMetric(float64(definitionWrites)/iterations, "definition-writes/op")
					b.ReportMetric(float64(sourceReads+definitionReads+definitionWrites)/iterations, "dependency-sql/op")
					b.ReportMetric(float64(lockCalls)/iterations, "mo-pubs-lock-calls/op")
					b.ReportMetric(float64(conflicts)/iterations, "conflicting-lock-calls/op")
					b.ReportMetric(float64(conflictNS)/iterations, "conflict-lock-ns/op")
				})
			}
		})
	}
}

func verifyDensePublicationSource(b *testing.B, ctx context.Context, db *sql.DB, database string, size int) {
	b.Helper()
	var physicalID uint64
	require.NoError(b, db.QueryRowContext(ctx,
		"select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase=? and relname='shared_source'",
		database).Scan(&physicalID))
	rows, err := db.QueryContext(ctx, "select query_definition from mo_catalog.mo_pubs where account_id=0 and database_name=?", database)
	require.NoError(b, err)
	defer rows.Close()
	count := 0
	for rows.Next() {
		var raw string
		require.NoError(b, rows.Scan(&raw))
		definition, err := pubsub.DecodeQueryPublication(raw)
		require.NoError(b, err)
		require.Len(b, definition.Sources, 1)
		require.Equal(b, physicalID, definition.Sources[0].PhysicalID)
		count++
	}
	require.NoError(b, rows.Err())
	require.Equal(b, size, count)
}
