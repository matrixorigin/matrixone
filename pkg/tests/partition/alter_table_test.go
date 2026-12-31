// Copyright 2021 - 2025 Matrix Origin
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

package partition

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestAlterPartitionTableWithAddColumn(t *testing.T) {
	runPartitionTableCreateAndDeleteTestsWithAware(
		t,
		"create table %s (c int comment 'abc', b int) partition by hash(c) partitions 2",
		partition.PartitionMethod_Hash,
		func(idx int, p partition.Partition) {

		},
		func(db string, table string, cn embed.ServiceOperator, pm partition.PartitionMetadata) {
			testutils.ExecSQLWithReadResult(
				t,
				db,
				cn,
				func(i int, s string, r executor.Result) {

				},
				fmt.Sprintf("alter table %s add column d int", t.Name()),
			)

			cs := cn.RawService().(cnservice.Service)
			exec := cs.GetSQLExecutor()
			eng := cs.GetEngine()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
			defer cancel()
			exec.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					metadata := getMetadata(
						t,
						0,
						db,
						t.Name(),
						cn,
					)

					for _, p := range metadata.Partitions {
						_, _, r, err := eng.GetRelationById(
							defines.AttachAccountId(ctx, 0),
							txn.Txn(),
							p.PartitionID,
						)
						require.NoError(t, err)
						def := r.GetTableDef(ctx)
						for _, c := range def.Cols {
							if c.Name == "d" {
								return nil
							}
						}
						require.Fail(t, "missing column d")
					}

					return nil
				},
				executor.Options{},
			)
		},
		func(cn embed.ServiceOperator, pm partition.PartitionMetadata) {

		},
	)
}

func TestAlterPartitionTableWithDropColumn(t *testing.T) {
	runPartitionTableCreateAndDeleteTestsWithAware(
		t,
		"create table %s (c int comment 'abc', b int) partition by hash(c) partitions 2",
		partition.PartitionMethod_Hash,
		func(idx int, p partition.Partition) {

		},
		func(db string, table string, cn embed.ServiceOperator, pm partition.PartitionMetadata) {
			testutils.ExecSQLWithReadResult(
				t,
				db,
				cn,
				func(i int, s string, r executor.Result) {

				},
				fmt.Sprintf("alter table %s drop column b", t.Name()),
			)

			cs := cn.RawService().(cnservice.Service)
			exec := cs.GetSQLExecutor()
			eng := cs.GetEngine()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
			defer cancel()
			exec.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					metadata := getMetadata(
						t,
						0,
						db,
						t.Name(),
						cn,
					)

					for _, p := range metadata.Partitions {
						_, _, r, err := eng.GetRelationById(
							defines.AttachAccountId(ctx, 0),
							txn.Txn(),
							p.PartitionID,
						)
						require.NoError(t, err)
						def := r.GetTableDef(ctx)
						for _, c := range def.Cols {
							require.NotEqual(t, "b", c)
						}
					}

					return nil
				},
				executor.Options{},
			)
		},
		func(cn embed.ServiceOperator, pm partition.PartitionMetadata) {

		},
	)
}

func TestAlterPartitionTableWithAddIndex(t *testing.T) {
	var indexes []uint64
	runPartitionTableCreateAndDeleteTestsWithAware(
		t,
		"create table %s (c int comment 'abc', b int) partition by hash(c) partitions 2",
		partition.PartitionMethod_Hash,
		func(idx int, p partition.Partition) {

		},
		func(db string, table string, cn embed.ServiceOperator, pm partition.PartitionMetadata) {
			testutils.ExecSQLWithReadResult(
				t,
				db,
				cn,
				func(i int, s string, r executor.Result) {

				},
				fmt.Sprintf("alter table %s add index id_01(b)", t.Name()),
			)

			cs := cn.RawService().(cnservice.Service)
			exec := cs.GetSQLExecutor()
			eng := cs.GetEngine()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
			defer cancel()
			exec.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					metadata := getMetadata(
						t,
						0,
						db,
						t.Name(),
						cn,
					)

					for _, p := range metadata.Partitions {
						_, _, r, err := eng.GetRelationById(
							defines.AttachAccountId(ctx, 0),
							txn.Txn(),
							p.PartitionID,
						)
						require.NoError(t, err)
						require.Equal(t, 1, len(r.GetExtraInfo().IndexTables))

						_, _, r, err = eng.GetRelationById(
							defines.AttachAccountId(ctx, 0),
							txn.Txn(),
							r.GetExtraInfo().IndexTables[0],
						)
						require.NoError(t, err)
						require.Equal(t, p.PartitionID, r.GetExtraInfo().ParentTableID)
						require.True(t, features.IsIndexTable(r.GetExtraInfo().FeatureFlag))

						indexes = append(indexes, r.GetExtraInfo().IndexTables...)
					}

					return nil
				},
				executor.Options{},
			)
		},
		func(cn embed.ServiceOperator, pm partition.PartitionMetadata) {

		},
	)
}

func TestAlterPartitionTableWithDropIndex(t *testing.T) {
	var indexes []uint64
	runPartitionTableCreateAndDeleteTestsWithAware(
		t,
		"create table %s (c int comment 'abc', b int) partition by hash(c) partitions 2",
		partition.PartitionMethod_Hash,
		func(idx int, p partition.Partition) {

		},
		func(db string, table string, cn embed.ServiceOperator, pm partition.PartitionMetadata) {
			testutils.ExecSQLWithReadResult(
				t,
				db,
				cn,
				func(i int, s string, r executor.Result) {

				},
				fmt.Sprintf("alter table %s add index id_01(b)", t.Name()),
			)

			cs := cn.RawService().(cnservice.Service)
			exec := cs.GetSQLExecutor()
			eng := cs.GetEngine()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
			defer cancel()
			exec.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					metadata := getMetadata(
						t,
						0,
						db,
						t.Name(),
						cn,
					)

					for _, p := range metadata.Partitions {
						_, _, r, err := eng.GetRelationById(
							defines.AttachAccountId(ctx, 0),
							txn.Txn(),
							p.PartitionID,
						)
						require.NoError(t, err)
						require.Equal(t, 1, len(r.GetExtraInfo().IndexTables))

						_, _, r, err = eng.GetRelationById(
							defines.AttachAccountId(ctx, 0),
							txn.Txn(),
							r.GetExtraInfo().IndexTables[0],
						)
						require.NoError(t, err)
						require.Equal(t, p.PartitionID, r.GetExtraInfo().ParentTableID)
						require.True(t, features.IsIndexTable(r.GetExtraInfo().FeatureFlag))

						indexes = append(indexes, r.GetExtraInfo().IndexTables...)
					}

					return nil
				},
				executor.Options{},
			)

			testutils.ExecSQLWithReadResult(
				t,
				db,
				cn,
				func(i int, s string, r executor.Result) {

				},
				fmt.Sprintf("alter table %s drop index id_01", t.Name()),
			)
			exec.ExecTxn(
				ctx,
				func(txn executor.TxnExecutor) error {
					metadata := getMetadata(
						t,
						0,
						db,
						t.Name(),
						cn,
					)

					for _, p := range metadata.Partitions {
						_, _, r, err := eng.GetRelationById(
							defines.AttachAccountId(ctx, 0),
							txn.Txn(),
							p.PartitionID,
						)
						require.NoError(t, err)
						require.Equal(t, 0, len(r.GetExtraInfo().IndexTables))
					}

					return nil
				},
				executor.Options{},
			)
		},
		func(cn embed.ServiceOperator, pm partition.PartitionMetadata) {

		},
	)
}

// ALTER TABLE ... RENAME TO must move the partition tables along with the
// primary one, just as RENAME TABLE does.
func TestAlterPartitionTableRename(t *testing.T) {
	for i, tc := range []struct {
		name    string
		sql     string
		renamed bool
		comment string
	}{
		{name: "alter rename", sql: "alter table %s rename to %s", renamed: true},
		{name: "rename table", sql: "rename table %s to %s", renamed: true},
		{name: "option before rename", sql: "alter table %s comment = 'moved', rename to %s", renamed: true, comment: "moved"},
		{name: "option after rename", sql: "alter table %s rename to %s, comment = 'moved'", renamed: true, comment: "moved"},
		{name: "algorithm hint", sql: "alter table %s rename to %s, algorithm = inplace", renamed: true},
		{name: "lock hint", sql: "alter table %s rename to %s, lock = none", renamed: true},
		{name: "option and hints", sql: "alter table %s comment = 'moved', rename to %s, algorithm = inplace, lock = none", renamed: true, comment: "moved"},
		{name: "same name", sql: "alter table %s rename to %s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runPartitionClusterTest(t, func(c embed.Cluster) {
				cn, err := c.GetCNService(0)
				require.NoError(t, err)
				db := fmt.Sprintf("alter_partition_rename_%d", i)
				// The cluster outlives this test, so drop the database even when an
				// assertion below stops the test.
				defer testutils.ExecSQL(t, "", cn, fmt.Sprintf("drop database if exists %s", db))
				testutils.CreateTestDatabase(t, db, cn)

				from := fmt.Sprintf("rename_from_%d", i)
				to := from
				if tc.renamed {
					to = fmt.Sprintf("rename_to_%d", i)
				}
				testutils.ExecSQL(t, db, cn,
					fmt.Sprintf("create table %s (id int primary key, v int) partition by hash(id) partitions 2", from),
					fmt.Sprintf("insert into %s values (1, 10), (2, 20), (3, 30)", from),
				)
				before := getMetadata(t, 0, db, from, cn)
				require.Len(t, before.Partitions, 2)

				testutils.ExecSQL(t, db, cn, fmt.Sprintf(tc.sql, from, to))

				require.Equal(t, !tc.renamed, testutils.TableExists(t, db, from, cn))
				after := getMetadata(t, 0, db, to, cn)
				require.Equal(t, before.TableID, after.TableID)
				require.Len(t, after.Partitions, 2)
				for j, p := range after.Partitions {
					require.Equal(t, before.Partitions[j].PartitionID, p.PartitionID)
					require.Equal(t, partitionservice.GetPartitionTableName(to, p.Name), p.PartitionTableName)
					id, _ := catalogTable(t, db, p.PartitionTableName, cn)
					require.Equal(t, p.PartitionID, id)
					if tc.renamed {
						id, _ = catalogTable(t, db, before.Partitions[j].PartitionTableName, cn)
						require.Zero(t, id)
					}
				}

				// The rows are still there, and new ones reach the partitions.
				testutils.ExecSQL(t, db, cn, fmt.Sprintf("insert into %s values (4, 40)", to))
				var values []int32
				testutils.ExecSQLWithReadResult(t, db, cn, func(_ int, _ string, r executor.Result) {
					r.ReadRows(func(n int, cols []*vector.Vector) bool {
						values = append(values, executor.GetFixedRows[int32](cols[0])...)
						return true
					})
				}, fmt.Sprintf("select v from %s", to))
				require.ElementsMatch(t, []int32{10, 20, 30, 40}, values)

				if tc.comment != "" {
					names := []string{to, after.Partitions[0].PartitionTableName, after.Partitions[1].PartitionTableName}
					for _, name := range names {
						_, comment := catalogTable(t, db, name, cn)
						require.Equal(t, tc.comment, comment, name)
					}
				}

				testutils.ExecSQL(t, db, cn, fmt.Sprintf("drop table %s", to))
				for _, p := range after.Partitions {
					id, _ := catalogTable(t, db, p.PartitionTableName, cn)
					require.Zero(t, id)
				}
			})
		})
	}
}

// catalogTable returns the ID and comment of a table, or zero values when it
// does not exist. SHOW TABLES cannot be used because it hides partition tables.
func catalogTable(t *testing.T, db, table string, cn embed.ServiceOperator) (id uint64, comment string) {
	t.Helper()
	testutils.ExecSQLWithReadResult(t, db, cn, func(_ int, _ string, r executor.Result) {
		r.ReadRows(func(n int, cols []*vector.Vector) bool {
			id = executor.GetFixedRows[uint64](cols[0])[0]
			comment = executor.GetStringRows(cols[1])[0]
			return true
		})
	}, fmt.Sprintf("select rel_id, rel_comment from mo_catalog.mo_tables where reldatabase = '%s' and relname = '%s'", db, table))
	return id, comment
}
