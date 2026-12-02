// Copyright 2021 - 2024 Matrix Origin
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
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestCreateAndDeleteHashBased(t *testing.T) {
	runPartitionTableCreateAndDeleteTests(
		t,
		"create table %s (c int comment 'abc') partition by hash(c) partitions 2",
		partition.PartitionMethod_Hash,
		func(idx int, p partition.Partition) {},
	)
}

func TestPartitionWithAccount(t *testing.T) {
	runPartitionClusterTest(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const accountName = "partition_hash_test"
		// Hold the fixture through DROP, including when account creation
		// commits and a later setup assertion fails.
		defer func() {
			sys, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			defer sys.Close()
			const drop = "drop account if exists " + accountName
			ctx, cancel := context.WithTimeout(context.Background(), testutils.SQLCleanupTimeout(drop))
			defer cancel()
			_, err = sys.ExecContext(ctx, drop)
			require.NoError(t, err)
		}()
		account := testutils.CreateAccount(t, c, accountName, "123")
		const db = "hash_partitions"
		testutils.ExecSQLWithAccount(t, account, "", cn, "create database "+db)
		testutils.WaitDatabaseCreatedWithAccount(t, account, db, cn)

		t.Run("create_and_drop", func(t *testing.T) {
			checkPartitionTableCreateAndDelete(
				t, cn, account, db, "hash_ddl",
				"create table %s (c int comment 'abc') partition by hash(c) partitions 2",
				partition.PartitionMethod_Hash, nil, nil, nil,
			)
		})
		t.Run("insert_and_delete", func(t *testing.T) {
			checkPartitionInsertAndDelete(t, cn, account, db)
		})
	})
}

func TestCreateAndDeleteLinearHashBased(t *testing.T) {
	runPartitionTableCreateAndDeleteTests(
		t,
		"create table %s (c int comment 'abc') partition by linear hash(c) partitions 2",
		partition.PartitionMethod_LinearHash,
		func(idx int, p partition.Partition) {},
	)
}

func TestInsertAndDeleteHashBased(t *testing.T) {
	runPartitionClusterTest(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := testutils.GetDatabaseName(t)
		testutils.CreateTestDatabase(t, db, cn)

		checkPartitionInsertAndDelete(t, cn, 0, db)
		key := partitionDMLCase{
			table: "varchar_key", definition: "(col1 int, col2 varchar(25), col3 decimal(6,2)) partition by key(col2) partitions 4",
			values:    "(1,'mod',78.9),(2,'proto',0.34),(3,'mod',6.5),(4,'mode',9.0),(5,'make',662.9),(6,'io',88.92)",
			predicate: "col1 > 3", partitions: 4, inserted: 6, remaining: 3,
		}
		key.check(t, cn, 0, db)
	})
}

type partitionDMLCase struct {
	table, definition, values, predicate string
	partitions                           int
	inserted, remaining                  int64
}

func checkPartitionInsertAndDelete(t *testing.T, cn embed.ServiceOperator, account int32, db string) {
	t.Helper()
	for _, tc := range []partitionDMLCase{
		{
			table: "int_hash", definition: "(c int) partition by hash(c) partitions 2",
			values: "(1)", predicate: "c = 1", partitions: 2, inserted: 1,
		},
		{
			table: "vector_hash", definition: "(c int, b vecf32(2)) partition by hash(c) partitions 2",
			values: "(1, '[1.1, 2.2]')", predicate: "c = 1", partitions: 2, inserted: 1,
		},
		{
			table: "vector_hash_three", definition: "(c int, b vecf32(2)) partition by hash(c) partitions 3",
			values: "(1, '[1.1, 2.2]'), (2, '[1.1, 2.2]'), (3, '[1.1, 2.2]')", predicate: "c > 0", partitions: 3, inserted: 3,
		},
		{
			table: "int_range", definition: "(c int primary key) partition by range columns(c) (partition p0 values less than (1), partition p1 values less than (5))",
			values: "(1), (2), (3), (4)", predicate: "c > 0", partitions: 2, inserted: 4,
		},
		{
			table: "int_list", definition: "(c int primary key) partition by list (c) (partition p0 values in (1, 2), partition p1 values in (3, 4))",
			values: "(1), (2), (3), (4)", predicate: "c > 0", partitions: 2, inserted: 4,
		},
		{
			table: "unsigned_range", definition: "(a int unsigned, c int) partition by range columns(c) (partition p0 values less than (1), partition p1 values less than (5))",
			values: "(1, 1), (2,2), (3,3), (6,4)", predicate: "c > 0", partitions: 2, inserted: 4,
		},
		{
			table: "vector_first_hash", definition: "(b vecf32(2), c int) partition by hash(c) partitions 2",
			values: "('[1.1, 2.2]', 1), ('[1.1, 2.2]', 2), ('[1.1, 2.2]', 3)", predicate: "c > 0", partitions: 2, inserted: 3,
		},
		{
			table: "datetime_hash", definition: "(c datetime) partition by hash(year(c)) partitions 2",
			values: "('1996-01-01'), ('1997-01-01'), ('1998-01-01'), ('1999-01-01')", predicate: "c > '1995-01-01'", partitions: 2, inserted: 4,
		},
	} {
		tc.check(t, cn, account, db)
	}
}

func (tc partitionDMLCase) check(t *testing.T, cn embed.ServiceOperator, account int32, db string) {
	t.Helper()
	testutils.ExecSQLWithAccount(t, account, db, cn, "create table "+tc.table+" "+tc.definition)

	queries := make([]string, 0, tc.partitions+1)
	for i := range tc.partitions {
		physical := partitionservice.GetPartitionTableName(tc.table, fmt.Sprintf("p%d", i))
		queries = append(queries, fmt.Sprintf("select count(1) from `%s`", physical))
	}
	queries = append(queries, "select count(1) from "+tc.table)
	checkCounts := func(want int64) {
		t.Helper()
		var physicalTotal int64
		testutils.ExecSQLWithReadResultAndAccount(t, account, db, cn,
			func(i int, _ string, result executor.Result) {
				result.ReadRows(func(rows int, cols []*vector.Vector) bool {
					require.Equal(t, 1, rows)
					count := executor.GetFixedRows[int64](cols[0])[0]
					if i == tc.partitions {
						require.Equal(t, want, count, tc.table)
					} else {
						physicalTotal += count
					}
					return true
				})
			}, queries...,
		)
		require.Equal(t, want, physicalTotal, tc.table)
	}

	testutils.ExecSQLWithAccount(t, account, db, cn, "insert into "+tc.table+" values "+tc.values)
	checkCounts(tc.inserted)
	testutils.ExecSQLWithAccount(t, account, db, cn, "delete from "+tc.table+" where "+tc.predicate)
	checkCounts(tc.remaining)
}

func TestUpdateHashBased(t *testing.T) {
	creates := []string{
		"create table %s (c int primary key, d int) partition by hash(c) partitions 2",
	}
	inserts := []string{
		"insert into %s values(1, 1), (2, 5), (3,3), (6,4)",
	}
	updates := []string{
		"update %s set d = 2 where c = 2",
	}

	partitionCount := []int{
		2,
	}

	results := [][]int{
		{4, 4},
	}

	runPartitionClusterTest(
		t,
		func(c embed.Cluster) {
			cn, err := c.GetCNService(0)
			require.NoError(t, err)

			db := testutils.GetDatabaseName(t)
			testutils.CreateTestDatabase(t, db, cn)

			for idx := range creates {
				table := fmt.Sprintf("%s_%d", t.Name(), idx)
				create := fmt.Sprintf(creates[idx], table)
				insert := fmt.Sprintf(inserts[idx], table)
				update := fmt.Sprintf(updates[idx], table)

				testutils.ExecSQL(
					t,
					db,
					cn,
					create,
				)

				fn := func() int64 {
					n := int64(0)
					for i := 0; i < partitionCount[idx]; i++ {
						testutils.ExecSQLWithReadResult(
							t,
							db,
							cn,
							func(i int, s string, r executor.Result) {
								r.ReadRows(
									func(rows int, cols []*vector.Vector) bool {
										n += executor.GetFixedRows[int64](cols[0])[0]
										return true
									},
								)
							},
							fmt.Sprintf(
								"select count(1) from `%s`",
								partitionservice.GetPartitionTableName(
									table,
									fmt.Sprintf("p%d", i),
								),
							),
						)
					}
					return n
				}

				testutils.ExecSQL(
					t,
					db,
					cn,
					insert,
				)
				require.Equal(t, int64(results[idx][0]), fn())

				testutils.ExecSQLWithReadResult(
					t,
					db,
					cn,
					func(i int, s string, r executor.Result) {
						r.ReadRows(
							func(rows int, cols []*vector.Vector) bool {
								require.Equal(t, int64(results[idx][0]), executor.GetFixedRows[int64](cols[0])[0])
								return true
							},
						)
					},
					fmt.Sprintf("select count(1) from %s", table),
				)

				testutils.ExecSQL(
					t,
					db,
					cn,
					update,
				)
				require.Equal(t, int64(results[idx][1]), fn())

				testutils.ExecSQLWithReadResult(
					t,
					db,
					cn,
					func(i int, s string, r executor.Result) {
						r.ReadRows(
							func(rows int, cols []*vector.Vector) bool {
								require.Equal(t, int64(results[idx][1]), executor.GetFixedRows[int64](cols[0])[0])
								return true
							},
						)
					},
					fmt.Sprintf("select count(1) from %s", table),
				)
			}
		},
	)
}

func TestShowCreatePartitionTable(t *testing.T) {
	creates := []string{
		"create table %s (c int) partition by hash(c) partitions 2",
		"create table %s (c int, b vecf32(2)) partition by hash(c) partitions 2",
		"create table %s (c int, b vecf32(2)) partition by hash(c) partitions 3",
		"create table %s (c int primary key) partition by range columns(c) (partition p0 values less than (1), partition p1 values less than (5))",
		"create table %s (c int primary key) partition by list (c) (partition p0 values in (1, 2), partition p1 values in (3, 4))",
		"create table %s (a int unsigned, c int) partition by range columns(c) (partition p0 values less than (1), partition p1 values less than (5))",
		"create table %s (b vecf32(2), c int) partition by hash(c) partitions 2",
		"create table %s (b vecf32(2), c int) partition by linear hash(c) partitions 2",
	}
	showCreates := []string{
		"show create table %s",
		"show create table %s",
		"show create table %s",
		"show create table %s",
		"show create table %s",
		"show create table %s",
		"show create table %s",
		"show create table %s",
	}
	results := []string{
		"CREATE TABLE `testshowcreatepartitiontable_0` (\n  `c` int DEFAULT NULL\n) partition by hash (`c`) partitions 2",
		"CREATE TABLE `testshowcreatepartitiontable_1` (\n  `c` int DEFAULT NULL,\n  `b` vecf32(2) DEFAULT NULL\n) partition by hash (`c`) partitions 2",
		"CREATE TABLE `testshowcreatepartitiontable_2` (\n  `c` int DEFAULT NULL,\n  `b` vecf32(2) DEFAULT NULL\n) partition by hash (`c`) partitions 3",
		"CREATE TABLE `testshowcreatepartitiontable_3` (\n  `c` int NOT NULL,\n  PRIMARY KEY (`c`)\n) partition by range columns (`c`) (partition p0 values less than (1), partition p1 values less than (5))",
		"CREATE TABLE `testshowcreatepartitiontable_4` (\n  `c` int NOT NULL,\n  PRIMARY KEY (`c`)\n) partition by list (`c`) (partition p0 values in (1, 2), partition p1 values in (3, 4))",
		"CREATE TABLE `testshowcreatepartitiontable_5` (\n  `a` int unsigned DEFAULT NULL,\n  `c` int DEFAULT NULL\n) partition by range columns (`c`) (partition p0 values less than (1), partition p1 values less than (5))",
		"CREATE TABLE `testshowcreatepartitiontable_6` (\n  `b` vecf32(2) DEFAULT NULL,\n  `c` int DEFAULT NULL\n) partition by hash (`c`) partitions 2",
		"CREATE TABLE `testshowcreatepartitiontable_7` (\n  `b` vecf32(2) DEFAULT NULL,\n  `c` int DEFAULT NULL\n) partition by linear hash (`c`) partitions 2",
	}

	runPartitionClusterTest(
		t,
		func(c embed.Cluster) {
			cn, err := c.GetCNService(0)
			require.NoError(t, err)

			db := testutils.GetDatabaseName(t)
			testutils.CreateTestDatabase(t, db, cn)

			for idx := range creates {
				table := fmt.Sprintf("%s_%d", t.Name(), idx)
				create := fmt.Sprintf(creates[idx], table)
				showCreate := fmt.Sprintf(showCreates[idx], table)

				testutils.ExecSQL(
					t,
					db,
					cn,
					create,
				)

				if idx == 3 {
					fmt.Println("111")
				}

				testutils.ExecSQLWithReadResult(
					t,
					db,
					cn,
					func(i int, s string, r executor.Result) {
						r.ReadRows(
							func(rows int, cols []*vector.Vector) bool {
								require.Equal(t, results[idx], executor.GetStringRows(cols[1])[0])
								return true
							},
						)
					},
					showCreate,
				)
			}
		},
	)

}

func getMetadata(
	t *testing.T,
	accountID uint32,
	db string,
	table string,
	cn embed.ServiceOperator,
) partition.PartitionMetadata {
	ps := partitionservice.GetService(cn.ServiceID())
	store := ps.GetStorage()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = defines.AttachAccountId(ctx, accountID)

	var value partition.PartitionMetadata
	exec := cn.RawService().(cnservice.Service).GetSQLExecutor()
	err := exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			id := testutils.GetTableID(
				t,
				db,
				table,
				txn,
			)
			if id == 0 {
				return nil
			}

			metadata, ok, err := store.GetMetadata(
				ctx,
				id,
				txn.Txn(),
			)
			require.NoError(t, err)
			require.True(t, ok)
			value = metadata
			return nil
		},
		executor.Options{},
	)
	require.NoError(t, err)
	return value
}
