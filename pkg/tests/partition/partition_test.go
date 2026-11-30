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
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

var sharedCluster embed.SharedTestCluster

func TestMain(m *testing.M) {
	code := m.Run()
	if err := sharedCluster.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close partition test cluster: %v\n", err)
		code = 1
	}
	os.Exit(code)
}

func runPartitionTableCreateAndDeleteTestsWithAware(
	t *testing.T,
	prepare func(c embed.Cluster) int32,
	sql string,
	method partition.PartitionMethod,
	validPartition func(idx int, p partition.Partition),
	beforeDrop func(string, string, embed.ServiceOperator, partition.PartitionMetadata),
	afterDrop func(embed.ServiceOperator, partition.PartitionMetadata),
) {
	runPartitionClusterTest(
		t,
		func(c embed.Cluster) {
			account := prepare(c)

			cn, err := c.GetCNService(0)
			require.NoError(t, err)

			db := testutils.GetDatabaseName(t)
			testutils.CreateTestDatabaseWithAccount(t, account, db, cn)

			checkPartitionTableCreateAndDelete(t, cn, account, db, t.Name(), sql, method, validPartition, beforeDrop, afterDrop)
		},
	)
}

func checkPartitionTableCreateAndDelete(
	t *testing.T,
	cn embed.ServiceOperator,
	account int32,
	db, table, sql string,
	method partition.PartitionMethod,
	validPartition func(idx int, p partition.Partition),
	beforeDrop func(string, string, embed.ServiceOperator, partition.PartitionMetadata),
	afterDrop func(embed.ServiceOperator, partition.PartitionMetadata),
) {
	t.Helper()

	testutils.ExecSQLWithAccount(t, account, db, cn, fmt.Sprintf(sql, table))

	metadata := getMetadata(
		t,
		uint32(account),
		db,
		table,
		cn,
	)
	require.NotEqual(t, 0, len(metadata.Partitions))
	require.Equal(t, method, metadata.Method)

	tables := make([]string, 0, len(metadata.Partitions))
	for idx, p := range metadata.Partitions {
		tables = append(tables, p.PartitionTableName)
		require.NotEqual(t, uint64(0), p.PartitionID)
		require.Equal(t, metadata.TableID, p.PrimaryTableID)
		require.Equal(t, uint32(idx), p.Position)
		require.Equal(t, partitionservice.GetPartitionTableName(metadata.TableName, p.Name), p.PartitionTableName)
		if validPartition != nil {
			validPartition(idx, p)
		}
	}

	if beforeDrop != nil {
		beforeDrop(db, table, cn, metadata)
	}

	testutils.ExecSQLWithAccount(
		t,
		account,
		db,
		cn,
		fmt.Sprintf("drop table %s", table),
	)
	metadata = getMetadata(
		t,
		uint32(account),
		db,
		table,
		cn,
	)
	require.Equal(t, partition.PartitionMetadata{}, metadata)

	for _, name := range tables {
		require.False(t, testutils.TableExistsWithAccount(t, account, db, name, cn))
	}

	if afterDrop != nil {
		afterDrop(cn, metadata)
	}
}

func runPartitionTableCreateAndDeleteTests(
	t *testing.T,
	sql string,
	method partition.PartitionMethod,
	validPartition func(idx int, p partition.Partition),
) {
	runPartitionTableCreateAndDeleteTestsWithAware(
		t,
		func(c embed.Cluster) int32 { return 0 },
		sql,
		method,
		validPartition,
		nil,
		nil,
	)
}

func runPartitionClusterTest(
	t *testing.T,
	fn func(embed.Cluster),
	options ...embed.Option,
) error {
	return runPartitionClusterTestWithReuse(
		t,
		fn,
		true,
		options...,
	)
}

func runPartitionClusterTestWithReuse(
	t *testing.T,
	fn func(embed.Cluster),
	reuse bool,
	options ...embed.Option,
) error {
	createFunc := func() (embed.Cluster, error) {
		options = append(
			[]embed.Option{
				// These SQL and metadata contracts only use CN0. Distributed
				// shard contracts belong to the shard test package.
				embed.WithCNCount(1),
				// Keep the test-only RPC deadline above transient
				// scheduling stalls without changing production defaults.
				embed.WithHAKeeperHeartbeatTimeout(15 * time.Second),
			},
			options...,
		)
		return embed.StartTestCluster(options...)
	}

	run := func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		if !testutils.TableExists(t, catalog.MO_CATALOG, catalog.MOPartitionMetadata, cn) {
			testutils.ExecSQL(
				t,
				catalog.MO_CATALOG,
				cn,
				partitionservice.InitSQLs...,
			)
		}
		fn(c)
	}

	if reuse {
		sharedCluster.Run(t, createFunc, run)
		return nil
	}
	c, err := createFunc()
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)
	run(c)
	return nil
}
