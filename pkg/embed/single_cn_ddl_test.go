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
	"testing"

	"github.com/stretchr/testify/require"
)

// These DDL cases need a single allocator and session owner, but no service
// restart. Give each its own schema and connections on one private cluster.
// Run the transaction-scoped workspace injection only after the other cases.
func TestSingleCNDDL(t *testing.T) {
	cluster, err := startBasicCluster(t.Context(), WithCNCount(1), WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	t.Run("HashKeyPartitionGrowthWarmTinyIntLimit", func(t *testing.T) { testHashKeyPartitionGrowthWarmTinyIntLimit(t, cn) })
	t.Run("IndexedTempTablesFollowSessionOwner", func(t *testing.T) { testIndexedTempTablesFollowSessionOwner(t, cn) })
	t.Run("CopyAlterCompactsBackfillInSameTransaction", func(t *testing.T) { testCopyAlterCompactsBackfillInSameTransaction(t, cn) })
}
