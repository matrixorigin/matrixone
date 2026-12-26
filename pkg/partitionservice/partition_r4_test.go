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

package partitionservice

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR4Legacy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		method     partition.PartitionMethod
		definition string
		batches    []int
		orphan     string
		valid      bool
	}{
		{"leading_empty", partition.PartitionMethod_Key, "key(id)", []int{0, 1, 0}, "", true},
		{"duplicate_batches", partition.PartitionMethod_Key, "key(id)", []int{1, 0, 1}, "", false},
		{"duplicate_rows", partition.PartitionMethod_Key, "key(id)", []int{2}, "", false},
		{"missing", partition.PartitionMethod_Key, "key(id)", []int{0, 0}, "", false},
		{"named", partition.PartitionMethod_Key, "key(id) (partition p0)", []int{1}, "", true},
		{"hash", partition.PartitionMethod_Hash, "hash(id) (partition east)", []int{1}, "", true},
		{"linear_hash", partition.PartitionMethod_LinearHash, "linear hash(id) (partition east,partition west)", []int{1}, "", true},
		{"linear_key", partition.PartitionMethod_LinearKey, "linear key(id) (partition east,partition west)", []int{1}, "", true},
		{"orphan_declared", partition.PartitionMethod_Key, "key(id) (partition east,partition west)", []int{1}, "west", false},
		{"orphan_generated", partition.PartitionMethod_Key, "key(id) (partition east,partition west)", []int{1}, "p1", false},
		{"explicit", partition.PartitionMethod_Key, "key(id) partitions 1 (partition p0)", []int{1}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			meta := partition.PartitionMetadata{TableID: 21, TableName: "z", DatabaseName: "db", Method: tc.method}
			checked := false
			tx := repartitionTestTxn{run: func(q string, _ executor.StatementOption) (executor.Result, error) {
				require.Contains(t, q, "account_id = 7")
				require.Contains(t, q, "reldatabase = 'db'")
				res := executor.Result{Mp: mp}
				if !strings.Contains(q, "rel_createsql") {
					require.Contains(t, q, "mo_catalog.mo_tables")
					if tc.orphan != "" {
						require.Contains(t, q, GetPartitionTableName("z", tc.orphan))
						checked = true
						b := batch.NewWithSize(0)
						b.SetRowCount(1)
						res.Batches = append(res.Batches, b)
					}
					return res, nil
				}
				require.Contains(t, q, "rel_id = 21")
				for _, n := range tc.batches {
					b := batch.NewWithSize(1)
					b.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
					for range n {
						require.NoError(t, vector.AppendBytes(b.Vecs[0], []byte("create table z(id int primary key) partition by "+tc.definition), false, mp))
					}
					b.SetRowCount(n)
					res.Batches = append(res.Batches, b)
				}
				return res, nil
			}}
			err := verifyLegacyEmptyLayout(t.Context(), tx, 7, meta)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			if tc.orphan != "" {
				require.True(t, checked)
			}
		})
	}
}
