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
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

// Replay a cold pre-upgrade catalog, including the parent CREATE, through
// the storage reader and the ordinary DROP cleanup entry point.
func TestPartitionDDLR3LegacyEmpty(t *testing.T) {
	for _, tc := range []struct {
		method, definition string
		valid              bool
	}{
		{"Hash", "hash(id)", true}, {"Key", "key(id)", true},
		{"LinearHash", "linear hash(id)", true}, {"LinearKey", "linear key(id)", true},
		{"Hash", "hash(id) partitions 1", false}, {"Key", "key(id) (partition p0)", false},
		{"Key", "hash(id)", false}, {"Hash", "linear hash(id)", false},
		{"Range", "range(id) (partition p0 values less than (1))", false},
		{"List", "list(id) (partition p0 values in (1))", false},
		{"Unknown", "key(id)", false}, {"Hash", "", false}, {"Hash", "invalid", false},
	} {
		t.Run(tc.method+"_"+tc.definition, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), 0)
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			present := true
			var writes []string
			st := &storage{exec: repartitionTestExecutor{run: func(q string, _ executor.StatementOption) (executor.Result, error) {
				var values []string
				switch {
				case strings.HasPrefix(q, "delete"):
					writes = append(writes, q)
					if strings.Contains(q, "mo_partition_metadata") {
						present = false
						return executor.Result{AffectedRows: 1}, nil
					}
					return executor.Result{}, nil
				case strings.Contains(q, "partition_count"):
					require.Contains(t, q, "table_id = 21")
					if !present {
						return executor.Result{}, nil
					}
					values = []string{"z", "db", tc.method, tc.definition, ""}
				case strings.Contains(q, "mo_partition_tables"):
					require.Contains(t, q, "primary_table_id = 21")
					return executor.Result{}, nil
				case strings.Contains(q, "rel_createsql"):
					require.Contains(t, q, "rel_id = 21")
					require.Contains(t, q, "account_id = 0")
					require.Contains(t, q, GetPartitionTableName("z", "p0"))
					if tc.definition == "" {
						return executor.Result{}, nil
					}
					values = []string{"create table z(id int primary key) partition by " + tc.definition}
				default:
					t.Fatalf("unexpected catalog operation %s", q)
				}
				b := batch.NewWithSize(len(values))
				for i, v := range values {
					if i == 4 {
						b.Vecs[i] = vector.NewVec(types.T_uint32.ToType())
						require.NoError(t, vector.AppendFixed(b.Vecs[i], uint32(0), false, mp))
					} else {
						b.Vecs[i] = vector.NewVec(types.T_varchar.ToType())
						require.NoError(t, vector.AppendBytes(b.Vecs[i], []byte(v), false, mp))
					}
				}
				b.SetRowCount(1)
				return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}, nil
			}}}
			svc := NewService(Config{}, st)
			op, closeTxn := client.NewTestTxnOperator(ctx)
			defer closeTxn()
			meta, err := svc.GetPartitionMetadata(ctx, 21, op)
			if !tc.valid {
				require.Error(t, err)
				require.Error(t, svc.Delete(ctx, 21, op))
				require.Empty(t, writes)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 21, meta.TableID)
			require.Empty(t, meta.Partitions)
			require.NoError(t, svc.Delete(ctx, 21, op))
			require.Equal(t, []string{"delete from mo_partition_metadata where table_id = 21", "delete from mo_partition_tables where primary_table_id = 21"}, writes)
			for _, reader := range []client.TxnOperator{op, nil} {
				_, ok, err := st.GetMetadata(ctx, 21, reader)
				require.NoError(t, err)
				require.False(t, ok)
			}
		})
	}
}
