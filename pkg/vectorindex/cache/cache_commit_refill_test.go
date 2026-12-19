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

package cache

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

type refillSnapshotTxn struct {
	client.TxnOperator
	snapshot timestamp.Timestamp
}

func (op refillSnapshotTxn) Txn() txn.TxnMeta {
	return txn.TxnMeta{SnapshotTS: op.snapshot}
}

type refillSearch struct {
	MockSearch
	commit timestamp.Timestamp
	loads  *atomic.Int64
	row    int64
}

func (s *refillSearch) Load(proc *sqlexec.SqlProcess) error {
	s.loads.Add(1)
	snapshot, _ := proc.ReadSnapshotTS()
	s.row = 2
	if snapshot.Less(s.commit) {
		s.row = 1
	}
	return nil
}

func (s *refillSearch) Search(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig) (any, []float64, error) {
	return []int64{s.row}, nil, nil
}

func TestCommittedInvalidationRejectsOldSnapshotRefill(t *testing.T) {
	cache := NewVectorIndexCache()
	t.Cleanup(cache.Destroy)
	key := "hnsw-storage"
	commit := timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 2}
	old := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(context.Background(), "", refillSnapshotTxn{
		snapshot: timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 1},
	}, 0, nil))
	current := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(context.Background(), "", refillSnapshotTxn{
		snapshot: timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 3},
	}, 0, nil))
	var loads atomic.Int64
	newSearch := func() *refillSearch { return &refillSearch{commit: commit, loads: &loads} }
	search := func(proc *sqlexec.SqlProcess) int64 {
		keys, _, err := cache.Search(proc, key, newSearch(), nil, vectorindex.RuntimeConfig{Limit: 1})
		require.NoError(t, err)
		return keys.([]int64)[0]
	}

	// The old query acquired its snapshot before commit, but reaches the cache
	// after the post-commit eviction. Its model is private to that query.
	cache.InvalidateCommitted(key, commit)
	require.EqualValues(t, 1, search(old))
	require.Zero(t, cache.CountKey(key))
	require.EqualValues(t, 2, search(current))
	require.EqualValues(t, 1, cache.CountKey(key))
	require.EqualValues(t, 2, search(current))
	require.EqualValues(t, 2, loads.Load(), "the current generation remains cached")
}

// An unrelated cache miss must not depend on the caller exposing txn metadata.
type noSnapshotTxn struct{ client.TxnOperator }

func (noSnapshotTxn) Txn() txn.TxnMeta {
	panic("unexpected snapshot access for an unstamped key")
}

func TestUnstampedCacheMissSkipsSnapshot(t *testing.T) {
	c := NewVectorIndexCache()
	t.Cleanup(c.Destroy)
	proc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(context.Background(), "", noSnapshotTxn{}, 0, nil))
	c.InvalidateCommitted("other-index", timestamp.Timestamp{PhysicalTime: 20})
	for _, key := range []string{"ivf", "other-index"} {
		if key == "other-index" {
			c.RemoveAllGenerations(key, ReasonGenerationChanged)
		}
		keys, _, err := c.Search(proc, key, &MockSearch{}, nil, vectorindex.RuntimeConfig{Limit: 1})
		require.NoError(t, err)
		require.Equal(t, []int64{1}, keys)
		require.EqualValues(t, 1, c.CountKey(key))
	}
}
