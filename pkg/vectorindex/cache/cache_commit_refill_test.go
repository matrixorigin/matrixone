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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

type refillSnapshotTxn struct {
	client.TxnOperator
	snapshot   timestamp.Timestamp
	onSnapshot func()
}

func (op refillSnapshotTxn) SnapshotTS() timestamp.Timestamp {
	if op.onSnapshot != nil {
		op.onSnapshot()
	}
	return op.snapshot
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

	// Reverse the order. A warm hit must respect the old reader's snapshot
	// without evicting or replacing the current generation.
	require.EqualValues(t, 1, search(old))
	require.EqualValues(t, 2, search(current))
	require.EqualValues(t, 3, loads.Load())

	// Evict during DDL, then roll it back. Neither eviction nor a stale
	// DROP callback may remove the newer local commit floor.
	cache.RemoveAllGenerations(key, "ddl")
	cache.ForgetDroppedIndex(key, timestamp.Timestamp{PhysicalTime: 20, LogicalTime: 1})
	require.EqualValues(t, 1, search(old))
	require.Zero(t, cache.CountKey(key))
	require.EqualValues(t, 2, search(current))
}

func TestCommitDuringSnapshotLookup(t *testing.T) {
	c := NewVectorIndexCache()
	t.Cleanup(c.Destroy)
	const key = "refill"
	c.InvalidateCommitted(key, timestamp.Timestamp{PhysicalTime: 1})
	commit := timestamp.Timestamp{PhysicalTime: 3}
	var loads atomic.Int64
	op := refillSnapshotTxn{snapshot: timestamp.Timestamp{PhysicalTime: 2}}
	op.onSnapshot = sync.OnceFunc(func() {
		require.Zero(t, c.CountKey(key), "snapshot lookup must not block another loader")
		c.InvalidateCommitted(key, commit)
	})
	proc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), "", op, 0, nil))
	keys, _, err := c.Search(proc, key, &refillSearch{commit: commit, loads: &loads}, nil, vectorindex.RuntimeConfig{Limit: 1})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, keys)
	require.Zero(t, c.CountKey(key), "intervening commit makes this load private")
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
			c.RemoveAllGenerations(key, "ddl")
			c.ForgetDroppedIndex(key, timestamp.Timestamp{PhysicalTime: 21})
		}
		keys, _, err := c.Search(proc, key, &MockSearch{}, nil, vectorindex.RuntimeConfig{Limit: 1})
		require.NoError(t, err)
		require.Equal(t, []int64{1}, keys)
		require.EqualValues(t, 1, c.CountKey(key))
	}
}

type blockedRefill struct {
	refillSearch
	started chan struct{}
	resume  chan struct{}
}

func (s *blockedRefill) Load(proc *sqlexec.SqlProcess) error {
	close(s.started)
	select {
	case <-s.resume:
		return s.refillSearch.Load(proc)
	case <-proc.GetContext().Done():
		return proc.GetContext().Err()
	}
}

func TestCommittedInvalidationOldReaderDuringRefill(t *testing.T) {
	c := newBoundCache(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	process := func(ts int64) *sqlexec.SqlProcess {
		return sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(ctx, "", refillSnapshotTxn{
			snapshot: timestamp.Timestamp{PhysicalTime: ts},
		}, 0, nil))
	}
	const key = "concurrent-refill"
	commit := timestamp.Timestamp{PhysicalTime: 2}
	c.InvalidateCommitted(key, commit)
	var loads atomic.Int64
	current := &blockedRefill{
		refillSearch: refillSearch{commit: commit, loads: &loads},
		started:      make(chan struct{}), resume: make(chan struct{}),
	}
	type result struct {
		keys any
		err  error
	}
	done := make(chan result, 1)
	go func() {
		keys, _, err := c.Search(process(2), key, current, nil, vectorindex.RuntimeConfig{})
		done <- result{keys, err}
	}()
	select {
	case <-current.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The old snapshot must not wait for or remove the in-flight load.
	keys, _, err := c.Search(process(1), key, &refillSearch{commit: commit, loads: &loads}, nil, vectorindex.RuntimeConfig{})
	close(current.resume)
	live := <-done
	require.NoError(t, err)
	require.Equal(t, []int64{1}, keys)
	require.NoError(t, live.err)
	require.Equal(t, []int64{2}, live.keys)
	require.EqualValues(t, 1, c.CountKey(key))
	require.EqualValues(t, 2, loads.Load())
}

func TestPrivateSnapshotReleasesReservationOnError(t *testing.T) {
	c := newBoundCache(t)
	sp := govProc(t, c, 7, hostCap(100), caps{})
	sp.SqlCtx.TxnOperator = refillSnapshotTxn{snapshot: timestamp.Timestamp{PhysicalTime: 1}}
	c.InvalidateCommitted("private", timestamp.Timestamp{PhysicalTime: 2})
	err := c.Read(sp, "private", &countingSearch{host: 80}, func(VectorIndexSearchIf) error {
		loadRefused(t, c, sp, "competing", 80, 0)
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, isResident(c, "private"))
	loadInto(t, c, sp, "after", 80, 0)
}

func (*refillSearch) UsesCommitFloor() {}

func TestCommitFloorCollision(t *testing.T) {
	// Find a real collision without depending on the process hash seed.
	keys := make(map[uint16]string)
	var a, b string
	for i := 0; i <= 1<<16; i++ {
		b = strconv.Itoa(i)
		id := commitBucket(b)
		if a = keys[id]; a != "" {
			break
		}
		keys[id] = b
	}
	require.NotEmpty(t, a)
	c := NewVectorIndexCache()
	t.Cleanup(c.Destroy)
	c.InvalidateCommitted(a, timestamp.Timestamp{PhysicalTime: 20})
	c.InvalidateCommitted(b, timestamp.Timestamp{PhysicalTime: 30})
	c.ForgetDroppedIndex(b, timestamp.Timestamp{PhysicalTime: 31})
	require.Len(t, c.committedAt, 1)
	// A non-participating algorithm in the same slot needs no transaction.
	sp := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), "", noSnapshotTxn{}, 0, nil))
	_, _, err := c.Search(sp, b, &MockSearch{}, nil, vectorindex.RuntimeConfig{Limit: 1})
	require.NoError(t, err)

	var loads atomic.Int64
	search := func(ts int64) int64 {
		proc := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), "", refillSnapshotTxn{snapshot: timestamp.Timestamp{PhysicalTime: ts}}, 0, nil))
		keys, _, err := c.Search(proc, a, &refillSearch{commit: timestamp.Timestamp{PhysicalTime: 20}, loads: &loads}, nil, vectorindex.RuntimeConfig{Limit: 1})
		require.NoError(t, err)
		return keys.([]int64)[0]
	}
	require.EqualValues(t, 1, search(19))
	require.Zero(t, c.CountKey(a))
	// A delayed callback for the displaced key must not lower its fence.
	c.InvalidateCommitted(a, timestamp.Timestamp{PhysicalTime: 10})
	require.EqualValues(t, 2, search(20))
	require.EqualValues(t, 1, search(19))
	require.EqualValues(t, 2, search(20))
	require.EqualValues(t, 3, loads.Load())
}
