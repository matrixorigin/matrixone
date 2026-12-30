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

package iscp

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type ftLockEngine struct{ engine.Engine }

func (ftLockEngine) LatestLogtailAppliedTime() timestamp.Timestamp { return timestamp.Timestamp{} }
func (ftLockEngine) New(context.Context, client.TxnOperator) error { return nil }
func (ftLockEngine) Database(context.Context, string, client.TxnOperator) (engine.Database, error) {
	return ftLockDB{}, nil
}

type ftLockDB struct{ engine.Database }

func (ftLockDB) Relation(_ context.Context, name string, _ any) (engine.Relation, error) {
	switch name {
	case "__store":
		return ftLockRelation{id: 101}, nil
	case "__meta":
		return ftLockRelation{id: 102}, nil
	}
	return nil, errors.New("unexpected table")
}

type ftLockRelation struct {
	engine.Relation
	id uint64
}

func (r ftLockRelation) GetTableID(context.Context) uint64 { return r.id }
func (t *fakeLockTxnOp) Commit(context.Context) error      { t.commits++; return t.commitErr }
func (t *fakeLockTxnOp) Rollback(context.Context) error    { t.rollbacks++; return t.rollbackErr }
func (c *fulltext2TxnClient) WaitLogTailAppliedAt(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
	c.waited = ts
	return ts, c.waitErr
}

type fakeLockService struct {
	lockservice.LockService
	lockFn func(ctx context.Context, tableID uint64, rows [][]byte, txnID []byte, options lock.LockOptions) (lock.Result, error)
}

func (f *fakeLockService) GetServiceID() string { return "1234567890123456789ft2-cn" }

func (f *fakeLockService) Lock(
	ctx context.Context,
	tableID uint64,
	rows [][]byte,
	txnID []byte,
	options lock.LockOptions,
) (lock.Result, error) {
	return f.lockFn(ctx, tableID, rows, txnID, options)
}

type fakeLockTxnOp struct {
	client.TxnOperator
	commits, rollbacks     int
	commitErr, rollbackErr error
	meta                   pbtxn.TxnMeta
	createTS               timestamp.Timestamp
	addedLocks             []lock.LockTable
}

func (t *fakeLockTxnOp) Txn() pbtxn.TxnMeta                     { return t.meta }
func (t *fakeLockTxnOp) CreateTS() timestamp.Timestamp          { return t.createTS }
func (t *fakeLockTxnOp) LockSkipped(uint64, lock.LockMode) bool { return false }
func (t *fakeLockTxnOp) AddLockTable(l lock.LockTable) error {
	t.addedLocks = append(t.addedLocks, l)
	return nil
}

type fulltext2TxnClient struct {
	client.TxnClient
	waited  timestamp.Timestamp
	waitErr error
	ops     []*fakeLockTxnOp
}

func (c *fulltext2TxnClient) New(context.Context, timestamp.Timestamp, ...client.TxnOption) (client.TxnOperator, error) {
	op := c.ops[0]
	c.ops = c.ops[1:]
	return op, nil
}

func TestLockFulltext2Tables(t *testing.T) {
	mkTS := func(pt int64, lt uint32) timestamp.Timestamp {
		return timestamp.Timestamp{PhysicalTime: pt, LogicalTime: lt}
	}
	w := newFT2Writer("ngram")
	mkConsumer := func() *IndexConsumer {
		return &IndexConsumer{cnUUID: "ft2-cn", cnEngine: ftLockEngine{}}
	}
	mkProc := func(mode pbtxn.TxnMode, snapTS timestamp.Timestamp) (*sqlexec.SqlProcess, *fakeLockTxnOp) {
		txnOp := &fakeLockTxnOp{
			meta: pbtxn.TxnMeta{
				ID:          []byte("txn-1"),
				Mode:        mode,
				Isolation:   pbtxn.TxnIsolation_SI,
				SnapshotTS:  snapTS,
				LockService: "1234567890123456789ft2-cn",
			},
			createTS: snapTS,
		}
		sqlCtx := sqlexec.NewSqlContext(t.Context(), "ft2-cn", txnOp, 0, nil)
		return sqlexec.NewSqlProcessWithContext(sqlCtx), txnOp
	}

	// Runtime registration uses the CN UUID. TxnMeta carries the versioned
	// service ID, which is deliberately different.
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("ft2-cn", rt)
	t.Cleanup(func() { runtime.CompareAndDeleteServiceBasedRuntime("ft2-cn", rt) })
	ls := &fakeLockService{}
	t.Run("missing_lock_service", func(t *testing.T) {
		proc, _ := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
		_, err := mkConsumer().lockFulltext2Tables(proc, w)
		require.Error(t, err)
	})
	lockservice.SetLockServiceByServiceID("ft2-cn", ls)
	t.Run("service_changed", func(t *testing.T) {
		proc, txnOp := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
		txnOp.meta.LockService = "old-service"
		_, err := mkConsumer().lockFulltext2Tables(proc, w)
		require.Error(t, err)
		require.Empty(t, txnOp.addedLocks)
	})

	for _, tc := range []struct {
		name         string
		result       lock.Result
		wantConflict bool
	}{
		{"older_commit", lock.Result{Timestamp: mkTS(100, 0)}, false},
		{"waited_for_rollback", lock.Result{HasConflict: true}, false},
		{"merge_committed_before_lock", lock.Result{Timestamp: mkTS(100, 5)}, true},
		{"merge_at_exclusive_snapshot", lock.Result{Timestamp: mkTS(100, 1)}, true},
		{"waited_for_merge_commit", lock.Result{HasConflict: true, HasPrevCommit: true, Timestamp: mkTS(100, 1)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var lockedIDs []uint64
			ls.lockFn = func(_ context.Context, tableID uint64, rows [][]byte, txnID []byte, opts lock.LockOptions) (lock.Result, error) {
				lockedIDs = append(lockedIDs, tableID)
				require.Equal(t, lock.Granularity_Range, opts.Granularity)
				require.Equal(t, lock.LockMode_Exclusive, opts.Mode)
				require.Len(t, rows, 2)
				require.Equal(t, []byte("txn-1"), txnID)
				res := tc.result
				res.LockedOn = lock.LockTable{Table: tableID}
				return res, nil
			}
			proc, txnOp := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
			retryAt, err := mkConsumer().lockFulltext2Tables(proc, w)
			if tc.wantConflict {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), "got %v", err)
				require.Equal(t, tc.result.Timestamp, retryAt)
			} else {
				require.NoError(t, err)
				require.True(t, retryAt.IsEmpty())
			}
			require.Equal(t, []uint64{101, 102}, lockedIDs)
			require.Len(t, txnOp.addedLocks, len(lockedIDs))
		})
	}

	t.Run("metadata_first_rc", func(t *testing.T) {
		var ids []uint64
		ls.lockFn = func(_ context.Context, id uint64, _ [][]byte, _ []byte, _ lock.LockOptions) (lock.Result, error) {
			ids = append(ids, id)
			return lock.Result{LockedOn: lock.LockTable{Table: id}}, nil
		}
		proc, op := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
		op.meta.Isolation = pbtxn.TxnIsolation_RC
		writer := newFT2Writer("ngram")
		writer.metadataFirst = true
		_, err := mkConsumer().lockFulltext2Tables(proc, writer)
		require.NoError(t, err)
		require.Equal(t, []uint64{102, 101}, ids)
	})

	t.Run("second_lock_canceled", func(t *testing.T) {
		ls.lockFn = func(_ context.Context, tableID uint64, _ [][]byte, _ []byte, _ lock.LockOptions) (lock.Result, error) {
			if tableID == 102 {
				return lock.Result{}, context.Canceled
			}
			return lock.Result{LockedOn: lock.LockTable{Table: tableID}}, nil
		}
		proc, txnOp := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
		retryAt, err := mkConsumer().lockFulltext2Tables(proc, w)
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, retryAt.IsEmpty())
		require.Equal(t, []lock.LockTable{{Table: 101}}, txnOp.addedLocks)
	})

	t.Run("retry_only_before_write", func(t *testing.T) {
		ls.lockFn = func(_ context.Context, id uint64, _ [][]byte, _ []byte, _ lock.LockOptions) (lock.Result, error) {
			return lock.Result{LockedOn: lock.LockTable{Table: id}, Timestamp: mkTS(int64(id), 0)}, nil
		}
		for _, failure := range []string{"success", "rollback", "wait", "write", "commit", "still_stale"} {
			t.Run(failure, func(t *testing.T) {
				_, first := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 0))
				_, second := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(102, 1))
				tc := &fulltext2TxnClient{ops: []*fakeLockTxnOp{first, second}}
				c := mkConsumer()
				c.cnTxnClient = tc
				injected := errors.New("injected failure")
				switch failure {
				case "rollback":
					first.rollbackErr = injected
				case "wait":
					tc.waitErr = injected
				case "commit":
					second.commitErr = injected
				case "still_stale":
					second.meta.SnapshotTS = mkTS(102, 0)
				}
				writes := 0
				err := c.runFulltext2Txn(t.Context(), &MockRetriever{}, w, true, func(proc *sqlexec.SqlProcess) error {
					require.Same(t, second, proc.SqlCtx.Txn())
					writes++
					if failure == "write" {
						return injected
					}
					return nil
				})
				require.Equal(t, 1, first.rollbacks)
				require.Zero(t, first.commits)
				if failure == "rollback" {
					require.True(t, tc.waited.IsEmpty())
				} else {
					require.Equal(t, mkTS(102, 0), tc.waited)
				}
				switch failure {
				case "success":
					require.NoError(t, err)
					require.Equal(t, 1, second.commits)
				case "still_stale":
					var conflict *moerr.Error
					require.ErrorAs(t, err, &conflict)
					require.True(t, moerr.IsMoErrCode(conflict, moerr.ErrTxnWWConflict))
					require.Equal(t, 1, second.rollbacks)
				default:
					require.ErrorIs(t, err, injected)
				}
				if failure == "rollback" || failure == "wait" || failure == "still_stale" {
					require.Zero(t, writes)
				} else {
					require.Equal(t, 1, writes)
				}
			})
		}
	})

	t.Run("optimistic_txn_is_noop", func(t *testing.T) {
		ls.lockFn = nil
		proc, txnOp := mkProc(pbtxn.TxnMode_Optimistic, mkTS(100, 1))
		_, err := mkConsumer().lockFulltext2Tables(proc, w)
		require.NoError(t, err)
		require.Empty(t, txnOp.addedLocks)
	})
}
