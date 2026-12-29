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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func newFulltext2ConsumerForTest() *IndexConsumer {
	return &IndexConsumer{
		sqlWriter:    newFT2Writer("ngram"),
		sqlBufSendCh: make(chan []byte),
	}
}

func TestRunFulltext2CancellationReportsError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	errch := make(chan error, 1)
	done := make(chan struct{})

	go func() {
		RunFulltext2(newFulltext2ConsumerForTest(), ctx, errch, &MockRetriever{dtype: ISCPDataType_Snapshot})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RunFulltext2 did not stop after context cancellation")
	}
	select {
	case err := <-errch:
		require.ErrorIs(t, err, context.Canceled)
	default:
		t.Fatal("RunFulltext2 did not report context cancellation")
	}
}

func TestRunFulltext2FullErrorChannelDoesNotBlock(t *testing.T) {
	existing := errors.New("existing consumer error")
	errch := make(chan error, 1)
	errch <- existing
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})

	go func() {
		RunFulltext2(newFulltext2ConsumerForTest(), ctx, errch, &MockRetriever{dtype: ISCPDataType_Snapshot})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RunFulltext2 blocked while reporting into a full error channel")
	}
	select {
	case err := <-errch:
		require.ErrorIs(t, err, existing)
	default:
		t.Fatal("the existing error was lost from a full error channel")
	}
}

type fakeLockService struct {
	lockservice.LockService
	lockFn func(ctx context.Context, tableID uint64, rows [][]byte, txnID []byte, options lock.LockOptions) (lock.Result, error)
}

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
	meta       pbtxn.TxnMeta
	createTS   timestamp.Timestamp
	addedLocks []lock.LockTable
}

func (t *fakeLockTxnOp) Txn() pbtxn.TxnMeta              { return t.meta }
func (t *fakeLockTxnOp) CreateTS() timestamp.Timestamp   { return t.createTS }
func (t *fakeLockTxnOp) LockSkipped(uint64, lock.LockMode) bool { return false }
func (t *fakeLockTxnOp) AddLockTable(l lock.LockTable) error {
	t.addedLocks = append(t.addedLocks, l)
	return nil
}

func TestLockOutputTablesForWrite(t *testing.T) {
	mkTS := func(pt int64, lt uint32) timestamp.Timestamp {
		return timestamp.Timestamp{PhysicalTime: pt, LogicalTime: lt}
	}
	mkConsumer := func() *IndexConsumer {
		return &IndexConsumer{
			cnUUID: "cn-1",
			outputTables: []indexOutputTable{
				{name: "__mo_index_secondary_store", id: 101},
				{name: "__mo_index_secondary_meta", id: 102},
			},
		}
	}
	mkProc := func(mode pbtxn.TxnMode, snapTS timestamp.Timestamp) (*sqlexec.SqlProcess, *fakeLockTxnOp) {
		txnOp := &fakeLockTxnOp{
			meta: pbtxn.TxnMeta{
				ID:          []byte("txn-1"),
				Mode:        mode,
				Isolation:   pbtxn.TxnIsolation_SI,
				SnapshotTS:  snapTS,
				LockService: "cn-1",
			},
			createTS: snapTS,
		}
		sqlCtx := sqlexec.NewSqlContext(context.Background(), "cn-1", txnOp, 0, nil)
		return sqlexec.NewSqlProcessWithContext(sqlCtx), txnOp
	}

	orig := getLockServiceByServiceID
	t.Cleanup(func() { getLockServiceByServiceID = orig })

	t.Run("locks_in_output_order_and_succeeds_when_no_newer_commit", func(t *testing.T) {
		var lockedIDs []uint64
		getLockServiceByServiceID = func(serviceID string) lockservice.LockService {
			require.Equal(t, "cn-1", serviceID)
			return &fakeLockService{
				lockFn: func(_ context.Context, tableID uint64, rows [][]byte, txnID []byte, opts lock.LockOptions) (lock.Result, error) {
					lockedIDs = append(lockedIDs, tableID)
					require.Equal(t, lock.Granularity_Range, opts.Granularity)
					require.Equal(t, lock.LockMode_Exclusive, opts.Mode)
					require.Len(t, rows, 2)
					require.Equal(t, []byte("txn-1"), txnID)
					return lock.Result{
						LockedOn:  lock.LockTable{Table: tableID},
						Timestamp: mkTS(100, 0), // <= snapshotTS (100, 1)
					}, nil
				},
			}
		}
		proc, txnOp := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
		require.NoError(t, mkConsumer().lockOutputTablesForWrite(proc))
		require.Equal(t, []uint64{101, 102}, lockedIDs)
		require.Len(t, txnOp.addedLocks, 2)
	})

	t.Run("aborts_when_concurrent_merge_committed_and_unlocked_after_snapshot", func(t *testing.T) {
		getLockServiceByServiceID = func(string) lockservice.LockService {
			return &fakeLockService{
				lockFn: func(_ context.Context, tableID uint64, _ [][]byte, _ []byte, _ lock.LockOptions) (lock.Result, error) {
					return lock.Result{
						LockedOn:    lock.LockTable{Table: tableID},
						HasConflict: false,
						Timestamp:   mkTS(100, 5), // > snapshotTS (100, 1)
					}, nil
				},
			}
		}
		proc, _ := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
		err := mkConsumer().lockOutputTablesForWrite(proc)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), "expected ErrTxnWWConflict, got %v", err)
	})

	t.Run("aborts_when_waited_on_concurrent_merge_commit", func(t *testing.T) {
		getLockServiceByServiceID = func(string) lockservice.LockService {
			return &fakeLockService{
				lockFn: func(_ context.Context, tableID uint64, _ [][]byte, _ []byte, _ lock.LockOptions) (lock.Result, error) {
					return lock.Result{
						LockedOn:      lock.LockTable{Table: tableID},
						HasConflict:   true,
						HasPrevCommit: true,
						Timestamp:     mkTS(100, 1), // == snapshotTS with waited commit
					}, nil
				},
			}
		}
		proc, _ := mkProc(pbtxn.TxnMode_Pessimistic, mkTS(100, 1))
		err := mkConsumer().lockOutputTablesForWrite(proc)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), "expected ErrTxnWWConflict, got %v", err)
	})

	t.Run("optimistic_txn_is_noop", func(t *testing.T) {
		called := false
		getLockServiceByServiceID = func(string) lockservice.LockService {
			called = true
			return nil
		}
		proc, _ := mkProc(pbtxn.TxnMode_Optimistic, mkTS(100, 1))
		require.NoError(t, mkConsumer().lockOutputTablesForWrite(proc))
		require.False(t, called)
	})
}
