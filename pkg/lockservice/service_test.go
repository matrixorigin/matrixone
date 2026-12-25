// Copyright 2022 Matrix Origin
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

package lockservice

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

var (
	runners = map[string]func(t *testing.T, table uint64, fn func(context.Context, *service, *localLockTable)){
		"local": getRunner(false),
		// "remote": getRunner(true),
	}
)

// newTestTxnIterFunc preserves Config.TxnIterFunc's early-stop contract: once
// the visitor returns false, later transaction IDs must not be observed.
func newTestTxnIterFunc(txnIDs ...[]byte) func(func([]byte) bool) {
	return func(fn func([]byte) bool) {
		for _, txnID := range txnIDs {
			if !fn(txnID) {
				return
			}
		}
	}
}

func TestNewTestTxnIterFuncStopsWhenVisitorReturnsFalse(t *testing.T) {
	txn1 := newTestTxnID(1)
	txn2 := newTestTxnID(2)
	txn3 := newTestTxnID(3)
	var visited [][]byte

	newTestTxnIterFunc(txn1, txn2, txn3)(func(txnID []byte) bool {
		visited = append(visited, txnID)
		return string(txnID) != string(txn2)
	})

	require.Equal(t, [][]byte{txn1, txn2}, visited)
}

func getRunner(remote bool) func(t *testing.T, table uint64, fn func(context.Context, *service, *localLockTable)) {
	return func(
		t *testing.T,
		table uint64,
		fn func(context.Context, *service, *localLockTable)) {
		runLockServiceTests(
			t,
			[]string{"s1", "s2"},
			func(alloc *lockTableAllocator, ss []*service) {
				s1 := ss[0]
				ctx, cancel := context.WithTimeout(context.Background(), time.Second*20)
				defer cancel()

				option := newTestRowExclusiveOptions()
				rows := newTestRows(1)
				txn1 := newTestTxnID(1)
				_, err := s1.Lock(ctx, table, rows, txn1, option)
				require.NoError(t, err, err)
				require.NoError(t, s1.Unlock(ctx, txn1, timestamp.Timestamp{}))

				lt, err := s1.getLockTable(context.Background(), 0, table)
				require.NoError(t, err)
				require.Equal(t, table, lt.getBind().Table)
				require.Equal(t, table, lt.getBind().OriginTable)

				target := s1
				if remote {
					target = ss[1]
				}

				fn(ctx, target, lt.(*localLockTable))
			})
	}
}

func TestRowLock(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()

					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
				})
		})
	}
}

func TestReentrantRowLock(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)

					res, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					require.True(t, res.NewLockAdd)

					res, err = s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					require.False(t, res.NewLockAdd)

					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()

					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
				})
		})
	}
}

func TestRowLockWithSharedAndExclusive(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					sharedOptions := newTestRowSharedOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					// txn1 hold the lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					// txn2 blocked by txn1
					c := make(chan struct{})
					go func() {
						defer close(c)

						_, err := s.Lock(ctx, table, rows, txn2, sharedOptions)
						require.NoError(t, err)
						defer func() {
							assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						}()

						checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					<-c
				})
		})
	}
}

func TestRowLockWithSharedAndShared(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowSharedOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
						checkLock(t, lt, rows[0], nil, nil, nil)
					}()
					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)

					_, err = s.Lock(ctx, table, rows, txn2, option)
					require.NoError(t, err)
					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
					}()
					checkLock(t, lt, rows[0], [][]byte{txn1, txn2}, nil, nil)
				})
		})
	}
}

func TestRangeLock(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()

					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
				})
		})
	}
}

func TestReentrantRangeLock(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable,
				) {
					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)

					res, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					require.True(t, res.NewLockAdd)

					res, err = s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					require.False(t, res.NewLockAdd)

					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()

					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
				})
		})
	}
}

func TestRangeLockWithSharedAndExclusive(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {

					option := newTestRangeExclusiveOptions()
					sharedOptions := newTestRangeSharedOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					// keep txn1 cannot close by orphan txn
					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					// txn1 hold the lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					// txn2 blocked by txn1
					c := make(chan struct{})
					go func() {
						defer close(c)

						_, err := s.Lock(ctx, table, rows, txn2, sharedOptions)
						require.NoError(t, err)
						defer func() {
							assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						}()

						checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
						checkLock(t, lt, rows[1], [][]byte{txn2}, nil, nil)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					require.NoError(t, waitLocalWaiters(lt, rows[1], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})
					checkLock(t, lt, rows[1], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					<-c
				})
		})
	}
}

func TestRangeLockWithSharedAndShared(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRangeSharedOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
						checkLock(t, lt, rows[0], nil, nil, nil)
						checkLock(t, lt, rows[1], nil, nil, nil)
					}()
					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
					checkLock(t, lt, rows[1], [][]byte{txn1}, nil, nil)

					_, err = s.Lock(ctx, table, rows, txn2, option)
					require.NoError(t, err)
					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
						checkLock(t, lt, rows[1], [][]byte{txn1}, nil, nil)
					}()
					checkLock(t, lt, rows[0], [][]byte{txn1, txn2}, nil, nil)
					checkLock(t, lt, rows[1], [][]byte{txn1, txn2}, nil, nil)
				})
		})
	}
}

func TestRowLockWithConflict(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					// txn1 hold the lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					// txn2 blocked by txn1
					c := make(chan struct{})
					go func() {
						defer close(c)

						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
						defer func() {
							assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						}()

						checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					<-c
				})
		})
	}
}

func TestRangeLockWithConflict(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					err := os.Setenv("mo_reuse_enable_checker", "true")
					require.NoError(t, err)
					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					// txn1 hold the lock
					_, err = s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					// txn2 blocked by txn1
					c := make(chan struct{})
					go func() {
						defer close(c)

						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
						defer func() {
							assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						}()

						checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
						checkLock(t, lt, rows[1], [][]byte{txn2}, nil, nil)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					require.NoError(t, waitLocalWaiters(lt, rows[1], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})
					checkLock(t, lt, rows[1], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					<-c
				})
		})
	}
}

func TestRowLockWithWaitQueue(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {

					option := newTestRowExclusiveOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					var wg sync.WaitGroup
					wg.Add(2)

					// add txn2 into wait waitTxns
					close2 := make(chan struct{})
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
						<-close2
						require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					}()
					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					// add txn3 into wait waitTxns
					close3 := make(chan struct{})
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn3, option)
						require.NoError(t, err)

						<-close3
						require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 2))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2, txn3}, []int32{3, 3})

					// close txn1, txn2 get lock
					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					checkLock(t, lt, rows[0], [][]byte{txn2}, [][]byte{txn3}, []int32{3})

					// close txn2, txn3 get lock
					close(close2)
					require.NoError(t, waitLocalWaiters(lt, rows[0], 0))
					checkLock(t, lt, rows[0], [][]byte{txn3}, nil, nil)

					close(close3)
					wg.Wait()
				})
		})
	}
}

func TestLockReadWitnessAfterHolderHandoff(t *testing.T) {
	runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, ss []*service) {
		s := ss[0]
		ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		const table = 10
		rows := newTestRows(1)
		options := newTestRowExclusiveOptions()
		first, next, waiting := []byte("first-holder-txn"), []byte("next-holder--txn"), []byte("waiting-read-txn")
		var workers sync.WaitGroup
		defer func() {
			stop()
			workers.Wait()
			for _, txn := range [][]byte{first, next, waiting} {
				assert.NoError(t, s.Unlock(context.Background(), txn, timestamp.Timestamp{}))
			}
		}()

		_, err := s.Lock(ctx, table, rows, first, options)
		require.NoError(t, err)
		lockTable, err := s.getLockTable(ctx, 0, table)
		require.NoError(t, err)
		lt := lockTable.(*localLockTable)
		nextAcquired := make(chan error, 1)
		workers.Go(func() {
			_, err := s.Lock(ctx, table, rows, next, options)
			nextAcquired <- err
		})
		require.NoError(t, waitLocalWaiters(lt, rows[0], 1))

		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		observation := &resource.LockReadObservation{}
		waitCtx = resource.ContextWithLockReadAcquisition(waitCtx, observation)
		waitDone := make(chan error, 1)
		workers.Go(func() {
			start := observation.Start()
			result, err := s.Lock(waitCtx, table, rows, waiting, options)
			observation.Finish(waitCtx, resource.LockReadAcquisition, start, err)
			observation.ObserveAcquisitionConflict(result.HasConflict, err)
			waitDone <- err
		})
		require.NoError(t, waitLocalWaiters(lt, rows[0], 2))
		require.NoError(t, s.Unlock(ctx, first, timestamp.Timestamp{}))
		select {
		case err := <-nextAcquired:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("second transaction did not acquire the lock")
		}
		require.NoError(t, waitLocalWaiters(lt, rows[0], 1))

		cancel()
		select {
		case err := <-waitDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("canceled lock wait did not return")
		}
		checkLock(t, lt, rows[0], [][]byte{next}, nil, nil)
		root := resource.NewRoot(resource.ConnExternal)
		root.MergeLockRead(observation)
		_, snapshot := root.SealWithLockRead(0)
		diagnostic := snapshot.Diagnostic([16]byte{}, 1, true)
		require.True(t, diagnostic.Conflict)
		require.Equal(t, "acquisition", diagnostic.LastIncomplete)
		wire, err := json.Marshal(diagnostic)
		require.NoError(t, err)
		require.Contains(t, string(wire), `"observed_conflict_txn_id":"`+hex.EncodeToString(first)+`"`)
		require.NotContains(t, string(wire), `"conflict_txn_id":`)
	})
}

func TestRangeLockWithWaitQueue(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {

					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					var wg sync.WaitGroup
					wg.Add(2)

					// add txn2 into wait waitTxns
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
						require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					}()
					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					// add txn3 into wait waitTxns
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn3, option)
						require.NoError(t, err)
						require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 2))
					require.NoError(t, waitLocalWaiters(lt, rows[1], 2))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2, txn3}, []int32{3, 3})
					checkLock(t, lt, rows[1], [][]byte{txn1}, [][]byte{txn2, txn3}, []int32{3, 3})

					// close txn1, txn2 or txn3 get lock
					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					wg.Wait()
				})
		})
	}
}

func TestRowLockWithSameTxnWithConflict(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {

					option := newTestRowExclusiveOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					var wg sync.WaitGroup
					wg.Add(2)

					// add txn2 op1 into wait waitTxns
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
					}()
					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					// add txn2 op2 into wait waitTxns
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 2))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2, txn2}, []int32{3, 3})

					// close txn1, txn2 get lock
					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.NoError(t, waitLocalWaiters(lt, rows[0], 0))
					checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)

					wg.Wait()
					require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
				})
		})
	}
}

func TestRangeLockWithSameTxnWithConflict(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {

					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					var wg sync.WaitGroup
					wg.Add(2)

					// add txn2 op1 into wait waitTxns
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
					}()
					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
					require.NoError(t, waitLocalWaiters(lt, rows[1], 1))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})
					checkLock(t, lt, rows[1], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

					// add txn2 op2 into wait waitTxns
					go func() {
						defer wg.Done()
						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 2))
					require.NoError(t, waitLocalWaiters(lt, rows[1], 2))
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2, txn2}, []int32{3, 3})
					checkLock(t, lt, rows[1], [][]byte{txn1}, [][]byte{txn2, txn2}, []int32{3, 3})

					// close txn1, txn2 get lock
					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))

					require.NoError(t, waitLocalWaiters(lt, rows[0], 0))
					require.NoError(t, waitLocalWaiters(lt, rows[1], 0))

					wg.Wait()

					checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
					checkLock(t, lt, rows[1], [][]byte{txn2}, nil, nil)
					require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
				})
		})
	}
}

func TestManyRowLock(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()

					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
					checkLock(t, lt, rows[1], [][]byte{txn1}, nil, nil)
				})
		})
	}
}

func TestManyRangeLock(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2, 3, 4)
					txn1 := newTestTxnID(1)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()

					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
					checkLock(t, lt, rows[1], [][]byte{txn1}, nil, nil)
					checkLock(t, lt, rows[2], [][]byte{txn1}, nil, nil)
					checkLock(t, lt, rows[3], [][]byte{txn1}, nil, nil)
				})
		})
	}
}

func TestManyRowLockWithConflict(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					// txn1 hold the lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					// txn2 blocked by txn1
					c := make(chan struct{})
					go func() {
						defer close(c)

						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
						defer func() {
							assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						}()

						checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
						checkLock(t, lt, rows[1], [][]byte{txn2}, nil, nil)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))

					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})
					checkLock(t, lt, rows[1], [][]byte{txn1}, nil, nil)

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					<-c
				})
		})
	}
}

func TestManyRangeLockWithConflict(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2, 3, 4)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

					// txn1 hold the lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					// txn2 blocked by txn1
					c := make(chan struct{})
					go func() {
						defer close(c)

						_, err := s.Lock(ctx, table, rows, txn2, option)
						require.NoError(t, err)
						defer func() {
							assert.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
						}()

						checkLock(t, lt, rows[0], [][]byte{txn2}, nil, nil)
						checkLock(t, lt, rows[1], [][]byte{txn2}, nil, nil)
						checkLock(t, lt, rows[2], [][]byte{txn2}, nil, nil)
						checkLock(t, lt, rows[3], [][]byte{txn2}, nil, nil)
					}()

					require.NoError(t, waitLocalWaiters(lt, rows[0], 1))

					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})
					checkLock(t, lt, rows[1], [][]byte{txn1}, [][]byte{txn2}, []int32{3})
					checkLock(t, lt, rows[2], [][]byte{txn1}, nil, nil)
					checkLock(t, lt, rows[3], [][]byte{txn1}, nil, nil)

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					<-c
				})
		})
	}
}

func TestManyRowLockInManyGoroutines(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1, 2, 3, 4, 5, 6)

					var succeeds atomic.Int32
					sum := int32(10)
					var wg sync.WaitGroup
					for i := int32(0); i < sum; i++ {
						wg.Add(1)
						go func(i int32) {
							defer wg.Done()
							txnID := newTestTxnID(byte(i))
							_, err := s.Lock(ctx, table, rows, txnID, option)
							require.NoError(t, err)
							require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
							succeeds.Add(1)
						}(i)
					}
					wg.Wait()
					assert.Equal(t, sum, succeeds.Load())
				})
		})
	}
}

func TestManyRangeLockInManyGoroutines(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRangeExclusiveOptions()
					rows := newTestRows(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)

					var succeeds atomic.Int32
					sum := int32(10)
					var wg sync.WaitGroup
					for i := int32(0); i < sum; i++ {
						wg.Add(1)
						go func(i int32) {
							defer wg.Done()
							txnID := newTestTxnID(byte(i))
							_, err := s.Lock(ctx, table, rows, txnID, option)
							require.NoError(t, err)
							require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
							succeeds.Add(1)
						}(i)
					}
					wg.Wait()
					assert.Equal(t, sum, succeeds.Load())
				})
		})
	}
}

func TestCtxCancelWhileWaiting(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3)

					// txn1 hold the lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)

					// txn2 blocked by txn1
					ctx2, cancel := context.WithTimeout(context.Background(), time.Second*10)
					var wg1 sync.WaitGroup
					var wg2 sync.WaitGroup
					wg1.Add(1)
					go func() {
						defer wg1.Done()

						_, err := s.Lock(ctx2, table, rows, txn2, option)
						require.Error(t, err)

						require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					}()
					waitLocalWaiters(lt, rows[0], 1)

					wg2.Add(1)
					go func() {
						defer wg2.Done()

						_, err := s.Lock(ctx, table, rows, txn3, option)
						require.NoError(t, err)
						require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
					}()
					waitLocalWaiters(lt, rows[0], 2)
					checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2, txn3}, []int32{3, 3})

					// cancel txn2
					cancel()
					wg1.Wait()
					// unlock txn1, txn3 will get lock
					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))

					wg2.Wait()
				})
		})
	}
}

func TestDeadLock(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					row1 := newTestRows(1)
					row2 := newTestRows(2)
					row3 := newTestRows(3)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)

					mustAddTestLock(t, ctx, s, 1, txn1, row1, pb.Granularity_Row)
					mustAddTestLock(t, ctx, s, 1, txn2, row2, pb.Granularity_Row)
					mustAddTestLock(t, ctx, s, 1, txn3, row3, pb.Granularity_Row)

					var wg sync.WaitGroup
					wg.Add(3)
					go func() {
						defer wg.Done()
						// txn2 <- txn1
						maybeAddTestLockWithDeadlock(t, ctx, s, table, txn1, row2,
							pb.Granularity_Row)
						require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()
					go func() {
						defer wg.Done()
						// txn3 <- txn2
						maybeAddTestLockWithDeadlock(t, ctx, s, table, txn2, row3,
							pb.Granularity_Row)
						require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					}()
					go func() {
						defer wg.Done()
						// txn1 <- txn3
						maybeAddTestLockWithDeadlock(t, ctx, s, table, txn3, row1,
							pb.Granularity_Row)
						require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
					}()
					// txn1 - txn3 - txn2 - txn1
					wg.Wait()
				})
		})
	}
}

func TestDeadLockWithRange(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)
					range1 := newTestRows(1, 2)
					range2 := newTestRows(3, 4)
					range3 := newTestRows(5, 6)

					mustAddTestLock(t, ctx, s, 1, txn1, range1, pb.Granularity_Range)
					mustAddTestLock(t, ctx, s, 1, txn2, range2, pb.Granularity_Range)
					mustAddTestLock(t, ctx, s, 1, txn3, range3, pb.Granularity_Range)

					var wg sync.WaitGroup
					wg.Add(3)
					go func() {
						defer wg.Done()
						maybeAddTestLockWithDeadlock(t, ctx, s, table, txn1, range2,
							pb.Granularity_Range)
						require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()
					go func() {
						defer wg.Done()
						maybeAddTestLockWithDeadlock(t, ctx, s, table, txn2, range3,
							pb.Granularity_Range)
						require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					}()
					go func() {
						defer wg.Done()
						maybeAddTestLockWithDeadlock(t, ctx, s, table, txn3, range1,
							pb.Granularity_Range)
						require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
					}()
					wg.Wait()
				})
		})
	}
}

func TestDeadLockWith2Txn(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					row1 := newTestRows(1)
					row2 := newTestRows(2)

					mustAddTestLock(t, ctx, s, 1, txn1, row1, pb.Granularity_Row)
					mustAddTestLock(t, ctx, s, 1, txn2, row2, pb.Granularity_Row)

					// Make both detector workers finish traversing the same cycle
					// before either one can choose and abort a victim.
					originalFetch := s.deadlockDetector.waitTxnsFetchFunc
					cycleFound := make(chan struct{}, 2)
					release := make(chan struct{})
					released := false
					defer func() {
						if !released {
							close(release)
						}
					}()
					var blockedChecks atomic.Int32
					s.deadlockDetector.waitTxnsFetchFunc = func(
						ctx context.Context,
						txn pb.WaitTxn,
						waiters *waiters,
					) (bool, error) {
						added, err := originalFetch(ctx, txn, waiters)
						if err == nil && !added && blockedChecks.Add(1) <= 2 {
							cycleFound <- struct{}{}
							<-release
						}
						return added, err
					}

					type lockResult struct {
						lockErr   error
						unlockErr error
					}
					results := make(chan lockResult, 2)
					lock := func(txnID []byte, rows [][]byte) {
						_, lockErr := s.Lock(ctx, 1, rows, txnID, newTestRowExclusiveOptions())
						results <- lockResult{
							lockErr:   lockErr,
							unlockErr: s.Unlock(ctx, txnID, timestamp.Timestamp{}),
						}
					}
					go lock(txn1, row2)
					go lock(txn2, row1)

					for range 2 {
						select {
						case <-cycleFound:
						case <-time.After(5 * time.Second):
							require.FailNow(t, "detector workers did not both find the cycle")
						}
					}
					close(release)
					released = true

					deadlocks := 0
					successes := 0
					for range 2 {
						select {
						case result := <-results:
							require.NoError(t, result.unlockErr)
							if result.lockErr == nil {
								successes++
								continue
							}
							require.True(t,
								moerr.IsMoErrCode(result.lockErr, moerr.ErrDeadLockDetected),
								"unexpected lock error: %v", result.lockErr)
							deadlocks++
						case <-time.After(5 * time.Second):
							require.FailNow(t, "lock attempts did not finish")
						}
					}
					require.Equal(t, 1, deadlocks)
					require.Equal(t, 1, successes)
				})
		})
	}
}

func TestNewWaitSubmitsDeadlockCheckBeforeLazyTick(t *testing.T) {
	previous := defaultLazyCheckDuration.Load().(time.Duration)
	defer defaultLazyCheckDuration.Store(previous)

	runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2"}, 10*time.Second, func(_ *lockTableAllocator, services []*service) {
		require.Equal(t, 30*time.Second, defaultLazyCheckDuration.Load())
		s := services[0]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const tableID = uint64(29457)
		row := [][]byte{{1}}
		holder, waiting := []byte("holder"), []byte("waiting")
		mustAddTestLock(t, ctx, s, tableID, holder, row, pb.Granularity_Row)

		checked := make(chan struct{}, 1)
		s.deadlockDetector.mu.Lock()
		s.deadlockDetector.mu.preCheckFunc = func(_ []byte, txn pb.WaitTxn) error {
			if string(txn.TxnID) == string(waiting) {
				select {
				case checked <- struct{}{}:
				default:
				}
			}
			return nil
		}
		s.deadlockDetector.mu.Unlock()

		result := make(chan error, 1)
		go func() {
			_, err := s.Lock(ctx, tableID, row, waiting, newTestRowExclusiveOptions())
			result <- err
		}()
		select {
		case <-checked:
		case <-ctx.Done():
			t.Fatal("new wait did not submit a deadlock check before the lazy tick")
		}
		require.NoError(t, s.Unlock(ctx, holder, timestamp.Timestamp{}))
		require.NoError(t, <-result)
		require.NoError(t, s.Unlock(ctx, waiting, timestamp.Timestamp{}))
	}, func(*Config) { defaultLazyCheckDuration.Store(30 * time.Second) })
}

func TestDeadLockWithIndirectDependsOn(t *testing.T) {
	for name, runner := range runners {
		if name == "local" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			table := uint64(10)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					// row1: txn1 : txn2, txn3
					// row4: txn4 : txn3, txn2

					row1 := newTestRows(1)
					row4 := newTestRows(4)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)
					txn4 := newTestTxnID(4)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3, txn4)

					mustAddTestLock(t, ctx, s, table, txn1, row1, pb.Granularity_Row)
					mustAddTestLock(t, ctx, s, table, txn4, row4, pb.Granularity_Row)

					var wg sync.WaitGroup
					wg.Add(4)
					go func() {
						defer wg.Done()

						// row1 wait list: txn2
						maybeAddTestLockWithDeadlockWithWaitRetry(
							t,
							ctx,
							s,
							table,
							txn2,
							row1,
							pb.Granularity_Row,
							time.Second*5,
						)
					}()
					go func() {
						defer wg.Done()

						// row4 wait list: txn3
						waitLocalWaiters(lt, row4[0], 1)

						// row4 wait list: txn3, txn2
						maybeAddTestLockWithDeadlockWithWaitRetry(
							t,
							ctx,
							s,
							table,
							txn2,
							row4,
							pb.Granularity_Row,
							time.Second*5,
						)

						require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					}()

					go func() {
						defer wg.Done()

						// row1 wait list: txn2
						waitLocalWaiters(lt, row1[0], 1)

						// row1 wait list: txn2, txn3
						maybeAddTestLockWithDeadlockWithWaitRetry(
							t,
							ctx,
							s,
							table,
							txn3,
							row1,
							pb.Granularity_Row,
							time.Second*5,
						)

						require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
					}()
					go func() {
						defer wg.Done()

						// row4 wait list: txn3
						maybeAddTestLockWithDeadlockWithWaitRetry(
							t,
							ctx,
							s,
							table,
							txn3,
							row4,
							pb.Granularity_Row,
							time.Second*5)
					}()

					// row1:  txn1 : txn2, txn3
					waitLocalWaiters(lt, row1[0], 2)
					// row4:  txn4 : txn3, txn2
					waitLocalWaiters(lt, row4[0], 2)

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.NoError(t, s.Unlock(ctx, txn4, timestamp.Timestamp{}))

					wg.Wait()
				})
		})
	}
}

func TestWaiterAwakeOnDeadLock(t *testing.T) {
	for name, runner := range runners {
		if name == "local" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			table := uint64(10)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					// row1: txn1 : txn2, txn3

					row1 := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3)

					mustAddTestLock(t, ctx, s, table, txn1, row1, pb.Granularity_Row)

					var wg sync.WaitGroup
					wg.Add(2)
					go func() {
						defer wg.Done()

						// row1 wait list: txn2
						maybeAddTestLockWithDeadlockWithWaitRetry(
							t,
							ctx,
							s,
							table,
							txn2,
							row1,
							pb.Granularity_Row,
							time.Second*5,
						)
					}()

					go func() {
						defer wg.Done()

						// row1 wait list: txn2
						waitLocalWaiters(lt, row1[0], 1)

						// row1 wait list: txn2, txn3
						maybeAddTestLockWithDeadlockWithWaitRetry(
							t,
							ctx,
							s,
							table,
							txn3,
							row1,
							pb.Granularity_Row,
							time.Second*5,
						)

					}()

					// row1:  txn1 : txn2, txn3
					waitLocalWaiters(lt, row1[0], 2)

					t2 := lt.txnHolder.getActiveTxn(txn2, false, "")
					t2.Lock()
					t2.deadlockFound = true
					t2.Unlock()

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))

					t2.Lock()
					for _, w := range t2.blockedWaiters {
						w.notify(notifyValue{err: ErrDeadLockDetected}, getLogger(s.GetConfig().ServiceID))
					}
					t2.Unlock()

					require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					for {
						t3 := lt.txnHolder.getActiveTxn(txn3, false, "")
						t3.Lock()
						if len(t3.getHoldLocksLocked(0).tableBinds) > 0 {
							t3.Unlock()
							break
						}
						t3.Unlock()

						select {
						case <-ctx.Done():
							t3.Lock()
							require.True(t, len(t3.getHoldLocksLocked(0).tableBinds) > 0)
							t3.Unlock()
							return
						default:
						}
					}

					wg.Wait()
				})
		})
	}
}

func TestLockSuccWithKeepBindTimeout(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Millisecond*200,
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			for i := 0; i < 10; i++ {
				p := alloc.GetLatest(0, 0)
				require.True(t, p.Valid)
			}
		},
		nil,
	)

}

func TestAbortRemoteDeadlockTxn(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := l2.Lock(
					ctx,
					0,
					[][]byte{{1}},
					[]byte("txn2"),
					option)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected))
			}()

			// Wait until txn2's waiter is queued on l1 (one blocked waiter). Poll with
			// timeout to avoid unbounded spin or hang; small sleep avoids busy loop.
			deadline := time.Now().Add(time.Second * 5)
			var n int
			for time.Now().Before(deadline) {
				l1.events.mu.RLock()
				n = len(l1.events.mu.blockedWaiters)
				l1.events.mu.RUnlock()
				if n == 1 {
					break
				}
				time.Sleep(time.Millisecond * 5)
			}
			require.Equal(t, 1, n, "expected exactly one blocked waiter on l1 before abort")

			wait := pb.WaitTxn{TxnID: []byte("txn2"), WaiterAddress: l1.serviceID}
			l2.abortDeadlockTxn(wait, ErrDeadLockDetected)

			wg.Wait()
		},
		nil,
	)

}

func TestIssue3693(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Millisecond*200,
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()

			alloc.registerService(l.serviceID)

			alloc.setRestartService("s1")
			for {
				if l.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}
		},
		nil,
	)

}

func TestReLockSuccWithLockTableBindChanged(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			b := l1.tableGroups.get(0, 0).getBind()
			r := &remoteLockTable{bind: b}
			l1.tableGroups.Lock()
			l1.tableGroups.holders[0].tables[0] = r
			l1.tableGroups.Unlock()

			// should lock failed
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

		},
		nil,
	)
}

func TestUnlockWithContextKeepsTxnForRetryAfterRemoteTimeout(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txnID := []byte("user-lock-cleanup")
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}
			_, err := l1.Lock(ctx, 0, [][]byte{{1}}, txnID, option)
			require.NoError(t, err)

			localTable := l1.tableGroups.get(0, 0)
			bind := localTable.getBind()
			client := &blockingUnlockClient{unlockStarted: make(chan struct{}, 1)}
			l1.tableGroups.Lock()
			l1.tableGroups.holders[0].tables[0] = &remoteLockTable{
				bind:   bind,
				client: client,
				logger: l1.logger,
			}
			l1.tableGroups.Unlock()

			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), time.Millisecond*50)
			defer unlockCancel()
			err = l1.UnlockWithContext(unlockCtx, txnID, timestamp.Timestamp{})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NotNil(t, l1.activeTxnHolder.getActiveTxn(txnID, false, ""))
			_, err = l1.Lock(ctx, 0, [][]byte{{2}}, txnID, option)
			require.ErrorIs(t, err, ErrTxnNotFound,
				"a retryable close must fence late locks without opening a same-ID generation")

			l1.tableGroups.Lock()
			l1.tableGroups.holders[0].tables[0] = localTable
			l1.tableGroups.Unlock()
			require.NoError(t, l1.Unlock(ctx, txnID, timestamp.Timestamp{}))
			require.Nil(t, l1.activeTxnHolder.getActiveTxn(txnID, false, ""))
		},
		nil,
	)
}

func TestUnlockIgnoresCanceledCallerContextForTransactionCleanup(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txnID := []byte("timed-out-statement-cleanup")
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}
			_, err := l1.Lock(ctx, 0, [][]byte{{1}}, txnID, option)
			require.NoError(t, err)

			canceledCtx, cancelCanceledCtx := context.WithCancel(context.Background())
			cancelCanceledCtx()
			require.NoError(t, l1.Unlock(canceledCtx, txnID, timestamp.Timestamp{}))

			_, err = l1.Lock(ctx, 0, [][]byte{{1}}, []byte("contender"), option)
			require.NoError(t, err)
		},
		nil,
	)
}

func TestIssue4007(t *testing.T) {
	for _, keeperFirst := range []bool{false, true} {
		name := "retry_before_keeper"
		if keeperFirst {
			name = "keeper_before_lock"
		}
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			var seen atomic.Bool
			runLockServiceTestsWithLevel(
				t,
				zapcore.DebugLevel,
				[]string{"s1", "s2"},
				time.Second*1,
				func(_ *lockTableAllocator, s []*service) {
					l1 := s[0]
					l2 := s[1]
					require.NoError(t, l1.remote.keeper.Close())
					require.NoError(t, l2.remote.keeper.Close())

					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					option := pb.LockOptions{
						Granularity: pb.Granularity_Row,
						Mode:        pb.LockMode_Exclusive,
						Policy:      pb.WaitPolicy_Wait,
					}

					_, err := l1.Lock(ctx, 0, [][]byte{{1}}, []byte("txn1"), option)
					require.NoError(t, err)
					require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

					b := l1.tableGroups.get(0, 0).getBind()
					r := &remoteLockTable{bind: b}
					l1.tableGroups.removeWithFilter(func(_ uint64, table lockTable) bool {
						return table.getBind().Equal(b)
					}, closeReasonBindChanged)
					l1.tableGroups.set(0, 0, r)

					_, err = l2.Lock(ctx, 1, [][]byte{{1}}, []byte("txn2"), option)
					require.NoError(t, err)

					if keeperFirst {
						done := make(chan error, 1)
						go func() {
							defer close(done)
							_, err := l2.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), option)
							done <- err
						}()
						defer func() {
							releaseOnce.Do(func() { close(release) })
							cancel()
							for range done {
							}
						}()
						select {
						case <-started:
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
						l2.remote.keeper.(*lockTableKeeper).doKeepRemoteLock(ctx, nil, nil)
						releaseOnce.Do(func() { close(release) })
						err = <-done
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), err)
					} else {
						_, err = l2.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), option)
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), err)
					}

					// A rejected RPC can be retried until an authoritative keeper rejection
					// fences this transaction's exact bind. A fenced txn must release its
					// intents before a fresh txn can acquire that same allocator bind.
					_, err = l2.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), option)
					if keeperFirst {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), err)
						require.NoError(t, l2.Unlock(ctx, []byte("txn2"), timestamp.Timestamp{}))
						_, err = l2.Lock(ctx, 0, [][]byte{{1}}, []byte("txn3"), option)
						require.NoError(t, err)
						require.NoError(t, l2.Unlock(ctx, []byte("txn3"), timestamp.Timestamp{}))
					} else {
						require.NoError(t, err)
						require.NoError(t, l2.Unlock(ctx, []byte("txn2"), timestamp.Timestamp{}))
					}
				},
				nil,
				func(s *service) {
					if !keeperFirst {
						return
					}
					s.option.serverOpts = append(s.option.serverOpts, WithServerMessageFilter(func(req *pb.Request) bool {
						if req.Method == pb.Method_Lock && req.LockTable.Table == 0 && string(req.Lock.TxnID) == "txn2" && seen.CompareAndSwap(false, true) {
							close(started)
							<-release
						}
						return true
					}))
				},
			)
		})
	}
}

func TestIssue3654(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			// Establish the first lock with a live setup context. Lock-table
			// binding now observes caller cancellation, so using the intentionally
			// expired context below for setup would test the old cancellation bug
			// rather than the remote retry behavior covered by issue 3654.
			setupCtx, setupCancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer setupCancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
				RetryWait:   int64(time.Second),
			}

			_, err := l1.Lock(
				setupCtx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Nanosecond)
			defer cancel()

			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			if err != nil {
				require.True(
					t,
					moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) ||
						errors.Is(err, context.DeadlineExceeded) ||
						errors.Is(err, context.Canceled))
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Second*10)
				defer cleanupCancel()
				require.NoError(t, l2.Unlock(cleanupCtx, []byte("txn2"), timestamp.Timestamp{}))
			}
		},
		nil,
	)
}

func TestIssue17225(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
			require.NoError(t, l2.Unlock(ctx, []byte("txn2"), timestamp.Timestamp{}))

			// equivalent to restart tn
			alloc.mu.Lock()
			alloc.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
			alloc.mu.services = make(map[string]*serviceBinds)
			alloc.mu.Unlock()

			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{3}},
				[]byte("txn3"),
				option)
			require.NoError(t, err)

			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))
			require.NoError(t, l2.Unlock(ctx, []byte("txn3"), timestamp.Timestamp{}))
		},
		nil,
	)
}

func TestIssue17655(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			_, err = l1.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNewTxnInCNRollingRestart))
		},
		accelerateLockKeeperForShortTest,
	)
}

func TestIssue3537(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			b := alloc.getServiceBindsWithoutPrefix("s1")
			b.setStatus(pb.Status_ServiceLockEnable)

			for {
				if b.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))
			for {
				if b.isStatus(pb.Status_ServiceCanRestart) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}
		},
		accelerateLockKeeperForShortTest,
	)
}

func TestIssue3537_2(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			b := alloc.getServiceBindsWithoutPrefix("s1")
			b.setStatus(pb.Status_ServiceLockEnable)

			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			for {
				if b.isStatus(pb.Status_ServiceCanRestart) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}
		},
		accelerateLockKeeperForShortTest,
	)
}

func TestIssue3537_3(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			b := alloc.getServiceBindsWithoutPrefix("s1")
			b.setStatus(pb.Status_ServiceLockEnable)

			for {
				if b.isStatus(pb.Status_ServiceCanRestart) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}
		},
		accelerateLockKeeperForShortTest,
	)
}

func TestIssue3288(t *testing.T) {
	bindTimeout := time.Second
	if testing.Short() {
		bindTimeout = 200 * time.Millisecond
	}
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		bindTimeout,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			l1.Close()

			// Real scenario: after s1 (l1) dies, s2 (l2) acquires the lock. Caller retries on
			// ErrBackendClosed, ErrBackendCannotConnect, or
			// ErrLockTableBindChanged per API contract until success.
			//
			// No infinite wait: (1) success -> break; (2) retryable error -> continue; (3) any other
			// error -> require.NoError fails and test stops; (4) ctx has 10s timeout, so even if we
			// only ever get retryable errors, Lock() will eventually return context.DeadlineExceeded
			// and (3) triggers. So the loop always terminates.
			//
			// No flakiness: no sleep; outcome is determined only by retry-until-success. CI stable
			// unless the environment is so slow that allocator cannot move bind within 10s.
			var result pb.Result
			txnID := []byte("txn2")
			txnSeq := byte(3)
			for {
				result, err = l2.Lock(ctx, 0, [][]byte{{1}}, txnID, option)
				if err == nil {
					break
				}
				if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
					txnID = []byte{txnSeq}
					txnSeq++
					continue
				}
				if moerr.IsMoErrCode(err, moerr.ErrBackendClosed) ||
					moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) {
					continue
				}
				require.NoError(t, err, "lock must succeed or return a retryable backend/bind error")
			}
			_ = result

		},
		accelerateLockKeeperForFastBindTimeout,
	)
}

func TestIssue3538(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			txnID := []byte("txn2")
			txnSeq := byte(3)
			for {
				_, err = l2.Lock(
					ctx,
					0,
					[][]byte{{1}},
					txnID,
					option)
				if err == nil {
					break
				}
				if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
					txnID = []byte{txnSeq}
					txnSeq++
				} else if moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart) ||
					moerr.IsMoErrCode(err, moerr.ErrBackendClosed) ||
					moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) {
					// retry with the same txn while the old owner is draining
				} else {
					require.NoError(t, err)
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}
		},
		accelerateLockKeeperForShortTest,
	)
}

func TestIssue16121(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			// change lock table to remote from local
			b := l1.tableGroups.get(0, 0).getBind()
			b.ServiceID = l2.serviceID
			r := &remoteLockTable{
				serviceID: l2.serviceID,
				bind:      b,
			}
			l1.tableGroups.Lock()
			l1.tableGroups.holders[0].tables[0] = r
			l1.tableGroups.Unlock()

			require.NoError(t, l2.Unlock(ctx, []byte("txn2"), timestamp.Timestamp{}))

		},
		nil,
	)
}

func TestReLockSuccWithBindChanged(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			b := l1.tableGroups.get(0, 0).getBind()
			r := &remoteLockTable{bind: b}
			l1.tableGroups.Lock()
			l1.tableGroups.holders[0].tables[0] = r
			l1.tableGroups.Unlock()

			// should lock failed
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

			// should lock succ
			for {
				select {
				case <-ctx.Done():
					require.Fail(t, "timeout")
				default:
				}
				_, err = l2.Lock(
					ctx,
					0,
					[][]byte{{1}},
					[]byte("txn2"),
					option)
				if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
					continue
				}
				require.NoError(t, err)
				break
			}
		},
		nil,
	)
}

func TestReLockSuccWithReStartCN(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			alloc.setRestartService("s1")
			for {
				if l1.isStatus(pb.Status_ServiceCanRestart) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			// should lock succ
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn2"), timestamp.Timestamp{}))
		},
		accelerateLockKeeperForShortTest,
	)
}

func TestCheckTxnTimeout(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// table 0 in s2
			_, err := l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l2.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			// table 1 in s1
			_, err = l1.Lock(
				ctx,
				1,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
			_, err = l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
			l1.tableGroups.removeWithFilter(func(_ uint64, v lockTable) bool {
				return true
			}, closeReasonBindChanged)
			// Simulate the origin disappearing after its local lock tables were
			// discarded. Normal Unlock now routes cleanup from the transaction's
			// recorded bind and closes the remote owner even when the cache entry is
			// gone, so using it here would no longer create an orphan for this test.
			originTxn := l1.activeTxnHolder.deleteActiveTxn([]byte("txn2"))
			require.NotNil(t, originTxn)
			originTxn.Lock()
			require.NoError(t, originTxn.close(
				[]byte("txn2"),
				timestamp.Timestamp{},
				func(pb.LockTable) (lockTable, error) { return nil, nil },
				l1.logger,
			))
			originTxn.Unlock()
			l1.deadlockDetector.txnClosed([]byte("txn2"))

			require.False(t, l2.activeTxnHolder.empty())

			alloc.setRestartService("s2")
			for {
				if l2.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					panic("timeout bug")
				default:
				}
			}

			// A recovery RPC timeout is deliberately indeterminate: the current
			// scan must retain the transaction and a later scan retries it. Assert
			// the scanner's eventual contract instead of requiring a cold recovery
			// connection to be created within one 500ms attempt.
			require.Eventually(t, func() bool {
				l2.checkTxnTimeout(ctx)
				return l2.activeTxnHolder.empty()
			}, time.Second*10, time.Millisecond*10)
		},
		accelerateLockKeeperForShortTest,
	)
}

func TestIssue5176(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]
			l.cfg.TxnIterFunc = func(f func([]byte) bool) {}

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()

			l.activeTxnHolder.getActiveTxn([]byte("txn1"), true, "")

			l.setStatus(pb.Status_ServiceLockWaiting)

			l.checkTxnTimeout(ctx)
			require.True(t, l.activeTxnHolder.empty())
		},
		nil,
	)
}

func TestIssue5176_2(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]
			l.cfg.TxnIterFunc = newTestTxnIterFunc([]byte("txn1"))

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()

			l.activeTxnHolder.getActiveTxn([]byte("txn1"), true, "")

			l.setStatus(pb.Status_ServiceLockWaiting)

			l.checkTxnTimeout(ctx)
			require.False(t, l.activeTxnHolder.empty())
		},
		nil,
	)
}

func TestCheckTxnTimeoutSkipRemoteTxnIfSecondCannotCommitReportsCommitting(t *testing.T) {
	txn := []byte("remote-committing")
	var notifyCalls atomic.Int32
	hold := newMapBasedTxnHandler(
		"s1",
		getLogger(""),
		newFixedSlicePool(16),
		func(sid string) (bool, error) { return false, nil },
		func(ot []pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			if notifyCalls.Add(1) == 1 {
				return pb.CannotCommitResponse{
					FenceTS: timestamp.Timestamp{PhysicalTime: 10},
				}, nil
			}
			return pb.CannotCommitResponse{CommittingTxn: [][]byte{txn}}, nil
		},
		func(txn pb.WaitTxn) (bool, error) { return false, nil },
	)
	hold.getActiveTxn(txn, true, "s2")

	s := &service{
		serviceID:       "s1",
		activeTxnHolder: hold,
		logger:          getLogger(""),
	}
	s.setStatus(pb.Status_ServiceLockWaiting)
	s.checkTxnTimeout(context.Background())

	require.Equal(t, int32(2), notifyCalls.Load())
	require.NotNil(t, hold.getActiveTxn(txn, false, ""))
}

func TestReLockSuccWithKeepBindTimeout(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Millisecond*200,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			p := alloc.GetLatest(0, 0)
			require.True(t, p.Valid)

			l1.tableGroups.removeWithFilter(func(key uint64, value lockTable) bool {
				return true
			}, closeReasonBindChanged)

			// should lock succ
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
		},
		nil,
	)
}

func TestIssue3231(t *testing.T) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1", "s2"},
		time.Second*1,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))

			alloc.setRestartService("s1")

			// should lock succ
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
			b1 := alloc.GetLatest(0, 0)

			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
			b2 := alloc.GetLatest(0, 0)
			// maybe not equal before fixed, because table bind 0 has moved
			// when service is waiting status
			require.True(t, b1.ServiceID == b2.ServiceID)
			require.True(t, b1.Version == b2.Version)
		},
		nil,
	)

}

func TestLockResultWithNoConflict(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			res, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
			assert.False(t, res.Timestamp.IsEmpty())

			lb, err := l.getLockTable(context.Background(), 0, 0)
			require.NoError(t, err)
			assert.Equal(t, lb.getBind(), res.LockedOn)
		},
	)
}

func TestLockResultWithConflictAndTxnCommitted(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// txn1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				// blocked by txn1
				res, err := l.Lock(
					ctx,
					0,
					[][]byte{{1}},
					[]byte("txn2"),
					option)
				require.NoError(t, err)
				assert.True(t, !res.Timestamp.IsEmpty())
			}()

			waitWaiters(t, l, 0, []byte{1}, 1)
			require.NoError(t, l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{PhysicalTime: 1}))
			wg.Wait()
		},
	)
}

// runRollingRestartTests retains the allocator grace period while shortening
// heartbeat-driven state transitions in the short CI suite.
func runRollingRestartTests(
	t *testing.T,
	serviceIDs []string,
	fn func(*lockTableAllocator, []*service),
) {
	runLockServiceTestsWithAdjustConfig(t, serviceIDs, 10*time.Second, fn,
		accelerateLockKeeperForShortTest)
}

func requireRollingRestartCondition(
	t *testing.T,
	ctx context.Context,
	description string,
	condition func() bool,
) {
	t.Helper()
	if condition() {
		return
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
			if condition() {
				return
			}
		}
	}
}

func TestRestartInRollingRestartCN(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			alloc.setRestartService("s1")
			require.Equal(t, false, alloc.canRestartService("s1"),
				"SetRestart must wait for the CN to confirm drain completion")
		},
	)
}

func TestUnlockInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l.clock.Now()
			option.SnapShotTs = t1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			err = l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireRollingRestartCondition(t, ctx, "l.isStatus(pb.Status_ServiceCanRestart)", func() bool {
				return l.isStatus(pb.Status_ServiceCanRestart)
			})
		},
	)
}

func TestReLockInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			t2, _ := l2.clock.Now()
			option.SnapShotTs = t2
			_, err = l2.Lock(
				ctx,
				1,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireServiceStatus(t, l1, pb.Status_ServiceLockWaiting)

			txnID := []byte("txn2")
			requireRollingRestartLockEventuallySucceeds(t, ctx, func(retryCtx context.Context) error {
				_, err = l2.Lock(
					retryCtx,
					0,
					[][]byte{{3}},
					txnID,
					option)
				return err
			}, func() {
				require.NoError(t, l2.Unlock(ctx, txnID, timestamp.Timestamp{}))
				txnID = []byte("txn3")
				option.SnapShotTs, _ = l2.clock.Now()
			})

			err = l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)
			requireGroupTableRef(t, l1, 0, 0, true)
			requireServiceStatus(t, l1, pb.Status_ServiceLockWaiting)

			err = l2.Unlock(
				ctx,
				txnID,
				timestamp.Timestamp{})
			require.NoError(t, err)
			requireGroupTableRef(t, l1, 0, 0, false)
		},
	)
}

func TestOldTxnLockInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l.clock.Now()
			option.SnapShotTs = t1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireServiceStatus(t, l, pb.Status_ServiceLockWaiting)

			// old txn
			_, err = l.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)
		},
	)
}

func TestIssue4017(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l.clock.Now()
			option.SnapShotTs = t1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			for {
				if l.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}

			_, err = l.Lock(
				ctx,
				1,
				[][]byte{{2}},
				[]byte("txn1"),
				option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNewTxnInCNRollingRestart))

			err = l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)
		},
	)
}

func TestLeaveGetBindInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]
			l1 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l.clock.Now()
			option.SnapShotTs = t1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			err = l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			// test
			t2, _ := l1.clock.Now()
			option.SnapShotTs = t2
			_, err = l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")

			err = l1.Unlock(
				ctx,
				[]byte("txn2"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			requireRollingRestartCondition(t, ctx, "l.isStatus(pb.Status_ServiceCanRestart)", func() bool {
				return l.isStatus(pb.Status_ServiceCanRestart)
			})
			// get bind
			_, _, err = getLockTableBindWithContext(
				ctx,
				l.remote.client,
				0,
				0,
				0,
				l.serviceID,
				pb.Sharding_ByRow)
			require.Error(t, err)
			require.True(t, alloc.canRestartService("s1"))
		},
	)
}

func TestNewTxnLockInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l.clock.Now()
			option.SnapShotTs = t1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireRollingRestartCondition(t, ctx, "l.isStatus(pb.Status_ServiceLockWaiting)", func() bool {
				return l.isStatus(pb.Status_ServiceLockWaiting)
			})

			// new txn
			t2, _ := l.clock.Now()
			option.SnapShotTs = t2
			_, err = l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.Error(t, err)
		},
	)
}

func TestStatusInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l.clock.Now()
			option.SnapShotTs = t1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireRollingRestartCondition(t, ctx, "l.isStatus(pb.Status_ServiceLockWaiting)", func() bool {
				return l.isStatus(pb.Status_ServiceLockWaiting)
			})
			require.Equal(t, true, l.isStatus(pb.Status_ServiceLockWaiting))

			err = l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			requireRollingRestartCondition(t, ctx, "l.isStatus(pb.Status_ServiceCanRestart)", func() bool {
				return l.isStatus(pb.Status_ServiceCanRestart)
			})
			require.Equal(t, true, l.isStatus(pb.Status_ServiceCanRestart))
			require.Equal(t, true, alloc.canRestartService("s1"))
		},
	)
}

func TestRemoteLockFailedInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireRollingRestartCondition(t, ctx, "l1.isStatus(pb.Status_ServiceLockWaiting)", func() bool {
				return l1.isStatus(pb.Status_ServiceLockWaiting)
			})
			require.Equal(t, true, l1.isStatus(pb.Status_ServiceLockWaiting))

			// remote lock should be failed,
			t2, _ := l2.clock.Now()
			option.SnapShotTs = t2
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.Error(t, err)
		},
	)
}

func TestRemoteLockSuccInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			t2, _ := l2.clock.Now()
			option.SnapShotTs = t2
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireRollingRestartCondition(t, ctx, "l1.isStatus(pb.Status_ServiceLockWaiting)", func() bool {
				return l1.isStatus(pb.Status_ServiceLockWaiting)
			})
			require.Equal(t, true, l1.isStatus(pb.Status_ServiceLockWaiting))

			// remote lock should be succ
			t3, _ := l2.clock.Now()
			option.SnapShotTs = t3
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{3}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
		},
	)
}

func TestCannotCommit(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			orphanTxn := pb.OrphanTxn{
				Service: "s1",
				Txn:     [][]byte{[]byte("testTxn")},
			}
			alloc.AddCannotCommit([]pb.OrphanTxn{orphanTxn})
			// a.cleanCommitState(context.Background())

			_, err := alloc.Valid("s1", []byte("testTxn"), nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		},
	)
}

func TestResumeInvalidService(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			alloc.inactiveService.Store(s[0].serviceID, time.Now())
			_, err := alloc.Valid(s[0].serviceID, []byte("testTxn"), nil)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOnInvalidCN))

			require.NoError(t, s[0].Resume())
			_, err = alloc.Valid(s[0].serviceID, []byte("testTxn"), nil)
			require.NoError(t, err)
		},
	)
}

func TestCommitDetectsStaleLocalBindAfterAllocatorRestart(t *testing.T) {
	runLockServiceRestartTests(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Hour,
		func(alloc *lockTableAllocator, s []*service, restart func(...AllocatorOption) (*lockTableAllocator, error)) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			staleTable := uint64(272592)
			freshTable := uint64(50011829)
			option := newTestRowExclusiveOptions()

			_, err := l1.Lock(ctx, staleTable, newTestRows(1), newTestTxnID(1), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(1), timestamp.Timestamp{}))

			staleLT := l1.tableGroups.get(0, staleTable)
			require.NotNil(t, staleLT)
			staleBind := staleLT.getBind()
			require.Equal(t, l1.serviceID, staleBind.ServiceID)

			// Simulate a DN/TN pod rebuild: the allocator gets a new epoch and
			// loses its in-memory bind map, while the CN service keeps running
			// with the old local lock table cached.
			oldID, oldVersion := alloc.allocatorID, alloc.version
			alloc, err = restart(func(next *lockTableAllocator) {
				next.allocatorID, next.version = oldID, oldVersion+1
			})
			require.NoError(t, err)
			restartedVersion := alloc.version

			require.Equal(t, staleBind, l1.tableGroups.get(0, staleTable).getBind())

			invalid, err := alloc.Valid(
				l1.serviceID,
				[]byte("commit-txn-before-refresh"),
				[]pb.LockTable{staleBind})
			require.NoError(t, err)
			require.Equal(t, []uint64{staleTable}, invalid)

			// Touching another table registers the same CN service in the new
			// allocator epoch. The response-level allocator version should make
			// the CN purge the stale local table before caching the fresh bind.
			_, err = l1.Lock(ctx, freshTable, newTestRows(2), newTestTxnID(2), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(2), timestamp.Timestamp{}))

			require.Nil(t, l1.tableGroups.get(0, staleTable))
			freshBind := l1.tableGroups.get(0, freshTable).getBind()
			require.Equal(t, l1.serviceID, freshBind.ServiceID)
			require.Equal(t, restartedVersion, freshBind.Version)
			require.True(t, alloc.KeepLockTableBind(l1.serviceID))

			alloc.mu.Lock()
			_, ok := alloc.getLockTablesLocked(0)[staleTable]
			alloc.mu.Unlock()
			require.False(t, ok)

			_, err = l1.Lock(ctx, staleTable, newTestRows(3), newTestTxnID(3), option)
			require.NoError(t, err)
			refreshedBind := l1.tableGroups.get(0, staleTable).getBind()
			require.True(t, refreshedBind.Changed(staleBind))
			require.Equal(t, restartedVersion, refreshedBind.Version)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(3), timestamp.Timestamp{}))
		},
		func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			cfg.KeepRemoteLockDuration.Duration = time.Hour
		},
	)
}

func TestAllocatorVersionZeroKeepsLocalBinds(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			table := uint64(14039)
			option := newTestRowExclusiveOptions()
			_, err := l1.Lock(ctx, table, newTestRows(1), newTestTxnID(1), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(1), timestamp.Timestamp{}))

			lt := l1.tableGroups.get(0, table)
			require.NotNil(t, lt)
			bind := lt.getBind()
			lastVersion := l1.lastAllocatorVersion

			removed := l1.observeAllocatorVersion("compat-test", 0)
			require.Zero(t, removed)
			require.Equal(t, lastVersion, l1.lastAllocatorVersion)
			require.Equal(t, bind, l1.tableGroups.get(0, table).getBind())
		},
	)
}

func TestAllocatorObserverDoesNotPurgeSameEpochBindVersions(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			tableA := uint64(18001)
			tableB := uint64(18002)
			option := newTestRowExclusiveOptions()
			_, err := l1.Lock(ctx, tableA, newTestRows(1), newTestTxnID(1), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(1), timestamp.Timestamp{}))

			bindA := l1.tableGroups.get(0, tableA).getBind()
			bindB := bindA
			bindB.Table = tableB
			bindB.OriginTable = tableB
			bindB.Version = bindA.Version + 1
			l1.tableGroups.set(0, tableB, l1.createLockTableByBind(bindB))

			l1.allocatorVersionMu.Lock()
			l1.lastAllocatorVersion = 0
			l1.allocatorVersionMu.Unlock()

			removed := l1.observeAllocatorVersion("same-epoch-test", bindA.Version)
			require.Zero(t, removed)
			require.Equal(t, bindA, l1.tableGroups.get(0, tableA).getBind())
			require.Equal(t, bindB, l1.tableGroups.get(0, tableB).getBind())
		},
	)
}

func TestKeepBindFailedSkipsBindPublishedAfterSnapshot(t *testing.T) {
	logger := getLogger("")
	s := &service{
		serviceID: "s1",
		logger:    logger,
	}
	s.tableGroups = &lockTableHolders{
		service: s.serviceID,
		logger:  logger,
		holders: map[uint32]*lockTableHolder{},
	}
	oldVersion := s.tableGroups.getVersion()
	bind := pb.LockTable{
		Group:       0,
		Table:       1,
		OriginTable: 1,
		ServiceID:   s.serviceID,
		Version:     1,
		Valid:       true,
	}
	s.tableGroups.set(bind.Group, bind.Table, newRemoteLockTable(
		s.serviceID,
		bind,
		nil,
		s.handleBindChanged,
		logger,
	))
	require.NotEqual(t, oldVersion, s.tableGroups.getVersion())

	removed := s.handleKeepBindFailed(
		s.serviceID,
		s.tableGroups,
		oldVersion,
		allocatorState{},
		allocatorState{})
	require.Zero(t, removed)
	require.NotNil(t, s.tableGroups.get(bind.Group, bind.Table))
}

func TestGetBindPurgesStaleBindWhenAllocatorIDChangesWithRegressedVersion(t *testing.T) {
	runLockServiceRestartTests(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		10*time.Second,
		func(alloc *lockTableAllocator, s []*service, restart func(...AllocatorOption) (*lockTableAllocator, error)) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			staleTable := uint64(19001)
			freshTable := uint64(19002)
			option := newTestRowExclusiveOptions()

			_, err := l1.Lock(ctx, staleTable, newTestRows(1), newTestTxnID(1), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(1), timestamp.Timestamp{}))

			staleBind := l1.tableGroups.get(0, staleTable).getBind()
			oldAllocatorID := staleBind.AllocatorID
			require.NotEmpty(t, oldAllocatorID)

			l1.allocatorVersionMu.Lock()
			l1.lastAllocatorID = oldAllocatorID
			l1.lastAllocatorVersion = staleBind.Version
			l1.allocatorVersionMu.Unlock()

			oldVersion := staleBind.Version
			alloc, err = restart(func(next *lockTableAllocator) {
				next.allocatorID, next.version = "restarted-allocator-with-lower-version", oldVersion-1
			})
			require.NoError(t, err)
			restartedVersion := alloc.version
			restartedAllocatorID := alloc.allocatorID

			_, err = l1.getLockTableWithCreate(context.Background(), 0, freshTable, newTestRows(2), pb.Sharding_None)
			require.NoError(t, err)
			require.Nil(t, l1.tableGroups.get(0, staleTable))
			require.Equal(t, restartedVersion, l1.allocatorStateSnapshot().version)
			require.Equal(t, restartedAllocatorID, l1.allocatorStateSnapshot().id)
			freshBind := l1.tableGroups.get(0, freshTable).getBind()
			require.Equal(t, restartedVersion, freshBind.Version)
			require.Equal(t, restartedAllocatorID, freshBind.AllocatorID)
		},
		func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			cfg.KeepRemoteLockDuration.Duration = time.Hour
		},
	)
}

func TestKeepaliveEpochPurgeKeepsGroupMovePop(t *testing.T) {
	runLockServiceRestartTests(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		10*time.Second,
		func(alloc *lockTableAllocator, s []*service, restart func(...AllocatorOption) (*lockTableAllocator, error)) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			table := uint64(21001)
			option := newTestRowExclusiveOptions()
			_, err := l1.Lock(ctx, table, newTestRows(1), newTestTxnID(1), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(1), timestamp.Timestamp{}))
			require.NotNil(t, l1.tableGroups.get(0, table))

			l1.checkCanMoveGroupTables()
			require.NotNil(t, l1.topGroupTables())

			oldID, oldVersion := alloc.allocatorID, alloc.version
			alloc, err = restart(func(next *lockTableAllocator) {
				next.allocatorID, next.version = oldID, oldVersion+1
			})
			require.NoError(t, err)
			restartedVersion := alloc.version
			require.NotNil(t, alloc.registerService(l1.serviceID))
			require.True(t, alloc.KeepLockTableBind(l1.serviceID))

			l1.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)

			require.Nil(t, l1.topGroupTables())
			require.Nil(t, l1.tableGroups.get(0, table))
			require.Equal(t, restartedVersion, l1.allocatorStateSnapshot().version)
		},
		func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			cfg.KeepRemoteLockDuration.Duration = time.Hour
		},
	)
}

func TestKeepaliveOKFalseWithNewAllocatorVersionPurgesStaleBinds(t *testing.T) {
	runLockServiceRestartTests(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service, restart func(...AllocatorOption) (*lockTableAllocator, error)) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			alloc.mu.Lock()
			oldVersion := alloc.version
			oldAllocatorID := alloc.allocatorID
			alloc.mu.Unlock()

			l1.allocatorVersionMu.Lock()
			l1.lastAllocatorID = oldAllocatorID
			l1.lastAllocatorVersion = oldVersion
			l1.allocatorVersionMu.Unlock()

			staleLocalTable := uint64(21501)
			staleRemoteTable := uint64(21502)
			staleProxyTable := uint64(21503)
			currentProxyTable := uint64(21504)

			staleLocalBind := pb.LockTable{
				Group:       0,
				Table:       staleLocalTable,
				OriginTable: staleLocalTable,
				ServiceID:   l1.serviceID,
				Version:     oldVersion,
				Valid:       true,
				AllocatorID: oldAllocatorID,
			}
			l1.tableGroups.set(0, staleLocalTable, l1.createLockTableByBind(staleLocalBind))

			staleRemoteBind := pb.LockTable{
				Group:       0,
				Table:       staleRemoteTable,
				OriginTable: staleRemoteTable,
				ServiceID:   "remote-service",
				Version:     oldVersion,
				Valid:       true,
				AllocatorID: oldAllocatorID,
			}
			l1.tableGroups.set(
				0,
				staleRemoteTable,
				newRemoteLockTable(
					l1.serviceID,
					staleRemoteBind,
					l1.remote.client,
					l1.handleBindChanged,
					l1.logger))

			staleProxyBind := staleRemoteBind
			staleProxyBind.Table = staleProxyTable
			staleProxyBind.OriginTable = staleProxyTable
			staleProxy := l1.createLockTableByBind(staleProxyBind)
			_, ok := staleProxy.(*localLockTableProxy)
			require.True(t, ok)
			l1.tableGroups.set(0, staleProxyTable, staleProxy)

			alloc, err := restart(func(next *lockTableAllocator) {
				next.allocatorID, next.version = "restarted-allocator-for-keepalive", oldVersion+1
			})
			require.NoError(t, err)
			restartedAllocatorID, restartedVersion := alloc.allocatorID, alloc.version

			currentProxyBind := staleRemoteBind
			currentProxyBind.Table = currentProxyTable
			currentProxyBind.OriginTable = currentProxyTable
			currentProxyBind.Version = restartedVersion
			currentProxyBind.AllocatorID = restartedAllocatorID
			currentProxy := l1.createLockTableByBind(currentProxyBind)
			_, ok = currentProxy.(*localLockTableProxy)
			require.True(t, ok)
			l1.tableGroups.set(0, currentProxyTable, currentProxy)

			require.False(t, alloc.KeepLockTableBind(l1.serviceID))
			require.NotNil(t, l1.tableGroups.get(0, staleLocalTable))
			require.NotNil(t, l1.tableGroups.get(0, staleRemoteTable))
			require.NotNil(t, l1.tableGroups.get(0, staleProxyTable))
			require.NotNil(t, l1.tableGroups.get(0, currentProxyTable))

			l1.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)

			require.Nil(t, l1.tableGroups.get(0, staleLocalTable))
			require.Nil(t, l1.tableGroups.get(0, staleRemoteTable))
			require.Nil(t, l1.tableGroups.get(0, staleProxyTable))
			preserved := l1.tableGroups.get(0, currentProxyTable)
			require.NotNil(t, preserved)
			require.Equal(t, currentProxyBind, preserved.getBind())
			require.Equal(t, restartedVersion, l1.allocatorStateSnapshot().version)
			require.Equal(t, restartedAllocatorID, l1.allocatorStateSnapshot().id)
		},
		func(cfg *Config) {
			cfg.EnableRemoteLocalProxy = true
			cfg.KeepBindDuration.Duration = time.Hour
			cfg.KeepRemoteLockDuration.Duration = time.Hour
		})
}

func TestKeepaliveOKFalseFencesActiveTxn(t *testing.T) {
	runLockServiceRestartTests(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		10*time.Second,
		func(alloc *lockTableAllocator, s []*service, restart func(...AllocatorOption) (*lockTableAllocator, error)) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			table := uint64(21511)
			txnID := newTestTxnID(1)
			option := newTestRowExclusiveOptions()
			_, err := l1.Lock(ctx, table, newTestRows(1), txnID, option)
			require.NoError(t, err)
			require.NotNil(t, l1.tableGroups.get(0, table))

			oldVersion := alloc.version
			alloc, err = restart(func(next *lockTableAllocator) {
				next.allocatorID, next.version = "restarted-allocator-for-ok-false-fence", oldVersion+1
			})
			require.NoError(t, err)
			require.False(t, alloc.KeepLockTableBind(l1.serviceID))

			l1.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)
			require.Nil(t, l1.tableGroups.get(0, table))

			txn := l1.activeTxnHolder.getActiveTxn(txnID, false, "")
			require.NotNil(t, txn)
			txn.Lock()
			require.True(t, txn.bindChanged)
			txn.Unlock()

			_, err = l1.Lock(ctx, table, newTestRows(2), txnID, option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.NoError(t, l1.Unlock(ctx, txnID, timestamp.Timestamp{}))
		},
		func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			cfg.KeepRemoteLockDuration.Duration = time.Hour
		},
	)
}

func TestAllocatorObserverRejectsSupersededGetBindResponse(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]

			oldAllocator := allocatorState{id: "old-allocator", version: 100}
			newAllocator := allocatorState{id: "new-allocator", version: 90}
			staleTable := uint64(21512)

			l1.allocatorVersionMu.Lock()
			l1.lastAllocatorID = oldAllocator.id
			l1.lastAllocatorVersion = oldAllocator.version
			l1.allocatorVersionMu.Unlock()

			requestAllocator := l1.allocatorStateSnapshot()
			_, accepted := l1.observeAllocatorStateWithHoldersFromSnapshot(
				"accept-new-allocator-test",
				newAllocator,
				allocatorState{},
				false,
				l1.tableGroups)
			require.True(t, accepted)
			require.Equal(t, newAllocator.id, l1.lastAllocatorID)
			require.Equal(t, newAllocator.version, l1.lastAllocatorVersion)

			_, accepted = l1.observeAllocatorStateWithHoldersFromSnapshot(
				"reject-stale-get-bind-test",
				oldAllocator,
				requestAllocator,
				true,
				l1.tableGroups)
			require.False(t, accepted)
			require.Equal(t, newAllocator.id, l1.lastAllocatorID)
			require.Equal(t, newAllocator.version, l1.lastAllocatorVersion)

			if accepted {
				staleBind := pb.LockTable{
					Group:       0,
					Table:       staleTable,
					OriginTable: staleTable,
					ServiceID:   l1.serviceID,
					Version:     oldAllocator.version,
					Valid:       true,
					AllocatorID: oldAllocator.id,
				}
				l1.tableGroups.set(0, staleTable, l1.createLockTableByBind(staleBind))
			}
			require.Nil(t, l1.tableGroups.get(0, staleTable))
		},
	)
}

func TestAllocatorPublishRejectsStaleBindAfterNewAllocatorObserved(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]

			oldAllocator := allocatorState{id: "old-allocator-publish", version: 100}
			newAllocator := allocatorState{id: "new-allocator-publish", version: 90}
			staleTable := uint64(21514)
			staleBind := pb.LockTable{
				Group:       0,
				Table:       staleTable,
				OriginTable: staleTable,
				ServiceID:   l1.serviceID,
				Version:     oldAllocator.version,
				Valid:       true,
				AllocatorID: oldAllocator.id,
			}

			l1.allocatorVersionMu.Lock()
			l1.lastAllocatorID = oldAllocator.id
			l1.lastAllocatorVersion = oldAllocator.version
			l1.allocatorVersionMu.Unlock()
			l1.tableGroups.set(0, staleTable, l1.createLockTableByBind(staleBind))
			requestAllocator := l1.allocatorStateSnapshot()

			_, accepted := l1.observeAllocatorStateWithHoldersFromSnapshot(
				"allocator-publish-race-new",
				newAllocator,
				allocatorState{},
				false,
				l1.tableGroups)
			require.True(t, accepted)
			require.Nil(t, l1.tableGroups.get(0, staleTable))

			lt, err := l1.publishLockTableBindFromAllocator(
				context.Background(),
				"allocator-publish-race-old",
				staleBind.Group,
				staleBind.Table,
				staleBind,
				oldAllocator,
				requestAllocator)
			require.ErrorIs(t, err, ErrLockTableBindChanged)
			require.Nil(t, lt)
			require.Nil(t, l1.tableGroups.get(0, staleTable))
			require.Equal(t, newAllocator.id, l1.lastAllocatorID)
			require.Equal(t, newAllocator.version, l1.lastAllocatorVersion)
		},
	)
}

func TestAllocatorPublishRejectsOverwriteAfterConcurrentBindChanged(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]

			allocator := allocatorState{id: "allocator-publish-current", version: 100}
			table := uint64(21515)
			delayedBind := pb.LockTable{
				Group:       0,
				Table:       table,
				OriginTable: table,
				ServiceID:   l1.serviceID,
				Version:     allocator.version,
				Valid:       true,
				AllocatorID: allocator.id,
			}
			freshBind := delayedBind
			freshBind.ServiceID = "fresh-service"
			freshBind.Version++

			l1.allocatorVersionMu.Lock()
			l1.lastAllocatorID = allocator.id
			l1.lastAllocatorVersion = allocator.version
			l1.allocatorVersionMu.Unlock()
			requestAllocator := l1.allocatorStateSnapshot()
			l1.handleBindChanged(freshBind)

			lt, err := l1.publishLockTableBindFromAllocator(
				context.Background(),
				"allocator-publish-current-race",
				delayedBind.Group,
				delayedBind.Table,
				delayedBind,
				allocator,
				requestAllocator)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.Nil(t, lt)
			require.Equal(t, freshBind, l1.tableGroups.get(0, table).getBind())
			require.Equal(t, allocator.id, l1.lastAllocatorID)
			require.Equal(t, allocator.version, l1.lastAllocatorVersion)
		},
	)
}

func TestGetLatestLockTableBindRejectsSupersededAllocator(t *testing.T) {
	runRPCTests(
		t,
		func(c Client, server Server) {
			oldAllocator := allocatorState{id: "old-latest-bind", version: 100}
			newAllocator := allocatorState{id: "new-latest-bind", version: 90}
			oldBind := pb.LockTable{
				Group:       0,
				Table:       1,
				OriginTable: 1,
				ServiceID:   "s2",
				Version:     oldAllocator.version,
				Valid:       true,
				AllocatorID: oldAllocator.id,
			}
			staleBind := oldBind
			staleBind.ServiceID = "s3"
			staleBind.Version++

			server.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession) {
					resp.GetBind.LockTable = staleBind
					resp.GetBind.AllocatorID = oldAllocator.id
					resp.GetBind.AllocatorVersion = oldAllocator.version
					writeResponse(getLogger(""), cancel, resp, nil, cs)
				})

			logger := getLogger("")
			svc := &service{
				serviceID: "s1",
				logger:    logger,
			}
			svc.remote.client = c
			svc.tableGroups = &lockTableHolders{service: svc.serviceID, logger: logger, holders: map[uint32]*lockTableHolder{}}
			svc.allocatorVersionMu.Lock()
			svc.lastAllocatorID = newAllocator.id
			svc.lastAllocatorVersion = newAllocator.version
			svc.addSupersededAllocatorIDLocked(oldAllocator.id)
			svc.allocatorVersionMu.Unlock()

			latest, err := svc.GetLatestLockTableBind(oldBind)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.Equal(t, pb.LockTable{}, latest)
			require.Equal(t, newAllocator.id, svc.lastAllocatorID)
			require.Equal(t, newAllocator.version, svc.lastAllocatorVersion)
		},
	)
}

func TestAllocatorObserverBoundsSupersededAllocatorIDs(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]
			table := uint64(21513)
			currentBind := pb.LockTable{
				Group:       0,
				Table:       table,
				OriginTable: table,
				ServiceID:   l1.serviceID,
				Version:     1000,
				Valid:       true,
				AllocatorID: "allocator-0",
			}
			l1.tableGroups.set(0, table, l1.createLockTableByBind(currentBind))

			l1.allocatorVersionMu.Lock()
			l1.lastAllocatorID = currentBind.AllocatorID
			l1.lastAllocatorVersion = currentBind.Version
			l1.allocatorVersionMu.Unlock()

			var previous allocatorState
			for i := 1; i <= maxSupersededAllocatorIDs+3; i++ {
				previous = l1.allocatorStateSnapshot()
				next := allocatorState{
					id:      fmt.Sprintf("allocator-%d", i),
					version: currentBind.Version + uint64(i),
				}
				_, accepted := l1.observeAllocatorStateWithHoldersFromSnapshot(
					"allocator-restart-sequence-test",
					next,
					allocatorState{},
					false,
					l1.tableGroups)
				require.True(t, accepted)
				require.Equal(t, next.id, l1.lastAllocatorID)
				require.Equal(t, next.version, l1.lastAllocatorVersion)
				require.LessOrEqual(t, len(l1.supersededAllocatorIDs), maxSupersededAllocatorIDs)
				require.LessOrEqual(t, len(l1.supersededAllocatorIDOrder), maxSupersededAllocatorIDs)
			}

			_, accepted := l1.observeAllocatorStateWithHoldersFromSnapshot(
				"allocator-restart-superseded-test",
				previous,
				l1.allocatorStateSnapshot(),
				true,
				l1.tableGroups)
			require.False(t, accepted)
			require.Equal(t, fmt.Sprintf("allocator-%d", maxSupersededAllocatorIDs+3), l1.lastAllocatorID)
		},
	)
}

func TestAllocatorIDDistinguishesBindIdentity(t *testing.T) {
	bindA := pb.LockTable{
		Group:       1,
		Table:       2,
		OriginTable: 3,
		ServiceID:   "s1",
		Version:     4,
		Sharding:    pb.Sharding_ByRow,
		AllocatorID: "allocator-a",
	}
	bindB := bindA
	bindB.AllocatorID = "allocator-b"

	require.True(t, bindA.Changed(bindB))
	require.False(t, bindA.Equal(bindB))
	require.NotEqual(t,
		getRemoteLockBindKey("remote-service", bindA),
		getRemoteLockBindKey("remote-service", bindB))
}

func TestAllocatorObserverPurgesRemoteAndProxyLockTables(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1"},
		time.Second*10,
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]
			allocatorVersion := uint64(100)
			remoteTable := uint64(22001)
			proxyTable := uint64(22002)

			remoteBind := pb.LockTable{
				Group:       0,
				Table:       remoteTable,
				OriginTable: remoteTable,
				ServiceID:   "s2",
				Version:     allocatorVersion - 1,
				Valid:       true,
			}
			l1.tableGroups.set(
				0,
				remoteTable,
				newRemoteLockTable(
					l1.serviceID,
					remoteBind,
					l1.remote.client,
					l1.handleBindChanged,
					l1.logger))

			proxyBind := remoteBind
			proxyBind.Table = proxyTable
			proxyBind.OriginTable = proxyTable
			proxy := l1.createLockTableByBind(proxyBind)
			_, ok := proxy.(*localLockTableProxy)
			require.True(t, ok)
			l1.tableGroups.set(0, proxyTable, proxy)

			removed := l1.observeAllocatorVersion("remote-proxy-test", allocatorVersion)
			require.Equal(t, 2, removed)
			require.Nil(t, l1.tableGroups.get(0, remoteTable))
			require.Nil(t, l1.tableGroups.get(0, proxyTable))
		},
		func(cfg *Config) {
			cfg.EnableRemoteLocalProxy = true
		})
}

func TestAllocatorObserverConcurrentKeepaliveAndGetBind(t *testing.T) {
	runLockServiceRestartTests(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		10*time.Second,
		func(alloc *lockTableAllocator, s []*service, restart func(...AllocatorOption) (*lockTableAllocator, error)) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			staleTable := uint64(23001)
			freshTable := uint64(23002)
			option := newTestRowExclusiveOptions()
			_, err := l1.Lock(ctx, staleTable, newTestRows(1), newTestTxnID(1), option)
			require.NoError(t, err)
			require.NoError(t, l1.Unlock(ctx, newTestTxnID(1), timestamp.Timestamp{}))
			require.NotNil(t, l1.tableGroups.get(0, staleTable))

			oldID, oldVersion := alloc.allocatorID, alloc.version
			alloc, err = restart(func(next *lockTableAllocator) {
				next.allocatorID, next.version = oldID, oldVersion+1
			})
			require.NoError(t, err)
			restartedVersion := alloc.version

			var wg sync.WaitGroup
			errC := make(chan error, 1)
			wg.Add(3)
			go func() {
				defer wg.Done()
				l1.observeAllocatorVersion("concurrent-test", restartedVersion)
			}()
			go func() {
				defer wg.Done()
				l1.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)
			}()
			go func() {
				defer wg.Done()
				_, err := l1.Lock(ctx, freshTable, newTestRows(2), newTestTxnID(2), option)
				if err != nil {
					errC <- err
					return
				}
				if err := l1.Unlock(ctx, newTestTxnID(2), timestamp.Timestamp{}); err != nil {
					errC <- err
				}
			}()
			wg.Wait()
			close(errC)
			require.NoError(t, <-errC)
			require.Nil(t, l1.tableGroups.get(0, staleTable))
			require.Equal(t, restartedVersion, l1.allocatorStateSnapshot().version)
		},
		func(cfg *Config) {
			cfg.KeepBindDuration.Duration = time.Hour
			cfg.KeepRemoteLockDuration.Duration = time.Hour
		},
	)
}

func TestAllocatorObserverCloseWaitersOnStaleLocalBind(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			table := uint64(24001)
			rows := newTestRows(1)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)
			option := newTestRowExclusiveOptions()

			_, err := l1.Lock(ctx, table, rows, txn1, option)
			require.NoError(t, err)
			staleLT := l1.tableGroups.get(0, table)
			require.NotNil(t, staleLT)
			staleBind := staleLT.getBind()

			errC := make(chan error, 1)
			go func() {
				_, err := l1.Lock(ctx, table, rows, txn2, option)
				errC <- err
			}()
			require.NoError(t, waitLocalWaiters(staleLT.(*localLockTable), rows[0], 1))

			removed := l1.observeAllocatorVersion("waiter-close-test", staleBind.Version+1)
			require.Equal(t, 1, removed)
			require.Nil(t, l1.tableGroups.get(0, table))

			select {
			case err := <-errC:
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
			case <-ctx.Done():
				t.Fatal("waiter was not notified by stale bind purge")
			}

			require.NoError(t, l1.Unlock(ctx, txn1, timestamp.Timestamp{}))
			require.NoError(t, l1.Unlock(ctx, txn2, timestamp.Timestamp{}))
		},
	)
}

func requireServiceStatus(t *testing.T, service *service, status pb.Status) {
	t.Helper()
	require.Eventually(t,
		func() bool { return service.isStatus(status) },
		10*time.Second,
		10*time.Millisecond,
	)
}

func requireGroupTableRef(t *testing.T, service *service, group uint32, table uint64, want bool) {
	t.Helper()
	require.Eventually(t,
		func() bool { return service.validGroupTable(group, table) == want },
		10*time.Second,
		10*time.Millisecond,
	)
}

func requireRollingRestartLockEventuallySucceeds(
	t *testing.T,
	ctx context.Context,
	fn func(context.Context) error,
	onBindChanged func(),
) {
	t.Helper()
	retryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		err := fn(retryCtx)
		if err == nil {
			return
		}
		if retryCtx.Err() != nil {
			require.NoError(t, err, "lock did not recover after rolling restart")
		}
		if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) && onBindChanged != nil {
			onBindChanged()
		}
		require.True(t,
			moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart) ||
				moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) ||
				moerr.IsMoErrCode(err, moerr.ErrBackendClosed) ||
				moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect),
			"unexpected rolling-restart lock error: %v", err,
		)
		select {
		case <-retryCtx.Done():
			require.NoError(t, err, "lock did not recover after rolling restart")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestRequireRollingRestartLockEventuallySucceedsRetriesTransientRPCErrors(t *testing.T) {
	errs := []error{
		moerr.NewBackendClosedNoCtx(),
		moerr.NewBackendCannotConnectNoCtx("s1"),
		nil,
	}
	attempts := 0

	requireRollingRestartLockEventuallySucceeds(t, context.Background(), func(context.Context) error {
		err := errs[attempts]
		attempts++
		return err
	}, nil)

	require.Equal(t, len(errs), attempts)
}

func TestRetryLockSuccInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*20)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			t2, _ := l2.clock.Now()
			option.SnapShotTs = t2
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireServiceStatus(t, l1, pb.Status_ServiceLockWaiting)

			// remote lock should be failed
			t3, _ := l2.clock.Now()
			option.SnapShotTs = t3
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{3}},
				[]byte("txn3"),
				option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart), err)

			err = l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			err = l2.Unlock(
				ctx,
				[]byte("txn2"),
				timestamp.Timestamp{})
			require.NoError(t, err)
			requireServiceStatus(t, l1, pb.Status_ServiceCanRestart)

			// remote lock should be succ
			option.SnapShotTs = t3
			txnID := []byte("txn3")
			requireRollingRestartLockEventuallySucceeds(t, ctx, func(retryCtx context.Context) error {
				_, err = l2.Lock(
					retryCtx,
					0,
					[][]byte{{3}},
					txnID,
					option)
				return err
			}, func() {
				require.NoError(t, l2.Unlock(ctx, txnID, timestamp.Timestamp{}))
				txnID = []byte("txn4")
				option.SnapShotTs, _ = l2.clock.Now()
			})
		},
	)
}

func TestMoveTableSuccInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireRollingRestartCondition(t, ctx, "l1.isStatus(pb.Status_ServiceLockWaiting)", func() bool {
				return l1.isStatus(pb.Status_ServiceLockWaiting)
			})
			require.Equal(t, true, l1.isStatus(pb.Status_ServiceLockWaiting))

			err = l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			requireRollingRestartCondition(t, ctx, "!alloc.validLockTable(0, 0)", func() bool {
				return !alloc.validLockTable(0, 0)
			})
			require.False(t, alloc.validLockTable(0, 0))
		},
	)
}

func TestMoveTableLockSuccInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireRollingRestartCondition(t, ctx, "l1.isStatus(pb.Status_ServiceLockWaiting)", func() bool {
				return l1.isStatus(pb.Status_ServiceLockWaiting)
			})
			require.Equal(t, true, l1.isStatus(pb.Status_ServiceLockWaiting))

			err = l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			requireRollingRestartCondition(t, ctx, "!alloc.validLockTable(0, 0)", func() bool {
				return !alloc.validLockTable(0, 0)
			})
			require.False(t, alloc.validLockTable(0, 0))

			// new txn should be got right lock table
			t2, _ := l2.clock.Now()
			option.SnapShotTs = t2
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)
		},
	)
}

func TestMoveTableRetryLockSuccInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*20)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			t2, _ := l2.clock.Now()
			option.SnapShotTs = t2
			_, err = l2.Lock(
				ctx,
				1,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			t3, _ := l1.clock.Now()
			option.SnapShotTs = t3
			_, err = l1.Lock(
				ctx,
				2,
				[][]byte{{1}},
				[]byte("txn3"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s1")
			requireServiceStatus(t, l1, pb.Status_ServiceLockWaiting)

			err = l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			txnID := []byte("txn2")
			requireRollingRestartLockEventuallySucceeds(t, ctx, func(retryCtx context.Context) error {
				_, err = l2.Lock(
					retryCtx,
					0,
					[][]byte{{1}},
					txnID,
					option)
				return err
			}, func() {
				require.NoError(t, l2.Unlock(ctx, txnID, timestamp.Timestamp{}))
				txnID = []byte("txn4")
				option.SnapShotTs, _ = l2.clock.Now()
			})
		},
	)
}

func TestPreTxnLockInRollingRestartCN(t *testing.T) {
	runRollingRestartTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			l2 := s[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			t1, _ := l1.clock.Now()
			option.SnapShotTs = t1
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			t2, _ := l2.clock.Now()
			option.SnapShotTs = t2
			_, err = l2.Lock(
				ctx,
				1,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			alloc.setRestartService("s2")
			requireServiceStatus(t, l2, pb.Status_ServiceLockWaiting)

			// remote lock should be succ, because txn3 start time earlier than restart time
			option.SnapShotTs = t1
			requireRollingRestartLockEventuallySucceeds(t, ctx, func(retryCtx context.Context) error {
				_, err = l1.Lock(
					retryCtx,
					1,
					[][]byte{{1}},
					[]byte("txn3"),
					option)
				return err
			}, nil)
		},
	)
}

func TestIssue5543(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			oldVersion := l1.tableGroups.getVersion()
			_, err := l1.Lock(
				ctx,
				0,
				[][]byte{{2}, {3}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			newVersion := l1.tableGroups.getVersion()
			if oldVersion == newVersion {
				// Heartbeat
				l1.tableGroups.removeWithFilter(func(_ uint64, v lockTable) bool {
					bind := v.getBind()
					if bind.ServiceID == l1.serviceID {
						return true
					}
					return false
				}, closeReasonBindChanged)
			}

			errCh := make(chan error, 1)
			go func() {
				_, err1 := l1.Lock(
					ctx,
					0,
					[][]byte{{2}},
					[]byte("txn3"),
					option)
				errCh <- err1
			}()

			waitWaiters(t, l1, 0, []byte{2}, 1)
			err = l1.Unlock(
				ctx,
				[]byte("txn2"),
				timestamp.Timestamp{})
			require.NoError(t, err)
			require.NoError(t, <-errCh)
		},
	)
}

func TestLockResultWithConflictAndTxnAborted(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// txn1
			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				// blocked by txn1
				res, err := l.Lock(
					ctx,
					0,
					[][]byte{{1}},
					[]byte("txn2"),
					option)
				require.NoError(t, err)
				assert.False(t, res.Timestamp.IsEmpty())
			}()

			waitWaiters(t, l, 0, []byte{1}, 1)
			require.NoError(t, l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{}))
			wg.Wait()
		},
	)
}

func TestIssue19913(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			err := os.Setenv("mo_reuse_enable_checker", "true")
			require.NoError(t, err)
			l1 := s[0]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err = l1.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			_, err = l1.Lock(
				ctx,
				0,
				[][]byte{{2}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				// blocked by txn1
				_, err := l1.Lock(
					ctx,
					0,
					newTestRows(1, 2),
					[]byte("txn3"),
					option)
				require.NoError(t, err)
			}()

			waitWaiters(t, l1, 0, []byte{1}, 1)

			w := l1.activeTxnHolder.getActiveTxn([]byte("txn3"), false, "").blockedWaiters[0]

			require.NoError(t, l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{}))

			waitWaiters(t, l1, 0, []byte{2}, 1)

			require.NoError(t, l1.Unlock(
				ctx,
				[]byte("txn2"),
				timestamp.Timestamp{}))
			wg.Wait()

			require.NoError(t, l1.Unlock(
				ctx,
				[]byte("txn3"),
				timestamp.Timestamp{}))

			require.Less(t, w.refCount.Load(), int32(2))
		},
	)
}

func TestRowLockWithConflictAndUnlock(t *testing.T) {
	table := uint64(0)
	getRunner(false)(
		t,
		table,
		func(
			ctx context.Context,
			s *service,
			lt *localLockTable) {
			option := newTestRowExclusiveOptions()
			rows := newTestRows(1)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)

			s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2)

			// txn1 hold the lock
			_, err := s.Lock(ctx, table, rows, txn1, option)
			require.NoError(t, err)

			// txn2 blocked by txn1
			c := make(chan struct{})
			go func() {
				defer close(c)

				_, err := s.Lock(ctx, table, rows, txn2, option)
				require.Error(t, err)
			}()

			require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
			checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

			require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))

			<-c
			checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)
			require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
		})
}

func TestUnlockRangeLockCanNotifyAllWaiters(t *testing.T) {
	table := uint64(0)
	getRunner(false)(
		t,
		table,
		func(
			ctx context.Context,
			s *service,
			lt *localLockTable) {
			rangeOption := newTestRangeExclusiveOptions()
			rowOption := newTestRowExclusiveOptions()
			rows := newTestRows(1, 10)
			rows2 := newTestRows(2)
			rows3 := newTestRows(3, 4)
			txn1 := newTestTxnID(1)
			txn2 := newTestTxnID(2)
			txn3 := newTestTxnID(3)

			s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3)

			// txn1 hold the lock
			_, err := s.Lock(ctx, table, rows, txn1, rangeOption)
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Add(2)

			// txn2 blocked by txn1
			go func() {
				defer wg.Done()

				_, err := s.Lock(ctx, table, rows2, txn2, rowOption)
				require.NoError(t, err)
			}()
			require.NoError(t, waitLocalWaiters(lt, rows[0], 1))
			checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2}, []int32{3})

			// txn3 blocked by txn1
			go func() {
				defer wg.Done()

				_, err := s.Lock(ctx, table, rows3, txn3, rangeOption)
				require.NoError(t, err)
			}()
			require.NoError(t, waitLocalWaiters(lt, rows[0], 2))
			checkLock(t, lt, rows[0], [][]byte{txn1}, [][]byte{txn2, txn3}, []int32{3, 3})

			// unlock txn, txn2 and txn3 can both get lock
			require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))

			wg.Wait()
			require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
			require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
		})
}

func TestHasAnyHolderCannotNotifyWaiters(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowSharedOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					txn3 := newTestTxnID(3)

					s.cfg.TxnIterFunc = newTestTxnIterFunc(txn1, txn2, txn3)

					// txn1 get lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)

					// txn2 get lock, shared
					_, err = s.Lock(ctx, table, rows, txn2, option)
					require.NoError(t, err)
					checkLock(t, lt, rows[0], [][]byte{txn1, txn2}, nil, nil)

					c := make(chan struct{})
					// txn1 blocked by txn1 and txn2
					go func() {
						defer close(c)
						_, err = s.Lock(ctx, table, rows, txn3, newTestRowExclusiveOptions())
						require.NoError(t, err)
					}()
					waitLocalWaiters(lt, rows[0], 1)

					// close txn1 cannot notify txn3
					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.True(t, checkLocalWaitersStatus(lt, rows[0], []waiterStatus{blocking}))

					require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
					<-c
					require.NoError(t, s.Unlock(ctx, txn3, timestamp.Timestamp{}))
				})
		})
	}
}

func TestTxnUnlockWithBindChanged(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(10)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					// txn1 get lock
					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)

					// changed bind
					bind := lt.getBind()
					bind.Version = bind.Version + 1
					new := newLocalLockTable(bind, s.events, s.clock, s.activeTxnHolder, getLogger(s.GetConfig().ServiceID))
					s.tableGroups.set(0, table, new)
					lt.close(closeReasonBindChanged)

					// txn2 get lock, shared
					_, err = s.Lock(ctx, table, rows, txn2, option)
					require.NoError(t, err)
					checkLock(t, new.(*localLockTable), rows[0], [][]byte{txn2}, nil, nil)

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
				})
		})
	}
}

func TestMultiGroupWithSameTableID(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(10)
			g1 := uint32(1)
			g2 := uint32(2)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {

					rows := newTestRows(1)

					txn1 := newTestTxnID(1)
					option1 := newTestRowSharedOptions()
					option1.Group = g1

					txn2 := newTestTxnID(2)
					option2 := newTestRowSharedOptions()
					option2.Group = g2

					// txn1 get lock
					_, err := s.Lock(ctx, table, rows, txn1, option1)
					require.NoError(t, err)
					lt1, err := s.getLockTable(context.Background(), g1, table)
					assert.NoError(t, err)
					checkLock(t, lt1.(*localLockTable), rows[0], [][]byte{txn1}, nil, nil)

					// txn2 get lock, shared
					_, err = s.Lock(ctx, table, rows, txn2, option2)
					require.NoError(t, err)
					lt2, err := s.getLockTable(context.Background(), g2, table)
					assert.NoError(t, err)
					checkLock(t, lt2.(*localLockTable), rows[0], [][]byte{txn2}, nil, nil)

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
				})
		})
	}
}

func TestShardingByRowWithSameTableID(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(10)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {

					option := newTestRowSharedOptions()
					option.Sharding = pb.Sharding_ByRow
					option.Group = 1
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)
					rows1 := newTestRows(1)
					rows2 := newTestRows(2)

					// txn1 get lock
					_, err := s.Lock(ctx, table, rows1, txn1, option)
					require.NoError(t, err)
					l := s.tableGroups.get(1, ShardingByRow(rows1[0]))
					assert.Equal(t, table, l.getBind().OriginTable)
					checkLock(t, l.(*localLockTable), rows1[0], [][]byte{txn1}, nil, nil)

					// txn2 get lock, shared
					_, err = s.Lock(ctx, table, rows2, txn2, option)
					require.NoError(t, err)
					l = s.tableGroups.get(1, ShardingByRow(rows2[0]))
					assert.Equal(t, table, l.getBind().OriginTable)
					checkLock(t, l.(*localLockTable), rows2[0], [][]byte{txn2}, nil, nil)

					require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
				})
		})
	}
}

func TestRowLockWithFailFast(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					option.Policy = pb.WaitPolicy_FastFail
					rows := newTestRows(1)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()
					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)

					_, err = s.Lock(ctx, table, rows, txn2, option)
					require.Error(t, ErrLockConflict, err)
				})
		})
	}
}

func TestRowLockFastFailConflictActiveTxnCleanup(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRowExclusiveOptions()
					option.Policy = pb.WaitPolicy_FastFail
					rows := newTestRows(1)
					holderTxn := newTestTxnID(1)
					conflictTxn := newTestTxnID(2)

					_, err := s.Lock(ctx, table, rows, holderTxn, option)
					require.NoError(t, err)
					defer func() {
						assert.NoError(t, s.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
					}()

					_, err = s.Lock(ctx, table, rows, conflictTxn, option)
					require.Error(t, err)
					require.ErrorIs(t, err, ErrLockConflict)
					require.NotNil(t, s.activeTxnHolder.getActiveTxn(conflictTxn, false, ""))

					require.NoError(t, s.Unlock(ctx, conflictTxn, timestamp.Timestamp{}))
					require.Nil(t, s.activeTxnHolder.getActiveTxn(conflictTxn, false, ""))
				})
		})
	}
}

func TestRowLockNoWaitConflictKeepsPartialGrantAndTxnUsable(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			runner(t, 0, func(ctx context.Context, s *service, lt *localLockTable) {
				holderTxn := newTestTxnID(41)
				probeTxn := newTestTxnID(42)
				ordinary := newTestRowExclusiveOptions()
				noWait := ordinary
				noWait.Policy = pb.WaitPolicy_FastFail
				noWait.NoWait = true

				_, err := s.Lock(ctx, 0, newTestRows(2), holderTxn, ordinary)
				require.NoError(t, err)
				defer func() {
					assert.NoError(t, s.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
				}()

				result, err := s.Lock(ctx, 0, newTestRows(1, 2), probeTxn, noWait)
				require.ErrorIs(t, err, ErrLockConflict)
				require.True(t, result.LockedOn.Valid,
					"the settled partial outcome must retain its physical binding")
				checkLock(t, lt, []byte{1}, [][]byte{probeTxn}, nil, nil)
				checkLock(t, lt, []byte{2}, [][]byte{holderTxn}, nil, nil)

				// A direct lock conflict must not poison the explicit transaction or
				// leave the FastFail policy on the service/session state.
				_, err = s.Lock(ctx, 0, newTestRows(3), probeTxn, ordinary)
				require.NoError(t, err)
				checkLock(t, lt, []byte{3}, [][]byte{probeTxn}, nil, nil)

				require.NoError(t, s.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
				checkLock(t, lt, []byte{1}, nil, nil, nil)
				checkLock(t, lt, []byte{2}, [][]byte{holderTxn}, nil, nil)
				checkLock(t, lt, []byte{3}, nil, nil, nil)
			})
		})
	}
}

func TestRangeLockWithFailFast(t *testing.T) {
	for name, runner := range runners {
		t.Run(name, func(t *testing.T) {
			table := uint64(0)
			runner(
				t,
				table,
				func(
					ctx context.Context,
					s *service,
					lt *localLockTable) {
					option := newTestRangeExclusiveOptions()
					option.Policy = pb.WaitPolicy_FastFail
					rows := newTestRows(1, 2)
					txn1 := newTestTxnID(1)
					txn2 := newTestTxnID(2)

					_, err := s.Lock(ctx, table, rows, txn1, option)
					require.NoError(t, err)
					defer func() {
						assert.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
					}()
					checkLock(t, lt, rows[0], [][]byte{txn1}, nil, nil)

					_, err = s.Lock(ctx, table, rows, txn2, option)
					require.Error(t, ErrLockConflict, err)
				})
		})
	}
}

func TestIssue2128(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, ss []*service) {
			l := ss[1]

			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second*10)
			defer cancel()
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			_, err := l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.NoError(t, err)

			lb, err := l.getLockTable(context.Background(), 0, 0)
			require.NoError(t, err)
			b := lb.getBind()
			b.ServiceID = "1705661824807004000s3"
			l.handleBindChanged(b)

			_, err = l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.Error(t, err)

			_, err = l.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn1"),
				option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
		},
	)
}

func TestBindChangedFencesActiveTxnHoldingOldBind(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, ss []*service) {
			s := ss[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			option := newTestRowExclusiveOptions()
			txn1 := []byte("txn1")
			txn2 := []byte("txn2")
			_, err := s.Lock(ctx, 0, [][]byte{{1}}, txn1, option)
			require.NoError(t, err)
			_, err = s.Lock(ctx, 1, [][]byte{{1}}, txn2, option)
			require.NoError(t, err)

			oldBind := s.tableGroups.get(0, 0).getBind()
			newBind := oldBind
			newBind.Version++
			newBind.ServiceID = "new-service"
			s.handleBindChanged(newBind)

			_, err = s.Lock(ctx, 1, [][]byte{{2}}, txn1, option)
			require.True(t, moerr.IsFencedTxnLockRejected(err))

			_, err = s.Lock(ctx, 1, [][]byte{{2}}, txn2, option)
			require.NoError(t, err)

			require.NoError(t, s.Unlock(ctx, txn1, timestamp.Timestamp{}))
			require.NoError(t, s.Unlock(ctx, txn2, timestamp.Timestamp{}))
		},
	)
}

func TestBindChangedFencesActiveTxnAfterOldTableRemoved(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, ss []*service) {
			s := ss[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txnID := []byte("txn1")
			_, err := s.Lock(ctx, 0, [][]byte{{1}}, txnID, newTestRowExclusiveOptions())
			require.NoError(t, err)

			oldBind := s.tableGroups.get(0, 0).getBind()
			s.tableGroups.removeWithFilter(func(table uint64, lt lockTable) bool {
				return table == oldBind.Table
			}, closeReasonBindChanged)

			newBind := oldBind
			newBind.Version++
			newBind.ServiceID = "new-service"
			s.handleBindChanged(newBind)

			_, err = s.Lock(ctx, 1, [][]byte{{1}}, txnID, newTestRowExclusiveOptions())
			require.True(t, moerr.IsFencedTxnLockRejected(err))
			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
		},
	)
}

func TestBindChangedBeforeLockSuccessReturnsBindChanged(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, ss []*service) {
			s := ss[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			txnID := []byte("txn1")
			txn := s.activeTxnHolder.getActiveTxn(txnID, true, "")
			fenceDone := make(chan struct{})
			var once sync.Once
			txn.beforeLockAdded = func([]byte, [][]byte) error {
				once.Do(func() {
					oldBind := s.tableGroups.get(0, 0).getBind()
					newBind := oldBind
					newBind.Version++
					newBind.ServiceID = "new-service"
					go func() {
						s.handleBindChanged(newBind)
						close(fenceDone)
					}()
					require.Eventually(t, func() bool {
						if s.bindChangeMu.TryRLock() {
							s.bindChangeMu.RUnlock()
							return false
						}
						return true
					}, time.Second, time.Millisecond)
				})
				return nil
			}

			_, err := s.Lock(ctx, 0, [][]byte{{1}}, txnID, newTestRowExclusiveOptions())
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err))
			require.Eventually(t, func() bool {
				select {
				case <-fenceDone:
					return true
				default:
					return false
				}
			}, time.Second, time.Millisecond)
			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
		},
	)
}

func TestLeakWaiterForErr(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1", "s2"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			_ = os.Setenv("mo_reuse_enable_checker", "true")

			tableID := uint64(20)
			row8 := [][]byte{{8}}
			row5 := [][]byte{{5}}
			row2 := [][]byte{{2}}
			rng19 := newTestRows(1, 9)

			txn1 := []byte("rt1")
			txn2 := []byte("rt2")
			txn3 := []byte("rt3")
			txn4 := []byte("rt4")

			ll, err := l1.getLockTableWithCreate(context.Background(), 0, tableID, nil, pb.Sharding_None)
			require.NoError(t, err)
			lt := ll.(*localLockTable)
			afterRangeWait := make(chan struct{})
			resumeRangeLock := make(chan struct{})
			waitForRangeRetry := func() {
				select {
				case <-afterRangeWait:
				case <-ctx.Done():
					require.FailNow(t, "range lock did not reach the retry barrier")
				}
			}
			resumeRangeRetry := func() {
				select {
				case resumeRangeLock <- struct{}{}:
				case <-ctx.Done():
					require.FailNow(t, "range lock retry barrier was not waiting")
				}
			}
			lt.options.afterWait = func(c *lockContext) func() {
				if c.opts.Granularity == pb.Granularity_Range {
					return func() {
						select {
						case afterRangeWait <- struct{}{}:
						case <-ctx.Done():
							return
						}
						select {
						case <-resumeRangeLock:
						case <-ctx.Done():
						}
					}
				}
				return func() {}
			}
			txn := lt.txnHolder.getActiveTxn(txn4, true, "")
			txn.Lock()
			txn.beforeLockAdded = func(id []byte, locks [][]byte) error {
				return ErrTxnNotFound
			}
			txn.Unlock()

			_, err = l1.Lock(ctx, tableID, row8, txn1, newTestRowExclusiveOptions())
			require.NoError(t, err)

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = l1.Lock(ctx, tableID, rng19, txn4, newTestRangeExclusiveOptions())
			}()

			require.NoError(t, WaitWaiters(l1, 0, tableID, row8[0], 1))

			var wt *waiter
			lt.mu.Lock()
			lock, _ := lt.mu.store.Get(row8[0])
			lock.waiters.iter(func(w *waiter) bool {
				wt = w
				return false
			})
			lt.mu.Unlock()

			require.NoError(t, l1.Unlock(ctx, txn1, timestamp.Timestamp{}))
			waitForRangeRetry()

			_, err = l1.Lock(ctx, tableID, row5, txn2, newTestRowExclusiveOptions())
			require.NoError(t, err)
			resumeRangeRetry()
			require.NoError(t, WaitWaiters(l1, 0, tableID, row5[0], 1))
			require.NoError(t, l1.Unlock(ctx, txn2, timestamp.Timestamp{}))
			waitForRangeRetry()

			_, err = l1.Lock(ctx, tableID, row2, txn3, newTestRowExclusiveOptions())
			require.NoError(t, err)
			resumeRangeRetry()
			require.NoError(t, WaitWaiters(l1, 0, tableID, row2[0], 1))
			require.NoError(t, l1.Unlock(ctx, txn3, timestamp.Timestamp{}))
			waitForRangeRetry()
			resumeRangeRetry()

			wg.Wait()
			require.NoError(t, l1.Unlock(ctx, txn4, timestamp.Timestamp{}))

			require.NotEqual(t, int32(1), wt.refCount.Load())
		},
	)

}

func TestIssue14008(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, ss []*service) {
			s1 := ss[0]
			alloc.server.RegisterMethodHandler(pb.Method_GetBind,
				func(
					ctx context.Context,
					cf context.CancelFunc,
					r1 *pb.Request,
					r2 *pb.Response,
					cs morpc.ClientSession) {
					writeResponse(getLogger(s1.GetConfig().ServiceID), cf, r2, ErrTxnNotFound, cs)
				})
			var wg sync.WaitGroup
			for i := 0; i < 20; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := s1.getLockTableWithCreate(context.Background(), 0, 10, nil, pb.Sharding_None)
					require.Error(t, err)
				}()
			}
			wg.Wait()
		})
}

type bindChangeCountingTxnHolder struct {
	activeTxnHolder
	fenceCalls atomic.Int64
}

func (h *bindChangeCountingTxnHolder) fenceByBindChanged(bind pb.LockTable) int {
	h.fenceCalls.Add(1)
	return h.activeTxnHolder.fenceByBindChanged(bind)
}

func TestHandleBindChangedConcurrently(t *testing.T) {
	table := uint64(10)
	getRunner(false)(
		t,
		table,
		func(
			ctx context.Context,
			s *service,
			lt *localLockTable) {
			bind := lt.getBind()
			core, logs := observer.New(zap.InfoLevel)
			s.logger = log.GetServiceLogger(zap.New(core), metadata.ServiceType_CN, s.serviceID).
				Named("lockservice")
			holder := &bindChangeCountingTxnHolder{activeTxnHolder: s.activeTxnHolder}
			s.activeTxnHolder = holder

			ctx, cancel := context.WithCancel(ctx)
			release := make(chan struct{})
			startCallbacks := make(chan struct{})
			var releaseOnce, startOnce sync.Once
			releaseTransactions := func() { releaseOnce.Do(func() { close(release) }) }
			runCallbacks := func() { startOnce.Do(func() { close(startCallbacks) }) }
			var wg sync.WaitGroup
			// Join before the enclosing fixture closes, including on FailNow.
			defer func() {
				cancel()
				releaseTransactions()
				runCallbacks()
				wg.Wait()
			}()

			type workerResult struct {
				txn       []byte
				lockErr   error
				unlockErr error
			}
			held := make(chan error, 2)
			results := make(chan workerResult, 2)
			for i := byte(1); i <= 2; i++ {
				txn := newTestTxnID(i)
				wg.Add(1)
				go func() {
					defer wg.Done()
					result := workerResult{txn: txn}
					// Even a failed Lock can leave transaction state to release.
					defer func() {
						result.unlockErr = s.Unlock(ctx, txn, timestamp.Timestamp{})
						results <- result
					}()
					_, result.lockErr = s.Lock(ctx, table, newTestRows(1), txn, newTestRowSharedOptions())
					held <- result.lockErr
					if result.lockErr != nil {
						return
					}
					select {
					case <-release:
					case <-ctx.Done():
						result.lockErr = ctx.Err()
						return
					}
					// Duplicate callbacks must leave the existing transaction usable.
					_, result.lockErr = s.Lock(ctx, table, newTestRows(2), txn, newTestRowSharedOptions())
				}()
			}
			for i := 0; i < 2; i++ {
				select {
				case err := <-held:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("transactions did not acquire their initial shared locks", ctx.Err())
				}
			}

			// Competing duplicate callbacks run while both transactions own locks.
			callbacksDone := make(chan struct{}, 2)
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer func() { callbacksDone <- struct{}{} }()
					select {
					case <-startCallbacks:
					case <-ctx.Done():
						return
					}
					s.handleBindChanged(bind)
					s.handleBindChanged(bind)
				}()
			}
			runCallbacks()
			for i := 0; i < 2; i++ {
				select {
				case <-callbacksDone:
				case <-ctx.Done():
					t.Fatal("duplicate bind callbacks did not complete", ctx.Err())
				}
			}
			checkUnchanged := func() {
				t.Helper()
				assert.Same(t, lt, s.tableGroups.get(bind.Group, bind.Table))
				assert.Zero(t, logs.FilterMessage("bind created").Len())
				assert.Zero(t, logs.FilterMessage("bind closed").Len())
				assert.Zero(t, holder.fenceCalls.Load())
			}
			checkUnchanged()
			releaseTransactions()
			wg.Wait()
			for i := 0; i < 2; i++ {
				result := <-results
				assert.NoError(t, result.lockErr, "transaction %x", result.txn)
				assert.NoError(t, result.unlockErr, "transaction %x cleanup", result.txn)
				assert.Nil(t, s.activeTxnHolder.getActiveTxn(result.txn, false, ""))
			}
			checkUnchanged()
		},
	)
}

func TestLockWaitTimeout(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// Use a long-lived context so it doesn't interfere with LockWaitTimeout.
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
			defer cancel()

			// txn1 acquires and holds the lock.
			_, err := l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn1"), option)
			require.NoError(t, err)

			// txn2 tries to lock the same row with a 1-second LockWaitTimeout.
			option2 := option
			option2.LockWaitTimeout = 1 // 1 second

			start := time.Now()
			_, err = l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), option2)
			elapsed := time.Since(start)

			// Should time out after ~1 second, not immediately and not indefinitely.
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout),
				"expected lock-wait-timeout error, got %v", err)
			require.Contains(t, err.Error(), "Lock wait timeout exceeded")
			require.GreaterOrEqual(t, elapsed, time.Second)
			require.Less(t, elapsed, 3*time.Second)
		},
	)
}

func TestCanceledLockWaitRemovesWaiterImmediately(t *testing.T) {
	testCases := []struct {
		name        string
		holderRows  [][]byte
		waiterRows  [][]byte
		options     pb.LockOptions
		conflictKey []byte
	}{
		{
			name:        "row",
			holderRows:  newTestRows(1),
			waiterRows:  newTestRows(1),
			options:     newTestRowExclusiveOptions(),
			conflictKey: []byte{1},
		},
		{
			name:        "range",
			holderRows:  newTestRows(1, 10),
			waiterRows:  newTestRows(2, 3),
			options:     newTestRangeExclusiveOptions(),
			conflictKey: []byte{1},
		},
	}

	for idx, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			table := uint64(21204 + idx)
			getRunner(false)(
				t,
				table,
				func(ctx context.Context, s *service, lt *localLockTable) {
					holderTxn := []byte("issue-21204-holder")
					waiterTxn := []byte("issue-21204-waiter")

					_, err := s.Lock(ctx, table, testCase.holderRows, holderTxn, testCase.options)
					require.NoError(t, err)

					waitCtx, cancel := context.WithCancel(ctx)
					defer cancel()
					resultC := make(chan error, 1)
					go func() {
						_, err := s.Lock(waitCtx, table, testCase.waiterRows, waiterTxn, testCase.options)
						resultC <- err
					}()

					require.NoError(t, WaitWaiters(s, 0, table, testCase.conflictKey, 1))
					cancel()
					select {
					case err := <-resultC:
						require.ErrorIs(t, err, context.Canceled)
					case <-time.After(time.Second):
						t.Fatal("canceled lock wait did not return")
					}

					checkLock(t, lt, testCase.conflictKey, [][]byte{holderTxn}, nil, nil)
					require.NoError(t, s.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
					require.NoError(t, s.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
				})
		})
	}
}

func TestLockAddedFailureAfterWaitDoesNotLeavePromotedHolder(t *testing.T) {
	testCases := []struct {
		name          string
		holderRows    [][]byte
		holderOptions pb.LockOptions
		waiterRows    [][]byte
		waiterOptions pb.LockOptions
		conflictKey   []byte
	}{
		{
			name:          "row",
			holderRows:    newTestRows(1),
			holderOptions: newTestRowExclusiveOptions(),
			waiterRows:    newTestRows(1),
			waiterOptions: newTestRowExclusiveOptions(),
			conflictKey:   []byte{1},
		},
		{
			name:          "range",
			holderRows:    newTestRows(5),
			holderOptions: newTestRowExclusiveOptions(),
			waiterRows:    newTestRows(1, 9),
			waiterOptions: newTestRangeExclusiveOptions(),
			conflictKey:   []byte{5},
		},
	}

	for idx, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			table := uint64(21206 + idx)
			getRunner(false)(
				t,
				table,
				func(ctx context.Context, s *service, lt *localLockTable) {
					holderTxn := []byte("lock-added-failure-holder")
					waiterTxn := []byte("lock-added-failure-waiter")
					recoveryTxn := []byte("lock-added-failure-recovery")

					waiterActiveTxn := lt.txnHolder.getActiveTxn(waiterTxn, true, "")
					var lockAddedCalls atomic.Int32
					waiterActiveTxn.Lock()
					waiterActiveTxn.beforeLockAdded = func([]byte, [][]byte) error {
						lockAddedCalls.Add(1)
						return ErrTxnNotFound
					}
					waiterActiveTxn.Unlock()

					_, err := s.Lock(ctx, table, testCase.holderRows, holderTxn, testCase.holderOptions)
					require.NoError(t, err)

					resultC := make(chan error, 1)
					go func() {
						_, err := s.Lock(ctx, table, testCase.waiterRows, waiterTxn, testCase.waiterOptions)
						resultC <- err
					}()

					require.NoError(t, WaitWaiters(s, 0, table, testCase.conflictKey, 1))
					require.Zero(t, lockAddedCalls.Load())
					require.NoError(t, s.Unlock(ctx, holderTxn, timestamp.Timestamp{}))

					select {
					case err := <-resultC:
						require.ErrorIs(t, err, ErrTxnNotFound)
					case <-time.After(time.Second):
						t.Fatal("notified lock waiter did not return bookkeeping failure")
					}
					require.Equal(t, int32(1), lockAddedCalls.Load())

					// Do not let the test-only hook follow a pooled activeTxn into
					// the recovery acquisition below.
					waiterActiveTxn.Lock()
					waiterActiveTxn.beforeLockAdded = nil
					waiterActiveTxn.Unlock()
					require.NoError(t, s.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
					checkLock(t, lt, testCase.conflictKey, nil, nil, nil)

					recoveryCtx, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					_, err = s.Lock(
						recoveryCtx,
						table,
						testCase.waiterRows,
						recoveryTxn,
						testCase.waiterOptions,
					)
					require.NoError(t, err)
					require.NoError(t, s.Unlock(ctx, recoveryTxn, timestamp.Timestamp{}))
				})
		})
	}
}

func TestLockWaitTimeoutCeilingBoundsMissingCallerTimeout(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]
			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			_, err := l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn1"), option)
			require.NoError(t, err)

			start := time.Now()
			_, err = l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), option)
			elapsed := time.Since(start)

			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout),
				"expected safety-ceiling lock-wait-timeout error, got %v", err)
			require.GreaterOrEqual(t, elapsed, time.Second)
			require.Less(t, elapsed, 3*time.Second)
		},
		func(c *Config) {
			c.MaxLockWaitDuration.Duration = time.Second
		})
}

func TestApplyLockWaitTimeoutCeiling(t *testing.T) {
	s := &service{}
	s.cfg.MaxLockWaitDuration.Duration = 1500 * time.Millisecond

	metricBefore := testutil.ToFloat64(v2.TxnLockWaitTimeoutCeilingClampedCounter)
	start := time.Now()
	injected := s.applyLockWaitTimeoutCeiling(pb.LockOptions{})
	require.Equal(t, int64(2), injected.LockWaitTimeout)
	require.WithinDuration(t, start.Add(2*time.Second), time.Unix(0, injected.LockWaitDeadline), 100*time.Millisecond)
	require.Equal(t, metricBefore, testutil.ToFloat64(v2.TxnLockWaitTimeoutCeilingClampedCounter),
		"injecting a missing timeout is the normal safety-net path")
	reapplied := s.applyLockWaitTimeoutCeiling(injected)
	require.Equal(t, injected.LockWaitDeadline, reapplied.LockWaitDeadline,
		"remote/forward owner must keep the deadline injected at the first service entry")
	require.LessOrEqual(t, reapplied.LockWaitTimeout, injected.LockWaitTimeout)

	start = time.Now()
	shorter := s.applyLockWaitTimeoutCeiling(pb.LockOptions{LockWaitTimeout: 1})
	require.Equal(t, int64(1), shorter.LockWaitTimeout)
	require.WithinDuration(t, start.Add(time.Second), time.Unix(0, shorter.LockWaitDeadline), 100*time.Millisecond)

	callerDeadline := time.Now().Add(500 * time.Millisecond).UnixNano()
	withEarlierDeadline := s.applyLockWaitTimeoutCeiling(pb.LockOptions{
		LockWaitTimeout:  1,
		LockWaitDeadline: callerDeadline,
	})
	require.Equal(t, int64(1), withEarlierDeadline.LockWaitTimeout)
	require.Equal(t, callerDeadline, withEarlierDeadline.LockWaitDeadline)

	start = time.Now()
	clamped := s.applyLockWaitTimeoutCeiling(pb.LockOptions{LockWaitTimeout: 30})
	require.Equal(t, int64(2), clamped.LockWaitTimeout)
	require.WithinDuration(t, start.Add(2*time.Second), time.Unix(0, clamped.LockWaitDeadline), 100*time.Millisecond)
	require.True(t, s.lockWaitCeilingWarned.Load())
	require.Equal(t, metricBefore+1, testutil.ToFloat64(v2.TxnLockWaitTimeoutCeilingClampedCounter))

	expiredDeadline := time.Now().Add(-time.Second).UnixNano()
	expired := s.applyLockWaitTimeoutCeiling(pb.LockOptions{
		LockWaitTimeout:  1,
		LockWaitDeadline: expiredDeadline,
	})
	require.Zero(t, expired.LockWaitTimeout,
		"an expired absolute budget must not be restarted as a one-second relative timeout")
	require.Equal(t, expiredDeadline, expired.LockWaitDeadline)
}

func TestLockWaitTimeoutExpiredDeadlineFailsBeforeQueueAdmission(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			options := newTestRowExclusiveOptions()
			_, err := s.Lock(context.Background(), 0, [][]byte{{1}}, []byte("holder"), options)
			require.NoError(t, err)

			options.LockWaitTimeout = 60
			options.LockWaitDeadline = time.Now().Add(-time.Second).UnixNano()
			start := time.Now()
			_, err = s.Lock(context.Background(), 0, [][]byte{{1}}, []byte("waiter"), options)
			require.ErrorIs(t, err, ErrLockTimeout)
			require.Less(t, time.Since(start), 250*time.Millisecond)
		},
	)
}

func TestLockWaitTimeoutExpiresDuringServiceAdmission(t *testing.T) {
	var once sync.Once
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			options := newTestRowExclusiveOptions()
			options.LockWaitTimeout = 60
			options.LockWaitDeadline = time.Now().Add(10 * time.Millisecond).UnixNano()
			_, err := services[0].Lock(
				context.Background(),
				0,
				[][]byte{{1}},
				[]byte("waiter"),
				options)
			require.ErrorIs(t, err, ErrLockTimeout)
		},
		WithWait(func(context.Context) error {
			once.Do(func() { time.Sleep(50 * time.Millisecond) })
			return nil
		}),
	)
}

func TestLockWaitTimeoutExpiresWhileWaitingForLockTableAllocation(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			const (
				group   = uint32(0)
				tableID = uint64(24915)
			)
			waitC := make(chan struct{})
			s.mu.Lock()
			if s.mu.allocating[group] == nil {
				s.mu.allocating[group] = make(map[uint64]chan struct{})
			}
			s.mu.allocating[group][tableID] = waitC
			s.mu.Unlock()
			defer func() {
				s.mu.Lock()
				delete(s.mu.allocating[group], tableID)
				s.mu.Unlock()
				close(waitC)
			}()

			options := newTestRowExclusiveOptions()
			options.LockWaitTimeout = 60
			options.LockWaitDeadline = time.Now().Add(100 * time.Millisecond).UnixNano()
			txnID := []byte("bind-waiter")
			resultC := make(chan error, 1)
			start := time.Now()
			go func() {
				_, err := s.Lock(
					context.Background(),
					tableID,
					[][]byte{{1}},
					txnID,
					options)
				resultC <- err
			}()

			select {
			case err := <-resultC:
				require.ErrorIs(t, err, ErrLockTimeout)
				require.Less(t, time.Since(start), time.Second)
			case <-time.After(2 * time.Second):
				require.Fail(t, "lock budget did not cancel the in-flight allocation wait")
			}
			require.NoError(t, s.Unlock(context.Background(), txnID, timestamp.Timestamp{}))
		},
	)
}

func TestLockWaitTimeoutExpiresDuringLockTableBindRPC(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, services []*service) {
			s := services[0]
			const (
				warmupTableID = uint64(24915)
				targetTableID = uint64(24916)
			)
			// Establish allocator reachability and the normal-client backend before
			// starting the lock-wait budget. The behavior under test is expiry while
			// GetBind is in flight, not cold transport creation or service startup.
			warmupCtx, cancelWarmup := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancelWarmup()
			warmupTxnID := []byte("bind-rpc-warmup")
			_, err := s.Lock(
				warmupCtx,
				warmupTableID,
				[][]byte{{1}},
				warmupTxnID,
				newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, s.Unlock(context.Background(), warmupTxnID, timestamp.Timestamp{}))

			entered := make(chan struct{})
			release := make(chan struct{})
			var enteredOnce sync.Once
			var releaseOnce sync.Once
			releaseHandler := func() {
				releaseOnce.Do(func() { close(release) })
			}
			defer releaseHandler()
			alloc.server.RegisterMethodHandler(
				pb.Method_GetBind,
				func(
					ctx context.Context,
					cancel context.CancelFunc,
					req *pb.Request,
					resp *pb.Response,
					cs morpc.ClientSession,
				) {
					if req.GetBind.Table != targetTableID {
						alloc.handleGetBind(ctx, cancel, req, resp, cs)
						return
					}
					enteredOnce.Do(func() { close(entered) })
					<-release
				})

			options := newTestRowExclusiveOptions()
			options.LockWaitTimeout = 60
			options.LockWaitDeadline = time.Now().Add(time.Second).UnixNano()
			txnID := []byte("bind-rpc-waiter")
			resultC := make(chan error, 1)
			go func() {
				_, err := s.Lock(
					context.Background(),
					targetTableID,
					[][]byte{{1}},
					txnID,
					options)
				resultC <- err
			}()

			select {
			case <-entered:
			case err := <-resultC:
				require.FailNowf(
					t,
					"lock request returned before entering allocator RPC",
					"error=%v",
					err)
			case <-time.After(5 * time.Second):
				require.FailNow(t, "lock request did not reach the allocator")
			}
			select {
			case err := <-resultC:
				require.ErrorIs(t, err, ErrLockTimeout)
			case <-time.After(5 * time.Second):
				releaseHandler()
				require.FailNow(t, "lock budget did not cancel the allocator RPC")
			}
			releaseHandler()
			require.NoError(t, s.Unlock(context.Background(), txnID, timestamp.Timestamp{}))
		},
	)
}

func TestLockWaitTimeoutCallerContextBeforeCeiling(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// Short context to bound the test.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			// txn1 holds the lock.
			_, err := l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn1"), option)
			require.NoError(t, err)

			// txn2 tries to lock the same row WITHOUT LockWaitTimeout.
			// The caller context is earlier than the one-hour safety ceiling.
			option2 := option
			option2.LockWaitTimeout = 0 // no session/internal timeout; rely on caller context deadline
			start := time.Now()
			_, err = l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), option2)
			elapsed := time.Since(start)

			// Should have waited for the context timeout (~2s), not failed immediately.
			require.Error(t, err)
			require.GreaterOrEqual(t, elapsed, time.Second)
		},
	)
}

func TestLockWaitTimeoutSucceedsWhenHolderReleases(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
			defer cancel()

			// txn1 holds the lock briefly then releases.
			_, err := l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn1"), option)
			require.NoError(t, err)

			option2 := option
			option2.LockWaitTimeout = 20 // long enough to keep scheduler pauses out of this test

			row := []byte{1}
			lockErrC := make(chan error, 1)
			go func() {
				_, err := l.Lock(ctx, 0, [][]byte{row}, []byte("txn2"), option2)
				lockErrC <- err
			}()

			hasWaiter := func() bool {
				v, err := l.getLockTable(context.Background(), 0, 0)
				require.NoError(t, err)
				lt := v.(*localLockTable)
				lt.mu.Lock()
				defer lt.mu.Unlock()

				lock, ok := lt.mu.store.Get(row)
				if !ok {
					return false
				}
				return lock.waiters.size() == 1
			}

			waiterDeadline := time.NewTimer(10 * time.Second)
			defer waiterDeadline.Stop()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for !hasWaiter() {
				select {
				case err := <-lockErrC:
					require.FailNowf(t, "txn2 lock returned before txn1 unlock", "err: %v", err)
				case <-waiterDeadline.C:
					require.FailNow(t, "txn2 did not enter the wait queue before timeout")
				case <-ticker.C:
				}
			}

			select {
			case err := <-lockErrC:
				require.FailNowf(t, "txn2 lock returned before txn1 unlock", "err: %v", err)
			default:
			}

			const postUnlockAcquireTimeout = 5 * time.Second
			require.NoError(t, l.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))
			select {
			case err := <-lockErrC:
				require.NoError(t, err)
			case <-time.After(postUnlockAcquireTimeout):
				require.FailNowf(t, "txn2 did not acquire the lock promptly after txn1 unlocked",
					"timeout: %s", postUnlockAcquireTimeout)
			}
			require.NoError(t, l.Unlock(ctx, []byte("txn2"), timestamp.Timestamp{}))
		},
	)
}

func TestLockWaitTimeoutZeroUsesEarlierCallerContext(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l := s[0]

			option := pb.LockOptions{
				Granularity: pb.Granularity_Row,
				Mode:        pb.LockMode_Exclusive,
				Policy:      pb.WaitPolicy_Wait,
			}

			// txn1 holds the lock. Taking it is setup: a slow machine must not
			// spend the short deadline tested below, but a stall still fails.
			setupCtx, setupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer setupCancel()
			_, err := l.Lock(setupCtx, 0, [][]byte{{1}}, []byte("txn1"), option)
			require.NoError(t, err)

			// txn2 with LockWaitTimeout=0 should use the earlier context expiry
			// instead of waiting for the one-hour safety ceiling.
			option2 := option
			option2.LockWaitTimeout = 0
			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			_, err = l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), option2)
			elapsed := time.Since(start)

			require.Error(t, err)
			// Should have completed near the context deadline, not after 5 minutes.
			require.GreaterOrEqual(t, elapsed, 300*time.Millisecond)
			require.Less(t, elapsed, 2*time.Second)
		},
	)
}

func BenchmarkWithoutConflict(b *testing.B) {
	runBenchmark(b, "1-table", 1)
	runBenchmark(b, "unlimited-table", 32)
}

func BenchmarkCrc64(b *testing.B) {
	b.Run("crc64-ISO", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(p *testing.PB) {
			sum := uint64(0)
			for p.Next() {
				n := crc64.Checksum([]byte("hello"), crc64.MakeTable(crc64.ISO))
				sum += n
			}
			b.Log(sum)
		})
	})
	b.Run("crc64-ECMA", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(p *testing.PB) {
			sum := uint64(0)
			for p.Next() {
				n := crc64.Checksum([]byte("hello"), crc64.MakeTable(crc64.ECMA))
				sum += n
			}
			b.Log(sum)
		})
	})
	b.Run("crc32", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(p *testing.PB) {
			sum := uint32(0)
			for p.Next() {
				n := crc32.Checksum([]byte("hello"), crc32.MakeTable(crc32.IEEE))
				sum += n
			}
			b.Log(sum)
		})
	})
}

var tableID atomic.Uint64
var txnID atomic.Uint64
var rowID atomic.Uint64

func runBenchmark(b *testing.B, name string, t uint64) {
	b.Run(name, func(b *testing.B) {
		runLockServiceTestsWithLevel(
			b,
			zapcore.ErrorLevel,
			[]string{"s1"},
			time.Second*10,
			func(alloc *lockTableAllocator, s []*service) {
				l := s[0]
				getTableID := func() uint64 {
					if t == 1 {
						return 0
					}
					return tableID.Add(1)
				}

				// total p goroutines to run test
				b.ReportAllocs()
				b.ResetTimer()

				b.RunParallel(func(p *testing.PB) {
					// The benchmark framework grows b.N during calibration. A context
					// shared by all iterations must therefore not expire mid-run; making
					// one per operation would also pollute the allocation measurement.
					// Keep a request deadline shorter than the one-hour lock-wait ceiling
					// so context composition exercises the same path as before. Ten minutes
					// outlives this benchmark's five-minute process timeout.
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
					defer cancel()

					row := [][]byte{buf.Uint64ToBytes(rowID.Add(1))}
					txn := buf.Uint64ToBytes(txnID.Add(1))
					table := getTableID()
					for p.Next() {
						if _, err := l.Lock(ctx, table, row, txn, pb.LockOptions{}); err != nil {
							panic(err)
						}
						if err := l.Unlock(ctx, txn, timestamp.Timestamp{}); err != nil {
							panic(err)
						}
					}
				})
			},
			nil,
		)
	})
}

func maybeAddTestLockWithDeadlock(
	t *testing.T,
	ctx context.Context,
	l *service,
	table uint64,
	txnID []byte,
	lock [][]byte,
	granularity pb.Granularity,
) pb.Result {
	return maybeAddTestLockWithDeadlockWithWaitRetry(
		t,
		ctx,
		l,
		table,
		txnID,
		lock,
		granularity,
		0,
	)
}

func maybeAddTestLockWithDeadlockWithWaitRetry(
	t *testing.T,
	ctx context.Context,
	l *service,
	table uint64,
	txnID []byte,
	lock [][]byte,
	granularity pb.Granularity,
	wait time.Duration,
) pb.Result {
	res, err := l.Lock(ctx, table, lock, txnID, pb.LockOptions{
		Granularity: granularity,
		Mode:        pb.LockMode_Exclusive,
		Policy:      pb.WaitPolicy_Wait,
		RetryWait:   int64(wait),
	})

	if moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected) ||
		moerr.IsMoErrCode(err, moerr.ErrTxnNotFound) ||
		moerr.IsMoErrCode(err, moerr.ErrLockWaitTimeout) ||
		moerr.IsMoErrCode(err, moerr.ErrInvalidState) {
		return res
	}
	require.NoError(t, err)
	return res
}

func runLockServiceTests(
	t assert.TestingT,
	serviceIDs []string,
	fn func(*lockTableAllocator, []*service),
	opts ...Option,
) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		serviceIDs,
		time.Second*10,
		fn,
		nil,
		opts...,
	)
}

func runLockServiceTestsWithAdjustConfig(
	t assert.TestingT,
	serviceIDs []string,
	lockTableBindTimeout time.Duration,
	fn func(*lockTableAllocator, []*service),
	adjustConfig func(*Config)) {
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		serviceIDs,
		lockTableBindTimeout,
		fn,
		adjustConfig)
}

func runLockServiceTestsWithLevel(
	t assert.TestingT,
	level zapcore.Level,
	serviceIDs []string,
	lockTableBindTimeout time.Duration,
	fn func(*lockTableAllocator, []*service),
	adjustConfig func(*Config),
	opts ...Option,
) {
	runLockServiceRestartTests(t, level, serviceIDs, lockTableBindTimeout,
		func(allocator *lockTableAllocator, services []*service, _ func(...AllocatorOption) (*lockTableAllocator, error)) {
			fn(allocator, services)
		}, adjustConfig, opts...)
}

func runLockServiceRestartTests(
	t assert.TestingT,
	level zapcore.Level,
	serviceIDs []string,
	lockTableBindTimeout time.Duration,
	fn func(*lockTableAllocator, []*service, func(...AllocatorOption) (*lockTableAllocator, error)),
	adjustConfig func(*Config),
	opts ...Option,
) {
	defer leaktest.AfterTest(t.(testing.TB))()

	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			reuse.RunReuseTests(func() {
				runLockServicesForTest(
					level,
					serviceIDs,
					lockTableBindTimeout,
					func(lta LockTableAllocator, ls []LockService, restart func(...AllocatorOption) (LockTableAllocator, error)) {
						services := make([]*service, 0, len(ls))
						for _, s := range ls {
							services = append(services, s.(*service))
						}
						fn(lta.(*lockTableAllocator), services, func(opts ...AllocatorOption) (*lockTableAllocator, error) {
							allocator, err := restart(opts...)
							if err != nil {
								return nil, err
							}
							return allocator.(*lockTableAllocator), nil
						})
					},
					adjustConfig,
					opts...,
				)
			})
		},
	)
}

// accelerateLockKeeperForShortTest preserves the rolling-restart state
// machine while avoiding production-scale heartbeat periods in the short CI
// suite. The allocator timeout remains one second, so a healthy service still
// refreshes its bind well inside the invalidation grace period.
func accelerateLockKeeperForShortTest(cfg *Config) {
	if testing.Short() {
		cfg.KeepBindDuration.Duration = 200 * time.Millisecond
	}
}

// TestIssue3288 uses a 200ms allocator timeout in the short suite. Keep live
// service heartbeats comfortably inside that window so only the closed owner
// becomes an invalid-bind candidate.
func accelerateLockKeeperForFastBindTimeout(cfg *Config) {
	if testing.Short() {
		cfg.KeepBindDuration.Duration = 40 * time.Millisecond
	}
}

func waitWaiters(
	t *testing.T,
	s *service,
	table uint64,
	key []byte,
	waitersCount int) {
	require.NoError(t, WaitWaiters(s, 0, table, key, waitersCount))
}

func newTestRowExclusiveOptions() pb.LockOptions {
	return pb.LockOptions{
		Granularity: pb.Granularity_Row,
		Mode:        pb.LockMode_Exclusive,
		Policy:      pb.WaitPolicy_Wait,
	}
}

func newTestRowSharedOptions() pb.LockOptions {
	return pb.LockOptions{
		Granularity: pb.Granularity_Row,
		Mode:        pb.LockMode_Shared,
		Policy:      pb.WaitPolicy_Wait,
	}
}

func newTestRangeSharedOptions() pb.LockOptions {
	return pb.LockOptions{
		Granularity: pb.Granularity_Range,
		Mode:        pb.LockMode_Shared,
		Policy:      pb.WaitPolicy_Wait,
	}
}

func newTestRangeExclusiveOptions() pb.LockOptions {
	return pb.LockOptions{
		Granularity: pb.Granularity_Range,
		Mode:        pb.LockMode_Exclusive,
		Policy:      pb.WaitPolicy_Wait,
	}
}

func newTestRows(rows ...byte) [][]byte {
	values := make([][]byte, 0, len(rows))
	for _, row := range rows {
		values = append(values, []byte{row})
	}
	return values
}

func newTestTxnID(id byte) []byte {
	return []byte{id}
}

func checkLock(
	t *testing.T,
	lt *localLockTable,
	key []byte,
	expectHolders [][]byte,
	expectWaiters [][]byte,
	expectWaiterRefs []int32) {
	lt.mu.RLock()
	defer lt.mu.RUnlock()

	lock, ok := lt.mu.store.Get(key)
	require.Equal(t, len(expectHolders) == 0, !ok)
	if !ok {
		return
	}

	for _, txn := range expectHolders {
		require.True(t, lock.holders.contains(txn))
	}

	require.Equal(t, len(expectWaiters), lock.waiters.size())

	idx := 0
	lock.waiters.iter(func(w *waiter) bool {
		require.Equal(t, expectWaiters[idx], w.txn.TxnID)

		n := expectWaiterRefs[idx]
		lt.events.mu.Lock()
		for _, v := range lt.events.mu.blockedWaiters {
			if v == w {
				n += 1
			}
		}
		require.Equal(t, n, w.refCount.Load())
		lt.events.mu.Unlock()
		idx++
		return true
	})
}

func mustAddTestLock(t *testing.T,
	ctx context.Context,
	s *service,
	table uint64,
	txnID []byte,
	lock [][]byte,
	granularity pb.Granularity) pb.Result {
	return maybeAddTestLockWithDeadlock(t,
		ctx,
		s,
		table,
		txnID,
		lock,
		granularity)
}

type doneObservedContext struct {
	context.Context
	doneObserved chan struct{}
	once         sync.Once
}

type blockingUnlockTestTable struct {
	retryableUnlockTestTable
	started chan struct{}
	release chan struct{}
}

type generationSnapshotHookTxnHolder struct {
	activeTxnHolder
	calls         atomic.Int32
	firstCaptured chan struct{}
	releaseFirst  chan struct{}
	mu            sync.Mutex
	captureFree   bool
	recycled      *activeTxn
}

func (h *generationSnapshotHookTxnHolder) getActiveTxnWithGeneration(
	txnID []byte,
	create bool,
	remoteService string,
) (*activeTxn, uint64) {
	txn, generation := h.activeTxnHolder.getActiveTxnWithGeneration(
		txnID, create, remoteService)
	if txn != nil && h.calls.Add(1) == 1 {
		close(h.firstCaptured)
		<-h.releaseFirst
	}
	return txn, generation
}

func (h *generationSnapshotHookTxnHolder) freeActiveTxn(txn *activeTxn) {
	h.mu.Lock()
	if h.captureFree {
		h.captureFree = false
		txn.reset()
		h.recycled = txn
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	h.activeTxnHolder.freeActiveTxn(txn)
}

func (h *generationSnapshotHookTxnHolder) reuseCapturedTxn(
	txnID []byte,
	fsp *fixedSlicePool,
) *activeTxn {
	h.mu.Lock()
	txn := h.recycled
	h.recycled = nil
	h.mu.Unlock()
	if txn == nil {
		return nil
	}
	initActiveTxn(txn, txnID, string(txnID), fsp, "")
	return txn
}

func (h *generationSnapshotHookTxnHolder) releaseCapturedTxn() {
	h.mu.Lock()
	txn := h.recycled
	h.recycled = nil
	h.mu.Unlock()
	if txn != nil {
		h.activeTxnHolder.freeActiveTxn(txn)
	}
}

func (l *blockingUnlockTestTable) unlockWithContext(
	context.Context,
	*activeTxn,
	*cowSlice,
	timestamp.Timestamp,
	...pb.ExtraMutation,
) error {
	close(l.started)
	<-l.release
	return nil
}

func (c *doneObservedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.doneObserved) })
	return c.Context.Done()
}

func TestLockDoesNotAcquireAfterContextAlreadyCanceled(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			table := uint64(25790)
			rows := newTestRows(1)

			warmupTxn := []byte("warm-bind")
			_, err := s.Lock(context.Background(), table, rows, warmupTxn,
				newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, s.Unlock(context.Background(), warmupTxn,
				timestamp.Timestamp{}))

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			canceledTxn := []byte("already-canceled")
			_, lockErr := s.Lock(ctx, table, rows, canceledTxn,
				newTestRowExclusiveOptions())
			if lockErr == nil {
				require.NoError(t, s.Unlock(context.Background(), canceledTxn,
					timestamp.Timestamp{}))
			}
			require.ErrorIs(t, lockErr, context.Canceled)
			require.Nil(t, s.activeTxnHolder.getActiveTxn(canceledTxn, false, ""))
		})
}

func TestLockReturnsWhenCanceledDuringBindAllocationWait(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			group := uint32(0)
			table := uint64(257902)
			waitC := make(chan struct{})
			s.mu.Lock()
			s.mu.allocating[group] = map[uint64]chan struct{}{table: waitC}
			s.mu.Unlock()
			defer func() {
				s.mu.Lock()
				delete(s.mu.allocating[group], table)
				s.mu.Unlock()
				close(waitC)
			}()

			baseCtx, cancel := context.WithCancel(context.Background())
			ctx := &doneObservedContext{
				Context:      baseCtx,
				doneObserved: make(chan struct{}),
			}
			txnID := []byte("canceled-bind-wait")
			done := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, table, newTestRows(1), txnID,
					newTestRowExclusiveOptions())
				done <- err
			}()

			<-ctx.doneObserved
			s.checkCanMoveGroupTables()
			require.True(t, s.isStatus(pb.Status_ServiceLockWaiting),
				"drain request must close the admission gate immediately")
			s.mu.RLock()
			require.False(t, s.mu.drainSnapshotReady,
				"drain snapshot must wait for pre-gate admissions")
			s.mu.RUnlock()

			_, err := s.Lock(context.Background(), table+1, newTestRows(1),
				[]byte("post-drain-attempt"), newTestRowExclusiveOptions())
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNewTxnInCNRollingRestart))
			cancel()
			var lockErr error
			select {
			case lockErr = <-done:
			case <-time.After(time.Second):
				t.Fatal("Lock did not return after bind-allocation wait was canceled")
			}

			require.ErrorIs(t, lockErr, context.Canceled)
			require.Nil(t, s.activeTxnHolder.getActiveTxn(txnID, false, ""))
			s.mu.RLock()
			require.Zero(t, s.mu.lockAdmissions)
			require.True(t, s.mu.drainSnapshotReady)
			s.mu.RUnlock()
		})
}

func TestDrainPinsAsyncRemoteWaiterIntent(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"},
		func(_ *lockTableAllocator, services []*service) {
			owner := services[0]
			caller := services[1]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			table := uint64(257904)
			row := []byte{1}
			options := newTestRowExclusiveOptions()
			holderTxn := []byte("drain-holder")
			waiterTxn := []byte("drain-remote-waiter")
			_, err := owner.Lock(ctx, table, [][]byte{row}, holderTxn, options)
			require.NoError(t, err)

			lockDone := make(chan error, 1)
			go func() {
				_, err := caller.Lock(ctx, table, [][]byte{row}, waiterTxn, options)
				lockDone <- err
			}()
			waitWaiters(t, owner, table, row, 1)

			owner.checkCanMoveGroupTables()
			require.True(t, owner.isStatus(pb.Status_ServiceLockWaiting))
			require.True(t, owner.validGroupTable(0, table),
				"pending remote waiter intent must pin the table")

			require.NoError(t, owner.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			require.True(t, owner.validGroupTable(0, table),
				"table must remain pinned after the original holder unlocks")
			select {
			case err := <-lockDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("remote waiter did not acquire after holder unlock")
			}
			require.False(t, owner.isStatus(pb.Status_ServiceUnLockSucc),
				"a remote lock holder must keep the owner in drain-waiting")
			require.NoError(t, caller.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
			require.Eventually(t, func() bool {
				return owner.isStatus(pb.Status_ServiceUnLockSucc)
			}, time.Second, time.Millisecond,
				"owner must advertise restart only after the remote waiter releases")
		})
}

func TestCompletedTxnDoesNotLeaveDrainRef(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			table := uint64(257905)
			txnID := []byte("completed-before-drain")
			_, err := s.Lock(context.Background(), table, newTestRows(1), txnID,
				newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, s.Unlock(context.Background(), txnID, timestamp.Timestamp{}))

			s.mu.RLock()
			_, pinned := s.mu.lockTableRef[0][table]
			s.mu.RUnlock()
			require.False(t, pinned)

			s.checkCanMoveGroupTables()
			movable := s.topGroupTables()
			require.Len(t, movable, 1)
			require.Equal(t, table, movable[0].Table)
		})
}

func TestPostGateAdmissionsDoNotBlockDrainSnapshot(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			table := uint64(257906)
			txnID := []byte("pinned-active-txn")
			options := newTestRowExclusiveOptions()
			_, err := s.Lock(context.Background(), table, newTestRows(1), txnID, options)
			require.NoError(t, err)

			preDrain, admitted := s.beginLockAdmission(txnID, options, table, newTestRows(1))
			require.True(t, admitted)
			require.True(t, preDrain.preDrain)
			s.checkCanMoveGroupTables()

			for range 100 {
				postDrain, admitted := s.beginLockAdmission(txnID, options, table, newTestRows(1))
				require.True(t, admitted)
				require.False(t, postDrain.preDrain)
				s.endLockAdmission(postDrain)
			}
			s.mu.RLock()
			require.False(t, s.mu.drainSnapshotReady)
			require.Equal(t, uint64(1), s.mu.preDrainAdmissions)
			s.mu.RUnlock()

			s.endLockAdmission(preDrain)
			s.mu.RLock()
			require.True(t, s.mu.drainSnapshotReady)
			require.Zero(t, s.mu.preDrainAdmissions)
			s.mu.RUnlock()
			require.NoError(t, s.Unlock(context.Background(), txnID, timestamp.Timestamp{}))
		})
}

func TestLongLockWaitDoesNotRetainCompletedTxnRefs(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			options := newTestRowExclusiveOptions()
			waitTable := uint64(257910)
			row := []byte{1}
			holderTxn := []byte("long-wait-holder")
			waiterTxn := []byte("long-wait-waiter")

			_, err := s.Lock(ctx, waitTable, [][]byte{row}, holderTxn, options)
			require.NoError(t, err)
			waitDone := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, waitTable, [][]byte{row}, waiterTxn, options)
				waitDone <- err
			}()
			waitWaiters(t, s, waitTable, row, 1)

			for i := range 100 {
				table := uint64(258000 + i)
				txnID := []byte(fmt.Sprintf("completed-during-wait-%d", i))
				_, err := s.Lock(ctx, table, newTestRows(1), txnID, options)
				require.NoError(t, err)
				require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
				require.False(t, s.validGroupTable(0, table),
					"completed transaction ref must be released immediately")
			}
			s.mu.RLock()
			require.Len(t, s.mu.lockTableRef[0], 1)
			s.mu.RUnlock()

			require.NoError(t, s.Unlock(ctx, holderTxn, timestamp.Timestamp{}))
			require.NoError(t, <-waitDone)
			require.NoError(t, s.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
		})
}

func TestDrainWaitsForTxnCloseLinearization(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			table := uint64(257907)
			bind := pb.LockTable{
				Group: 0, Table: table, OriginTable: table,
				ServiceID: s.serviceID, Valid: true, Version: 1,
			}
			lt := &blockingUnlockTestTable{
				retryableUnlockTestTable: retryableUnlockTestTable{bind: bind},
				started:                  make(chan struct{}),
				release:                  make(chan struct{}),
			}
			s.tableGroups.set(0, table, lt)

			txnID := []byte("blocking-drain-close")
			txn := s.activeTxnHolder.getActiveTxn(txnID, true, "")
			txn.Lock()
			require.True(t, txn.lockTableBindTouched(bind))
			s.incRef(bind.Group, bind.Table)
			require.NoError(t, txn.lockAdded(bind.Group, bind, [][]byte{{1}}, pb.LockOptions{}, s.logger))
			txn.Unlock()
			s.checkCanMoveGroupTables()

			done := make(chan error, 1)
			go func() {
				done <- s.unlockWithContext(context.Background(), txnID, timestamp.Timestamp{})
			}()
			<-lt.started
			require.True(t, s.isStatus(pb.Status_ServiceLockWaiting))
			s.mu.RLock()
			require.Equal(t, uint64(1), s.mu.txnClosures)
			s.mu.RUnlock()

			close(lt.release)
			require.NoError(t, <-done)
			require.True(t, s.isStatus(pb.Status_ServiceUnLockSucc))
		})
}

func TestOrdinaryUnlockKeepsTxnGenerationUntilCleanupCompletes(t *testing.T) {
	runLockServiceTests(t, []string{"ordinary-close-generation"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			table := uint64(257912)
			bind := pb.LockTable{
				Group: 0, Table: table, OriginTable: table,
				ServiceID: s.serviceID, Valid: true, Version: 1,
			}
			lt := &blockingUnlockTestTable{
				retryableUnlockTestTable: retryableUnlockTestTable{bind: bind},
				started:                  make(chan struct{}),
				release:                  make(chan struct{}),
			}
			s.tableGroups.set(bind.Group, bind.Table, lt)

			txnID := []byte("ordinary-close-generation-txn")
			txn := s.activeTxnHolder.getActiveTxn(txnID, true, "")
			txn.Lock()
			require.True(t, txn.lockTableBindTouched(bind))
			s.incRef(bind.Group, bind.Table)
			require.NoError(t, txn.lockAdded(
				bind.Group,
				bind,
				[][]byte{{1}},
				pb.LockOptions{},
				s.logger,
			))
			txn.Unlock()

			done := make(chan error, 1)
			go func() {
				done <- s.Unlock(context.Background(), txnID, timestamp.Timestamp{})
			}()
			<-lt.started
			require.Same(t, txn, s.activeTxnHolder.getActiveTxn(txnID, true, ""),
				"cleanup must not publish a second activeTxn generation")

			close(lt.release)
			require.NoError(t, <-done)
			require.Nil(t, s.activeTxnHolder.getActiveTxn(txnID, false, ""))
		},
	)
}

func TestRetryableUnknownCommitCloseReleasesAllDrainRefs(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			txnID := []byte("retryable-drain-refs")
			txn := s.activeTxnHolder.getActiveTxn(txnID, true, "")
			tables := map[uint64]*retryableUnlockTestTable{
				257908: {bind: pb.LockTable{Group: 0, Table: 257908, ServiceID: s.serviceID, Valid: true}},
				257909: {bind: pb.LockTable{Group: 0, Table: 257909, ServiceID: s.serviceID, Valid: true}, failFirst: true},
			}

			txn.Lock()
			for table, lt := range tables {
				s.tableGroups.set(0, table, lt)
				require.True(t, txn.lockTableBindTouched(lt.bind))
				s.incRef(lt.bind.Group, lt.bind.Table)
				require.NoError(t, txn.lockAdded(0, lt.bind, [][]byte{{byte(table)}}, pb.LockOptions{}, s.logger))
			}
			txn.Unlock()

			err := s.unlockUnknownCommit(context.Background(), txnID, timestamp.Timestamp{})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NotNil(t, s.activeTxnHolder.getActiveTxn(txnID, false, ""))
			for table := range tables {
				require.True(t, s.validGroupTable(0, table))
			}

			require.NoError(t, s.unlockUnknownCommit(context.Background(), txnID, timestamp.Timestamp{}))
			for table := range tables {
				require.False(t, s.validGroupTable(0, table))
			}
		})
}

func TestLockReturnsWhenServiceReadinessWaitIsCanceled(t *testing.T) {
	started := make(chan struct{})
	var once sync.Once
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := s.Lock(ctx, 257903, newTestRows(1), []byte("readiness-wait"),
					newTestRowExclusiveOptions())
				done <- err
			}()
			<-started
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("Lock did not return after the service-readiness wait was canceled")
			}
		},
		WithWait(func(ctx context.Context) error {
			once.Do(func() { close(started) })
			<-ctx.Done()
			return ctx.Err()
		}))
}

type closeResultClient struct {
	Client
	err     error
	calls   int
	onClose func()
}

func (c *closeResultClient) Close() error {
	c.calls++
	if c.onClose != nil {
		c.onClose()
	}
	return c.err
}

type closeResultKeeper struct {
	LockTableKeeper
	err     error
	calls   int
	onClose func()
}

func (k *closeResultKeeper) Close() error {
	k.calls++
	if k.onClose != nil {
		k.onClose()
	}
	return k.err
}

type closeResultServer struct {
	Server
	err     error
	calls   int
	onClose func()
}

func (s *closeResultServer) Close() error {
	s.calls++
	if s.onClose != nil {
		s.onClose()
	}
	return s.err
}

func TestServiceCloseAttemptsAllCleanupAfterErrors(t *testing.T) {
	defer leaktest.AfterTest(t)()

	clientErr := errors.New("client close failed")
	keeperErr := errors.New("keeper close failed")
	serverErr := errors.New("server close failed")
	var closeOrder []string
	client := &closeResultClient{
		err: clientErr,
		onClose: func() {
			closeOrder = append(closeOrder, "client")
		},
	}
	keeper := &closeResultKeeper{
		err: keeperErr,
		onClose: func() {
			closeOrder = append(closeOrder, "keeper")
		},
	}
	server := &closeResultServer{
		err: serverErr,
		onClose: func() {
			closeOrder = append(closeOrder, "server")
		},
	}

	logger := getLogger("")
	fsp := newFixedSlicePool(32)
	holder := newMapBasedTxnHandler(
		"s1",
		logger,
		fsp,
		func(string) (bool, error) { return true, nil },
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{}, nil
		},
		func(pb.WaitTxn) (bool, error) { return true, nil },
	)
	detector := newDeadlockDetector(
		logger,
		func(context.Context, pb.WaitTxn, *waiters) (bool, error) {
			return false, nil
		},
		func(pb.WaitTxn, error) {},
	)
	events := newWaiterEvents(0, detector, holder, time.Second, nil, logger)
	fetchWhoWaitingListC := make(chan who, 1)
	fetchCanceled := false
	fetchWhoWaitingListC <- who{
		resp: acquireResponse(),
		cancel: func() {
			fetchCanceled = true
		},
	}
	s := &service{
		serviceID:            "s1",
		tableGroups:          &lockTableHolders{holders: map[uint32]*lockTableHolder{}},
		activeTxnHolder:      holder,
		deadlockDetector:     detector,
		events:               events,
		stopper:              stopper.NewStopper("test-service-close"),
		fetchWhoWaitingListC: fetchWhoWaitingListC,
	}
	s.remote.client = client
	s.remote.keeper = keeper
	s.remote.server = server

	err := s.Close()
	require.ErrorIs(t, err, clientErr)
	require.ErrorIs(t, err, keeperErr)
	require.ErrorIs(t, err, serverErr)
	require.Equal(t, 1, client.calls)
	require.Equal(t, 1, keeper.calls)
	require.Equal(t, 1, server.calls)
	require.Equal(t, []string{"server", "keeper", "client"}, closeOrder)

	detector.mu.Lock()
	require.True(t, detector.mu.closed)
	detector.mu.Unlock()
	_, eventsOpen := <-events.eventC
	require.False(t, eventsOpen)
	_, fetchOpen := <-s.fetchWhoWaitingListC
	require.False(t, fetchOpen)
	require.True(t, fetchCanceled)

	// Close is idempotent and preserves the first cleanup result for every
	// caller instead of re-running components or returning a transient nil.
	err = s.Close()
	require.ErrorIs(t, err, clientErr)
	require.ErrorIs(t, err, keeperErr)
	require.ErrorIs(t, err, serverErr)
	require.Equal(t, 1, client.calls)
	require.Equal(t, 1, keeper.calls)
	require.Equal(t, 1, server.calls)
}

func TestServiceCloseSealsCancelsAndJoinsOperationAdmission(t *testing.T) {
	runLockServiceTests(t, []string{"s1"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			serviceCtx, admitted := s.beginServiceOperation()
			require.True(t, admitted)
			require.NotNil(t, serviceCtx)

			closeDone := make(chan error, 1)
			go func() {
				closeDone <- s.Close()
			}()

			select {
			case <-serviceCtx.Done():
			case <-time.After(time.Second):
				t.Fatal("service close did not cancel an admitted operation")
			}
			select {
			case err := <-closeDone:
				t.Fatalf("service close returned before admitted operation: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			s.endServiceOperation()
			select {
			case err := <-closeDone:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Fatal("service close did not join after operation completion")
			}

			_, admitted = s.beginServiceOperation()
			require.False(t, admitted)
			require.False(t, s.beginLockTablePublication())
		})
}

func TestRowSharedHolderPromotionWaitsAndPublishesExclusiveMode(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"row-mode-promotion"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(26706)
			row := []byte("same-row")
			promotingTxn := []byte("promoting-shared-holder")
			otherSharedTxn := []byte("other-shared-holder")

			_, err := s.Lock(ctx, table, [][]byte{row}, promotingTxn, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s.Lock(ctx, table, [][]byte{row}, otherSharedTxn, newTestRowSharedOptions())
			require.NoError(t, err)

			promoted := make(chan error, 1)
			go func() {
				_, lockErr := s.Lock(
					ctx,
					table,
					[][]byte{row},
					promotingTxn,
					newTestRowExclusiveOptions(),
				)
				promoted <- lockErr
			}()

			require.Eventually(t, func() bool {
				txn := s.activeTxnHolder.getActiveTxn(promotingTxn, false, "")
				if txn == nil {
					return false
				}
				txn.RLock()
				defer txn.RUnlock()
				return len(txn.blockedWaiters) == 1
			}, time.Second, time.Millisecond)
			promotingActiveTxn := s.activeTxnHolder.getActiveTxn(promotingTxn, false, "")
			require.NotNil(t, promotingActiveTxn)
			promotingActiveTxn.RLock()
			require.Len(t, promotingActiveTxn.blockedWaiters, 1)
			require.Equal(t, [][]byte{otherSharedTxn},
				promotingActiveTxn.blockedWaiters[0].waitFor,
				"mode promotion must not publish a self-edge")
			promotingActiveTxn.RUnlock()

			lt := s.tableGroups.get(0, table).(*localLockTable)
			lt.mu.RLock()
			lock, ok := lt.mu.store.Get(row)
			require.True(t, ok)
			require.Equal(t, pb.LockMode_Shared, lock.GetLockMode())
			require.Equal(t, 2, lock.holders.size())
			lt.mu.RUnlock()
			select {
			case err := <-promoted:
				t.Fatalf("exclusive re-entry succeeded while another Shared holder remained: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			require.NoError(t, s.Unlock(ctx, otherSharedTxn, timestamp.Timestamp{}))
			select {
			case err := <-promoted:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatalf("Shared -> Exclusive promotion did not wake: %v", ctx.Err())
			}

			lt.mu.RLock()
			lock, ok = lt.mu.store.Get(row)
			require.True(t, ok)
			require.Equal(t, pb.LockMode_Exclusive, lock.GetLockMode())
			require.Equal(t, 1, lock.holders.size())
			require.True(t, lock.holders.contains(promotingTxn))
			lt.mu.RUnlock()

			probeTxn := []byte("shared-probe")
			probe := newTestRowSharedOptions()
			probe.Policy = pb.WaitPolicy_FastFail
			_, err = s.Lock(ctx, table, [][]byte{row}, probeTxn, probe)
			require.ErrorIs(t, err, ErrLockConflict)
			require.NoError(t, s.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
			require.NoError(t, s.Unlock(ctx, promotingTxn, timestamp.Timestamp{}))
		},
	)
}

func TestRangeSharedHolderPromotionUpdatesBothEndpoints(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"range-mode-promotion"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(26712)
			rangeRows := [][]byte{[]byte("range-a"), []byte("range-z")}
			promotingTxn := []byte("range-promoting-holder")
			otherSharedTxn := []byte("range-other-holder")
			_, err := s.Lock(ctx, table, rangeRows, promotingTxn, newTestRangeSharedOptions())
			require.NoError(t, err)
			_, err = s.Lock(ctx, table, rangeRows, otherSharedTxn, newTestRangeSharedOptions())
			require.NoError(t, err)

			promoted := make(chan error, 1)
			go func() {
				_, lockErr := s.Lock(
					ctx,
					table,
					rangeRows,
					promotingTxn,
					newTestRangeExclusiveOptions(),
				)
				promoted <- lockErr
			}()
			require.Eventually(t, func() bool {
				txn := s.activeTxnHolder.getActiveTxn(promotingTxn, false, "")
				if txn == nil {
					return false
				}
				txn.RLock()
				defer txn.RUnlock()
				return len(txn.blockedWaiters) > 0
			}, time.Second, time.Millisecond)

			require.NoError(t, s.Unlock(ctx, otherSharedTxn, timestamp.Timestamp{}))
			select {
			case err := <-promoted:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatalf("range Shared -> Exclusive promotion did not wake: %v", ctx.Err())
			}

			lt := s.tableGroups.get(0, table).(*localLockTable)
			lt.mu.RLock()
			for _, key := range rangeRows {
				lock, ok := lt.mu.store.Get(key)
				require.True(t, ok)
				require.Equal(t, pb.LockMode_Exclusive, lock.GetLockMode())
				require.Equal(t, 1, lock.holders.size())
				require.True(t, lock.holders.contains(promotingTxn))
			}
			lt.mu.RUnlock()

			probeTxn := []byte("range-shared-probe")
			probe := newTestRowSharedOptions()
			probe.Policy = pb.WaitPolicy_FastFail
			_, err = s.Lock(ctx, table, [][]byte{[]byte("range-m")}, probeTxn, probe)
			require.ErrorIs(t, err, ErrLockConflict)
			require.NoError(t, s.Unlock(ctx, probeTxn, timestamp.Timestamp{}))
			require.NoError(t, s.Unlock(ctx, promotingTxn, timestamp.Timestamp{}))
		},
	)
}

func TestWriterFairSharedRowWaitsBehindQueuedWriter(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"writer-fair-shared-row"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(28079)
			row := []byte("snapshot-gate")
			holder1 := []byte("reader-holder-1")
			holder2 := []byte("reader-holder-2")
			writerTxn := []byte("queued-writer")
			lateReaderTxn := []byte("late-reader")
			_, err := s.Lock(ctx, table, [][]byte{row}, holder1, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s.Lock(ctx, table, [][]byte{row}, holder2, newTestRowSharedOptions())
			require.NoError(t, err)

			writerDone := make(chan error, 1)
			go func() {
				_, lockErr := s.Lock(ctx, table, [][]byte{row}, writerTxn, newTestRowExclusiveOptions())
				writerDone <- lockErr
			}()
			waitWaiters(t, s, table, row, 1)

			fairReader := newTestRowSharedOptions()
			fairReader.WriterFair = true
			readerDone := make(chan error, 1)
			go func() {
				_, lockErr := s.Lock(ctx, table, [][]byte{row}, lateReaderTxn, fairReader)
				readerDone <- lockErr
			}()
			waitWaiters(t, s, table, row, 2)

			require.NoError(t, s.Unlock(ctx, holder1, timestamp.Timestamp{}))
			select {
			case lockErr := <-writerDone:
				t.Fatalf("writer acquired while a Shared holder remained: %v", lockErr)
			case <-time.After(20 * time.Millisecond):
			}
			require.NoError(t, s.Unlock(ctx, holder2, timestamp.Timestamp{}))
			select {
			case lockErr := <-writerDone:
				require.NoError(t, lockErr)
			case <-ctx.Done():
				t.Fatalf("writer did not acquire after readers released: %v", ctx.Err())
			}
			select {
			case lockErr := <-readerDone:
				t.Fatalf("late reader bypassed queued writer: %v", lockErr)
			case <-time.After(20 * time.Millisecond):
			}

			require.NoError(t, s.Unlock(ctx, writerTxn, timestamp.Timestamp{}))
			select {
			case lockErr := <-readerDone:
				require.NoError(t, lockErr)
			case <-ctx.Done():
				t.Fatalf("late reader did not acquire after writer released: %v", ctx.Err())
			}
			require.NoError(t, s.Unlock(ctx, lateReaderTxn, timestamp.Timestamp{}))
		},
	)
}

func TestProxyHandoffBookkeepingFailureLeavesSourceRetryable(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"proxy-handoff-owner"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(26707)
			row := []byte("handoff-row")
			sourceTxnID := []byte("proxy-source")
			replacementTxnID := []byte("proxy-replacement")
			_, err := s.Lock(
				ctx,
				table,
				[][]byte{row},
				sourceTxnID,
				newTestRowSharedOptions(),
			)
			require.NoError(t, err)
			sourceTxn := s.activeTxnHolder.getActiveTxn(sourceTxnID, false, "")
			require.NotNil(t, sourceTxn)
			sourceTxn.Lock()
			require.NoError(t, sourceTxn.lockHolders[0].tableKeys[table].append(
				[][]byte{row},
			))
			sourceTxn.Unlock()

			replacementTxn := s.activeTxnHolder.getActiveTxn(
				replacementTxnID,
				true,
				"",
			)
			replacementTxn.Lock()
			replacementTxn.beforeLockAdded = func([]byte, [][]byte) error {
				return ErrTxnNotFound
			}
			replacementTxn.Unlock()

			mutation := pb.ExtraMutation{Key: row, ReplaceTo: replacementTxnID}
			err = s.Unlock(ctx, sourceTxnID, timestamp.Timestamp{}, mutation)
			require.ErrorIs(t, err, ErrTxnNotFound)
			require.NotNil(t, s.activeTxnHolder.getActiveTxn(sourceTxnID, false, ""),
				"failed preflight must retain the source transaction")
			_, err = s.Lock(
				ctx,
				table,
				[][]byte{[]byte("late-source-row")},
				sourceTxnID,
				newTestRowSharedOptions(),
			)
			require.ErrorIs(t, err, ErrTxnNotFound,
				"a failed handoff must fence late locks on the retained source generation")

			lt := s.tableGroups.get(0, table).(*localLockTable)
			holder, ok, err := lt.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, sourceTxnID, holder.TxnID,
				"physical ownership must not move when replacement bookkeeping fails")

			replacementTxn.Lock()
			require.Empty(t, replacementTxn.lockHolders)
			replacementTxn.beforeLockAdded = nil
			replacementTxn.Unlock()

			require.NoError(t, s.Unlock(ctx, sourceTxnID, timestamp.Timestamp{}, mutation))
			holder, ok, err = lt.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, replacementTxnID, holder.TxnID)
			require.Nil(t, s.activeTxnHolder.getActiveTxn(sourceTxnID, false, ""))

			replacementTxn.RLock()
			recorded := replacementTxn.lockHolders[0].tableKeys[table].slice()
			replacementTxn.RUnlock()
			require.Equal(t, [][]byte{row}, recorded.all())
			recorded.unref()
			require.NoError(t, s.Unlock(ctx, replacementTxnID, timestamp.Timestamp{}))
		},
	)
}

func TestProxyHandoffClosedTableDoesNotRetainEmptyReplacement(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"proxy-handoff-closed-table"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(26717)
			row := []byte("closed-table-handoff-row")
			sourceTxnID := []byte("closed-table-source")
			replacementTxnID := []byte("closed-table-replacement")
			_, err := s.Lock(
				ctx,
				table,
				[][]byte{row},
				sourceTxnID,
				newTestRowSharedOptions(),
			)
			require.NoError(t, err)

			lt := s.tableGroups.get(0, table).(*localLockTable)
			lt.options.beforeHandoffCommit = func() {
				lt.options.beforeHandoffCommit = nil
				lt.close(closeReasonBindChanged)
			}
			require.NoError(t, s.Unlock(
				ctx,
				sourceTxnID,
				timestamp.Timestamp{},
				pb.ExtraMutation{Key: row, ReplaceTo: replacementTxnID},
			))
			require.Nil(t, s.activeTxnHolder.getActiveTxn(
				replacementTxnID,
				false,
				"",
			), "an aborted handoff must remove its unpublished replacement generation")
		},
	)
}

func TestProxyHandoffExistingReplacementRequiresLiveLedger(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"proxy-handoff-existing-replacement"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(26708)
			row := []byte("shared-handoff-row")
			sourceTxnID := []byte("shared-proxy-source")
			replacementTxnID := []byte("shared-proxy-replacement")
			_, err := s.Lock(ctx, table, [][]byte{row}, sourceTxnID, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s.Lock(ctx, table, [][]byte{row}, replacementTxnID, newTestRowSharedOptions())
			require.NoError(t, err)
			replacementTxn := s.activeTxnHolder.getActiveTxn(replacementTxnID, false, "")
			require.NotNil(t, replacementTxn)
			replacementTxn.Lock()
			replacementHolder := replacementTxn.lockHolders[0]
			staleLedger := replacementHolder.tableKeys[table]
			delete(replacementHolder.tableKeys, table)
			delete(replacementHolder.tableBinds, table)
			staleLedger.close()
			replacementTxn.Unlock()

			replacementTxn = s.activeTxnHolder.deleteActiveTxn(replacementTxnID)
			require.NotNil(t, replacementTxn)
			mutation := pb.ExtraMutation{Key: row, ReplaceTo: replacementTxnID}
			err = s.Unlock(ctx, sourceTxnID, timestamp.Timestamp{}, mutation)
			require.ErrorIs(t, err, ErrTxnNotFound)
			require.NotNil(t, s.activeTxnHolder.getActiveTxn(sourceTxnID, false, ""),
				"a stale replacement must leave the source retryable")

			lt := s.tableGroups.get(0, table).(*localLockTable)
			lt.mu.RLock()
			lock, ok := lt.mu.store.Get(row)
			require.True(t, ok)
			require.True(t, lock.holders.contains(sourceTxnID))
			require.True(t, lock.holders.contains(replacementTxnID))
			lt.mu.RUnlock()

			require.True(t, s.activeTxnHolder.restoreActiveTxn(replacementTxn))
			replacementTxn.Lock()
			replacementTxn.closing.Store(true)
			replacementTxn.Unlock()
			err = s.Unlock(ctx, sourceTxnID, timestamp.Timestamp{}, mutation)
			require.ErrorIs(t, err, ErrTxnNotFound,
				"handoff must not publish ownership into a closing replacement")
			lt.mu.RLock()
			lock, ok = lt.mu.store.Get(row)
			require.True(t, ok)
			require.True(t, lock.holders.contains(sourceTxnID))
			require.True(t, lock.holders.contains(replacementTxnID))
			lt.mu.RUnlock()
			replacementTxn.Lock()
			replacementTxn.closing.Store(false)
			replacementTxn.Unlock()
			require.NoError(t, s.Unlock(ctx, sourceTxnID, timestamp.Timestamp{}, mutation))
			lt.mu.RLock()
			lock, ok = lt.mu.store.Get(row)
			require.True(t, ok)
			require.Equal(t, 1, lock.holders.size())
			require.True(t, lock.holders.contains(replacementTxnID))
			lt.mu.RUnlock()

			replacementTxn.RLock()
			recorded := replacementTxn.lockHolders[0].tableKeys[table].slice()
			replacementTxn.RUnlock()
			require.Equal(t, [][]byte{row}, recorded.all(),
				"an existing replacement holder must repair its ledger exactly once")
			recorded.unref()
			require.NoError(t, s.Unlock(ctx, replacementTxnID, timestamp.Timestamp{}))
		},
	)
}

func TestProxyHandoffAllowsClosingReplacementWithPendingTableCleanup(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"proxy-handoff-closing-replacement"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(26713)
			row := []byte("closing-replacement-row")
			sourceTxnID := []byte("closing-replacement-source")
			replacementTxnID := []byte("closing-replacement-target")
			_, err := s.Lock(ctx, table, [][]byte{row}, sourceTxnID, newTestRowSharedOptions())
			require.NoError(t, err)
			_, err = s.Lock(ctx, table, [][]byte{row}, replacementTxnID, newTestRowSharedOptions())
			require.NoError(t, err)

			replacementTxn := s.activeTxnHolder.getActiveTxn(replacementTxnID, false, "")
			require.NotNil(t, replacementTxn)
			replacementTxn.Lock()
			replacementTxn.closing.Store(true)
			require.NotNil(t, replacementTxn.lockHolders[0].tableKeys[table],
				"the closing replacement must still have a pending cleanup route")
			replacementTxn.Unlock()

			require.NoError(t, s.Unlock(
				ctx,
				sourceTxnID,
				timestamp.Timestamp{},
				pb.ExtraMutation{Key: row, ReplaceTo: replacementTxnID},
			))
			lt := s.tableGroups.get(0, table).(*localLockTable)
			lt.mu.RLock()
			lock, ok := lt.mu.store.Get(row)
			require.True(t, ok)
			require.Equal(t, 1, lock.holders.size())
			require.True(t, lock.holders.contains(replacementTxnID))
			lt.mu.RUnlock()

			require.NoError(t, s.Unlock(ctx, replacementTxnID, timestamp.Timestamp{}))
			lt.mu.RLock()
			_, ok = lt.mu.store.Get(row)
			lt.mu.RUnlock()
			require.False(t, ok,
				"the replacement's pending table cleanup must release the transferred holder")
		},
	)
}

func TestProxyHandoffRejectsSelfReplacement(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"proxy-handoff-self"},
		func(_ *lockTableAllocator, services []*service) {
			s := services[0]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			const table = uint64(26709)
			row := []byte("self-handoff-row")
			txnID := []byte("self-handoff-txn")
			_, err := s.Lock(ctx, table, [][]byte{row}, txnID, newTestRowSharedOptions())
			require.NoError(t, err)

			err = s.Unlock(ctx, txnID, timestamp.Timestamp{}, pb.ExtraMutation{
				Key:       row,
				ReplaceTo: txnID,
			})
			require.Error(t, err)
			require.Contains(t, err.Error(), "cannot replace a transaction with itself")
			require.NotNil(t, s.activeTxnHolder.getActiveTxn(txnID, false, ""))

			lt := s.tableGroups.get(0, table).(*localLockTable)
			holder, ok, err := lt.getLockHolder(ctx, row)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, txnID, holder.TxnID)
			require.NoError(t, s.Unlock(ctx, txnID, timestamp.Timestamp{}))
		},
	)
}

func TestTxnClosureAdmissionOrdersHandoffsAndKeepsUnrelatedConcurrency(t *testing.T) {
	s := &service{}
	source := []byte("handoff-source-a")
	replacement := []byte("handoff-replacement-b")
	forward := []pb.ExtraMutation{{ReplaceTo: replacement}}
	reverse := []pb.ExtraMutation{{ReplaceTo: source}}
	release, err := s.acquireTxnClosureAdmission(context.Background(), source, forward)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	secondRelease, err := s.acquireTxnClosureAdmission(ctx, replacement, reverse)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, secondRelease.service)
	ordinaryRelease, err := s.acquireTxnClosureAdmission(ctx, source, nil)
	require.ErrorIs(t, err, context.Canceled,
		"an ordinary close must serialize with a handoff for the same source")
	require.Nil(t, ordinaryRelease.service)

	// A disjoint handoff must not wait behind this pair even when both IDs hash
	// to the same registration shards. Shards protect only map operations; the
	// long-lived tokens are exact per-transaction entries.
	findCollision := func(targetShard int, prefix string) []byte {
		for idx := 0; ; idx++ {
			candidate := []byte(fmt.Sprintf("%s-%d", prefix, idx))
			if txnClosureAdmissionShardIndex(candidate) == targetShard &&
				string(candidate) != string(source) &&
				string(candidate) != string(replacement) {
				return candidate
			}
		}
	}
	disjointSource := findCollision(txnClosureAdmissionShardIndex(source), "disjoint-source")
	disjointReplacement := findCollision(txnClosureAdmissionShardIndex(replacement), "disjoint-replacement")
	disjointCtx, disjointCancel := context.WithTimeout(context.Background(), time.Second)
	defer disjointCancel()
	disjointRelease, err := s.acquireTxnClosureAdmission(
		disjointCtx,
		disjointSource,
		[]pb.ExtraMutation{{ReplaceTo: disjointReplacement}},
	)
	require.NoError(t, err)
	disjointRelease.release()

	release.release()
	secondRelease, err = s.acquireTxnClosureAdmission(context.Background(), replacement, reverse)
	require.NoError(t, err)
	secondRelease.release()
	for idx := range s.txnClosureAdmissions {
		shard := &s.txnClosureAdmissions[idx]
		shard.Lock()
		require.Empty(t, shard.entries,
			"closure admission entries must not grow after success or cancellation")
		shard.Unlock()
	}
}

func TestTxnClosureAdmissionSingleSourceFastPathDoesNotAllocate(t *testing.T) {
	s := &service{}
	ctx := context.Background()
	txnID := []byte("single-source-close")

	allocations := testing.AllocsPerRun(1000, func() {
		guard, err := s.acquireTxnClosureAdmission(ctx, txnID, nil)
		require.NoError(t, err)
		guard.release()
	})
	require.Zero(t, allocations)
}

func TestLockSynchronousTxnClosureRejectsPublishedOrMutatingGeneration(t *testing.T) {
	logger := getLogger("")
	holder := newMapBasedTxnHandler(
		"s1",
		logger,
		newFixedSlicePool(32),
		func(string) (bool, error) { return true, nil },
		func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
			return pb.CannotCommitResponse{}, nil
		},
		func(pb.WaitTxn) (bool, error) { return true, nil },
	)
	defer holder.close()
	s := &service{activeTxnHolder: holder}

	synchronousID := []byte("synchronous-close")
	synchronousTxn := holder.getActiveTxn(synchronousID, true, "")
	locked, generation, state := s.lockSynchronousTxnClosure(synchronousID, nil)
	require.Equal(t, synchronousTxnClosureLocked, state)
	require.Same(t, synchronousTxn, locked)
	require.Equal(t, synchronousTxn.generation, generation)
	locked.Unlock()

	locked, generation, state = s.lockSynchronousTxnClosure(
		synchronousID,
		[]pb.ExtraMutation{{Key: []byte("row")}},
	)
	require.Equal(t, synchronousTxnClosureFallback, state)
	require.Nil(t, locked)
	require.Zero(t, generation)

	publishedID := []byte("published-close")
	publishedTxn := holder.getActiveTxn(publishedID, true, "")
	publishedTxn.Lock()
	_, finishLockOp := publishedTxn.beginLockOpLocked(context.Background())
	publishedTxn.Unlock()
	defer finishLockOp()

	locked, generation, state = s.lockSynchronousTxnClosure(publishedID, nil)
	require.Equal(t, synchronousTxnClosureFallback, state)
	require.Nil(t, locked)
	require.Zero(t, generation)

	locked, generation, state = s.lockSynchronousTxnClosure([]byte("absent-close"), nil)
	require.Equal(t, synchronousTxnClosureFallback, state)
	require.Nil(t, locked)
	require.Zero(t, generation)
}

func TestDelayedOrdinaryUnlockDoesNotCloseReusedSameIDGeneration(t *testing.T) {
	reuse.RunReuseTests(func() {
		logger := getLogger("")
		fsp := newFixedSlicePool(32)
		baseHolder := newMapBasedTxnHandler(
			"same-id-unlock-generation",
			logger,
			fsp,
			func(string) (bool, error) { return true, nil },
			func([]pb.OrphanTxn) (pb.CannotCommitResponse, error) {
				return pb.CannotCommitResponse{}, nil
			},
			func(pb.WaitTxn) (bool, error) { return true, nil },
		)
		defer baseHolder.close()
		s := &service{
			activeTxnHolder:  baseHolder,
			fsp:              fsp,
			deadlockDetector: &detector{},
			logger:           logger,
		}

		func() {
			txnID := []byte("same-id-reused-txn")
			oldTxn := baseHolder.getActiveTxn(txnID, true, "")
			oldGeneration := oldTxn.generation

			hooked := &generationSnapshotHookTxnHolder{
				activeTxnHolder: baseHolder,
				firstCaptured:   make(chan struct{}),
				releaseFirst:    make(chan struct{}),
				captureFree:     true,
			}
			s.activeTxnHolder = hooked
			var releaseOnce sync.Once
			defer hooked.releaseCapturedTxn()

			delayed := make(chan error, 1)
			go func() {
				delayed <- s.Unlock(
					context.Background(), txnID, timestamp.Timestamp{})
			}()
			delayedJoined := false
			defer func() {
				releaseOnce.Do(func() { close(hooked.releaseFirst) })
				if !delayedJoined {
					<-delayed
				}
			}()
			<-hooked.firstCaptured

			// A second ordinary close wins the old generation while the delayed
			// close retains its pointer plus generation snapshot.
			require.NoError(t, s.Unlock(
				context.Background(), txnID, timestamp.Timestamp{}))
			require.Nil(t, baseHolder.getActiveTxn(txnID, false, ""))

			// Force the holder's pool boundary to reset and reinitialize the exact
			// object retained by the delayed close, then publish the new same-ID
			// generation. This remains deterministic under the race detector.
			reused := hooked.reuseCapturedTxn(txnID, s.fsp)
			require.Same(t, oldTxn, reused)
			require.Greater(t, reused.generation, oldGeneration)
			require.True(t, baseHolder.restoreActiveTxn(reused))

			releaseOnce.Do(func() { close(hooked.releaseFirst) })
			delayedErr := <-delayed
			delayedJoined = true
			require.NoError(t, delayedErr)

			current, generation := baseHolder.getActiveTxnWithGeneration(
				txnID, false, "")
			require.Same(t, reused, current)
			require.Equal(t, reused.generation, generation)
			reused.Lock()
			require.False(t, reused.closing.Load(),
				"the delayed old close must not fence the new generation")
			reused.Unlock()
			require.NoError(t, s.Unlock(
				context.Background(), txnID, timestamp.Timestamp{}))
			require.Nil(t, baseHolder.getActiveTxn(txnID, false, ""))
		}()
	})
}

func BenchmarkTxnClosureAdmissionSingleSource(b *testing.B) {
	s := &service{}
	ctx := context.Background()
	txnID := []byte("single-source-close")

	b.ReportAllocs()
	for b.Loop() {
		guard, err := s.acquireTxnClosureAdmission(ctx, txnID, nil)
		if err != nil {
			b.Fatal(err)
		}
		guard.release()
	}
}

func checkLocalWaitersStatus(
	lt *localLockTable,
	key []byte,
	status []waiterStatus) bool {
	lt.mu.Lock()
	defer lt.mu.Unlock()

	lock, ok := lt.mu.store.Get(key)
	if !ok {
		panic("missing lock")
	}

	if lock.waiters.size() != len(status) {
		return false
	}

	i := 0
	statusCheckOK := true
	lock.waiters.iter(func(w *waiter) bool {
		if statusCheckOK {
			statusCheckOK = w.getStatus() == status[i]
		}
		i++
		return true
	})
	return statusCheckOK
}
