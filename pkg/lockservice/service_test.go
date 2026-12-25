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
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"os"
	"slices"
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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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
					require.True(t, res.NewLockAdd)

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
					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
						f(txn3)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
						f(txn3)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
						f(txn3)
					}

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
					s.deadlockDetector.edgeService = unknownWaitEdges{s.deadlockDetector.edgeService}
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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
						f(txn3)
						f(txn4)
					}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
						f(txn3)
					}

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

func TestRemoteDeadlockVictimLifetime(t *testing.T) {
	runLockServiceTestsWithLevel(t, zapcore.InfoLevel, []string{"s1", "s2", "s3"}, 10*time.Second,
		func(_ *lockTableAllocator, services []*service) {
			first, sender, owner := services[0], services[1], services[2]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			victim := []byte("t1")
			_, err := owner.Lock(ctx, 0, [][]byte{{1}}, victim, pb.LockOptions{
				Granularity: pb.Granularity_Row, Mode: pb.LockMode_Exclusive, Policy: pb.WaitPolicy_Wait,
			})
			require.NoError(t, err)
			require.Nil(t, sender.activeTxnHolder.getActiveTxn(victim, false, ""))

			// Model t2 -> t3 -> t1 -> t2. The highest-ranked txn, t1, waits
			// on the third service and will never close on the second.
			d := sender.deadlockDetector
			d.waitTxnsFetchFunc = func(_ context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
				switch string(txn.TxnID) {
				case "t3":
					return w.add(pb.WaitTxn{TxnID: victim}, owner.serviceID), nil
				case "t1":
					return w.add(pb.WaitTxn{TxnID: []byte("t2")}, first.serviceID), nil
				}
				return true, nil
			}
			require.NoError(t, d.check([]byte("t2"), pb.WaitTxn{TxnID: []byte("t3"), WaiterAddress: sender.serviceID}))
			require.Eventually(t, func() bool {
				d.mu.Lock()
				defer d.mu.Unlock()
				return len(d.mu.activeCheckTxn) == 0
			}, 5*time.Second, time.Millisecond)

			_, retained := d.ignoreTxns.Load(string(victim))
			require.False(t, retained, "sender cannot clean up a remote-only victim")
			_, retained = owner.deadlockDetector.ignoreTxns.Load(string(victim))
			require.True(t, retained, "suppress the victim while its local txn is live")
			require.NoError(t, owner.Unlock(ctx, victim, timestamp.Timestamp{}))
			_, retained = owner.deadlockDetector.ignoreTxns.Load(string(victim))
			require.False(t, retained)
			sender.abortDeadlockTxn(pb.WaitTxn{TxnID: victim, WaiterAddress: owner.serviceID}, ErrDeadLockDetected)
			_, retained = owner.deadlockDetector.ignoreTxns.Load(string(victim))
			require.False(t, retained, "late abort must not recreate a closed entry")
		}, nil)
}

// A remote victim is suppressed on the service holding its locks. Only the
// final table-scoped unlock may retire that service's suppression entry.
func TestRemoteDeadlockVictimTableUnlock(t *testing.T) {
	runLockServiceTestsWithLevel(t, zapcore.InfoLevel, []string{"s1", "s2", "s3"}, 10*time.Second,
		func(_ *lockTableAllocator, services []*service) {
			origin, sender, owner := services[0], services[1], services[2]
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			victim := []byte("remote-victim")
			rows := [][]byte{{1}}
			opts := newTestRowExclusiveOptions()
			// Bind both tables on the owner before the origin requests them.
			for _, table := range []uint64{1, 2} {
				_, err := owner.getLockTableWithCreate(ctx, 0, table, rows, opts.Sharding)
				require.NoError(t, err)
				_, err = origin.Lock(ctx, table, rows, victim, opts)
				require.NoError(t, err)
			}
			abort := func() {
				t.Helper()
				ok, err := sender.abortRemoteDeadlockTxn(pb.WaitTxn{TxnID: victim, WaiterAddress: owner.serviceID})
				require.NoError(t, err)
				require.True(t, ok)
			}
			suppressed := func() bool {
				_, ok := owner.deadlockDetector.ignoreTxns.Load(string(victim))
				return ok
			}
			abort()
			require.True(t, suppressed())

			// Model a delivered unlock whose acknowledgement was lost. The
			// origin will replay it along with the remaining table on rollback.
			remote := origin.tableGroups.get(0, 1).(*remoteLockTable)
			txn := origin.activeTxnHolder.getActiveTxn(victim, false, "")
			require.NotNil(t, txn)
			txn.Lock()
			err := remote.doUnlock(ctx, txn, timestamp.Timestamp{})
			txn.Unlock()
			require.NoError(t, err)
			held := owner.activeTxnHolder.getActiveTxn(victim, false, "")
			require.NotNil(t, held)
			held.RLock()
			remaining := held.lockTableBindsLocked()
			held.RUnlock()
			require.Len(t, remaining, 1)
			require.Equal(t, uint64(2), remaining[0].Table)
			require.True(t, suppressed(), "the second table is still held")
			require.NoError(t, origin.Unlock(ctx, victim, timestamp.Timestamp{}))
			require.Nil(t, owner.activeTxnHolder.getActiveTxn(victim, false, ""))
			require.False(t, suppressed(), "last remote unlock must clear suppression")
			abort()
			require.False(t, suppressed(), "late abort must not recreate suppression")
		}, nil)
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
			txn := l1.activeTxnHolder.getActiveTxn(txnID, false, "")
			txn.Lock()
			txn.lockHolders[0].tableBindIntents[0] = lockTableIntent{bind: bind, table: &remoteLockTable{
				bind: bind, client: client, logger: l1.logger,
			}}
			txn.Unlock()

			unlockCtx, unlockCancel := context.WithTimeout(context.Background(), time.Millisecond*50)
			defer unlockCancel()
			err = l1.UnlockWithContext(unlockCtx, txnID, timestamp.Timestamp{})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NotNil(t, l1.activeTxnHolder.getActiveTxn(txnID, false, ""))

			txn.Lock()
			txn.lockHolders[0].tableBindIntents[0] = lockTableIntent{bind: bind, table: localTable}
			txn.Unlock()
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

			_, err = l2.Lock(
				ctx,
				1,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.NoError(t, err)

			// should lock failed
			_, err = l2.Lock(
				ctx,
				0,
				[][]byte{{1}},
				[]byte("txn2"),
				option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))

			// retry lock should be succ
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
		nil,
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
		nil,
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
		nil,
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
		nil,
	)
}

func TestIssue3288(t *testing.T) {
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
		nil,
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
		nil,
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
		nil,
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
			// Simulate loss of source transaction state without an Unlock
			// request reaching the owner.
			txn := l1.activeTxnHolder.deleteActiveTxn([]byte("txn2"))
			require.NotNil(t, txn)
			txn.Lock()
			reuse.Free(txn, nil)
			txn.Unlock()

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
		nil,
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
			l.cfg.TxnIterFunc = func(f func([]byte) bool) {
				f([]byte("txn1"))
			}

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

func TestRestartInRollingRestartCN(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			alloc.setRestartService("s1")
			require.Equal(t, true, alloc.canRestartService("s1"))
		},
	)
}

func TestUnlockInRollingRestartCN(t *testing.T) {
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

			err = l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			alloc.setRestartService("s1")
			for {
				if l.isStatus(pb.Status_ServiceCanRestart) {
					break
				}
				select {
				case <-ctx.Done():
					require.Equal(t, false, true)
					return
				default:
				}
			}
		},
	)
}

func TestReLockInRollingRestartCN(t *testing.T) {
	runLockServiceTests(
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
	runLockServiceTests(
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

			for {
				if l.isStatus(pb.Status_ServiceCanRestart) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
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
			require.Equal(t, true, l.isStatus(pb.Status_ServiceLockWaiting))

			err = l.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			for {
				if l.isStatus(pb.Status_ServiceCanRestart) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
			require.Equal(t, true, l.isStatus(pb.Status_ServiceCanRestart))
			require.Equal(t, true, alloc.canRestartService("s1"))
		},
	)
}

func TestRemoteLockFailedInRollingRestartCN(t *testing.T) {
	runLockServiceTests(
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
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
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
	runLockServiceTests(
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
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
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
	runLockServiceTestsWithLevel(
		t,
		zapcore.DebugLevel,
		[]string{"s1"},
		time.Hour,
		func(alloc *lockTableAllocator, s []*service) {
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
			alloc.mu.Lock()
			alloc.mu.services = make(map[string]*serviceBinds)
			alloc.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
			alloc.version++
			restartedVersion := alloc.version
			alloc.mu.Unlock()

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
		nil,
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
			lastVersion := l1.allocatorStateSnapshot().version

			removed := l1.observeAllocatorVersion("compat-test", 0)
			require.Zero(t, removed)
			require.Equal(t, lastVersion, l1.allocatorStateSnapshot().version)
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

			l1.lastAllocatorState.Store(&allocatorState{id: l1.allocatorStateSnapshot().id})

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
		time.Second,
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
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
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

			l1.lastAllocatorState.Store(&allocatorState{id: oldAllocatorID, version: staleBind.Version})

			alloc.mu.Lock()
			alloc.mu.services = make(map[string]*serviceBinds)
			alloc.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
			alloc.allocatorID = "restarted-allocator-with-lower-version"
			alloc.version = staleBind.Version - 1
			restartedVersion := alloc.version
			restartedAllocatorID := alloc.allocatorID
			alloc.mu.Unlock()

			_, err = l1.getLockTableWithCreate(context.Background(), 0, freshTable, newTestRows(2), pb.Sharding_None)
			require.NoError(t, err)
			require.Nil(t, l1.tableGroups.get(0, staleTable))
			require.Equal(t, restartedVersion, l1.allocatorStateSnapshot().version)
			require.Equal(t, restartedAllocatorID, l1.allocatorStateSnapshot().id)
			freshBind := l1.tableGroups.get(0, freshTable).getBind()
			require.Equal(t, restartedVersion, freshBind.Version)
			require.Equal(t, restartedAllocatorID, freshBind.AllocatorID)
		},
	)
}

func TestKeepaliveEpochPurgeKeepsGroupMovePop(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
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

			alloc.mu.Lock()
			alloc.version++
			restartedVersion := alloc.version
			alloc.mu.Unlock()

			l1.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)

			require.Nil(t, l1.topGroupTables())
			require.Nil(t, l1.tableGroups.get(0, table))
			require.Equal(t, restartedVersion, l1.allocatorStateSnapshot().version)
		},
	)
}

func TestKeepaliveOKFalseWithNewAllocatorVersionPurgesStaleBinds(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(
		t,
		[]string{"s1"},
		time.Second*10,
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			alloc.mu.Lock()
			oldVersion := alloc.version
			oldAllocatorID := alloc.allocatorID
			alloc.mu.Unlock()

			l1.lastAllocatorState.Store(&allocatorState{id: oldAllocatorID, version: oldVersion})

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
					time.Second,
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

			alloc.mu.Lock()
			alloc.mu.services = make(map[string]*serviceBinds)
			alloc.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
			alloc.allocatorID = "restarted-allocator-for-keepalive"
			alloc.version++
			restartedAllocatorID := alloc.allocatorID
			restartedVersion := alloc.version
			alloc.mu.Unlock()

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
		})
}

func TestKeepaliveOKFalseFencesActiveTxn(t *testing.T) {
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
			l1 := s[0]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()

			table := uint64(21511)
			txnID := newTestTxnID(1)
			option := newTestRowExclusiveOptions()
			_, err := l1.Lock(ctx, table, newTestRows(1), txnID, option)
			require.NoError(t, err)
			require.NotNil(t, l1.tableGroups.get(0, table))

			alloc.mu.Lock()
			alloc.mu.services = make(map[string]*serviceBinds)
			alloc.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
			alloc.allocatorID = "restarted-allocator-for-ok-false-fence"
			alloc.version++
			alloc.mu.Unlock()
			require.False(t, alloc.KeepLockTableBind(l1.serviceID))

			l1.remote.keeper.(*lockTableKeeper).doKeepLockTableBind(ctx)
			require.Nil(t, l1.tableGroups.get(0, table))

			txn := l1.activeTxnHolder.getActiveTxn(txnID, false, "")
			require.NotNil(t, txn)
			txn.Lock()
			require.True(t, txn.isFenced())
			txn.Unlock()

			_, err = l1.Lock(ctx, table, newTestRows(2), txnID, option)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.NoError(t, l1.Unlock(ctx, txnID, timestamp.Timestamp{}))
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

			l1.lastAllocatorState.Store(&oldAllocator)

			requestAllocator := l1.allocatorStateSnapshot()
			_, accepted := l1.observeAllocatorStateWithHoldersFromSnapshot(
				"accept-new-allocator-test",
				newAllocator,
				allocatorState{},
				false,
				l1.tableGroups)
			require.True(t, accepted)
			require.Equal(t, newAllocator.id, l1.allocatorStateSnapshot().id)
			require.Equal(t, newAllocator.version, l1.allocatorStateSnapshot().version)

			_, accepted = l1.observeAllocatorStateWithHoldersFromSnapshot(
				"reject-stale-get-bind-test",
				oldAllocator,
				requestAllocator,
				true,
				l1.tableGroups)
			require.False(t, accepted)
			require.Equal(t, newAllocator.id, l1.allocatorStateSnapshot().id)
			require.Equal(t, newAllocator.version, l1.allocatorStateSnapshot().version)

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

			l1.lastAllocatorState.Store(&oldAllocator)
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
			require.Equal(t, newAllocator.id, l1.allocatorStateSnapshot().id)
			require.Equal(t, newAllocator.version, l1.allocatorStateSnapshot().version)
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

			l1.lastAllocatorState.Store(&allocator)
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

			// A coordinator may have refreshed its own older route while
			// the mirror already holds the next version in the same epoch.
			err = l1.handleBindChangedFromAllocator("forward-lock", freshBind, delayedBind, allocator, requestAllocator)
			require.ErrorIs(t, err, ErrLockTableBindChanged)
			require.Equal(t, freshBind, l1.tableGroups.get(0, table).getBind())
			require.Equal(t, allocator.id, l1.allocatorStateSnapshot().id)
			require.Equal(t, allocator.version, l1.allocatorStateSnapshot().version)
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
			svc.lastAllocatorState.Store(&newAllocator)
			svc.addSupersededAllocatorIDLocked(oldAllocator.id)
			svc.allocatorVersionMu.Unlock()

			latest, err := svc.GetLatestLockTableBind(oldBind)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.Equal(t, pb.LockTable{}, latest)
			require.Equal(t, newAllocator.id, svc.allocatorStateSnapshot().id)
			require.Equal(t, newAllocator.version, svc.allocatorStateSnapshot().version)
		},
	)
}

func TestAllocatorObserverBoundsSupersededAllocatorIDs(t *testing.T) {
	// This observer invariant has no RPC dependency. A live keeper would also
	// publish real allocator epochs while the test injects its own sequence.
	logger := getLogger("")
	svc := &service{serviceID: "s1", logger: logger}
	svc.tableGroups = &lockTableHolders{
		service: svc.serviceID,
		logger:  logger,
		holders: map[uint32]*lockTableHolder{},
	}
	t.Cleanup(func() {
		svc.tableGroups.removeWithFilter(func(uint64, lockTable) bool { return true }, closeReasonBindChanged)
	})
	currentBind := pb.LockTable{
		Group:       0,
		Table:       21513,
		OriginTable: 21513,
		ServiceID:   "s2",
		Version:     1000,
		Valid:       true,
		AllocatorID: "allocator-0",
	}
	svc.tableGroups.set(currentBind.Group, currentBind.Table, newRemoteLockTable(
		svc.serviceID, time.Second, currentBind, nil, svc.handleBindChanged, logger,
	))
	svc.lastAllocatorState.Store(&allocatorState{id: currentBind.AllocatorID, version: currentBind.Version})

	var previous allocatorState
	for i := 1; i <= maxSupersededAllocatorIDs+3; i++ {
		previous = svc.allocatorStateSnapshot()
		next := allocatorState{
			id:      fmt.Sprintf("allocator-%d", i),
			version: currentBind.Version + uint64(i),
		}
		removed, accepted := svc.observeAllocatorStateWithHoldersFromSnapshot(
			"allocator-restart-sequence-test", next, allocatorState{}, false, svc.tableGroups,
		)
		require.True(t, accepted)
		if i == 1 {
			require.Equal(t, 1, removed, "the first new epoch must purge the stale real holder entry")
		} else {
			require.Zero(t, removed)
		}
		require.Nil(t, svc.tableGroups.get(currentBind.Group, currentBind.Table))
		require.Equal(t, next, svc.allocatorStateSnapshot())
		wantSize := min(i, maxSupersededAllocatorIDs)
		require.Len(t, svc.supersededAllocatorIDs, wantSize)
		require.Len(t, svc.supersededAllocatorIDOrder, wantSize)
		for offset, id := range svc.supersededAllocatorIDOrder {
			require.Equal(t, fmt.Sprintf("allocator-%d", i-wantSize+offset), id, "evict oldest IDs first")
			require.Contains(t, svc.supersededAllocatorIDs, id, "map and FIFO must retain exactly the same IDs")
		}
		require.NotContains(t, svc.supersededAllocatorIDs, next.id)
	}

	current := svc.allocatorStateSnapshot()
	removed, accepted := svc.observeAllocatorStateWithHoldersFromSnapshot(
		"allocator-restart-superseded-test", previous, current, true, svc.tableGroups,
	)
	require.False(t, accepted)
	require.Zero(t, removed)
	require.Equal(t, current, svc.allocatorStateSnapshot(), "a recent superseded reply cannot replace the current epoch")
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
					time.Second,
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
	runLockServiceTests(
		t,
		[]string{"s1"},
		func(alloc *lockTableAllocator, s []*service) {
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

			alloc.mu.Lock()
			alloc.mu.services = make(map[string]*serviceBinds)
			alloc.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
			alloc.version++
			restartedVersion := alloc.version
			alloc.mu.Unlock()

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
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound), err)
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
	runLockServiceTests(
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
	runLockServiceTests(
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
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
			require.Equal(t, true, l1.isStatus(pb.Status_ServiceLockWaiting))

			err = l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			for {
				if !alloc.validLockTable(0, 0) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
			require.False(t, alloc.validLockTable(0, 0))
		},
	)
}

func TestMoveTableLockSuccInRollingRestartCN(t *testing.T) {
	runLockServiceTests(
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
			for {
				if l1.isStatus(pb.Status_ServiceLockWaiting) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
			require.Equal(t, true, l1.isStatus(pb.Status_ServiceLockWaiting))

			err = l1.Unlock(
				ctx,
				[]byte("txn1"),
				timestamp.Timestamp{})
			require.NoError(t, err)

			for {
				if !alloc.validLockTable(0, 0) {
					break
				}
				select {
				case <-ctx.Done():
					return
				default:
				}
			}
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
	runLockServiceTests(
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
	runLockServiceTests(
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

			s.cfg.TxnIterFunc = func(f func([]byte) bool) {
				f(txn1)
				f(txn2)
			}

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

			s.cfg.TxnIterFunc = func(f func([]byte) bool) {
				f(txn1)
				f(txn2)
				f(txn3)
			}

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

					s.cfg.TxnIterFunc = func(f func([]byte) bool) {
						f(txn1)
						f(txn2)
						f(txn3)
					}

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
					new := newLocalLockTable(bind, s.fsp, s.events, s.clock, s.activeTxnHolder, getLogger(s.GetConfig().ServiceID))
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

func TestFenceInterruptsColdBindingWait(t *testing.T) {
	for _, lookupOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("lookupOnly=%t", lookupOnly), func(t *testing.T) {
			runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, services []*service) {
				s := services[0]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				const held, cold = 253, 254
				id := []byte("in-flight-cold-bind")
				rows := [][]byte{{1}}
				opts := newTestRowExclusiveOptions()
				_, err := s.Lock(ctx, held, rows, id, opts)
				require.NoError(t, err)
				defer func() {
					require.NoError(t, s.Unlock(context.Background(), id, timestamp.Timestamp{}))
				}()
				txn := s.activeTxnHolder.getActiveTxn(id, false, "")
				allocation := make(chan struct{})
				s.mu.Lock()
				s.mu.allocating[0] = map[uint64]chan struct{}{cold: allocation}
				s.mu.Unlock()
				defer func() {
					s.mu.Lock()
					delete(s.mu.allocating[0], cold)
					close(allocation)
					s.mu.Unlock()
				}()

				lookup := func(ctx context.Context) error {
					if lookupOnly {
						_, err := s.getLockTableWithContext(ctx, 0, cold, id)
						return err
					}
					_, err := s.Lock(ctx, cold, rows, id, opts)
					return err
				}
				// Observe registration before fencing. The allocation remains
				// blocked until teardown; it cannot explain a successful wakeup.
				done := make(chan error, 1)
				go func() { done <- lookup(ctx) }()
				require.Eventually(t, func() bool {
					return txn.bindFence.Load() != nil
				}, time.Second, time.Millisecond)
				bind := s.tableGroups.get(0, held).getBind()
				bind.Version++
				require.True(t, txn.fenceByBindChanged(bind, s.logger))
				select {
				case err := <-done:
					require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
				case <-ctx.Done():
					t.Fatal("binding wait did not wake on fence")
				}
				require.Equal(t, allocation, s.getAllocatingC(0, cold, false))
			})
		})
	}
}

func TestForwardLockRecreatesMissingColdBinding(t *testing.T) {
	runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, services []*service) {
		owner, caller := services[0], services[1]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const held, cold = 255, 256
		id := []byte("forwarded-cold-bind")
		rows := [][]byte{{1}}
		opts := newTestRowExclusiveOptions()
		_, err := owner.Lock(ctx, held, rows, id, opts)
		require.NoError(t, err)
		defer owner.Unlock(ctx, id, timestamp.Timestamp{})
		_, err = caller.getLockTableWithCreate(ctx, 0, cold, rows, pb.Sharding_None)
		require.NoError(t, err)
		opts.ForwardTo = owner.serviceID

		gate := make(chan struct{})
		owner.mu.Lock()
		owner.mu.allocating[0] = map[uint64]chan struct{}{cold: gate}
		owner.mu.Unlock()
		release := sync.OnceFunc(func() {
			owner.mu.Lock()
			delete(owner.mu.allocating[0], cold)
			close(gate)
			owner.mu.Unlock()
		})
		defer release()

		type result struct {
			lock pb.Result
			err  error
		}
		done := make(chan result, 1)
		go func() {
			r, err := caller.Lock(ctx, cold, rows, id, opts)
			done <- result{r, err}
		}()
		txn := owner.activeTxnHolder.getActiveTxn(id, false, "")
		require.Eventually(t, func() bool { return txn.bindFence.Load() != nil }, time.Second, time.Millisecond)
		release()
		r := <-done
		require.NoError(t, r.err)
		require.EqualValues(t, cold, r.lock.LockedOn.Table)
		require.True(t, r.lock.LockedOn.Valid)
		require.NotNil(t, owner.tableGroups.get(0, cold))
	})
}

func TestForwardLockReconcilesBindingBeforeGrant(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		staleCoordinator, fenceDuringRefresh bool
	}{
		{"stale-caller", false, false}, {"stale-coordinator", true, false}, {"fenced-refresh", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockServiceTests(t, []string{"s1", "s2"}, func(alloc *lockTableAllocator, services []*service) {
				coordinator, mirror := services[0], services[1]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				const table = 257
				id := []byte("stale-mirror-first-lock")
				rows := [][]byte{{1}}
				opts := newTestRowExclusiveOptions()
				old, err := mirror.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
				require.NoError(t, err)
				oldBind := old.getBind()
				if tc.staleCoordinator {
					_, err := coordinator.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
					require.NoError(t, err)
				}
				newBind := oldBind
				newBind.ServiceID = coordinator.serviceID
				newBind.Version++
				alloc.mu.Lock()
				alloc.mu.lockTables[0][table] = newBind
				alloc.mu.Unlock()
				if tc.staleCoordinator {
					mirror.handleBindChanged(newBind)
				}
				opts.ForwardTo = coordinator.serviceID

				if tc.fenceDuringRefresh {
					heldOptions := newTestRowExclusiveOptions()
					const heldTable = 258
					_, err := coordinator.Lock(ctx, heldTable, rows, id, heldOptions)
					require.NoError(t, err)
					defer coordinator.Unlock(ctx, id, timestamp.Timestamp{})
					txn := coordinator.activeTxnHolder.getActiveTxn(id, false, "")
					heldBind := coordinator.tableGroups.get(0, heldTable).getBind()
					heldBind.Version++

					alloc.mu.Lock()
					release := sync.OnceFunc(alloc.mu.Unlock)
					defer release()
					done := make(chan error, 1)
					go func() {
						_, err := mirror.Lock(ctx, table, rows, id, opts)
						done <- err
					}()
					require.Eventually(t, func() bool { return txn.bindFence.Load() != nil }, time.Second, time.Millisecond)
					require.True(t, txn.fenceByBindChanged(heldBind, coordinator.logger))
					select {
					case err := <-done:
						require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
					case <-ctx.Done():
						t.Fatal("fenced forwarded refresh waited for the allocator")
					}
					return
				}

				_, err = mirror.Lock(ctx, table, rows, id, opts)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), "%v", err)
				require.False(t, coordinator.activeTxnHolder.hasActiveTxn(id), "stale request must not admit a lock")
				require.False(t, coordinator.activeTxnHolder.hasRemoteLockBind(mirror.serviceID, oldBind, time.Second))
				require.Equal(t, newBind, mirror.tableGroups.get(0, table).getBind())
				require.Equal(t, newBind, coordinator.tableGroups.get(0, table).getBind())

				got, err := mirror.Lock(ctx, table, rows, id, opts)
				require.NoError(t, err)
				defer coordinator.Unlock(ctx, id, timestamp.Timestamp{})
				require.Equal(t, newBind, got.LockedOn)
				require.True(t, coordinator.activeTxnHolder.hasRemoteLockBind(mirror.serviceID, newBind, time.Second))
			})
		})
	}
}

func TestFencedTxnSkipsColdBindWait(t *testing.T) {
	for _, forward := range []bool{false, true} {
		t.Run(fmt.Sprintf("forward=%t", forward), func(t *testing.T) {
			runLockServiceTests(t, []string{"s1", "s2"}, func(_ *lockTableAllocator, services []*service) {
				coordinator, caller := services[0], services[0]
				if forward {
					caller = services[1]
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				const hotTable, coldTable uint64 = 251, 252
				txnID := []byte("fenced-cold-bind")
				options := newTestRowExclusiveOptions()
				_, err := coordinator.Lock(ctx, hotTable, [][]byte{{1}}, txnID, options)
				require.NoError(t, err)
				txn := coordinator.activeTxnHolder.getActiveTxn(txnID, false, "")
				newBind := coordinator.tableGroups.get(0, hotTable).getBind()
				newBind.Version++
				require.True(t, txn.fenceByBindChanged(newBind, coordinator.logger))
				if forward {
					_, err = caller.getLockTableWithCreate(ctx, 0, coldTable, [][]byte{{2}}, pb.Sharding_None)
					require.NoError(t, err)
					options.ForwardTo = coordinator.serviceID
				}

				block := func(s *service) func() {
					gate := make(chan struct{})
					s.mu.Lock()
					if s.mu.allocating[0] == nil {
						s.mu.allocating[0] = make(map[uint64]chan struct{})
					}
					s.mu.allocating[0][coldTable] = gate
					s.mu.Unlock()
					var once sync.Once
					return func() {
						once.Do(func() {
							s.mu.Lock()
							delete(s.mu.allocating[0], coldTable)
							close(gate)
							s.mu.Unlock()
						})
					}
				}
				releaseCoordinator := block(coordinator)
				defer releaseCoordinator()
				done := make(chan error, 1)
				func() {
					// Concurrent rollback can hold this mutex while releasing remote
					// locks. Fence detection must not wait for it.
					txn.Lock()
					defer txn.Unlock()
					go func() {
						_, err := caller.Lock(ctx, coldTable, [][]byte{{2}}, txnID, options)
						done <- err
					}()
					select {
					case err := <-done:
						require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
					case <-time.After(time.Second):
						t.Fatal("fenced transaction waited for a cold binding or txn mutex")
					}
				}()
				if forward {
					releaseCoordinator()
					require.NoError(t, coordinator.Unlock(ctx, txnID, timestamp.Timestamp{}))
					return
				}

				// A healthy transaction must still wait for the same allocation.
				go func() {
					_, err := caller.Lock(ctx, coldTable, [][]byte{{3}}, []byte("healthy-cold-bind"), options)
					done <- err
				}()
				select {
				case err := <-done:
					t.Fatalf("healthy transaction skipped allocation: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
				releaseCoordinator()
				require.NoError(t, <-done)
				require.NoError(t, coordinator.Unlock(ctx, txnID, timestamp.Timestamp{}))
				require.NoError(t, coordinator.Unlock(ctx, []byte("healthy-cold-bind"), timestamp.Timestamp{}))
			})
		})
	}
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
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err))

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
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err))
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
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged))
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
			lt.options.afterWait = func(c *lockContext) func() {
				if c.opts.Granularity == pb.Granularity_Range {
					time.Sleep(time.Second)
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

			_, err = l1.Lock(ctx, tableID, row5, txn2, newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, WaitWaiters(l1, 0, tableID, row5[0], 1))
			require.NoError(t, l1.Unlock(ctx, txn2, timestamp.Timestamp{}))

			_, err = l1.Lock(ctx, tableID, row2, txn3, newTestRowExclusiveOptions())
			require.NoError(t, err)
			require.NoError(t, WaitWaiters(l1, 0, tableID, row2[0], 1))
			require.NoError(t, l1.Unlock(ctx, txn3, timestamp.Timestamp{}))

			wg.Wait()
			require.NoError(t, l1.Unlock(ctx, txn4, timestamp.Timestamp{}))

			time.Sleep(500 * time.Millisecond)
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

func TestRollbackFencesFirstLockWaitingForBind(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "source"}, func(alloc *lockTableAllocator, services []*service) {
		owner, source := services[0], services[1]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table, nextTable = 24917, 24918
		row := []byte{1}
		rows := [][]byte{row}
		options := newTestRowExclusiveOptions()
		seed := []byte("owner-seed")
		_, err := owner.Lock(ctx, table, rows, seed, options)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, seed, timestamp.Timestamp{}))
		_, err = source.Lock(ctx, nextTable, rows, seed, options)
		require.NoError(t, err)
		require.NoError(t, source.Unlock(ctx, seed, timestamp.Timestamp{}))

		entered, release := make(chan struct{}), make(chan struct{})
		notifyEntered := sync.OnceFunc(func() { close(entered) })
		resume := sync.OnceFunc(func() { close(release) })
		defer resume()
		alloc.server.RegisterMethodHandler(pb.Method_GetBind,
			func(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
				if req.GetBind.Table == table && req.GetBind.ServiceID == source.serviceID {
					notifyEntered()
					select {
					case <-release:
					case <-ctx.Done():
						return
					}
				}
				alloc.handleGetBind(ctx, cancel, req, resp, cs)
			})
		id := []byte("rollback-first-bind")
		defer func() { require.NoError(t, source.Unlock(ctx, id, timestamp.Timestamp{})) }()
		lockDone := make(chan error, 1)
		go func() {
			_, err := source.Lock(ctx, table, rows, id, options)
			lockDone <- err
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("first Lock did not reach GetBind")
		}
		peerCtx, cancelPeer := context.WithCancel(ctx)
		defer cancelPeer()
		observedPeer := &doneObservedContext{Context: peerCtx, doneObserved: make(chan struct{})}
		peerDone := make(chan error, 1)
		go func() {
			_, err := source.Lock(observedPeer, table, rows, id, options)
			peerDone <- err
		}()
		select {
		case <-observedPeer.doneObserved:
		case <-ctx.Done():
			t.Fatal("second Lock did not enter binding")
		}
		cancelPeer()
		select {
		case err := <-peerDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("canceled Lock waited for the other binding")
		}
		require.True(t, source.activeTxnHolder.hasActiveTxn(id))

		pending, err := source.ResolveRollbackCleanup(id, nil)
		require.NoError(t, err)
		require.False(t, pending)
		require.False(t, source.activeTxnHolder.hasActiveTxn(id))

		// Bind another peer for the reused ID, then promote that generation
		// with a Lock which is blocked on the already-bound local table.
		nextPeerCtx, cancelNextPeer := context.WithCancel(ctx)
		defer cancelNextPeer()
		nextPeer := &doneObservedContext{Context: nextPeerCtx, doneObserved: make(chan struct{})}
		nextPeerDone := make(chan error, 1)
		go func() {
			_, err := source.Lock(nextPeer, table, rows, id, options)
			nextPeerDone <- err
		}()
		select {
		case <-nextPeer.doneObserved:
		case <-ctx.Done():
			t.Fatal("new generation did not enter binding")
		}
		local := source.tableGroups.get(0, nextTable).(*localLockTable)
		local.mu.Lock()
		releaseLocal := sync.OnceFunc(local.mu.Unlock)
		defer releaseLocal()
		nextLockDone := make(chan error, 1)
		go func() {
			_, err := source.Lock(ctx, nextTable, rows, id, options)
			nextLockDone <- err
		}()
		require.Eventually(t, func() bool {
			txn := source.activeTxnHolder.getActiveTxn(id, false, "")
			if txn == nil {
				return false
			}
			if txn.TryLock() {
				txn.Unlock()
				return false
			}
			return true
		}, time.Second, time.Millisecond)

		cancelNextPeer()
		select {
		case err := <-nextPeerDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("canceled bind waited for a promoted holder's mutex")
		}
		releaseLocal()
		select {
		case err := <-nextLockDone:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("new generation did not acquire its own table")
		}
		resume()
		select {
		case err := <-lockDone:
			require.ErrorIs(t, err, ErrTxnNotFound)
		case <-ctx.Done():
			t.Fatal("first Lock did not return after GetBind")
		}
		_, held, err := owner.GetLockHolder(ctx, table, row, options)
		require.NoError(t, err)
		require.False(t, held)
		holder, held, err := source.GetLockHolder(ctx, nextTable, row, options)
		require.NoError(t, err)
		require.True(t, held)
		require.Equal(t, id, holder.TxnID)
	})
}

func TestLockWaitTimeoutCallerContextBeforeCeiling(t *testing.T) {
	testLockWaitHonorsCallerDeadline(t, 10)
}

func TestLockWaitTimeoutSucceedsWhenHolderReleases(t *testing.T) {
	for _, timeout := range []int64{0, 20} {
		t.Run(fmt.Sprintf("timeout_%d", timeout), func(t *testing.T) { testLockWaitSucceedsWhenHolderReleases(t, timeout) })
	}
}

func testLockWaitSucceedsWhenHolderReleases(t *testing.T, lockWaitTimeout int64) {
	t.Helper()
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
			option2.LockWaitTimeout = lockWaitTimeout

			row := []byte{1}
			lockErrC := make(chan error, 1)
			joined := false
			defer func() {
				cancel()
				cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				assert.NoError(t, l.Unlock(cleanupCtx, []byte("txn1"), timestamp.Timestamp{}))
				if !joined {
					select {
					case <-lockErrC:
					case <-cleanupCtx.Done():
						t.Error("release waiter did not exit during cleanup")
					}
				}
				assert.NoError(t, l.Unlock(cleanupCtx, []byte("txn2"), timestamp.Timestamp{}))
			}()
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
					joined = true
					require.FailNowf(t, "txn2 lock returned before txn1 unlock", "err: %v", err)
				case <-waiterDeadline.C:
					require.FailNow(t, "txn2 did not enter the wait queue before timeout")
				case <-ticker.C:
				}
			}

			select {
			case err := <-lockErrC:
				joined = true
				require.FailNowf(t, "txn2 lock returned before txn1 unlock", "err: %v", err)
			default:
			}

			const postUnlockAcquireTimeout = 5 * time.Second
			require.NoError(t, l.Unlock(ctx, []byte("txn1"), timestamp.Timestamp{}))
			select {
			case err := <-lockErrC:
				joined = true
				require.NoError(t, err)
			case <-time.After(postUnlockAcquireTimeout):
				require.FailNowf(t, "txn2 did not acquire the lock promptly after txn1 unlocked",
					"timeout: %s", postUnlockAcquireTimeout)
			}
		},
	)
}

func TestLockWaitTimeoutZeroUsesEarlierCallerContext(t *testing.T) {
	testLockWaitHonorsCallerDeadline(t, 0)
}

func testLockWaitHonorsCallerDeadline(t *testing.T, lockWaitTimeout int64) {
	t.Helper()
	runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, services []*service) {
		l := services[0]
		setupCtx, stopSetup := context.WithTimeout(t.Context(), 10*time.Second)
		defer stopSetup()
		options := newTestRowExclusiveOptions()
		_, err := l.Lock(setupCtx, 0, [][]byte{{1}}, []byte("txn1"), options)
		require.NoError(t, err)
		v, err := l.getLockTable(setupCtx, 0, 0)
		require.NoError(t, err)
		lt := v.(*localLockTable)
		previous := lt.options.beforeWait

		// Holder setup consumes none of the caller's wait budget. Observe actual
		// contention while the caller is live instead of asserting a wall-time floor.
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		entered := make(chan error, 1)
		var once sync.Once
		// This private lock table has one contender, txn2; avoid reading its
		// mutable transaction fields from the unlocked beforeWait callback.
		lt.options.beforeWait = func(_ *lockContext) func() {
			return func() { once.Do(func() { entered <- ctx.Err() }) }
		}
		done := make(chan error, 1)
		joined := false
		defer func() {
			cancel()
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			assert.NoError(t, l.Unlock(cleanupCtx, []byte("txn1"), timestamp.Timestamp{}))
			if !joined {
				select {
				case <-done:
					joined = true
				case <-cleanupCtx.Done():
					t.Error("deadline waiter did not exit during cleanup")
				}
			}
			assert.NoError(t, l.Unlock(cleanupCtx, []byte("txn2"), timestamp.Timestamp{}))
			// A failed drain is not proof of exit: keep this private fixture's hook
			// intact until service shutdown rather than race an active callback.
			if joined {
				lt.options.beforeWait = previous
			}
		}()
		options.LockWaitTimeout = lockWaitTimeout
		go func() { _, err := l.Lock(ctx, 0, [][]byte{{1}}, []byte("txn2"), options); done <- err }()
		watchdog := time.NewTimer(5 * time.Second)
		defer watchdog.Stop()
		select {
		case err := <-entered:
			require.NoError(t, err, "caller must be live when txn2 enters contention")
		case <-watchdog.C:
			t.Fatal("txn2 did not reach the wait path")
		}
		select {
		case err := <-done:
			joined = true
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		case <-watchdog.C:
			t.Fatal("lock ignored the earlier caller deadline")
		}
	})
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
			zapcore.InfoLevel,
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
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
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
	defer leaktest.AfterTest(t.(testing.TB))()

	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			reuse.RunReuseTests(func() {
				RunLockServicesForTest(
					level,
					serviceIDs,
					lockTableBindTimeout,
					func(lta LockTableAllocator, ls []LockService) {
						services := make([]*service, 0, len(ls))
						for _, s := range ls {
							services = append(services, s.(*service))
						}
						fn(lta.(*lockTableAllocator), services)
					},
					adjustConfig,
					opts...,
				)
			})
		},
	)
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
			require.NoError(t, caller.Unlock(ctx, waiterTxn, timestamp.Timestamp{}))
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

			preDrain, admitted := s.beginLockAdmission(txnID, options, table, newTestRows(1), false)
			require.True(t, admitted)
			require.True(t, preDrain.preDrain)
			s.checkCanMoveGroupTables()

			for range 100 {
				postDrain, admitted := s.beginLockAdmission(txnID, options, table, newTestRows(1), false)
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
			require.True(t, txn.lockTableBindTouched(bind, nil))
			s.incRef(bind.Group, bind.Table)
			require.NoError(t, txn.lockAdded(bind.Group, bind, [][]byte{{1}}, s.logger))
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
				require.True(t, txn.lockTableBindTouched(lt.bind, lt))
				s.incRef(lt.bind.Group, lt.bind.Table)
				require.NoError(t, txn.lockAdded(0, lt.bind, [][]byte{{byte(table)}}, s.logger))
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

func TestSameBindingReplacementFencesPriorTransaction(t *testing.T) {
	runLockServiceTests(t, []string{"owner"}, func(_ *lockTableAllocator, nodes []*service) {
		s := nodes[0]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const table = 1787
		id := []byte("replacement")
		opts := newTestRowExclusiveOptions()
		_, err := s.Lock(ctx, table, newTestRows(1), id, opts)
		require.NoError(t, err)
		old := s.tableGroups.get(0, table)
		removed, err := s.CloseRemoteLockTable(0, table, old.getBind().Version)
		require.NoError(t, err)
		require.True(t, removed)
		current, err := s.getLockTableWithCreate(ctx, 0, table, newTestRows(2), opts.Sharding)
		require.NoError(t, err)
		require.NotSame(t, old, current)
		require.True(t, old.getBind().Equal(current.getBind()))
		_, err = s.Lock(ctx, table, newTestRows(2), id, opts)
		require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		require.NoError(t, s.Unlock(ctx, id, timestamp.Timestamp{}))
		_, held, err := s.GetLockHolder(ctx, table, newTestRows(2)[0], opts)
		require.NoError(t, err)
		require.False(t, held)
		other := []byte("fresh")
		_, err = s.Lock(ctx, table, newTestRows(2), other, opts)
		require.NoError(t, err)
		require.NoError(t, s.Unlock(ctx, other, timestamp.Timestamp{}))
	})
}

func TestFenceInterruptsColdBindingStartedBeforeTxnRegistration(t *testing.T) {
	runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, services []*service) {
		s := services[0]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		const held, cold = 261, 262
		id := []byte("fence-after-registration")
		rows := [][]byte{{1}}
		opts := newTestRowExclusiveOptions()

		gate := make(chan struct{})
		s.mu.Lock()
		s.mu.allocating[0] = map[uint64]chan struct{}{cold: gate}
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			delete(s.mu.allocating[0], cold)
			close(gate)
			s.mu.Unlock()
		}()

		done := make(chan error, 1)
		go func() {
			_, err := s.Lock(ctx, cold, rows, id, opts)
			done <- err
		}()
		holder := s.activeTxnHolder.(*mapBasedTxnHolder)
		shard := holder.getActiveTxnShard(string(id))
		require.Eventually(t, func() bool {
			shard.RLock()
			defer shard.RUnlock()
			return shard.txns[string(id)].pendingFence != nil
		}, time.Second, time.Millisecond)
		require.True(t, holder.empty())

		_, err := s.Lock(ctx, held, rows, id, opts)
		require.NoError(t, err)
		defer s.Unlock(context.Background(), id, timestamp.Timestamp{})

		bind := s.tableGroups.get(0, held).getBind()
		bind.Version++
		s.handleBindChanged(bind)

		select {
		case err := <-done:
			require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		case <-ctx.Done():
			t.Fatal("cold lookup did not observe fence after registration")
		}
		require.Equal(t, gate, s.getAllocatingC(0, cold, false))
	})
}

func TestColdBindFenceRetirementIsGenerationScoped(t *testing.T) {
	runLockServiceTests(t, []string{"s1"}, func(_ *lockTableAllocator, services []*service) {
		holder := services[0].activeTxnHolder.(*mapBasedTxnHolder)
		id := []byte("cold-fence-generation")
		key := string(id)
		shard := holder.getActiveTxnShard(key)

		first, release := holder.subscribeBindFence(id)
		releaseFirst := sync.OnceFunc(release)
		defer releaseFirst()
		second, releaseSecond := holder.subscribeBindFence(id)
		require.Same(t, first, second)
		releaseSecond()
		require.NoError(t, context.Cause(first))
		require.Nil(t, holder.deleteActiveTxn(id))
		require.ErrorIs(t, context.Cause(first), ErrTxnNotFound)

		replacement, releaseReplacement := holder.subscribeBindFence(id)
		releaseFirst()
		shard.RLock()
		pending := shard.txns[key].pendingFence
		shard.RUnlock()
		require.NotNil(t, pending)
		require.Same(t, replacement, pending.fence.ctx)
		releaseReplacement()

		shard.RLock()
		pending = shard.txns[key].pendingFence
		shard.RUnlock()
		require.Nil(t, pending)
		require.True(t, holder.empty())
	})
}

func TestOwnerChangeWhileRemoteReplyPending(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(t, []string{"owner", "peer", "successor"}, 10*time.Second, func(_ *lockTableAllocator, services []*service) {
		owner, peer := services[0], services[1]
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		rows := [][]byte{{1}}
		opts := newTestRowSharedOptions()
		opts.SnapShotTs, _ = peer.clock.Now()
		for i, outcome := range []string{"rejected", "granted", "lost"} {
			t.Run(outcome, func(t *testing.T) {
				id, table := []byte(outcome), uint64(901+i)
				opts.LockWaitDeadline = time.Now().Add(time.Second).UnixNano()
				local, err := owner.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
				require.NoError(t, err)
				cached, err := peer.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
				require.NoError(t, err)
				proxy := cached.(*localLockTableProxy)
				remote := proxy.remote.(*remoteLockTable)
				follower := []byte("follower-" + outcome)
				done := make(chan error, 1)
				transport := remote.client
				remote.client = &forwardTestClient{Client: transport, send: func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
					if req.Method != pb.Method_Lock {
						return transport.Send(ctx, req)
					}
					// Publish the new route after the old owner decides but
					// before the source can process that outcome.
					var resp *pb.Response
					var err error
					if outcome == "rejected" {
						err = moerr.NewRetryForCNRollingRestart()
					} else {
						resp, err = transport.Send(ctx, req)
						require.NoError(t, err)
						if outcome == "lost" {
							releaseResponse(resp)
							resp, err = nil, context.DeadlineExceeded
						}
					}
					// A duplicate request can cancel after publication but
					// before the leader receives its reply.
					dupCtx, cancelDup := context.WithCancel(ctx)
					defer cancelDup()
					duplicate := make(chan error, 1)
					go func() {
						_, err := peer.Lock(dupCtx, table, rows, id, opts)
						duplicate <- err
					}()
					go func() {
						_, err := peer.Lock(ctx, table, rows, follower, opts)
						done <- err
					}()
					require.Eventually(t, func() bool {
						proxy.mu.Lock()
						defer proxy.mu.Unlock()
						batch := proxy.mu.holders[string(rows[0])]
						return batch != nil && len(batch.txns) == 3
					}, time.Second, time.Millisecond)
					next := local.getBind()
					next.ServiceID = services[2].serviceID
					next.Version++
					peer.handleBindChanged(next)
					cancelDup()
					require.ErrorIs(t, <-duplicate, context.Canceled)
					return resp, err
				}}
				_, err = peer.Lock(ctx, table, rows, id, opts)
				followerErr := <-done
				if outcome == "rejected" {
					require.False(t, peer.activeTxnHolder.isTxnFenced(follower))
					require.ErrorIs(t, followerErr, ErrLockTableOwnerChanged)
					require.ErrorIs(t, err, ErrLockTableOwnerChanged)
				} else {
					require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), err)
					require.True(t, moerr.IsLockTableBindChangedForFencedTxn(followerErr), followerErr)
					for _, txnID := range [][]byte{id, follower} {
						_, err = peer.Lock(ctx, table, rows, txnID, opts)
						require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err), err)
					}
				}
				require.NoError(t, peer.Unlock(ctx, follower, timestamp.Timestamp{}))
				require.NoError(t, peer.Unlock(ctx, id, timestamp.Timestamp{}))
				_, held, err := local.getLockHolder(ctx, rows[0])
				require.NoError(t, err)
				require.False(t, held)
			})
		}
	}, func(cfg *Config) {
		cfg.EnableRemoteLocalProxy = true
	})
}

func TestCachedBindAfterOwnerDrain(t *testing.T) {
	for _, proxy := range []bool{false, true} {
		t.Run(fmt.Sprintf("proxy=%t", proxy), func(t *testing.T) {
			runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2", "s3"}, 10*time.Second, func(alloc *lockTableAllocator, services []*service) {
				owner, peer := services[0], services[1]
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				const direct, forwarded, concurrent = 42, 43, 44
				lock := func(s *service, table uint64, id string) pb.LockTable {
					opts := newTestRowExclusiveOptions()
					opts.SnapShotTs, _ = s.clock.Now()
					result, err := s.Lock(ctx, table, [][]byte{{1}}, []byte(id), opts)
					require.NoError(t, err)
					require.NoError(t, s.Unlock(ctx, []byte(id), timestamp.Timestamp{}))
					return result.LockedOn
				}
				mirror := services[2]
				for _, table := range []uint64{direct, forwarded, concurrent} {
					for _, node := range services {
						require.Equal(t, owner.serviceID, lock(node, table, node.serviceID).ServiceID)
					}
				}
				alloc.setRestartService("s1")
				require.Eventually(t, func() bool { return alloc.canRestartService("s1") }, 5*time.Second, 20*time.Millisecond)
				require.Equal(t, owner.serviceID, peer.tableGroups.get(0, direct).getBind().ServiceID)
				id := []byte("after-drain")
				opts := newTestRowExclusiveOptions()
				opts.SnapShotTs, _ = peer.clock.Now()
				// Hold both attempts before dispatch so neither can refresh the
				// binding before its sibling registers the same intent.
				cached := peer.tableGroups.get(0, direct)
				if proxy {
					cached = cached.(*localLockTableProxy).remote
				}
				stale := cached.(*remoteLockTable)
				transport := stale.client
				var arrivals atomic.Int32
				ready := make(chan struct{})
				stale.client = &forwardTestClient{Client: transport, send: func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
					if req.Method == pb.Method_Lock {
						if arrivals.Add(1) == 2 {
							close(ready)
						}
						select {
						case <-ready:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					return transport.Send(ctx, req)
				}}
				results := make(chan error, 2)
				for row := range 2 {
					go func() { _, err := peer.Lock(ctx, direct, [][]byte{{byte(row)}}, id, opts); results <- err }()
				}
				first, second := <-results, <-results
				for _, err := range []error{first, second} {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) || moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart), err)
					require.False(t, moerr.IsLockTableBindChangedForFencedTxn(err))
				}
				// One attempt still had a sibling in flight. Only the last
				// rejection can refresh the route and authorize a local retry.
				require.NotEqual(t, first == ErrLockTableOwnerChanged, second == ErrLockTableOwnerChanged)
				require.Equal(t, peer.serviceID, lock(peer, direct, string(id)).ServiceID)
				// The third CN still has the original binding. Its replacement
				// is remote, but the rejection is just as definitive.
				thirdID := []byte("third-after-drain")
				_, err := mirror.Lock(ctx, direct, [][]byte{{1}}, thirdID, opts)
				require.ErrorIs(t, err, ErrLockTableOwnerChanged)
				require.Equal(t, peer.serviceID, lock(mirror, direct, string(thirdID)).ServiceID)
				// Publish between the coordinator's lookup and its locked
				// recheck. The mirror must learn the route on the first reply.
				peer.option.beforeRemoteLockBindCheck = sync.OnceFunc(func() {
					publisher := []byte("publisher")
					_, e := peer.Lock(ctx, concurrent, [][]byte{{2}}, publisher, newTestRowExclusiveOptions())
					assert.ErrorIs(t, e, ErrLockTableOwnerChanged)
					assert.NoError(t, peer.Unlock(ctx, publisher, timestamp.Timestamp{}))
				})
				fwd := opts
				fwd.ForwardTo = peer.serviceID
				racing := []byte("concurrent-refresh")
				_, err = mirror.Lock(ctx, concurrent, [][]byte{{1}}, racing, fwd)
				require.ErrorIs(t, err, ErrLockTableOwnerChanged)
				require.False(t, peer.activeTxnHolder.hasActiveTxn(racing))
				_, err = mirror.Lock(ctx, concurrent, [][]byte{{1}}, racing, fwd)
				require.NoError(t, err)
				require.NoError(t, peer.Unlock(ctx, racing, timestamp.Timestamp{}))
				// The owner explicitly rejected the direct attempt. Now remove its
				// address so the coordinator cannot enqueue the forwarded lock.
				peer.remote.client.(*client).cluster.RemoveCN("s1")
				id = []byte("forward-after-drain")
				opts.ForwardTo = peer.serviceID
				defer peer.Unlock(ctx, id, timestamp.Timestamp{})
				// Both caches are stale. The first response must already
				// identify the replacement, even when the send never queued.
				_, err = mirror.Lock(ctx, forwarded, [][]byte{{1}}, id, opts)
				require.ErrorIs(t, err, ErrLockTableOwnerChanged)
				result, err := mirror.Lock(ctx, forwarded, [][]byte{{1}}, id, opts)
				require.NoError(t, err)
				latest := alloc.GetLatest(0, forwarded)
				require.True(t, latest.Valid)
				require.NotEqual(t, owner.serviceID, latest.ServiceID)
				require.True(t, result.LockedOn.Equal(latest), "got %v, allocator %v", result.LockedOn, latest)
			}, func(cfg *Config) {
				cfg.EnableRemoteLocalProxy = proxy
				// Make the lock attempt, not a background heartbeat, discover the stale route.
				cfg.KeepRemoteLockDuration.Duration = time.Minute
			})
		})
	}
}

func TestSharedProxyDuplicateAfterDrain(t *testing.T) {
	for _, publishFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("publishFirst=%t", publishFirst), func(t *testing.T) {
			testSharedProxyAfterDrain(t, []byte("shared"), []byte("shared"), false, publishFirst)
		})
	}
}

func TestSharedProxyDistinctTransactionsAfterDrain(t *testing.T) {
	for _, publishFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("publishFirst=%t", publishFirst), func(t *testing.T) {
			testSharedProxyAfterDrain(t, []byte("first"), []byte("second"), false, publishFirst)
		})
	}
}

func TestSharedProxyRejectedLeaderFenceAfterDrain(t *testing.T) {
	testSharedProxyAfterDrain(t, []byte("first"), []byte("second"), true, false)
}

func TestSharedProxySameTxnFenceAfterDrain(t *testing.T) {
	testSharedProxyAfterDrain(t, []byte("shared"), []byte("shared"), true, false)
}

func TestSharedProxyBookkeepingFailurePreservesEarlierHolder(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(t, []string{"owner", "peer"}, 10*time.Second, func(_ *lockTableAllocator, services []*service) {
		owner, peer := services[0], services[1]
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		const table = 89
		rows := [][]byte{{1}, {2}, {3}, {4}}
		alpha, beta := []byte("alpha"), []byte("beta")
		shared := newTestRowSharedOptions()
		shared.SnapShotTs, _ = peer.clock.Now()
		_, err := owner.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		cached, err := peer.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		proxy := cached.(*localLockTableProxy)
		remote := proxy.remote.(*remoteLockTable)
		for _, row := range rows[:3] {
			_, err := peer.Lock(ctx, table, [][]byte{row}, alpha, shared)
			require.NoError(t, err)
		}

		// Hold alpha's fourth RPC response after the owner grants it. Both a
		// duplicate alpha call and beta can then join the same shared batch.
		transport := remote.client
		granted, release := make(chan struct{}), make(chan struct{})
		remote.client = &forwardTestClient{Client: transport, send: func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
			resp, err := transport.Send(ctx, req)
			if req.Method == pb.Method_Lock && bytes.Equal(req.Lock.TxnID, alpha) && err == nil {
				select {
				case <-granted:
				default:
					close(granted)
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
			}
			return resp, err
		}}
		type outcome struct {
			id  string
			err error
		}
		results := make(chan outcome, 3)
		start := func(id string, txnID []byte) {
			go func() {
				_, err := peer.Lock(ctx, table, rows[3:], txnID, shared)
				results <- outcome{id: id, err: err}
			}()
		}
		start("alpha leader", alpha)
		select {
		case <-granted:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		start("alpha follower", alpha)
		require.Eventually(t, func() bool {
			proxy.mu.Lock()
			defer proxy.mu.Unlock()
			ops := proxy.mu.holders[string(rows[3])]
			return ops != nil && len(ops.txns) == 2
		}, time.Second, time.Millisecond)
		// Fill beta's real ledger without making it a remote representative.
		for range 4 {
			_, err = peer.Lock(ctx, table, rows[:1], beta, shared)
			require.NoError(t, err)
		}
		start("beta follower", beta)
		require.Eventually(t, func() bool {
			proxy.mu.Lock()
			defer proxy.mu.Unlock()
			ops := proxy.mu.holders[string(rows[3])]
			return ops != nil && len(ops.txns) == 3
		}, time.Second, time.Millisecond)
		// Delay only beta's bookkeeping until the owner has transferred
		// the grant. No errors are injected into either lock request.
		betaTxn := peer.activeTxnHolder.getActiveTxn(beta, false, "")
		gamma, writer := []byte("gamma"), []byte("writer")
		checkHolder := func(id []byte) {
			t.Helper()
			holder, held, err := owner.GetLockHolder(ctx, table, rows[3], shared)
			require.NoError(t, err)
			require.True(t, held)
			require.Equal(t, id, holder.TxnID)
		}
		next := func() outcome {
			t.Helper()
			select {
			case r := <-results:
				return r
			case <-ctx.Done():
				t.Fatal(ctx.Err())
				return outcome{}
			}
		}
		func() {
			betaTxn.Lock()
			defer betaTxn.Unlock()
			close(release)
			for range 2 {
				r := next()
				if r.id == "alpha leader" {
					require.NoError(t, r.err)
				} else {
					require.Equal(t, "alpha follower", r.id)
					require.True(t, moerr.IsMoErrCode(r.err, moerr.ErrLockNeedUpgrade), r.err)
				}
			}
			require.NoError(t, peer.Unlock(ctx, alpha, timestamp.Timestamp{}))
			checkHolder(beta)
			_, err = peer.Lock(ctx, table, rows[3:], gamma, shared)
			require.NoError(t, err)
		}()
		r := next()
		require.Equal(t, "beta follower", r.id)
		require.True(t, moerr.IsMoErrCode(r.err, moerr.ErrLockNeedUpgrade), r.err)
		require.NoError(t, peer.Unlock(ctx, beta, timestamp.Timestamp{}))
		exclusive := newTestRowExclusiveOptions()
		exclusive.Policy = pb.WaitPolicy_FastFail
		_, err = owner.Lock(ctx, table, rows[3:], writer, exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "writer while gamma holds the row: %v", err)
		checkHolder(gamma)
		require.NoError(t, owner.Unlock(ctx, writer, timestamp.Timestamp{}))
		require.NoError(t, peer.Unlock(ctx, gamma, timestamp.Timestamp{}))
		_, err = owner.Lock(ctx, table, rows[3:], []byte("next-writer"), exclusive)
		require.NoError(t, err)
		require.NoError(t, owner.Unlock(ctx, []byte("next-writer"), timestamp.Timestamp{}))
	}, func(cfg *Config) {
		cfg.EnableRemoteLocalProxy = true
		cfg.MaxFixedSliceSize = 4
		cfg.MaxLockRowCount = 4
		cfg.KeepRemoteLockDuration.Duration = time.Minute
	})
}

func testSharedProxyAfterDrain(t *testing.T, firstID, secondID []byte, fenceLeader, publishFirst bool) {
	t.Helper()
	runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2"}, 10*time.Second, func(alloc *lockTableAllocator, services []*service) {
		owner, peer := services[0], services[1]
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		const table = 77
		rows := [][]byte{{1}}
		_, err := owner.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		cached, err := peer.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		proxy := cached.(*localLockTableProxy)
		remote := proxy.remote.(*remoteLockTable)
		transport := remote.client
		alloc.setRestartService("s1")
		require.Eventually(t, func() bool { return alloc.canRestartService("s1") }, 5*time.Second, 20*time.Millisecond)
		release := make(chan struct{})
		var calls atomic.Int32
		leader := make(chan string, 1)
		remote.client = &forwardTestClient{Client: transport, send: func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
			resp, err := transport.Send(ctx, req)
			if req.Method == pb.Method_Lock && bytes.Equal(req.Lock.Rows[0], rows[0]) {
				if calls.Add(1) == 1 {
					assert.True(t, moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart), err)
					leader <- string(req.Lock.TxnID)
				}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			// Model a fenced leader on a real pre-admission rejection. The
			// allocator lookup and bind publication still use the live services.
			if fenceLeader && req.Method == pb.Method_Lock && moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart) {
				return nil, moerr.NewFencedTxnLockRejectedNoCtx()
			}
			return resp, err
		}}
		ids := [][]byte{firstID, secondID}
		opts := newTestRowSharedOptions()
		opts.SnapShotTs, _ = peer.clock.Now()
		type outcome struct {
			id  string
			err error
		}
		results := make(chan outcome, 2)
		for _, id := range ids {
			go func() { _, err := peer.Lock(ctx, table, rows, id, opts); results <- outcome{string(id), err} }()
		}
		require.Eventually(t, func() bool {
			proxy.mu.Lock()
			defer proxy.mu.Unlock()
			ops := proxy.mu.holders[string(rows[0])]
			return ops != nil && len(ops.txns) == 2
		}, 3*time.Second, time.Millisecond)
		var leaderID string
		select {
		case leaderID = <-leader:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if publishFirst {
			// A different row discovers the drain while both readers wait.
			publisher := []byte("publisher")
			_, err := peer.Lock(ctx, table, [][]byte{{2}}, publisher, opts)
			require.ErrorIs(t, err, ErrLockTableOwnerChanged)
			require.NoError(t, peer.Unlock(ctx, publisher, timestamp.Timestamp{}))
		}
		close(release)
		first, second := <-results, <-results
		require.Equal(t, int32(1), calls.Load())
		for _, r := range []outcome{first, second} {
			err := r.err
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged), err)
			if !fenceLeader {
				require.ErrorIs(t, err, ErrLockTableOwnerChanged)
			}
			require.Equal(t, fenceLeader && r.id == leaderID, moerr.IsLockTableBindChangedForFencedTxn(err), "%v", err)
		}
		if bytes.Equal(firstID, secondID) {
			ids = ids[:1]
		}
		for _, id := range ids {
			_, err = peer.Lock(ctx, table, rows, id, opts)
			if fenceLeader && string(id) == leaderID {
				require.True(t, moerr.IsLockTableBindChangedForFencedTxn(err))
			} else {
				require.NoError(t, err)
			}
		}
		for _, id := range ids {
			require.NoError(t, peer.Unlock(ctx, id, timestamp.Timestamp{}))
		}
	}, func(cfg *Config) {
		cfg.EnableRemoteLocalProxy = true
		cfg.KeepRemoteLockDuration.Duration = time.Minute
	})
}

func TestProxyHandoffRollbackAfterSiblingRejection(t *testing.T) {
	runLockServiceTestsWithAdjustConfig(t, []string{"s1", "s2"}, 10*time.Second, func(alloc *lockTableAllocator, ss []*service) {
		owner, peer := ss[0], ss[1]
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		const table = 87
		rows := [][]byte{{1}}
		_, err := owner.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		cached, err := peer.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		proxy := cached.(*localLockTableProxy)
		remote := proxy.remote.(*remoteLockTable)
		transport := remote.client
		grant := make(chan struct{})
		release := make(chan struct{})
		remote.client = &forwardTestClient{Client: transport, send: func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
			resp, e := transport.Send(ctx, req)
			if req.Method == pb.Method_Lock && string(req.Lock.TxnID) == "alpha" && e == nil {
				// Hold the real grant until beta has joined the shared request.
				close(grant)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return resp, e
		}}
		a, b := []byte("alpha"), []byte("beta")
		shared := newTestRowSharedOptions()
		shared.SnapShotTs, _ = peer.clock.Now()
		results := make(chan error, 2)
		go func(opts pb.LockOptions) { _, e := peer.Lock(ctx, table, rows, a, opts); results <- e }(shared)
		select {
		case <-grant:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		alloc.setRestartService("s1")
		require.Eventually(t, func() bool { return owner.isStatus(pb.Status_ServiceLockWaiting) }, 5*time.Second, 20*time.Millisecond)
		shared.SnapShotTs, _ = peer.clock.Now()
		go func() { _, e := peer.Lock(ctx, table, rows, b, shared); results <- e }()
		require.Eventually(t, func() bool {
			proxy.mu.Lock()
			defer proxy.mu.Unlock()
			ops := proxy.mu.holders[string(rows[0])]
			return ops != nil && len(ops.txns) == 2
		}, 2*time.Second, time.Millisecond)
		exclusive := newTestRowExclusiveOptions()
		exclusive.SnapShotTs = shared.SnapShotTs
		_, e := peer.Lock(ctx, table, [][]byte{{2}}, b, exclusive)
		require.True(t, moerr.IsMoErrCode(e, moerr.ErrRetryForCNRollingRestart), "expected owner drain rejection, got %v", e)
		close(release)
		one, two := <-results, <-results
		require.NoError(t, one)
		require.NoError(t, two)
		require.NoError(t, peer.Unlock(ctx, a, timestamp.Timestamp{}))
		require.True(t, owner.activeTxnHolder.hasActiveTxn(b))
		// Advance only the source epoch. Rollback must use the original proxy
		// even after it is evicted from the source's table cache.
		require.Equal(t, 1, peer.observeAllocatorVersion("proxy-handoff", proxy.getBind().Version+1))
		require.True(t, peer.activeTxnHolder.isTxnFenced(b))
		require.NoError(t, peer.Unlock(ctx, b, timestamp.Timestamp{}))
		_, held, err := owner.tableGroups.get(0, table).getLockHolder(ctx, rows[0])
		require.NoError(t, err)
		require.False(t, held)
		require.False(t, owner.activeTxnHolder.hasActiveTxn(b))
	}, func(c *Config) { c.EnableRemoteLocalProxy = true; c.KeepRemoteLockDuration.Duration = time.Minute })
}

type cancelBeforeQueue struct {
	morpc.RPCClient
	beforeSend func()
}

func (c cancelBeforeQueue) Send(ctx context.Context, _ string, _ morpc.Message) (*morpc.Future, error) {
	c.beforeSend()
	return nil, ctx.Err()
}

func TestOwnerChangeCanceledBeforeEnqueue(t *testing.T) {
	runLockServiceTests(t, []string{"owner", "peer"}, func(_ *lockTableAllocator, nodes []*service) {
		owner, peer := nodes[0], nodes[1]
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		const table = 912
		rows, id := [][]byte{{1}}, []byte("canceled")
		_, err := owner.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		l, err := peer.getLockTableWithCreate(ctx, 0, table, rows, pb.Sharding_None)
		require.NoError(t, err)
		remote := l.(*remoteLockTable)
		base := remote.client.(*client)
		remote.client = &client{service: base.service, logger: base.logger, cluster: base.cluster,
			client: cancelBeforeQueue{beforeSend: func() {
				next := remote.getBind()
				next.ServiceID = peer.serviceID
				next.Version++
				peer.handleBindChanged(next)
				cancel()
			}}}
		defer peer.Unlock(t.Context(), id, timestamp.Timestamp{})
		_, err = peer.Lock(ctx, table, rows, id, newTestRowExclusiveOptions())
		require.ErrorIs(t, err, context.Canceled)
		// No request was queued, so the same transaction can use the new owner.
		result, err := peer.Lock(t.Context(), table, rows, id, newTestRowExclusiveOptions())
		require.NoError(t, err)
		require.Equal(t, peer.serviceID, result.LockedOn.ServiceID)
	})
}

// Exercise the detector on a real table. Only the B -> A seed is needed;
// suppress reverse checks so they cannot resolve the cycle before each barrier.
func runDeadlockWaitRace(t *testing.T, test func(context.Context, *service, *localLockTable, []byte, []byte)) {
	t.Helper()
	getRunner(false)(t, 1, func(ctx context.Context, s *service, lt *localLockTable) {
		a, b := []byte("t1"), []byte("t2")
		require.Greater(t, deadlockVictimRank(a), deadlockVictimRank(b))
		d := s.deadlockDetector
		d.mu.Lock()
		d.mu.preCheckFunc = func(_ []byte, txn pb.WaitTxn) error {
			if !bytes.Equal(txn.TxnID, a) {
				return ErrDeadlockCheckBusy
			}
			return nil
		}
		d.mu.Unlock()
		mustAddTestLock(t, ctx, s, 1, a, newTestRows(1), pb.Granularity_Row)
		mustAddTestLock(t, ctx, s, 1, b, newTestRows(2), pb.Granularity_Row)
		defer s.Unlock(ctx, a, timestamp.Timestamp{})
		defer s.Unlock(ctx, b, timestamp.Timestamp{})
		test(ctx, s, lt, a, b)
	})
}

func deadlockWaitLock(ctx context.Context, s *service, txn []byte, row byte) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := s.Lock(ctx, 1, newTestRows(row), txn, newTestRowExclusiveOptions())
		result <- err
	}()
	return result
}

func TestDeadlockLateAbortAfterWake(t *testing.T) {
	runDeadlockWaitRace(t, func(ctx context.Context, s *service, lt *localLockTable, a, b []byte) {
		d := s.deadlockDetector
		abort := d.waitTxnAbortFunc
		victim := make(chan []byte, 1)
		resumeAbort, aborted := make(chan struct{}), make(chan struct{})
		releaseAbort := sync.OnceFunc(func() { close(resumeAbort) })
		defer releaseAbort()
		d.waitTxnAbortFunc = func(txn pb.WaitTxn, err error) {
			victim <- txn.TxnID
			<-resumeAbort
			abort(txn, err)
			close(aborted)
		}
		awake, resumeWait := make(chan struct{}), make(chan struct{})
		releaseWait := sync.OnceFunc(func() { close(resumeWait) })
		defer releaseWait()
		lt.options.afterWait = func(c *lockContext) func() {
			return func() {
				if c.w.isTxn(a) {
					close(awake)
					<-resumeWait
				}
			}
		}
		waitA := deadlockWaitLock(ctx, s, a, 2)
		waitWaiters(t, s, 1, newTestRows(2)[0], 1)
		ctxB, cancelB := context.WithCancel(ctx)
		defer cancelB()
		waitB := deadlockWaitLock(ctxB, s, b, 1)
		select {
		case id := <-victim:
			require.Equal(t, a, id)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cancelB()
		require.ErrorIs(t, <-waitB, context.Canceled)
		require.NoError(t, s.Unlock(ctx, b, timestamp.Timestamp{}))
		select {
		case <-awake:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		releaseAbort()
		<-aborted
		releaseWait()
		err := <-waitA
		// A nil result must imply ownership, even if a late abort raced
		// with the successful wake-up.
		probe := []byte("probe")
		defer s.Unlock(ctx, probe, timestamp.Timestamp{})
		opts := newTestRowExclusiveOptions()
		opts.Policy = pb.WaitPolicy_FastFail
		_, probeErr := s.Lock(ctx, 1, newTestRows(2), probe, opts)
		if err == nil {
			require.ErrorIs(t, probeErr, ErrLockConflict, "two exclusive lock calls reported success")
		}
		require.ErrorIs(t, err, ErrDeadLockDetected)
		require.NoError(t, probeErr)
	})
}

func TestDeadlockDiscardsCanceledSeed(t *testing.T) {
	runDeadlockWaitRace(t, func(ctx context.Context, s *service, lt *localLockTable, a, b []byte) {
		d := s.deadlockDetector
		d.edgeService = unknownWaitEdges{d.edgeService}
		fetch := d.waitTxnsFetchFunc
		started, resume := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(resume) })
		defer release()
		pause := sync.OnceFunc(func() { close(started); <-resume })
		d.waitTxnsFetchFunc = func(ctx context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
			pause()
			return fetch(ctx, txn, w)
		}
		ctxA, cancelA := context.WithCancel(ctx)
		defer cancelA()
		waitA := deadlockWaitLock(ctxA, s, a, 2)
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cancelA()
		require.ErrorIs(t, <-waitA, context.Canceled)
		waitWaiters(t, s, 1, newTestRows(2)[0], 0)
		mustAddTestLock(t, ctx, s, 1, a, newTestRows(3), pb.Granularity_Row)
		// These two waits never overlap. Both transactions are still live.
		waitB := deadlockWaitLock(ctx, s, b, 1)
		waitWaiters(t, s, 1, newTestRows(1)[0], 1)
		release()
		require.Eventually(t, func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			_, active := d.mu.activeCheckTxn[string(a)]
			return !active
		}, 5*time.Second, time.Millisecond)
		_, err := s.Lock(ctx, 1, newTestRows(4), a, newTestRowExclusiveOptions())
		require.NoError(t, s.Unlock(ctx, a, timestamp.Timestamp{}))
		require.NoError(t, <-waitB)
		require.NoError(t, err)
	})
}

// The abort can also race a failed wait. Keep the error that actually ended
// that wait instead of replacing it with the subsequent deadlock notification.
func TestDeadlockLateAbortPreservesWaitError(t *testing.T) {
	runDeadlockWaitRace(t, func(ctx context.Context, s *service, lt *localLockTable, a, _ []byte) {
		lt.options.afterWait = func(c *lockContext) func() {
			return func() {
				c.txn.abort(c.w.txn, ErrDeadLockDetected, s.deadlockDetector)
			}
		}
		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		result := deadlockWaitLock(waitCtx, s, a, 2)
		waitWaiters(t, s, 1, newTestRows(2)[0], 1)
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
	})
}

func TestDeadlockDepartedReaderPrefix(t *testing.T) {
	getRunner(false)(t, 1, func(ctx context.Context, s *service, lt *localLockTable) {
		r, a, b := []byte("reader"), []byte("t1"), []byte("t2")
		d := s.deadlockDetector
		var ready atomic.Bool
		d.mu.Lock()
		d.mu.preCheckFunc = func(holder []byte, _ pb.WaitTxn) error {
			// Model deduplication keeping only the first holder on each scan.
			if !ready.Load() || !bytes.Equal(holder, r) {
				return ErrDeadlockCheckBusy
			}
			return nil
		}
		d.mu.Unlock()
		for _, id := range [][]byte{r, a, b} {
			defer s.Unlock(ctx, id, timestamp.Timestamp{})
		}
		for i, id := range [][]byte{a, b} {
			for _, reader := range [][]byte{r, id} {
				_, err := s.Lock(ctx, 1, newTestRows(byte(i+1)), reader, newTestRowSharedOptions())
				require.NoError(t, err)
			}
		}
		waitA := deadlockWaitLock(ctx, s, a, 2)
		waitB := deadlockWaitLock(ctx, s, b, 1)
		for _, row := range []byte{1, 2} {
			waitWaiters(t, s, 1, newTestRows(row)[0], 1)
		}
		func() {
			lt.events.mu.Lock()
			defer lt.events.mu.Unlock()
			require.Len(t, lt.events.mu.blockedWaiters, 2)
			for _, w := range lt.events.mu.blockedWaiters {
				require.Len(t, w.waitFor, 2)
				if bytes.Equal(w.waitFor[1], r) {
					w.waitFor[0], w.waitFor[1] = w.waitFor[1], w.waitFor[0]
				}
				require.Equal(t, r, w.waitFor[0])
			}
		}()
		require.NoError(t, s.Unlock(ctx, r, timestamp.Timestamp{}))
		ready.Store(true)
		select {
		case err := <-waitA:
			require.ErrorIs(t, err, ErrDeadLockDetected)
		case err := <-waitB:
			t.Fatalf("wrong victim: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("departed reader masked the live cycle")
		}
		require.NoError(t, s.Unlock(ctx, a, timestamp.Timestamp{}))
		require.NoError(t, <-waitB)
	})
}

func TestDeadlockExpiredIntermediateWait(t *testing.T) {
	getRunner(false)(t, 1, func(ctx context.Context, s *service, lt *localLockTable) {
		a, b, c := []byte("t2"), []byte("t3"), []byte("t1")
		for i, id := range [][]byte{a, b, c} {
			mustAddTestLock(t, ctx, s, 1, id, newTestRows(byte(i+1)), pb.Granularity_Row)
			defer s.Unlock(ctx, id, timestamp.Timestamp{})
		}
		d := s.deadlockDetector
		var checked atomic.Bool
		d.mu.Lock()
		d.mu.preCheckFunc = func(_ []byte, txn pb.WaitTxn) error {
			if !bytes.Equal(txn.TxnID, a) || !checked.CompareAndSwap(false, true) {
				return ErrDeadlockCheckBusy
			}
			return nil
		}
		d.mu.Unlock()
		d.edgeService = unknownWaitEdges{d.edgeService}
		fetch := d.waitTxnsFetchFunc
		seen, resume := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(resume) })
		defer release()
		pause := sync.OnceFunc(func() { close(seen); <-resume })
		d.waitTxnsFetchFunc = func(ctx context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
			ok, err := fetch(ctx, txn, w)
			if bytes.Equal(txn.TxnID, a) {
				pause()
			}
			return ok, err
		}
		ctxC, cancel := context.WithCancel(ctx)
		defer cancel()
		defer cancel()
		waitC := deadlockWaitLock(ctxC, s, c, 1)
		waitWaiters(t, s, 1, newTestRows(1)[0], 1)
		waitA := deadlockWaitLock(ctx, s, a, 2)
		select {
		case <-seen:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		// The B -> A seed stays live. A -> C ends before C -> B starts.
		cancel()
		require.ErrorIs(t, <-waitC, context.Canceled)
		waitWaiters(t, s, 1, newTestRows(1)[0], 0)
		mustAddTestLock(t, ctx, s, 1, c, newTestRows(5), pb.Granularity_Row)
		// C is blocked again, but on an unrelated holder. Checking just its
		// blocked list would kill this new operation.
		other := []byte("other")
		mustAddTestLock(t, ctx, s, 1, other, newTestRows(6), pb.Granularity_Row)
		defer s.Unlock(ctx, other, timestamp.Timestamp{})
		nextC := deadlockWaitLock(ctx, s, c, 6)
		waitWaiters(t, s, 1, newTestRows(6)[0], 1)
		waitB := deadlockWaitLock(ctx, s, b, 3)
		waitWaiters(t, s, 1, newTestRows(3)[0], 1)
		release()
		require.Eventually(t, func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			_, active := d.mu.activeCheckTxn[string(a)]
			return !active
		}, 5*time.Second, time.Millisecond)
		require.NoError(t, s.Unlock(ctx, other, timestamp.Timestamp{}))
		require.NoError(t, <-nextC)
		_, err := s.Lock(ctx, 1, newTestRows(4), c, newTestRowExclusiveOptions())
		require.NoError(t, s.Unlock(ctx, c, timestamp.Timestamp{}))
		require.NoError(t, <-waitB)
		require.NoError(t, s.Unlock(ctx, b, timestamp.Timestamp{}))
		require.NoError(t, <-waitA)
		require.NoError(t, err)
	})
}

// Requeueing behind the same holder creates a new wait generation. A stale
// edge from the earlier row must not make this look like the old cycle.
func TestDeadlockSameHolderReplacementWait(t *testing.T) {
	getRunner(false)(t, 1, func(ctx context.Context, s *service, _ *localLockTable) {
		a, b, c := []byte("t2"), []byte("t3"), []byte("t1")
		mustAddTestLock(t, ctx, s, 1, a, newTestRows(1), pb.Granularity_Row)
		mustAddTestLock(t, ctx, s, 1, a, newTestRows(4), pb.Granularity_Row)
		mustAddTestLock(t, ctx, s, 1, b, newTestRows(2), pb.Granularity_Row)
		mustAddTestLock(t, ctx, s, 1, c, newTestRows(3), pb.Granularity_Row)
		defer func() {
			_ = s.Unlock(ctx, a, timestamp.Timestamp{})
			_ = s.Unlock(ctx, b, timestamp.Timestamp{})
			_ = s.Unlock(ctx, c, timestamp.Timestamp{})
		}()

		d := s.deadlockDetector
		var checked atomic.Bool
		d.mu.Lock()
		d.mu.preCheckFunc = func(_ []byte, txn pb.WaitTxn) error {
			if bytes.Equal(txn.TxnID, a) && checked.CompareAndSwap(false, true) {
				return nil
			}
			return ErrDeadlockCheckBusy
		}
		d.mu.Unlock()

		d.edgeService = unknownWaitEdges{d.edgeService}
		fetch := d.waitTxnsFetchFunc
		seedSeen, resumeSeed := make(chan struct{}), make(chan struct{})
		edgeSeen, resumeEdge := make(chan struct{}), make(chan struct{})
		releaseSeed := sync.OnceFunc(func() { close(resumeSeed) })
		releaseEdge := sync.OnceFunc(func() { close(resumeEdge) })
		defer releaseSeed()
		defer releaseEdge()
		d.waitTxnsFetchFunc = func(ctx context.Context, txn pb.WaitTxn, w *waiters) (bool, error) {
			ok, err := fetch(ctx, txn, w)
			if bytes.Equal(txn.TxnID, a) {
				select {
				case <-seedSeen:
				default:
					close(seedSeen)
					<-resumeSeed
				}
			}
			if bytes.Equal(txn.TxnID, c) {
				select {
				case <-edgeSeen:
				default:
					close(edgeSeen)
					<-resumeEdge
				}
			}
			return ok, err
		}

		ctxC, cancelC := context.WithCancel(ctx)
		defer cancelC()
		waitC := deadlockWaitLock(ctxC, s, c, 1)
		waitWaiters(t, s, 1, newTestRows(1)[0], 1)
		ctxA, cancelA := context.WithCancel(ctx)
		defer cancelA()
		waitA := deadlockWaitLock(ctxA, s, a, 2)
		select {
		case <-seedSeen:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cancelC()
		require.ErrorIs(t, <-waitC, context.Canceled)
		waitWaiters(t, s, 1, newTestRows(1)[0], 0)

		ctxB, cancelB := context.WithCancel(ctx)
		defer cancelB()
		waitB := deadlockWaitLock(ctxB, s, b, 3)
		waitWaiters(t, s, 1, newTestRows(3)[0], 1)
		releaseSeed()
		select {
		case <-edgeSeen:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		cancelB()
		require.ErrorIs(t, <-waitB, context.Canceled)
		waitWaiters(t, s, 1, newTestRows(3)[0], 0)
		ctxC, cancel := context.WithCancel(ctx)
		defer cancel()
		waitC = deadlockWaitLock(ctxC, s, c, 4)
		waitWaiters(t, s, 1, newTestRows(4)[0], 1)
		releaseEdge()
		require.Eventually(t, func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			_, active := d.mu.activeCheckTxn[string(a)]
			return !active
		}, 5*time.Second, time.Millisecond)
		cancelA()
		require.ErrorIs(t, <-waitA, context.Canceled)
		require.NoError(t, s.Unlock(ctx, a, timestamp.Timestamp{}))
		require.NoError(t, <-waitC)
		require.NoError(t, s.Unlock(ctx, c, timestamp.Timestamp{}))
		require.NoError(t, s.Unlock(ctx, b, timestamp.Timestamp{}))
	})
}

// BenchmarkDeadlockCheckHotRow measures contention without a cycle: every
// transaction acquires just one row, so no traversal can find a deadlock.
func BenchmarkDeadlockCheckHotRow(b *testing.B) {
	// The deeper queue also exercises waits that outlast the first batch.
	for _, tc := range []struct {
		name              string
		remoteParallelism int
	}{{"local", 0}, {"remote", 16}, {"remote-backlog", 80}} {
		b.Run(tc.name, func(b *testing.B) {
			defer defaultLazyCheckDuration.Store(defaultLazyCheckDuration.Load())
			runLockServiceTestsWithLevel(b, zapcore.ErrorLevel, []string{"s1", "s2"}, 10*time.Second,
				func(_ *lockTableAllocator, services []*service) {
					s := services[0]
					rows := [][]byte{{1}}
					ctx := context.Background()
					if tc.remoteParallelism > 0 {
						// Establish the binding on the other CN before timing the contenders.
						id := []byte("owner")
						_, err := s.Lock(ctx, 10, rows, id, newTestRowExclusiveOptions())
						require.NoError(b, err)
						require.NoError(b, s.Unlock(ctx, id, timestamp.Timestamp{}))
						s = services[1]
						b.SetParallelism(tc.remoteParallelism)
					}
					samples := make([]int64, b.N)
					var seq atomic.Uint64
					b.ReportAllocs()
					b.ResetTimer()
					b.RunParallel(func(p *testing.PB) {
						for p.Next() {
							j := seq.Add(1)
							start := time.Now()
							id := buf.Uint64ToBytes(j)
							if _, err := s.Lock(ctx, 10, rows, id, newTestRowExclusiveOptions()); err != nil {
								b.Error(err)
								return
							}
							if err := s.Unlock(ctx, id, timestamp.Timestamp{}); err != nil {
								b.Error(err)
								return
							}
							samples[j-1] = time.Since(start).Nanoseconds()
						}
					})
					b.StopTimer()
					slices.Sort(samples)
					b.ReportMetric(float64(samples[b.N/2]), "p50-ns")
					b.ReportMetric(float64(samples[b.N*99/100]), "p99-ns")
				}, func(cfg *Config) {
					defaultLazyCheckDuration.Store(5 * time.Second)
					cfg.TxnIterFunc = func(fn func([]byte) bool) {}
				})
		})
	}
}
