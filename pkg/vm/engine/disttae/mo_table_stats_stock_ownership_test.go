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

package disttae

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/stretchr/testify/require"
)

// A second tableStatsExecutor round can start while a previous round's alpha
// workers are still in flight: the cron framework holds the mo_table_stats
// concurrency limit through async-task rows, and a heartbeat expiry, restart
// catch-up or trigger racing the row update re-runs the executor for the same
// dynamicCtx (issue #27702 observed such an overlap on a loaded CI runner: an
// ants worker writing tbls[i].pState while getChangedTableList appended to the
// same backing array through runtime.growslice). Both scenarios below drive
// runStatsCollectionRound, the per-tick handoff production function of
// tableStatsExecutor itself, so the fix has to keep this exact test green:
// aliasing the stock inside that production function is what turns the race
// detector red on the assigned base.
func TestTableStatsExecutorDetachesStockFromAlphaTask(t *testing.T) {
	ctx := context.Background()

	newFixture := func(t *testing.T) *dynamicCtx {
		eng := &Engine{}
		require.NoError(t, initMoTableStatsConfig(ctx, eng))
		t.Cleanup(func() {
			require.NoError(t, eng.Close())
		})
		// The pairs below must skip subscribeTable (a bare engine has no
		// backend), so this fixture itself is the queue consumer and sends
		// exactly one Done per pair, the count alphaTask's errWaitToReceive
		// expects. launchTask becomes a no-op so no production beta task
		// consumes d.tblQueue: betaTask's own onlyUpdateTS batch path sends a
		// second Done per such pair, a separate latent behavior this test
		// avoids.
		eng.dynamicCtx.launchTask = func(string) error { return nil }
		// With no beta reported running, alphaTask returns timeout=true one
		// tick after a tiny batch (the not-running-beta shortcut in its
		// len(tbls)==0 branch), and a descheduled test goroutine would turn
		// even the correctly fixed implementation flaky. Represent the
		// fixture's active consumer as the running beta task: the round then
		// ends only through the consumer's Done's (all processed) or its
		// cancellation, never through the not-running-beta shortcut.
		eng.dynamicCtx.Lock()
		eng.dynamicCtx.beta.running = true
		eng.dynamicCtx.Unlock()
		return &eng.dynamicCtx
	}

	// cap == len: the growing appends of the overlapping collector round must
	// first rewrite in place and then copy the old elements, covering both the
	// append writes and the runtime.growslice read of the CI report.
	fillStock := func(d *dynamicCtx, pairs int) {
		d.Lock()
		defer d.Unlock()
		d.tableStock.tbls = make([]tablePair, 0, pairs)
		for i := range pairs {
			d.tableStock.tbls = append(d.tableStock.tbls, tablePair{
				valid:        true,
				onlyUpdateTS: true,
				acc:          int64(i + 1),
				db:           2,
				tbl:          3,
				dbName:       "d",
				tblName:      fmt.Sprintf("t%d", i),
			})
		}
	}

	// collectorRound reproduces what another tableStatsExecutor invocation does
	// to the shared stock: the pre-existing round's cleanTableStock, then a
	// prepare-style getChangedTableList append.
	collectorRound := func(d *dynamicCtx, pairs int) {
		d.cleanTableStock()
		for i := range pairs {
			d.Lock()
			d.tableStock.tbls = append(d.tableStock.tbls, tablePair{
				valid:        true,
				onlyUpdateTS: true,
				acc:          int64(100 + i),
			})
			d.Unlock()
		}
	}

	type roundResult struct {
		timeout bool
		err     error
	}

	// runRound starts one production collection round with its own
	// cancellation and registers a joined cleanup, so every round is canceled
	// and waited for before its fixture engine closes and no collector
	// goroutine outlives the test, whatever its assertions did.
	runRound := func(t *testing.T, ctx context.Context, d *dynamicCtx) (context.CancelFunc, <-chan roundResult) {
		roundCtx, roundCancel := context.WithCancel(ctx)
		done := make(chan roundResult, 1)
		go func() {
			timeout, err := d.runStatsCollectionRound(roundCtx, "")
			done <- roundResult{timeout: timeout, err: err}
			close(done)
		}()

		t.Cleanup(func() {
			roundCancel()
			<-done
		})

		return roundCancel, done
	}

	// takeProducedPair is the phase barrier: receiving one produced pair
	// proves its worker entered, wrote the tablePair element it was handed
	// (the payload error channel is set) and completed its transmission, while
	// the collection round itself is still running. Batch transmission
	// markers carry valid == false and are skipped.
	takeProducedPair := func(t *testing.T, d *dynamicCtx) tablePair {
		deadline := time.After(time.Minute)
		for {
			select {
			case tbl := <-d.tblQueue:
				if !tbl.valid {
					continue
				}
				require.NotNil(t, tbl.errChan,
					"a produced pair must carry the worker's write")
				return tbl
			case <-deadline:
				t.Fatal("no produced tablePair arrived")
				return tablePair{}
			}
		}
	}

	// stockAfter asserts the post-round stock under the collector's locking
	// discipline: no alpha write may have escaped into it - a worker element
	// write landing in tableStock is the lost-update half of the reported bug.
	stockAfter := func(t *testing.T, d *dynamicCtx, pairs int) {
		d.Lock()
		stock := append([]tablePair(nil), d.tableStock.tbls...)
		d.Unlock()
		require.Len(t, stock, pairs)
		for i := range stock {
			require.Zero(t, stock[i].alphaOrder)
			require.Nil(t, stock[i].errChan)
			require.True(t, stock[i].valid)
			require.True(t, stock[i].onlyUpdateTS)
		}
	}

	t.Run("collects a round while another collector mutates the stock", func(t *testing.T) {
		d := newFixture(t)
		fillStock(d, 2)

		_, roundDone := runRound(t, ctx, d)

		// one produced pair proves a worker already wrote and transmitted its
		// element while the round and the second worker are still in flight
		first := takeProducedPair(t, d)

		// the overlapping collector round runs while the second produced pair
		// is still in flight; under -race this is the interleaving observed by
		// CI and must stay race-free once the production handoff detaches the
		// stock
		collectorRound(d, 9)

		second := takeProducedPair(t, d)
		first.Done(nil)
		second.Done(nil)

		select {
		case result := <-roundDone:
			require.False(t, result.timeout, "the round must complete, not time out")
			require.NoError(t, result.err)
		case <-time.After(time.Minute):
			t.Fatal("collection round did not complete")
		}

		stockAfter(t, d, 9)
	})

	t.Run("cancellation of an in-flight round reports ctx error", func(t *testing.T) {
		d := newFixture(t)
		fillStock(d, 1)

		alphaCancel, roundDone := runRound(t, ctx, d)

		// the phase barrier guarantees the worker produced its pair and the
		// round is in flight when the executor-like cancellation fires
		takeProducedPair(t, d)

		collectorRound(d, 7)
		alphaCancel()

		select {
		case result := <-roundDone:
			require.ErrorIs(t, result.err, context.Canceled)
		case <-time.After(time.Minute):
			t.Fatal("canceled collection round did not return")
		}

		stockAfter(t, d, 7)
	})
}

// stockPair creates distinct metadata and a partition-state identity without
// starting a subscription. The snapshot owns elements, not a clone of the
// partition object they identify.
func stockOwnershipPair(id int) tablePair {
	return tablePair{
		valid: true, onlyUpdateTS: true,
		acc: int64(id + 1), db: int64(id + 10), tbl: int64(id + 100),
		dbName: fmt.Sprintf("d%d", id), tblName: fmt.Sprintf("t%d", id),
		relKind: "r", pkSequence: id % 3,
		snapshot: types.BuildTS(int64(id+1), uint32(id%8)),
		pState:   &logtailreplay.PartitionState{},
	}
}

// Enumerate every length-four legal operation history (6^4 = 1296). Histories
// differ in stock growth/reallocation, in-place cleanup/reuse, another round's
// admission, mutation by earlier/later owners, or an invocation-local append.
// Compare the actual snapshots and collector stock with independently copied
// model slices at every step. The same operations are used by prepare,
// cleanTableStock and alpha's per-round local element writes.
func TestTableStockOwnershipHistories(t *testing.T) {
	actions := []string{"admit-round", "oldest-worker-write", "latest-worker-write", "collector-append", "collector-clean-reuse", "worker-append"}
	for a := range actions {
		for b := range actions {
			for c := range actions {
				for e := range actions {
					t.Run(fmt.Sprintf("%s/%s/%s/%s", actions[a], actions[b], actions[c], actions[e]), func(t *testing.T) {
						d := &dynamicCtx{}
						d.tableStock.tbls = make([]tablePair, 3, 5)
						for i := range d.tableStock.tbls {
							d.tableStock.tbls[i] = stockOwnershipPair(i)
						}
						clone := func(p []tablePair) []tablePair {
							r := make([]tablePair, len(p))
							copy(r, p)
							return r
						}
						modelStock := clone(d.tableStock.tbls)
						rounds := [][]tablePair{d.snapshotTableStock()}
						modelRounds := [][]tablePair{clone(modelStock)}
						marker := make(chan alphaError, 1)
						for step, action := range []int{a, b, c, e} {
							switch action {
							case 0:
								rounds = append(rounds, d.snapshotTableStock())
								modelRounds = append(modelRounds, clone(modelStock))
							case 1:
								if len(rounds[0]) > 0 {
									for _, pair := range []*tablePair{&rounds[0][0], &modelRounds[0][0]} {
										pair.valid = false
										pair.errChan = marker
										pair.pState = nil
									}
								}
							case 2:
								n := len(rounds) - 1
								if m := len(rounds[n]); m > 0 {
									for _, pair := range []*tablePair{&rounds[n][m-1], &modelRounds[n][m-1]} {
										pair.alphaOrder = 100 + step
										pair.errChan = marker
									}
								}
							case 3:
								pair := stockOwnershipPair(20 + step)
								d.Lock()
								d.tableStock.tbls = append(d.tableStock.tbls, pair)
								d.Unlock()
								modelStock = append(modelStock, pair)
							case 4:
								d.cleanTableStock()
								d.Lock()
								modelStock = modelStock[:0]
								for i := 0; i < 2+step%3; i++ {
									pair := stockOwnershipPair(100 + step*10 + i)
									d.tableStock.tbls = append(d.tableStock.tbls, pair)
									modelStock = append(modelStock, pair)
								}
								d.Unlock()
							case 5:
								n := len(rounds) - 1
								pair := stockOwnershipPair(200 + step)
								rounds[n] = append(rounds[n], pair)
								modelRounds[n] = append(modelRounds[n], pair)
							}
							d.Lock()
							observed := clone(d.tableStock.tbls)
							d.Unlock()
							require.Equal(t, modelStock, observed, "shared collector stock changed at step %d", step)
							for i := range rounds {
								require.Equal(t, modelRounds[i], rounds[i], "round %d lost its detached ownership at step %d", i, step)
							}
						}
					})
				}
			}
		}
	}
}

func TestTableStockSnapshotShape(t *testing.T) {
	for _, size := range []int{0, 1, 2, 127, 128, 499, 500, 501, 1000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			d := &dynamicCtx{}
			d.tableStock.tbls = make([]tablePair, size, size+8)
			for i := range d.tableStock.tbls {
				d.tableStock.tbls[i] = stockOwnershipPair(i)
			}
			snapshot := d.snapshotTableStock()
			require.Equal(t, d.tableStock.tbls, snapshot)
			require.Len(t, snapshot, size)
			require.Equal(t, size, cap(snapshot), "round must not retain collector spare capacity")
			if size != 0 {
				require.Same(t, d.tableStock.tbls[0].pState, snapshot[0].pState)
				require.NotSame(t, &d.tableStock.tbls[0], &snapshot[0])
			}
		})
	}
}

type stockRoundOutcome struct {
	timeout bool
	err     error
}

// Every test fixture launches actual alpha pool workers; the queue consumer
// supplies acknowledgements exactly once (like the main upstream backport).
// It deliberately omits production beta's separate onlyUpdateTS double-Done
// issue, which is outside this backing-array fix.
func newStockRoundFixture(t *testing.T, size, slack int) (*dynamicCtx, []tablePair) {
	t.Helper()
	eng := &Engine{}
	require.NoError(t, initMoTableStatsConfig(t.Context(), eng))
	t.Cleanup(func() { require.NoError(t, eng.Close()) })
	d := &eng.dynamicCtx
	d.launchTask = func(string) error { return nil }
	d.Lock()
	d.beta.running = true
	d.tableStock.tbls = make([]tablePair, size, size+slack)
	for i := range d.tableStock.tbls {
		d.tableStock.tbls[i] = stockOwnershipPair(i)
		// Include ineligible rows, preserving their exact original state.
		d.tableStock.tbls[i].valid = i%3 != 1
	}
	want := append([]tablePair(nil), d.tableStock.tbls...)
	d.Unlock()
	return d, want
}

func startStockRound(t *testing.T, d *dynamicCtx) (context.CancelFunc, <-chan stockRoundOutcome) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan stockRoundOutcome, 1)
	go func() {
		timeout, err := d.runStatsCollectionRound(ctx, "")
		done <- stockRoundOutcome{timeout, err}
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return cancel, done
}

func takeStockPair(t *testing.T, d *dynamicCtx) tablePair {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case pair := <-d.tblQueue:
			if pair.valid {
				require.NotNil(t, pair.errChan)
				return pair
			}
		case <-deadline:
			t.Fatal("alpha worker did not publish a valid pair")
			return tablePair{}
		}
	}
}

func waitStockRound(t *testing.T, done <-chan stockRoundOutcome) stockRoundOutcome {
	t.Helper()
	select {
	case outcome := <-done:
		return outcome
	case <-time.After(10 * time.Second):
		t.Fatal("alpha round did not terminate")
		return stockRoundOutcome{}
	}
}

func assertUnchangedStock(t *testing.T, d *dynamicCtx, want []tablePair) {
	t.Helper()
	d.Lock()
	got := append([]tablePair(nil), d.tableStock.tbls...)
	d.Unlock()
	require.Equal(t, want, got, "worker completion must not move collector-owned valid/pState/errChan/order fields")
}

// Deterministic non-race-detector red evidence: after actual production alpha
// workers have sent and the invocation has consumed acknowledgements, the old
// aliased handoff corrupts collector-owned elements. Waiting for termination
// before reading stock rules out a test-side concurrent read.
func TestStatsCollectionRoundRetainsCollectorStock(t *testing.T) {
	for _, size := range []int{1, 2, 7, 501} {
		for _, slack := range []int{0, 8} {
			for _, result := range []string{"success", "error", "cancel"} {
				t.Run(fmt.Sprintf("size=%d/slack=%d/%s", size, slack, result), func(t *testing.T) {
					d, want := newStockRoundFixture(t, size, slack)
					cancel, done := startStockRound(t, d)
					n := 0
					for _, pair := range want {
						if pair.valid {
							n++
						}
					}
					if result == "cancel" {
						takeStockPair(t, d)
						cancel()
						outcome := waitStockRound(t, done)
						require.False(t, outcome.timeout)
						require.ErrorIs(t, outcome.err, context.Canceled)
						assertUnchangedStock(t, d, want)
						return
					}
					seen := make(map[int64]bool, n)
					// On larger stocks the second batch can be submitted only
					// after the previous one joined its workers. Collect the
					// messages from actual workers, then acknowledge in reverse
					// order to exercise out-of-order completion via alphaOrder.
					pairs := make([]tablePair, 0, n)
					for len(pairs) < n {
						pair := takeStockPair(t, d)
						require.False(t, seen[pair.tbl], "duplicate worker payload")
						seen[pair.tbl] = true
						pairs = append(pairs, pair)
					}
					expectedErr := fmt.Errorf("consumer failed")
					for i := len(pairs) - 1; i >= 0; i-- {
						if result == "error" && i == len(pairs)-1 {
							pairs[i].Done(expectedErr)
						} else {
							pairs[i].Done(nil)
						}
					}
					outcome := waitStockRound(t, done)
					require.False(t, outcome.timeout)
					if result == "error" {
						require.ErrorIs(t, outcome.err, expectedErr)
					} else {
						require.NoError(t, outcome.err)
					}
					assertUnchangedStock(t, d, want)
				})
			}
		}
	}
}

func TestStatsCollectionShutdownJoinsPrivateRound(t *testing.T) {
	d, want := newStockRoundFixture(t, 2, 8)
	_, done := startStockRound(t, d)
	takeStockPair(t, d)
	closed := make(chan struct{})
	go func() { d.Close(); close(closed) }()
	outcome := waitStockRound(t, done)
	require.ErrorIs(t, outcome.err, context.Canceled)
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("stats Close did not join the alpha workers")
	}
	assertUnchangedStock(t, d, want)
	timedOut, err := d.runStatsCollectionRound(t.Context(), "")
	require.False(t, timedOut)
	require.ErrorIs(t, err, context.Canceled)
	assertUnchangedStock(t, d, want)
}
