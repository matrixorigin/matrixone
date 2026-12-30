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

package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_7"
	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions/v4_0_8"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestDoCheckUpgradeRetainsInterruptedTarget(t *testing.T) {
	for _, state := range []int32{versions.StateCreated, versions.StateUpgradingTenant, versions.StateReady} {
		t.Run(fmt.Sprint(state), func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) {
				old := newTestVersionHandler("4.0.11", "4.0.10", versions.Yes, versions.Yes, 2)
				final := newTestVersionHandler("4.0.12", "4.0.11", versions.No, versions.Yes, 1)
				target := old.Metadata()
				target.State = versions.StateCreated
				exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
					switch {
					case strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables"):
						return newBootstrapStringResult("mo_catalog"), nil
					case sql == versions.LatestVersionSQL:
						return recoveryVersionResult(t, target), nil
					case strings.Contains(sql, "from mo_upgrade"):
						total, ready := int32(0), int32(0)
						if state == versions.StateUpgradingTenant {
							total, ready = 2, 1
						} else if state == versions.StateReady {
							total, ready = 2, 2
						}
						return ownRecoveryResult(t, buildUpgradeVersionResult(10, state, "4.0.10", "4.0.11", 2, 0, versions.Yes, versions.Yes, total, ready)), nil
					default:
						return executor.Result{}, fmt.Errorf("unexpected SQL (must not create a new route): %s", sql)
					}
				}, &testTxnOperator{})
				s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, exec,
					func(s *service) { s.handles = []VersionHandle{old, final} })
				t.Cleanup(s.stopper.Stop)
				require.NoError(t, s.doCheckUpgrade(t.Context()))
				require.False(t, s.upgrade.finalVersionCompleted.Load())
				require.Zero(t, old.callHandleClusterUpgrade.Load())
				require.Zero(t, final.callHandleClusterUpgrade.Load())
			})
		})
	}
}

// Retained handler identities must match rows written by released binaries.
// Use the production registration, not a synthetic offset-zero replacement.
func TestDoCheckUpgradeRetainsInterruptedPublishedTargets(t *testing.T) {
	for _, test := range []struct {
		from, to string
		offset   uint32
		reads    int
	}{
		{"4.0.5", "4.0.6", 5, 1},
		{"4.0.8", "4.0.9", 1, 2},
	} {
		t.Run(test.to, func(t *testing.T) {
			for _, state := range []int32{versions.StateCreated, versions.StateUpgradingTenant, versions.StateReady} {
				t.Run(fmt.Sprint(state), func(t *testing.T) {
					runtime.RunTest("", func(runtime.Runtime) {
						target := versions.Version{Version: test.to, VersionOffset: test.offset, State: versions.StateCreated}
						var routeReads int
						exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
							switch {
							case strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables"):
								return newBootstrapStringResult("mo_catalog"), nil
							case sql == versions.LatestVersionSQL:
								return recoveryVersionResult(t, target), nil
							case strings.Contains(sql, "from mo_upgrade"):
								routeReads++
								total, ready := int32(0), int32(0)
								if state == versions.StateUpgradingTenant {
									total, ready = 2, 1
								} else if state == versions.StateReady {
									total, ready = 2, 2
								}
								return ownRecoveryResult(t, buildUpgradeVersionResult(10, state, test.from, test.to, test.offset, 0, versions.Yes, versions.Yes, total, ready)), nil
							case strings.Contains(sql, "from mo_catalog.mo_cdc_task"):
								return executor.Result{}, nil
							default:
								return executor.Result{}, fmt.Errorf("must retain the interrupted published route: %s", sql)
							}
						}, &testTxnOperator{})
						s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, exec,
							func(s *service) { s.initUpgrade() })
						t.Cleanup(s.stopper.Stop)
						// Assert before invoking the checker so a regression fails the test
						// instead of terminating the process through its Fatal branch.
						require.True(t, s.canResumeUpgrade(target), "published offset must remain resumable")
						require.NoError(t, s.doCheckUpgrade(t.Context()))
						require.Equal(t, test.reads, routeReads, "startup must validate the retained route")
						require.False(t, s.upgrade.finalVersionCompleted.Load())
					})
				})
			}
		})
	}
}

func TestManualTenantUpgradeWaitsForRecoveredRoute(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		s, _ := newRecoveryTestService(t, versions.StateReady)
		s.exec = executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
			switch sql {
			case "select create_version from mo_account where account_id = 7":
				return newBootstrapStringResult("4.0.10"), nil
			case versions.LatestVersionSQL:
				return recoveryVersionResult(t, versions.Version{Version: "4.0.11", VersionOffset: 2}), nil
			default:
				return executor.Result{}, fmt.Errorf("must not upgrade a tenant past the retained route: %s", sql)
			}
		}, &testTxnOperator{})
		require.ErrorContains(t, s.UpgradeOneTenant(t.Context(), 7), "cluster latest version 4.0.11")
		require.Empty(t, s.mu.tenants)
		for _, handle := range s.handles {
			require.Zero(t, handle.(*testVersionHandle).callHandleTenantUpgrade.Load())
		}
	})
}

func TestUpgradeRecoveryRejectsUnsupportedCatalog(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		s, _ := newRecoveryTestService(t, versions.StateReady)
		for _, target := range []versions.Version{
			{Version: "4.0.10", VersionOffset: 1}, // Missing retained handler.
			{Version: "4.0.11", VersionOffset: 1}, // Changed handler offset.
			{Version: "4.0.12", VersionOffset: 0}, // Same-version offset recovery.
			{Version: "4.0.13", VersionOffset: 1}, // Never run a future target.
		} {
			require.False(t, s.canResumeUpgrade(target), "%+v", target)
		}
		for _, tc := range []struct {
			name   string
			from   string
			state  int32
			order  int32
			tenant int32
		}{
			{name: "invalid state", from: "4.0.10", state: 99},
			{name: "missing order", from: "4.0.10", order: 1},
			{name: "reverse step", from: "4.0.12"},
			{name: "unreachable handler", from: "4.0.9"},
			{name: "changed handler flags", from: "4.0.10", tenant: versions.Yes},
		} {
			t.Run(tc.name, func(t *testing.T) {
				txn := executor.NewMemTxnExecutor(func(string) (executor.Result, error) {
					return ownRecoveryResult(t, buildUpgradeVersionResult(10, tc.state, tc.from, "4.0.11", 2, tc.order, versions.Yes, tc.tenant, 0, 0)), nil
				}, &testTxnOperator{})
				err := s.checkUpgradeRecovery(s.handles[0].Metadata(), txn)
				require.ErrorContains(t, err, "cannot resume")
				var terminal *terminalUpgradeError
				require.ErrorAs(t, err, &terminal)
				calls := 0
				require.ErrorIs(t, retryRun(t.Context(), s.logger, "invalid-route", func(context.Context) error { calls++; return err }), err)
				require.Equal(t, 1, calls)
			})
		}
		txn := executor.NewMemTxnExecutor(func(string) (executor.Result, error) { return executor.Result{}, nil }, &testTxnOperator{})
		err := s.checkUpgradeRecovery(s.handles[0].Metadata(), txn)
		require.ErrorContains(t, err, "incomplete upgrade route")
		var terminal *terminalUpgradeError
		require.ErrorAs(t, err, &terminal)
	})
}

func TestUpgradePassRecoversBeforeAdvancing(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state int32
	}{
		{"cluster not started", versions.StateCreated},
		{"tenant pending", versions.StateUpgradingTenant},
		{"steps committed before version ready", versions.StateReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) {
				s, db := newRecoveryTestService(t, tc.state)
				pass := s.newUpgradePass(t.Context())
				if tc.state == versions.StateUpgradingTenant {
					completed, err := pass()
					require.NoError(t, err)
					require.False(t, completed)
					require.Zero(t, db.state.routes)
					require.Equal(t, versions.StateCreated, db.state.oldState)
					// A tenant worker commits the last retained task. No new route
					// may have been created while that task was outstanding.
					db.state.stepState = versions.StateReady
				}
				completed, err := pass()
				require.NoError(t, err)
				require.False(t, completed, "old-target completion is not binary-target completion")
				require.False(t, s.upgrade.finalVersionCompleted.Load())
				require.Equal(t, versions.StateReady, db.state.oldState)
				require.Equal(t, 1, db.state.routes)
				require.Equal(t, 1, db.state.steps)
				completed, err = pass()
				require.NoError(t, err)
				require.True(t, completed)
				require.Equal(t, versions.StateReady, db.state.finalState)
				// Re-entry after completion does not recreate steps or run handlers.
				completed, err = pass()
				require.NoError(t, err)
				require.True(t, completed)
				require.Equal(t, 1, db.state.steps)
			})
		})
	}
}

type deadlineCheckingExecutor struct {
	executor.SQLExecutor
	transactions int
}

func (e *deadlineCheckingExecutor) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("upgrade transaction has no deadline")
	}
	e.transactions++
	return e.SQLExecutor.ExecTxn(ctx, fn, opts)
}

func TestUpgradePassUsesPerTransactionDeadline(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		s, _ := newRecoveryTestService(t, versions.StateReady)
		checked := &deadlineCheckingExecutor{SQLExecutor: s.exec}
		s.exec = checked
		pass := s.newUpgradePass(context.Background())
		completed, err := pass()
		require.NoError(t, err)
		require.False(t, completed)
		completed, err = pass()
		require.NoError(t, err)
		require.True(t, completed)
		require.GreaterOrEqual(t, checked.transactions, 3)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = s.newUpgradePass(ctx)()
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestManualUpgradeRequiresCurrentReadyCatalog(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version versions.Version
		ok      bool
	}{
		{name: "current", version: versions.Version{Version: "4.0.12", VersionOffset: 1, State: versions.StateReady}, ok: true},
		{name: "older", version: versions.Version{Version: "4.0.11", VersionOffset: 2, State: versions.StateReady}},
		{name: "unfinished", version: versions.Version{Version: "4.0.12", VersionOffset: 1, State: versions.StateCreated}},
		{name: "different offset", version: versions.Version{Version: "4.0.12", VersionOffset: 2, State: versions.StateReady}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) {
				s, _ := newRecoveryTestService(t, versions.StateReady)
				s.exec = executor.NewMemExecutor(func(sql string) (executor.Result, error) {
					require.Contains(t, sql, "select version, version_offset, state from mo_version")
					return recoveryVersionResult(t, tc.version), nil
				})
				err := s.CheckManualUpgradeReadiness(context.Background())
				if tc.ok {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "enable auto-upgrade")
				}
			})
		})
	}
}

func TestUpgradeRecoveryRetainsMultiStepProgress(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprint(pending), func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) {
				prefix := newTestVersionHandler("4.0.10", "4.0.9", versions.Yes, versions.Yes, 1)
				old := &recoveryPrepareHandle{testVersionHandle: newTestVersionHandler("4.0.11", "4.0.10", versions.Yes, versions.No, 2)}
				final := newTestVersionHandler("4.0.12", "4.0.11", versions.No, versions.No, 1)
				steps := []versions.VersionUpgrade{
					{ID: 10, FromVersion: "4.0.9", ToVersion: "4.0.10", FinalVersion: "4.0.11", FinalVersionOffset: 2,
						UpgradeOrder: 0, State: versions.StateReady, UpgradeCluster: versions.Yes, UpgradeTenant: versions.Yes, TotalTenant: 2, ReadyTenant: 2},
					{ID: 11, FromVersion: "4.0.10", ToVersion: "4.0.11", FinalVersion: "4.0.11", FinalVersionOffset: 2,
						UpgradeOrder: 1, State: versions.StateCreated, UpgradeCluster: versions.Yes},
				}
				if pending {
					steps[0].State, steps[0].ReadyTenant = versions.StateUpgradingTenant, 1
				}
				var writes []string
				txn := executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
					sql = strings.Join(strings.Fields(sql), " ")
					switch {
					case strings.HasPrefix(sql, "select state from mo_version"):
						res := executor.NewMemResult([]types.Type{types.T_int32.ToType()}, mpool.MustNewZero())
						res.NewBatchWithRowCount(1)
						require.NoError(t, executor.AppendFixedRows(res, 0, []int32{versions.StateCreated}))
						return ownRecoveryResult(t, res.GetResult()), nil
					case strings.Contains(sql, "from mo_upgrade"):
						return recoveryRouteResult(t, steps), nil
					case strings.HasPrefix(sql, "update mo_upgrade"), strings.HasPrefix(sql, "update mo_version"):
						writes = append(writes, sql)
						return executor.Result{}, nil
					default:
						return executor.Result{}, fmt.Errorf("unexpected SQL: %s", sql)
					}
				}, &testTxnOperator{})
				s, _ := newRecoveryTestService(t, versions.StateReady)
				s.handles = []VersionHandle{prefix, old, final}
				require.NoError(t, s.checkUpgradeRecovery(old.Metadata(), txn))
				completed, _, _, err := s.performUpgrade(t.Context(), old.Metadata(), txn, 0)
				require.NoError(t, err)
				require.Equal(t, !pending, completed)
				require.Zero(t, prefix.callHandleClusterUpgrade.Load(), "do not replay a committed prefix")
				require.Zero(t, prefix.callHandleTenantUpgrade.Load())
				if pending {
					require.Empty(t, writes, "do not advance past an incomplete tenant prefix")
					require.Empty(t, old.preparedFinal)
				} else {
					require.Equal(t, uint64(1), old.callHandleClusterUpgrade.Load())
					require.Equal(t, []bool{true}, old.preparedFinal, "Prepare final is relative to the retained route")
					require.Len(t, writes, 2)
					require.Contains(t, writes[0], "final_version = '4.0.11' and final_version_offset = 2 and upgrade_order = 1")
				}
				steps[1].FromVersion = "4.0.9"
				require.ErrorContains(t, s.checkUpgradeRecovery(old.Metadata(), txn), "invalid upgrade step")
			})
		})
	}
}

type recoveryPrepareHandle struct {
	*testVersionHandle
	preparedFinal []bool
}

func (h *recoveryPrepareHandle) Prepare(_ context.Context, _ executor.TxnExecutor, final bool) error {
	h.preparedFinal = append(h.preparedFinal, final)
	return nil
}

func TestUpgradeRecoveryTransactionFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		txn  int
	}{
		{name: "state read", sql: "select state"},
		{name: "target read", sql: "select version, version_offset"},
		{name: "step read", sql: "select id,"},
		{name: "old ready write", sql: "update mo_version"},
		{name: "old ready commit", txn: 1},
		{name: "new version write", sql: "insert into mo_version"},
		{name: "new steps write", sql: "insert into mo_upgrade"},
		{name: "new route commit", txn: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) {
				s, db := newRecoveryTestService(t, versions.StateReady)
				db.failSQL, db.failCommit = tc.sql, tc.txn
				pass := s.newUpgradePass(t.Context())
				completed, err := pass()
				require.ErrorIs(t, err, errRecoveryTest)
				require.False(t, completed)
				require.False(t, s.upgrade.finalVersionCompleted.Load())
				require.Zero(t, db.state.routes)
				require.Zero(t, db.state.steps)
				if tc.txn == 1 {
					require.Equal(t, versions.StateCreated, db.state.oldState)
				}
				// A fresh pass re-reads durable state, including the boundary where
				// the old target committed but inserting our route rolled back.
				completed, err = pass()
				require.NoError(t, err)
				require.False(t, completed)
				require.Equal(t, 1, db.state.routes)
				require.Equal(t, 1, db.state.steps)
				completed, err = pass()
				require.NoError(t, err)
				require.True(t, completed)
			})
		})
	}
}

func TestUpgradeRecoveryRecheckAfterCompetingCN(t *testing.T) {
	for _, ready := range []bool{false, true} {
		t.Run(fmt.Sprint(ready), func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) {
				s, db := newRecoveryTestService(t, versions.StateReady)
				db.afterCommit = func(n int) {
					if n == 1 {
						// Another CN creates our route after the retained target
						// commits, before we can acquire the table lock to recheck.
						db.state.routes, db.state.steps = 1, 1
						if ready {
							db.state.finalState = versions.StateReady
						}
					}
				}
				completed, err := s.newUpgradePass(t.Context())()
				require.NoError(t, err)
				require.False(t, completed)
				require.Equal(t, ready, s.upgrade.finalVersionCompleted.Load())
				require.Equal(t, 1, db.state.routes)
				require.Equal(t, 1, db.state.steps)
			})
		})
	}
}

func TestUpgradeCompletionPublishedAfterCommit(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		s, db := newRecoveryTestService(t, versions.StateReady)
		db.state.routes, db.state.steps, db.state.finalState = 1, 1, versions.StateReady
		db.failCommit = 1
		require.ErrorIs(t, s.checkUpgrade(t.Context(), true), errRecoveryTest)
		require.False(t, s.upgrade.finalVersionCompleted.Load())
		require.NoError(t, s.checkUpgrade(t.Context(), true))
		require.True(t, s.upgrade.finalVersionCompleted.Load())
	})
}

func TestUpgradeRecoveryAsyncLifecycle(t *testing.T) {
	for _, cancelPending := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelPending), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runtime.RunTest("", func(runtime.Runtime) {
					s, db := newRecoveryTestService(t, versions.StateUpgradingTenant)
					s.upgrade.checkUpgradeDuration = time.Second
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					done := make(chan struct{})
					go func() { defer close(done); s.asyncUpgradeTask(ctx) }()
					synctest.Wait()
					time.Sleep(time.Second) // Virtual time advances the production timer.
					synctest.Wait()
					db.mu.Lock()
					routes := db.state.routes
					db.mu.Unlock()
					require.Zero(t, routes)
					if !cancelPending {
						// Wait observes the previous pass; the mutex also publishes
						// this simulated tenant commit to the next pass.
						db.mu.Lock()
						db.state.stepState = versions.StateReady
						db.mu.Unlock()
						time.Sleep(2 * time.Second)
						synctest.Wait()
						require.True(t, s.upgrade.finalVersionCompleted.Load())
						db.mu.Lock()
						steps := db.state.steps
						db.mu.Unlock()
						require.Equal(t, 1, steps)
					} else {
						cancel()
					}
					<-done
					require.Equal(t, !cancelPending, s.upgrade.finalVersionCompleted.Load())
				})
			})
		})
	}
}

var errRecoveryTest = errors.New("injected upgrade failure")

type recoveryTestState struct {
	oldState, stepState, finalState int32
	routes, steps                   int
}

// This fixture models transaction commit/rollback rather than treating observed
// UPDATE statements as durable progress. Integration tests supply the real locks.
type recoveryTestExecutor struct {
	executor.SQLExecutor
	mu          sync.Mutex
	t           *testing.T
	state       recoveryTestState
	txns        int
	oldTenant   int32
	inTxn       bool
	failCommit  int
	failSQL     string
	afterCommit func(int)
}

func (e *recoveryTestExecutor) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, _ executor.Options) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	require.False(e.t, e.inTxn, "route recheck must not nest a transaction holding step locks")
	e.inTxn = true
	defer func() { e.inTxn = false }()
	e.mu.Lock()
	defer e.mu.Unlock()
	e.txns++
	before := e.state
	err := fn(executor.NewMemTxnExecutor(e.exec, &testTxnOperator{}))
	if err == nil && e.txns == e.failCommit {
		err = errRecoveryTest
	}
	if err != nil {
		e.state = before
		return err
	}
	if e.afterCommit != nil {
		e.afterCommit(e.txns)
	}
	return nil
}

func (e *recoveryTestExecutor) exec(sql string) (executor.Result, error) {
	sql = strings.Join(strings.Fields(sql), " ")
	if e.failSQL != "" && strings.HasPrefix(sql, e.failSQL) {
		e.failSQL = ""
		return executor.Result{}, errRecoveryTest
	}
	switch {
	case strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables"):
		return newBootstrapStringResult("mo_catalog"), nil
	case sql == versions.LatestVersionSQL:
		v := versions.Version{Version: "4.0.11", VersionOffset: 2, State: e.state.oldState}
		if e.state.routes > 0 {
			v = versions.Version{Version: "4.0.12", VersionOffset: 1, State: e.state.finalState}
		}
		return recoveryVersionResult(e.t, v), nil
	case strings.HasPrefix(sql, "select state from mo_version"):
		state := e.state.oldState
		if strings.Contains(sql, "'4.0.12'") {
			if e.state.routes == 0 {
				return executor.Result{}, nil
			}
			state = e.state.finalState
		}
		mp := mpool.MustNewZeroNoFixed()
		e.t.Cleanup(func() { mpool.DeleteMPool(mp) })
		res := executor.NewMemResult([]types.Type{types.T_int32.ToType()}, mp)
		res.NewBatchWithRowCount(1)
		require.NoError(e.t, executor.AppendFixedRows(res, 0, []int32{state}))
		return res.GetResult(), nil
	case strings.Contains(sql, "from mo_catalog.mo_cdc_task"):
		// The re-keyed recheck admission probes the CDC catalog before a
		// non-ready final row is accepted (design D11-1); an empty task
		// catalog admits the retained route.
		return executor.Result{}, nil
	case strings.Contains(sql, "from mo_upgrade"):
		if strings.Contains(sql, "'4.0.12'") {
			return ownRecoveryResult(e.t, buildUpgradeVersionResult(11, versions.StateCreated, "4.0.11", "4.0.12", 1, 0, versions.No, versions.No, 0, 0)), nil
		}
		total, ready := int32(0), int32(0)
		if e.oldTenant == versions.Yes {
			total, ready = 2, 1
			if e.state.stepState == versions.StateReady {
				ready = total
			}
		}
		return ownRecoveryResult(e.t, buildUpgradeVersionResult(10, e.state.stepState, "4.0.10", "4.0.11", 2, 0, versions.Yes, e.oldTenant, total, ready)), nil
	case strings.HasPrefix(sql, "update mo_upgrade set state = 2"):
		if strings.Contains(sql, "'4.0.11'") {
			e.state.stepState = versions.StateReady
		}
	case strings.HasPrefix(sql, "update mo_version set state = 2"):
		if strings.Contains(sql, "'4.0.11'") {
			e.state.oldState = versions.StateReady
		} else {
			e.state.finalState = versions.StateReady
		}
	case strings.HasPrefix(sql, "insert into mo_version"):
		require.Equal(e.t, versions.StateReady, e.state.oldState)
		e.state.routes++
	case strings.HasPrefix(sql, "select version from mo_version where state = 2"):
		return newBootstrapStringResult("4.0.11"), nil
	case strings.HasPrefix(sql, "insert into mo_upgrade"):
		e.state.steps++
	default:
		return executor.Result{}, fmt.Errorf("unexpected SQL: %s", sql)
	}
	return executor.Result{}, nil
}

func newRecoveryTestService(t *testing.T, state int32) (*service, *recoveryTestExecutor) {
	t.Helper()
	db := &recoveryTestExecutor{t: t, state: recoveryTestState{stepState: state}}
	if state == versions.StateUpgradingTenant {
		db.oldTenant = versions.Yes
	}
	s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, db,
		func(s *service) {
			s.handles = []VersionHandle{
				newTestVersionHandler("4.0.11", "4.0.10", versions.Yes, db.oldTenant, 2),
				newTestVersionHandler("4.0.12", "4.0.11", versions.No, versions.No, 1),
			}
		})
	t.Cleanup(s.stopper.Stop)
	return s, db
}

// Unlike the older single-step fixture, every row here belongs to the same
// retained final target, even when its ToVersion is only an intermediate hop.
func recoveryRouteResult(t *testing.T, steps []versions.VersionUpgrade) executor.Result {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	res := executor.NewMemResult([]types.Type{
		types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
		types.T_uint32.ToType(), types.T_int32.ToType(), types.T_int32.ToType(), types.T_int32.ToType(),
		types.T_int32.ToType(), types.T_int32.ToType(), types.T_int32.ToType(),
	}, mp)
	for _, u := range steps {
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint64{u.ID}))
		require.NoError(t, executor.AppendStringRows(res, 1, []string{u.FromVersion}))
		require.NoError(t, executor.AppendStringRows(res, 2, []string{u.ToVersion}))
		require.NoError(t, executor.AppendStringRows(res, 3, []string{u.FinalVersion}))
		require.NoError(t, executor.AppendFixedRows(res, 4, []uint32{u.FinalVersionOffset}))
		for i, value := range []int32{u.State, u.UpgradeOrder, u.UpgradeCluster, u.UpgradeTenant, u.TotalTenant, u.ReadyTenant} {
			require.NoError(t, executor.AppendFixedRows(res, i+5, []int32{value}))
		}
	}
	return res.GetResult()
}

// The SQL reader owns Result.Close; this fixture also owns the result's pool.
func ownRecoveryResult(t *testing.T, result executor.Result) executor.Result {
	t.Cleanup(func() { mpool.DeleteMPool(result.Mp) })
	return result
}

func recoveryVersionResult(t *testing.T, v versions.Version) executor.Result {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	res := executor.NewMemResult([]types.Type{
		types.T_varchar.ToType(), types.T_uint32.ToType(), types.T_int32.ToType(),
	}, mp)
	res.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(res, 0, []string{v.Version}))
	require.NoError(t, executor.AppendFixedRows(res, 1, []uint32{v.VersionOffset}))
	require.NoError(t, executor.AppendFixedRows(res, 2, []int32{v.State}))
	return res.GetResult()
}

func TestUpgradeRetryOwnerCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner := stopper.NewStopper(t.Name())
		t.Cleanup(owner.Stop)
		entered := make(chan struct{})
		var result error
		calls := 0
		require.NoError(t, owner.RunTask(func(ctx context.Context) {
			result = retryRun(ctx, runtime.DefaultRuntime().Logger(), "owner", func(context.Context) error {
				calls++
				close(entered)
				return errors.New("transient upgrade failure")
			})
		}))
		<-entered
		synctest.Wait()
		stoppedAt := time.Now()
		owner.Stop()
		require.ErrorIs(t, result, context.Canceled)
		require.Equal(t, stoppedAt, time.Now(), "closing the owner must not wait for backoff")
		require.Equal(t, 1, calls)
	})
}

func TestUpgradeRetryCancellationContracts(t *testing.T) {
	t.Run("already canceled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			calls := 0
			err := retryRun(ctx, runtime.DefaultRuntime().Logger(), "canceled", func(context.Context) error {
				calls++
				return errors.New("must not start")
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, calls)
		})
	})
	t.Run("deadline during backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			start := time.Now()
			calls := 0
			err := retryRun(ctx, runtime.DefaultRuntime().Logger(), "deadline", func(context.Context) error {
				calls++
				return errors.New("transient upgrade failure")
			})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, 500*time.Millisecond, time.Since(start))
			require.Equal(t, 1, calls)
		})
	})
	t.Run("success concurrent with cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		err := retryRun(ctx, runtime.DefaultRuntime().Logger(), "committed", func(context.Context) error {
			calls++
			cancel()
			return nil
		})
		require.NoError(t, err, "a successful attempt must keep its result")
		require.Equal(t, 1, calls)
	})
}

func TestUpgradeRetryBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var attempts []time.Duration
		err := retryRun(t.Context(), runtime.DefaultRuntime().Logger(), "backoff", func(context.Context) error {
			attempts = append(attempts, time.Since(start))
			if len(attempts) < 7 {
				return errors.New("transient upgrade failure")
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, []time.Duration{0, time.Second, 3 * time.Second, 7 * time.Second, 15 * time.Second, 25 * time.Second, 35 * time.Second}, attempts)
	})
}

// A CN that waited for the lock of another one retries at once, but only once.
func TestUpgradeRetryAfterLockConflict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var attempts []time.Duration
		err := retryRun(t.Context(), runtime.DefaultRuntime().Logger(), "conflict", func(context.Context) error {
			attempts = append(attempts, time.Since(start))
			if len(attempts) < 4 {
				return moerr.NewTxnNeedRetryNoCtx()
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, []time.Duration{0, 0, time.Second, 3 * time.Second}, attempts)
	})
}

func TestV407RejectsDifferentOffsetBeforeCreatingRoute(t *testing.T) {
	type recoveryCase struct {
		name, wantError string
		offset          uint32
		state           int32
		targetV408      bool
	}
	historical := [...]recoveryCase{
		{name: "65 before repair version", wantError: "4.0.7 is frozen", offset: 65, state: versions.StateReady, targetV408: true},
		{name: "65 in progress", wantError: "because version 4.0.7 is in upgrading", offset: 65, state: versions.StateCreated},
		{name: "66 before repair version", wantError: "4.0.7 is frozen", offset: 66, state: versions.StateReady, targetV408: true},
		{name: "66 in progress", wantError: "because version 4.0.7 is in upgrading", offset: 66, state: versions.StateCreated},
	}
	unknownOffsets := [...]uint32{1, 54, 56, 64, 68, 1000}
	tests := make([]recoveryCase, 0, len(historical)+len(unknownOffsets))
	tests = append(tests, historical[:]...)
	for _, offset := range unknownOffsets {
		tests = append(tests, recoveryCase{
			name: fmt.Sprint(offset), wantError: "4.0.7 is frozen", offset: offset, state: versions.StateReady,
		})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) {
				target := versions.Version{Version: "4.0.7", VersionOffset: test.offset, State: test.state}
				exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
					switch {
					case strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables"):
						return newBootstrapStringResult("mo_catalog"), nil
					case sql == versions.LatestVersionSQL:
						return recoveryVersionResult(t, target), nil
					case test.state != versions.StateReady && strings.Contains(sql, "from mo_catalog.mo_cdc_task"):
						return executor.Result{}, nil
					default:
						return executor.Result{}, fmt.Errorf("unexpected SQL before offset rejection: %s", sql)
					}
				}, &testTxnOperator{})
				s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, exec, func(s *service) {
					if test.targetV408 {
						s.handles = []VersionHandle{v4_0_7.Handler, v4_0_8.Handler}
						return
					}
					s.initUpgrade()
				})
				t.Cleanup(s.stopper.Stop)
				err := s.doCheckUpgrade(t.Context())
				require.ErrorContains(t, err, test.wantError)
				var terminal *terminalUpgradeError
				require.ErrorAs(t, err, &terminal)
				require.False(t, s.upgrade.finalVersionCompleted.Load())
			})
		})
	}
}

func TestV407RejectsInterruptedOffsetOnlyRouteBeforeMutation(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		final := v4_0_7.Handler.Metadata()
		target := versions.Version{Version: final.Version, VersionOffset: final.VersionOffset, State: versions.StateCreated}
		exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
			switch {
			case strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables"):
				return newBootstrapStringResult("mo_catalog"), nil
			case sql == versions.LatestVersionSQL:
				return recoveryVersionResult(t, target), nil
			case strings.Contains(sql, "from mo_upgrade"):
				return ownRecoveryResult(t, buildUpgradeVersionResult(10, versions.StateUpgradingTenant, "4.0.7", "4.0.7", final.VersionOffset, 0, versions.Yes, versions.Yes, 1, 0)), nil
			default:
				return executor.Result{}, fmt.Errorf("unexpected SQL before offset rejection: %s", sql)
			}
		}, &testTxnOperator{})
		s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, exec, func(s *service) { s.initUpgrade() })
		t.Cleanup(s.stopper.Stop)
		err := s.doCheckUpgrade(t.Context())
		require.ErrorContains(t, err, "unsupported in-progress 4.0.7 offset-only upgrade")
		var terminal *terminalUpgradeError
		require.ErrorAs(t, err, &terminal)
		require.False(t, s.upgrade.finalVersionCompleted.Load())
	})
}

// A completed current target neither replays migrations nor creates a route.
func TestV407ReadySourceDoesNotCreateAnotherRoute(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		frozen := v4_0_7.Handler.Metadata()
		require.Equal(t, uint32(67), frozen.VersionOffset)
		var routes []string
		exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
			switch {
			case strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables"):
				return newBootstrapStringResult("mo_catalog"), nil
			case sql == versions.LatestVersionSQL:
				return recoveryVersionResult(t, versions.Version{Version: frozen.Version, VersionOffset: frozen.VersionOffset, State: versions.StateReady}), nil
			case strings.Contains(sql, "select version from mo_version"):
				return newBootstrapStringResult(frozen.Version), nil
			case strings.HasPrefix(sql, "insert into mo_upgrade"):
				routes = append(routes, sql)
				return executor.Result{}, nil
			case strings.Contains(sql, "from mo_catalog.mo_cdc_task"):
				return executor.Result{}, fmt.Errorf("a ready frozen identity is a post-4.0.7 source: %s", sql)
			default:
				return executor.Result{}, nil
			}
		}, &testTxnOperator{})
		s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, exec, initFrozenV407Upgrade)
		t.Cleanup(s.stopper.Stop)
		require.NoError(t, s.doCheckUpgrade(t.Context()))
		require.Empty(t, routes, "a completed current catalog must not create another route")
		require.True(t, s.upgrade.finalVersionCompleted.Load())
	})
}

func TestAutomaticUpgradeRejectsNewerReadyCatalog(t *testing.T) {
	for _, recheck := range []bool{false, true} {
		for _, tc := range []struct {
			name       string
			version    string
			offset     uint32
			compatible bool
		}{
			{"current", "4.0.10", 3, true},
			{"newer offset", "4.0.10", 4, false},
			{"newer version", "4.0.11", 1, false},
		} {
			t.Run(fmt.Sprintf("%s/recheck=%t", tc.name, recheck), func(t *testing.T) {
				runtime.RunTest("", func(runtime.Runtime) {
					ready := versions.Version{Version: tc.version, VersionOffset: tc.offset, State: versions.StateReady}
					exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
						switch {
						case strings.HasPrefix(sql, "SELECT reldatabase, relname, account_id FROM mo_catalog.mo_tables"):
							return newBootstrapStringResult("mo_catalog"), nil
						case sql == versions.LatestVersionSQL:
							return recoveryVersionResult(t, ready), nil
						case strings.Contains(sql, "from mo_upgrade"):
							return executor.Result{}, nil
						case strings.HasPrefix(sql, "select state from mo_version"):
							// The binary's own ready row still exists after an upgrade.
							return crossingStateResult(t, versions.StateReady), nil
						default:
							return executor.Result{}, fmt.Errorf("unexpected SQL during readiness check: %s", sql)
						}
					}, &testTxnOperator{})
					s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, exec, func(s *service) {
						s.handles = []VersionHandle{newTestVersionHandler("4.0.10", "4.0.9", versions.No, versions.Yes, 3)}
					})
					t.Cleanup(s.stopper.Stop)
					err := s.checkUpgrade(t.Context(), recheck)
					require.Equal(t, tc.compatible, s.upgrade.finalVersionCompleted.Load())
					if tc.compatible {
						require.NoError(t, err)
					} else {
						var terminal *terminalUpgradeError
						require.ErrorAs(t, err, &terminal)
						// A failed publication recheck can also send the worker back
						// through an ordinary pass with the same historical ready row.
						done, passErr := s.newUpgradePass(t.Context())()
						require.False(t, done)
						require.ErrorAs(t, passErr, &terminal)
						require.True(t, s.recordTerminalUpgradeFailure(t.Context(), err))
					}
					complete, statusErr := s.UpgradeStatus()
					require.Equal(t, tc.compatible, complete)
					require.ErrorIs(t, statusErr, err)
				})
			})
		}
	}
}

func TestUpgradeRecoveryCompetingCNBeforeRetainedLock(t *testing.T) {
	runtime.RunTest("", func(runtime.Runtime) {
		s, db := newRecoveryTestService(t, versions.StateReady)
		db.state.oldState = versions.StateReady
		s.exec = executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
			result, err := db.exec(sql)
			if sql == versions.LatestVersionSQL && db.state.routes == 0 {
				// Another CN commits our still-pending route after we chose the
				// retained version but before we lock its ready row.
				db.state.routes, db.state.steps = 1, 1
			}
			return result, err
		}, &testTxnOperator{})
		pass := s.newUpgradePass(t.Context())
		completed, err := pass()
		require.NoError(t, err)
		require.False(t, completed)
		require.False(t, s.upgrade.finalVersionCompleted.Load())
		require.Equal(t, 1, db.state.routes)
		completed, err = pass()
		require.NoError(t, err)
		require.True(t, completed)
	})
}
