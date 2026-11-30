// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logservice

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/require"
)

func TestBootstrapLeaderRetakeStartsNewTermBudget(t *testing.T) {
	runHAKeeperClusterTest(t, func(t *testing.T, services []*Service) {
		stores := []*store{services[0].store, services[1].store, services[2].store}
		for _, s := range stores {
			s.cfg.HAKeeperCheckInterval.Duration = time.Second
		}
		require.NoError(t, stores[0].setInitialClusterInfo(1, 1, 3, hakeeper.K8SIDRangeEnd+10, nil, nil))
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		for _, s := range stores {
			_, err := s.addLogStoreHeartbeat(ctx, s.getHeartbeatMessage())
			require.NoError(t, err)
		}
		_, err := stores[0].addTNStoreHeartbeat(ctx, pb.TNStoreHeartbeat{UUID: "retake-diagnostic-tn"})
		require.NoError(t, err)

		first := -1
		var termA uint64
		for i, s := range stores {
			ok, term, err := s.isLeaderHAKeeper()
			require.NoError(t, err)
			if ok {
				first, termA = i, term
				break
			}
		}
		require.NotEqual(t, -1, first)
		a := stores[first]
		second := (first + 1) % len(stores)
		b := stores[second]
		state, err := a.getCheckerState()
		require.NoError(t, err)
		require.NoError(t, a.bootstrap(termA, state))
		initialDeadline := a.bootstrapCheckDeadline
		require.False(t, initialDeadline.IsZero())
		checkTerm := func(term uint64) {
			t.Helper()
			state := a.hakeeperCheck()
			require.NotNil(t, state)
			require.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)
			require.Equal(t, term, a.bootstrapCheckTerm)
		}
		checkTerm(termA)
		require.Equal(t, initialDeadline, a.bootstrapCheckDeadline)

		const readTimeout = 10 * time.Second
		transfer := func(from *store, target int, previousTerm uint64) (uint64, *pb.CheckerState) {
			t.Helper()
			require.NoError(t, from.requestLeaderTransfer(hakeeper.DefaultHAKeeperShardID, uint64(target+1)))
			ctx, cancel := context.WithTimeout(t.Context(), readTimeout)
			defer cancel()
			var term uint64
			require.Eventually(t, func() bool {
				leader, currentTerm, err := stores[target].isLeaderHAKeeper()
				if err != nil || !leader {
					return false
				}
				term = currentTerm
				return true
			}, readTimeout, 20*time.Millisecond, "replica %d did not become leader", target+1)
			require.Greater(t, term, previousTerm)
			state, err := stores[target].getCheckerStateWithContext(ctx)
			require.NoError(t, err, "reading state after transfer to replica %d", target+1)
			require.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)
			return term, state
		}

		termB, stateB := transfer(a, second, termA)
		require.NoError(t, b.checkBootstrap(stateB))
		bDeadline := b.bootstrapCheckDeadline
		require.True(t, bDeadline.After(initialDeadline))

		// Background workers are disabled in this fixture. Age A's stale
		// budget while it is a follower, without waiting on the wall clock.
		a.bootstrapCheckDeadline = time.Now().Add(-time.Second)
		require.True(t, time.Now().Before(bDeadline))
		newTermA, _ := transfer(b, first, termB)
		checkTerm(newTermA)
		require.True(t, a.bootstrapCheckDeadline.After(initialDeadline))
		require.True(t, time.Now().Before(a.bootstrapCheckDeadline))

		finalCtx, stop := context.WithTimeout(t.Context(), readTimeout)
		defer stop()
		state, err = a.getCheckerStateWithContext(finalCtx)
		require.NoError(t, err)
		require.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)
	})
}
