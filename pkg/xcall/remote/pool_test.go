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

package remote

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func TestActiveLimitFollowsTheServer(t *testing.T) {
	client := newTestClient(t, Config{}, nil)
	defer client.Close()
	require.Equal(t, DefaultMaxActiveInvocations, client.Stats().ActiveLimit, "before the handshake")

	capabilities := currentTestCapabilities()
	capabilities.MaxHandlerProcesses, capabilities.MaxAccountHandlerProcesses, capabilities.MaxOwnerHandlerProcesses = 24, 24, 12
	client.mu.Lock()
	client.capabilityReady, client.workerLeaseEpoch, client.capability = true, capabilities.LeaseEpoch, &capabilities
	generation := client.capabilityGeneration
	client.mu.Unlock()
	require.Equal(t, 24, client.Stats().ActiveLimit)
	releases := make([]func(), 0, 24)
	for range 24 {
		release, err := client.reserveInvocationSlot()
		require.NoError(t, err)
		releases = append(releases, release)
	}
	_, err := client.reserveInvocationSlot()
	require.ErrorContains(t, err, "active invocation slots are full")

	// A restarted server: K is 8 until the next handshake, and calls beyond
	// it wait for running ones to end.
	client.invalidateCapabilities(generation)
	require.Equal(t, DefaultMaxActiveInvocations, client.Stats().ActiveLimit)
	for _, release := range releases[:16] {
		release()
	}
	_, err = client.reserveInvocationSlot()
	require.ErrorContains(t, err, "active invocation slots are full", "8 calls still run")
	releases[16]()
	release, err := client.reserveInvocationSlot()
	require.NoError(t, err)
	release()
	for _, release := range releases[17:] {
		release()
	}

	explicit := newTestClient(t, Config{MaxActiveInvocations: 3}, nil)
	defer explicit.Close()
	explicit.mu.Lock()
	explicit.capabilityReady, explicit.capability = true, &capabilities
	explicit.mu.Unlock()
	require.Equal(t, 3, explicit.Stats().ActiveLimit, "a configured K wins")
}

func TestResultBudgetWaitsForRunningCalls(t *testing.T) {
	budget := newResultBudget(100)
	first, err := budget.acquire(t.Context(), 60)
	require.NoError(t, err)
	acquired := make(chan error, 1)
	go func() {
		release, err := budget.acquire(t.Context(), 60)
		if err == nil {
			release()
		}
		acquired <- err
	}()
	require.Eventually(t, func() bool { return budget.waitingCount() == 1 }, 5*time.Second, time.Millisecond)
	select {
	case err := <-acquired:
		t.Fatalf("a call over the budget did not wait: %v", err)
	default:
	}
	first()
	first() // releasing twice is a no-op
	require.NoError(t, <-acquired)
	require.Zero(t, budget.waitingCount())

	// The whole budget fits; more than it is refused, not clamped.
	whole, err := budget.acquire(t.Context(), 100)
	require.NoError(t, err)
	whole()
	_, err = budget.acquire(t.Context(), 101)
	require.ErrorContains(t, err, "RESOURCE_EXHAUSTED")
	require.Zero(t, budget.waitingCount())
}

// The CN's ceiling caps the per-call limit, so a call's result can never grow
// past the ceiling while it runs.
func TestInflightCeilingCapsTheCallLimit(t *testing.T) {
	cfg := Config{ServerAddress: "x", MaxInflightResultBytes: 16384}.withDefaults()
	require.Equal(t, int64(16384), cfg.MaxInvocationResultBytes)
	cfg = Config{ServerAddress: "x", MaxInflightResultBytes: 16384, MaxInvocationResultBytes: 4096}.withDefaults()
	require.Equal(t, int64(4096), cfg.MaxInvocationResultBytes, "a lower per-call limit stays")
	require.Equal(t, int64(DefaultMaxInvocationResultBytes), Config{ServerAddress: "x"}.withDefaults().MaxInvocationResultBytes)

	// 4096 BIGINT rows need 32,768 + 512 bytes: refused before the call.
	resolver := &recordingArtifactResolver{}
	client := newTestClient(t, Config{MaxInflightResultBytes: 16384}, resolver)
	defer client.Close()
	inputs, outputs, mp := callTestInput(t, 4096)
	err := client.Call(t.Context(), validRoutineWithoutBlob(), validStatement(), validTuple(), inputs, 4096, outputs, mp)
	require.ErrorContains(t, err, "RESOURCE_EXHAUSTED: remote UDF invocation result reservation exceeds 16384 bytes")
	require.Zero(t, resolver.calls)
	require.Zero(t, client.Stats().ActiveInvocations)
}

func TestResultBudgetFailsAtTheDeadline(t *testing.T) {
	budget := newResultBudget(100)
	held, err := budget.acquire(t.Context(), 100)
	require.NoError(t, err)
	defer held()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = budget.acquire(ctx, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "in-flight result byte budget of 100 bytes")
	require.Zero(t, budget.waitingCount())
}

func TestResultReservation(t *testing.T) {
	i64, varchar := types.T_int64.ToType(), types.T_varchar.ToType()
	require.Equal(t, int64(8192*8+1024), resultReservation(8192, []types.Type{i64}, 1<<30))
	require.Equal(t, int64(2*(10*8+2)), resultReservation(10, []types.Type{i64, i64}, 1<<30))
	require.Equal(t, int64(1<<30), resultReservation(1, []types.Type{i64, varchar}, 1<<30), "variable width takes the whole per-call limit")
	require.Equal(t, int64(100), resultReservation(8192, []types.Type{i64}, 100))
	require.Zero(t, resultReservation(0, []types.Type{varchar}, 100))
}

func TestCallWaitsForTheResultBudgetWithinItsDeadline(t *testing.T) {
	resolver := &recordingArtifactResolver{}
	client := newTestClient(t, Config{MaxInflightResultBytes: 16, RequestTimeout: 50 * time.Millisecond}, resolver)
	defer client.Close()
	require.NoError(t, client.ensureAdmissionState())
	held, err := client.results.acquire(t.Context(), 16)
	require.NoError(t, err)
	defer held()
	inputs, outputs, mp := callTestInput(t, 1)
	err = client.Call(t.Context(), validRoutineWithoutBlob(), validStatement(), validTuple(), inputs, 1, outputs, mp)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "in-flight result byte budget")
	stats := client.Stats()
	require.Zero(t, stats.ActiveInvocations, "a waiting call holds no K slot")
	require.Zero(t, stats.WaitingForResultBytes)
	require.Zero(t, resolver.calls)
}

func TestCloseGroupNeedsAServerInstance(t *testing.T) {
	client := newTestClient(t, Config{}, nil)
	defer client.Close()
	client.CloseGroup(1, "py1/1/group")
	client.mu.Lock()
	defer client.mu.Unlock()
	require.Nil(t, client.closeGroups, "no server has seen a call: nothing to close")
}
